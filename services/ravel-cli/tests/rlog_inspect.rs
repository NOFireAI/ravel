//! Integration tests for `ravel-cli rlog inspect`, run as a subprocess against
//! the built binary (the inspector is private to `main.rs`, and the error-path
//! test needs the printed error text and exit status, not just a typed
//! `Result`, so exercising the real CLI is the only way to check both).
//!
//! RLOG v1 is the frozen contract in `docs/log-segment-format.md` (ADR-0029).
//! Unlike the RSEG inspector, which reads a checked-in fixture from
//! `ravel-segment`'s corpus, `ravel-logseg` has no on-disk golden object yet, so
//! this test builds one deterministically with `RlogWriter` (the writer's output
//! is byte-identical for identical input, task 12) and pins the expected
//! `rlog inspect` stdout as a golden fixture under `tests/fixtures/`. A
//! regression in the inspect output fails this test the way the writer's own
//! golden-bytes test catches a regression in its output.
#![allow(clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use ravel_logseg::footer::{SortBucketWidth, SortDescriptor, SortKeyColumn, SortKeyType};
use ravel_logseg::{
    AttrValue, BloomScope, BodyPathColumn, BodyPathType, LogRecord, LogStreamId, ObjectIdentity,
    RlogConfig, RlogWriter, WriteVersion,
};

/// Path to one of this crate's own golden `rlog inspect` stdout fixtures.
fn inspect_fixture(name: &str) -> String {
    let path = PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures")).join(name);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|err| panic!("reading fixture {}: {err}", path.display()))
}

fn run_inspect(path: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .args(["--store", "memory", "rlog", "inspect"])
        .arg(path)
        .output()
        .expect("ravel-cli runs")
}

/// A unique temp path so parallel test runs never collide.
fn temp_path(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "ravel-cli-{tag}-{}-{}.rlog",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock is after epoch")
            .as_nanos()
    ))
}

fn sid(n: u8) -> LogStreamId {
    let mut a = [0u8; 16];
    a[0] = n;
    LogStreamId(a)
}

fn rec(stream: u8, ts: i64, severity: u8, body: &str, svc: &str, code: i64) -> LogRecord {
    LogRecord {
        stream_id: sid(stream),
        stream_attrs: ravel_logseg::stream_attrs_bytes(
            &[("service.name".into(), AttrValue::Str(format!("s{stream}")))],
            "scope",
            "1",
            &[],
        ),
        ts_ns: ts,
        observed_ts_ns: ts + 5,
        severity_num: severity,
        severity_text: "INFO".into(),
        body: body.into(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: vec![
            ("svc".into(), AttrValue::Str(svc.into())),
            ("code".into(), AttrValue::I64(code)),
        ],
    }
}

/// A small deterministic two-stream, two-block object. `block_target_records`
/// is 2 so the four sorted records split into two blocks, exercising the
/// per-block skip listing without needing thousands of records.
fn build_object() -> Vec<u8> {
    build_object_with(|w| w)
}

/// [`build_object`]'s records through a writer `configure` adjusts first.
fn build_object_with(configure: impl FnOnce(RlogWriter) -> RlogWriter) -> Vec<u8> {
    let cfg = RlogConfig {
        block_target_records: 2,
        ..RlogConfig::default()
    };
    let identity = ObjectIdentity {
        tenant_hash: [0xabu8; 16],
        shard: 3,
        writer_id: [0xcdu8; 16],
        writer_epoch: 7,
        writer_seq: 42,
    };
    let mut w =
        configure(RlogWriter::new(cfg, identity).with_indexed_fields(vec!["svc".to_string()]));
    for r in [
        rec(1, 100, 9, "get /api ok", "api", 200),
        rec(1, 200, 17, "get /api timeout", "api", 504),
        rec(2, 150, 9, "post /login ok", "auth", 200),
        rec(2, 250, 13, "post /login fail", "auth", 401),
    ] {
        w.push(r).expect("push");
    }
    w.finish().expect("finish")
}

#[test]
fn rlog_inspect_output_matches_golden_fixture() {
    let path = temp_path("golden");
    std::fs::write(&path, build_object()).expect("writes object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);

    assert!(
        output.status.success(),
        "ravel-cli rlog inspect failed on a known-good object, stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("stdout is UTF-8");
    let expected = inspect_fixture("rlog_inspect.txt");
    assert_eq!(
        stdout, expected,
        "`rlog inspect` output regressed; the RLOG format is frozen \
         (docs/log-segment-format.md, currently trailer v5) -- this must not \
         change except by a deliberate format change recorded in an ADR or \
         an ADR amendment"
    );
    assert!(
        expected.contains("name=SKIP_IDX")
            && expected.contains("name=PAGE_DIR")
            && expected.contains("stream_dir")
            && expected.contains("field_dir")
            && expected.contains("page_dir ("),
        "the golden fixture stopped exercising a section listing"
    );
}

/// A version 6 object prints each column's origin, a body path as its keys
/// rather than as its encoded name, and the BODY_PATHS list.
#[test]
fn rlog_inspect_prints_origins_and_body_paths_of_a_version_6_object() {
    let object = build_object_with(|w| {
        let column = |path: &[&str], ty| BodyPathColumn {
            path: path.iter().map(|k| k.to_string()).collect(),
            ty,
            postings: false,
            key_index: false,
        };
        w.with_write_version(WriteVersion::new(6).expect("in the window"))
            .with_body_paths(vec![
                column(&["user", "first.name"], BodyPathType::Str),
                column(&["took\"ms"], BodyPathType::I64),
            ])
    });
    let path = temp_path("body-paths");
    std::fs::write(&path, object).expect("writes object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("stdout is UTF-8");
    let at = stdout.find("field_dir (").expect("field_dir listing");
    let end = stdout.find("bloom_coverage (").expect("bloom listing");
    assert_eq!(
        &stdout[at..end],
        r#"field_dir (4 entry(ies)):
  column_id=12 origin=attribute name=code type=i64 present_blocks=2 null_count=0
  column_id=13 origin=attribute name=svc type=str present_blocks=2 null_count=0
  column_id=10 origin=body_path path=["user","first.name"] type=str present_blocks=0 null_count=4
  column_id=11 origin=body_path path=["took\"ms"] type=i64 present_blocks=0 null_count=4
body_paths (2 path(s)):
  path=["user","first.name"] type=str
  path=["took\"ms"] type=i64
"#
    );
    assert!(
        stdout.contains(r#"  column_id=10 name=["user","first.name"] kind=body_str"#),
        "{stdout}"
    );
}

/// A corrupt SKIP_IDX must surface a typed `Corrupted` error and a non-zero
/// exit, never a panic. SKIP_IDX corruption is loud by design
/// (docs/log-segment-format.md "Pruning soundness"): its bytes carry the block
/// framing and per-block checksums, so a whole-section crc catches the flip
/// before any skip-entry grammar is parsed.
#[test]
fn corrupt_skip_index_prints_typed_error_not_panic() {
    let good = build_object();
    let footer = ravel_logseg::footer::open(&good).expect("known-good object opens");
    let skip = footer
        .section(ravel_logseg::footer::kind::SKIP_IDX)
        .expect("object has a SKIP_IDX section");
    let flip_at = skip.offset as usize + (skip.len as usize / 2);
    let mut corrupt = good.clone();
    assert!(
        flip_at < corrupt.len(),
        "flip offset lands inside the object"
    );
    corrupt[flip_at] ^= 0xFF;

    let path = temp_path("corrupt-skip");
    std::fs::write(&path, &corrupt).expect("writes corrupt object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);

    assert!(
        !output.status.success(),
        "a corrupt object must not be reported as successfully inspected"
    );
    let stderr = String::from_utf8(output.stderr).expect("stderr is UTF-8");
    assert!(
        stderr.contains("crc32c mismatch") || stderr.contains("skip index"),
        "expected the typed SKIP_IDX corruption text on stderr, got: {stderr}"
    );
}

/// Truncating the object (cutting the trailer off) fails through the footer
/// open protocol with a typed error, never a panic.
#[test]
fn truncated_object_prints_typed_error_not_panic() {
    let good = build_object();
    let truncated = &good[..good.len() / 2];

    let path = temp_path("truncated");
    std::fs::write(&path, truncated).expect("writes truncated object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);

    assert!(
        !output.status.success(),
        "a truncated object must not be reported as successfully inspected"
    );
    let stderr = String::from_utf8(output.stderr).expect("stderr is UTF-8");
    assert!(
        stderr.contains("failed to parse rlog"),
        "expected the typed parse-failure text on stderr, got: {stderr}"
    );
}

/// Pins where the printed `version:` line comes from: bytes 8..10 of the
/// 16-byte trailer, little-endian, read by `footer::trailer_version`, which is
/// what `rlog inspect` prints.
///
/// The end-to-end half cannot tell the trailer from the build's default write
/// version: the object carries it. The byte-offset half below is the part that
/// can fail: it patches the trailer's version bytes and calls the byte reader
/// directly, without asking the reader to open a version it would refuse.
#[test]
fn rlog_inspect_version_line_reads_the_trailer_bytes() {
    let bytes = build_object();
    let at = bytes.len() - 16 + 8;
    let trailer_version = u16::from_le_bytes([bytes[at], bytes[at + 1]]);

    let mut patched = bytes.clone();
    patched[at..at + 2].copy_from_slice(&0xBEEFu16.to_le_bytes());
    assert_eq!(
        ravel_logseg::footer::trailer_version(&patched).expect("trailer present"),
        0xBEEF
    );

    let path = temp_path("trailer-version");
    std::fs::write(&path, &bytes).expect("writes object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);

    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).expect("stdout is UTF-8");
    let printed: Vec<&str> = stdout
        .lines()
        .filter_map(|l| l.strip_prefix("version: "))
        .collect();
    assert_eq!(printed, vec![trailer_version.to_string().as_str()]);
}

/// The object [`build_object_with`] writes under a two-column key, SixHours,
/// clustering generation 5, and bloom scope text.
fn build_clustered_object() -> Vec<u8> {
    build_object_with(|w| {
        w.with_sort_descriptor(
            Some(SortDescriptor {
                bucket_width: SortBucketWidth::SixHours,
                key_columns: vec![
                    SortKeyColumn {
                        name: "svc".to_string(),
                        ty: SortKeyType::Str,
                    },
                    SortKeyColumn {
                        name: "code".to_string(),
                        ty: SortKeyType::I64,
                    },
                ],
            }),
            5,
        )
        .with_bloom_scope(BloomScope::Text)
    })
}

fn inspect_stdout(bytes: &[u8], tag: &str) -> String {
    let path = temp_path(tag);
    std::fs::write(&path, bytes).expect("writes object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);
    assert!(
        output.status.success(),
        "ravel-cli rlog inspect failed, stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("stdout is UTF-8")
}

/// The lines from `header` through the end of its indented block.
fn block<'a>(stdout: &'a str, header: &str) -> Vec<&'a str> {
    let mut lines = stdout.lines().skip_while(|l| !l.starts_with(header));
    let Some(first) = lines.next() else {
        return Vec::new();
    };
    std::iter::once(first)
        .chain(lines.take_while(|l| l.starts_with("  ")))
        .collect()
}

#[test]
fn rlog_inspect_prints_the_sort_descriptor_generation_and_bloom_coverage() {
    let clustered = inspect_stdout(&build_clustered_object(), "clustered");
    assert_eq!(
        block(&clustered, "sort_descriptor: "),
        [
            "sort_descriptor: bucket_width=6h key_columns=2",
            "  key[0] name=svc type=str",
            "  key[1] name=code type=i64",
        ]
    );
    assert_eq!(
        block(&clustered, "clustering_generation: "),
        ["clustering_generation: 5"]
    );
    // Scope text covers only the two fixed text columns, not `svc`.
    assert_eq!(
        block(&clustered, "bloom_coverage "),
        [
            "bloom_coverage (2 column(s)):",
            "  column_id=4 name=severity_text kind=fixed",
            "  column_id=5 name=body kind=fixed",
        ]
    );

    // The other two bucket widths, under a one-column key.
    for (width, spelling) in [
        (SortBucketWidth::OneHour, "1h"),
        (SortBucketWidth::OneDay, "1d"),
    ] {
        let object = build_object_with(|w| {
            w.with_sort_descriptor(
                Some(SortDescriptor {
                    bucket_width: width,
                    key_columns: vec![SortKeyColumn {
                        name: "svc".to_string(),
                        ty: SortKeyType::Str,
                    }],
                }),
                2,
            )
        });
        let stdout = inspect_stdout(&object, &format!("clustered-{spelling}"));
        assert_eq!(
            block(&stdout, "sort_descriptor: "),
            [
                format!("sort_descriptor: bucket_width={spelling} key_columns=1").as_str(),
                "  key[0] name=svc type=str",
            ]
        );
        assert_eq!(
            block(&stdout, "clustering_generation: "),
            ["clustering_generation: 2"]
        );
    }

    // Scope all adds the string attribute column, named through FIELD_DIR.
    let unclustered = inspect_stdout(&build_object(), "unclustered");
    assert_eq!(
        block(&unclustered, "sort_descriptor: "),
        ["sort_descriptor: none"]
    );
    assert_eq!(
        block(&unclustered, "clustering_generation: "),
        ["clustering_generation: 0"]
    );
    assert_eq!(
        block(&unclustered, "bloom_coverage "),
        [
            "bloom_coverage (3 column(s)):",
            "  column_id=4 name=severity_text kind=fixed",
            "  column_id=5 name=body kind=fixed",
            "  column_id=11 name=svc kind=str",
        ]
    );
}

/// A version-4 object is refused before any footer field is printed, so none
/// of the ADR-2135 lines appear for it.
#[test]
fn rlog_inspect_prints_no_clustering_lines_for_a_v4_object() {
    let v5 = build_clustered_object();
    let footer = ravel_logseg::footer::open(&v5).expect("v5 object opens");
    let n = v5.len();
    let footer_len = u32::from_le_bytes(v5[n - 16..n - 12].try_into().expect("4 bytes"));
    let mut v4 = v5[..n - 16 - footer_len as usize].to_vec();
    ravel_logseg::footer::write_footer_and_trailer_versioned(&mut v4, &footer, 4);
    assert_eq!(
        ravel_logseg::footer::trailer_version(&v4).expect("trailer present"),
        4
    );

    let path = temp_path("v4");
    std::fs::write(&path, &v4).expect("writes object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);

    assert!(!output.status.success(), "a v4 object must be refused");
    let stderr = String::from_utf8(output.stderr).expect("stderr is UTF-8");
    assert!(
        stderr.contains("failed to parse rlog segment: unsupported format version 4"),
        "expected the typed version refusal on stderr, got: {stderr}"
    );
    let stdout = String::from_utf8(output.stdout).expect("stdout is UTF-8");
    assert!(
        !stdout.contains("sort_descriptor") && !stdout.contains("clustering_generation"),
        "a v4 object printed a clustering line: {stdout}"
    );
}

/// An object written with declared key-index fields lists its KEY_IDX section
/// with the entry's `prefix_len`, then the crc-verified summary: version,
/// bucket_bits, and per field its key type, its distinct (key, block) entry
/// count and the bucket distribution. Block 0 holds stream 1 (svc=api, codes
/// 200 and 504) and block 1 holds stream 2 (svc=auth, codes 200 and 401), so
/// `svc` has 2 entries and `code` has 4.
#[test]
fn rlog_inspect_prints_the_key_idx_summary() {
    use ravel_logseg::key_index::{self, KeyType};

    let object = build_object_with(|w| {
        w.with_key_index_fields(vec![
            ("svc".to_string(), KeyType::Str),
            ("code".to_string(), KeyType::I64),
        ])
    });
    let footer = ravel_logseg::footer::open(&object).expect("object opens");
    let desc = key_index::key_index_section(&footer).expect("KEY_IDX section");
    let raw = &object[desc.offset as usize..(desc.offset + desc.len) as usize];
    let inspection = key_index::summarize(&footer, raw)
        .expect("summary verifies")
        .expect("summary present");
    assert!(inspection.findings.is_empty());
    let summary = &inspection.summary;

    let stdout = inspect_stdout(&object, "key-idx");
    let section_line = format!(
        "  kind=9 name=KEY_IDX offset={} len={} comp=none uncompressed_len={} prefix_len={}",
        desc.offset, desc.len, desc.uncomp_len, desc.prefix_len
    );
    assert!(
        stdout.lines().any(|l| l == section_line),
        "expected {section_line:?} in:\n{stdout}"
    );

    let mut expected = vec![format!(
        "key_idx: version={} bucket_bits={} prefix_len={} fields=2",
        summary.version, summary.bucket_bits, desc.prefix_len
    )];
    for (field, key_type, entries) in [("code", "I64", 4), ("svc", "Str", 2)] {
        let got = summary
            .fields
            .iter()
            .find(|f| f.name == field)
            .expect("declared field is summarized");
        let mut counts = got.bucket_entry_counts.clone();
        counts.sort_unstable();
        let empty = counts.iter().filter(|&&c| c == 0).count();
        assert_eq!(counts.len(), 1 << summary.bucket_bits);
        expected.push(format!(
            "  field name={field} key_type={key_type} entries={entries} buckets={} \
             entries_per_bucket=[min={} median={} max={}] empty_buckets={empty}",
            counts.len(),
            counts[0],
            counts[counts.len() / 2],
            counts[counts.len() - 1],
        ));
    }
    let mut printed = block(&stdout, "key_idx: ");
    // The summary lists fields in the order the section stores them.
    printed[1..].sort_unstable();
    assert_eq!(printed, expected);
    assert_eq!(summary.version, key_index::RLOG_KEY_IDX_VERSION);
    assert!(
        printed[0].starts_with("key_idx: version=2 "),
        "{}",
        printed[0]
    );
}

/// An object an older RLOG writer left, its KEY_IDX at version 1, still
/// inspects, and the summary line names version 1 with the same fields and
/// entry counts as the version-2 section it was rewritten from.
#[test]
fn rlog_inspect_prints_a_version_one_key_idx_summary() {
    use ravel_logseg::key_index::{self, KEY_IDX_VERSION_1, KeyType};

    let current = build_object_with(|w| {
        w.with_key_index_fields(vec![
            ("svc".to_string(), KeyType::Str),
            ("code".to_string(), KeyType::I64),
        ])
    });
    let legacy = key_index::rewrite_key_index(&current, KEY_IDX_VERSION_1, |_, _, entries| entries)
        .expect("rewrite as version 1");
    let field_lines = |stdout: &str| -> Vec<String> {
        block(stdout, "key_idx: ")[1..]
            .iter()
            .map(|l| (*l).to_string())
            .collect()
    };
    let current_stdout = inspect_stdout(&current, "key-idx-v2");
    let legacy_stdout = inspect_stdout(&legacy, "key-idx-v1");

    let header = block(&legacy_stdout, "key_idx: ")[0];
    assert!(header.starts_with("key_idx: version=1 "), "{header}");
    assert_eq!(field_lines(&legacy_stdout).len(), 2, "{legacy_stdout}");
    assert_eq!(field_lines(&legacy_stdout), field_lines(&current_stdout));
}

/// An object written without key-index fields has no KEY_IDX section line and
/// no summary.
#[test]
fn rlog_inspect_prints_no_key_idx_for_an_object_without_one() {
    let stdout = inspect_stdout(&build_object(), "no-key-idx");
    assert!(!stdout.contains("KEY_IDX"), "{stdout}");
    assert!(block(&stdout, "key_idx: ").is_empty(), "{stdout}");
}

/// A KEY_IDX entry naming a block at or past the object's real block count is
/// a finding, printed on its own line, and a non-zero exit, the same
/// discipline `corrupt_key_idx_prints_typed_error_not_panic` applies to a
/// flipped byte, never a silent clean inspect.
#[test]
fn block_ordinal_past_the_count_prints_finding_and_fails() {
    use ravel_logseg::key_index::{self, KeyType};

    let good =
        build_object_with(|w| w.with_key_index_fields(vec![("svc".to_string(), KeyType::Str)]));
    let footer = ravel_logseg::footer::open(&good).expect("known-good object opens");
    let block_count = footer.block_count;
    let bad_ordinal = block_count as u32;
    let bad = key_index::rewrite_key_index(
        &good,
        key_index::RLOG_KEY_IDX_VERSION,
        |_, _, mut entries| {
            entries.push((ravel_codec::key_idx::key8_str("zz"), bad_ordinal));
            entries
        },
    )
    .expect("rewrite with a bad ordinal");

    let path = temp_path("bad-key-idx-ordinal");
    std::fs::write(&path, &bad).expect("writes object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);

    assert!(
        !output.status.success(),
        "an object naming a block past its own count must be refused"
    );
    let stdout = String::from_utf8(output.stdout).expect("stdout is UTF-8");
    let expected_prefix = "key_idx finding: field=svc bucket=";
    let expected_suffix = format!("names block {block_count}, object has {block_count} blocks");
    assert!(
        stdout
            .lines()
            .any(|l| l.starts_with(expected_prefix) && l.ends_with(&expected_suffix)),
        "expected a key_idx finding line for svc/{block_count} in:\n{stdout}"
    );
    let stderr = String::from_utf8(output.stderr).expect("stderr is UTF-8");
    assert!(!stderr.contains("panicked"), "inspector panicked: {stderr}");
}

/// A flipped KEY_IDX byte fails the whole-section crc and surfaces as a typed
/// error with a non-zero exit, never a panic.
#[test]
fn corrupt_key_idx_prints_typed_error_not_panic() {
    let object = build_object_with(|w| {
        w.with_key_index_fields(vec![(
            "svc".to_string(),
            ravel_logseg::key_index::KeyType::Str,
        )])
    });
    let footer = ravel_logseg::footer::open(&object).expect("object opens");
    let desc = ravel_logseg::key_index::key_index_section(&footer).expect("KEY_IDX section");
    let mut corrupt = object.clone();
    corrupt[(desc.offset + desc.len) as usize - 1] ^= 0xFF;

    let path = temp_path("corrupt-key-idx");
    std::fs::write(&path, &corrupt).expect("writes object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);

    assert!(
        !output.status.success(),
        "a corrupt KEY_IDX must be refused"
    );
    let stderr = String::from_utf8(output.stderr).expect("stderr is UTF-8");
    assert!(
        stderr.contains("failed to verify KEY_IDX section") && stderr.contains("crc mismatch"),
        "expected the typed KEY_IDX corruption text on stderr, got: {stderr}"
    );
    assert!(!stderr.contains("panicked"), "inspector panicked: {stderr}");
}

/// Six sorted blocks at `group_target_blocks` (one record per block).
fn build_six_block_object(group_target_blocks: usize) -> Vec<u8> {
    let cfg = RlogConfig {
        block_target_records: 1,
        group_target_blocks,
        ..RlogConfig::default()
    };
    let identity = ObjectIdentity {
        tenant_hash: [0xabu8; 16],
        shard: 3,
        writer_id: [0xcdu8; 16],
        writer_epoch: 7,
        writer_seq: 42,
    };
    let mut w = RlogWriter::new(cfg, identity);
    for i in 0..6i64 {
        w.push(rec(1, 100 + i * 10, 9, "get /api ok", "api", 200 + i))
            .expect("push");
    }
    w.finish().expect("finish")
}

/// A six-block object written at `group_target_blocks: 4` inspects with two
/// row groups whose block counts are 4 and 2 (#3275).
#[test]
fn rlog_inspect_prints_page_dir_two_groups_for_six_blocks_at_target_four() {
    let bytes = build_six_block_object(4);
    let stdout = inspect_stdout(&bytes, "page-dir-two-groups");
    let page_dir_block = block(&stdout, "page_dir ");
    assert_eq!(
        page_dir_block,
        [
            "page_dir (2 row_group(s)):",
            "  row_group[0] first_block=0 block_count=4 chunks=9",
            "  row_group[1] first_block=4 block_count=2 chunks=9",
            "  row_groups 2, blocks 6, group_target_blocks implied >= 4",
        ]
    );
}

/// A six-block object written inside a single row group inspects as `row_groups 1`
/// (#3275).
#[test]
fn rlog_inspect_prints_page_dir_one_group() {
    let bytes = build_six_block_object(8);
    let stdout = inspect_stdout(&bytes, "page-dir-one-group");
    let page_dir_block = block(&stdout, "page_dir ");
    assert_eq!(
        page_dir_block,
        [
            "page_dir (1 row_group(s)):",
            "  row_group[0] first_block=0 block_count=6 chunks=9",
            "  row_groups 1, blocks 6, group_target_blocks implied >= 6",
        ]
    );
}

/// A flipped PAGE_DIR byte fails the whole-section crc and surfaces as a typed
/// error with a non-zero exit, never a panic.
#[test]
fn corrupt_page_dir_prints_typed_error_not_panic() {
    let good = build_object();
    let footer = ravel_logseg::footer::open(&good).expect("known-good object opens");
    let desc = footer
        .section(ravel_logseg::footer::kind::PAGE_DIR)
        .expect("object has a PAGE_DIR section");
    let flip_at = desc.offset as usize + (desc.len as usize / 2);
    let mut corrupt = good.clone();
    assert!(
        flip_at < corrupt.len(),
        "flip offset lands inside the object"
    );
    corrupt[flip_at] ^= 0xFF;

    let path = temp_path("corrupt-page-dir");
    std::fs::write(&path, &corrupt).expect("writes corrupt object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);

    assert!(
        !output.status.success(),
        "a corrupt PAGE_DIR must not be reported as successfully inspected"
    );
    let stderr = String::from_utf8(output.stderr).expect("stderr is UTF-8");
    assert!(
        stderr.contains("failed to read page directory section") && stderr.contains("crc mismatch"),
        "expected the typed PAGE_DIR corruption text on stderr, got: {stderr}"
    );
    assert!(!stderr.contains("panicked"), "inspector panicked: {stderr}");
}

/// Runs `rlog inspect` on `bytes` and asserts a non-zero exit with no panic,
/// returning `stderr`.
fn inspect_stderr_err(bytes: &[u8], tag: &str) -> String {
    let path = temp_path(tag);
    std::fs::write(&path, bytes).expect("writes object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);
    assert!(
        !output.status.success(),
        "expected ravel-cli rlog inspect ({tag}) to fail"
    );
    let stderr = String::from_utf8(output.stderr).expect("stderr is UTF-8");
    assert!(!stderr.contains("panicked"), "inspector panicked: {stderr}");
    stderr
}

/// Re-encodes `good`'s `PAGE_DIR` after `mutate` and appends it with a valid
/// section CRC so post-CRC validation checks run against the modified directory.
fn rewrite_page_dir(
    good: &[u8],
    mutate: impl FnOnce(&mut ravel_logseg::page_dir::PageDir),
) -> Vec<u8> {
    use ravel_logseg::footer::{self, kind};
    use ravel_logseg::page_dir::PageDir;

    let mut f = footer::open(good).expect("known-good object opens");
    let desc = f.section(kind::PAGE_DIR).expect("PAGE_DIR section");
    let raw =
        ravel_logseg::read_section(good, desc, &RlogConfig::default()).expect("read PAGE_DIR");
    let mut dir = PageDir::decode(&raw).expect("decode PAGE_DIR");
    mutate(&mut dir);
    let encoded = dir.encode();

    let n = good.len();
    let footer_len = u32::from_le_bytes(good[n - 16..n - 12].try_into().expect("4 bytes")) as usize;
    let footer_start = n - 16 - footer_len;
    let mut out = good[..footer_start].to_vec();
    out.extend_from_slice(&encoded);

    let pd = f
        .sections
        .iter_mut()
        .find(|s| s.kind == kind::PAGE_DIR)
        .expect("PAGE_DIR descriptor");
    pd.offset = footer_start as u64;
    pd.len = encoded.len() as u64;
    pd.uncomp_len = encoded.len() as u64;
    pd.comp = footer::COMP_NONE;
    pd.crc32c = crc32c::crc32c(&encoded);
    footer::write_footer_and_trailer(&mut out, &f);
    out
}

/// A PAGE_DIR carrying a row-group dictionary page on a non-string column
/// (`code`, column_id 10, `i64`) passes decode and extent checks, then fails
/// `validate_dict_columns` just as `RlogReader` does.
#[test]
fn non_string_dict_column_in_page_dir_prints_typed_error_not_panic() {
    use ravel_logseg::encoding::Enc;
    use ravel_logseg::page_dir::PageEntry;

    let bad = rewrite_page_dir(&build_object(), |dir| {
        let group = &mut dir.groups[0];
        let block_count = group.block_count;
        let code_chunk = group
            .chunks
            .iter_mut()
            .find(|c| c.column_id == 10)
            .expect("column 10 (code) chunk");
        code_chunk.offset = 0;
        code_chunk.pages = vec![
            PageEntry {
                block: block_count,
                enc: Enc::DictPage,
                comp: 0,
                len: 0,
                uncomp_len: 0,
                crc32c: 0,
            },
            PageEntry {
                block: 0,
                enc: Enc::DictIds,
                comp: 0,
                len: 0,
                uncomp_len: 0,
                crc32c: 0,
            },
        ];
    });

    let stderr = inspect_stderr_err(&bad, "bad-page-dir-dict");
    assert!(
        stderr.contains("failed to validate page directory")
            && stderr.contains("is not a string column"),
        "expected typed dict-column validation error on stderr, got: {stderr}"
    );
}

/// A PAGE_DIR whose block count disagrees with `SKIP_IDX` fails with a typed
/// error rather than printing partial geometry.
#[test]
fn page_dir_block_count_mismatch_prints_typed_error_not_panic() {
    let bad = rewrite_page_dir(&build_object(), |dir| {
        let group = &mut dir.groups[0];
        group.block_count = 1;
        for chunk in &mut group.chunks {
            chunk.pages.retain(|p| p.block == 0);
        }
        group.chunks.retain(|c| !c.pages.is_empty());
    });

    let stderr = inspect_stderr_err(&bad, "bad-page-dir-blocks");
    assert!(
        stderr.contains("page directory covers 1 blocks but skip index has 2"),
        "expected block-count mismatch error on stderr, got: {stderr}"
    );
}

/// A PAGE_DIR chunk extent pointing past `BLOCKS` fails `validate_extents`
/// with a typed error.
#[test]
fn page_dir_extent_past_blocks_prints_typed_error_not_panic() {
    let good = build_object();
    let blocks_len = ravel_logseg::footer::open(&good)
        .expect("opens")
        .section(ravel_logseg::footer::kind::BLOCKS)
        .expect("BLOCKS")
        .len;
    let bad = rewrite_page_dir(&good, |dir| {
        dir.groups[0].chunks[0].offset = blocks_len + 1;
    });

    let stderr = inspect_stderr_err(&bad, "bad-page-dir-extent");
    assert!(
        stderr.contains("failed to validate page directory")
            && stderr.contains("past BLOCKS length"),
        "expected extent-overflow error on stderr, got: {stderr}"
    );
}

/// Regenerates `tests/fixtures/rlog_inspect.txt` after a deliberate format
/// change recorded in an ADR or an ADR amendment (never for an internal
/// refactor). Run explicitly:
///   cargo test -p ravel-cli --test rlog_inspect -- --ignored capture
#[test]
#[ignore = "regenerates a golden fixture; run explicitly, never in CI"]
fn capture_rlog_inspect_fixture() {
    let path = temp_path("capture");
    std::fs::write(&path, build_object()).expect("writes object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);
    assert!(output.status.success());
    std::fs::write(
        PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/rlog_inspect.txt"
        )),
        output.stdout,
    )
    .expect("writes fixture");
}
