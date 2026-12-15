//! `ravel-cli load --parquet` decodes only the columns its mapping names
//! (issue #5199). Unmapped columns change neither what the load writes nor
//! what it reports beyond the two input-column lines.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, MapBuilder, StringArray, StringBuilder};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::properties::WriterProperties;

use ravel_cli::export;
use ravel_cli::load;
use ravel_cli::store::{StoreKind, StoreSelection};
use ravel_ingest::Clock;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, list_all};

const BASE_NS: i64 = 1_700_000_000_000_000_000; // 2023-11-14T22:13:20Z
const ONE_SEC_NS: i64 = 1_000_000_000;
const ROWS: usize = 6;

struct FixedClock(i64);
impl Clock for FixedClock {
    fn now_ns(&self) -> i64 {
        self.0
    }
}

/// A `Map<Utf8, Utf8>` column with one `(key, value)` entry per row.
fn one_entry_map_col(key: &str, values: &[&str]) -> ArrayRef {
    let mut b = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for v in values {
        b.keys().append_value(key);
        b.values().append_value(v);
        b.append(true).expect("append map");
    }
    Arc::new(b.finish())
}

fn i64_col(vals: Vec<i64>) -> ArrayRef {
    Arc::new(Int64Array::from(vals))
}

fn str_col(vals: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(vals.to_vec()))
}

/// The mapped columns, in file order: `ts`, the low-cardinality string `body`
/// (dictionary encoded by the default writer), the string `svc` and the map
/// `attrs`.
fn mapped_columns() -> Vec<(&'static str, ArrayRef)> {
    vec![
        (
            "ts",
            i64_col((0..ROWS as i64).map(|k| BASE_NS + k * ONE_SEC_NS).collect()),
        ),
        (
            "body",
            str_col(&["login", "logout", "login", "login", "logout", "login"]),
        ),
        ("svc", str_col(&["api", "api", "web", "api", "web", "web"])),
        (
            "attrs",
            one_entry_map_col(
                "k8s.pod.name",
                &["pod-a", "pod-b", "pod-a", "pod-c", "pod-b", "pod-a"],
            ),
        ),
    ]
}

/// File W: the mapped columns with unmapped ones around and between them,
/// a second map among them. File N: the mapped columns alone. Same rows.
fn write_fixture(path: &Path, wide: bool) {
    let mut cols = mapped_columns();
    if wide {
        cols.insert(1, ("pad", i64_col((100..100 + ROWS as i64).collect())));
        cols.insert(
            3,
            (
                "other_map",
                one_entry_map_col("zone", &["z1", "z2", "z3", "z4", "z5", "z6"]),
            ),
        );
        cols.push(("tail", str_col(&["t0", "t1", "t2", "t3", "t4", "t5"])));
    }
    let batch = RecordBatch::try_from_iter(cols.into_iter().map(|(n, a)| (n.to_string(), a)))
        .expect("batch");
    let file = std::fs::File::create(path).expect("create parquet");
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props)).expect("arrow writer");
    writer.write(&batch).expect("write batch");
    writer.close().expect("close writer");
}

const LOAD_MAPPING: &str = r#"
ts_column = "ts"
ts_unit = "nanos"
body_column = "body"

[[resource_attribute]]
key = "service.name"
column = "svc"
type = "str"

[[resource_attribute]]
key = "k8s.pod.name"
column = "attrs"
map_key = "k8s.pod.name"
type = "str"
"#;

/// Export refuses a `map_key` entry, so the export reads the pod back into a
/// column of its own.
const EXPORT_MAPPING: &str = r#"
ts_column = "ts"
ts_unit = "nanos"
body_column = "body"

[[resource_attribute]]
key = "service.name"
column = "svc"
type = "str"

[[resource_attribute]]
key = "k8s.pod.name"
column = "pod"
type = "str"
"#;

async fn data_object_keys(store: &dyn ObjectStoreBackend) -> BTreeSet<(String, u64)> {
    list_all(store, "")
        .await
        .expect("list")
        .into_iter()
        .filter(|o| o.key.contains("/l0/"))
        .map(|o| (o.key, o.size))
        .collect()
}

fn read_export(path: &Path) -> RecordBatch {
    let file = std::fs::File::open(path).expect("open export");
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .expect("reader builder")
        .build()
        .expect("reader");
    let batches: Vec<RecordBatch> = reader.map(|b| b.expect("read batch")).collect();
    let schema = batches.first().expect("a batch").schema();
    arrow::compute::concat_batches(&schema, &batches).expect("concat")
}

/// Load `pq` into `tenant` on `store`, export it, and return the export and
/// the data objects the load added as sorted sizes.
async fn load_and_export(
    store: &Arc<dyn ObjectStoreBackend>,
    dir: &Path,
    pq: &Path,
    tenant: &str,
) -> (RecordBatch, Vec<u64>, load::LoadReport) {
    let before = data_object_keys(store.as_ref()).await;
    let now_ns = BASE_NS + 10 * ONE_SEC_NS;
    let report = load::load(
        Arc::clone(store),
        pq,
        tenant,
        &load::parse_mapping(LOAD_MAPPING).expect("load mapping"),
        1,
        4,
        None,
        1,
        now_ns,
        Arc::new(FixedClock(now_ns)),
    )
    .await
    .expect("load succeeds");
    let after = data_object_keys(store.as_ref()).await;
    let mut sizes: Vec<u64> = after.difference(&before).map(|(_, size)| *size).collect();
    sizes.sort_unstable();

    let out = dir.join(format!("{tenant}.export.parquet"));
    let exported = export::export_logs(
        Arc::clone(store),
        StoreSelection::explicit(StoreKind::Memory),
        tenant,
        BASE_NS,
        now_ns,
        &load::parse_mapping(EXPORT_MAPPING).expect("export mapping"),
        &out,
        1,
        None,
        now_ns,
        &export::BloomColumns::Default,
    )
    .await
    .expect("export succeeds");
    assert_eq!(exported.rows_written, ROWS as u64, "{tenant}: every row");
    (read_export(&out), sizes, report)
}

/// Differential: a file with unmapped columns loads to the same records as
/// the same rows with the mapped columns alone. The writer id is random per
/// load, so the objects are compared by count and size, not byte for byte.
#[tokio::test]
async fn unmapped_columns_change_nothing_the_load_writes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wide = dir.path().join("wide.parquet");
    let narrow = dir.path().join("narrow.parquet");
    write_fixture(&wide, true);
    write_fixture(&narrow, false);
    let dict = arrow::datatypes::DataType::Dictionary(
        Box::new(arrow::datatypes::DataType::Int32),
        Box::new(arrow::datatypes::DataType::Utf8),
    );
    let reader_schema = load::reader_schema_for_path(&wide)
        .expect("reader schema")
        .expect("the body column is preserved as a dictionary");
    assert_eq!(
        reader_schema
            .field_with_name("body")
            .expect("body")
            .data_type(),
        &dict
    );

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let (w_rows, w_sizes, w_report) = load_and_export(&store, dir.path(), &wide, "tenant-w").await;
    let (n_rows, n_sizes, n_report) =
        load_and_export(&store, dir.path(), &narrow, "tenant-n").await;

    assert_eq!(
        (w_report.input_columns_total, w_report.input_columns_read),
        (7, 4)
    );
    assert_eq!(
        (n_report.input_columns_total, n_report.input_columns_read),
        (4, 4)
    );
    assert_eq!(w_rows, n_rows, "the exported rows are equal");
    let pods = w_rows
        .column_by_name("pod")
        .expect("pod column")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("pod is Utf8")
        .iter()
        .flatten()
        .collect::<BTreeSet<_>>();
    assert_eq!(
        pods,
        BTreeSet::from(["pod-a", "pod-b", "pod-c"]),
        "the map_key attribute reached the records"
    );
    assert!(!w_sizes.is_empty(), "the load wrote data objects");
    assert_eq!(w_sizes, n_sizes, "the same objects, by size");
}

/// `ravel-cli load` of `pq` with `mapping` against its own `--store memory`.
fn cli_load(pq: &Path, mapping: &Path) -> std::process::Output {
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_ravel-cli"));
    for (key, _) in std::env::vars() {
        if key.starts_with("RAVEL_") {
            cmd.env_remove(key);
        }
    }
    cmd.args([
        "--store",
        "memory",
        "--tenant-hash-unkeyed",
        "load",
        "--parquet",
    ])
    .arg(pq)
    .args(["--tenant", "acme", "--mapping"])
    .arg(mapping)
    .args(["--shards", "1", "--batch-rows", "4"])
    .output()
    .expect("ravel-cli runs")
}

/// The binary's summary reports the file's root columns and the ones it
/// decoded: seven and four for file W under the load mapping.
#[test]
fn the_load_summary_reports_input_columns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pq = dir.path().join("wide.parquet");
    let mapping = dir.path().join("load.mapping.toml");
    write_fixture(&pq, true);
    std::fs::write(&mapping, LOAD_MAPPING).expect("write mapping");
    let out = cli_load(&pq, &mapping);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        stdout.matches("  input_columns_total : 7\n").count(),
        1,
        "{stdout}"
    );
    assert_eq!(
        stdout.matches("  input_columns_read  : 4\n").count(),
        1,
        "{stdout}"
    );
}

/// A mapping naming a column the file lacks fails with the existing
/// missing-column error.
#[test]
fn a_missing_mapped_column_fails_the_cli_load_with_its_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pq = dir.path().join("wide.parquet");
    let mapping = dir.path().join("missing.mapping.toml");
    write_fixture(&pq, true);
    std::fs::write(
        &mapping,
        format!(
            "{LOAD_MAPPING}\n[[attribute]]\nkey = \"region\"\ncolumn = \"region\"\ntype = \"str\"\n"
        ),
    )
    .expect("write mapping");
    let out = cli_load(&pq, &mapping);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    assert!(
        stderr.contains("mapped column \"region\" is not present in the Parquet file"),
        "{stderr}"
    );
}
