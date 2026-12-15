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

/// Load `pq` into `tenant` on `store` under [`LOAD_MAPPING`], returning the
/// load's result and the data objects it added as sorted sizes.
async fn try_load(
    store: &Arc<dyn ObjectStoreBackend>,
    pq: &Path,
    tenant: &str,
) -> (Result<load::LoadReport, load::LoadError>, Vec<u64>) {
    let before = data_object_keys(store.as_ref()).await;
    let now_ns = BASE_NS + 10 * ONE_SEC_NS;
    let result = load::load(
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
    .await;
    let after = data_object_keys(store.as_ref()).await;
    let mut sizes: Vec<u64> = after.difference(&before).map(|(_, size)| *size).collect();
    sizes.sort_unstable();
    (result, sizes)
}

/// Load `pq` into `tenant` on `store`, export it, and return the export and
/// the data objects the load added as sorted sizes.
async fn load_and_export(
    store: &Arc<dyn ObjectStoreBackend>,
    dir: &Path,
    pq: &Path,
    tenant: &str,
) -> (RecordBatch, Vec<u64>, load::LoadReport) {
    let now_ns = BASE_NS + 10 * ONE_SEC_NS;
    let (result, sizes) = try_load(store, pq, tenant).await;
    let report = result.expect("load succeeds");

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

/// The `(start, length)` byte range of `column`'s chunk in each row group, from
/// the footer.
fn chunk_ranges(pq: &Path, column: &str) -> Vec<(usize, usize)> {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let reader = SerializedFileReader::new(std::fs::File::open(pq).expect("open")).expect("footer");
    reader
        .metadata()
        .row_groups()
        .iter()
        .map(|rg| {
            let chunk = rg
                .columns()
                .iter()
                .find(|c| c.column_path().string() == column)
                .expect("column chunk");
            let (start, len) = chunk.byte_range();
            (start as usize, len as usize)
        })
        .collect()
}

/// Overwrite `len_cap` bytes (at most) from the start of each range with 0xFF.
fn smash(pq: &Path, ranges: &[(usize, usize)], len_cap: usize) {
    let mut bytes = std::fs::read(pq).expect("read file");
    for &(start, len) in ranges {
        for b in &mut bytes[start..start + len.min(len_cap)] {
            *b = 0xFF;
        }
    }
    std::fs::write(pq, bytes).expect("write file");
}

/// A column the mapping does not name that has a corrupt chunk is never read,
/// so the load succeeds and writes what the clean file writes. The same damage
/// to a mapped column fails the load with the Parquet read error.
#[tokio::test]
async fn a_corrupt_unmapped_chunk_is_not_read_and_a_corrupt_mapped_one_fails() {
    let dir = tempfile::tempdir().expect("tempdir");
    let clean = dir.path().join("clean.parquet");
    let bad_unmapped = dir.path().join("bad_unmapped.parquet");
    let bad_mapped = dir.path().join("bad_mapped.parquet");
    write_fixture(&clean, true);
    std::fs::copy(&clean, &bad_unmapped).expect("copy");
    std::fs::copy(&clean, &bad_mapped).expect("copy");

    let pad = chunk_ranges(&clean, "pad");
    assert_eq!(pad.len(), ROWS / 2, "one chunk per row group");
    smash(&bad_unmapped, &pad, usize::MAX);
    let svc = chunk_ranges(&clean, "svc");
    smash(&bad_mapped, &svc, 16);

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let (c_rows, c_sizes, _) = load_and_export(&store, dir.path(), &clean, "tenant-c").await;
    let (u_rows, u_sizes, u_report) =
        load_and_export(&store, dir.path(), &bad_unmapped, "tenant-u").await;
    assert_eq!(
        (u_report.input_columns_total, u_report.input_columns_read),
        (7, 4)
    );
    assert_eq!(u_rows, c_rows, "the exported rows are equal");
    assert_eq!(u_sizes, c_sizes, "the same objects, by size");

    let (failed, _) = try_load(&store, &bad_mapped, "tenant-m").await;
    let err = failed.expect_err("a corrupt mapped chunk fails the load");
    assert!(
        err.to_string().contains("failed to read Parquet batch"),
        "{err}"
    );
}

/// A file with no row groups yields no batch: the load succeeds, writes
/// nothing, and the summary says no column was read.
#[test]
fn a_file_with_no_row_groups_reports_no_columns_read() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pq = dir.path().join("empty.parquet");
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("ts", arrow::datatypes::DataType::Int64, false),
        arrow::datatypes::Field::new("body", arrow::datatypes::DataType::Utf8, false),
        arrow::datatypes::Field::new("pad", arrow::datatypes::DataType::Int64, false),
    ]));
    let file = std::fs::File::create(&pq).expect("create");
    ArrowWriter::try_new(file, schema, None)
        .expect("writer")
        .close()
        .expect("close");
    let mapping = dir.path().join("load.mapping.toml");
    std::fs::write(
        &mapping,
        "ts_column = \"ts\"\nts_unit = \"nanos\"\nbody_column = \"body\"\n",
    )
    .expect("write mapping");
    let out = cli_load(&pq, &mapping);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        stdout.matches("  input_columns_total : 3\n").count(),
        1,
        "{stdout}"
    );
    assert_eq!(
        stdout
            .matches("  input_columns_read  : none (no row groups)\n")
            .count(),
        1,
        "{stdout}"
    );
}

const SPANS_LOAD_MAPPING: &str = r#"
[spans]
trace_id_column = "trace_id"
span_id_column = "span_id"
name_column = "name"
start_ts_column = "start_ns"
start_ts_unit = "nanos"
end_ts_column = "end_ns"
end_ts_unit = "nanos"
attrs_map_column = "attrs"

[[spans.attribute]]
key = "http.method"
column = "method"
type = "str"
"#;

fn bin_col(vals: Vec<Vec<u8>>) -> ArrayRef {
    let refs: Vec<&[u8]> = vals.iter().map(Vec::as_slice).collect();
    Arc::new(arrow::array::BinaryArray::from(refs))
}

/// Write `mapped` in order, with an unmapped column before, between and after
/// them when `wide`: `pad<i>` goes in front of every `pad_before` position.
fn write_columns(path: &Path, mapped: Vec<(&str, ArrayRef)>, wide: bool) {
    let mut cols: Vec<(String, ArrayRef)> = Vec::new();
    let pad = |i: usize| (format!("pad{i}"), i64_col((0..ROWS as i64).collect()));
    let last = mapped.len();
    for (i, (name, array)) in mapped.into_iter().enumerate() {
        if wide && i % 2 == 0 {
            cols.push(pad(i));
        }
        cols.push((name.to_string(), array));
    }
    if wide {
        cols.push(pad(last));
    }
    let batch = RecordBatch::try_from_iter(cols).expect("batch");
    let file = std::fs::File::create(path).expect("create parquet");
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props)).expect("arrow writer");
    writer.write(&batch).expect("write batch");
    writer.close().expect("close writer");
}

fn spans_columns() -> Vec<(&'static str, ArrayRef)> {
    let ts = |off: i64| {
        i64_col(
            (0..ROWS as i64)
                .map(|k| BASE_NS + k * ONE_SEC_NS + off)
                .collect(),
        )
    };
    vec![
        (
            "trace_id",
            bin_col((0..ROWS as u8).map(|k| vec![k + 1; 16]).collect()),
        ),
        (
            "span_id",
            bin_col((0..ROWS as u8).map(|k| vec![k + 1; 8]).collect()),
        ),
        ("name", str_col(&["a", "b", "a", "c", "b", "a"])),
        ("start_ns", ts(0)),
        ("end_ns", ts(5_000_000)),
        (
            "method",
            str_col(&["GET", "PUT", "GET", "GET", "PUT", "GET"]),
        ),
        (
            "attrs",
            one_entry_map_col("zone", &["z1", "z2", "z3", "z4", "z5", "z6"]),
        ),
    ]
}

/// Object sizes a load added, as the logs test compares them.
async fn added_sizes(
    store: &Arc<dyn ObjectStoreBackend>,
    before: &BTreeSet<(String, u64)>,
) -> Vec<u64> {
    let after = data_object_keys(store.as_ref()).await;
    let mut sizes: Vec<u64> = after.difference(before).map(|(_, size)| *size).collect();
    sizes.sort_unstable();
    sizes
}

/// A spans file with unmapped columns before, between and after the mapped
/// ones loads to the same exported rows and the same objects as the file that
/// holds the mapped columns alone, `attrs_map_column` included.
///
/// Prove-the-test: dropping `attrs_map_column` from `SpansMapping::
/// source_columns` makes the wide load fail with `mapped column "attrs" is not
/// present in the Parquet file`, which is the expected shape: the projected
/// batch lacks the column the load still reads.
#[tokio::test]
async fn unmapped_columns_change_nothing_a_spans_load_writes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wide = dir.path().join("wide.parquet");
    let narrow = dir.path().join("narrow.parquet");
    write_columns(&wide, spans_columns(), true);
    write_columns(&narrow, spans_columns(), false);
    let mapping = load::parse_spans_mapping(SPANS_LOAD_MAPPING).expect("spans mapping");
    let now_ns = BASE_NS + 10 * ONE_SEC_NS;

    let mut results = Vec::new();
    for (pq, label) in [(&wide, "wide"), (&narrow, "narrow")] {
        let tenant = "acme";
        // A store of its own per file: object sizes depend on what the store
        // already holds, so the two loads start from the same empty state.
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let before = data_object_keys(store.as_ref()).await;
        let report = load::load_spans(
            Arc::clone(&store),
            pq,
            tenant,
            &mapping,
            1,
            4,
            0,
            1,
            1,
            1,
            None,
            now_ns,
            Arc::new(FixedClock(now_ns)),
        )
        .await
        .expect("spans load succeeds");
        let sizes = added_sizes(&store, &before).await;
        let out = dir.path().join(format!("{label}.export.parquet"));
        let exported = export::export_spans(
            Arc::clone(&store),
            StoreSelection::explicit(StoreKind::Memory),
            tenant,
            BASE_NS,
            now_ns,
            &mapping,
            &out,
            1,
            None,
            now_ns,
            &export::BloomColumns::Default,
        )
        .await
        .expect("spans export succeeds");
        assert_eq!(exported.rows_written, ROWS as u64, "{tenant}: every span");
        results.push((read_export(&out), sizes, report));
    }
    let (n_rows, n_sizes, n_report) = results.pop().expect("narrow");
    let (w_rows, w_sizes, w_report) = results.pop().expect("wide");
    assert_eq!(
        (w_report.input_columns_total, w_report.input_columns_read),
        (12, 7)
    );
    assert_eq!(
        (n_report.input_columns_total, n_report.input_columns_read),
        (7, 7)
    );
    assert_eq!(w_rows, n_rows, "the exported rows are equal");
    let zones = w_rows
        .column_by_name("attrs")
        .expect("attrs column")
        .as_any()
        .downcast_ref::<arrow::array::MapArray>()
        .expect("attrs is a map")
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("string values")
        .iter()
        .flatten()
        .collect::<BTreeSet<_>>();
    assert_eq!(
        zones,
        BTreeSet::from(["z1", "z2", "z3", "z4", "z5", "z6"]),
        "the attrs map reached the records"
    );
    assert!(!w_sizes.is_empty(), "the load wrote data objects");
    assert_eq!(w_sizes, n_sizes, "the same objects, by size");
}

const METRICS_LOAD_MAPPING: &str = r#"
[metrics]
name = "req_duration_seconds"
value_column = "bucket_count"
ts_column = "ts"
ts_unit = "nanos"

[[metrics.label]]
name = "job"
column = "svc"

[metrics.histogram]
le_column = "le"
sum_column = "sum"
count_column = "count"
"#;

/// Reads the stored histogram series back as scalar rows.
const METRICS_EXPORT_MAPPING: &str = r#"
[metrics]
name_column = "name"
value_column = "value"
ts_column = "ts"
ts_unit = "nanos"

[[metrics.label]]
name = "job"
column = "job"

[[metrics.label]]
name = "le"
column = "le"
"#;

fn f64_col(vals: Vec<f64>) -> ArrayRef {
    Arc::new(arrow::array::Float64Array::from(vals))
}

fn metrics_columns() -> Vec<(&'static str, ArrayRef)> {
    // Two data points of three rows each, one per `svc`.
    vec![
        (
            "ts",
            i64_col(
                [
                    BASE_NS,
                    BASE_NS,
                    BASE_NS,
                    BASE_NS + ONE_SEC_NS,
                    BASE_NS + ONE_SEC_NS,
                    BASE_NS + ONE_SEC_NS,
                ]
                .to_vec(),
            ),
        ),
        ("le", f64_col(vec![0.1, 1.0, 10.0, 0.1, 1.0, 10.0])),
        ("bucket_count", f64_col(vec![2.0, 3.0, 1.0, 4.0, 0.0, 2.0])),
        ("sum", f64_col(vec![12.5, 12.5, 12.5, 3.25, 3.25, 3.25])),
        ("count", i64_col(vec![7, 7, 7, 6, 6, 6])),
        ("svc", str_col(&["api", "api", "api", "web", "web", "web"])),
    ]
}

/// A classic-histogram file with unmapped columns before, between and after the
/// mapped ones loads to the same exported series and the same objects as the
/// file that holds the mapped columns alone.
///
/// Prove-the-test: dropping `sum_column` from `MetricsMapping::source_columns`
/// makes the wide load fail with `mapped column "sum" is not present in the
/// Parquet file`, which is the expected shape.
#[tokio::test]
async fn unmapped_columns_change_nothing_a_histogram_metrics_load_writes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wide = dir.path().join("wide.parquet");
    let narrow = dir.path().join("narrow.parquet");
    write_columns(&wide, metrics_columns(), true);
    write_columns(&narrow, metrics_columns(), false);
    let mapping = load::parse_metrics_mapping(METRICS_LOAD_MAPPING).expect("metrics mapping");
    let export_mapping =
        load::parse_metrics_mapping(METRICS_EXPORT_MAPPING).expect("export mapping");
    let now_ns = BASE_NS + 10 * ONE_SEC_NS;

    let mut results = Vec::new();
    for (pq, label) in [(&wide, "wide"), (&narrow, "narrow")] {
        let tenant = "acme";
        // A store of its own per file: object sizes depend on what the store
        // already holds, so the two loads start from the same empty state.
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let before = data_object_keys(store.as_ref()).await;
        let report = load::load_metrics(
            Arc::clone(&store),
            pq,
            tenant,
            &mapping,
            1,
            4,
            0,
            1,
            1,
            1,
            None,
            now_ns,
            Arc::new(FixedClock(now_ns)),
        )
        .await
        .expect("metrics load succeeds");
        let sizes = added_sizes(&store, &before).await;
        let out = dir.path().join(format!("{label}.export.parquet"));
        let exported = export::export_metrics(
            Arc::clone(&store),
            StoreSelection::explicit(StoreKind::Memory),
            tenant,
            BASE_NS,
            now_ns,
            &export_mapping,
            &out,
            1,
            None,
            now_ns,
            &export::BloomColumns::Default,
        )
        .await
        .expect("metrics export succeeds");
        // Per data point: 3 finite buckets + the +Inf bucket + _sum + _count.
        assert_eq!(exported.rows_written, 12, "{tenant}: every sample");
        results.push((read_export(&out), sizes, report));
    }
    let (n_rows, n_sizes, n_report) = results.pop().expect("narrow");
    let (w_rows, w_sizes, w_report) = results.pop().expect("wide");
    assert_eq!(
        (w_report.input_columns_total, w_report.input_columns_read),
        (10, 6)
    );
    assert_eq!(
        (n_report.input_columns_total, n_report.input_columns_read),
        (6, 6)
    );
    assert_eq!(w_report.histogram_points_exploded, 2);
    assert_eq!(w_report.points_written, n_report.points_written);
    assert_eq!(w_rows, n_rows, "the exported rows are equal");
    assert_eq!(w_rows.num_rows(), 12);
    assert!(!w_sizes.is_empty(), "the load wrote data objects");
    assert_eq!(w_sizes, n_sizes, "the same objects, by size");
}
