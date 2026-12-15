use super::*;
use crate::load::test_support::*;

/// A `ChunkReader` over the input bytes that counts Parquet footer parses.
///
/// Every metadata parse issues exactly one `get_read` at `len - 8`: that
/// eight-byte footer tail carries the metadata length and the `PAR1` magic,
/// and `parse_metadata` reads it before anything else (parquet
/// `file::metadata::reader`). A data-page reader built from already-parsed
/// metadata (`new_with_metadata`) never touches that tail. Counting reads at
/// that offset therefore counts footer parses and nothing else.
struct CountingReader {
    inner: bytes::Bytes,
    footer_reads: Arc<std::sync::atomic::AtomicUsize>,
}

impl parquet::file::reader::Length for CountingReader {
    fn len(&self) -> u64 {
        self.inner.len() as u64
    }
}

impl parquet::file::reader::ChunkReader for CountingReader {
    type T = <bytes::Bytes as parquet::file::reader::ChunkReader>::T;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        if start == self.inner.len() as u64 - parquet::file::FOOTER_SIZE as u64 {
            self.footer_reads
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        parquet::file::reader::ChunkReader::get_read(&self.inner, start)
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<bytes::Bytes> {
        parquet::file::reader::ChunkReader::get_bytes(&self.inner, start, length)
    }
}

/// An [`InputReaders`] that hands out [`CountingReader`]s over the same file
/// bytes, all sharing one footer-parse counter. Every `open` (the initial
/// metadata read plus each stride cursor's data reader) increments the same
/// counter, so `footer_reads` is the total footer parses for the whole load
/// setup.
struct CountingInput {
    bytes: bytes::Bytes,
    footer_reads: Arc<std::sync::atomic::AtomicUsize>,
}

impl CountingInput {
    fn new(pq: &Path) -> Self {
        let bytes = bytes::Bytes::from(std::fs::read(pq).expect("read fixture bytes"));
        Self {
            bytes,
            footer_reads: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    fn footer_reads(&self) -> usize {
        self.footer_reads.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl InputReaders for CountingInput {
    type Reader = CountingReader;

    fn open(&self) -> Result<CountingReader, LoadError> {
        Ok(CountingReader {
            inner: self.bytes.clone(),
            footer_reads: Arc::clone(&self.footer_reads),
        })
    }
}

/// A Parquet fixture forced to `groups` row groups (one row each), so a load
/// over it opens one stride cursor per row group. Returns the temp dir (kept
/// alive), the path, and a mapping that reads the string column as a resource
/// attribute.
fn multi_row_group_fixture(groups: usize) -> (tempfile::TempDir, std::path::PathBuf, Mapping) {
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    let dir = tempfile::tempdir().expect("tempdir");
    let pq = dir.path().join("groups.parquet");
    let ts: Vec<i64> = (0..groups as i64).map(|k| NOW_NS + k).collect();
    let svc: Vec<&str> = (0..groups).map(|k| ["api", "web"][k % 2]).collect();
    let b = batch(vec![("ts", i64_col(ts)), ("svc", str_col(svc))]);
    let file = std::fs::File::create(&pq).expect("create parquet");
    // One row per row group: `groups` rows written with a max group size of 1
    // flush a fresh row group each row.
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1))
        .build();
    let mut w = ArrowWriter::try_new(file, b.schema(), Some(props)).expect("arrow writer");
    w.write(&b).expect("write batch");
    w.close().expect("close writer");

    let mut m = base_mapping();
    m.resource_attributes = vec![attr("service.name", "svc", ColType::Str)];
    (dir, pq, m)
}

/// The footer's batch estimate is the bytes per row times `--batch-rows`, and
/// times the file's row count when `--batch-rows` exceeds it: no batch can
/// hold more rows than the file has.
///
/// Prove-the-test: multiply by `batch_rows` alone in `footer_batch_bytes`
/// and the over-long batch's estimate is 1,000,000 / 8 times the file's.
#[test]
fn footer_batch_bytes_caps_the_batch_at_the_files_rows() {
    let (_dir, pq, _m) = multi_row_group_fixture(8);
    let metadata = read_input_metadata(&FileInput { path: &pq }).expect("read metadata");
    let groups = metadata.metadata().row_groups();
    let bytes: u64 = groups.iter().map(|rg| rg.total_byte_size() as u64).sum();
    let per_row = bytes.div_ceil(8);
    assert!(per_row > 0);
    assert_eq!(footer_batch_bytes(&metadata, 4), 4 * per_row);
    assert_eq!(footer_batch_bytes(&metadata, 8), 8 * per_row);
    assert_eq!(
        footer_batch_bytes(&metadata, 1_000_000),
        8 * per_row,
        "a batch holds at most the file's 8 rows"
    );
}

/// The load setup parses the input's Parquet footer exactly once, no matter
/// how many stride cursors it opens.
///
/// The counter is the footer-tail read (`CountingReader`). The fixture has 8
/// row groups and the load requests 8 read cursors, so
/// `resolve_read_cursors` gives one cursor per row group; every one of them
/// takes the shared `ArrowReaderMetadata` through the `new_with_metadata`
/// builder line in `open_stride_cursors`, which is what holds the count to
/// exactly one. Flip that builder to `try_new`/`try_new_with_options` and
/// the count becomes `cursors + 1`; stop sharing the metadata with
/// `row_group_row_counts` and `load_reader_schema` too and it becomes
/// `cursors + 2`.
#[test]
fn load_setup_parses_the_footer_once() {
    const GROUPS: usize = 8;
    let (_dir, pq, m) = multi_row_group_fixture(GROUPS);
    let source = CountingInput::new(&pq);

    // The exact setup sequence `run_load` runs, driven through the counting
    // input instead of a file on disk.
    let metadata = read_input_metadata(&source).expect("read metadata");
    let row_group_lens = row_group_row_counts(&metadata);
    assert_eq!(
        row_group_lens.len(),
        GROUPS,
        "the fixture is forced to one row group per row"
    );
    let cursor_count = resolve_read_cursors(Some(8), 4, row_group_lens.len());
    assert_eq!(
        cursor_count, GROUPS,
        "8 requested cursors over 8 row groups gives 8 cursors"
    );
    let cursors = open_stride_cursors(
        &source,
        &metadata,
        &row_group_lens,
        cursor_count,
        1024,
        1024,
        &m.source_columns(),
    )
    .expect("cursors");
    assert_eq!(cursors.len(), GROUPS, "one cursor per row group");

    assert_eq!(
        source.footer_reads(),
        1,
        "the whole load setup parses the footer exactly once; before #773 it \
             parsed cursors + 2 = {} times",
        cursor_count + 2
    );
}

/// #773: sharing the parsed footer changes nothing the load writes. The same
/// fixture loaded through the (changed) stride-cursor path produces the exact
/// same rows, objects, and columnar batches it did before.
#[tokio::test]
async fn shared_footer_load_output_is_unchanged() {
    use ravel_object_store::memory::MemoryStore;

    const GROUPS: usize = 8;
    let (_dir, pq, m) = multi_row_group_fixture(GROUPS);

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let report = load(
        Arc::clone(&store),
        &pq,
        "acme",
        &m,
        4,
        1,
        Some(8),
        1,
        NOW_NS,
        Arc::new(FixedClock(NOW_NS)),
    )
    .await
    .expect("load succeeds");

    // Exact figures, pre-registered from the fixture shape: 8 rows, and with
    // batch_rows == 1 one columnar batch (hence one RLOG object) per row.
    assert_eq!(report.rows_processed, GROUPS as u64, "every row is written");
    assert_eq!(
        report.columnar_batches_built, GROUPS as u64,
        "batch_rows == 1 builds one columnar batch per row"
    );
    assert_eq!(
        report.objects_written(),
        GROUPS,
        "one shard flush per batch is one object per row"
    );
}

/// The encoding of every DATA page recorded for `column`'s chunk in each row
/// group of `pq`, read out of the footer's page encoding statistics. Used to
/// prove whether the writer dictionary-encoded a column or fell back to
/// plain, rather than assuming it: the chunk-level `encodings` list shows
/// `RLE_DICTIONARY` in both cases, since a fallback keeps the pages it wrote
/// before overflowing.
fn data_page_encodings(pq: &Path, column: &str) -> Vec<Vec<parquet::basic::Encoding>> {
    let f = std::fs::File::open(pq).expect("open parquet");
    let builder = ParquetRecordBatchReaderBuilder::try_new(f).expect("reader builder");
    let md = builder.metadata();
    let leaf = md
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .position(|c| c.path().parts().len() == 1 && c.path().parts()[0] == *column)
        .expect("column is a top-level leaf");
    md.row_groups()
        .iter()
        .map(|rg| {
            rg.column(leaf)
                .page_encoding_stats_mask()
                .expect("the footer records page encoding statistics")
                .encodings()
                .collect()
        })
        .collect()
}

/// #660: a plain `StringArray` with repeated values, written by
/// `ArrowWriter` (which dictionary-encodes `BYTE_ARRAY` by default), now
/// comes back through the loader's reader as a `Dictionary` and is read in
/// place through it. Since #2625 the loader attaches no `StrColumnDict`: the
/// column stores one typed cell per row holding the file's distinct set.
///
/// This deliberately flips #605's expectation. Before the loader supplied a
/// reader schema, the embedded Arrow schema said Utf8, arrow-rs fused the
/// Parquet dictionary away, and the column took the plain per-row path;
/// that is exactly what the `loader_schema = false` half still shows, and it
/// is what the whole test asserted before this change. Its red form is the
/// `assert_eq!` on `on.column(cat_idx).data_type()`: against the pre-#660
/// reader it reads `Utf8` where `Dictionary(Int32, Utf8)` is expected.
///
/// Prove-the-test: confirmed by making `load_reader_schema` return `None`
/// unconditionally, which is exactly the pre-#660 reader. That assertion
/// tripped with `left: Utf8, right: Dictionary(Int32, Utf8)`.
#[test]
fn repeated_value_string_column_is_read_as_a_dictionary_and_attaches_none() {
    const ROWS: usize = 1_000;
    const DISTINCT: usize = 3;
    let values = ["alpha", "beta", "gamma"];

    let ts: Vec<i64> = (0..ROWS as i64).map(|i| NOW_NS + i).collect();
    let cat: Vec<&str> = (0..ROWS).map(|i| values[i % DISTINCT]).collect();
    let b = batch(vec![("ts", i64_col(ts)), ("cat", str_col(cat))]);
    let (_dir, pq) = write_parquet(&b);

    // The premise: the writer really did dictionary-encode every data page.
    let encodings = data_page_encodings(&pq, "cat");
    assert_eq!(encodings.len(), 1, "one row group");
    assert!(
        !encodings[0].is_empty() && encodings[0].iter().copied().all(is_dictionary_encoding),
        "the writer dictionary-encoded every data page of `cat`: {:?}",
        encodings[0]
    );

    let mut m = base_mapping();
    m.attributes = vec![attr("cat", "cat", ColType::Str)];

    let on = read_parquet(&pq, true);
    let cat_idx = on.schema().index_of("cat").expect("cat present");
    assert_eq!(
        on.column(cat_idx).data_type(),
        &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        "the loader's reader yields the file's dictionary for a repeated-value string column"
    );

    let col_on = assert_paths_match(&on, &m);
    assert_eq!(col_on.num_rows, ROWS, "every row is built");
    let cat_col = col_on
        .dyn_columns
        .iter()
        .find(|c| c.name == "cat")
        .expect("cat column");
    assert!(
        col_on.dyn_col_dicts.is_empty(),
        "the columnar build attaches no StrColumnDict"
    );
    assert_eq!(cat_col.cells.len(), ROWS, "one stored cell per present row");
    let distinct: std::collections::BTreeSet<&[u8]> = (0..ROWS)
        .filter_map(|i| cat_col.cells.bytes_at(i))
        .collect();
    assert_eq!(
        distinct.len(),
        DISTINCT,
        "the cells hold exactly the 3 distinct values"
    );

    // The pre-#660 reader on the same file, for contrast: Utf8, plain path.
    let off = read_parquet(&pq, false);
    assert!(
        matches!(off.column(cat_idx).data_type(), DataType::Utf8),
        "plain inference fuses the Parquet dictionary away"
    );
    let col_off = assert_paths_match(&off, &m);
    assert_eq!(
        col_off, col_on,
        "the plain read builds the same batch as the dictionary read"
    );
}

/// #660: a unique-per-row string column is left Utf8 and takes the plain
/// path. Its dictionary outgrows the writer's default 1 MiB dictionary page
/// limit, so the writer falls back to plain encoding, and the loader's rule
/// preserves only an encoding the file carries -- it never forces one.
///
/// The fallback is read out of the footer here rather than assumed: if a
/// future writer default kept the column dictionary-encoded, the first
/// assertion fails instead of the test silently proving nothing.
///
/// Prove-the-test: confirmed by making `chunk_is_dictionary_encoded` return
/// `true` unconditionally, the shape of the mistake this guards against. The
/// `load_reader_schema(&pq).is_none()` assertion tripped.
#[test]
fn unique_per_row_string_column_stays_plain() {
    const ROWS: usize = 8_000;

    let ts: Vec<i64> = (0..ROWS as i64).map(|i| NOW_NS + i).collect();
    // ~256 bytes per value, so the dictionary passes 1 MiB well before the
    // last row and the writer falls back.
    let owned: Vec<String> = (0..ROWS).map(|i| format!("{i:0>256}")).collect();
    let uniq: Vec<&str> = owned.iter().map(String::as_str).collect();
    let b = batch(vec![("ts", i64_col(ts)), ("uniq", str_col(uniq))]);
    let (_dir, pq) = write_parquet(&b);

    let encodings = data_page_encodings(&pq, "uniq");
    assert_eq!(encodings.len(), 1, "one row group");
    assert!(
        encodings[0].iter().any(|e| !is_dictionary_encoding(*e)),
        "the writer's dictionary overflowed and it fell back to plain data pages: {:?}",
        encodings[0]
    );

    // The derivation leaves the column alone, so no schema is supplied at
    // all for this file.
    assert!(
        reader_schema_for(&pq).is_none(),
        "no column qualifies, so the loader opens the reader with default options"
    );

    let on = read_parquet(&pq, true);
    let idx = on.schema().index_of("uniq").expect("uniq present");
    assert!(
        matches!(on.column(idx).data_type(), DataType::Utf8),
        "a column the file does not dictionary-encode stays Utf8"
    );

    let mut m = base_mapping();
    m.attributes = vec![attr("uniq", "uniq", ColType::Str)];
    let col = build_columnar_or_panic(&on, &m);
    assert_eq!(col.num_rows, ROWS, "every row is built");
    assert!(
        col.dyn_col_dicts.is_empty(),
        "no StrColumnDict is built for a plain column"
    );
}

/// #660: the rule is scoped to string columns. `ArrowWriter`
/// dictionary-encodes a low-cardinality `Int64` column too, and that column
/// must keep the type the reader infers.
#[test]
fn dictionary_encoded_non_string_column_keeps_its_type() {
    const ROWS: usize = 1_000;
    const DISTINCT: i64 = 4;

    let ts: Vec<i64> = (0..ROWS as i64).map(|i| NOW_NS + i).collect();
    let nums: Vec<i64> = (0..ROWS as i64).map(|i| i % DISTINCT).collect();
    let cat: Vec<&str> = (0..ROWS).map(|i| ["a", "b"][i % 2]).collect();
    let b = batch(vec![
        ("ts", i64_col(ts)),
        ("num", i64_col(nums)),
        ("cat", str_col(cat)),
    ]);
    let (_dir, pq) = write_parquet(&b);

    // The premise: the Int64 column really is dictionary encoded in the file.
    let encodings = data_page_encodings(&pq, "num");
    assert_eq!(encodings.len(), 1, "one row group");
    assert!(
        !encodings[0].is_empty() && encodings[0].iter().copied().all(is_dictionary_encoding),
        "the writer dictionary-encoded every data page of `num`: {:?}",
        encodings[0]
    );

    // A schema IS supplied (the string column qualifies), so this proves the
    // rule skipped `num` rather than that it never ran.
    let schema =
        reader_schema_for(&pq).expect("the string column qualifies, so a schema is supplied");
    assert_eq!(
        schema
            .field_with_name("num")
            .expect("num field")
            .data_type(),
        &DataType::Int64,
        "a dictionary-encoded non-string column keeps its inferred type"
    );
    assert_eq!(
        schema
            .field_with_name("cat")
            .expect("cat field")
            .data_type(),
        &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        "the string column beside it is retyped"
    );
    assert_eq!(
        schema.field_with_name("ts").expect("ts field").data_type(),
        &DataType::Int64,
        "the ts column keeps its inferred type"
    );

    let on = read_parquet(&pq, true);
    assert_eq!(
        on.column(on.schema().index_of("num").expect("num present"))
            .data_type(),
        &DataType::Int64,
        "the Int64 column is read back as Int64"
    );
    assert_eq!(on.num_rows(), ROWS, "every row is read back");
}

/// Rows in [`six_column_fixture`], two per row group.
const SIX_ROWS: usize = 6;

/// The root columns of [`six_column_fixture`], in file order.
const SIX_COLUMNS: [&str; 6] = ["ts", "pad", "body", "other_map", "attrs", "tail"];

/// A `Map<Utf8, Utf8>` column with one `(key, value)` entry per row.
fn one_entry_map_col(key: &str, values: &[&str]) -> ArrayRef {
    use arrow::array::{MapBuilder, StringBuilder};
    let mut b = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for v in values {
        b.keys().append_value(key);
        b.values().append_value(v);
        b.append(true).expect("append map");
    }
    Arc::new(b.finish())
}

/// A six-column Parquet file in three row groups of two rows. Mapped by
/// [`six_column_mapping`]: `ts`, the dictionary-encoded string `body` and the
/// map `attrs`. Unmapped: `pad`, between `ts` and `body`; `other_map`, a
/// second map, between `body` and `attrs`; and `tail`.
fn six_column_fixture() -> (tempfile::TempDir, std::path::PathBuf) {
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    let dir = tempfile::tempdir().expect("tempdir");
    let pq = dir.path().join("six.parquet");
    let pods = ["pod-a", "pod-b", "pod-a", "pod-c", "pod-b", "pod-a"];
    let b = batch(vec![
        (
            "ts",
            i64_col((0..SIX_ROWS as i64).map(|k| NOW_NS + k).collect()),
        ),
        ("pad", i64_col((100..100 + SIX_ROWS as i64).collect())),
        (
            "body",
            str_col(vec!["login", "logout", "login", "login", "logout", "login"]),
        ),
        (
            "other_map",
            one_entry_map_col("zone", &["z1", "z2", "z3", "z4", "z5", "z6"]),
        ),
        ("attrs", one_entry_map_col("k8s.pod.name", &pods)),
        ("tail", str_col(vec!["t0", "t1", "t2", "t3", "t4", "t5"])),
    ]);
    let file = std::fs::File::create(&pq).expect("create parquet");
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let mut w = ArrowWriter::try_new(file, b.schema(), Some(props)).expect("arrow writer");
    w.write(&b).expect("write batch");
    w.close().expect("close writer");
    (dir, pq)
}

/// The logs mapping over [`six_column_fixture`]'s three mapped columns.
fn six_column_mapping() -> Mapping {
    let mut m = base_mapping();
    m.body_column = Some("body".to_string());
    let mut pod = attr("k8s.pod.name", "attrs", ColType::Str);
    pod.map_key = Some("k8s.pod.name".to_string());
    m.resource_attributes = vec![pod];
    m
}

fn field_names(b: &RecordBatch) -> Vec<String> {
    b.schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

/// Every row of `pq` in one batch, read with the loader's reader schema and
/// no projection.
fn read_whole_file(pq: &Path) -> RecordBatch {
    let metadata = read_input_metadata(&FileInput { path: pq }).expect("read metadata");
    let options = match load_reader_schema(&metadata) {
        Some(schema) => ArrowReaderOptions::new().with_schema(schema),
        None => ArrowReaderOptions::new(),
    };
    let f = std::fs::File::open(pq).expect("open parquet");
    let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(f, options)
        .expect("reader builder")
        .build()
        .expect("reader");
    let batches: Vec<RecordBatch> = reader.map(|b| b.expect("read batch")).collect();
    let schema = batches.first().expect("a batch").schema();
    arrow::compute::concat_batches(&schema, &batches).expect("concat")
}

/// Open `k` stride cursors over `pq` for `columns` and drain each one:
/// `(partition_base, its batches)` per cursor.
fn drain_cursors(pq: &Path, k: usize, columns: &[String]) -> Vec<(u64, Vec<RecordBatch>)> {
    let input = FileInput { path: pq };
    let metadata = read_input_metadata(&input).expect("read metadata");
    let row_group_lens = row_group_row_counts(&metadata);
    let cursors =
        open_stride_cursors(&input, &metadata, &row_group_lens, k, 4, 4, columns).expect("cursors");
    assert_eq!(cursors.len(), k, "{k} cursors opened");
    cursors
        .into_iter()
        .map(|c| {
            let batches = c
                .reader
                .map(|r| r.map(|b| b.expect("read batch")).collect())
                .unwrap_or_default();
            (c.partition_base, batches)
        })
        .collect()
}

/// Issue #5199: a cursor opened for the mapping's source columns decodes
/// those columns and no other, in file order, with the reader schema's
/// dictionary type and the map's children intact, and every cell equal to an
/// unprojected read.
///
/// Prove-the-test: `ProjectionMask::leaves` in place of `roots` in
/// `open_stride_cursors` selects `other_map`'s value leaf as the third
/// column; dropping the reader schema when a projection is set reads `body`
/// as `Utf8`.
#[test]
fn stride_cursors_decode_only_the_mapped_columns() {
    let (_dir, pq) = six_column_fixture();
    let m = six_column_mapping();
    let columns = m.source_columns();
    let reference = read_whole_file(&pq);
    assert_eq!(reference.num_rows(), SIX_ROWS);
    assert_eq!(
        field_names(&reference),
        SIX_COLUMNS,
        "the unprojected read holds all six columns"
    );
    let dict = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    assert_eq!(
        reference
            .schema()
            .field_with_name("body")
            .expect("body")
            .data_type(),
        &dict,
        "the fixture's body column reaches the loader as a dictionary"
    );
    // A name the file lacks: the reader decodes every column.
    let unprojected_set: Vec<String> = vec!["absent".to_string()];

    for k in [1usize, 2] {
        let projected = drain_cursors(&pq, k, &columns);
        let unprojected = drain_cursors(&pq, k, &unprojected_set);
        assert_eq!(
            projected.iter().map(|(base, _)| *base).collect::<Vec<_>>(),
            unprojected
                .iter()
                .map(|(base, _)| *base)
                .collect::<Vec<_>>(),
            "k={k}: each cursor's partition_base matches the unprojected open"
        );
        let mut total_rows = 0;
        for (base, batches) in &projected {
            let mut cursor_rows = 0;
            for b in batches {
                assert_eq!(
                    field_names(b),
                    ["ts", "body", "attrs"],
                    "k={k}: the mapped columns, in file order"
                );
                assert_eq!(b.column(1).data_type(), &dict, "k={k}: body type");
                let DataType::Map(entries, _) = b.column(2).data_type() else {
                    panic!("k={k}: attrs is {:?}", b.column(2).data_type());
                };
                let DataType::Struct(children) = entries.data_type() else {
                    panic!("k={k}: map entries are {:?}", entries.data_type());
                };
                assert_eq!(
                    children
                        .iter()
                        .map(|f| f.name().as_str())
                        .collect::<Vec<_>>(),
                    ["keys", "values"],
                    "k={k}: the map keeps its key and value children"
                );
                let start = *base as usize + cursor_rows;
                let expected = reference.slice(start, b.num_rows());
                for name in ["ts", "body", "attrs"] {
                    assert_eq!(
                        b.column_by_name(name).expect("projected column").as_ref(),
                        expected
                            .column_by_name(name)
                            .expect("reference column")
                            .as_ref(),
                        "k={k}: column {name} at rows {start}.."
                    );
                }
                cursor_rows += b.num_rows();
            }
            total_rows += cursor_rows;
        }
        assert_eq!(total_rows, SIX_ROWS, "k={k}: every row is decoded once");
    }
}

/// A source column absent from the file leaves the reader unprojected, so the
/// batch carries all six columns and the mapping lookup raises its usual
/// missing-column error.
#[test]
fn a_missing_mapped_column_reads_unprojected_and_keeps_its_error() {
    let (_dir, pq) = six_column_fixture();
    let mut m = six_column_mapping();
    m.severity_text_column = Some("severity".to_string());
    let columns = m.source_columns();
    let metadata = read_input_metadata(&FileInput { path: &pq }).expect("read metadata");
    assert_eq!(projection_roots(&metadata, &columns), None);
    assert_eq!(
        InputColumns::of(&metadata, &columns),
        InputColumns { total: 6, read: 6 }
    );
    assert_eq!(
        projection_roots(&metadata, &six_column_mapping().source_columns()),
        Some(vec![4, 2, 0]),
        "attrs, body, ts: the root index of each name, in the order given"
    );

    let drained = drain_cursors(&pq, 1, &columns);
    let batches = &drained[0].1;
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        SIX_ROWS
    );
    for b in batches {
        assert_eq!(field_names(b), SIX_COLUMNS);
    }
    let Err(err) = ColumnIndex::locate(&batches[0], &m) else {
        panic!("severity is not in the file");
    };
    assert_eq!(
        err,
        "mapped column \"severity\" is not present in the Parquet file"
    );
}

/// Issue #5199: an index past the last Parquet root field is refused before it
/// reaches the projection mask, whose constructor panics on it.
///
/// Prove-the-test: replacing the `<` in `roots_within` with `<=` accepts 6 for
/// six roots.
#[test]
fn a_root_index_past_the_parquet_roots_is_refused() {
    assert_eq!(roots_within(vec![4, 2, 0], 6), Some(vec![4, 2, 0]));
    assert_eq!(roots_within(vec![5], 6), Some(vec![5]));
    assert_eq!(roots_within(vec![0, 6], 6), None);
    assert_eq!(roots_within(vec![7], 6), None);
    assert_eq!(roots_within(vec![0], 0), None);
    assert_eq!(roots_within(Vec::new(), 0), Some(Vec::new()));
}

/// Issue #5199: a file with no row groups yields no batch, so the load decodes
/// no column and the count says so, whatever the mapping names.
#[test]
fn a_file_with_no_row_groups_reads_no_columns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pq = dir.path().join("empty.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("pad", DataType::Int64, false),
    ]));
    let file = std::fs::File::create(&pq).expect("create");
    parquet::arrow::ArrowWriter::try_new(file, schema, None)
        .expect("writer")
        .close()
        .expect("close");
    let metadata = read_input_metadata(&FileInput { path: &pq }).expect("read metadata");
    assert_eq!(metadata.metadata().num_row_groups(), 0);
    assert_eq!(
        InputColumns::of(&metadata, &["ts".to_string()]),
        InputColumns { total: 2, read: 0 }
    );
    assert_eq!(
        InputColumns::of(&metadata, &["absent".to_string()]),
        InputColumns { total: 2, read: 0 }
    );
}

/// A Parquet file whose columns are `names` in file order, three `Int64`
/// rows each: only the projected column names matter to the tests below.
fn int_columns_file(dir: &Path, names: &[&str]) -> std::path::PathBuf {
    let pq = dir.join("columns.parquet");
    let batch = RecordBatch::try_from_iter(names.iter().map(|n| {
        (
            n.to_string(),
            Arc::new(arrow::array::Int64Array::from(vec![1i64, 2, 3])) as ArrayRef,
        )
    }))
    .expect("batch");
    let file = std::fs::File::create(&pq).expect("create");
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).expect("writer");
    writer.write(&batch).expect("write");
    writer.close().expect("close");
    pq
}

/// The column names of the first batch a one-cursor read of `pq` yields for
/// `columns`.
fn projected_names(pq: &Path, columns: &[String]) -> Vec<String> {
    let drained = drain_cursors(pq, 1, columns);
    let batches = &drained[0].1;
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        3,
        "every row is decoded"
    );
    field_names(&batches[0])
}

/// Issue #5199: the spans projection holds exactly the columns the mapping
/// reads, `attrs_map_column` included, with unmapped columns before, between
/// and after them.
///
/// Prove-the-test: leaving `attrs_map_column` out of `SpansMapping::
/// source_columns` (the `.chain(self.attrs_map_column.iter())` line) drops
/// `attrs` from the list asserted here.
#[test]
fn the_spans_projection_holds_the_mapped_columns_and_the_attrs_map() {
    let m = crate::load::parse_spans_mapping(
        r#"
[spans]
trace_id_column = "trace_id"
span_id_column = "span_id"
parent_span_id_column = "parent"
name_column = "name"
start_ts_column = "start_ns"
start_ts_unit = "nanos"
end_ts_column = "end_ns"
end_ts_unit = "nanos"
status_code_column = "code"
status_message_column = "message"
attrs_map_column = "attrs"

[[spans.resource_attribute]]
key = "service.name"
column = "svc"
type = "str"

[[spans.attribute]]
key = "http.method"
column = "method"
type = "str"
"#,
    )
    .expect("spans mapping");
    let dir = tempfile::tempdir().expect("tempdir");
    let pq = int_columns_file(
        dir.path(),
        &[
            "pad0", "trace_id", "span_id", "pad1", "parent", "name", "start_ns", "pad2", "end_ns",
            "code", "message", "svc", "pad3", "method", "attrs", "pad4",
        ],
    );
    assert_eq!(
        projected_names(&pq, &m.source_columns()),
        [
            "trace_id", "span_id", "parent", "name", "start_ns", "end_ns", "code", "message",
            "svc", "method", "attrs"
        ]
    );
}

/// Issue #5199: the metrics projection holds exactly the columns the mapping
/// reads, the three histogram columns included.
///
/// Prove-the-test: leaving `sum_column` out of `MetricsMapping::
/// source_columns` (the `[&h.le_column, &h.sum_column, &h.count_column]` line)
/// drops `sum` from the list asserted here.
#[test]
fn the_metrics_projection_holds_the_mapped_and_histogram_columns() {
    let m = crate::load::parse_metrics_mapping(
        r#"
[metrics]
name_column = "metric"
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
"#,
    )
    .expect("metrics mapping");
    let dir = tempfile::tempdir().expect("tempdir");
    let pq = int_columns_file(
        dir.path(),
        &[
            "pad0",
            "metric",
            "ts",
            "pad1",
            "le",
            "bucket_count",
            "pad2",
            "sum",
            "count",
            "svc",
            "pad3",
        ],
    );
    assert_eq!(
        projected_names(&pq, &m.source_columns()),
        ["metric", "ts", "le", "bucket_count", "sum", "count", "svc"]
    );
}
