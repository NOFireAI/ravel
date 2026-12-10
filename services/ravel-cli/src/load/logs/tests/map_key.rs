//! `map_key` (issue #5016, ADR-5008): a logs attribute read out of one entry
//! of a `Map<Utf8, Utf8>` column, so a mapping can carry per-pod stream
//! identity.

use super::*;
use arrow::array::{MapBuilder, StringBuilder, StringDictionaryBuilder};

const SVC: &str = "api";

/// One row of the fixture's `ResourceAttributes` column: `None` is a null
/// map, `Some(entries)` a map holding `entries` in order (a `None` value is a
/// null value).
type MapRow<'a> = Option<Vec<(&'a str, Option<&'a str>)>>;

fn map_col(rows: &[MapRow<'_>]) -> ArrayRef {
    let mut b = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for row in rows {
        match row {
            None => b.append(false).expect("append null map"),
            Some(entries) => {
                for (k, v) in entries {
                    b.keys().append_value(k);
                    b.values().append_option(*v);
                }
                b.append(true).expect("append map");
            }
        }
    }
    Arc::new(b.finish())
}

/// The fixture rows, one map each. One service, two pods, a row whose map
/// lacks `k8s.pod.name`, a null map, and a null value under the key.
fn fixture_rows() -> Vec<MapRow<'static>> {
    vec![
        Some(vec![
            ("service.name", Some("ignored")),
            ("k8s.pod.name", Some("pod-a")),
        ]),
        Some(vec![("other", Some("x")), ("k8s.pod.name", Some("pod-b"))]),
        Some(vec![("k8s.namespace.name", Some("prod"))]),
        None,
        Some(vec![("k8s.pod.name", None)]),
        Some(vec![("k8s.pod.name", Some("pod-a"))]),
    ]
}

/// The pod each fixture row's stream carries, in row order.
const EXPECTED_POD: [Option<&str>; 6] = [
    Some("pod-a"),
    Some("pod-b"),
    None,
    None,
    None,
    Some("pod-a"),
];

fn fixture_batch() -> RecordBatch {
    let rows = fixture_rows();
    let n = rows.len();
    batch(vec![
        (
            "ts",
            i64_col((0..n as i64).map(|i| NOW_NS - 1_000 + i).collect()),
        ),
        ("ServiceName", str_col(vec![SVC; n])),
        ("ResourceAttributes", map_col(&rows)),
    ])
}

const MAPPING: &str = "ts_column = \"ts\"\nts_unit = \"nanos\"\n\n\
     [[resource_attribute]]\nkey = \"service.name\"\ncolumn = \"ServiceName\"\ntype = \"str\"\n\n\
     [[resource_attribute]]\nkey = \"k8s.pod.name\"\ncolumn = \"ResourceAttributes\"\n\
     map_key = \"k8s.pod.name\"\ntype = \"str\"\n\n\
     [[attribute]]\nkey = \"pod\"\ncolumn = \"ResourceAttributes\"\n\
     map_key = \"k8s.pod.name\"\ntype = \"str\"\n";

fn resource(pod: Option<&str>) -> Vec<(String, AttrValue)> {
    let mut r = vec![("service.name".to_string(), AttrValue::Str(SVC.to_string()))];
    if let Some(pod) = pod {
        r.push(("k8s.pod.name".to_string(), AttrValue::Str(pod.to_string())));
    }
    r
}

fn expected_id(pod: Option<&str>) -> LogStreamId {
    log_stream_id(&resource(pod), "", "", &[])
}

/// Every record in `store`, keyed by its timestamp.
async fn records_by_ts(
    store: &dyn ObjectStoreBackend,
) -> std::collections::BTreeMap<i64, ravel_logseg::LogRecord> {
    use ravel_logseg::{Predicate, RlogConfig, RlogReader};
    use ravel_object_store::GetRange;

    let mut out = std::collections::BTreeMap::new();
    for (key, _) in list_data_objects(store).await {
        let got = store.get(&key, GetRange::Full).await.expect("get object");
        let reader = RlogReader::new(got.data.as_ref(), &RlogConfig::default()).expect("open");
        let (rows, _stats) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
        for r in rows {
            assert!(out.insert(r.ts_ns, r).is_none(), "one record per ts");
        }
    }
    out
}

async fn load_path(pq: &Path, m: &Mapping, path: LoadPath) -> Arc<dyn ObjectStoreBackend> {
    load_cut(pq, m, path, 10_000, 0)
        .await
        .expect("load succeeds")
}

/// A load of `pq` through `path` that reads `batch_rows` rows per batch and
/// skips the first `skip_rows`.
async fn load_cut(
    pq: &Path,
    m: &Mapping,
    path: LoadPath,
    batch_rows: usize,
    skip_rows: u64,
) -> Result<Arc<dyn ObjectStoreBackend>, LoadError> {
    use ravel_object_store::memory::MemoryStore;
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    load_instrumented(
        Arc::clone(&store),
        pq,
        "acme",
        m,
        4,
        batch_rows,
        skip_rows,
        None,
        1,
        DEFAULT_MAX_INFLIGHT_FLUSHES,
        DEFAULT_DECODE_QUEUE_BATCHES,
        PER_BATCH_TARGET_BYTES,
        None,
        NOW_NS,
        Arc::new(FixedClock(NOW_NS)),
        path,
        None,
        None,
    )
    .await?;
    Ok(store)
}

#[tokio::test]
async fn load_map_key_resource_attribute_splits_streams() {
    let m = parse_mapping(MAPPING).expect("valid mapping");
    let (_dir, pq) = write_parquet(&fixture_batch());

    let row_store = load_path(&pq, &m, LoadPath::Row).await;
    let col_store = load_path(&pq, &m, LoadPath::Columnar).await;
    let row = records_by_ts(row_store.as_ref()).await;
    let col = records_by_ts(col_store.as_ref()).await;

    // (b) the two paths store the same records for the same file.
    assert_eq!(row.len(), EXPECTED_POD.len(), "every row loaded");
    assert_eq!(row, col, "row and columnar paths store the same records");

    for (i, (ts, rec)) in row.iter().enumerate() {
        let pod = EXPECTED_POD[i];
        // (a) and (c): each row's stream is log_stream_id over service.name
        // plus the pod its map holds, or over service.name alone.
        assert_eq!(
            rec.stream_id,
            expected_id(pod),
            "row {i} (ts {ts}) stream id"
        );
        assert_eq!(
            rec.stream_attrs,
            ravel_logseg::stream_attrs_bytes(&resource(pod), "", "", &[]),
            "row {i} stream attrs"
        );
        // The [[attribute]] entry reads the same map key into the record.
        let want_attrs: Vec<(String, AttrValue)> = pod
            .map(|p| vec![("pod".to_string(), AttrValue::Str(p.to_string()))])
            .unwrap_or_default();
        assert_eq!(rec.attrs, want_attrs, "row {i} record attrs");
    }

    let ids: std::collections::BTreeSet<LogStreamId> = row.values().map(|r| r.stream_id).collect();
    let want: std::collections::BTreeSet<LogStreamId> = [
        expected_id(Some("pod-a")),
        expected_id(Some("pod-b")),
        expected_id(None),
    ]
    .into_iter()
    .collect();
    assert_eq!(ids, want, "two pods of one service are two streams");
    assert_ne!(expected_id(Some("pod-a")), expected_id(Some("pod-b")));

    // The in-memory builders agree byte for byte on the batch the loader
    // reads.
    assert_paths_match(&read_parquet(&pq, true), &m);
}

#[tokio::test]
async fn map_key_on_a_non_map_column_is_refused_naming_column_and_type() {
    let toml = "ts_column = \"ts\"\nts_unit = \"nanos\"\n\n\
         [[resource_attribute]]\nkey = \"k8s.pod.name\"\ncolumn = \"ServiceName\"\n\
         map_key = \"k8s.pod.name\"\ntype = \"str\"\n";
    let m = parse_mapping(toml).expect("valid mapping");
    let b = fixture_batch();
    let err = match ColumnIndex::locate(&b, &m) {
        Ok(_) => panic!("a map_key on a Utf8 column must be refused"),
        Err(e) => e,
    };
    assert!(err.contains("\"ServiceName\""), "names the column: {err}");
    assert!(
        err.ends_with("but its Arrow type is Utf8"),
        "names the column's own Arrow type: {err}"
    );

    // And through a real load.
    let (_dir, pq) = write_parquet(&b);
    let store: Arc<dyn ObjectStoreBackend> =
        Arc::new(ravel_object_store::memory::MemoryStore::new());
    let err = load(
        store,
        &pq,
        "acme",
        &m,
        4,
        10_000,
        None,
        1,
        NOW_NS,
        Arc::new(FixedClock(NOW_NS)),
    )
    .await
    .expect_err("the load is refused")
    .to_string();
    // The loader reads the Parquet column back dictionary-encoded, and the
    // refusal names that type, not the map type it wanted.
    assert!(
        err.contains("\"ServiceName\"")
            && err.ends_with("but its Arrow type is Dictionary(Int32, Utf8)"),
        "load error names the column and its type: {err}"
    );
}

#[test]
fn map_key_on_a_map_with_non_string_values_is_refused() {
    use arrow::array::Int64Builder;
    let mut b = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    b.keys().append_value("k8s.pod.name");
    b.values().append_value(1);
    b.append(true).expect("append");
    let rb = batch(vec![
        ("ts", i64_col(vec![NOW_NS])),
        ("ResourceAttributes", Arc::new(b.finish()) as ArrayRef),
    ]);
    let m = parse_mapping(
        MAPPING
            .replace("ServiceName", "ResourceAttributes")
            .as_str(),
    )
    .expect("valid mapping");
    let err = match ColumnIndex::locate(&rb, &m) {
        Ok(_) => panic!("a Map<Utf8, Int64> must be refused"),
        Err(e) => e,
    };
    assert!(
        err.contains("\"ResourceAttributes\"") && err.contains("Int64"),
        "names the column and its type: {err}"
    );
}

#[test]
fn map_key_with_a_non_str_type_is_refused() {
    for (list, ty) in [("resource_attribute", "i64"), ("attribute", "bytes")] {
        for doc in [
            format!(
                "ts_column = \"ts\"\nts_unit = \"nanos\"\n\n[[{list}]]\nkey = \"pod.n\"\n\
                 column = \"ResourceAttributes\"\nmap_key = \"n\"\ntype = \"{ty}\"\n"
            ),
            format!(
                "[logs]\nts_column = \"ts\"\nts_unit = \"nanos\"\n\n[[logs.{list}]]\n\
                 key = \"pod.n\"\ncolumn = \"ResourceAttributes\"\nmap_key = \"n\"\n\
                 type = \"{ty}\"\n"
            ),
        ] {
            let err = parse_mapping(&doc)
                .expect_err("map_key with a non-str type is refused")
                .to_string();
            assert!(err.contains("\"pod.n\""), "names the entry's key: {err}");
            assert!(err.contains(ty) && err.contains("map_key"), "{err}");
        }
    }
}

#[test]
fn map_key_in_a_spans_mapping_is_refused_by_name() {
    let doc = "[spans]\ntrace_id_column = \"t\"\nspan_id_column = \"s\"\nname_column = \"n\"\n\
         start_ts_column = \"a\"\nstart_ts_unit = \"nanos\"\nend_ts_column = \"b\"\n\
         end_ts_unit = \"nanos\"\n\n[[spans.resource_attribute]]\nkey = \"k8s.pod.name\"\n\
         column = \"ResourceAttributes\"\nmap_key = \"k8s.pod.name\"\ntype = \"str\"\n";
    let err = parse_spans_mapping(doc)
        .expect_err("spans refuse map_key")
        .to_string();
    assert!(
        err.contains("map_key") && err.contains("\"k8s.pod.name\""),
        "{err}"
    );
}

/// A mapping with no `map_key` keeps today's stream identity: the id is
/// `log_stream_id` over the scalar resource columns alone, on both paths.
#[tokio::test]
async fn mapping_without_map_key_keeps_the_scalar_stream_id() {
    let toml = "ts_column = \"ts\"\nts_unit = \"nanos\"\n\n\
         [[resource_attribute]]\nkey = \"service.name\"\ncolumn = \"ServiceName\"\ntype = \"str\"\n";
    let m = parse_mapping(toml).expect("valid mapping");
    assert!(m.resource_attributes.iter().all(|a| a.map_key.is_none()));
    let (_dir, pq) = write_parquet(&fixture_batch());
    let want = log_stream_id(
        &[("service.name".to_string(), AttrValue::Str(SVC.to_string()))],
        "",
        "",
        &[],
    );
    for path in [LoadPath::Row, LoadPath::Columnar] {
        let store = load_path(&pq, &m, path).await;
        let recs = records_by_ts(store.as_ref()).await;
        assert_eq!(recs.len(), EXPECTED_POD.len());
        assert!(
            recs.values()
                .all(|r| r.stream_id == want && r.attrs.is_empty()),
            "every row keeps the service-only stream id"
        );
    }
}

/// The other accepted shapes: `LargeUtf8` keys with dictionary-encoded
/// `Utf8` values project the same values as a plain `Map<Utf8, Utf8>`.
#[test]
fn map_key_reads_large_utf8_keys_and_dictionary_values() {
    use arrow::array::{LargeStringBuilder, StringDictionaryBuilder};
    let mut b = MapBuilder::new(
        None,
        LargeStringBuilder::new(),
        StringDictionaryBuilder::<Int32Type>::new(),
    );
    b.keys().append_value("other");
    b.values().append_value("x");
    b.keys().append_value("k8s.pod.name");
    b.values().append_value("pod-a");
    b.append(true).expect("append");
    b.append(false).expect("append null map");
    b.keys().append_value("other");
    b.values().append_value("y");
    b.append(true).expect("append");
    let arr: ArrayRef = Arc::new(b.finish());
    let got = project_map_key(&arr, "ResourceAttributes", "k8s.pod.name").expect("accepted");
    assert!(got.refusal.is_none());
    let got = got
        .values
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("a Utf8 projection");
    let got: Vec<Option<&str>> = got.iter().collect();
    assert_eq!(got, vec![Some("pod-a"), None, None]);
}

/// The fixture's records loaded through `path` with `batch_rows` rows per
/// batch.
async fn records_cut(
    pq: &Path,
    m: &Mapping,
    path: LoadPath,
    batch_rows: usize,
    skip_rows: u64,
) -> std::collections::BTreeMap<i64, ravel_logseg::LogRecord> {
    let store = load_cut(pq, m, path, batch_rows, skip_rows)
        .await
        .expect("load succeeds");
    records_by_ts(store.as_ref()).await
}

/// Assert `got` holds the fixture's expected stream and attributes for every
/// row from `first` on.
fn assert_fixture_records(
    got: &std::collections::BTreeMap<i64, ravel_logseg::LogRecord>,
    first: usize,
    what: &str,
) {
    assert_eq!(got.len(), EXPECTED_POD.len() - first, "{what}: row count");
    for (i, rec) in got.values().enumerate() {
        let pod = EXPECTED_POD[first + i];
        assert_eq!(
            rec.stream_id,
            expected_id(pod),
            "{what}: row {} stream id",
            first + i
        );
        let want_attrs: Vec<(String, AttrValue)> = pod
            .map(|p| vec![("pod".to_string(), AttrValue::Str(p.to_string()))])
            .unwrap_or_default();
        assert_eq!(rec.attrs, want_attrs, "{what}: row {} attrs", first + i);
    }
}

/// A map whose keys AND values are dictionary-encoded loads the same records
/// as the plain fixture, on both paths, after a real Parquet round trip.
#[tokio::test]
async fn load_map_key_reads_dictionary_encoded_keys() {
    let rows = fixture_rows();
    let mut b = MapBuilder::new(
        None,
        StringDictionaryBuilder::<Int32Type>::new(),
        StringDictionaryBuilder::<Int32Type>::new(),
    );
    for row in &rows {
        match row {
            None => b.append(false).expect("append null map"),
            Some(entries) => {
                for (k, v) in entries {
                    b.keys().append_value(k);
                    b.values().append_option(*v);
                }
                b.append(true).expect("append map");
            }
        }
    }
    let n = rows.len();
    let rb = batch(vec![
        (
            "ts",
            i64_col((0..n as i64).map(|i| NOW_NS - 1_000 + i).collect()),
        ),
        ("ServiceName", str_col(vec![SVC; n])),
        ("ResourceAttributes", Arc::new(b.finish()) as ArrayRef),
    ]);
    let m = parse_mapping(MAPPING).expect("valid mapping");
    let (_dir, pq) = write_parquet(&rb);

    // The loader reads the key child back dictionary-encoded, so the load
    // below exercises the dictionary key read, not a plain one.
    let read = read_parquet(&pq, true);
    let map = read
        .column_by_name("ResourceAttributes")
        .expect("map column")
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("a MapArray");
    assert!(
        matches!(map.keys().data_type(), DataType::Dictionary(_, _)),
        "keys arrive dictionary-encoded: {:?}",
        map.keys().data_type()
    );

    for path in [LoadPath::Row, LoadPath::Columnar] {
        let got = records_cut(&pq, &m, path, 10_000, 0).await;
        assert_fixture_records(&got, 0, &format!("{path:?}"));
    }
    assert_paths_match(&read, &m);
}

/// A batch cut from the fixture at every offset projects the rows it holds,
/// not the rows at the start of the map's children: a `MapArray` slice keeps
/// its parent's children and indexes them through shifted offsets.
#[test]
fn map_key_projects_a_map_sliced_at_a_non_zero_offset() {
    let arr = map_col(&fixture_rows());
    for start in 1..arr.len() {
        let sliced = arr.slice(start, arr.len() - start);
        let first = sliced
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("a MapArray")
            .value_offsets()[0];
        assert!(first > 0, "slice at {start} starts inside the children");
        let got = project_map_key(&sliced, "ResourceAttributes", "k8s.pod.name").expect("accepted");
        assert!(got.refusal.is_none());
        let got = got
            .values
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("a Utf8 projection");
        let got: Vec<Option<&str>> = got.iter().collect();
        assert_eq!(got, EXPECTED_POD[start..].to_vec(), "slice at {start}");
    }

    // Both in-memory build paths read a sliced batch's records.
    let m = parse_mapping(MAPPING).expect("valid mapping");
    let sliced = fixture_batch().slice(1, 4);
    let records = row_records(&sliced, &m);
    let pods: Vec<Option<String>> = records
        .iter()
        .map(|r| {
            r.attrs
                .iter()
                .find(|(k, _)| k == "pod")
                .map(|(_, v)| match v {
                    AttrValue::Str(s) => s.clone(),
                    other => panic!("pod is a string, got {other:?}"),
                })
        })
        .collect();
    let want: Vec<Option<String>> = EXPECTED_POD[1..5]
        .iter()
        .map(|p| p.map(str::to_string))
        .collect();
    assert_eq!(pods, want, "the row path reads the slice's own rows");
    assert_paths_match(&sliced, &m);
}

/// Cutting the file into batches smaller than its row count, so batch
/// boundaries fall between maps, stores the same stream ids and attributes
/// as a single-batch load, on both paths. A `--skip-rows` resume cuts the
/// first batch at a non-zero offset inside the loader itself.
#[tokio::test]
async fn load_map_key_across_batches_matches_a_single_batch_load() {
    let m = parse_mapping(MAPPING).expect("valid mapping");
    let (_dir, pq) = write_parquet(&fixture_batch());
    let single = records_cut(&pq, &m, LoadPath::Columnar, 10_000, 0).await;
    assert_fixture_records(&single, 0, "single batch");
    for path in [LoadPath::Row, LoadPath::Columnar] {
        for batch_rows in [1, 2, 4] {
            let got = records_cut(&pq, &m, path, batch_rows, 0).await;
            assert_eq!(got, single, "{path:?} with batch_rows {batch_rows}");
        }
        let resumed = records_cut(&pq, &m, path, 4, 1).await;
        let want: std::collections::BTreeMap<_, _> = single
            .iter()
            .skip(1)
            .map(|(k, v)| (*k, v.clone()))
            .collect();
        assert_eq!(resumed, want, "{path:?} resumed at row 1");
        assert_fixture_records(&resumed, 1, "resumed");
    }
}

/// A map whose key child is dictionary-encoded and whose dictionary holds a
/// null slot, so a valid key index can name a null key: the shape a Parquet
/// map reader hands the loader from a file whose key column is OPTIONAL.
fn null_key_map(rows: &[Vec<(Option<&str>, Option<&str>)>]) -> ArrayRef {
    use arrow::array::{ArrayData, DictionaryArray, Int32Array};
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::Fields;

    let entries: Vec<&(Option<&str>, Option<&str>)> = rows.iter().flatten().collect();
    let mut slots: Vec<Option<&str>> = Vec::new();
    let key_indices: Vec<i32> = entries
        .iter()
        .map(|(k, _)| {
            let at = slots.iter().position(|s| s == k).unwrap_or_else(|| {
                slots.push(*k);
                slots.len() - 1
            });
            at as i32
        })
        .collect();
    let keys = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(key_indices),
        Arc::new(StringArray::from(slots)),
    )
    .expect("key dictionary");
    let values = StringArray::from(entries.iter().map(|(_, v)| *v).collect::<Vec<_>>());
    let mut offsets = vec![0i32];
    for row in rows {
        offsets.push(offsets[offsets.len() - 1] + row.len() as i32);
    }
    let fields = Fields::from(vec![
        Field::new("keys", keys.data_type().clone(), false),
        Field::new("values", DataType::Utf8, true),
    ]);
    let entries = ArrayData::builder(DataType::Struct(fields.clone()))
        .len(entries.len())
        .add_child_data(keys.to_data())
        .add_child_data(values.to_data())
        .build()
        .expect("entries struct");
    let map = ArrayData::builder(DataType::Map(
        Arc::new(Field::new("entries", DataType::Struct(fields), false)),
        false,
    ))
    .len(rows.len())
    .add_buffer(
        OffsetBuffer::<i32>::new(offsets.into())
            .into_inner()
            .into_inner(),
    )
    .add_child_data(entries)
    .build()
    .expect("map array");
    Arc::new(MapArray::from(map))
}

/// The refusal both paths give a batch whose map at `row` is refused: a
/// load error at the file-absolute row, naming the column and the key.
fn assert_row_refused(err: LoadError, row: u64, phrase: &str, what: &str) {
    match err {
        LoadError::RowRejected {
            row: got, reason, ..
        } => {
            assert_eq!(got, row, "{what}: the refused row");
            assert!(
                reason.contains("\"ResourceAttributes\"") && reason.contains("\"k8s.pod.name\""),
                "{what}: names the column and the key: {reason}"
            );
            assert!(reason.contains(phrase), "{what}: {reason}");
        }
        other => panic!("{what}: expected a row rejection, got {other:?}"),
    }
}

/// A map that holds `map_key` twice is refused at its row, naming the column,
/// the key and the row, on both paths and whether or not the two values
/// agree. The row sits in the second batch, so the row named is the file's.
#[tokio::test]
async fn load_map_key_refuses_a_repeated_key() {
    let m = parse_mapping(MAPPING).expect("valid mapping");
    for (label, second) in [("same value", "pod-b"), ("other value", "pod-z")] {
        let mut rows = fixture_rows();
        rows[3] = Some(vec![
            ("k8s.pod.name", Some("pod-b")),
            ("other", Some("x")),
            ("k8s.pod.name", Some(second)),
        ]);
        let n = rows.len();
        let rb = batch(vec![
            (
                "ts",
                i64_col((0..n as i64).map(|i| NOW_NS - 1_000 + i).collect()),
            ),
            ("ServiceName", str_col(vec![SVC; n])),
            ("ResourceAttributes", map_col(&rows)),
        ]);
        let (_dir, pq) = write_parquet(&rb);
        for path in [LoadPath::Row, LoadPath::Columnar] {
            for batch_rows in [2, 10_000] {
                let err = match load_cut(&pq, &m, path, batch_rows, 0).await {
                    Ok(_) => panic!("{label}, {path:?}: a repeated map_key must be refused"),
                    Err(e) => e,
                };
                assert_row_refused(
                    err,
                    3,
                    "more than once",
                    &format!("{label}, {path:?}, batch_rows {batch_rows}"),
                );
            }
        }
    }
}

/// A map holding a null key is refused at its row on both paths, naming the
/// column, the key and the row. A Parquet round trip cannot carry this
/// shape (the writer has no null to write into a REQUIRED key column), so
/// the batch goes to both build paths in memory, at a file base of 10.
#[test]
fn map_key_refuses_a_null_key_on_both_paths() {
    let maps = null_key_map(&[
        vec![(Some("k8s.pod.name"), Some("pod-a"))],
        vec![(Some("other"), Some("x"))],
        vec![(Some("k8s.pod.name"), Some("pod-b")), (None, Some("y"))],
        vec![(Some("k8s.pod.name"), Some("pod-c"))],
    ]);
    let rb = batch(vec![
        ("ts", i64_col((0..4).map(|i| NOW_NS - 1_000 + i).collect())),
        ("ServiceName", str_col(vec![SVC; 4])),
        ("ResourceAttributes", maps),
    ]);
    let m = parse_mapping(MAPPING).expect("valid mapping");
    let limits = LogIngestLimits::default();

    let cols = ColumnIndex::resolve(&rb, &m).expect("resolve columns");
    for row in 0..2 {
        build_record(&rb, &cols, &m, &limits, &TenantRules::none(), NOW_NS, row)
            .expect("rows before the null key build");
    }
    let row_err = build_record(&rb, &cols, &m, &limits, &TenantRules::none(), NOW_NS, 2)
        .expect_err("the row path refuses the null key");

    let col_err = match build_columnar_batch(
        &[(rb.clone(), 10)],
        &m,
        &limits,
        &TenantRules::none(),
        NOW_NS,
    ) {
        Err(ColBuildError::Row { row, reason }) => (row, reason),
        Err(ColBuildError::Batch(r)) => panic!("expected a row rejection, got batch: {r}"),
        Ok(_) => panic!("the columnar path must refuse the null key"),
    };
    assert_eq!(col_err.0, 12, "the columnar path names the file row");
    assert_eq!(col_err.1, row_err, "both paths give the same reason");
    assert!(
        row_err.contains("\"ResourceAttributes\"")
            && row_err.contains("\"k8s.pod.name\"")
            && row_err.contains("null key"),
        "names the column and the key: {row_err}"
    );
}

/// A projection whose values would pass its byte limit is refused before the
/// `Utf8` builder can overflow, naming the column, the key and
/// `--batch-rows`. The limit is lowered from 2 GiB to 9 bytes so the test does
/// not hold 2 GiB; one dictionary value referenced by every row crosses it the
/// same way a plain column does.
#[test]
fn map_key_projection_past_its_byte_limit_is_refused() {
    let plain = map_col(&fixture_rows());
    // pod-a, pod-b and pod-a: 15 projected bytes.
    let ok = project_map_key_limited(&plain, "ResourceAttributes", "k8s.pod.name", 15)
        .expect("15 bytes fit a 15-byte limit");
    assert!(ok.refusal.is_none());
    let err = match project_map_key_limited(&plain, "ResourceAttributes", "k8s.pod.name", 14) {
        Ok(_) => panic!("15 bytes past a 14-byte limit must be refused"),
        Err(e) => e,
    };
    assert_eq!(
        err,
        "mapped column \"ResourceAttributes\", read with map_key \"k8s.pod.name\", projects \
         more than 14 value bytes for one batch; rerun with a smaller --batch-rows"
    );

    let mut b = MapBuilder::new(
        None,
        StringBuilder::new(),
        StringDictionaryBuilder::<Int32Type>::new(),
    );
    for _ in 0..4 {
        b.keys().append_value("k8s.pod.name");
        b.values().append_value("pod-a");
        b.append(true).expect("append");
    }
    let dict: ArrayRef = Arc::new(b.finish());
    assert!(project_map_key_limited(&dict, "ResourceAttributes", "k8s.pod.name", 19).is_err());
    assert!(project_map_key_limited(&dict, "ResourceAttributes", "k8s.pod.name", 20).is_ok());
}
