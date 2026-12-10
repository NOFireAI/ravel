//! `map_key` (issue #5016, ADR-5008): a logs attribute read out of one entry
//! of a `Map<Utf8, Utf8>` column, so a mapping can carry per-pod stream
//! identity.

use super::*;
use arrow::array::{MapBuilder, StringBuilder};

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

/// The fixture rows: `(ts offset, map)`. One service, two pods, a row whose
/// map lacks `k8s.pod.name`, a null map, and a null value under the key.
fn fixture_rows() -> Vec<MapRow<'static>> {
    vec![
        Some(vec![
            ("service.name", Some("ignored")),
            ("k8s.pod.name", Some("pod-a")),
        ]),
        Some(vec![
            ("k8s.namespace.name", Some("prod")),
            ("k8s.pod.name", Some("pod-b")),
        ]),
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
    batch_of(map_col(&fixture_rows()))
}

/// A batch of `ts`, `ServiceName` and the map column `map`, one row per map
/// cell.
fn batch_of(map: ArrayRef) -> RecordBatch {
    let n = map.len();
    batch(vec![
        (
            "ts",
            i64_col((0..n as i64).map(|i| NOW_NS - 1_000 + i).collect()),
        ),
        ("ServiceName", str_col(vec![SVC; n])),
        ("ResourceAttributes", map),
    ])
}

/// The refusal for a map holding `k8s.pod.name` twice, without the row the
/// load error adds.
const REPEATED_KEY: &str = "mapped column \"ResourceAttributes\" holds the map_key \
     \"k8s.pod.name\" more than once in one map, so which value reached the record would be \
     decided silently";

/// The refusal for a map holding a null key, without the row the load error
/// adds.
const NULL_KEY: &str =
    "mapped column \"ResourceAttributes\", read with map_key \"k8s.pod.name\", holds a null key";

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
    load_rows(pq, m, path, 10_000).await.expect("load succeeds")
}

/// Load `pq` through `path`, reading `batch_rows` rows per Parquet batch.
async fn load_rows(
    pq: &Path,
    m: &Mapping,
    path: LoadPath,
    batch_rows: usize,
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
        0,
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

/// The row a load refused and its reason, for a load expected to stop at a
/// row rejection. `what` names the load in a failure.
fn row_rejection(
    result: Result<Arc<dyn ObjectStoreBackend>, LoadError>,
    what: &str,
) -> (u64, String) {
    match result {
        Err(LoadError::RowRejected { row, reason, .. }) => (row, reason),
        Err(other) => panic!("{what}: expected a row rejection, got: {other}"),
        Ok(_) => panic!("{what}: expected a row rejection, the load succeeded"),
    }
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
    // The phrase carrying the column's own type: a bare "Utf8" would also
    // match the fixed "Map<Utf8, Utf8>" every refusal states.
    assert!(
        err.ends_with("but its Arrow type is Utf8"),
        "names the Arrow type: {err}"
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
    // The loader reads the round-tripped column dictionary-encoded, and the
    // refusal names that type, not the type the batch was written with.
    let read_type = read_parquet(&pq, true)
        .column_by_name("ServiceName")
        .expect("ServiceName read back")
        .data_type()
        .clone();
    assert_eq!(
        read_type,
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
    );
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
    assert!(got.refusals.is_empty());
    assert_eq!(projected(&got.values), vec![Some("pod-a"), None, None]);
}

/// The projection's cells. The projection is `LargeUtf8`, whose `i64`
/// offsets address any byte count a batch's map values can hold.
fn projected(values: &ArrayRef) -> Vec<Option<&str>> {
    values
        .as_any()
        .downcast_ref::<LargeStringArray>()
        .expect("a LargeUtf8 projection")
        .iter()
        .collect()
}

/// One dictionary value referenced by every row projects through `i64`
/// offsets: the projection's bytes are rows times the value's length, past
/// what the dictionary itself holds, so the builder cannot be an `i32`-offset
/// one that a large enough batch would overflow.
#[test]
fn map_key_projection_of_a_shared_dictionary_value_has_i64_offsets() {
    use arrow::array::StringDictionaryBuilder;
    const ROWS: usize = 1024;
    let value = "v".repeat(4096);
    let mut b = MapBuilder::new(
        None,
        StringBuilder::new(),
        StringDictionaryBuilder::<Int32Type>::new(),
    );
    for _ in 0..ROWS {
        b.keys().append_value("k8s.pod.name");
        b.values().append_value(&value);
        b.append(true).expect("append");
    }
    let arr: ArrayRef = Arc::new(b.finish());
    let got = project_map_key(&arr, "ResourceAttributes", "k8s.pod.name").expect("accepted");
    assert_eq!(got.values.data_type(), &DataType::LargeUtf8);
    let large = got
        .values
        .as_any()
        .downcast_ref::<LargeStringArray>()
        .expect("a LargeUtf8 projection");
    assert_eq!(
        large.value_offsets().last().copied(),
        Some((ROWS * value.len()) as i64),
        "every row carries its own copy of the shared value"
    );
}

/// A map whose keys and values are both dictionary-encoded reaches the loader
/// that way through a Parquet round trip, and loads on both paths exactly as
/// the plain `Map<Utf8, Utf8>` fixture does.
#[tokio::test]
async fn load_map_key_reads_dictionary_encoded_keys_on_both_paths() {
    use arrow::array::StringDictionaryBuilder;
    let mut b = MapBuilder::new(
        None,
        StringDictionaryBuilder::<Int32Type>::new(),
        StringDictionaryBuilder::<Int32Type>::new(),
    );
    for row in fixture_rows() {
        match row {
            None => b.append(false).expect("append null map"),
            Some(entries) => {
                for (k, v) in entries {
                    b.keys().append_value(k);
                    b.values().append_option(v);
                }
                b.append(true).expect("append map");
            }
        }
    }
    let m = parse_mapping(MAPPING).expect("valid mapping");
    let (_dir, pq) = write_parquet(&batch_of(Arc::new(b.finish())));

    let read = read_parquet(&pq, true);
    let map_type = read
        .column_by_name("ResourceAttributes")
        .expect("map column read back")
        .data_type()
        .clone();
    let DataType::Map(entries, _) = &map_type else {
        panic!("read back as a map: {map_type:?}");
    };
    let DataType::Struct(fields) = entries.data_type() else {
        panic!("map entries are a struct: {map_type:?}");
    };
    assert!(
        matches!(fields[0].data_type(), DataType::Dictionary(_, _)),
        "the loader reads dictionary-encoded keys: {map_type:?}"
    );

    let (_plain_dir, plain) = write_parquet(&fixture_batch());
    let want = records_by_ts(load_path(&plain, &m, LoadPath::Row).await.as_ref()).await;
    assert_eq!(want.len(), EXPECTED_POD.len());
    for path in [LoadPath::Row, LoadPath::Columnar] {
        let got = records_by_ts(load_path(&pq, &m, path).await.as_ref()).await;
        assert_eq!(got, want, "{path:?}: dictionary keys load as plain keys do");
    }
    assert_paths_match(&read, &m);
}

/// A `MapArray` sliced at a non-zero offset projects the rows of the slice,
/// not the rows at the start of the map's children, and a refused row is
/// named by its index in the slice. No Parquet load option forces the reader
/// to hand the loader a sliced map, so this builds one in memory and runs
/// both build paths on it.
#[test]
fn map_key_projects_a_map_sliced_at_a_non_zero_offset() {
    let m = parse_mapping(MAPPING).expect("valid mapping");

    // Both paths on a slice of the clean fixture match the unsliced rows.
    let full = fixture_batch();
    let sliced = full.slice(1, 4);
    let map = sliced
        .column_by_name("ResourceAttributes")
        .expect("map column")
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("a map");
    assert_ne!(map.value_offsets()[0], 0, "the slice starts past entry 0");
    assert_paths_match(&sliced, &m);
    let want: Vec<ravel_logseg::LogRecord> = row_records(&full, &m)[1..5]
        .iter()
        .map(to_logrecord)
        .collect();
    let got: Vec<ravel_logseg::LogRecord> =
        row_records(&sliced, &m).iter().map(to_logrecord).collect();
    assert_eq!(got, want, "the slice reads its own rows");

    // A repeated key inside the slice is refused at its slice-relative row.
    let rows: Vec<MapRow<'_>> = vec![
        Some(vec![("k8s.pod.name", Some("pod-x"))]),
        Some(vec![("k8s.pod.name", Some("pod-y"))]),
        Some(vec![("k8s.pod.name", Some("pod-a"))]),
        Some(vec![
            ("k8s.pod.name", Some("pod-b")),
            ("k8s.pod.name", Some("pod-b")),
        ]),
        Some(vec![("k8s.pod.name", Some("pod-c"))]),
    ];
    let full_map = map_col(&rows);
    let got = project_map_key(&full_map.slice(2, 3), "ResourceAttributes", "k8s.pod.name")
        .expect("accepted");
    assert_eq!(
        projected(&got.values),
        vec![Some("pod-a"), None, Some("pod-c")]
    );
    assert_eq!(got.refusals, vec![(1, REPEATED_KEY.to_string())]);

    let sliced = batch_of(full_map).slice(2, 3);
    let cols = ColumnIndex::resolve(&sliced, &m).expect("columns resolve");
    let row_err = match build_record(
        &sliced,
        &cols,
        &m,
        &LogIngestLimits::default(),
        &TenantRules::none(),
        NOW_NS,
        1,
    ) {
        Ok(_) => panic!("the row path refuses the repeated key"),
        Err(e) => e,
    };
    assert_eq!(row_err, REPEATED_KEY);
    let col = build_columnar_batch(
        &[(sliced, 10)],
        &m,
        &LogIngestLimits::default(),
        &TenantRules::none(),
        NOW_NS,
    );
    match col {
        Err(ColBuildError::Row { row, reason }) => {
            assert_eq!((row, reason.as_str()), (11, REPEATED_KEY));
        }
        Err(ColBuildError::Batch(r)) => panic!("expected a row rejection, got batch: {r}"),
        Ok(_) => panic!("the columnar path refuses the repeated key"),
    }
}

/// Batches of fewer rows than the file cut its maps across batches; every
/// batch size stores the records, stream ids and attributes included, that a
/// single-batch load stores, on both paths.
#[tokio::test]
async fn a_multi_batch_map_key_load_stores_what_a_single_batch_load_stores() {
    let m = parse_mapping(MAPPING).expect("valid mapping");
    let (_dir, pq) = write_parquet(&fixture_batch());
    let want = records_by_ts(load_path(&pq, &m, LoadPath::Row).await.as_ref()).await;
    assert_eq!(want.len(), EXPECTED_POD.len());
    for path in [LoadPath::Row, LoadPath::Columnar] {
        for batch_rows in [1, 2, 4] {
            let store = load_rows(&pq, &m, path, batch_rows)
                .await
                .expect("load succeeds");
            let got = records_by_ts(store.as_ref()).await;
            let ids = |r: &std::collections::BTreeMap<i64, ravel_logseg::LogRecord>| {
                r.values()
                    .map(|rec| (rec.stream_id, rec.attrs.clone()))
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                ids(&got),
                ids(&want),
                "{path:?} batch_rows {batch_rows}: stream ids and attributes"
            );
            assert_eq!(got, want, "{path:?} batch_rows {batch_rows}: records");
        }
    }
}

/// A map holding `map_key` twice is refused naming the column, the key and
/// the file row, on both paths and across a batch cut, even when the two
/// entries carry the same value.
#[tokio::test]
async fn a_map_holding_map_key_twice_is_refused_naming_column_key_and_row() {
    let mut rows = fixture_rows();
    rows[3] = Some(vec![
        ("k8s.pod.name", Some("pod-c")),
        ("other", Some("v")),
        ("k8s.pod.name", Some("pod-c")),
    ]);
    let m = parse_mapping(MAPPING).expect("valid mapping");
    let (_dir, pq) = write_parquet(&batch_of(map_col(&rows)));
    for path in [LoadPath::Row, LoadPath::Columnar] {
        for batch_rows in [10_000, 2] {
            let what = format!("{path:?} batch_rows {batch_rows}");
            let got = row_rejection(load_rows(&pq, &m, path, batch_rows).await, &what);
            assert_eq!(
                got,
                (3, REPEATED_KEY.to_string()),
                "{path:?} batch_rows {batch_rows}"
            );
        }
    }
    let err = load_rows(&pq, &m, LoadPath::Columnar, 10_000)
        .await
        .err()
        .expect("refused")
        .to_string();
    assert_eq!(err, format!("row 3: {REPEATED_KEY}"));
}

/// A Parquet map whose key column is OPTIONAL delivers its null key to the
/// loader, which refuses that row naming the column, the key and the row, on
/// both paths and across a batch cut. Rows 0 and 1 hold `k8s.pod.name`; row
/// 2's only entry has a null key.
#[tokio::test]
async fn a_map_holding_a_null_key_is_refused_naming_column_key_and_row() {
    use parquet::data_type::{ByteArray, ByteArrayType, Int64Type as PqInt64};
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let schema = parse_message_type(
        "message logs {
            REQUIRED INT64 ts;
            REQUIRED BYTE_ARRAY ServiceName (UTF8);
            OPTIONAL group ResourceAttributes (MAP) {
                REPEATED group key_value {
                    OPTIONAL BYTE_ARRAY key (UTF8);
                    OPTIONAL BYTE_ARRAY value (UTF8);
                }
            }
        }",
    )
    .expect("parquet schema");
    let dir = tempfile::tempdir().expect("tempdir");
    let pq = dir.path().join("logs.parquet");
    let file = std::fs::File::create(&pq).expect("create parquet");
    let mut writer = SerializedFileWriter::new(
        file,
        Arc::new(schema),
        Arc::new(WriterProperties::builder().build()),
    )
    .expect("parquet writer");
    let bytes = |values: &[&str]| -> Vec<ByteArray> {
        values
            .iter()
            .map(|v| ByteArray::from(v.as_bytes().to_vec()))
            .collect()
    };
    let mut row_group = writer.next_row_group().expect("row group");
    let mut column = 0;
    while let Some(mut writer) = row_group.next_column().expect("next column") {
        match column {
            0 => writer.typed::<PqInt64>().write_batch(
                &[NOW_NS - 3, NOW_NS - 2, NOW_NS - 1],
                None,
                None,
            ),
            1 => writer
                .typed::<ByteArrayType>()
                .write_batch(&bytes(&[SVC, SVC, SVC]), None, None),
            // Definition level 3 is a present key, 2 an entry whose key is
            // null; each row holds one entry.
            2 => writer.typed::<ByteArrayType>().write_batch(
                &bytes(&["k8s.pod.name", "k8s.pod.name"]),
                Some(&[3, 3, 2]),
                Some(&[0, 0, 0]),
            ),
            3 => writer.typed::<ByteArrayType>().write_batch(
                &bytes(&["pod-a", "pod-b", "x"]),
                Some(&[3, 3, 3]),
                Some(&[0, 0, 0]),
            ),
            other => panic!("the schema has no column {other}"),
        }
        .expect("write column");
        writer.close().expect("close column");
        column += 1;
    }
    assert_eq!(column, 4, "every leaf column was written");
    row_group.close().expect("close row group");
    writer.close().expect("close parquet");

    let m = parse_mapping(MAPPING).expect("valid mapping");
    for path in [LoadPath::Row, LoadPath::Columnar] {
        for batch_rows in [10_000, 2] {
            let what = format!("{path:?} batch_rows {batch_rows}");
            let got = row_rejection(load_rows(&pq, &m, path, batch_rows).await, &what);
            assert_eq!(
                got,
                (2, NULL_KEY.to_string()),
                "{path:?} batch_rows {batch_rows}"
            );
        }
    }
}
