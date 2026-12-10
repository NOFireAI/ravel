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
/// map lacks `k8s.pod.name`, a null map, a null value under the key, and a
/// map naming the key twice (the first entry wins).
fn fixture_rows() -> Vec<MapRow<'static>> {
    vec![
        Some(vec![
            ("service.name", Some("ignored")),
            ("k8s.pod.name", Some("pod-a")),
        ]),
        Some(vec![
            ("k8s.pod.name", Some("pod-b")),
            ("k8s.pod.name", Some("pod-z")),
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
    use ravel_object_store::memory::MemoryStore;
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    load_instrumented(
        Arc::clone(&store),
        pq,
        "acme",
        m,
        4,
        10_000,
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
    .await
    .expect("load succeeds");
    store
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
    assert!(err.contains("Utf8"), "names the Arrow type: {err}");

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
    assert!(
        err.contains("\"ServiceName\"") && err.contains("Utf8"),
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
    let got = got
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("a Utf8 projection");
    let got: Vec<Option<&str>> = got.iter().collect();
    assert_eq!(got, vec![Some("pod-a"), None, None]);
}
