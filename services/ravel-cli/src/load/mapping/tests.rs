use super::*;

#[test]
fn mapping_round_trips_through_toml() {
    let m = parse_mapping(
        r#"
ts_column = "timestamp"
ts_unit = "micros"
body_column = "msg"

[[resource_attribute]]
key = "service.name"
column = "svc"
type = "str"

[[attribute]]
key = "code"
column = "status"
type = "i64"
"#,
    )
    .expect("valid mapping");
    assert_eq!(m.ts_column, "timestamp");
    assert_eq!(m.ts_unit, TsUnit::Micros);
    assert_eq!(m.body_column.as_deref(), Some("msg"));
    assert_eq!(m.resource_attributes.len(), 1);
    assert_eq!(m.resource_attributes[0].value_type, ColType::Str);
    assert_eq!(m.attributes.len(), 1);
    assert_eq!(m.attributes[0].value_type, ColType::I64);
}

#[test]
fn unknown_mapping_field_is_rejected() {
    let err = parse_mapping("ts_column = \"t\"\nts_unit = \"nanos\"\nbogus = 1\n")
        .expect_err("deny_unknown_fields rejects a typo");
    assert!(matches!(err, LoadError::Setup(_)));
}

fn names(cols: &[&str]) -> Vec<String> {
    cols.iter().map(|c| c.to_string()).collect()
}

/// The searchbench logs mapping reads nine columns, the `map_key` entry's
/// `ResourceAttributes` among them.
#[test]
fn source_columns_of_the_searchbench_mapping() {
    let text = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../benchmarks/searchbench/ravel/otel_logs.mapping.toml"
    ));
    let m = parse_mapping(text).expect("searchbench mapping parses");
    assert_eq!(
        m.source_columns(),
        names(&[
            "Body",
            "ResourceAttributes",
            "ScopeName",
            "ServiceName",
            "SeverityNumber",
            "SeverityText",
            "SpanId",
            "Timestamp",
            "TraceId",
        ])
    );
}

/// A logs `attrs_map_column` is written by export and never read by load, so
/// it is not a source column. A column two entries share is listed once.
#[test]
fn logs_source_columns_exclude_attrs_map_column() {
    let m = parse_mapping(
        r#"
[logs]
ts_column = "ts"
ts_unit = "nanos"
attrs_map_column = "extra"

[[logs.resource_attribute]]
key = "service.name"
column = "svc"
type = "str"

[[logs.attribute]]
key = "service.alias"
column = "svc"
type = "str"
"#,
    )
    .expect("valid mapping");
    assert_eq!(m.source_columns(), names(&["svc", "ts"]));
}

/// A spans `attrs_map_column` is read by load and is a source column.
#[test]
fn spans_source_columns_include_attrs_map_column() {
    let m = parse_spans_mapping(
        r#"
[spans]
trace_id_column = "tid"
span_id_column = "sid"
parent_span_id_column = "psid"
name_column = "op"
start_ts_column = "start"
start_ts_unit = "nanos"
end_ts_column = "end"
end_ts_unit = "nanos"
status_code_column = "code"
status_message_column = "msg"
attrs_map_column = "extra"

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
    .expect("valid spans mapping");
    assert_eq!(
        m.source_columns(),
        names(&[
            "code", "end", "extra", "method", "msg", "op", "psid", "sid", "start", "svc", "tid",
        ])
    );
}

/// A classic-histogram metrics mapping reads its `le`, `sum` and `count`
/// columns beside the name, value, ts and label columns.
#[test]
fn metrics_source_columns_include_the_histogram_columns() {
    let m = parse_metrics_mapping(
        r#"
[metrics]
name_column = "metric"
value_column = "value"
ts_column = "ts"
ts_unit = "millis"

[[metrics.label]]
name = "job"
column = "svc"

[metrics.histogram]
le_column = "le"
sum_column = "sum"
count_column = "count"
"#,
    )
    .expect("valid metrics mapping");
    assert_eq!(
        m.source_columns(),
        names(&["count", "le", "metric", "sum", "svc", "ts", "value"])
    );
}
