//! ADR-4747 decision (d), "Opt-out scope": with every stamp carrying min
//! and max only, the shape the ingest writer and the compactor stamp with
//! the stamp-aggregate opt-out set, a folded `.cstat` still holds the I64
//! sum and the I64 and BOOL dictionaries.

use super::*;
use ravel_proto::catalog::v1::ColumnStat;
use ravel_proto::catalog::v1::column_value::Kind;
use ravel_types::declared_stats::{DeclaredColumnStat, DeclaredStatType, DeclaredStatValue};

const STATUS: &str = "status";
const FLAG: &str = "flag";
/// The hour of the two L0 objects.
const L0_HOUR: u32 = 10;
/// The hour of the compaction record, an hour of its own.
const L1_HOUR: u32 = 11;

/// One object's rows, `(status, flag)` each.
type Rows = &'static [(i64, bool)];

const L0_FIRST: Rows = &[(0, false), (200, true), (0, true), (500, false)];
const L0_SECOND: Rows = &[(404, true), (200, true), (-3, false)];
const L1_PART: Rows = &[(0, false), (7, true), (7, false)];

/// Declares `status` as I64 and `flag` as Bool typed logs columns.
async fn declare_status_and_flag(store: &dyn ObjectStoreBackend) {
    use crate::tenant_config::{DeclaredColumnType, TenantConfig, TenantLifecycleState};
    let cfg = TenantConfig {
        typed_attr_columns: Some(vec![
            DeclaredTypedColumn {
                key: STATUS.to_string(),
                ty: DeclaredColumnType::I64,
            },
            DeclaredTypedColumn {
                key: FLAG.to_string(),
                ty: DeclaredColumnType::Bool,
            },
        ]),
        ..TenantConfig::new(TenantLifecycleState::Active)
    };
    crate::tenant_config::set_tenant_config(store, &tenant(), &cfg, 1)
        .await
        .expect("write tenant config");
}

/// One RLOG object in `hour` whose row `i` carries `status` and `flag` from
/// `rows[i]`. Returns the bytes and the rows' first and last event
/// timestamps.
fn status_flag_rlog(
    writer_id: Uuid,
    writer_epoch: u64,
    writer_seq: u64,
    hour: u32,
    rows: Rows,
) -> (Bytes, i64, i64) {
    use ravel_logseg::writer::ObjectIdentity;
    use ravel_logseg::{LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
    use ravel_types::logstream::{AttrValue, log_stream_id};

    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    let mut w = RlogWriter::new(
        RlogConfig::default(),
        ObjectIdentity {
            tenant_hash: tenant().0,
            shard: 0,
            writer_id: *writer_id.as_bytes(),
            writer_epoch,
            writer_seq,
        },
    );
    let base_ts = i64::from(hour) * NS_PER_HOUR + 60_000_000_000;
    for (i, (status, flag)) in rows.iter().enumerate() {
        let ts = base_ts + i as i64;
        w.push(LogRecord {
            stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
            stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
            ts_ns: ts,
            observed_ts_ns: ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: format!("row {i}"),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: vec![
                (FLAG.to_string(), AttrValue::Bool(*flag)),
                (STATUS.to_string(), AttrValue::I64(*status)),
            ],
        })
        .expect("push");
    }
    let bytes = Bytes::from(w.finish().expect("finish"));
    (bytes, base_ts, base_ts + rows.len() as i64 - 1)
}

/// The stamps a producer writes over `rows` with the opt-out set: min, max
/// and null count of each column, no sum and no zero count (`build_one` in
/// ravel-ingest's `log_declared_stats.rs` returns before attaching either,
/// and ravel-maintain's `rlog.rs` skips `with_aggregates`).
fn opt_out_stamps(rows: Rows) -> Vec<DeclaredColumnStat> {
    let statuses = rows.iter().map(|(status, _)| *status);
    let flags = rows.iter().map(|(_, flag)| *flag);
    vec![
        DeclaredColumnStat::new(
            STATUS,
            DeclaredStatType::I64,
            statuses.clone().min().map(DeclaredStatValue::I64),
            statuses.max().map(DeclaredStatValue::I64),
            0,
        )
        .expect("valid i64 stat"),
        DeclaredColumnStat::new(
            FLAG,
            DeclaredStatType::Bool,
            flags.clone().min().map(DeclaredStatValue::Bool),
            flags.max().map(DeclaredStatValue::Bool),
            0,
        )
        .expect("valid bool stat"),
    ]
}

/// Publishes one L0 logs object of `rows` and its commit record, stamped
/// with [`opt_out_stamps`]. Returns the record.
async fn publish_opt_out_l0(
    store: &dyn ObjectStoreBackend,
    writer_seq: u64,
    rows: Rows,
) -> CommitRecord {
    let writer_id = Uuid::from_u128(u128::from(writer_seq));
    let (bytes, min_ts, max_ts) = status_flag_rlog(writer_id, 1, writer_seq, L0_HOUR, rows);
    let mut record = record::build(NewCommitRecord {
        tenant_hash: tenant(),
        signal: Signal::Logs,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq,
        object_size: bytes.len() as u64,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        sample_count: rows.len() as u64,
        series_count: 1,
        min_event_ts_ns: min_ts,
        max_event_ts_ns: max_ts,
        min_ingest_ts_ns: min_ts,
        max_ingest_ts_ns: max_ts,
        segment_format_version: 1,
        created_unix_ns: max_ts,
        ingest_hour_bucket: L0_HOUR,
    })
    .expect("valid record");
    ravel_commit::declared_stats::stamp_commit_record(&mut record, &opt_out_stamps(rows));
    let data_key = keys::reconstruct_data_key(&record).expect("data key");
    publish::put_data_object(store, &data_key, bytes)
        .await
        .expect("put data object");
    publish::publish(store, &record, &RetryPolicy::default())
        .await
        .expect("publish");
    record
}

/// Publishes one compaction record in [`L1_HOUR`] with one L1 part holding
/// `rows`, stamped with [`opt_out_stamps`], as `publish_logs_l1` publishes
/// one. Returns the part's content hash.
async fn publish_opt_out_l1(store: &dyn ObjectStoreBackend, rows: Rows) -> Vec<u8> {
    let (bytes, min_ts, max_ts) = status_flag_rlog(Uuid::nil(), 0, 0, L1_HOUR, rows);
    let mut part = CompactionPart {
        part_index: 0,
        first_series_id: vec![0u8; 16],
        last_series_id: vec![0xffu8; 16],
        content_hash: blake3::hash(&bytes).as_bytes().to_vec(),
        object_size: bytes.len() as u64,
        sample_count: rows.len() as u64,
        series_count: 1,
        run_count: 1,
        min_event_ts_ns: min_ts,
        max_event_ts_ns: max_ts,
        segment_format_version: 2,
        declared_column_stats: Vec::new(),
    };
    ravel_commit::declared_stats::stamp_compaction_part(&mut part, &opt_out_stamps(rows));
    let record = CompactionRecord {
        format_version: 1,
        tenant_hash: tenant().0.to_vec(),
        signal: signal::to_proto(Signal::Logs).into(),
        shard: 0,
        ingest_hour_bucket: L1_HOUR,
        level: 1,
        inputs: Vec::new(),
        input_set_hash: blake3::hash(b"cstat-opt-out").as_bytes().to_vec(),
        parts: vec![part],
        created_unix_ns: max_ts,
        superseded_record_key: String::new(),
        count_index: None,
    };
    let key = keys::reconstruct_l1_part_key(&record, &record.parts[0]).expect("l1 part key");
    publish::put_data_object(store, &key, bytes)
        .await
        .expect("put l1 part object");
    let ckey = keys::compaction_record_key_for(&record).expect("compaction key");
    store
        .put(
            &ckey,
            Bytes::from(record.encode_to_vec()),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put compaction record");
    record.parts[0].content_hash.clone()
}

/// One entry's expected `.cstat` figures.
struct Expected {
    status_min: i64,
    status_max: i64,
    status_sum: i64,
    status_non_null: u64,
    status_dictionary: &'static [(i64, u64)],
    flag_false: u64,
    flag_true: u64,
}

fn column<'a>(segment: &'a ColumnStatsSegment, name: &str) -> &'a ColumnStat {
    segment
        .columns
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("{name} column in {segment:?}"))
}

fn kind_of(value: Option<&ravel_proto::catalog::v1::ColumnValue>) -> Option<Kind> {
    value.and_then(|v| v.kind.clone())
}

/// ADR-4747 decision (d): L0 objects and one L1 part, each stamped with
/// min and max only (the opt-out shape of the ingest writer and the
/// compactor), fold into entries whose stamps carry no sum and no zero
/// count, while the `.cstat` the fold tallies from the data objects holds,
/// for every entry, the exact `status` min, max, sum, non-null count and
/// dictionary, and the exact `flag` `false` and `true` counts with no sum.
#[tokio::test]
async fn the_opt_out_does_not_reach_cstat() {
    let store = Arc::new(MemoryStore::new());
    declare_status_and_flag(store.as_ref()).await;
    let first = publish_opt_out_l0(store.as_ref(), 1, L0_FIRST).await;
    let second = publish_opt_out_l0(store.as_ref(), 2, L0_SECOND).await;
    let l1 = publish_opt_out_l1(store.as_ref(), L1_PART).await;
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    fold_through(&catalog, Signal::Logs, L1_HOUR).await;

    let head = read_signal_head(store.as_ref(), Signal::Logs).await;
    let entries = collect_head_entries(store.as_ref(), &head).await;
    assert_eq!(entries.len(), 3, "{entries:?}");
    for entry in &entries {
        let names: BTreeSet<&str> = entry
            .declared_column_stats
            .iter()
            .map(|s| s.name.as_str())
            .collect();
        assert_eq!(
            names,
            BTreeSet::from([STATUS, FLAG]),
            "both stamps carried: {entry:?}"
        );
        for stamp in &entry.declared_column_stats {
            assert!(stamp.min.is_some() && stamp.max.is_some(), "{stamp:?}");
            assert_eq!(stamp.sum, None, "no stamp sum: {stamp:?}");
            assert!(stamp.sum_wide.is_empty(), "no wide stamp sum: {stamp:?}");
            assert_eq!(stamp.zero_count, None, "no stamp zero count: {stamp:?}");
        }
    }

    let mut segments: Vec<ColumnStatsSegment> = Vec::new();
    for part in &head.parts {
        let stats_ref = part.column_stats.as_ref().expect(".cstat present");
        let got = store
            .get(&stats_ref.key, GetRange::Full)
            .await
            .expect(".cstat stored");
        segments.extend(
            snapshot_format::decode_column_stats(
                &got.data,
                &crate::snapshot_format::ColumnStatsLimits::default(),
            )
            .expect(".cstat decodes")
            .segments,
        );
    }
    assert_eq!(segments.len(), 3, "one segment per entry");

    let cases = [
        (
            first.content_hash.clone(),
            Expected {
                status_min: 0,
                status_max: 500,
                status_sum: 700,
                status_non_null: 4,
                status_dictionary: &[(0, 2), (200, 1), (500, 1)],
                flag_false: 2,
                flag_true: 2,
            },
        ),
        (
            second.content_hash.clone(),
            Expected {
                status_min: -3,
                status_max: 404,
                status_sum: 601,
                status_non_null: 3,
                status_dictionary: &[(-3, 1), (200, 1), (404, 1)],
                flag_false: 1,
                flag_true: 2,
            },
        ),
        (
            l1,
            Expected {
                status_min: 0,
                status_max: 7,
                status_sum: 14,
                status_non_null: 3,
                status_dictionary: &[(0, 1), (7, 2)],
                flag_false: 2,
                flag_true: 1,
            },
        ),
    ];
    for (content_hash, expected) in cases {
        let segment = segments
            .iter()
            .find(|s| s.writer_id == content_hash)
            .expect("the entry's segment, keyed by its content hash");

        let status = column(segment, STATUS);
        assert_eq!(status.sum, Some(expected.status_sum), "{status:?}");
        assert_eq!(
            kind_of(status.min.as_ref()),
            Some(Kind::I64(expected.status_min))
        );
        assert_eq!(
            kind_of(status.max.as_ref()),
            Some(Kind::I64(expected.status_max))
        );
        assert_eq!(status.non_null_count, expected.status_non_null);
        assert_eq!(status.null_count, 0);
        assert!(status.dictionary_present, "{status:?}");
        let dictionary: Vec<(Option<Kind>, u64)> = status
            .dictionary
            .iter()
            .map(|e| (kind_of(e.value.as_ref()), e.count))
            .collect();
        let want: Vec<(Option<Kind>, u64)> = expected
            .status_dictionary
            .iter()
            .map(|(value, count)| (Some(Kind::I64(*value)), *count))
            .collect();
        assert_eq!(dictionary, want);

        let flag = column(segment, FLAG);
        assert!(flag.dictionary_present, "{flag:?}");
        let count_of = |b: bool| {
            flag.dictionary
                .iter()
                .find(|e| kind_of(e.value.as_ref()) == Some(Kind::B(b)))
                .map(|e| e.count)
        };
        // A false count that disagrees with `non_null_count` fails the fold
        // at the `.cstat` encode check (ColumnStatsDictCountMismatch) before
        // this point; these assertions catch a wrong count that agrees.
        assert_eq!(count_of(false), Some(expected.flag_false), "{flag:?}");
        assert_eq!(count_of(true), Some(expected.flag_true), "{flag:?}");
        assert_eq!(flag.dictionary.len(), 2, "{flag:?}");
        assert_eq!(kind_of(flag.min.as_ref()), Some(Kind::B(false)));
        assert_eq!(kind_of(flag.max.as_ref()), Some(Kind::B(true)));
        assert_eq!(
            flag.non_null_count,
            expected.flag_false + expected.flag_true
        );
        assert_eq!(flag.sum, None, "{flag:?}");
    }
}
