//! ADR-4747 decision (a), "Why a refold removes the values": a refold of a
//! logs hour that gained a selective-erasure rewrite record carries none of
//! the superseded entry's key-index pairs, `.cstat` segment or declared
//! stamp into the new part.

use super::*;

/// Every row of entry A carries this `user_id`; the rewrite supersedes A.
const ERASED: i64 = 4242;
/// The rewrite's one request id.
const REQUEST_ID: u128 = 0x4747;

/// One RLOG object in `hour` with KEY_IDX on `user_id` (I64): row `i` carries
/// `user_id = user_ids[i]`, all rows in block 0. Returns the bytes and the
/// rows' first and last event timestamps.
fn user_id_rlog(
    writer_id: Uuid,
    writer_epoch: u64,
    writer_seq: u64,
    hour: u32,
    user_ids: &[i64],
) -> (Bytes, i64, i64) {
    use ravel_logseg::writer::ObjectIdentity;
    use ravel_logseg::{LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
    use ravel_types::logstream::{AttrValue, log_stream_id};

    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    let mut w = RlogWriter::new(
        RlogConfig {
            block_target_records: user_ids.len(),
            ..RlogConfig::default()
        },
        ObjectIdentity {
            tenant_hash: tenant().0,
            shard: 0,
            writer_id: *writer_id.as_bytes(),
            writer_epoch,
            writer_seq,
        },
    )
    .with_key_index_fields(vec![(USER_ID.to_string(), KeyType::I64)]);
    let base_ts = i64::from(hour) * NS_PER_HOUR + 60_000_000_000;
    for (i, user_id) in user_ids.iter().enumerate() {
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
            attrs: vec![(USER_ID.to_string(), AttrValue::I64(*user_id))],
        })
        .expect("push");
    }
    let bytes = Bytes::from(w.finish().expect("finish"));
    (bytes, base_ts, base_ts + user_ids.len() as i64 - 1)
}

/// Publishes one L0 logs object of [`user_id_rlog`] and its commit record,
/// stamped with `user_id`'s min and max over `user_ids` and no NULLs.
async fn publish_stamped_user_id_logs(
    store: &dyn ObjectStoreBackend,
    writer_seq: u64,
    hour: u32,
    user_ids: &[i64],
) -> CommitRecord {
    let writer_id = Uuid::from_u128(u128::from(writer_seq));
    let (bytes, min_ts, max_ts) = user_id_rlog(writer_id, 1, writer_seq, hour, user_ids);
    let mut record = record::build(NewCommitRecord {
        tenant_hash: tenant(),
        signal: Signal::Logs,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq,
        object_size: bytes.len() as u64,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        sample_count: user_ids.len() as u64,
        series_count: 1,
        min_event_ts_ns: min_ts,
        max_event_ts_ns: max_ts,
        min_ingest_ts_ns: min_ts,
        max_ingest_ts_ns: max_ts,
        segment_format_version: 1,
        created_unix_ns: max_ts,
        ingest_hour_bucket: hour,
    })
    .expect("valid record");
    let min = *user_ids.iter().min().expect("rows");
    let max = *user_ids.iter().max().expect("rows");
    ravel_commit::declared_stats::stamp_commit_record(
        &mut record,
        &[stamp_stat(USER_ID, min, max, 0)],
    );
    let data_key = keys::reconstruct_data_key(&record).expect("data key");
    publish::put_data_object(store, &data_key, bytes)
        .await
        .expect("put data object");
    publish::publish(store, &record, &RetryPolicy::default())
        .await
        .expect("publish");
    record
}

/// Publishes a logs rewrite record into `(0, hour)` superseding `inputs`
/// under one request, with one part: a real RLOG object holding `rows`,
/// written at its reconstructed part key, its `CompactionPart` unstamped.
/// Built by hand as `publish_rewrite` builds one: ravel-catalog cannot
/// depend on ravel-maintain. Returns the part's content hash.
async fn publish_logs_rewrite_with_part(
    store: &dyn ObjectStoreBackend,
    hour: u32,
    inputs: &[&CommitRecord],
    rows: &[i64],
) -> Vec<u8> {
    let mut input_ids: Vec<CompactionInputIdentity> = inputs
        .iter()
        .map(|r| CompactionInputIdentity {
            writer_id: r.writer_id.clone(),
            writer_epoch: r.writer_epoch,
            writer_seq: r.writer_seq,
        })
        .collect();
    // `validate_rewrite` requires the inputs in this order and recomputes
    // the input-set hash over them.
    input_ids.sort_by(|a, b| {
        (a.writer_id.as_str(), a.writer_epoch, a.writer_seq).cmp(&(
            b.writer_id.as_str(),
            b.writer_epoch,
            b.writer_seq,
        ))
    });
    let request_ids = vec![Uuid::from_u128(REQUEST_ID).to_string()];
    let input_set_hash =
        erasure::compute_rewrite_input_set_hash(&input_ids, None, &request_ids).to_vec();
    let (bytes, min_ts, max_ts) = user_id_rlog(Uuid::nil(), 0, 0, hour, rows);
    let content_hash = blake3::hash(&bytes).as_bytes().to_vec();
    let record = RewriteRecord {
        format_version: 1,
        tenant_hash: tenant().0.to_vec(),
        signal: signal::to_proto(Signal::Logs) as i32,
        shard: 0,
        ingest_hour_bucket: hour,
        inputs: input_ids,
        input_set_hash,
        parts: vec![CompactionPart {
            part_index: 0,
            first_series_id: vec![0u8; 16],
            last_series_id: vec![0xffu8; 16],
            content_hash: content_hash.clone(),
            object_size: bytes.len() as u64,
            sample_count: rows.len() as u64,
            series_count: 1,
            run_count: 1,
            min_event_ts_ns: min_ts,
            max_event_ts_ns: max_ts,
            segment_format_version: 2,
            declared_column_stats: Vec::new(),
        }],
        drops: request_ids
            .iter()
            .map(|request_id| RewriteDrop {
                request_id: request_id.clone(),
                dropped_count: 1,
            })
            .collect(),
        created_unix_ns: i64::from(hour + 2) * NS_PER_HOUR,
        superseded_record_key: String::new(),
        count_index: None,
    };
    let part_key =
        keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("rewrite part key");
    publish::put_data_object(store, &part_key, bytes)
        .await
        .expect("put rewrite part");
    let key = keys::rewrite_record_key_for(&record).expect("rewrite key");
    store
        .put(
            &key,
            erasure::encode_rewrite(&record),
            PutOptions::default(),
        )
        .await
        .expect("put rewrite record");
    content_hash
}

/// HEAD's one part: its entries, and every `user_id` leaf pair as
/// `(key8, entry content hash)`.
async fn part_entries_and_pairs(
    store: &dyn ObjectStoreBackend,
    head: &SnapshotHead,
) -> (Vec<SnapshotEntry>, BTreeSet<([u8; 8], Vec<u8>)>) {
    assert_eq!(head.parts.len(), 1, "H and H + 1 share one part");
    let part = &head.parts[0];
    let entries = collect_head_entries(store, head).await;
    let mut pairs = BTreeSet::new();
    for leaf in part.key_index.iter().filter(|leaf| leaf.field == USER_ID) {
        let got = store
            .get(&leaf.key, GetRange::Full)
            .await
            .expect("leaf present");
        let summary =
            verify_key_index_leaf(&got.data, &KeyIndexLeafLimits::default()).expect("leaf");
        for entry in summary.entries {
            let named = entries
                .get(entry.entry_ordinal as usize)
                .expect("a pair names an entry of the part");
            assert!(
                pairs.insert((entry.key8, named.content_hash.clone())),
                "one pair per (key8, entry)"
            );
        }
    }
    (entries, pairs)
}

/// HEAD's one part's decoded `.cstat` segments.
async fn cstat_segments(
    store: &dyn ObjectStoreBackend,
    head: &SnapshotHead,
) -> Vec<ColumnStatsSegment> {
    let stats_ref = head.parts[0].column_stats.as_ref().expect(".cstat present");
    let got = store
        .get(&stats_ref.key, GetRange::Full)
        .await
        .expect(".cstat stored");
    snapshot_format::decode_column_stats(
        &got.data,
        &crate::snapshot_format::ColumnStatsLimits::default(),
    )
    .expect(".cstat decodes")
    .segments
}

fn i64_of(value: Option<&ravel_proto::catalog::v1::ColumnValue>) -> Option<i64> {
    use ravel_proto::catalog::v1::column_value::Kind;
    match value?.kind {
        Some(Kind::I64(v)) => Some(v),
        _ => None,
    }
}

/// `segment`'s `user_id` column as `(min, max, dictionary)`.
fn user_id_column(segment: &ColumnStatsSegment) -> (Option<i64>, Option<i64>, Vec<(i64, u64)>) {
    let column = segment
        .columns
        .iter()
        .find(|c| c.name == USER_ID)
        .expect("user_id column");
    assert!(column.dictionary_present, "cardinality under the ceiling");
    let dictionary = column
        .dictionary
        .iter()
        .map(|e| (i64_of(e.value.as_ref()).expect("I64 value"), e.count))
        .collect();
    (
        i64_of(column.min.as_ref()),
        i64_of(column.max.as_ref()),
        dictionary,
    )
}

/// `entry`'s stamps as `(name, min, max)`, I64 extrema only.
fn stamps_of(entry: &SnapshotEntry) -> Vec<(String, Option<i64>, Option<i64>)> {
    use ravel_proto::catalog::v1::declared_column_stat_value::Kind;
    let i64_of = |v: Option<&ravel_proto::catalog::v1::DeclaredColumnStatValue>| match v?.kind {
        Some(Kind::I64(v)) => Some(v),
        _ => None,
    };
    entry
        .declared_column_stats
        .iter()
        .map(|s| {
            (
                s.name.clone(),
                i64_of(s.min.as_ref()),
                i64_of(s.max.as_ref()),
            )
        })
        .collect()
}

/// ADR-4747 decision (a): entries A (every row `user_id` 4242) and B (10,
/// 20) in hour H and C (30, 40) in H + 1, all stamped, fold into one part
/// with A's key-index pair, `.cstat` segment and stamp. A rewrite record
/// then supersedes A and B with one unstamped part P holding B's rows. The
/// refold at H + 2 re-lists H inside the reconcile window and re-encodes
/// the part as exactly P and C:
///
/// - the `user_id` leaves hold exactly P's and C's pairs, none for 4242.
///   C's pairs are carried from the previous leaves (one entry carried), and
///   P's section is the one section read;
/// - the `.cstat` holds exactly P's and C's segments, keyed by their content
///   hashes, with no 4242. The baseline leaves out the previous part because
///   it covers the changed hour H, so the content-hash reuse does not run
///   for C either: C's segment is rebuilt, with one full GET of its data
///   object;
/// - no entry carries a stamp with 4242, and P's entry carries none.
#[tokio::test]
async fn a_refold_of_a_rewritten_logs_hour_leaves_no_pair_segment_or_stamp_of_the_superseded_entry()
{
    const H: u32 = KIDX_HOUR;
    let store = OpLogStore::empty();
    declare_user_id_key_index(store.as_ref()).await;
    let a = publish_stamped_user_id_logs(store.as_ref(), 1, H, &[ERASED, ERASED]).await;
    let b = publish_stamped_user_id_logs(store.as_ref(), 2, H, &[10, 20]).await;
    let c = publish_stamped_user_id_logs(store.as_ref(), 3, H + 1, &[30, 40]).await;
    let catalog = Catalog::new(store.clone(), kidx_config()).expect("catalog");
    fold_through(&catalog, Signal::Logs, H + 1).await;

    // Positive control: A's pair, segment and stamp are in the folded part.
    let head = read_signal_head(store.as_ref(), Signal::Logs).await;
    let (entries, pairs) = part_entries_and_pairs(store.as_ref(), &head).await;
    let hashes: BTreeSet<Vec<u8>> = entries.iter().map(|e| e.content_hash.clone()).collect();
    let expected: BTreeSet<Vec<u8>> = [&a, &b, &c]
        .iter()
        .map(|r| r.content_hash.clone())
        .collect();
    assert_eq!(hashes, expected, "the part holds A, B and C");
    assert!(
        pairs.contains(&(key8_i64(ERASED), a.content_hash.clone())),
        "{pairs:?}"
    );
    let segments = cstat_segments(store.as_ref(), &head).await;
    let a_segment = segments
        .iter()
        .find(|s| s.writer_id == a.content_hash)
        .expect("A's segment");
    assert_eq!(
        user_id_column(a_segment),
        (Some(ERASED), Some(ERASED), vec![(ERASED, 2)])
    );
    let a_entry = entries
        .iter()
        .find(|e| e.content_hash == a.content_hash)
        .expect("A's entry");
    assert_eq!(
        stamps_of(a_entry),
        vec![(USER_ID.to_string(), Some(ERASED), Some(ERASED))]
    );

    let p_hash = publish_logs_rewrite_with_part(store.as_ref(), H, &[&a, &b], &[10, 20]).await;
    let c_key = keys::reconstruct_data_key(&c).expect("data key");
    store.clear();
    let refold_config = kidx_config();
    let refold = Catalog::new(store.clone(), refold_config).expect("catalog");
    let report = fold_through(&refold, Signal::Logs, H + 2).await;

    let head = read_signal_head(store.as_ref(), Signal::Logs).await;
    let (entries, pairs) = part_entries_and_pairs(store.as_ref(), &head).await;
    let hashes: BTreeSet<Vec<u8>> = entries.iter().map(|e| e.content_hash.clone()).collect();
    assert_eq!(
        hashes,
        BTreeSet::from([p_hash.clone(), c.content_hash.clone()]),
        "the re-encoded part holds exactly P and C"
    );

    // Leaves: exactly P's and C's pairs.
    let expected_pairs: BTreeSet<([u8; 8], Vec<u8>)> = [
        (key8_i64(10), p_hash.clone()),
        (key8_i64(20), p_hash.clone()),
        (key8_i64(30), c.content_hash.clone()),
        (key8_i64(40), c.content_hash.clone()),
    ]
    .into_iter()
    .collect();
    assert!(
        pairs.iter().all(|(key8, _)| *key8 != key8_i64(ERASED)),
        "no leaf holds the superseded key: {pairs:?}"
    );
    assert_eq!(pairs, expected_pairs, "every pair names P or C");
    // C's two pairs come from the previous leaves; P's section is read.
    assert_eq!(report.key_index_entries_carried, 1, "{report:?}");
    assert_eq!(report.key_index_sections_read, 1, "{report:?}");
    assert_eq!(
        report.key_index_field_pairs.get(USER_ID),
        Some(&4),
        "{report:?}"
    );

    // .cstat: exactly P's and C's segments; C's is rebuilt, not reused.
    let segments = cstat_segments(store.as_ref(), &head).await;
    let writer_ids: BTreeSet<Vec<u8>> = segments.iter().map(|s| s.writer_id.clone()).collect();
    assert_eq!(segments.len(), 2, "{segments:?}");
    assert_eq!(
        writer_ids,
        BTreeSet::from([p_hash.clone(), c.content_hash.clone()])
    );
    for segment in &segments {
        let (min, max, dictionary) = user_id_column(segment);
        assert_ne!(min, Some(ERASED), "{segment:?}");
        assert_ne!(max, Some(ERASED), "{segment:?}");
        assert!(
            dictionary.iter().all(|(value, _)| *value != ERASED),
            "{segment:?}"
        );
    }
    // If C's segment were reused from the baseline (the changed-hour filter
    // dropped), every value check above would still pass: this count is the
    // only assertion that catches the reuse. No known one-line change leaks
    // A's segment into the new `.cstat`.
    assert_eq!(
        store.full_gets_of(&c_key),
        1,
        "C's segment is rebuilt from its object, not reused"
    );

    // Stamps: none with 4242, and P's entry carries none.
    for entry in &entries {
        assert!(
            stamps_of(entry)
                .iter()
                .all(|(_, min, max)| *min != Some(ERASED) && *max != Some(ERASED)),
            "{entry:?}"
        );
    }
    let p_entry = entries
        .iter()
        .find(|e| e.content_hash == p_hash)
        .expect("P's entry");
    assert!(p_entry.declared_column_stats.is_empty(), "{p_entry:?}");
}
