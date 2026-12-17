//! Mixed-version tests of ADR-5255 decision 12 step 3: a build from before
//! the count-index record fields meets a version 3 compaction record or a
//! version 2 rewrite record, refuses it with its typed newer-format error and
//! writes nothing.
//!
//! The boundary lane that runs the previous release's image (the pattern of
//! ADR-4233 decision 7) is disabled until v0.35, so these tests simulate that
//! reader in-process: each decode below is the previous release's, a prost
//! decode followed by a test-only copy of the version range check it shipped
//! (`check_format_version(Compaction, v, 1, 2)` in `validate_compaction`, and
//! `check_format_version(v)` against `FORMAT_VERSION` 1 in `validate_rewrite`)
//! and then this build's own validation. This build's validation accepts both
//! records, so the copied range check is the only thing that can refuse them.
//! From v0.35 the boundary lane replaces these tests.

#![allow(clippy::expect_used)]

use bytes::Bytes;
use prost::Message;
use ravel_commit::erasure::{self, ErasureError};
use ravel_commit::keys;
use ravel_commit::record::{self, RecordError, RecordKind};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::commit::v1::{
    CompactionInputIdentity, CompactionPart, CompactionRecord, CountIndexRef, RewriteDrop,
    RewriteRecord,
};

const TENANT: [u8; 16] = [0x5a; 16];

/// The previous release's compaction record version range, copied from its
/// `validate_compaction`.
fn previous_release_compaction_range(version: u32) -> Result<(), RecordError> {
    if (1..=2).contains(&version) {
        Ok(())
    } else {
        Err(RecordError::UnsupportedRecordFormatVersion {
            kind: RecordKind::Compaction,
            min: 1,
            max: 2,
            actual: version,
        })
    }
}

/// The previous release's `decode_compaction`.
fn previous_release_decode_compaction(bytes: &[u8]) -> Result<CompactionRecord, RecordError> {
    let record = CompactionRecord::decode(bytes)?;
    previous_release_compaction_range(record.format_version)?;
    record::validate_compaction(&record)?;
    Ok(record)
}

/// The previous release's rewrite record version check, copied from its
/// `validate_rewrite`: version 1 only.
fn previous_release_rewrite_range(version: u32) -> Result<(), ErasureError> {
    if version == 1 {
        Ok(())
    } else {
        Err(ErasureError::UnsupportedFormatVersion {
            expected: 1,
            actual: version,
        })
    }
}

/// The previous release's `decode_rewrite`.
fn previous_release_decode_rewrite(bytes: &[u8]) -> Result<RewriteRecord, ErasureError> {
    let record = RewriteRecord::decode(bytes)?;
    previous_release_rewrite_range(record.format_version)?;
    erasure::validate_rewrite(&record)?;
    Ok(record)
}

fn count_index() -> CountIndexRef {
    CountIndexRef {
        kind: record::COUNT_INDEX_KIND,
        container_version: 1,
        blake3: vec![0xc1; 32],
        size: 4096,
    }
}

fn inputs() -> Vec<CompactionInputIdentity> {
    vec![CompactionInputIdentity {
        writer_id: uuid::Uuid::from_u128(7).to_string(),
        writer_epoch: 1,
        writer_seq: 1,
    }]
}

fn part() -> CompactionPart {
    CompactionPart {
        part_index: 0,
        first_series_id: vec![0; 16],
        last_series_id: vec![0xff; 16],
        content_hash: vec![0x42; 32],
        object_size: 10,
        sample_count: 1,
        series_count: 1,
        run_count: 1,
        min_event_ts_ns: 0,
        max_event_ts_ns: 1,
        segment_format_version: 3,
        declared_column_stats: Vec::new(),
    }
}

/// A plain compaction record, version stamped by content: 3 with
/// `count_index`, else 1.
fn compaction(index: Option<CountIndexRef>) -> CompactionRecord {
    let inputs = inputs();
    let mut record = CompactionRecord {
        format_version: 0,
        tenant_hash: TENANT.to_vec(),
        signal: ravel_commit::signal::to_proto(ravel_types::Signal::Logs) as i32,
        shard: 0,
        ingest_hour_bucket: 495_734,
        level: 1,
        input_set_hash: erasure::compute_compaction_input_set_hash(&inputs).to_vec(),
        inputs,
        parts: vec![part()],
        created_unix_ns: 1,
        superseded_record_key: String::new(),
        count_index: index,
    };
    record::stamp_compaction_format_version(&mut record);
    record
}

/// A rewrite record over the plain inputs, version stamped by content: 2
/// with `count_index`, else 1.
fn rewrite(index: Option<CountIndexRef>) -> RewriteRecord {
    let inputs = inputs();
    let request_ids = vec![uuid::Uuid::from_u128(1).to_string()];
    let mut record = RewriteRecord {
        format_version: 0,
        tenant_hash: TENANT.to_vec(),
        signal: ravel_commit::signal::to_proto(ravel_types::Signal::Logs) as i32,
        shard: 0,
        ingest_hour_bucket: 495_734,
        input_set_hash: erasure::compute_rewrite_input_set_hash(&inputs, None, &request_ids)
            .to_vec(),
        inputs,
        parts: vec![part()],
        drops: request_ids
            .into_iter()
            .map(|request_id| RewriteDrop {
                request_id,
                dropped_count: 1,
            })
            .collect(),
        created_unix_ns: 1,
        superseded_record_key: String::new(),
        count_index: index,
    };
    erasure::stamp_rewrite_format_version(&mut record);
    record
}

/// Every key in `store` with its bytes.
async fn contents(store: &MemoryStore) -> Vec<(String, Bytes)> {
    let mut out = Vec::new();
    for meta in list_all(store, "").await.expect("list") {
        let got = store
            .get(&meta.key, GetRange::Full)
            .await
            .expect("get listed key");
        out.push((meta.key, got.data));
    }
    out
}

/// The previous release's re-encode of the compaction record at `key`: read it
/// through its decode, then publish a version 2 record that supersedes it.
async fn previous_release_reencode_compaction(
    store: &MemoryStore,
    key: &str,
) -> Result<String, RecordError> {
    let got = store
        .get(key, GetRange::Full)
        .await
        .expect("record present");
    let predecessor = previous_release_decode_compaction(&got.data)?;
    let successor = CompactionRecord {
        format_version: record::COMPACTION_SUPERSEDING_FORMAT_VERSION,
        input_set_hash: erasure::compute_superseding_compaction_input_set_hash(
            &predecessor.inputs,
            key,
        )
        .to_vec(),
        superseded_record_key: key.to_string(),
        ..predecessor
    };
    let successor_key = keys::compaction_record_key_for(&successor).expect("successor key");
    store
        .put(
            &successor_key,
            record::encode_compaction(&successor),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put successor");
    Ok(successor_key)
}

/// The previous release's erasure rewrite of the rewrite record at `key`:
/// read it through its decode, then publish a rewrite that supersedes it.
async fn previous_release_rewrite_again(
    store: &MemoryStore,
    key: &str,
) -> Result<String, ErasureError> {
    let got = store
        .get(key, GetRange::Full)
        .await
        .expect("record present");
    let predecessor = previous_release_decode_rewrite(&got.data)?;
    let request_ids = vec![uuid::Uuid::from_u128(2).to_string()];
    let successor = RewriteRecord {
        format_version: erasure::FORMAT_VERSION,
        inputs: Vec::new(),
        input_set_hash: erasure::compute_rewrite_input_set_hash(&[], Some(key), &request_ids)
            .to_vec(),
        drops: request_ids
            .into_iter()
            .map(|request_id| RewriteDrop {
                request_id,
                dropped_count: 1,
            })
            .collect(),
        superseded_record_key: key.to_string(),
        ..predecessor
    };
    let successor_key = keys::rewrite_record_key_for(&successor).expect("successor key");
    store
        .put(
            &successor_key,
            erasure::encode_rewrite(&successor),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put successor");
    Ok(successor_key)
}

/// ADR-5255 decision 12 step 3: the previous release meets a version 3
/// compaction record, refuses it with its typed newer-format error and writes
/// nothing. The same reader re-encodes a version 1 record of the same inputs
/// (the same key), so the refusal is the version, not the fixture. The boundary
/// lane replaces this test from v0.35.
#[tokio::test]
async fn previous_release_refuses_v3_compaction_record() {
    let v3 = compaction(Some(count_index()));
    assert_eq!(
        v3.format_version,
        record::COMPACTION_COUNT_INDEX_FORMAT_VERSION
    );
    let key = keys::compaction_record_key_for(&v3).expect("key");
    record::decode_compaction(&record::encode_compaction(&v3)).expect("this build reads v3");

    let store = MemoryStore::new();
    store
        .put(
            &key,
            record::encode_compaction(&v3),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("seed v3");
    let before = contents(&store).await;

    let err = previous_release_reencode_compaction(&store, &key)
        .await
        .expect_err("the previous release refuses a version 3 record");
    assert_eq!(
        err,
        RecordError::UnsupportedRecordFormatVersion {
            kind: RecordKind::Compaction,
            min: 1,
            max: 2,
            actual: 3,
        }
    );
    assert!(err.is_newer_format_version());
    assert_eq!(contents(&store).await, before, "nothing is written");

    // Control: the same reader acts on the version 1 record of the same key.
    let v1 = compaction(None);
    assert_eq!(keys::compaction_record_key_for(&v1).expect("v1 key"), key);
    let store = MemoryStore::new();
    store
        .put(
            &key,
            record::encode_compaction(&v1),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("seed v1");
    let written = previous_release_reencode_compaction(&store, &key)
        .await
        .expect("the previous release re-encodes a version 1 record");
    assert_eq!(contents(&store).await.len(), 2, "{written} was written");
}

/// The rewrite-record twin of [`previous_release_refuses_v3_compaction_record`]:
/// the previous release meets a version 2 rewrite record, refuses it with its
/// typed newer-format error and writes nothing, and acts on the version 1
/// record of the same key. The boundary lane replaces this test from v0.35.
#[tokio::test]
async fn previous_release_refuses_v2_rewrite_record() {
    let v2 = rewrite(Some(count_index()));
    assert_eq!(
        v2.format_version,
        erasure::REWRITE_COUNT_INDEX_FORMAT_VERSION
    );
    let key = keys::rewrite_record_key_for(&v2).expect("key");
    erasure::decode_rewrite(&erasure::encode_rewrite(&v2)).expect("this build reads v2");

    let store = MemoryStore::new();
    store
        .put(
            &key,
            erasure::encode_rewrite(&v2),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("seed v2");
    let before = contents(&store).await;

    let err = previous_release_rewrite_again(&store, &key)
        .await
        .expect_err("the previous release refuses a version 2 rewrite record");
    assert_eq!(
        err,
        ErasureError::UnsupportedFormatVersion {
            expected: 1,
            actual: 2,
        }
    );
    assert!(err.is_newer_format_version());
    assert_eq!(contents(&store).await, before, "nothing is written");

    let v1 = rewrite(None);
    assert_eq!(keys::rewrite_record_key_for(&v1).expect("v1 key"), key);
    let store = MemoryStore::new();
    store
        .put(
            &key,
            erasure::encode_rewrite(&v1),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("seed v1");
    let written = previous_release_rewrite_again(&store, &key)
        .await
        .expect("the previous release rewrites a version 1 record");
    assert_eq!(contents(&store).await.len(), 2, "{written} was written");
}
