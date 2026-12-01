//! `ravel-cli erase status` output, through `erase::status_to`, the function
//! `erase::status` (and so `main.rs`'s `erase status` arm) writes stdout with.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use ravel_cli::erase::{self, status_to};
use ravel_cli::maintain::SignalArg;
use ravel_commit::{erasure, keys};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_proto::commit::v1::{ErasureBucketDrop, ErasureCompletion};
use ravel_types::{Signal, TenantId};
use uuid::Uuid;

const TENANT: &str = "acme";

const PENDING_ID: Uuid = Uuid::from_u128(1);
const COMPLETED_ID: Uuid = Uuid::from_u128(2);
const UNKNOWN_ID: Uuid = Uuid::from_u128(3);

async fn status_output(
    store: &dyn ObjectStoreBackend,
    request_id: Option<Uuid>,
) -> anyhow::Result<String> {
    let mut out = Vec::new();
    status_to(&mut out, store, TENANT, SignalArg::Metrics, request_id).await?;
    Ok(String::from_utf8(out).expect("utf-8 output"))
}

/// A pending request (`.dreq` only) and a completed one (`.done` only).
async fn seed_requests(store: Arc<dyn ObjectStoreBackend>) {
    let tenant_hash = TenantId::new(TENANT).hash();
    erase::submit(
        store.clone(),
        TENANT,
        SignalArg::Metrics,
        vec![("user_id".to_string(), "u1".to_string())],
        10,
        20,
        "dsar-1".to_string(),
        PENDING_ID,
        5,
    )
    .await
    .expect("submit pending");
    let completion = ErasureCompletion {
        format_version: erasure::FORMAT_VERSION,
        tenant_hash: tenant_hash.0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
        request_id: COMPLETED_ID.to_string(),
        predicate_hash: vec![0x11; 32],
        bucket_drops: vec![ErasureBucketDrop {
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            shard: 3,
            ingest_hour_bucket: 100,
            dropped_count: 7,
        }],
        requested_unix_ns: 1,
        completed_unix_ns: 2,
        deferral_cause: 0,
    };
    let done_key =
        keys::erasure_completion_key(&tenant_hash, Signal::Metrics, COMPLETED_ID).expect("key");
    store
        .put(
            &done_key,
            erasure::encode_completion(&completion),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("write .done");
}

const PENDING_LINES: &str = "00000000-0000-0000-0000-000000000001: PENDING
  created_unix_ns: 5
  predicate: user_id=u1
  event-time window: [10, 20)
  reason: dsar-1
";

const COMPLETED_LINES: &str = "00000000-0000-0000-0000-000000000002: COMPLETED
  requested_unix_ns: 1
  completed_unix_ns: 2
  deferral cause: none (completed cleanly)
  per-bucket dropped counts (1 bucket(s), 7 record(s) total):
    signal=1 shard=3 ingest_hour_bucket=100 dropped_count=7
";

const UNKNOWN_LINES: &str =
    "00000000-0000-0000-0000-000000000003: UNKNOWN (no .dreq and no .done for this request id)\n";

/// The request lines `erase status` printed before the legal-hold notice
/// existed, byte for byte, in both forms, with no hold anywhere.
#[tokio::test]
async fn request_lines_are_unchanged() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    assert_eq!(
        status_output(store.as_ref(), None).await.expect("status"),
        "no erasure requests for tenant acme signal Metrics\n"
    );

    seed_requests(store.clone()).await;
    assert_eq!(
        status_output(store.as_ref(), None).await.expect("status"),
        format!("{PENDING_LINES}{COMPLETED_LINES}")
    );
    assert_eq!(
        status_output(store.as_ref(), Some(PENDING_ID))
            .await
            .expect("status"),
        PENDING_LINES
    );
    assert_eq!(
        status_output(store.as_ref(), Some(COMPLETED_ID))
            .await
            .expect("status"),
        COMPLETED_LINES
    );
    assert_eq!(
        status_output(store.as_ref(), Some(UNKNOWN_ID))
            .await
            .expect("status"),
        UNKNOWN_LINES
    );
}
