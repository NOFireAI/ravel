//! ADR-0716 decision 5: a series holds one value kind within one shard buffer
//! (one flush, one segment), and may change kind between flushes.
#![allow(clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{TestClock, build_labels, tenant};
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_ingest::{
    IngestConfig, IngestPoint, IngestRouter, IngestValue, PendingAckBudget, WriteError, WriteMode,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, list_all};
use ravel_segment::{
    HistogramCounts, HistogramSample, HistogramSpan, HistogramValue, ReaderLimits, ResetHint,
    ValueKind,
};
use ravel_types::{METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantId, TimeRange};

const BASE_NS: i64 = 1_700_000_000_000_000_000;
const METRIC: &str = "req_latency";
const ACK_DEADLINE: Duration = Duration::from_secs(5);

/// One shard that flushes on every accepted write and never on age.
fn router(store: &Arc<dyn ObjectStoreBackend>, clock: &Arc<TestClock>) -> IngestRouter {
    IngestRouter::new(
        IngestConfig {
            shard_count: 1,
            target_bytes: 8,
            max_flush_delay: Duration::from_secs(3600),
            flush_tick: Duration::from_millis(20),
            ..IngestConfig::default()
        },
        Arc::clone(store),
        Signal::Metrics,
        clock.clone(),
        Arc::new(PendingAckBudget::new(0)),
    )
}

fn point(tenant: &TenantId, value: IngestValue) -> IngestPoint {
    let labels = build_labels(&[(METRIC_NAME_LABEL, METRIC)]);
    IngestPoint {
        series_id: SeriesId::compute(tenant, METRIC, &labels).expect("series id"),
        labels: Arc::new(labels),
        value,
    }
}

fn scalar(tenant: &TenantId, ts_ns: i64) -> IngestPoint {
    point(tenant, IngestValue::Scalar(Sample { ts_ns, value: 1.5 }))
}

fn histogram(tenant: &TenantId, ts_ns: i64) -> IngestPoint {
    let value = HistogramValue {
        scale: 2,
        zero_threshold: 1e-9,
        sum: Some(42.5),
        custom_values: None,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 3,
        }],
        negative_spans: vec![],
        counts: HistogramCounts::Int {
            zero_count: 1,
            count: 7,
            positive: vec![2, 3, 1],
            negative: vec![],
        },
        reset_hint: ResetHint::Yes,
    };
    point(
        tenant,
        IngestValue::Histogram(HistogramSample { ts_ns, value }),
    )
}

/// `(series id, value kind, sample count)` of every live segment a read pinned
/// to `tokens` resolves, one inner list per segment.
async fn live_series(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
    tokens: &[ravel_types::CommitToken],
    now_ns: i64,
) -> Vec<Vec<(SeriesId, ValueKind, u64)>> {
    let catalog = Catalog::new(
        Arc::clone(store),
        CatalogConfig {
            shard_count: 1,
            ..CatalogConfig::default()
        },
    )
    .expect("catalog config valid");
    let snapshot = catalog
        .resolve(
            &tenant.hash(),
            Signal::Metrics,
            TimeRange {
                start_ns: 0,
                end_ns: 10_000,
            },
            tokens,
            now_ns,
        )
        .await
        .expect("resolve");
    let limits = ReaderLimits::default();
    let mut segments = Vec::new();
    for segment in &snapshot.segments {
        let bytes = store
            .get(&segment.data_object_key, GetRange::Full)
            .await
            .expect("get data object")
            .data;
        let loc = ravel_segment::open_from_full(&bytes, limits).expect("open segment");
        let entries = ravel_segment::decode_catalog_v5(&loc.footer, loc.version, &bytes, limits)
            .expect("decode catalog");
        assert_eq!(entries.len(), 1, "the segment holds one series");
        segments.push(
            entries
                .iter()
                .map(|e| (e.entry.series_id, e.entry.value_kind, segment.sample_count))
                .collect(),
        );
    }
    segments
}

/// A batch with a scalar then a histogram point for one series is refused
/// typed, and nothing of it stays in the buffer: the next 5 scalar points of
/// that series flush as exactly 5 samples.
#[tokio::test]
async fn ingest_rejects_mixed_kind_within_one_buffer_as_invalid_argument() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let clock = TestClock::new(BASE_NS);
    let router = router(&store, &clock);
    let tenant = tenant("acme");

    let err = router
        .write_values(
            tenant.clone(),
            vec![scalar(&tenant, 1_000), histogram(&tenant, 2_000)],
            WriteMode::Strict,
            ACK_DEADLINE,
        )
        .await
        .expect_err("two kinds for one series in one buffer");
    assert!(
        matches!(err, WriteError::SeriesValueKindMismatch(_)),
        "{err:?}"
    );
    assert!(err.is_series_value_kind_mismatch());
    assert!(!err.is_retryable());
    let message = err.to_string();
    assert!(
        message.starts_with("series value-kind mismatch: series_id ")
            && message.contains("both scalar and histogram points in one shard buffer"),
        "{message}"
    );
    let snap = router.metrics().snapshot();
    assert_eq!(snap.series_id_collisions, 1);
    assert_eq!(snap.buffered_points_total, 0);
    assert!(
        list_all(store.as_ref(), "t/")
            .await
            .expect("list")
            .is_empty()
    );

    let points = (0..5).map(|i| scalar(&tenant, 3_000 + i)).collect();
    let receipt = router
        .write_values(tenant.clone(), points, WriteMode::Strict, ACK_DEADLINE)
        .await
        .expect("a batch of one kind is accepted");
    assert_eq!(router.metrics().snapshot().buffered_points_total, 5);
    let segments = live_series(&store, &tenant, &receipt.tokens, clock.now()).await;
    assert_eq!(
        segments,
        [[(scalar(&tenant, 0).series_id, ValueKind::Scalar, 5)]],
        "the refused batch left nothing in the buffer"
    );
    router.shutdown().await;
}

/// The kind check does not reach past a flush: 3 scalar samples in one flush
/// and 2 histogram samples in the next, for one label set, are both durable
/// and both visible, each in its own segment.
#[tokio::test]
async fn ingest_accepts_kind_change_across_flushes() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let clock = TestClock::new(BASE_NS);
    let router = router(&store, &clock);
    let tenant = tenant("acme");

    let mut tokens = Vec::new();
    for points in [
        (0..3)
            .map(|i| scalar(&tenant, 1_000 + i))
            .collect::<Vec<_>>(),
        (0..2).map(|i| histogram(&tenant, 2_000 + i)).collect(),
    ] {
        let receipt = router
            .write_values(tenant.clone(), points, WriteMode::Strict, ACK_DEADLINE)
            .await
            .expect("each flush holds one kind");
        assert_eq!(receipt.tokens.len(), 1);
        tokens.extend(receipt.tokens);
    }

    let mut segments = live_series(&store, &tenant, &tokens, clock.now()).await;
    segments.sort_by_key(|segment| std::cmp::Reverse(segment[0].2));
    let id = scalar(&tenant, 0).series_id;
    assert_eq!(
        segments,
        [
            [(id, ValueKind::Scalar, 3)],
            [(id, ValueKind::Histogram, 2)]
        ]
    );
    router.shutdown().await;
}

/// A batch of one kind that met the other kind in the buffer is refused while
/// that buffer is open and accepted, unchanged, after its flush.
#[tokio::test]
async fn a_batch_refused_for_the_buffered_kind_is_accepted_after_the_next_flush() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let router = IngestRouter::new(
        IngestConfig {
            shard_count: 1,
            max_flush_delay: Duration::from_secs(3600),
            max_flush_delay_idle: Duration::from_secs(3600),
            ..IngestConfig::default()
        },
        Arc::clone(&store),
        Signal::Metrics,
        TestClock::new(BASE_NS),
        Arc::new(PendingAckBudget::new(0)),
    );
    let tenant = tenant("acme");
    let write = async |point: IngestPoint, mode| {
        router
            .write_values(tenant.clone(), vec![point], mode, ACK_DEADLINE)
            .await
    };

    write(scalar(&tenant, 1_000), WriteMode::Buffered)
        .await
        .expect("the scalar is buffered");
    let refused = write(histogram(&tenant, 2_000), WriteMode::StrictArrival)
        .await
        .expect_err("the buffer holds the other kind");
    assert!(refused.is_series_value_kind_mismatch(), "{refused:?}");

    router.flush_all().await;
    let receipt = write(histogram(&tenant, 2_000), WriteMode::StrictArrival)
        .await
        .expect("the buffer has flushed");
    assert_eq!(receipt.tokens.len(), 1);
    router.shutdown().await;
}
