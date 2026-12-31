//! Delta series on the queryfrag wire (ADR-5698 decision 8).

use super::*;
use crate::fetcher::DeltaSeries;
use ravel_segment::ValueKind;

/// `m0` cumulative in an L0 object and delta in a compacted one, sharing the
/// timestamp 10.
async fn mixed_corpus(store: &MemoryStore) -> Vec<SegmentRef> {
    let cumulative = write_segment(
        store,
        0,
        0,
        100,
        &[SeriesDesc {
            metric: "m0".to_string(),
            samples: vec![(10, 5.0f64.to_bits()), (30, 6.0f64.to_bits())],
        }],
    )
    .await;
    vec![
        cumulative,
        write_l1_merged_kind(store, ValueKind::DeltaScalar).await,
    ]
}

async fn slice(
    store: &Arc<MemoryStore>,
    segments: &[SegmentRef],
    request: pb::FetchRequest,
) -> SliceResponse {
    let (fetcher, server) = spawn_worker(Arc::clone(store), segments.to_vec()).await;
    let response = SliceFetcher::fetch(&fetcher, request)
        .await
        .expect("the worker answers");
    server.abort();
    response
}

/// A worker holding a delta series answers a coordinator of the previous
/// protocol version `Unsupported` before it reads anything, and the current
/// one with its runs, each tagged: nothing hands the older coordinator a frame
/// whose temporality it would drop.
#[tokio::test]
async fn worker_with_delta_series_returns_unsupported_to_older_protocol_version() {
    let store = Arc::new(MemoryStore::new());
    let segments = mixed_corpus(&store).await;
    let mut older = pushdown_request(&segments, None);
    older.protocol_version = 5;
    let response = slice(&store, &segments, older).await;
    assert_eq!(response.status, pb::status::Code::Unsupported);
    assert!(response.scalar.is_empty() && response.histogram.is_empty());
    assert_eq!(response.accounting.total_s3_requests(), 0);

    let response = slice(&store, &segments, pushdown_request(&segments, None)).await;
    assert_eq!(response.status, pb::status::Code::Ok);
    let mut kinds: Vec<_> = response.scalar.iter().map(|r| r.value_kind).collect();
    kinds.sort();
    assert_eq!(kinds, vec![ValueKind::Scalar, ValueKind::DeltaScalar]);
}

/// A compacted delta run's per-sample provenance and its temporality both
/// cross the wire: the merge of the worker's runs is the merge of the local
/// ones, with the provenance column picking the delta sample at the timestamp
/// that object holds twice and the cumulative sample there kept beside it.
#[tokio::test]
async fn a_compacted_delta_run_crosses_the_wire_tagged() {
    let store = Arc::new(MemoryStore::new());
    let segments = mixed_corpus(&store).await;
    let fetcher = SegmentFetcher::new(store.clone());
    let accounting = PhaseAccounting::pooled_over(&QueryAccounting::new());
    let mut local = Vec::new();
    for seg in &segments {
        local.push(
            fetcher
                .fetch_soa_and_histograms_phase_accounted(
                    TENANT,
                    seg,
                    &[],
                    DeltaSeries::Return,
                    &accounting,
                )
                .await
                .expect("local fetch")
                .0,
        );
    }
    let remote = slice(&store, &segments, pushdown_request(&segments, None)).await;
    use ravel_promql::Temporality::{Cumulative, Delta};
    let want = vec![
        (10, 5.0f64.to_bits(), Cumulative),
        (10, 1.0f64.to_bits(), Delta),
        (20, 2.0f64.to_bits(), Delta),
        (30, 6.0f64.to_bits(), Cumulative),
    ];
    for (side, runs) in [("local", local), ("remote", vec![remote.scalar])] {
        let merged = merge_soa_runs(runs, usize::MAX, usize::MAX).expect("merge");
        assert_eq!(merged.len(), 1, "{side}: one series");
        let got: Vec<_> = merged[0]
            .samples
            .iter()
            .enumerate()
            .map(|(i, s)| (s.ts_ns, s.value.to_bits(), merged[0].temporality().at(i)))
            .collect();
        assert_eq!(got, want, "{side}");
    }
}

/// A partial aggregate has no temporality, so a slice holding any delta series
/// declines the pushdown, reporting what it read.
#[tokio::test]
async fn worker_partial_aggregate_declines_a_delta_series() {
    let store = Arc::new(MemoryStore::new());
    let segments = mixed_corpus(&store).await;
    let count = pb::PartialAggregateRequest {
        want_count: true,
        ..Default::default()
    };
    let response = slice(&store, &segments, pushdown_request(&segments, Some(count))).await;
    assert_eq!(response.status, pb::status::Code::Unsupported);
    assert!(
        response.status_message.contains("delta"),
        "{}",
        response.status_message
    );
    assert!(response.partials.is_empty());
    assert!(response.accounting.total_s3_bytes() > 0);

    let cumulative = &segments[..1];
    let response = slice(
        &store,
        cumulative,
        pushdown_request(cumulative, Some(count)),
    )
    .await;
    assert_eq!(response.status, pb::status::Code::Ok);
    assert_eq!(response.partials.len(), 1);
    assert_eq!(response.partials[0].count, Some(2));
}
