//! Delta-temporality metrics through the OTAP endpoint of a started server
//! (ADR-5698 decision 3). `delta_ingest_e2e.rs` is its OTLP twin and the
//! library's `delta_gate_tests` covers a stale view and a view that changes
//! inside one batch.
//!
//! An OTAP batch whose points are refused is acknowledged `OK` and the
//! rejection counter alone says what it lost (docs/otap-ingest.md), so each
//! refusal here is read from that counter and from what the store holds.

#![cfg(feature = "otap")]
#![allow(clippy::expect_used)]

#[path = "support/delta_ingest.rs"]
mod delta_ingest;
#[path = "support/delta_ingest_otap.rs"]
mod delta_ingest_otap;

use std::sync::Arc;
use std::time::Duration;

use delta_ingest::{
    activate_rseg_8, base_s, config, init_at_rseg_7, query, start, stop, stored_series, structural,
    values,
};
use delta_ingest_otap::{
    CUMULATIVE, DELTA, TemporalityColumn, assert_ok, assert_view_stale, batch,
    exponential_histogram_batch, histogram, send, sum, with_temporality,
};
use ravel_catalog::compat::COMPAT_KEY;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, ScriptedFault, Sequence};
use ravel_object_store::memory::MemoryStore;
use ravel_segment::ValueKind;
use ravel_server::{Mode, Running};
use serde_json::json;

const DELTA_PAIR: (ValueKind, u64) = (ValueKind::DeltaScalar, 2);

async fn start_at(active: u16) -> (Arc<dyn ObjectStoreBackend>, Running) {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    init_at_rseg_7(store.as_ref()).await;
    if active == 8 {
        activate_rseg_8(store.as_ref()).await;
    }
    let running = start(&store, config(Mode::All)).await;
    (store, running)
}

/// What [`stored_series`] answers once the store holds a data object.
async fn wait_stored(store: &dyn ObjectStoreBackend) -> Vec<(u16, Vec<(ValueKind, u64)>)> {
    for _ in 0..1_000 {
        let series = stored_series(store).await;
        if !series.is_empty() {
            return series;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("no data object was stored");
}

/// A Sum and a Histogram of delta points are stored with their own kind and
/// read back as changes, in both ack modes.
#[tokio::test]
async fn delta_sum_over_otap_is_returned_by_promql_increase() {
    for mode in ["strict", "buffered"] {
        let (store, running) = start_at(8).await;
        let grpc = running.grpc_addr.expect("a gRPC listener");
        let t = base_s();
        let sent = batch(
            &[sum("requests", DELTA, &[(t, 3.0), (t + 10, 5.0)])],
            &[histogram(
                "size",
                DELTA,
                &[(t, [2, 2, 0], 6.0), (t + 10, [0, 4, 0], 6.0)],
            )],
        );
        let status = send(grpc, mode, sent).await;
        assert_ok(&status);
        assert_eq!(status.status_message.is_empty(), mode == "buffered");
        // The Sum, and three buckets, a sum and a count.
        assert_eq!(
            wait_stored(store.as_ref()).await,
            [(8, vec![DELTA_PAIR; 6])]
        );
        for (promql, want) in [
            ("increase(requests_total[1m])", "8"),
            ("resets(requests_total[1m])", "0"),
            ("increase(size_count[1m])", "8"),
            (
                "histogram_quantile(0.625, sum by (le) (increase(size_bucket[1m])))",
                "1.5",
            ),
        ] {
            assert_eq!(values(&running, promql, t + 20).await, [want], "{promql}");
        }
        assert_eq!(structural(&running).await, 0);
        stop(running).await;
    }
}

/// While `rseg` 7 is active the delta points of a batch are dropped and
/// counted, and its cumulative points are stored.
#[tokio::test]
async fn delta_is_rejected_over_otap_while_rseg_active_is_7() {
    for mode in ["strict", "buffered"] {
        let (store, running) = start_at(7).await;
        let grpc = running.grpc_addr.expect("a gRPC listener");
        let t = base_s();
        let delta = || sum("requests", DELTA, &[(t, 3.0), (t + 10, 5.0)]);
        assert_ok(&send(grpc, mode, batch(&[delta()], &[])).await);
        assert_eq!(structural(&running).await, 2);
        assert_eq!(stored_series(store.as_ref()).await, []);

        let total = sum("total", CUMULATIVE, &[(t, 100.0)]);
        assert_ok(&send(grpc, mode, batch(&[total, delta()], &[])).await);
        assert_eq!(structural(&running).await, 4);
        assert_eq!(
            wait_stored(store.as_ref()).await,
            [(7, vec![(ValueKind::Scalar, 1)])]
        );
        assert_eq!(values(&running, "total_total", t + 20).await, ["100"]);
        assert_eq!(query(&running, "requests_total", t + 20).await, json!([]));
        stop(running).await;
    }
}

/// An open gate admits no exponential histogram over OTAP, and a Sum whose
/// temporality is null, missing or out of range is refused too. Each counts as
/// a structural rejection and stores nothing.
#[tokio::test]
async fn an_open_gate_admits_no_other_otap_rejection() {
    let (store, running) = start_at(8).await;
    let grpc = running.grpc_addr.expect("a gRPC listener");
    let t = base_s();
    let points = || batch(&[sum("requests", DELTA, &[(t, 3.0), (t + 10, 5.0)])], &[]);
    let refused = [
        exponential_histogram_batch(2),
        with_temporality(points(), TemporalityColumn::Holds(vec![None])),
        with_temporality(points(), TemporalityColumn::Missing),
        with_temporality(points(), TemporalityColumn::Holds(vec![Some(0)])),
        with_temporality(points(), TemporalityColumn::Holds(vec![Some(3)])),
        with_temporality(points(), TemporalityColumn::Holds(vec![Some(-1)])),
    ];
    for (sent, batch) in (1..).zip(refused) {
        assert_ok(&send(grpc, "strict", batch).await);
        assert_eq!(structural(&running).await, 2 * sent, "batch {sent}");
    }
    assert_eq!(stored_series(store.as_ref()).await, []);

    // The rewritten batch is refused for its temporality alone.
    let delta = with_temporality(points(), TemporalityColumn::Holds(vec![Some(DELTA)]));
    assert_ok(&send(grpc, "strict", delta).await);
    assert_eq!(structural(&running).await, 12);
    assert_eq!(stored_series(store.as_ref()).await, [(8, vec![DELTA_PAIR])]);
    stop(running).await;
}

/// A server that has not read `sys/compat` refuses a batch with delta points
/// `UNAVAILABLE` and stores and counts none of it. The retry is stored once the
/// view has read.
#[tokio::test]
async fn an_otap_batch_is_refused_until_the_view_has_read() {
    const FAILED_READS: usize = 3;
    let inner = MemoryStore::new();
    init_at_rseg_7(&inner).await;
    activate_rseg_8(&inner).await;
    let mut failing = Sequence::new(Op::Get).with_key_contains(COMPAT_KEY);
    // The read of the first server, which provisions the tenant so that the
    // second one's refusals are not those of a first touch.
    failing = failing.then_passthrough();
    for _ in 0..FAILED_READS {
        failing = failing.then_fault(ScriptedFault::Transient("503".to_string()));
    }
    let faults = Arc::new(FaultStore::new(
        inner,
        FaultPlan::empty().with_sequence(failing),
    ));
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    let t = base_s();
    let first = start(&store, config(Mode::All)).await;
    let seed = batch(&[sum("seed", CUMULATIVE, &[(t, 1.0)])], &[]);
    assert_ok(&send(first.grpc_addr.expect("a gRPC listener"), "strict", seed).await);
    stop(first).await;
    let seeded = (8, vec![(ValueKind::Scalar, 1)]);
    assert_eq!(stored_series(store.as_ref()).await, [seeded.clone()]);

    let running = start(&store, config(Mode::All)).await;
    let grpc = running.grpc_addr.expect("a gRPC listener");
    let sent = || batch(&[sum("requests", DELTA, &[(t, 3.0), (t + 10, 5.0)])], &[]);
    assert_view_stale(&send(grpc, "buffered", sent()).await);
    let mut status = send(grpc, "strict", sent()).await;
    assert_view_stale(&status);
    assert_eq!(stored_series(store.as_ref()).await, [seeded.clone()]);
    assert_eq!(structural(&running).await, 0);

    for _ in 0..200 {
        if !status.status_message.contains("sys/compat view is stale") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        status = send(grpc, "strict", sent()).await;
    }
    assert_ok(&status);
    assert_eq!(
        faults.fault_count(Op::Get, FaultKind::Transient),
        FAILED_READS as u64
    );
    let stored = stored_series(store.as_ref()).await;
    assert_eq!(stored.len(), 2, "one object more: {stored:?}");
    assert!(stored.contains(&seeded), "{stored:?}");
    assert!(stored.contains(&(8, vec![DELTA_PAIR])), "{stored:?}");
    stop(running).await;
}
