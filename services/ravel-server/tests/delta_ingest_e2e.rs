//! Delta-temporality metrics through the OTLP endpoints of a started server
//! (ADR-5698 decisions 3, 4, 5, 7 and 9): accepted while `rseg` 8 is active,
//! refused for the delta points alone while it is not, and refused whole with a
//! retryable status while the server does not know.
//!
//! The view here is a real one, read from the store of the test. What needs a
//! clock of its own, a view past its horizon and a view that changes inside one
//! request, is in the library's `delta_gate_tests`. OTAP is in
//! `delta_ingest_otap_e2e.rs`.

#![allow(clippy::expect_used)]

#[path = "support/delta_ingest.rs"]
mod delta_ingest;

use std::sync::Arc;
use std::time::Duration;

use delta_ingest::{
    Cumulative, DEPLOYMENT_KEY, Delta, NOT_ACTIVE, NS_PER_SEC, TENANT, TOKEN, Transport, UNKEYED,
    activate_rseg_8, base_s, config, counter, exponential_histogram, export, gauge, histogram,
    init_at_rseg_7, query, scrape, start, stop, store_metrics, stored, stored_series, structural,
    sum, two_sided_exponential_histogram, values,
};
use ravel_catalog::compat::COMPAT_KEY;
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, ScriptedFault, Sequence};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, list_all};
use ravel_segment::ValueKind;
use ravel_server::maintain::SharedClock;
use ravel_server::{Mode, Running};
use serde_json::json;

/// An empty store with `rseg` active at 8.
async fn store_at_rseg_8() -> Arc<dyn ObjectStoreBackend> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    init_at_rseg_7(store.as_ref()).await;
    activate_rseg_8(store.as_ref()).await;
    store
}

/// Wait until the store holds `objects` data objects.
async fn wait_stored(store: &dyn ObjectStoreBackend, objects: usize) {
    for _ in 0..1_000 {
        if stored(store).await.len() >= objects {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{objects} data objects were not stored");
}

/// Three delta points 10 s apart are stored with their own kind, and every
/// PromQL function of decision 7 reads them as changes: read as running totals
/// the same values have a counter reset and another increase.
async fn a_delta_sum_is_stored_and_read_back(transport: Transport, mode: &'static str) {
    let store = store_at_rseg_8().await;
    let running = start(&store, config(Mode::All)).await;
    let t = base_s();
    let points = [(t, 3.0), (t + 10, 5.0), (t + 20, 4.0)];
    let answer = export(
        &running,
        transport,
        mode,
        vec![sum("requests", Delta, &points)],
    )
    .await;
    answer.assert_accepted();
    assert_eq!(answer.tokens.is_empty(), mode == "buffered", "{answer:?}");
    wait_stored(store.as_ref(), 1).await;
    assert_eq!(
        stored_series(store.as_ref()).await,
        [(8, vec![(ValueKind::DeltaScalar, 3)])]
    );
    for (promql, want) in [
        ("increase(requests_total[1m])", "12"),
        ("sum_over_time(requests_total[1m])", "12"),
        ("rate(requests_total[1m])", "0.2"),
        ("irate(requests_total[1m])", "0.4"),
        ("resets(requests_total[1m])", "0"),
        ("requests_total", "4"),
    ] {
        assert_eq!(values(&running, promql, t + 30).await, [want], "{promql}");
    }
    assert_eq!(structural(&running).await, 0);
    stop(running).await;
}

#[tokio::test]
async fn delta_sum_over_otlp_http_is_returned_by_promql_increase() {
    for mode in ["strict", "buffered"] {
        a_delta_sum_is_stored_and_read_back(Transport::Http, mode).await;
    }
}

#[tokio::test]
async fn delta_sum_over_otlp_grpc_is_returned_by_promql_increase() {
    for mode in ["strict", "buffered"] {
        a_delta_sum_is_stored_and_read_back(Transport::Grpc, mode).await;
    }
}

/// A retry after a lost acknowledgement stores the points again, and no answer
/// counts them twice.
#[tokio::test]
async fn delta_request_sent_twice_gives_the_same_answer_as_once() {
    let store = store_at_rseg_8().await;
    let running = start(&store, config(Mode::All)).await;
    let t = base_s();
    let request = || {
        vec![
            sum("requests", Delta, &[(t, 3.0), (t + 10, 5.0)]),
            exponential_histogram("latency", Delta, &[(t, 4, 6.0), (t + 10, 2, 3.0)]),
        ]
    };
    let queries = [
        "increase(requests_total[1m])",
        "count_over_time(requests_total[1m])",
        "histogram_count(increase(latency[1m]))",
        "histogram_sum(increase(latency[1m]))",
    ];
    let mut answers = Vec::new();
    for sent in 1..=2 {
        store_metrics(&running, request()).await;
        assert_eq!(stored(store.as_ref()).await.len(), sent, "one object each");
        let mut answer = Vec::new();
        for promql in queries {
            answer.extend(values(&running, promql, t + 20).await);
        }
        answers.push(answer);
    }
    assert_eq!(answers[0], ["8", "2", "6", "9"]);
    assert_eq!(answers[1], answers[0]);
    stop(running).await;
}

/// Two senders of one series at one timestamp are read as one point, the one
/// stored last, whose value is the whole answer. The collision counter sees two
/// values that share a flush buffer and not two that do not.
#[tokio::test]
async fn two_delta_values_at_one_timestamp_are_read_as_one_point() {
    let store = store_at_rseg_8().await;
    let running = start(&store, config(Mode::All)).await;
    let t = base_s();
    let collisions = async || {
        counter(
            &scrape(&running).await,
            "ravel_ingest_delta_timestamp_collisions_total",
            &[r#"signal="metrics""#],
        )
    };
    for value in [3.0, 5.0] {
        store_metrics(&running, vec![sum("requests", Delta, &[(t, value)])]).await;
    }
    assert_eq!(stored(store.as_ref()).await.len(), 2);
    for (promql, want) in [
        ("count_over_time(requests_total[1m])", "1"),
        ("increase(requests_total[1m])", "5"),
    ] {
        assert_eq!(values(&running, promql, t + 20).await, [want], "{promql}");
    }
    assert_eq!(collisions().await, 0);

    store_metrics(&running, vec![sum("errors", Delta, &[(t, 3.0), (t, 5.0)])]).await;
    assert_eq!(
        values(&running, "count_over_time(errors_total[1m])", t + 20).await,
        ["1"]
    );
    assert_eq!(collisions().await, 1);
    stop(running).await;
}

/// Points of both temporalities for one series in one flush buffer are refused:
/// a strict request with a 400, a buffered one after its acknowledgement, where
/// its points count as lost.
#[tokio::test]
async fn one_series_in_both_temporalities_is_refused_in_one_flush_buffer() {
    let store = store_at_rseg_8().await;
    let running = start(&store, config(Mode::All)).await;
    let t = base_s();
    let both = || {
        vec![
            sum("requests", Cumulative, &[(t, 100.0)]),
            sum("requests", Delta, &[(t + 10, 5.0)]),
        ]
    };
    let strict = export(&running, Transport::Http, "strict", both()).await;
    assert_eq!(strict.status, 400, "{strict:?}");
    assert!(
        strict.text.contains("series value-kind mismatch"),
        "{strict:?}"
    );

    export(&running, Transport::Http, "buffered", both())
        .await
        .assert_accepted();
    let mut lost = 0;
    for _ in 0..1_000 {
        lost = counter(
            &scrape(&running).await,
            "ravel_ingest_acknowledged_rows_lost_total",
            &[r#"signal="metrics""#, r#"cause="merge_refused""#],
        );
        if lost > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(lost, 2);
    assert_eq!(stored_series(store.as_ref()).await, []);
    stop(running).await;
}

/// The server keeps no state for a delta series, so the answers over points
/// from before and after a restart are the ones one process gives.
#[tokio::test]
async fn restart_between_two_delta_points_changes_no_answer() {
    let t = base_s();
    let mut answers = Vec::new();
    for restart in [false, true] {
        let store = store_at_rseg_8().await;
        let mut running = start(&store, config(Mode::All)).await;
        store_metrics(&running, vec![sum("requests", Delta, &[(t, 7.0)])]).await;
        if restart {
            stop(running).await;
            running = start(&store, config(Mode::All)).await;
        }
        // Below the first value: a running total would have reset here.
        store_metrics(&running, vec![sum("requests", Delta, &[(t + 10, 2.0)])]).await;
        let mut answer = Vec::new();
        for promql in [
            "increase(requests_total[1m])",
            "rate(requests_total[1m])",
            "resets(requests_total[1m])",
        ] {
            answer.extend(values(&running, promql, t + 20).await);
        }
        answers.push(answer);
        stop(running).await;
    }
    assert_eq!(answers[0], ["9", "0.15", "0"]);
    assert_eq!(answers[1], answers[0]);
}

/// One request with a cumulative Sum, a gauge, and the three delta types, six
/// delta points in all.
fn mixed_request(t: i64) -> Vec<opentelemetry_proto::tonic::metrics::v1::Metric> {
    vec![
        sum("total", Cumulative, &[(t, 100.0), (t + 10, 130.0)]),
        sum("requests", Delta, &[(t, 3.0), (t + 10, 5.0)]),
        gauge("depth", &[(t + 10, 6.0)]),
        histogram(
            "size",
            Delta,
            &[(t, [2, 2, 0], 6.0), (t + 10, [0, 4, 0], 6.0)],
        ),
        exponential_histogram("latency", Delta, &[(t, 4, 6.0), (t + 10, 4, 6.0)]),
    ]
}

/// While `rseg` 7 is active every delta point is a permanent rejection with the
/// cause in the text and under the structural counter, and the cumulative
/// points of the same request are stored, at RSEG 7.
async fn delta_is_rejected_while_rseg_active_is_7(transport: Transport, mode: &'static str) {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    init_at_rseg_7(store.as_ref()).await;
    let running = start(&store, config(Mode::All)).await;
    let t = base_s();

    let only_delta = vec![sum(
        "requests",
        Delta,
        &[(t, 1.0), (t + 1, 1.0), (t + 2, 1.0)],
    )];
    let answer = export(&running, transport, mode, only_delta).await;
    answer.assert_rejected(3, NOT_ACTIVE);
    assert_eq!(answer.tokens, "", "nothing was written");
    assert_eq!(structural(&running).await, 3);
    assert_eq!(stored_series(store.as_ref()).await, []);

    let answer = export(&running, transport, mode, mixed_request(t)).await;
    assert_eq!(answer.status, 200, "{answer:?}");
    let partial = answer.partial.expect("a partial success");
    assert_eq!(partial.rejected_data_points, 6);
    assert_eq!(
        partial.error_message,
        format!("{NOT_ACTIVE}2 data points (x6)")
    );
    assert_eq!(structural(&running).await, 9);
    wait_stored(store.as_ref(), 1).await;
    assert_eq!(
        stored_series(store.as_ref()).await,
        [(7, vec![(ValueKind::Scalar, 1), (ValueKind::Scalar, 2)])]
    );
    assert_eq!(values(&running, "total_total", t + 20).await, ["130"]);
    assert_eq!(values(&running, "depth", t + 20).await, ["6"]);
    for absent in ["requests_total", "size_count", "latency"] {
        assert_eq!(query(&running, absent, t + 20).await, json!([]), "{absent}");
    }
    stop(running).await;
}

#[tokio::test]
async fn delta_is_rejected_over_otlp_http_while_rseg_active_is_7() {
    for mode in ["strict", "buffered"] {
        delta_is_rejected_while_rseg_active_is_7(Transport::Http, mode).await;
    }
}

#[tokio::test]
async fn delta_is_rejected_over_otlp_grpc_while_rseg_active_is_7() {
    for mode in ["strict", "buffered"] {
        delta_is_rejected_while_rseg_active_is_7(Transport::Grpc, mode).await;
    }
}

/// The request that loses six points at `rseg` 7 loses none at 8, over both
/// transports, and the quantiles over `increase` are those of the observations
/// both points of each histogram add up to: for the exponential one, what a
/// cumulative histogram of the same eight observations answers.
#[tokio::test]
async fn a_mixed_request_is_stored_whole_while_rseg_active_is_8() {
    for transport in [Transport::Http, Transport::Grpc] {
        let store = store_at_rseg_8().await;
        let running = start(&store, config(Mode::All)).await;
        let t = base_s();
        let mut request = mixed_request(t);
        request.push(exponential_histogram(
            "twin",
            Cumulative,
            &[(t + 10, 8, 12.0)],
        ));
        export(&running, transport, "strict", request)
            .await
            .assert_accepted();
        assert_eq!(structural(&running).await, 0);
        // `size` is three buckets, a sum and a count.
        let mut series = vec![
            (ValueKind::Scalar, 1),
            (ValueKind::Scalar, 2),
            (ValueKind::Histogram, 1),
        ];
        series.extend([(ValueKind::DeltaScalar, 2); 6]);
        series.push((ValueKind::DeltaHistogram, 2));
        assert_eq!(stored_series(store.as_ref()).await, [(8, series)]);

        for (promql, want) in [
            ("total_total", "130"),
            ("depth", "6"),
            ("increase(requests_total[1m])", "8"),
            (
                "histogram_quantile(0.625, sum by (le) (increase(size_bucket[1m])))",
                "1.5",
            ),
            ("increase(size_count[1m])", "8"),
            ("increase(size_sum[1m])", "12"),
            ("histogram_count(increase(latency[1m]))", "8"),
            ("histogram_sum(increase(latency[1m]))", "12"),
        ] {
            assert_eq!(values(&running, promql, t + 20).await, [want], "{promql}");
        }
        for quantile in ["0.1", "0.5", "1"] {
            let of = |histogram: &str| format!("histogram_quantile({quantile}, {histogram})");
            let delta = values(&running, &of("increase(latency[1m])"), t + 20).await;
            assert_eq!(delta.len(), 1);
            assert_eq!(delta, values(&running, &of("twin"), t + 20).await);
        }
        stop(running).await;
    }
}

/// A quantile of an OTLP exponential histogram is inside the bucket the sender
/// counted the observation in, on both sides of zero and for both
/// temporalities. Quantiles 0 and 1 are the outer bounds of the outer buckets.
/// An index that is one too low gives -1 and 2, and a shift of the positive side
/// alone gives -1 and 4.
#[tokio::test]
async fn an_otlp_exponential_histogram_quantile_is_in_the_bucket_of_its_observations() {
    let store = store_at_rseg_8().await;
    let running = start(&store, config(Mode::All)).await;
    let t = base_s();
    store_metrics(
        &running,
        vec![
            two_sided_exponential_histogram("total", Cumulative, t),
            two_sided_exponential_histogram("change", Delta, t),
        ],
    )
    .await;
    for histogram in ["total", "increase(change[1m])"] {
        for (quantile, want) in [("0", "-2"), ("1", "4")] {
            let promql = format!("histogram_quantile({quantile}, {histogram})");
            assert_eq!(values(&running, &promql, t + 20).await, [want], "{promql}");
        }
    }
    stop(running).await;
}

/// An unkeyed server has no `sys/compat` view, so its text names the deployment
/// and no activation, and it stores the cumulative points of the request.
#[tokio::test]
async fn delta_is_rejected_on_an_unkeyed_server_with_the_keyed_deployment_text() {
    for transport in [Transport::Http, Transport::Grpc] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let mut unkeyed = config(Mode::All);
        unkeyed.deployment_key = None;
        let running = start(&store, unkeyed).await;
        let t = base_s();
        let request = vec![
            sum("total", Cumulative, &[(t, 100.0)]),
            sum("requests", Delta, &[(t, 3.0), (t + 10, 5.0)]),
        ];
        export(&running, transport, "strict", request)
            .await
            .assert_rejected(2, UNKEYED);
        assert_eq!(structural(&running).await, 2);
        assert_eq!(
            stored_series(store.as_ref()).await,
            [(7, vec![(ValueKind::Scalar, 1)])]
        );
        stop(running).await;
    }
}

/// One process refuses a request, reads the activation, and stores the same
/// request. The refresh is the one its own loop makes every interval.
#[tokio::test]
async fn activation_while_the_server_runs_admits_the_request_it_refused() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    init_at_rseg_7(store.as_ref()).await;
    let running = start(&store, config(Mode::All)).await;
    let t = base_s();
    let request = || vec![sum("requests", Delta, &[(t, 3.0), (t + 10, 5.0)])];
    for transport in [Transport::Http, Transport::Grpc] {
        export(&running, transport, "strict", request())
            .await
            .assert_rejected(2, NOT_ACTIVE);
    }
    assert_eq!(stored_series(store.as_ref()).await, []);

    activate_rseg_8(store.as_ref()).await;
    let view = running.compat_view().expect("a keyed server holds a view");
    view.refresh().await.expect("read sys/compat");

    for transport in [Transport::Http, Transport::Grpc] {
        export(&running, transport, "strict", request())
            .await
            .assert_accepted();
    }
    assert_eq!(structural(&running).await, 4, "only the refused requests");
    assert_eq!(
        stored_series(store.as_ref()).await,
        [
            (8, vec![(ValueKind::DeltaScalar, 2)]),
            (8, vec![(ValueKind::DeltaScalar, 2)])
        ]
    );
    assert_eq!(
        values(&running, "increase(requests_total[1m])", t + 20).await,
        ["8"]
    );
    stop(running).await;
}

/// Reads of `sys/compat` that fail before the view recovers. The refresh loop
/// makes at most one early read a second, so the view stays unread for longer
/// than the first refused requests take.
const FAILED_READS: usize = 5;

/// A server that could not read `sys/compat` since it started refuses a request
/// with delta points with a retryable status, over both transports, whether or
/// not it holds cumulative points too. Nothing is stored or counted as
/// rejected, and the retry is stored whole once a read succeeds.
#[tokio::test]
async fn a_view_that_was_never_read_refuses_a_delta_request_until_it_is() {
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
    store_metrics(&first, vec![gauge("seed", &[(t, 1.0)])]).await;
    stop(first).await;
    let seeded = stored(store.as_ref()).await;
    assert_eq!(seeded.len(), 1);

    let running = start(&store, config(Mode::All)).await;
    let view = running.compat_view().expect("a view").clone();
    let only_delta = || vec![sum("requests", Delta, &[(t, 3.0), (t + 10, 5.0)])];
    for transport in [Transport::Http, Transport::Grpc] {
        for mode in ["strict", "buffered"] {
            for request in [only_delta(), mixed_request(t)] {
                export(&running, transport, mode, request)
                    .await
                    .assert_view_stale();
            }
        }
    }
    assert_eq!(view.last_read_unix_ns(), None, "every read failed so far");
    assert_eq!(stored(store.as_ref()).await, seeded);
    let body = scrape(&running).await;
    assert_eq!(
        counter(&body, "ravel_admission_rejected_total", &["structural"]),
        0
    );
    assert_eq!(
        counter(
            &body,
            "ravel_compat_publish_refused_total",
            &[r#"family="rseg""#, r#"reason="view_stale""#]
        ),
        8
    );

    // Each refused retry asks for the next early read.
    let mut answer = export(&running, Transport::Http, "strict", only_delta()).await;
    for _ in 0..200 {
        if answer.status == 200 {
            break;
        }
        answer.assert_view_stale();
        tokio::time::sleep(Duration::from_millis(50)).await;
        answer = export(&running, Transport::Http, "strict", only_delta()).await;
    }
    answer.assert_accepted();
    assert_eq!(
        faults.fault_count(Op::Get, FaultKind::Transient),
        FAILED_READS as u64
    );
    assert_eq!(stored(store.as_ref()).await.len(), 2, "one object more");
    assert_eq!(
        values(&running, "increase(requests_total[1m])", t + 20).await,
        ["8"]
    );
    stop(running).await;
}

/// The instants `requests_total` is read at before and after the compaction,
/// and what `increase` over 15 s answers there: the cumulative samples alone,
/// and the delta ones alone.
async fn answers_over_the_switch(running: &Running, t: i64) -> Vec<serde_json::Value> {
    vec![
        query(running, "requests_total[2m]", t + 40).await,
        query(running, "sum_over_time(requests_total[15s])", t + 35).await,
        query(running, "increase(requests_total[15s])", t + 35).await,
        query(running, "increase(requests_total[15s])", t + 9).await,
    ]
}

/// A series reconfigured from cumulative to delta puts two kinds in one
/// bucket. A maintain server compacts it, every sample is in the output under
/// its own kind, one timestamp that holds both kinds included, and the answers
/// stay what they were.
#[tokio::test]
async fn series_changing_temporality_compacts_and_conserves_samples() {
    let t = base_s();
    let (store, before) = loop {
        let started = (base_s() + 120).div_euclid(3_600);
        let store = store_at_rseg_8().await;
        let running = start(&store, config(Mode::All)).await;
        store_metrics(
            &running,
            vec![sum(
                "requests",
                Cumulative,
                &[(t, 100.0), (t + 5, 106.0), (t + 10, 110.0)],
            )],
        )
        .await;
        store_metrics(
            &running,
            vec![sum(
                "requests",
                Delta,
                &[(t + 10, 9.0), (t + 25, 4.0), (t + 30, 6.0)],
            )],
        )
        .await;
        let before = answers_over_the_switch(&running, t).await;
        stop(running).await;
        // Both objects have to be in one ingest hour.
        if (base_s() + 120).div_euclid(3_600) == started {
            break (store, before);
        }
    };
    assert_eq!(before[1][0]["value"][1], "10", "{before:?}");
    assert_eq!(before[2][0]["value"][1], "10", "{before:?}");
    let inputs = stored(store.as_ref()).await;
    assert_eq!(
        inputs.iter().map(|o| o.series.clone()).collect::<Vec<_>>(),
        [[(ValueKind::Scalar, 3)], [(ValueKind::DeltaScalar, 3)]]
    );

    let mut maintain = config(Mode::Maintain);
    maintain.maintain = ravel_server::MaintenanceTaskConfig {
        enabled: true,
        interval: Duration::from_millis(200),
        shard_count: 1,
        worker_record_keys: Some(
            ravel_maintain::worker_set::MaintainRecordKeys::from_file_keys(&[DEPLOYMENT_KEY])
                .expect("one maintain key"),
        ),
        // Five hours on, the ingest hour is sealed.
        clock: SharedClock(Arc::new(ravel_maintain::FixedClock::new(
            (t + 5 * 3_600) * NS_PER_SEC,
        ))),
        ..ravel_server::MaintenanceTaskConfig::default()
    };
    let compactor = start(&store, maintain).await;
    let mut committed = false;
    for _ in 0..1_500 {
        committed = list_all(store.as_ref(), "t/")
            .await
            .expect("list")
            .iter()
            .any(|meta| meta.key.contains("/m/c/") && meta.key.contains("/l1."));
        if committed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop(compactor).await;
    assert!(committed, "the bucket was compacted");
    // A part holds one kind of a series.
    let mut parts = stored(store.as_ref()).await;
    parts.retain(|object| object.key.contains("/l1/"));
    assert_eq!(
        parts
            .iter()
            .map(|part| (part.version, part.series.clone()))
            .collect::<Vec<_>>(),
        [
            (8, vec![(ValueKind::Scalar, 3)]),
            (8, vec![(ValueKind::DeltaScalar, 3)])
        ]
    );

    let running = start(&store, config(Mode::All)).await;
    assert_eq!(answers_over_the_switch(&running, t).await, before);
    stop(running).await;
}

/// A threshold rule over the increase of a delta series fires with its value.
/// Read as running totals the three equal values have an increase of 0.
#[tokio::test]
async fn an_alert_rule_over_a_delta_series_fires() {
    let store = store_at_rseg_8().await;
    let rules = ravel_server::alerting::parse_rules(
        &json!({"rules": [{
            "tenant": TENANT,
            "rule_id": "busy",
            "promql": "increase(requests_total[10m])",
            "condition": {"type": "threshold", "op": "gt", "value": 8.0}
        }]})
        .to_string(),
    )
    .expect("rules parse");
    let mut alerting = config(Mode::All);
    alerting.alerting = ravel_server::AlertEvalConfig {
        enabled: true,
        interval: Duration::from_millis(100),
        rules: Arc::new(rules),
        ..ravel_server::AlertEvalConfig::default()
    };
    let running = start(&store, alerting).await;
    let t = base_s();
    let points = [(t, 3.0), (t + 10, 3.0), (t + 20, 3.0)];
    store_metrics(&running, vec![sum("requests", Delta, &points)]).await;

    let client = reqwest::Client::new();
    let mut alerts = json!(null);
    for _ in 0..1_500 {
        let response = client
            .get(format!("http://{}/api/v1/alerts", running.http_addr))
            .header("authorization", format!("Bearer {TOKEN}"))
            .send()
            .await
            .expect("alerts request completes");
        if response.status() == 200 {
            let body: serde_json::Value = response.json().await.expect("JSON");
            alerts = body["data"]["alerts"].clone();
            if alerts.as_array().is_some_and(|list| !list.is_empty()) {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(alerts.as_array().map(Vec::len), Some(1), "{alerts}");
    assert_eq!(alerts[0]["state"], "firing", "{alerts}");
    assert_eq!(alerts[0]["value"], "9", "{alerts}");
    assert_eq!(alerts[0]["labels"]["alertname"], "busy", "{alerts}");
    stop(running).await;
}

/// SQL over the same server: the rows of both series with the temporality each
/// was sent with.
#[cfg(feature = "sql")]
#[tokio::test]
async fn sql_samples_returns_the_delta_rows_with_their_temporality() {
    let store = store_at_rseg_8().await;
    let running = start(&store, config(Mode::All)).await;
    let t = base_s();
    store_metrics(
        &running,
        vec![
            sum("requests", Delta, &[(t, 3.0), (t + 10, 5.0)]),
            sum("total", Cumulative, &[(t, 100.0)]),
        ],
    )
    .await;
    let response = reqwest::Client::new()
        .post(format!("http://{}/api/v1/sql", running.http_addr))
        .header("authorization", format!("Bearer {TOKEN}"))
        .json(&json!({
            "query": "SELECT label(labels, '__name__') AS name, value, temporality \
                      FROM samples ORDER BY name, ts",
            "start": t - 60,
            "end": t + 60,
        }))
        .send()
        .await
        .expect("statement completes");
    let status = response.status();
    let body: serde_json::Value = response.json().await.expect("JSON");
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["data"]["rows"],
        json!([
            ["requests_total", 3.0, "delta"],
            ["requests_total", 5.0, "delta"],
            ["total_total", 100.0, "cumulative"],
        ]),
        "{body}"
    );
    stop(running).await;
}
