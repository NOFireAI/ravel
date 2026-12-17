//! `ravel-cli catalog fold --no-metrics-label-index` (ADR-3694 decision 2 and
//! its Stage 1 acceptance amendment): the metrics label index is on by
//! default wherever leaves are built, the opt-out reaches the catalog the
//! fold and the rebuild run with, a fold with `--no-key-index-leaves` is not
//! refused and builds nothing, and a metrics rebuild with the opt-out
//! is refused. Each case maps the opt-out to the catalog switch as
//! `catalog fold` does, as its negation. `--metrics-series-index` (ADR-4146)
//! reaches the fold and the rebuild the same way, and both refuse it on a
//! store holding `sys/compat` (#4546).
//!
//! Driven in-process against one `MemoryStore` per case, for the reason
//! `tests/catalog_signal.rs` gives.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use ravel_cli::catalog;
use ravel_cli::maintain::SignalArg;
use ravel_cli::store::{StoreKind, StoreSelection};
use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::catalog::v1::{SnapshotHead, SnapshotPartRef};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantId};
use uuid::Uuid;

/// Clears the default seal margin whatever minute of the hour the test runs
/// in (the same constant as `tests/catalog_fold_report.rs`).
const SEALED_AGE_NS: i64 = 3 * 60 * 60 * 1_000_000_000;

const MEMORY: StoreSelection = StoreSelection::explicit(StoreKind::Memory);

const TENANT: &str = "cli-fold-metrics-label-index";

fn now_ns() -> i64 {
    ravel_cli::now_ns().expect("system clock readable")
}

/// 4,000 samples ending at `end_ns` with xorshift values, which compress
/// poorly, so the object is large enough that its `label_value` leaf stays
/// under the default 1% byte cap.
fn random_samples(seed: u64, end_ns: i64) -> Vec<Sample> {
    random_samples_n(seed, end_ns, 4_000)
}

/// `count` samples ending at `end_ns`, one per millisecond, with xorshift
/// values.
fn random_samples_n(seed: u64, end_ns: i64, count: i64) -> Vec<Sample> {
    let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..count)
        .map(|i| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            Sample {
                ts_ns: end_ns - (count - i) * 1_000_000,
                value: f64::from_bits(x >> 12 | 0x3ff0_0000_0000_0000),
            }
        })
        .collect()
}

/// Publishes one real RSEG object, writer `writer_seq`, with one `up` series
/// labelled `region=<region>`.
async fn publish_metrics(store: &MemoryStore, writer_seq: u64, region: &str, created_unix_ns: i64) {
    let series = vec![SeriesInput {
        series_id: SeriesId([writer_seq as u8; 16]),
        labels: LabelSet::new(vec![
            Label {
                name: METRIC_NAME_LABEL.to_string(),
                value: "up".to_string(),
            },
            Label {
                name: "region".to_string(),
                value: region.to_string(),
            },
        ])
        .expect("valid labels"),
        samples: random_samples(writer_seq, created_unix_ns),
    }];
    publish_series(store, writer_seq, series, created_unix_ns).await;
}

/// Publishes one real RSEG object, writer `writer_seq`, holding `series`.
async fn publish_series(
    store: &MemoryStore,
    writer_seq: u64,
    series: Vec<SeriesInput>,
    created_unix_ns: i64,
) {
    let tenant_hash = TenantId::new(TENANT).hash();
    let ingest_hour_bucket = u32::try_from(created_unix_ns / 3_600_000_000_000).expect("fits u32");
    let writer_id = Uuid::from_u128(u128::from(writer_seq));
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: writer_id.to_string(),
        writer_epoch: 1,
        writer_seq,
    };
    let bounds = IngestBounds {
        min_ingest_ts_ns: created_unix_ns - 1_000,
        max_ingest_ts_ns: created_unix_ns,
    };
    let written = SegmentWriter::write(series, identity, bounds).expect("write RSEG");
    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: created_unix_ns - 1_000,
        max_ingest_ts_ns: created_unix_ns,
        segment_format_version: 1,
        created_unix_ns,
        ingest_hour_bucket,
    })
    .expect("valid record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    publish::put_data_object(store, &data_key, written.bytes)
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
}

async fn publish_fixture(store: &MemoryStore) {
    let created = now_ns() - SEALED_AGE_NS;
    publish_metrics(store, 1, "east", created).await;
    publish_metrics(store, 2, "west", created).await;
}

async fn kidx_objects(store: &MemoryStore) -> usize {
    let prefix = format!("t/{}/", TenantId::new(TENANT).hash().to_hex());
    list_all(store, &prefix)
        .await
        .expect("list")
        .into_iter()
        .filter(|meta| meta.key.ends_with(".kidx"))
        .count()
}

/// One `catalog fold --signal metrics`, with the leaf switch on (the
/// default) when `key_index_leaves`, `--no-key-index-leaves` otherwise, and `--no-metrics-label-index` when
/// `no_metrics_label_index`.
async fn fold_metrics(
    store: Arc<MemoryStore>,
    key_index_leaves: bool,
    no_metrics_label_index: bool,
) -> anyhow::Result<(ravel_catalog::FoldReport, String)> {
    catalog::fold_with_metrics_label_index(
        store as Arc<dyn ObjectStoreBackend>,
        MEMORY,
        TENANT,
        1,
        SignalArg::Metrics,
        None,
        false,
        key_index_leaves,
        ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
        !no_metrics_label_index,
        None,
        now_ns(),
        false,
    )
    .await
}

/// With the leaf switch on and no other flag a metrics fold builds the
/// `label_value` leaf: one leaf is written and the pending erasure set is
/// listed once. With `--no-metrics-label-index` there is no leaf and no
/// listing.
#[tokio::test]
async fn the_metrics_label_index_is_on_by_default_and_the_opt_out_reaches_the_fold() {
    assert!(ravel_catalog::CatalogConfig::default().metrics_label_index);
    let on = Arc::new(MemoryStore::new());
    publish_fixture(&on).await;
    let (report, printed) = fold_metrics(on.clone(), true, false)
        .await
        .expect("fold with the metrics leaf");
    assert_eq!(report.key_index_leaves_written, 1, "{report:?}");
    assert_eq!(report.metrics_label_index_erasure_list_requests, 1);
    assert_eq!(report.metrics_label_index_parts_over_cap, 0);
    assert_eq!(report.metrics_label_index_parts_erasure_gated, 0);
    assert_eq!(kidx_objects(&on).await, 1);
    assert!(
        printed.contains("metrics_label_index_erasure_list_requests: 1\n"),
        "{printed}"
    );

    let off = Arc::new(MemoryStore::new());
    publish_fixture(&off).await;
    let (report, _) = fold_metrics(off.clone(), true, true)
        .await
        .expect("fold without the metrics leaf");
    assert_eq!(report.key_index_leaves_written, 0, "{report:?}");
    assert_eq!(report.metrics_label_index_erasure_list_requests, 0);
    assert_eq!(kidx_objects(&off).await, 0);
}

/// A `catalog fold --no-key-index-leaves` is not refused for the metrics
/// label index it has on by default: it reads no LABEL_DICT, lists no
/// erasure request and writes no leaf, and issues exactly the GETs of the
/// same fold with `--no-metrics-label-index`.
#[tokio::test]
async fn a_fold_with_the_leaf_switch_off_reads_no_label_dict_and_writes_no_leaf() {
    let mut get_requests = Vec::new();
    for no_metrics_label_index in [false, true] {
        let store = Arc::new(MemoryStore::new());
        publish_fixture(&store).await;
        let (report, _) = fold_metrics(store.clone(), false, no_metrics_label_index)
            .await
            .expect("a fold without leaves is not refused");
        assert!(!report.no_op, "{report:?}");
        assert_eq!(report.entry_count, 2, "{report:?}");
        assert_eq!(report.key_index_leaves_written, 0, "{report:?}");
        assert_eq!(report.key_index_sections_read, 0, "{report:?}");
        assert_eq!(report.key_index_ranged_gets, 0, "{report:?}");
        assert_eq!(report.metrics_label_index_erasure_list_requests, 0);
        assert_eq!(kidx_objects(&store).await, 0);
        get_requests.push(report.get_requests);
    }
    assert_eq!(
        get_requests[0], get_requests[1],
        "the default fold without leaves issues the opt-out's GETs"
    );
    // A fold that publishes HEAD reaches the CAS outcome arm that evaluates
    // "catalog: a fold reports as folded only a HEAD the store holds" exactly
    // once, since that arm returns; its HEAD re-read is a GET the fold issues,
    // so it counts whenever the invariant macros evaluate.
    let head_rereads = u64::from(ravel_invariant::EVALUATES);
    assert_eq!(get_requests[0], 7 + head_rereads, "{get_requests:?}");
}

/// `--rebuild-key-index --signal metrics` attaches the `label_value` leaf to
/// a part folded without it by default, and is refused with
/// `--no-metrics-label-index`.
#[tokio::test]
async fn the_metrics_label_index_opt_out_reaches_the_rebuild() {
    let store = Arc::new(MemoryStore::new());
    publish_fixture(&store).await;
    fold_metrics(store.clone(), false, false)
        .await
        .expect("fold without leaves");
    assert_eq!(kidx_objects(&store).await, 0);

    let (refused, _) = catalog::rebuild_key_index_outcome(
        store.clone() as Arc<dyn ObjectStoreBackend>,
        MEMORY,
        TENANT,
        1,
        SignalArg::Metrics,
        None,
        250_000,
        // `metrics_label_index` under `--no-metrics-label-index`.
        false,
        false,
    )
    .await
    .expect("the rebuild ran");
    assert!(
        matches!(
            refused,
            Err(ravel_catalog::KeyIndexRebuildError::UnsupportedSignal(
                Signal::Metrics
            ))
        ),
        "{refused:?}"
    );
    assert_eq!(kidx_objects(&store).await, 0);

    let (report, printed) = catalog::rebuild_key_index(
        store.clone() as Arc<dyn ObjectStoreBackend>,
        MEMORY,
        TENANT,
        1,
        SignalArg::Metrics,
        None,
        250_000,
        // `metrics_label_index` without the opt-out, the default.
        true,
        false,
    )
    .await
    .expect("rebuild with the metrics leaf");
    assert_eq!(report.fields, vec!["label_value".to_string()]);
    assert_eq!(report.parts_rebuilt, 1, "{report:?}");
    assert_eq!(report.erasure_list_requests, 1, "{report:?}");
    assert_eq!(kidx_objects(&store).await, 1);
    assert!(printed.contains("erasure_list_requests: 1\n"), "{printed}");
    assert_eq!(report.erasure_get_requests, 0, "{report:?}");
    assert!(printed.contains("erasure_get_requests: 0\n"), "{printed}");
}

/// Four objects in one sealed hour, enough data bytes that the three series
/// fields of their part stay under the default 1% cap.
async fn publish_series_fixture(store: &MemoryStore) {
    publish_series_fixture_at(store, now_ns() - SEALED_AGE_NS).await;
}

/// [`publish_series_fixture`] with every object created at `created`.
async fn publish_series_fixture_at(store: &MemoryStore, created: i64) {
    for (writer_seq, region) in [(1, "east"), (2, "west"), (3, "east"), (4, "north")] {
        publish_metrics(store, writer_seq, region, created).await;
    }
}

/// `catalog fold --metrics-series-index` (ADR-4146 decision 2) reaches the
/// fold: off by default, a metrics fold writes the `label_value` leaf alone;
/// with the flag it writes the three series-index leaves beside it and prints
/// `metrics_series_index_parts_over_cap: 0`. With `--rebuild-key-index` the
/// flag attaches the three fields to the part the switch-off fold wrote.
#[tokio::test]
async fn the_metrics_series_index_flag_reaches_the_fold_and_the_rebuild() {
    assert!(!ravel_catalog::CatalogConfig::default().metrics_series_index);
    let fold = |store: Arc<MemoryStore>, series: bool| {
        catalog::fold_with_metrics_series_index(
            store as Arc<dyn ObjectStoreBackend>,
            MEMORY,
            TENANT,
            1,
            SignalArg::Metrics,
            None,
            false,
            true,
            ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
            true,
            series,
            None,
            None,
            now_ns(),
            false,
        )
    };
    let on = Arc::new(MemoryStore::new());
    publish_series_fixture(&on).await;
    let (report, printed) = fold(on.clone(), true).await.expect("fold with the flag");
    assert_eq!(report.key_index_leaves_written, 4, "{report:?}");
    assert_eq!(report.metrics_series_index_parts_over_cap, 0, "{report:?}");
    assert_eq!(kidx_objects(&on).await, 4);
    assert!(
        printed.contains("metrics_series_index_parts_over_cap: 0\n"),
        "{printed}"
    );

    let off = Arc::new(MemoryStore::new());
    publish_series_fixture(&off).await;
    let (report, _) = fold(off.clone(), false).await.expect("fold without it");
    assert_eq!(report.key_index_leaves_written, 1, "{report:?}");
    assert_eq!(kidx_objects(&off).await, 1);

    let (report, printed) = catalog::rebuild_key_index_with_series_index(
        off.clone() as Arc<dyn ObjectStoreBackend>,
        MEMORY,
        TENANT,
        1,
        SignalArg::Metrics,
        None,
        250_000,
        ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
        None,
        true,
        true,
        false,
    )
    .await
    .expect("rebuild with the flag");
    assert_eq!(
        report.fields,
        vec![
            "label_value".to_string(),
            "series_label".to_string(),
            "series_class".to_string(),
            "class_objects".to_string(),
        ]
    );
    assert_eq!(report.parts_rebuilt, 1, "{report:?}");
    assert_eq!(report.leaves_written, 3, "{report:?}");
    assert_eq!(report.series_index_parts_over_cap, 0, "{report:?}");
    assert!(
        printed.contains("series_index_parts_over_cap: 0\n"),
        "{printed}"
    );
    assert_eq!(kidx_objects(&off).await, 4);
}

/// Every object in the store, with its size and etag, so "writes nothing"
/// compares the whole store and not one prefix.
async fn store_objects(store: &dyn ObjectStoreBackend) -> Vec<(String, u64, String)> {
    list_all(store, "")
        .await
        .expect("list the whole store")
        .into_iter()
        .map(|meta| (meta.key, meta.size, format!("{:?}", meta.etag)))
        .collect()
}

/// Puts an object at `sys/compat`. Its bytes are not a valid record: the
/// refusal keys on the object existing, not on what it says.
async fn put_compat(store: &MemoryStore) {
    store
        .put(
            ravel_catalog::COMPAT_KEY,
            bytes::Bytes::from_static(b"not decoded"),
            PutOptions::default(),
        )
        .await
        .expect("put sys/compat");
}

/// `catalog fold --metrics-series-index`, label index on, leaves on unless
/// `key_index_leaves` is false.
async fn series_fold(
    store: Arc<dyn ObjectStoreBackend>,
    key_index_leaves: bool,
    series: bool,
) -> anyhow::Result<(ravel_catalog::FoldReport, String)> {
    catalog::fold_with_metrics_series_index(
        store,
        MEMORY,
        TENANT,
        1,
        SignalArg::Metrics,
        None,
        false,
        key_index_leaves,
        ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
        true,
        series,
        None,
        None,
        now_ns(),
        false,
    )
    .await
}

/// `catalog fold --rebuild-key-index`, label index on, `--metrics-series-index`
/// when `series`.
async fn series_rebuild(
    store: Arc<dyn ObjectStoreBackend>,
    series: bool,
) -> anyhow::Result<(ravel_catalog::KeyIndexRebuildReport, String)> {
    catalog::rebuild_key_index_with_series_index(
        store,
        MEMORY,
        TENANT,
        1,
        SignalArg::Metrics,
        None,
        250_000,
        ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
        None,
        true,
        series,
        false,
    )
    .await
}

fn assert_compat_present(err: &anyhow::Error) {
    assert!(
        matches!(
            err.downcast_ref::<catalog::SeriesIndexRefusal>(),
            Some(catalog::SeriesIndexRefusal::CompatPresent)
        ),
        "{err:#}"
    );
    let message = err.to_string();
    for needle in [
        "sys/compat exists",
        "--metrics-series-index writes key-index leaves at version 3",
        "no active version on this store admits",
        "issue #4545",
    ] {
        assert!(
            message.contains(needle),
            "{needle:?} missing from {message:?}"
        );
    }
}

/// On a store holding `sys/compat`, `catalog fold --metrics-series-index`
/// is refused with `CompatPresent` and writes nothing: the store's whole
/// object list is the same before and after.
#[tokio::test]
async fn a_series_index_fold_on_a_store_with_sys_compat_is_refused_and_writes_nothing() {
    let store = Arc::new(MemoryStore::new());
    publish_series_fixture(&store).await;
    put_compat(&store).await;
    let before = store_objects(store.as_ref()).await;

    let err = series_fold(store.clone(), true, true)
        .await
        .expect_err("refused on a store with sys/compat");
    assert_compat_present(&err);
    assert_eq!(store_objects(store.as_ref()).await, before);
}

/// On a store holding `sys/compat`, the key-index rebuild with
/// `--metrics-series-index` is refused with `CompatPresent` and writes
/// nothing, on a HEAD whose part lacks the three series fields the rebuild
/// would otherwise attach.
#[tokio::test]
async fn a_series_index_rebuild_on_a_store_with_sys_compat_is_refused_and_writes_nothing() {
    let store = Arc::new(MemoryStore::new());
    publish_series_fixture(&store).await;
    series_fold(store.clone(), true, false)
        .await
        .expect("fold without the series index");
    assert_eq!(kidx_objects(&store).await, 1);
    put_compat(&store).await;
    let before = store_objects(store.as_ref()).await;

    let err = series_rebuild(store.clone(), true)
        .await
        .expect_err("refused on a store with sys/compat");
    assert_compat_present(&err);
    assert_eq!(store_objects(store.as_ref()).await, before);
    assert_eq!(kidx_objects(&store).await, 1);
}

/// Without `--metrics-series-index`, a store holding `sys/compat` folds and
/// rebuilds as before, and neither asks for `sys/compat`: every HEAD of it
/// fails here, and the fault never fires.
#[tokio::test]
async fn without_the_series_index_a_store_with_sys_compat_folds_and_rebuilds_as_before() {
    let inner = Arc::new(MemoryStore::new());
    publish_series_fixture(&inner).await;
    put_compat(&inner).await;
    let faulty = Arc::new(FaultStore::new(
        Arc::clone(&inner),
        FaultPlan::empty().with_rule(
            Rule::new(
                Op::Head,
                ScriptedFault::Permanent("head refused".to_string()),
            )
            .with_key_contains(ravel_catalog::COMPAT_KEY),
        ),
    ));

    let (report, _) = series_fold(faulty.clone(), false, false)
        .await
        .expect("fold without leaves");
    assert_eq!(report.key_index_leaves_written, 0, "{report:?}");
    assert_eq!(kidx_objects(&inner).await, 0);

    let (report, _) = series_rebuild(faulty.clone(), false)
        .await
        .expect("rebuild without the series index");
    assert_eq!(report.fields, vec!["label_value".to_string()]);
    assert_eq!(report.parts_rebuilt, 1, "{report:?}");
    assert_eq!(report.leaves_written, 1, "{report:?}");
    assert_eq!(kidx_objects(&inner).await, 1);

    assert_eq!(faulty.fault_count(Op::Head, FaultKind::Permanent), 0);
}

/// A HEAD of `sys/compat` that fails with anything but `NotFound` refuses
/// `--metrics-series-index` on both paths with `CompatUnknown`: could not
/// ask is not absent. The fault fires once per path and nothing is written.
#[tokio::test]
async fn a_failed_sys_compat_check_refuses_the_series_index_fold_and_rebuild() {
    let inner = Arc::new(MemoryStore::new());
    publish_series_fixture(&inner).await;
    series_fold(inner.clone(), true, false)
        .await
        .expect("fold without the series index");
    let faulty = Arc::new(FaultStore::new(
        Arc::clone(&inner),
        FaultPlan::empty().with_rule(
            Rule::new(
                Op::Head,
                ScriptedFault::Permanent("head refused".to_string()),
            )
            .with_key_contains(ravel_catalog::COMPAT_KEY),
        ),
    ));
    let before = store_objects(inner.as_ref()).await;

    let fold_err = series_fold(faulty.clone(), true, true)
        .await
        .expect_err("fold refused when sys/compat cannot be checked");
    let rebuild_err = series_rebuild(faulty.clone(), true)
        .await
        .expect_err("rebuild refused when sys/compat cannot be checked");
    for err in [&fold_err, &rebuild_err] {
        assert!(
            matches!(
                err.downcast_ref::<catalog::SeriesIndexRefusal>(),
                Some(catalog::SeriesIndexRefusal::CompatUnknown(_))
            ),
            "{err:#}"
        );
        assert!(
            err.to_string()
                .contains("could not check whether sys/compat exists"),
            "{err:#}"
        );
    }
    assert_eq!(faulty.fault_count(Op::Head, FaultKind::Permanent), 2);
    assert_eq!(store_objects(inner.as_ref()).await, before);
}

const SERIES_FIELDS: [&str; 3] = ["series_label", "series_class", "class_objects"];

const NS_PER_HOUR: i64 = 3_600 * 1_000_000_000;

/// 08:00 UTC of the day before today: every fixture and fold of the cap
/// tests runs at one fixed clock, so the fixture's hours, and the hour one
/// sealed-age later, fall in one UTC day whatever time the test runs.
fn fixed_now() -> i64 {
    let day = 24 * NS_PER_HOUR;
    now_ns().div_euclid(day) * day - day + 8 * NS_PER_HOUR
}

/// The catalog's default series-index cap, 10,000 ppm.
fn default_series_cap() -> u32 {
    ravel_catalog::CatalogConfig::default().metrics_series_index_max_ratio_ppm
}

/// Series per object in the wide fixture: every combination of 3 regions, 6
/// zones and 10 racks, so 180 series share 19 label values besides `up`.
const WIDE_REGIONS: [&str; 3] = ["east", "west", "north"];
const WIDE_ZONES: [&str; 6] = ["a", "b", "c", "d", "e", "f"];
const WIDE_RACKS: u32 = 10;
/// Samples per series in the wide fixture.
const WIDE_SAMPLES: i64 = 20;

/// The wide fixture's series for writer `writer_seq`: many series over few
/// label values with few samples each, so the part's three series fields
/// pass 1% of its objects' bytes while its `label_value` leaf, keyed by the
/// few distinct strings, stays under its own 1% cap. A label set has the
/// same series id in every object, and the ordinal sits in the id's first 8
/// bytes, the series key the index uses.
fn wide_series(writer_seq: u64, end_ns: i64) -> Vec<SeriesInput> {
    let mut series = Vec::new();
    let mut ordinal: u128 = 0;
    for region in WIDE_REGIONS {
        for zone in WIDE_ZONES {
            for rack in 0..WIDE_RACKS {
                ordinal += 1;
                let label = |name: &str, value: String| Label {
                    name: name.to_string(),
                    value,
                };
                series.push(SeriesInput {
                    series_id: SeriesId((ordinal << 64 | ordinal).to_be_bytes()),
                    labels: LabelSet::new(vec![
                        label(METRIC_NAME_LABEL, "up".to_string()),
                        label("region", region.to_string()),
                        label("zone", zone.to_string()),
                        label("rack", rack.to_string()),
                    ])
                    .expect("valid labels"),
                    samples: random_samples_n(
                        writer_seq * 1_000 + ordinal as u64,
                        end_ns,
                        WIDE_SAMPLES,
                    ),
                });
            }
        }
    }
    series
}

/// A store holding four wide-fixture objects, all created at `created`.
async fn wide_store(created: i64) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    for writer_seq in 1..=4 {
        publish_series(
            &store,
            writer_seq,
            wide_series(writer_seq, created),
            created,
        )
        .await;
    }
    store
}

/// D: the summed sizes of every data object in the store.
async fn data_bytes(store: &MemoryStore) -> u64 {
    list_all(store, "")
        .await
        .expect("list the whole store")
        .into_iter()
        .filter(|meta| meta.key.ends_with(".rseg"))
        .map(|meta| meta.size)
        .sum()
}

/// A part's series-index byte cap at `ppm`: D times ppm / 1,000,000, rounded
/// down.
fn cap_at(data_bytes: u64, ppm: u32) -> u64 {
    u64::try_from(u128::from(data_bytes) * u128::from(ppm) / 1_000_000).expect("fits u64")
}

/// P: the smallest ppm whose cap is at least `leaf_bytes`.
fn smallest_ppm(data_bytes: u64, leaf_bytes: u64) -> u32 {
    let p = (u128::from(leaf_bytes) * 1_000_000).div_ceil(u128::from(data_bytes));
    u32::try_from(p).expect("fits u32")
}

async fn read_metrics_head(store: &MemoryStore) -> SnapshotHead {
    let key = format!(
        "t/{}/catalog/{}/HEAD",
        TenantId::new(TENANT).hash().to_hex(),
        Signal::Metrics.key_prefix()
    );
    let got = store.get(&key, GetRange::Full).await.expect("HEAD");
    ravel_catalog::decode_head(&got.data).expect("HEAD decodes")
}

/// The one part of HEAD, which every fixture here folds into.
async fn only_part(store: &MemoryStore) -> SnapshotPartRef {
    let head = read_metrics_head(store).await;
    assert_eq!(head.parts.len(), 1, "{head:?}");
    head.parts[0].clone()
}

fn fields_of(part: &SnapshotPartRef) -> Vec<&str> {
    part.key_index
        .iter()
        .map(|leaf| leaf.field.as_str())
        .collect()
}

/// The part's series refs: their count and summed sizes.
fn series_refs(part: &SnapshotPartRef) -> (usize, u64) {
    let refs: Vec<_> = part
        .key_index
        .iter()
        .filter(|leaf| SERIES_FIELDS.contains(&leaf.field.as_str()))
        .collect();
    (refs.len(), refs.iter().map(|leaf| leaf.size).sum())
}

/// `catalog fold --signal metrics --metrics-series-index-max-ratio-ppm <cap>`
/// at `now`, with `--metrics-series-index` when `series`.
async fn capped_fold(
    store: Arc<MemoryStore>,
    series: bool,
    cap: u32,
    now: i64,
) -> ravel_catalog::FoldReport {
    let (report, _printed) = catalog::fold_with_series_index_cap(
        store as Arc<dyn ObjectStoreBackend>,
        MEMORY,
        TENANT,
        1,
        SignalArg::Metrics,
        None,
        false,
        true,
        ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
        true,
        series,
        cap,
        None,
        None,
        None,
        now,
        false,
    )
    .await
    .expect("fold");
    assert_eq!(report.metrics_label_index_parts_over_cap, 0, "{report:?}");
    report
}

/// `catalog fold --rebuild-key-index --metrics-series-index
/// --metrics-series-index-max-ratio-ppm <cap>`.
async fn capped_rebuild(store: Arc<MemoryStore>, cap: u32) -> ravel_catalog::KeyIndexRebuildReport {
    let (report, _printed) = catalog::rebuild_key_index_with_series_index_cap(
        store as Arc<dyn ObjectStoreBackend>,
        MEMORY,
        TENANT,
        1,
        SignalArg::Metrics,
        None,
        250_000,
        ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
        None,
        true,
        true,
        cap,
        false,
    )
    .await
    .expect("rebuild");
    assert_eq!(report.parts_over_cap, 0, "{report:?}");
    report
}

/// The one over-cap part a report lists: its leaf bytes L and its cap.
fn only_over_cap(parts: &[ravel_catalog::SeriesIndexOverCapPart]) -> (u64, u64) {
    let [part] = parts else {
        panic!("expected one over-cap part, got {parts:?}");
    };
    (part.leaf_bytes.expect("the byte-cap branch"), part.cap)
}

/// Issue #4146: `--metrics-series-index-max-ratio-ppm` reaches the fold and
/// the rebuild. On a fixture whose three series fields pass 1% of its
/// objects' bytes D, the default cap leaves the part with the `label_value`
/// leaf alone and reports leaf bytes L over a cap of D * 10,000 / 1,000,000;
/// the smallest ppm P whose cap reaches L publishes the three series refs,
/// summing to exactly L, and P - 1 refuses them again. The rebuild leg
/// attaches nothing at the default and the three refs at P.
#[tokio::test]
async fn a_raised_series_cap_publishes_what_the_default_refuses() {
    let now = fixed_now();
    let created = now - SEALED_AGE_NS;
    let default_cap = default_series_cap();
    assert_eq!(default_cap, 10_000);

    let at_default = wide_store(created).await;
    let d = data_bytes(&at_default).await;
    let report = capped_fold(at_default.clone(), true, default_cap, now).await;
    assert_eq!(report.metrics_series_index_parts_over_cap, 1, "{report:?}");
    let (l, cap) = only_over_cap(&report.metrics_series_index_over_cap_parts);
    assert_eq!(cap, cap_at(d, default_cap));
    assert!(l > cap, "L {l} must pass the default cap {cap}");
    assert_eq!(fields_of(&only_part(&at_default).await), ["label_value"]);

    let p = smallest_ppm(d, l);
    assert!(cap_at(d, p) >= l && cap_at(d, p - 1) < l, "P {p}");
    assert!(p > default_cap && p <= 1_000_000, "P {p}");
    eprintln!(
        "D {d} L {l} default cap {cap} P {p} cap at P {}",
        cap_at(d, p)
    );

    let at_p = wide_store(created).await;
    let report = capped_fold(at_p.clone(), true, p, now).await;
    assert_eq!(report.metrics_series_index_parts_over_cap, 0, "{report:?}");
    assert!(report.metrics_series_index_over_cap_parts.is_empty());
    let part = only_part(&at_p).await;
    assert!(fields_of(&part).contains(&"label_value"), "{part:?}");
    assert_eq!(series_refs(&part), (3, l), "{part:?}");

    let below_p = wide_store(created).await;
    let report = capped_fold(below_p.clone(), true, p - 1, now).await;
    assert_eq!(report.metrics_series_index_parts_over_cap, 1, "{report:?}");
    assert_eq!(
        only_over_cap(&report.metrics_series_index_over_cap_parts),
        (l, cap_at(d, p - 1))
    );
    assert_eq!(fields_of(&only_part(&below_p).await), ["label_value"]);

    let rebuilt = wide_store(created).await;
    let report = capped_fold(rebuilt.clone(), false, default_cap, now).await;
    assert_eq!(report.metrics_series_index_parts_over_cap, 0, "{report:?}");
    assert_eq!(fields_of(&only_part(&rebuilt).await), ["label_value"]);
    let report = capped_rebuild(rebuilt.clone(), default_cap).await;
    assert_eq!(report.series_index_parts_over_cap, 1, "{report:?}");
    assert_eq!(only_over_cap(&report.series_index_over_cap_parts), (l, cap));
    assert_eq!(report.leaves_written, 0, "{report:?}");
    assert_eq!(fields_of(&only_part(&rebuilt).await), ["label_value"]);
    let report = capped_rebuild(rebuilt.clone(), p).await;
    assert_eq!(report.series_index_parts_over_cap, 0, "{report:?}");
    assert_eq!(report.leaves_written, 3, "{report:?}");
    assert_eq!(series_refs(&only_part(&rebuilt).await), (3, l));
}

/// Issue #4146: a fold or rebuild at the default cap after a fold at a
/// raised one. (a) A fold with no new commit leaves the part and its series
/// refs as they were. (b) A rebuild attaches nothing. (c) Once one more
/// object in a later sealed hour makes the fold re-encode the part, the part
/// is written with no series refs and counted over the cap.
#[tokio::test]
async fn a_fold_at_the_default_cap_after_a_raised_one() {
    let now = fixed_now();
    let created = now - SEALED_AGE_NS;
    let default_cap = default_series_cap();

    let twin = wide_store(created).await;
    let d = data_bytes(&twin).await;
    let report = capped_fold(twin, true, default_cap, now).await;
    let (l, _) = only_over_cap(&report.metrics_series_index_over_cap_parts);
    let p = smallest_ppm(d, l);

    let store = wide_store(created).await;
    let report = capped_fold(store.clone(), true, p, now).await;
    assert_eq!(report.metrics_series_index_parts_over_cap, 0, "{report:?}");
    let raised = read_metrics_head(&store).await;
    let raised_part = only_part(&store).await;
    assert_eq!(series_refs(&raised_part), (3, l));

    // (a)
    let report = capped_fold(store.clone(), true, default_cap, now).await;
    assert_eq!(report.metrics_series_index_parts_over_cap, 0, "{report:?}");
    assert_eq!(report.key_index_leaves_written, 0, "{report:?}");
    assert_eq!(read_metrics_head(&store).await.parts, raised.parts);

    // (b)
    let report = capped_rebuild(store.clone(), default_cap).await;
    assert_eq!(report.series_index_parts_over_cap, 0, "{report:?}");
    assert_eq!(report.leaves_written, 0, "{report:?}");
    assert_eq!(read_metrics_head(&store).await.parts, raised.parts);

    // (c)
    publish_series(&store, 5, wide_series(5, now), now).await;
    let report = capped_fold(store.clone(), true, default_cap, now + SEALED_AGE_NS).await;
    assert_eq!(report.metrics_series_index_parts_over_cap, 1, "{report:?}");
    let part = only_part(&store).await;
    assert_ne!(part.blake3, raised_part.blake3, "the part was re-encoded");
    assert_eq!(part.entry_count, raised_part.entry_count + 1);
    assert_eq!(fields_of(&part), ["label_value"]);
    assert_eq!(series_refs(&part), (0, 0));
}

/// The leaf refs of HEAD's one part as (field, size, key8_lo, key8_hi).
async fn leaf_ref_shapes(store: &MemoryStore) -> Vec<(String, u64, u64, u64)> {
    only_part(store)
        .await
        .key_index
        .into_iter()
        .map(|leaf| (leaf.field, leaf.size, leaf.key8_lo, leaf.key8_hi))
        .collect()
}

/// Issue #4146: a fold through `fold_with_series_index_cap` at 10,000 ppm
/// equals one through `fold_with_refold_hours`, which passes the catalog
/// default: the same report (but for the HEAD digest, which binds the
/// folder id) and the same leaf refs, on a fixture under the cap and on one
/// over it.
#[tokio::test]
async fn the_series_cap_at_its_default_folds_as_the_default_path() {
    let now = fixed_now();
    let created = now - SEALED_AGE_NS;
    for wide in [false, true] {
        let fixture = || async {
            if wide {
                wide_store(created).await
            } else {
                let store = Arc::new(MemoryStore::new());
                publish_series_fixture_at(&store, created).await;
                store
            }
        };
        let explicit = fixture().await;
        let mut explicit_report = capped_fold(explicit.clone(), true, 10_000, now).await;
        let defaulted = fixture().await;
        let (mut default_report, _printed) = catalog::fold_with_refold_hours(
            defaulted.clone() as Arc<dyn ObjectStoreBackend>,
            MEMORY,
            TENANT,
            1,
            SignalArg::Metrics,
            None,
            false,
            true,
            ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
            true,
            true,
            None,
            None,
            None,
            now,
            false,
        )
        .await
        .expect("fold at the default");
        assert_eq!(
            default_report.metrics_series_index_parts_over_cap,
            u64::from(wide),
            "{default_report:?}"
        );
        explicit_report.head_digest.clear();
        default_report.head_digest.clear();
        assert_eq!(explicit_report, default_report, "wide {wide}");
        assert_eq!(
            leaf_ref_shapes(&explicit).await,
            leaf_ref_shapes(&defaulted).await,
            "wide {wide}"
        );
    }
}
