//! The heap a flush adds for the cells of 64 declared body paths (ADR-5699,
//! issue #5761), null cells included, against what it charges for them on the
//! ingest byte budget and against what 64 attribute columns add. The only test
//! in its binary: dhat's heap maximum is process-wide.
#![allow(clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use ravel_catalog::compat::{CompatClock, FAMILY_RLOG, FAMILY_RSEG, FAMILY_RSPAN, create_compat};
use ravel_catalog::{
    AbsentPolicy, CompatKeys, CompatView, MAX_BODY_PATHS, config_key, validate_or_adopt,
};
use ravel_ingest::{
    FormatFamily, IngestByteBudget, IngestByteBudgetLimit, IngestCompatPolicy, IngestConfig,
    LogIngestRouter, PendingAckBudget, WriteMode,
};
use ravel_logseg::RlogConfig;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_proto::sys::v1::{
    BodyPathColumn, CompatFamily, CompatRecord, TenantConfigRecord, TenantLifecycleState,
    TypedAttrColumnType,
};
use ravel_types::logstream::{AttrValue, log_stream_id};
use ravel_types::{Signal, TenantId};

mod common;
use common::TestClock;

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

const BASE_NS: i64 = 1_700_000_000_000_000_000;

/// Whether the figures are asserted: not in a build whose features allocate on
/// the flush path themselves (`tests/mixed_shape_memory.rs` lists why).
const ASSERTED: bool = !cfg!(any(
    feature = "stage-timing",
    feature = "flush-input-bytes",
    feature = "antithesis",
    feature = "antithesis-mutants"
)) && !ravel_invariant::EVALUATES;

struct FixedCompatClock;

impl CompatClock for FixedCompatClock {
    fn now_unix_ns(&self) -> i64 {
        BASE_NS
    }
}

/// A router with `rlog` active at 6 over a store whose tenant declares `paths`
/// i64 body paths, `["k00"]` on.
async fn router(tenant: &TenantId, paths: usize) -> (LogIngestRouter, Arc<IngestByteBudget>) {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    validate_or_adopt(
        store.as_ref(),
        &tenant.hash(),
        Signal::Logs,
        1,
        BASE_NS,
        AbsentPolicy::CreateFromConfig,
    )
    .await
    .expect("provision");
    let family = |name: &str, version| CompatFamily {
        family: name.to_string(),
        active_write_version: version,
        ..Default::default()
    };
    let keys = CompatKeys::from_file_keys(&[[3; 32]]).expect("one key");
    let compat = CompatRecord {
        compat_epoch: 1,
        families: vec![
            family(FAMILY_RSEG, FormatFamily::Rseg.writable_version()),
            family(FAMILY_RLOG, 6),
            family(FAMILY_RSPAN, FormatFamily::Rspan.writable_version()),
        ],
        ..Default::default()
    };
    create_compat(store.as_ref(), &keys, compat)
        .await
        .expect("create sys/compat");
    let config = TenantConfigRecord {
        format_version: 5,
        tenant_hash: tenant.hash().0.to_vec(),
        lifecycle_state: TenantLifecycleState::Active as i32,
        body_path_columns: (0..paths)
            .map(|p| BodyPathColumn {
                path: vec![format!("k{p:02}")],
                r#type: TypedAttrColumnType::I64 as i32,
                name: format!("c{p}"),
            })
            .collect(),
        created_unix_ns: 1,
        updated_unix_ns: 1,
        ..Default::default()
    };
    store
        .put(
            &config_key(&tenant.hash()),
            config.encode_to_vec().into(),
            PutOptions::default(),
        )
        .await
        .expect("put config record");
    let clock = Arc::new(FixedCompatClock);
    let view = CompatView::new(store.clone(), keys, clock.clone());
    view.refresh().await.expect("read sys/compat");
    let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
    let router = LogIngestRouter::new(
        IngestConfig {
            shard_count: 1,
            target_bytes: 1,
            max_flush_delay: Duration::from_secs(3600),
            flush_tick: Duration::from_millis(20),
            ..IngestConfig::default()
        },
        store,
        TestClock::new(BASE_NS),
        Arc::new(PendingAckBudget::new(0)),
    )
    .with_budget(Arc::clone(&budget))
    .with_compat_policy(Some(Arc::new(IngestCompatPolicy::new(view, clock))))
    .expect("no publish bound");
    (router, budget)
}

/// The peak heap of one flush of `rows` records with this body and `attrs` i64
/// attributes each, and the peak of its byte budget, for a tenant with `paths`
/// declared paths.
fn flush_peaks(rows: usize, body: &str, paths: usize, attrs: usize) -> (u64, u64) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let tenant = TenantId::new("cells");
        let (router, budget) = router(&tenant, paths).await;
        let res = vec![("service.name".to_string(), AttrValue::Str("api".into()))];
        let stream_id = log_stream_id(&res, "scope", "", &[]);
        let stream_attrs: Arc<[u8]> =
            ravel_logseg::stream_attrs_bytes(&res, "scope", "", &[]).into();
        let records = (0..rows)
            .map(|i| NormalizedLogRecord {
                stream_id,
                stream_attrs: Arc::clone(&stream_attrs),
                ts_ns: BASE_NS + i as i64,
                observed_ts_ns: BASE_NS,
                severity_num: 9,
                severity_text: "INFO".to_string(),
                body: body.to_string(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: (0..attrs)
                    .map(|a| (format!("k{a:02}"), AttrValue::I64(7)))
                    .collect(),
            })
            .collect();
        let profiler = dhat::Profiler::builder().testing().build();
        router
            .write(tenant, records, WriteMode::Strict, Duration::from_secs(60))
            .await
            .expect("strict write flushes");
        let heap = dhat::HeapStats::get().max_bytes as u64;
        drop(profiler);
        router.shutdown().await;
        (heap, budget.peak_bytes())
    })
}

/// `figure` is inside `lo..=hi`, checked only where the figures are asserted.
fn assert_band(what: &str, figure: f64, lo: f64, hi: f64) {
    println!("{what}: {figure:.3}, expected {lo}..={hi}");
    assert!(
        !ASSERTED || (lo..=hi).contains(&figure),
        "{what}: {figure:.3} is outside {lo}..={hi}"
    );
}

/// Per cell of 64 i64 paths, over a flush of two blocks and one of four. Both row
/// counts are powers of two, so a column that grew by doubling has no spare
/// capacity in these figures; at another row count it can have up to its own size
/// again, which the charge does not count.
///
/// - A null cell adds a bit of validity and 4 bytes per 64 rows of rank, 0.19
///   bytes.
/// - A cell that holds a value adds its 8 bytes and that bit, within the charge
///   of 8.125 bytes, which is taken as if every cell held one.
/// - Beside the cells, the writer's working set over the block it encodes adds
///   about 118 bytes per value of that block. It does not grow with the rows, it
///   is not charged, and 64 i64 attribute columns add the same.
#[test]
fn sixty_four_paths_add_their_cells_within_the_charge_and_one_blocks_working_set() {
    let block = RlogConfig::default().block_target_records;
    let (two, four) = (2 * block, 4 * block);
    let every_key: Vec<String> = (0..MAX_BODY_PATHS)
        .map(|p| format!("\"k{p:02}\":7"))
        .collect();
    let present = format!("{{{}}}", every_key.join(","));
    let absent = format!("{{\"other\":\"{}\"}}", "x".repeat(present.len() - 12));
    assert_eq!(present.len(), absent.len());
    let cells = |rows: usize| (rows * MAX_BODY_PATHS) as f64;
    // Heap and charge that `paths` and `attrs` add to a flush of `rows` rows.
    let added = |rows: usize, body: &str, paths: usize, attrs: usize| {
        let (heap, charged) = flush_peaks(rows, body, 0, 0);
        let (heap_with, charged_with) = flush_peaks(rows, body, paths, attrs);
        (
            heap_with as f64 - heap as f64,
            charged_with as f64 - charged as f64,
        )
    };

    let (null_heap, null_charge) = added(two, &absent, MAX_BODY_PATHS, 0);
    assert_band("heap per null cell", null_heap / cells(two), 0.18, 0.26);

    let (heap_two, charge_two) = added(two, &present, MAX_BODY_PATHS, 0);
    let (heap_four, charge_four) = added(four, &present, MAX_BODY_PATHS, 0);
    assert_eq!(null_charge, charge_two, "charged as if no cell were null");
    let per_cell = |two_rows: f64, four_rows: f64| (four_rows - two_rows) / cells(four - two);
    assert_band(
        "charge per cell",
        per_cell(charge_two, charge_four),
        8.125,
        8.125,
    );
    assert_band(
        "heap per cell that holds a value",
        per_cell(heap_two, heap_four),
        7.0,
        8.125,
    );
    assert_band(
        "working set per value of one block",
        (heap_two - charge_two) / cells(block),
        106.0,
        130.0,
    );

    let (attribute_heap, _) = added(two, &present, 0, MAX_BODY_PATHS);
    assert_band(
        "heap of 64 paths over that of 64 attribute columns",
        heap_two / attribute_heap,
        0.98,
        1.02,
    );
}
