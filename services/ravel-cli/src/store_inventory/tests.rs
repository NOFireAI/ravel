use bytes::Bytes;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{InstrumentedStore, PutOptions, StoreMetrics, StoreOp};
use serde_json::{Value, json};

use super::*;
use crate::store::StoreKind;

const NOW_MS: i64 = 1_800_000_000_000;
const TENANT: &str = "abababababababababababababababab";
const HOUR: &str = "20260102T03";
const WRITER: &str = "00000000-0000-4000-8000-000000000001";
const H: &str = "0123456789abcdef";
const I: &str = "fedcba9876543210";

/// One key of every class, `{size, age in days, key}`. Sizes are distinct
/// powers of two, so a misplaced object changes two rows. `None` is an object
/// with no last-modified time.
fn classified() -> Vec<(KeyClass, usize, Option<i64>, String)> {
    let commit = format!("t/{TENANT}/m/c/0007/{HOUR}");
    let catalog = format!("t/{TENANT}/catalog/l");
    let l0 = format!("t/{TENANT}/m/l0/0007/{WRITER}.1.00000000000000000002.{H}.rseg");
    let l1 = format!("t/{TENANT}/s/l1/0007/{HOUR}/{H}.0000.{I}.rseg");
    use KeyClass::*;
    vec![
        (DataL0, 1, Some(0), l0),
        (DataL1, 2, Some(3), l1),
        (
            CommitRecords,
            4,
            Some(10),
            format!("{commit}/{WRITER}.1.00000000000000000002.cmt"),
        ),
        (CommitRecords, 8, Some(10), format!("{commit}/l1.{H}.cmt")),
        (CommitRecords, 16, Some(10), format!("{commit}/rw.{H}.cmt")),
        (CommitRecords, 32, Some(10), format!("{commit}/retire.tmb")),
        (Catalog, 64, Some(40), format!("{catalog}/HEAD")),
        (
            Catalog,
            128,
            Some(40),
            format!("{catalog}/snap/{HOUR}.{H}.csnap"),
        ),
        (Index, 256, None, format!("{catalog}/idx/{HOUR}.{H}.npost")),
        (Index, 512, None, format!("{catalog}/idx/{HOUR}.{H}.cstat")),
        (Index, 1024, None, format!("{catalog}/idx/{HOUR}.{H}.kidx")),
        (
            CountIndex,
            2048,
            Some(100),
            format!("t/{TENANT}/l/cidx/0007/{HOUR}/{H}.{I}.cidx"),
        ),
    ]
}

/// Every other key shape of the layout in docs/catalog-and-mvcc.md, some
/// the code writes and the layout does not list, and keys that only resemble a
/// class.
fn unclassified() -> Vec<String> {
    let t = format!("t/{TENANT}");
    let l0 = format!("{t}/m/l0/0007/{WRITER}.1.00000000000000000002.{H}.rseg");
    vec![
        format!("{t}/m/maint/0007/cursor"),
        format!("{t}/m/maint/migrate/rseg/cursor"),
        format!("{t}/m/maint/unn/0007/{HOUR}/retire.unn"),
        format!("{t}/m/maint/unn/0007/{HOUR}/l1.{H}.unn"),
        format!("{t}/a/state/latest"),
        format!("{t}/a/alert-lease"),
        format!("{t}/l/del/{WRITER}.dreq"),
        format!("{t}/l/del/{WRITER}.done"),
        format!("{t}/m/prov"),
        format!("{t}/m/admission/p.snapshot"),
        format!("{t}/enc"),
        format!("{t}/config"),
        format!("{t}/m/meta"),
        format!("{t}/l/idem/{H}{I}.{HOUR}.idm"),
        format!("{t}/pq/grants"),
        format!("{t}/pq/t/orders/v/00000000000000000001.pqm"),
        format!("{t}/ag/agent/head"),
        format!("{t}/ag/agent/o/{H}"),
        format!("{t}/ag/_wake/{HOUR}/agent"),
        format!("{t}/ag/_dir/agent"),
        "sys/qualification".to_string(),
        "sys/qualify/run/object".to_string(),
        "sys/pq-probe/1".to_string(),
        "sys/tenancy".to_string(),
        "sys/ipcrypt/policy".to_string(),
        "sys/auth".to_string(),
        "sys/compat".to_string(),
        "sys/gc".to_string(),
        format!("sys/{t}"),
        "sys/maintain/workers/p".to_string(),
        "sys/maintain/memo/p".to_string(),
        "sys/maintain/claims/compaction/00".to_string(),
        "sys/maintain/certify/rseg/cursor".to_string(),
        "sys/query/workers/p".to_string(),
        "admission/query/p.snapshot".to_string(),
        format!("quarantine/{l0}/q1"),
        // A class directory without the shape of its keys.
        format!("{t}/m/l0/0007/notes.txt"),
        format!("{t}/m/l1/0007/{HOUR}/{H}.rseg"),
        format!("{t}/m/c/0007/{HOUR}/other"),
        format!("{t}/catalog/l/idx/{HOUR}.{H}.csnap"),
        format!("{t}/catalog/x/HEAD"),
        // Count indexes are for logs only.
        format!("{t}/m/cidx/0007/{HOUR}/{H}.{I}.cidx"),
        format!("{t}/l/cidx/7/{HOUR}/{H}.{I}.cidx"),
        "t/short/catalog/l/HEAD".to_string(),
        "elsewhere.txt".to_string(),
    ]
}

/// Keys no store operation can address, the empty key among them.
const FOREIGN: [&str; 2] = ["", "a/b\u{1}c"];

/// Bytes of every unclassified object of the fixture.
const OTHER: usize = 4096;

/// A memory store with one object at each fixture key, and its counters, which
/// start after the seeding.
async fn fixture(memory: MemoryStore) -> (Arc<dyn ObjectStoreBackend>, Arc<StoreMetrics>) {
    let clock = |age: Option<i64>| {
        let ms = age.map_or(0, |days| NOW_MS - days * DAY_MS);
        memory.set_clock_ms(ms.try_into().expect("fixture time"));
    };
    for (_, size, age, key) in classified() {
        clock(age);
        memory
            .put(&key, Bytes::from(vec![0; size]), PutOptions::default())
            .await
            .expect("seed");
    }
    clock(Some(100));
    for key in unclassified() {
        memory
            .put(&key, Bytes::from(vec![0; OTHER]), PutOptions::default())
            .await
            .expect("seed");
    }
    for key in FOREIGN {
        memory.insert_foreign(key, Bytes::from(vec![0; OTHER]));
    }
    let metrics = Arc::new(StoreMetrics::default());
    let store = InstrumentedStore::with_metrics(memory, Arc::clone(&metrics));
    (Arc::new(store), metrics)
}

async fn output(store: &Arc<dyn ObjectStoreBackend>, args: InventoryArgs) -> String {
    let mut out = Vec::new();
    run(
        Arc::clone(store),
        StoreSelection::explicit(StoreKind::Memory),
        &args,
        NOW_MS * 1_000_000,
        &mut out,
    )
    .await
    .expect("inventory");
    String::from_utf8(out).expect("utf-8")
}

async fn json_output(store: &Arc<dyn ObjectStoreBackend>) -> Value {
    let args = InventoryArgs {
        json: true,
        ..InventoryArgs::default()
    };
    serde_json::from_str(&output(store, args).await).expect("one JSON object")
}

/// 12 classified objects of 4095 bytes in all, 45 unclassified ones and two
/// foreign keys of 4096 bytes each.
fn expected_report() -> Value {
    let unavailable = |state: &str, reason: &str| {
        json!({"state": state, "available": false, "objects": null, "bytes": null,
               "reason": reason})
    };
    json!({
        "report_version": 1,
        "store": "memory",
        "prefix": "",
        "now_unix_ms": 1_800_000_000_000i64,
        // The memory store lists neither versions nor uploads.
        "total": {"objects": 59, "bytes": 196_607, "complete": false,
                  "left_out": ["noncurrent", "incomplete_upload"]},
        "states": [
            {"state": "current", "available": true, "objects": 59, "bytes": 196_607,
             "reason": null},
            unavailable("noncurrent", "this backend does not list object versions"),
            unavailable("held", HELD_UNAVAILABLE),
            unavailable("delayed", DELAYED_UNAVAILABLE),
            unavailable("incomplete_upload", "this backend does not list multipart uploads"),
        ],
        "key_classes": [
            {"key_class": "data_l0", "objects": 1, "bytes": 1},
            {"key_class": "data_l1", "objects": 1, "bytes": 2},
            {"key_class": "commit_records", "objects": 4, "bytes": 60},
            {"key_class": "catalog", "objects": 2, "bytes": 192},
            {"key_class": "index", "objects": 3, "bytes": 1792},
            {"key_class": "count_index", "objects": 1, "bytes": 2048},
            {"key_class": "unclassified", "objects": 47, "bytes": 192_512},
        ],
        "age_bands": [
            {"age_band": "under_1d", "min_age_days": 0, "max_age_days": 1,
             "objects": 1, "bytes": 1},
            {"age_band": "1d_to_7d", "min_age_days": 1, "max_age_days": 7,
             "objects": 1, "bytes": 2},
            {"age_band": "7d_to_30d", "min_age_days": 7, "max_age_days": 30,
             "objects": 4, "bytes": 60},
            {"age_band": "30d_to_90d", "min_age_days": 30, "max_age_days": 90,
             "objects": 2, "bytes": 192},
            {"age_band": "90d_and_over", "min_age_days": 90, "max_age_days": null,
             "objects": 48, "bytes": 194_560},
            {"age_band": "unknown", "min_age_days": null, "max_age_days": null,
             "objects": 3, "bytes": 1792},
        ],
        "storage_classes": [
            {"storage_class": null, "objects": 59, "bytes": 196_607,
             "nanodollars_per_month": null},
        ],
        "pricing": {"profile": null, "nanodollars_per_month": null,
                    "priced_bytes": 0, "unpriced_bytes": 196_607},
        "delete_markers": null,
        // The refused version and upload listings are calls without a page.
        "requests": {"list_calls": 3, "object_pages": 1, "version_pages": 0,
                     "upload_pages": 0, "upload_part_pages": 0},
    })
}

#[tokio::test]
async fn the_memory_fixture_is_reported_exactly_and_only_listed_under_harness() {
    let (store, metrics) = fixture(MemoryStore::new()).await;
    assert_eq!(json_output(&store).await, expected_report());

    let snapshot = metrics.snapshot();
    assert_eq!((snapshot.put.calls, snapshot.delete.calls), (0, 0));
    for task in StoreTask::ALL {
        for op in StoreOp::ALL {
            let harness_list = (task, op) == (StoreTask::Harness, StoreOp::List);
            assert_eq!(
                metrics.task_snapshot(task).op(op).calls,
                if harness_list { 3 } else { 0 },
                "{task:?} {op:?}"
            );
        }
    }
}

#[tokio::test]
async fn small_pages_change_only_the_request_counts() {
    let (store, metrics) = fixture(MemoryStore::with_page_size(2)).await;
    let mut expected = expected_report();
    // 59 keys, two a page.
    expected["requests"]["object_pages"] = json!(30);
    expected["requests"]["list_calls"] = json!(32);
    assert_eq!(json_output(&store).await, expected);
    let harness = metrics.task_snapshot(StoreTask::Harness);
    assert_eq!(harness.op(StoreOp::List).calls, 32);
}

#[tokio::test]
async fn the_text_form_prints_every_row_and_names_what_is_not_available() {
    let (store, _) = fixture(MemoryStore::new()).await;
    let text = output(&store, InventoryArgs::default()).await;
    let squeezed: Vec<String> = text
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect();
    let held = format!("held not available: {HELD_UNAVAILABLE}");
    let delayed = format!("delayed not available: {DELAYED_UNAVAILABLE}");
    assert_eq!(
        squeezed,
        [
            "store: memory",
            "prefix: \"\"",
            "total: 59 objects, 196607 bytes",
            "total complete: no, leaves out noncurrent, incomplete_upload",
            "",
            "state objects bytes",
            "current 59 196607",
            "noncurrent not available: this backend does not list object versions",
            &held,
            &delayed,
            "incomplete_upload not available: this backend does not list multipart uploads",
            "",
            "key class objects bytes",
            "data_l0 1 1",
            "data_l1 1 2",
            "commit_records 4 60",
            "catalog 2 192",
            "index 3 1792",
            "count_index 1 2048",
            "unclassified 47 192512",
            "",
            "age objects bytes",
            "under_1d 1 1",
            "1d_to_7d 1 2",
            "7d_to_30d 4 60",
            "30d_to_90d 2 192",
            "90d_and_over 48 194560",
            "unknown 3 1792",
            "",
            "storage class objects bytes per month",
            "not reported 59 196607 not priced",
            "",
            "storage cost: not priced: no --store-cost-profile was given; total complete: no, \
             leaves out noncurrent, incomplete_upload",
            "delete markers: not available",
            "LIST calls: 3 (pages: 1 object, 0 version, 0 upload, 0 upload part)",
        ]
    );
}

#[tokio::test]
async fn a_prefix_limits_the_inventory() {
    let (store, _) = fixture(MemoryStore::new()).await;
    let args = InventoryArgs {
        prefix: format!("t/{TENANT}/catalog/l/idx/"),
        json: true,
        ..InventoryArgs::default()
    };
    let report: Value = serde_json::from_str(&output(&store, args).await).expect("JSON");
    // Three index objects and the snapshot name in the wrong directory.
    assert_eq!(
        (&report["total"]["objects"], &report["total"]["bytes"]),
        (&json!(4), &json!(5888))
    );
}

#[test]
fn each_key_of_the_layout_has_its_class() {
    for (class, _, _, key) in classified() {
        assert_eq!(KeyClass::of(&key), class, "{key}");
    }
    let foreign = FOREIGN.map(str::to_string);
    for key in unclassified().into_iter().chain(foreign) {
        assert_eq!(KeyClass::of(&key), KeyClass::Unclassified, "{key}");
    }
}

proptest::proptest! {
    /// Classifying takes any listed text, and a class other than unclassified
    /// only for a key under a real tenant prefix.
    #[test]
    fn any_key_has_a_class(
        head in "(t/|t/[0-9a-f]{32}/)?(l/|m/|catalog/l/)?(l0|l1|c|cidx|snap|idx|HEAD)?/?",
        tail in ".{0,60}",
    ) {
        let key = format!("{head}{tail}");
        let tenant = key.strip_prefix("t/").and_then(|rest| rest.split('/').next());
        if KeyClass::of(&key) != KeyClass::Unclassified {
            proptest::prop_assert!(tenant.is_some_and(is_tenant), "{key:?}");
        }
    }
}

#[test]
fn each_age_boundary_is_the_start_of_the_older_band() {
    let row = |age_ms: i64| age_row(NOW_MS, Some(NOW_MS - age_ms));
    for (older, days) in [(1, 1), (2, 7), (3, 30), (4, 90)] {
        assert_eq!(row(days * DAY_MS - 1), older - 1, "just under {days} days");
        assert_eq!(row(days * DAY_MS), older, "exactly {days} days");
    }
    assert_eq!(row(0), 0);
    assert_eq!(row(-DAY_MS), 0, "a time in the future");
    assert_eq!(row(i64::MAX - NOW_MS), AGE_UNKNOWN, "before the epoch");
    assert_eq!(age_row(NOW_MS, Some(0)), AGE_UNKNOWN);
    assert_eq!(age_row(NOW_MS, None), AGE_UNKNOWN);
}

#[tokio::test]
async fn a_breakdown_that_lost_an_entry_is_refused() {
    let (store, _) = fixture(MemoryStore::new()).await;
    type Tamper = fn(&mut Report);
    let tampered: [(&str, Tamper); 5] = [
        ("state", |r| r.states[0].bytes = Some(0)),
        ("state", |r| r.states[0].objects = Some(0)),
        ("key class", |r| r.key_classes[0].counts.objects -= 1),
        ("age band", |r| r.age_bands[0].counts.bytes -= 1),
        ("storage class", |r| r.storage_classes.clear()),
    ];
    for (name, tamper) in tampered {
        let mut report = take(&store, "memory", "", NOW_MS * 1_000_000, None, false)
            .await
            .expect("report");
        report.reconcile().expect("untouched");
        tamper(&mut report);
        let err = report.reconcile().expect_err(name).to_string();
        assert!(err.starts_with(&format!("the {name} rows hold")), "{err}");
    }
}

/// A store whose listing gives `STANDARD` for the empty object and no class
/// for any other.
struct ClassOfTheEmptyObject(MemoryStore);

#[async_trait::async_trait]
impl ObjectStoreBackend for ClassOfTheEmptyObject {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<ravel_object_store::PutOutcome, StoreError> {
        self.0.put(key, data, opts).await
    }

    async fn get(
        &self,
        key: &str,
        range: ravel_object_store::GetRange,
    ) -> Result<ravel_object_store::GetOutcome, StoreError> {
        self.0.get(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ravel_object_store::ObjectMeta, StoreError> {
        self.0.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        page: Option<PageToken>,
    ) -> Result<ravel_object_store::ListPage, StoreError> {
        self.0.list(prefix, page).await
    }

    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, StoreError> {
        self.0.list_delimited(prefix).await
    }

    async fn list_objects(
        &self,
        prefix: &str,
        page: Option<PageToken>,
    ) -> Result<ravel_object_store::ObjectPage, StoreError> {
        let mut page = self.0.list_objects(prefix, page).await?;
        for object in page.objects.iter_mut().filter(|object| object.size == 0) {
            object.storage_class = Some("STANDARD".to_string());
        }
        Ok(page)
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.0.delete(key).await
    }

    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.0.capabilities()
    }
}

/// A priced class that holds no byte leaves the cost not priced, with the
/// reason the other bytes have none.
#[tokio::test]
async fn a_priced_class_of_zero_bytes_does_not_make_the_cost_zero() {
    let prices = StorePrices::from_toml_str(
        "name = \"p\"\nput_class_nanodollars = 1\nget_class_nanodollars = 1\n\
         transfer_nanodollars_per_gib = 0\nretrieval_nanodollars_per_gib = 0\n\
         [storage_nanodollars_per_gib_month]\nSTANDARD = 1073741824\n",
    )
    .expect("profile");
    for (other_bytes, reason) in [
        (7, "no storage class was reported for 7 bytes"),
        (0, "no bytes were listed"),
    ] {
        let memory = MemoryStore::new();
        for (key, size) in [("empty", 0), ("other", other_bytes)] {
            memory
                .put(key, Bytes::from(vec![0; size]), PutOptions::default())
                .await
                .expect("seed");
        }
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(ClassOfTheEmptyObject(memory));
        let report = take(
            &store,
            "memory",
            "",
            NOW_MS * 1_000_000,
            Some(&prices),
            false,
        )
        .await
        .expect("report");
        assert_eq!(report.pricing.nanodollars_per_month, None);
        assert_eq!(report.pricing.priced_bytes, 0);
        assert_eq!(report.pricing.unpriced_bytes, other_bytes as u64);
        let mut text = Vec::new();
        report.write_text(&mut text).expect("text");
        let text = String::from_utf8(text).expect("utf-8");
        let line = format!("storage cost: not priced: {reason}; total complete: no");
        assert!(text.contains(&line), "{text}");
    }
}

/// A profile file this command cannot load stops it before anything is listed.
#[tokio::test]
async fn a_bad_profile_file_is_refused_by_flag_name() {
    let (store, metrics) = fixture(MemoryStore::new()).await;
    let file = tempfile::NamedTempFile::new().expect("profile file");
    std::fs::write(
        file.path(),
        "name = \"p\"\nput_class_nanodollars = 1\nget_class_nanodollars = 1\n\
         transfer_nanodollars_per_gib = 0\nretrieval_nanodollars_per_gib = 0\n\
         [storage_nanodollars_per_gib_month]\nSTANDRAD = 1\n",
    )
    .expect("write profile");
    let args = InventoryArgs {
        store_cost_profile: Some(file.path().to_path_buf()),
        ..InventoryArgs::default()
    };
    let mut out = Vec::new();
    let selection = StoreSelection::explicit(StoreKind::Memory);
    let err = run(store, selection, &args, NOW_MS * 1_000_000, &mut out)
        .await
        .expect_err("refused");
    let message = format!("{err:#}");
    assert!(
        message.starts_with("invalid --store-cost-profile") && message.contains("STANDRAD"),
        "{message}"
    );
    assert!(out.is_empty());
    assert_eq!(metrics.snapshot().list.calls, 0);
}

/// The empty fallback store would print a report of zeros.
#[tokio::test]
async fn a_defaulted_memory_store_is_refused() {
    let mut out = Vec::new();
    let err = run(
        Arc::new(MemoryStore::new()),
        StoreSelection::defaulted_memory(),
        &InventoryArgs::default(),
        NOW_MS * 1_000_000,
        &mut out,
    )
    .await
    .expect_err("refused");
    assert!(err.to_string().contains("--store defaulted to memory"));
    assert!(out.is_empty());
}
