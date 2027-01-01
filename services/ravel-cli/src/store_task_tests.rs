//! The task every store call of a whole command counts under (ADR-5559
//! decision 1), driven through [`run_logged`], the dispatch `main` runs, so the
//! tenancy check that runs before a command is included.
//!
//! Every command but those given `--tenant-kms-config` opens one shared
//! `InstrumentedStore` over a `MemoryStore`. The seeded hour lies decades
//! before any clock reading, and no count depends on the reading.

use std::io::Write;
use std::sync::Arc;

use clap::Parser;
use ravel_object_store::instrument::{OpMetricsSnapshot, StoreOp};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{InstrumentedStore, StoreMetrics, StoreTask};
use ravel_types::TenantId;

use super::fake_s3::{self, seed};
use super::{Cli, run_logged, store};

const TENANT: &str = "acme";
const HOUR: u32 = 100;

/// `[put, get, head, list, list_delimited, delete]`, in [`StoreOp::ALL`] order.
type Ops = [u64; 6];

/// Every task `metrics` has a count for, in [`StoreTask::ALL`] order, and the
/// counts of `unattributed`. `count` picks the figure of one operation.
fn by_task(
    metrics: &StoreMetrics,
    count: fn(&OpMetricsSnapshot) -> u64,
) -> (Vec<(&'static str, Ops)>, Ops) {
    let ops = |task| {
        let snapshot = metrics.task_snapshot(task);
        StoreOp::ALL.map(|op| count(snapshot.op(op)))
    };
    let tagged = StoreTask::ALL
        .into_iter()
        .filter(|task| *task != StoreTask::Unattributed)
        .map(|task| (task.name(), ops(task)))
        .filter(|(_, ops)| ops.iter().any(|calls| *calls > 0))
        .collect();
    (tagged, ops(StoreTask::Unattributed))
}

/// Run `command` over `memory`, with `--store memory` unless `store_flags`
/// says otherwise, and return its calls [`by_task`].
async fn run_over(
    memory: MemoryStore,
    store_flags: &[&str],
    command: &[&str],
) -> (Vec<(&'static str, Ops)>, Ops) {
    let store = InstrumentedStore::new(memory);
    let metrics = store.metrics();
    let argv = ["ravel-cli", "--tenant-hash-unkeyed"];
    let mut cli =
        Cli::try_parse_from(argv.iter().chain(store_flags).chain(command)).expect("command parses");
    cli.store.set_test_store(Arc::new(store));
    run_logged(cli, &mut Vec::new())
        .await
        .expect("command runs");
    by_task(&metrics, |op| op.calls)
}

async fn seeded() -> MemoryStore {
    let memory = MemoryStore::new();
    seed::two_l0_logs(&memory, TENANT, 0, HOUR).await;
    memory
}

/// The startup tenancy check: one GET of `sys/tenancy`, answered NotFound.
const TENANCY_GET: u64 = 1;
/// L0 objects [`seeded`] writes, each with one commit record.
const L0: u64 = 2;
/// The re-read a build that evaluates the invariant macros adds to a published
/// fold (HEAD) and to a published compaction (its record). Zero otherwise.
const REREAD: u64 = ravel_invariant::EVALUATES as u64;

/// A fold of [`seeded`]: one snapshot part, then HEAD.
const FOLD_PUT: u64 = 1 + 1;
/// Provisioning record, tenant config, HEAD, every commit record, and the one
/// data object the fold opens.
const FOLD_GET: u64 = 3 + L0 + 1 + REREAD;

/// A compaction of [`seeded`]'s bucket: claim, L1 part, compaction record,
/// claim release.
const COMPACT_PUT: u64 = 4;
/// Every commit record, the provisioning record, and per input a suffix read
/// and a header read.
const COMPACT_GET: u64 = L0 + 1 + 2 * L0 + REREAD;
/// The plan's listing and the one that re-verifies it.
const COMPACT_LIST: u64 = 2;

async fn assert_calls(command: &[&str], expected: &[(&'static str, Ops)]) {
    assert_calls_over(seeded().await, &["--store", "memory"], command, expected).await;
}

async fn assert_calls_over(
    memory: MemoryStore,
    store_flags: &[&str],
    command: &[&str],
    expected: &[(&'static str, Ops)],
) {
    let (tagged, unattributed) = run_over(memory, store_flags, command).await;
    assert_eq!(tagged, expected, "{command:?}");
    assert_eq!(unattributed, [0; 6], "{command:?}");
}

/// The fold's own catalog resolves count under `fold`, not `resolve`.
#[tokio::test]
async fn catalog_fold_counts_under_fold() {
    // The sealed hour's commit records; the shard's hours.
    let (list, list_delimited) = (1, 1);
    assert_calls(
        &[
            "catalog", "fold", "--tenant", TENANT, "--shards", "1", "--signal", "logs",
        ],
        &[
            ("fold", [FOLD_PUT, FOLD_GET, 0, list, list_delimited, 0]),
            ("control", [0, TENANCY_GET, 0, 0, 0, 0]),
        ],
    )
    .await;
}

/// The walk counts under `maintenance`, the bucket's compaction under
/// `compaction`.
#[tokio::test]
async fn maintain_compact_tenant_splits_maintenance_from_compaction() {
    assert_calls(
        &[
            "maintain",
            "compact-tenant",
            "--tenant",
            TENANT,
            "--signal",
            "logs",
            "--shards",
            "1",
        ],
        &[
            (
                "compaction",
                [COMPACT_PUT, COMPACT_GET, 0, COMPACT_LIST, 0, 0],
            ),
            // The provisioning record; the shard's hours.
            ("maintenance", [0, 1, 0, 0, 1, 0]),
            ("control", [0, TENANCY_GET, 0, 0, 0, 0]),
        ],
    )
    .await;
}

/// The guard against a defaulted, empty memory store lists the tenant's prefix
/// under `maintenance`; the bucket itself is compacted under `compaction`. No
/// `--store` is given, since that guard is the one call the command makes
/// outside the compaction.
#[tokio::test]
async fn maintain_compact_bucket_splits_maintenance_from_compaction() {
    assert_calls_over(
        seeded().await,
        &[],
        &[
            "maintain",
            "compact-bucket",
            "--tenant",
            TENANT,
            "--signal",
            "logs",
            "--shard",
            "0",
            "--hour",
            "100",
        ],
        &[
            (
                "compaction",
                [COMPACT_PUT, COMPACT_GET, 0, COMPACT_LIST, 0, 0],
            ),
            ("maintenance", [0, 0, 0, 0, 1, 0]),
            ("control", [0, TENANCY_GET, 0, 0, 0, 0]),
        ],
    )
    .await;
}

/// `maintain` commands that only read count under `harness`, and send no PUT
/// and no DELETE. `backlog` and `copy-census` are pinned in
/// tests/store_calls_by_task.rs, by the report they print.
#[tokio::test]
async fn maintain_commands_that_only_read_count_under_harness() {
    let control = ("control", [0, TENANCY_GET, 0, 0, 0, 0]);
    // The bucket's records; its L1 parts.
    let status_list = 1 + 1;
    // For each of the three signals the provisioning record twice; every
    // commit record.
    let audit_get = 3 * 2 + L0;
    // The shard's records, per signal.
    let audit_list = 3;
    // The key-epoch record, the provisioning record of metrics and of logs,
    // every commit record and every data object.
    let custody_get = 1 + 2 + 2 * L0;
    // For metrics and for logs the shard's data objects and its records; the
    // logs shard's count indexes.
    let custody_list = 2 * 2 + 1;
    assert_calls(
        &[
            "maintain", "status", "--tenant", TENANT, "--signal", "logs", "--shard", "0", "--hour",
            "100",
        ],
        &[("harness", [0, 0, 0, status_list, 0, 0]), control],
    )
    .await;
    assert_calls(
        &[
            "maintain",
            "audit-versions",
            "--tenant",
            TENANT,
            "--shards",
            "1",
        ],
        &[("harness", [0, audit_get, 0, audit_list, 0, 0]), control],
    )
    .await;
    assert_calls(
        &[
            "maintain",
            "verify-custody",
            "--tenant",
            TENANT,
            "--shards",
            "1",
        ],
        &[
            ("harness", [0, custody_get, 0, custody_list, 0, 0]),
            control,
        ],
    )
    .await;
}

/// A one-row Parquet file and its mapping, for `load`.
fn load_files() -> (tempfile::TempDir, [String; 2]) {
    use arrow::array::{ArrayRef, Int64Array, StringArray};

    let dir = tempfile::tempdir().expect("tempdir");
    let parquet = dir.path().join("logs.parquet");
    let mapping = dir.path().join("mapping.toml");
    std::fs::write(
        &mapping,
        "ts_column = \"ts\"\nts_unit = \"nanos\"\n\n\
         [[resource_attribute]]\nkey = \"service.name\"\ncolumn = \"svc\"\ntype = \"str\"\n",
    )
    .expect("write mapping");
    let ts_ns = ravel_cli::now_ns().expect("wall clock") - 60_000_000_000;
    let batch = arrow::record_batch::RecordBatch::try_from_iter([
        (
            "ts",
            Arc::new(Int64Array::from_iter_values([ts_ns])) as ArrayRef,
        ),
        ("svc", Arc::new(StringArray::from(vec!["api"])) as ArrayRef),
    ])
    .expect("batch");
    let file = std::fs::File::create(&parquet).expect("create parquet");
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).expect("arrow writer");
    writer.write(&batch).expect("write batch");
    writer.close().expect("close writer");
    let paths = [parquet, mapping].map(|path| path.to_str().expect("utf-8 path").to_string());
    (dir, paths)
}

/// A load of [`load_files`]: provisioning record, data object, commit record.
const LOAD_PUT: u64 = 3;
/// The ipcrypt policy, the provisioning record twice, and the tenant config.
const LOAD_GET: u64 = 1 + 2 + 1;
/// The provisioning check of an unprovisioned tenant: its data objects; its
/// commit records.
const LOAD_LIST_DELIMITED: u64 = 1 + 1;
/// What a build that evaluates the invariant macros adds to a load: a HEAD of
/// the data object of the commit it published, and one of the acknowledged
/// commit record. Zero otherwise.
const LOAD_HEAD: u64 = 2 * REREAD;

async fn assert_load(extra: &[&str], expected: &[(&'static str, Ops)]) {
    let (_dir, [parquet, mapping]) = load_files();
    let base = [
        "load",
        "--parquet",
        &parquet,
        "--mapping",
        &mapping,
        "--tenant",
        TENANT,
        "--signal",
        "logs",
        "--shards",
        "1",
    ];
    let command: Vec<&str> = base.iter().chain(extra).copied().collect();
    assert_calls_over(
        MemoryStore::new(),
        &["--store", "memory"],
        &command,
        expected,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn load_counts_under_ingest() {
    assert_load(
        &[],
        &[
            (
                "ingest",
                [LOAD_PUT, LOAD_GET, LOAD_HEAD, 0, LOAD_LIST_DELIMITED, 0],
            ),
            ("control", [0, TENANCY_GET, 0, 0, 0, 0]),
        ],
    )
    .await;
}

/// The load's own calls stay under `ingest`; the preflight, the fold and the
/// check of what it covered count under `fold`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn load_with_fold_after_load_splits_ingest_from_fold() {
    // HEAD for the preflight. For the fold the provisioning record, tenant
    // config, HEAD, the one commit record and the one data object. HEAD and
    // the snapshot part for the coverage check.
    let get = 1 + (3 + 1 + 1 + REREAD) + 2;
    assert_load(
        &["--fold-after-load"],
        &[
            (
                "ingest",
                [LOAD_PUT, LOAD_GET, LOAD_HEAD, 0, LOAD_LIST_DELIMITED, 0],
            ),
            ("fold", [FOLD_PUT, get, 0, 1, 1, 0]),
            ("control", [0, TENANCY_GET, 0, 0, 0, 0]),
        ],
    )
    .await;
}

const TENANT_KEY: &str = "arn:aws:kms:us-east-1:111122223333:key/acme-key";

/// The key-epoch record a routed command finds.
#[derive(Clone, Copy)]
enum Epochs {
    /// The file's key is current: read, not written.
    Current,
    /// A server recorded the default key and stopped before the file's.
    Unfinished,
}

/// Run `command` with `--tenant-kms-config` over a fake S3 endpoint holding
/// [`seeded`]'s objects and `epochs`, and check the requests of each task. The
/// figures are requests, not calls: the store under this flag is not
/// instrumented, and no request here is retried.
async fn assert_kms_requests(epochs: Epochs, command: &[&str], expected: &[(&'static str, Ops)]) {
    let (endpoint, fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let flags = [
        "ravel-cli",
        "--store",
        "s3",
        "--s3-bucket",
        "ravel-test",
        "--s3-endpoint",
        &endpoint,
        "--s3-access-key",
        "test",
        "--s3-secret-key",
        "test",
    ];
    let args = store::StoreArgs::try_parse_from(flags).expect("store flags parse");
    let plain = store::build_store(&args).expect("plain store").harness();
    seed::two_l0_logs(plain.as_ref(), TENANT, 0, HOUR).await;
    match epochs {
        Epochs::Current => seed::key_epochs(plain.as_ref(), TENANT, TENANT_KEY).await,
        Epochs::Unfinished => {
            let tenant = TenantId::new(TENANT).hash();
            ravel_catalog::record_key_epoch(plain.as_ref(), &tenant, "", 0, 500)
                .await
                .expect("epoch 0");
        }
    }
    let seeded_puts = fake.puts().len();

    let mut file = tempfile::NamedTempFile::new().expect("temp file");
    write!(file, "[tenants]\n{TENANT} = \"{TENANT_KEY}\"\n").expect("write kms file");
    let path = file.path().to_str().expect("utf-8 path");
    let argv = flags
        .iter()
        .copied()
        .chain(["--tenant-hash-unkeyed"])
        .chain(command.iter().copied())
        .chain(["--tenant-kms-config", path]);
    let metrics = Arc::new(StoreMetrics::default());
    let mut cli = Cli::try_parse_from(argv).expect("command parses");
    cli.store.set_test_s3_metrics(Arc::clone(&metrics));
    run_logged(cli, &mut Vec::new())
        .await
        .expect("command runs");

    let (tagged, unattributed) = by_task(&metrics, |op| op.attempts);
    assert_eq!(tagged, expected, "{command:?}");
    assert_eq!(unattributed, [0; 6], "{command:?}");
    let enc = format!("t/{}/enc", TenantId::new(TENANT).hash().to_hex());
    for put in fake.puts().iter().skip(seeded_puts) {
        let key = (put.key != enc).then_some(TENANT_KEY);
        assert_eq!(put.sse_kms_key_id.as_deref(), key, "{}", put.key);
    }
}

/// A command given `--tenant-kms-config` counts its key-epoch calls under
/// `control` and its data calls, which the routing store sends through the
/// tenant's own S3 store, under the command's task.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tenant_kms_command_splits_key_epochs_from_data() {
    const FOLD: [&str; 8] = [
        "catalog", "fold", "--tenant", TENANT, "--shards", "1", "--signal", "logs",
    ];
    let fold = ("fold", [FOLD_PUT, FOLD_GET, 0, 1, 1, 0]);
    assert_kms_requests(
        Epochs::Current,
        &FOLD,
        &[fold, ("control", [0, TENANCY_GET + 1, 0, 0, 0, 0])],
    )
    .await;
    // The epoch record is read to decide, read again to extend, and replaced.
    assert_kms_requests(
        Epochs::Unfinished,
        &FOLD,
        &[fold, ("control", [1, TENANCY_GET + 2, 0, 0, 0, 0])],
    )
    .await;
    // The `sys/compat` HEAD on the plain store, before the routed one is
    // built; the fold sends its own.
    assert_kms_requests(
        Epochs::Current,
        &[&FOLD[..], &["--metrics-series-index"]].concat(),
        &[
            ("fold", [FOLD_PUT, FOLD_GET, 1, 1, 1, 0]),
            ("control", [0, TENANCY_GET + 1, 1, 0, 0, 0]),
        ],
    )
    .await;
}

/// A dry run reads the key-epoch record through the plain store, under
/// `control`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tenant_kms_dry_run_reads_the_key_epochs_under_control() {
    assert_kms_requests(
        Epochs::Current,
        &[
            "maintain",
            "compact-tenant",
            "--tenant",
            TENANT,
            "--signal",
            "logs",
            "--shards",
            "1",
            "--late-commit-fence",
            "off",
            "--dry-run",
        ],
        &[
            // The real run's reads, less the re-read of a published record.
            (
                "compaction",
                [0, COMPACT_GET - REREAD, 0, COMPACT_LIST, 0, 0],
            ),
            // The provisioning record; the shard's hours.
            ("maintenance", [0, 1, 0, 0, 1, 0]),
            ("control", [0, TENANCY_GET + 1, 0, 0, 0, 0]),
        ],
    )
    .await;
}

#[tokio::test]
async fn hold_set_counts_under_control() {
    // A data object and a commit record in each of three scopes.
    let put = 3 * 2;
    assert_calls(
        &[
            "hold", "set", "--tenant", TENANT, "--signal", "logs", "--shard", "0", "--reason", "r",
        ],
        &[("control", [put, TENANCY_GET, 0, 0, 0, 0])],
    )
    .await;
}

#[tokio::test]
async fn rlog_footprint_counts_under_harness() {
    // The provisioning record twice, HEAD, every commit record, and four
    // ranges of every data object.
    let get = 2 + 1 + L0 + 4 * L0;
    // Commit records; deletion records.
    let list = 1 + 1;
    assert_calls(
        &["rlog", "footprint", "--tenant", TENANT, "--shards", "1"],
        &[
            ("harness", [0, get, 0, list, 0, 0]),
            ("control", [0, TENANCY_GET, 0, 0, 0, 0]),
        ],
    )
    .await;
}

#[tokio::test]
async fn body_path_suggest_counts_under_harness() {
    // The tenant config, the provisioning record twice, HEAD, every commit
    // record, and the ranges of every data object.
    let get = 1 + 2 + 1 + L0 + L0;
    // Commit records; deletion records.
    let list = 1 + 1;
    assert_calls(
        &[
            "body-path",
            "suggest",
            "--tenant",
            TENANT,
            "--shards",
            "1",
            "--start",
            "1970-01-05T04:00:00Z",
            "--end",
            "1970-01-05T05:00:00Z",
        ],
        &[
            ("harness", [0, get, 0, list, 0, 0]),
            ("control", [0, TENANCY_GET, 0, 0, 0, 0]),
        ],
    )
    .await;
}

/// A query handle names no task, so each call counts under its read phase.
#[cfg(feature = "sql-explain")]
#[tokio::test]
async fn sql_explain_counts_under_the_read_phases() {
    // The provisioning record twice, HEAD, every commit record.
    let resolve_get = 2 + 1 + L0;
    // Commit records; deletion records.
    let resolve_list = 1 + 1;
    // The tenant config, read before the query for its declared columns.
    let config_get = 1;
    assert_calls(
        &[
            "sql",
            "explain",
            "--tenant",
            TENANT,
            "--shards",
            "1",
            "--unaudited",
            "--analyze",
            "--start",
            "1970-01-05T04:00:00Z",
            "--end",
            "1970-01-05T05:00:00Z",
            "SELECT body FROM logs",
        ],
        &[
            ("resolve", [0, resolve_get, 0, resolve_list, 0, 0]),
            // Every data object, whole.
            ("scan", [0, L0, 0, 0, 0, 0]),
            ("control", [0, TENANCY_GET + config_get, 0, 0, 0, 0]),
        ],
    )
    .await;
}

/// The crate's non-test source files, each with its `#[cfg(test)]` modules cut
/// out, as (path under `src/`, text). A module declared in a file of its own
/// takes the directory of the same name with it.
fn production_sources() -> Vec<(String, String)> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut dirs = vec![root.clone()];
    let mut sources = Vec::new();
    let mut test_files = Vec::new();
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).expect("read a source directory") {
            let path = entry.expect("directory entry").path();
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            if path.extension().is_none_or(|extension| extension != "rs") {
                continue;
            }
            let stem = path.file_stem().expect("file stem");
            let children = if ["main", "lib", "mod"].iter().any(|root| stem == *root) {
                dir.clone()
            } else {
                dir.join(stem)
            };
            let text = std::fs::read_to_string(&path).expect("read a source file");
            let mut kept = String::new();
            let mut lines = text.lines();
            while let Some(line) = lines.next() {
                if line != "#[cfg(test)]" {
                    kept.push_str(line);
                    kept.push('\n');
                    continue;
                }
                let item = lines.find(|line| !line.starts_with("#[")).unwrap_or("");
                match item.strip_prefix("mod ") {
                    Some(module) if module.ends_with(';') => {
                        let module = module.trim_end_matches(';');
                        test_files.push(children.join(format!("{module}.rs")));
                    }
                    Some(module) if module.ends_with('{') => {
                        lines.find(|line| *line == "}");
                    }
                    _ => {
                        kept.push_str(item);
                        kept.push('\n');
                    }
                }
            }
            sources.push((path, kept));
        }
    }
    sources.retain(|(path, _)| {
        !test_files
            .iter()
            .any(|file| path == file || path.starts_with(file.with_extension("")))
    });
    let mut sources: Vec<(String, String)> = sources
        .into_iter()
        .map(|(path, text)| {
            let name = path.strip_prefix(&root).expect("path under src");
            (name.to_string_lossy().into_owned(), text)
        })
        .collect();
    sources.sort();
    sources
}

/// The structural guard is the private fields of `store::TaskStores` and
/// `store::BuiltStore`: the data-plane handles both hand out are tagged, and
/// nothing outside `store.rs` can read the untagged store in either. This test
/// guards what those types cannot: a backend constructed anywhere else, the
/// concrete S3 store named anywhere else, and a field of either type made
/// public.
///
/// It reads source text, so it does not see a store built by a helper of
/// another crate, one built through a renamed import or a macro, a new method
/// or function of `store.rs` that returns an untagged store, or whether a
/// command took the accessor that fits it.
#[test]
fn no_command_builds_a_store_outside_the_store_module() {
    const CONSTRUCTORS: [&str; 10] = [
        // The type and not only its constructors: a caller that takes the
        // concrete store holds an untagged one.
        "S3Store",
        "GcsStore::",
        "AzureStore::",
        "MemoryStore::",
        "ScratchStore::",
        "ExternalStore::",
        "KmsRoutingStore::",
        "FaultStore::",
        "InstrumentedStore::",
        "ClassedStore::",
    ];
    let sources = production_sources();
    let store_module = sources
        .iter()
        .find(|(name, _)| name == "store.rs")
        .map(|(_, text)| text.as_str())
        .expect("store.rs is scanned");
    assert!(
        store_module.contains("S3Store::"),
        "the scan finds no constructor at all"
    );
    for (declaration, end) in [
        ("pub struct TaskStores(", ");"),
        ("pub struct BuiltStore {", "}"),
    ] {
        let (_, fields) = store_module
            .split_once(declaration)
            .expect("the type is declared in store.rs");
        let (fields, _) = fields.split_once(end).expect("the declaration ends");
        assert!(
            !fields.contains("pub"),
            "a public field of `{declaration}` hands out a store that may be untagged"
        );
    }

    let found: Vec<(&str, &str)> = sources
        .iter()
        .filter(|(name, _)| name != "store.rs")
        .flat_map(|(name, text)| text.lines().map(move |line| (name.as_str(), line.trim())))
        .filter(|(_, line)| !line.starts_with("//"))
        .filter(|(_, line)| CONSTRUCTORS.iter().any(|call| line.contains(call)))
        .collect();
    assert_eq!(
        found,
        [(
            "parquet_grant.rs",
            "Ok(ExternalStore::open(profile, bucket)?.for_task(StoreTask::Control))",
        )],
        "a store built outside store.rs carries no task: take it from store::build_store"
    );
}
