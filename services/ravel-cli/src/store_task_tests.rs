//! The task every store call of a whole command counts under (ADR-5559
//! decision 1), driven through [`run_logged`], the dispatch `main` runs, so the
//! tenancy check that runs before a command is included.
//!
//! Every command opens one shared `InstrumentedStore` over a `MemoryStore`. The
//! seeded hour lies decades before any clock reading, and no count depends on
//! the reading.

use std::sync::Arc;

use clap::Parser;
use ravel_object_store::instrument::StoreOp;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{InstrumentedStore, StoreTask};

use super::fake_s3::seed;
use super::{Cli, run_logged};

const TENANT: &str = "acme";
const HOUR: u32 = 100;

/// `[put, get, head, list, list_delimited, delete]`, in [`StoreOp::ALL`] order.
type Ops = [u64; 6];

/// Run `command` over `memory` and return the calls of every task that has
/// one, in [`StoreTask::ALL`] order, and those of `unattributed`.
async fn run_over(memory: MemoryStore, command: &[&str]) -> (Vec<(&'static str, Ops)>, Ops) {
    let store = InstrumentedStore::new(memory);
    let metrics = store.metrics();
    let argv = ["ravel-cli", "--store", "memory", "--tenant-hash-unkeyed"];
    let mut cli = Cli::try_parse_from(argv.iter().chain(command)).expect("command parses");
    cli.store.set_test_store(Arc::new(store));
    run_logged(cli, &mut Vec::new())
        .await
        .expect("command runs");
    let ops = |task| {
        let snapshot = metrics.task_snapshot(task);
        StoreOp::ALL.map(|op| snapshot.op(op).calls)
    };
    let tagged = StoreTask::ALL
        .into_iter()
        .filter(|task| *task != StoreTask::Unattributed)
        .map(|task| (task.name(), ops(task)))
        .filter(|(_, ops)| ops.iter().any(|calls| *calls > 0))
        .collect();
    (tagged, ops(StoreTask::Unattributed))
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

async fn assert_calls(command: &[&str], expected: &[(&'static str, Ops)]) {
    let (tagged, unattributed) = run_over(seeded().await, command).await;
    assert_eq!(tagged, expected, "{command:?}");
    assert_eq!(unattributed, [0; 6], "{command:?}");
}

/// The fold's own catalog resolves count under `fold`, not `resolve`.
#[tokio::test]
async fn catalog_fold_counts_under_fold() {
    // One snapshot part, then HEAD.
    let put = 1 + 1;
    // Provisioning record, tenant config, HEAD, every commit record, and the
    // one data object the fold opens.
    let get = 3 + L0 + 1 + REREAD;
    // The sealed hour's commit records; the shard's hours.
    let (list, list_delimited) = (1, 1);
    assert_calls(
        &[
            "catalog", "fold", "--tenant", TENANT, "--shards", "1", "--signal", "logs",
        ],
        &[
            ("fold", [put, get, 0, list, list_delimited, 0]),
            ("control", [0, TENANCY_GET, 0, 0, 0, 0]),
        ],
    )
    .await;
}

/// The walk counts under `maintenance`, the bucket's compaction under
/// `compaction`.
#[tokio::test]
async fn maintain_compact_tenant_splits_maintenance_from_compaction() {
    // Claim, L1 part, compaction record, claim release.
    let put = 4;
    // Every commit record, the provisioning record, and per input a suffix
    // read and a header read.
    let get = L0 + 1 + 2 * L0 + REREAD;
    // The plan's listing and the one that re-verifies it.
    let list = 2;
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
            ("compaction", [put, get, 0, list, 0, 0]),
            // The provisioning record; the shard's hours.
            ("maintenance", [0, 1, 0, 0, 1, 0]),
            ("control", [0, TENANCY_GET, 0, 0, 0, 0]),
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

/// The structural guard is `store::TaskStores`: a command's store comes out of
/// it tagged, and nothing outside `store.rs` can read the untagged one. This
/// test guards what that type cannot: a backend constructed anywhere else.
///
/// It reads source text, so it does not see a store built by a helper of
/// another crate, one built through a renamed import or a macro, or whether a
/// command took the accessor that fits it.
#[test]
fn no_command_builds_a_store_outside_the_store_module() {
    const CONSTRUCTORS: [&str; 10] = [
        "S3Store::",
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
    let in_store_module = sources
        .iter()
        .find(|(name, _)| name == "store.rs")
        .map(|(_, text)| text.matches("Store::").count())
        .expect("store.rs is scanned");
    assert!(in_store_module > 0, "the scan finds no constructor at all");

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
