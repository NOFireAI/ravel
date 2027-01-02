//! `ravel-cli store probe-create`, run as the binary against the fake GCS and
//! S3 endpoints: its exit code, its JSON and the requests it sends.
#![allow(clippy::expect_used)]

#[allow(clippy::expect_used, dead_code)]
#[path = "../src/fake_s3.rs"]
mod fake_s3;

use std::future::Future;
use std::process::{Child, Command, Output};
use std::time::Duration;

use ravel_object_store::gcs::fake::{FakeGcs, RecordedRequest};
use serde_json::Value;
use tempfile::NamedTempFile;

const BUCKET: &str = "b";

/// How long a test waits for something that has to happen. Under the 20 s at
/// which the command's client gives a request up, so a create that waits for
/// another one's end does not pass for one that overlaps it.
const PATIENCE: Duration = Duration::from_secs(15);

async fn soon<T>(what: &str, wait: impl Future<Output = T>) -> T {
    match tokio::time::timeout(PATIENCE, wait).await {
        Ok(done) => done,
        Err(_) => panic!("{what} did not happen"),
    }
}

fn ravel_cli(store: &[&str], tail: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ravel-cli"));
    for (name, _) in std::env::vars_os() {
        let text = name.to_string_lossy();
        if ["RAVEL_S3_", "RAVEL_GCS_", "RAVEL_AZURE_"]
            .iter()
            .any(|p| text.starts_with(p))
        {
            command.env_remove(&name);
        }
    }
    command
        .env("RAVEL_GCS_TEST_SKIP_SIGNATURE", "1")
        .args(store)
        .args(["store", "probe-create"])
        .args(tail);
    command
}

/// The running command, killed if the test ends before it does: a run that
/// finds nothing goes on for hours.
struct Running {
    child: Child,
    stdout: NamedTempFile,
    stderr: NamedTempFile,
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Running {
    fn start(mut command: Command) -> Running {
        let stdout = NamedTempFile::new().expect("stdout file");
        let stderr = NamedTempFile::new().expect("stderr file");
        let child = command
            .stdout(stdout.reopen().expect("stdout handle"))
            .stderr(stderr.reopen().expect("stderr handle"))
            .spawn()
            .expect("ravel-cli starts");
        Running {
            child,
            stdout,
            stderr,
        }
    }

    async fn output(mut self) -> Output {
        let ended = async {
            loop {
                if let Some(status) = self.child.try_wait().expect("wait") {
                    return status;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let status = soon("the end of the command", ended).await;
        Output {
            status,
            stdout: std::fs::read(self.stdout.path()).expect("stdout"),
            stderr: std::fs::read(self.stderr.path()).expect("stderr"),
        }
    }
}

async fn run(command: Command) -> Output {
    Running::start(command).output().await
}

fn report(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "no JSON report ({e}); stderr:\n{}",
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn gcs_flags(fake: &FakeGcs) -> [&str; 6] {
    [
        "--store",
        "gcs",
        "--gcs-bucket",
        BUCKET,
        "--gcs-endpoint",
        fake.endpoint(),
    ]
}

/// The methods of the requests for `key`, in arrival order.
fn methods(requests: &[RecordedRequest], key: &str) -> Vec<String> {
    requests
        .iter()
        .filter(|r| r.is_object(BUCKET, key))
        .map(|r| r.method.clone())
        .collect()
}

/// The object keys PUT so far.
fn put_keys(fake: &FakeGcs) -> Vec<String> {
    let requests = fake.requests();
    let puts = requests.iter().filter(|r| r.method == "PUT");
    puts.map(|r| {
        let path = r.path.replace("%2F", "/").replace("%2E", ".");
        let key = path.strip_prefix("/b/").expect("an object path");
        key.to_string()
    })
    .collect()
}

/// P2. The first create is held at the store. The second create of its name
/// and the control arrive while it is, and only then is it released. The
/// second is answered after the first is stored, its 412 is followed by a read
/// of the name, and the report has the pair.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn probe_reports_overlapping_creates() {
    let fake = FakeGcs::start(BUCKET).await.expect("fake GCS starts");
    // The control's name contains the first one's, so its hold comes first.
    let control = fake.hold_until_released("PUT", ".00000000.control");
    let first = fake.hold_until_released("PUT", ".00000000");
    let second = fake.hold_until_released("PUT", ".00000000");
    let command = ravel_cli(
        &gcs_flags(&fake),
        &[
            "--pairs",
            "1",
            "--rate",
            "25",
            "--object-bytes",
            "1000",
            "--overlap-after",
            "300ms",
            "--json",
        ],
    );
    let running = Running::start(command);

    soon("the first create", first.arrived()).await;
    soon("the second create of the name", second.arrived()).await;
    soon("the control", control.arrived()).await;
    let keys: Vec<String> = put_keys(&fake)
        .into_iter()
        .filter(|key| key.contains(".00000000"))
        .collect();
    let key = keys[0].clone();
    let control_key = format!("{key}.control");
    assert_eq!(keys.iter().filter(|k| **k == key).count(), 2, "{keys:?}");
    assert_eq!(keys.iter().filter(|k| **k == control_key).count(), 1);
    assert_eq!(keys.len(), 3, "{keys:?}");
    for name in [&key, &control_key] {
        assert_eq!(fake.data_of(name), None, "all three are open");
    }

    first.release();
    let stored = async {
        while fake.data_of(&key).is_none() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    soon("the store of the first create", stored).await;
    assert_eq!(methods(&fake.requests(), &key), ["PUT", "PUT"]);
    second.release();
    control.release();

    let output = running.output().await;
    let report = report(&output);
    assert_eq!(output.status.code(), Some(1), "{report}");
    assert_eq!(report["exit_code"], 1);
    assert_eq!(report["version"], 1);
    assert_eq!(report["arm"], "natural");
    assert_eq!(report["first_100"]["pairs"], 1);
    let pairs = report["pairs"].as_array().expect("pairs");
    assert_eq!(pairs.len(), 1);
    let pair = &pairs[0];
    assert_eq!(pair["name"], key.as_str());
    assert_eq!(pair["control_name"], control_key.as_str());
    assert_eq!(pair["first"]["status"], 200);
    assert_eq!(pair["second"]["status"], 412);
    assert_eq!(pair["second"]["read"], "same");
    assert_eq!(pair["control"]["status"], 200);
    // One read after the 412, and no delete of a name of the pair.
    assert_eq!(methods(&fake.requests(), &key), ["PUT", "PUT", "GET"]);
    assert_eq!(methods(&fake.requests(), &control_key), ["PUT"]);
    assert!(fake.data_of(&key).is_some() && fake.data_of(&control_key).is_some());

    // What the run may send is said before it starts, apart from the report.
    let notes = stderr(&output);
    for line in [
        format!("bucket: gs://b@{}", fake.endpoint()),
        "arm: natural".to_string(),
        "rate: 25 uploads a second".to_string(),
        "most it may send: 1000000 PUTs with 1000000000 bytes, ".to_string(),
    ] {
        assert!(notes.contains(&line), "no {line:?} in:\n{notes}");
    }
}

/// A store that answers 412 for a name that holds nothing ends the run with 3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_412_without_an_object_exits_3() {
    let fake = FakeGcs::start(BUCKET).await.expect("fake GCS starts");
    fake.refuse_next_creates(".00000001", 1);
    let tail = ["--object-bytes", "1000", "--prefix", "mine", "--json"];
    let output = run(ravel_cli(&gcs_flags(&fake), &tail)).await;
    let report = report(&output);
    assert_eq!(output.status.code(), Some(3), "{report}");
    let name = report["contract_breaks"][0]["name"].as_str().expect("name");
    assert!(name.starts_with("mine/1/") && name.ends_with(".00000001"));
    assert_eq!(methods(&fake.requests(), name), ["PUT", "GET"]);
}

/// The forced arm through the S3 client: the second create is stored, the held
/// one is then refused with the object there, and each name is created with no
/// HEAD.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_forced_arm_runs_on_s3() {
    let (endpoint, fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let store = s3_flags(&endpoint);
    let tail = [
        "--arm",
        "forced",
        "--pairs",
        "1",
        "--overlap-after",
        "100ms",
        "--object-bytes",
        "200000",
        "--json",
    ];
    let output = run(ravel_cli(&store, &tail)).await;
    let report = report(&output);
    assert_eq!(output.status.code(), Some(1), "{report}");
    let pair = &report["pairs"][0];
    assert_eq!(pair["second"]["status"], 200, "{report}");
    assert_eq!(pair["first"]["status"], 412, "{report}");
    assert_eq!(pair["first"]["read"], "same");
    assert_eq!(pair["control"]["status"], 200);
    assert_eq!(fake.puts().len(), 3);
    assert_eq!(fake.gets(), [pair["name"].as_str().expect("name")]);
    assert!(fake.heads().is_empty(), "{:?}", fake.heads());
    assert!(fake.deletes().is_empty());
}

fn s3_flags(endpoint: &str) -> [&str; 10] {
    [
        "--store",
        "s3",
        "--s3-bucket",
        BUCKET,
        "--s3-endpoint",
        endpoint,
        "--s3-access-key",
        "test",
        "--s3-secret-key",
        "test",
    ]
}

/// The run ends at `--max-puts`, and the single uploads are gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stored_single_uploads_are_deleted_from_s3() {
    let (endpoint, fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let tail = ["--max-puts", "3", "--object-bytes", "1000", "--json"];
    let output = run(ravel_cli(&s3_flags(&endpoint), &tail)).await;
    let report = report(&output);
    assert_eq!(output.status.code(), Some(1), "{report}");
    assert_eq!(report["stopped"], "short");
    assert_eq!(report["uploads"]["sent"], 3);
    assert_eq!((fake.puts().len(), fake.deletes().len()), (3, 3));
    assert_eq!(fake.object_count(), 0);
}

/// A bucket with Ravel's keys, a prefix under them and a backend with no probe
/// client are refused, with the exit code of any other error and no PUT.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_that_could_harm_a_bucket_is_refused() {
    for key in ["t/a/m/l0/x", "sys/gc"] {
        let fake = FakeGcs::start(BUCKET).await.expect("fake GCS starts");
        fake.insert_object(key, &b"x"[..]);
        let output = run(ravel_cli(&gcs_flags(&fake), &[])).await;
        assert_eq!(output.status.code(), Some(1));
        let err = stderr(&output);
        assert!(err.contains(&format!("the bucket holds {key}")), "{err}");
        assert!(output.stdout.is_empty());
        assert!(put_keys(&fake).is_empty());
    }
    let fake = FakeGcs::start(BUCKET).await.expect("fake GCS starts");
    let output = run(ravel_cli(&gcs_flags(&fake), &["--prefix", "t/x/"])).await;
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("is under t/"));
    assert!(fake.requests().is_empty());

    let azure = [
        "--store",
        "azure",
        "--azure-account",
        "a",
        "--azure-container",
        "c",
    ];
    for (store, want) in [
        (&azure[..], "refused under --store azure"),
        (&["--store", "memory"], "measures a real bucket"),
    ] {
        let output = run(ravel_cli(store, &[])).await;
        assert_eq!(output.status.code(), Some(1));
        assert!(stderr(&output).contains(want), "{}", stderr(&output));
    }
}
