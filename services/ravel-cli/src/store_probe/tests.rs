//! The arms on a double of the store, under tokio's paused clock: every time
//! below is exact and none is waited for.

use std::collections::HashMap;
use std::sync::Mutex;

use clap::Parser;
use ravel_object_store::PutOptions;
use ravel_object_store::create_probe::FailureKind;
use ravel_object_store::memory::MemoryStore;
use serde_json::{Value, json};

use super::*;

const MS: u64 = 1_000_000;
const S: u64 = 1_000 * MS;
const TIMEOUT: Duration = Duration::from_secs(20);

/// What the store does with one create.
#[derive(Debug, Clone, Copy)]
struct Plan {
    /// How long it is open. Past [`TIMEOUT`] it ends with a timeout there.
    takes: u64,
    status: u16,
    /// When the object is there, from the send.
    lands: Option<u64>,
}

const fn answers(status: u16, takes: u64) -> Plan {
    Plan {
        takes,
        status,
        lands: None,
    }
}

const fn stores(takes: u64) -> Plan {
    Plan {
        takes,
        status: 200,
        lands: Some(takes),
    }
}

const HANGS: Plan = answers(200, u64::MAX);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Create,
    Release,
    Read,
    Delete,
}

type PlanOf = dyn Fn(&str, usize) -> Plan + Send + Sync;

/// The double. `plan` gives the answer to the `n`th create of a name.
struct Double {
    clock: Arc<TokioClock>,
    plan: Box<PlanOf>,
    read_takes: u64,
    log: Mutex<Vec<(u64, Op, String)>>,
    creates: Mutex<HashMap<String, usize>>,
    /// Since when each name holds its object.
    lands: Mutex<HashMap<String, u64>>,
}

impl Double {
    fn log(&self, op: Op, name: &str) -> u64 {
        let now = self.clock.now_nanos();
        let mut log = self.log.lock().expect("log");
        log.push((now, op, name.to_string()));
        now
    }

    /// When each `op` on a name that ends with `suffix` was asked for.
    fn times(&self, op: Op, suffix: &str) -> Vec<u64> {
        let log = self.log.lock().expect("log");
        log.iter()
            .filter(|(_, o, name)| *o == op && name.ends_with(suffix))
            .map(|(at, ..)| *at)
            .collect()
    }

    fn next_plan(&self, name: &str) -> Plan {
        let mut creates = self.creates.lock().expect("creates");
        let nth = creates.entry(name.to_string()).or_default();
        *nth += 1;
        (self.plan)(name, *nth - 1)
    }

    async fn answer(&self, name: &str, sent: u64, from: u64, plan: Plan) -> CreateAnswer {
        if let Some(lands) = plan.lands {
            let mut map = self.lands.lock().expect("lands");
            map.entry(name.to_string()).or_insert(from + lands);
        }
        let ends = from.saturating_add(plan.takes).min(sent + nanos(TIMEOUT));
        self.clock.sleep_until(ends).await;
        let result = if plan.takes >= nanos(TIMEOUT) {
            CreateResult::Failed {
                kind: FailureKind::Timeout,
                detail: "timed out".to_string(),
            }
        } else {
            CreateResult::Status(plan.status)
        };
        CreateAnswer {
            sent_nanos: sent,
            ended_nanos: self.clock.now_nanos(),
            result,
        }
    }
}

#[async_trait]
impl ProbeClient for Arc<Double> {
    async fn create(&self, name: &str, _data: Bytes) -> CreateAnswer {
        let sent = self.log(Op::Create, name);
        let plan = self.next_plan(name);
        self.answer(name, sent, sent, plan).await
    }

    async fn create_with_held_tail(
        &self,
        name: &str,
        _data: Bytes,
        release: oneshot::Receiver<()>,
    ) -> CreateAnswer {
        let sent = self.log(Op::Create, name);
        let plan = self.next_plan(name);
        if plan.status == 503 {
            // Refused before the body is in.
            return self.answer(name, sent, sent, plan).await;
        }
        release.await.expect("released, not dropped");
        let released = self.log(Op::Release, name);
        self.answer(name, sent, released, plan).await
    }

    async fn read(&self, name: &str, _expected: &Bytes) -> ReadAnswer {
        let asked = self.log(Op::Read, name);
        let lands = self.lands.lock().expect("lands").get(name).copied();
        self.clock.sleep_until(asked + self.read_takes).await;
        match lands {
            Some(lands) if lands <= asked => ReadAnswer::Same,
            _ => ReadAnswer::Absent,
        }
    }

    async fn delete(&self, name: &str) -> Result<(), StoreError> {
        self.log(Op::Delete, name);
        Ok(())
    }
}

#[derive(Debug, Parser)]
struct Cli {
    #[command(flatten)]
    args: ProbeCreateArgs,
}

fn parse(flags: &[&str]) -> Result<ProbeCreateArgs, clap::Error> {
    let argv = ["probe"].iter().chain(flags);
    Cli::try_parse_from(argv).map(|cli| cli.args)
}

fn settings(flags: &[&str]) -> anyhow::Result<Settings> {
    let args = parse(flags).expect("the flags parse");
    Settings::new(&args, "r", TIMEOUT, true)
}

/// Runs `flags` against `plan` and returns the double and the JSON report.
async fn run_plan(
    flags: &[&str],
    read_takes: u64,
    stop_at: Option<u64>,
    plan: impl Fn(&str, usize) -> Plan + Send + Sync + 'static,
) -> (Arc<Double>, Value) {
    let clock = Arc::new(TokioClock::new());
    let double = Arc::new(Double {
        clock: Arc::clone(&clock),
        plan: Box::new(plan),
        read_takes,
        log: Mutex::default(),
        creates: Mutex::default(),
        lands: Mutex::default(),
    });
    let flags: Vec<&str> = ["--object-bytes", "70000"]
        .iter()
        .chain(flags)
        .copied()
        .collect();
    let settings = settings(&flags).expect("the settings are good");
    let stop_clock = Arc::clone(&clock);
    let stop = async move {
        match stop_at {
            Some(at) => stop_clock.sleep_until(at).await,
            None => std::future::pending().await,
        }
    };
    let record = probe(Arc::clone(&double), clock, settings.clone(), stop)
        .await
        .expect("no task fails");
    let report = Report::new("gs://b", &settings, record);
    assert!(!report.text().is_empty());
    let json = serde_json::to_value(&report).expect("the report is JSON");
    (double, json)
}

/// The number of the upload `name` belongs to.
fn upload_of(name: &str) -> u64 {
    let digits = name.split('.').nth(1).expect("a number");
    digits.parse().expect("a number")
}

fn is_control(name: &str) -> bool {
    name.ends_with(".control")
}

fn row_names(report: &Value) -> Vec<&str> {
    let rows = report["rows"].as_array().expect("rows");
    rows.iter()
        .map(|r| r["row"].as_str().expect("row"))
        .collect()
}

/// The second request goes to the name of the first, and the control to a
/// fresh one, both 1 s after the first to the nanosecond and while it is open.
#[tokio::test(start_paused = true)]
async fn the_second_request_and_the_control_are_sent_at_one_instant() {
    let (double, report) = run_plan(&["--pairs", "1"], 0, None, |name, nth| match nth {
        0 if upload_of(name) == 3 && !is_control(name) => stores(3 * S),
        1 => answers(412, 2500 * MS),
        _ => stores(10 * MS),
    })
    .await;
    let first = 3 * 20 * MS;
    let name = "probe/r/3/r.00000003";
    assert_eq!(double.times(Op::Create, name), [first, first + S]);
    let control = format!("{name}.control");
    assert_eq!(double.times(Op::Create, &control), [first + S]);
    assert_eq!(
        report["pairs"],
        json!([{
            "name": name,
            "control_name": control,
            "first": {"sent_ns": first, "ended_ns": first + 3 * S, "status": 200,
                      "failure": null, "read": null},
            "second": {"sent_ns": first + S, "ended_ns": first + 3500 * MS, "status": 412,
                       "failure": null, "read": "same"},
            "control": {"sent_ns": first + S, "ended_ns": first + S + 10 * MS, "status": 200,
                        "failure": null, "read": null},
        }])
    );
    assert_eq!(report["first_100"]["pairs"], 1);
    assert_eq!(report["first_100"]["second_over_1s"], 1);
    assert_eq!(report["first_100"]["control_over_1s"], 0);
    assert_eq!(report["decided"], false);
    assert_eq!(report["exit_code"], EXIT_UNDECIDED, "one pair is too few");
}

/// 50 uploads hang for 20 s, and the sends stay 20 ms apart.
#[tokio::test(start_paused = true)]
async fn hanging_uploads_do_not_lower_the_rate() {
    let flags = ["--pairs", "1", "--max-puts", "500"];
    let (double, report) = run_plan(&flags, 0, None, |name, _| match upload_of(name) {
        0..50 => HANGS,
        _ => stores(10 * MS),
    })
    .await;
    for upload in 0..498 {
        let suffix = format!(".{upload:08}");
        assert_eq!(double.times(Op::Create, &suffix)[0], upload * 20 * MS);
    }
    // 498 first creates, a second request and a control.
    assert_eq!(double.times(Op::Create, "").len(), 500);
    assert_eq!(report["requests"]["creates"], 500);
    assert_eq!(report["uploads"]["sent"], 498);
    assert_eq!(report["uploads"]["failures"], json!({"timeout": 50}));
    assert_eq!(report["uploads"]["p50_ns"], 10 * MS);
    assert_eq!(report["uploads"]["p99_ns"], 20 * S);
}

/// The dropped create's name is read at 0, 10, ... 4200 s after the drop,
/// while every read takes 15 s and the uploads go on, and a landing at 61 s is
/// reported between the reads on each side of it.
#[tokio::test(start_paused = true)]
async fn the_late_arm_reads_for_70_minutes_and_reports_a_landing() {
    let flags = ["--arm", "late", "--late-count", "2"];
    let (double, report) = run_plan(&flags, 15 * S, None, |name, _| match upload_of(name) {
        0 => Plan {
            lands: Some(66 * S),
            ..HANGS
        },
        300 => HANGS,
        _ => stores(10 * MS),
    })
    .await;
    for (upload, dropped) in [(0, 5 * S), (300, 300 * 20 * MS + 5 * S)] {
        let reads: Vec<u64> = (0..=420).map(|n| dropped + n * 10 * S).collect();
        let suffix = format!(".{upload:08}");
        assert_eq!(double.times(Op::Read, &suffix), reads, "{upload}");
    }
    assert_eq!(
        report["late"],
        json!([
            {"name": "probe/r/0/r.00000000", "dropped_ns": 5 * S, "followed_to_the_end": true,
             "reads": 421, "reads_failed": 0, "last_absent_ns": 60 * S, "first_seen_ns": 70 * S,
             "landed_after_60s": true, "landed_after_65min": false},
            {"name": "probe/r/0/r.00000300", "dropped_ns": 11 * S, "followed_to_the_end": true,
             "reads": 421, "reads_failed": 0, "last_absent_ns": 4200 * S, "first_seen_ns": null,
             "landed_after_60s": false, "landed_after_65min": false},
        ])
    );
    assert_eq!(row_names(&report), ["late-landing"]);
    assert_eq!(report["exit_code"], EXIT_DECIDED);
    // The uploads end with the drop of the last create that is followed.
    let last = double.times(Op::Create, "").pop().expect("uploads");
    assert!(last <= 11 * S, "{last}");
    assert_eq!(double.times(Op::Create, "").len(), 11 * 50 + 1);
    assert!(double.times(Op::Delete, ".00000000").is_empty());
}

/// Dropped creates that were not followed to the end do not decide.
#[tokio::test(start_paused = true)]
async fn an_interrupted_late_arm_does_not_decide() {
    let flags = ["--arm", "late", "--late-count", "1"];
    let (_, report) = run_plan(&flags, 0, Some(100 * S), |_, _| HANGS).await;
    assert_eq!(report["stopped"], "interrupted");
    assert_eq!(report["late"][0]["followed_to_the_end"], false);
    assert_eq!(report["late"][0]["landed_after_60s"], Value::Null);
    assert_eq!(report["exit_code"], EXIT_UNDECIDED);
}

/// The held create is released when the second request ends, or at the request
/// timeout when that hangs, and the next pair starts after that.
#[tokio::test(start_paused = true)]
async fn the_forced_arm_releases_the_first_create() {
    let flags = ["--arm", "forced", "--pairs", "2"];
    let (double, report) = run_plan(&flags, 0, None, |name, nth| {
        match (upload_of(name), is_control(name), nth) {
            (0, false, 0) => answers(412, 50 * MS),
            (1, false, 1) => HANGS,
            _ => stores(200 * MS),
        }
    })
    .await;
    let (one, two) = (".00000000", ".00000001");
    assert_eq!(double.times(Op::Create, one), [0, S]);
    assert_eq!(double.times(Op::Release, one), [1200 * MS]);
    let start = 1250 * MS;
    assert_eq!(double.times(Op::Create, two), [start, start + S]);
    assert_eq!(double.times(Op::Release, two), [start + 20 * S]);
    assert_eq!(report["pairs"][0]["first"]["read"], "same");
    assert_eq!(report["pairs"].as_array().expect("pairs").len(), 2);
    assert_eq!(report["stopped"], "completed");
    assert_eq!(report["rows"], json!([]), "its times select no row");
    assert_eq!(report["exit_code"], EXIT_UNDECIDED);
}

/// A first create that ends before the second is due makes no pair.
#[tokio::test(start_paused = true)]
async fn a_forced_create_that_ends_early_makes_no_pair() {
    let flags = ["--arm", "forced", "--pairs", "2"];
    let (double, report) = run_plan(&flags, 0, None, |name, _| match upload_of(name) {
        0 => answers(503, 50 * MS),
        _ => answers(412, 50 * MS),
    })
    .await;
    assert_eq!(double.times(Op::Create, ".00000000"), [0]);
    assert_eq!(report["uploads"]["failures"]["http 503"], 1);
    assert_ne!(report["stopped"], "completed");
    assert_ne!(report["exit_code"], EXIT_DECIDED);
}

/// A stored single upload is deleted. The names of a pair, of a dropped and of
/// a refused create are not, nor is any with `--keep-objects`.
#[tokio::test(start_paused = true)]
async fn only_stored_single_uploads_are_deleted() {
    let plan = |name: &str, nth: usize| match (upload_of(name), nth) {
        (1, 0) if !is_control(name) => stores(3 * S),
        (1, 1) => answers(412, 2500 * MS),
        (2, _) => answers(409, 10 * MS),
        (3, _) => answers(503, 10 * MS),
        _ => stores(10 * MS),
    };
    let flags = ["--pairs", "1", "--max-puts", "100"];
    let (double, report) = run_plan(&flags, 0, None, plan).await;
    let deleted = double.times(Op::Delete, "").len();
    assert_eq!(double.times(Op::Delete, ".00000000").len(), 1);
    assert_eq!(double.times(Op::Delete, ".00000004").len(), 1);
    for kept in [".00000001", ".00000001.control", ".00000002", ".00000003"] {
        assert!(double.times(Op::Delete, kept).is_empty(), "{kept}");
    }
    assert_eq!(report["requests"]["deletes"], deleted);
    assert_eq!(report["pairs"][0]["name"], "probe/r/1/r.00000001");

    let keep: Vec<&str> = flags.iter().copied().chain(["--keep-objects"]).collect();
    let (double, _) = run_plan(&keep, 0, None, plan).await;
    assert!(double.times(Op::Delete, "").is_empty());

    let flags = ["--arm", "late", "--late-count", "1", "--max-puts", "1"];
    let (double, _) = run_plan(&flags, 0, None, |_, _| Plan {
        lands: Some(6 * S),
        ..HANGS
    })
    .await;
    assert!(double.times(Op::Delete, "").is_empty());
}

/// Every 409 and 412 is followed by one read of its name, whose answer is kept,
/// and a 409 outside any pair selects the GCS row.
#[tokio::test(start_paused = true)]
async fn every_refused_create_is_read() {
    let flags = ["--pairs", "1", "--max-puts", "5"];
    let (double, report) = run_plan(&flags, 0, None, |_, _| answers(409, 10 * MS)).await;
    for upload in 0..5 {
        let suffix = format!(".{upload:08}");
        assert_eq!(
            double.times(Op::Read, &suffix),
            [upload * 20 * MS + 10 * MS]
        );
    }
    let refused = report["refused_uploads"].as_array().expect("refused");
    assert_eq!(refused.len(), 5);
    for upload in refused {
        assert_eq!(
            (&upload["status"], &upload["read"]),
            (&json!(409), &json!("absent"))
        );
    }
    assert_eq!(report["answers_409"], 5);
    assert_eq!(report["first_100"]["answers_409"], 0);
    assert_eq!(row_names(&report), ["conflict-on-gcs"]);
    assert_eq!(report["exit_code"], EXIT_UNDECIDED, "no pair was made");
    assert_eq!(report["stopped"], "short");
}

/// A 412 for a name that holds nothing, and two 2xx for one name, each end the
/// run where they are seen.
#[tokio::test(start_paused = true)]
async fn a_broken_contract_ends_the_run_at_once() {
    let (double, report) = run_plan(&[], 0, None, |name, _| match upload_of(name) {
        2 => answers(412, 5 * MS),
        _ => stores(10 * MS),
    })
    .await;
    assert_eq!(report["exit_code"], EXIT_CONTRACT_BROKEN);
    assert_eq!(report["stopped"], "contract_broken");
    assert_eq!(row_names(&report), ["refused-without-object"]);
    assert_eq!(
        report["contract_breaks"],
        json!([{"row": "refused-without-object", "name": "probe/r/2/r.00000002"}])
    );
    assert_eq!(double.times(Op::Create, "").len(), 3);

    // The control is still open when the second 2xx comes.
    let (double, report) = run_plan(&[], 0, None, |name, nth| match upload_of(name) {
        0 if is_control(name) => HANGS,
        0 if nth == 1 => stores(100 * MS),
        0 => stores(1200 * MS),
        _ => stores(10 * MS),
    })
    .await;
    assert_eq!(report["exit_code"], EXIT_CONTRACT_BROKEN);
    assert_eq!(row_names(&report), ["created-twice"]);
    assert_eq!(report["pairs_unfinished"], 1);
    let last = double.times(Op::Create, "").pop().expect("uploads");
    assert!(last <= 1200 * MS, "{last}");
}

/// The PUTs stop at `--max-puts` to the last one: a pair that does not fit is
/// not begun.
#[tokio::test(start_paused = true)]
async fn max_puts_is_not_passed() {
    for most in ["60", "61", "62", "63"] {
        let flags = ["--max-puts", most];
        let (double, report) = run_plan(&flags, 0, None, |_, nth| match nth {
            0 => stores(3 * S),
            _ => answers(412, 2500 * MS),
        })
        .await;
        let creates = double.times(Op::Create, "").len();
        assert!(
            creates <= most.parse().expect("a number"),
            "{creates} of {most}"
        );
        assert_eq!(report["requests"]["creates"], creates);
        assert_eq!(report["stopped"], "short");
        assert_eq!(report["exit_code"], EXIT_UNDECIDED);
    }
}

/// Every upload makes a pair, and `slow` of each 100 second requests are over
/// 1 s.
async fn run_with_slow_seconds(flags: &[&str], slow: u64) -> Value {
    let (_, report) = run_plan(flags, 0, None, move |name, nth| match nth {
        _ if is_control(name) => stores(10 * MS),
        0 => stores(8 * S),
        _ if upload_of(name) % 100 < slow => answers(503, 1001 * MS),
        _ => answers(503, 1000 * MS),
    })
    .await;
    report
}

/// The run goes on to 300 pairs for 6 to 9 slow second requests in the first
/// 100, and for no other count.
#[tokio::test(start_paused = true)]
async fn the_run_goes_on_only_when_the_table_says_so() {
    for (slow, pairs, rows, code) in [
        (5, 100, vec!["like-another-key"], EXIT_DECIDED),
        (6, 300, vec![], EXIT_UNDECIDED),
        (9, 300, vec![], EXIT_UNDECIDED),
        (10, 100, vec!["held-by-the-first"], EXIT_DECIDED),
    ] {
        let report = run_with_slow_seconds(&[], slow).await;
        let made = report["pairs"].as_array().expect("pairs").len();
        assert_eq!(made, pairs, "{slow}");
        assert_eq!(report["first_300"].is_null(), pairs == 100, "{slow}");
        assert_eq!(report["first_100"]["second_over_1s"], slow);
        assert_eq!(row_names(&report), rows, "{slow}");
        assert_eq!(report["exit_code"], code, "{slow}");
        assert_eq!(report["stopped"], "completed");
    }
    let report = run_with_slow_seconds(&["--max-pairs", "100"], 6).await;
    assert_eq!(row_names(&report), ["not-decided"]);
    assert_eq!(report["exit_code"], EXIT_UNDECIDED);
}

/// A run over fewer than 100 pairs does not decide, whatever they say.
#[tokio::test(start_paused = true)]
async fn under_100_pairs_do_not_decide() {
    let report = run_with_slow_seconds(&["--pairs", "99"], 0).await;
    assert_eq!(report["first_100"]["pairs"], 99);
    assert_eq!(report["first_100"]["second_ended_before_first"], 99);
    assert_eq!(report["stopped"], "completed");
    assert_eq!(report["exit_code"], EXIT_UNDECIDED);
}

/// Ctrl-C gives the report of what there is, as undecided: two pairs, and a
/// third whose second request is open.
#[tokio::test(start_paused = true)]
async fn an_interrupted_run_reports_and_does_not_decide() {
    let stop = Some(1060 * MS);
    let (_, report) = run_plan(&["--pairs", "3"], 0, stop, |name, nth| match nth {
        _ if is_control(name) => stores(10 * MS),
        0 => stores(1020 * MS),
        _ => answers(412, 30 * MS),
    })
    .await;
    assert_eq!(report["stopped"], "interrupted");
    assert_eq!(report["exit_code"], EXIT_UNDECIDED);
    assert_eq!(report["pairs"].as_array().expect("pairs").len(), 2);
    assert_eq!(report["pairs_unfinished"], 1);
}

#[test]
fn the_bytes_of_a_name_are_its_own_and_fill_the_object() {
    let settings = settings(&[]).expect("the defaults are good");
    let (one, two) = (settings.name(0), settings.name(1));
    assert_eq!(
        (one.as_str(), two.as_str()),
        ("probe/r/0/r.00000000", "probe/r/1/r.00000001")
    );
    let data = settings.bytes_of(&one);
    assert_eq!(data.len(), 780_000);
    assert_eq!(data, settings.bytes_of(&one));
    assert_ne!(data, settings.bytes_of(&two));
    let packed = zstd::bulk::compress(&data, 19).expect("zstd");
    assert!(packed.len() >= data.len(), "{}", packed.len());
}

/// The defaults of the help, and what a default natural run announces.
#[test]
fn a_default_run_announces_what_it_may_send() {
    let settings = settings(&[]).expect("the defaults are good");
    assert_eq!(
        (settings.pairs, settings.max_pairs, settings.late_count),
        (100, 300, 5)
    );
    assert_eq!(
        (settings.overlap_after_ns, settings.late_after_ns),
        (S, 5 * S)
    );
    assert_eq!(
        settings.announcement("gs://b"),
        "bucket: gs://b\nprefix: probe/r/\narm: natural\nrate: 50 uploads a second\n\
         most it may send: 1000000 PUTs with 780000000000 bytes, 1000000 GETs that return \
         780000000000 bytes, 1000000 deletes\n"
    );
    let forced = self::settings(&["--arm", "forced", "--keep-objects"]).expect("good");
    assert_eq!(
        forced.announcement("gs://b"),
        "bucket: gs://b\nprefix: probe/r/\narm: forced\nrate: one pair after another\n\
         most it may send: 60 PUTs with 46800000 bytes, 60 GETs that return 46800000 bytes, \
         0 deletes\n"
    );
    let late = self::settings(&["--arm", "late", "--max-puts", "10"]).expect("good");
    let announced = late.announcement("gs://b");
    assert!(
        announced.contains(" 2115 GETs "),
        "5 x 421 and 10: {announced}"
    );
}

#[test]
fn flags_that_cannot_work_are_refused() {
    assert!(parse(&["--rate", "24"]).is_err());
    assert_eq!(parse(&["--rate", "25"]).expect("25 is allowed").rate, 25);
    for (flags, want) in [
        (&["--prefix", "t"][..], "is under t/"),
        (&["--prefix", "t/x"], "is under t/"),
        (&["--prefix", "sys/probe/"], "is under sys/"),
        (&["--prefix", "a//b"], "a request would rewrite"),
        (&["--prefix", "/"], "a request would rewrite"),
        (&["--pairs", "301"], "--max-pairs 300 is under --pairs 301"),
        (
            &["--overlap-after", "20s"],
            "--overlap-after 20s is not under",
        ),
        (
            &["--arm", "late", "--late-after", "20s"],
            "--late-after 20s is not under",
        ),
        (
            &["--arm", "forced", "--object-bytes", "65536"],
            "holds back the last 65536",
        ),
    ] {
        let err = settings(flags).expect_err("refused").to_string();
        assert!(err.contains(want), "{flags:?}: {err}");
    }
    let own = settings(&["--prefix", "tests"]).expect("not under t/");
    assert_eq!(own.name(5), "tests/1/r.00000005");
}

#[tokio::test]
async fn a_bucket_with_ravel_keys_is_refused() {
    let store = MemoryStore::new();
    let put = |key: &'static str| {
        store.put(
            key,
            Bytes::from_static(b"x"),
            PutOptions::create_if_absent(),
        )
    };
    refuse_ravel_bucket(&store).await.expect("empty");
    put("tests/x").await.expect("put");
    put("probe/old").await.expect("put");
    refuse_ravel_bucket(&store)
        .await
        .expect("nothing of Ravel's");
    put("sys/gc").await.expect("put");
    let err = refuse_ravel_bucket(&store).await.expect_err("sys/");
    assert!(err.to_string().contains("the bucket holds sys/gc"), "{err}");
    store.delete("sys/gc").await.expect("delete");
    put("t/a/m/l0/x").await.expect("put");
    let err = refuse_ravel_bucket(&store).await.expect_err("t/");
    assert!(
        err.to_string().contains("the bucket holds t/a/m/l0/x"),
        "{err}"
    );
}
