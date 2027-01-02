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
    /// How long after the call the request is handed over.
    waits: u64,
    /// Whether it is. Otherwise the create ends at that moment.
    sent: bool,
    /// How long the request is open. Past [`TIMEOUT`] it ends with a timeout
    /// there.
    takes: u64,
    status: u16,
    /// When the object is there, from the hand-over.
    lands: Option<u64>,
}

impl Plan {
    const fn after(self, waits: u64) -> Plan {
        Plan { waits, ..self }
    }
}

const fn answers(status: u16, takes: u64) -> Plan {
    Plan {
        waits: 0,
        sent: true,
        takes,
        status,
        lands: None,
    }
}

const fn stores(takes: u64) -> Plan {
    Plan {
        lands: Some(takes),
        ..answers(200, takes)
    }
}

/// The object is there at once, so a 412 for its name is right all the time
/// the create is open.
const fn stores_early(takes: u64) -> Plan {
    Plan {
        lands: Some(0),
        ..answers(200, takes)
    }
}

const HANGS: Plan = answers(200, u64::MAX);

/// Gets no token.
const NEVER_SENT: Plan = Plan {
    sent: false,
    ..answers(200, 0)
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    /// The call. The request follows at `HandOver`.
    Create,
    HandOver,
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

    /// Waits as `plan` says and hands the request over. `Err` is the end of a
    /// create that sent none.
    async fn hand_over(
        &self,
        name: &str,
        plan: Plan,
        told: Option<oneshot::Sender<u64>>,
    ) -> Result<u64, CreateAnswer> {
        let called = self.log(Op::Create, name);
        if plan.waits > 0 {
            self.clock.sleep_until(called + plan.waits).await;
        }
        if !plan.sent {
            return Err(CreateAnswer {
                sent_nanos: called,
                ended_nanos: self.clock.now_nanos(),
                result: CreateResult::Failed {
                    kind: FailureKind::NotSent,
                    detail: "no token".to_string(),
                },
            });
        }
        let sent = self.log(Op::HandOver, name);
        if let Some(told) = told {
            let _ = told.send(sent);
        }
        Ok(sent)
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
    async fn create(
        &self,
        name: &str,
        _data: Bytes,
        handed_over: Option<oneshot::Sender<u64>>,
    ) -> CreateAnswer {
        let plan = self.next_plan(name);
        match self.hand_over(name, plan, handed_over).await {
            Ok(sent) => self.answer(name, sent, sent, plan).await,
            Err(not_sent) => not_sent,
        }
    }

    async fn create_with_held_tail(
        &self,
        name: &str,
        _data: Bytes,
        release: oneshot::Receiver<()>,
        handed_over: Option<oneshot::Sender<u64>>,
    ) -> CreateAnswer {
        let plan = self.next_plan(name);
        let sent = match self.hand_over(name, plan, handed_over).await {
            Ok(sent) => sent,
            Err(not_sent) => return not_sent,
        };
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
        0 => stores_early(8 * S),
        _ if upload_of(name) % 100 < slow => answers(412, 1001 * MS),
        _ => answers(412, 1000 * MS),
    })
    .await;
    report
}

/// 100 pairs whose second requests all end at once, before the first. They
/// decide when 90 of them were answered, and a failure is no answer.
#[tokio::test(start_paused = true)]
async fn second_requests_that_fail_fast_do_not_decide() {
    for (answered, rows, code) in [
        (100, &["like-another-key"][..], EXIT_DECIDED),
        (90, &["like-another-key"], EXIT_DECIDED),
        (89, &[], EXIT_UNDECIDED),
        (0, &[], EXIT_UNDECIDED),
    ] {
        let (_, report) = run_plan(&[], 0, None, move |name, nth| match nth {
            _ if is_control(name) => stores(10 * MS),
            0 => stores_early(8 * S),
            _ if upload_of(name) % 100 < answered => answers(412, 20 * MS),
            _ => answers(503, 20 * MS),
        })
        .await;
        let counts = &report["first_100"];
        assert_eq!(counts["pairs"], 100);
        assert_eq!(counts["second_ended_before_first"], 100);
        assert_eq!(counts["second_answered_before_first"], answered);
        assert_eq!(counts["second_failed"], 100 - answered);
        assert_eq!(row_names(&report), rows, "{answered}");
        assert_eq!(report["exit_code"], code, "{answered}");
        assert_eq!(report["stopped"], "completed");
    }
}

/// For 3 s every upload waits 3 s for a token, all of them together. Those
/// that then take 10 ms make no pair, and the one that hangs makes its pair 1 s
/// after its own request was handed over. The uploads go on every 20 ms.
#[tokio::test(start_paused = true)]
async fn the_second_request_waits_from_the_hand_over() {
    let flags = ["--pairs", "1", "--max-puts", "2000"];
    let (double, report) = run_plan(&flags, 0, None, |name, nth| {
        let waits = match upload_of(name) {
            150..300 if nth == 0 && !is_control(name) => 3 * S,
            _ => 0,
        };
        match (upload_of(name), is_control(name), nth) {
            (200, false, 0) => HANGS.after(waits),
            _ => stores(10 * MS).after(waits),
        }
    })
    .await;
    let handed_over = 200 * 20 * MS + 3 * S;
    assert_eq!(
        double.times(Op::HandOver, ".00000200"),
        [handed_over, handed_over + S]
    );
    assert_eq!(
        double.times(Op::Create, ".00000200"),
        [200 * 20 * MS, handed_over + S]
    );
    let pairs = report["pairs"].as_array().expect("pairs");
    assert_eq!(pairs.len(), 1);
    assert_eq!(pairs[0]["name"], "probe/r/0/r.00000200");
    assert_eq!(pairs[0]["first"]["sent_ns"], handed_over);
    assert_eq!(pairs[0]["second"]["sent_ns"], handed_over + S);
    assert_eq!(double.times(Op::Create, ".control").len(), 1);
    assert_eq!(report["not_overlapping"], json!([]));
    assert_eq!(report["stopped"], "completed");
    for upload in 0..1000 {
        let suffix = format!(".{upload:08}");
        assert_eq!(double.times(Op::Create, &suffix)[0], upload * 20 * MS);
    }
}

/// A second request or a control that waits until the first create has ended
/// makes no pair: it is listed apart with its reads, in no count, and another
/// is made for it.
#[tokio::test(start_paused = true)]
async fn creates_that_do_not_overlap_are_no_pair_and_are_made_again() {
    // The first create ends 500 ms after the second and the control are called.
    let late = 600 * MS;
    let flags = ["--pairs", "2", "--max-puts", "200"];
    let (double, report) = run_plan(&flags, 0, None, move |name, nth| {
        match (upload_of(name), is_control(name), nth) {
            (0 | 1 | 100 | 101, false, 0) => stores(1500 * MS),
            (0, false, 1) => answers(412, 10 * MS).after(late),
            (0 | 1, true, _) => stores(10 * MS).after(late),
            (_, false, 1) => answers(503, 10 * MS),
            _ => stores(10 * MS),
        }
    })
    .await;
    let names = |list: &str| -> Vec<String> {
        let pairs = report[list].as_array().expect("a list");
        let name = |p: &Value| p["name"].as_str().expect("name").to_string();
        pairs.iter().map(name).collect()
    };
    assert_eq!(
        names("pairs"),
        ["probe/r/0/r.00000100", "probe/r/1/r.00000101"]
    );
    // Listed in the order of the second request's hand-over.
    assert_eq!(
        names("not_overlapping"),
        ["probe/r/1/r.00000001", "probe/r/0/r.00000000"]
    );
    let apart = &report["not_overlapping"][1];
    assert_eq!(
        (&apart["first"]["ended_ns"], &apart["second"]["sent_ns"]),
        (&json!(1500 * MS), &json!(S + late))
    );
    assert_eq!(apart["second"]["read"], "same");
    let only_the_control = &report["not_overlapping"][0];
    assert_eq!(only_the_control["second"]["sent_ns"], 20 * MS + S);
    assert_eq!(only_the_control["control"]["sent_ns"], 20 * MS + S + late);
    assert_eq!(report["first_100"]["pairs"], 2);
    assert_eq!(report["first_100"]["second_failed"], 2, "none of the 412");
    assert_eq!(report["stopped"], "completed");
    // All of their requests are in the totals: four first creates with two
    // more each, and the single uploads.
    let creates = double.times(Op::HandOver, "").len() as u64;
    assert_eq!(report["requests"]["creates"], creates);
    assert_eq!(report["uploads"]["sent"], creates - 8);
    assert_eq!(report["requests"]["reads"], 1);
}

/// The rows about one answer hold for creates that do not overlap too.
#[tokio::test(start_paused = true)]
async fn creates_that_do_not_overlap_still_break_the_contract() {
    for (second, lands, row, code) in [
        (200, 0, "created-twice", EXIT_CONTRACT_BROKEN),
        (
            412,
            u64::MAX / 2,
            "refused-without-object",
            EXIT_CONTRACT_BROKEN,
        ),
        (409, 0, "conflict-on-gcs", EXIT_UNDECIDED),
    ] {
        let flags = ["--pairs", "1", "--max-puts", "200"];
        let (_, report) = run_plan(&flags, 0, None, move |name, nth| match nth {
            _ if upload_of(name) > 0 => stores(10 * MS),
            _ if is_control(name) => stores(10 * MS).after(S),
            0 => Plan {
                lands: Some(lands),
                ..answers(200, 1500 * MS)
            },
            _ => answers(second, 10 * MS).after(S),
        })
        .await;
        assert_eq!(report["pairs"], json!([]), "{row}");
        assert_eq!(report["pairs_unfinished"], 0, "{row}");
        assert_eq!(row_names(&report), [row]);
        assert_eq!(report["exit_code"], code, "{row}");
        assert_eq!(report["answers_409"], u64::from(second == 409));
    }
}

/// A create that ends with no request makes no pair and no drop, and one with
/// no request for its second create or its control is no pair.
#[tokio::test(start_paused = true)]
async fn a_create_with_no_request_is_no_evidence() {
    let flags = ["--pairs", "1", "--max-puts", "400"];
    let (double, report) = run_plan(&flags, 0, None, |name, nth| {
        match (upload_of(name), is_control(name), nth) {
            (0, ..) => NEVER_SENT.after(6 * S),
            (1, false, 1) | (100, true, _) => NEVER_SENT,
            (1 | 100 | 200, false, 0) => stores(1500 * MS),
            (_, false, 1) => answers(503, 10 * MS),
            _ => stores(10 * MS),
        }
    })
    .await;
    assert_eq!(double.times(Op::Create, ".00000000").len(), 1);
    assert_eq!(double.times(Op::Create, ".00000000.control").len(), 0);
    assert_eq!(report["pairs"].as_array().expect("pairs").len(), 1);
    assert_eq!(report["pairs"][0]["name"], "probe/r/0/r.00000200");
    let apart = report["not_overlapping"].as_array().expect("a list");
    assert_eq!(apart.len(), 2);
    assert_eq!(apart[0]["second"]["failure"], "not_sent");
    assert_eq!(apart[1]["control"]["failure"], "not_sent");
    assert_eq!(report["uploads"]["failures"]["not_sent"], 1);
    // Called, and so in the totals: three creates that sent nothing.
    let called = double.times(Op::Create, "").len();
    assert_eq!(double.times(Op::HandOver, "").len(), called - 3);
    assert_eq!(report["requests"]["creates"], called);

    let flags = ["--arm", "late", "--late-count", "1", "--max-puts", "10"];
    let (_, report) = run_plan(&flags, 0, None, |_, _| NEVER_SENT.after(6 * S)).await;
    assert_eq!(report["late"], json!([]));
    assert_eq!(report["stopped"], "short");
}

/// The late arm drops a create 5 s after its request was handed over: a wait
/// of 6 s before it drops nothing.
#[tokio::test(start_paused = true)]
async fn the_late_arm_waits_from_the_hand_over() {
    let flags = ["--arm", "late", "--late-count", "1", "--max-puts", "20"];
    let (_, report) = run_plan(&flags, 0, None, |_, _| stores(10 * MS).after(6 * S)).await;
    assert_eq!(report["late"], json!([]));
    assert_eq!(report["uploads"]["ended"], 20);

    let (double, report) = run_plan(&flags, 0, None, |name, _| match upload_of(name) {
        7 => HANGS.after(6 * S),
        _ => stores(10 * MS).after(6 * S),
    })
    .await;
    let dropped = 7 * 20 * MS + 6 * S + 5 * S;
    assert_eq!(report["late"].as_array().expect("late").len(), 1);
    assert_eq!(report["late"][0]["name"], "probe/r/3/r.00000007");
    assert_eq!(report["late"][0]["dropped_ns"], dropped);
    assert_eq!(double.times(Op::Read, ".00000007")[0], dropped);
}

/// The forced arm's waits run from the hand-over too: the second request is
/// called 1 s after it, and a second that hangs has the first released at the
/// request timeout, both counted from there.
#[tokio::test(start_paused = true)]
async fn the_forced_arm_waits_from_the_hand_over() {
    let flags = ["--arm", "forced", "--pairs", "1"];
    let (double, report) = run_plan(&flags, 0, None, |name, nth| match nth {
        _ if is_control(name) => stores(10 * MS),
        0 => stores(10 * MS).after(3 * S),
        _ => HANGS,
    })
    .await;
    let name = ".00000000";
    assert_eq!(double.times(Op::HandOver, name), [3 * S, 4 * S]);
    assert_eq!(double.times(Op::Release, name), [23 * S]);
    assert_eq!(report["pairs"].as_array().expect("pairs").len(), 1);
}

/// Creates of the forced arm that do not overlap are made again while the PUTs
/// it announced last, and then it ends short.
#[tokio::test(start_paused = true)]
async fn the_forced_arm_does_not_go_on_for_ever() {
    // The second request and the control wait for longer than the first is open.
    let never = |name: &str, nth: usize| match nth {
        0 if !is_control(name) => stores(10 * MS),
        _ => answers(503, 10 * MS).after(30 * S),
    };
    for (flags, creates, apart) in [
        (&["--pairs", "2"][..], 6, 2),
        (&["--pairs", "2", "--max-puts", "5"], 4, 1),
        (&["--pairs", "2", "--max-puts", "3"], 3, 1),
    ] {
        let flags: Vec<&str> = ["--arm", "forced"].iter().chain(flags).copied().collect();
        let (double, report) = run_plan(&flags, 0, None, never).await;
        assert_eq!(double.times(Op::Create, "").len(), creates, "{flags:?}");
        assert_eq!(report["requests"]["creates"], creates);
        assert_eq!(report["pairs"], json!([]));
        let listed = report["not_overlapping"].as_array().expect("a list");
        assert_eq!(listed.len(), apart, "{flags:?}");
        assert_eq!(report["stopped"], "short");
        assert_eq!(report["exit_code"], EXIT_UNDECIDED);
    }

    // Three that end early leave the PUTs to make the fourth again.
    let flags = ["--arm", "forced", "--pairs", "4"];
    let (double, report) = run_plan(&flags, 0, None, move |name, nth| match upload_of(name) {
        0..3 => answers(503, 50 * MS),
        3 => never(name, nth),
        _ if nth == 0 => stores(10 * MS),
        _ => answers(503, 10 * MS),
    })
    .await;
    assert_eq!(double.times(Op::Create, "").len(), 3 + 3 + 3);
    assert_eq!(report["pairs"][0]["name"], "probe/r/0/r.00000004");
    assert_eq!(report["not_overlapping"][0]["name"], "probe/r/3/r.00000003");
    assert_eq!(report["stopped"], "short", "one pair of four");
}

/// With no excess, the run goes on to 300 pairs for 6 to 9 slow second requests
/// in the first 100, and for no other count.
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

/// A store that answers the second create of a name only after the first, and
/// within 1 s: no second request is slow. Its excess sends the run on, and
/// decides over 300 pairs.
#[tokio::test(start_paused = true)]
async fn a_second_create_that_waits_for_the_first_is_found_over_300_pairs() {
    let waits = |name: &str, nth: usize| match nth {
        _ if is_control(name) => stores(10 * MS),
        0 => stores(1500 * MS),
        _ => answers(412, 510 * MS),
    };
    let (_, report) = run_plan(&[], 0, None, waits).await;
    assert_eq!(report["pairs"].as_array().expect("pairs").len(), 300);
    for (window, pairs) in [("first_100", 100), ("first_300", 300)] {
        let counts = &report[window];
        assert_eq!(counts["pairs"], pairs);
        assert_eq!(counts["second_over_1s"], 0);
        assert_eq!(counts["second_ended_before_first"], 0);
        assert_eq!(counts["excess_ended_within_300ms_of_first"], pairs);
    }
    assert_eq!(row_names(&report), ["held-by-the-first"]);
    assert_eq!(report["exit_code"], EXIT_DECIDED);
    assert_eq!(report["stopped"], "completed");

    // The PUTs run out on the way to 300 pairs: 200 pairs need 600.
    let flags = ["--max-puts", "600"];
    let (double, report) = run_plan(&flags, 0, None, waits).await;
    assert!(double.times(Op::Create, "").len() <= 600);
    let made = report["pairs"].as_array().expect("pairs").len();
    assert!((100..300).contains(&made), "{made}");
    assert_eq!(report["first_300"], Value::Null);
    assert_eq!(row_names(&report), ["not-decided"]);
    assert_eq!(report["stopped"], "short");
    assert_eq!(report["exit_code"], EXIT_UNDECIDED);
}

/// A store that treats both names alike, with first creates that end 100 ms
/// after the two requests are sent: every second request ends within 0.3 s of
/// the first, and so does every control.
#[tokio::test(start_paused = true)]
async fn first_creates_that_end_soon_do_not_look_like_a_held_name() {
    let (_, report) = run_plan(&[], 0, None, |name, nth| match nth {
        _ if is_control(name) => stores(50 * MS),
        0 => stores_early(1100 * MS),
        _ => answers(412, 50 * MS),
    })
    .await;
    assert_eq!(report["pairs"].as_array().expect("pairs").len(), 100);
    let counts = &report["first_100"];
    assert_eq!(counts["second_ended_within_300ms_of_first"], 100);
    assert_eq!(counts["control_ended_within_300ms_of_first"], 100);
    assert_eq!(counts["excess_ended_within_300ms_of_first"], 0);
    assert_eq!(report["first_300"], Value::Null);
    assert_eq!(row_names(&report), ["like-another-key"]);
    assert_eq!(report["exit_code"], EXIT_DECIDED);
    assert_eq!(report["stopped"], "completed");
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
