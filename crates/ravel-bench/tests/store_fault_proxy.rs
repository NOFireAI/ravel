//! The store fault proxy (issue #5567, task 9a) in front of the in-process GCS
//! fake: what its rules hold, what its report counts, and what the binary
//! refuses.
//!
//! No assertion is an upper bound on a wall-clock time. [`eventually`] gives
//! up after a minute, so that a hang fails instead of blocking the suite.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use bytes::Bytes;
use proptest::prelude::*;
use ravel_bench::store_fault_proxy::{
    Member, ProxyConfig, ProxyHandle, RuleSet, Share, Tracker, held_positions, highest_held,
    is_held, lowest_held, start, whole_object_put_key,
};
use ravel_ingest::Clock;
use ravel_object_store::gcs::GcsStore;
use ravel_object_store::gcs::fake::FakeGcs;
use ravel_object_store::{
    GetRange, ObjectStoreBackend, PutMode, PutOptions, PutOutcome, StoreError, Version,
};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};

const BUCKET: &str = "drill";
const MINUTE_MS: u64 = 60_000;

/// The proxy's wall clock: time zero is an exact figure.
struct FixedClock;

const NOW_UNIX_MS: u64 = 1_798_000_000_123;

impl Clock for FixedClock {
    fn now_ns(&self) -> i64 {
        i64::try_from(NOW_UNIX_MS).unwrap() * 1_000_000 + 456_789
    }
}

#[derive(Clone, Default)]
struct SharedLog(Arc<Mutex<Vec<u8>>>);

impl Write for SharedLog {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl SharedLog {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).expect("utf-8 log")
    }

    fn lines(&self) -> Vec<Value> {
        self.text()
            .lines()
            .map(|line| serde_json::from_str(line).expect("a JSON line"))
            .collect()
    }
}

struct Harness {
    fake: FakeGcs,
    proxy: ProxyHandle,
    log: SharedLog,
    client: reqwest::Client,
}

/// How one PUT ended for the client.
struct Sent {
    /// `None` for a connection error.
    status: Option<StatusCode>,
    elapsed: Duration,
}

fn client() -> reqwest::Client {
    // No idle connection is reused, so every error is this request's own.
    reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
        .expect("client")
}

async fn start_proxy(upstream: &str, rules: &Value, seed: Option<u64>) -> (ProxyHandle, SharedLog) {
    let log = SharedLog::default();
    let writer = Box::new(log.clone());
    (start_with_log(upstream, rules, seed, writer).await, log)
}

async fn start_with_log(
    upstream: &str,
    rules: &Value,
    seed: Option<u64>,
    log: Box<dyn Write + Send>,
) -> ProxyHandle {
    let config = ProxyConfig {
        upstream: upstream.to_string(),
        rules: RuleSet::from_json(&rules.to_string(), seed).expect("rules"),
        log,
        clock: Arc::new(FixedClock),
    };
    let store = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let admin = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    start(config, store, admin).expect("start")
}

impl Harness {
    async fn unarmed(rules: Value, seed: Option<u64>) -> Harness {
        let fake = FakeGcs::start(BUCKET).await.expect("fake");
        let (proxy, log) = start_proxy(fake.endpoint(), &rules, seed).await;
        Harness {
            fake,
            proxy,
            log,
            client: client(),
        }
    }

    async fn armed(rules: Value, seed: Option<u64>) -> Harness {
        let harness = Harness::unarmed(rules, seed).await;
        assert_eq!(harness.arm().await, StatusCode::OK);
        harness
    }

    fn url(&self, key: &str) -> String {
        format!("http://{}/{BUCKET}/{key}", self.proxy.store_addr())
    }

    fn admin(&self, path: &str) -> String {
        format!("http://{}{path}", self.proxy.admin_addr())
    }

    async fn arm(&self) -> StatusCode {
        let answer = self.client.post(self.admin("/arm")).send().await;
        answer.expect("arm").status()
    }

    async fn report_text(&self) -> String {
        let answer = self.client.get(self.admin("/report")).send().await;
        let answer = answer.expect("report");
        assert_eq!(answer.status(), StatusCode::OK);
        answer.text().await.expect("report body")
    }

    async fn report(&self) -> Value {
        serde_json::from_str(&self.report_text().await).expect("report JSON")
    }

    async fn put(&self, key: &str) -> Sent {
        let started = Instant::now();
        let sent = self.client.put(self.url(key)).body(body_of(key)).send();
        let status = match sent.await {
            Ok(answer) => Some(answer.status()),
            Err(e) => {
                assert_eq!(e.status(), None);
                None
            }
        };
        Sent {
            status,
            elapsed: started.elapsed(),
        }
    }

    /// Stop the proxy; its log, which is complete then.
    fn stop(self) -> SharedLog {
        let (_, log_error) = self.proxy.stop();
        assert!(log_error.is_none(), "{log_error:?}");
        self.log
    }

    /// The PUTs of `key` the fake received.
    fn upstream_puts(&self, key: &str) -> usize {
        let requests = self.fake.requests();
        let is_put = |r: &&_| is_put_of(r, key);
        requests.iter().filter(is_put).count()
    }

    fn assert_stored(&self, key: &str) {
        assert_eq!(self.fake.data_of(key), Some(body_of(key)), "{key}");
    }
}

fn is_put_of(request: &ravel_object_store::gcs::fake::RecordedRequest, key: &str) -> bool {
    request.method == "PUT" && request.is_object(BUCKET, key)
}

fn body_of(key: &str) -> Bytes {
    Bytes::from(format!("the bytes of {key}"))
}

/// A rule in force for the first minute after arming.
fn rule(key_prefix: &str, ordinal: &str, hold_ms: u64, then: Value) -> Value {
    json!({
        "key_prefix": key_prefix,
        "window": {"start_ms": 0, "end_ms": MINUTE_MS},
        "ordinal": ordinal,
        "action": {"hold": {"hold_ms": hold_ms}, "then": then},
    })
}

fn with_share(mut rule: Value, held: u32, block: u32) -> Value {
    rule["share"] = json!({"held": held, "block": block});
    rule
}

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// `(class_size, held_count, held_lowest, held_highest,
/// answered_2xx_before_end)` of a class.
fn counts(report: &Value, rule: usize) -> [u64; 5] {
    let class = &report["classes"][rule];
    assert_eq!(class["rule"], rule);
    [
        "class_size",
        "held_count",
        "held_lowest",
        "held_highest",
        "answered_2xx_before_end",
    ]
    .map(|figure| class[figure].as_u64().expect(figure))
}

/// `(upstream_errors, upstream_bodies_cut)` of a report.
fn upstream_failures(report: &Value) -> [u64; 2] {
    ["upstream_errors", "upstream_bodies_cut"].map(|figure| report[figure].as_u64().expect(figure))
}

async fn eventually<F: Future<Output = bool>>(what: &str, mut check: impl FnMut() -> F) {
    for _ in 0..6_000 {
        if check().await {
            return;
        }
        tokio::time::sleep(ms(10)).await;
    }
    panic!("never happened: {what}");
}

#[tokio::test(flavor = "multi_thread")]
async fn proxy_holds_by_key_window_and_ordinal() {
    first_is_failed_and_second_passes().await;
    a_share_of_4_in_20_is_exact_and_follows_the_seed().await;
    a_class_of_93_holds_what_the_schedule_says().await;
    the_fast_failure_reaches_no_upstream().await;
    close_gives_no_answer().await;
    the_window_is_judged_on_arrival().await;
    the_log_and_the_report_agree_with_the_client().await;
    a_real_adapter_resends_a_failed_put().await;
}

async fn first_is_failed_and_second_passes() {
    let rules = json!([rule("t/a/", "first", 300, json!({"status": 503}))]);
    let h = Harness::armed(rules, None).await;
    for key in ["t/a/1", "t/a/2"] {
        let first = h.put(key).await;
        assert_eq!(first.status, Some(StatusCode::SERVICE_UNAVAILABLE), "{key}");
        assert!(first.elapsed >= ms(300), "{:?}", first.elapsed);
        assert_eq!(h.upstream_puts(key), 0, "a failed PUT went upstream");

        let second = h.put(key).await;
        assert_eq!(second.status, Some(StatusCode::OK), "second PUT of {key}");
        assert_eq!(h.upstream_puts(key), 1);
        h.assert_stored(key);
    }
    assert_eq!(h.put("t/b/1").await.status, Some(StatusCode::OK));
    h.assert_stored("t/b/1");

    let report = h.report().await;
    assert_eq!(counts(&report, 0), [2, 2, 2, 2, 0]);
    assert_eq!(report["puts_in_no_class"], 3);
    assert_eq!(h.stop().lines().len(), 2);
}

const HELD_AT_SEED_5567: [u64; 12] = [1, 7, 11, 12, 20, 24, 31, 33, 40, 50, 51, 57];

/// Send one PUT to each of 60 new keys; the numbers of the held ones, from the
/// log.
async fn held_of_60(seed: u64) -> Vec<u64> {
    let forward = rule("", "first", 30, json!("forward"));
    let h = Harness::armed(json!([with_share(forward, 4, 20)]), Some(seed)).await;
    let mut elapsed = Vec::new();
    for i in 0..60 {
        let key = format!("t/share/{i}");
        let sent = h.put(&key).await;
        assert_eq!(sent.status, Some(StatusCode::OK));
        h.assert_stored(&key);
        elapsed.push(sent.elapsed);
    }
    assert_eq!(counts(&h.report().await, 0), [60, 12, 12, 12, 60]);
    let lines = h.stop().lines();
    lines
        .iter()
        .map(|line| {
            let n = line["n"].as_u64().unwrap();
            assert_eq!(line["key"], format!("t/share/{n}"));
            assert_eq!(line["outcome"], 200);
            assert!(elapsed[n as usize] >= ms(30));
            n
        })
        .collect()
}

async fn a_share_of_4_in_20_is_exact_and_follows_the_seed() {
    let (one, again, other) = tokio::join!(held_of_60(5567), held_of_60(5567), held_of_60(5568));
    for held in [&one, &other] {
        for block in 0..3 {
            let in_block = held.iter().filter(|n| *n / 20 == block).count();
            assert_eq!(in_block, 4, "block {block} of {held:?}");
        }
    }
    assert_eq!(one, again, "the same seed held other positions");
    // Also in another process and on another host.
    assert_eq!(one, HELD_AT_SEED_5567, "the schedule of seed 5567");
    assert_ne!(one, other, "two seeds held the same positions");
}

async fn a_class_of_93_holds_what_the_schedule_says() {
    const SEED: u64 = 93;
    let share = Share { held: 3, block: 13 };
    let fail = rule("", "retry", 1, json!({"status": 503}));
    let h = Harness::armed(json!([with_share(fail, 3, 13)]), Some(SEED)).await;
    let mut failed = Vec::new();
    // 31 keys, each sent four times: 31 first requests and 93 later ones.
    for i in 0..124u64 {
        let sent = h.put(&format!("t/r/{}", i % 31)).await;
        match sent.status {
            Some(StatusCode::OK) => {}
            Some(StatusCode::SERVICE_UNAVAILABLE) if i >= 31 => failed.push(i - 31),
            other => panic!("request {i}: {other:?}"),
        }
    }
    let scheduled: Vec<u64> = (0..93).filter(|n| is_held(SEED, 0, share, *n)).collect();
    let held = scheduled.len() as u64;

    let report = h.report().await;
    let [size, held_count, lowest, highest, answered] = counts(&report, 0);
    assert_eq!(size, 93, "class size");
    assert!((21..=23).contains(&held_count), "held count {held_count}");
    assert_eq!((lowest, highest), (21, 23));
    assert_eq!(held_count, held);
    assert_eq!(answered, 93 - held);
    assert_eq!(report["puts_in_no_class"], 31);
    assert_eq!(failed, scheduled);
    assert_eq!(h.stop().lines().len() as u64, held);
}

async fn the_fast_failure_reaches_no_upstream() {
    let rules = json!([rule("", "any", 20, json!({"status": 503}))]);
    let h = Harness::armed(rules, None).await;
    for i in 0..10 {
        // Five keys, each sent twice.
        let sent = h.put(&format!("t/f/{}", i % 5)).await;
        assert_eq!(sent.status, Some(StatusCode::SERVICE_UNAVAILABLE));
        assert!(sent.elapsed >= ms(20), "{:?}", sent.elapsed);
    }
    assert_eq!(h.fake.requests().len(), 0);
    assert_eq!(counts(&h.report().await, 0), [10, 10, 10, 10, 0]);
}

async fn close_gives_no_answer() {
    let rules = json!([rule("t/c/", "any", 200, json!("close"))]);
    let h = Harness::armed(rules, None).await;
    let sent = h.put("t/c/1").await;
    assert_eq!(sent.status, None, "the client got an answer");
    assert!(sent.elapsed >= ms(200), "{:?}", sent.elapsed);
    assert_eq!(h.upstream_puts("t/c/1"), 0);

    // On the wire: not one byte came back.
    let mut stream = TcpStream::connect(h.proxy.store_addr()).await.unwrap();
    stream.write_all(&raw_put("t/c/2")).await.unwrap();
    let mut received = Vec::new();
    let _ = stream.read_to_end(&mut received).await;
    assert_eq!(received, b"");

    assert_eq!(h.fake.requests().len(), 0);
    assert_eq!(counts(&h.report().await, 0), [2, 2, 2, 2, 0]);
    let lines = h.stop().lines();
    assert_eq!(lines.len(), 2);
    for line in lines {
        assert_eq!(line["outcome"], "closed");
    }
}

fn raw_put(key: &str) -> Vec<u8> {
    let body = body_of(key);
    let mut request = format!(
        "PUT /{BUCKET}/{key} HTTP/1.1\r\nhost: x\r\ncontent-length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(&body);
    request
}

async fn the_window_is_judged_on_arrival() {
    const END_MS: u64 = 3_000;
    let rules = json!([{
        "key_prefix": "",
        "window": {"start_ms": 0, "end_ms": END_MS},
        "ordinal": "any",
        "action": {"hold": "to_window_end", "then": "forward"},
    }]);
    let h = Harness::unarmed(rules, None).await;
    assert_eq!(h.put("t/w/before").await.status, Some(StatusCode::OK));
    h.assert_stored("t/w/before");
    let report = h.report().await;
    assert_eq!(counts(&report, 0), [0, 0, 0, 0, 0]);
    assert_eq!(report["puts_in_no_class"], 1);
    assert_eq!(report["time_zero_unix_ms"], Value::Null);
    assert_eq!(report["classes"][0]["first_arrival_ms"], Value::Null);
    assert_eq!(report["classes"][0]["last_arrival_ms"], Value::Null);

    let before_arming = Instant::now();
    assert_eq!(h.arm().await, StatusCode::OK);
    let sent = h.put("t/w/inside").await;
    assert_eq!(sent.status, Some(StatusCode::OK));
    // hygiene-allow: wall-clock -- the hold over a real socket is the subject,
    // and a lower bound cannot fail on a slow host.
    assert!(before_arming.elapsed() >= ms(END_MS));
    h.assert_stored("t/w/inside");

    // The answer above came at the window's end or later.
    assert_eq!(h.put("t/w/after").await.status, Some(StatusCode::OK));
    h.assert_stored("t/w/after");
    let report = h.report().await;
    // Forwarded with a 200, but not before the window's end.
    assert_eq!(counts(&report, 0), [1, 1, 1, 1, 0]);
    assert_eq!(report["puts_in_no_class"], 2);
    let lines = h.stop().lines();
    assert_eq!(lines.len(), 1);
    let field = |name: &str| lines[0][name].as_u64().expect(name);
    assert_eq!(lines[0]["key"], "t/w/inside");
    assert!(field("arrival_ms") < END_MS);
    // Both are rounded down to a millisecond.
    assert!(field("arrival_ms") + field("held_ms") + 1 >= END_MS);
}

async fn the_log_and_the_report_agree_with_the_client() {
    let rules = json!([
        rule("t/fail/", "first", 20, json!({"status": 503})),
        rule("t/pass/", "any", 10, json!("forward")),
        with_share(rule("t/some/", "any", 5, json!({"status": 429})), 1, 4),
        rule("t/none/", "any", 5, json!("close")),
    ]);
    let h = Harness::armed(rules.clone(), Some(7)).await;
    let mut held_seen = 0;
    for key in ["t/fail/1", "t/fail/2", "t/fail/3"] {
        let sent = h.put(key).await;
        held_seen += u64::from(sent.status == Some(StatusCode::SERVICE_UNAVAILABLE));
    }
    let passed = h.put("t/pass/1").await;
    assert_eq!(passed.status, Some(StatusCode::OK));
    held_seen += u64::from(passed.elapsed >= ms(10));
    for i in 0..8 {
        let sent = h.put(&format!("t/some/{i}")).await;
        held_seen += u64::from(sent.status == Some(StatusCode::TOO_MANY_REQUESTS));
    }
    // A GET, for the count of other requests.
    let got = h.client.get(h.url("t/pass/1")).send().await.expect("get");
    assert_eq!(got.bytes().await.expect("body"), body_of("t/pass/1"));
    assert_eq!(h.put("elsewhere").await.status, Some(StatusCode::OK));

    let text = h.report_text().await;
    let report: Value = serde_json::from_str(&text).expect("json");
    assert_eq!(counts(&report, 0), [3, 3, 3, 3, 0], "the fast failure");
    assert_eq!(counts(&report, 1), [1, 1, 1, 1, 1], "one forwarded in time");
    assert_eq!(counts(&report, 2), [8, 2, 2, 2, 6]);
    assert_eq!(counts(&report, 3), [0, 0, 0, 0, 0]);
    assert_eq!(report["seed"], 7);
    assert_eq!(report["time_zero_unix_ms"], NOW_UNIX_MS);
    assert_eq!(report["rules"], rules);
    assert_eq!(report["puts_in_no_class"], 1);
    assert_eq!(report["other_requests"], 1);

    let lines = h.stop().lines();
    let held_reported: u64 = (0..4).map(|rule| counts(&report, rule)[1]).sum();
    assert_eq!(lines.len() as u64, held_reported);
    assert_eq!(held_seen, held_reported);
    for (i, class) in report["classes"].as_array().unwrap().iter().enumerate() {
        let arrivals: Vec<u64> = lines
            .iter()
            .filter(|line| line["rule"] == i)
            .map(|line| line["arrival_ms"].as_u64().unwrap())
            .collect();
        if i < 2 {
            // Every request of these two classes has a line.
            assert_eq!(class["first_arrival_ms"], arrivals[0]);
            assert_eq!(class["last_arrival_ms"], arrivals[arrivals.len() - 1]);
        }
    }

    // Parsed JSON hides a repeated key, so count them in the text.
    for (figure, times) in [
        ("seed", 1),
        ("time_zero_unix_ms", 1),
        ("rules", 1),
        ("classes", 1),
        ("puts_in_no_class", 1),
        ("other_requests", 1),
        ("upstream_errors", 1),
        ("upstream_bodies_cut", 1),
        ("rule", 4),
        ("class_size", 4),
        ("held_count", 4),
        ("held_lowest", 4),
        ("held_highest", 4),
        ("first_arrival_ms", 4),
        ("last_arrival_ms", 4),
        ("answered_2xx_before_end", 4),
    ] {
        let found = text.matches(&format!("\"{figure}\":")).count();
        assert_eq!(found, times, "{figure}");
    }
    assert_eq!(report.as_object().unwrap().len(), 8);
    let last = r#""other_requests":1,"upstream_errors":0,"upstream_bodies_cut":0}"#;
    assert!(text.ends_with(last), "{text}");
    assert_eq!(report["classes"][0].as_object().unwrap().len(), 8);

    let line = lines[0].as_object().unwrap();
    assert_eq!(line.len(), 8);
    assert!(line["arrival_ms"].is_u64());
    assert!(line["held_ms"].as_u64().unwrap() >= 20);
    assert_eq!(line["rule"], 0);
    assert_eq!(line["key"], "t/fail/1");
    assert_eq!((&line["ordinal"], &line["n"]), (&json!(1), &json!(0)));
    assert_eq!(line["action"], rules[0]["action"]);
    assert_eq!(line["outcome"], 503);
}

async fn a_real_adapter_resends_a_failed_put() {
    let rules = json!([
        rule("t/held/", "first", 50, json!({"status": 503})),
        rule("t/held/", "retry", 0, json!("forward")),
    ]);
    let h = Harness::armed(rules, None).await;
    let store = adapter(&h);
    for key in ["t/free/1", "t/held/1"] {
        store
            .put(key, body_of(key), PutOptions::default())
            .await
            .expect("put");
        h.assert_stored(key);
        let read = store.get(key, GetRange::Full).await.expect("get");
        assert_eq!(read.data, body_of(key));
    }
    assert_eq!(h.upstream_puts("t/held/1"), 1);
    let report = h.report().await;
    assert_eq!(counts(&report, 0), [1, 1, 1, 1, 0], "the first send");
    assert_eq!(counts(&report, 1), [1, 1, 1, 1, 1], "the resend");
    assert_eq!(report["puts_in_no_class"], 1);
    assert_eq!(report["other_requests"], 2);
}

/// A GcsStore whose endpoint is the proxy.
fn adapter(h: &Harness) -> GcsStore {
    let mut config = h.fake.config();
    config.base_url = Some(format!("http://{}", h.proxy.store_addr()));
    GcsStore::new(config).expect("adapter")
}

/// A rule on every PUT, and only the adapter's whole-object PUT meets it.
#[tokio::test(flavor = "multi_thread")]
async fn of_the_adapters_requests_only_an_object_put_can_be_held() {
    let rules = json!([rule("", "any", 0, json!("forward"))]);
    let h = Harness::armed(rules, None).await;
    let store = adapter(&h);
    let key = "t/x/1";
    let mut others = 0;
    let mut check = async |what: &str, more: u64, held: u64| {
        others += more;
        let report = h.report().await;
        assert_eq!(report["other_requests"], others, "{what}");
        assert_eq!(counts(&report, 0)[1], held, "{what}");
        assert_eq!(report["puts_in_no_class"], 0, "{what}");
    };

    let options = PutOptions::default();
    store.put(key, body_of(key), options).await.expect("put");
    check("PUT", 0, 1).await;
    store.get(key, GetRange::Full).await.expect("get");
    check("GET", 1, 1).await;
    // An XML HEAD and a JSON objects.get.
    assert_eq!(
        store.head(key).await.expect("head").size,
        body_of(key).len() as u64
    );
    check("HEAD", 2, 1).await;
    assert_eq!(store.list("t/", None).await.expect("list").objects.len(), 1);
    check("list", 1, 1).await;
    store.delete(key).await.expect("delete");
    check("DELETE", 1, 1).await;

    let mut upload = store.put_multipart("t/x/parts").await.expect("create");
    let part = Bytes::from_static(b"one part");
    upload.put_part(part.clone(), None).await.expect("part");
    upload.complete().await.expect("complete");
    drop(upload);
    assert_eq!(h.fake.data_of("t/x/parts"), Some(part));
    check("multipart upload", 3, 1).await;
    let mut upload = store.put_multipart("t/x/gone").await.expect("create");
    upload.abort().await.expect("abort");
    drop(upload);
    assert_eq!(h.fake.open_uploads(), 0);
    check("aborted upload", 2, 1).await;
}

/// An armed proxy whose one rule acts on no key under `t/`.
async fn acting_on_nothing() -> Harness {
    let rules = json!([rule("elsewhere/", "any", 0, json!({"status": 503}))]);
    Harness::armed(rules, None).await
}

impl Harness {
    /// The values of header `name` on the requests of `method` for `key` that
    /// the fake received, in order.
    fn upstream_header(&self, method: &str, key: &str, name: &str) -> Vec<Option<String>> {
        let requests = self.fake.requests();
        requests
            .iter()
            .filter(|r| r.method == method && r.is_object(BUCKET, key))
            .map(|r| r.header(name).map(str::to_string))
            .collect()
    }

    /// No rule acted, and every request got an answer from the upstream.
    async fn assert_only_passed_on(&self) {
        let report = self.report().await;
        assert_eq!(counts(&report, 0), [0, 0, 0, 0, 0]);
        assert_eq!(upstream_failures(&report), [0, 0]);
    }
}

const GENERATION_MATCH: &str = "x-goog-if-generation-match";

#[tokio::test(flavor = "multi_thread")]
async fn a_second_create_if_absent_through_the_proxy_already_exists() {
    let h = acting_on_nothing().await;
    let store = adapter(&h);
    let create = |body: &'static [u8]| {
        store.put(
            "t/new",
            Bytes::from_static(body),
            PutOptions::create_if_absent(),
        )
    };
    create(b"first").await.expect("the first create");
    let second = create(b"second").await;
    assert!(
        matches!(second, Err(StoreError::AlreadyExists)),
        "{second:?}"
    );
    assert_eq!(h.fake.data_of("t/new"), Some(Bytes::from_static(b"first")));
    let sent = h.upstream_header("PUT", "t/new", GENERATION_MATCH);
    assert_eq!(sent, [Some("0".to_string()), Some("0".to_string())]);
    h.assert_only_passed_on().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_compare_and_swap_through_the_proxy_needs_the_current_version() {
    let h = acting_on_nothing().await;
    let store = adapter(&h);
    let put = async |body: &'static [u8], mode: PutMode| -> Result<PutOutcome, StoreError> {
        let options = PutOptions {
            mode,
            checksum: None,
        };
        store.put("t/cas", Bytes::from_static(body), options).await
    };
    let first = put(b"one", PutMode::Overwrite).await.expect("put").version;
    let swapped = put(b"two", PutMode::CasVersion(first.clone())).await;
    let current = swapped.expect("a swap with the current version").version;
    assert_ne!(current, first);
    let stale = put(b"three", PutMode::CasVersion(first.clone())).await;
    assert!(
        matches!(stale, Err(StoreError::PreconditionFailed)),
        "{stale:?}"
    );
    assert_eq!(h.fake.data_of("t/cas"), Some(Bytes::from_static(b"two")));
    let Version(generation) = first;
    assert_eq!(
        h.upstream_header("PUT", "t/cas", GENERATION_MATCH),
        [None, Some(generation.clone()), Some(generation)]
    );
    h.assert_only_passed_on().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ranged_get_through_the_proxy_returns_its_range() {
    let h = acting_on_nothing().await;
    let store = adapter(&h);
    h.fake.insert_object("t/range", &b"0123456789"[..]);
    let read = store.get("t/range", GetRange::Range(3, 7)).await;
    let read = read.expect("get");
    assert_eq!(read.data, Bytes::from_static(b"3456"));
    assert_eq!(read.total_size, 10);
    let sent = h.upstream_header("GET", "t/range", "range");
    assert_eq!(sent, [Some("bytes=3-6".to_string())]);
    h.assert_only_passed_on().await;
}

#[test]
fn a_whole_object_put_is_told_by_method_path_and_query() {
    let key = |method: &str, uri: &str| {
        whole_object_put_key(&method.parse().unwrap(), &uri.parse().unwrap())
            .map(|key| String::from_utf8(key).unwrap())
    };
    let some = |key: &str| Some(key.to_string());
    assert_eq!(key("PUT", "/b/t/1"), some("t/1"));
    assert_eq!(key("PUT", "/b/t%2F1%20%zz%2"), some("t/1 %zz%2"));
    assert_eq!(key("PUT", "/b/k?x-id=PutObject"), some("k"));
    for other in [
        "/b/k?partNumber=1&uploadId=x",
        "/b/k?uploadId",
        "/b/k?upload%49d=x",
        "/b",
        "/b/",
        "/",
        "/storage/v1/b/b/o/k",
        "/upload/storage/v1/b/b/o",
    ] {
        assert_eq!(key("PUT", other), None, "{other}");
    }
    for method in ["GET", "HEAD", "DELETE", "POST"] {
        assert_eq!(key(method, "/b/k"), None, "{method}");
    }
}

/// Classes, ordinals and arrival figures at exact arrival times.
#[test]
fn the_first_rule_met_takes_a_put_in_its_window() {
    let rules = json!([
        {"key_prefix": "a", "window": {"start_ms": 100, "end_ms": 200}, "ordinal": "first",
         "action": {"hold": {"hold_ms": 1}, "then": "forward"}},
        {"key_prefix": "a", "window": {"start_ms": 100, "end_ms": 300}, "ordinal": "retry",
         "action": {"hold": {"hold_ms": 1}, "then": "forward"}},
        {"key_prefix": "", "ordinal": "any",
         "action": {"hold": {"hold_ms": 1}, "then": "close"}},
    ]);
    let rules = RuleSet::from_json(&rules.to_string(), None).expect("rules");
    let mut tracker = Tracker::new(rules);
    let mut arrive = |key: &str, at: Option<u64>| {
        tracker
            .arrive(Some(key.as_bytes()), at)
            .map(|m: Member| (m.rule, m.n, m.ordinal))
    };
    assert_eq!(arrive("a0", None), None, "not armed");
    assert_eq!(arrive("a1", Some(99)), Some((2, 0, 1)), "before start_ms");
    assert_eq!(arrive("a2", Some(100)), Some((0, 0, 1)), "at start_ms");
    assert_eq!(arrive("a0", Some(150)), Some((1, 0, 2)), "sent unarmed");
    assert_eq!(arrive("a3", Some(199)), Some((0, 1, 1)), "before end_ms");
    assert_eq!(arrive("a4", Some(200)), Some((2, 1, 1)), "at end_ms");
    assert_eq!(arrive("a4", Some(299)), Some((1, 1, 2)));
    assert_eq!(arrive("b", Some(300)), Some((2, 2, 1)));
    assert_eq!(tracker.arrive(None, Some(301)), None);

    // A 2xx counts before end_ms, and always for a rule with no window.
    for (rule, status, at) in [
        (0, 200, 199),
        (0, 204, 200),
        (0, 412, 150),
        (1, 299, 299),
        (1, 300, 150),
        (2, 200, u64::MAX),
    ] {
        tracker.answered(rule, status, at);
    }
    let report = serde_json::to_value(tracker.report(Some(5))).unwrap();
    let class = |rule: usize| {
        let class = &report["classes"][rule];
        let arrivals = ["first_arrival_ms", "last_arrival_ms"].map(|f| class[f].as_u64().unwrap());
        (counts(&report, rule), arrivals)
    };
    assert_eq!(class(0), ([2, 2, 2, 2, 1], [100, 199]));
    assert_eq!(class(1), ([2, 2, 2, 2, 1], [150, 299]));
    assert_eq!(class(2), ([3, 3, 3, 3, 1], [99, 300]));
    assert_eq!(report["puts_in_no_class"], 1);
    assert_eq!(report["other_requests"], 1);
    assert_eq!(report["time_zero_unix_ms"], 5);
}

proptest! {
    #[test]
    fn the_schedule_holds_h_of_every_b(
        n in 0u64..400,
        (block, held) in (1u32..40).prop_flat_map(|b| (Just(b), 1..=b)),
        seed: u64,
        rule in 0usize..8,
    ) {
        let share = Share { held, block };
        let (h, b) = (u64::from(held), u64::from(block));
        let decide = || -> Vec<u64> {
            (0..n).filter(|i| is_held(seed, rule, share, *i)).collect()
        };
        let positions = decide();
        prop_assert_eq!(&positions, &decide());
        for k in 0..n / b {
            let in_block = positions.iter().filter(|p| **p / b == k).count() as u64;
            prop_assert_eq!(in_block, h, "block {}", k);
        }
        let (k, r) = (n / b, n % b);
        let count = positions.len() as u64;
        let (lowest, highest) = (lowest_held(share, n), highest_held(share, n));
        prop_assert!(lowest <= count && count <= highest);
        prop_assert_eq!(lowest, k * h + (h + r).saturating_sub(b));
        prop_assert_eq!(highest, k * h + h.min(r));
    }
}

#[test]
fn the_schedule_and_its_bounds_are_pinned() {
    let bounds = |held, block, n| {
        let share = Share { held, block };
        (lowest_held(share, n), highest_held(share, n))
    };
    assert_eq!((93 / 13, 93 % 13), (7, 2));
    assert_eq!(bounds(3, 13, 93), (21, 23));
    assert_eq!(bounds(4, 20, 60), (12, 12));
    assert_eq!(bounds(19, 20, 19), (18, 19));
    assert_eq!(bounds(5, 5, 7), (7, 7));
    assert_eq!(bounds(3, 13, 0), (0, 0));

    // A change here changes every recorded run's schedule.
    let share = Share { held: 4, block: 20 };
    let drawn: Vec<Vec<u32>> = [(5567, 0, 0), (5567, 0, 1), (5567, 1, 0), (5568, 0, 0)]
        .into_iter()
        .map(|(seed, rule, block)| held_positions(seed, rule, block, share))
        .collect();
    assert_eq!(
        drawn,
        [
            [1, 7, 11, 12],
            [0, 4, 11, 13],
            [0, 5, 11, 19],
            [1, 15, 16, 19]
        ]
    );
    let distinct: BTreeSet<_> = drawn.iter().collect();
    assert_eq!(distinct.len(), 4, "seed, rule and block each count");
}

/// Method, target, headers and body go up unchanged, and status, headers and
/// body come back unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn an_exchange_is_passed_on_unchanged() {
    let h = Harness::armed(json!([]), None).await;
    let mut stream = TcpStream::connect(h.proxy.store_addr()).await.unwrap();
    stream
        .write_all(
            b"PUT /drill/a%2Fb%20c/d?x=%2F&y=1&y=2 HTTP/1.1\r\n\
              host: proxy.example\r\nx-goog-meta-a: one\r\nx-goog-meta-a: two\r\n\
              authorization: Bearer token\r\nconnection: close, x-hop\r\nx-hop: 1\r\n\
              keep-alive: timeout=5\r\nte: trailers\r\ntransfer-encoding: chunked\r\n\r\n\
              3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n",
        )
        .await
        .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");

    let requests = h.fake.requests();
    assert_eq!(requests.len(), 1);
    let up = &requests[0];
    assert_eq!(
        (up.method.as_str(), up.path.as_str()),
        ("PUT", "/drill/a%2Fb%20c/d")
    );
    let pair = |k: &str, v: &str| (k.to_string(), v.to_string());
    assert_eq!(up.query, [pair("x", "/"), pair("y", "1"), pair("y", "2")]);
    let mut headers = up.headers.clone();
    headers.sort();
    let host = h.fake.endpoint().strip_prefix("http://").unwrap();
    assert_eq!(
        headers,
        [
            // The HTTP client's default for a request that names none.
            pair("accept", "*/*"),
            pair("authorization", "Bearer token"),
            pair("content-length", "5"),
            pair("host", host),
            pair("x-goog-meta-a", "one"),
            pair("x-goog-meta-a", "two"),
        ]
    );
    assert_eq!(
        h.fake.data_of("a/b c/d"),
        Some(Bytes::from_static(b"abcde"))
    );

    for (method, target, want) in [
        ("GET", "/drill/a%2Fb%20c/d", 200),
        ("HEAD", "/drill/a%2Fb%20c/d", 200),
        ("GET", "/drill/missing", 404),
        ("GET", "/storage/v1/b/drill/o?prefix=a%2F", 200),
        ("PATCH", "/drill/a", 501),
    ] {
        let mut answers = Vec::new();
        for base in [
            h.fake.endpoint().to_string(),
            format!("http://{}", h.proxy.store_addr()),
        ] {
            let url = format!("{base}{target}");
            let request = h.client.request(method.parse().unwrap(), url);
            let answer = request.send().await.expect("send");
            assert_eq!(answer.status(), want, "{method} {target}");
            let headers = answer.headers().clone();
            answers.push((headers, answer.bytes().await.expect("body")));
        }
        assert_eq!(answers[0], answers[1], "{method} {target}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_target_the_url_client_would_rewrite_is_refused_and_not_sent() {
    let h = Harness::armed(json!([]), None).await;
    let mut stream = TcpStream::connect(h.proxy.store_addr()).await.unwrap();
    stream
        .write_all(b"PUT /drill/a/../b HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 502 "), "{answer}");
    assert_eq!(h.fake.requests().len(), 0);
    assert_eq!(upstream_failures(&h.report().await), [1, 0]);
}

const LARGE_BYTES: usize = 64 << 20;

#[tokio::test(flavor = "multi_thread")]
async fn a_64_mib_body_passes_both_ways_and_is_failed_cleanly() {
    let rules = json!([rule("t/fail/", "any", 0, json!({"status": 503}))]);
    let h = Harness::armed(rules, None).await;
    let body: Bytes = (0..LARGE_BYTES).map(|i| (i % 251) as u8).collect();
    let put = |key: &str| h.client.put(h.url(key)).body(body.clone()).send();
    assert_eq!(put("t/large").await.expect("put").status(), 200);
    assert!(h.fake.data_of("t/large").as_ref() == Some(&body));
    let got = h.client.get(h.url("t/large")).send().await.expect("get");
    assert!(got.bytes().await.expect("body") == body);
    // The hold is over long before the body is in; the answer still arrives.
    assert_eq!(put("t/fail/large").await.expect("put").status(), 503);
    assert_eq!(h.upstream_puts("t/fail/large"), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_held_request_is_counted_at_once_and_logged_when_its_client_leaves() {
    let rules = json!([rule("", "any", MINUTE_MS, json!("forward"))]);
    let h = Harness::armed(rules, None).await;
    let mut whole = TcpStream::connect(h.proxy.store_addr()).await.unwrap();
    whole.write_all(&raw_put("t/gone/1")).await.unwrap();
    // The second client leaves before the end of its body.
    let mut cut = TcpStream::connect(h.proxy.store_addr()).await.unwrap();
    let request = raw_put("t/gone/2");
    cut.write_all(&request[..request.len() - 3]).await.unwrap();
    eventually("both are held", async || {
        counts(&h.report().await, 0)[1] == 2
    })
    .await;
    assert_eq!(h.log.text(), "");

    drop((whole, cut));
    eventually("two log lines", async || h.log.lines().len() == 2).await;
    for line in h.log.lines() {
        assert_eq!(line["outcome"], "client_gone");
    }
    assert_eq!(h.fake.requests().len(), 0);
    assert_eq!(counts(&h.report().await, 0), [2, 2, 2, 2, 0]);
}

/// A proxy with a held PUT of `t/k` that it has forwarded and whose client has
/// left since, and the upstream's side of that forward, still unanswered.
async fn forward_whose_client_left() -> (ProxyHandle, SharedLog, TcpStream) {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", upstream.local_addr().unwrap());
    let rules = json!([rule("", "any", 0, json!("forward"))]);
    let (proxy, log) = start_proxy(&url, &rules, None).await;
    arm(&proxy).await;
    let mut leaving = TcpStream::connect(proxy.store_addr()).await.unwrap();
    leaving.write_all(&raw_put("t/k")).await.unwrap();
    let (mut from_proxy, _) = upstream.accept().await.unwrap();
    read_request(&mut from_proxy, &body_of("t/k")).await;
    leaving.shutdown().await.unwrap();
    // The proxy closes its side once it has seen the client leave.
    let mut nothing = Vec::new();
    let _ = leaving.read_to_end(&mut nothing).await;
    assert_eq!(nothing, b"");
    assert_eq!(log.text(), "");
    (proxy, log, from_proxy)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_leaves_after_the_hold_does_not_stop_the_forward() {
    let (proxy, log, mut from_proxy) = forward_whose_client_left().await;
    from_proxy
        .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
        .await
        .unwrap();
    eventually("the log line", async || !log.text().is_empty()).await;
    assert_eq!(log.lines()[0]["outcome"], 200);
    let report = serde_json::to_value(proxy.stop().0).unwrap();
    // The proxy had no one to answer.
    assert_eq!(counts(&report, 0), [1, 1, 1, 1, 0]);
    assert_eq!(upstream_failures(&report), [0, 0]);
}

/// No answer from the upstream: refused, and a TLS handshake that fails.
#[tokio::test(flavor = "multi_thread")]
async fn an_upstream_error_is_a_502_and_is_logged_as_one() {
    let fake = FakeGcs::start(BUCKET).await.expect("fake");
    let (_bound, refused) = refusing_upstream();
    for upstream in [refused, fake.endpoint().replace("http:", "https:")] {
        let rules = json!([rule("t/held/", "any", 0, json!("forward"))]);
        let (proxy, log) = start_proxy(&upstream, &rules, None).await;
        let http = client();
        arm(&proxy).await;
        for key in ["t/held/1", "t/free/1"] {
            let url = format!("http://{}/{BUCKET}/{key}", proxy.store_addr());
            let answer = http.put(url).body("x").send().await.expect("an answer");
            assert_eq!(answer.status(), 502, "{upstream} {key}");
            assert_eq!(answer.bytes().await.unwrap().len(), 0);
        }
        let report = serde_json::to_value(proxy.stop().0).unwrap();
        let lines = log.lines();
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["outcome"], "upstream_error");
        assert_eq!(counts(&report, 0), [1, 1, 1, 1, 0]);
        assert_eq!(report["puts_in_no_class"], 1);
    }
    assert_eq!(fake.requests().len(), 0);
}

/// The base URL of an address that refuses connections. The socket is bound
/// and does not listen, so nothing else gets the port while it is kept.
fn refusing_upstream() -> (TcpSocket, String) {
    let bound = TcpSocket::new_v4().unwrap();
    bound.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let url = format!("http://{}", bound.local_addr().unwrap());
    (bound, url)
}

/// Send one request to `proxy` and read its answer to the end; the status, and
/// whether the whole body came.
async fn exchange(proxy: &ProxyHandle, method: &str, key: &str) -> (u16, bool) {
    let url = format!("http://{}/{BUCKET}/{key}", proxy.store_addr());
    let request = client().request(method.parse().unwrap(), url);
    let answer = request.send().await.expect("an answer");
    let answered = answer.status().as_u16();
    (answered, answer.bytes().await.is_ok())
}

async fn arm(proxy: &ProxyHandle) {
    let url = format!("http://{}/arm", proxy.admin_addr());
    assert_eq!(client().post(url).send().await.unwrap().status(), 200);
}

/// Six requests no rule acts on and two that one holds and forwards, one PUT
/// of the six before the arming, each answered 502; the two figures of
/// upstream failures and the log's outcomes.
async fn failures_of_six_free_and_two_held(upstream: &str) -> ([u64; 2], Vec<Value>) {
    let half = with_share(rule("t/half/", "any", 0, json!("forward")), 1, 2);
    let (proxy, log) = start_proxy(upstream, &json!([half]), Some(1)).await;
    assert_eq!(exchange(&proxy, "PUT", "t/half/0").await, (502, true));
    arm(&proxy).await;
    for (method, key) in [
        ("GET", "t/half/0"),
        ("DELETE", "t/half/0"),
        ("PUT", "t/free/1"),
        ("PUT", "t/half/1"),
        ("PUT", "t/half/2"),
        ("PUT", "t/half/3"),
        ("PUT", "t/half/4"),
    ] {
        assert_eq!(exchange(&proxy, method, key).await, (502, true), "{key}");
    }
    let report = serde_json::to_value(proxy.stop().0).unwrap();
    // Two of the class of four are held, so six of the eight are not.
    assert_eq!(counts(&report, 0)[..2], [4, 2]);
    assert_eq!(report["puts_in_no_class"], 2);
    assert_eq!(report["other_requests"], 2);
    let outcomes = log.lines().iter().map(|l| l["outcome"].clone()).collect();
    (upstream_failures(&report), outcomes)
}

#[tokio::test(flavor = "multi_thread")]
async fn every_502_the_proxy_made_is_counted_and_none_of_the_upstreams() {
    let (_bound, refusing) = refusing_upstream();
    let refused = failures_of_six_free_and_two_held(&refusing).await;
    assert_eq!(refused, ([6 + 2, 0], vec![json!("upstream_error"); 2]));

    // The same requests to an upstream that answers each with a 502.
    let fake = FakeGcs::start(BUCKET).await.expect("fake");
    fake.fail_next(502, 8);
    let answered = failures_of_six_free_and_two_held(fake.endpoint()).await;
    assert_eq!(answered, ([0, 0], vec![json!(502); 2]));
    assert_eq!(fake.requests().len(), 8);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_healthy_upstream_has_no_error_and_no_body_cut() {
    let rules = json!([rule("t/held/", "any", 0, json!("forward"))]);
    let h = Harness::armed(rules, None).await;
    for key in ["t/held/1", "t/free/1"] {
        assert_eq!(h.put(key).await.status, Some(StatusCode::OK));
        assert_eq!(exchange(&h.proxy, "GET", key).await, (200, true));
    }
    assert_eq!(upstream_failures(&h.report().await), [0, 0]);
}

/// Read one request, whose body is `body`, from `stream`.
async fn read_request(stream: &mut TcpStream, body: &[u8]) {
    let mut received = Vec::new();
    while !(received.windows(4).any(|w| w == b"\r\n\r\n") && received.ends_with(body)) {
        assert_ne!(stream.read_buf(&mut received).await.unwrap(), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upstream_that_fails_after_the_client_left_is_counted() {
    let (proxy, log, from_proxy) = forward_whose_client_left().await;
    drop(from_proxy);
    eventually("the log line", async || !log.text().is_empty()).await;
    assert_eq!(log.lines()[0]["outcome"], "upstream_error");
    let report = serde_json::to_value(proxy.stop().0).unwrap();
    assert_eq!(upstream_failures(&report), [1, 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_whose_body_is_cut_is_counted_apart_from_a_missing_answer() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", upstream.local_addr().unwrap());
    let (proxy, _) = start_proxy(&url, &json!([]), None).await;
    let half_an_answer = async {
        let (mut stream, _) = upstream.accept().await.unwrap();
        read_request(&mut stream, b"").await;
        let half = b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\n01234";
        stream.write_all(half).await.unwrap();
    };
    let (got, ()) = tokio::join!(exchange(&proxy, "GET", "t/k"), half_an_answer);
    assert_eq!(got, (200, false), "a 200 with a body that is not whole");
    let report = serde_json::to_value(proxy.stop().0).unwrap();
    assert_eq!(upstream_failures(&report), [0, 1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_admin_address_arms_once_and_knows_two_requests() {
    let h = Harness::unarmed(json!([]), None).await;
    let arm = || h.client.post(h.admin("/arm")).send();
    let first = arm().await.unwrap();
    assert_eq!(first.status(), 200);
    let body: Value = first.json().await.unwrap();
    assert_eq!(body, json!({"time_zero_unix_ms": NOW_UNIX_MS}));
    assert_eq!(arm().await.unwrap().status(), 409);
    assert_eq!(h.report().await["time_zero_unix_ms"], NOW_UNIX_MS);
    for request in [
        h.client.get(h.admin("/arm")),
        h.client.post(h.admin("/report")),
        h.client.get(h.admin("/")),
    ] {
        assert_eq!(request.send().await.unwrap().status(), 404);
    }
    assert_eq!(h.fake.requests().len(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn no_header_and_no_body_is_logged_or_reported() {
    let rules = json!([
        rule("t/fail/", "any", 1, json!({"status": 503})),
        rule("t/pass/", "any", 1, json!("forward")),
        rule("t/none/", "any", 1, json!("close")),
    ]);
    let h = Harness::armed(rules, None).await;
    for key in ["t/fail/1", "t/pass/1", "t/none/1", "elsewhere"] {
        let request = h.client.put(h.url(key));
        let request = request
            .header("authorization", "Bearer secret-in-header")
            .body("secret-in-body");
        let _ = request.send().await;
    }
    let up = h.fake.requests();
    assert_eq!(up.len(), 2);
    assert_eq!(
        up[0].header("authorization"),
        Some("Bearer secret-in-header")
    );
    let report = h.report_text().await;
    let log = h.stop().text();
    assert_eq!(log.lines().count(), 3);
    assert_eq!(counts(&serde_json::from_str(&report).unwrap(), 1)[1], 1);
    for text in [log, report] {
        for secret in ["secret", "authorization", "Bearer"] {
            assert!(!text.contains(secret), "{secret} in {text}");
        }
    }
}

struct BrokenLog;

impl Write for BrokenLog {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other("disk full"))
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct PanickingLog;

impl Write for PanickingLog {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        panic!("a log writer that panics");
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_log_that_cannot_be_written_is_an_error_at_the_stop() {
    let rules = json!([{"key_prefix": "", "ordinal": "any",
        "action": {"hold": {"hold_ms": 0}, "then": {"status": 503}}}]);
    let nowhere = "http://127.0.0.1:9";
    for (log, want) in [
        (Box::new(BrokenLog) as Box<dyn Write + Send>, "disk full"),
        (
            Box::new(PanickingLog),
            "the log thread ended before the log was drained",
        ),
    ] {
        let proxy = start_with_log(nowhere, &rules, None, log).await;
        arm(&proxy).await;
        assert_eq!(exchange(&proxy, "PUT", "k").await, (503, true));
        let (_, log_error) = proxy.stop();
        assert_eq!(log_error.expect("an error").to_string(), want);
    }
}

/// A log whose first write blocks until the test releases it. After a minute it
/// gives up with an error, so that a proxy that waits for it fails its test
/// instead of blocking the suite.
struct StalledLog {
    blocked: Arc<AtomicBool>,
    release: Option<mpsc::Receiver<()>>,
    log: SharedLog,
}

impl Write for StalledLog {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if let Some(release) = self.release.take() {
            self.blocked.store(true, Ordering::SeqCst);
            let released = release.recv_timeout(ms(MINUTE_MS));
            self.blocked.store(false, Ordering::SeqCst);
            released.map_err(std::io::Error::other)?;
        }
        self.log.write(data)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The test's side of a [`StalledLog`].
struct Stall {
    blocked: Arc<AtomicBool>,
    release: mpsc::Sender<()>,
    log: SharedLog,
}

impl Stall {
    /// The writer is in its first write, and nothing is written.
    fn is_blocked(&self) -> bool {
        self.blocked.load(Ordering::SeqCst) && self.log.text().is_empty()
    }

    fn release(&self) {
        self.release.send(()).expect("the writer waits");
    }

    /// Wait until the proxy has dropped the writer; the keys of the lines.
    async fn keys_at_the_end(&self) -> Vec<Value> {
        eventually("the writer is dropped", async || {
            Arc::strong_count(&self.log.0) == 1
        })
        .await;
        self.keys()
    }

    fn keys(&self) -> Vec<Value> {
        let lines = self.log.lines();
        lines.iter().map(|line| line["key"].clone()).collect()
    }
}

/// An armed proxy that fails `t/fail/`, forwards `t/pass/` and holds `t/open/`
/// for a minute. It has failed `t/fail/1`, and its log is blocked on that line.
async fn with_a_stalled_log(upstream: &str) -> (ProxyHandle, Stall) {
    let rules = json!([
        rule("t/fail/", "any", 0, json!({"status": 503})),
        rule("t/pass/", "any", 0, json!("forward")),
        rule("t/open/", "any", MINUTE_MS, json!("forward")),
    ]);
    let (release, released) = mpsc::channel();
    let stall = Stall {
        blocked: Arc::default(),
        release,
        log: SharedLog::default(),
    };
    let writer = StalledLog {
        blocked: Arc::clone(&stall.blocked),
        release: Some(released),
        log: stall.log.clone(),
    };
    let proxy = start_with_log(upstream, &rules, None, Box::new(writer)).await;
    arm(&proxy).await;
    assert_eq!(exchange(&proxy, "PUT", "t/fail/1").await, (503, true));
    eventually("the log is blocked", async || stall.is_blocked()).await;
    (proxy, stall)
}

/// On one thread, so that a write on any task of the runtime blocks them all.
#[tokio::test(flavor = "current_thread")]
async fn a_stalled_log_stalls_no_request_and_loses_no_line() {
    let fake = FakeGcs::start(BUCKET).await.expect("fake");
    let (proxy, stall) = with_a_stalled_log(fake.endpoint()).await;
    assert_eq!(exchange(&proxy, "PUT", "t/pass/2").await, (200, true));
    assert_eq!(exchange(&proxy, "GET", "t/pass/2").await, (200, true));
    assert_eq!(exchange(&proxy, "PUT", "t/fail/3").await, (503, true));
    assert!(stall.is_blocked(), "answered while the log was blocked");

    stall.release();
    let (report, log_error) = proxy.stop();
    assert!(log_error.is_none(), "{log_error:?}");
    assert_eq!(stall.keys(), ["t/fail/1", "t/pass/2", "t/fail/3"]);
    let report = serde_json::to_value(report).unwrap();
    assert_eq!(counts(&report, 0)[..2], [2, 2]);
    assert_eq!(counts(&report, 1)[..2], [1, 1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_log_that_never_drains_is_an_error_at_the_stop_with_the_report() {
    let (_bound, refusing) = refusing_upstream();
    let (proxy, stall) = with_a_stalled_log(&refusing).await;
    assert_eq!(exchange(&proxy, "PUT", "t/fail/2").await, (503, true));
    let mut open = TcpStream::connect(proxy.store_addr()).await.unwrap();
    open.write_all(&raw_put("t/open/3")).await.unwrap();
    let url = format!("http://{}/report", proxy.admin_addr());
    eventually("the third is held", async || {
        let report = client().get(&url).send().await.unwrap();
        counts(&report.json().await.unwrap(), 2)[1] == 1
    })
    .await;

    let stopping = Instant::now();
    let (report, log_error) = proxy.stop();
    let waited = stopping.elapsed();
    assert!(stall.is_blocked());
    let log_error = log_error.expect("an error");
    assert_eq!(log_error.kind(), std::io::ErrorKind::TimedOut);
    assert_eq!(log_error.to_string(), "the log did not drain within 5s");
    // hygiene-allow: wall-clock -- the wait on a real thread is the subject,
    // and a lower bound cannot fail on a slow host.
    assert!(waited >= ms(5_000), "{waited:?}");
    let report = serde_json::to_value(report).unwrap();
    assert_eq!(counts(&report, 0)[..2], [2, 2]);
    assert_eq!(counts(&report, 2)[..2], [1, 1]);

    // The request open at the stop has no line, however late the log drains.
    stall.release();
    assert_eq!(stall.keys_at_the_end().await, ["t/fail/1", "t/fail/2"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_proxy_does_not_wait_for_its_log() {
    let (_bound, refusing) = refusing_upstream();
    let (proxy, stall) = with_a_stalled_log(&refusing).await;
    assert_eq!(exchange(&proxy, "PUT", "t/fail/2").await, (503, true));
    drop(proxy);
    assert!(stall.is_blocked(), "the drop waited for the log");
    stall.release();
    assert_eq!(stall.keys_at_the_end().await, ["t/fail/1", "t/fail/2"]);
}

/// Each bad rule file, and what its refusal names.
fn bad_rule_files() -> Vec<(Value, Option<u64>, &'static str)> {
    let good = || rule("", "any", 1, json!("forward"));
    let edited = |edit: &dyn Fn(&mut Value)| {
        let mut rule = good();
        edit(&mut rule);
        json!([good(), rule])
    };
    vec![
        (edited(&|r| r["retries"] = json!(1)), None, "`retries`"),
        (
            edited(&|r| r["window"]["until_ms"] = json!(1)),
            None,
            "`until_ms`",
        ),
        (
            edited(&|r| r["action"]["after"] = json!(1)),
            None,
            "`after`",
        ),
        (
            edited(&|r| *r = with_share(r.clone(), 0, 5)),
            Some(1),
            "rule 1: share.held is 0",
        ),
        (
            edited(&|r| *r = with_share(r.clone(), 6, 5)),
            Some(1),
            "rule 1: share.held is 6, above share.block 5",
        ),
        (
            edited(&|r| r["window"] = json!({"start_ms": 7, "end_ms": 7})),
            None,
            "rule 1: window.end_ms is 7, not above window.start_ms 7",
        ),
        (
            edited(&|r| {
                r.as_object_mut().unwrap().remove("window");
                r["action"]["hold"] = json!("to_window_end");
            }),
            None,
            "rule 1: action.hold is to_window_end and the rule has no window",
        ),
        (
            edited(&|r| *r = with_share(r.clone(), 1, 5)),
            None,
            "--seed is missing and rule 1 has a share",
        ),
        (
            edited(&|r| r["action"]["then"] = json!({"status": 100})),
            None,
            "rule 1: action.then.status is 100",
        ),
    ]
}

fn scratch(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("store_fault_proxy_{name}_{}", std::process::id()))
}

fn binary(rules: Option<&PathBuf>, seed: Option<u64>) -> Command {
    binary_to("http://127.0.0.1:9", rules, seed)
}

fn binary_to(upstream: &str, rules: Option<&PathBuf>, seed: Option<u64>) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_store_fault_proxy"));
    command.args(["--listen", "127.0.0.1:0", "--admin", "127.0.0.1:0"]);
    command.args(["--upstream", upstream]);
    if let Some(rules) = rules {
        command.arg("--rules").arg(rules);
    }
    if let Some(seed) = seed {
        command.args(["--seed", &seed.to_string()]);
    }
    command
}

#[test]
fn the_binary_refuses_a_bad_rule_file_and_names_the_field() {
    let refused = |command: &mut Command, code: i32, want: &str| {
        let output = command.output().expect("run");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.code(), Some(code), "{want}: {stderr}");
        assert!(stderr.contains(want), "{want}: {stderr}");
        assert_eq!(output.stdout, b"", "{want}");
    };
    refused(&mut binary(None, None), 2, "--rules");
    let path = scratch("bad_rules.json");
    for (rules, seed, want) in bad_rule_files() {
        std::fs::write(&path, rules.to_string()).unwrap();
        refused(&mut binary(Some(&path), seed), 1, want);
    }

    std::fs::write(&path, "[]").unwrap();
    let mut command = binary(Some(&path), None);
    refused(command.arg("--log").arg(&path), 1, "--log");
    for upstream in ["ftp://x", "x:9", "http://x/?a=b"] {
        let mut command = binary_to(upstream, Some(&path), None);
        refused(&mut command, 1, "--upstream");
    }
    let _ = std::fs::remove_file(&path);

    let empty = RuleSet::from_json("[]", None).expect("an empty list loads");
    assert_eq!(empty.rules(), []);
}

/// The process end to end: rules from a file, a log line, and the report as
/// the last line on SIGTERM while a request is still held.
#[test]
fn the_binary_ends_on_sigterm_with_the_report_last() {
    let rules = scratch("rules.json");
    let hold = rule("t/hold/", "any", MINUTE_MS, json!("forward"));
    let fail = rule("", "any", 0, json!({"status": 503}));
    std::fs::write(&rules, json!([hold, fail]).to_string()).unwrap();
    let mut child = binary(Some(&rules), Some(3))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn");
    let mut started = String::new();
    BufReader::new(child.stderr.take().unwrap())
        .read_line(&mut started)
        .unwrap();
    let address = |name: &str| {
        let found = started
            .split_whitespace()
            .find_map(|w| w.strip_prefix(name));
        format!("http://{}", found.expect("an address"))
    };
    let (store, admin) = (address("store="), address("admin="));

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let http = client();
        let armed = http.post(format!("{admin}/arm")).send().await.unwrap();
        assert_eq!(armed.status(), 200);
        let failed = http.put(format!("{store}/b/k")).send().await.unwrap();
        assert_eq!(failed.status(), 503);
        tokio::spawn(http.put(format!("{store}/b/t/hold/1")).send());
        eventually("the hold is counted", async || {
            let report = http.get(format!("{admin}/report")).send().await.unwrap();
            counts(&report.json().await.unwrap(), 0)[1] == 1
        })
        .await;
        let kill = format!("kill -TERM {}", child.id());
        let sent = Command::new("sh").args(["-c", &kill]).status().unwrap();
        assert!(sent.success());
    });
    let output = child.wait_with_output().unwrap();
    let _ = std::fs::remove_file(&rules);
    assert_eq!(output.status.code(), Some(0));
    let stdout = String::from_utf8(output.stdout).unwrap();
    let lines: Vec<Value> = stdout
        .lines()
        .map(|line| serde_json::from_str(line).expect("a JSON line"))
        .collect();
    // The request still held is in the report and has no line.
    assert_eq!(lines.len(), 2, "{stdout}");
    assert_eq!(lines[0]["outcome"], 503);
    assert_eq!(lines[1]["seed"], 3);
    assert_eq!(counts(&lines[1], 0), [1, 1, 1, 1, 0]);
    assert_eq!(counts(&lines[1], 1), [1, 1, 1, 1, 0]);
    assert_eq!(upstream_failures(&lines[1]), [0, 0]);
}
