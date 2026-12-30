//! The library half of the `store_fault_proxy` binary (design for issue
//! #5567, task 9a): an HTTP/1.1 reverse proxy between a ravel-server and its
//! GCS endpoint that holds, fails or drops chosen object PUTs by rule and
//! reports what it did. docs/internal/bench-reports.md, "store_fault_proxy",
//! describes the rule file, the log and the report.
//!
//! [`Tracker`] takes every decision from the rules, the seed, the request, its
//! arrival time and the requests before it. [`start`] puts it behind a listener.

use std::collections::HashMap;
use std::convert::Infallible;
use std::io::Write;
use std::net::SocketAddr;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Incoming};
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::http::request::Parts;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use rand::SeedableRng;
use rand::rngs::StdRng;
use ravel_ingest::Clock;
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;

/// One rule of the rule file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    /// Matched against the percent-decoded object key; empty matches every key.
    pub key_prefix: String,
    /// Without one the rule is in force from time zero on, with no end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<Window>,
    pub ordinal: Ordinal,
    /// Without one the rule acts on every request of its class.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share: Option<Share>,
    pub action: Action,
}

/// Milliseconds from time zero, `start_ms` inclusive and `end_ms` exclusive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Window {
    pub start_ms: u64,
    pub end_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ordinal {
    /// The first PUT the proxy received for its key.
    First,
    /// Any later PUT for the key, whoever sent it.
    Retry,
    Any,
}

/// `held` of every `block` consecutive requests of the class.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Share {
    pub held: u32,
    pub block: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Action {
    pub hold: Hold,
    pub then: Then,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Hold {
    /// A fixed time from arrival.
    HoldMs(u64),
    /// Until the window's `end_ms`.
    ToWindowEnd,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Then {
    /// Send the request upstream and return its answer.
    Forward,
    /// Answer with this status and an empty body.
    Status(u16),
    /// Close the client's connection without a response.
    Close,
}

#[derive(Debug, thiserror::Error)]
pub enum RuleError {
    #[error("rules: {0}")]
    Json(#[from] serde_json::Error),
    #[error("rule {rule}: {problem}")]
    Rule { rule: usize, problem: String },
    #[error("--seed is missing and rule {rule} has a share")]
    SeedMissing { rule: usize },
}

/// Validated rules and the run's seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuleSet {
    seed: Option<u64>,
    rules: Vec<Rule>,
}

impl RuleSet {
    /// Parse and validate a rule file: a JSON array of rules, possibly empty.
    pub fn from_json(text: &str, seed: Option<u64>) -> Result<RuleSet, RuleError> {
        let rules: Vec<Rule> = serde_json::from_str(text)?;
        for (i, rule) in rules.iter().enumerate() {
            rule.validate()
                .map_err(|problem| RuleError::Rule { rule: i, problem })?;
            if rule.share.is_some() && seed.is_none() {
                return Err(RuleError::SeedMissing { rule: i });
            }
        }
        Ok(RuleSet { seed, rules })
    }

    pub fn rules(&self) -> &[Rule] {
        &self.rules
    }

    /// Whether request `n` of the class of rule `rule` is held.
    fn holds(&self, rule: usize, n: u64) -> bool {
        match (self.rules[rule].share, self.seed) {
            (Some(share), Some(seed)) => is_held(seed, rule, share, n),
            _ => true,
        }
    }
}

impl Rule {
    fn validate(&self) -> Result<(), String> {
        if let Some(Window { start_ms, end_ms }) = self.window
            && end_ms <= start_ms
        {
            return Err(format!(
                "window.end_ms is {end_ms}, not above window.start_ms {start_ms}"
            ));
        }
        if let Some(Share { held, block }) = self.share {
            if held == 0 {
                return Err("share.held is 0; it must be at least 1".to_string());
            }
            if held > block {
                return Err(format!("share.held is {held}, above share.block {block}"));
            }
        }
        if self.action.hold == Hold::ToWindowEnd && self.window.is_none() {
            return Err("action.hold is to_window_end and the rule has no window".to_string());
        }
        if let Then::Status(status) = self.action.then
            && !(200..=599).contains(&status)
        {
            return Err(format!("action.then.status is {status}, not 200 to 599"));
        }
        Ok(())
    }

    fn meets(&self, key: &[u8], ordinal: u64, arrival_ms: u64) -> bool {
        key.starts_with(self.key_prefix.as_bytes())
            && self
                .window
                .is_none_or(|w| (w.start_ms..w.end_ms).contains(&arrival_ms))
            && match self.ordinal {
                Ordinal::First => ordinal == 1,
                Ordinal::Retry => ordinal > 1,
                Ordinal::Any => true,
            }
    }

    fn ends_after(&self, at_ms: u64) -> bool {
        self.window.is_none_or(|w| at_ms < w.end_ms)
    }
}

/// The held positions of block `block_index` of rule `rule`, ascending: a
/// function of its arguments alone.
pub fn held_positions(seed: u64, rule: usize, block_index: u64, share: Share) -> Vec<u32> {
    let mut hash = blake3::Hasher::new();
    hash.update(b"ravel-bench store_fault_proxy held positions v1");
    hash.update(&seed.to_le_bytes());
    hash.update(&(rule as u64).to_le_bytes());
    hash.update(&block_index.to_le_bytes());
    let mut rng = StdRng::from_seed(*hash.finalize().as_bytes());
    let block = share.block as usize;
    let held = (share.held as usize).min(block);
    let mut positions: Vec<u32> = rand::seq::index::sample(&mut rng, block, held)
        .into_iter()
        .map(|p| p as u32)
        .collect();
    positions.sort_unstable();
    positions
}

/// Whether request `n` of a class, counted from 0, is at a held position.
pub fn is_held(seed: u64, rule: usize, share: Share, n: u64) -> bool {
    let block = u64::from(share.block);
    held_positions(seed, rule, n / block, share)
        .iter()
        .any(|p| u64::from(*p) == n % block)
}

/// The fewest requests a share can hold in a class of `n`.
pub fn lowest_held(share: Share, n: u64) -> u64 {
    let (h, b) = (u64::from(share.held), u64::from(share.block));
    let (k, r) = (n / b, n % b);
    k * h + h.saturating_sub(b - r)
}

/// The most requests a share can hold in a class of `n`.
pub fn highest_held(share: Share, n: u64) -> u64 {
    let (h, b) = (u64::from(share.held), u64::from(share.block));
    let (k, r) = (n / b, n % b);
    k * h + h.min(r)
}

/// What the proxy counted for one rule's class.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ClassReport {
    /// The rule's index in the rule file.
    pub rule: usize,
    pub class_size: u64,
    /// Requests the rule acted on, those still held included.
    pub held_count: u64,
    /// The bounds the schedule sets on `held_count` for this `class_size`.
    pub held_lowest: u64,
    pub held_highest: u64,
    pub first_arrival_ms: Option<u64>,
    pub last_arrival_ms: Option<u64>,
    /// Requests of the class, held or not, answered 2xx before `end_ms`.
    pub answered_2xx_before_end: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Report {
    pub seed: Option<u64>,
    /// `None` until the proxy is armed.
    pub time_zero_unix_ms: Option<u64>,
    pub rules: Vec<Rule>,
    pub classes: Vec<ClassReport>,
    pub puts_in_no_class: u64,
    pub other_requests: u64,
    /// Requests the upstream gave no answer to, so that the proxy made the 502
    /// itself, whether or not a rule acted on them.
    pub upstream_errors: u64,
    /// Answers whose head came from the upstream and whose body failed before
    /// its end while it was passed on.
    pub upstream_bodies_cut: u64,
}

/// A request's place in its class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Member {
    pub rule: usize,
    /// The request's number in the class, from 0.
    pub n: u64,
    /// The request's number among the PUTs of its key, from 1.
    pub ordinal: u64,
    /// Whether the rule acts on it.
    pub held: bool,
}

#[derive(Clone, Debug, Default)]
struct ClassCount {
    size: u64,
    held: u64,
    first_arrival_ms: Option<u64>,
    last_arrival_ms: Option<u64>,
    answered_2xx_before_end: u64,
}

/// Sorts requests into classes in arrival order and counts them.
#[derive(Debug)]
pub struct Tracker {
    rules: RuleSet,
    classes: Vec<ClassCount>,
    puts_by_key: HashMap<Vec<u8>, u64>,
    puts_in_no_class: u64,
    other_requests: u64,
    upstream_errors: u64,
    upstream_bodies_cut: u64,
}

impl Tracker {
    pub fn new(rules: RuleSet) -> Tracker {
        Tracker {
            classes: vec![ClassCount::default(); rules.rules.len()],
            rules,
            puts_by_key: HashMap::new(),
            puts_in_no_class: 0,
            other_requests: 0,
            upstream_errors: 0,
            upstream_bodies_cut: 0,
        }
    }

    /// Count one arrival. `key` is `None` for a request no rule can act on,
    /// and `arrival_ms` is `None` while the proxy is not armed.
    pub fn arrive(&mut self, key: Option<&[u8]>, arrival_ms: Option<u64>) -> Option<Member> {
        let Some(key) = key else {
            self.other_requests += 1;
            return None;
        };
        let count = self.puts_by_key.entry(key.to_vec()).or_default();
        *count += 1;
        let ordinal = *count;
        let class = arrival_ms.and_then(|at| {
            let rule = self
                .rules
                .rules
                .iter()
                .position(|r| r.meets(key, ordinal, at))?;
            Some((rule, at))
        });
        let Some((rule, at)) = class else {
            self.puts_in_no_class += 1;
            return None;
        };
        let class = &mut self.classes[rule];
        let n = class.size;
        let held = self.rules.holds(rule, n);
        class.size += 1;
        class.held += u64::from(held);
        class.first_arrival_ms.get_or_insert(at);
        class.last_arrival_ms = Some(at);
        Some(Member {
            rule,
            n,
            ordinal,
            held,
        })
    }

    /// Count the answer to a request of the class of rule `rule`.
    pub fn answered(&mut self, rule: usize, status: u16, at_ms: u64) {
        if (200..300).contains(&status) && self.rules.rules[rule].ends_after(at_ms) {
            self.classes[rule].answered_2xx_before_end += 1;
        }
    }

    pub fn report(&self, time_zero_unix_ms: Option<u64>) -> Report {
        let classes = self.classes.iter().zip(&self.rules.rules).enumerate();
        Report {
            seed: self.rules.seed,
            time_zero_unix_ms,
            rules: self.rules.rules.clone(),
            classes: classes
                .map(|(i, (class, rule))| ClassReport {
                    rule: i,
                    class_size: class.size,
                    held_count: class.held,
                    held_lowest: rule
                        .share
                        .map_or(class.size, |s| lowest_held(s, class.size)),
                    held_highest: rule
                        .share
                        .map_or(class.size, |s| highest_held(s, class.size)),
                    first_arrival_ms: class.first_arrival_ms,
                    last_arrival_ms: class.last_arrival_ms,
                    answered_2xx_before_end: class.answered_2xx_before_end,
                })
                .collect(),
            puts_in_no_class: self.puts_in_no_class,
            other_requests: self.other_requests,
            upstream_errors: self.upstream_errors,
            upstream_bodies_cut: self.upstream_bodies_cut,
        }
    }
}

/// The object key of a request that writes a whole object, percent-decoded:
/// a PUT on `/{bucket}/{key}` with no `uploadId` in its query. `None` for
/// every other request, those of the JSON API included.
pub fn whole_object_put_key(method: &Method, uri: &Uri) -> Option<Vec<u8>> {
    let path = uri.path();
    if method != Method::PUT
        || path.starts_with("/storage/v1/")
        || path.starts_with("/upload/storage/v1/")
    {
        return None;
    }
    let (bucket, key) = path.strip_prefix('/')?.split_once('/')?;
    let is_part = uri.query().unwrap_or_default().split('&').any(|pair| {
        let name = pair.split_once('=').map_or(pair, |(name, _)| name);
        percent_decode(name) == b"uploadId"
    });
    (!bucket.is_empty() && !key.is_empty() && !is_part).then(|| percent_decode(key))
}

/// A `%` not followed by two hex digits is kept as it is.
fn percent_decode(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes();
    let hex = |i: usize| bytes.get(i).and_then(|b| char::from(*b).to_digit(16));
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match (bytes[i], hex(i + 1), hex(i + 2)) {
            (b'%', Some(high), Some(low)) => {
                out.push((high * 16 + low) as u8);
                i += 3;
            }
            (byte, _, _) => {
                out.push(byte);
                i += 1;
            }
        }
    }
    out
}

/// How a request a rule acted on ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(untagged)]
enum Outcome {
    /// The upstream's status, or the status the rule sent.
    Status(u16),
    Other(OtherOutcome),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum OtherOutcome {
    Closed,
    ClientGone,
    /// The upstream gave no response; the client got a 502.
    UpstreamError,
}

#[derive(Serialize)]
struct LogLine<'a> {
    arrival_ms: u64,
    rule: usize,
    key: &'a str,
    ordinal: u64,
    n: u64,
    action: Action,
    held_ms: u64,
    outcome: Outcome,
}

/// What [`start`] needs besides its listeners.
pub struct ProxyConfig {
    /// The base URL requests are forwarded to.
    pub upstream: String,
    pub rules: RuleSet,
    /// Gets one JSON line per request a rule acted on, from a thread of its own.
    pub log: Box<dyn Write + Send>,
    /// Read once, on arming, for the wall-clock time zero of the report.
    pub clock: Arc<dyn Clock>,
}

#[derive(Debug, thiserror::Error)]
pub enum StartError {
    #[error("--upstream {url:?}: {problem}")]
    Upstream { url: String, problem: String },
    #[error("HTTP client: {0}")]
    Client(#[from] reqwest::Error),
    #[error("listener address: {0}")]
    Listener(#[from] std::io::Error),
    #[error("log thread: {0}")]
    LogThread(std::io::Error),
}

/// How long [`ProxyHandle::stop`] waits for the log lines still to be written.
pub const LOG_DRAIN_LIMIT: Duration = Duration::from_secs(5);

/// A running proxy. Dropping it stops the proxy and does not wait for the log.
pub struct ProxyHandle {
    proxy: Arc<Proxy>,
    store_addr: SocketAddr,
    admin_addr: SocketAddr,
    servers: [JoinHandle<()>; 2],
    /// Gets the first write error, if any, once every line has been written.
    log_drained: mpsc::Receiver<Option<std::io::Error>>,
}

impl ProxyHandle {
    pub fn store_addr(&self) -> SocketAddr {
        self.store_addr
    }

    pub fn admin_addr(&self) -> SocketAddr {
        self.admin_addr
    }

    /// Stop the proxy and return its last report, with the first error the log
    /// writer returned. A request still held is in the report and gets no log
    /// line. Blocks until the lines of the requests that ended before this call
    /// are written, for [`LOG_DRAIN_LIMIT`] at most; past that the error says
    /// that the log did not drain.
    pub fn stop(self) -> (Report, Option<std::io::Error>) {
        let report = self.end();
        let log_error = match self.log_drained.recv_timeout(LOG_DRAIN_LIMIT) {
            Ok(first_error) => first_error,
            Err(RecvTimeoutError::Timeout) => Some(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("the log did not drain within {LOG_DRAIN_LIMIT:?}"),
            )),
            Err(RecvTimeoutError::Disconnected) => Some(std::io::Error::other(
                "the log thread ended before the log was drained",
            )),
        };
        (report, log_error)
    }

    /// Close the log queue, take the report of that moment and stop serving.
    fn end(&self) -> Report {
        let mut state = self.proxy.lock();
        state.log = None;
        let report = state.report();
        drop(state);
        for server in &self.servers {
            server.abort();
        }
        report
    }
}

impl Drop for ProxyHandle {
    fn drop(&mut self) {
        self.end();
    }
}

/// Serve store traffic on `store` and the admin requests on `admin`. Must be
/// called inside a tokio runtime.
pub fn start(
    config: ProxyConfig,
    store: TcpListener,
    admin: TcpListener,
) -> Result<ProxyHandle, StartError> {
    let (log, lines) = mpsc::channel();
    let proxy = Arc::new(Proxy {
        upstream: upstream_base(&config.upstream)?,
        // The proxy adds nothing of its own to an exchange: no redirect
        // followed, no body decompressed, no request sent twice.
        client: reqwest::Client::builder()
            .http1_only()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .build()?,
        clock: config.clock,
        state: Mutex::new(State {
            tracker: Tracker::new(config.rules),
            zero: None,
            log: Some(log),
        }),
    });
    let (store_addr, admin_addr) = (store.local_addr()?, admin.local_addr()?);
    let (drained, log_drained) = mpsc::channel();
    let writer = config.log;
    std::thread::Builder::new()
        .name("proxy-log".to_string())
        .spawn(move || {
            // Without a receiver the handle was dropped and nobody waits.
            let _ = drained.send(write_log(writer, lines));
        })
        .map_err(StartError::LogThread)?;
    let servers = [
        tokio::spawn(accept(store, Arc::clone(&proxy), serve_store_connection)),
        tokio::spawn(accept(admin, Arc::clone(&proxy), serve_admin_connection)),
    ];
    Ok(ProxyHandle {
        proxy,
        store_addr,
        admin_addr,
        servers,
        log_drained,
    })
}

/// Write and flush each line as it comes, until the queue is closed and empty.
/// Returns the first error; the lines after it are still tried.
fn write_log(
    mut log: Box<dyn Write + Send>,
    lines: mpsc::Receiver<std::io::Result<String>>,
) -> Option<std::io::Error> {
    let mut first_error = None;
    for line in lines {
        let written = line.and_then(|line| {
            log.write_all(line.as_bytes())?;
            log.flush()
        });
        if let Err(e) = written {
            tracing::error!("write the log: {e}");
            first_error.get_or_insert(e);
        }
    }
    first_error
}

/// `url` normalised and without a trailing slash.
fn upstream_base(url: &str) -> Result<String, StartError> {
    let refuse = |problem: String| StartError::Upstream {
        url: url.to_string(),
        problem,
    };
    let parsed = reqwest::Url::parse(url).map_err(|e| refuse(e.to_string()))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(refuse("the scheme is not http or https".to_string()));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(refuse("a base URL has no query or fragment".to_string()));
    }
    Ok(parsed.as_str().trim_end_matches('/').to_string())
}

struct Proxy {
    upstream: String,
    client: reqwest::Client,
    clock: Arc<dyn Clock>,
    state: Mutex<State>,
}

struct State {
    tracker: Tracker,
    zero: Option<TimeZero>,
    /// The queue of the log thread, `None` once the proxy is stopped. It has no
    /// cap, so handing a line over never blocks.
    log: Option<mpsc::Sender<std::io::Result<String>>>,
}

#[derive(Clone, Copy)]
struct TimeZero {
    at: Instant,
    unix_ms: u64,
}

impl State {
    fn report(&self) -> Report {
        self.tracker.report(self.zero.map(|zero| zero.unix_ms))
    }
}

/// A request of a class, as it arrived.
struct Arrival {
    member: Member,
    zero: Instant,
    /// Set when the rule acts on the request.
    held: Option<HeldRequest>,
}

type ProxyBody = BoxBody<Bytes, reqwest::Error>;

/// The service error that makes hyper close the connection with no response.
#[derive(Debug, thiserror::Error)]
#[error("connection closed without a response")]
struct NoResponse;

impl Proxy {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Decide what happens to a request, at the moment its head has arrived.
    /// The clock is read under the lock, so arrival times and request numbers
    /// have one order.
    fn arrive(self: &Arc<Self>, method: &Method, uri: &Uri) -> Option<Arrival> {
        let key = whole_object_put_key(method, uri);
        let mut state = self.lock();
        let arrived = Instant::now();
        let zero = state.zero.map(|zero| zero.at);
        let arrival_ms = zero.map(|zero| millis(arrived - zero));
        let member = state.tracker.arrive(key.as_deref(), arrival_ms)?;
        let (key, zero, arrival_ms) = (key?, zero?, arrival_ms?);
        let rule = &state.tracker.rules.rules[member.rule];
        let hold = match (rule.action.hold, rule.window) {
            (Hold::HoldMs(ms), _) => Duration::from_millis(ms),
            (Hold::ToWindowEnd, window) => {
                let end = Duration::from_millis(window.map_or(0, |w| w.end_ms));
                end.saturating_sub(arrived - zero)
            }
        };
        let held = member.held.then(|| HeldRequest {
            proxy: Arc::clone(self),
            member,
            key: String::from_utf8_lossy(&key).into_owned(),
            action: rule.action,
            arrival_ms,
            arrived,
            hold,
            held_ms: None,
            ended: false,
        });
        Some(Arrival { member, zero, held })
    }

    async fn serve(
        self: Arc<Self>,
        request: Request<Incoming>,
    ) -> Result<Response<ProxyBody>, NoResponse> {
        let (parts, body) = request.into_parts();
        let Some(arrival) = self.arrive(&parts.method, &parts.uri) else {
            let body = read_body(body).await?;
            return Ok(self.forward(parts, body, None).await);
        };
        let response = match arrival.held {
            None => {
                let body = read_body(body).await?;
                self.forward(parts, body, None).await
            }
            Some(mut held) => {
                // The body is read during the hold: hyper sees a client leave
                // only once it has nothing more to read. On that, and on a
                // body cut short, `held` is dropped and logs client_gone.
                let (body, ()) = tokio::try_join!(read_body(body), async {
                    tokio::time::sleep(held.hold.saturating_sub(held.arrived.elapsed())).await;
                    Ok(())
                })?;
                held.held_ms = Some(millis(held.arrived.elapsed()));
                match held.action.then {
                    Then::Forward => self.forward(parts, body, Some(held)).await,
                    Then::Status(status) => {
                        held.end(Outcome::Status(status));
                        empty_response(status)
                    }
                    Then::Close => {
                        held.end(Outcome::Other(OtherOutcome::Closed));
                        return Err(NoResponse);
                    }
                }
            }
        };
        let status = response.status().as_u16();
        let mut state = self.lock();
        let at_ms = millis(arrival.zero.elapsed());
        state.tracker.answered(arrival.member.rule, status, at_ms);
        drop(state);
        Ok(response)
    }

    /// Send the request upstream and return its answer, or a 502 when there is
    /// none. The send runs in a task of its own, so it goes to its end, the log
    /// line gets the upstream's status and a missing answer is counted, when
    /// the client leaves.
    async fn forward(
        self: &Arc<Self>,
        parts: Parts,
        body: Vec<u8>,
        held: Option<HeldRequest>,
    ) -> Response<ProxyBody> {
        let proxy = Arc::clone(self);
        let send = tokio::spawn(async move {
            let target = format!("{} {}", parts.method, parts.uri.path());
            let answer = proxy.send(parts, body).await;
            if let Err(problem) = &answer {
                proxy.lock().tracker.upstream_errors += 1;
                tracing::warn!("{target}: no answer from the upstream: {problem}");
            }
            if let Some(held) = held {
                held.end(match &answer {
                    Ok(response) => Outcome::Status(response.status().as_u16()),
                    Err(_) => Outcome::Other(OtherOutcome::UpstreamError),
                });
            }
            answer.ok()
        });
        match send.await {
            Ok(Some(response)) => return response,
            Ok(None) => {}
            // The task panicked, so it did not reach its own count.
            Err(_) => self.lock().tracker.upstream_errors += 1,
        }
        empty_response(StatusCode::BAD_GATEWAY.as_u16())
    }

    async fn send(
        self: &Arc<Self>,
        parts: Parts,
        body: Vec<u8>,
    ) -> Result<Response<ProxyBody>, String> {
        let target = parts.uri.path_and_query().map_or("/", |p| p.as_str());
        let text = format!("{}{target}", self.upstream);
        let url = reqwest::Url::parse(&text).map_err(|e| e.to_string())?;
        if url.as_str() != text {
            return Err("the URL client would rewrite the request target".to_string());
        }
        let mut request = reqwest::Request::new(parts.method, url);
        *request.headers_mut() = end_to_end(parts.headers);
        request.headers_mut().remove(header::HOST);
        if !body.is_empty() {
            *request.body_mut() = Some(body.into());
        }
        let answer = self.client.execute(request).await;
        let answer: Response<reqwest::Body> =
            answer.map_err(|e| error_chain(&e.without_url()))?.into();
        let (upstream, body) = answer.into_parts();
        let proxy = Arc::clone(self);
        let body = body.map_err(move |e| {
            proxy.lock().tracker.upstream_bodies_cut += 1;
            e
        });
        let mut response = Response::new(body.boxed());
        *response.status_mut() = upstream.status;
        *response.headers_mut() = end_to_end(upstream.headers);
        Ok(response)
    }

    async fn admin(self: Arc<Self>, method: Method, path: String) -> Response<Full<Bytes>> {
        let (status, body) = match (method, path.as_str()) {
            (Method::POST, "/arm") => {
                let mut state = self.lock();
                if state.zero.is_some() {
                    let body = serde_json::json!({"error": "the proxy is already armed"});
                    (StatusCode::CONFLICT, Ok(body.to_string()))
                } else {
                    let unix_ms = u64::try_from(self.clock.now_ns() / 1_000_000).unwrap_or(0);
                    let at = Instant::now();
                    state.zero = Some(TimeZero { at, unix_ms });
                    let body = serde_json::json!({"time_zero_unix_ms": unix_ms});
                    (StatusCode::OK, Ok(body.to_string()))
                }
            }
            (Method::GET, "/report") => {
                let report = self.lock().report();
                (StatusCode::OK, serde_json::to_string(&report))
            }
            _ => (StatusCode::NOT_FOUND, Ok(String::new())),
        };
        let (status, body) = match body {
            Ok(body) => (status, body),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        };
        let mut response = Response::new(Full::new(Bytes::from(body)));
        *response.status_mut() = status;
        let json = HeaderValue::from_static("application/json");
        response.headers_mut().insert(header::CONTENT_TYPE, json);
        response
    }
}

/// A request a rule acts on. It hands one line to the log thread: from
/// [`Self::end`], or as `client_gone` when it is dropped before that.
struct HeldRequest {
    proxy: Arc<Proxy>,
    member: Member,
    key: String,
    action: Action,
    arrival_ms: u64,
    arrived: Instant,
    /// From arrival.
    hold: Duration,
    /// Set when the hold has ended.
    held_ms: Option<u64>,
    ended: bool,
}

impl HeldRequest {
    fn end(mut self, outcome: Outcome) {
        self.log(outcome);
    }

    fn log(&mut self, outcome: Outcome) {
        self.ended = true;
        let line = LogLine {
            arrival_ms: self.arrival_ms,
            rule: self.member.rule,
            key: &self.key,
            ordinal: self.member.ordinal,
            n: self.member.n,
            action: self.action,
            held_ms: self
                .held_ms
                .unwrap_or_else(|| millis(self.arrived.elapsed())),
            outcome,
        };
        let line = serde_json::to_string(&line)
            .map(|line| line + "\n")
            .map_err(std::io::Error::from);
        // Under the lock, so that no line is handed over once a stop has begun
        // and the lines are in the order the requests ended.
        if let Some(log) = &self.proxy.lock().log {
            // It fails only when the log thread panicked, which stop() reports.
            let _ = log.send(line);
        }
    }
}

impl Drop for HeldRequest {
    fn drop(&mut self) {
        if !self.ended {
            self.log(Outcome::Other(OtherOutcome::ClientGone));
        }
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// The whole body in one buffer. An error means the client left before the end
/// of it.
async fn read_body(mut body: Incoming) -> Result<Vec<u8>, NoResponse> {
    let mut whole = Vec::new();
    // One allocation of the declared size; a refused one falls back to growth.
    let declared = usize::try_from(body.size_hint().lower()).unwrap_or(0);
    let _ = whole.try_reserve_exact(declared);
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame.map_err(|_| NoResponse)?.into_data() {
            whole.extend_from_slice(&data);
        }
    }
    Ok(whole)
}

fn empty_response(status: u16) -> Response<ProxyBody> {
    let empty = Full::new(Bytes::new()).map_err(|never: Infallible| match never {});
    let mut response = Response::new(empty.boxed());
    *response.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
    response
}

/// `headers` without the ones that belong to one connection (RFC 9110,
/// section 7.6.1).
fn end_to_end(mut headers: HeaderMap) -> HeaderMap {
    let named: Vec<HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| name.trim().parse().ok())
        .collect();
    for name in named {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
    headers
}

fn error_chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text = format!("{text}: {cause}");
        source = cause.source();
    }
    text
}

/// Serve every connection of `listener` until the task is aborted, which ends
/// its connections too.
async fn accept<F>(
    listener: TcpListener,
    proxy: Arc<Proxy>,
    serve: impl Fn(TcpStream, Arc<Proxy>) -> F,
) where
    F: Future<Output = ()> + Send + 'static,
{
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let _ = stream.set_nodelay(true);
                    connections.spawn(serve(stream, Arc::clone(&proxy)));
                }
                Err(e) => {
                    tracing::warn!("accept: {e}");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
            Some(_) = connections.join_next() => {}
        }
    }
}

async fn serve_store_connection(stream: TcpStream, proxy: Arc<Proxy>) {
    let service = service_fn(move |request| Arc::clone(&proxy).serve(request));
    // An error here is a client that left or a connection a rule closed.
    let _ = hyper::server::conn::http1::Builder::new()
        .auto_date_header(false)
        .serve_connection(TokioIo::new(stream), service)
        .await;
}

async fn serve_admin_connection(stream: TcpStream, proxy: Arc<Proxy>) {
    let service = service_fn(move |request: Request<Incoming>| {
        let path = request.uri().path().to_string();
        let answer = Arc::clone(&proxy).admin(request.method().clone(), path);
        async move { Ok::<_, Infallible>(answer.await) }
    });
    let _ = hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .await;
}
