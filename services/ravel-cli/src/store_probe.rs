//! `ravel-cli store probe-create`: how a second create of a name fares while
//! the first is open (ADR-5567, "The prober, for the second request").
//!
//! The three arms are written over `ProbeClient` and `ProbeClock`, so
//! their timing is tested with neither HTTP nor real time. In the natural and
//! the late arm every upload is a task of its own, so one that hangs holds up
//! no other; the forced arm makes one pair after another. The tasks report what
//! happened as an `Event`, and only the `Ledger` counts.
//!
//! The waits of an arm run from the moment a request is handed to the HTTP
//! client, which the client tells it, and not from the call: a create can wait
//! for an access token in between.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use bytes::Bytes;
use ravel_object_store::create_probe::{
    CreateAnswer, CreateProbe, CreateResult, HELD_TAIL_BYTES, ReadAnswer,
};
use ravel_object_store::instrument::MonotonicClock;
use ravel_object_store::{ObjectStoreBackend, StoreError, is_addressable_key};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

use self::report::{
    Attempt, ContractBreak, Late, LateRead, Pair, Record, Refused, Requests, Row, Stopped,
    needs_more, overlapped, read_name,
};
pub use self::report::{
    EXIT_CONTRACT_BROKEN, EXIT_DECIDED, EXIT_UNDECIDED, REPORT_VERSION, Report,
};

mod report;

/// Ravel writes a tenant's data and its own control records under these.
const RAVEL_PREFIXES: [&str; 2] = ["t/", "sys/"];

/// How many prefixes the uploads are spread over.
const LANES: u64 = 4;

/// How often, and for how long, the name of a dropped create is read.
const FOLLOW_EVERY: Duration = Duration::from_secs(10);
const FOLLOW_READS: u64 = 70 * 60 / 10;

/// What a run does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Arm {
    /// Upload at a steady rate, and make a pair of each upload that is open
    /// for --overlap-after.
    Natural,
    /// Make each pair by stalling the first create before its last 64 KiB.
    Forced,
    /// Upload at a steady rate, drop each upload that is open for
    /// --late-after, and read its name for 70 minutes.
    Late,
}

impl Arm {
    fn name(self) -> &'static str {
        match self {
            Arm::Natural => "natural",
            Arm::Forced => "forced",
            Arm::Late => "late",
        }
    }

    /// `--pairs` when it is not given.
    pub const fn default_pairs(self) -> usize {
        match self {
            Arm::Natural => 100,
            Arm::Forced | Arm::Late => 20,
        }
    }
}

/// Arguments of `store probe-create`.
#[derive(Debug, Clone, clap::Args)]
pub struct ProbeCreateArgs {
    /// Which of the three measurements to make.
    #[arg(long, value_enum, default_value_t = Arm::Natural)]
    pub arm: Arm,
    /// Uploads sent each second in the natural and the late arm, at least 25.
    /// An upload that hangs does not lower the rate.
    #[arg(long, value_name = "PER_SECOND", default_value_t = 50,
          value_parser = clap::value_parser!(u64).range(25..))]
    pub rate: u64,
    /// Bytes of each object. They do not compress. The forced arm needs more
    /// than 65536, which is what it holds back.
    #[arg(long, value_name = "BYTES", default_value_t = 780_000,
          value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    pub object_bytes: usize,
    /// How long the request of the first create of a pair is open before the
    /// second is sent, in the natural and the forced arm. A wait for an access
    /// token before the request does not count.
    #[arg(long, value_name = "DURATION", default_value = "1s",
          value_parser = humantime::parse_duration)]
    pub overlap_after: Duration,
    /// Pairs to make. Omitted, 100 in the natural arm and 20 in the forced arm.
    /// Fewer than 100 do not decide. A pair whose second request or control was
    /// sent after the first create ended is not counted. The late arm makes
    /// none.
    #[arg(long, value_name = "COUNT",
          value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    pub pairs: Option<usize>,
    /// Pairs the natural arm goes on to when the first 100 leave it open: the
    /// second request was over 1 s in fewer than 10 of them, and it was over 1 s
    /// in 6 or more, or ended within 0.3 s of the first create in at least 6
    /// more than the control did. They are read over 300.
    #[arg(long, value_name = "COUNT", default_value_t = 300)]
    pub max_pairs: usize,
    /// PUTs after which no more are sent, whatever the run has found.
    #[arg(long, value_name = "COUNT", default_value_t = 1_000_000,
          value_parser = clap::value_parser!(u64).range(1..))]
    pub max_puts: u64,
    /// How long the request of an upload is open in the late arm before it is
    /// dropped. A wait for an access token before the request does not count.
    #[arg(long, value_name = "DURATION", default_value = "5s",
          value_parser = humantime::parse_duration)]
    pub late_after: Duration,
    /// Dropped creates the late arm follows.
    #[arg(long, value_name = "COUNT", default_value_t = 5,
          value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    pub late_count: usize,
    /// Write under this prefix. Omitted, `probe/` and a run id. A missing
    /// trailing slash is added. Refused under `t/` and `sys/`.
    #[arg(long, value_name = "PREFIX")]
    pub prefix: Option<String>,
    /// Do not delete the single uploads that were stored.
    #[arg(long)]
    pub keep_objects: bool,
    /// Print the report as one JSON object instead of text.
    #[arg(long)]
    pub json: bool,
}

/// The arguments, checked and with every default filled in.
#[derive(Debug, Clone)]
struct Settings {
    arm: Arm,
    /// Ends with a slash.
    prefix: String,
    /// In every name, so a second run under one prefix meets none of them.
    run: String,
    rate: u64,
    object_bytes: usize,
    overlap_after_ns: u64,
    pairs: usize,
    max_pairs: usize,
    max_puts: u64,
    late_after_ns: u64,
    late_count: usize,
    keep_objects: bool,
    request_timeout_ns: u64,
    on_gcs: bool,
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

impl Settings {
    fn new(
        args: &ProbeCreateArgs,
        run: &str,
        request_timeout: Duration,
        on_gcs: bool,
    ) -> anyhow::Result<Settings> {
        let mut prefix = args
            .prefix
            .clone()
            .unwrap_or_else(|| format!("probe/{run}/"));
        if !prefix.ends_with('/') {
            prefix.push('/');
        }
        if let Some(ravel) = RAVEL_PREFIXES.iter().find(|p| prefix.starts_with(**p)) {
            anyhow::bail!(
                "--prefix {prefix:?} is under {ravel}, where Ravel keeps its own objects"
            );
        }
        let pairs = args.pairs.unwrap_or(args.arm.default_pairs());
        anyhow::ensure!(
            args.arm != Arm::Natural || args.max_pairs >= pairs,
            "--max-pairs {} is under --pairs {pairs}",
            args.max_pairs
        );
        anyhow::ensure!(
            args.arm != Arm::Forced || args.object_bytes > HELD_TAIL_BYTES,
            "--arm forced holds back the last {HELD_TAIL_BYTES} bytes, so --object-bytes must be \
             more"
        );
        let (flag, wait) = match args.arm {
            Arm::Natural | Arm::Forced => ("--overlap-after", args.overlap_after),
            Arm::Late => ("--late-after", args.late_after),
        };
        anyhow::ensure!(
            wait < request_timeout,
            "{flag} {} is not under the request timeout of {}, at which an upload ends",
            humantime::format_duration(wait),
            humantime::format_duration(request_timeout)
        );
        let settings = Settings {
            arm: args.arm,
            prefix,
            run: run.to_string(),
            rate: args.rate,
            object_bytes: args.object_bytes,
            overlap_after_ns: nanos(args.overlap_after),
            pairs,
            max_pairs: args.max_pairs,
            max_puts: args.max_puts,
            late_after_ns: nanos(args.late_after),
            late_count: args.late_count,
            keep_objects: args.keep_objects,
            request_timeout_ns: nanos(request_timeout),
            on_gcs,
        };
        let name = settings.name(0);
        anyhow::ensure!(
            is_addressable_key(&name),
            "--prefix {:?} has characters or segments a request would rewrite",
            settings.prefix
        );
        Ok(settings)
    }

    fn name(&self, upload: u64) -> String {
        let Settings { prefix, run, .. } = self;
        format!("{prefix}{}/{run}.{upload:08}", upload % LANES)
    }

    /// The bytes of `name`: the same for each call, other bytes for each name,
    /// and nothing a compressor finds.
    fn bytes_of(&self, name: &str) -> Bytes {
        let mut data = vec![0; self.object_bytes];
        blake3::Hasher::new()
            .update(name.as_bytes())
            .finalize_xof()
            .fill(&mut data);
        Bytes::from(data)
    }

    /// PUTs the run sends at most.
    fn most_puts(&self) -> u64 {
        match self.arm {
            Arm::Natural | Arm::Late => self.max_puts,
            Arm::Forced => self.max_puts.min((self.pairs as u64).saturating_mul(3)),
        }
    }

    /// What the run may cost, for the operator to read before it starts.
    fn announcement(&self, bucket: &str) -> String {
        let puts = self.most_puts();
        let object_bytes = self.object_bytes as u64;
        // One after each refused PUT, and the late arm's own.
        let reads = match self.arm {
            Arm::Natural | Arm::Forced => puts,
            Arm::Late => puts.saturating_add(self.late_count as u64 * (FOLLOW_READS + 1)),
        };
        let rate = match self.arm {
            Arm::Natural | Arm::Late => format!("{} uploads a second", self.rate),
            Arm::Forced => "one pair after another".to_string(),
        };
        format!(
            "bucket: {bucket}\nprefix: {}\narm: {}\nrate: {rate}\nmost it may send: {puts} PUTs \
             with {} bytes, {reads} GETs that return {} bytes, {} deletes\n",
            self.prefix,
            self.arm.name(),
            puts.saturating_mul(object_bytes),
            reads.saturating_mul(object_bytes),
            if self.keep_objects { 0 } else { puts },
        )
    }
}

/// The store, as the arms use it. Each create and each read is one request.
/// `handed_over` gets the answer's `sent_nanos` as the request is handed to
/// the HTTP client, and is dropped when a create ends without a request.
#[async_trait]
trait ProbeClient: Send + Sync + 'static {
    async fn create(
        &self,
        name: &str,
        data: Bytes,
        handed_over: Option<oneshot::Sender<u64>>,
    ) -> CreateAnswer;
    /// The last 64 KiB of `data` are sent when `release` resolves.
    async fn create_with_held_tail(
        &self,
        name: &str,
        data: Bytes,
        release: oneshot::Receiver<()>,
        handed_over: Option<oneshot::Sender<u64>>,
    ) -> CreateAnswer;
    async fn read(&self, name: &str, expected: &Bytes) -> ReadAnswer;
    async fn delete(&self, name: &str) -> Result<(), StoreError>;
}

/// The clock the answers of a [`ProbeClient`] are stamped with, and the arms
/// wait on.
#[async_trait]
trait ProbeClock: MonotonicClock {
    /// Returns at once when `nanos` is past.
    async fn sleep_until(&self, nanos: u64);
}

/// tokio's clock, which a test can pause.
#[derive(Debug)]
struct TokioClock {
    origin: tokio::time::Instant,
}

impl TokioClock {
    fn new() -> Self {
        TokioClock {
            origin: tokio::time::Instant::now(),
        }
    }
}

impl MonotonicClock for TokioClock {
    fn now_nanos(&self) -> u64 {
        nanos(tokio::time::Instant::now().duration_since(self.origin))
    }
}

#[async_trait]
impl ProbeClock for TokioClock {
    async fn sleep_until(&self, nanos: u64) {
        tokio::time::sleep_until(self.origin + Duration::from_nanos(nanos)).await;
    }
}

/// The probe's own client for creates and reads, and the ordinary adapter,
/// retries and all, for deletes.
struct StoreClient {
    probe: CreateProbe,
    store: Arc<dyn ObjectStoreBackend>,
}

#[async_trait]
impl ProbeClient for StoreClient {
    async fn create(
        &self,
        name: &str,
        data: Bytes,
        handed_over: Option<oneshot::Sender<u64>>,
    ) -> CreateAnswer {
        self.probe.create(name, data, handed_over).await
    }

    async fn create_with_held_tail(
        &self,
        name: &str,
        data: Bytes,
        release: oneshot::Receiver<()>,
        handed_over: Option<oneshot::Sender<u64>>,
    ) -> CreateAnswer {
        self.probe
            .create_with_held_tail(name, data, release, handed_over)
            .await
    }

    async fn read(&self, name: &str, expected: &Bytes) -> ReadAnswer {
        self.probe.read(name, expected).await
    }

    async fn delete(&self, name: &str) -> Result<(), StoreError> {
        self.store.delete(name).await
    }
}

/// Which create of a pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    First,
    Second,
    Control,
}

/// What a task tells the run.
#[derive(Debug)]
enum Event {
    /// An upload that is in no pair ended.
    Single {
        name: String,
        answer: CreateAnswer,
    },
    /// The read after an upload in no pair was refused.
    SingleRead {
        name: String,
        attempt: Attempt,
        read: &'static str,
    },
    DeleteFailed {
        name: String,
        error: String,
    },
    PairStarted {
        pair: u64,
        name: String,
        control_name: String,
    },
    PairEnded {
        pair: u64,
        role: Role,
        answer: CreateAnswer,
    },
    PairRead {
        pair: u64,
        role: Role,
        read: &'static str,
    },
    Dropped {
        name: String,
        at: u64,
    },
    LateRead {
        name: String,
        read: LateRead,
    },
    Followed {
        name: String,
    },
}

/// How many requests, pairs and drops the tasks have taken. The limits are
/// checked where a task is about to act, so none is passed.
#[derive(Debug, Default)]
struct Taken {
    creates: AtomicU64,
    /// Pairs started, those that turned out not to overlap included.
    pairs: AtomicU64,
    /// Pairs that did not overlap. Another is made for each.
    not_overlapping: AtomicU64,
    /// Pairs to start, raised when the run goes on.
    most_pairs: AtomicU64,
    drops: AtomicU64,
    reads: AtomicU64,
    deletes: AtomicU64,
}

/// Adds `n` to `count` unless that passes `most`.
fn take(count: &AtomicU64, n: u64, most: u64) -> bool {
    count
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |taken| {
            taken.checked_add(n).filter(|sum| *sum <= most)
        })
        .is_ok()
}

/// What every task holds.
struct Shared<C, K> {
    client: C,
    clock: Arc<K>,
    settings: Settings,
    taken: Taken,
    events: mpsc::UnboundedSender<Event>,
}

impl<C: ProbeClient, K: ProbeClock> Shared<C, K> {
    fn emit(&self, event: Event) {
        // The receiver is gone only when the run is over.
        let _ = self.events.send(event);
    }

    fn take_create(&self) -> bool {
        take(&self.taken.creates, 1, self.settings.most_puts())
    }

    /// The second request and the control of one more pair.
    fn take_pair(&self) -> bool {
        let most = self.taken.most_pairs.load(Ordering::SeqCst)
            + self.taken.not_overlapping.load(Ordering::SeqCst);
        if !take(&self.taken.pairs, 1, most) {
            return false;
        }
        let taken = take(&self.taken.creates, 2, self.settings.most_puts());
        if !taken {
            self.taken.pairs.fetch_sub(1, Ordering::SeqCst);
        }
        taken
    }

    /// Waits until the request of `create` has been open for `wait`, and gives
    /// the time it was handed over, or the answer when `create` ends first.
    async fn open_for(
        &self,
        create: &mut (impl Future<Output = CreateAnswer> + Unpin),
        handed_over: oneshot::Receiver<u64>,
        wait: u64,
    ) -> Result<u64, CreateAnswer> {
        let due = async {
            let Ok(sent) = handed_over.await else {
                // No request was sent, and the end of `create` says so.
                return std::future::pending().await;
            };
            self.clock.sleep_until(sent.saturating_add(wait)).await;
            sent
        };
        tokio::select! {
            biased;
            answer = create => Err(answer),
            sent = due => Ok(sent),
        }
    }

    async fn read(&self, name: &str, expected: &Bytes) -> &'static str {
        self.taken.reads.fetch_add(1, Ordering::SeqCst);
        read_name(&self.client.read(name, expected).await)
    }

    /// The end of an upload that is in no pair.
    async fn single(&self, name: &str, data: &Bytes, answer: CreateAnswer) {
        let attempt = Attempt::new(&answer, 0);
        self.emit(Event::Single {
            name: name.to_string(),
            answer,
        });
        if attempt.is_refused() {
            let read = self.read(name, data).await;
            self.emit(Event::SingleRead {
                name: name.to_string(),
                attempt,
                read,
            });
        } else if attempt.is_created() && !self.settings.keep_objects {
            self.taken.deletes.fetch_add(1, Ordering::SeqCst);
            if let Err(e) = self.client.delete(name).await {
                self.emit(Event::DeleteFailed {
                    name: name.to_string(),
                    error: e.to_string(),
                });
            }
        }
    }

    /// Waits for one create of a pair, and reads its name if it was refused.
    async fn pair_create(
        &self,
        pair: u64,
        role: Role,
        name: &str,
        data: &Bytes,
        create: impl Future<Output = CreateAnswer>,
        ended: Option<oneshot::Sender<()>>,
    ) -> Attempt {
        let answer = create.await;
        if let Some(ended) = ended {
            // Nobody waits when the first request was released already.
            let _ = ended.send(());
        }
        let attempt = Attempt::new(&answer, 0);
        self.emit(Event::PairEnded { pair, role, answer });
        if attempt.is_refused() {
            let read = self.read(name, data).await;
            self.emit(Event::PairRead { pair, role, read });
        }
        attempt
    }

    /// Calls the second create and the control at one instant, and waits for
    /// both and for `first`, which is open. `ended` learns when the second
    /// create ended.
    async fn pair(
        &self,
        pair: u64,
        name: &str,
        data: &Bytes,
        first: impl Future<Output = CreateAnswer>,
        ended: Option<oneshot::Sender<()>>,
    ) {
        let control_name = format!("{name}.control");
        self.emit(Event::PairStarted {
            pair,
            name: name.to_string(),
            control_name: control_name.clone(),
        });
        let second = self.client.create(name, data.clone(), None);
        let control = self.client.create(&control_name, data.clone(), None);
        let (second, control, first) = tokio::join!(
            self.pair_create(pair, Role::Second, name, data, second, ended),
            self.pair_create(pair, Role::Control, &control_name, data, control, None),
            self.pair_create(pair, Role::First, name, data, first, None),
        );
        if !overlapped(&first, &second, &control) {
            self.taken.not_overlapping.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// One upload of the natural arm.
    async fn natural(&self, upload: u64) {
        let name = self.settings.name(upload);
        let data = self.settings.bytes_of(&name);
        let (hand_over, handed_over) = oneshot::channel();
        let mut first = self.client.create(&name, data.clone(), Some(hand_over));
        let wait = self.settings.overlap_after_ns;
        let answer = match self.open_for(&mut first, handed_over, wait).await {
            Err(answer) => answer,
            Ok(_) if self.take_pair() => {
                return self.pair(upload, &name, &data, first, None).await;
            }
            Ok(_) => first.await,
        };
        self.single(&name, &data, answer).await;
    }

    /// The forced arm, one pair after another. A pair that did not overlap is
    /// made again as long as the PUTs of [`Settings::most_puts`] last.
    async fn forced(&self) {
        let asked = self.settings.pairs as u64;
        for upload in 0.. {
            let again = self.taken.not_overlapping.load(Ordering::SeqCst);
            if upload >= asked + again || !self.take_create() {
                return;
            }
            let name = self.settings.name(upload);
            let data = self.settings.bytes_of(&name);
            let (release, released) = oneshot::channel();
            let (hand_over, handed_over) = oneshot::channel();
            let mut first =
                self.client
                    .create_with_held_tail(&name, data.clone(), released, Some(hand_over));
            let wait = self.settings.overlap_after_ns;
            let sent = match self.open_for(&mut first, handed_over, wait).await {
                Ok(sent) => sent,
                Err(answer) => {
                    self.single(&name, &data, answer).await;
                    continue;
                }
            };
            if !self.take_pair() {
                let _ = release.send(());
                let answer = first.await;
                self.single(&name, &data, answer).await;
                return;
            }
            let (ended, second_ended) = oneshot::channel();
            let releaser = async {
                tokio::select! {
                    _ = second_ended => {}
                    () = self.clock.sleep_until(sent + self.settings.request_timeout_ns) => {}
                }
                // The first create is gone when its own timeout ended it.
                let _ = release.send(());
            };
            tokio::join!(
                self.pair(upload, &name, &data, first, Some(ended)),
                releaser
            );
        }
    }
}

impl<C: ProbeClient, K: ProbeClock> Shared<C, K> {
    /// One upload of the late arm.
    async fn late(self: Arc<Self>, upload: u64) {
        let name = self.settings.name(upload);
        let data = self.settings.bytes_of(&name);
        let (hand_over, handed_over) = oneshot::channel();
        let mut create = self.client.create(&name, data.clone(), Some(hand_over));
        let wait = self.settings.late_after_ns;
        let most = self.settings.late_count as u64;
        let answer = match self.open_for(&mut create, handed_over, wait).await {
            Err(answer) => answer,
            Ok(_) if take(&self.taken.drops, 1, most) => {
                drop(create);
                return self.follow(name, data).await;
            }
            Ok(_) => create.await,
        };
        self.single(&name, &data, answer).await;
    }

    /// Reads the name of a create that was just dropped, now and every 10 s
    /// for 70 minutes. Each read is a task, so a slow one delays no other.
    async fn follow(self: Arc<Self>, name: String, data: Bytes) {
        let at = self.clock.now_nanos();
        self.emit(Event::Dropped {
            name: name.clone(),
            at,
        });
        let mut reads = JoinSet::new();
        for read in 0..=FOLLOW_READS {
            let asked_ns = read * nanos(FOLLOW_EVERY);
            self.clock.sleep_until(at + asked_ns).await;
            let (shared, name, data) = (Arc::clone(&self), name.clone(), data.clone());
            reads.spawn(async move {
                let read = shared.read(&name, &data).await;
                shared.emit(Event::LateRead {
                    name,
                    read: LateRead { asked_ns, read },
                });
            });
        }
        while reads.join_next().await.is_some() {}
        self.emit(Event::Followed { name });
    }
}

/// A pair some of whose creates may still be open.
#[derive(Debug)]
struct OpenPair {
    name: String,
    control_name: String,
    first: Option<Attempt>,
    second: Option<Attempt>,
    control: Option<Attempt>,
}

impl OpenPair {
    fn attempt(&mut self, role: Role) -> &mut Option<Attempt> {
        match role {
            Role::First => &mut self.first,
            Role::Second => &mut self.second,
            Role::Control => &mut self.control,
        }
    }

    /// The pair, once every create has ended and every refused name is read.
    fn finished(&self) -> Option<Pair> {
        let pair = Pair {
            name: self.name.clone(),
            control_name: self.control_name.clone(),
            first: self.first.clone()?,
            second: self.second.clone()?,
            control: self.control.clone()?,
        };
        pair.attempts()
            .iter()
            .all(|a| !a.is_refused() || a.read.is_some())
            .then_some(pair)
    }
}

/// What the run has learnt so far.
#[derive(Debug, Default)]
struct Ledger {
    start: u64,
    open: BTreeMap<u64, OpenPair>,
    pairs: Vec<Pair>,
    not_overlapping: Vec<Pair>,
    refused: Vec<Refused>,
    breaks: Vec<ContractBreak>,
    late: Vec<Late>,
    upload_times: Vec<u64>,
    upload_failures: BTreeMap<String, u64>,
    failure_details: BTreeMap<String, String>,
    deletes_failed: u64,
}

impl Ledger {
    /// Counts the end of a first create.
    fn upload_ended(&mut self, answer: &CreateAnswer) {
        self.upload_times
            .push(answer.ended_nanos.saturating_sub(answer.sent_nanos));
        if answer.result.is_created() {
            return;
        }
        let kind = match &answer.result {
            CreateResult::Status(status) => format!("http {status}"),
            CreateResult::Failed { kind, detail } => {
                self.failure_details
                    .entry(kind.name().to_string())
                    .or_insert_with(|| detail.clone());
                kind.name().to_string()
            }
        };
        *self.upload_failures.entry(kind).or_default() += 1;
    }

    fn breaks(&mut self, row: Row, name: &str) {
        self.breaks.push(ContractBreak {
            row,
            name: name.to_string(),
        });
    }

    fn check_refusal(&mut self, name: &str, attempt: &Attempt) {
        if attempt.status == Some(412) && attempt.read == Some("absent") {
            self.breaks(Row::RefusedWithoutObject, name);
        }
    }

    fn apply(&mut self, event: Event) {
        match event {
            Event::Single { name, answer } => {
                tracing::debug!(name, ?answer, "upload ended");
                self.upload_ended(&answer);
            }
            Event::SingleRead {
                name,
                mut attempt,
                read,
            } => {
                attempt.sent_ns = attempt.sent_ns.saturating_sub(self.start);
                attempt.ended_ns = attempt.ended_ns.saturating_sub(self.start);
                attempt.read = Some(read);
                self.check_refusal(&name, &attempt);
                self.refused.push(Refused { name, attempt });
            }
            Event::DeleteFailed { name, error } => {
                tracing::warn!(name, error, "an upload could not be deleted");
                self.deletes_failed += 1;
            }
            Event::PairStarted {
                pair,
                name,
                control_name,
            } => {
                let open = OpenPair {
                    name,
                    control_name,
                    first: None,
                    second: None,
                    control: None,
                };
                self.open.insert(pair, open);
            }
            Event::PairEnded { pair, role, answer } => {
                if role == Role::First {
                    self.upload_ended(&answer);
                }
                let Some(open) = self.open.get_mut(&pair) else {
                    return;
                };
                *open.attempt(role) = Some(Attempt::new(&answer, self.start));
                let created = |a: &Option<Attempt>| a.as_ref().is_some_and(Attempt::is_created);
                if role != Role::Control && created(&open.first) && created(&open.second) {
                    let name = open.name.clone();
                    self.breaks(Row::CreatedTwice, &name);
                }
                self.finish(pair);
            }
            Event::PairRead { pair, role, read } => {
                let Some(open) = self.open.get_mut(&pair) else {
                    return;
                };
                let name = match role {
                    Role::Control => open.control_name.clone(),
                    Role::First | Role::Second => open.name.clone(),
                };
                let Some(attempt) = open.attempt(role) else {
                    return;
                };
                attempt.read = Some(read);
                let attempt = attempt.clone();
                self.check_refusal(&name, &attempt);
                self.finish(pair);
            }
            Event::Dropped { name, at } => self.late.push(Late {
                name,
                dropped_ns: at.saturating_sub(self.start),
                ..Late::default()
            }),
            Event::LateRead { name, read } => {
                if let Some(late) = self.late.iter_mut().find(|l| l.name == name) {
                    late.reads.push(read);
                }
            }
            Event::Followed { name } => {
                if let Some(late) = self.late.iter_mut().find(|l| l.name == name) {
                    late.complete = true;
                }
            }
        }
    }

    fn finish(&mut self, pair: u64) {
        if let Some(finished) = self.open.get(&pair).and_then(OpenPair::finished) {
            self.open.remove(&pair);
            if overlapped(&finished.first, &finished.second, &finished.control) {
                self.pairs.push(finished);
            } else {
                self.not_overlapping.push(finished);
            }
        }
    }
}

/// Runs the arm of `settings` until it is done, out of PUTs or contradicted by
/// the store, or `stop` resolves.
async fn probe<C: ProbeClient, K: ProbeClock>(
    client: C,
    clock: Arc<K>,
    settings: Settings,
    stop: impl Future<Output = ()>,
) -> anyhow::Result<Record> {
    let (events, mut received) = mpsc::unbounded_channel();
    let taken = Taken::default();
    taken
        .most_pairs
        .store(settings.pairs as u64, Ordering::SeqCst);
    let start = clock.now_nanos();
    let arm = settings.arm;
    let (pairs, max_pairs) = (settings.pairs, settings.max_pairs);
    let (rate, late_count) = (settings.rate, settings.late_count);
    let shared = Arc::new(Shared {
        client,
        clock: Arc::clone(&clock),
        settings,
        taken,
        events,
    });
    let mut ledger = Ledger {
        start,
        ..Ledger::default()
    };
    let mut target = pairs;
    let mut tasks = JoinSet::new();
    let mut uploads = 0u64;
    let mut sending = arm != Arm::Forced;
    if arm == Arm::Forced {
        let shared = Arc::clone(&shared);
        tasks.spawn(async move { shared.forced().await });
    }
    tokio::pin!(stop);
    let cut_short = loop {
        // The tasks' events are all in the channel once the tasks are over.
        if !sending && tasks.is_empty() && received.is_empty() {
            break None;
        }
        let due = start + (u128::from(uploads) * 1_000_000_000 / u128::from(rate)) as u64;
        tokio::select! {
            biased;
            () = &mut stop => break Some(Stopped::Interrupted),
            Some(event) = received.recv() => {
                ledger.apply(event);
                if !ledger.breaks.is_empty() {
                    break Some(Stopped::ContractBroken);
                }
                if arm == Arm::Natural && ledger.pairs.len() >= target {
                    if target < max_pairs && needs_more(&ledger.pairs) {
                        target = max_pairs;
                        shared.taken.most_pairs.store(target as u64, Ordering::SeqCst);
                    } else {
                        sending = false;
                    }
                }
                if arm == Arm::Late && ledger.late.len() >= late_count {
                    sending = false;
                }
            }
            Some(ended) = tasks.join_next(), if !tasks.is_empty() => {
                ended.context("a task of the probe failed")?;
            }
            () = clock.sleep_until(due), if sending => {
                if shared.take_create() {
                    let (shared, upload) = (Arc::clone(&shared), uploads);
                    tasks.spawn(async move {
                        match arm {
                            Arm::Late => shared.late(upload).await,
                            Arm::Natural | Arm::Forced => shared.natural(upload).await,
                        }
                    });
                    uploads += 1;
                } else {
                    sending = false;
                }
            }
        }
    };
    tasks.shutdown().await;
    while let Ok(event) = received.try_recv() {
        ledger.apply(event);
    }
    let complete = match arm {
        Arm::Natural | Arm::Forced => ledger.pairs.len() >= target,
        Arm::Late => ledger.late.iter().filter(|l| l.complete).count() >= late_count,
    };
    // A break can be among the events that were still in the channel.
    let stopped = match (ledger.breaks.is_empty(), cut_short) {
        (false, _) => Stopped::ContractBroken,
        (true, Some(stopped)) => stopped,
        (true, None) if complete => Stopped::Completed,
        (true, None) => Stopped::Short,
    };
    let taken = &shared.taken;
    let count = |n: &AtomicU64| n.load(Ordering::SeqCst);
    let requests = Requests {
        creates: count(&taken.creates),
        reads: count(&taken.reads),
        deletes: count(&taken.deletes),
    };
    Ok(Record {
        pairs: ledger.pairs,
        not_overlapping: ledger.not_overlapping,
        pairs_unfinished: ledger.open.len(),
        refused: ledger.refused,
        breaks: ledger.breaks,
        late: ledger.late,
        upload_times: ledger.upload_times,
        uploads_sent: requests.creates - 2 * count(&taken.pairs),
        upload_failures: ledger.upload_failures,
        failure_details: ledger.failure_details,
        deletes_failed: ledger.deletes_failed,
        requests,
        stopped,
    })
}

/// Refuses a bucket that holds anything of Ravel's.
async fn refuse_ravel_bucket(store: &dyn ObjectStoreBackend) -> anyhow::Result<()> {
    for prefix in RAVEL_PREFIXES {
        let mut token = None;
        loop {
            let page = store
                .list(prefix, token.take())
                .await
                .with_context(|| format!("could not list {prefix} to see that it is empty"))?;
            let found = page
                .objects
                .first()
                .map(|object| object.key.clone())
                .or_else(|| page.unaddressable.first().map(|key| format!("{key:?}")));
            if let Some(key) = found {
                anyhow::bail!(
                    "the bucket holds {key}: {prefix} is where Ravel keeps its objects. Run the \
                     probe against an empty bucket of its own"
                );
            }
            token = page.next;
            if token.is_none() {
                break;
            }
        }
    }
    Ok(())
}

/// Runs the command and returns its exit code. What the run may send goes to
/// `notes` before the first upload, and the report to `out`.
pub async fn run(
    args: &crate::store::StoreArgs,
    probe_args: &ProbeCreateArgs,
    stop: impl Future<Output = ()>,
    notes: &mut dyn Write,
    out: &mut dyn Write,
) -> anyhow::Result<i32> {
    let clock = Arc::new(TokioClock::new());
    // Before the adapter: it refuses a backend that cannot be probed, and the
    // Azure adapter sends a request when it is built.
    let create = crate::store::build_create_probe(args, Arc::clone(&clock) as _)?;
    let on_gcs = args.store_kind() == crate::store::StoreKind::Gcs;
    let run = uuid::Uuid::new_v4().simple().to_string();
    let settings = Settings::new(probe_args, &run, create.request_timeout(), on_gcs)?;
    let store = crate::store::build_store(args)?.harness();
    refuse_ravel_bucket(store.as_ref()).await?;
    let bucket = args.backend_identity();
    write!(notes, "{}", settings.announcement(&bucket))?;
    notes.flush()?;

    let client = StoreClient {
        probe: create,
        store,
    };
    let record = probe(client, clock, settings.clone(), stop).await?;
    let report = Report::new(&bucket, &settings, record);
    if probe_args.json {
        serde_json::to_writer_pretty(&mut *out, &report)?;
        writeln!(out)?;
    } else {
        write!(out, "{}", report.text())?;
    }
    out.flush()?;
    Ok(report.exit_code)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;
