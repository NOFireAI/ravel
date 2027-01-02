//! What a `store probe-create` run found: the counts over its pairs, the rows
//! of ADR-5567's table they select, and the report in text and JSON.

use std::collections::BTreeMap;
use std::fmt::{Display, Write as _};

use ravel_object_store::create_probe::{CreateAnswer, CreateResult, FailureKind, ReadAnswer};
use serde::Serialize;

use super::{Arm, Settings};

/// Version of the JSON form. A change that removes or renames a field, or
/// changes what one means, raises it; a new field does not.
pub const REPORT_VERSION: u32 = 1;

/// The counts decide.
pub const EXIT_DECIDED: i32 = 0;
/// The counts do not decide, too few pairs included.
pub const EXIT_UNDECIDED: i32 = 1;
/// The store broke the create-if-absent contract.
pub const EXIT_CONTRACT_BROKEN: i32 = 3;

/// Pairs the table of the ADR is read over.
pub(super) const FIRST_WINDOW: usize = 100;
/// Pairs it is read over when the first window does not decide.
pub(super) const SECOND_WINDOW: usize = 300;

/// A request open longer than this is slow.
const SLOW_NS: u64 = 1_000_000_000;
/// Two requests that end no further apart than this ended together.
const TOGETHER_NS: u64 = 300_000_000;
/// A dropped create that lands later than this is reported as a row.
const LATE_LANDING_NS: u64 = 60_000_000_000;
/// One that lands later than this is evidence of the late-create exposure.
const EXPOSED_LANDING_NS: u64 = 65 * 60 * 1_000_000_000;

/// One create of a pair, or one upload, with times from the run's start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(super) struct Attempt {
    /// When the request was handed to the HTTP client, or, for a create that
    /// ended without one, when it was called.
    pub sent_ns: u64,
    pub ended_ns: u64,
    /// The status the store answered with, or `null`.
    pub status: Option<u16>,
    /// Why there was no answer: `timeout`, `connect`, `dropped`, `not_sent` or
    /// `other`.
    pub failure: Option<&'static str>,
    /// What the name held after a 409 or a 412, or `null` after any other end.
    pub read: Option<&'static str>,
}

impl Attempt {
    pub fn new(answer: &CreateAnswer, start: u64) -> Self {
        let (status, failure) = match &answer.result {
            CreateResult::Status(status) => (Some(*status), None),
            CreateResult::Failed { kind, .. } => (None, Some(kind.name())),
        };
        Attempt {
            sent_ns: answer.sent_nanos.saturating_sub(start),
            ended_ns: answer.ended_nanos.saturating_sub(start),
            status,
            failure,
            read: None,
        }
    }

    pub fn is_created(&self) -> bool {
        matches!(self.status, Some(200..=299))
    }

    /// A 409 or a 412, after which the name is read.
    pub fn is_refused(&self) -> bool {
        matches!(self.status, Some(409 | 412))
    }

    /// Whether the end says what the store made of the create.
    fn is_answered(&self) -> bool {
        self.is_created() || self.is_refused()
    }

    fn was_sent(&self) -> bool {
        self.failure != Some(FailureKind::NotSent.name())
    }

    fn is_slow(&self) -> bool {
        self.ended_ns.saturating_sub(self.sent_ns) > SLOW_NS
    }

    fn ended_with(&self, other: &Attempt) -> bool {
        self.ended_ns.abs_diff(other.ended_ns) <= TOGETHER_NS
    }

    fn is_412_with(&self, read: &str) -> bool {
        self.status == Some(412) && self.read == Some(read)
    }
}

pub(super) fn read_name(read: &ReadAnswer) -> &'static str {
    match read {
        ReadAnswer::Absent => "absent",
        ReadAnswer::Same => "same",
        ReadAnswer::Other => "other",
        ReadAnswer::Failed(_) => "failed",
    }
}

/// A name created twice and its control, all three ended and read.
#[derive(Debug, Clone, Serialize)]
pub(super) struct Pair {
    pub name: String,
    pub control_name: String,
    pub first: Attempt,
    pub second: Attempt,
    pub control: Attempt,
}

impl Pair {
    pub fn attempts(&self) -> [&Attempt; 3] {
        [&self.first, &self.second, &self.control]
    }
}

/// Whether the requests of the second create and of the control were both
/// handed over while the first one's was open. Only then are the three a pair.
/// A first create that got no connection was never open at the store.
pub(super) fn overlapped(first: &Attempt, second: &Attempt, control: &Attempt) -> bool {
    first.failure != Some(FailureKind::Connect.name())
        && [second, control]
            .iter()
            .all(|a| a.was_sent() && a.sent_ns < first.ended_ns)
}

/// The counts over the first pairs, in order of the second request's send.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub(super) struct Counts {
    pub pairs: usize,
    pub second_over_1s: usize,
    pub control_over_1s: usize,
    pub both_over_1s: usize,
    pub second_ended_before_first: usize,
    /// Those of the line above whose second request got a 2xx, a 409 or a 412.
    pub second_answered_before_first: usize,
    pub second_ended_within_300ms_of_first: usize,
    /// The chance level of the line above.
    pub control_ended_within_300ms_of_first: usize,
    /// The first of the two lines above less the second. Negative when the
    /// control ended with the first more often.
    pub excess_ended_within_300ms_of_first: i64,
    /// Any of the three creates of a pair.
    pub answers_409: usize,
    pub answers_412_name_absent: usize,
    pub answers_412_other_bytes: usize,
    /// 412s whose name could not be read, so none of the rows above has them.
    pub answers_412_read_failed: usize,
    pub pairs_with_two_2xx: usize,
    /// Second requests that ended with neither a 2xx, a 409 nor a 412. They
    /// are in the counts of times above, and not in
    /// `second_answered_before_first`.
    pub second_failed: usize,
}

impl Counts {
    pub fn of(pairs: &[Pair]) -> Counts {
        let pairs_where = |is: &dyn Fn(&Pair) -> bool| pairs.iter().filter(|p| is(p)).count();
        let answers = |is: &dyn Fn(&Attempt) -> bool| {
            pairs
                .iter()
                .flat_map(Pair::attempts)
                .filter(|a| is(a))
                .count()
        };
        Counts {
            pairs: pairs.len(),
            second_over_1s: pairs_where(&|p| p.second.is_slow()),
            control_over_1s: pairs_where(&|p| p.control.is_slow()),
            both_over_1s: pairs_where(&|p| p.second.is_slow() && p.control.is_slow()),
            second_ended_before_first: pairs_where(&|p| p.second.ended_ns < p.first.ended_ns),
            second_answered_before_first: pairs_where(&|p| {
                p.second.is_answered() && p.second.ended_ns < p.first.ended_ns
            }),
            second_ended_within_300ms_of_first: pairs_where(&|p| p.second.ended_with(&p.first)),
            control_ended_within_300ms_of_first: pairs_where(&|p| p.control.ended_with(&p.first)),
            excess_ended_within_300ms_of_first: pairs
                .iter()
                .map(|p| {
                    i64::from(p.second.ended_with(&p.first))
                        - i64::from(p.control.ended_with(&p.first))
                })
                .sum(),
            answers_409: answers(&|a| a.status == Some(409)),
            answers_412_name_absent: answers(&|a| a.is_412_with("absent")),
            answers_412_other_bytes: answers(&|a| a.is_412_with("other")),
            answers_412_read_failed: answers(&|a| a.is_412_with("failed")),
            pairs_with_two_2xx: pairs_where(&|p| p.first.is_created() && p.second.is_created()),
            second_failed: pairs_where(&|p| !p.second.is_answered()),
        }
    }

    /// Whether `count` is at most `percent` of the pairs.
    fn at_most(&self, count: usize, percent: usize) -> bool {
        count * 100 <= percent * self.pairs
    }

    fn at_least(&self, count: usize, percent: usize) -> bool {
        count * 100 >= percent * self.pairs
    }

    /// The rows that are read from shares of the pairs. None under 100 pairs.
    pub fn share_rows(&self) -> Vec<Row> {
        if self.pairs < FIRST_WINDOW {
            return Vec::new();
        }
        // A negative excess is no sign that the first create holds the second.
        let excess = usize::try_from(self.excess_ended_within_300ms_of_first).unwrap_or(0);
        let all_read = self.pairs >= SECOND_WINDOW;
        let slow_is_rare = self.at_most(self.second_over_1s, 5);
        let slow_is_common = self.at_least(self.second_over_1s, 10);
        let excess_is_low = self.at_most(excess, 5);
        // 100 pairs show an excess of 10 percent by chance too often.
        let excess_is_high = all_read && self.at_least(excess, 10);
        let mut rows = Vec::new();
        // At most one of the first three rows applies: the first needs both
        // shares at 5 percent or less, the second needs one of them at 10 or
        // more, and the third rules both of those out.
        if slow_is_rare && excess_is_low && self.at_least(self.second_answered_before_first, 90) {
            rows.push(Row::LikeAnotherKey);
        }
        if slow_is_common || excess_is_high {
            rows.push(Row::HeldByTheFirst);
        }
        // The row sends the run on to 300 pairs, so it is not a reading there.
        if !all_read && !slow_is_common && !(slow_is_rare && excess_is_low) {
            rows.push(Row::NotDecided);
        }
        if self.at_least(self.both_over_1s, 10) {
            rows.push(Row::BothSlow);
        }
        rows
    }
}

/// A row of the table in ADR-5567, "The prober, for the second request".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Row {
    LikeAnotherKey,
    HeldByTheFirst,
    NotDecided,
    BothSlow,
    ConflictOnGcs,
    RefusedWithoutObject,
    CreatedTwice,
    LateLanding,
}

impl Row {
    /// The name, the result, and what it changes.
    fn texts(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Row::LikeAnotherKey => (
                "like-another-key",
                "the second request is over 1 s in at most 5 percent of the pairs, is answered \
                 with a 2xx, a 409 or a 412 before the first ends in 90 percent or more, and ends \
                 within 0.3 s of the first more often than the control by at most 5 percent of \
                 the pairs: it behaves like a request on another key",
                "a follow-up decision may add a second request",
            ),
            Row::HeldByTheFirst => (
                "held-by-the-first",
                "the second request is over 1 s in 10 percent of the pairs or more, or, over 300 \
                 pairs, ends within 0.3 s of the first more often than the control by 10 percent \
                 of the pairs or more: the name, or the first request in progress, holds it",
                "no second request; the next lever is the ceiling",
            ),
            Row::NotDecided => (
                "not-decided",
                "over fewer than 300 pairs, the second request is over 1 s in under 10 percent of \
                 them, and it is over 1 s in more than 5 percent, or ends within 0.3 s of the \
                 first more often than the control by more than 5 percent: not decided",
                "the same shares are read over 300 pairs",
            ),
            Row::BothSlow => (
                "both-slow",
                "the second request and the control are both over 1 s in 10 percent of the pairs \
                 or more: the hang is tied neither to a name nor to a connection",
                "no second request",
            ),
            Row::ConflictOnGcs => (
                "conflict-on-gcs",
                "a create on GCS was answered 409: an AlreadyExists with no stored object is \
                 possible there",
                "no second request before the GCS adapter confirms a 409",
            ),
            Row::RefusedWithoutObject => (
                "refused-without-object",
                "a create was answered 412 and the name holds no object: a 412 is not proof of a \
                 stored object on this store",
                "stop; this goes to the qualification suite",
            ),
            Row::CreatedTwice => (
                "created-twice",
                "two creates of one name were both answered 2xx: the store breaks \
                 create-if-absent",
                "stop; this goes to the qualification suite",
            ),
            Row::LateLanding => (
                "late-landing",
                "a dropped create landed more than 60 s after it was dropped",
                "after 65 minutes it is evidence of the late-create exposure, which is settled \
                 before any second request",
            ),
        }
    }
}

/// A way in which the store broke create-if-absent.
#[derive(Debug, Clone, Serialize)]
pub(super) struct ContractBreak {
    #[serde(serialize_with = "row_name")]
    pub row: Row,
    pub name: String,
}

fn row_name<S: serde::Serializer>(row: &Row, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(row.texts().0)
}

/// A create that is in no pair and was answered 409 or 412.
#[derive(Debug, Clone, Serialize)]
pub(super) struct Refused {
    pub name: String,
    #[serde(flatten)]
    pub attempt: Attempt,
}

/// One read of a dropped create's name, with times from the drop.
#[derive(Debug, Clone, Copy)]
pub(super) struct LateRead {
    pub asked_ns: u64,
    pub read: &'static str,
}

/// A dropped create whose name was followed.
#[derive(Debug, Clone, Default)]
pub(super) struct Late {
    pub name: String,
    /// From the run's start.
    pub dropped_ns: u64,
    /// In the order the answers came.
    pub reads: Vec<LateRead>,
    /// Every read of the 70 minutes has ended.
    pub complete: bool,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct LateReport {
    name: String,
    /// From the run's start. The times below are from the drop.
    dropped_ns: u64,
    followed_to_the_end: bool,
    reads: usize,
    reads_failed: usize,
    /// When the last read that found no object before the first that found one
    /// was sent, or the last of all when none found one.
    last_absent_ns: Option<u64>,
    /// When the first read that found the object was sent.
    first_seen_ns: Option<u64>,
    /// Whether it landed more than 60 s after the drop. `null` when reads that
    /// failed leave that open.
    landed_after_60s: Option<bool>,
    /// Whether it landed more than 65 minutes after the drop, the same way.
    landed_after_65min: Option<bool>,
}

impl Late {
    fn report(&self) -> LateReport {
        let mut reads = self.reads.clone();
        reads.sort_by_key(|r| r.asked_ns);
        let seen = reads
            .iter()
            .position(|r| matches!(r.read, "same" | "other"));
        let before = &reads[..seen.unwrap_or(reads.len())];
        let last_absent_ns = before
            .iter()
            .rfind(|r| r.read == "absent")
            .map(|r| r.asked_ns);
        let first_seen_ns = seen.map(|at| reads[at].asked_ns);
        // The reads are 10 s apart, so an object absent before the limit and
        // first seen after it leaves the question open only when a read
        // between the two failed.
        let landed_after = |limit: u64| match first_seen_ns {
            Some(seen) if seen <= limit => Some(false),
            Some(_) if last_absent_ns.is_some_and(|absent| absent >= limit) => Some(true),
            Some(_) => None,
            None => {
                let last_read = reads.last().map(|r| r.read);
                (self.complete && last_read == Some("absent")).then_some(false)
            }
        };
        LateReport {
            name: self.name.clone(),
            dropped_ns: self.dropped_ns,
            followed_to_the_end: self.complete,
            reads: reads.len(),
            reads_failed: reads.iter().filter(|r| r.read == "failed").count(),
            last_absent_ns,
            first_seen_ns,
            landed_after_60s: landed_after(LATE_LANDING_NS),
            landed_after_65min: landed_after(EXPOSED_LANDING_NS),
        }
    }
}

/// Why the run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Stopped {
    /// The pairs, or the dropped creates, asked for are done.
    Completed,
    /// The PUTs the run may send were used up first, or an attempt of the
    /// forced arm ended before its second request was due.
    Short,
    Interrupted,
    ContractBroken,
}

/// Everything a run recorded.
#[derive(Debug)]
pub(super) struct Record {
    /// Pairs all of whose creates have ended and been read.
    pub pairs: Vec<Pair>,
    /// The same of creates that did not overlap. They are no pairs.
    pub not_overlapping: Vec<Pair>,
    /// Pairs that had not when the run ended.
    pub pairs_unfinished: usize,
    pub refused: Vec<Refused>,
    pub breaks: Vec<ContractBreak>,
    pub late: Vec<Late>,
    pub upload_times: Vec<u64>,
    pub uploads_sent: u64,
    pub upload_failures: BTreeMap<String, u64>,
    /// The first error text of each kind of failure.
    pub failure_details: BTreeMap<String, String>,
    pub deletes_failed: u64,
    pub requests: Requests,
    pub stopped: Stopped,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub(super) struct Requests {
    pub creates: u64,
    pub reads: u64,
    pub deletes: u64,
}

#[derive(Debug, Serialize)]
struct Uploads {
    /// First creates called, those of the pairs, the dropped ones and those
    /// that ended with no request included.
    sent: u64,
    /// Those that ended, whatever the answer. The times are over these.
    ended: usize,
    failures: BTreeMap<String, u64>,
    failure_details: BTreeMap<String, String>,
    p50_ns: Option<u64>,
    p99_ns: Option<u64>,
    p99_9_ns: Option<u64>,
}

#[derive(Debug, Serialize)]
struct RowReport {
    row: &'static str,
    result: &'static str,
    what_changes: &'static str,
}

/// The report. Its JSON form is this struct.
#[derive(Debug, Serialize)]
pub struct Report {
    version: u32,
    bucket: String,
    prefix: String,
    arm: &'static str,
    /// `null` in the forced arm, which makes one pair after another.
    rate_per_second: Option<u64>,
    object_bytes: usize,
    request_timeout_ns: u64,
    stopped: Stopped,
    pub exit_code: i32,
    decided: bool,
    /// The rows the counts select.
    rows: Vec<RowReport>,
    pairs_asked: usize,
    pairs_unfinished: usize,
    first_100: Counts,
    /// `null` unless the first 100 pairs left it open and there are 300.
    first_300: Option<Counts>,
    /// Every 409 of the run, in a pair or not.
    answers_409: usize,
    contract_breaks: Vec<ContractBreak>,
    pairs: Vec<Pair>,
    /// Creates made as a pair whose second request or control was not sent
    /// while the first was open. They are in no count over the pairs.
    not_overlapping: Vec<Pair>,
    /// 409s and 412s of creates that are in no pair.
    refused_uploads: Vec<Refused>,
    late: Vec<LateReport>,
    uploads: Uploads,
    requests: Requests,
    deletes_failed: u64,
}

/// The value at `per_mille` of `sorted` by nearest rank.
fn percentile(sorted: &[u64], per_mille: usize) -> Option<u64> {
    let rank = (sorted.len() * per_mille).div_ceil(1000);
    sorted.get(rank.saturating_sub(1)).copied()
}

/// Whether the first 100 of `pairs` send the run on to 300.
pub(super) fn needs_more(pairs: &[Pair]) -> bool {
    let window = window(pairs, FIRST_WINDOW);
    Counts::of(&window).share_rows().contains(&Row::NotDecided)
}

/// The first `n` of `pairs` in order of the second request's send.
fn window(pairs: &[Pair], n: usize) -> Vec<Pair> {
    let mut pairs = pairs.to_vec();
    pairs.sort_by_key(|p| p.second.sent_ns);
    pairs.truncate(n);
    pairs
}

impl Report {
    pub(super) fn new(bucket: &str, settings: &Settings, record: Record) -> Report {
        let natural = settings.arm == Arm::Natural;
        let first_100 = Counts::of(&window(&record.pairs, FIRST_WINDOW));
        let open = natural && needs_more(&record.pairs);
        let first_300 = (open && record.pairs.len() >= SECOND_WINDOW)
            .then(|| Counts::of(&window(&record.pairs, SECOND_WINDOW)));
        let attempts = || {
            let pairs = record.pairs.iter().chain(&record.not_overlapping);
            pairs
                .flat_map(Pair::attempts)
                .chain(record.refused.iter().map(|r| &r.attempt))
        };
        let answers_409 = attempts().filter(|a| a.status == Some(409)).count();
        let unread = attempts().any(|a| a.is_412_with("failed"));
        let late: Vec<LateReport> = record.late.iter().map(Late::report).collect();

        // In the forced arm the first request ends because the second did, so
        // the times of its pairs are not the ones the table is about.
        let mut rows = match natural {
            true => first_300.as_ref().unwrap_or(&first_100).share_rows(),
            false => Vec::new(),
        };
        // Judged on the shares alone: no row added below answers what they
        // leave open.
        let shares_decide = !rows.is_empty() && !rows.contains(&Row::NotDecided);
        if settings.on_gcs && answers_409 > 0 {
            rows.push(Row::ConflictOnGcs);
        }
        for broken in &record.breaks {
            if !rows.contains(&broken.row) {
                rows.push(broken.row);
            }
        }
        if late.iter().any(|l| l.landed_after_60s == Some(true)) {
            rows.push(Row::LateLanding);
        }

        let decided = record.stopped == Stopped::Completed
            && !unread
            && match settings.arm {
                Arm::Natural => {
                    record.pairs.len() >= settings.pairs.max(FIRST_WINDOW) && shares_decide
                }
                Arm::Forced => false,
                Arm::Late => {
                    late.len() >= settings.late_count
                        && late
                            .iter()
                            .all(|l| l.followed_to_the_end && l.landed_after_60s.is_some())
                }
            };
        let exit_code = match (record.breaks.is_empty(), decided) {
            (false, _) => EXIT_CONTRACT_BROKEN,
            (true, true) => EXIT_DECIDED,
            (true, false) => EXIT_UNDECIDED,
        };

        let mut times = record.upload_times;
        times.sort_unstable();
        let (mut pairs, mut not_overlapping) = (record.pairs, record.not_overlapping);
        for listed in [&mut pairs, &mut not_overlapping] {
            listed.sort_by_key(|p| p.second.sent_ns);
        }
        Report {
            version: REPORT_VERSION,
            bucket: bucket.to_string(),
            prefix: settings.prefix.clone(),
            arm: settings.arm.name(),
            rate_per_second: (settings.arm != Arm::Forced).then_some(settings.rate),
            object_bytes: settings.object_bytes,
            request_timeout_ns: settings.request_timeout_ns,
            stopped: record.stopped,
            exit_code,
            decided,
            rows: rows
                .into_iter()
                .map(|row| {
                    let (row, result, what_changes) = row.texts();
                    RowReport {
                        row,
                        result,
                        what_changes,
                    }
                })
                .collect(),
            pairs_asked: match settings.arm {
                Arm::Late => 0,
                Arm::Natural | Arm::Forced => settings.pairs,
            },
            pairs_unfinished: record.pairs_unfinished,
            first_100,
            first_300,
            answers_409,
            contract_breaks: record.breaks,
            pairs,
            not_overlapping,
            refused_uploads: record.refused,
            late,
            uploads: Uploads {
                sent: record.uploads_sent,
                ended: times.len(),
                failures: record.upload_failures,
                failure_details: record.failure_details,
                p50_ns: percentile(&times, 500),
                p99_ns: percentile(&times, 990),
                p99_9_ns: percentile(&times, 999),
            },
            requests: record.requests,
            deletes_failed: record.deletes_failed,
        }
    }

    pub(super) fn text(&self) -> String {
        let mut out = String::new();
        // Writing to a String cannot fail.
        let _ = self.write_text(&mut out);
        out
    }

    fn write_text(&self, out: &mut String) -> std::fmt::Result {
        writeln!(out, "bucket: {}", self.bucket)?;
        writeln!(out, "prefix: {}", self.prefix)?;
        writeln!(out, "arm: {}", self.arm)?;
        let stopped = match self.stopped {
            Stopped::Completed => "what was asked for is done",
            Stopped::Short => "ended with less than was asked for",
            Stopped::Interrupted => "interrupted",
            Stopped::ContractBroken => "the store broke the create-if-absent contract",
        };
        writeln!(out, "stopped: {stopped}")?;
        if self.arm != Arm::Late.name() {
            writeln!(
                out,
                "pairs: {} of {} asked for, {} unfinished, {} not overlapping and not counted",
                self.pairs.len(),
                self.pairs_asked,
                self.pairs_unfinished,
                self.not_overlapping.len()
            )?;
            for (most, counts) in [
                (FIRST_WINDOW, Some(&self.first_100)),
                (SECOND_WINDOW, self.first_300.as_ref()),
            ] {
                if let Some(counts) = counts {
                    write_counts(out, most, counts)?;
                }
            }
        }
        writeln!(out, "409s in the whole run: {}", self.answers_409)?;
        for broken in &self.contract_breaks {
            writeln!(
                out,
                "contract broken: {} {}",
                broken.row.texts().0,
                broken.name
            )?;
        }
        writeln!(out)?;
        if self.rows.is_empty() {
            writeln!(out, "no row applies")?;
        }
        for row in &self.rows {
            writeln!(out, "row {}: {}", row.row, row.result)?;
            writeln!(out, "  then: {}", row.what_changes)?;
        }
        writeln!(
            out,
            "decided: {} (exit code {})",
            if self.decided { "yes" } else { "no" },
            self.exit_code
        )?;
        writeln!(out)?;
        let counted = self.pairs.iter().map(|p| ("pair", p));
        let apart = self.not_overlapping.iter().map(|p| ("not overlapping", p));
        for (what, pair) in counted.chain(apart) {
            writeln!(out, "{what} {}", pair.name)?;
            writeln!(out, "  control {}", pair.control_name)?;
            for (role, attempt) in ["first", "second", "control"].iter().zip(pair.attempts()) {
                writeln!(out, "  {role:<8}{}", attempt_text(attempt))?;
            }
        }
        for refused in &self.refused_uploads {
            writeln!(out, "upload {}", refused.name)?;
            writeln!(out, "  {:<8}{}", "create", attempt_text(&refused.attempt))?;
        }
        for late in &self.late {
            writeln!(
                out,
                "dropped {} at {} ns: {}, {} reads, {} failed{}",
                late.name,
                late.dropped_ns,
                match (late.first_seen_ns, late.last_absent_ns) {
                    (Some(seen), Some(absent)) =>
                        format!("first seen {seen} ns after the drop, last absent at {absent} ns"),
                    (Some(seen), None) => format!("first seen {seen} ns after the drop"),
                    (None, _) => "not seen".to_string(),
                },
                late.reads,
                late.reads_failed,
                if late.followed_to_the_end {
                    ""
                } else {
                    ", not followed to the end"
                }
            )?;
        }
        let ms = |ns: Option<u64>| match ns {
            Some(ns) => format!("{}.{:03} ms", ns / 1_000_000, ns / 1_000 % 1_000),
            None => "none".to_string(),
        };
        writeln!(
            out,
            "uploads: {} sent, {} ended, p50 {}, p99 {}, p99.9 {}",
            self.uploads.sent,
            self.uploads.ended,
            ms(self.uploads.p50_ns),
            ms(self.uploads.p99_ns),
            ms(self.uploads.p99_9_ns)
        )?;
        for (kind, count) in &self.uploads.failures {
            match self.uploads.failure_details.get(kind) {
                Some(detail) => writeln!(out, "  failed, {kind}: {count} (first: {detail})")?,
                None => writeln!(out, "  failed, {kind}: {count}")?,
            }
        }
        writeln!(
            out,
            "requests: {} creates, {} reads, {} deletes ({} failed)",
            self.requests.creates, self.requests.reads, self.requests.deletes, self.deletes_failed
        )
    }
}

fn write_counts(out: &mut String, most: usize, counts: &Counts) -> std::fmt::Result {
    writeln!(out, "first {} pairs (at most {most}):", counts.pairs)?;
    let counts: [(&str, &dyn Display); 14] = [
        ("second over 1 s", &counts.second_over_1s),
        ("control over 1 s", &counts.control_over_1s),
        ("both over 1 s", &counts.both_over_1s),
        (
            "second ended before the first",
            &counts.second_ended_before_first,
        ),
        (
            "second answered before the first ended",
            &counts.second_answered_before_first,
        ),
        (
            "second ended within 0.3 s of the first",
            &counts.second_ended_within_300ms_of_first,
        ),
        (
            "control ended within 0.3 s of the first",
            &counts.control_ended_within_300ms_of_first,
        ),
        (
            "excess of the second over the control",
            &counts.excess_ended_within_300ms_of_first,
        ),
        ("409s", &counts.answers_409),
        ("412s with the name absent", &counts.answers_412_name_absent),
        ("412s with other bytes", &counts.answers_412_other_bytes),
        (
            "412s whose name was not read",
            &counts.answers_412_read_failed,
        ),
        ("pairs with two 2xx", &counts.pairs_with_two_2xx),
        ("second failed", &counts.second_failed),
    ];
    for (what, count) in counts {
        writeln!(out, "  {what:<42}{count:>4}")?;
    }
    Ok(())
}

fn attempt_text(attempt: &Attempt) -> String {
    let end = match (attempt.status, attempt.failure) {
        (Some(status), _) => status.to_string(),
        (None, failure) => failure.unwrap_or("no answer").to_string(),
    };
    let read = match attempt.read {
        Some(read) => format!(", then read: {read}"),
        None => String::new(),
    };
    let began = if attempt.was_sent() { "sent" } else { "called" };
    format!(
        "{began} {} ns, ended {} ns, {end}{read}",
        attempt.sent_ns, attempt.ended_ns
    )
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;
