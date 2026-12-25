//! Per-request write-mode resolution, shared by every OTLP and OTAP ingest
//! handler and by the ingest admission layers in front of them, and the
//! report of the resolved mode on an acknowledged write (ADR-5479
//! decision 2).

use std::sync::atomic::{AtomicU64, Ordering};

use axum::http::HeaderMap;
use ravel_ingest::WriteMode;
use ravel_types::Signal;

use crate::config::{DefaultIngestMode, StrictFlushPolicy};
use crate::otlp_http::{INGEST_MODE_HEADER, idempotency_key_from_headers};

/// The mode a write was acknowledged under, as the
/// `x-ravel-effective-ingest-mode` value and the `ack_mode` label spell it.
/// The strict flush policy is not part of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AckMode {
    Buffered,
    Strict,
}

impl AckMode {
    pub const ALL: [AckMode; 2] = [AckMode::Buffered, AckMode::Strict];

    pub fn as_str(self) -> &'static str {
        match self {
            AckMode::Buffered => "buffered",
            AckMode::Strict => "strict",
        }
    }

    fn of(mode: WriteMode) -> Self {
        match mode {
            WriteMode::Buffered => AckMode::Buffered,
            WriteMode::Strict | WriteMode::StrictArrival => AckMode::Strict,
        }
    }
}

/// Which rule of [`resolve_write_mode`] chose a request's mode, the `source`
/// label of `ravel_ingest_acknowledgements_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModeSource {
    /// Rule 1: the header held a known mode value.
    Header,
    /// Rule 4: no header and no key, so `--default-ingest-mode` decided.
    Default,
    /// Rule 3: no header, and an idempotency key.
    IdempotencyKey,
    /// Rule 2: a header that names no one known mode: an unknown, empty or
    /// non-text value, or repeated values that differ.
    UnknownValue,
}

impl ModeSource {
    pub const ALL: [ModeSource; 4] = [
        ModeSource::Header,
        ModeSource::Default,
        ModeSource::IdempotencyKey,
        ModeSource::UnknownValue,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            ModeSource::Header => "header",
            ModeSource::Default => "default",
            ModeSource::IdempotencyKey => "idempotency_key",
            ModeSource::UnknownValue => "unknown_value",
        }
    }
}

/// What [`resolve_write_mode`] decided for a request, and by which rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedMode {
    pub(crate) mode: WriteMode,
    pub(crate) source: ModeSource,
}

impl ResolvedMode {
    /// The acknowledgement a write made in this mode gets.
    pub(crate) fn acknowledgement(self) -> Acknowledgement {
        Acknowledgement {
            mode: AckMode::of(self.mode),
            source: self.source,
        }
    }

    /// [`Self::acknowledgement`] for a write that may have been answered from
    /// an idempotency marker. Only a strict write leaves one, so a replay is
    /// a strict acknowledgement even when this request asked for buffered.
    pub(crate) fn acknowledgement_or_replay(self, replayed: bool) -> Acknowledgement {
        let ack = self.acknowledgement();
        if replayed {
            Acknowledgement {
                mode: AckMode::Strict,
                ..ack
            }
        } else {
            ack
        }
    }
}

/// The mode an acknowledged write is reported under, and the rule that
/// chose it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Acknowledgement {
    pub(crate) mode: AckMode,
    pub(crate) source: ModeSource,
}

/// The signals an OTLP or OTAP write can carry.
pub(crate) const ACK_SIGNALS: [Signal; 3] = [Signal::Metrics, Signal::Logs, Signal::Spans];

const ACK_SLOTS: usize = ACK_SIGNALS.len() * AckMode::ALL.len() * ModeSource::ALL.len();

/// The process-wide counts behind `ravel_ingest_acknowledgements_total`.
#[derive(Debug)]
pub struct IngestAcknowledgements {
    counts: [AtomicU64; ACK_SLOTS],
}

impl Default for IngestAcknowledgements {
    fn default() -> Self {
        IngestAcknowledgements {
            counts: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

impl IngestAcknowledgements {
    /// `None` for a signal outside [`ACK_SIGNALS`].
    fn counter(&self, signal: Signal, ack: Acknowledgement) -> Option<&AtomicU64> {
        let signal = ACK_SIGNALS.iter().position(|s| *s == signal)?;
        let mode = AckMode::ALL.iter().position(|m| *m == ack.mode)?;
        let source = ModeSource::ALL.iter().position(|s| *s == ack.source)?;
        self.counts
            .get((signal * AckMode::ALL.len() + mode) * ModeSource::ALL.len() + source)
    }

    /// Counts one acknowledged write: an OTLP request answered with success,
    /// or an OTAP batch answered OK.
    pub(crate) fn record(&self, signal: Signal, ack: Acknowledgement) {
        if let Some(counter) = self.counter(signal, ack) {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn count(&self, signal: Signal, ack: Acknowledgement) -> u64 {
        self.counter(signal, ack)
            .map_or(0, |counter| counter.load(Ordering::Relaxed))
    }
}

/// Resolves a request's [`WriteMode`], and the [`ModeSource`] naming the rule
/// that chose it, from its headers, the process
/// `--default-ingest-mode` and `--strict-flush-policy` (ADR-2793 decision 1,
/// amended by ADR-5361), in this order:
///
/// 1. An `x-ravel-ingest-mode` value Ravel knows: `buffered` is buffered,
///    `strict-arrival` and `strict-aged` override `policy` for this request,
///    and `strict` is strict under `policy`.
/// 2. Any other value of that header, including an empty one and one that
///    is not valid text, is strict under `policy`: the client asked for
///    something, and reading a misspelt `strict` as buffered would drop the
///    guarantee it meant. So is a header sent more than once with values
///    that are not all the same: the request is ambiguous, and which copy a
///    transport or proxy keeps first is not something to rest durability
///    on. Repeats of one value read as that value once.
/// 3. No mode header but a non-empty `x-ravel-idempotency-key` (its bytes,
///    text or not) is strict under `policy`, since only a strict write
///    records the key's marker.
/// 4. Otherwise `default_mode` decides.
///
/// Every handler and admission layer calls this and none decides a mode
/// itself, so the pending strict-ack permit taken on a request's head and
/// the handler's write always agree.
pub(crate) fn resolve_write_mode(
    headers: &HeaderMap,
    default_mode: DefaultIngestMode,
    policy: StrictFlushPolicy,
) -> ResolvedMode {
    let resolved = |mode, source| ResolvedMode { mode, source };
    let mut values = headers.get_all(INGEST_MODE_HEADER).iter();
    let Some(first) = values.next() else {
        if idempotency_key_from_headers(headers).is_some() {
            return resolved(policy.write_mode(), ModeSource::IdempotencyKey);
        }
        let mode = match default_mode {
            DefaultIngestMode::Buffered => WriteMode::Buffered,
            DefaultIngestMode::Strict => policy.write_mode(),
        };
        return resolved(mode, ModeSource::Default);
    };
    if values.any(|value| value != first) {
        return resolved(policy.write_mode(), ModeSource::UnknownValue);
    }
    match first.to_str() {
        Ok("buffered") => resolved(WriteMode::Buffered, ModeSource::Header),
        Ok("strict") => resolved(policy.write_mode(), ModeSource::Header),
        Ok("strict-arrival") => resolved(WriteMode::StrictArrival, ModeSource::Header),
        Ok("strict-aged") => resolved(WriteMode::Strict, ModeSource::Header),
        _ => resolved(policy.write_mode(), ModeSource::UnknownValue),
    }
}

/// The startup line naming the process default ingest mode (ADR-5361
/// consequences). Nothing in the API reports the default at run time, so an
/// operator reads it here; under `buffered` the line says what a crash can
/// cost and which flag value prevents it. Under `buffered` with a non-zero
/// `--idle-flush-byte-floor` (ADR-1737) it also names the sub-floor hold: a
/// buffer below the floor waits up to `max_flush_lifetime` (1 h) before its
/// flush opens, so that is the crash window for its acknowledged rows.
pub(crate) fn default_ingest_mode_notice(
    mode: DefaultIngestMode,
    idle_flush_byte_floor: usize,
) -> String {
    match mode {
        DefaultIngestMode::Buffered => {
            let mut notice = String::from(
                "default ingest mode is buffered: an OTLP or OTAP request without \
                 x-ravel-ingest-mode is acknowledged before its rows reach object storage, \
                 so a crash can lose acknowledged data",
            );
            if idle_flush_byte_floor > 0 {
                notice.push_str(&format!(
                    ", and with --idle-flush-byte-floor {idle_flush_byte_floor} a buffer \
                     below that floor waits up to 1 h (max_flush_lifetime) before its flush \
                     opens, so its acknowledged rows can be lost for up to 1 h plus the flush"
                ));
            }
            notice.push_str(
                "; --default-ingest-mode strict (RAVEL_DEFAULT_INGEST_MODE=strict) prevents that",
            );
            notice
        }
        DefaultIngestMode::Strict => String::from(
            "default ingest mode is strict: an OTLP or OTAP request without \
             x-ravel-ingest-mode is acknowledged once its rows are in object storage",
        ),
    }
}

/// Logs [`default_ingest_mode_notice`] at info level. [`crate::start`] calls
/// it once, in a process that serves OTLP or OTAP ingest.
pub(crate) fn log_default_ingest_mode(mode: DefaultIngestMode, idle_flush_byte_floor: usize) {
    tracing::info!(
        default_ingest_mode = mode.as_str(),
        idle_flush_byte_floor,
        "{}",
        default_ingest_mode_notice(mode, idle_flush_byte_floor)
    );
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;
    use crate::otlp_http::IDEMPOTENCY_KEY_HEADER;

    /// The header's value as it reaches the resolver.
    #[derive(Clone, Copy, Debug)]
    enum Mode {
        Absent,
        Text(&'static str),
        /// Bytes `HeaderValue` accepts but `to_str` refuses.
        NotText,
    }

    fn headers(mode: Mode, key: Option<&'static [u8]>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        match mode {
            Mode::Absent => {}
            Mode::Text(text) => {
                headers.insert(
                    INGEST_MODE_HEADER,
                    HeaderValue::from_str(text).expect("valid header text"),
                );
            }
            Mode::NotText => {
                let value = HeaderValue::from_bytes(b"str\xffict").expect("opaque header bytes");
                assert!(value.to_str().is_err(), "the value must not be text");
                headers.insert(INGEST_MODE_HEADER, value);
            }
        }
        if let Some(key) = key {
            headers.insert(
                IDEMPOTENCY_KEY_HEADER,
                HeaderValue::from_bytes(key).expect("valid key bytes"),
            );
        }
        headers
    }

    /// Every header case, with and without a key, under both default modes
    /// and both strict flush policies, against the exact mode ADR-5361's
    /// decision diagram gives it and the rule that chose it.
    #[test]
    fn resolver_table() {
        use DefaultIngestMode as D;
        use StrictFlushPolicy as P;
        use WriteMode as W;

        let modes = [
            Mode::Absent,
            Mode::Text("buffered"),
            Mode::Text("strict"),
            Mode::Text("strict-arrival"),
            Mode::Text("strict-aged"),
            Mode::Text("Buffered"),
            Mode::Text("strct"),
            Mode::Text(""),
            Mode::NotText,
        ];
        let mut cases = 0;
        for default_mode in [D::Buffered, D::Strict] {
            for policy in [P::Aged, P::Arrival] {
                let strict = match policy {
                    P::Aged => W::Strict,
                    P::Arrival => W::StrictArrival,
                };
                for mode in modes {
                    // An empty key is no key, as the handlers read it; a key
                    // that is not text is a key.
                    for key in [None, Some(&b""[..]), Some(b"retry-1"), Some(b"k\xffey")] {
                        let keyed = matches!(key, Some(k) if !k.is_empty());
                        let want = match mode {
                            Mode::Text("buffered") => W::Buffered,
                            Mode::Text("strict-arrival") => W::StrictArrival,
                            Mode::Text("strict-aged") => W::Strict,
                            Mode::Text(_) | Mode::NotText => strict,
                            Mode::Absent if keyed => strict,
                            Mode::Absent => match default_mode {
                                D::Buffered => W::Buffered,
                                D::Strict => strict,
                            },
                        };
                        let source = match mode {
                            Mode::Text(
                                "buffered" | "strict" | "strict-arrival" | "strict-aged",
                            ) => ModeSource::Header,
                            Mode::Text(_) | Mode::NotText => ModeSource::UnknownValue,
                            Mode::Absent if keyed => ModeSource::IdempotencyKey,
                            Mode::Absent => ModeSource::Default,
                        };
                        let got = resolve_write_mode(&headers(mode, key), default_mode, policy);
                        assert_eq!(
                            got,
                            ResolvedMode { mode: want, source },
                            "mode {mode:?}, key {key:?}, default {default_mode:?}, policy {policy:?}"
                        );
                        cases += 1;
                    }
                }
            }
        }
        assert_eq!(cases, 2 * 2 * 9 * 4);
    }

    /// The literal rows the table above derives, spelled out so a change to
    /// the derivation cannot move both sides at once.
    #[test]
    fn resolver_pinned_rows() {
        use DefaultIngestMode as D;
        use StrictFlushPolicy as P;
        use WriteMode as W;
        type Key = Option<&'static [u8]>;

        let rows: [(Mode, Key, D, P, W); 11] = [
            (Mode::Absent, None, D::Buffered, P::Aged, W::Buffered),
            (Mode::Absent, None, D::Strict, P::Aged, W::Strict),
            (Mode::Absent, None, D::Strict, P::Arrival, W::StrictArrival),
            (Mode::Absent, Some(b"k"), D::Buffered, P::Aged, W::Strict),
            (
                Mode::Absent,
                Some(b"k\xff"),
                D::Buffered,
                P::Aged,
                W::Strict,
            ),
            (
                Mode::Absent,
                Some(b"k"),
                D::Buffered,
                P::Arrival,
                W::StrictArrival,
            ),
            (
                Mode::Text("buffered"),
                Some(b"k"),
                D::Strict,
                P::Aged,
                W::Buffered,
            ),
            (Mode::Text("strct"), None, D::Buffered, P::Aged, W::Strict),
            (
                Mode::NotText,
                None,
                D::Buffered,
                P::Arrival,
                W::StrictArrival,
            ),
            (
                Mode::Text("strict-aged"),
                None,
                D::Buffered,
                P::Arrival,
                W::Strict,
            ),
            (
                Mode::Text("strict-arrival"),
                None,
                D::Strict,
                P::Aged,
                W::StrictArrival,
            ),
        ];
        for (mode, key, default_mode, policy, want) in rows {
            assert_eq!(
                resolve_write_mode(&headers(mode, key), default_mode, policy).mode,
                want,
                "mode {mode:?}, key {key:?}, default {default_mode:?}, policy {policy:?}"
            );
        }
    }

    /// A mode header sent more than once is strict unless every value is the
    /// same known one, whichever value comes first: HTTP readers that take
    /// the first copy and gRPC readers that took the last must not disagree.
    #[test]
    fn repeated_mode_values_are_strict_unless_all_the_same() {
        use DefaultIngestMode as D;
        use StrictFlushPolicy as P;
        use WriteMode as W;

        use ModeSource as S;

        let rows: [(&[&[u8]], W, S); 9] = [
            (&[b"strict", b"buffered"], W::Strict, S::UnknownValue),
            (&[b"buffered", b"strict"], W::Strict, S::UnknownValue),
            (
                &[b"buffered", b"buffered", b"strict"],
                W::Strict,
                S::UnknownValue,
            ),
            (&[b"buffered", b"Buffered"], W::Strict, S::UnknownValue),
            (&[b"buffered", b"str\xffict"], W::Strict, S::UnknownValue),
            (&[b"buffered", b"buffered"], W::Buffered, S::Header),
            (&[b"strict", b"strict"], W::Strict, S::Header),
            (
                &[b"strict-arrival", b"strict-arrival"],
                W::StrictArrival,
                S::Header,
            ),
            (&[b"strct", b"strct"], W::Strict, S::UnknownValue),
        ];
        for (values, mode, source) in rows {
            let mut headers = HeaderMap::new();
            for value in values {
                headers.append(
                    INGEST_MODE_HEADER,
                    HeaderValue::from_bytes(value).expect("valid header bytes"),
                );
            }
            assert_eq!(
                resolve_write_mode(&headers, D::Buffered, P::Aged),
                ResolvedMode { mode, source },
                "values {values:?}"
            );
        }
    }

    /// Every (signal, mode, source) triple has its own counter, and a signal
    /// no OTLP or OTAP write carries has none.
    #[test]
    fn each_acknowledgement_triple_counts_alone() {
        let acks = IngestAcknowledgements::default();
        let mut triples = Vec::new();
        for signal in ACK_SIGNALS {
            for mode in AckMode::ALL {
                for source in ModeSource::ALL {
                    triples.push((signal, Acknowledgement { mode, source }));
                }
            }
        }
        for (index, (signal, ack)) in triples.iter().enumerate() {
            for _ in 0..=index {
                acks.record(*signal, *ack);
            }
        }
        for (index, (signal, ack)) in triples.iter().enumerate() {
            assert_eq!(acks.count(*signal, *ack), index as u64 + 1, "{ack:?}");
        }
        assert_eq!(triples.len(), 24);

        let (_, ack) = triples[0];
        acks.record(Signal::Audit, ack);
        assert_eq!(acks.count(Signal::Audit, ack), 0);
    }

    /// The buffered notice names the loss and the flag value that prevents
    /// it; the strict one claims neither.
    #[test]
    fn startup_notice_names_the_risk_and_the_flag() {
        let buffered = default_ingest_mode_notice(DefaultIngestMode::Buffered, 0);
        assert!(buffered.contains("buffered"), "{buffered}");
        assert!(
            buffered.contains("can lose acknowledged data"),
            "{buffered}"
        );
        assert!(
            buffered.contains("--default-ingest-mode strict"),
            "{buffered}"
        );
        assert!(!buffered.contains("--idle-flush-byte-floor"), "{buffered}");
        assert!(!buffered.contains("1 h"), "{buffered}");
        for floor in [0, 4096] {
            let strict = default_ingest_mode_notice(DefaultIngestMode::Strict, floor);
            assert!(strict.contains("is strict"), "{strict}");
            assert!(!strict.contains("lose"), "{strict}");
            assert!(!strict.contains("idle-flush-byte-floor"), "{strict}");
        }
    }

    /// Under the buffered default a non-zero `--idle-flush-byte-floor` makes
    /// the startup line name the floor and the one-hour window it opens, and
    /// still name the strict flag.
    #[test]
    fn startup_notice_names_the_sub_floor_window_when_the_floor_is_set() {
        let notice = default_ingest_mode_notice(DefaultIngestMode::Buffered, 4096);
        assert!(
            notice.contains(
                "with --idle-flush-byte-floor 4096 a buffer below that floor waits up to 1 h \
                 (max_flush_lifetime) before its flush opens, so its acknowledged rows can be \
                 lost for up to 1 h plus the flush"
            ),
            "{notice}"
        );
        assert!(notice.contains("--default-ingest-mode strict"), "{notice}");
    }
}

/// The header cases every admission layer and handler must resolve alike,
/// shared by the HTTP and gRPC agreement tests so both transports run the
/// same rows.
#[cfg(test)]
#[allow(clippy::expect_used)]
pub(crate) mod agreement_cases {
    use axum::http::{HeaderMap, HeaderValue};

    use crate::config::DefaultIngestMode;
    use crate::otlp_http::{IDEMPOTENCY_KEY_HEADER, INGEST_MODE_HEADER};

    /// One case: the `x-ravel-ingest-mode` values in arrival order (none
    /// for no header) and the `x-ravel-idempotency-key` bytes.
    pub(crate) type Case = (&'static [&'static [u8]], Option<&'static [u8]>);

    pub(crate) const CASES: [Case; 17] = [
        (&[], None),
        (&[], Some(b"retry-1")),
        (&[], Some(b"k\xffey")),
        (&[], Some(b"")),
        (&[b"buffered"], Some(b"retry-1")),
        (&[b"buffered"], Some(b"k\xffey")),
        (&[b"buffered"], None),
        (&[b"strict"], None),
        (&[b"strict-arrival"], None),
        (&[b"strct"], None),
        (&[b"str\xffict"], None),
        (&[b""], None),
        (&[b"strict"], Some(b"retry-1")),
        (&[b"strict", b"buffered"], None),
        (&[b"buffered", b"strict"], None),
        (&[b"buffered", b"buffered"], None),
        (&[b"strict", b"strict"], None),
    ];

    /// Whether a case is strict, written out from ADR-5361 rather than read
    /// from the resolver: one known value, or repeats of it, wins; any other
    /// value or mix of values is strict; a non-empty key without a mode is
    /// strict; and otherwise the default decides.
    pub(crate) fn expected_strict(case: Case, default: DefaultIngestMode) -> bool {
        match case {
            ([], key) => {
                key.is_some_and(|key| !key.is_empty()) || default == DefaultIngestMode::Strict
            }
            ([first, rest @ ..], _) => {
                rest.iter().any(|value| value != first) || *first != b"buffered"
            }
        }
    }

    /// Appends the case's headers to `headers`, each mode value as its own
    /// entry.
    pub(crate) fn apply(case: Case, headers: &mut HeaderMap) {
        let (modes, key) = case;
        for mode in modes {
            headers.append(
                INGEST_MODE_HEADER,
                HeaderValue::from_bytes(mode).expect("a valid header value"),
            );
        }
        if let Some(key) = key {
            headers.append(
                IDEMPOTENCY_KEY_HEADER,
                HeaderValue::from_bytes(key).expect("a valid header value"),
            );
        }
    }
}
