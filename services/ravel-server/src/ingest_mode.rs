//! Per-request write-mode resolution, shared by every OTLP and OTAP ingest
//! handler and by the ingest admission layers in front of them.

use axum::http::HeaderMap;
use ravel_ingest::WriteMode;

use crate::config::{DefaultIngestMode, StrictFlushPolicy};
use crate::otlp_http::{INGEST_MODE_HEADER, idempotency_key_from_headers};

/// Resolves a request's [`WriteMode`] from its headers, the process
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
) -> WriteMode {
    let mut values = headers.get_all(INGEST_MODE_HEADER).iter();
    let Some(first) = values.next() else {
        if idempotency_key_from_headers(headers).is_some() {
            return policy.write_mode();
        }
        return match default_mode {
            DefaultIngestMode::Buffered => WriteMode::Buffered,
            DefaultIngestMode::Strict => policy.write_mode(),
        };
    };
    if values.any(|value| value != first) {
        return policy.write_mode();
    }
    match first.to_str() {
        Ok("buffered") => WriteMode::Buffered,
        Ok("strict-arrival") => WriteMode::StrictArrival,
        Ok("strict-aged") => WriteMode::Strict,
        _ => policy.write_mode(),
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
    /// decision diagram gives it.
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
                        let got = resolve_write_mode(&headers(mode, key), default_mode, policy);
                        assert_eq!(
                            got, want,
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
                resolve_write_mode(&headers(mode, key), default_mode, policy),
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

        let rows: [(&[&[u8]], W); 9] = [
            (&[b"strict", b"buffered"], W::Strict),
            (&[b"buffered", b"strict"], W::Strict),
            (&[b"buffered", b"buffered", b"strict"], W::Strict),
            (&[b"buffered", b"Buffered"], W::Strict),
            (&[b"buffered", b"str\xffict"], W::Strict),
            (&[b"buffered", b"buffered"], W::Buffered),
            (&[b"strict", b"strict"], W::Strict),
            (&[b"strict-arrival", b"strict-arrival"], W::StrictArrival),
            (&[b"strct", b"strct"], W::Strict),
        ];
        for (values, want) in rows {
            let mut headers = HeaderMap::new();
            for value in values {
                headers.append(
                    INGEST_MODE_HEADER,
                    HeaderValue::from_bytes(value).expect("valid header bytes"),
                );
            }
            assert_eq!(
                resolve_write_mode(&headers, D::Buffered, P::Aged),
                want,
                "values {values:?}"
            );
        }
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
