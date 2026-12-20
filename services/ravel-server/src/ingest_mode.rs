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
///    guarantee it meant.
/// 3. No mode header but a non-empty `x-ravel-idempotency-key` is strict
///    under `policy`, since only a strict write records the key's marker.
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
    match headers.get(INGEST_MODE_HEADER).map(|v| v.to_str()) {
        Some(Ok("buffered")) => WriteMode::Buffered,
        Some(Ok("strict-arrival")) => WriteMode::StrictArrival,
        Some(Ok("strict-aged")) => WriteMode::Strict,
        Some(_) => policy.write_mode(),
        None if idempotency_key_from_headers(headers).is_some() => policy.write_mode(),
        None => match default_mode {
            DefaultIngestMode::Buffered => WriteMode::Buffered,
            DefaultIngestMode::Strict => policy.write_mode(),
        },
    }
}

/// The startup line naming the process default ingest mode (ADR-5361
/// consequences). Nothing in the API reports the default at run time, so an
/// operator reads it here; under `buffered` the line says what a crash can
/// cost and which flag value prevents it.
pub(crate) fn default_ingest_mode_notice(mode: DefaultIngestMode) -> &'static str {
    match mode {
        DefaultIngestMode::Buffered => {
            "default ingest mode is buffered: an OTLP or OTAP request without \
             x-ravel-ingest-mode is acknowledged before its rows reach object storage, \
             so a crash can lose acknowledged data; --default-ingest-mode strict \
             (RAVEL_DEFAULT_INGEST_MODE=strict) prevents that"
        }
        DefaultIngestMode::Strict => {
            "default ingest mode is strict: an OTLP or OTAP request without \
             x-ravel-ingest-mode is acknowledged once its rows are in object storage"
        }
    }
}

/// Logs [`default_ingest_mode_notice`] at info level. [`crate::start`] calls
/// it once, in a process that serves OTLP or OTAP ingest.
pub(crate) fn log_default_ingest_mode(mode: DefaultIngestMode) {
    tracing::info!(
        default_ingest_mode = mode.as_str(),
        "{}",
        default_ingest_mode_notice(mode)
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

    fn headers(mode: Mode, key: Option<&'static str>) -> HeaderMap {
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
                HeaderValue::from_str(key).expect("valid key text"),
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
                    // An empty key is no key, as the handlers read it.
                    for key in [None, Some(""), Some("retry-1")] {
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
        assert_eq!(cases, 2 * 2 * 9 * 3);
    }

    /// The literal rows the table above derives, spelled out so a change to
    /// the derivation cannot move both sides at once.
    #[test]
    fn resolver_pinned_rows() {
        use DefaultIngestMode as D;
        use StrictFlushPolicy as P;
        use WriteMode as W;

        let rows: [(Mode, Option<&'static str>, D, P, W); 10] = [
            (Mode::Absent, None, D::Buffered, P::Aged, W::Buffered),
            (Mode::Absent, None, D::Strict, P::Aged, W::Strict),
            (Mode::Absent, None, D::Strict, P::Arrival, W::StrictArrival),
            (Mode::Absent, Some("k"), D::Buffered, P::Aged, W::Strict),
            (
                Mode::Absent,
                Some("k"),
                D::Buffered,
                P::Arrival,
                W::StrictArrival,
            ),
            (
                Mode::Text("buffered"),
                Some("k"),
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

    /// The buffered notice names the loss and the flag value that prevents
    /// it; the strict one claims neither.
    #[test]
    fn startup_notice_names_the_risk_and_the_flag() {
        let buffered = default_ingest_mode_notice(DefaultIngestMode::Buffered);
        assert!(buffered.contains("buffered"), "{buffered}");
        assert!(
            buffered.contains("can lose acknowledged data"),
            "{buffered}"
        );
        assert!(
            buffered.contains("--default-ingest-mode strict"),
            "{buffered}"
        );
        let strict = default_ingest_mode_notice(DefaultIngestMode::Strict);
        assert!(strict.contains("is strict"), "{strict}");
        assert!(!strict.contains("lose"), "{strict}");
    }
}
