//! Turning a Flight SQL request into a [`SqlRequest`], and a [`SqlError`]
//! into a `Status`.
//!
//! # Why the window and timeout arrive as metadata
//!
//! `CommandStatementQuery` carries a statement and nothing else: the Flight
//! SQL protocol has no field for an event-time window or a per-request
//! deadline, both of which `POST /api/v1/sql` takes from its JSON body. gRPC
//! metadata is the only channel left, so the three body fields that have no
//! protocol equivalent get one metadata key each, with the same names, the
//! same units (Unix float seconds), and the same defaults the HTTP endpoint
//! applies, with one exception: a lookup of one trace that names no window
//! keeps the default window here, where the HTTP endpoint resolves it from
//! the statement's own lower time bound, or from time zero without one
//! ([`crate::SqlExecutor::settle_window`]).
//!
//! The parsing is deliberately a second implementation rather than a shared
//! one: the HTTP version deserializes a JSON body in services/ravel-server and
//! this one reads ASCII metadata in ravel-sql, so there is no shared input
//! type to factor over, and the two crates are on opposite sides of the
//! ADR-0013 boundary. Past that exception, what must stay identical is the
//! *semantics*, which the tests below pin against the HTTP endpoint's rules.
//!
//! # Error mapping
//!
//! [`status_from_sql`] is this transport's redaction boundary, and it is the
//! same boundary the HTTP path has: the client gets
//! [`SqlError::client_message`] and never `{err}`, while the full error is
//! logged once with the tenant hash as a structured field. Only the status
//! mapping differs, because gRPC codes differ from HTTP ones:
//!
//! | [`ErrorClass`] | HTTP | gRPC |
//! |---|---|---|
//! | `BadRequest` | 400 | `INVALID_ARGUMENT` |
//! | `Unsupported` | 422 | `FAILED_PRECONDITION` |
//! | `BudgetExceeded` | 422 | `FAILED_PRECONDITION` |
//! | `Unavailable` | 503 | `UNAVAILABLE` |
//! | `Timeout` | 504 | `DEADLINE_EXCEEDED` |
//! | `Internal` | 500 | `INTERNAL` |
//!
//! `Unsupported` and `BudgetExceeded` are `FAILED_PRECONDITION` rather than
//! `INVALID_ARGUMENT` because both classes cover requests that are
//! well-formed but cannot be served in the current state: `Unsupported`, for
//! example, a statement that cannot be planned or executed, and
//! `BudgetExceeded` one over a query budget or the memory pool. That is what gRPC defines the code for.
//! `INVALID_ARGUMENT` is reserved for input that is wrong regardless of
//! state, which is exactly the `BadRequest` class. Only the MCP tools report
//! `BudgetExceeded` apart from `Unsupported`.

use std::time::Duration;

use ravel_types::{TenantHash, TimeRange};
use tonic::{Status, metadata::MetadataMap};

use crate::error::{ErrorClass, SqlError};
use crate::executor::SqlRequest;
use crate::min_commit_token::MinCommitToken;

/// Window start, Unix float seconds. Defaults to one window-length before
/// `end`.
pub const START_KEY: &str = "x-ravel-start";
/// Window end, Unix float seconds. Defaults to the request's `now`.
pub const END_KEY: &str = "x-ravel-end";
/// Per-request wall deadline in seconds. Clamped to the server maximum.
pub const TIMEOUT_KEY: &str = "x-ravel-timeout";
/// A client's id for one statement `DoGet`: exactly 32 lowercase hex
/// characters (16 bytes). With it, the statement's figures are logged under
/// this id (crate::flight::stream).
pub const QUERY_ID_KEY: &str = "x-ravel-query-id";

/// The refusal for a malformed [`QUERY_ID_KEY`]. Fixed, so no client text
/// reaches a status or a log.
const QUERY_ID_REFUSAL: &str = "x-ravel-query-id must be 32 lowercase hex characters";

const NS_PER_SEC: f64 = 1_000_000_000.0;

/// Build the [`SqlRequest`] for a statement, reading the window and timeout
/// from `metadata` and applying the defaults and clamps the module doc
/// states.
pub(super) fn sql_request(
    sql: String,
    metadata: &MetadataMap,
    min_tokens: Vec<MinCommitToken>,
    now_ns: i64,
    config: &super::FlightSqlConfig,
) -> Result<SqlRequest, Status> {
    let end_ns = match seconds(metadata, END_KEY)? {
        Some(secs) => seconds_to_ns(END_KEY, secs)?,
        None => now_ns,
    };
    let window_ns = i64::try_from(config.default_window.as_nanos()).unwrap_or(i64::MAX);
    let start_ns = match seconds(metadata, START_KEY)? {
        Some(secs) => seconds_to_ns(START_KEY, secs)?,
        None => end_ns.saturating_sub(window_ns),
    };
    if start_ns > end_ns {
        return Err(Status::invalid_argument(format!(
            "{START_KEY} must not be after {END_KEY}"
        )));
    }

    // A client may shorten its own deadline but never extend it past the
    // server budget (same rule as the HTTP endpoint).
    let deadline = match seconds(metadata, TIMEOUT_KEY)? {
        Some(secs) if secs > 0.0 && secs.is_finite() => {
            Duration::from_secs_f64(secs).min(config.max_deadline)
        }
        Some(_) => {
            return Err(Status::invalid_argument(format!(
                "{TIMEOUT_KEY} must be a positive, finite number of seconds"
            )));
        }
        None => config.max_deadline,
    };

    Ok(SqlRequest {
        sql,
        window: TimeRange { start_ns, end_ns },
        // Flight SQL keeps its default window for every statement, a trace
        // lookup included.
        window_defaulted: false,
        min_tokens,
        now_ns,
        deadline,
        row_window: false,
        max_rows: None,
        // No metadata key carries a budget yet. Whatever this field holds is
        // applied to both RPCs: `GetFlightInfo` resolves and plans under it and
        // pins it into the ticket for `DoGet`.
        budgets: None,
    })
}

/// Parse every `key` entry of `metadata`, in the order given, with
/// [`MinCommitToken::parse`], the parse the HTTP `min_commit_token` parameter
/// goes through: `<token>` or `<table>:<token>`. Zero entries yield an empty
/// vector. A value that is not ASCII or does not parse is `INVALID_ARGUMENT`,
/// quoting the caller's own value and the parse error, and no token of the
/// request is applied.
pub fn min_commit_tokens_from_metadata(
    metadata: &MetadataMap,
    key: &str,
) -> Result<Vec<MinCommitToken>, Status> {
    metadata
        .get_all(key)
        .iter()
        .map(|value| {
            let raw = value
                .to_str()
                .map_err(|_| Status::invalid_argument(format!("invalid {key}")))?;
            MinCommitToken::parse(raw)
                .map_err(|err| Status::invalid_argument(format!("invalid {key}: {raw:?}: {err}")))
        })
        .collect()
}

/// The [`QUERY_ID_KEY`] a request carries, if any. One value of exactly 32
/// lowercase hex characters is accepted; any other value, or more than one,
/// is `INVALID_ARGUMENT` with a fixed message.
pub(super) fn query_id(metadata: &MetadataMap) -> Result<Option<String>, Status> {
    let mut values = metadata.get_all(QUERY_ID_KEY).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    let well_formed = value.as_bytes().len() == 32
        && value
            .as_bytes()
            .iter()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
    if !well_formed || values.next().is_some() {
        return Err(Status::invalid_argument(QUERY_ID_REFUSAL));
    }
    value
        .to_str()
        .map(|id| Some(id.to_string()))
        .map_err(|_| Status::invalid_argument(QUERY_ID_REFUSAL))
}

/// Read one optional float-seconds metadata value.
fn seconds(metadata: &MetadataMap, key: &str) -> Result<Option<f64>, Status> {
    let Some(value) = metadata.get(key) else {
        return Ok(None);
    };
    let raw = value
        .to_str()
        .map_err(|_| Status::invalid_argument(format!("{key} must be ASCII")))?;
    // The value is the caller's own input, so quoting it back is safe and is
    // what makes the error actionable (the rule sql.rs follows for tokens).
    let parsed: f64 = raw
        .parse()
        .map_err(|_| Status::invalid_argument(format!("invalid {key}: {raw:?}")))?;
    Ok(Some(parsed))
}

fn seconds_to_ns(name: &str, secs: f64) -> Result<i64, Status> {
    if !secs.is_finite() {
        return Err(Status::invalid_argument(format!(
            "{name} must be a finite number of Unix seconds"
        )));
    }
    let ns = secs * NS_PER_SEC;
    if ns < i64::MIN as f64 || ns > i64::MAX as f64 {
        return Err(Status::invalid_argument(format!(
            "{name} is out of the representable nanosecond range"
        )));
    }
    Ok(ns as i64)
}

/// The redaction boundary: log the full error once, return only the client
/// message. Never formats `err` into the returned `Status`.
pub(super) fn status_from_sql(err: &SqlError, tenant: TenantHash) -> Status {
    let message = err.client_message();
    let code = match err.class() {
        ErrorClass::BadRequest => tonic::Code::InvalidArgument,
        ErrorClass::Unsupported | ErrorClass::BudgetExceeded => tonic::Code::FailedPrecondition,
        ErrorClass::Unavailable => tonic::Code::Unavailable,
        ErrorClass::Timeout => tonic::Code::DeadlineExceeded,
        ErrorClass::Internal => tonic::Code::Internal,
    };

    // Client-caused rejections are not operational events; log them at debug
    // so a scripted client cannot flood warn-level logs. Same split as the
    // HTTP endpoint.
    if code == tonic::Code::InvalidArgument {
        tracing::debug!(
            tenant = %tenant.to_hex(),
            error = %err,
            client_message = %message,
            "flight sql request rejected",
        );
    } else {
        tracing::warn!(
            tenant = %tenant.to_hex(),
            error = %err,
            client_message = %message,
            "flight sql query error redacted from client response",
        );
    }

    Status::new(code, message)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    use crate::ValidationError;
    use crate::flight::FlightSqlConfig;

    const ONE_HOUR_NS: i64 = 3_600_000_000_000;

    fn config() -> FlightSqlConfig {
        FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            ..FlightSqlConfig::default()
        }
    }

    fn metadata(pairs: &[(&'static str, &str)]) -> MetadataMap {
        let mut map = MetadataMap::new();
        for (key, value) in pairs {
            map.insert(*key, value.parse().expect("ascii value"));
        }
        map
    }

    #[test]
    fn a_query_id_is_32_lowercase_hex_characters_or_a_fixed_refusal() {
        assert_eq!(query_id(&MetadataMap::new()).expect("absent is fine"), None);
        let id = "0123456789abcdef0123456789abcdef";
        assert_eq!(
            query_id(&metadata(&[(QUERY_ID_KEY, id)])).expect("well formed"),
            Some(id.to_string())
        );
        for bad in [
            "0123456789ABCDEF0123456789ABCDEF",
            "0123456789abcdef0123456789abcde",
            "0123456789abcdef0123456789abcdef0",
            "0123456789abcdef0123456789abcdeg",
            "label=secret-value-in-the-id-xyz",
            "",
        ] {
            let status = query_id(&metadata(&[(QUERY_ID_KEY, bad)])).expect_err(bad);
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{bad:?}");
            assert_eq!(status.message(), QUERY_ID_REFUSAL, "{bad:?}");
        }
        let mut twice = metadata(&[(QUERY_ID_KEY, id)]);
        twice.append(QUERY_ID_KEY, id.parse().expect("ascii"));
        assert_eq!(
            query_id(&twice).expect_err("two ids").message(),
            QUERY_ID_REFUSAL
        );
    }

    fn build(pairs: &[(&'static str, &str)], now_ns: i64) -> Result<SqlRequest, Status> {
        sql_request(
            "SELECT 1".to_string(),
            &metadata(pairs),
            Vec::new(),
            now_ns,
            &config(),
        )
    }

    #[test]
    fn an_absent_window_defaults_to_the_last_hour_ending_now() {
        let request = build(&[], 5_000_000_000).expect("request");
        assert_eq!(request.now_ns, 5_000_000_000);
        assert_eq!(request.window.end_ns, 5_000_000_000);
        assert_eq!(request.window.start_ns, 5_000_000_000 - ONE_HOUR_NS);
        assert!(!request.window_defaulted, "no statement widens it");
    }

    /// On this transport, a client timeout above the server maximum is
    /// clamped, never honored verbatim.
    #[test]
    fn a_timeout_above_the_server_maximum_is_clamped() {
        let request = build(&[(TIMEOUT_KEY, "3600")], 0).expect("request");
        assert_eq!(request.deadline, Duration::from_secs(30));
    }

    #[test]
    fn a_timeout_below_the_server_maximum_is_honored() {
        let request = build(&[(TIMEOUT_KEY, "5")], 0).expect("request");
        assert_eq!(request.deadline, Duration::from_secs(5));
    }

    #[test]
    fn a_non_positive_or_non_finite_timeout_is_rejected() {
        for raw in ["0", "-1", "inf", "NaN"] {
            let status = build(&[(TIMEOUT_KEY, raw)], 0).expect_err("rejected");
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{raw}");
        }
    }

    #[test]
    fn an_inverted_window_is_rejected() {
        let status = build(&[(START_KEY, "10"), (END_KEY, "1")], 0).expect_err("rejected");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn seconds_convert_to_nanoseconds() {
        let request = build(&[(START_KEY, "1.5"), (END_KEY, "2.5")], 0).expect("request");
        assert_eq!(request.window.start_ns, 1_500_000_000);
        assert_eq!(request.window.end_ns, 2_500_000_000);
    }

    #[test]
    fn an_unparsable_window_bound_is_rejected() {
        let status = build(&[(START_KEY, "yesterday")], 0).expect_err("rejected");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    /// A storage fault rebuilt behind a DataFusion `Shared` boundary sends the
    /// fixed message and logs the cause (issue #4174).
    ///
    /// FLIP: building the `Status` from `err.to_string()` in
    /// [`status_from_sql`] fails the message assertion with the detail.
    #[test]
    fn a_shared_storage_error_logs_its_cause_and_sends_the_fixed_message() {
        use std::sync::{Arc, Mutex, OnceLock};

        #[derive(Clone, Default)]
        struct Lines(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Lines {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().expect("not poisoned").extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        // A second live dispatcher stops tracing caching the callsite's
        // interest from a test on another thread that has no subscriber.
        static KEEP_TWO_DISPATCHERS: OnceLock<tracing::Dispatch> = OnceLock::new();
        KEEP_TWO_DISPATCHERS
            .get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));

        const DETAIL: &str = "object store error reading t/deadbeef/logs/l0/0/w.rseg: leader lost";
        let err = SqlError::Shared {
            class: ErrorClass::Unavailable,
            message: crate::MSG_UNAVAILABLE.to_string(),
            detail: DETAIL.to_string(),
        };
        let lines = Lines::default();
        let writer = lines.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        let status = tracing::subscriber::with_default(subscriber, || {
            status_from_sql(&err, TenantHash([0u8; 16]))
        });

        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(status.message(), crate::MSG_UNAVAILABLE);
        assert!(status.details().is_empty() && status.metadata().is_empty());
        let log =
            String::from_utf8(lines.0.lock().expect("not poisoned").clone()).expect("utf-8 log");
        assert_eq!(log.matches(DETAIL).count(), 1, "{log}");
    }

    /// The gRPC status mapping is part of the client contract; pin every
    /// class, and pin that no unredacted detail reaches the message.
    #[test]
    fn error_classes_map_to_stable_grpc_codes() {
        let tenant = TenantHash([0u8; 16]);
        let cases: Vec<(SqlError, tonic::Code)> = vec![
            (
                SqlError::Validation(ValidationError::NotReadOnly { kind: "INSERT" }),
                tonic::Code::InvalidArgument,
            ),
            (SqlError::SnapshotInvalidated, tonic::Code::Unavailable),
            (
                SqlError::CorruptStreamAttrs("truncated".into()),
                tonic::Code::Internal,
            ),
            (
                SqlError::DeadlineExceeded { millis: 30_000 },
                tonic::Code::DeadlineExceeded,
            ),
            (
                SqlError::Plan("No field named samples.nope".to_string()),
                tonic::Code::FailedPrecondition,
            ),
            (
                // The budget class keeps `FailedPrecondition`, the 422 class's
                // code, on this surface; only the MCP tools report it apart
                // from `Unsupported`.
                SqlError::TooManySamples { count: 2, max: 1 },
                tonic::Code::FailedPrecondition,
            ),
            (
                // The structural-complexity rejection (issue #1680) reaches
                // this surface through the same `validate` call the HTTP
                // handler makes, and carries the same class: HTTP 400 here is
                // `InvalidArgument`.
                SqlError::Validation(
                    crate::StatementTooComplex {
                        count: crate::MAX_STATEMENT_COMPLEXITY + 1,
                        max: crate::MAX_STATEMENT_COMPLEXITY,
                    }
                    .into(),
                ),
                tonic::Code::InvalidArgument,
            ),
        ];
        for (err, code) in cases {
            let status = status_from_sql(&err, tenant);
            assert_eq!(status.code(), code, "{err:?}");
            assert!(
                !status.message().contains("samples.nope"),
                "plan detail must not reach the client"
            );
        }
    }

    /// ADR-2633 section 5 on Flight SQL: a fetch-memory refusal and a
    /// catalog decode refusal, of either budget class, take the gRPC code the
    /// SQL memory pool's own refusal takes (`FailedPrecondition`, the 422
    /// class), with the budget's own message. Before this they were
    /// `Unavailable` with the storage outage message. FLIP: drop the
    /// memory-refusal arm from `SqlError::class` (error.rs) and the code
    /// assertion fails with `Unavailable` against `FailedPrecondition`.
    #[test]
    fn memory_budget_refusals_take_the_pools_grpc_code() {
        use ravel_catalog::CatalogError;
        use ravel_memory::{ExhaustionCause, MemoryExhausted};
        use ravel_query::FetchError;

        let tenant = TenantHash([0u8; 16]);
        let pool_refusal = status_from_sql(
            &SqlError::ResourcesExhausted("needs 40 bytes, limit 8".to_string()),
            tenant,
        );
        assert_eq!(pool_refusal.code(), tonic::Code::FailedPrecondition);

        for (cause, text) in [
            (
                ExhaustionCause::Accounted,
                "memory exhausted: requested 4096 bytes, 1024 of 2048 byte limit already reserved",
            ),
            (
                ExhaustionCause::HostMemory {
                    available: 100,
                    floor: 200,
                },
                "memory exhausted: host available memory 100 bytes is below the 200 byte floor \
                 (requested 4096)",
            ),
        ] {
            let fetch = SqlError::Fetch(FetchError::FetchMemoryExhausted {
                requested: 4096,
                reserved: 1024,
                limit: 2048,
                cause,
            });
            let status = status_from_sql(&fetch, tenant);
            assert_eq!(
                status.code(),
                pool_refusal.code(),
                "a {cause:?} fetch refusal takes the pool refusal's code"
            );
            assert_eq!(
                status.message(),
                format!("segment fetch failed: fetch {text}")
            );

            let decode = SqlError::Catalog(CatalogError::MemoryExhausted(MemoryExhausted {
                requested: 4096,
                reserved: 1024,
                limit: 2048,
                cause,
            }));
            let status = status_from_sql(&decode, tenant);
            assert_eq!(
                status.code(),
                pool_refusal.code(),
                "a {cause:?} catalog decode refusal takes the pool refusal's code"
            );
            assert_eq!(
                status.message(),
                format!("snapshot resolution failed: catalog decode refused: {text}")
            );
        }
    }

    /// The complexity rejection's client message carries the two counts and
    /// nothing else of the caller's input, so the client can see exactly how
    /// far over the bound it was.
    #[test]
    fn the_complexity_rejection_message_carries_both_counts() {
        let tenant = TenantHash([0u8; 16]);
        let err = SqlError::Validation(
            crate::StatementTooComplex {
                count: crate::MAX_STATEMENT_COMPLEXITY + 1,
                max: crate::MAX_STATEMENT_COMPLEXITY,
            }
            .into(),
        );
        let status = status_from_sql(&err, tenant);
        assert!(
            status
                .message()
                .contains(&(crate::MAX_STATEMENT_COMPLEXITY + 1).to_string()),
            "{}",
            status.message()
        );
        assert!(
            status
                .message()
                .contains(&crate::MAX_STATEMENT_COMPLEXITY.to_string()),
            "{}",
            status.message()
        );
    }
}
