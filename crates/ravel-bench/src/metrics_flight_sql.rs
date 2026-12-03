//! One Flight SQL statement against a running `ravel-server`, for MetricsBench
//! (ADR-4802 task B1, issue #4820).
//!
//! [`run_flight_statement`] sends one statement over Flight SQL:
//! `GetFlightInfo` to plan it, then `DoGet` for every endpoint's ticket,
//! draining every batch and counting rows and batches. It reports how the
//! statement ended as a [`FlightStatementResult`], the object the
//! `metricsbench_flight_sql` bin writes to its `--out` file. It measures
//! nothing beyond that one statement's outcome and its client-side elapsed
//! time; the server-side figures come from the server's own log.
//!
//! # Metadata
//!
//! The client carries, on every call of the statement:
//!
//! - `authorization: Bearer TOKEN`;
//! - `x-ravel-query-id: HEX`, 32 lowercase hex characters, which makes
//!   ravel-sql log one statement figures line for the `DoGet` under that id
//!   (docs/guides/observability.md, "Flight SQL statement figures");
//! - `x-ravel-start` and `x-ravel-end`, Unix float seconds, sent verbatim,
//!   when a window is given. Without them the server applies its default
//!   window, as `POST /api/v1/sql` does for a body without one.
//!
//! It sends no `x-ravel-timeout`, so the server applies its own ceiling
//! (`--gc-max-query-duration`), as `POST /api/v1/sql` does for a body without
//! a timeout: the statement then runs under the deadline the server under
//! measurement was configured with. The client's own limit,
//! [`FlightStatement::timeout`], is a tokio timeout around the whole flow; on
//! expiry the flow's future is dropped, which the server sees as a dropped
//! stream.
//!
//! # Out schema `metricsbench-flight-sql/1`
//!
//! One JSON object with these keys in this order:
//!
//! | Key | Value |
//! |---|---|
//! | `schema` | `"metricsbench-flight-sql/1"` |
//! | `query_id` | The id sent. |
//! | `outcome` | `"ok"`, `"error"` or `"timeout"`. |
//! | `phase` | Where the statement ended or was cut: `"done"`, `"get_flight_info"`, `"do_get"` or `"decode"` (draining a `DoGet` stream). |
//! | `do_get_sent` | `true` once a `DoGet` request was issued. |
//! | `grpc_code` | `null`, or the gRPC status code's name, for example `"DeadlineExceeded"`, `"InvalidArgument"`, `"Unavailable"`. |
//! | `message` | `null`, or the status message or error text, at most 500 characters, with the token removed. |
//! | `rows`, `batches` | Integers when the outcome is `ok`, else `null`. |
//! | `endpoints` | The `FlightInfo`'s endpoint count, or `null` before it arrived. |
//! | `client_elapsed_ms` | Milliseconds on a monotonic clock from just before `GetFlightInfo` to the end or the cut; `null` when no call started (an endpoint that is not a URI). |
//!
//! The token appears in no field. [`FlightStatement`]'s `Debug` output shows
//! the token as `<redacted>`.

use std::time::{Duration, Instant};

use arrow_flight::error::FlightError;
use arrow_flight::sql::client::FlightSqlServiceClient;
use futures::StreamExt;
use ravel_sql::flight::{END_KEY, START_KEY};
use serde::{Deserialize, Serialize};
use tonic::transport::Channel;

/// The metadata key ravel-sql reads a statement's query id from. ravel-sql
/// does not re-export its own constant, so the name is repeated here.
pub const QUERY_ID_KEY: &str = "x-ravel-query-id";

/// The out file's schema tag.
pub const SCHEMA: &str = "metricsbench-flight-sql/1";

/// The longest `message` kept, in characters.
pub const MESSAGE_MAX_CHARS: usize = 500;

/// One statement to send. Its `Debug` output shows the token as
/// `<redacted>`.
#[derive(Clone)]
pub struct FlightStatement {
    /// `http://HOST:PORT`.
    pub endpoint: String,
    /// The bearer credential, sent as `authorization: Bearer TOKEN`.
    pub token: String,
    /// The statement text, sent as is.
    pub sql: String,
    /// 32 lowercase hex characters, sent as `x-ravel-query-id`.
    pub query_id: String,
    /// `(start, end)`, Unix float seconds as decimal strings, sent verbatim as
    /// `x-ravel-start` and `x-ravel-end`. `None` sends neither.
    pub window: Option<(String, String)>,
    /// The limit on the whole flow.
    pub timeout: Duration,
}

impl std::fmt::Debug for FlightStatement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlightStatement")
            .field("endpoint", &self.endpoint)
            .field("token", &format_args!("<redacted>"))
            .field("sql", &self.sql)
            .field("query_id", &self.query_id)
            .field("window", &self.window)
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// How the statement ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// Every endpoint's stream was drained to its end.
    Ok,
    /// A call or the stream failed.
    Error,
    /// The client's timeout cut the flow.
    Timeout,
}

/// Where the statement ended or was cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// The statement finished.
    Done,
    /// Planning: the `GetFlightInfo` call, including the connection.
    GetFlightInfo,
    /// A `DoGet` call, before its stream started.
    DoGet,
    /// Draining a `DoGet` stream.
    Decode,
}

/// One statement's result, the `--out` object. Fields serialize in
/// declaration order, which is the schema's key order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FlightStatementResult {
    /// [`SCHEMA`].
    pub schema: String,
    /// The id sent.
    pub query_id: String,
    /// How the statement ended.
    pub outcome: Outcome,
    /// Where it ended or was cut.
    pub phase: Phase,
    /// Whether a `DoGet` request was issued.
    pub do_get_sent: bool,
    /// The gRPC status code's name, when the error carried one.
    pub grpc_code: Option<String>,
    /// The status message or error text, at most [`MESSAGE_MAX_CHARS`].
    pub message: Option<String>,
    /// Rows drained, when the outcome is `ok`.
    pub rows: Option<u64>,
    /// Batches drained, when the outcome is `ok`.
    pub batches: Option<u64>,
    /// The `FlightInfo`'s endpoint count, once it arrived.
    pub endpoints: Option<u64>,
    /// Client-side elapsed milliseconds, monotonic; `None` when no call
    /// started (an endpoint that is not a URI).
    pub client_elapsed_ms: Option<f64>,
}

/// Whether `hex` is a query id the server accepts: exactly 32 characters of
/// `0-9` and `a-f`.
pub fn valid_query_id(hex: &str) -> bool {
    hex.len() == 32
        && hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// What the flow reached, kept outside its future so a timeout that drops
/// the future still knows where it was cut.
#[derive(Debug)]
struct Progress {
    phase: Phase,
    do_get_sent: bool,
    endpoints: Option<u64>,
    rows: u64,
    batches: u64,
}

/// A failure inside the flow.
struct Failure {
    grpc_code: Option<String>,
    message: String,
}

impl From<FlightError> for Failure {
    fn from(error: FlightError) -> Self {
        match error {
            FlightError::Tonic(status) => {
                let message = if status.message().is_empty() {
                    status.to_string()
                } else {
                    status.message().to_string()
                };
                Failure {
                    grpc_code: Some(format!("{:?}", status.code())),
                    message,
                }
            }
            other => Failure {
                grpc_code: None,
                message: other.to_string(),
            },
        }
    }
}

/// Send `statement` and report how it ended. Never fails: every error,
/// including an endpoint that is not a URI, is the result's `error` outcome.
pub async fn run_flight_statement(statement: &FlightStatement) -> FlightStatementResult {
    let mut progress = Progress {
        phase: Phase::GetFlightInfo,
        do_get_sent: false,
        endpoints: None,
        rows: 0,
        batches: 0,
    };

    let channel = match Channel::from_shared(statement.endpoint.clone()) {
        Ok(channel) => channel,
        Err(error) => {
            let failure = Failure {
                grpc_code: None,
                message: format!("invalid endpoint: {error}"),
            };
            return result(statement, &progress, Err(Some(failure)), None);
        }
    };
    let mut client = FlightSqlServiceClient::new(channel.connect_lazy());
    client.set_header("authorization", format!("Bearer {}", statement.token));
    client.set_header(QUERY_ID_KEY, statement.query_id.clone());
    if let Some((start, end)) = &statement.window {
        client.set_header(START_KEY, start.clone());
        client.set_header(END_KEY, end.clone());
    }

    let started = Instant::now();
    let ended = tokio::time::timeout(
        statement.timeout,
        flow(&mut client, &statement.sql, &mut progress),
    )
    .await;
    let elapsed_ms = started.elapsed().as_secs_f64() * 1e3;
    let ended = match ended {
        Ok(Ok(())) => Ok(()),
        Ok(Err(failure)) => Err(Some(failure)),
        Err(_elapsed) => Err(None),
    };
    result(statement, &progress, ended, Some(elapsed_ms))
}

/// `GetFlightInfo`, then `DoGet` per endpoint, draining every batch.
async fn flow(
    client: &mut FlightSqlServiceClient<Channel>,
    sql: &str,
    progress: &mut Progress,
) -> Result<(), Failure> {
    progress.phase = Phase::GetFlightInfo;
    let info = client.execute(sql.to_string(), None).await?;
    progress.endpoints = Some(info.endpoint.len() as u64);

    for endpoint in &info.endpoint {
        progress.phase = Phase::DoGet;
        let ticket = endpoint.ticket.clone().ok_or_else(|| Failure {
            grpc_code: None,
            message: "Flight endpoint carries no ticket".to_string(),
        })?;
        progress.do_get_sent = true;
        let mut stream = client.do_get(ticket).await?;
        progress.phase = Phase::Decode;
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            progress.batches += 1;
            progress.rows += batch.num_rows() as u64;
        }
    }
    progress.phase = Phase::Done;
    Ok(())
}

/// Assemble the result. `ended` is `Ok` for a finished statement, `Err(Some)`
/// for a failure and `Err(None)` for a timeout.
fn result(
    statement: &FlightStatement,
    progress: &Progress,
    ended: Result<(), Option<Failure>>,
    client_elapsed_ms: Option<f64>,
) -> FlightStatementResult {
    let (outcome, grpc_code, message, rows, batches) = match ended {
        Ok(()) => (
            Outcome::Ok,
            None,
            None,
            Some(progress.rows),
            Some(progress.batches),
        ),
        Err(Some(failure)) => (
            Outcome::Error,
            failure.grpc_code,
            Some(clean_message(&failure.message, &statement.token)),
            None,
            None,
        ),
        Err(None) => (Outcome::Timeout, None, None, None, None),
    };
    FlightStatementResult {
        schema: SCHEMA.to_string(),
        query_id: statement.query_id.clone(),
        outcome,
        phase: progress.phase,
        do_get_sent: progress.do_get_sent,
        grpc_code,
        message,
        rows,
        batches,
        endpoints: progress.endpoints,
        client_elapsed_ms,
    }
}

/// Remove the token from `message` and cut it to [`MESSAGE_MAX_CHARS`]. The
/// client's error for a header value it cannot send quotes the value, and the
/// authorization header's value holds the token.
fn clean_message(message: &str, token: &str) -> String {
    let scrubbed = if token.is_empty() {
        message.to_string()
    } else {
        message.replace(token, "<token>")
    };
    let text = if scrubbed.is_empty() {
        "error with no message".to_string()
    } else {
        scrubbed
    };
    text.chars().take(MESSAGE_MAX_CHARS).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_loses_the_token_and_is_cut_to_its_bound() {
        let cleaned = clean_message("Cannot convert header value \"Bearer s3cret\\n\"", "s3cret");
        assert!(!cleaned.contains("s3cret"), "{cleaned}");
        assert!(cleaned.contains("<token>"), "{cleaned}");
        let long = "é".repeat(MESSAGE_MAX_CHARS + 10);
        assert_eq!(clean_message(&long, "t").chars().count(), MESSAGE_MAX_CHARS);
    }

    #[test]
    fn a_statement_debug_hides_the_token() {
        let statement = FlightStatement {
            endpoint: "http://127.0.0.1:1".to_string(),
            token: "debug-secret-token-4820".to_string(),
            sql: "SELECT 1".to_string(),
            query_id: "abc".repeat(10) + "de",
            window: Some(("0".to_string(), "14400".to_string())),
            timeout: Duration::from_secs(30),
        };
        let debug = format!("{statement:?}");
        assert!(!debug.contains("debug-secret-token-4820"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
        assert!(debug.contains(&statement.query_id), "{debug}");
    }

    #[tokio::test]
    async fn an_endpoint_that_is_not_a_uri_is_an_error_result() {
        let result = run_flight_statement(&FlightStatement {
            endpoint: "not a uri".to_string(),
            token: "uri-test-token".to_string(),
            sql: "SELECT 1".to_string(),
            query_id: "0".repeat(32),
            window: None,
            timeout: Duration::from_secs(30),
        })
        .await;
        assert_eq!(result.outcome, Outcome::Error, "{result:?}");
        assert_eq!(result.phase, Phase::GetFlightInfo, "{result:?}");
        assert_eq!(result.grpc_code, None, "{result:?}");
        assert_eq!(result.rows, None, "{result:?}");
        assert!(
            result
                .message
                .as_deref()
                .is_some_and(|m| m.starts_with("invalid endpoint")),
            "{result:?}"
        );
        // No call started, so nothing was measured.
        assert_eq!(result.client_elapsed_ms, None, "{result:?}");
    }

    #[tokio::test]
    async fn a_token_the_client_cannot_send_is_not_echoed() {
        let token = "bad\ntoken-value";
        let result = run_flight_statement(&FlightStatement {
            endpoint: "http://127.0.0.1:1".to_string(),
            token: token.to_string(),
            sql: "SELECT 1".to_string(),
            query_id: "0".repeat(32),
            window: None,
            timeout: Duration::from_secs(30),
        })
        .await;
        assert_eq!(result.outcome, Outcome::Error, "{result:?}");
        // The client's refusal quoted the header value, and the scrub replaced
        // the token in it.
        assert!(
            result
                .message
                .as_deref()
                .is_some_and(|m| m.contains("<token>")),
            "{result:?}"
        );
        let json = serde_json::to_string(&result).unwrap_or_default();
        assert!(!json.is_empty() && !json.contains("token-value"), "{json}");
    }
}
