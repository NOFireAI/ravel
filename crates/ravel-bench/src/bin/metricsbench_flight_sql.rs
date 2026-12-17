//! MetricsBench one-statement Flight SQL client (ADR-4802 task B1, issue
//! #4820).
//!
//! Sends ONE Flight SQL statement to a running `ravel-server` with a query id,
//! an optional window and a bearer credential, and writes how it ended as one
//! JSON object (schema `metricsbench-flight-sql/1`) to `--out`. The flow, the
//! metadata and the out schema live in [`ravel_bench::metrics_flight_sql`];
//! this file parses and validates the arguments, reads the credential from
//! the environment and writes the result.
//!
//! Usage:
//!
//! ```text
//! METRICSBENCH_TOKEN=... metricsbench_flight_sql \
//!     --endpoint http://HOST:PORT --bearer-token-env METRICSBENCH_TOKEN \
//!     --query-file statement.sql --query-id <32 lowercase hex> \
//!     --timeout-secs 600 --out result.json [--start SECS --end SECS]
//! ```
//!
//! The token is read from the environment variable `--bearer-token-env`
//! names, never from argv, and is written to neither `--out` nor stderr.
//!
//! It only reads: it calls `GetFlightInfo` and `DoGet` and nothing else, and
//! `ravel-server` refuses every writing statement on that `GetFlightInfo`
//! call before planning it (ravel-sql's `validate_query`, which
//! `get_flight_info_statement` runs right after authentication, answers
//! `InvalidArgument`). The one store write the Flight path can still make is
//! the query audit record, which `deploy/metricsbench/ravel.yml` turns off
//! with `--audit-mode off`. So `deploy/metricsbench/run.sh --readback-kept`
//! must check that flag on every list holding a flight-sql statement, and its
//! whole-bucket before and after comparison remains the backstop.
//!
//! Exit codes: 0 the out file was written, whatever the outcome, including
//! an error or a timeout, so exit 0 does not mean the statement succeeded:
//! the out file's `outcome` says how it ended; 2 a clap parse error; 64 an
//! argument was refused before any connection (a query id that is not 32
//! characters of `0-9` and `a-f`, the token variable unset or empty,
//! `--start` without `--end` or the reverse, a seconds value that does not
//! parse as a finite number, an unreadable or empty query file, a timeout
//! outside 1 to 86400), with one line on stderr naming the flag and nothing
//! written; 70 no out file was written, because `--out` could not be written
//! or the async runtime could not be built.
//!
//! Build: `cargo build --release --locked -p ravel-bench --features
//! flight-lane --bin metricsbench_flight_sql`.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use ravel_bench::metrics_flight_sql::{
    FlightStatement, FlightStatementResult, run_flight_statement, valid_query_id,
};

const EX_USAGE: u8 = 64;
const EX_SOFTWARE: u8 = 70;

/// The longest `--timeout-secs` accepted: one day.
const MAX_TIMEOUT_SECS: u64 = 86_400;

/// Send one Flight SQL statement and write how it ended as JSON.
#[derive(Debug, Parser)]
#[command(name = "metricsbench_flight_sql")]
struct Args {
    /// The server's Flight SQL endpoint, `http://HOST:PORT`.
    #[arg(long)]
    endpoint: String,
    /// The environment variable holding the bearer token. The token is never
    /// taken from argv.
    #[arg(long)]
    bearer_token_env: String,
    /// The file holding the statement text, read whole.
    #[arg(long)]
    query_file: PathBuf,
    /// The statement's query id: exactly 32 characters of 0-9 and a-f.
    #[arg(long)]
    query_id: String,
    /// The client's limit on the whole statement, 1 to 86400 seconds.
    #[arg(long)]
    timeout_secs: u64,
    /// Where the result object is written.
    #[arg(long)]
    out: PathBuf,
    /// Window start, Unix seconds as a decimal, sent verbatim. Needs --end.
    #[arg(long, allow_hyphen_values = true)]
    start: Option<String>,
    /// Window end, Unix seconds as a decimal, sent verbatim. Needs --start.
    #[arg(long, allow_hyphen_values = true)]
    end: Option<String>,
}

fn main() -> ExitCode {
    let args = Args::parse();
    let statement = match validate(&args) {
        Ok(statement) => statement,
        Err(line) => {
            eprintln!("metricsbench_flight_sql: {line}");
            return ExitCode::from(EX_USAGE);
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("metricsbench_flight_sql: building the async runtime failed: {error}");
            return ExitCode::from(EX_SOFTWARE);
        }
    };
    let result = runtime.block_on(run_flight_statement(&statement));
    match write_result(&args.out, &result) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!(
                "metricsbench_flight_sql: --out {}: {error}",
                args.out.display()
            );
            ExitCode::from(EX_SOFTWARE)
        }
    }
}

/// Check every argument before any connection. The error is the one stderr
/// line, naming the flag; it never holds the token.
fn validate(args: &Args) -> Result<FlightStatement, String> {
    if !valid_query_id(&args.query_id) {
        return Err("--query-id must be exactly 32 characters of 0-9 and a-f".to_string());
    }
    let token = match std::env::var(&args.bearer_token_env) {
        Ok(token) if !token.is_empty() => token,
        _ => {
            return Err(format!(
                "--bearer-token-env names `{}`, which is unset, empty or not UTF-8",
                args.bearer_token_env
            ));
        }
    };
    let window = match (&args.start, &args.end) {
        (None, None) => None,
        (Some(_), None) => return Err("--start needs --end".to_string()),
        (None, Some(_)) => return Err("--end needs --start".to_string()),
        (Some(start), Some(end)) => {
            finite_seconds("--start", start)?;
            finite_seconds("--end", end)?;
            Some((start.clone(), end.clone()))
        }
    };
    let sql = std::fs::read_to_string(&args.query_file).map_err(|error| {
        format!(
            "--query-file {} cannot be read: {error}",
            args.query_file.display()
        )
    })?;
    if sql.trim().is_empty() {
        return Err(format!(
            "--query-file {} is empty",
            args.query_file.display()
        ));
    }
    if !(1..=MAX_TIMEOUT_SECS).contains(&args.timeout_secs) {
        return Err(format!(
            "--timeout-secs must be 1 to {MAX_TIMEOUT_SECS}, got {}",
            args.timeout_secs
        ));
    }
    Ok(FlightStatement {
        endpoint: args.endpoint.clone(),
        token,
        sql,
        query_id: args.query_id.clone(),
        window,
        timeout: Duration::from_secs(args.timeout_secs),
    })
}

/// Refuse a seconds value that does not parse as a finite `f64`.
fn finite_seconds(flag: &str, value: &str) -> Result<(), String> {
    match value.parse::<f64>() {
        Ok(seconds) if seconds.is_finite() => Ok(()),
        _ => Err(format!("{flag} must be a finite decimal number of seconds")),
    }
}

/// Write `result` to a temporary file beside `out`, then rename it over
/// `out`, so a reader sees the whole object or nothing.
fn write_result(out: &Path, result: &FlightStatementResult) -> std::io::Result<()> {
    let name = out
        .file_name()
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "names no file"))?;
    let mut temp_name = std::ffi::OsString::from(".");
    temp_name.push(name);
    temp_name.push(format!(".tmp.{}", std::process::id()));
    let temp = out.with_file_name(temp_name);
    let mut json = serde_json::to_vec(result).map_err(std::io::Error::other)?;
    json.push(b'\n');
    let written = std::fs::File::create(&temp).and_then(|mut file| {
        file.write_all(&json)?;
        file.sync_all()
    });
    match written.and_then(|()| std::fs::rename(&temp, out)) {
        Ok(()) => Ok(()),
        Err(error) => {
            let _ = std::fs::remove_file(&temp);
            Err(error)
        }
    }
}
