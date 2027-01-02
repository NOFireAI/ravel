//! The startup line of the resolved ingest flush settings and the WARN lines
//! beside it (ADR-5567 decisions 1 and 2): each is written exactly once, with
//! the figures read here by field name, and not at all when its case does not
//! hold. The last test reads them from a run of the shipped binary.
#![allow(clippy::expect_used)]

use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use clap::Parser;
use ravel_server::Cli;
use ravel_server::ingest_settings::log_ingest_settings;
use tracing_subscriber::fmt::MakeWriter;

const SETTINGS: &str = "ingest flush permits and head hold (ADR-3718) resolved";
const RAISED: &str = "--max-queued-flushes raised to match the flush permits";
const PIECE: &str = "--ingest-budget-refund piece is set for ingest routers with fewer than 16";
const EARLY_HOLD: &str = "--ingest-hold-queued-flushes is under --shards x the logs queue cap";

#[derive(Clone, Default)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("log buffer").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for CapturedLog {
    type Writer = CapturedLog;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// What startup writes for `args`, which have to pass validation.
fn written(args: &[&str]) -> Vec<String> {
    let cli = Cli::try_parse_from(["ravel-server"].iter().chain(args)).expect("args parse");
    cli.validate().expect("args validate");
    written_for(&cli)
}

fn written_for(cli: &Cli) -> Vec<String> {
    captured(|| log_ingest_settings(cli).expect("the settings resolve"))
}

fn captured(write: impl FnOnce()) -> Vec<String> {
    let log = CapturedLog::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_max_level(tracing::Level::INFO)
        .with_ansi(false)
        .finish();
    tracing::subscriber::with_default(subscriber, write);
    let bytes = log.0.lock().expect("log buffer").clone();
    let text = String::from_utf8(bytes).expect("utf-8");
    text.lines().map(str::to_string).collect()
}

/// A line's fields. A value runs to the next `name=`, so it can hold spaces.
fn fields(line: &str) -> BTreeMap<String, String> {
    let mut fields: Vec<(String, String)> = Vec::new();
    for word in line.split(' ') {
        match word.split_once('=') {
            Some((name, value)) => fields.push((name.to_string(), value.to_string())),
            None => {
                if let Some((_, value)) = fields.last_mut() {
                    value.push(' ');
                    value.push_str(word);
                }
            }
        }
    }
    let count = fields.len();
    let fields: BTreeMap<_, _> = fields.into_iter().collect();
    assert_eq!(fields.len(), count, "each field is there once: {line}");
    fields
}

/// A message and its fields.
type Expected<'a> = (&'a str, &'a [(&'a str, &'a str)]);

fn assert_line(line: &str, level: &str, (message, expected): Expected<'_>, args: &[&str]) {
    assert!(line.contains(&format!(" {level} ")), "{args:?}: {line}");
    assert!(line.contains(message), "{args:?}: {line}");
    let expected: BTreeMap<String, String> = expected
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    assert_eq!(fields(line), expected, "{args:?}: {line}");
}

/// The WARN lines of `args` are exactly `expected`, and the settings line is
/// there once.
fn assert_warnings(args: &[&str], expected: &[Expected<'_>]) {
    let lines = written(args);
    let (settings, warnings): (Vec<_>, Vec<_>) =
        lines.iter().partition(|line| line.contains(SETTINGS));
    assert_eq!(settings.len(), 1, "{args:?}: {lines:?}");
    assert_eq!(warnings.len(), expected.len(), "{args:?}: {warnings:?}");
    for (line, expected) in warnings.into_iter().zip(expected) {
        assert_line(line, "WARN", *expected, args);
    }
}

/// The fields of a raised queue cap's line.
fn raise<'a>(
    flag: &'a str,
    routers: &'a str,
    permits: &'a str,
    cap: &'a str,
) -> [(&'a str, &'a str); 5] {
    [
        ("flag", flag),
        ("routers", routers),
        ("max_inflight_flushes", permits),
        ("configured_max_queued_flushes", cap),
        ("effective_max_queued_flushes", permits),
    ]
}

/// One test for every captured line, so no two threads of this binary reach
/// the same log statement under different subscribers.
#[test]
fn startup_writes_each_ingest_settings_line_once() {
    settings_line_names_every_resolved_value();
    a_raised_queue_cap_names_its_flag_and_routers();
    the_piece_refund_warning_names_its_routers();
    a_low_hold_override_warning_carries_both_numbers();
    one_permit_warning_names_the_routers_that_have_one();
}

/// Written by [`Cli::validate`], once.
fn one_permit_warning_names_the_routers_that_have_one() {
    const ONE: &str = "one flush permit per shard gives no cross-tenant flush isolation";
    for (args, routers) in [
        (
            &["--max-inflight-flushes=1"][..],
            Some("logs, metrics, spans"),
        ),
        (&["--max-inflight-flushes-logs=1"], Some("logs")),
        (
            &["--max-inflight-flushes=1", "--max-inflight-flushes-logs=8"],
            Some("metrics, spans"),
        ),
        (&[], None),
    ] {
        let cli = Cli::try_parse_from(["ravel-server"].iter().chain(args)).expect("args parse");
        let lines = captured(|| cli.validate().expect("args validate"));
        let lines: Vec<_> = lines.iter().filter(|line| line.contains(ONE)).collect();
        assert_eq!(lines.len(), usize::from(routers.is_some()), "{lines:?}");
        if let Some(routers) = routers {
            assert_line(lines[0], "WARN", (ONE, &[("routers", routers)]), args);
        }
    }
}

fn settings_line_names_every_resolved_value() {
    for (args, expected) in [
        (
            &[][..],
            &[
                ("logs_permits", "8"),
                ("logs_permits_source", "default"),
                ("logs_queue_cap", "8"),
                ("logs_queue_cap_source", "max-queued-flushes"),
                ("logs_refund_rule", "request"),
                ("logs_hold_bound", "32"),
                ("metrics_spans_permits", "8"),
                ("metrics_spans_permits_source", "default"),
                ("metrics_spans_queue_cap", "8"),
                ("metrics_spans_queue_cap_source", "max-queued-flushes"),
                ("metrics_spans_refund_rule", "request"),
                ("metrics_spans_hold_bound", "32"),
                ("buffer_ceiling_bytes", "536870912"),
                ("hold", "on"),
                ("max_wait_ms", "1000"),
                ("queued_flushes_override", "unset"),
            ][..],
        ),
        (
            &[
                "--max-inflight-flushes=12",
                "--max-inflight-flushes-logs=16",
                "--max-queued-flushes=12",
                "--ingest-hold-queued-flushes=96",
                "--ingest-budget-refund=piece",
                "--max-ingest-buffer-bytes=0",
            ],
            &[
                ("logs_permits", "16"),
                ("logs_permits_source", "flag-logs"),
                ("logs_queue_cap", "16"),
                ("logs_queue_cap_source", "permits"),
                ("logs_refund_rule", "piece"),
                ("logs_hold_bound", "96"),
                ("metrics_spans_permits", "12"),
                ("metrics_spans_permits_source", "flag"),
                ("metrics_spans_queue_cap", "12"),
                ("metrics_spans_queue_cap_source", "max-queued-flushes"),
                ("metrics_spans_refund_rule", "piece"),
                ("metrics_spans_hold_bound", "96"),
                ("buffer_ceiling_bytes", "unlimited"),
                ("hold", "on"),
                ("max_wait_ms", "1000"),
                ("queued_flushes_override", "96"),
            ],
        ),
        // The hold off: the line says so and carries no bound.
        (
            &[
                "--mode=gateway",
                "--max-inflight-flushes-logs=16",
                "--ingest-hold-max-wait=0",
                "--ingest-hold-queued-flushes=32",
            ],
            &[
                ("logs_permits", "16"),
                ("logs_permits_source", "flag-logs"),
                ("logs_queue_cap", "16"),
                ("logs_queue_cap_source", "permits"),
                ("logs_refund_rule", "request"),
                ("metrics_spans_permits", "8"),
                ("metrics_spans_permits_source", "default"),
                ("metrics_spans_queue_cap", "8"),
                ("metrics_spans_queue_cap_source", "max-queued-flushes"),
                ("metrics_spans_refund_rule", "request"),
                ("buffer_ceiling_bytes", "536870912"),
                ("hold", "off"),
                ("max_wait_ms", "0"),
                ("queued_flushes_override", "32"),
            ],
        ),
    ] {
        let lines = written(args);
        let settings: Vec<_> = lines.iter().filter(|l| l.contains(SETTINGS)).collect();
        assert_eq!(settings.len(), 1, "{args:?}: {lines:?}");
        assert_line(settings[0], "INFO", (SETTINGS, expected), args);
    }
    // Neither mode builds an ingest router.
    for mode in ["--mode=query", "--mode=maintain"] {
        let args = ["ravel-server", mode, "--max-inflight-flushes-logs=16"];
        let cli = Cli::try_parse_from(args).expect("args parse");
        assert_eq!(written_for(&cli), [] as [&str; 0], "{mode}");
    }
}

fn a_raised_queue_cap_names_its_flag_and_routers() {
    const ALL: &str = "--max-inflight-flushes";
    const LOGS: &str = "--max-inflight-flushes-logs";
    for (args, raises) in [
        (&["--max-inflight-flushes=8"][..], &[][..]),
        (&["--max-inflight-flushes-logs=4"], &[]),
        (
            &["--max-inflight-flushes=16", "--max-queued-flushes=16"],
            &[],
        ),
        (
            &["--max-inflight-flushes=16"],
            &[raise(ALL, "logs, metrics, spans", "16", "8")],
        ),
        (
            &["--max-inflight-flushes-logs=16"],
            &[raise(LOGS, "logs", "16", "8")],
        ),
        (
            &["--max-inflight-flushes=12", "--max-inflight-flushes-logs=8"],
            &[raise(ALL, "metrics, spans", "12", "8")],
        ),
        (
            &[
                "--max-inflight-flushes=12",
                "--max-inflight-flushes-logs=16",
            ],
            &[
                raise(LOGS, "logs", "16", "8"),
                raise(ALL, "metrics, spans", "12", "8"),
            ],
        ),
        // Here the flag that lowered the cap is the cause.
        (
            &["--max-queued-flushes=4"],
            &[raise(
                "--max-queued-flushes",
                "logs, metrics, spans",
                "8",
                "4",
            )],
        ),
    ] {
        let expected: Vec<Expected<'_>> = raises.iter().map(|r| (RAISED, &r[..])).collect();
        assert_warnings(args, &expected);
    }
}

fn the_piece_refund_warning_names_its_routers() {
    const PIECE_FLAG: &str = "--ingest-budget-refund=piece";
    for (args, routers) in [
        (&[PIECE_FLAG][..], Some("logs, metrics, spans")),
        (
            &[
                PIECE_FLAG,
                "--max-inflight-flushes=16",
                "--max-queued-flushes=16",
            ],
            None,
        ),
        (
            &[
                PIECE_FLAG,
                "--max-inflight-flushes-logs=16",
                "--max-queued-flushes=16",
            ],
            Some("metrics, spans"),
        ),
        (
            &[
                PIECE_FLAG,
                "--max-inflight-flushes=15",
                "--max-inflight-flushes-logs=16",
                "--max-queued-flushes=16",
            ],
            Some("metrics, spans"),
        ),
        (&[PIECE_FLAG, "--ingest-hold-max-wait=0"], None),
        (&["--ingest-budget-refund=request"], None),
        // At the bound of the routers, so only the permits count.
        (
            &[
                PIECE_FLAG,
                "--max-inflight-flushes=16",
                "--max-queued-flushes=16",
                "--ingest-hold-queued-flushes=64",
            ],
            None,
        ),
    ] {
        let fields = routers.map(|routers| [("routers", routers)]);
        let expected: Vec<Expected<'_>> = fields.iter().map(|f| (PIECE, &f[..])).collect();
        assert_warnings(args, &expected);
    }
}

fn a_low_hold_override_warning_carries_both_numbers() {
    const LOGS: &str = "--max-inflight-flushes-logs=16";
    let logs_raise = raise("--max-inflight-flushes-logs", "logs", "16", "8");
    let early = |bound, cap| {
        [
            ("queued_flushes_override", bound),
            ("logs_shards_times_queue_cap", cap),
        ]
    };
    let (low, low_deep) = (early("32", "64"), early("64", "96"));
    let just_low = early("63", "64");

    assert_warnings(
        &[LOGS, "--ingest-hold-queued-flushes=32"],
        &[(RAISED, &logs_raise), (EARLY_HOLD, &low)],
    );
    assert_warnings(
        &[LOGS, "--ingest-hold-queued-flushes=63"],
        &[(RAISED, &logs_raise), (EARLY_HOLD, &just_low)],
    );
    assert_warnings(
        &[
            LOGS,
            "--max-queued-flushes=24",
            "--ingest-hold-queued-flushes=64",
        ],
        &[(EARLY_HOLD, &low_deep)],
    );
    // Set by the flag for all three routers, it is the same.
    assert_warnings(
        &[
            "--max-inflight-flushes=16",
            "--max-queued-flushes=16",
            "--ingest-hold-queued-flushes=32",
        ],
        &[(EARLY_HOLD, &low)],
    );
    // Both cases at once: both lines. The override is under every bound.
    assert_warnings(
        &[
            "--max-inflight-flushes=16",
            "--max-queued-flushes=16",
            "--ingest-hold-queued-flushes=32",
            "--ingest-budget-refund=piece",
        ],
        &[
            (PIECE, &[("routers", "logs, metrics, spans")]),
            (EARLY_HOLD, &low),
        ],
    );
    // An override equal to the bound, none at all, permits under 16, permits
    // no flag set, and the hold off.
    assert_warnings(
        &[LOGS, "--ingest-hold-queued-flushes=64"],
        &[(RAISED, &logs_raise)],
    );
    assert_warnings(&[LOGS], &[(RAISED, &logs_raise)]);
    assert_warnings(
        &[
            "--max-inflight-flushes-logs=15",
            "--max-queued-flushes=16",
            "--ingest-hold-queued-flushes=32",
        ],
        &[],
    );
    assert_warnings(&["--ingest-hold-queued-flushes=16"], &[]);
    assert_warnings(
        &[
            LOGS,
            "--ingest-hold-queued-flushes=32",
            "--ingest-hold-max-wait=0",
        ],
        &[(RAISED, &logs_raise)],
    );
}

/// Kills the server when the test ends, by a failed assertion too.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// `main` writes the lines once and builds the routers from the same values:
/// its `/metrics` shows the permits of each signal. The flag comes from its
/// environment variable here.
#[test]
fn the_binary_writes_the_lines_once_and_serves_the_permits() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_ravel-server"))
        .args([
            "--listen-http=127.0.0.1:0",
            "--listen-grpc=127.0.0.1:0",
            "--tenant-hash-unkeyed",
            "--ingest-hold-queued-flushes=32",
            "--ingest-budget-refund=piece",
        ])
        .env("RUST_LOG", "info")
        .env("RAVEL_MAX_INFLIGHT_FLUSHES_LOGS", "16")
        .env_remove("RAVEL_MAX_QUEUED_FLUSHES")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("the built binary runs");
    let stdout = child.stdout.take().expect("stdout is piped");
    let server = Server(child);
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if sender.send(line).is_err() {
                break;
            }
        }
    });
    let mut lines = Vec::new();
    let address = loop {
        let line = receiver
            .recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|err| panic!("no listening line ({err}): {lines:?}"));
        let line = strip_ansi(&line);
        let http = line
            .contains("ravel-server listening")
            .then(|| line.split(' ').find_map(|word| word.strip_prefix("http=")))
            .flatten()
            .map(str::to_string);
        lines.push(line);
        if let Some(http) = http {
            break http;
        }
    };

    for message in [SETTINGS, RAISED, PIECE, EARLY_HOLD] {
        let count = lines.iter().filter(|line| line.contains(message)).count();
        assert_eq!(count, 1, "{message}: {lines:?}");
    }
    let settings = lines.iter().find(|line| line.contains(SETTINGS));
    let settings = fields(settings.expect("counted above"));
    assert_eq!(settings["logs_permits_source"], "flag-logs");
    assert_eq!(settings["logs_hold_bound"], "32");

    let mut stream = TcpStream::connect(&address).expect("the server accepts");
    write!(
        stream,
        "GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n"
    )
    .expect("the request is sent");
    let mut page = String::new();
    stream
        .read_to_string(&mut page)
        .expect("the page is read to its end");
    for (signal, permits) in [("metrics", 8), ("logs", 16), ("spans", 8)] {
        let sample =
            format!("ravel_ingest_flush_permits{{mode=\"all\",signal=\"{signal}\"}} {permits}");
        assert!(page.contains(&sample), "no {sample}");
    }
    drop(server);
}

fn strip_ansi(text: &str) -> String {
    let mut plain = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            chars.by_ref().find(char::is_ascii_alphabetic);
        } else {
            plain.push(c);
        }
    }
    plain
}
