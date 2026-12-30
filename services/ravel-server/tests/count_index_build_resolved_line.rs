//! Process-isolated test for the `performance default resolved` log line
//! that `resolve_compactor_config` emits for `rlog_l1_part_memory_target_bytes`.
//!
//! Moved out of `src/config.rs` (issue #5745): `capture_events` installs a
//! thread-local tracing subscriber, but the `tracing` crate's callsite
//! interest cache is process-global. When other tests in the same binary set
//! subscribers with different level filters, the callsite cache can suppress
//! events before dispatch reaches the thread-local subscriber, so the
//! captured-line assertion fails non-deterministically under `cargo test`.
//! Each integration test file is its own binary, so this test gets a clean
//! callsite cache with no interference.

#![allow(clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use parking_lot::Mutex;
use ravel_server::config::{Cli, HostProfile, PERF_SOURCE_FLAG};

/// Captures tracing events at the given level into a shared `Vec<String>`,
/// one entry per event, each entry holding the visitor-formatted fields.
#[derive(Clone)]
struct LevelEventCapture {
    level: tracing::Level,
    lines: Arc<Mutex<Vec<String>>>,
}

impl<S> tracing_subscriber::Layer<S> for LevelEventCapture
where
    S: tracing::Subscriber,
{
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if *event.metadata().level() != self.level {
            return;
        }
        #[derive(Default)]
        struct Visitor(String);
        impl tracing::field::Visit for Visitor {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                use std::fmt::Write as _;
                let _ = write!(self.0, " {}={value:?}", field.name());
            }
            fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                use std::fmt::Write as _;
                let _ = write!(self.0, " {}={value}", field.name());
            }
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write as _;
                let _ = write!(self.0, " {}={value:?}", field.name());
            }
        }
        let mut visitor = Visitor::default();
        event.record(&mut visitor);
        self.lines.lock().push(visitor.0);
    }
}

fn capture_events(
    level: tracing::Level,
) -> (Arc<Mutex<Vec<String>>>, tracing::subscriber::DefaultGuard) {
    use tracing_subscriber::layer::SubscriberExt as _;

    let lines: Arc<Mutex<Vec<String>>> = Default::default();
    let subscriber = tracing_subscriber::registry().with(LevelEventCapture {
        level,
        lines: lines.clone(),
    });
    let guard = tracing::subscriber::set_default(subscriber);
    (lines, guard)
}

fn compactor_at_budget(budget_bytes: u64, args: &[&str]) -> ravel_maintain::CompactorConfig {
    let budget = budget_bytes.to_string();
    let mut argv = vec!["ravel-server", "--memory-budget-bytes", budget.as_str()];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv).expect("flags parse");
    let performance = cli
        .resolve_performance(&HostProfile::new(
            16, None, None, None, None, None, None, None, None,
        ))
        .expect("performance defaults resolve");
    assert_eq!(performance.sources.memory_budget_bytes, PERF_SOURCE_FLAG);
    let gc_runtime = cli
        .resolve_gc_runtime(Duration::from_secs(30))
        .expect("gc runtime");
    cli.resolve_compactor_config(&gc_runtime, &performance)
        .expect("compactor config")
}

/// The `performance default resolved` line names the switch and the bytes
/// it deducted: 0 off; on, 160 MiB at concurrency 1 and 640 MiB at 4,
/// also where the target sits at its floor; and 0 for an explicit target,
/// which no deduction moves.
#[test]
fn count_index_build_is_named_on_the_resolved_line() {
    const GIB: u64 = 1 << 30;
    let line = |budget: u64, args: &[&str]| {
        let (lines, guard) = capture_events(tracing::Level::INFO);
        compactor_at_budget(budget, args);
        drop(guard);
        let lines = lines.lock().clone();
        let resolved: Vec<String> = lines
            .into_iter()
            .filter(|l| {
                l.contains("performance default resolved")
                    && l.contains("setting=\"rlog_l1_part_memory_target_bytes\"")
            })
            .collect();
        assert_eq!(resolved.len(), 1, "exactly one resolved line: {resolved:?}");
        resolved[0].clone()
    };
    let off = line(
        30 * GIB,
        &[
            "--maintain-unit-concurrency",
            "1",
            "--count-index-build=false",
        ],
    );
    assert!(off.contains(" count_index_build=false"), "{off}");
    assert!(off.contains(" count_index_deduction_bytes=0"), "{off}");
    let one = line(
        30 * GIB,
        &["--maintain-unit-concurrency", "1", "--count-index-build"],
    );
    assert!(one.contains(" count_index_build=true"), "{one}");
    assert!(
        one.contains(" count_index_deduction_bytes=167772160"),
        "{one}"
    );
    assert!(one.contains(" value=1321205760"), "{one}");
    let floor = line(
        28 * GIB,
        &["--maintain-unit-concurrency", "4", "--count-index-build"],
    );
    assert!(floor.contains(" count_index_build=true"), "{floor}");
    assert!(
        floor.contains(" count_index_deduction_bytes=671088640"),
        "{floor}"
    );
    assert!(floor.contains(" value=268435456"), "{floor}");
    let explicit = line(
        28 * GIB,
        &[
            "--count-index-build",
            "--maintain-l1-part-memory-target-bytes",
            "16777216",
        ],
    );
    assert!(explicit.contains(" count_index_build=true"), "{explicit}");
    assert!(
        explicit.contains(" count_index_deduction_bytes=0"),
        "{explicit}"
    );
}
