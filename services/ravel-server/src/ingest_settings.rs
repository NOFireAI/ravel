//! What startup writes about the resolved ingest flush settings: one INFO
//! line, and a WARN for each combination that acts in a way its flags do not
//! say (ADR-5567 decisions 1 and 2).

use ravel_ingest::{IngestBudgetRefund, IngestByteBudgetLimit};

use crate::config::{Cli, FlushConcurrency, FlushConcurrencyBySignal, FlushPermitsSource};
use crate::ingest_hold::{queued_flush_bound, queued_flush_cap};

/// The fewest flush permits at which the refund by shard piece was modelled
/// and is measured (ADR-5567 decision 1).
const PIECE_REFUND_MIN_PERMITS: u32 = 16;

/// Writes the resolved ingest flush settings. Call it once at startup, after
/// [`Cli::validate`]. A mode that buffers no ingest builds no router, so it
/// writes nothing.
pub fn log_ingest_settings(cli: &Cli) -> anyhow::Result<()> {
    if !cli.mode.holds_ingest_buffer() {
        return Ok(());
    }
    let flushes = cli.resolve_flush_concurrency();
    warn_raised_queue_caps(&flushes, cli.ingest.max_queued_flushes);
    warn_early_hold(cli, &flushes);

    let hold = cli.resolve_ingest_hold();
    let hold_on = !hold.max_wait.is_zero();
    // `None` leaves the field out of the line: no bound acts.
    let hold_bound = |pair: FlushConcurrency| {
        hold_on.then(|| queued_flush_bound(hold.queued_flushes, default_hold_bound(cli, pair)))
    };
    let cap_source = |pair: FlushConcurrency| {
        if pair.max_queued_flushes > cli.ingest.max_queued_flushes {
            "permits"
        } else {
            "max-queued-flushes"
        }
    };
    let refund_rule = match hold.refund_rule() {
        IngestBudgetRefund::Request => "request",
        IngestBudgetRefund::ShardPiece => "piece",
    };
    let buffer_ceiling = match cli.parse_ingest_buffer_budget()? {
        IngestByteBudgetLimit::Bounded(bytes) => bytes.to_string(),
        IngestByteBudgetLimit::Unlimited => "unlimited".to_string(),
    };
    let queued_flushes_override = hold
        .queued_flushes
        .map_or_else(|| "unset".to_string(), |bound| bound.to_string());
    let (logs, others) = (flushes.logs, flushes.metrics_and_spans);
    tracing::info!(
        logs_permits = logs.max_inflight_flushes,
        logs_permits_source = %logs.permits_source.name(),
        logs_queue_cap = logs.max_queued_flushes,
        logs_queue_cap_source = %cap_source(logs),
        logs_refund_rule = %refund_rule,
        logs_hold_bound = hold_bound(logs),
        metrics_spans_permits = others.max_inflight_flushes,
        metrics_spans_permits_source = %others.permits_source.name(),
        metrics_spans_queue_cap = others.max_queued_flushes,
        metrics_spans_queue_cap_source = %cap_source(others),
        metrics_spans_refund_rule = %refund_rule,
        metrics_spans_hold_bound = hold_bound(others),
        buffer_ceiling_bytes = %buffer_ceiling,
        hold = %if hold_on { "on" } else { "off" },
        max_wait_ms = hold.max_wait.as_millis() as u64,
        queued_flushes_override = %queued_flushes_override,
        "ingest flush permits and head hold (ADR-3718) resolved"
    );
    Ok(())
}

/// The flush-backlog hold's bound for a router with no
/// `--ingest-hold-queued-flushes`.
fn default_hold_bound(cli: &Cli, pair: FlushConcurrency) -> u64 {
    queued_flush_cap(cli.shards, pair.max_queued_flushes)
}

/// One WARN for each queue cap raised to a router's permits. Routers whose cap
/// the same flag raised to the same count share a line.
fn warn_raised_queue_caps(flushes: &FlushConcurrencyBySignal, configured: u32) {
    let (logs, others) = (flushes.logs, flushes.metrics_and_spans);
    let raises = if logs == others {
        vec![("logs, metrics, spans", logs)]
    } else {
        vec![("logs", logs), ("metrics, spans", others)]
    };
    for (routers, pair) in raises {
        if pair.max_queued_flushes == configured {
            continue;
        }
        // Default permits are above the cap only when the cap was lowered.
        let flag = pair.permits_source.flag().unwrap_or("--max-queued-flushes");
        tracing::warn!(
            flag = %flag,
            routers = %routers,
            max_inflight_flushes = pair.max_inflight_flushes,
            configured_max_queued_flushes = configured,
            effective_max_queued_flushes = pair.max_queued_flushes,
            "--max-queued-flushes raised to match the flush permits: a shard refuses a trigger \
             once the queue cap is reached, so permits above it could never be used. The \
             permits are unchanged."
        );
    }
}

/// The two settings under which the flush-backlog hold can act before the byte
/// budget is full or the logs queues are (ADR-5567 decision 1). With the hold
/// off neither applies.
fn warn_early_hold(cli: &Cli, flushes: &FlushConcurrencyBySignal) {
    let hold = cli.resolve_ingest_hold();
    if hold.max_wait.is_zero() {
        return;
    }
    let lowers_bound = |pair: FlushConcurrency| {
        let default_bound = default_hold_bound(cli, pair);
        queued_flush_bound(hold.queued_flushes, default_bound) < default_bound
    };

    if hold.refund_rule() == IngestBudgetRefund::ShardPiece {
        let routers = flushes.routers_where(|pair| {
            pair.max_inflight_flushes < PIECE_REFUND_MIN_PERMITS || lowers_bound(pair)
        });
        if !routers.is_empty() {
            tracing::warn!(
                routers = %routers,
                "--ingest-budget-refund piece is set for ingest routers with fewer than 16 \
                 flush permits per shard, or with --ingest-hold-queued-flushes under --shards x \
                 their queue cap: when flushes stall, the flush-backlog hold can make writes \
                 wait, and can refuse them, before the byte budget is full."
            );
        }
    }

    let logs = flushes.logs;
    if let Some(queued_flushes_override) = hold.queued_flushes
        && logs.permits_source != FlushPermitsSource::Default
        && logs.max_inflight_flushes >= PIECE_REFUND_MIN_PERMITS
        && lowers_bound(logs)
    {
        tracing::warn!(
            queued_flushes_override,
            logs_shards_times_queue_cap = default_hold_bound(cli, logs),
            "--ingest-hold-queued-flushes is under --shards x the logs queue cap: when flushes \
             stall, the flush-backlog hold can make writes wait, and can refuse them, before the \
             logs shards fill their queues. Under --shards x the logs permits, it can do so \
             before they use their permits."
        );
    }
}
