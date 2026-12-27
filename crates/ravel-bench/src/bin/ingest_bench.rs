//! End-to-end ingest benchmark: drives `IngestRouter` directly (no HTTP)
//! against a real or in-memory object store. Thin wrapper around
//! `ravel_bench::ingest::run`, mirroring
//! `concurrent_bench`/`s3_e2e_bench`: the flag surface, validation, and
//! report structure all live in the lib so `tests/ingest_smoke.rs` exercises
//! the same path this bin runs. Report-only: never changes
//! ravel-ingest/ravel-catalog behavior, only measures it.
//!
//! Exits 1 and prints no report when a commit token of an acknowledged write
//! cannot be resolved to its segment.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use clap::Parser;
use ravel_bench::ingest::{IngestBenchArgs, Report, run};

#[tokio::main]
async fn main() {
    let args = IngestBenchArgs::parse();
    if let Err(err) = args.validate() {
        eprintln!("error: {err}");
        std::process::exit(2);
    }
    let config = args.to_config();
    let report = match run(&config).await {
        Ok(report) => report,
        Err(missing) => {
            eprintln!("ingest_bench: {missing}; no report printed");
            std::process::exit(1);
        }
    };

    println!(
        "{}",
        serde_json::to_string_pretty(&report).expect("serialize report")
    );
    print_human_table(&report);
}

fn print_human_table(report: &Report) {
    println!("\ningest_bench report");
    println!("  store             : {}", report.config.store);
    println!("  shards            : {}", report.config.shards);
    println!("  target_series     : {}", report.config.target_series);
    println!("  points_per_sec cfg: {}", report.config.points_per_sec);
    println!("  duration_secs     : {}", report.config.duration_secs);
    println!("  batch_size        : {}", report.config.batch_size);
    println!(
        "  max_inflight_flush: {}",
        report.config.max_inflight_flushes
    );
    println!("  flush_delay_policy: {}", report.config.flush_delay_policy);
    println!(
        "  accepted points/s : {:.1}",
        report.accepted_points_per_sec
    );
    println!("  accepted points   : {}", report.accepted_points);
    if let Some(secs) = report.time_to_last_ack_secs {
        println!("  time to last ack s: {secs:.3}");
    }
    if let Some(secs) = report.after_last_ack_secs {
        println!("  checks after it s : {secs:.3}");
    }
    println!(
        "  ack latency ms    : p50={:.3} p95={:.3} p99={:.3} max={:.3} (n={})",
        report.ack_latency_ms.p50,
        report.ack_latency_ms.p95,
        report.ack_latency_ms.p99,
        report.ack_latency_ms.max,
        report.ack_latency_ms.count
    );
    println!("{}", report.flush_counts().breakdown_line());
    print!(
        "  in-flight depth   : max_observed={} (n={}, {}) histogram=[",
        report.in_flight_depth.max_observed,
        report.in_flight_depth.samples,
        report.in_flight_depth.source
    );
    for (i, bucket) in report.in_flight_depth.histogram.iter().enumerate() {
        if i > 0 {
            print!(" ");
        }
        print!("{}:{}", bucket.depth, bucket.samples);
    }
    println!("]");
    println!("  put_retries       : {}", report.put_retries);
    println!(
        "{}",
        ravel_bench::format_abandoned_line(
            report.abandoned_retry_exhausted,
            report.abandoned_queue_deadline,
            report.abandoned_input_rejected,
        )
    );
    println!(
        "  acks ok/err       : {}/{}",
        report.acks_ok, report.acks_err
    );
    println!("  estimated PUTs    : {}", report.estimated_put_count);
    println!("  bytes_written     : {}", report.bytes_written);
    println!("  logical_bytes     : {}", report.logical_bytes);
    println!("  write_amplification: {:.3}", report.write_amplification);
    println!(
        "  visibility lag ms : avg={:.3} max={:.3} resolved={} unresolved={}",
        report.visibility_lag_ms.avg,
        report.visibility_lag_ms.max,
        report.visibility_lag_ms.resolved_count,
        report.visibility_lag_ms.unresolved_count
    );
    #[cfg(feature = "stage-timing")]
    {
        let b = &report.stage_breakdown;
        println!(
            "  stage harness ns  : decode={} normalize={}",
            b.harness_stages.decode.total_ns, b.harness_stages.normalize.total_ns
        );
        println!(
            "  stage seam ns     : admit={} route={} merge={} encode={}",
            b.seam_stages.admit.total_ns,
            b.seam_stages.route.total_ns,
            b.seam_stages.merge.total_ns,
            b.seam_stages.encode.total_ns
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ravel_bench::ingest::{FlushDelayPolicy, IngestBenchConfig};
    use ravel_object_store::ObjectStoreBackend;
    use std::sync::Arc;
    use std::time::Duration;

    /// `max_flush_lifetime: Duration::ZERO` deterministically abandons the
    /// sole flush in the queue (same guard `ravel_bench::ingest`'s and
    /// `ravel_bench::e2e`'s own tests of this name use), so the rendered
    /// abandoned-reasons line must show it under `queue_deadline`, not folded
    /// into `retry_exhausted` and not missing entirely.
    #[tokio::test]
    async fn abandoned_queue_deadline_appears_in_rendered_report() {
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(ravel_object_store::memory::MemoryStore::new());
        let config = IngestBenchConfig {
            store,
            store_label: "memory".to_string(),
            shards: 1,
            target_series: 1,
            points_per_sec: 1,
            duration_secs: 1,
            batch_size: 1,
            ack_timeout_secs: 5,
            max_inflight_flushes: 1,
            flush_delay_policy: FlushDelayPolicy::Fixed,
            max_flush_lifetime: Duration::ZERO,
        };

        let report = run(&config).await.expect("every token visible");

        assert_eq!(
            ravel_bench::format_abandoned_line(
                report.abandoned_retry_exhausted,
                report.abandoned_queue_deadline,
                report.abandoned_input_rejected
            ),
            "  abandoned         : retry_exhausted=0 queue_deadline=1 input_rejected=0"
        );
    }
}
