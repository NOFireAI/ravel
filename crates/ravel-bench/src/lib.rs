//! Benchmark harness for Ravel. Report-only: this crate never changes library
//! behavior, it only measures it.

/// The console line reporting the three-way split of abandoned flushes.
///
/// Shared by every bench binary that prints one. It lived as a verbatim copy
/// per binary, which is the drift this split exists to remove: a fourth
/// abandonment reason added to one copy and not the other makes two bench
/// reports print different splits of the same counter set.
pub fn format_abandoned_line(
    retry_exhausted: u64,
    queue_deadline: u64,
    input_rejected: u64,
) -> String {
    format!(
        "  abandoned         : retry_exhausted={retry_exhausted} \
queue_deadline={queue_deadline} input_rejected={input_rejected}"
    )
}

pub mod allocator;
pub mod bench_env;
pub mod body_path_stage0;
pub mod catalog_decode_cost;
#[cfg(feature = "sql-latency")]
pub mod clickbench_parquet;
pub mod codecs;
#[cfg(feature = "parquet-baseline")]
pub mod columnar_load;
pub mod concurrent;
pub mod cost_regression;
pub mod cost_report_source;
pub mod distrib_crossover;
pub mod e2e;
pub mod fulltext_sidecar;
pub mod generator;
pub mod get_latency;
#[cfg(feature = "sql-latency")]
pub mod groupby_scaling;
pub mod harness;
pub mod has_word_stage0;
pub mod ingest;
pub mod ingest_query_trial;
pub mod l1_listing_charge;
pub mod logbody;
pub mod logbody_report;
#[cfg(feature = "sql-latency")]
pub mod logs_scan_scaling;
pub mod metrics_correctness;
#[cfg(feature = "flight-lane")]
pub mod metrics_flight_sql;
pub mod metrics_gen;
pub mod metrics_holders;
pub mod metrics_ingest;
pub mod metrics_query;
pub mod metrics_series_classes;
pub mod metrics_stream_sample;
pub mod metrics_workload;
// Compiled in the default test build too, where ravel-server is a
// dev-dependency, so its count test runs without the `saturation` feature.
#[cfg(any(feature = "saturation", test))]
pub mod pending_ack_shed;
pub mod profiling;
pub mod profiling_modules;
pub mod profiling_symtab;
pub mod promql_corpus;
pub mod pushdown_crossover;
pub mod query_latency;
pub mod range_get_probe;
#[cfg(feature = "parquet-baseline")]
pub mod read_accounting;
// Compiled in the default test build too, as `pending_ack_shed` is.
#[cfg(any(feature = "saturation", test))]
pub mod read_permits_trial;
pub mod report;
pub mod report_schema;
pub mod run_census;
pub mod saturation;
#[cfg(any(feature = "saturation", test))]
pub mod saturation_run;
pub mod section_accounting;
pub mod segment_support;
#[cfg(feature = "sql-latency")]
pub mod spans_scan;
#[cfg(feature = "sql-latency")]
pub mod sql_corpus;
#[cfg(feature = "sql-latency")]
pub mod sql_latency;
pub mod store_fault_proxy;
pub mod string_fingerprint;
pub mod string_fingerprint_report;
pub mod structural_fetch;
pub mod t13;
pub mod token_census;
pub mod token_census_tenant;
pub mod value_shapes;
pub mod visibility_check;
#[cfg(feature = "walk-expiry")]
pub mod walk_expiry;
#[cfg(feature = "walk-expiry")]
pub mod walk_probe;
