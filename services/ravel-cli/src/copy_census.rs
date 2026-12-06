//! `maintain copy-census`: the RLOG copy census
//! ([`ravel_maintain::rlog_copy_census`]) over one sealed, not yet compacted
//! logs bucket in the selected store. Read-only: it issues LIST and GET
//! requests and nothing else.
//!
//! The bucket's inputs are the ones a compactor would plan from: the listed
//! commit records less the late ones (ADR-4561), loaded and put in canonical
//! order, `(writer_id, writer_epoch, writer_seq)`, by
//! [`ravel_maintain::read::load_inputs_with_ledger`], each mapped to its data
//! object key. The census reads the data objects in that order.

use std::sync::Arc;

use anyhow::{Context, anyhow};
use ravel_maintain::Bucket;
use ravel_maintain::config::CompactorConfig;
use ravel_maintain::read::{list_bucket_with_ledger, load_inputs_with_ledger};
use ravel_maintain::request_ledger::{PhaseRequests, RequestLedger, RequestPhase};
use ravel_maintain::rlog_copy_census::{
    self, CensusParams, Classification, CopyCensus, PhaseCost, ReadCost, Reason, StreamOrder,
    Tally,
};
use ravel_object_store::ObjectStoreBackend;
use ravel_types::{Signal, TenantId};
use serde_json::{Value, json};

use crate::maintain::SignalArg;

/// Commit-record GETs kept in flight at once.
const RECORD_READ_CONCURRENCY: usize = 32;

/// One `maintain copy-census` invocation.
#[derive(Debug, Clone)]
pub struct CopyCensusOptions {
    pub tenant: String,
    pub signal: SignalArg,
    pub shard: u32,
    pub hour: u32,
    pub min_block_rows: u32,
    pub what_if: bool,
    pub now_ns: i64,
}

/// Why the command refused a bucket before running the census.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CopyCensusRefusal {
    #[error("copy census reads RLOG buckets only; signal {0} has none")]
    NotLogs(&'static str),
    #[error(
        "shard {shard} hour {hour} is not sealed: a compactor may plan it from {plannable_at_ns} ns, \
         now is {now_ns} ns by this clock{store_clock}"
    )]
    NotSealed {
        shard: u32,
        hour: u32,
        plannable_at_ns: i64,
        now_ns: i64,
        /// Set when the store's own clock is the one not yet past it.
        store_clock: String,
    },
    #[error(
        "shard {shard} hour {hour} already has {count} compaction record(s), first {first}; \
         its inputs are no longer what a compactor would merge"
    )]
    AlreadyCompacted {
        shard: u32,
        hour: u32,
        count: usize,
        first: String,
    },
    #[error("shard {shard} hour {hour} carries a retention tombstone")]
    Tombstoned { shard: u32, hour: u32 },
    #[error("shard {shard} hour {hour} carries an erasure rewrite record")]
    RewritePresent { shard: u32, hour: u32 },
    #[error("shard {shard} hour {hour} has no on-time commit record")]
    NoInputs { shard: u32, hour: u32 },
}

fn signal_name(signal: Signal) -> &'static str {
    match signal {
        Signal::Metrics => "metrics",
        Signal::Logs => "logs",
        Signal::Spans => "spans",
        Signal::Profiles => "profiles",
        Signal::Alerts => "alerts",
        Signal::Audit => "audit",
    }
}

/// Run the census over the bucket `opts` names and return the report.
/// A refusal is a [`CopyCensusRefusal`] inside the error.
pub async fn copy_census(
    store: Arc<dyn ObjectStoreBackend>,
    opts: &CopyCensusOptions,
) -> anyhow::Result<Value> {
    let signal = opts.signal.to_signal();
    if signal != Signal::Logs {
        return Err(CopyCensusRefusal::NotLogs(signal_name(signal)).into());
    }
    let (shard, hour) = (opts.shard, opts.hour);
    let tenant_hash = TenantId::new(&opts.tenant).hash();
    let bucket = Bucket::new(tenant_hash, signal, shard, hour);
    let config = CompactorConfig::default();
    let cutoff_ns = bucket.late_commit_cutoff_ns(&config);
    let plannable_at_ns = cutoff_ns.saturating_add(ravel_maintain::config::LATE_COMMIT_SETTLE_NS);
    if !bucket.is_plannable(opts.now_ns, None, &config) {
        return Err(CopyCensusRefusal::NotSealed {
            shard,
            hour,
            plannable_at_ns,
            now_ns: opts.now_ns,
            store_clock: String::new(),
        }
        .into());
    }

    let ledger = RequestLedger::new();
    let mut listing = list_bucket_with_ledger(store.as_ref(), &bucket, Some(&ledger))
        .await
        .with_context(|| format!("listing shard {shard} hour {hour}"))?;
    let observed = store.observed_store_time_ns();
    if !bucket.is_plannable(opts.now_ns, observed, &config) {
        return Err(CopyCensusRefusal::NotSealed {
            shard,
            hour,
            plannable_at_ns,
            now_ns: opts.now_ns,
            store_clock: observed
                .map(|ns| format!(", the store's {ns} ns"))
                .unwrap_or_default(),
        }
        .into());
    }
    if listing.tombstone_key.is_some() {
        return Err(CopyCensusRefusal::Tombstoned { shard, hour }.into());
    }
    if let Some(first) = listing.compaction_record_keys.first() {
        return Err(CopyCensusRefusal::AlreadyCompacted {
            shard,
            hour,
            count: listing.compaction_record_keys.len(),
            first: first.clone(),
        }
        .into());
    }
    if !listing.rewrite_record_keys.is_empty() {
        return Err(CopyCensusRefusal::RewritePresent { shard, hour }.into());
    }
    listing.classify_late(cutoff_ns);
    let planning_keys = listing.planning_commit_keys();
    if planning_keys.is_empty() {
        return Err(CopyCensusRefusal::NoInputs { shard, hour }.into());
    }
    let records = load_inputs_with_ledger(
        store.as_ref(),
        &bucket,
        &planning_keys,
        RECORD_READ_CONCURRENCY,
        Some(&ledger),
    )
    .await
    .with_context(|| format!("reading the commit records of shard {shard} hour {hour}"))?;
    let data_keys = records
        .iter()
        .map(|input| {
            ravel_commit::keys::reconstruct_data_key(&input.record)
                .map_err(|err| anyhow!("commit record {}: {err}", input.commit_key))
        })
        .collect::<anyhow::Result<Vec<String>>>()?;

    let params = CensusParams {
        min_block_rows: opts.min_block_rows,
        what_if: opts.what_if,
        ..CensusParams::default()
    };
    let census = rlog_copy_census::census(store.as_ref(), &data_keys, &params)
        .await
        .with_context(|| format!("copy census of shard {shard} hour {hour}"))?;

    let report = ledger.report();
    Ok(json!({
        "tenant": opts.tenant,
        "signal": signal_name(signal),
        "shard": shard,
        "hour": hour,
        "now_ns": opts.now_ns,
        "commit_records": listing.commit_keys.len(),
        "late_commit_records_excluded": listing.late_commit_keys.len(),
        "inputs": data_keys.len(),
        "copy_census": census_json(&census, &params),
        "what_if": census.what_if.as_ref().map(what_if_json),
        "stream_order": census.what_if.as_ref().map(|w| stream_order_json(&w.stream_order)),
        "requests": {
            "list": ledger_json(report.phase(RequestPhase::List)),
            "record_read": ledger_json(report.phase(RequestPhase::RecordRead)),
            "census_catalog": cost_json(&census.catalog_cost),
            "census_exact": cost_json(&census.exact_cost),
            "census_what_if": cost_json(&census.what_if_cost),
            "bytes_basis": "response body bytes as returned to this command; LIST pages carry 0; retries inside the store client are not counted",
        },
    }))
}

fn ledger_json(p: PhaseRequests) -> Value {
    json!({"requests": p.requests, "bytes": p.wire_bytes_received})
}

fn cost_json(c: &PhaseCost) -> Value {
    json!({"requests": c.requests, "bytes": c.bytes})
}

fn tally_json(t: &Tally) -> Value {
    json!({"blocks": t.blocks, "rows": t.rows, "bytes": t.bytes})
}

fn reasons_json(c: &Classification) -> Value {
    Value::Object(
        Reason::ALL
            .iter()
            .map(|r| (r.label().to_string(), tally_json(&c.reason(*r))))
            .collect(),
    )
}

fn read_cost_json(r: &ReadCost) -> Value {
    json!({
        "blocks_median": r.blocks_median,
        "blocks_p99": r.blocks_p99,
        "bytes_median": r.bytes_median,
        "bytes_p99": r.bytes_p99,
    })
}

fn window_label(w: Option<i64>) -> String {
    match w {
        None => "as_written".to_string(),
        Some(ns) => format!("{}s", ns / 1_000_000_000),
    }
}

fn census_json(c: &CopyCensus, params: &CensusParams) -> Value {
    let cl = &c.classification;
    json!({
        "min_block_rows": params.min_block_rows,
        "output_block_records": params.output_block_records,
        "classified_blocks": cl.total.blocks,
        "classified_rows": cl.total.rows,
        "classified_bytes": cl.total.bytes,
        "footer_records": c.footer_records,
        "blocks_section_bytes": c.blocks_section_bytes,
        "copyable": tally_json(&cl.copyable),
        "copyable_row_share": cl.copyable_row_share(),
        "copyable_byte_share": cl.copyable_byte_share(),
        "reasons": reasons_json(cl),
        "metadata_decided_blocks": c.metadata_decided_blocks,
        "exact_blocks": c.exact_blocks,
        "exact_decoded_blocks": c.exact_decoded_blocks,
        "output_dynamic_columns": c.output_dynamic_columns,
        "output_overflow_columns": c.output_overflow_columns,
        "inputs_at_column_cap": c.inputs_at_column_cap,
        "overlap_cross_check_mismatches": c.overlap_cross_check_mismatches,
    })
}

fn what_if_json(w: &rlog_copy_census::WhatIf) -> Value {
    json!({
        "chunk_windows": w.chunk_windows.iter().map(|cw| json!({
            "window": window_label(cw.window_ns),
            "chunks": cw.chunks,
            "total_rows": cw.total_rows,
            "copyable_rows_by_min_rows": Value::Object(
                cw.copyable_rows
                    .iter()
                    .map(|(m, rows)| (m.to_string(), json!(rows)))
                    .collect(),
            ),
        })).collect::<Vec<_>>(),
        "relaxed_order": {
            "slices": w.relaxed.slices,
            "copyable_row_share": w.relaxed.classification.copyable_row_share(),
            "copyable_byte_share": w.relaxed.classification.copyable_byte_share(),
            "reasons": reasons_json(&w.relaxed.classification),
            "streams": w.relaxed.streams,
            "one_stream_read_today": read_cost_json(&w.relaxed.today),
            "one_stream_read_relaxed": read_cost_json(&w.relaxed.relaxed),
        },
    })
}

fn stream_order_json(o: &StreamOrder) -> Value {
    json!({
        "rows": o.rows,
        "out_of_order_rows": o.out_of_order_rows,
        "out_of_order_row_share": o.out_of_order_row_share(),
        "streams": o.streams,
        "streams_out_of_order": o.streams_out_of_order,
        "max_stream_out_of_order_rows": o.max_stream_out_of_order_rows,
        "max_displacement_inputs": o.max_displacement_inputs,
        "footer_out_of_order_inputs": o.footer_out_of_order_inputs,
    })
}

/// Print `report` as one JSON object, or as text lines.
pub fn print_report(report: &Value, json: bool) -> anyhow::Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(report)?);
        return Ok(());
    }
    let cc = &report["copy_census"];
    println!(
        "shard={} hour={} inputs={} late_commit_records_excluded={}",
        report["shard"], report["hour"], report["inputs"], report["late_commit_records_excluded"]
    );
    println!(
        "copy_census min_block_rows={} classified_blocks={} classified_rows={} classified_bytes={} \
         copyable_rows={} copyable_bytes={} exact_blocks={}",
        cc["min_block_rows"],
        cc["classified_blocks"],
        cc["classified_rows"],
        cc["classified_bytes"],
        cc["copyable"]["rows"],
        cc["copyable"]["bytes"],
        cc["exact_blocks"],
    );
    for (reason, t) in cc["reasons"].as_object().into_iter().flatten() {
        println!(
            "reason {reason} blocks={} rows={} bytes={}",
            t["blocks"], t["rows"], t["bytes"]
        );
    }
    let so = &report["stream_order"];
    if !so.is_null() {
        println!(
            "stream_order rows={} out_of_order_rows={} streams={} streams_out_of_order={} \
             max_stream_out_of_order_rows={} max_displacement_inputs={} footer_out_of_order_inputs={}",
            so["rows"],
            so["out_of_order_rows"],
            so["streams"],
            so["streams_out_of_order"],
            so["max_stream_out_of_order_rows"],
            so["max_displacement_inputs"],
            so["footer_out_of_order_inputs"],
        );
    }
    for (phase, c) in report["requests"].as_object().into_iter().flatten() {
        if c.is_object() {
            println!(
                "requests {phase} requests={} bytes={}",
                c["requests"], c["bytes"]
            );
        }
    }
    Ok(())
}
