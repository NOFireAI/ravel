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
    self, CensusParams, Classification, CopyCensus, PhaseCost, ReadCost, Reason, StreamOrder, Tally,
};
use ravel_object_store::ObjectStoreBackend;
use ravel_types::{Signal, TenantId};
use serde_json::{Value, json};

use crate::maintain::SignalArg;
use crate::store::{TaskCallMeter, TaskCalls};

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

    let (store, meter) = TaskCallMeter::wrap(store);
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
        (TaskCalls::FIELD): meter.calls(),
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
    for (task, ops) in report[TaskCalls::FIELD].as_object().into_iter().flatten() {
        let calls: Vec<String> = ops
            .as_object()
            .into_iter()
            .flatten()
            .map(|(op, calls)| format!("{op}={calls}"))
            .collect();
        println!("{}: task={task} {}", TaskCalls::FIELD, calls.join(" "));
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

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use ravel_commit::{keys, record};
    use ravel_logseg::record::stream_attrs_bytes;
    use ravel_logseg::{AttrValue, LogRecord, LogStreamId, ObjectIdentity, RlogConfig, RlogWriter};
    use ravel_maintain::config::{LATE_COMMIT_SETTLE_NS, NS_PER_HOUR};
    use ravel_object_store::PutOptions;
    use ravel_object_store::memory::MemoryStore;
    use ravel_types::TenantHash;
    use ravel_types::logstream::log_stream_id;
    use uuid::Uuid;

    const TENANT: &str = "copy-census-tenant";
    const HOUR: u32 = 490_000;
    const SHARD: u32 = 0;
    const WRITER: &str = "6f1c1f9e-0d2a-4c55-9a43-1b6f2d1e7a10";

    fn tenant_hash() -> TenantHash {
        TenantId::new(TENANT).hash()
    }

    fn plannable_at() -> i64 {
        Bucket::new(tenant_hash(), Signal::Logs, SHARD, HOUR)
            .late_commit_cutoff_ns(&CompactorConfig::default())
            + LATE_COMMIT_SETTLE_NS
    }

    fn stream(n: u32) -> (LogStreamId, Vec<u8>) {
        let res = vec![(
            "service.name".to_string(),
            AttrValue::Str(format!("svc{n}")),
        )];
        (
            log_stream_id(&res, "scope", "1", &[]),
            stream_attrs_bytes(&res, "scope", "1", &[]),
        )
    }

    /// `(stream, ts offset into the hour)` rows as one RLOG object.
    fn rlog(epoch: u64, rows: &[(u32, std::ops::Range<i64>)]) -> Vec<u8> {
        let mut w = RlogWriter::new(
            RlogConfig::default(),
            ObjectIdentity {
                tenant_hash: tenant_hash().0,
                shard: SHARD,
                writer_id: *Uuid::parse_str(WRITER).unwrap().as_bytes(),
                writer_epoch: epoch,
                writer_seq: 1,
            },
        );
        for (s, range) in rows {
            let (stream_id, stream_attrs) = stream(*s);
            for off in range.clone() {
                let ts = i64::from(HOUR) * NS_PER_HOUR + off;
                w.push(LogRecord {
                    stream_id,
                    stream_attrs: stream_attrs.clone(),
                    ts_ns: ts,
                    observed_ts_ns: ts,
                    severity_num: 9,
                    severity_text: "INFO".into(),
                    body: format!("line {off}"),
                    trace_id: None,
                    span_id: None,
                    flags: 0,
                    attrs: vec![],
                })
                .unwrap();
            }
        }
        w.finish().unwrap()
    }

    /// Writes one input, its data object and its on-time commit record, at
    /// `writer_epoch` `epoch`, and returns its data key.
    async fn input(
        store: &MemoryStore,
        epoch: u64,
        rows: &[(u32, std::ops::Range<i64>)],
    ) -> String {
        let data = rlog(epoch, rows);
        let rec = record::build(record::NewCommitRecord {
            tenant_hash: tenant_hash(),
            signal: Signal::Logs,
            shard: SHARD,
            writer_id: Uuid::parse_str(WRITER).unwrap(),
            writer_epoch: epoch,
            writer_seq: 1,
            object_size: data.len() as u64,
            content_hash: [epoch as u8; 32],
            sample_count: rows.iter().map(|(_, r)| r.clone().count() as u64).sum(),
            series_count: rows.len() as u64,
            min_event_ts_ns: 0,
            max_event_ts_ns: 0,
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
            segment_format_version: 1,
            created_unix_ns: i64::from(HOUR) * NS_PER_HOUR + 1,
            ingest_hour_bucket: HOUR,
        })
        .unwrap();
        let data_key = keys::reconstruct_data_key(&rec).unwrap();
        store.set_clock_ms(u64::from(HOUR) * 3_600_000 + 1_000);
        store
            .put(&data_key, Bytes::from(data), PutOptions::default())
            .await
            .unwrap();
        store
            .put(
                &keys::commit_key_for_record(&rec).unwrap(),
                record::encode(&rec),
                PutOptions::default(),
            )
            .await
            .unwrap();
        data_key
    }

    /// Canonical order reads epoch 9 before epoch 10; the data keys sort the
    /// other way, since the epoch is not zero-padded. In canonical order all
    /// 100 of epoch 10's stream-0 rows fall below epoch 9's stream-0 maximum
    /// and stream 1 is in order; in key order stream 0 is in order and 50 of
    /// stream 1's rows are not.
    async fn fixture() -> Arc<MemoryStore> {
        let store = MemoryStore::new();
        let nine = input(&store, 9, &[(0, 500..600), (1, 0..50)]).await;
        let ten = input(&store, 10, &[(0, 0..100), (1, 50..80)]).await;
        assert!(
            ten < nine,
            "fixture premise: key order differs from canonical"
        );
        Arc::new(store)
    }

    fn options(now_ns: i64) -> CopyCensusOptions {
        CopyCensusOptions {
            tenant: TENANT.to_string(),
            signal: SignalArg::Logs,
            shard: SHARD,
            hour: HOUR,
            min_block_rows: 1,
            what_if: true,
            now_ns,
        }
    }

    fn refusal(err: &anyhow::Error) -> CopyCensusRefusal {
        err.downcast_ref::<CopyCensusRefusal>()
            .cloned()
            .unwrap_or_else(|| panic!("not a refusal: {err:#}"))
    }

    #[tokio::test]
    async fn refuses_an_unsealed_hour() {
        let store = fixture().await;
        let err = copy_census(store, &options(plannable_at() - 1))
            .await
            .unwrap_err();
        assert!(
            matches!(
                refusal(&err),
                CopyCensusRefusal::NotSealed { shard: SHARD, hour: HOUR, now_ns, .. }
                    if now_ns == plannable_at() - 1
            ),
            "{err:#}"
        );
    }

    #[tokio::test]
    async fn refuses_an_hour_with_a_compaction_record() {
        let store = fixture().await;
        let key = keys::compaction_record_key(
            &tenant_hash(),
            Signal::Logs,
            SHARD,
            HOUR,
            "00112233aabbccdd",
        )
        .unwrap();
        store
            .put(&key, Bytes::from_static(b"x"), PutOptions::default())
            .await
            .unwrap();
        let err = copy_census(store, &options(plannable_at()))
            .await
            .unwrap_err();
        assert_eq!(
            refusal(&err),
            CopyCensusRefusal::AlreadyCompacted {
                shard: SHARD,
                hour: HOUR,
                count: 1,
                first: key,
            }
        );
    }

    #[tokio::test]
    async fn refuses_a_signal_other_than_logs() {
        let store = fixture().await;
        let mut opts = options(plannable_at());
        opts.signal = SignalArg::Metrics;
        let err = copy_census(store, &opts).await.unwrap_err();
        assert_eq!(refusal(&err), CopyCensusRefusal::NotLogs("metrics"));
    }

    #[tokio::test]
    async fn reports_stream_order_in_canonical_order() {
        let store = fixture().await;
        let report = copy_census(store, &options(plannable_at())).await.unwrap();
        assert_eq!(
            report["stream_order"],
            json!({
                "rows": 280,
                "out_of_order_rows": 100,
                "out_of_order_row_share": 100.0 / 280.0,
                "streams": 2,
                "streams_out_of_order": 1,
                "max_stream_out_of_order_rows": 100,
                "max_displacement_inputs": 1,
                "footer_out_of_order_inputs": [1],
            })
        );
        assert_eq!(report["inputs"], 2);
        assert_eq!(report["copy_census"]["classified_rows"], 280);
        assert_eq!(report["what_if"]["chunk_windows"][0]["total_rows"], 280);
        let r = &report["requests"];
        assert_eq!(r["list"]["requests"], 1);
        assert_eq!(r["record_read"]["requests"], 2);
        assert_eq!(r["census_catalog"]["requests"], 2);
        // One block per input, and the inputs' key ranges meet: exact mode
        // reads the ts and stream_ref pages of both blocks.
        assert_eq!(r["census_exact"]["requests"], 4);
        assert_eq!(r["census_what_if"]["requests"], 2);
        assert_eq!(
            r["census_what_if"]["bytes"],
            report["copy_census"]["blocks_section_bytes"]
        );
        print_report(&report, true).unwrap();
    }

    #[tokio::test]
    async fn without_what_if_stream_order_is_null() {
        let store = fixture().await;
        let mut opts = options(plannable_at());
        opts.what_if = false;
        let report = copy_census(store, &opts).await.unwrap();
        assert!(report["stream_order"].is_null());
        assert!(report["what_if"].is_null());
        assert_eq!(report["requests"]["census_what_if"]["requests"], 0);
        assert_eq!(report["copy_census"]["classified_rows"], 280);
    }
}
