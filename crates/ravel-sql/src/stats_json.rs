//! JSON rendering of a query's per-phase accounting and I/O shape (issue
//! #1367), for the `/api/v1/sql` response's `stats` object.
//!
//! Field names and phase ordering match `ravel_query::http::json`'s PromQL
//! `stats.phases`/`stats.io` rendering exactly, so a client reading both
//! surfaces sees one convention. That module's own phase-cost builder is
//! private to it, so the shape is rebuilt here from the same public
//! `QueryPhase`/`PhaseAccountingSnapshot`/`QueryIoShape` types rather than
//! reused; see this crate's `Refs: #1367` commit for that trade-off.
//!
//! # Which bytes each byte figure counts
//!
//! Every byte field is a WIRE byte figure -- the byte length of each
//! successful GET response body, retries excluded (a retried GET's failed
//! attempts never reach this counter; `object_store` retries beneath
//! `InstrumentedStore`, so a GET that retried counts once here) and range
//! reads included (a range GET's counter is the bytes the range itself
//! returned) -- with three named exceptions: `cacheServedBytes` never crossed
//! the wire (served from the in-process cache), `lateServedBytes` were handed
//! over from another caller's in-flight read of the same key (no GET of this
//! query's own moved them), and `decompressedOutputBytes` is a decode-time
//! output size no request paid for. None of them is comparable or summable
//! with the wire figures.

use std::time::Duration;

use ravel_query::io_shape::{IoShapeReport, PhaseIoFigures, QueryIoShape};
use ravel_query::{PhaseAccountingSnapshot, QueryPhase, RefetchCause};
use ravel_types::accounting::{AccessIntent, AccountedOp};
use serde_json::{Value as Json, json};

use crate::{
    DecodedCacheStats, IntentCacheCounts, KeyIndexStats, PhaseCosts, SignalStats, SqlStats,
    StatementCacheStats,
};

/// One entry per [`QueryPhase`], in [`QueryPhase::ALL`] order, each phase
/// exactly once: a phase added to the enum cannot be silently dropped from
/// this response.
///
/// The `plan` entry also carries the plan's RLOG wire bytes split by what
/// they read (issue #5064, [`ravel_query::PlanWireSplit`]):
/// `tailSectionWireBytes`/`tailSectionGetRequests`,
/// `wholeObjectWireBytes`/`wholeObjectGetRequests`, and `bridgedWireBytes`
/// with `bridgedGetRequests`, the GETs among the others that bridged a gap.
/// The three byte figures sum to the plan's RLOG plan-read bytes, which are
/// its `s3GetWireBytes` unless the statement also loaded a logs `.cstat`.
///
/// The `probe` entry carries the probe-labelled RLOG GETs split the same way
/// (issue #5121, [`ravel_query::ProbeWireSplit`]), under the same
/// `tailSectionWireBytes`/`tailSectionGetRequests` and
/// `wholeObjectWireBytes`/`wholeObjectGetRequests` names, with
/// `otherWireBytes`/`otherGetRequests` for every other read: a BLOCKS-reaching
/// range, and a suffix probe or footer chase shorter than the object, charged
/// before its footer was parsed. Each GET is in exactly one of the three. On the SQL logs scan
/// these GETs are counted in the `scan` entry's `s3GetWireBytes`, the entry
/// whose handle the partition's reads are called with, so the probe split is
/// not a part of the probe entry's own `s3GetWireBytes`.
///
/// Every entry carries `refetchWireBytes` and `refetchGetRequests` (issue
/// #5093, [`ravel_query::RefetchCounts`]): the RLOG bytes this entry's GETs
/// fetched that the statement had already fetched for the same object, and
/// the GETs that fetched any. A re-fetch is charged to the entry whose handle
/// counted the GET ([`ravel_query::RefetchScope::entry`]), so both are inside
/// the same entry's `s3GetWireBytes` and `s3GetRequests`, not added to them.
///
/// Every entry carries `s3GetHttpRequests` beside `s3GetRequests` (ADR-5171
/// decision 4): `s3GetRequests` counts the entry's store GET calls, and
/// `s3GetHttpRequests` is that count plus the HTTP requests the entry's
/// charge sites counted beyond one per call
/// ([`ravel_types::accounting::QueryAccountingSnapshot::s3_get_extra_requests`]).
///
/// The `scan` entry carries the logs scans' GETs split by the kind of open
/// that issued them (ADR-5173 decision 6, [`crate::ScanWireSplit`]):
/// `thresholdUnitWireBytes` with `thresholdUnitGetRequests` for the opens of
/// planned units under a confirmed TopK, and `unplannedWireBytes` with
/// `unplannedGetRequests` for the opens of unplanned units. Each byte figure
/// is wire bytes as those GETs transferred them, the bytes a coalesced range
/// bridged included and cache-served bytes excluded; each GET figure counts
/// store GET calls. Both pairs are inside the entry's `s3GetWireBytes` and
/// `s3GetRequests` and count a GET, a retried one included, as those two
/// count it. The entry's bytes in neither pair are those of its other reads,
/// among them the opens of a whole-segment fast-path scan and of planned
/// units in a scan with no confirmed TopK.
///
/// The `wanted*` fields are the share of the unplanned pair that the
/// wanted-bytes rule's ranged opens read ([`ravel_query::WantedReads`]):
/// suffix probe and section GETs, then chunk range GETs.
/// `wantedBridgedWireBytes` is the part of `wantedRangeWireBytes` no
/// projected chunk asked for.
pub fn phase_costs_json(costs: &PhaseCosts) -> Vec<Json> {
    let snapshot = &costs.phases;
    QueryPhase::ALL
        .iter()
        .map(|phase| {
            let s = snapshot.phase(*phase);
            let mut entry = json!({
                "phase": phase.name(),
                "s3GetRequests": s.s3_requests(AccountedOp::Get),
                "s3GetHttpRequests": s
                    .s3_requests(AccountedOp::Get)
                    .saturating_add(s.s3_get_extra_requests()),
                "s3GetWireBytes": s.s3_bytes(AccountedOp::Get),
                "s3ListRequests": s.s3_requests(AccountedOp::List),
                "s3HeadRequests": s.s3_requests(AccountedOp::Head),
                "cacheHits": s.cache_hits,
                "cacheMisses": s.cache_misses,
                "cacheServedBytes": s.cache_bytes,
                "lateServedBytes": s.late_served_bytes,
                "decompressedOutputBytes": s.decompressed_bytes,
                "reusedRegionBytes": s.bytes_reused,
                "segmentsOpened": s.segments_opened,
                "seriesMatched": s.series_matched,
                "refetchWireBytes": snapshot.refetch.phase_bytes(*phase),
                "refetchGetRequests": snapshot.refetch.phase_gets(*phase),
            });
            if *phase == QueryPhase::Plan
                && let Some(fields) = entry.as_object_mut()
            {
                let split = &snapshot.plan_wire;
                for (key, value) in [
                    ("tailSectionWireBytes", split.tail_section_bytes),
                    ("tailSectionGetRequests", split.tail_section_gets),
                    ("wholeObjectWireBytes", split.whole_object_bytes),
                    ("wholeObjectGetRequests", split.whole_object_gets),
                    ("bridgedWireBytes", split.bridged_bytes),
                    ("bridgedGetRequests", split.bridged_gets),
                ] {
                    fields.insert(key.into(), value.into());
                }
            }
            if *phase == QueryPhase::Probe
                && let Some(fields) = entry.as_object_mut()
            {
                let split = &snapshot.probe_wire;
                for (key, value) in [
                    ("tailSectionWireBytes", split.tail_section_bytes),
                    ("tailSectionGetRequests", split.tail_section_gets),
                    ("wholeObjectWireBytes", split.whole_object_bytes),
                    ("wholeObjectGetRequests", split.whole_object_gets),
                    ("otherWireBytes", split.other_bytes),
                    ("otherGetRequests", split.other_gets),
                ] {
                    fields.insert(key.into(), value.into());
                }
            }
            if *phase == QueryPhase::Scan
                && let Some(fields) = entry.as_object_mut()
            {
                let split = &costs.scan_wire;
                for (key, value) in [
                    ("thresholdUnitWireBytes", split.threshold_unit_bytes),
                    ("thresholdUnitGetRequests", split.threshold_unit_gets),
                    ("unplannedWireBytes", split.unplanned_bytes),
                    ("unplannedGetRequests", split.unplanned_gets),
                    ("wantedProbeWireBytes", split.wanted.probe_bytes),
                    ("wantedProbeGetRequests", split.wanted.probe_gets),
                    ("wantedRangeWireBytes", split.wanted.range_bytes),
                    ("wantedRangeGetRequests", split.wanted.range_gets),
                    ("wantedBridgedWireBytes", split.wanted.bridged_bytes),
                ] {
                    fields.insert(key.into(), value.into());
                }
            }
            entry
        })
        .collect()
}

/// The statement's re-fetched RLOG bytes split by cause (issue #5093),
/// rendered under `stats.refetch`: one wire-byte figure per
/// [`RefetchCause`], which sum to the phases' `refetchWireBytes`, and the
/// GETs (with their wire bytes) the tracker's bound kept it from comparing.
/// A nonzero `unattributedGetRequests` makes every re-fetch figure a lower
/// bound.
pub fn refetch_json(snapshot: &PhaseAccountingSnapshot) -> Json {
    let counts = &snapshot.refetch;
    let mut out = serde_json::Map::new();
    for cause in RefetchCause::ALL {
        out.insert(cause.json_key().into(), counts.cause_bytes(cause).into());
    }
    out.insert(
        "unattributedGetRequests".into(),
        counts.unattributed_gets.into(),
    );
    out.insert(
        "unattributedWireBytes".into(),
        counts.unattributed_bytes.into(),
    );
    Json::Object(out)
}

/// This query's I/O dependency shape, rendered under `stats.io`. See
/// `ravel_query::io_shape`'s module docs for what each figure means.
pub fn io_shape_json(shape: &QueryIoShape) -> Json {
    json!({
        "dependencyDepth": shape.dependency_depth,
        "listPageDepth": shape.list_page_depth,
        "serviceBatches": shape.service_batches,
        "unfoldedSegmentsResolved": shape.unfolded_segments_resolved,
        "unfoldedRecordsServedFromCache": shape.unfolded_records_served_from_cache,
        "planClass": shape.plan_class.name(),
    })
}

/// One [`PhaseIoFigures`] as the JSON object `stats.ioShape` renders for a
/// phase entry and for its totals.
fn io_figures_json(figures: &PhaseIoFigures) -> serde_json::Map<String, Json> {
    let mut out = serde_json::Map::new();
    for (key, value) in [
        ("getRequests", figures.get_requests),
        ("listRequests", figures.list_requests),
        ("headRequests", figures.head_requests),
        ("requests", figures.requests()),
        ("wireBytes", figures.wire_bytes),
        ("retriedRequests", figures.retried_requests),
        ("retriedWireBytes", figures.retried_wire_bytes),
        ("fallbackRequests", figures.fallback_requests),
        ("fallbackWireBytes", figures.fallback_wire_bytes),
        ("dependencyDepth", figures.dependency_depth),
        ("serialListPages", figures.serial_list_pages),
        ("serviceBatches", figures.service_batches),
    ] {
        out.insert(key.into(), value.into());
    }
    out
}

/// The statement's measured I/O and its report-only budgets (ADR-5060
/// decision 7), rendered under `stats.ioShape`: one `phases` entry per
/// [`QueryPhase`] in [`QueryPhase::ALL`] order, the statement `totals`, the
/// `budgets` (a budget no ADR gives a value for is `null`), and `wouldExceed`,
/// one entry per budget the totals went past. Nothing refuses or truncates a
/// statement on these figures. docs/query-engine.md names what each counts.
pub fn io_report_json(report: &IoShapeReport) -> Json {
    let phases: Vec<Json> = QueryPhase::ALL
        .iter()
        .zip(&report.shape.phases)
        .map(|(phase, figures)| {
            let mut entry = serde_json::Map::new();
            entry.insert("phase".into(), phase.name().into());
            entry.extend(io_figures_json(figures));
            Json::Object(entry)
        })
        .collect();
    let requests = &report.budgets.requests;
    let would_exceed: Vec<Json> = report
        .would_exceed
        .iter()
        .map(|excess| {
            json!({
                "budget": excess.budget.name(),
                "figure": excess.figure,
                "limit": excess.limit,
                "excess": excess.excess,
            })
        })
        .collect();
    json!({
        "phases": phases,
        "totals": Json::Object(io_figures_json(&report.shape.totals)),
        "budgets": {
            "requests": {
                "cadence": requests.cadence,
                "commitRate": requests.commit_rate,
                "unfoldedSegments": requests.unfolded_segments,
                "requestsPerCommit": requests.requests_per_commit,
                "tighter": requests.tighter().name(),
            },
            "dependencyDepth": report.budgets.dependency_depth,
            "serialListPages": report.budgets.serial_list_pages,
            "serviceBatches": report.budgets.service_batches,
            "wireBytes": report.budgets.wire_bytes,
        },
        "wouldExceed": would_exceed,
    })
}

/// Nanoseconds as fractional milliseconds.
fn ms(ns: u64) -> f64 {
    ns as f64 / 1_000_000.0
}

/// The statement's wall time per stage, rendered under `stats.timings`
/// (ADR-2677 decision 4). These are wall-clock stages, not the request
/// accounting buckets `stats.phases` names. The five executor stages run one
/// after another; `resolveGenerationsMs`, `resolveListWaveMs`,
/// `resolveRecordsMs` and `resolveOtherMs` split `resolveMs` and sum to it
/// ([`crate::PhaseWallTiming`]). The scan figures overlap them, measured inside a scan
/// created during `startMs` and drained during `drainMs`. `audit` is the caller's wait on its audit submission,
/// which runs outside the executor.
///
/// Only the scan figures that hold across partitions are rendered: the
/// per-partition extremes and the barrier cost, never a sum over partitions
/// (their intervals overlap) and never the per-segment rows. `scans` is the
/// number of logs scans in the plan. `planInitMs`, `firstBatchMinMs` and
/// `streamMaxMs` are rendered only when it is 1: each scan times from its own
/// creation and pays its own barrier, so with two scans the offsets mix
/// origins and the barrier is a sum, and with none there is nothing to time.
pub fn timings_json(stats: &SqlStats, audit: Duration) -> Json {
    let wall = &stats.wall;
    let scan = &stats.scan_timing;
    let mut rendered = json!({
        "attempts": stats.attempts,
        "resolveMs": ms(wall.resolve_ns),
        "resolveGenerationsMs": ms(wall.resolve_generations_ns),
        "resolveListWaveMs": ms(wall.resolve_list_wave_ns),
        "resolveRecordsMs": ms(wall.resolve_records_ns),
        "resolveOtherMs": ms(wall.resolve_other_ns),
        "planMs": ms(wall.plan_ns),
        "startMs": ms(wall.start_ns),
        "firstBatchMs": ms(wall.first_batch_ns),
        "drainMs": ms(wall.drain_ns),
        "auditMs": audit.as_secs_f64() * 1_000.0,
        "scans": scan.scans,
        "planningWaitMaxMs": ms(scan.planning_wait_elapsed_max_ns),
        "openMaxMs": ms(scan.open_elapsed_max_ns),
        "decodeBuildMaxMs": ms(scan.decode_build_elapsed_max_ns),
    });
    if scan.scans == 1
        && let Some(fields) = rendered.as_object_mut()
    {
        fields.insert("planInitMs".into(), ms(scan.plan_init_elapsed_ns).into());
        fields.insert(
            "firstBatchMinMs".into(),
            ms(scan.first_batch_elapsed_min_ns).into(),
        );
        fields.insert("streamMaxMs".into(), ms(scan.stream_elapsed_max_ns).into());
    }
    rendered
}

/// The partition count the statement planned at and the aggregate partition
/// rule's outcome for it (ADR-1195, issue #5398), rendered under
/// `stats.partitions`.
pub fn partitions_json(stats: &SqlStats) -> Json {
    json!({
        "planned": stats.partitions.planned,
        "outcome": stats.partitions.outcome.as_str(),
    })
}

/// The successful attempt's object- and block-level pruning counts, rendered
/// under `stats.pruning`. See [`SqlStats`] for what each counter means.
/// `wantedFraction`, `measuredFirstByteMicros` and
/// `measuredThroughputBytesPerSecond` are null when the wanted-bytes rule
/// measured nothing.
pub fn pruning_json(stats: &SqlStats) -> Json {
    let wanted = &stats.wanted_bytes;
    json!({
        "segments": stats.segments,
        "segmentsPrunedByStats": stats.segments_pruned_by_stats,
        "segmentsAnsweredFromStamp": stats.segments_answered_from_stamp,
        "segmentsAnsweredFromCstat": stats.segments_answered_from_cstat,
        "segmentsPrunedByKeyIndex": stats.segments_pruned_by_key_index,
        "blocksPrunedByKeyIndex": stats.blocks_pruned_by_key_index,
        "blocksTotal": stats.blocks_total,
        "blocksScanned": stats.blocks_scanned,
        "blocksPrunedByPostings": stats.blocks_pruned_by_postings,
        "blocksSkippedByThreshold": stats.blocks_skipped_by_threshold,
        "segmentsSkippedByThreshold": stats.segments_skipped_by_threshold,
        "blocksSkippedBeforeFetch": stats.blocks_skipped_before_fetch,
        "thresholdUnitsFetched": stats.threshold_units_fetched,
        "thresholdUnitsDecoded": stats.threshold_units_decoded,
        "unplannedSegmentsOpened": stats.unplanned_segments_opened,
        "firstWaveSegments": stats.first_wave_segments,
        "wantedBytesSegments": {
            "ranged": wanted.segments_ranged,
            "whole": wanted.segments_whole,
        },
        "probesDeclined": wanted.probes_declined,
        "wantedFraction": wanted.wanted_fraction(),
        "measuredFirstByteMicros": wanted.measured.first_byte_micros(),
        "measuredThroughputBytesPerSecond": wanted.measured.bytes_per_second(),
        "subBoundSegments": stats.plan_route.sub_bound_segments,
        "subBoundNeeded": stats.plan_route.sub_bound_needed,
        "subBoundPlansSkipped": stats.plan_route.sub_bound_plans_skipped,
        "subBoundPlansKept": stats.plan_route.sub_bound_plans_kept,
        "scansWithFetch": stats.plan_route.scans_with_fetch,
        "scansWithLimitHint": stats.plan_route.scans_with_limit_hint,
        "thresholdRouteScans": stats.plan_route.threshold_route_scans,
        "fastPathScans": stats.plan_route.fast_path_scans,
        "speculativeOpens": stats.plan_route.speculative_opens,
        "speculativeOpenBytes": stats.plan_route.speculative_open_bytes,
        "speculativeWaits": stats.plan_route.speculative_waits,
        "speculativeBudgetLifted": stats.plan_route.speculative_budget_lifted,
        "blocksPredicateDropped": stats.blocks_predicate_dropped,
        "rowsPredicateEvaluated": stats.rows_predicate_evaluated,
        "containsCellsTested": stats.contains_cells_tested,
        "strCellsValidated": stats.str_cells_validated,
        "rowpathBatches": stats.rowpath_batches,
        "columnarBatches": stats.columnar_batches,
    })
}

/// One entry per signal table the statement read, in the order given
/// (ADR-2904 decision 7), rendered under `stats.signals`. Each entry's
/// `phases` has the shape of `stats.phases`, so for every phase and field the
/// entries plus the Parquet tables' share sum to `stats.phases`.
pub fn signals_json(signals: &[SignalStats]) -> Vec<Json> {
    signals
        .iter()
        .map(|signal| {
            let mut entry = json!({
                "table": signal.table,
                "segments": signal.segments,
                "segmentsPruned": signal.segments_pruned,
                "phases": phase_costs_json(&signal.phases),
            });
            if let (Some(figures), Some(object)) = (&signal.key_index, entry.as_object_mut()) {
                object.insert("keyIndex".to_owned(), key_index_json(figures));
            }
            entry
        })
        .collect()
}

/// A spans `trace_id` lookup's key-index figures (ADR-3692 decision 7),
/// rendered as `stats.keyIndex` and as the spans entry's `keyIndex` in
/// `stats.signals`. See [`KeyIndexStats`] for what each counts;
/// `leafWireBytes` is wire bytes of the leaf GETs.
pub fn key_index_json(figures: &KeyIndexStats) -> Json {
    json!({
        "partsCovered": figures.parts_covered,
        "partsUncovered": figures.parts_uncovered,
        "partsOverTierOne": figures.parts_over_tier_one,
        "partsBeyondCeiling": figures.parts_beyond_ceiling,
        "leavesRejected": figures.leaves_rejected,
        "reservationsRefused": figures.reservations_refused,
        "leafGetRequests": figures.leaf_get_requests,
        "leafWireBytes": figures.leaf_wire_bytes,
        "keysProbed": figures.keys_probed,
        "skippedByBudget": figures.skipped_by_budget,
        "skipIdxDropped": figures.skip_idx_dropped,
    })
}

/// A `has_word` count's count-index figures (ADR-5255 decision 9), rendered
/// as `stats.countIndex`: outputs per outcome (every reason, zeros
/// included), the rows the index answered, and the index's reads by phase,
/// `probe` for the `.cidx` objects and `plan` for straddling objects'
/// SKIP_IDX. Both byte figures are wire bytes of whole and ranged GETs.
/// See [`crate::CountIndexStats`] for the rest.
pub fn count_index_json(figures: &crate::CountIndexStats) -> Json {
    let outputs: serde_json::Map<String, Json> = figures
        .outputs
        .iter()
        .map(|(outcome, n)| (outcome.name().to_owned(), Json::from(*n)))
        .collect();
    json!({
        "outputs": outputs,
        "coveredRows": figures.covered_rows,
        "rowsTotalOutputs": figures.rows_total_outputs,
        "reads": {
            "probe": {
                "getRequests": figures.probe_get_requests,
                "wireBytes": figures.probe_wire_bytes,
            },
            "plan": {
                "getRequests": figures.plan_get_requests,
                "wireBytes": figures.plan_wire_bytes,
            },
        },
        "verifyBlocksDecoded": figures.verify_blocks_decoded,
        "edgeBlocksDecoded": figures.edge_blocks_decoded,
        "voidedOutputs": figures.voided_outputs,
        "scanSegments": figures.scan_segments,
    })
}

/// The segment cache's movement over the statement's run, rendered under
/// `stats.cache`: the intent the statement read under, hits and served bytes
/// per intent, and cache-wide misses and admitted bytes. Every figure is the
/// difference of the process-global RAM-tier counters before and after the
/// statement, so statements running at the same time move each other's
/// figures (see [`StatementCacheStats`]).
pub fn cache_json(cache: &StatementCacheStats) -> Json {
    let counts = |counts: &IntentCacheCounts| {
        json!({
            "hits": counts.hits,
            "servedBytes": counts.served_bytes,
        })
    };
    json!({
        "intent": intent_name(cache.intent),
        "interactive": counts(&cache.interactive),
        "bulkScan": counts(&cache.bulk_scan),
        "maintenance": counts(&cache.maintenance),
        "misses": cache.misses,
        "admittedBytes": cache.admitted_bytes,
    })
}

/// The decoded-column cache's figures for one statement, rendered under
/// `stats.decodedCache` (ADR-3326). The counters are the statement's
/// own; `residentBytes` is the process-wide cache size when it finished, and
/// the two pressure figures are the budget evictor's work over the statement's
/// lifetime (see [`DecodedCacheStats`]). `deferredServed` is always present;
/// `deferredSetEstimateBytes` only when a scan with a `Contains` arm made a
/// serve-if-fits verdict, in its plan pass or on the whole-segment fast path
/// (`compute_fast_path_verdict`), and `deferredSetEstimatePartial: true` only
/// when such a scan stopped reading directories early, making that estimate a
/// lower bound (ADR-3326, serve-if-fits amendment).
pub fn decoded_cache_json(stats: &DecodedCacheStats) -> Json {
    let mut out = json!({
        "hits": stats.counters.hits,
        "misses": stats.counters.misses,
        "admissions": stats.counters.admissions,
        "evictions": stats.counters.evictions,
        "ghostHits": stats.counters.ghost_hits,
        "marginSkips": stats.counters.margin_skips,
        "filledCellRefusals": stats.counters.filled_cell_refusals,
        "residentBytes": stats.resident_bytes,
        "pressureEvictions": stats.pressure.evictions,
        "pressureFreedBytes": stats.pressure.freed_bytes,
        "deferredServed": stats.counters.deferred_served,
    });
    if let (Some(estimate), Some(map)) = (
        stats.counters.deferred_set_estimate_bytes,
        out.as_object_mut(),
    ) {
        map.insert("deferredSetEstimateBytes".into(), json!(estimate));
    }
    if let (true, Some(map)) = (
        stats.counters.deferred_set_estimate_partial,
        out.as_object_mut(),
    ) {
        map.insert("deferredSetEstimatePartial".into(), json!(true));
    }
    out
}

/// An [`AccessIntent`]'s name in `stats.cache`, the same spelling as its
/// per-intent key there.
fn intent_name(intent: AccessIntent) -> &'static str {
    match intent {
        AccessIntent::Interactive => "interactive",
        AccessIntent::BulkScan => "bulkScan",
        AccessIntent::Maintenance => "maintenance",
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use ravel_maintain::receipt::ObjectSet;
    use ravel_query::PhaseAccounting;
    use ravel_query::io_shape::PlanClass;

    use crate::{PartitionOutcome, StatementPartitions};

    use super::*;

    /// Every phase renders exactly once, in
    /// `resolve`/`plan`/`probe`/`scan`/`keyIndex`/`fetch`/`rollup` order, with no phase
    /// missing and none duplicated: a phase emitted twice or missing here fails
    /// a client's per-phase sum the same way a wrong number does.
    #[test]
    fn phase_costs_json_names_every_phase_exactly_once() {
        let phases = PhaseAccounting::new();
        let snapshot = phases.snapshot();
        let entries = phase_costs_json(&snapshot.into());
        let names: Vec<&str> = entries
            .iter()
            .map(|e| e["phase"].as_str().expect("phase is a string"))
            .collect();
        assert_eq!(
            names,
            vec![
                "resolve", "plan", "probe", "scan", "keyIndex", "fetch", "rollup"
            ]
        );
    }

    /// One phase charged at a time, over [`QueryPhase::ALL`]: every total a
    /// statement takes over the phases holds that phase's own figures, and
    /// `stats.phases` and `stats.ioShape` show them on that phase's entry and
    /// zeros on the rest.
    ///
    /// FLIP: drop `rollup` from `PhaseAccountingSnapshot::saturating_add` and
    /// the statement total reads zero at `rollup`.
    #[test]
    fn every_phase_is_in_every_total() {
        use crate::executor::TargetSignal;
        use crate::statement_accounting::{StatementAccounting, add_phases};
        use ravel_query::io_shape::{IoBudgets, IoShapePermits, statement_io_shape};

        for phase in QueryPhase::ALL {
            let name = phase.name();
            let statement = StatementAccounting::new();
            let handle = statement.lane(TargetSignal::Logs).phase(phase);
            for (op, requests, bytes) in [
                (AccountedOp::Get, 2, 1_001),
                (AccountedOp::List, 3, 0),
                (AccountedOp::Head, 5, 0),
            ] {
                for _ in 0..requests {
                    handle.record_s3_request(op);
                }
                handle.add_s3_bytes(op, bytes);
            }
            handle.add_s3_get_extra_requests(7);
            let want = handle.snapshot();

            // The totals.
            let snapshot = statement.snapshot();
            assert_eq!(*snapshot.phase(phase), want, "{name}: statement phase");
            assert_eq!(snapshot.pooled(), want, "{name}: snapshot().pooled()");
            assert_eq!(statement.pooled_snapshot(), want, "{name}: pooled total");
            assert_eq!(
                add_phases(&snapshot, &snapshot).pooled(),
                want.saturating_add(&want),
                "{name}: two attempts"
            );

            // `stats.phases`.
            let entries = phase_costs_json(&snapshot.into());
            assert_eq!(entries.len(), QueryPhase::ALL.len(), "{name}");
            for (entry, of) in entries.iter().zip(QueryPhase::ALL) {
                let charged = u64::from(of == phase);
                assert_eq!(entry["phase"].as_str(), Some(of.name()));
                for (key, figure) in [
                    ("s3GetRequests", 2),
                    ("s3GetHttpRequests", 9),
                    ("s3GetWireBytes", 1_001),
                    ("s3ListRequests", 3),
                    ("s3HeadRequests", 5),
                ] {
                    assert_eq!(
                        entry[key].as_u64(),
                        Some(figure * charged),
                        "{name}: {key} on {}",
                        of.name()
                    );
                }
            }

            // `stats.ioShape`, with a discarded attempt of the same spend.
            let report = io_report_json(&IoShapeReport::new(
                statement_io_shape(
                    &snapshot,
                    &snapshot,
                    IoShapePermits {
                        resolve: 1,
                        fetch: 1,
                    },
                ),
                IoBudgets::derive(
                    &ravel_query::IoBudgetConfig::default(),
                    ravel_query::RequestLimit::Bounded(10),
                    1,
                ),
            ));
            let shape = report["phases"].as_array().expect("phases");
            assert_eq!(shape.len(), QueryPhase::ALL.len(), "{name}");
            for (key, figure) in [
                ("requests", 20),
                ("wireBytes", 2_002),
                ("retriedRequests", 10),
                ("retriedWireBytes", 1_001),
            ] {
                assert_eq!(
                    report["totals"][key].as_u64(),
                    Some(figure),
                    "{name}: ioShape total {key}"
                );
                for (entry, of) in shape.iter().zip(QueryPhase::ALL) {
                    assert_eq!(
                        entry[key].as_u64(),
                        Some(figure * u64::from(of == phase)),
                        "{name}: ioShape {key} on {}",
                        of.name()
                    );
                }
            }
        }
    }

    /// A query's per-phase requests and bytes sum back to the pooled total
    /// `QueryAccounting` (and thus `stats.accounting`) reports, by exact
    /// value: this is the assertion the summing-demonstration test in
    /// `executor.rs` also pins.
    #[test]
    fn phase_costs_json_sums_to_the_pooled_total() {
        let phases = PhaseAccounting::new();
        for (phase, bytes) in [
            (phases.resolve(), 100u64),
            (phases.plan(), 10),
            (phases.probe(), 1),
            (phases.scan(), 1000),
            (phases.key_index(), 10_000),
        ] {
            phase.record_s3_request(AccountedOp::Get);
            phase.add_s3_bytes(AccountedOp::Get, bytes);
        }

        let snapshot = phases.snapshot();
        let entries = phase_costs_json(&snapshot.into());
        let total_bytes: u64 = entries
            .iter()
            .map(|e| e["s3GetWireBytes"].as_u64().expect("u64"))
            .sum();
        let total_requests: u64 = entries
            .iter()
            .map(|e| e["s3GetRequests"].as_u64().expect("u64"))
            .sum();
        assert_eq!(
            total_bytes, 11_111,
            "100 + 10 + 1 + 1000 + 10000 resolve/plan/probe/scan/keyIndex"
        );
        assert_eq!(total_requests, 5, "one GET recorded per phase");
        assert_eq!(total_bytes, snapshot.pooled().total_s3_bytes());
        assert_eq!(total_requests, snapshot.pooled().total_s3_requests());
    }

    /// `decoded_cache_json` renders exactly the thirteen ADR-3326 keys for a
    /// statement whose scan has a `Contains` arm and stopped its estimate
    /// early, each carrying its own distinct source figure, and the eleven
    /// without `deferredSetEstimateBytes` or `deferredSetEstimatePartial` for
    /// one with no estimate.
    #[test]
    fn decoded_cache_json_names_every_field_exactly_once() {
        let mut stats = DecodedCacheStats {
            counters: ravel_logseg::decoded_cache::DecodedCacheSnapshot {
                hits: 1,
                misses: 2,
                admissions: 3,
                evictions: 4,
                ghost_hits: 5,
                margin_skips: 9,
                unvalidated_refusals: 11,
                filled_cell_refusals: 12,
                deferred_set_estimate_bytes: Some(10),
                deferred_served: true,
                deferred_set_estimate_partial: true,
            },
            resident_bytes: 6,
            pressure: ravel_logseg::decoded_cache::PressureSnapshot {
                evictions: 7,
                freed_bytes: 8,
            },
        };
        assert_eq!(
            decoded_cache_json(&stats),
            json!({
                "hits": 1,
                "misses": 2,
                "admissions": 3,
                "evictions": 4,
                "ghostHits": 5,
                "marginSkips": 9,
                "filledCellRefusals": 12,
                "residentBytes": 6,
                "pressureEvictions": 7,
                "pressureFreedBytes": 8,
                "deferredServed": true,
                "deferredSetEstimateBytes": 10,
                "deferredSetEstimatePartial": true,
            })
        );
        stats.counters.deferred_set_estimate_partial = false;
        let whole = decoded_cache_json(&stats);
        assert_eq!(whole.get("deferredSetEstimateBytes"), Some(&json!(10)));
        assert_eq!(whole.get("deferredSetEstimatePartial"), None);
        stats.counters.deferred_set_estimate_bytes = None;
        stats.counters.deferred_served = false;
        assert_eq!(
            decoded_cache_json(&stats),
            json!({
                "hits": 1,
                "misses": 2,
                "admissions": 3,
                "evictions": 4,
                "ghostHits": 5,
                "marginSkips": 9,
                "filledCellRefusals": 12,
                "residentBytes": 6,
                "pressureEvictions": 7,
                "pressureFreedBytes": 8,
                "deferredServed": false,
            })
        );
    }

    /// `cache_json`'s key set is exactly the six keys below, each per-intent
    /// object exactly `hits` and `servedBytes`, and every figure lands under
    /// its own key: exact set equality, so an added or dropped key fails.
    #[test]
    fn cache_json_names_every_field_exactly_once() {
        let cache = StatementCacheStats {
            intent: AccessIntent::BulkScan,
            interactive: IntentCacheCounts {
                hits: 1,
                served_bytes: 2,
            },
            bulk_scan: IntentCacheCounts {
                hits: 3,
                served_bytes: 4,
            },
            maintenance: IntentCacheCounts {
                hits: 5,
                served_bytes: 6,
            },
            misses: 7,
            admitted_bytes: 8,
        };
        let rendered = cache_json(&cache);
        let object = rendered.as_object().expect("cache renders an object");
        let keys: std::collections::BTreeSet<&str> = object.keys().map(String::as_str).collect();
        let expected: std::collections::BTreeSet<&str> = [
            "intent",
            "interactive",
            "bulkScan",
            "maintenance",
            "misses",
            "admittedBytes",
        ]
        .into_iter()
        .collect();
        assert_eq!(keys, expected);
        for (key, hits, served) in [
            ("interactive", 1, 2),
            ("bulkScan", 3, 4),
            ("maintenance", 5, 6),
        ] {
            let counts = rendered[key].as_object().expect("per-intent object");
            let counts_keys: std::collections::BTreeSet<&str> =
                counts.keys().map(String::as_str).collect();
            assert_eq!(
                counts_keys,
                ["hits", "servedBytes"].into_iter().collect(),
                "{key}"
            );
            assert_eq!(rendered[key]["hits"], hits, "{key}");
            assert_eq!(rendered[key]["servedBytes"], served, "{key}");
        }
        assert_eq!(rendered["intent"], "bulkScan");
        assert_eq!(rendered["misses"], 7);
        assert_eq!(rendered["admittedBytes"], 8);
    }

    /// `phase_costs_json`'s per-phase key set is exactly the sixteen fields
    /// below, no more and no fewer: the twelve of `ravel_query::http::json`'s
    /// PromQL `stats.phases` rendering (`http/json.rs`'s `PhaseCostJson`),
    /// whose names must match since the two renderings are independently
    /// maintained, the two re-fetch figures (issue #5093), which the
    /// PromQL rendering does not carry: it reads no RLOG object,
    /// `s3HeadRequests` (issue #5068), which the PromQL rendering does not
    /// carry either, and `s3GetHttpRequests` (ADR-5171 decision 4), which
    /// that rendering leaves out by the same decision. Exact set
    /// equality, not a per-key `contains`, so a stray extra key fails this
    /// the same way a missing one does. The `plan` entry alone adds the six
    /// plan wire split keys, for the same reason, the `probe` entry alone
    /// the six probe wire split keys (issue #5121), and the `scan` entry
    /// alone the four unit split keys (ADR-5173 decision 6) and the five
    /// wanted-bytes keys (ADR-2677), each carrying its own
    /// [`crate::ScanWireSplit`] field.
    #[test]
    fn phase_costs_json_names_every_field_exactly_once() {
        let phases = PhaseAccounting::new();
        let costs = PhaseCosts {
            phases: phases.snapshot(),
            scan_wire: crate::ScanWireSplit {
                threshold_unit_bytes: 71,
                threshold_unit_gets: 73,
                unplanned_bytes: 79,
                unplanned_gets: 83,
                wanted: ravel_query::WantedReads {
                    probe_gets: 97,
                    probe_bytes: 101,
                    range_gets: 103,
                    range_bytes: 107,
                    bridged_bytes: 109,
                },
            },
        };
        let entries = phase_costs_json(&costs);
        let expected: std::collections::BTreeSet<&str> = [
            "phase",
            "s3GetRequests",
            "s3GetHttpRequests",
            "s3GetWireBytes",
            "s3ListRequests",
            "s3HeadRequests",
            "cacheHits",
            "cacheMisses",
            "cacheServedBytes",
            "lateServedBytes",
            "decompressedOutputBytes",
            "reusedRegionBytes",
            "segmentsOpened",
            "seriesMatched",
            "refetchWireBytes",
            "refetchGetRequests",
        ]
        .into_iter()
        .collect();
        let mut plan_expected = expected.clone();
        plan_expected.extend([
            "tailSectionWireBytes",
            "tailSectionGetRequests",
            "wholeObjectWireBytes",
            "wholeObjectGetRequests",
            "bridgedWireBytes",
            "bridgedGetRequests",
        ]);
        let mut probe_expected = expected.clone();
        probe_expected.extend([
            "tailSectionWireBytes",
            "tailSectionGetRequests",
            "wholeObjectWireBytes",
            "wholeObjectGetRequests",
            "otherWireBytes",
            "otherGetRequests",
        ]);
        let scan_split = [
            ("thresholdUnitWireBytes", 71),
            ("thresholdUnitGetRequests", 73),
            ("unplannedWireBytes", 79),
            ("unplannedGetRequests", 83),
            ("wantedProbeGetRequests", 97),
            ("wantedProbeWireBytes", 101),
            ("wantedRangeGetRequests", 103),
            ("wantedRangeWireBytes", 107),
            ("wantedBridgedWireBytes", 109),
        ];
        let mut scan_expected = expected.clone();
        scan_expected.extend(scan_split.map(|(key, _)| key));
        for entry in &entries {
            let object = entry.as_object().expect("phase entry renders an object");
            let keys: std::collections::BTreeSet<&str> =
                object.keys().map(String::as_str).collect();
            if object["phase"] == "plan" {
                assert_eq!(keys, plan_expected);
            } else if object["phase"] == "probe" {
                assert_eq!(keys, probe_expected);
            } else if object["phase"] == "scan" {
                assert_eq!(keys, scan_expected);
                for (key, value) in scan_split {
                    assert_eq!(object[key].as_u64(), Some(value), "{key}: {entry}");
                }
            } else {
                assert_eq!(keys, expected);
            }
        }
    }

    /// `s3GetHttpRequests` is the entry's own `s3GetRequests` plus the entry's
    /// own extra requests (ADR-5171 decision 4), and `s3GetRequests` is the
    /// count of calls whatever the extra. Plan: 2 GET calls and 7 extra, so
    /// 9. Scan: 3 calls and 4 extra, so 7. Resolve: 1 call and none, so 1.
    /// Probe: no call and none, so 0. A LIST and a HEAD on the plan entry add
    /// to neither figure.
    #[test]
    fn phase_costs_json_adds_each_entrys_extra_requests_to_its_get_calls() {
        let phases = PhaseAccounting::new();
        for (handle, calls, extra) in [
            (phases.resolve(), 1u64, 0u64),
            (phases.plan(), 2, 7),
            (phases.scan(), 3, 4),
        ] {
            for _ in 0..calls {
                handle.record_s3_request(AccountedOp::Get);
            }
            handle.add_s3_get_extra_requests(extra);
        }
        phases.plan().record_s3_request(AccountedOp::List);
        phases.plan().record_s3_request(AccountedOp::Head);

        let entries = phase_costs_json(&phases.snapshot().into());
        let figures: Vec<(&str, u64, u64)> = entries
            .iter()
            .map(|e| {
                (
                    e["phase"].as_str().expect("phase is a string"),
                    e["s3GetRequests"].as_u64().expect("u64"),
                    e["s3GetHttpRequests"].as_u64().expect("u64"),
                )
            })
            .collect();
        assert_eq!(
            figures,
            vec![
                ("resolve", 1, 1),
                ("plan", 2, 9),
                ("probe", 0, 0),
                ("scan", 3, 7),
                ("keyIndex", 0, 0),
                ("fetch", 0, 0),
                ("rollup", 0, 0),
            ]
        );
    }

    /// The re-fetch figures land on the entry whose handle counted the
    /// re-fetching GET, and `refetch_json` renders exactly the five
    /// statement-level keys, one per cause plus the unattributed pair, each
    /// from its own figure. A plan read of `[0, 100)`, then a scan read of
    /// `[0, 300)` on partition 0 (100 bytes `otherPhase`), a scan read of
    /// `[150, 190)` on partition 1 (40 `otherPartition`), and a fetch-entry
    /// read of `[200, 207)` (7 `otherPhase`), then partition 0 reading
    /// `[250, 252)` again under the probe read label (2 `samePartition`, on
    /// the scan entry the scope charges).
    #[test]
    fn refetch_figures_render_per_phase_and_per_cause() {
        use ravel_object_store::GetRange;
        use ravel_query::RefetchPartition;
        let phases = PhaseAccounting::new();
        let part = |partition| Some(RefetchPartition { scan: 0, partition });
        let p0 = phases.refetch_scope(QueryPhase::Scan, part(0));
        let plan = p0.clone().charging(QueryPhase::Plan);
        let p1 = phases.refetch_scope(QueryPhase::Scan, part(1));
        let row_fetch = phases.refetch_scope(QueryPhase::Fetch, None);
        let read = |scope: &ravel_query::RefetchScope, start: u64, end: u64, phase| {
            scope.record_get("k", &GetRange::Range(start, end), end - start, 1_000, phase);
        };
        read(&plan, 0, 100, QueryPhase::Plan);
        read(&p0, 0, 300, QueryPhase::Scan);
        read(&p1, 150, 190, QueryPhase::Scan);
        read(&row_fetch, 200, 207, QueryPhase::Fetch);
        read(&p0, 250, 252, QueryPhase::Probe);
        let snapshot = phases.snapshot();

        let entries = phase_costs_json(&snapshot.into());
        let figures: Vec<(u64, u64)> = entries
            .iter()
            .map(|e| {
                (
                    e["refetchWireBytes"].as_u64().expect("u64"),
                    e["refetchGetRequests"].as_u64().expect("u64"),
                )
            })
            .collect();
        // resolve, plan, probe, scan, keyIndex, fetch, rollup.
        assert_eq!(
            figures,
            vec![(0, 0), (0, 0), (0, 0), (142, 3), (0, 0), (7, 1), (0, 0)]
        );
        assert_eq!(
            refetch_json(&snapshot),
            json!({
                "otherPhaseWireBytes": 107,
                "otherPartitionWireBytes": 40,
                "samePartitionWireBytes": 2,
                "unattributedGetRequests": 0,
                "unattributedWireBytes": 0,
            })
        );
    }

    /// The probe wire split (issue #5121) renders on the probe entry, each key
    /// from its own figure: one tail-section GET of 7 bytes, two whole-object
    /// GETs of 30, one other GET of 5, and a scan-labelled GET the split
    /// ignores. No other entry carries the probe keys.
    #[test]
    fn probe_wire_split_renders_on_the_probe_entry() {
        use ravel_query::WireKind;
        let phases = PhaseAccounting::new();
        let scope = phases.refetch_scope(QueryPhase::Scan, None);
        scope.record_wire_kind(QueryPhase::Probe, WireKind::TailSection, 7);
        scope.record_wire_kind(QueryPhase::Probe, WireKind::WholeObject, 10);
        scope.record_wire_kind(QueryPhase::Probe, WireKind::WholeObject, 20);
        scope.record_wire_kind(QueryPhase::Probe, WireKind::Other, 5);
        scope.record_wire_kind(QueryPhase::Scan, WireKind::TailSection, 1_000);
        let entries = phase_costs_json(&phases.snapshot().into());
        let probe = &entries[2];
        assert_eq!(probe["phase"], "probe");
        for (key, want) in [
            ("tailSectionWireBytes", 7),
            ("tailSectionGetRequests", 1),
            ("wholeObjectWireBytes", 30),
            ("wholeObjectGetRequests", 2),
            ("otherWireBytes", 5),
            ("otherGetRequests", 1),
        ] {
            assert_eq!(probe[key], want, "{key} in {probe}");
        }
        assert_eq!(entries[1]["tailSectionWireBytes"], 0, "plan keeps its own");
        for entry in entries.iter().filter(|e| e["phase"] != "probe") {
            assert!(entry.get("otherWireBytes").is_none(), "{entry}");
        }
    }

    /// `signals_json` renders one entry per record, in the given order, each
    /// with exactly the four keys below, and its `phases` exactly as
    /// `phase_costs_json` renders the same snapshot.
    #[test]
    fn signals_json_names_every_field_exactly_once() {
        let samples = PhaseAccounting::new();
        samples.resolve().record_s3_request(AccountedOp::List);
        let logs = PhaseAccounting::new();
        logs.scan().record_s3_request(AccountedOp::Get);
        let signals = [
            SignalStats {
                table: "samples",
                segments: 3,
                objects: ObjectSet::of(std::iter::empty()),
                segments_pruned: 2,
                phases: samples.snapshot().into(),
                budgets: None,
                key_index: None,
            },
            SignalStats {
                table: "logs",
                segments: 1,
                objects: ObjectSet::of(std::iter::empty()),
                segments_pruned: 0,
                phases: logs.snapshot().into(),
                budgets: None,
                key_index: None,
            },
        ];
        let entries = signals_json(&signals);
        let expected: std::collections::BTreeSet<&str> =
            ["table", "segments", "segmentsPruned", "phases"]
                .into_iter()
                .collect();
        assert_eq!(entries.len(), 2);
        for (entry, signal) in entries.iter().zip(&signals) {
            let object = entry.as_object().expect("signal entry renders an object");
            let keys: std::collections::BTreeSet<&str> =
                object.keys().map(String::as_str).collect();
            assert_eq!(keys, expected);
            assert_eq!(entry["table"], signal.table);
            assert_eq!(entry["segments"], signal.segments);
            assert_eq!(entry["segmentsPruned"], signal.segments_pruned);
            assert_eq!(
                entry["phases"],
                Json::Array(phase_costs_json(&signal.phases))
            );
        }
        assert_eq!(entries[0]["phases"][0]["s3ListRequests"], 1);
        assert_eq!(entries[1]["phases"][3]["s3GetRequests"], 1);
    }

    /// `key_index_json`'s key set is exactly the eleven figures below, each
    /// carrying its own field's value (distinct values, so a crossed wire
    /// fails).
    #[test]
    fn key_index_json_names_every_field_exactly_once() {
        let figures = KeyIndexStats {
            parts_covered: 1,
            parts_uncovered: 2,
            parts_beyond_ceiling: 3,
            leaves_rejected: 4,
            reservations_refused: 5,
            leaf_get_requests: 6,
            leaf_wire_bytes: 7,
            keys_probed: 8,
            skipped_by_budget: 9,
            skip_idx_dropped: 10,
            parts_over_tier_one: 11,
        };
        let rendered = key_index_json(&figures);
        let object = rendered.as_object().expect("keyIndex renders an object");
        let expected = [
            ("partsCovered", 1),
            ("partsUncovered", 2),
            ("partsBeyondCeiling", 3),
            ("leavesRejected", 4),
            ("reservationsRefused", 5),
            ("leafGetRequests", 6),
            ("leafWireBytes", 7),
            ("keysProbed", 8),
            ("skippedByBudget", 9),
            ("skipIdxDropped", 10),
            ("partsOverTierOne", 11),
        ];
        let keys: std::collections::BTreeSet<&str> = object.keys().map(String::as_str).collect();
        let names: std::collections::BTreeSet<&str> =
            expected.iter().map(|(name, _)| *name).collect();
        assert_eq!(keys, names);
        for (name, value) in expected {
            assert_eq!(rendered[name], value, "{name}");
        }
    }

    /// A signal entry carrying key-index figures renders them under
    /// `keyIndex` even when every figure is zero, and an entry without them
    /// renders no `keyIndex` key.
    #[test]
    fn signals_json_renders_key_index_when_present_even_all_zero() {
        let spans = PhaseAccounting::new();
        let logs = PhaseAccounting::new();
        let signals = [
            SignalStats {
                table: "spans",
                segments: 0,
                objects: ObjectSet::of(std::iter::empty()),
                segments_pruned: 0,
                phases: spans.snapshot().into(),
                budgets: None,
                key_index: Some(KeyIndexStats::default()),
            },
            SignalStats {
                table: "logs",
                segments: 0,
                objects: ObjectSet::of(std::iter::empty()),
                segments_pruned: 0,
                phases: logs.snapshot().into(),
                budgets: None,
                key_index: None,
            },
        ];
        let entries = signals_json(&signals);
        assert_eq!(
            entries[0]["keyIndex"],
            key_index_json(&KeyIndexStats::default())
        );
        assert_eq!(entries[0]["keyIndex"]["partsCovered"], 0);
        let logs_entry = entries[1]
            .as_object()
            .expect("signal entry renders an object");
        assert!(!logs_entry.contains_key("keyIndex"));
    }

    /// `io_shape_json`'s key set is exactly the six fields below, no more and
    /// no fewer: a renamed or newly-added `QueryIoShape` field that isn't
    /// wired into this renderer would otherwise ship silently, since nothing
    /// else in this crate reads `stats.io` back. Exact set equality, not a
    /// per-key `contains`, so a stray extra key fails this the same way a
    /// missing one does.
    #[test]
    fn io_shape_json_names_every_field_exactly_once() {
        let shape = QueryIoShape {
            dependency_depth: 1,
            list_page_depth: 2,
            service_batches: 3,
            unfolded_segments_resolved: 4,
            unfolded_records_served_from_cache: 5,
            plan_class: PlanClass::SelectiveIndexed,
        };
        let rendered = io_shape_json(&shape);
        let object = rendered
            .as_object()
            .expect("io_shape_json renders an object");
        let keys: std::collections::BTreeSet<&str> = object.keys().map(String::as_str).collect();
        let expected: std::collections::BTreeSet<&str> = [
            "dependencyDepth",
            "listPageDepth",
            "serviceBatches",
            "unfoldedSegmentsResolved",
            "unfoldedRecordsServedFromCache",
            "planClass",
        ]
        .into_iter()
        .collect();
        assert_eq!(keys, expected);
    }

    /// `io_report_json` renders every phase once in `QueryPhase::ALL` order,
    /// the totals with exactly the twelve figure keys below and each phase
    /// entry with those and `phase`,
    /// the budgets with `null` for a budget without a value, and one
    /// `wouldExceed` entry per budget past, each figure from its own source.
    #[test]
    fn io_report_json_names_every_field_exactly_once() {
        use ravel_query::io_shape::{IoBudgets, IoShapePermits, statement_io_shape};
        let attempt = PhaseAccounting::new();
        attempt.resolve().record_s3_request(AccountedOp::List);
        attempt.resolve().record_s3_request(AccountedOp::Get);
        attempt.resolve().add_s3_bytes(AccountedOp::Get, 30);
        attempt.scan().record_s3_request(AccountedOp::Head);
        let discarded = PhaseAccounting::new();
        discarded.resolve().record_s3_request(AccountedOp::List);
        let shape = statement_io_shape(
            &attempt.snapshot(),
            &discarded.snapshot(),
            IoShapePermits {
                resolve: 8,
                fetch: 8,
            },
        );
        let config = ravel_query::IoBudgetConfig {
            requests_per_commit: 2,
            headroom_num: 1,
            headroom_den: 1,
            fixed_overhead: 1,
            ..ravel_query::IoBudgetConfig::default()
        };
        let report = IoShapeReport::new(
            shape,
            IoBudgets::derive(&config, ravel_query::RequestLimit::Bounded(10), 1),
        );
        let rendered = io_report_json(&report);
        assert_eq!(
            keys(&rendered),
            ["budgets", "phases", "totals", "wouldExceed"].into()
        );
        let figure_keys: std::collections::BTreeSet<&str> = [
            "getRequests",
            "listRequests",
            "headRequests",
            "requests",
            "wireBytes",
            "retriedRequests",
            "retriedWireBytes",
            "fallbackRequests",
            "fallbackWireBytes",
            "dependencyDepth",
            "serialListPages",
            "serviceBatches",
        ]
        .into();
        assert_eq!(keys(&rendered["totals"]), figure_keys);
        let phases = rendered["phases"].as_array().expect("phases");
        let names: Vec<&str> = phases
            .iter()
            .map(|entry| entry["phase"].as_str().expect("a phase name"))
            .collect();
        assert_eq!(
            names,
            [
                "resolve", "plan", "probe", "scan", "keyIndex", "fetch", "rollup"
            ]
        );
        let mut phase_keys = figure_keys.clone();
        phase_keys.insert("phase");
        for entry in phases {
            assert_eq!(keys(entry), phase_keys, "{entry}");
        }
        let resolve = &phases[0];
        assert_eq!(resolve["listRequests"], 2);
        assert_eq!(resolve["getRequests"], 1);
        assert_eq!(resolve["wireBytes"], 30);
        assert_eq!(resolve["retriedRequests"], 1);
        assert_eq!(resolve["dependencyDepth"], 3);
        assert_eq!(phases[3]["headRequests"], 1);
        assert_eq!(rendered["totals"]["requests"], 4);
        assert_eq!(
            rendered["budgets"],
            json!({
                "requests": {
                    "cadence": 10,
                    "commitRate": 3,
                    "unfoldedSegments": 1,
                    "requestsPerCommit": 2,
                    "tighter": "commitRate",
                },
                "dependencyDepth": null,
                "serialListPages": null,
                "serviceBatches": null,
                "wireBytes": null,
            })
        );
        assert_eq!(
            rendered["wouldExceed"],
            json!([{
                "budget": "requestsCommitRate",
                "figure": 4,
                "limit": 3,
                "excess": 1,
            }])
        );
    }

    fn keys(rendered: &Json) -> std::collections::BTreeSet<&str> {
        rendered
            .as_object()
            .expect("renders an object")
            .keys()
            .map(String::as_str)
            .collect()
    }

    /// A stats value whose every rendered source field holds a distinct
    /// value, so a field wired to the wrong source shows up as a wrong
    /// number below.
    fn distinct_stats() -> SqlStats {
        let mut stats = SqlStats {
            attempts: 2,
            segments: 7,
            segments_pruned_by_stats: 3,
            segments_answered_from_stamp: 47,
            segments_answered_from_cstat: 53,
            segments_pruned_by_key_index: 23,
            blocks_pruned_by_key_index: 29,
            blocks_total: 40,
            blocks_scanned: 11,
            blocks_pruned_by_postings: 5,
            blocks_skipped_by_threshold: 13,
            segments_skipped_by_threshold: 2,
            blocks_skipped_before_fetch: 59,
            threshold_units_fetched: 61,
            threshold_units_decoded: 67,
            unplanned_segments_opened: 89,
            first_wave_segments: 173,
            // A quarter wanted; 250 us to first byte; 3,000 bytes in 1 ms.
            wanted_bytes: crate::WantedBytesStats {
                segments_ranged: 137,
                segments_whole: 139,
                probes_declined: 149,
                estimate_wanted_bytes: 1,
                estimate_object_bytes: 4,
                measured: ravel_query::MeasuredGets {
                    gets: 2,
                    first_byte_ns: 500_000,
                    body_bytes: 3_000,
                    body_ns: 1_000_000,
                },
            },
            plan_route: crate::LogsPlanRoute {
                sub_bound_segments: 97,
                sub_bound_needed: 101,
                sub_bound_plans_skipped: 103,
                sub_bound_plans_kept: 107,
                scans_with_fetch: 109,
                scans_with_limit_hint: 113,
                threshold_route_scans: 127,
                fast_path_scans: 131,
                speculative_opens: 151,
                speculative_open_bytes: 157,
                speculative_waits: 163,
                speculative_budget_lifted: 167,
            },
            blocks_predicate_dropped: 17,
            rows_predicate_evaluated: 19,
            contains_cells_tested: 31,
            str_cells_validated: 37,
            rowpath_batches: 41,
            columnar_batches: 43,
            ..SqlStats::default()
        };
        stats.wall = crate::PhaseWallTiming {
            resolve_ns: 1_000_000,
            resolve_generations_ns: 13_000_000,
            resolve_list_wave_ns: 14_000_000,
            resolve_records_ns: 15_000_000,
            resolve_other_ns: 16_000_000,
            plan_ns: 2_000_000,
            start_ns: 3_000_000,
            first_batch_ns: 4_000_000,
            drain_ns: 5_000_000,
        };
        let scan = &mut stats.scan_timing;
        scan.plan_init_elapsed_ns = 6_000_000;
        scan.planning_wait_elapsed_max_ns = 7_000_000;
        scan.open_elapsed_ns = 900_000_000;
        scan.open_elapsed_max_ns = 8_000_000;
        scan.decode_build_elapsed_ns = 910_000_000;
        scan.decode_build_elapsed_max_ns = 9_000_000;
        scan.first_batch_elapsed_min_ns = 10_000_000;
        scan.stream_elapsed_max_ns = 11_000_000;
        scan.scans = 1;
        stats
    }

    /// The three fields that have one origin only under a single logs scan.
    const SINGLE_SCAN_KEYS: [&str; 3] = ["planInitMs", "firstBatchMinMs", "streamMaxMs"];

    /// `timings_json`'s key set is exactly the fields below for each scan
    /// count, and each reads its own source: the scan figures are the
    /// per-partition maxima and minimum, never the overlapping sums the
    /// fixture sets far larger. `planInitMs`, `firstBatchMinMs` and
    /// `streamMaxMs` appear only at `scans == 1`. Exact set equality, so a
    /// stray key fails like a missing one.
    #[test]
    fn timings_json_names_every_field_exactly_once() {
        let always: std::collections::BTreeSet<&str> = [
            "attempts",
            "resolveMs",
            "resolveGenerationsMs",
            "resolveListWaveMs",
            "resolveRecordsMs",
            "resolveOtherMs",
            "planMs",
            "startMs",
            "firstBatchMs",
            "drainMs",
            "auditMs",
            "scans",
            "planningWaitMaxMs",
            "openMaxMs",
            "decodeBuildMaxMs",
        ]
        .into_iter()
        .collect();
        for scans in [0u64, 1, 2] {
            let mut stats = distinct_stats();
            stats.scan_timing.scans = scans;
            let rendered = timings_json(&stats, Duration::from_millis(12));
            let mut expected = always.clone();
            if scans == 1 {
                expected.extend(SINGLE_SCAN_KEYS);
            }
            assert_eq!(keys(&rendered), expected, "scans = {scans}");
            assert_eq!(rendered["attempts"], 2);
            assert_eq!(rendered["scans"].as_u64(), Some(scans));
            for (key, value) in [
                ("resolveMs", 1.0),
                ("resolveGenerationsMs", 13.0),
                ("resolveListWaveMs", 14.0),
                ("resolveRecordsMs", 15.0),
                ("resolveOtherMs", 16.0),
                ("planMs", 2.0),
                ("startMs", 3.0),
                ("firstBatchMs", 4.0),
                ("drainMs", 5.0),
                ("planningWaitMaxMs", 7.0),
                ("openMaxMs", 8.0),
                ("decodeBuildMaxMs", 9.0),
                ("auditMs", 12.0),
            ] {
                assert_eq!(rendered[key].as_f64(), Some(value), "{key}: {rendered}");
            }
            if scans == 1 {
                for (key, value) in [
                    ("planInitMs", 6.0),
                    ("firstBatchMinMs", 10.0),
                    ("streamMaxMs", 11.0),
                ] {
                    assert_eq!(rendered[key].as_f64(), Some(value), "{key}: {rendered}");
                }
            }
        }
    }

    #[test]
    fn partitions_json_names_the_count_and_each_outcome() {
        for (outcome, name) in [
            (PartitionOutcome::Aggregate, "aggregate"),
            (PartitionOutcome::Held, "held"),
            (PartitionOutcome::Unclassified, "unclassified"),
        ] {
            let stats = SqlStats {
                partitions: StatementPartitions {
                    planned: 64,
                    outcome,
                },
                ..SqlStats::default()
            };
            assert_eq!(
                partitions_json(&stats),
                json!({"planned": 64, "outcome": name})
            );
        }
    }

    /// `pruning_json`'s key set is exactly the thirty-nine keys below, each
    /// carrying its own `SqlStats` field.
    #[test]
    fn pruning_json_names_every_field_exactly_once() {
        let rendered = pruning_json(&distinct_stats());
        let expected: std::collections::BTreeSet<&str> = [
            "segments",
            "segmentsPrunedByStats",
            "segmentsAnsweredFromStamp",
            "segmentsAnsweredFromCstat",
            "segmentsPrunedByKeyIndex",
            "blocksPrunedByKeyIndex",
            "blocksTotal",
            "blocksScanned",
            "blocksPrunedByPostings",
            "blocksSkippedByThreshold",
            "segmentsSkippedByThreshold",
            "blocksSkippedBeforeFetch",
            "thresholdUnitsFetched",
            "thresholdUnitsDecoded",
            "unplannedSegmentsOpened",
            "firstWaveSegments",
            "wantedBytesSegments",
            "probesDeclined",
            "wantedFraction",
            "measuredFirstByteMicros",
            "measuredThroughputBytesPerSecond",
            "subBoundSegments",
            "subBoundNeeded",
            "subBoundPlansSkipped",
            "subBoundPlansKept",
            "scansWithFetch",
            "scansWithLimitHint",
            "thresholdRouteScans",
            "fastPathScans",
            "speculativeOpens",
            "speculativeOpenBytes",
            "speculativeWaits",
            "speculativeBudgetLifted",
            "blocksPredicateDropped",
            "rowsPredicateEvaluated",
            "containsCellsTested",
            "strCellsValidated",
            "rowpathBatches",
            "columnarBatches",
        ]
        .into_iter()
        .collect();
        assert_eq!(keys(&rendered), expected);
        for (key, value) in [
            ("segments", 7),
            ("segmentsPrunedByStats", 3),
            ("segmentsAnsweredFromStamp", 47),
            ("segmentsAnsweredFromCstat", 53),
            ("segmentsPrunedByKeyIndex", 23),
            ("blocksPrunedByKeyIndex", 29),
            ("blocksTotal", 40),
            ("blocksScanned", 11),
            ("blocksPrunedByPostings", 5),
            ("blocksSkippedByThreshold", 13),
            ("segmentsSkippedByThreshold", 2),
            ("blocksSkippedBeforeFetch", 59),
            ("thresholdUnitsFetched", 61),
            ("thresholdUnitsDecoded", 67),
            ("unplannedSegmentsOpened", 89),
            ("firstWaveSegments", 173),
            ("probesDeclined", 149),
            ("measuredFirstByteMicros", 250),
            ("measuredThroughputBytesPerSecond", 3_000_000),
            ("subBoundSegments", 97),
            ("subBoundNeeded", 101),
            ("subBoundPlansSkipped", 103),
            ("subBoundPlansKept", 107),
            ("scansWithFetch", 109),
            ("scansWithLimitHint", 113),
            ("thresholdRouteScans", 127),
            ("fastPathScans", 131),
            ("speculativeOpens", 151),
            ("speculativeOpenBytes", 157),
            ("speculativeWaits", 163),
            ("speculativeBudgetLifted", 167),
            ("blocksPredicateDropped", 17),
            ("rowsPredicateEvaluated", 19),
            ("containsCellsTested", 31),
            ("strCellsValidated", 37),
            ("rowpathBatches", 41),
            ("columnarBatches", 43),
        ] {
            assert_eq!(rendered[key].as_u64(), Some(value), "{key}: {rendered}");
        }
        assert_eq!(
            rendered["wantedBytesSegments"],
            json!({"ranged": 137, "whole": 139})
        );
        assert_eq!(rendered["wantedFraction"], 0.25);
        let unmeasured = pruning_json(&SqlStats::default());
        for key in [
            "wantedFraction",
            "measuredFirstByteMicros",
            "measuredThroughputBytesPerSecond",
        ] {
            assert_eq!(unmeasured.get(key), Some(&Json::Null), "{key}");
        }
    }

    /// ADR-5480 decision 7: the plan-route fields render the counts the scans
    /// recorded, `subBoundSegments` and `subBoundNeeded` each its own number.
    /// The shape is issue #5467's: 20 sub-bound segments against 32
    /// partitions, plans kept.
    #[test]
    fn plan_route_reports_sub_bound_count_and_needed() {
        let stats = SqlStats {
            plan_route: crate::LogsPlanRoute {
                sub_bound_segments: 20,
                sub_bound_needed: 32,
                sub_bound_plans_kept: 1,
                scans_with_limit_hint: 1,
                ..crate::LogsPlanRoute::default()
            },
            ..SqlStats::default()
        };
        let rendered = pruning_json(&stats);
        for (key, value) in [
            ("subBoundSegments", 20),
            ("subBoundNeeded", 32),
            ("subBoundPlansSkipped", 0),
            ("subBoundPlansKept", 1),
            ("scansWithFetch", 0),
            ("scansWithLimitHint", 1),
            ("thresholdRouteScans", 0),
            ("fastPathScans", 0),
        ] {
            assert_eq!(rendered[key].as_u64(), Some(value), "{key}: {rendered}");
        }
    }
}
