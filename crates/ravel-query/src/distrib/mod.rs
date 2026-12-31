//! Distributed read fan-out core (ADR-0071).
//!
//! The coordinator resolves ONE pinned snapshot, then (when the cost gate
//! trips) [`Distributed::fetch`] partitions it into shard-major slices,
//! dispatches each to a worker through a [`SliceFetcher`], and returns the
//! decoded per-slice results in the exact in-memory shapes the local fetch
//! produces. The engine folds them into the same per-series accumulator as the
//! local path's runs, with the result `merge_soa_runs` gives; because that
//! merge is order-insensitive over the flat pool of decoded runs,
//! the coordinator-merged distributed result is bit-for-bit identical to the
//! local-path result. See the acceptance test
//! `distributed_merge_equals_local_bitwise`.
//!
//! Distribution is **off by default**: a [`QueryEngine`](crate::QueryEngine)
//! with no distributed context (the default) runs the local path untouched.
//! The seam is [`QueryEngine::with_distributed`](crate::QueryEngine::with_distributed).

pub mod client;
pub mod codec;
pub mod federation;
pub mod partition;
pub mod pushdown;
pub mod service;

pub use federation::{DEFAULT_REMOTE_SOFT_TIMEOUT, Federation, FederationOutcome, RemoteCluster};
pub use pushdown::{all_hours_in_one_stable_generation, is_pushdown_eligible};

#[cfg(test)]
mod tests;

/// Generated `SeriesFetch` gRPC stubs (ADR-0071). The message types are the
/// frozen `ravel_proto::queryfrag::v1` ones (reused via `extern_path` in
/// `build.rs`); only the service client/server live here.
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/ravel.queryfrag.svc.v1.rs"));
}

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, stream};
use prost::Message;
use ravel_catalog::{SegmentRef, Snapshot};
use ravel_cpu_gate::MonotonicClock;
use ravel_logseg::LogRecord;
use ravel_promql::LabelMatcher;
use ravel_proto::queryfrag::v1 as pb;
use ravel_types::accounting::{QueryAccounting, QueryAccountingSnapshot};
use ravel_types::logstream::canonical_attr_bytes;
use ravel_types::{SeriesId, Signal, TenantHash};

use crate::config::{ByteLimit, EngineConfig};
use crate::distrib::client::{
    DistribError, SliceFetcher, SliceLogResponse, SliceResponse, SliceSpanResponse,
};
use crate::distrib::codec::CodecError;
use crate::distrib::partition::{DistribThresholds, partition_snapshot};
use crate::engine::bytes_scanned_exceeded;
use crate::erasure::ErasurePredicate;
use crate::error::QueryError;
use crate::fetcher::{FetchError, FetchStats, FetchedHistogramSeries, FetchedSeriesSoa};
use crate::phase_accounting::PhaseAccounting;
use crate::span_fetcher::SpanRow;
use crate::timings::{QueryTimings, SliceEntry, SliceStatus};

pub use partition::{DISTRIBUTE_MIN_SEGMENTS, DISTRIBUTE_MIN_STORE_BYTES};

/// The scalar/histogram/stats triple the local fetch returns, and the shape
/// [`Distributed::fetch`] reconstructs from slices so the engine's merge step
/// is identical for local and distributed queries.
pub type FetchedTriple = (
    Vec<Vec<FetchedSeriesSoa>>,
    FetchStats,
    Vec<Vec<FetchedHistogramSeries>>,
);

/// The worker partials a fetch collected for an aggregation pushdown request
/// (ADR-0103), and the sum of those slices' `samples_returned`: the merged
/// sample count the local fold would have charged for the same matcher set.
/// Both are empty for a fetch that carried no pushdown request. The
/// engine adds `partials.len()` and `samples` to its own fold totals before it
/// checks `max_series` and `max_samples`.
#[derive(Debug, Default)]
pub struct PushedPartials {
    /// One partial per series, as the workers returned them.
    pub partials: Vec<codec::PartialAggregate>,
    /// The summed `samples_returned` of the slices that answered the pushdown.
    pub samples: u64,
}

/// One query's deadline as the distributed and federated fetches carry it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WallDeadline {
    /// Unix nanoseconds: the request's entry wall clock plus `request`. Every
    /// slice and federated request is sent with it, and it is every fragment
    /// capability's expiry.
    pub unix_ns: i64,
    /// The request's own deadline, which a slice stopped at `unix_ns` fails its
    /// query with.
    pub request: Duration,
    /// The same deadline on this coordinator's monotonic clock, the one its
    /// engine timeout runs on. Only this decides that the query is over: a
    /// remote `TIMEOUT` that arrives before it compares `unix_ns` on a clock
    /// running ahead of this one, and is retried or skipped, not terminal.
    pub instant: tokio::time::Instant,
}

impl WallDeadline {
    /// Whether the query's own deadline has passed on this coordinator's
    /// monotonic clock.
    pub fn has_passed(&self) -> bool {
        tokio::time::Instant::now() >= self.instant
    }
}

/// The closed event-time envelope `[min, max]` of a slice's pinned segments,
/// carried on the fragment request so the worker resolves its interim
/// content-hash resolver over just this window instead of
/// the whole timestamp domain.
///
/// The envelope contains every pinned segment's own `[min_event_ts_ns,
/// max_event_ts_ns]` range, so a `Catalog::resolve` bounded to it still returns
/// every pinned segment (resolve returns every segment whose events overlap the
/// window): the resolved snapshot stays a superset of the dispatched pins and
/// single-snapshot isolation is preserved. `partition_snapshot` never emits an
/// empty slice; the empty fallback keeps the full window (the old behavior) so
/// the superset property holds unconditionally.
fn slice_event_window(segments: &[SegmentRef]) -> (i64, i64) {
    if segments.is_empty() {
        return (i64::MIN, i64::MAX);
    }
    let mut start = i64::MAX;
    let mut end = i64::MIN;
    for seg in segments {
        start = start.min(seg.min_event_ts_ns);
        end = end.max(seg.max_event_ts_ns);
    }
    (start, end)
}

/// The engine's distributed-execution context: the cost gate/fan-out width and
/// the slice-fetcher seam. Held in an `Option` on the engine; `None` (the
/// default) means fully local execution.
pub struct Distributed {
    thresholds: DistribThresholds,
    fetcher: Arc<dyn SliceFetcher>,
}

impl Distributed {
    /// Builds a distributed context around a slice fetcher and its thresholds.
    pub fn new(fetcher: Arc<dyn SliceFetcher>, thresholds: DistribThresholds) -> Self {
        Distributed {
            fetcher,
            thresholds,
        }
    }

    /// The cost gate and fan-out width.
    pub fn thresholds(&self) -> &DistribThresholds {
        &self.thresholds
    }

    /// [`fetch_reporting_carried_spend`](Self::fetch_reporting_carried_spend)
    /// for a caller that keeps one pooled accounting handle and does not report
    /// whether a slice's accounting carried abandoned attempts' spend.
    #[allow(clippy::too_many_arguments)]
    pub async fn fetch(
        &self,
        tenant_hash: TenantHash,
        signal: Signal,
        snapshot: &Snapshot,
        matchers: &[LabelMatcher],
        erasure: &[ErasurePredicate],
        accounting: &QueryAccounting,
        config: &EngineConfig,
        deadline: WallDeadline,
        partial_aggregate: Option<pb::PartialAggregateRequest>,
    ) -> Result<Option<(FetchedTriple, Vec<codec::PartialAggregate>)>, QueryError> {
        Ok(self
            .fetch_reporting_carried_spend(
                tenant_hash,
                signal,
                snapshot,
                matchers,
                erasure,
                &PhaseAccounting::pooled_over(accounting),
                config,
                deadline,
                partial_aggregate,
                None,
            )
            .await?
            .map(|(triple, pushed, _carried)| (triple, pushed.partials)))
    }

    /// Partitions the snapshot, dispatches one request per slice, and folds the
    /// results incrementally as each slice completes (so a budget trip or a
    /// hard error short-circuits without draining the rest).
    ///
    /// `partial_aggregate` (ADR-0103) is `Some` only for an eligible instant
    /// `count_over_time` query: the coordinator asks every slice for a
    /// per-series precomputed partial over the request's reduction window
    /// instead of raw runs, and the returned [`PushedPartials`] is the
    /// collected result (empty when the field is `None`). `None` is
    /// byte-identical to the pre-ADR-0103 behavior. As each slice lands, its
    /// partials count against `max_series` and its `samples_returned`, summed
    /// over the pushed slices, against `max_samples`.
    ///
    /// Returns:
    /// - `Ok(Some((triple, pushed, carried)))` when every slice succeeded:
    ///   the coordinator merges `triple` exactly as the local path merges its
    ///   own fetch, and `pushed` carries any collected worker partials and
    ///   their summed sample count.
    ///   `carried` is true when any folded slice set
    ///   [`SliceResponse::carried_abandoned_spend`]: `accounting` then holds
    ///   more than one fetch of that slice's segments (issue #3789).
    /// - `Ok(None)` when the query must fall back to fully local execution: a
    ///   worker reported [`pb::status::Code::Unsupported`] (version skew or a
    ///   resolve-scope slice). ADR-0071's silent fallback, never an error to the
    ///   user. As of `PROTOCOL_VERSION` 3 a native-histogram or run-merged scalar
    ///   slice is served over the wire, not refused (ADR-0096 decision 3 step 4).
    /// - `Err(QueryError::Fetch(Store { NotFound }))` when a slice reported
    ///   [`pb::status::Code::SnapshotInvalidated`]: mapped to the exact error
    ///   the local path raises for a vanished segment, so the engine's existing
    ///   `resolve_snapshot_with_retry` re-resolves the snapshot and re-dispatches
    ///   the whole query once (not once per slice).
    /// - `Err(..)` for a terminal slice failure (corrupt segment, transport,
    ///   framing) or a budget overrun the coordinator re-enforces.
    ///
    /// With `timings`, each slice reads the query's clock three times: when
    /// its future is first polled, when its result is taken and when its
    /// fold is done. Every result taken, an error or a non-OK status
    /// included, records one entry in `timings` (ADR-4802 decision 1,
    /// `timings.fanout`), and every slice started but not taken when the
    /// fetch returns or is dropped records one `abandoned` entry, reading the
    /// clock once more. Nothing here reads the entries back.
    #[allow(clippy::too_many_arguments)]
    pub async fn fetch_reporting_carried_spend(
        &self,
        tenant_hash: TenantHash,
        signal: Signal,
        snapshot: &Snapshot,
        matchers: &[LabelMatcher],
        erasure: &[ErasurePredicate],
        accounting: &PhaseAccounting,
        config: &EngineConfig,
        deadline: WallDeadline,
        partial_aggregate: Option<pb::PartialAggregateRequest>,
        timings: Option<&QueryTimings>,
    ) -> Result<Option<(FetchedTriple, PushedPartials, bool)>, QueryError> {
        let slices = partition_snapshot(snapshot, self.thresholds.max_parallel_slices);
        if slices.is_empty() {
            // Nothing to fetch: an empty snapshot merges to an empty result
            // identically whether local or distributed.
            return Ok(Some((
                (Vec::new(), FetchStats::default(), Vec::new()),
                PushedPartials::default(),
                false,
            )));
        }

        let encoded_matchers = codec::encode_matchers(matchers);
        let encoded_erasure = codec::encode_erasure(erasure);
        let budgets = encode_budgets(config);
        let tenant_bytes = tenant_hash.0.to_vec();
        let signal_disc = codec::signal_to_u32(signal);
        // One query id for the whole query (ADR-0071 amendment, decision 2): the
        // server-side coordinator mints one capability per query from this id and
        // the absolute deadline, and every slice of the query, including a
        // re-dispatch, carries the same id so the same capability authorizes them
        // all. Derived deterministically from the query's own identity so it is
        // stable across the slices of one fetch without threading a random source
        // through the engine; the value only needs to be a stable 16 bytes the
        // mint and verify sides agree on. `deadline.unix_ns` is the query's
        // absolute deadline (the same one the engine enforces), which the mint
        // uses as the capability expiry.
        let query_id = query_id_bytes(&tenant_bytes, signal_disc, deadline.unix_ns, snapshot);

        let concurrency = self.thresholds.max_parallel_slices.max(1);
        let mut stream = stream::iter(slices.into_iter().enumerate())
            .map(|(index, slice)| {
                let segments = slice.segments.len();
                // Carry the event-time envelope of this slice's pinned segments
                // The worker resolves its interim
                // content-hash resolver over exactly this window instead of the
                // whole timestamp domain, so a self-mapped or dispatched slice
                // no longer pays a whole-history catalog resolve on the query
                // critical path. The envelope is a superset of every pinned
                // segment's own event range by construction, so a resolve
                // bounded to it still finds every pinned content hash (a
                // `Catalog::resolve` over a window returns every segment whose
                // events overlap that window); single-snapshot isolation is
                // preserved exactly.
                let (window_start_ns, window_end_ns) = slice_event_window(&slice.segments);
                let request = pb::FetchRequest {
                    protocol_version: codec::PROTOCOL_VERSION,
                    query_id: query_id.to_vec(),
                    tenant_hash: tenant_bytes.clone(),
                    signal: signal_disc,
                    scope: Some(pb::fetch_request::Scope::Pinned(pb::PinnedScope {
                        segments: slice
                            .segments
                            .iter()
                            .map(codec::encode_segment_identity)
                            .collect(),
                    })),
                    matchers: encoded_matchers.clone(),
                    window_start_ns,
                    window_end_ns,
                    budgets: Some(budgets),
                    deadline_unix_ns: deadline.unix_ns,
                    erasure: encoded_erasure.clone(),
                    trace_context: String::new(),
                    // The Pinned fragment capability (ADR-0071 amendment,
                    // decision 2) is minted per query from this request's
                    // query_id/tenant/signal/deadline and attached at dispatch
                    // time by the server-side SliceFetcher
                    // (RoutingSliceFetcher::mint_capability); the crate-internal
                    // builder leaves the bytes empty. A coordinator-local slice
                    // needs no capability.
                    fragment_capability: Vec::new(),
                    // ADR-0103 aggregation pushdown: `Some` only for an eligible
                    // instant `count_over_time` query (the coordinator's
                    // per-matcher-set decision in `engine::prefetch`), in which
                    // case every slice of this matcher set carries the identical
                    // request so each worker computes a per-series count over
                    // the same reduction window. `None` (every other query) asks
                    // for raw runs, byte-identical to the pre-ADR-0103 builder.
                    // The request is `Copy` (all-scalar fields), so each
                    // per-slice build copies it rather than moving the shared
                    // value out of this `FnMut`.
                    partial_aggregate,
                };
                let fetcher = Arc::clone(&self.fetcher);
                async move {
                    // Read at the first poll: the slice's start.
                    let started = timings.map(QueryTimings::fanout_start);
                    // Records the slice as abandoned if this future is
                    // dropped unfinished; it leaves with the output otherwise.
                    let obligation = SliceObligation::new(timings, index, segments, started);
                    let result = fetcher.fetch_within(request, deadline.instant).await;
                    (obligation, result)
                }
            })
            .buffer_unordered(concurrency);

        // Process slices incrementally as each completes, so the coordinator's
        // budget re-enforcement short-circuits at slice granularity: a hard
        // error or a budget trip returns immediately, dropping `stream`, which
        // stops polling and cancels the in-flight slice futures (they are
        // polled inline by `buffer_unordered`, never `tokio::spawn`ed, so there
        // is nothing to leak). Soft outcomes (a snapshot invalidation or an
        // Unsupported fallback) are recorded and draining continues, so a later
        // hard error still dominates them (precedence: hard > invalidated >
        // unsupported), matching the former collect-then-classify behavior.
        let mut distinct: HashSet<SeriesId> = HashSet::new();
        let mut distinct_hist: HashSet<SeriesId> = HashSet::new();
        let mut per_slice: Vec<Vec<FetchedSeriesSoa>> = Vec::new();
        let mut per_slice_hist: Vec<Vec<FetchedHistogramSeries>> = Vec::new();
        // ADR-0103 collected worker partials, and a HashSet DEDICATED to
        // detecting a duplicate series id across `.partials` entries (possibly
        // from different slices/workers). This is a distinct mechanism from the
        // `distinct`/`distinct_hist` cap-enforcement sets above: a legitimate
        // cap truncation is not a duplicate-series bug, so the two must never
        // share a set. Under decision 1's eligibility gate every series lives on
        // exactly one worker, so a repeat means the gate was violated and the
        // query must fail closed (below), never silently keep one of two values.
        let mut collected_partials: Vec<codec::PartialAggregate> = Vec::new();
        let mut partial_series: HashSet<SeriesId> = HashSet::new();
        let mut pushed_samples: u64 = 0;
        // Running fold of the per-slice accounting snapshots (ADR-0071),
        // combined via the saturating merge so a worker near `u64::MAX` clamps
        // rather than wrapping past the bytes-scanned budget. This is the
        // coordinator's own view for the incremental budget check; each slice
        // is also folded into the live `accounting` handle so the query's
        // reported cost reflects every dispatched fetch even when the query
        // then fails or falls back.
        let mut running = QueryAccountingSnapshot::default();
        let mut stats = FetchStats::default();
        let mut invalidated = false;
        let mut unsupported = false;
        let mut carried_abandoned_spend = false;

        while let Some((obligation, result)) = stream.next().await {
            // Each slice's entry is recorded once its fold is done, before any
            // return below, whatever the slice's outcome (ADR-4802). A slice
            // still in flight when this loop returns is recorded abandoned
            // when `stream` drops its future.
            let mut stamp = SliceStamp::received(obligation);
            // A slice whose FINAL attempt failed carries every attempt's
            // spend on the error (issue #1723); fold it before the error
            // leaves the loop, or the query reports a cost the store never
            // charged.
            let response = match result {
                Ok(response) => response,
                Err(err) => {
                    let err = fold_error_spend(accounting, err);
                    stamp.record_error();
                    return Err(err);
                }
            };
            match response.status {
                pb::status::Code::Ok => {
                    fold_slice(accounting, &mut running, &mut stats, &response);
                    stamp.record(&response);
                    carried_abandoned_spend |= response.carried_abandoned_spend;
                    // Series cap re-enforcement: a lying worker cannot overrun
                    // the query's distinct-series cap. The sample cap is
                    // enforced downstream by the k-way merge, after
                    // cross-segment dedup, which is where a sample total is
                    // meaningful.
                    for fs in &response.scalar {
                        if !distinct.contains(&fs.series_id) && distinct.len() >= config.max_series
                        {
                            return Err(QueryError::TooManySeries {
                                count: distinct.len() + 1,
                                max: config.max_series,
                            });
                        }
                        distinct.insert(fs.series_id);
                    }
                    // The identical distinct-series re-enforcement for histogram
                    // series (ADR-0096 decision 3 step 4): a lying worker cannot
                    // overrun the query's distinct-series cap by streaming
                    // histogram runs any more than scalar ones, and a histogram
                    // series is heavier per series than a scalar one, so the
                    // collection-time memory bound matters at least as much here.
                    // `merge_histogram_soa_runs` re-enforces `max_series` once
                    // more at the final merge (its own `by_series` map is capped
                    // the same way `merge_soa_runs` caps scalars), so this is
                    // defense-in-depth layered on that, not a replacement.
                    for hs in &response.histogram {
                        if !distinct_hist.contains(&hs.series_id)
                            && distinct_hist.len() >= config.max_series
                        {
                            return Err(QueryError::TooManySeries {
                                count: distinct_hist.len() + 1,
                                max: config.max_series,
                            });
                        }
                        distinct_hist.insert(hs.series_id);
                    }
                    // Bytes-scanned cap re-enforcement over the folded total so
                    // far, so a distributed query is bounded as tightly as a
                    // local one even if a worker under-reports its own trip.
                    if let Some(err) =
                        bytes_scanned_exceeded(running.total_s3_bytes(), config.max_bytes_scanned)
                    {
                        return Err(err);
                    }
                    // ADR-0103: fold this slice's worker partials into the
                    // per-fetch collection, hard-erroring on any repeated series
                    // id (across this or any prior slice). Empty for a raw fetch
                    // (`partial_aggregate` was `None`), so this is inert on every
                    // query shape other than an eligible `count_over_time`.
                    for pa in response.partials {
                        if !partial_series.insert(pa.series_id) {
                            return Err(QueryError::DuplicatePushdownSeries {
                                series_id: pa.series_id.to_hex(),
                            });
                        }
                        // Each partial is one series the local fold would
                        // have absorbed, so it counts against `max_series`.
                        if partial_series.len() > config.max_series {
                            return Err(QueryError::TooManySeries {
                                count: config.max_series.saturating_add(1),
                                max: config.max_series,
                            });
                        }
                        collected_partials.push(pa);
                    }
                    // A pushed slice's `samples_returned` is the merged sample
                    // count the local fold would charge for its segments
                    // (issue #4804), so the running sum counts against
                    // `max_samples` as slices land.
                    if partial_aggregate.is_some() {
                        pushed_samples = pushed_samples.saturating_add(response.samples_returned);
                        if pushed_samples > config.max_samples as u64 {
                            return Err(QueryError::TooManySamples {
                                count: config.max_samples.saturating_add(1),
                                max: config.max_samples,
                            });
                        }
                    }
                    per_slice.push(response.scalar);
                    per_slice_hist.push(response.histogram);
                }
                pb::status::Code::SnapshotInvalidated => {
                    // Fold before the re-resolve, for the same reason the
                    // `Unsupported` arm folds before its fallback: a worker
                    // that fetched three of this slice's segments and found the
                    // fourth vanished paid for the three, and the whole query
                    // is about to run again (issue #1723).
                    fold_slice(accounting, &mut running, &mut stats, &response);
                    stamp.record(&response);
                    invalidated = true;
                }
                pb::status::Code::Unsupported => {
                    // Fold the slice's spend before the fallback: the whole
                    // query re-runs locally, so without this the already-paid
                    // remote fetch would be silently dropped from the reported
                    // cost (a histogram-bearing query would pay ~2x, report 1x).
                    fold_slice(accounting, &mut running, &mut stats, &response);
                    stamp.record(&response);
                    unsupported = true;
                }
                pb::status::Code::BudgetExceeded => {
                    // Fold the slice's real spend, then fail with the same
                    // typed error the local path raises. A worker trips
                    // `BudgetExceeded` for either the bytes-scanned cap or a
                    // fetch-layer memory refusal; `budget_exceeded_error`
                    // disambiguates and surfaces each typed.
                    fold_slice(accounting, &mut running, &mut stats, &response);
                    stamp.record(&response);
                    return Err(budget_exceeded_error(
                        running.total_s3_bytes(),
                        config.max_bytes_scanned,
                        &response.status_message,
                    ));
                }
                pb::status::Code::Corrupt => {
                    // ADR-0071 deliverable 3: a worker-reported corruption is a
                    // real defect, terminal and typed. The SliceFetcher never
                    // retries or falls back around it (that would mask the
                    // corruption behind a possibly-clean local read), so it
                    // arrives here directly and fails the query typed. The
                    // spend the worker made before it hit the corruption is
                    // folded first (issue #1723): a failed request is still a
                    // request the store served.
                    fold_slice(accounting, &mut running, &mut stats, &response);
                    stamp.record(&response);
                    return Err(QueryError::Distrib {
                        reason: format!(
                            "slice reported a corrupt segment: {}",
                            response.status_message
                        ),
                    });
                }
                pb::status::Code::Unavailable => {
                    // Terminal only. The RoutingSliceFetcher already
                    // re-dispatched to the next rendezvous worker and then ran
                    // the slice coordinator-local (ADR-0071 deliverable 1);
                    // reaching here means every attempt, local included, was
                    // unavailable. Fail typed, never with a partial merge.
                    //
                    // The accounting on this response is the SUM over those
                    // attempts (issue #1723): each attempt that spent before it
                    // failed reports its spend, and `RoutingSliceFetcher::dispatch`
                    // carries the failed attempts' spend onto the surviving
                    // one. Folding it here is what makes the query's reported
                    // cost the store's real cost when a slice is served three
                    // times and answers none of them.
                    fold_slice(accounting, &mut running, &mut stats, &response);
                    stamp.record(&response);
                    return Err(QueryError::Distrib {
                        reason: format!(
                            "slice unavailable after re-dispatch and local execution: {}",
                            response.status_message
                        ),
                    });
                }
                pb::status::Code::Timeout => {
                    // The worker stopped the slice at the query's deadline, or
                    // refused it because the deadline had already passed. A
                    // re-dispatching fetcher has already re-dispatched one
                    // that arrived before `deadline.instant` (clock skew, see
                    // `SliceFetcher::fetch_within`), so this one is terminal,
                    // and the spend the worker made before it stopped is
                    // folded first (issue #1723).
                    fold_slice(accounting, &mut running, &mut stats, &response);
                    stamp.record(&response);
                    return Err(slice_deadline_exceeded(deadline));
                }
                other => {
                    fold_slice(accounting, &mut running, &mut stats, &response);
                    stamp.record(&response);
                    return Err(QueryError::Distrib {
                        reason: format!("slice returned {other:?}: {}", response.status_message),
                    });
                }
            }
        }

        if invalidated {
            // Map to the same error the local fetch raises for a vanished
            // segment, so `resolve_snapshot_with_retry` handles it identically.
            // Accounting folded above is retained on the live handle: the local
            // path likewise accumulates the cost of a fetch that then hits a
            // NotFound and retries.
            return Err(QueryError::Fetch(FetchError::Store {
                key: "distributed-slice".to_string(),
                source: ravel_object_store::StoreError::NotFound,
            }));
        }
        if unsupported {
            return Ok(None);
        }

        Ok(Some((
            (per_slice, stats, per_slice_hist),
            PushedPartials {
                partials: collected_partials,
                samples: pushed_samples,
            },
            carried_abandoned_spend,
        )))
    }

    /// Partitions the snapshot, dispatches one RLOG-family (Logs, Alerts, Audit)
    /// slice request per slice, and merges the decoded records into the single
    /// cross-segment total order a local multi-segment read produces (#284). The
    /// log sibling of [`fetch`](Self::fetch).
    ///
    /// Returns:
    /// - `Ok(Some(records))` when every slice succeeded: the coordinator-ordered
    ///   record set (no dedup -- see [`merge_log_records`]), bit-identical to a
    ///   local `LogSegmentFetcher` read over the same segments merged under the
    ///   same rule.
    /// - `Ok(None)` for whole-query local fallback: a worker reported
    ///   `Unsupported` (version skew, a worker with no log fetcher wired, matcher
    ///   pushdown, or a resolve-scope slice).
    /// - `Err(QueryError::Fetch(Store { NotFound }))` for a `SnapshotInvalidated`
    ///   slice, so the engine re-resolves and re-dispatches once.
    /// - `Err(..)` for a terminal slice failure or a re-enforced budget overrun.
    ///
    /// This machinery is correct and tested, but no caller in the engine or SQL
    /// layer dispatches a non-Metrics distributed fetch yet
    /// (`fetch_samples_and_histograms_maybe_distributed` only ever passes
    /// `Signal::Metrics`); wiring a real log caller is out of #284's scope.
    #[allow(clippy::too_many_arguments)]
    pub async fn fetch_logs(
        &self,
        tenant_hash: TenantHash,
        signal: Signal,
        snapshot: &Snapshot,
        matchers: &[LabelMatcher],
        erasure: &[ErasurePredicate],
        accounting: &PhaseAccounting,
        config: &EngineConfig,
        deadline: WallDeadline,
    ) -> Result<Option<Vec<LogRecord>>, QueryError> {
        let slices = partition_snapshot(snapshot, self.thresholds.max_parallel_slices);
        if slices.is_empty() {
            // An empty snapshot merges to an empty record set identically whether
            // local or distributed.
            return Ok(Some(Vec::new()));
        }

        let encoded_matchers = codec::encode_matchers(matchers);
        let encoded_erasure = codec::encode_erasure(erasure);
        let budgets = encode_budgets(config);
        let tenant_bytes = tenant_hash.0.to_vec();
        let signal_disc = codec::signal_to_u32(signal);
        let query_id = query_id_bytes(&tenant_bytes, signal_disc, deadline.unix_ns, snapshot);

        let concurrency = self.thresholds.max_parallel_slices.max(1);
        let mut stream = stream::iter(slices)
            .map(|slice| {
                let (window_start_ns, window_end_ns) = slice_event_window(&slice.segments);
                let request = pb::FetchRequest {
                    protocol_version: codec::PROTOCOL_VERSION,
                    query_id: query_id.to_vec(),
                    tenant_hash: tenant_bytes.clone(),
                    signal: signal_disc,
                    scope: Some(pb::fetch_request::Scope::Pinned(pb::PinnedScope {
                        segments: slice
                            .segments
                            .iter()
                            .map(codec::encode_segment_identity)
                            .collect(),
                    })),
                    matchers: encoded_matchers.clone(),
                    window_start_ns,
                    window_end_ns,
                    budgets: Some(budgets),
                    deadline_unix_ns: deadline.unix_ns,
                    erasure: encoded_erasure.clone(),
                    trace_context: String::new(),
                    fragment_capability: Vec::new(),
                    // Pushdown is metrics-only (ADR-0103); a log slice never
                    // carries an aggregate request.
                    partial_aggregate: None,
                };
                let fetcher = Arc::clone(&self.fetcher);
                async move { fetcher.fetch_logs(request).await }
            })
            .buffer_unordered(concurrency);

        // Collect each slice's records into a flat per-slice pool, folding its
        // accounting into the query's aggregate and re-enforcing the
        // bytes-scanned budget over the running total, exactly as the metrics
        // path does. Precedence on soft outcomes matches `fetch`: a later hard
        // error dominates an invalidation, which dominates an Unsupported
        // fallback.
        let mut per_slice: Vec<Vec<LogRecord>> = Vec::new();
        let mut running = QueryAccountingSnapshot::default();
        let mut invalidated = false;
        let mut unsupported = false;

        while let Some(result) = stream.next().await {
            // A slice whose FINAL attempt failed carries every attempt's
            // spend on the error (issue #1723); fold it before the error
            // leaves the loop, or the query reports a cost the store never
            // charged.
            let response = match result {
                Ok(response) => response,
                Err(err) => return Err(fold_error_spend(accounting, err)),
            };
            match response.status {
                pb::status::Code::Ok => {
                    fold_log_slice(accounting, &mut running, &response);
                    if let Some(err) =
                        bytes_scanned_exceeded(running.total_s3_bytes(), config.max_bytes_scanned)
                    {
                        return Err(err);
                    }
                    per_slice.push(response.records);
                }
                pb::status::Code::SnapshotInvalidated => {
                    // Fold before the re-resolve (issue #1723), as the metrics
                    // loop does: a worker that paid for part of the slice and
                    // then found a segment vanished still issued those
                    // requests, and the whole query is about to run again.
                    fold_log_slice(accounting, &mut running, &response);
                    invalidated = true;
                }
                pb::status::Code::Unsupported => {
                    fold_log_slice(accounting, &mut running, &response);
                    unsupported = true;
                }
                pb::status::Code::BudgetExceeded => {
                    fold_log_slice(accounting, &mut running, &response);
                    return Err(budget_exceeded_error(
                        running.total_s3_bytes(),
                        config.max_bytes_scanned,
                        &response.status_message,
                    ));
                }
                pb::status::Code::Corrupt => {
                    // Fold the spend this attempt made before it hit the
                    // corruption (issue #1723).
                    fold_log_slice(accounting, &mut running, &response);
                    return Err(QueryError::Distrib {
                        reason: format!(
                            "slice reported a corrupt segment: {}",
                            response.status_message
                        ),
                    });
                }
                pb::status::Code::Unavailable => {
                    // Folded like the metrics arm (issue #1723). No production
                    // `SliceFetcher` overrides this signal's fetch yet, so the
                    // multi-attempt carry the metrics path gets does not reach
                    // here today; only test doubles exercise this arm.
                    fold_log_slice(accounting, &mut running, &response);
                    return Err(QueryError::Distrib {
                        reason: format!(
                            "slice unavailable after re-dispatch and local execution: {}",
                            response.status_message
                        ),
                    });
                }
                pb::status::Code::Timeout => {
                    // Terminal for the query, as in the metrics loop.
                    fold_log_slice(accounting, &mut running, &response);
                    return Err(slice_deadline_exceeded(deadline));
                }
                other => {
                    fold_log_slice(accounting, &mut running, &response);
                    return Err(QueryError::Distrib {
                        reason: format!("slice returned {other:?}: {}", response.status_message),
                    });
                }
            }
        }

        if invalidated {
            return Err(QueryError::Fetch(FetchError::Store {
                key: "distributed-slice".to_string(),
                source: ravel_object_store::StoreError::NotFound,
            }));
        }
        if unsupported {
            return Ok(None);
        }

        Ok(Some(merge_log_records(per_slice)))
    }

    /// Partitions the snapshot, dispatches one Spans slice request per slice, and
    /// merges the decoded spans into the single cross-segment total order a local
    /// multi-segment read produces (#285). The span sibling of
    /// [`fetch_logs`](Self::fetch_logs).
    ///
    /// Returns:
    /// - `Ok(Some(spans))` when every slice succeeded: the coordinator-ordered
    ///   span set (no dedup -- see [`merge_spans`]), the same multiset a local
    ///   `SpanSegmentFetcher` read over the same segments produces, merged under
    ///   the same total order.
    /// - `Ok(None)` for whole-query local fallback: a worker reported
    ///   `Unsupported` (version skew, a worker with no span fetcher wired,
    ///   matcher pushdown, or a resolve-scope slice).
    /// - `Err(QueryError::Fetch(Store { NotFound }))` for a `SnapshotInvalidated`
    ///   slice, so the engine re-resolves and re-dispatches once.
    /// - `Err(..)` for a terminal slice failure or a re-enforced budget overrun.
    ///
    /// This machinery is correct and tested, but no caller in the engine or SQL
    /// layer dispatches a `Signal::Spans` distributed fetch yet
    /// (`fetch_samples_and_histograms_maybe_distributed` only ever passes
    /// `Signal::Metrics`). The SQL `spans` scan does not call this method
    /// either: its fan-out is `ravel-sql`'s `distributed_rlog` slice-scan plan,
    /// compiled only in `flight-sql` builds and installed through
    /// `SpansTableProvider::with_distributed_scan`, which no shipping caller
    /// does yet. Wiring a real span caller is a later task's scope.
    #[allow(clippy::too_many_arguments)]
    pub async fn fetch_spans(
        &self,
        tenant_hash: TenantHash,
        signal: Signal,
        snapshot: &Snapshot,
        matchers: &[LabelMatcher],
        erasure: &[ErasurePredicate],
        accounting: &PhaseAccounting,
        config: &EngineConfig,
        deadline: WallDeadline,
    ) -> Result<Option<Vec<SpanRow>>, QueryError> {
        let slices = partition_snapshot(snapshot, self.thresholds.max_parallel_slices);
        if slices.is_empty() {
            // An empty snapshot merges to an empty span set identically whether
            // local or distributed.
            return Ok(Some(Vec::new()));
        }

        let encoded_matchers = codec::encode_matchers(matchers);
        let encoded_erasure = codec::encode_erasure(erasure);
        let budgets = encode_budgets(config);
        let tenant_bytes = tenant_hash.0.to_vec();
        let signal_disc = codec::signal_to_u32(signal);
        let query_id = query_id_bytes(&tenant_bytes, signal_disc, deadline.unix_ns, snapshot);

        let concurrency = self.thresholds.max_parallel_slices.max(1);
        let mut stream = stream::iter(slices)
            .map(|slice| {
                let (window_start_ns, window_end_ns) = slice_event_window(&slice.segments);
                let request = pb::FetchRequest {
                    protocol_version: codec::PROTOCOL_VERSION,
                    query_id: query_id.to_vec(),
                    tenant_hash: tenant_bytes.clone(),
                    signal: signal_disc,
                    scope: Some(pb::fetch_request::Scope::Pinned(pb::PinnedScope {
                        segments: slice
                            .segments
                            .iter()
                            .map(codec::encode_segment_identity)
                            .collect(),
                    })),
                    matchers: encoded_matchers.clone(),
                    window_start_ns,
                    window_end_ns,
                    budgets: Some(budgets),
                    deadline_unix_ns: deadline.unix_ns,
                    erasure: encoded_erasure.clone(),
                    trace_context: String::new(),
                    fragment_capability: Vec::new(),
                    // Pushdown is metrics-only (ADR-0103); a span slice never
                    // carries an aggregate request.
                    partial_aggregate: None,
                };
                let fetcher = Arc::clone(&self.fetcher);
                async move { fetcher.fetch_spans(request).await }
            })
            .buffer_unordered(concurrency);

        // Collect each slice's spans into a flat per-slice pool, folding its
        // accounting into the query's aggregate and re-enforcing the
        // bytes-scanned budget over the running total, exactly as the logs path
        // does. Precedence on soft outcomes matches `fetch`: a later hard error
        // dominates an invalidation, which dominates an Unsupported fallback.
        let mut per_slice: Vec<Vec<SpanRow>> = Vec::new();
        let mut running = QueryAccountingSnapshot::default();
        let mut invalidated = false;
        let mut unsupported = false;

        while let Some(result) = stream.next().await {
            // A slice whose FINAL attempt failed carries every attempt's
            // spend on the error (issue #1723); fold it before the error
            // leaves the loop, or the query reports a cost the store never
            // charged.
            let response = match result {
                Ok(response) => response,
                Err(err) => return Err(fold_error_spend(accounting, err)),
            };
            match response.status {
                pb::status::Code::Ok => {
                    fold_span_slice(accounting, &mut running, &response);
                    if let Some(err) =
                        bytes_scanned_exceeded(running.total_s3_bytes(), config.max_bytes_scanned)
                    {
                        return Err(err);
                    }
                    per_slice.push(response.spans);
                }
                pb::status::Code::SnapshotInvalidated => {
                    // Fold before the re-resolve (issue #1723), as the metrics
                    // loop does: a worker that paid for part of the slice and
                    // then found a segment vanished still issued those
                    // requests, and the whole query is about to run again.
                    fold_span_slice(accounting, &mut running, &response);
                    invalidated = true;
                }
                pb::status::Code::Unsupported => {
                    fold_span_slice(accounting, &mut running, &response);
                    unsupported = true;
                }
                pb::status::Code::BudgetExceeded => {
                    fold_span_slice(accounting, &mut running, &response);
                    return Err(budget_exceeded_error(
                        running.total_s3_bytes(),
                        config.max_bytes_scanned,
                        &response.status_message,
                    ));
                }
                pb::status::Code::Corrupt => {
                    // Fold the spend this attempt made before it hit the
                    // corruption (issue #1723).
                    fold_span_slice(accounting, &mut running, &response);
                    return Err(QueryError::Distrib {
                        reason: format!(
                            "slice reported a corrupt segment: {}",
                            response.status_message
                        ),
                    });
                }
                pb::status::Code::Unavailable => {
                    // Folded like the metrics arm (issue #1723). No production
                    // `SliceFetcher` overrides this signal's fetch yet, so the
                    // multi-attempt carry the metrics path gets does not reach
                    // here today; only test doubles exercise this arm.
                    fold_span_slice(accounting, &mut running, &response);
                    return Err(QueryError::Distrib {
                        reason: format!(
                            "slice unavailable after re-dispatch and local execution: {}",
                            response.status_message
                        ),
                    });
                }
                pb::status::Code::Timeout => {
                    // Terminal for the query, as in the metrics loop.
                    fold_span_slice(accounting, &mut running, &response);
                    return Err(slice_deadline_exceeded(deadline));
                }
                other => {
                    fold_span_slice(accounting, &mut running, &response);
                    return Err(QueryError::Distrib {
                        reason: format!("slice returned {other:?}: {}", response.status_message),
                    });
                }
            }
        }

        if invalidated {
            return Err(QueryError::Fetch(FetchError::Store {
                key: "distributed-slice".to_string(),
                source: ravel_object_store::StoreError::NotFound,
            }));
        }
        if unsupported {
            return Ok(None);
        }

        Ok(Some(merge_spans(per_slice)))
    }
}

/// A started metrics slice whose entry is not recorded yet.
struct StartedSlice<'a> {
    timings: &'a QueryTimings,
    index: usize,
    segments: usize,
    start_ns: u64,
}

impl StartedSlice<'_> {
    fn entry(
        &self,
        status: SliceStatus,
        received_ns: u64,
        folded_ns: u64,
        timing: client::SliceTiming,
    ) -> SliceEntry {
        SliceEntry {
            index: u64::try_from(self.index).unwrap_or(u64::MAX),
            segments: u64::try_from(self.segments).unwrap_or(u64::MAX),
            status,
            start_ns: self.start_ns,
            received_ns,
            folded_ns,
            first_frame_ns: timing.first_frame_ns,
            worker: timing.worker,
            report: timing.report,
        }
    }

    /// Records the slice abandoned, with one clock reading as both its
    /// received and folded instants and no transport or worker figure. Runs
    /// in a `Drop`: no await, no I/O, one short lock and one push into a
    /// capped list.
    fn abandon(self) {
        let now = self.timings.fanout_reading();
        let entry = self.entry(
            SliceStatus::Abandoned,
            now,
            now,
            client::SliceTiming::default(),
        );
        self.timings.record_slice(entry);
    }
}

/// One started metrics slice's obligation to record exactly one entry. The
/// slice's future creates it at its first poll and hands it out with its
/// output, where it becomes the slice's [`SliceStamp`]. Dropped while it
/// still holds the slice, because the future was dropped unfinished, it
/// records the slice abandoned. Empty when the query is not timed.
struct SliceObligation<'a> {
    open: Option<StartedSlice<'a>>,
}

impl<'a> SliceObligation<'a> {
    fn new(
        timings: Option<&'a QueryTimings>,
        index: usize,
        segments: usize,
        started: Option<u64>,
    ) -> Self {
        let open = timings
            .zip(started)
            .map(|(timings, start_ns)| StartedSlice {
                timings,
                index,
                segments,
                start_ns,
            });
        SliceObligation { open }
    }
}

impl Drop for SliceObligation<'_> {
    fn drop(&mut self) {
        if let Some(slice) = self.open.take() {
            slice.abandon();
        }
    }
}

/// One metrics slice's coordinator readings from the moment its result is
/// taken until its entry is recorded. Empty when the query is not timed. A
/// stamp dropped before it records (a panic in the fold) records the slice
/// abandoned.
struct SliceStamp<'a> {
    open: Option<(StartedSlice<'a>, u64)>,
}

impl<'a> SliceStamp<'a> {
    /// Takes over the slice from its obligation and reads the clock once:
    /// the slice's result was taken.
    fn received(mut obligation: SliceObligation<'a>) -> Self {
        let open = obligation.open.take().map(|slice| {
            let received_ns = slice.timings.fanout_reading();
            (slice, received_ns)
        });
        SliceStamp { open }
    }

    /// Reads the clock once more, the fold done, and records the slice's
    /// entry under its typed status. A second call records nothing.
    fn record(&mut self, response: &client::SliceResponse) {
        if let Some((slice, _)) = &self.open
            && response.carried_abandoned_spend
        {
            slice.timings.note_retried_slice();
        }
        self.close(
            SliceStatus::Answered(response.status),
            response.timing.clone(),
        );
    }

    /// [`Self::record`] for a slice that ended in a transport or decode
    /// error.
    fn record_error(&mut self) {
        self.close(SliceStatus::Error, client::SliceTiming::default());
    }

    fn close(&mut self, status: SliceStatus, timing: client::SliceTiming) {
        let Some((slice, received_ns)) = self.open.take() else {
            return;
        };
        let folded_ns = slice.timings.fanout_reading();
        let entry = slice.entry(status, received_ns, folded_ns, timing);
        slice.timings.record_slice(entry);
    }
}

impl Drop for SliceStamp<'_> {
    fn drop(&mut self) {
        if let Some((slice, _)) = self.open.take() {
            slice.abandon();
        }
    }
}

/// Folds one answered slice's reported cost into both the query's live
/// accounting handle, its GETs phase by phase
/// ([`PhaseAccounting::merge_worker_slice`]), and the coordinator's running
/// snapshot (the basis for the incremental bytes-scanned check), and sums its
/// `FetchStats` page counters. Both accounting folds saturate, so a
/// worker reporting a counter near `u64::MAX` clamps rather than wrapping.
fn fold_slice(
    live: &PhaseAccounting,
    running: &mut QueryAccountingSnapshot,
    stats: &mut FetchStats,
    response: &client::SliceResponse,
) {
    live.merge_worker_slice(&response.accounting, response.timing.report.as_ref());
    *running = running.saturating_merge(&response.accounting);
    stats.raw_f64_pages = stats
        .raw_f64_pages
        .saturating_add(response.stats.raw_f64_pages);
    stats.raw_f64_bytes = stats
        .raw_f64_bytes
        .saturating_add(response.stats.raw_f64_bytes);
}

/// Folds a FAILED slice's carried spend into the query's live accounting handle
/// and maps the error (issue #1723).
///
/// A slice that fails after the store served it is the case the fold arms above
/// cannot reach: there is no response, only a [`DistribError`], and the cost
/// rides on the error's [`DistribError::Spent`] wrapper. Folding it here, before
/// the error leaves the loop, is what makes the metrics, logs and spans a failed
/// query reports the cost the store really charged.
///
/// What rides there is the spend of the attempts ALREADY ABANDONED, not the
/// spend of the attempt that failed last. An attempt reports its own cost only
/// once its terminal summary is decoded, and a worker streams that summary last,
/// while [`SliceStreamDecoder::push`] checks both decode caps before it stores a
/// frame: so a coordinator byte-cap or frame-cap refusal, and any decode fault
/// before the summary, carry none of what that attempt made the store serve.
/// Closing that is a wire change (accounting ahead of the frames), not a
/// coordinator-side one.
///
/// The spend carries no slice report, so its GETs are unattributed.
///
/// The running snapshot is deliberately not updated: the caller returns
/// immediately, so nothing reads it again.
fn fold_error_spend(live: &PhaseAccounting, err: DistribError) -> QueryError {
    if let Some(spend) = err.spend() {
        live.merge_worker_slice(spend, None);
    }
    distrib_error(err)
}

/// The error a slice that ended `TIMEOUT` fails its query with: the request's
/// own deadline, the one the stop enforced.
fn slice_deadline_exceeded(deadline: WallDeadline) -> QueryError {
    QueryError::DeadlineExceeded {
        deadline: deadline.request,
    }
}

/// Folds one RLOG-family slice's accounting into the query's live handle and the
/// coordinator's running snapshot (the basis for the incremental bytes-scanned
/// check). The log sibling of [`fold_slice`]; a log slice carries no `FetchStats`
/// page counters (a metric-path concept), so there is none to sum.
fn fold_log_slice(
    live: &PhaseAccounting,
    running: &mut QueryAccountingSnapshot,
    response: &SliceLogResponse,
) {
    live.merge_worker_slice(&response.accounting, response.report.as_ref());
    *running = running.saturating_merge(&response.accounting);
}

/// Folds one Spans slice's accounting into the query's live handle and the
/// coordinator's running snapshot (the basis for the incremental bytes-scanned
/// check). The span sibling of [`fold_log_slice`]; a span slice carries no
/// `FetchStats` page counters (a metric-path concept), so there is none to sum.
fn fold_span_slice(
    live: &PhaseAccounting,
    running: &mut QueryAccountingSnapshot,
    response: &SliceSpanResponse,
) {
    live.merge_worker_slice(&response.accounting, response.report.as_ref());
    *running = running.saturating_merge(&response.accounting);
}

/// Renders a worker's `BudgetExceeded` slice status as the typed error the
/// local (single-node) path would raise for the same refusal.
///
/// Two distinct refusals share the one wire code `BudgetExceeded`: a
/// bytes-scanned trip (the query's `max_bytes_scanned` cap, re-enforced here
/// over the folded total) and a fetch-layer memory refusal
/// ([`FetchError::FetchMemoryExhausted`], mapped to `BudgetExceeded` by the
/// worker's `map_*_fetch_error` in `service.rs`). Today's proto `Status`
/// carries only a code and a message, so this disambiguates by re-checking
/// the bytes cap over `folded_bytes` first, then parsing the refusal's own
/// figures back out of `status_message`. A message that matches neither
/// falls back to a generic `Distrib` rather than mislabelling the cause.
/// Parsing rendered text back into figures is a stopgap, not the frozen
/// contract: an additive field on `Status` (the `fragment_capability = 14`
/// precedent in `proto/ravel/queryfrag.proto`) is the durable fix and would
/// let the coordinator read the figures directly instead of round-tripping
/// them through a `Display` string.
///
/// A byte residual -- a worker that refused on a bytes cap while the folded
/// total is still under the query's own budget -- is never a `Distrib`
/// error (issue #1725). It means the binding limit was the WORKER's, not
/// the query's: the worker clamps every wire budget to its own
/// `EngineConfig` (issue #1687 part A), so its refusal is a budget outcome
/// the caller can act on (422), not an availability failure (503). It is
/// surfaced with the worker's own figures rather than the folded ones,
/// because the folded total is by definition under the query's cap here and
/// rendering it against that cap would read as a contradiction.
fn budget_exceeded_error(
    folded_bytes: u64,
    max_bytes_scanned: ByteLimit,
    status_message: &str,
) -> QueryError {
    typed_budget_refusal(folded_bytes, max_bytes_scanned, status_message).unwrap_or(
        QueryError::Distrib {
            reason: format!("slice tripped its budget: {status_message}"),
        },
    )
}

/// The typed refusal behind a `BudgetExceeded` status, or `None` when the
/// refusal's own text matches no known cap.
///
/// Shared by the intra-cluster slice path ([`budget_exceeded_error`]) and the
/// cross-cluster federation path
/// ([`Federation::fetch`](crate::distrib::federation::Federation::fetch)), which
/// differ only in the error each renders for an unrecognised refusal: a
/// coordinator that cannot tell which cap a peer tripped names the peer it
/// could not understand, and the two paths have different peers.
///
/// The coordinator's own folded bytes are checked first, so a fan-out that
/// really did exceed the query's budget reports the query's figures against the
/// query's cap. Only below that does the peer's own refusal decide, and it
/// decides only WHICH cap is reported: whether a `BudgetExceeded` arrived at
/// all is a wire status code, never a message.
pub(crate) fn typed_budget_refusal(
    folded_bytes: u64,
    max_bytes_scanned: ByteLimit,
    status_message: &str,
) -> Option<QueryError> {
    if let Some(err) = bytes_scanned_exceeded(folded_bytes, max_bytes_scanned) {
        return Some(err);
    }
    if let Some(refusal) = parse_fetch_memory_exhausted(status_message) {
        return Some(QueryError::Fetch(FetchError::FetchMemoryExhausted {
            requested: refusal.requested,
            reserved: refusal.reserved,
            limit: refusal.limit,
            cause: refusal.cause,
        }));
    }
    parse_worker_cap_refusal(status_message)
}

/// Reconstructs the typed cap error behind a worker's rendered budget
/// refusal: the exact inverse of the `#[error(..)]` formats on
/// `QueryError::TooManyBytesScanned`, `TooManySeries`, `TooManySamples`, and
/// `TooManySegments`, which is what a worker's `summary_frame` carries as
/// its `BudgetExceeded` status message.
///
/// Same stopgap caveat as [`parse_fetch_memory_exhausted`]: it holds only as
/// long as those four `Display` formats are unchanged, which
/// `worker_cap_refusal_messages_round_trip` pins.
fn parse_worker_cap_refusal(msg: &str) -> Option<QueryError> {
    if let Some(rest) = msg.strip_prefix("query scanned ") {
        let (scanned, max) = rest.split_once(" bytes, exceeding the budget of ")?;
        return Some(QueryError::TooManyBytesScanned {
            scanned: scanned.parse().ok()?,
            max: max.parse().ok()?,
        });
    }
    let rest = msg.strip_prefix("query matched ")?;
    let (count, rest) = rest.split_once(' ')?;
    let count: usize = count.parse().ok()?;
    let (kind, max) = rest.split_once(", exceeding the limit of ")?;
    let max: usize = max.parse().ok()?;
    match kind {
        "series" => Some(QueryError::TooManySeries { count, max }),
        "samples" => Some(QueryError::TooManySamples { count, max }),
        "segments" => Some(QueryError::TooManySegments { count, max }),
        _ => None,
    }
}

/// Reconstructs the budget refusal, class included, from the `Display` text
/// of [`FetchError::FetchMemoryExhausted`]: a `fetch ` prefix over
/// [`ravel_memory::MemoryExhausted`]'s own message, in either of its two
/// forms (the accounted class names `requested`, `reserved` and `limit`; the
/// host-memory class names the available reading, the floor and `requested`,
/// so `reserved` and `limit` read 0 after the round trip, which the HTTP
/// message never shows for that class). Today's proto `Status` carries only
/// a message string, so a worker's memory refusal survives the wire as its
/// rendered text and this is the exact inverse of that `Display` -- a
/// stopgap that holds only as long as `FetchError`, `LogFetchError`, and
/// `SpanFetchError` render `FetchMemoryExhausted` through the one
/// `fetcher::memory_exhausted` helper, which is why
/// `fetch_memory_exhausted_message_round_trips` pins all three, not just
/// this one. An additive `Status` field (the `fragment_capability = 14`
/// precedent in `proto/ravel/queryfrag.proto`) is the durable fix; that
/// proto change is out of scope here. Until then, changing the budget's
/// `Display` or the `fetch` prefix without updating this parser makes that
/// test fail rather than silently degrading the coordinator to a generic
/// error. During a rolling upgrade a worker on the previous build still
/// sends the retired "byte budget" wording; it parses to `None` here and
/// answers 503 as before, which is the pre-change behaviour and accepted
/// until the proto field exists.
fn parse_fetch_memory_exhausted(msg: &str) -> Option<ravel_memory::MemoryExhausted> {
    let rest = msg.strip_prefix("fetch memory exhausted: ")?;
    if let Some(rest) = rest.strip_prefix("requested ") {
        let (requested, rest) = rest.split_once(" bytes, ")?;
        let (reserved, rest) = rest.split_once(" of ")?;
        let limit = rest.strip_suffix(" byte limit already reserved")?;
        return Some(ravel_memory::MemoryExhausted {
            requested: requested.parse().ok()?,
            reserved: reserved.parse().ok()?,
            limit: limit.parse().ok()?,
            cause: ravel_memory::ExhaustionCause::Accounted,
        });
    }
    let rest = rest.strip_prefix("host available memory ")?;
    let (available, rest) = rest.split_once(" bytes is below the ")?;
    let (floor, rest) = rest.split_once(" byte floor (requested ")?;
    let requested = rest.strip_suffix(')')?;
    Some(ravel_memory::MemoryExhausted {
        requested: requested.parse().ok()?,
        reserved: 0,
        limit: 0,
        cause: ravel_memory::ExhaustionCause::HostMemory {
            available: available.parse().ok()?,
            floor: floor.parse().ok()?,
        },
    })
}

/// The stated cross-segment total order for RLOG records (no dedup: see below),
/// and the coordinator merge that reproduces it (#284, ADR-0071 amendment
/// decision 4).
///
/// # The invariant this reproduces
///
/// A distributed Logs/Alerts/Audit fetch must be bit-identical to reading every
/// pinned segment locally with `LogSegmentFetcher` and combining the records
/// under one defined total order. Because ADR-0052 online resharding routes a
/// single stream to different shard indices across generations, a stream's
/// segments can land in different slices; the merge is therefore defined purely
/// on record identity and this total order, never on slice or shard arrival
/// order (mirroring the metrics lane's `merge_soa_runs`, which is order-
/// independent over the flat run pool).
///
/// The **total order** over records is ascending, lexicographic, over the whole
/// record content in a fixed field sequence:
///
/// `(ts_ns, stream_id, stream_attrs, observed_ts_ns, severity_num,
///   severity_text, body, trace_id, span_id, flags, attrs)`
///
/// where `attrs` is compared by the concatenation of each `(key, value)` pair's
/// frozen `canonical_attr_bytes` encoding **in the record's own attribute
/// order** (so `f64` values compare by bit pattern, preserving NaN/-0.0, and two
/// records differing only in attribute order are ordered, not conflated). Every
/// field participates, so the key is a total order: two records with an equal
/// key are byte-identical.
///
/// **No dedup.** Unlike the metrics `(series_id, ts)` dedup, an equal key here
/// (two byte-identical records) is NOT collapsed. `docs/consistency-model.md`
/// ("logs and spans") and ADR-0051 section 5 are explicit that logs/alerts/audit
/// have no query-time dedup: a retry after a lost ack produces byte-identical
/// rows that are legitimately duplicate user data and must stay visible, not
/// silently dropped. The total order above still matters for merge determinism
/// (a stable sort under a total key gives the same output regardless of slice
/// arrival order), it just never doubles as an identity for collapsing records.
///
/// The naive alternative -- concatenating each slice's records in slice arrival
/// order -- is wrong precisely when one stream's segments straddle two slices:
/// it emits one slice's records (some with large `ts`) before another slice's
/// (some with small `ts`), an order the local read never produces. The
/// `sort_by` below is the line that fixes it; replacing this merge with a
/// slice-order concatenation fails the reshard-straddling differential test.
///
/// The merge is order-independent over the flat pool: sorting the flattened
/// multiset of records is a pure function of that multiset, so the per-slice
/// grouping (which differs from the local per-segment grouping) never changes
/// the result -- exactly the property the differential test exercises.
pub(crate) fn merge_log_records(per_slice: Vec<Vec<LogRecord>>) -> Vec<LogRecord> {
    let mut keyed: Vec<(LogOrderKey, LogRecord)> = per_slice
        .into_iter()
        .flatten()
        .map(|record| (log_record_order_key(&record), record))
        .collect();
    // A stable sort on the precomputed full-content key. Equal-key records are
    // byte-identical, but they are NOT collapsed: the consistency model
    // (docs/consistency-model.md, "logs and spans") forbids query-time dedup
    // for logs/alerts/audit, because a retry after a lost ack produces
    // byte-identical rows that are legitimately duplicate USER DATA and must
    // stay visible. Every record in the pool is returned; only the metric path
    // (dedup by (series_id, ts), where duplicates are harmless) dedups.
    keyed.sort_by(|a, b| a.0.cmp(&b.0));
    keyed.into_iter().map(|(_, record)| record).collect()
}

/// The total-order key for one RLOG record (see [`merge_log_records`]). A tuple
/// so `Ord` derives structurally; the trailing `Vec<u8>` is the order-preserving
/// canonical encoding of the record's attributes.
type LogOrderKey = (
    i64,
    [u8; 16],
    Vec<u8>,
    i64,
    u8,
    String,
    String,
    Option<[u8; 16]>,
    Option<[u8; 8]>,
    u32,
    Vec<u8>,
);

pub(crate) fn log_record_order_key(record: &LogRecord) -> LogOrderKey {
    // Encode each attribute pair with the frozen canonical grammar and
    // concatenate in the record's own order. Each single-entry encoding is
    // self-delimiting (leading count 1, then `len(key) key encode_value`), so
    // the concatenation is injective and order-preserving, and `f64` values are
    // compared by `to_bits` (NaN payloads and -0.0 significant).
    let mut attrs_key = Vec::new();
    for pair in &record.attrs {
        attrs_key.extend_from_slice(&canonical_attr_bytes(std::slice::from_ref(pair)));
    }
    (
        record.ts_ns,
        record.stream_id.0,
        record.stream_attrs.clone(),
        record.observed_ts_ns,
        record.severity_num,
        record.severity_text.clone(),
        record.body.clone(),
        record.trace_id,
        record.span_id,
        record.flags,
        attrs_key,
    )
}

/// The stated cross-segment total order for spans (no dedup: see below), and the
/// coordinator merge that reproduces it (#285, ADR-0071 amendment decision 4).
///
/// # The invariant this reproduces
///
/// A distributed Spans fetch must equal, as a multiset under one defined total
/// order, reading every pinned RSPAN segment locally with `SpanSegmentFetcher`
/// and combining the spans under that order. RSPAN sorts records by
/// `(trace_id, start_ts)` within one object, but across objects there is no
/// global order on disk, and ADR-0052 online resharding routes one trace's
/// spans to different shard indices across generations, so a trace's segments
/// can land in different slices. Within a single shard generation a trace's
/// spans land on one shard (`shard_for_span`,
/// `one_trace_lands_in_exactly_one_shard`), but `SpanIngestRouter` carries the
/// same `GenerationSwitch` the log streams do, so a trace whose spans were
/// written on both sides of a reshard activation straddles shards. The merge is
/// therefore defined purely on span identity and this total order, never on
/// slice or shard arrival order (mirroring `merge_log_records` and the metrics
/// lane's `merge_soa_runs`, both order-independent over the flat pool).
///
/// The **total order** over spans is ascending, lexicographic, over the whole
/// span content in a fixed field sequence:
///
/// `(trace_id, span_id, start_ts_ns, end_ts_ns, parent_span_id, name,
///   status_code, status_message, service_name, attrs)`
///
/// where `attrs` is the record's merged `(key, value)` map compared as a
/// `Vec<(String, String)>` (RSPAN canonicalizes it to ascending key order on
/// write, so two reads of the same object compare equal). Every field
/// participates, so the key is a total order: two spans with an equal key are
/// byte-identical.
///
/// **No dedup.** An equal key here (two byte-identical spans) is NOT collapsed.
/// `docs/consistency-model.md` ("logs and spans") and ADR-0051 section 5 are
/// explicit that spans have no query-time dedup: a retry after a lost ack
/// produces byte-identical spans that are legitimately duplicate user data and
/// must stay visible, not silently dropped. The total order above still matters
/// for merge determinism (a stable sort under a total key gives the same output
/// regardless of slice arrival order), it just never doubles as an identity for
/// collapsing spans.
///
/// The naive alternative -- concatenating each slice's spans in slice arrival
/// order -- is wrong precisely when one trace's spans straddle two slices: it
/// emits one slice's spans before another's, an order the local read never
/// produces. The `sort_by` below is the line that fixes it; replacing this merge
/// with a slice-order concatenation fails the reshard-straddling differential
/// test.
///
/// The merge is order-independent over the flat pool: sorting the flattened
/// multiset of spans is a pure function of that multiset, so the per-slice
/// grouping (which differs from the local per-segment grouping) never changes
/// the result -- exactly the property the differential test exercises.
pub(crate) fn merge_spans(per_slice: Vec<Vec<SpanRow>>) -> Vec<SpanRow> {
    let mut spans: Vec<SpanRow> = per_slice.into_iter().flatten().collect();
    // A stable sort under the full-content total-order comparator. Equal-key
    // spans are byte-identical, but they are NOT collapsed: the consistency
    // model (docs/consistency-model.md, "logs and spans") forbids query-time
    // dedup for spans, because a retry after a lost ack produces byte-identical
    // spans that are legitimately duplicate USER DATA and must stay visible.
    // Every span in the pool is returned. `span_cmp` compares borrowed fields in
    // place, so unlike an owned `SpanOrderKey` per span it clones nothing.
    spans.sort_by(span_cmp);
    spans
}

/// The total order over spans (see [`merge_spans`]): a `sort_by` comparator over
/// borrowed fields, in the exact field sequence
/// `(trace_id, span_id, start_ts_ns, end_ts_ns, parent_span_id, name,
/// status_code, status_message, service_name, attrs)`. It compares the same
/// fields, in the same order, as the [`span_order_key`] tuple (whose `Ord`
/// derives structurally), but without allocating an owned key per span: no
/// clones of `name`, `status_message`, `service_name`, or `attrs`. Span
/// attribute values are plain strings, so `attrs` compares directly as a
/// `Vec<(String, String)>` (no canonical byte encoding, unlike the typed log
/// attribute values). `service_name` and `status_message` are `Option<String>`,
/// so `None` orders before `Some`, keeping them distinct from an empty string.
/// `span_cmp_agrees_with_span_order_key` pins the two definitions together so
/// they cannot silently drift.
pub(crate) fn span_cmp(a: &SpanRow, b: &SpanRow) -> std::cmp::Ordering {
    let ra = &a.record;
    let rb = &b.record;
    ra.trace_id
        .cmp(&rb.trace_id)
        .then_with(|| ra.span_id.cmp(&rb.span_id))
        .then_with(|| ra.start_ts_ns.cmp(&rb.start_ts_ns))
        .then_with(|| ra.end_ts_ns.cmp(&rb.end_ts_ns))
        .then_with(|| ra.parent_span_id.cmp(&rb.parent_span_id))
        .then_with(|| ra.name.cmp(&rb.name))
        .then_with(|| ra.status_code.to_u8().cmp(&rb.status_code.to_u8()))
        .then_with(|| ra.status_message.cmp(&rb.status_message))
        .then_with(|| a.service_name.cmp(&b.service_name))
        .then_with(|| ra.attrs.cmp(&rb.attrs))
}

/// The total-order key for one span (see [`merge_spans`]). A tuple so `Ord`
/// derives structurally; span attribute values are plain strings, so the merged
/// `attrs` map is compared directly as a `Vec<(String, String)>` (no canonical
/// byte encoding needed, unlike the typed log attribute values). `service_name`
/// and `status_message` are `Option<String>`, so `None` orders before `Some`,
/// keeping them distinct from an empty string.
///
/// The production merge no longer builds this owned key ([`merge_spans`] sorts
/// with the allocation-free [`span_cmp`]); it stays as the reference definition
/// of the span total order that the coordinator tests assert against directly,
/// so it is compiled only under `cfg(test)`.
#[cfg(test)]
type SpanOrderKey = (
    [u8; 16],
    [u8; 8],
    i64,
    i64,
    Option<[u8; 8]>,
    String,
    u8,
    Option<String>,
    Option<String>,
    Vec<(String, String)>,
);

#[cfg(test)]
pub(crate) fn span_order_key(row: &SpanRow) -> SpanOrderKey {
    let record = &row.record;
    (
        record.trace_id,
        record.span_id,
        record.start_ts_ns,
        record.end_ts_ns,
        record.parent_span_id,
        record.name.clone(),
        record.status_code.to_u8(),
        record.status_message.clone(),
        row.service_name.clone(),
        record.attrs.clone(),
    )
}

/// Maps the query's `Budgets` onto the wire for one slice. `Unlimited`
/// bytes map to `0`, the wire's "no cap" sentinel (a real query never scans
/// zero bytes, so the value is unambiguous).
///
/// Every slice carries the query's FULL `max_bytes_scanned`, not a
/// `1/slice_count` share of it (issue #1725). A share is not a budget: work
/// is skewed across shards, so a slice holding the hot shard trips its
/// share while the query as a whole sits far under the tenant's budget, and
/// the query fails for a cap it never reached. The total is enforced where
/// the total is known: the coordinator re-checks `max_bytes_scanned` over
/// the folded accounting after every slice returns, so a query that really
/// is over budget still fails with `QueryError::TooManyBytesScanned`.
///
/// The cost of that choice is a bounded over-scan: with `slice_count`
/// slices in flight, the workers can collectively scan up to
/// `slice_count * max_bytes_scanned` bytes before the folded check refuses,
/// since each is authorized for the whole budget on its own. The second
/// half of the bound is worker-side (issue #1687 part A): a worker clamps
/// every wire budget to its own `EngineConfig`, so an oversized or absent
/// wire budget can never authorize more work PER SLICE than that worker's
/// operator configured. The clamp is per slice, not per worker: rendezvous
/// routing can place several of one query's slices on the same worker, and
/// each of them is authorized for the full clamped budget independently.
///
/// `max_series`/`max_samples`/`max_segments` are likewise sent whole. For a
/// raw slice the coordinator counts distinct series as results return and
/// its sample fold charges the samples. A slice answering an aggregation
/// pushdown enforces `max_series` and `max_samples` itself at
/// `min(wire, own)`, and the coordinator counts its partials and summed
/// `samples_returned` as slices land.
fn encode_budgets(config: &EngineConfig) -> pb::Budgets {
    pb::Budgets {
        max_series: config.max_series as u64,
        max_samples: config.max_samples as u64,
        max_bytes_scanned: match config.max_bytes_scanned {
            ByteLimit::Bounded(n) => n,
            ByteLimit::Unlimited => 0,
        },
        max_segments: config.max_segments as u64,
    }
}

/// A stable 16-byte query id for one distributed query's fragment capabilities
/// (ADR-0071 amendment, decision 2). Derived from the query's own identity
/// (tenant, signal, absolute deadline, and the pinned segment set) so every
/// slice of one `fetch` call, including a re-dispatch, carries the same id and
/// the same minted capability authorizes them all, without threading a random
/// source through the engine. The value only needs to be a stable 16 bytes the
/// mint and verify sides agree on; the first 16 bytes of a BLAKE3 hash suffice.
fn query_id_bytes(
    tenant_bytes: &[u8],
    signal_disc: u32,
    deadline_unix_ns: i64,
    snapshot: &Snapshot,
) -> [u8; 16] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(tenant_bytes);
    hasher.update(&signal_disc.to_be_bytes());
    hasher.update(&deadline_unix_ns.to_be_bytes());
    for segment in &snapshot.segments {
        hasher.update(&segment.content_hash);
    }
    let digest = hasher.finalize();
    let mut id = [0u8; 16];
    id.copy_from_slice(&digest.as_bytes()[..16]);
    id
}

/// An incremental, bounded decoder for one slice's response frames (issue
/// #1687 part B).
///
/// [`decode_slice_frames`](client::decode_slice_frames) takes the whole frame
/// sequence as a `Vec`, so every caller of it must first hold the entire slice
/// in memory: a remote decides how much the coordinator buffers. This decoder
/// is the same decode, fed one frame at a time, with two caps checked BEFORE
/// the frame is decoded and accumulated:
///
/// * a frame count cap ([`codec::MAX_SLICE_RESPONSE_FRAMES`]), and
/// * an aggregate byte cap ([`codec::slice_byte_cap`]): the fixed
///   [`codec::MAX_SLICE_RESPONSE_BYTES`] ceiling, which no configuration
///   moves. Measured as the protobuf-encoded length of each frame received
///   (wire frame bytes, not S3 bytes and not decoded in-memory size).
///   [`EngineConfig::max_bytes_scanned`] is a store-byte budget enforced
///   elsewhere and does not raise or lower this cap.
///
/// Both caps are PER SLICE. Each in-flight slice decodes through its own
/// decoder carrying the full cap, so what a coordinator can hold at once is the
/// per-slice cap times the number of decoders in flight, and more once decoded.
/// That multiplier is NOT
/// [`partition::DEFAULT_MAX_PARALLEL_SLICES`] alone, on either path: a local
/// fan-out runs `promql_fetch_fanout` selectors at once and each of those runs
/// up to `max_parallel_slices` slices, so the count is their product (64 at the
/// defaults), and a federated query is bounded by neither, since
/// [`federation::Federation::fetch`] spawns one task per configured cluster.
/// `codec::slice_cap_tests::the_documented_fan_out_worst_case_matches_the_constants`
/// pins both figures against the constants.
///
/// Both refusals are a typed [`DistribError::Codec`] naming the exact counts,
/// and [`cap_refusal_error`] maps them to the budget class (HTTP 422), not to
/// the availability class. A caller must stop reading its stream on the first
/// `Err`: the caps bound what has been held only if nothing more is pulled.
pub struct SliceStreamDecoder {
    max_bytes: u64,
    max_frames: usize,
    frames: usize,
    bytes: u64,
    scalar: Vec<FetchedSeriesSoa>,
    histogram: Vec<FetchedHistogramSeries>,
    partials: Vec<codec::PartialAggregate>,
    summary: Option<pb::Summary>,
    first_frame_clock: Option<Arc<dyn MonotonicClock>>,
    first_frame_ns: Option<u64>,
}

impl SliceStreamDecoder {
    /// A decoder whose byte cap is [`codec::slice_byte_cap`] for this
    /// coordinator's config and whose frame cap is
    /// [`codec::MAX_SLICE_RESPONSE_FRAMES`]. Both caps always apply, and
    /// neither varies with `config`: whatever a coordinator sets for
    /// `max_bytes_scanned`, including the `ByteLimit::Unlimited` that both
    /// `EngineConfig::default` and the server's shipped query defaults resolve
    /// to, the byte cap in force is [`codec::MAX_SLICE_RESPONSE_BYTES`].
    pub fn new(config: &EngineConfig) -> Self {
        SliceStreamDecoder {
            max_bytes: codec::slice_byte_cap(config),
            max_frames: codec::MAX_SLICE_RESPONSE_FRAMES,
            frames: 0,
            bytes: 0,
            scalar: Vec::new(),
            histogram: Vec::new(),
            partials: Vec::new(),
            summary: None,
            first_frame_clock: None,
            first_frame_ns: None,
        }
    }

    /// Read `clock` once, at the first frame that passes both caps, and
    /// report the reading as [`client::SliceTiming::first_frame_ns`]. The
    /// coordinator subtracts the slice's start, a reading of the query's
    /// [`crate::QueryTimings`], from it, so `clock` must be the clock those
    /// read: the coordinator engine's monotonic clock. This reading is not
    /// counted in the query's `timerReads`. Without a clock the decoder reads
    /// none and the stamp is `None`.
    pub fn with_first_frame_clock(mut self, clock: Arc<dyn MonotonicClock>) -> Self {
        self.first_frame_clock = Some(clock);
        self
    }

    /// Replace the frame cap with `max_frames`.
    ///
    /// [`codec::MAX_SLICE_RESPONSE_FRAMES`] is sized so no ordinary slice
    /// reaches it, which also makes it impractical to drive a test through the
    /// real constant over a real stream. This is that seam, and it is the only
    /// way the frame cap is varied: the default stays the constant, so a caller
    /// that does not call this is bounded by it.
    pub fn with_max_frames(mut self, max_frames: usize) -> Self {
        self.max_frames = max_frames;
        self
    }

    /// Replace the byte cap with `max_bytes`.
    ///
    /// The same seam as [`with_max_frames`](Self::with_max_frames), for the
    /// same reason: [`codec::MAX_SLICE_RESPONSE_BYTES`] is derived from the
    /// sample budget, so driving a real stream across the real constant costs
    /// more than 200 MB of wire traffic per test. The default stays
    /// [`codec::slice_byte_cap`], so a caller that does not call this is
    /// bounded by the constant.
    pub fn with_max_bytes(mut self, max_bytes: u64) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    /// Wire frame bytes counted so far: the protobuf-encoded length of each
    /// received frame, summed.
    ///
    /// A byte-cap refusal is included in this total, because the cap is checked
    /// after the tripping frame's length is added. A FRAME-cap refusal is not:
    /// [`push`](Self::push) returns on the frame count before it measures the
    /// frame, so after that refusal this reports the bytes of the frames before
    /// it only. Use [`frames_consumed`](Self::frames_consumed), which does
    /// include the tripping frame either way, to count what was received.
    pub fn bytes_consumed(&self) -> u64 {
        self.bytes
    }

    /// Frames received so far, including the one that tripped either cap.
    pub fn frames_consumed(&self) -> usize {
        self.frames
    }

    /// The accounting and page counters of a terminal summary this decoder has
    /// already accepted, or `None` if no summary arrived (issue #1723).
    ///
    /// For a caller that is about to discard the slice: a stream that carried
    /// its summary and then broke, or a decode fault after the summary, still
    /// cost the worker every request the summary reports, and the coordinator
    /// re-dispatches the slice afterwards. Reading this is what keeps that
    /// spend in the query's total instead of charging one attempt for three.
    /// A decoder that errored BEFORE the summary arrived reports `None`: the
    /// worker's spend is genuinely unobservable from here, and a zero is the
    /// honest floor, not a measurement.
    pub fn summary_spend(&self) -> Option<(QueryAccountingSnapshot, FetchStats)> {
        let summary = self.summary.as_ref()?;
        let accounting = summary
            .accounting
            .as_ref()
            .map(|a| codec::decode_accounting(*a))
            .unwrap_or_default();
        Some((
            accounting,
            FetchStats {
                raw_f64_pages: summary.raw_f64_pages,
                raw_f64_bytes: summary.raw_f64_bytes,
                histogram_series_skipped: 0,
            },
        ))
    }

    /// The wire-byte cap this decoder enforces for its slice:
    /// [`codec::slice_byte_cap`], unless a test lowered it through
    /// [`with_max_bytes`](Self::with_max_bytes).
    pub fn byte_cap(&self) -> u64 {
        self.max_bytes
    }

    /// Accept one frame, or refuse the slice.
    ///
    /// Both caps are checked before the frame's payload is decoded or kept, so
    /// a refusal holds one frame more than the cap allows and nothing else.
    /// Every other malformation is the same typed error
    /// [`decode_slice_frames`](client::decode_slice_frames) raises for it.
    pub fn push(&mut self, frame: pb::FetchResponse) -> Result<(), DistribError> {
        self.frames += 1;
        if self.frames > self.max_frames {
            return Err(DistribError::Codec(CodecError::SliceFrameCapExceeded {
                frames: self.frames,
                max: self.max_frames,
            }));
        }
        self.bytes = self.bytes.saturating_add(frame.encoded_len() as u64);
        if self.bytes > self.max_bytes {
            return Err(DistribError::Codec(CodecError::SliceByteCapExceeded {
                bytes: self.bytes,
                max: self.max_bytes,
            }));
        }
        if self.first_frame_ns.is_none()
            && let Some(clock) = &self.first_frame_clock
        {
            self.first_frame_ns = Some(clock.now_nanos());
        }
        match frame.frame {
            Some(pb::fetch_response::Frame::Series(sf)) => {
                self.scalar.extend(codec::decode_series_frame(sf)?);
            }
            Some(pb::fetch_response::Frame::Hist(hf)) => {
                self.histogram.extend(codec::decode_histogram_frame(hf)?);
            }
            Some(pb::fetch_response::Frame::LogRecord(_)) => {
                return Err(DistribError::FrameSignalUnsupported("log-record"));
            }
            Some(pb::fetch_response::Frame::Span(_)) => {
                return Err(DistribError::FrameSignalUnsupported("span"));
            }
            Some(pb::fetch_response::Frame::PartialAggregate(pa)) => {
                self.partials.push(codec::decode_partial_aggregate(pa)?);
            }
            Some(pb::fetch_response::Frame::Summary(s)) => {
                if self.summary.is_some() {
                    return Err(DistribError::MultipleSummaries);
                }
                self.summary = Some(s);
            }
            None => return Err(DistribError::EmptyFrame),
        }
        Ok(())
    }

    /// Fold the accepted frames into the slice response, or fail for the same
    /// reasons [`decode_slice_frames`](client::decode_slice_frames) does: no
    /// terminal summary, a summary with no status, or an unknown status code.
    pub fn finish(self) -> Result<SliceResponse, DistribError> {
        let summary = self.summary.ok_or(DistribError::NoSummary)?;
        let status = summary
            .status
            .ok_or(DistribError::Codec(CodecError::MissingStatus))?;
        let code = codec::decode_status_code(status.code)?;
        let accounting = summary
            .accounting
            .map(codec::decode_accounting)
            .unwrap_or_default();
        Ok(SliceResponse {
            scalar: self.scalar,
            histogram: self.histogram,
            partials: self.partials,
            accounting,
            stats: FetchStats {
                raw_f64_pages: summary.raw_f64_pages,
                raw_f64_bytes: summary.raw_f64_bytes,
                // A metrics slice returns its histogram-kind series as their
                // own frames, so nothing was skipped for a caller to be warned
                // about (the same reasoning as in `decode_slice_frames`).
                histogram_series_skipped: 0,
            },
            series_returned: summary.series_returned,
            samples_returned: summary.samples_returned,
            status: code,
            status_message: status.message,
            carried_abandoned_spend: false,
            timing: client::SliceTiming {
                report: codec::decode_slice_report(summary.slice_report),
                first_frame_ns: self.first_frame_ns,
                worker: None,
            },
        })
    }
}

/// The typed budget refusal behind a [`SliceStreamDecoder`] cap breach, or
/// `None` for any other [`DistribError`].
///
/// A cap breach is a refusal, not an outage: the coordinator declined to hold
/// what a remote offered. Both arms therefore map to the budget class that
/// `http/error.rs` renders as a 422 with its counts intact, never to
/// `QueryError::Distrib`/`Federation`, which are redacted to a retryable 503.
/// Retrying the same query against the same remote cannot succeed, so a 503
/// would invite exactly the retry that cannot help.
///
/// Classification reads through a [`DistribError::Spent`] wrapper (issue
/// #1723): a refused attempt that had already paid for segments is still a
/// refusal, and must keep its 422.
pub(crate) fn cap_refusal_error(err: &DistribError) -> Option<QueryError> {
    match err.unspent() {
        DistribError::Codec(CodecError::SliceByteCapExceeded { bytes, max }) => {
            Some(QueryError::TooManySliceBytes {
                bytes: *bytes,
                max: *max,
            })
        }
        DistribError::Codec(CodecError::SliceFrameCapExceeded { frames, max }) => {
            Some(QueryError::TooManySliceFrames {
                frames: *frames,
                max: *max,
            })
        }
        _ => None,
    }
}

fn distrib_error(err: DistribError) -> QueryError {
    // A decoder cap breach keeps its budget class end to end (issue #1687
    // part B); everything else is an outage or a framing fault from the
    // client's view.
    if let Some(refusal) = cap_refusal_error(&err) {
        return refusal;
    }
    QueryError::Distrib {
        reason: err.to_string(),
    }
}

/// Issue #1687 part B: the private funnel every intra-cluster slice error
/// passes through, and the decoder that feeds it.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod slice_cap_tests {
    use super::*;

    fn series_frame(id: u8, samples: usize) -> pb::FetchResponse {
        pb::FetchResponse {
            frame: Some(pb::fetch_response::Frame::Series(pb::SeriesFrame {
                temporality: pb::Temporality::Cumulative as i32,
                series_id: vec![id; 16],
                labels: vec![pb::Label {
                    name: "__name__".to_string(),
                    value: "x".to_string(),
                }],
                runs: vec![pb::Run {
                    ts_delta: vec![1i64; samples],
                    value_bits: vec![1u64; samples],
                    ..Default::default()
                }],
            })),
        }
    }

    /// The frame cap fires on the first frame past it, and the error names the
    /// exact counts.
    #[test]
    fn frame_cap_refuses_at_the_cap_with_exact_counts() {
        let mut decoder = SliceStreamDecoder::new(&EngineConfig::default()).with_max_frames(3);
        for i in 0..3u8 {
            decoder
                .push(series_frame(i, 1))
                .expect("a frame inside the cap is accepted");
        }
        let err = decoder
            .push(series_frame(3, 1))
            .expect_err("the fourth frame is past a cap of three");
        assert!(
            matches!(
                err,
                DistribError::Codec(CodecError::SliceFrameCapExceeded { frames: 4, max: 3 })
            ),
            "got {err:?}"
        );
    }

    /// The byte cap is measured in wire frame bytes and reports what was
    /// actually accepted. Driven through the [`SliceStreamDecoder::with_max_bytes`]
    /// test seam: the cap a real coordinator enforces is
    /// [`codec::MAX_SLICE_RESPONSE_BYTES`], which
    /// `super::super::codec::slice_cap_tests` drives at its real value.
    #[test]
    fn byte_cap_refuses_and_reports_bytes_consumed() {
        let mut decoder = SliceStreamDecoder::new(&EngineConfig::default()).with_max_bytes(64);
        assert_eq!(
            decoder.byte_cap(),
            64,
            "the lowered cap is the one in force"
        );
        let err = decoder
            .push(series_frame(0, 64))
            .expect_err("one frame of 64 samples is already past a 64-byte cap");
        match err {
            DistribError::Codec(CodecError::SliceByteCapExceeded { bytes, max }) => {
                assert_eq!(max, 64);
                assert_eq!(
                    bytes,
                    decoder.bytes_consumed(),
                    "the error's byte count is what the decoder reports consuming"
                );
                assert!(bytes > 64);
            }
            other => panic!("expected a byte-cap refusal, got {other:?}"),
        }
        assert_eq!(decoder.frames_consumed(), 1);
    }

    /// A coordinator that configured no byte budget still decodes under the
    /// fixed per-slice ceiling: `ByteLimit::Unlimited` opts out of the
    /// store-bytes budget, and this cap was never its to opt out of. Ordinary
    /// traffic is far below it, so the frames below are accepted.
    #[test]
    fn a_stock_config_decodes_under_the_absolute_byte_cap() {
        let mut decoder = SliceStreamDecoder::new(&EngineConfig::default());
        assert_eq!(decoder.byte_cap(), codec::MAX_SLICE_RESPONSE_BYTES);
        for i in 0..8u8 {
            decoder
                .push(series_frame(i, 4096))
                .expect("an ordinary slice is far below the absolute cap");
        }
        assert_eq!(decoder.bytes_consumed(), 8 * 36_912);
    }

    /// The cap the decoder enforces is the fixed ceiling, whatever
    /// `max_bytes_scanned` says. A store-byte budget below the ceiling does not
    /// become a wire-byte cap: the two count different things, so a slice that
    /// scanned inside its budget must not be refused for carrying more response
    /// bytes than that same number.
    #[test]
    fn no_configured_budget_moves_the_decoder_cap() {
        for limit in [
            ByteLimit::Unlimited,
            ByteLimit::Bounded(4_096),
            ByteLimit::Bounded(1 << 20),
            ByteLimit::Bounded(codec::MAX_SLICE_RESPONSE_BYTES),
            ByteLimit::Bounded(1u64 << 30),
        ] {
            let config = EngineConfig {
                max_bytes_scanned: limit,
                ..EngineConfig::default()
            };
            assert_eq!(
                SliceStreamDecoder::new(&config).byte_cap(),
                codec::MAX_SLICE_RESPONSE_BYTES,
                "a {limit:?} store-byte budget left the wire cap at the ceiling"
            );
        }
    }

    /// The funnel: a cap breach becomes a budget refusal that keeps its counts,
    /// never the redacted `QueryError::Distrib` every other slice failure
    /// becomes. This is what makes a cap breach a 422 and not a 503.
    #[test]
    fn distrib_error_keeps_a_cap_breach_in_the_budget_class() {
        let frames = distrib_error(DistribError::Codec(CodecError::SliceFrameCapExceeded {
            frames: 7,
            max: 6,
        }));
        assert!(
            matches!(frames, QueryError::TooManySliceFrames { frames: 7, max: 6 }),
            "got {frames:?}"
        );

        let bytes = distrib_error(DistribError::Codec(CodecError::SliceByteCapExceeded {
            bytes: 90,
            max: 80,
        }));
        assert!(
            matches!(bytes, QueryError::TooManySliceBytes { bytes: 90, max: 80 }),
            "got {bytes:?}"
        );

        // Anything else keeps the availability class it had.
        let other = distrib_error(DistribError::NoSummary);
        assert!(matches!(other, QueryError::Distrib { .. }), "got {other:?}");
    }
}
