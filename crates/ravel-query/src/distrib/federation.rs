//! Cross-cluster federation fan-out (ADR-0071 Resolve scope).
//!
//! Intra-cluster distribution ([`Distributed`](crate::distrib::Distributed))
//! resolves ONE pinned snapshot and fans its segments out to workers in the
//! same cluster. Federation is the other half of ADR-0071's read fan-out: the
//! coordinator sends the query's matchers and window to each configured remote
//! cluster, and every remote resolves *its own* snapshot, enforces *its own*
//! admission/limits/erasure through its ordinary query path, and returns
//! decoded series. The coordinator folds those series into the same flat merge
//! pool the local fetch produces, so a federated result is the union of what
//! each cluster computes locally, and "distribution changes where bytes are
//! fetched, never what the query computes" holds across cluster boundaries too.
//!
//! # Trust boundary
//!
//! A [`RemoteCluster`]'s [`SliceFetcher`] carries the *operator-configured*
//! credential for that remote, baked in at construction. The federation seam
//! never sees a client credential and has no way to forward one: the remote
//! authenticates the request as an ordinary tenant credential and resolves the
//! tenant from *its own* auth, never from the wire. This is structural, not a
//! runtime check -- there is no client-credential parameter to misuse here.
//!
//! That credential authorizes exactly one tenant's data on the remote, so it
//! belongs to exactly one LOCAL tenant. [`RemoteCluster::tenant`] names that
//! local tenant and [`Federation::fetch`] dials a remote only for it: a query
//! from any other local tenant selects no remote, presents no credential, and
//! receives no remote series. Without that mapping, one process credential is
//! shared by every local tenant a coordinator serves, and each of them reads the
//! remote tenant's data. A local tenant with no mapped remote is answered from
//! local data alone; it is not marked partial, because a remote it holds no
//! credential for is outside its query, not missing from it.
//!
//! `tenant: None` (an unkeyed remote) still serves every local tenant. It is the
//! shape of every deployment predating the mapping, and `ravel-server` refuses
//! it at startup on a coordinator that can resolve more than one local tenant,
//! which includes one whose durable sys/auth bearer tokens can onboard a tenant
//! without a restart (a keyed bucket in all, gateway or query mode).
//!
//! # Availability
//!
//! Each remote is dispatched under a per-cluster soft timeout. A remote that
//! times out or reports itself unavailable is treated as unavailable. With
//! `skip_unavailable = false` (the default) that fails the whole query typed
//! ([`QueryError::Federation`]); with `skip_unavailable = true` the query
//! continues, records the skipped cluster's name in the Prometheus-compatible
//! `warnings`, and marks the coverage partial. A budget overrun is never
//! skippable: the coordinator re-enforces `max_bytes_scanned` over the folded
//! remote spend and fails typed regardless of `skip_unavailable`, because a
//! budget cap is a correctness bound, not an availability property.
//!
//! A remote that answers `BudgetExceeded` is refusing, not failing. It kept
//! the query inside its own configured caps (a wire-budget clamp, or the
//! `max_series`/`max_samples` a resolve-scope slice enforces over its own
//! result), so the coordinator renders it as the same typed 422 refusal a
//! local cap trip raises, never as the retryable
//! [`QueryError::Federation`]/503 an unreachable remote raises. The two are
//! told apart by the wire status code, which only a remote that answered can
//! set at all, never by the text it sent.
//!
//! One `BudgetExceeded` is NOT a cap refusal: a remote out of fetch memory
//! reports the same status, and `typed_budget_refusal` turns it back into the
//! remote's own memory refusal, which answers 422 with the budget's message
//! (ADR-2633 section 5), exactly as on the intra-cluster path. It is still
//! backpressure rather than a verdict on the query: the same slice can
//! succeed once the remote has room.
//!
//! Every request carries the query's own deadline, and a remote stops
//! reading for the query when it passes on the remote's clock. A remote that
//! answers `TIMEOUT` after this coordinator's own deadline has passed fails
//! the query with [`QueryError::DeadlineExceeded`] whatever
//! `skip_unavailable` says. One that answers `TIMEOUT` earlier is clock skew
//! between the two clusters: it goes through the unavailable path, so it is
//! skipped under `skip_unavailable` and fails the query as unavailable
//! otherwise.
//!
//! # Merge semantics and the cross-cluster tie-break limitation
//!
//! Federated runs join the same k-way merge the local fetch feeds, keyed by
//! `(series_id, ts, temporality)`. A cumulative and a delta sample at one
//! timestamp are both kept, so below `(series_id, ts)` stands for samples of
//! one temporality. Within one cluster, two samples at the same
//! `(series_id, ts)` resolve under the deterministic total order in
//! `serves_over` (`created_unix_ns`, `writer_epoch`, `writer_seq`, in-page
//! index) -- a globally meaningful order because those provenance fields are
//! assigned by one cluster's writers.
//!
//! Across clusters that order is NOT globally meaningful: two clusters assign
//! `writer_epoch`/`writer_seq` independently, so if the same `(series_id, ts)`
//! is present in two clusters with different values, which one wins is decided
//! by provenance fields that are only comparable within a cluster. Federation
//! therefore assumes each cluster owns a DISJOINT slice of series identity (the
//! intended cross-cluster deployment: one tenant's data lives in exactly one
//! cluster, or clusters hold non-overlapping series). When that holds, every
//! `(series_id, ts)` comes from exactly one cluster and the tie-break never
//! fires across the boundary. When it does not hold, the result is still
//! deterministic for a fixed set of inputs but the choice of winner between two
//! clusters' conflicting samples is unspecified. This is a known limitation of
//! ADR-0071 wave 5, documented in docs/query-engine.md; a globally meaningful
//! cross-cluster ordering is out of scope here.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use ravel_promql::LabelMatcher;
use ravel_proto::queryfrag::v1 as pb;
use ravel_types::accounting::QueryAccountingSnapshot;
use ravel_types::{SeriesId, Signal, TenantHash};

use crate::config::EngineConfig;
use crate::distrib::client::{DistribError, SliceFetcher, SliceResponse};
use crate::distrib::{WallDeadline, codec, encode_budgets, typed_budget_refusal};
use crate::engine::bytes_scanned_exceeded;
use crate::erasure::ErasurePredicate;
use crate::error::QueryError;
use crate::fetcher::{FetchStats, FetchedHistogramSeries, FetchedSeriesSoa};
use crate::phase_accounting::PhaseAccounting;

/// The default per-remote soft timeout. A remote that has not answered within
/// this bound is treated as unavailable (skipped or fatal per
/// `skip_unavailable`). Chosen to be generous relative to a healthy
/// cross-cluster round trip but well under a typical query deadline, so a
/// wedged remote never dominates the query's own bound.
pub const DEFAULT_REMOTE_SOFT_TIMEOUT: Duration = Duration::from_secs(10);

/// One operator-configured remote cluster to federate reads into.
///
/// The `fetcher` carries this remote's credential (see the module trust-boundary
/// note); the federation seam only dispatches through it.
pub struct RemoteCluster {
    /// The operator-assigned cluster name. This is the identity reported in the
    /// `warnings` field when the cluster is skipped, so it must be stable and
    /// operator-recognizable. Remotes never appear in query text.
    pub name: String,
    /// The credentialed slice fetcher for this remote.
    pub fetcher: Arc<dyn SliceFetcher>,
    /// The single local tenant whose queries fan out to this remote. `fetcher`
    /// carries one credential, so it authorizes one remote tenant's data; this
    /// is the local tenant that data belongs to. [`Federation::fetch`] dials
    /// this remote only for that tenant, so a query from any other local tenant
    /// costs nothing here and receives nothing.
    ///
    /// `None` means the remote is unkeyed and serves every local tenant. That is
    /// the pre-mapping shape, and it is safe only on a coordinator that runs
    /// queries for at most one local tenant; `ravel-server` refuses an unkeyed
    /// remote on a multi-tenant coordinator at startup
    /// (`ensure_federation_tenant_mapping`), and a keyed bucket with durable
    /// sys/auth bearer tokens counts as multi-tenant there. This variant exists
    /// so a single-tenant deployment on an unkeyed bucket that never wrote a
    /// mapping keeps working unchanged, not as a wildcard to reach for.
    pub tenant: Option<TenantHash>,
    /// When true, an unavailable/timed-out remote is skipped (with a warning)
    /// rather than failing the query. Defaults to false at the config layer.
    pub skip_unavailable: bool,
    /// Per-remote soft timeout. Exceeding it marks the remote unavailable.
    pub soft_timeout: Duration,
}

/// The joined result of one spawned remote-dispatch task: the inner
/// `Result` is the fetch outcome, the outer the soft-timeout verdict.
type Joined = Result<Result<SliceResponse, DistribError>, tokio::time::error::Elapsed>;

/// Owns the spawned remote-dispatch tasks and aborts any still running when the
/// fan-out returns early (a fatal remote, a tripped budget, or this future being
/// cancelled). Dropping a bare `JoinHandle` only *detaches* its task, which
/// would leave in-flight remote fetches running against a query that has already
/// failed; aborting stops them. Aborting an already-finished handle is a no-op,
/// so aborting the whole set on drop is safe even after every task was joined.
struct DispatchGuard {
    handles: Vec<tokio::task::JoinHandle<Joined>>,
}

impl Drop for DispatchGuard {
    fn drop(&mut self) {
        for handle in &self.handles {
            handle.abort();
        }
    }
}

/// The federation execution context: the set of remote clusters to fan a
/// federated read out to. Held in an `Option` on the engine; `None` (the
/// default) means no federation and a fully cluster-local query.
pub struct Federation {
    remotes: Vec<RemoteCluster>,
}

/// The result of fanning one query's matchers/window out to every remote.
///
/// `series` is one decoded run-list per contributing remote, in the exact
/// [`FetchedSeriesSoa`] shape the local fetch produces, so the engine unions
/// them into its flat merge pool with no special-casing. `warnings` and
/// `skipped` carry the Prometheus-compatible partial-coverage signal.
#[derive(Debug, Default)]
pub struct FederationOutcome {
    /// Decoded scalar series from every healthy remote, one inner `Vec` per
    /// remote. The engine flattens these into its merge pool.
    pub series: Vec<Vec<FetchedSeriesSoa>>,
    /// Decoded native-histogram series from every healthy remote, one inner
    /// `Vec` per remote (ADR-0096 decision 3 step 4). The engine keys these by
    /// `LabelSet` into its histogram pool alongside the local runs. Federation
    /// assumes disjoint series identity across clusters (see the module doc
    /// above); on a same-label collision the remote series is dropped in favor
    /// of whichever insert wins, unlike the scalar pool, which unions samples
    /// under a shared `SeriesId` instead of picking a winner between whole
    /// series.
    pub histogram: Vec<Vec<FetchedHistogramSeries>>,
    /// Summed remote `FetchStats` page counters, folded into the query's stats.
    pub stats: FetchStats,
    /// Human-readable warnings (one per skipped cluster), surfaced in the
    /// PromQL response's `warnings` field.
    pub warnings: Vec<String>,
    /// Names of clusters that were skipped because they were unavailable.
    pub skipped: Vec<String>,
    /// True when at least one configured remote was skipped, so the query's
    /// coverage is partial.
    pub partial: bool,
    /// True when at least one remote answered and its reported spend was
    /// folded into the query's accounting: a healthy remote, or one that
    /// answered `TIMEOUT` before this coordinator's deadline and was then
    /// skipped. False when no remote was dialed or none answered.
    pub spend_folded: bool,
}

impl Federation {
    /// Builds a federation context over a set of remote clusters.
    pub fn new(remotes: Vec<RemoteCluster>) -> Self {
        Federation { remotes }
    }

    /// The remotes `tenant_hash` fans out to: those mapped to exactly this
    /// local tenant, plus any unkeyed remote (see [`RemoteCluster::tenant`]).
    /// This is the single place the local-tenant-to-remote-credential mapping is
    /// applied, so [`Self::fetch`] and every caller asking "does this tenant
    /// federate at all" agree by construction.
    pub fn remotes_for(&self, tenant_hash: TenantHash) -> impl Iterator<Item = &RemoteCluster> {
        self.remotes
            .iter()
            .filter(move |r| r.tenant.is_none_or(|t| t == tenant_hash))
    }

    /// Whether `tenant_hash` reaches any remote at all. A federation context is
    /// installed process-wide, but a local tenant with no mapped remote runs a
    /// fully local query; callers that would otherwise say "this query is
    /// federated" ask here instead of testing for the context's presence.
    pub fn has_remotes_for(&self, tenant_hash: TenantHash) -> bool {
        self.remotes_for(tenant_hash).next().is_some()
    }

    /// Fans the query's matchers and window out to every remote under its soft
    /// timeout, folding each healthy remote's series and cost into the result.
    ///
    /// Returns [`FederationOutcome`] on success (possibly with skipped clusters
    /// recorded in `warnings`/`skipped`), or a typed [`QueryError`]:
    /// - [`QueryError::Federation`] when a remote is unavailable/timed-out and
    ///   its `skip_unavailable` is false.
    /// - [`QueryError::TooManyBytesScanned`] when the folded remote spend trips
    ///   the coordinator's `max_bytes_scanned` (never skippable).
    /// - [`QueryError::TooManySeries`] when the combined remote series overrun
    ///   the distinct-series cap.
    /// - the typed cap error a remote reported for its OWN caps
    ///   (`TooManyBytesScanned`/`TooManySeries`/`TooManySamples`/
    ///   `TooManySegments`) when it refused under this coordinator's budget,
    ///   so a remote-side refusal renders 422 rather than a retryable 503.
    /// - [`QueryError::DeadlineExceeded`] when a remote answered `TIMEOUT` and
    ///   `deadline.instant` has passed on this coordinator, regardless of
    ///   `skip_unavailable`, carrying `deadline.request`. A `TIMEOUT` before
    ///   `deadline.instant` is the remote's clock running ahead, and is
    ///   handled like an unavailable remote.
    ///
    /// `deadline.unix_ns` is the query's absolute deadline, carried on every
    /// Resolve request so a remote stops reading for the query when the query
    /// itself stops.
    ///
    /// The `accounting` handle is folded with the reported cost of every
    /// remote that answers `Ok`, `BudgetExceeded` or `Timeout` (saturating),
    /// its GETs phase by phase ([`PhaseAccounting::merge_worker_slice`]), so
    /// the query's reported total reflects federated fetches even when the
    /// query then fails.
    ///
    /// Every parameter is taken **by value**, not by reference. A named
    /// `async fn` that holds a borrow across its inner `async_trait`
    /// [`SliceFetcher`] await yields a future that is `Send` only for a fixed
    /// lifetime, not higher-ranked over all of them, which fails axum's
    /// `Handler` blanket-impl `Send` bound at the router call site upstream.
    /// `PhaseAccounting` is `Arc`-backed so an owned clone still folds into the
    /// same shared handle, and `EngineConfig` is `Copy`.
    #[allow(clippy::too_many_arguments)]
    pub async fn fetch(
        &self,
        tenant_hash: TenantHash,
        signal: Signal,
        matchers: Vec<LabelMatcher>,
        erasure: Vec<ErasurePredicate>,
        window_start_ns: i64,
        window_end_ns: i64,
        min_commit_tokens: Vec<String>,
        accounting: PhaseAccounting,
        config: EngineConfig,
        deadline: WallDeadline,
    ) -> Result<FederationOutcome, QueryError> {
        let mut outcome = FederationOutcome::default();
        // Only the remotes mapped to THIS local tenant. A remote's fetcher
        // carries one operator credential, which authorizes one tenant's data on
        // that remote; dialing it for a different local tenant would hand that
        // tenant another tenant's series. Filtering before dispatch (rather than
        // testing the response) means an unmapped local tenant presents no
        // credential, issues no request, and pays no cost.
        let remotes: Vec<&RemoteCluster> = self.remotes_for(tenant_hash).collect();
        if remotes.is_empty() {
            return Ok(outcome);
        }

        let encoded_matchers = codec::encode_matchers(&matchers);
        let encoded_erasure = codec::encode_erasure(&erasure);
        // Not a slice fan-out: each remote cluster resolves its own snapshot
        // and enforces its own admission independently (ADR-0071), so its
        // request carries the tenant's whole byte budget. That is the same
        // budget a local slice now carries (issue #1725); the remote clamps
        // it to its own `EngineConfig` on arrival, as a local worker does.
        let budgets = encode_budgets(&config);
        let tenant_bytes = tenant_hash.0.to_vec();
        let signal_disc = codec::signal_to_u32(signal);

        // Dispatch one Resolve-scope request per remote on its own spawned task,
        // each under its own soft timeout, then join them. Fan-out is narrow
        // (one request per configured cluster, not one per segment), so a task
        // per remote is cheap.
        //
        // Why `tokio::spawn` and not a `buffer_unordered` stream: the
        // `async_trait` `SliceFetcher::fetch` future carries a borrow-derived
        // lifetime, and holding it inside a stream across `stream.next().await`
        // couples THIS future to that fixed lifetime, so it is `Send` for one
        // lifetime rather than higher-ranked over all of them -- which fails
        // axum's `Handler` blanket-impl `Send` bound at the router call site
        // upstream. Each spawned task is an independent `'static + Send` future
        // (it owns its `Arc`-cloned fetcher and request), so this future only
        // ever holds `JoinHandle`s across an await, and the lifetime-bearing
        // fetch future stays encapsulated in the task.
        let mut guard = DispatchGuard {
            handles: Vec::with_capacity(remotes.len()),
        };
        // Metadata parallel to `guard.handles` by index: the tasks own their
        // request/fetcher, so the lifetime-bearing fetch future stays inside the
        // task and this future only ever holds `JoinHandle`s across an await.
        let mut meta: Vec<(String, bool, Duration)> = Vec::with_capacity(remotes.len());
        for remote in remotes {
            let name = remote.name.clone();
            let skip_unavailable = remote.skip_unavailable;
            let timeout = remote.soft_timeout;
            let fetcher = Arc::clone(&remote.fetcher);
            let request = pb::FetchRequest {
                protocol_version: codec::PROTOCOL_VERSION,
                query_id: Vec::new(),
                tenant_hash: tenant_bytes.clone(),
                signal: signal_disc,
                scope: Some(pb::fetch_request::Scope::Resolve(pb::ResolveScope {
                    min_commit_token: min_commit_tokens.clone(),
                })),
                matchers: encoded_matchers.clone(),
                window_start_ns,
                window_end_ns,
                budgets: Some(budgets),
                // The query's own deadline, so the remote stops reading for
                // it when the query stops (ADR-1133 bounded readers).
                deadline_unix_ns: deadline.unix_ns,
                erasure: encoded_erasure.clone(),
                trace_context: String::new(),
                // A Resolve (federation) request carries no fragment capability
                // (ADR-0071 amendment, decision 2): it authenticates through an
                // ordinary tenant credential on the remote, never a capability.
                fragment_capability: Vec::new(),
                // A federated query is unconditionally ineligible for
                // aggregation pushdown (ADR-0103 decision 1(a)): a remote's
                // local partial cannot be complete for a series the local
                // cluster may also hold runs of.
                partial_aggregate: None,
            };
            let handle =
                tokio::spawn(
                    async move { tokio::time::timeout(timeout, fetcher.fetch(request)).await },
                );
            guard.handles.push(handle);
            meta.push((name, skip_unavailable, timeout));
        }

        let mut distinct: HashSet<SeriesId> = HashSet::new();
        let mut distinct_hist: HashSet<SeriesId> = HashSet::new();
        let mut running = QueryAccountingSnapshot::default();

        for (i, (name, skip_unavailable, timeout)) in meta.into_iter().enumerate() {
            // Join the spawned task by unique index. A `JoinError` means the
            // task panicked (or was aborted): a panic is a coordinator-side bug,
            // not a remote availability signal, so it fails the query typed
            // regardless of `skip_unavailable` -- never silently dropped. On any
            // early return below, `guard` drops and aborts the tasks not yet
            // joined, so a failed query leaves no remote fetch running.
            // Bind the awaited value on its own statement so the `&mut` borrow
            // of `guard.handles` ends here: a later early return in this arm
            // must be free to drop (and thus abort) `guard`.
            let joined = (&mut guard.handles[i]).await;
            let dispatched = match joined {
                Ok(dispatched) => dispatched,
                Err(join_err) => {
                    return Err(QueryError::Federation {
                        cluster: name.clone(),
                        reason: format!("federation dispatch task failed: {join_err}"),
                    });
                }
            };

            // Timeout: the future never resolved within the soft bound. Treat
            // as unavailable.
            let result = match dispatched {
                Ok(result) => result,
                Err(_elapsed) => {
                    handle_unavailable(
                        &name,
                        skip_unavailable,
                        format!("soft timeout of {timeout:?} elapsed"),
                        &mut outcome,
                    )?;
                    continue;
                }
            };

            // Transport failure: the remote is unreachable/crashed. Unavailable.
            // A framing/codec fault is NOT unavailability -- the remote answered
            // with a malformed frame, which is corruption, so it is a hard typed
            // error that no `skip_unavailable` masks (trust boundary: a remote's
            // frames get the same decode validation as intra-cluster frames).
            let response = match result {
                Ok(response) => response,
                Err(DistribError::Transport(msg)) => {
                    handle_unavailable(
                        &name,
                        skip_unavailable,
                        format!("transport failed: {msg}"),
                        &mut outcome,
                    )?;
                    continue;
                }
                Err(err) => {
                    // A decoder cap breach (issue #1687 part B) is this
                    // coordinator refusing to hold what the remote streamed,
                    // not the remote answering badly: it keeps its budget class
                    // and its counts, exactly as the `BudgetExceeded` arm below
                    // keeps a remote's own refusal typed, instead of taking the
                    // `Federation` redaction to a retryable 503.
                    if let Some(refusal) = crate::distrib::cap_refusal_error(&err) {
                        return Err(refusal);
                    }
                    return Err(QueryError::Federation {
                        cluster: name.clone(),
                        reason: format!("remote returned a malformed response: {err}"),
                    });
                }
            };

            match response.status {
                pb::status::Code::Ok => {
                    fold_remote(&accounting, &mut running, &mut outcome, &response);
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
                    // The identical distinct-series re-enforcement for the
                    // remote's histogram series (ADR-0096 decision 3 step 4): a
                    // hostile remote cannot overrun the coordinator's cap by
                    // streaming histogram runs, and a histogram series is heavier
                    // per series than a scalar one.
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
                    // Bytes-scanned re-enforcement over the folded remote spend.
                    // Always fatal, never skippable: a budget cap bounds
                    // correctness/cost, not availability.
                    if let Some(err) =
                        bytes_scanned_exceeded(running.total_s3_bytes(), config.max_bytes_scanned)
                    {
                        return Err(err);
                    }
                    outcome.series.push(response.scalar);
                    outcome.histogram.push(response.histogram);
                }
                pb::status::Code::Unavailable => {
                    handle_unavailable(
                        &name,
                        skip_unavailable,
                        format!("remote reported unavailable: {}", response.status_message),
                        &mut outcome,
                    )?;
                }
                pb::status::Code::BudgetExceeded => {
                    // Fold the real spend, then fail typed regardless of
                    // skip_unavailable (budget is never skippable).
                    //
                    // A remote that answers `BudgetExceeded` REFUSED the query;
                    // it did not fail to answer it. The refusal therefore keeps
                    // its type end to end and renders as the same 422 a local
                    // cap trip does (ADR-0071 decision 5, docs/query-engine.md),
                    // never as `Federation`, which http/error.rs redacts to a
                    // retryable 503. That distinction matters most for this
                    // cluster's own caps: a remote clamps every wire budget to
                    // its own `EngineConfig` and, on the resolve scope,
                    // enforces its own `max_series`/`max_samples` over the
                    // result (`resolve_scope_count_refusal`, service.rs), so a
                    // remote configured tighter than the caller refuses every
                    // time and a 503 would invite a retry that cannot succeed.
                    //
                    // What separates a refusal from a transport failure is the
                    // wire status code, not the message: a remote that never
                    // answered (transport error or soft timeout) or reported
                    // itself `Unavailable` took `handle_unavailable` above and
                    // stays `Federation`/503. `status_message` only selects
                    // WHICH cap is named, and a message matching no known cap
                    // falls back to `Federation` rather than being labelled as
                    // a cap that may not be the one that was hit.
                    fold_remote(&accounting, &mut running, &mut outcome, &response);
                    return Err(typed_budget_refusal(
                        running.total_s3_bytes(),
                        config.max_bytes_scanned,
                        &response.status_message,
                    )
                    .unwrap_or_else(|| QueryError::Federation {
                        cluster: name.clone(),
                        reason: format!("remote tripped its budget: {}", response.status_message),
                    }));
                }
                pb::status::Code::Unsupported => {
                    // A remote reporting `Unsupported` for this query is a
                    // coverage gap, not corruption: it declines to serve this
                    // signal, exactly as a remote predating the ADR-0071 log/span
                    // fan-out amendment rejects Logs/Spans/Alerts/Audit (its
                    // `run_slice_inner` returns `Unsupported` for any non-Metrics
                    // signal, distrib/service.rs). A remote resolves its own
                    // snapshot, so `Unsupported` can only mean "this cluster does
                    // not serve this query kind yet" -- an availability/coverage
                    // property, not a wrong-data one. Route it through the same
                    // skip_unavailable path an unavailable remote (a transport
                    // failure or soft timeout above) takes: skipped
                    // with a redacted partial-coverage warning when
                    // `skip_unavailable` is set, a truthful typed `Federation`
                    // error naming only the cluster otherwise. Treating it as a
                    // non-skippable hard fault (the `other` arm) would make
                    // `skip_unavailable` unable to tolerate an old remote during a
                    // mixed-version fan-out rollout, which is exactly the
                    // availability the flag exists to provide.
                    handle_unavailable(
                        &name,
                        skip_unavailable,
                        format!("remote reported unsupported: {}", response.status_message),
                        &mut outcome,
                    )?;
                }
                pb::status::Code::Timeout => {
                    // The remote compared the query's wall-clock deadline on
                    // its own clock. Only this coordinator's monotonic
                    // deadline decides that the query is over: once it has
                    // passed, skipping the remote would answer past it, so the
                    // query fails whatever `skip_unavailable` says. Before it,
                    // the remote's clock runs ahead of this one, and the
                    // remote is unavailable to this query like one that never
                    // answered. Its spend is folded either way.
                    fold_remote(&accounting, &mut running, &mut outcome, &response);
                    if deadline.has_passed() {
                        return Err(super::slice_deadline_exceeded(deadline));
                    }
                    tracing::warn!(
                        cluster = %name,
                        "federated remote answered TIMEOUT before this query's deadline; \
                         its clock runs ahead of this coordinator's"
                    );
                    handle_unavailable(
                        &name,
                        skip_unavailable,
                        format!(
                            "remote answered TIMEOUT before the query's deadline: {}",
                            response.status_message
                        ),
                        &mut outcome,
                    )?;
                }
                other => {
                    // SnapshotInvalidated/Corrupt/etc. A remote resolves its own
                    // snapshot, so none of these is an availability signal: they
                    // are hard faults, typed, never masked by skip_unavailable.
                    // (`Unsupported` is handled above as a skippable coverage gap,
                    // not here.)
                    return Err(QueryError::Federation {
                        cluster: name.clone(),
                        reason: format!("remote returned {other:?}: {}", response.status_message),
                    });
                }
            }
        }

        Ok(outcome)
    }
}

/// Records an unavailable remote: skip it (warning + partial coverage) when its
/// `skip_unavailable` is set, otherwise fail the query typed. A free function
/// (not a method) so it never re-borrows `&self`, keeping the fan-out future
/// free of borrows that would break the upstream `Send` bound.
///
/// `reason` carries the raw transport/timeout detail (remote endpoint IP:port,
/// errno, remote-supplied status text). That detail is an internal identifier
/// that must never reach a client body, exactly like the object keys and tenant
/// hashes redacted at the `QueryError` HTTP boundary (http/error.rs):
/// it is logged server-side and, on the fatal path, carried in the typed
/// `QueryError::Federation` (which http/error.rs redacts to `MSG_UNAVAILABLE`),
/// but the client-facing `skip_unavailable` warning is a stable message naming
/// only the operator-facing cluster.
fn handle_unavailable(
    name: &str,
    skip_unavailable: bool,
    reason: String,
    outcome: &mut FederationOutcome,
) -> Result<(), QueryError> {
    if skip_unavailable {
        // Log the full reason (endpoint/errno) for operator diagnosis, but keep
        // it out of the client-facing warning.
        tracing::warn!(
            cluster = %name,
            reason = %reason,
            "federated remote unavailable; skipped (skip_unavailable), coverage partial"
        );
        outcome.warnings.push(skipped_cluster_warning(name));
        outcome.skipped.push(name.to_string());
        outcome.partial = true;
        Ok(())
    } else {
        Err(QueryError::Federation {
            cluster: name.to_string(),
            reason,
        })
    }
}

/// The stable, redacted client-facing warning for a skipped remote cluster. It
/// names the operator-facing cluster (so a client and operator can tell which
/// data is missing) but carries no endpoint, errno, or remote-supplied text.
fn skipped_cluster_warning(name: &str) -> String {
    format!("remote cluster {name} unavailable; results are partial")
}

/// Folds one healthy remote's reported cost into the query's live accounting
/// handle (so the reported total reflects it) and the coordinator's running
/// snapshot (the basis for the bytes-scanned re-check), and sums its
/// `FetchStats` page counters. Both accounting folds saturate.
fn fold_remote(
    live: &PhaseAccounting,
    running: &mut QueryAccountingSnapshot,
    outcome: &mut FederationOutcome,
    response: &SliceResponse,
) {
    live.merge_worker_slice(&response.accounting, response.timing.report.as_ref());
    *running = running.saturating_merge(&response.accounting);
    outcome.spend_folded = true;
    let stats = &mut outcome.stats;
    stats.raw_f64_pages = stats
        .raw_f64_pages
        .saturating_add(response.stats.raw_f64_pages);
    stats.raw_f64_bytes = stats
        .raw_f64_bytes
        .saturating_add(response.stats.raw_f64_bytes);
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use async_trait::async_trait;

    /// A deadline neither clock reaches.
    fn test_deadline() -> WallDeadline {
        WallDeadline {
            unix_ns: i64::MAX,
            request: Duration::from_secs(60),
            instant: tokio::time::Instant::now() + Duration::from_secs(365 * 24 * 3600),
        }
    }

    /// A remote whose fetch always fails at transport, carrying a message that
    /// embeds internal identifiers (IP:port, errno) exactly as a real tonic
    /// transport error would. The redaction boundary must keep all of it out of
    /// any client-facing warning.
    struct TransportErrFetcher(String);

    #[async_trait]
    impl SliceFetcher for TransportErrFetcher {
        async fn fetch(&self, _r: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
            Err(DistribError::Transport(self.0.clone()))
        }
    }

    /// A remote that never answers within any soft timeout.
    struct SlowFetcher;

    #[async_trait]
    impl SliceFetcher for SlowFetcher {
        async fn fetch(&self, _r: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
            tokio::time::sleep(Duration::from_secs(3600)).await;
            unreachable!("the soft timeout fires long before this")
        }
    }

    /// A remote whose metrics-shaped `fetch` answers with a well-formed summary
    /// carrying a terminal `Unsupported` status and no frames -- byte-for-byte
    /// what a pre-amendment remote (predating the ADR-0071 log/span fan-out)
    /// returns for a signal it does not serve: its `run_slice_inner` rejects any
    /// non-Metrics `Signal` with `Unsupported` before decoding the request body
    /// (distrib/service.rs). The `status_message` embeds internal identifiers
    /// (endpoint) exactly as the old stub's would, so the redaction boundary is
    /// under test here too.
    struct OldUnsupportedFetcher(String);

    #[async_trait]
    impl SliceFetcher for OldUnsupportedFetcher {
        async fn fetch(&self, _r: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
            Ok(SliceResponse {
                scalar: Vec::new(),
                histogram: Vec::new(),
                partials: Vec::new(),
                accounting: QueryAccountingSnapshot::default(),
                stats: FetchStats::default(),
                series_returned: 0,
                samples_returned: 0,
                status: pb::status::Code::Unsupported,
                status_message: self.0.clone(),
                carried_abandoned_spend: false,
                timing: crate::distrib::client::SliceTiming::default(),
            })
        }
    }

    fn one_remote(fetcher: Arc<dyn SliceFetcher>, skip: bool, timeout: Duration) -> Federation {
        Federation::new(vec![RemoteCluster {
            name: "eu-west".to_string(),
            fetcher,
            tenant: None,
            skip_unavailable: skip,
            soft_timeout: timeout,
        }])
    }

    async fn run(fed: &Federation) -> Result<FederationOutcome, QueryError> {
        run_signal(fed, Signal::Metrics).await
    }

    /// `run`, parameterized by the queried signal, so a federation test can prove
    /// the availability/skip contract holds for the ADR-0071 fan-out signals
    /// (Logs, Alerts, Audit, Spans), not only Metrics. Everything but `signal` is
    /// held identical to `run`.
    async fn run_signal(fed: &Federation, signal: Signal) -> Result<FederationOutcome, QueryError> {
        fed.fetch(
            TenantHash([1u8; 16]),
            signal,
            Vec::new(),
            Vec::new(),
            0,
            1_000,
            Vec::new(),
            PhaseAccounting::new(),
            EngineConfig::default(),
            test_deadline(),
        )
        .await
    }

    /// The ADR-0071 fan-out signals this task proves federation composes over.
    /// Metrics is already covered by the blocks above; these are the new ones.
    const FANOUT_SIGNALS: &[Signal] = &[Signal::Logs, Signal::Alerts, Signal::Audit, Signal::Spans];

    /// The internal identifiers a client-facing warning must never carry.
    const LEAKS: &[&str] = &[
        "10.1.2.3",
        "9443",
        "111",
        "os error",
        "connection refused",
        "transport",
    ];

    /// BLOCK 1: `skip_unavailable = true` over an unavailable remote returns a
    /// partial result whose warning names the skipped cluster and leaks no
    /// endpoint/errno.
    ///
    /// Flip-line proof: change `handle_unavailable` to push the raw `reason`
    /// (`outcome.warnings.push(reason)`) instead of `skipped_cluster_warning`,
    /// and the leak assertions below fire.
    #[tokio::test]
    async fn skip_unavailable_marks_partial_and_redacts_the_warning() {
        let fetcher = Arc::new(TransportErrFetcher(
            "connection refused (os error 111) dialing 10.1.2.3:9443".to_string(),
        ));
        let fed = one_remote(fetcher, true, Duration::from_secs(5));
        let outcome = run(&fed)
            .await
            .expect("skip_unavailable keeps the query alive");

        assert!(
            outcome.partial,
            "coverage is partial when a remote is skipped"
        );
        assert_eq!(outcome.skipped, vec!["eu-west".to_string()]);
        assert_eq!(outcome.warnings.len(), 1, "one warning per skipped cluster");
        let w = &outcome.warnings[0];
        assert!(
            w.contains("eu-west"),
            "warning names the operator-facing cluster: {w}"
        );
        for leak in LEAKS {
            assert!(
                !w.contains(leak),
                "client warning leaked internal identifier {leak:?}: {w}"
            );
        }
    }

    /// BLOCK 1 / S2: the same redaction holds on the soft-timeout path (S3: the
    /// skipped-cluster warning names the cluster there too).
    #[tokio::test]
    async fn soft_timeout_marks_partial_and_redacts_the_warning() {
        let fed = one_remote(Arc::new(SlowFetcher), true, Duration::from_millis(20));
        let outcome = run(&fed)
            .await
            .expect("skip_unavailable keeps the query alive");

        assert!(outcome.partial);
        assert_eq!(outcome.skipped, vec!["eu-west".to_string()]);
        assert_eq!(outcome.warnings.len(), 1);
        let w = &outcome.warnings[0];
        assert!(
            w.contains("eu-west"),
            "timeout warning names the cluster: {w}"
        );
        // The reason string ("soft timeout of ... elapsed") must not reach it.
        assert!(
            !w.contains("timeout"),
            "timeout warning is the stable redacted message: {w}"
        );
        assert!(
            !w.contains("elapsed"),
            "timeout warning is the stable redacted message: {w}"
        );
    }

    /// BLOCK 1: with `skip_unavailable = false` (the default), an unavailable
    /// remote fails the query typed and never returns a partial result. The
    /// typed error names the cluster; the raw reason it carries is redacted at
    /// the HTTP boundary (http/error.rs), not here.
    #[tokio::test]
    async fn fatal_without_skip_unavailable() {
        let fetcher = Arc::new(TransportErrFetcher(
            "connection refused (os error 111) dialing 10.1.2.3:9443".to_string(),
        ));
        let fed = one_remote(fetcher, false, Duration::from_secs(5));
        let err = run(&fed)
            .await
            .expect_err("an unavailable remote fails the query");
        match err {
            QueryError::Federation { cluster, .. } => assert_eq!(cluster, "eu-west"),
            other => panic!("expected QueryError::Federation, got {other:?}"),
        }
    }

    /// A remote whose real decode path yields a malformed native-histogram
    /// frame. Post-flip (ADR-0096 decision 3 step 4) a `Hist` frame only reaches
    /// a coordinator whose `PROTOCOL_VERSION` matches the sender's (both the
    /// intra-cluster routing filter and `service.rs`'s request-level check
    /// enforce it before any frame crosses), so a `Hist` frame that fails to
    /// decode is real corruption, not a coverage gap. This produces the exact
    /// `DistribError` the production `decode_slice_frames` raises for a
    /// length-mismatched `HistogramRun` (`records.len() != ts_delta.len()`).
    struct MalformedHistFetcher;

    #[async_trait]
    impl SliceFetcher for MalformedHistFetcher {
        async fn fetch(&self, _r: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
            let frame = pb::FetchResponse {
                frame: Some(pb::fetch_response::Frame::Hist(pb::HistogramFrame {
                    temporality: pb::Temporality::Cumulative as i32,
                    series_id: vec![0u8; 16],
                    labels: Vec::new(),
                    // One ts delta but zero records: the same shape T3a's
                    // `histogram_run_length_mismatch_is_typed_error` constructs.
                    runs: vec![pb::HistogramRun {
                        created_unix_ns: 0,
                        writer_epoch: 0,
                        writer_seq: 0,
                        ts_delta: vec![10],
                        prov_created_delta: Vec::new(),
                        prov_epoch_delta: Vec::new(),
                        prov_seq_delta: Vec::new(),
                        prov_in_page_index: Vec::new(),
                        records: Vec::new(),
                    }],
                })),
            };
            crate::distrib::client::decode_slice_frames(vec![frame])
        }
    }

    /// Post-flip invariant: a remote streaming a genuinely malformed `Hist` frame
    /// is a hard, non-skippable `QueryError::Federation` fault -- even with
    /// `skip_unavailable = true`. Corruption is never silently downgraded to a
    /// coverage gap, regardless of the flag, because the version gate means a
    /// `Hist` frame that reached decode came from a same-version sender, so a
    /// decode failure can only be real corruption.
    ///
    /// Flip-line proof: were the deleted `Err(DistribError::HistogramUnsupported)`
    /// coverage-gap arm reinstated (or the generic `Err(err)` hard-fault arm
    /// relaxed to route decode failures through `handle_unavailable`), this
    /// `expect_err` would instead see a partial `Ok` under `skip_unavailable`.
    #[tokio::test]
    async fn malformed_histogram_frame_is_a_hard_fault_even_when_skippable() {
        for skip in [true, false] {
            let fed = one_remote(Arc::new(MalformedHistFetcher), skip, Duration::from_secs(5));
            let err = run(&fed).await.expect_err(
                "a malformed histogram frame is corruption, never a skippable coverage gap",
            );
            match err {
                QueryError::Federation { cluster, .. } => assert_eq!(cluster, "eu-west"),
                other => panic!("expected QueryError::Federation, got {other:?}"),
            }
        }
    }

    /// A remote whose frames this coordinator refused to hold: the fetcher
    /// yields the exact `DistribError` a [`SliceStreamDecoder`] cap breach
    /// produces, which is what `FederationSliceFetcher::fetch` hands
    /// [`Federation::fetch`] in production. `DistribError` is neither `Clone`
    /// nor `Copy`, so the error is rebuilt per call.
    ///
    /// [`SliceStreamDecoder`]: crate::distrib::SliceStreamDecoder
    struct CapBreachFetcher(Box<dyn Fn() -> DistribError + Send + Sync>);

    #[async_trait]
    impl SliceFetcher for CapBreachFetcher {
        async fn fetch(&self, _r: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
            Err((self.0)())
        }
    }

    /// The FEDERATED half of the refusal funnel (issue #1687 part B).
    ///
    /// `Federation::fetch`'s error arm routes a decoder cap breach through
    /// `cap_refusal_error`, the same funnel the intra-cluster path uses;
    /// `distrib::slice_cap_tests::distrib_error_keeps_a_cap_breach_in_the_budget_class`
    /// pins that other half. Both arms exist so neither can drift, which only
    /// holds while both are tested.
    ///
    /// What this asserts, and the wrong implementation each clause rules out:
    ///
    /// * It asserts on what `Federation::fetch` RETURNS, not on the
    ///   `DistribError` the fetcher produced. The services-side
    ///   `federation_fetch_refuses_a_slice_past_the_byte_cap` asserts the
    ///   latter, which passes whatever the funnel then maps it to, because the
    ///   fetcher error is produced before the funnel runs.
    /// * The observed figure and the cap survive END TO END, so a federated arm
    ///   that picks the right variant but re-derives its figures locally (from
    ///   the constant, or from its own config) fails here.
    /// * The result is compared against `cap_refusal_error`'s own output for the
    ///   same error, over both cap kinds AND the non-cap arm the funnel declines
    ///   to claim. A hand-rolled match at the federated site that covers one cap
    ///   kind, or that claims an error the funnel returns `None` for, fails.
    /// * The refusal renders as the 422 naming both figures, so the federated
    ///   path's rendered response is covered, not only the intra-cluster one.
    ///
    /// `skip_unavailable` is held over both values: a budget refusal is a
    /// verdict on the query, never an availability gap, so no flag masks it.
    #[tokio::test]
    async fn a_federated_cap_breach_keeps_the_budget_class() {
        use crate::http::QueryErrorResponse;

        // Two rows per cap kind. One carries the shipped constant, the figures a
        // stock coordinator reports. The other carries a LOWERED cap, the shape
        // `FederationSliceFetcher::with_max_slice_bytes` produces, and it is the
        // row that catches a federated arm re-deriving `max` from the constant
        // instead of carrying the decoder's own: no constant in this crate
        // equals it.
        const LOWERED_BYTE_CAP: u64 = 32 * 1024;
        const LOWERED_FRAME_CAP: usize = 3;

        type MakeBreach = fn() -> DistribError;

        let breaches: Vec<(&str, MakeBreach)> = vec![
            ("the byte cap at the shipped ceiling", || {
                DistribError::Codec(codec::CodecError::SliceByteCapExceeded {
                    bytes: codec::MAX_SLICE_RESPONSE_BYTES + 4_096,
                    max: codec::MAX_SLICE_RESPONSE_BYTES,
                })
            }),
            ("the byte cap lowered below the ceiling", || {
                DistribError::Codec(codec::CodecError::SliceByteCapExceeded {
                    bytes: LOWERED_BYTE_CAP + 9,
                    max: LOWERED_BYTE_CAP,
                })
            }),
            ("the frame cap at the shipped ceiling", || {
                DistribError::Codec(codec::CodecError::SliceFrameCapExceeded {
                    frames: codec::MAX_SLICE_RESPONSE_FRAMES + 1,
                    max: codec::MAX_SLICE_RESPONSE_FRAMES,
                })
            }),
            ("the frame cap lowered below the ceiling", || {
                DistribError::Codec(codec::CodecError::SliceFrameCapExceeded {
                    frames: LOWERED_FRAME_CAP + 1,
                    max: LOWERED_FRAME_CAP,
                })
            }),
        ];

        for (what, make) in breaches {
            for skip in [true, false] {
                let fed = one_remote(
                    Arc::new(CapBreachFetcher(Box::new(make))),
                    skip,
                    Duration::from_secs(5),
                );
                let err = run(&fed).await.expect_err(
                    "a coordinator cap breach fails the query whatever skip_unavailable says",
                );

                // The funnel is the single source: the federated path returns
                // exactly what `cap_refusal_error` maps this breach to. Neither
                // type is `PartialEq`, so compare the `Debug` rendering, which
                // covers every field of both.
                let expected = crate::distrib::cap_refusal_error(&make())
                    .expect("the funnel claims a cap breach");
                assert_eq!(
                    format!("{err:?}"),
                    format!("{expected:?}"),
                    "the federated path did not return the funnel's mapping for {what}"
                );

                // And the figures, spelled out rather than only compared, so a
                // refusal carrying re-derived counts fails here even if both
                // sides were re-derived the same way.
                match (&err, make()) {
                    (
                        QueryError::TooManySliceBytes { bytes, max },
                        DistribError::Codec(codec::CodecError::SliceByteCapExceeded {
                            bytes: seen,
                            max: cap,
                        }),
                    ) => assert_eq!((*bytes, *max), (seen, cap), "{what}: figures changed"),
                    (
                        QueryError::TooManySliceFrames { frames, max },
                        DistribError::Codec(codec::CodecError::SliceFrameCapExceeded {
                            frames: seen,
                            max: cap,
                        }),
                    ) => assert_eq!((*frames, *max), (seen, cap), "{what}: figures changed"),
                    (other, _) => {
                        panic!("{what}: expected the matching budget refusal, got {other:?}")
                    }
                }

                // The rendered response: 422 naming the observed figure and the
                // cap, on the federated path.
                let rendered = QueryErrorResponse::from_query_error(err);
                assert_eq!(
                    rendered.status,
                    axum::http::StatusCode::UNPROCESSABLE_ENTITY,
                    "{what}: a cap breach is a refusal, not a retryable 503"
                );
                for figure in observed_and_cap(make()) {
                    assert!(
                        rendered.message.contains(&figure),
                        "{what}: the 422 body omits {figure}: {}",
                        rendered.message
                    );
                }
            }
        }

        // The funnel's `None` arm: an error it does not claim is still the
        // redacted federation fault, so a federated site that answered every
        // error with a refusal fails here.
        let fed = one_remote(
            Arc::new(CapBreachFetcher(Box::new(|| DistribError::NoSummary))),
            true,
            Duration::from_secs(5),
        );
        let err = run(&fed)
            .await
            .expect_err("a malformed response is still a hard fault");
        assert!(
            crate::distrib::cap_refusal_error(&DistribError::NoSummary).is_none(),
            "the funnel must not claim a non-cap error"
        );
        match err {
            QueryError::Federation { cluster, .. } => assert_eq!(cluster, "eu-west"),
            other => panic!("expected QueryError::Federation, got {other:?}"),
        }
    }

    /// The observed figure and the cap a breach carries, as the strings a 422
    /// body must contain.
    fn observed_and_cap(err: DistribError) -> Vec<String> {
        match err {
            DistribError::Codec(codec::CodecError::SliceByteCapExceeded { bytes, max }) => {
                vec![bytes.to_string(), max.to_string()]
            }
            DistribError::Codec(codec::CodecError::SliceFrameCapExceeded { frames, max }) => {
                vec![frames.to_string(), max.to_string()]
            }
            other => panic!("not a cap breach: {other:?}"),
        }
    }

    // --- ADR-0071 amendment (#287, T5): the fan-out signals compose ----------
    //
    // "Federation composes once the per-signal SliceFetcher exists" is the
    // amendment's Decision 6, and "should compose" is not "proven to compose"
    // (#82's evidence-integrity rule). These blocks drive `Federation::fetch`
    // with each new signal directly and assert the availability/skip contract
    // holds unchanged: an unavailable remote under `skip_unavailable = true`
    // marks the outcome partial, skips the cluster, and redacts every internal
    // identifier from the client-facing warning -- the same shape the Metrics
    // blocks above prove.

    /// Shared body for the per-signal unavailable-remote assertion
    /// (deliverable 1). A transport-failing remote whose error text embeds an
    /// endpoint/errno is skipped under `skip_unavailable = true` for whichever
    /// `signal` is queried, and the warning names only the cluster.
    ///
    /// Flip-line proof: `Federation::fetch`'s availability handling
    /// (`handle_unavailable`) takes no `signal`, so a partial result here proves
    /// the skip path is signal-agnostic; were it to special-case Metrics (skip
    /// only when `signal == Signal::Metrics`), the `expect` below would panic for
    /// every new signal because the query would error typed instead. The
    /// redaction half is the same flip as
    /// `skip_unavailable_marks_partial_and_redacts_the_warning`: push the raw
    /// `reason` instead of `skipped_cluster_warning` and the `LEAKS` loop fires.
    async fn assert_unavailable_signal_is_partial_and_redacted(signal: Signal) {
        let fetcher = Arc::new(TransportErrFetcher(
            "connection refused (os error 111) dialing 10.1.2.3:9443".to_string(),
        ));
        let fed = one_remote(fetcher, true, Duration::from_secs(5));
        let outcome = run_signal(&fed, signal)
            .await
            .expect("skip_unavailable keeps the query alive for every fan-out signal");

        assert!(
            outcome.partial,
            "coverage is partial when a remote is skipped ({signal:?})"
        );
        assert_eq!(
            outcome.skipped,
            vec!["eu-west".to_string()],
            "the skipped cluster is recorded ({signal:?})"
        );
        assert_eq!(
            outcome.warnings.len(),
            1,
            "one warning per skipped cluster ({signal:?})"
        );
        let w = &outcome.warnings[0];
        assert!(
            w.contains("eu-west"),
            "warning names the operator-facing cluster ({signal:?}): {w}"
        );
        for leak in LEAKS {
            assert!(
                !w.contains(leak),
                "client warning leaked internal identifier {leak:?} for {signal:?}: {w}"
            );
        }
    }

    #[tokio::test]
    async fn logs_unavailable_remote_marks_partial_and_redacts() {
        assert_unavailable_signal_is_partial_and_redacted(Signal::Logs).await;
    }

    #[tokio::test]
    async fn alerts_unavailable_remote_marks_partial_and_redacts() {
        assert_unavailable_signal_is_partial_and_redacted(Signal::Alerts).await;
    }

    #[tokio::test]
    async fn audit_unavailable_remote_marks_partial_and_redacts() {
        assert_unavailable_signal_is_partial_and_redacted(Signal::Audit).await;
    }

    #[tokio::test]
    async fn spans_unavailable_remote_marks_partial_and_redacts() {
        assert_unavailable_signal_is_partial_and_redacted(Signal::Spans).await;
    }

    /// Deliverable 2: a remote running pre-amendment code rejects a new fan-out
    /// signal with a terminal `Unsupported` status. That is a coverage gap (the
    /// remote does not serve this signal yet), so under `skip_unavailable = true`
    /// it is handled exactly like any other unavailable remote -- partial, the
    /// cluster skipped, and a redacted warning naming only the cluster -- never a
    /// hard fault and never a leak of the remote's internal status text.
    ///
    /// Flip-line proof: delete the `pb::status::Code::Unsupported` arm in
    /// `Federation::fetch` (federation.rs) so `Unsupported` falls into the
    /// `other =>` hard-fault arm. `run_signal(...).expect(...)` then panics for
    /// every signal, because the query errors typed
    /// (`QueryError::Federation`) instead of degrading to partial. This is the
    /// exact line a naive-wrong implementation -- surfacing an old remote's
    /// `Unsupported` as a hard error rather than triggering `skip_unavailable` --
    /// would fail on.
    #[tokio::test]
    async fn old_remote_unsupported_new_signal_is_skippable_partial_and_redacted() {
        for &signal in FANOUT_SIGNALS {
            let fetcher = Arc::new(OldUnsupportedFetcher(
                "signal unsupported by run_slice_inner at 10.1.2.3:9443".to_string(),
            ));
            let fed = one_remote(fetcher, true, Duration::from_secs(5));
            let outcome = run_signal(&fed, signal).await.expect(
                "an old remote's Unsupported is a coverage gap, skippable under skip_unavailable",
            );

            assert!(
                outcome.partial,
                "an old-remote Unsupported marks coverage partial ({signal:?})"
            );
            assert_eq!(
                outcome.skipped,
                vec!["eu-west".to_string()],
                "the old remote is recorded as skipped, not surfaced as a hard fault ({signal:?})"
            );
            assert_eq!(
                outcome.warnings.len(),
                1,
                "one warning per skipped cluster ({signal:?})"
            );
            let w = &outcome.warnings[0];
            assert!(
                w.contains("eu-west"),
                "warning names the cluster ({signal:?}): {w}"
            );
            for leak in LEAKS {
                assert!(
                    !w.contains(leak),
                    "client warning leaked internal identifier {leak:?} for {signal:?}: {w}"
                );
            }
            // The remote's raw status text (its internal reason) must not reach
            // the client warning: it is the stable redacted message, same as the
            // unavailable/histogram cases.
            assert!(
                !w.contains("run_slice_inner"),
                "internal status text leaked into the client warning ({signal:?}): {w}"
            );
            assert!(
                !w.contains("unsupported"),
                "internal status text leaked into the client warning ({signal:?}): {w}"
            );
        }
    }

    /// Deliverable 2, default half: with `skip_unavailable = false` the same old
    /// remote fails the query typed (never silently dropped, never partial) as a
    /// `Federation` error naming the cluster -- the identical shape the
    /// unavailable and histogram cases take without `skip_unavailable`. The raw
    /// status text it carries is redacted at the HTTP boundary (http/error.rs),
    /// not here.
    #[tokio::test]
    async fn old_remote_unsupported_new_signal_without_skip_fails_typed() {
        let fetcher = Arc::new(OldUnsupportedFetcher(
            "signal unsupported by run_slice_inner at 10.1.2.3:9443".to_string(),
        ));
        let fed = one_remote(fetcher, false, Duration::from_secs(5));
        let err = run_signal(&fed, Signal::Logs)
            .await
            .expect_err("an old remote's Unsupported fails the query when not skippable");
        match err {
            QueryError::Federation { cluster, .. } => assert_eq!(cluster, "eu-west"),
            other => panic!("expected QueryError::Federation, got {other:?}"),
        }
    }

    /// A fetcher that fails the test if it is ever dialed. The mapping filters
    /// before dispatch, so an unmapped tenant must never reach one.
    struct NeverDialedFetcher;

    #[async_trait]
    impl SliceFetcher for NeverDialedFetcher {
        async fn fetch(&self, _r: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
            panic!("a remote mapped to another local tenant must never be dialed");
        }
    }

    const MAPPED: TenantHash = TenantHash([7u8; 16]);
    const UNMAPPED: TenantHash = TenantHash([9u8; 16]);

    fn mapped_remote() -> Federation {
        Federation::new(vec![RemoteCluster {
            name: "eu-west".to_string(),
            fetcher: Arc::new(NeverDialedFetcher),
            tenant: Some(MAPPED),
            skip_unavailable: false,
            soft_timeout: Duration::from_secs(5),
        }])
    }

    /// A tenant the remote is not mapped to gets an empty outcome and never
    /// dials: the filter runs before dispatch, so no credential is presented and
    /// no request is issued. `NeverDialedFetcher` panics if that is wrong, so
    /// this cannot pass by the fetch merely returning nothing.
    #[tokio::test]
    async fn an_unmapped_tenant_dials_no_remote() {
        let outcome = mapped_remote()
            .fetch(
                UNMAPPED,
                Signal::Metrics,
                Vec::new(),
                Vec::new(),
                0,
                1_000,
                Vec::new(),
                PhaseAccounting::new(),
                EngineConfig::default(),
                test_deadline(),
            )
            .await
            .expect("an unmapped tenant is answered locally, not failed");

        assert!(outcome.series.is_empty(), "no remote series");
        assert!(
            !outcome.partial,
            "a remote this tenant holds no credential for is outside its query, not missing \
             from it"
        );
        assert!(outcome.warnings.is_empty(), "and nothing to warn about");
        assert!(outcome.skipped.is_empty(), "nothing was skipped");
    }

    /// `remotes_for`/`has_remotes_for` select by exact local tenant, and an
    /// unkeyed remote is reachable by every tenant. The two are one predicate, so
    /// a caller asking "does this tenant federate" and `fetch` agree.
    #[test]
    fn remote_selection_is_by_local_tenant() {
        let fed = Federation::new(vec![
            RemoteCluster {
                name: "keyed".to_string(),
                fetcher: Arc::new(NeverDialedFetcher),
                tenant: Some(MAPPED),
                skip_unavailable: false,
                soft_timeout: Duration::from_secs(5),
            },
            RemoteCluster {
                name: "unkeyed".to_string(),
                fetcher: Arc::new(NeverDialedFetcher),
                tenant: None,
                skip_unavailable: false,
                soft_timeout: Duration::from_secs(5),
            },
        ]);

        let for_mapped: Vec<&str> = fed.remotes_for(MAPPED).map(|r| r.name.as_str()).collect();
        assert_eq!(for_mapped, vec!["keyed", "unkeyed"]);
        let for_unmapped: Vec<&str> = fed.remotes_for(UNMAPPED).map(|r| r.name.as_str()).collect();
        assert_eq!(
            for_unmapped,
            vec!["unkeyed"],
            "a keyed remote belongs to its tenant alone"
        );
        assert!(fed.has_remotes_for(MAPPED));
        assert!(fed.has_remotes_for(UNMAPPED));

        let keyed_only = mapped_remote();
        assert!(keyed_only.has_remotes_for(MAPPED));
        assert!(
            !keyed_only.has_remotes_for(UNMAPPED),
            "a tenant no remote names federates nothing"
        );
    }

    /// A remote that stopped the request at the query's deadline after
    /// spending `spend_bytes`, recording the deadline each request carried.
    struct StoppedAtDeadlineFetcher {
        spend_bytes: u64,
        deadlines: Arc<std::sync::Mutex<Vec<i64>>>,
    }

    #[async_trait]
    impl SliceFetcher for StoppedAtDeadlineFetcher {
        async fn fetch(&self, r: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
            self.deadlines
                .lock()
                .expect("deadlines lock")
                .push(r.deadline_unix_ns);
            let spent = ravel_types::accounting::QueryAccounting::new();
            spent.record_s3_request(ravel_types::accounting::AccountedOp::Get);
            spent.add_s3_bytes(ravel_types::accounting::AccountedOp::Get, self.spend_bytes);
            Ok(SliceResponse {
                scalar: Vec::new(),
                histogram: Vec::new(),
                partials: Vec::new(),
                accounting: spent.snapshot(),
                stats: FetchStats::default(),
                series_returned: 0,
                samples_returned: 0,
                status: pb::status::Code::Timeout,
                status_message: "stopped at the deadline".to_string(),
                carried_abandoned_spend: false,
                timing: crate::distrib::client::SliceTiming::default(),
            })
        }
    }

    /// Issue #2385: the Resolve request carries the deadline the caller
    /// passed, and a remote that stopped at it, once this coordinator's own
    /// deadline has passed too, fails the query with `DeadlineExceeded`
    /// naming the request's own deadline even under `skip_unavailable`, after
    /// its spend is folded into the query's handle.
    ///
    /// Mutation proof: `deadline_unix_ns: 0` on the request records 0;
    /// deleting the `Timeout` arm fails the query with `Federation` instead;
    /// a `Duration::ZERO` in `slice_deadline_exceeded` names zero; routing
    /// every `TIMEOUT` through `handle_unavailable` skips the remote and the
    /// `expect_err` fails.
    #[tokio::test]
    async fn a_remote_stopped_at_the_deadline_fails_the_query_and_reports_its_spend() {
        const DEADLINE_NS: i64 = 1_700_000_005_000_000_000;
        let deadlines = Arc::new(std::sync::Mutex::new(Vec::new()));
        let fed = one_remote(
            Arc::new(StoppedAtDeadlineFetcher {
                spend_bytes: 8_192,
                deadlines: Arc::clone(&deadlines),
            }),
            true,
            Duration::from_secs(5),
        );
        let accounting = PhaseAccounting::new();
        let err = fed
            .fetch(
                TenantHash([1u8; 16]),
                Signal::Metrics,
                Vec::new(),
                Vec::new(),
                0,
                1_000,
                Vec::new(),
                accounting.clone(),
                EngineConfig::default(),
                WallDeadline {
                    unix_ns: DEADLINE_NS,
                    request: Duration::from_secs(5),
                    // The query's own deadline has passed on this coordinator
                    // too, so the remote's TIMEOUT ends it.
                    instant: tokio::time::Instant::now(),
                },
            )
            .await
            .expect_err("a remote stopped at the deadline is never skipped");

        assert!(
            matches!(err, QueryError::DeadlineExceeded { deadline } if deadline == Duration::from_secs(5)),
            "{err:?}"
        );
        assert_eq!(
            *deadlines.lock().expect("deadlines lock"),
            vec![DEADLINE_NS]
        );
        let folded = accounting.snapshot().pooled();
        assert_eq!(folded.total_s3_requests(), 1);
        assert_eq!(folded.total_s3_bytes(), 8_192);
    }

    /// A remote that answers `status` at once: one series for `Ok`, nothing
    /// otherwise. `Timeout` is a peer whose wall clock runs ahead of the
    /// coordinator's, refusing every request on arrival.
    struct AnsweringFetcher(pb::status::Code);

    const HEALTHY_SERIES: SeriesId = SeriesId([3u8; 16]);

    #[async_trait]
    impl SliceFetcher for AnsweringFetcher {
        async fn fetch(&self, _r: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
            let scalar = if self.0 == pb::status::Code::Ok {
                vec![FetchedSeriesSoa {
                    value_kind: ravel_segment::ValueKind::Scalar,
                    series_id: HEALTHY_SERIES,
                    labels: ravel_types::LabelSet::default(),
                    timestamps: vec![500],
                    values: vec![1.0],
                    created_unix_ns: 0,
                    writer_epoch: 0,
                    writer_seq: 0,
                    per_sample_priorities: None,
                }]
            } else {
                Vec::new()
            };
            Ok(SliceResponse {
                scalar,
                histogram: Vec::new(),
                partials: Vec::new(),
                accounting: QueryAccountingSnapshot::default(),
                stats: FetchStats::default(),
                series_returned: 0,
                samples_returned: 0,
                status: self.0,
                status_message: "refused: the query's deadline has passed".to_string(),
                carried_abandoned_spend: false,
                timing: crate::distrib::client::SliceTiming::default(),
            })
        }
    }

    /// A peer whose clock runs ahead (`skip` as given) beside a healthy one.
    fn ahead_and_healthy(skip: bool) -> Federation {
        Federation::new(vec![
            RemoteCluster {
                name: "ahead".to_string(),
                fetcher: Arc::new(AnsweringFetcher(pb::status::Code::Timeout)),
                tenant: None,
                skip_unavailable: skip,
                soft_timeout: Duration::from_secs(5),
            },
            RemoteCluster {
                name: "healthy".to_string(),
                fetcher: Arc::new(AnsweringFetcher(pb::status::Code::Ok)),
                tenant: None,
                skip_unavailable: false,
                soft_timeout: Duration::from_secs(5),
            },
        ])
    }

    /// A peer that answers `TIMEOUT` while this coordinator's own deadline is
    /// a year away compared the deadline on a clock running ahead: under
    /// `skip_unavailable` it is skipped and the query answers from the other
    /// cluster.
    ///
    /// Mutation proof: returning `DeadlineExceeded` for every `TIMEOUT`, as
    /// before the coordinator carried its monotonic deadline, fails the
    /// `expect`.
    #[tokio::test]
    async fn a_peer_whose_clock_runs_ahead_is_skipped_under_skip_unavailable() {
        let outcome = run(&ahead_and_healthy(true))
            .await
            .expect("a TIMEOUT before the coordinator's deadline is skippable");

        assert_eq!(outcome.skipped, vec!["ahead".to_string()]);
        assert!(outcome.partial);
        assert_eq!(
            outcome.warnings,
            vec!["remote cluster ahead unavailable; results are partial".to_string()]
        );
        assert_eq!(outcome.series.len(), 1, "one healthy cluster answered");
        assert_eq!(outcome.series[0].len(), 1);
        assert_eq!(outcome.series[0][0].series_id, HEALTHY_SERIES);
    }

    /// The same peer without `skip_unavailable` fails the query as an
    /// unavailable cluster, not as a deadline the query never reached.
    ///
    /// Mutation proof: returning `DeadlineExceeded` for every `TIMEOUT` fails
    /// the `Federation` match.
    #[tokio::test]
    async fn an_unskippable_peer_whose_clock_runs_ahead_fails_as_unavailable() {
        let err = run(&ahead_and_healthy(false))
            .await
            .expect_err("an unskippable remote that did not answer fails the query");

        assert!(
            matches!(&err, QueryError::Federation { cluster, .. } if cluster == "ahead"),
            "{err:?}"
        );
    }
}
