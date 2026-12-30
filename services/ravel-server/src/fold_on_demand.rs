//! `POST /api/v1/admin/fold`: an operator-triggered catalog fold for one
//! tenant and one signal (issue #785).
//!
//! The scheduled fold ([`crate::fold`]) runs on a fixed cadence over every
//! discovered tenant. This route is the on-demand form of the same operation:
//! one tenant, one signal, one [`Catalog::fold`] call, with the identical
//! arguments the background loop passes (a per-process `folder_id`, an
//! injected clock, and the deployment-default retention window resolved from
//! the same CLI-derived [`RetentionConfig`]). It changes nothing about the
//! scheduled fold's cadence or behavior, and it adds no second fold
//! mechanism: both call the one `Catalog::fold` entry point.
//!
//! # Authorization
//!
//! The same authorization every tenant-scoped route on `--listen-http` (and
//! the mTLS listener) requires: the configured
//! [`TenantResolver`] chain resolves the request's credential to a
//! [`TenantId`], and the fold runs for exactly that tenant. There is no
//! separate admin auth path in this crate to reuse, and inventing one is out
//! of scope, so the credential that authorizes reading a tenant's data
//! (`/api/v1/sql`, `/api/v1/query`) is the credential that authorizes folding
//! its catalog. A fold neither reveals data nor destroys any: it rewrites a
//! query-cost index the tenant already owns.
//!
//! The body may also name the tenant explicitly. When it does, the name must
//! hash to the authenticated tenant or the request is refused with 403: the
//! endpoint never folds a tenant other than the one the credential resolves
//! to, and an operator holding several tenants' credentials gets a check that
//! they used the one they meant.
//!
//! # Admission
//!
//! A fold is object-store-heavy -- it LISTs commit records, GETs parts, and
//! PUTs new parts plus `HEAD` -- and it does that work whether or not anything
//! turns out to be eligible. Two independent gates keep an operator (or a
//! script) from multiplying that cost:
//!
//! Concurrent calls for one `(tenant, signal)` collapse into a single fold
//! through [`SingleFlight`], the coalescing primitive the read cache already
//! uses: one call runs the fold, every other call in flight for that key
//! waits on its result and issues no object-store work of its own, and each
//! response says which it was in `coalesced`. A credential resolves to exactly
//! one tenant (see Authorization above), so this bounds any one caller to one
//! in-flight fold per signal.
//!
//! `SingleFlight` bounds *concurrency*, not *rate*: sequential calls do not
//! overlap, so each would otherwise run a full fold. The rate gate closes that:
//! before folding, the route reads `HEAD` and, if it was published more
//! recently than the fold interval (the same `fold_interval`
//! [`crate::fold`]'s `head_fresh_enough` skips a scheduled tick on), returns
//! [`FoldOutcome::Throttled`] without listing anything. A caller hammering the
//! route sequentially therefore triggers at most one fold per interval, the
//! same load the scheduled loop already places on that tenant.
//!
//! The route deliberately does not take a `QueryAdmissionController` permit
//! the way the query surfaces do. A fold is deferred maintenance traffic and
//! runs on the background store handle (ADR-0070); charging it against the
//! query hot path's ceiling would let an operator's folds shed queries, and a
//! permit bounds concurrency without removing the duplicated work that
//! coalescing removes outright.
//!
//! # Concurrency
//!
//! Safe to call concurrently with the scheduled fold and with itself, because
//! a fold publishes through the `HEAD` CAS protocol
//! (docs/catalog-and-mvcc.md): every folder writes its parts under
//! content-addressed keys and then compare-and-swaps `HEAD`. A losing CAS is
//! an ordinary outcome, not corruption -- the loser re-reads `HEAD` and either
//! rebases or stops, and no caller's data is lost either way. The coalescing
//! above is not a lock over the catalog: it deduplicates this route's own
//! concurrent calls and never blocks or queues behind a fold this process did
//! not start.
//!
//! # Outcomes
//!
//! Three distinct outcomes, always 200, always named in the response body's
//! `status` field ([`FoldOutcome`]):
//!
//! - `published`: this call wrote a new snapshot, advancing `HEAD` to name
//!   content that differs from what it named before. "Differs" is decided by
//!   comparing the entry set the two `HEAD`s name, never by their entry
//!   totals: one fold can fold new commits in and drop entries through a
//!   retention tombstone in the same pass, and the two can cancel to an
//!   identical total over a snapshot whose content changed.
//! - `nothing_eligible`: no commit was eligible to fold. A fold seals an
//!   ingest hour only once `max_flush_lifetime + clock_skew_allowance +
//!   fold_safety_margin` has elapsed after that hour ends, so a fold
//!   triggered right after a load seals nothing. That is the rule working,
//!   not a failure, which is exactly why it is a separate status rather than
//!   a `published` with zero counters. The response's `head_advanced` field
//!   separates the two shapes this outcome takes: `false` when `HEAD` was
//!   left untouched, `true` when the sealing watermark moved over hours that
//!   held nothing to fold, so the new snapshot names the same entries the old
//!   one did.
//! - `lost_cas`: a concurrent fold (the scheduled loop, or another operator
//!   call) won the `HEAD` CAS. The catalog is fine and the winner's snapshot
//!   is published; this call did not publish one.
//! - `throttled`: the rate gate declined to fold because `HEAD` was published
//!   more recently than the fold interval. No listing ran, so this call makes
//!   no eligibility claim -- it is deliberately not folded into
//!   `nothing_eligible`, which asserts a negative the throttle never checked.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use ravel_cache::{Role, SingleFlight, SingleFlightError};
use ravel_catalog::{
    Catalog, CatalogError, FoldReport, SnapshotFormatError, TenantPartError, decode_head,
};
use ravel_cpu_gate::{JobSize, ReadGate, ReadSite};
use ravel_ingest::Clock;
use ravel_maintain::RetentionConfig;
use ravel_object_store::{GetRange, ObjectStoreBackend, StoreError};
use ravel_proto::catalog::v1::{SnapshotHead, SnapshotPartRef};
use ravel_query::http::TenantResolver;
use ravel_types::{Signal, TenantHash, TenantId};
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

/// The route an operator invokes. Named here so the wiring, the tests, and
/// the doc all refer to one string.
pub const FOLD_ROUTE: &str = "/api/v1/admin/fold";

/// Cap on the request body. The request is a signal name and an optional
/// tenant name; this mirrors the defensive bound the sibling query handlers
/// apply.
const MAX_BODY_BYTES: usize = 64 * 1024;

/// What an on-demand fold actually did. These are three different facts an
/// operator needs to tell apart, so they are three values rather than a
/// boolean plus a log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoldOutcome {
    /// A new snapshot was published: `HEAD` now names content that differs
    /// from what it named before this call.
    Published,
    /// Nothing was eligible to fold: no commit entered or left the snapshot,
    /// either because no ingest hour has sealed beyond the previous watermark
    /// (`head_advanced: false`) or because the hours that did seal held
    /// nothing to fold (`head_advanced: true`, a watermark-only rewrite).
    NothingEligible,
    /// A concurrent fold won the `HEAD` CAS. This call published nothing; the
    /// winner's snapshot is what `HEAD` names.
    LostCas,
    /// The rate gate declined to run a fold because `HEAD` was published more
    /// recently than the fold interval. Distinct from `NothingEligible`: this
    /// call did no listing and made no eligibility claim: it only observed that
    /// a fold ran recently enough that another would be wasted object-store
    /// work. `NothingEligible` asserts a definite negative (no commit entered or
    /// left the snapshot); a throttle never ran the check that could assert it,
    /// so reusing that status would be the mislabelled-measurement defect the
    /// review flagged elsewhere.
    Throttled,
}

impl FoldOutcome {
    /// The wire spelling, and the one an operator greps for.
    pub fn as_str(self) -> &'static str {
        match self {
            FoldOutcome::Published => "published",
            FoldOutcome::NothingEligible => "nothing_eligible",
            FoldOutcome::LostCas => "lost_cas",
            FoldOutcome::Throttled => "throttled",
        }
    }

    /// One sentence for a human reading the response, because the two
    /// non-publishing outcomes are the ones that get misread as a broken
    /// feature.
    fn message(self) -> &'static str {
        match self {
            FoldOutcome::Published => "a new catalog snapshot was published",
            FoldOutcome::NothingEligible => {
                "nothing was eligible to fold: no commit entered or left the snapshot, so the \
                 catalog names exactly what it named before (see head_advanced for whether the \
                 sealing watermark still moved). An ingest hour seals only once \
                 max_flush_lifetime + clock_skew_allowance + fold_safety_margin has elapsed \
                 after that hour ends, so a fold run right after a load seals nothing"
            }
            FoldOutcome::LostCas => {
                "a concurrent fold won the HEAD compare-and-swap; this call published no \
                 snapshot and the winner's snapshot is the current HEAD"
            }
            FoldOutcome::Throttled => {
                "a fold ran for this tenant and signal more recently than the fold interval, so \
                 this call did not run another; retry after the interval elapses"
            }
        }
    }
}

/// One on-demand fold's result: the outcome plus the underlying report when
/// there is one. The report is `None` only for a [`FoldOutcome::LostCas`]
/// reached by exhausting the catalog's own CAS retries, where no fold attempt
/// produced a report.
#[derive(Debug)]
pub struct OnDemandFold {
    pub outcome: FoldOutcome,
    pub report: Option<FoldReport>,
    /// Whether this call rewrote `HEAD`. Reported separately from the outcome
    /// because the two can differ: a fold whose sealing watermark advanced
    /// over hours holding nothing foldable rewrites `HEAD` while folding no
    /// entry at all. That is a [`FoldOutcome::NothingEligible`] -- the
    /// operator's question is whether any data was eligible -- but the
    /// watermark move is real and is never hidden.
    pub head_advanced: bool,
    /// Object-store GETs this route issued outside [`Catalog::fold`]: the
    /// `HEAD` reads that bracket the fold, plus any snapshot part read to
    /// decide whether the entry set changed. Reported separately from the
    /// fold report's own `get_requests` because it is a different phase's
    /// cost, and two phases' request counts are not summable into one figure.
    pub classify_get_requests: u64,
}

/// Coalescing key: one in-flight fold per `(tenant, signal)`, which is the
/// granularity [`Catalog::fold`] itself operates at.
type FoldKey = (TenantHash, Signal);

/// The route's admission gate (see the module docs): concurrent calls for one
/// `(tenant, signal)` run one fold and share its result.
///
/// The value is `Arc`-wrapped because [`SingleFlight`] hands every waiter a
/// clone, and so is the error: [`CatalogError`] is not `Clone` (it carries
/// non-cloneable store and format errors), and an `Arc` shares the one real
/// error rather than flattening it to a string that the 503 path could no
/// longer log in full.
pub type FoldInFlight = SingleFlight<FoldKey, Arc<OnDemandFold>, Arc<CatalogError>>;

/// Shared state for the route: the same [`Catalog`] the query paths resolve
/// through and the scheduled fold folds with, the store (read directly for the
/// `HEAD` before/after comparison below), the deployment's tenant resolver,
/// an injected clock, this process's `folder_id`, and the CLI-derived
/// retention config the scheduled fold also passes into every fold.
#[derive(Clone)]
pub struct OnDemandFoldState {
    pub catalog: Arc<Catalog>,
    pub store: Arc<dyn ObjectStoreBackend>,
    pub tenant_resolver: Arc<dyn TenantResolver>,
    /// Injected clock. Library logic never calls `SystemTime::now()`; the
    /// handler reads it once per request and passes that `now_ns` into the
    /// fold, so the sealing window is deterministic under test.
    pub clock: Arc<dyn Clock>,
    /// One `folder_id` per process start, matching [`crate::fold::spawn`]'s
    /// rule (proto/ravel/catalog.proto, `SnapshotHead.folder_id`).
    pub folder_id: Uuid,
    /// The deployment-default retention window source (ADR-0078), the same
    /// `RetentionConfig` the scheduled fold and the Maintain-mode sweep use.
    pub retention: Arc<RetentionConfig>,
    /// The route's admission gate. One instance per process, shared by every
    /// listener this route is mounted on, so a call arriving on the mTLS
    /// listener coalesces with a concurrent one on `--listen-http` instead of
    /// running a second fold for the same tenant.
    pub in_flight: Arc<FoldInFlight>,
    /// The scheduled fold's interval, reused as the on-demand route's rate gate
    /// (the same value [`crate::fold`]'s `head_fresh_enough` skips a tick on). A
    /// call whose `HEAD` is fresher than this returns [`FoldOutcome::Throttled`]
    /// without folding: [`SingleFlight`] bounds concurrency, and this bounds
    /// rate, so a caller issuing sequential calls cannot drive one full
    /// `Catalog::fold` (a LIST, GETs, and PUTs) per call.
    pub fold_interval: Duration,
    /// The ADR-1702 read gate the outcome classification's snapshot part
    /// decodes run on under the `fold` site. `None` decodes them inline. The
    /// fold's own decodes and encodes run inline on the route's task whatever
    /// this is: `Catalog::fold` does not consult the catalog's read gate. A
    /// part decode the gate returns no result for leaves the classification
    /// unable to compare, so the route reports `published`.
    pub read_gate: Option<Arc<ReadGate>>,
}

/// The `/api/v1/admin/fold` router.
pub fn router(state: OnDemandFoldState) -> Router {
    Router::new()
        .route(FOLD_ROUTE, post(handle))
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct FoldBody {
    /// Which signal's catalog to fold. Required, never defaulted: a tenant can
    /// hold metrics, logs, and spans independently, and folding metrics on a
    /// logs-only tenant seals nothing while reporting a perfectly healthy
    /// `nothing_eligible`. A silent default would make that indistinguishable
    /// from a real empty window.
    signal: String,
    /// Optional explicit tenant name, checked against the authenticated
    /// tenant. Present or absent, the fold only ever runs for the tenant the
    /// credential resolves to.
    #[serde(default)]
    tenant: Option<String>,
}

/// Parses the `signal` field. Only the three signals the fold task itself
/// covers are accepted; the rest are control-plane shards with no snapshot to
/// fold.
fn parse_signal(raw: &str) -> Option<Signal> {
    match raw {
        "metrics" => Some(Signal::Metrics),
        "logs" => Some(Signal::Logs),
        "spans" => Some(Signal::Spans),
        _ => None,
    }
}

async fn handle(State(state): State<OnDemandFoldState>, req: Request<Body>) -> Response {
    match run(&state, req).await {
        Ok(response) => response,
        Err(err) => err.into_response(),
    }
}

async fn run(state: &OnDemandFoldState, req: Request<Body>) -> Result<Response, ApiError> {
    let headers = req.headers().clone();
    let tenant = authenticate(state, &headers)?;
    let tenant_hash = tenant.hash();

    let body = axum::body::to_bytes(req.into_body(), MAX_BODY_BYTES)
        .await
        .map_err(|e| ApiError::bad_request(format!("could not read request body: {e}")))?;
    let body: FoldBody = serde_json::from_slice(&body)
        .map_err(|e| ApiError::bad_request(format!("invalid JSON request body: {e}")))?;

    let signal = parse_signal(&body.signal).ok_or_else(|| {
        ApiError::bad_request(format!(
            "unknown signal {:?}; expected one of \"metrics\", \"logs\", \"spans\"",
            body.signal
        ))
    })?;

    if let Some(named) = &body.tenant
        && TenantId::new(named.clone()).hash() != tenant_hash
    {
        return Err(ApiError {
            status: StatusCode::FORBIDDEN,
            error_type: "forbidden",
            message: "the tenant named in the request body is not the authenticated tenant"
                .to_string(),
        });
    }

    let now_ns = state.clock.now_ns();
    let default_retention_ns = state.retention.window_for(&tenant_hash);

    // The admission gate (module docs): a concurrent call for this
    // (tenant, signal) joins the fold already running instead of starting a
    // second one over the same objects.
    let (outcome, role) = state
        .in_flight
        .run((tenant_hash, signal), || async {
            fold_once_on_gate(
                &state.catalog,
                state.store.as_ref(),
                &tenant_hash,
                signal,
                state.folder_id,
                now_ns,
                default_retention_ns,
                state.fold_interval,
                state.read_gate.as_deref(),
            )
            .await
            .map(Arc::new)
            .map_err(Arc::new)
        })
        .await;

    let result = outcome.map_err(|err| {
        // Same redaction discipline as the query surfaces: a `CatalogError`
        // embeds the physical object key, and the tenant hash inside it, so
        // the full error is logged server-side and the caller gets a
        // class-level message. A lost leader (the coalesced-into call was
        // cancelled, typically a client disconnect) is reported the same way:
        // nothing is known about the fold's outcome, and the call is
        // retryable.
        match &err {
            SingleFlightError::Upstream(err) => tracing::warn!(
                tenant = %tenant_hash.to_hex(),
                signal = ?signal,
                error = %err,
                "on-demand catalog fold failed"
            ),
            SingleFlightError::LeaderLost => tracing::warn!(
                tenant = %tenant_hash.to_hex(),
                signal = ?signal,
                "on-demand catalog fold: the fold this call coalesced into was cancelled"
            ),
        }
        ApiError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            error_type: "unavailable",
            message: "the catalog fold could not complete; retry".to_string(),
        }
    })?;

    let coalesced = role == Role::Follower;
    tracing::info!(
        tenant = %tenant_hash.to_hex(),
        signal = ?signal,
        outcome = result.outcome.as_str(),
        coalesced,
        watermark_hour = ?result.report.as_ref().and_then(|r| r.watermark_hour),
        "on-demand catalog fold complete"
    );

    let mut payload = json!({
        "status": result.outcome.as_str(),
        "published": result.outcome == FoldOutcome::Published,
        "head_advanced": result.head_advanced,
        "message": result.outcome.message(),
        "tenant_hash": tenant_hash.to_hex(),
        "signal": body.signal,
        // `true` when this request did not run the fold itself but coalesced
        // into one already in flight for the same (tenant, signal) and is
        // reporting that fold's outcome. The catalog state the outcome
        // describes is this request's answer either way; what differs is
        // which request paid for it.
        "coalesced": coalesced,
        "classify_get_requests": result.classify_get_requests,
    });
    if let Some(report) = &result.report {
        // `as_object_mut` is `Some` for the literal above, which is an object;
        // the fields are merged rather than nested so a small response stays
        // one flat record an operator can read at a glance.
        if let Some(map) = payload.as_object_mut() {
            map.insert("watermark_hour".into(), json!(report.watermark_hour));
            map.insert(
                "previous_watermark_hour".into(),
                json!(report.previous_watermark_hour),
            );
            map.insert("rebuilt".into(), json!(report.rebuilt));
            map.insert("buckets_folded".into(), json!(report.buckets_folded));
            map.insert("entry_count".into(), json!(report.entry_count));
            map.insert("parts_total".into(), json!(report.parts_total));
            map.insert("list_requests".into(), json!(report.list_requests));
            map.insert("get_requests".into(), json!(report.get_requests));
            map.insert("put_requests".into(), json!(report.put_requests));
        }
    }
    Ok((StatusCode::OK, axum::Json(payload)).into_response())
}

/// One on-demand fold, with the outcome classified. Separated from the HTTP
/// layer so a test drives the three outcomes without a transport, exactly as
/// [`crate::maintain::run_tick`] is separated from its timer.
///
/// `now_ns` is the caller's clock reading: this function never reads a clock,
/// so the sealing window is deterministic under test.
///
/// `fold_interval` is the rate gate: a `HEAD` published within it of `now_ns`
/// returns [`FoldOutcome::Throttled`] before any listing. `Duration::ZERO`
/// disables the gate (a HEAD's age is always non-negative), which is how the
/// direct-call tests exercise the fold outcomes without throttling.
///
/// Classification needs the `HEAD` object from before the fold, because
/// [`Catalog::fold`]'s own report cannot distinguish the non-publishing cases
/// on its own:
///
/// - A fold that loses the `HEAD` CAS re-reads `HEAD`, finds the winner's
///   watermark already covers its own, and returns a `no_op` report --
///   identical in shape to the report for "nothing has sealed". The `HEAD`
///   object tells them apart: unchanged means nothing happened, changed means
///   somebody else published while this call was folding.
/// - A fold whose sealing watermark advanced over hours that held no commits
///   rewrites `HEAD` and reports `no_op: false`, having folded nothing. The
///   two `HEAD`s' entry sets tell that apart from a fold that really changed
///   the snapshot's content (see [`snapshot_content_changed`]).
#[allow(clippy::too_many_arguments)]
pub async fn fold_once(
    catalog: &Arc<Catalog>,
    store: &dyn ObjectStoreBackend,
    tenant: &TenantHash,
    signal: Signal,
    folder_id: Uuid,
    now_ns: i64,
    default_retention_ns: Option<i64>,
    fold_interval: Duration,
) -> Result<OnDemandFold, CatalogError> {
    fold_once_on_gate(
        catalog,
        store,
        tenant,
        signal,
        folder_id,
        now_ns,
        default_retention_ns,
        fold_interval,
        None,
    )
    .await
}

/// [`fold_once`], decoding the snapshot parts the outcome classification
/// compares on `read_gate` under the `fold` site (ADR-1702), each part one job
/// sized by its length that owns the fetched bytes.
#[allow(clippy::too_many_arguments)]
pub async fn fold_once_on_gate(
    catalog: &Arc<Catalog>,
    store: &dyn ObjectStoreBackend,
    tenant: &TenantHash,
    signal: Signal,
    folder_id: Uuid,
    now_ns: i64,
    default_retention_ns: Option<i64>,
    fold_interval: Duration,
    read_gate: Option<&ReadGate>,
) -> Result<OnDemandFold, CatalogError> {
    let mut gets = 0u64;
    let before = read_head(store, tenant, signal, &mut gets)
        .await
        .map_err(CatalogError::Store)?;

    // Rate gate (see the module docs' "# Admission"): if a fold published this
    // HEAD more recently than the fold interval, decline rather than repeat a
    // LIST/GET/PUT sequence a sequential caller would otherwise pay per call.
    // `SingleFlight` above only deduplicates *concurrent* calls, so this is the
    // gate that bounds rate. A zero interval never trips (age is always `>= 0`),
    // which is how the direct-call tests opt out. The `before` read is the one
    // this gate needs, so it costs no extra GET.
    if let Some(bytes) = &before
        && let Ok(head) = decode_head(bytes)
        && crate::fold::head_is_fresh(head.created_unix_ns, now_ns, fold_interval)
    {
        return Ok(OnDemandFold {
            outcome: FoldOutcome::Throttled,
            report: None,
            head_advanced: false,
            classify_get_requests: gets,
        });
    }

    if crate::compat::fold_compat_gate(catalog, tenant, signal, now_ns).is_err() {
        return Err(CatalogError::InvalidConfig(
            "the sys/compat write policy refuses a catalog family this fold writes",
        ));
    }
    match catalog
        .fold(tenant, signal, folder_id, now_ns, &[], default_retention_ns)
        .await
    {
        Ok(report) if !report.no_op => {
            // `HEAD` was rewritten by this call. Whether anything was
            // *eligible* is a second question: an ingest hour that seals while
            // holding no commit still advances the watermark, and the
            // resulting snapshot names exactly the entries the previous one
            // did. Only the entry set answers that. Entry totals do not: a
            // single fold can fold new commits in and drop entries through a
            // retention tombstone, and if those cancel, the total is
            // unchanged over content that is not.
            let after = match read_head(store, tenant, signal, &mut gets).await {
                Ok(after) => after,
                Err(err) => {
                    // The fold published; only the check of what it published
                    // failed. `nothing_eligible` is a definite negative claim,
                    // so it is never the answer to a check that did not run.
                    tracing::warn!(
                        tenant = %tenant.to_hex(),
                        signal = ?signal,
                        error = %err,
                        "on-demand catalog fold: HEAD unreadable after a publishing fold; \
                         reporting published without the content comparison"
                    );
                    return Ok(OnDemandFold {
                        outcome: FoldOutcome::Published,
                        report: Some(report),
                        head_advanced: true,
                        classify_get_requests: gets,
                    });
                }
            };
            let changed = snapshot_content_changed(
                catalog,
                store,
                tenant,
                signal,
                before.as_deref(),
                after.as_deref(),
                &mut gets,
                read_gate,
            )
            .await;
            let outcome = if changed {
                FoldOutcome::Published
            } else {
                FoldOutcome::NothingEligible
            };
            Ok(OnDemandFold {
                outcome,
                report: Some(report),
                head_advanced: true,
                classify_get_requests: gets,
            })
        }
        Ok(report) => {
            let after = read_head(store, tenant, signal, &mut gets)
                .await
                .map_err(CatalogError::Store)?;
            let outcome = if after == before {
                FoldOutcome::NothingEligible
            } else {
                FoldOutcome::LostCas
            };
            Ok(OnDemandFold {
                outcome,
                report: Some(report),
                head_advanced: false,
                classify_get_requests: gets,
            })
        }
        // The catalog retries a losing CAS internally and only surfaces this
        // once its retry budget is spent, which takes a sustained run of
        // concurrent winners. It is still a lost race, not corruption, so it
        // is reported as one rather than as a fold failure.
        Err(CatalogError::FoldCasRetriesExhausted { attempts, .. }) => {
            tracing::info!(
                tenant = %tenant.to_hex(),
                signal = ?signal,
                attempts,
                "on-demand catalog fold exhausted its HEAD CAS retries; concurrent folders won"
            );
            Ok(OnDemandFold {
                outcome: FoldOutcome::LostCas,
                report: None,
                head_advanced: false,
                classify_get_requests: gets,
            })
        }
        Err(err) => Err(err),
    }
}

/// The current `HEAD` object's bytes, or `None` when no fold has ever
/// published for this `(tenant, signal)`. Read directly rather than through
/// the catalog's cached view: this is the before/after identity the outcome
/// classification turns on, so a cached answer would be exactly wrong.
async fn read_head(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantHash,
    signal: Signal,
    gets: &mut u64,
) -> Result<Option<Vec<u8>>, StoreError> {
    *gets += 1;
    match store
        .get(&crate::fold::head_key(tenant, signal), GetRange::Full)
        .await
    {
        Ok(got) => Ok(Some(got.data.to_vec())),
        Err(StoreError::NotFound) => Ok(None),
        Err(err) => Err(err),
    }
}

/// Snapshot parts read to compare two `HEAD`s' entry sets, per side. Only
/// parts whose content actually changed are ever read (see
/// [`snapshot_content_changed`]): a watermark-only rewrite changes exactly one
/// (the tail), and a rebuild that re-derives the same entries changes none,
/// because a part's `blake3` is over its bytes. A remainder larger than this
/// means many parts' contents differ, which is already the answer, so the cap
/// bounds the comparison's cost without changing what it concludes.
const MAX_COMPARED_PARTS: usize = 8;

/// Whether the entry set named by `HEAD` differs between `before` and `after`.
///
/// This never errors: it answers the classification question, and the fold it
/// classifies has already published. When the comparison cannot be completed
/// (an undecodable `HEAD`, a part that has since been swept, a part whose
/// entries do not match the count `HEAD` declares for it, a remainder past
/// [`MAX_COMPARED_PARTS`], a memory budget that cannot admit the entry id
/// sets) it answers `true` and logs, because
/// `nothing_eligible` asserts that no commit entered or left the snapshot and
/// that is not something an incomplete comparison has shown.
///
/// The comparison is cheap in every ordinary case. Parts are content
/// addressed, so a part carrying the same `blake3` on both sides holds the
/// same entries by construction and needs no read; its retired hours, which
/// take entries out of the snapshot without changing those bytes, are
/// compared from the two refs. Only the remainder on each side is fetched and
/// decoded.
///
/// The id sets the comparison accumulates are charged to `catalog`'s memory
/// budget before any part is read, [`ID_SET_BYTES_PER_ENTRY`] per compared
/// entry from the `entry_count` each differing part declares in `HEAD`, and
/// the charge is held until the comparison has its answer.
#[allow(clippy::too_many_arguments)]
async fn snapshot_content_changed(
    catalog: &Arc<Catalog>,
    store: &dyn ObjectStoreBackend,
    tenant: &TenantHash,
    signal: Signal,
    before: Option<&[u8]>,
    after: Option<&[u8]>,
    gets: &mut u64,
    read_gate: Option<&ReadGate>,
) -> bool {
    let after = match after.map(decode_head) {
        Some(Ok(head)) => head,
        other => {
            tracing::warn!(
                tenant = %tenant.to_hex(),
                signal = ?signal,
                present = other.is_some(),
                "on-demand catalog fold: the new HEAD did not decode; \
                 reporting published without the content comparison"
            );
            return true;
        }
    };
    // An absent previous HEAD is the empty snapshot, which is a real
    // comparand: a first fold over hours that hold nothing publishes a HEAD
    // naming zero entries, and nothing was eligible for it either. A present
    // but undecodable one is not, and falls through to the mismatch below.
    let before: Option<SnapshotHead> = match before.map(decode_head) {
        None => None,
        Some(Ok(head)) => Some(head),
        Some(Err(err)) => {
            tracing::warn!(
                tenant = %tenant.to_hex(),
                signal = ?signal,
                error = %err,
                "on-demand catalog fold: the previous HEAD did not decode; \
                 reporting published without the content comparison"
            );
            return true;
        }
    };
    let before_parts: &[SnapshotPartRef] = before.as_ref().map_or(&[], |head| &head.parts);

    if retired_hours_changed(before_parts, &after.parts) {
        return true;
    }
    if entry_total(before_parts) != entry_total(&after.parts) {
        return true;
    }
    let before_only = parts_absent_from(before_parts, &after.parts);
    let after_only = parts_absent_from(&after.parts, before_parts);
    if before_only.is_empty() && after_only.is_empty() {
        return false;
    }
    if before_only.len() > MAX_COMPARED_PARTS || after_only.len() > MAX_COMPARED_PARTS {
        tracing::warn!(
            tenant = %tenant.to_hex(),
            signal = ?signal,
            before_only = before_only.len(),
            after_only = after_only.len(),
            "on-demand catalog fold: too many parts differ to compare entry sets; \
             reporting published"
        );
        return true;
    }
    let compared_entries =
        compared_entry_total(&before_only).saturating_add(compared_entry_total(&after_only));
    let wanted = compared_entries.saturating_mul(ID_SET_BYTES_PER_ENTRY);
    // Held until the comparison ends, after both id sets drop; sized from
    // HEAD's entry counts so a refusal costs no read.
    let _id_sets = match catalog.memory_budget().reserve_best_effort(wanted) {
        Ok(reservation) => reservation,
        Err(err) => {
            tracing::warn!(
                tenant = %tenant.to_hex(),
                signal = ?signal,
                before_only = before_only.len(),
                after_only = after_only.len(),
                compared_entries,
                wanted_bytes = wanted,
                error = %err,
                "on-demand catalog fold: the memory budget refused the entry-set comparison; \
                 reporting published"
            );
            return true;
        }
    };
    let (Some(before_entries), Some(after_entries)) = (
        read_entry_ids(
            catalog,
            store,
            tenant,
            signal,
            &before_only,
            gets,
            read_gate,
        )
        .await,
        read_entry_ids(catalog, store, tenant, signal, &after_only, gets, read_gate).await,
    ) else {
        return true;
    };
    before_entries != after_entries
}

/// Entries named across a `HEAD`'s parts.
fn entry_total(parts: &[SnapshotPartRef]) -> u64 {
    parts.iter().map(|part| part.entry_count).sum()
}

/// Whether a part both sides name by `blake3` carries different retired hours
/// on each: retiring an hour drops its entries from the snapshot while the
/// part's bytes, and so its `entry_count`, stay the same (ADR-3939 decision
/// 6).
fn retired_hours_changed(before: &[SnapshotPartRef], after: &[SnapshotPartRef]) -> bool {
    let retired: BTreeMap<&[u8], &[u32]> = before
        .iter()
        .map(|part| (part.blake3.as_slice(), part.retired_hours.as_slice()))
        .collect();
    after.iter().any(|part| {
        retired
            .get(part.blake3.as_slice())
            .is_some_and(|hours| *hours != part.retired_hours.as_slice())
    })
}

/// Entries named across the parts a comparison reads.
fn compared_entry_total(parts: &[&SnapshotPartRef]) -> u64 {
    parts
        .iter()
        .fold(0, |total, part| total.saturating_add(part.entry_count))
}

/// The parts of `parts` whose bytes no part of `other` also names. Matching is
/// on `blake3` alone: it is the hash of the part's full bytes, and the part
/// key embeds a prefix of it, so equal hashes mean equal entries. A matched
/// pair's retired hours are [`retired_hours_changed`]'s question.
fn parts_absent_from<'a>(
    parts: &'a [SnapshotPartRef],
    other: &[SnapshotPartRef],
) -> Vec<&'a SnapshotPartRef> {
    let present: BTreeSet<&[u8]> = other.iter().map(|part| part.blake3.as_slice()).collect();
    parts
        .iter()
        .filter(|part| !present.contains(part.blake3.as_slice()))
        .collect()
}

/// One snapshot entry's identity plus the object it names:
/// `(level, shard, ingest_hour_bucket, writer_id, writer_epoch, writer_seq,
/// content_hash)`. The leading tuple is the fold's own dedup key
/// (`ravel_catalog::EntryIdentity`); `content_hash` is carried too so a
/// rewritten entry for one identity counts as a change.
type EntryId = (u32, u32, u32, Vec<u8>, u64, u64, Vec<u8>);

/// The largest `writer_id` a snapshot part admits: `decode_part` validates it
/// at 16 bytes for a level-0 entry and 32 bytes for a level-1 entry, whose
/// slot carries the compaction record's `input_set_hash`.
const MAX_WRITER_ID_LEN: u64 = 32;
/// The `content_hash` length `decode_part` validates for every entry.
const CONTENT_HASH_LEN: u64 = 32;

/// Bytes charged to the memory budget per entry an id set will hold. An
/// [`EntryId`] is 80 bytes inline on a 64-bit target (two 24-byte `Vec`
/// headers, two `u64`, three `u32` padded to 32), and its two `Vec`s hold at
/// most [`MAX_WRITER_ID_LEN`] + [`CONTENT_HASH_LEN`] = 64 heap bytes, a
/// level-1 entry's. A `BTreeSet` keeps its nodes at least half full, so its
/// key storage is at most twice the keys' size: 2 x (80 + 64) = 288. This
/// bounds the set's own storage, not the transient memory of a part's decode,
/// which [`Catalog::decode_tenant_part`] charges separately.
const ID_SET_BYTES_PER_ENTRY: u64 =
    2 * (std::mem::size_of::<EntryId>() as u64 + MAX_WRITER_ID_LEN + CONTENT_HASH_LEN);
#[cfg(target_pointer_width = "64")]
const _: () = assert!(
    ID_SET_BYTES_PER_ENTRY == 288,
    "sized for an 80-byte EntryId holding a 32-byte writer_id and a 32-byte content_hash"
);

/// Every entry identity across `parts`, or `None` if any part could not be
/// read or decoded, or holds a different number of entries than its
/// `entry_count` in `HEAD` (the caller then declines to claim the sets are
/// equal). The id-set charge is sized from those declared counts, so a part
/// holding more would grow the set past it.
///
/// Each part is decoded through [`Catalog::decode_tenant_part`], so a part
/// whose header names another tenant is refused before its entries are read
/// and counted on `catalog`'s isolation-breach counter. The reservation
/// `decode_tenant_part` returns covers the decoded part and is released once
/// that part's entries have been moved into the id set; the id set itself is
/// charged by the reservation [`snapshot_content_changed`] takes before
/// calling this, sized from the parts' `entry_count`.
async fn read_entry_ids(
    catalog: &Arc<Catalog>,
    store: &dyn ObjectStoreBackend,
    tenant: &TenantHash,
    signal: Signal,
    parts: &[&SnapshotPartRef],
    gets: &mut u64,
    read_gate: Option<&ReadGate>,
) -> Option<BTreeSet<EntryId>> {
    let mut ids = BTreeSet::new();
    for part in parts {
        *gets += 1;
        let bytes = match store.get(&part.key, GetRange::Full).await {
            Ok(got) => got.data,
            Err(err) => {
                tracing::warn!(
                    tenant = %tenant.to_hex(),
                    signal = ?signal,
                    key = %part.key,
                    error = %err,
                    "on-demand catalog fold: a snapshot part named by HEAD could not be read"
                );
                return None;
            }
        };
        let size = bytes.len() as u64;
        #[cfg(test)]
        let inject_panic = tests::part_decode_panics(&part.key);
        let job_catalog = Arc::clone(catalog);
        let job_tenant = *tenant;
        let decode = move || {
            #[cfg(test)]
            assert!(!inject_panic, "injected snapshot part decode panic");
            job_catalog.decode_tenant_part(&job_tenant, &bytes)
        };
        let decoded = match read_gate {
            Some(gate) => gate
                .run(ReadSite::Fold, JobSize::Bytes(size), decode)
                .await
                .unwrap_or_else(|err| {
                    Err(TenantPartError::Corrupt(SnapshotFormatError::DecodeJob(
                        err,
                    )))
                }),
            None => decode(),
        };
        let (decoded, _decode_charge) = match decoded {
            Ok(decoded) => decoded,
            Err(TenantPartError::ForeignTenant { expected, actual }) => {
                tracing::warn!(
                    tenant = %tenant.to_hex(),
                    signal = ?signal,
                    key = %part.key,
                    expected = %expected,
                    actual = %actual,
                    "on-demand catalog fold: a snapshot part named by HEAD names another \
                     tenant; refusing to read it (isolation fault)"
                );
                return None;
            }
            Err(TenantPartError::MemoryExhausted(err)) => {
                tracing::warn!(
                    tenant = %tenant.to_hex(),
                    signal = ?signal,
                    key = %part.key,
                    error = %err,
                    "on-demand catalog fold: the memory budget refused a snapshot part's decode"
                );
                return None;
            }
            Err(TenantPartError::Corrupt(err)) => {
                tracing::warn!(
                    tenant = %tenant.to_hex(),
                    signal = ?signal,
                    key = %part.key,
                    error = %err,
                    "on-demand catalog fold: a snapshot part named by HEAD did not decode"
                );
                return None;
            }
        };
        if decoded.entries.len() as u64 != part.entry_count {
            tracing::warn!(
                tenant = %tenant.to_hex(),
                signal = ?signal,
                key = %part.key,
                declared = part.entry_count,
                decoded = decoded.entries.len(),
                "on-demand catalog fold: a snapshot part holds a different entry count \
                 than HEAD declares for it"
            );
            return None;
        }
        for entry in decoded.entries {
            ids.insert((
                entry.level,
                entry.shard,
                entry.ingest_hour_bucket,
                entry.writer_id,
                entry.writer_epoch,
                entry.writer_seq,
                entry.content_hash,
            ));
        }
    }
    Some(ids)
}

fn authenticate(state: &OnDemandFoldState, headers: &HeaderMap) -> Result<TenantId, ApiError> {
    state.tenant_resolver.resolve(headers).map_err(|err| {
        // The same discipline the fold path applies to a catalog fault: the
        // caller gets a class-level answer, the server keeps the error. A
        // resolver that failed because its durable auth map was unreachable
        // is a deployment fault, not a bad credential, and a bare 401 leaves
        // no trace of it anywhere.
        tracing::warn!(
            error = %err,
            route = FOLD_ROUTE,
            "on-demand catalog fold: tenant resolution failed"
        );
        ApiError {
            status: StatusCode::UNAUTHORIZED,
            error_type: "unauthorized",
            message: "authentication required".to_string(),
        }
    })
}

/// The endpoint's error shape, mirroring the sibling query endpoints' typed
/// JSON body.
struct ApiError {
    status: StatusCode,
    error_type: &'static str,
    message: String,
}

impl ApiError {
    fn bad_request(message: String) -> Self {
        ApiError {
            status: StatusCode::BAD_REQUEST,
            error_type: "bad_data",
            message,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            axum::Json(json!({
                "status": "error",
                "errorType": self.error_type,
                "error": self.message,
            })),
        )
            .into_response()
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    use axum::http::Request as HttpRequest;
    use bytes::Bytes;
    use prost::Message as _;
    use ravel_catalog::CatalogConfig;
    use ravel_commit::publish::{self, RetryPolicy};
    use ravel_commit::record::{self, NewCommitRecord};
    use ravel_ingest::SystemClock;
    use ravel_logseg::{
        AttrValue, LogRecord, ObjectIdentity, RlogConfig, RlogWriter, stream_attrs_bytes,
    };
    use ravel_object_store::PutOptions;
    use ravel_object_store::fault::{FaultStore, Occurrence, Op};
    use ravel_object_store::memory::MemoryStore;
    use ravel_proto::commit::v1::RetentionTombstone;
    use ravel_query::http::StaticBearerTokenResolver;
    use ravel_types::logstream::log_stream_id;
    use tower::ServiceExt;

    const NS_PER_HOUR: i64 = 3_600_000_000_000;
    const TOKEN: &str = "operator-token";

    /// A fixed "now" well past any real ingest hour used below, so the
    /// sealing arithmetic in these tests never depends on the wall clock.
    const NOW_NS: i64 = 100_000 * NS_PER_HOUR;

    fn catalog(store: Arc<dyn ObjectStoreBackend>) -> Arc<Catalog> {
        Arc::new(
            Catalog::new(
                store,
                CatalogConfig {
                    shard_count: 1,
                    ..CatalogConfig::default()
                },
            )
            .expect("build catalog"),
        )
    }

    /// Seeds one durable log flush (a real RLOG object plus its commit
    /// record) at `ingest_hour`, the same shape `tests/fold_e2e.rs` seeds.
    /// Writing the commit at a chosen hour, rather than ingesting live, is
    /// what makes the sealing window deterministic: the fold's eligibility
    /// depends on `now_ns - end(ingest_hour)`, and both are chosen here.
    async fn seed_log_commit(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantId,
        ingest_hour: u32,
        seq: u64,
    ) {
        let tenant_hash = tenant.hash();
        let shard = 0u32;
        let writer_id = Uuid::from_u128(0x0000_0000_0000_0000_0000_0000_0000_0007);
        let epoch = 1u64;

        let resource_attrs = vec![(
            "service.name".to_string(),
            AttrValue::Str("checkout".to_string()),
        )];
        let stream_attrs = stream_attrs_bytes(&resource_attrs, "", "", &[]);
        let stream_id = log_stream_id(&resource_attrs, "", "", &[]);
        let created_unix_ns = i64::from(ingest_hour) * NS_PER_HOUR;

        let identity = ObjectIdentity {
            tenant_hash: tenant_hash.0,
            shard,
            writer_id: writer_id.into_bytes(),
            writer_epoch: epoch,
            writer_seq: seq,
        };
        let mut writer = RlogWriter::new(RlogConfig::default(), identity);
        writer
            .push(LogRecord {
                stream_id,
                stream_attrs,
                ts_ns: created_unix_ns,
                observed_ts_ns: created_unix_ns,
                severity_num: 9,
                severity_text: "INFO".to_string(),
                body: "checkout completed".to_string(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            })
            .expect("push log record");
        let bytes = writer.finish().expect("finish RLOG object");

        let content_hash = [0x5au8; 32];
        let data_key = ravel_commit::keys::data_key(
            &tenant_hash,
            Signal::Logs,
            shard,
            writer_id,
            epoch,
            seq,
            &content_hash,
        )
        .expect("build data key");
        store
            .put(
                &data_key,
                Bytes::from(bytes),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put RLOG object");

        let commit = record::build(NewCommitRecord {
            tenant_hash,
            signal: Signal::Logs,
            shard,
            writer_id,
            writer_epoch: epoch,
            writer_seq: seq,
            object_size: 0,
            content_hash,
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: created_unix_ns,
            max_event_ts_ns: created_unix_ns,
            min_ingest_ts_ns: created_unix_ns,
            max_ingest_ts_ns: created_unix_ns,
            segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
            created_unix_ns,
            ingest_hour_bucket: ingest_hour,
        })
        .expect("build commit record");
        publish::publish(store, &commit, &RetryPolicy::default())
            .await
            .expect("publish commit record");
    }

    /// Happy path: a tenant with a long-sealed ingest hour folds, the outcome
    /// is `published`, and the snapshot the response claims really exists --
    /// `HEAD` is present and names a part object that is present too.
    #[tokio::test]
    async fn an_eligible_tenant_folds_and_publishes_a_snapshot() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("fold-on-demand-eligible");
        let tenant_hash = tenant.hash();
        // Three hours behind `now`, well past the default sealing sum of
        // max_flush_lifetime (1h) + clock_skew_allowance (5m) +
        // fold_safety_margin (15m).
        let sealed_hour = (NOW_NS / NS_PER_HOUR - 3) as u32;
        seed_log_commit(store.as_ref(), &tenant, sealed_hour, 0).await;

        let catalog = catalog(store.clone());
        let result = fold_once(
            &catalog,
            store.as_ref(),
            &tenant_hash,
            Signal::Logs,
            Uuid::from_u128(1),
            NOW_NS,
            None,
            Duration::ZERO,
        )
        .await
        .expect("fold");

        assert_eq!(
            result.outcome,
            FoldOutcome::Published,
            "a sealed hour must publish"
        );
        let report = result.report.expect("a published fold carries a report");
        assert_eq!(report.watermark_hour, Some(sealed_hour));
        assert_eq!(report.entry_count, 1, "the seeded commit must be folded in");

        // The claimed snapshot exists: HEAD is readable, and every part it
        // names is present in the store.
        let head_bytes = store
            .get(
                &crate::fold::head_key(&tenant_hash, Signal::Logs),
                GetRange::Full,
            )
            .await
            .expect("HEAD present after a published fold");
        let head = ravel_catalog::decode_head(&head_bytes.data).expect("decode HEAD");
        assert_eq!(head.watermark_hour, sealed_hour);
        assert!(!head.parts.is_empty(), "a published HEAD names parts");
        for part in &head.parts {
            store
                .get(&part.key, GetRange::Full)
                .await
                .unwrap_or_else(|err| panic!("part {} named by HEAD is missing: {err}", part.key));
        }
    }

    /// Nothing-eligible path: the tenant's only write lands in the current
    /// hour, which cannot be sealed yet. The outcome is exactly
    /// `nothing_eligible` -- not a failure, and not a claimed publish -- in
    /// both shapes it takes: the first call moves the sealing watermark over
    /// hours holding nothing (`head_advanced: true`, zero entries), and the
    /// second, with the watermark already there, leaves HEAD untouched
    /// (`head_advanced: false`). Neither may claim a publish, because the
    /// operator's write is still unsealed in both.
    #[tokio::test]
    async fn a_tenant_with_unsealable_writes_reports_nothing_eligible() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("fold-on-demand-unsealed");
        let tenant_hash = tenant.hash();
        // The hour `now` sits in: it has not even ended, let alone aged out
        // the sealing sum.
        let current_hour = (NOW_NS / NS_PER_HOUR) as u32;
        seed_log_commit(store.as_ref(), &tenant, current_hour, 0).await;

        let catalog = catalog(store.clone());
        let result = fold_once(
            &catalog,
            store.as_ref(),
            &tenant_hash,
            Signal::Logs,
            Uuid::from_u128(1),
            NOW_NS,
            None,
            Duration::ZERO,
        )
        .await
        .expect("fold");

        assert_eq!(
            result.outcome,
            FoldOutcome::NothingEligible,
            "a write in the current hour is not sealable, so nothing is eligible"
        );
        let report = result.report.expect("the fold carries a report");
        assert_eq!(
            report.entry_count, 0,
            "the unsealed write must not appear in the snapshot"
        );
        assert!(
            result.head_advanced,
            "the sealing watermark still moves over the empty hours behind it"
        );

        // Second call, same clock: the watermark is already where the sealing
        // rule allows, so this one is a true no-op and leaves HEAD alone.
        let again = fold_once(
            &catalog,
            store.as_ref(),
            &tenant_hash,
            Signal::Logs,
            Uuid::from_u128(1),
            NOW_NS,
            None,
            Duration::ZERO,
        )
        .await
        .expect("second fold");
        assert_eq!(
            again.outcome,
            FoldOutcome::NothingEligible,
            "still nothing sealable, so still nothing eligible"
        );
        assert!(!again.head_advanced, "HEAD must be left untouched");
        assert!(
            again.report.expect("the fold carries a report").no_op,
            "the underlying fold must be a no-op"
        );
    }

    /// Publishes a retention tombstone for `(shard, ingest_hour_bucket)` on
    /// the logs signal. The fold classifies a bucket as tombstoned from the
    /// key shape alone and never reads the body, so a minimal valid record is
    /// enough (matching `ravel_catalog::fold`'s own fixture).
    async fn publish_retention_tombstone(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        shard: u32,
        ingest_hour_bucket: u32,
    ) {
        let record = RetentionTombstone {
            format_version: 1,
            tenant_hash: tenant.0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Logs).into(),
            shard,
            ingest_hour_bucket,
            retired_at_ns: 0,
            retention_window_ns: 0,
            record_count_observed: 0,
        };
        let key = ravel_commit::keys::retention_tombstone_key_for(&record).expect("tombstone key");
        store
            .put(
                &key,
                Bytes::from(record.encode_to_vec()),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put retention tombstone");
    }

    /// The outcome must turn on what the snapshot names, not on how many
    /// entries it names. One fold folds a newly sealed commit in and, in the
    /// same pass, applies a retention tombstone that drops an older bucket:
    /// the entry total is identical on both sides while `HEAD` names
    /// different content. That is a publish, and answering `nothing_eligible`
    /// to it would tell an operator their fold did nothing when it moved
    /// their catalog.
    #[tokio::test]
    async fn a_fold_whose_additions_and_retirements_cancel_still_reports_published() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("fold-on-demand-cancelling");
        let tenant_hash = tenant.hash();
        let base_hour = NOW_NS / NS_PER_HOUR;
        // Both sealed at NOW_NS (the watermark there is base_hour - 3).
        let retired_hour = (base_hour - 5) as u32;
        let kept_hour = (base_hour - 4) as u32;
        // Sealed only at NOW_NS + 2h, so the second fold's watermark advance
        // is what folds it in.
        let added_hour = (base_hour - 2) as u32;

        seed_log_commit(store.as_ref(), &tenant, retired_hour, 0).await;
        seed_log_commit(store.as_ref(), &tenant, kept_hour, 1).await;

        let catalog = catalog(store.clone());
        let first = fold_once(
            &catalog,
            store.as_ref(),
            &tenant_hash,
            Signal::Logs,
            Uuid::from_u128(1),
            NOW_NS,
            None,
            Duration::ZERO,
        )
        .await
        .expect("first fold");
        assert_eq!(first.outcome, FoldOutcome::Published);
        let entries_before = first
            .report
            .expect("the first fold carries a report")
            .entry_count;
        assert_eq!(entries_before, 2, "both seeded hours are folded in");

        // One entry enters and one leaves, in the same fold.
        seed_log_commit(store.as_ref(), &tenant, added_hour, 2).await;
        publish_retention_tombstone(store.as_ref(), &tenant_hash, 0, retired_hour).await;

        let second = fold_once(
            &catalog,
            store.as_ref(),
            &tenant_hash,
            Signal::Logs,
            Uuid::from_u128(1),
            NOW_NS + 2 * NS_PER_HOUR,
            None,
            Duration::ZERO,
        )
        .await
        .expect("second fold");
        let report = second.report.expect("the second fold carries a report");
        // Non-vacuity: the fixture only exercises the defect if the totals
        // really do cancel. If this ever stops holding, the outcome assertion
        // below would pass for the wrong reason.
        assert_eq!(
            report.entry_count, entries_before,
            "the fixture must cancel: an equal entry total over changed content"
        );
        assert!(
            report.watermark_hour > Some(retired_hour),
            "the second fold must have advanced past the retired hour"
        );
        assert_eq!(
            second.outcome,
            FoldOutcome::Published,
            "the snapshot names different content, so this call published"
        );
        assert!(second.head_advanced);

        // What the snapshot names is what changed: the retired hour is gone
        // and the newly sealed one is there.
        let head_bytes = store
            .get(
                &crate::fold::head_key(&tenant_hash, Signal::Logs),
                GetRange::Full,
            )
            .await
            .expect("HEAD present");
        let head = ravel_catalog::decode_head(&head_bytes.data).expect("decode HEAD");
        let mut hours = Vec::new();
        for part in &head.parts {
            let bytes = store
                .get(&part.key, GetRange::Full)
                .await
                .expect("part present");
            let decoded =
                ravel_catalog::decode_part(&bytes.data, &ravel_catalog::PartLimits::default())
                    .expect("part");
            hours.extend(decoded.entries.iter().map(|e| e.ingest_hour_bucket));
        }
        hours.sort_unstable();
        assert_eq!(
            hours,
            vec![kept_hour, added_hour],
            "the retired hour left the snapshot and the newly sealed one entered it"
        );
    }

    /// Declares `user_id` as an I64 key-index column, so a fold with
    /// `build_key_index_leaves` writes leaves for it.
    async fn declare_user_id_key_index(store: &dyn ObjectStoreBackend, tenant: &TenantHash) {
        let mut config = ravel_catalog::TenantConfig {
            typed_attr_columns: Some(vec![ravel_catalog::DeclaredTypedColumn {
                key: "user_id".to_string(),
                ty: ravel_catalog::DeclaredColumnType::I64,
            }]),
            ..ravel_catalog::TenantConfig::new(ravel_catalog::TenantLifecycleState::Active)
        };
        config
            .set_key_index_columns(
                vec!["user_id".to_string()],
                ravel_catalog::StorageLayoutWrite::ReadersRolledOut,
            )
            .expect("declare the key index");
        ravel_catalog::set_tenant_config(store, tenant, &config, 1)
            .await
            .expect("write tenant config");
    }

    /// Seeds one durable log flush at `ingest_hour` whose RLOG object carries
    /// a KEY_IDX section for `user_id`.
    async fn seed_keyed_log_commit(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        ingest_hour: u32,
        seq: u64,
        user_id: i64,
    ) {
        let writer_id = Uuid::from_u128(u128::from(seq) + 1);
        let resource = vec![(
            "service.name".to_string(),
            AttrValue::Str("checkout".to_string()),
        )];
        let ts = i64::from(ingest_hour) * NS_PER_HOUR + 60_000_000_000;
        let mut writer = RlogWriter::new(
            RlogConfig::default(),
            ObjectIdentity {
                tenant_hash: tenant.0,
                shard: 0,
                writer_id: writer_id.into_bytes(),
                writer_epoch: 1,
                writer_seq: seq,
            },
        )
        .with_key_index_fields(vec![(
            "user_id".to_string(),
            ravel_logseg::key_index::KeyType::I64,
        )]);
        writer
            .push(LogRecord {
                stream_id: log_stream_id(&resource, "", "", &[]),
                stream_attrs: stream_attrs_bytes(&resource, "", "", &[]),
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: 9,
                severity_text: "INFO".to_string(),
                body: "checkout completed".to_string(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: vec![("user_id".to_string(), AttrValue::I64(user_id))],
            })
            .expect("push log record");
        let bytes = Bytes::from(writer.finish().expect("finish RLOG object"));
        let commit = record::build(NewCommitRecord {
            tenant_hash: *tenant,
            signal: Signal::Logs,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: seq,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: ts,
            max_event_ts_ns: ts,
            min_ingest_ts_ns: ts,
            max_ingest_ts_ns: ts,
            segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
            created_unix_ns: ts,
            ingest_hour_bucket: ingest_hour,
        })
        .expect("build commit record");
        let data_key = ravel_commit::keys::reconstruct_data_key(&commit).expect("data key");
        publish::put_data_object(store, &data_key, bytes)
            .await
            .expect("put RLOG object");
        publish::publish(store, &commit, &RetryPolicy::default())
            .await
            .expect("publish commit record");
    }

    /// ADR-3939 decision 6: a retention tombstone on a leaf-bearing sealed
    /// day retires its hour in the part's ref and leaves the part's bytes,
    /// `blake3` and `entry_count` as they were. A fold that does only that,
    /// with no new commit, still takes the hour's entries out of the snapshot,
    /// so it published.
    ///
    /// FLIP: drop the `retired_hours_changed` check from
    /// `snapshot_content_changed`, and the outcome reads `NothingEligible`.
    #[tokio::test]
    async fn a_fold_that_only_retires_an_hour_reports_published() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("fold-on-demand-retired-hour").hash();
        // Hours 21 and 22 of the UTC day before the one NOW_NS falls in, and
        // a commit on NOW_NS's own day, so the first fold seals the earlier
        // day into a part of its own.
        let day_start = NOW_NS / NS_PER_HOUR / 24 * 24 - 24;
        let retired_hour = (day_start + 21) as u32;
        let kept_hour = (day_start + 22) as u32;
        let tail_hour = (day_start + 25) as u32;
        declare_user_id_key_index(store.as_ref(), &tenant_hash).await;
        seed_keyed_log_commit(store.as_ref(), &tenant_hash, retired_hour, 0, 1).await;
        seed_keyed_log_commit(store.as_ref(), &tenant_hash, kept_hour, 1, 2).await;
        seed_keyed_log_commit(store.as_ref(), &tenant_hash, tail_hour, 2, 3).await;

        let catalog = Arc::new(
            Catalog::new(
                store.clone(),
                CatalogConfig {
                    shard_count: 1,
                    build_key_index_leaves: true,
                    ..CatalogConfig::default()
                },
            )
            .expect("build catalog"),
        );
        let fold_at = |now_ns| {
            fold_once(
                &catalog,
                store.as_ref(),
                &tenant_hash,
                Signal::Logs,
                Uuid::from_u128(1),
                now_ns,
                None,
                Duration::ZERO,
            )
        };
        let read_parts = || async {
            let bytes = store
                .get(
                    &crate::fold::head_key(&tenant_hash, Signal::Logs),
                    GetRange::Full,
                )
                .await
                .expect("HEAD present");
            decode_head(&bytes.data).expect("decode HEAD").parts
        };

        let first = fold_at(NOW_NS).await.expect("first fold");
        assert_eq!(first.outcome, FoldOutcome::Published);
        let before = read_parts().await;
        assert_eq!(before.len(), 2, "{before:?}");
        assert_eq!(before[0].entry_count, 2, "{before:?}");
        assert!(!before[0].key_index.is_empty(), "the sealed day has leaves");

        publish_retention_tombstone(store.as_ref(), &tenant_hash, 0, retired_hour).await;
        let second = fold_at(NOW_NS + NS_PER_HOUR).await.expect("second fold");
        let after = read_parts().await;
        // Non-vacuity: the retirement must leave the sealed part's bytes and
        // the entry total alone, or the comparison would see a change without
        // reading retired hours.
        let mut expected = before[0].clone();
        expected.retired_hours = vec![retired_hour];
        assert_eq!(after.len(), 2, "{after:?}");
        assert_eq!(after[0], expected, "only the retired hours changed");
        assert_eq!(after[1].entry_count, before[1].entry_count, "{after:?}");
        assert_eq!(
            second.outcome,
            FoldOutcome::Published,
            "the retired hour's entry left the snapshot"
        );
        assert!(second.head_advanced);
    }

    /// The parts of `head` (raw HEAD bytes) as their blake3 set.
    fn part_hashes(head: &[u8]) -> BTreeSet<Vec<u8>> {
        ravel_catalog::decode_head(head)
            .expect("decode HEAD")
            .parts
            .into_iter()
            .map(|part| part.blake3)
            .collect()
    }

    /// ADR-1702 task 10: the outcome classification's snapshot part decodes run
    /// on the read gate under `fold`, one job per part present on only one side
    /// of the comparison, and the outcome is the inline one. The cancelling
    /// fixture above is what makes the classification read parts at all.
    ///
    /// Fails with `read_entry_ids` decoding inline whatever gate it is given:
    /// the count reads `(0, 0)`.
    #[tokio::test]
    async fn snapshot_part_comparison_decodes_run_through_the_read_gate() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("fold-on-demand-gated");
        let tenant_hash = tenant.hash();
        let base_hour = NOW_NS / NS_PER_HOUR;
        let retired_hour = (base_hour - 5) as u32;
        seed_log_commit(store.as_ref(), &tenant, retired_hour, 0).await;
        seed_log_commit(store.as_ref(), &tenant, (base_hour - 4) as u32, 1).await;
        let catalog = catalog(store.clone());
        fold_once(
            &catalog,
            store.as_ref(),
            &tenant_hash,
            Signal::Logs,
            Uuid::from_u128(1),
            NOW_NS,
            None,
            Duration::ZERO,
        )
        .await
        .expect("first fold");
        let head_key = crate::fold::head_key(&tenant_hash, Signal::Logs);
        let before = store
            .get(&head_key, GetRange::Full)
            .await
            .expect("HEAD present")
            .data;

        seed_log_commit(store.as_ref(), &tenant, (base_hour - 2) as u32, 2).await;
        publish_retention_tombstone(store.as_ref(), &tenant_hash, 0, retired_hour).await;
        let gate = Arc::new(ReadGate::new(
            ravel_cpu_gate::CpuGateConfig {
                inline_floor_bytes: 0,
                ..ravel_cpu_gate::CpuGateConfig::with_permits(1)
            },
            Arc::new(ravel_cpu_gate::InstantClock::new()),
        ));
        let second = fold_once_on_gate(
            &catalog,
            store.as_ref(),
            &tenant_hash,
            Signal::Logs,
            Uuid::from_u128(1),
            NOW_NS + 2 * NS_PER_HOUR,
            None,
            Duration::ZERO,
            Some(gate.as_ref()),
        )
        .await
        .expect("second fold");
        assert_eq!(second.outcome, FoldOutcome::Published);

        let after = store
            .get(&head_key, GetRange::Full)
            .await
            .expect("HEAD present")
            .data;
        let (before, after) = (part_hashes(&before), part_hashes(&after));
        let one_sided = before.symmetric_difference(&after).count() as u64;
        assert!(one_sided >= 2, "both sides hold a part the other lacks");
        for site in gate.snapshot().sites {
            let expected = if site.site == ReadSite::Fold {
                (one_sided, 0)
            } else {
                (0, 0)
            };
            assert_eq!((site.jobs, site.inline), expected, "{:?}", site.site);
        }
    }

    /// Key fragments whose snapshot part decode panics in `read_entry_ids`.
    /// Each test names its own tenant's fragment, so tests running in parallel
    /// do not see each other's injection.
    static PANICKING_PART_DECODES: std::sync::Mutex<Vec<String>> =
        std::sync::Mutex::new(Vec::new());

    pub(super) fn part_decode_panics(key: &str) -> bool {
        PANICKING_PART_DECODES
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .any(|fragment| key.contains(fragment.as_str()))
    }

    /// A snapshot part decode that panics on the read gate leaves the outcome
    /// classification unable to compare entry sets, so the route answers
    /// `published` with the fold's report rather than an error, and does not
    /// claim the two snapshots hold the same entries. The fixture is the gated
    /// one above, where every one-sided part goes through the gate.
    #[tokio::test]
    async fn a_failed_part_decode_job_reports_published() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("fold-on-demand-gate-fails");
        let tenant_hash = tenant.hash();
        let base_hour = NOW_NS / NS_PER_HOUR;
        let retired_hour = (base_hour - 5) as u32;
        seed_log_commit(store.as_ref(), &tenant, retired_hour, 0).await;
        seed_log_commit(store.as_ref(), &tenant, (base_hour - 4) as u32, 1).await;
        let catalog = catalog(store.clone());
        fold_once(
            &catalog,
            store.as_ref(),
            &tenant_hash,
            Signal::Logs,
            Uuid::from_u128(1),
            NOW_NS,
            None,
            Duration::ZERO,
        )
        .await
        .expect("first fold");
        seed_log_commit(store.as_ref(), &tenant, (base_hour - 2) as u32, 2).await;
        publish_retention_tombstone(store.as_ref(), &tenant_hash, 0, retired_hour).await;

        PANICKING_PART_DECODES
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(tenant_hash.to_hex());
        let gate = Arc::new(ReadGate::new(
            ravel_cpu_gate::CpuGateConfig {
                inline_floor_bytes: 0,
                ..ravel_cpu_gate::CpuGateConfig::with_permits(1)
            },
            Arc::new(ravel_cpu_gate::InstantClock::new()),
        ));
        let second = fold_once_on_gate(
            &catalog,
            store.as_ref(),
            &tenant_hash,
            Signal::Logs,
            Uuid::from_u128(1),
            NOW_NS + 2 * NS_PER_HOUR,
            None,
            Duration::ZERO,
            Some(gate.as_ref()),
        )
        .await
        .expect("a failed part decode job does not fail the fold route");
        assert_eq!(second.outcome, FoldOutcome::Published);
        assert!(second.head_advanced);
        assert!(second.report.is_some());
        let fold_site = gate
            .snapshot()
            .sites
            .into_iter()
            .find(|site| site.site == ReadSite::Fold)
            .expect("fold site");
        assert!(
            fold_site.jobs >= 1,
            "the injected panic ran on the gate, not inline"
        );
    }

    fn snapshot_entry(seq: u64, hour: u32) -> ravel_proto::catalog::v1::SnapshotEntry {
        ravel_proto::catalog::v1::SnapshotEntry {
            level: 0,
            shard: 0,
            ingest_hour_bucket: hour,
            writer_id: vec![0x07; 16],
            writer_epoch: 1,
            writer_seq: seq,
            content_hash: vec![seq as u8; 32],
            object_size: 100,
            ..Default::default()
        }
    }

    /// Plants a logs HEAD for `head_tenant` naming one part at a key under
    /// `head_tenant`'s prefix, whose bytes are encoded for `part_tenant`. The
    /// HEAD-level reference (blake3, size, hour range) is correct for the
    /// stored bytes, so only the part's own header can tell the tenants
    /// apart. Returns the parts read back from the stored HEAD.
    async fn plant_head_with_part(
        store: &dyn ObjectStoreBackend,
        head_tenant: &TenantHash,
        part_tenant: &TenantHash,
        entries: &[ravel_proto::catalog::v1::SnapshotEntry],
    ) -> Vec<SnapshotPartRef> {
        plant_head_with_part_for(store, head_tenant, part_tenant, entries, 10)
            .await
            .1
    }

    /// Plants a logs HEAD for `tenant` naming one part of its own at `hour`.
    /// The hour is in the part's header and key, so two plants of the same
    /// entries at different hours give two parts with different `blake3`
    /// that hold the same entries. Returns the HEAD bytes written and the
    /// parts read back from them.
    async fn plant_head_with_part_at_hour(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        entries: &[ravel_proto::catalog::v1::SnapshotEntry],
        hour: u32,
    ) -> (Vec<u8>, Vec<SnapshotPartRef>) {
        plant_head_with_part_for(store, tenant, tenant, entries, hour).await
    }

    async fn plant_head_with_part_for(
        store: &dyn ObjectStoreBackend,
        head_tenant: &TenantHash,
        part_tenant: &TenantHash,
        entries: &[ravel_proto::catalog::v1::SnapshotEntry],
        hour: u32,
    ) -> (Vec<u8>, Vec<SnapshotPartRef>) {
        let declared = entries.len() as u64;
        plant_head_declaring(store, head_tenant, part_tenant, entries, hour, declared).await
    }

    /// As [`plant_head_with_part_for`], with the part's `entry_count` in
    /// `HEAD` set to `declared` whatever the part holds.
    async fn plant_head_declaring(
        store: &dyn ObjectStoreBackend,
        head_tenant: &TenantHash,
        part_tenant: &TenantHash,
        entries: &[ravel_proto::catalog::v1::SnapshotEntry],
        hour: u32,
        declared: u64,
    ) -> (Vec<u8>, Vec<SnapshotPartRef>) {
        let signal_code = ravel_commit::signal::to_proto(Signal::Logs) as u32;
        let bytes = ravel_catalog::encode_part(part_tenant.0, signal_code, 1, hour, entries)
            .expect("encode part");
        let key = format!(
            "t/{}/catalog/{}/snap/{hour}.{}.csnap",
            head_tenant.to_hex(),
            Signal::Logs.key_prefix(),
            part_tenant.to_hex()
        );
        let part = SnapshotPartRef {
            key: key.clone(),
            blake3: blake3::hash(&bytes).as_bytes().to_vec(),
            size: bytes.len() as u64,
            entry_count: declared,
            watermark_hour: hour,
            min_hour: hour,
            column_stats: None,
            key_index: Vec::new(),
            retired_hours: Vec::new(),
        };
        store
            .put(&key, Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put part");
        let head = SnapshotHead {
            format_version: ravel_catalog::HEAD_FORMAT_VERSION_1,
            tenant_hash: head_tenant.0.to_vec(),
            signal: signal_code,
            shard_count: 1,
            watermark_hour: hour,
            parts: vec![part],
            postings: None,
            folder_id: vec![0x33; 16],
            created_unix_ns: 0,
            shard_generation_count: 1,
            rollups: None,
        };
        let head_key = crate::fold::head_key(head_tenant, Signal::Logs);
        store
            .put(
                &head_key,
                Bytes::from(ravel_catalog::encode_head(&head).expect("encode HEAD")),
                PutOptions::default(),
            )
            .await
            .expect("put HEAD");
        let stored = store
            .get(&head_key, GetRange::Full)
            .await
            .expect("HEAD present");
        let parts = decode_head(&stored.data).expect("decode HEAD").parts;
        (stored.data.to_vec(), parts)
    }

    /// The larger declared decoded size among `parts`, as the part headers
    /// state it: what one part's decode charges the budget.
    async fn largest_declared_decode(
        store: &dyn ObjectStoreBackend,
        parts: &[&SnapshotPartRef],
    ) -> u64 {
        let mut largest = 0;
        for part in parts {
            let stored = store
                .get(&part.key, GetRange::Full)
                .await
                .expect("part present");
            let declared =
                ravel_catalog::decode_part(&stored.data, &ravel_catalog::PartLimits::default())
                    .expect("decode part")
                    .header
                    .entries_uncompressed_len;
            largest = largest.max(declared);
        }
        largest
    }

    fn budgeted_catalog(
        store: Arc<dyn ObjectStoreBackend>,
        budget: &Arc<ravel_memory::MemoryBudget>,
    ) -> Arc<Catalog> {
        Arc::new(
            Catalog::new(
                store,
                CatalogConfig {
                    shard_count: 1,
                    ..CatalogConfig::default()
                },
            )
            .expect("build catalog")
            .with_memory_budget(budget.clone()),
        )
    }

    /// Two HEADs naming one different part each, both holding the same two
    /// entries: the before side at hour 10, the after side at hour 11.
    /// Returns both HEADs' bytes and the id-set charge the comparison needs,
    /// computed from the parts' declared `entry_count`.
    async fn plant_equal_entry_heads(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
    ) -> (Vec<u8>, Vec<u8>, u64, u64) {
        let entries = [snapshot_entry(1, 10), snapshot_entry(2, 10)];
        let (before_head, before_parts) =
            plant_head_with_part_at_hour(store, tenant, &entries, 10).await;
        let (after_head, after_parts) =
            plant_head_with_part_at_hour(store, tenant, &entries, 11).await;
        assert_ne!(before_parts[0].blake3, after_parts[0].blake3);
        let compared: u64 = before_parts
            .iter()
            .chain(&after_parts)
            .map(|part| part.entry_count)
            .sum();
        assert_eq!(compared, 4, "two entries per side");
        let wanted = compared * ID_SET_BYTES_PER_ENTRY;
        let declared = largest_declared_decode(
            store,
            &before_parts.iter().chain(&after_parts).collect::<Vec<_>>(),
        )
        .await;
        (before_head, after_head, wanted, declared)
    }

    /// A budget one byte short of the id sets' charge declines the
    /// comparison before any part is read, and answers changed; a budget
    /// that admits the sets and one part's decode compares them and finds
    /// them equal.
    ///
    /// FLIP: take no id-set reservation, size it from one side's entries, or
    /// reserve 0 bytes, and the short budget compares (`changed` is false,
    /// two GETs).
    #[tokio::test]
    async fn the_entry_set_comparison_declines_under_a_budget_too_small_for_its_id_sets() {
        let tenant = TenantId::new("fold-on-demand-id-set-budget").hash();
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let (before_head, after_head, wanted, declared) =
            plant_equal_entry_heads(store.as_ref(), &tenant).await;
        assert_eq!(wanted, 1152);

        let budget = Arc::new(ravel_memory::MemoryBudget::new(wanted - 1));
        let catalog = budgeted_catalog(store.clone(), &budget);
        let mut gets = 0;
        let changed = snapshot_content_changed(
            &catalog,
            store.as_ref(),
            &tenant,
            Signal::Logs,
            Some(&before_head),
            Some(&after_head),
            &mut gets,
            None,
        )
        .await;
        assert!(
            changed,
            "a comparison the budget cannot admit answers changed"
        );
        assert_eq!(gets, 0, "refused before any part is read");
        assert_eq!(budget.reserved(), 0);
        assert_eq!(catalog.isolation_breaches(), 0);

        let budget = Arc::new(ravel_memory::MemoryBudget::new(wanted + declared));
        let catalog = budgeted_catalog(store.clone(), &budget);
        let mut gets = 0;
        let changed = snapshot_content_changed(
            &catalog,
            store.as_ref(),
            &tenant,
            Signal::Logs,
            Some(&before_head),
            Some(&after_head),
            &mut gets,
            None,
        )
        .await;
        assert!(
            !changed,
            "equal entry sets compare equal when the budget admits the sets"
        );
        assert_eq!(gets, 2);
        assert_eq!(budget.reserved(), 0);
    }

    /// A part holding more entries than `HEAD` declares for it declines the
    /// comparison, even when both sides hold the same entries, and releases
    /// every reservation. Both `HEAD`s declare one entry fewer than their
    /// part holds, so the declared totals match and both parts are read.
    ///
    /// FLIP: drop the declared-count check in `read_entry_ids`, or compare
    /// against the part header's own count, and the equal sets compare
    /// equal (`changed` is false).
    #[tokio::test]
    async fn a_part_holding_more_entries_than_head_declares_declines_the_comparison() {
        let tenant = TenantId::new("fold-on-demand-declared-count").hash();
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let entries = [
            snapshot_entry(1, 10),
            snapshot_entry(2, 10),
            snapshot_entry(3, 10),
        ];
        let short = entries.len() as u64 - 1;
        let (before_head, before_parts) =
            plant_head_declaring(store.as_ref(), &tenant, &tenant, &entries, 10, short).await;
        let (after_head, after_parts) =
            plant_head_declaring(store.as_ref(), &tenant, &tenant, &entries, 11, short).await;
        assert_ne!(before_parts[0].blake3, after_parts[0].blake3);
        assert_eq!(before_parts[0].entry_count, 2);
        assert_eq!(after_parts[0].entry_count, 2);

        let budget = Arc::new(ravel_memory::MemoryBudget::new(1 << 20));
        let catalog = budgeted_catalog(store.clone(), &budget);
        let mut gets = 0;
        let changed = snapshot_content_changed(
            &catalog,
            store.as_ref(),
            &tenant,
            Signal::Logs,
            Some(&before_head),
            Some(&after_head),
            &mut gets,
            None,
        )
        .await;
        assert!(
            changed,
            "a part holding more entries than HEAD declares answers changed"
        );
        assert!(gets >= 1, "the mismatch is found by reading a part");
        assert_eq!(budget.reserved(), 0);
        assert_eq!(catalog.isolation_breaches(), 0);
    }

    /// The part format admits no `writer_id` longer than
    /// [`MAX_WRITER_ID_LEN`], the length [`ID_SET_BYTES_PER_ENTRY`] is sized
    /// from, and no entry level other than 0 and 1.
    #[test]
    fn the_id_set_charge_covers_the_longest_writer_id_a_part_admits() {
        let signal_code = ravel_commit::signal::to_proto(Signal::Logs) as u32;
        let tenant = TenantId::new("fold-on-demand-writer-id-len").hash();
        let level_1 = |writer_id_len: u64, level: u32| ravel_proto::catalog::v1::SnapshotEntry {
            level,
            writer_id: vec![0x09; writer_id_len as usize],
            ..snapshot_entry(1, 10)
        };
        let encode = |entry| ravel_catalog::encode_part(tenant.0, signal_code, 1, 10, &[entry]);
        assert!(encode(level_1(MAX_WRITER_ID_LEN, 1)).is_ok());
        assert!(encode(level_1(MAX_WRITER_ID_LEN + 1, 1)).is_err());
        assert!(encode(level_1(MAX_WRITER_ID_LEN, 2)).is_err());
        assert!(encode(level_1(16, 0)).is_ok());
        assert!(encode(level_1(MAX_WRITER_ID_LEN, 0)).is_err());
        assert_eq!(
            snapshot_entry(1, 10).content_hash.len() as u64,
            CONTENT_HASH_LEN
        );
    }

    /// Records the budget's reserved bytes at every snapshot part GET.
    struct ReservedAtPartGet {
        inner: Arc<dyn ObjectStoreBackend>,
        budget: Arc<ravel_memory::MemoryBudget>,
        readings: parking_lot::Mutex<Vec<u64>>,
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for ReservedAtPartGet {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: PutOptions,
        ) -> Result<ravel_object_store::PutOutcome, StoreError> {
            self.inner.put(key, data, opts).await
        }
        async fn get(
            &self,
            key: &str,
            range: GetRange,
        ) -> Result<ravel_object_store::GetOutcome, StoreError> {
            if key.ends_with(".csnap") {
                self.readings.lock().push(self.budget.reserved());
            }
            self.inner.get(key, range).await
        }
        async fn head(&self, key: &str) -> Result<ravel_object_store::ObjectMeta, StoreError> {
            self.inner.head(key).await
        }
        async fn list(
            &self,
            prefix: &str,
            page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, StoreError> {
            self.inner.list(prefix, page).await
        }
        async fn list_delimited(
            &self,
            prefix: &str,
        ) -> Result<ravel_object_store::DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }
        fn capabilities(&self) -> ravel_object_store::Capabilities {
            self.inner.capabilities()
        }
    }

    /// The id-set reservation is in place while each side's part is read and
    /// released once the comparison has its answer.
    ///
    /// FLIP: drop the reservation as soon as it is taken, and both readings
    /// fall below the id sets' charge; take it per side inside
    /// `read_entry_ids`, and the after side's reading is half of it.
    #[tokio::test]
    async fn the_id_set_reservation_is_held_while_every_part_is_read() {
        let tenant = TenantId::new("fold-on-demand-id-set-held").hash();
        let memory: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let (before_head, after_head, wanted, declared) =
            plant_equal_entry_heads(memory.as_ref(), &tenant).await;

        let budget = Arc::new(ravel_memory::MemoryBudget::new(wanted + 2 * declared));
        let recorder = Arc::new(ReservedAtPartGet {
            inner: memory,
            budget: budget.clone(),
            readings: parking_lot::Mutex::new(Vec::new()),
        });
        let store: Arc<dyn ObjectStoreBackend> = recorder.clone();
        let catalog = budgeted_catalog(store.clone(), &budget);
        let mut gets = 0;
        let changed = snapshot_content_changed(
            &catalog,
            store.as_ref(),
            &tenant,
            Signal::Logs,
            Some(&before_head),
            Some(&after_head),
            &mut gets,
            None,
        )
        .await;
        assert!(!changed);
        let readings = recorder.readings.lock().clone();
        assert_eq!(readings.len(), 2, "both parts were read");
        assert!(
            readings.iter().all(|&reserved| reserved >= wanted),
            "the id set charge is held while each part is read, the second side \
             included: {readings:?} against {wanted}"
        );
        assert_eq!(budget.reserved(), 0, "released once the comparison ends");
    }

    /// `read_entry_ids` over a part tenant A's HEAD names: a foreign part is
    /// refused (the caller declines to compare entry sets) and counted once on
    /// the catalog's isolation-breach counter, while the tenant's own part
    /// yields its ids and counts nothing.
    ///
    /// FLIP: decode with `decode_part` and no tenant check, and the foreign
    /// case returns `Some` with the foreign part's ids. Keep the check but
    /// drop the counting, and `isolation_breaches()` reads 0.
    #[tokio::test]
    async fn read_entry_ids_refuses_and_counts_a_foreign_part() {
        let tenant_a = TenantId::new("fold-on-demand-foreign-a").hash();
        let tenant_b = TenantId::new("fold-on-demand-foreign-b").hash();
        let entries = [snapshot_entry(1, 10), snapshot_entry(2, 10)];

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let parts = plant_head_with_part(store.as_ref(), &tenant_a, &tenant_b, &entries).await;
        let foreign_catalog = catalog(store.clone());
        let mut gets = 0;
        let ids = read_entry_ids(
            &foreign_catalog,
            store.as_ref(),
            &tenant_a,
            Signal::Logs,
            &parts.iter().collect::<Vec<_>>(),
            &mut gets,
            None,
        )
        .await;
        assert_eq!(ids, None, "a foreign part's entries are never read");
        assert_eq!(foreign_catalog.isolation_breaches(), 1);

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let parts = plant_head_with_part(store.as_ref(), &tenant_a, &tenant_a, &entries).await;
        let own_catalog = catalog(store.clone());
        let ids = read_entry_ids(
            &own_catalog,
            store.as_ref(),
            &tenant_a,
            Signal::Logs,
            &parts.iter().collect::<Vec<_>>(),
            &mut gets,
            None,
        )
        .await
        .expect("the tenant's own part decodes");
        let expected: BTreeSet<EntryId> = entries
            .iter()
            .map(|entry| {
                (
                    entry.level,
                    entry.shard,
                    entry.ingest_hour_bucket,
                    entry.writer_id.clone(),
                    entry.writer_epoch,
                    entry.writer_seq,
                    entry.content_hash.clone(),
                )
            })
            .collect();
        assert_eq!(ids, expected);
        assert_eq!(own_catalog.isolation_breaches(), 0);
    }

    /// A foreign part whose declared decoded size is above the catalog's
    /// memory budget is still refused as foreign and counted: the tenant is
    /// checked before the budget is charged.
    ///
    /// FLIP: charge the budget before the tenant check, and the part is
    /// refused as `MemoryExhausted` with the count left at 0.
    #[tokio::test]
    async fn an_oversize_foreign_part_is_counted_before_the_budget_refuses_it() {
        const BUDGET: u64 = 16;
        let tenant_a = TenantId::new("fold-on-demand-oversize-a").hash();
        let tenant_b = TenantId::new("fold-on-demand-oversize-b").hash();
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let parts = plant_head_with_part(
            store.as_ref(),
            &tenant_a,
            &tenant_b,
            &[snapshot_entry(1, 10), snapshot_entry(2, 10)],
        )
        .await;
        let stored = store
            .get(&parts[0].key, GetRange::Full)
            .await
            .expect("part present");
        let declared =
            ravel_catalog::decode_part(&stored.data, &ravel_catalog::PartLimits::default())
                .expect("decode part")
                .header
                .entries_uncompressed_len;
        assert!(
            declared > BUDGET,
            "declared {declared} must exceed the budget"
        );

        let catalog = Arc::new(
            Catalog::new(
                store.clone(),
                CatalogConfig {
                    shard_count: 1,
                    ..CatalogConfig::default()
                },
            )
            .expect("build catalog")
            .with_memory_budget(Arc::new(ravel_memory::MemoryBudget::new(BUDGET))),
        );
        let mut gets = 0;
        let ids = read_entry_ids(
            &catalog,
            store.as_ref(),
            &tenant_a,
            Signal::Logs,
            &parts.iter().collect::<Vec<_>>(),
            &mut gets,
            None,
        )
        .await;
        assert_eq!(ids, None);
        assert_eq!(
            catalog.isolation_breaches(),
            1,
            "the foreign tenant is counted before the budget charge can refuse"
        );
    }

    /// Concurrent-CAS path: two folds race on the same tenant. A `FaultStore`
    /// hold gate makes the interleaving deterministic (`MemoryStore` never
    /// yields, so without it the first fold would simply run to completion
    /// before the second started): the first fold is held at its `HEAD` PUT
    /// while the second runs to completion and publishes, then the first is
    /// released into a `HEAD` that has moved under it.
    ///
    /// Exactly one publishes; the loser reports `lost_cas`.
    #[tokio::test]
    async fn two_racing_folds_publish_once_and_the_loser_reports_lost_cas() {
        let fault_store = Arc::new(FaultStore::new(MemoryStore::new(), Default::default()));
        let store: Arc<dyn ObjectStoreBackend> = fault_store.clone();
        let tenant = TenantId::new("fold-on-demand-race");
        let tenant_hash = tenant.hash();
        let sealed_hour = (NOW_NS / NS_PER_HOUR - 3) as u32;
        seed_log_commit(store.as_ref(), &tenant, sealed_hour, 0).await;

        let head = crate::fold::head_key(&tenant_hash, Signal::Logs);
        // Hold only the FIRST HEAD PUT. The second fold's HEAD PUT is the
        // second match, so it passes straight through and publishes.
        let gate = fault_store.hold(Op::Put, Some(head.clone()), Occurrence::Nth(1));

        // Each racer gets its own Catalog (its own cached HEAD view), the way
        // two separate processes would.
        let catalog_a = catalog(store.clone());
        let store_a = store.clone();
        let racer_a = tokio::spawn(async move {
            fold_once(
                &catalog_a,
                store_a.as_ref(),
                &tenant_hash,
                Signal::Logs,
                Uuid::from_u128(0xa),
                NOW_NS,
                None,
                Duration::ZERO,
            )
            .await
        });

        // Racer A is now blocked inside its HEAD PUT, before the CAS reaches
        // the backend. This assertion is the proof that the race is real: the
        // test does not proceed until a HEAD PUT is genuinely in flight.
        gate.wait_until_held(1).await;
        let held = gate.held_details();
        assert_eq!(held.len(), 1, "exactly one call is held: {held:?}");
        assert_eq!(held[0].1, Op::Put);
        assert_eq!(held[0].2, head, "the held call is the HEAD CAS");

        let catalog_b = catalog(store.clone());
        let result_b = fold_once(
            &catalog_b,
            store.as_ref(),
            &tenant_hash,
            Signal::Logs,
            Uuid::from_u128(0xb),
            NOW_NS,
            None,
            Duration::ZERO,
        )
        .await
        .expect("racer B fold");
        assert_eq!(
            result_b.outcome,
            FoldOutcome::Published,
            "racer B ran while A was held, so B wins the CAS"
        );
        assert_eq!(
            gate.held_count(),
            1,
            "racer A must still be held while B publishes; otherwise the race did not happen"
        );

        // Release A into a HEAD that B already moved.
        assert!(gate.release(held[0].0), "release the held HEAD CAS");
        let result_a = racer_a.await.expect("racer A task").expect("racer A fold");
        assert_eq!(
            result_a.outcome,
            FoldOutcome::LostCas,
            "racer A lost the HEAD CAS and must say so"
        );
        assert_eq!(
            gate.held_count(),
            0,
            "no call is left held once A is released"
        );

        // Exactly one snapshot generation is published, and it is B's.
        let head_bytes = store
            .get(&head, GetRange::Full)
            .await
            .expect("HEAD present after the race");
        let decoded = ravel_catalog::decode_head(&head_bytes.data).expect("decode HEAD");
        assert_eq!(decoded.watermark_hour, sealed_hour);
        assert_eq!(
            decoded.folder_id,
            Uuid::from_u128(0xb).into_bytes().to_vec(),
            "the published HEAD is racer B's, not racer A's"
        );
    }

    /// Item 1 (rate gate): [`SingleFlight`] deduplicates only *concurrent*
    /// calls, so a caller issuing calls sequentially would otherwise run a full
    /// `Catalog::fold` -- a LIST, GETs, and PUTs -- on every one. With a nonzero
    /// `fold_interval`, only the first of a rapid sequential burst folds; every
    /// later call whose `HEAD` is still fresher than the interval is throttled
    /// before listing anything.
    ///
    /// The count is exact and taken from the fold reports, not merely the
    /// response shape: exactly one call carries a report (it ran the fold) and
    /// that report is the only listing the burst did.
    ///
    /// Prove-the-test: flip `interval` to `Duration::ZERO` (marked below) and
    /// the gate is disabled -- every call folds, `folds_run` becomes `N`, and
    /// the first assertion fails. That is the failure shape the current
    /// (pre-gate) behavior produced.
    #[tokio::test]
    async fn sequential_calls_within_the_interval_run_one_fold() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("fold-on-demand-rate");
        let tenant_hash = tenant.hash();
        let sealed_hour = (NOW_NS / NS_PER_HOUR - 3) as u32;
        seed_log_commit(store.as_ref(), &tenant, sealed_hour, 0).await;

        let catalog = catalog(store.clone());
        // Flip to `Duration::ZERO` to disable the gate and watch this test fail.
        let interval = Duration::from_secs(5 * 60);

        const N: usize = 5;
        let mut outcomes = Vec::new();
        let mut total_list_requests = 0u64;
        for _ in 0..N {
            let result = fold_once(
                &catalog,
                store.as_ref(),
                &tenant_hash,
                Signal::Logs,
                Uuid::from_u128(1),
                NOW_NS,
                None,
                interval,
            )
            .await
            .expect("fold");
            if let Some(report) = &result.report {
                total_list_requests += report.list_requests;
            }
            outcomes.push(result.outcome);
        }

        let folds_run = outcomes
            .iter()
            .filter(|o| **o != FoldOutcome::Throttled)
            .count();
        assert_eq!(
            folds_run, 1,
            "exactly one sequential call within the interval runs a fold: {outcomes:?}"
        );
        assert_eq!(
            outcomes[0],
            FoldOutcome::Published,
            "the first call folds the sealed hour and publishes"
        );
        assert!(
            outcomes[1..].iter().all(|o| *o == FoldOutcome::Throttled),
            "every later call in the burst is throttled: {outcomes:?}"
        );
        // The one fold that ran did the only listing; the throttled calls
        // carried no report and listed nothing.
        assert!(
            total_list_requests > 0,
            "the fold that ran listed commit records"
        );
    }

    fn state(store: Arc<dyn ObjectStoreBackend>, catalog: Arc<Catalog>) -> OnDemandFoldState {
        let tokens = std::collections::HashMap::from([(
            TOKEN.to_string(),
            TenantId::new("fold-on-demand-http"),
        )]);
        OnDemandFoldState {
            catalog,
            store,
            tenant_resolver: Arc::new(StaticBearerTokenResolver::new(tokens)),
            clock: Arc::new(SystemClock),
            folder_id: Uuid::from_u128(1),
            retention: Arc::new(RetentionConfig::default()),
            in_flight: Arc::new(FoldInFlight::new()),
            // The HTTP tests below drive single or concurrent calls against a
            // store with no prior HEAD, so the rate gate never trips; a zero
            // interval keeps that explicit and independent of the wall clock.
            fold_interval: Duration::ZERO,
            read_gate: None,
        }
    }

    async fn post(
        state: OnDemandFoldState,
        token: Option<&str>,
        body: &str,
    ) -> (StatusCode, Vec<u8>) {
        let mut builder = HttpRequest::builder()
            .method("POST")
            .uri(FOLD_ROUTE)
            .header("content-type", "application/json");
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        let request = builder
            .body(Body::from(body.to_string()))
            .expect("build request");
        let response = router(state)
            .oneshot(request)
            .await
            .expect("route the request");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("read body");
        (status, bytes.to_vec())
    }

    /// Records the `error` field of every WARN event, so the next test can
    /// prove a rejected credential leaves a server-side record rather than
    /// vanishing into the 401.
    #[derive(Default, Clone)]
    struct WarnErrorCapture(Arc<parking_lot::Mutex<Vec<String>>>);

    impl<S> tracing_subscriber::Layer<S> for WarnErrorCapture
    where
        S: tracing::Subscriber,
    {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if *event.metadata().level() != tracing::Level::WARN {
                return;
            }
            struct Visitor(Option<String>);
            impl tracing::field::Visit for Visitor {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "error" {
                        self.0 = Some(format!("{value:?}"));
                    }
                }
            }
            let mut visitor = Visitor(None);
            event.record(&mut visitor);
            if let Some(error) = visitor.0 {
                self.0.lock().push(error);
            }
        }
    }

    /// The route carries the same authorization the tenant-scoped query
    /// routes do: no credential, no fold. The resolver's error is kept
    /// server-side rather than discarded on the way to the 401: the resolver
    /// chain can fail for reasons that are not a bad credential (an
    /// unreachable durable auth map), and a bare 401 records none of them.
    ///
    /// Non-vacuity: the handler previously mapped the error with `|_|`, so the
    /// capture stays empty against that code and this test fails on its
    /// second assertion while the status assertion alone passes either way.
    #[tokio::test]
    async fn an_unauthenticated_request_is_refused_and_logged() {
        use tracing_subscriber::layer::SubscriberExt as _;

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let catalog = catalog(store.clone());

        let captured: Arc<parking_lot::Mutex<Vec<String>>> = Arc::default();
        let subscriber = tracing_subscriber::registry().with(WarnErrorCapture(captured.clone()));
        let _guard = tracing::subscriber::set_default(subscriber);

        let (status, _) = post(state(store, catalog), None, r#"{"signal":"logs"}"#).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(
            captured.lock().as_slice(),
            &["unauthenticated request".to_string()],
            "the resolver's error must reach the log, not just the caller's 401"
        );
    }

    /// The signal is required and never defaulted, and a tenant named in the
    /// body must be the authenticated one.
    #[tokio::test]
    async fn a_missing_signal_or_a_foreign_tenant_is_refused() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let catalog = catalog(store.clone());
        let (status, _) = post(state(store.clone(), catalog.clone()), Some(TOKEN), "{}").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "signal is required");

        let (status, _) = post(
            state(store.clone(), catalog.clone()),
            Some(TOKEN),
            r#"{"signal":"nonsense"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "unknown signal is refused");

        let (status, _) = post(
            state(store, catalog),
            Some(TOKEN),
            r#"{"signal":"logs","tenant":"some-other-tenant"}"#,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "the body may not name a tenant other than the authenticated one"
        );
    }

    /// The HTTP surface reports the outcome, not just a success: a tenant
    /// with nothing sealable gets 200 with `status: nothing_eligible` and
    /// `published: false`.
    #[tokio::test]
    async fn the_response_names_the_nothing_eligible_outcome() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let catalog = catalog(store.clone());
        let (status, body) = post(
            state(store, catalog),
            Some(TOKEN),
            r#"{"signal":"logs","tenant":"fold-on-demand-http"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let body: serde_json::Value = serde_json::from_slice(&body).expect("JSON body");
        assert_eq!(body["status"], "nothing_eligible");
        assert_eq!(body["published"], false);
        assert_eq!(body["coalesced"], false);
    }

    /// The other side of the same surface: a tenant with a long-sealed hour
    /// gets the published outcome and the merged fold report, under the field
    /// names an operator reads. Only the HTTP layer is under test here (the
    /// classification itself is covered above), but a dropped or renamed
    /// field in the merge reaches an operator with nothing else to catch it.
    ///
    /// `state()` installs the real `SystemClock`, so the seeded hour is
    /// relative to the current wall-clock hour rather than the fixed `NOW_NS`
    /// the direct `fold_once` tests use.
    #[tokio::test]
    async fn the_response_names_the_published_outcome_and_the_fold_report() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("fold-on-demand-http");
        let now_ns = SystemClock.now_ns();
        // Three hours back: past the default sealing sum of max_flush_lifetime
        // (1h) + clock_skew_allowance (5m) + fold_safety_margin (15m) no
        // matter where inside the current hour the clock sits.
        let sealed_hour = (now_ns / NS_PER_HOUR - 3) as u32;
        seed_log_commit(store.as_ref(), &tenant, sealed_hour, 0).await;

        let catalog = catalog(store.clone());
        let (status, body) = post(
            state(store, catalog),
            Some(TOKEN),
            r#"{"signal":"logs","tenant":"fold-on-demand-http"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let body: serde_json::Value = serde_json::from_slice(&body).expect("JSON body");
        assert_eq!(body["status"], "published");
        assert_eq!(body["published"], true);
        assert_eq!(body["head_advanced"], true);
        assert_eq!(body["coalesced"], false);
        assert_eq!(body["signal"], "logs");
        assert_eq!(
            body["entry_count"], 1,
            "the seeded commit is the one entry folded in"
        );
        // The watermark covers the seeded hour. Not equality: the sealing sum
        // is 1h20m, so the hour it lands in depends on where inside the
        // current hour the wall clock sits, and pinning it would make this
        // test pass or fail by the minute.
        assert!(
            body["watermark_hour"]
                .as_u64()
                .is_some_and(|hour| hour >= u64::from(sealed_hour)),
            "the watermark must cover the seeded hour {sealed_hour}: {body}"
        );
        for field in [
            "buckets_folded",
            "parts_total",
            "rebuilt",
            "previous_watermark_hour",
            "list_requests",
            "get_requests",
            "put_requests",
            "classify_get_requests",
        ] {
            assert!(
                body.get(field).is_some(),
                "the merged report must carry {field}: {body}"
            );
        }
        assert!(
            body["buckets_folded"].as_u64().is_some_and(|n| n > 0),
            "a fold that folded an entry listed at least one commit bucket"
        );
    }

    /// The route's admission gate: two calls in flight for one
    /// (tenant, signal) run ONE fold, and the one that did not run it says so
    /// in `coalesced` while reporting the same outcome.
    ///
    /// The interleaving is forced, not hoped for. A `FaultStore` hold parks
    /// the first fold inside its `HEAD` PUT, so the second call is issued
    /// while the first is genuinely in flight; the releaser task cannot run
    /// until both request futures have parked, because a `current_thread`
    /// runtime only schedules it once the task driving them yields.
    ///
    /// Non-vacuity: without the gate both calls fold. The second would then
    /// win the CAS the first is held on, so the two responses would carry
    /// different statuses (`lost_cas` and `published`) and neither would be
    /// coalesced -- the shape the race test above asserts deliberately.
    #[tokio::test]
    async fn two_concurrent_calls_for_one_tenant_run_one_fold() {
        let fault_store = Arc::new(FaultStore::new(MemoryStore::new(), Default::default()));
        let store: Arc<dyn ObjectStoreBackend> = fault_store.clone();
        let tenant = TenantId::new("fold-on-demand-http");
        let tenant_hash = tenant.hash();
        let now_ns = SystemClock.now_ns();
        let sealed_hour = (now_ns / NS_PER_HOUR - 3) as u32;
        seed_log_commit(store.as_ref(), &tenant, sealed_hour, 0).await;

        let head = crate::fold::head_key(&tenant_hash, Signal::Logs);
        let gate = fault_store.hold(Op::Put, Some(head.clone()), Occurrence::Nth(1));

        // One state, so both calls share the one coalescing gate the way two
        // requests on one listener do.
        let state = state(store.clone(), catalog(store.clone()));

        let releaser = {
            let gate = gate.clone();
            tokio::spawn(async move {
                gate.wait_until_held(1).await;
                let held = gate.held_details();
                assert_eq!(held.len(), 1, "exactly one call is held: {held:?}");
                assert_eq!(held[0].2, head, "the held call is the HEAD CAS");
                assert!(gate.release(held[0].0), "release the held HEAD CAS");
            })
        };

        let body = r#"{"signal":"logs"}"#;
        let (first, second) = tokio::join!(
            post(state.clone(), Some(TOKEN), body),
            post(state.clone(), Some(TOKEN), body),
        );
        releaser.await.expect("releaser task");

        let mut bodies = Vec::new();
        for (status, raw) in [first, second] {
            assert_eq!(status, StatusCode::OK);
            bodies.push(serde_json::from_slice::<serde_json::Value>(&raw).expect("JSON body"));
        }
        let coalesced: Vec<bool> = bodies
            .iter()
            .map(|b| b["coalesced"].as_bool().expect("coalesced is a bool"))
            .collect();
        assert_eq!(
            coalesced.iter().filter(|c| **c).count(),
            1,
            "exactly one of the two calls ran the fold: {bodies:?}"
        );
        assert_eq!(
            bodies[0]["status"], bodies[1]["status"],
            "the coalesced call reports the fold it joined: {bodies:?}"
        );
        assert_eq!(bodies[0]["status"], "published");
        assert_eq!(
            bodies[0]["entry_count"], bodies[1]["entry_count"],
            "both responses carry the one fold's report"
        );
        assert_eq!(gate.held_count(), 0, "no call is left held");
    }
}
