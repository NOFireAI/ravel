//! Flight SQL transport for the SQL execution path (ticket C1d),
//! compiled only under the `flight-sql` feature.
//!
//! The service here answers the same queries `POST /api/v1/sql` answers,
//! through the same [`SqlExecutor`](crate::SqlExecutor): the same validation
//! gate, the same `Catalog::resolve`, the same fresh per-query single-tenant
//! `SessionContext`, the same memory pool, the same snapshot retry contract.
//! Only the transport differs. Anything that made the two paths merely
//! *resemble* each other would be a bug waiting to happen, so both go through
//! [`SqlExecutor::plan_pinned`](crate::SqlExecutor::plan_pinned) and neither
//! builds a session of its own.
//!
//! # The two-RPC problem, and the pin
//!
//! Flight SQL splits one query across two RPCs. `GetFlightInfo` plans it and
//! hands back an opaque ticket; `DoGet` redeems the ticket and streams the
//! results, possibly minutes later and possibly on another process. A `DoGet`
//! that re-resolved the snapshot would observe a different committed segment
//! set than `GetFlightInfo` planned against, so one query could return two
//! different answers across its own two RPCs.
//!
//! So `GetFlightInfo` resolves exactly once and pins the resolved snapshot
//! into the ticket ([`crate::FlightTicket`]), and `DoGet` rebuilds that exact
//! snapshot from the ticket. There is no second `Catalog::resolve` anywhere on
//! the redemption path.
//!
//! A statement naming two or more signal tables (`samples JOIN logs`,
//! ADR-2904 decision 10) resolves one snapshot per table, as the HTTP
//! endpoint does, and its ticket pins each one as its own segment group
//! (ticket version 10), so `DoGet` rebuilds every table's snapshot and still
//! resolves nothing. `DoGet` checks the ticket against its statement before
//! any store request: a one-snapshot ticket whose statement names two signal
//! tables is refused as `TicketPinsOneSignal`, and groups that are not the
//! statement's signal tables as `PinnedSignalsMismatch`, both
//! `INVALID_ARGUMENT`. Such a statement always runs on one endpoint, never
//! the distributed slice path. A `min_commit_token` in Flight metadata takes
//! the HTTP parameter's forms, `<token>` or `<table>:<token>`, and
//! `GetFlightInfo` admits it with the HTTP path's rule (ADR-2904 decision 3):
//! on such a statement an unqualified token is refused as
//! `CommitTokenNeedsQualifier` and a qualified one bounds only its table's
//! resolve. The ticket keeps the tokens as an untagged list, since `DoGet`
//! resolves nothing.
//!
//! A Parquet table (ADR-2040) has no segment set, so its pin is the table's
//! name and the version of the manifest object `GetFlightInfo` resolved. A
//! statement's Parquet tables are resolved once per RPC: `GetFlightInfo` plans
//! from the resolve it just made, and `DoGet` reads exactly the pinned manifest
//! objects by version (a GET each, no LIST), never the table's newest, so a
//! table replaced between the RPCs streams the schema and rows `FlightInfo`
//! advertised. A table dropped between the RPCs is read the same way: the drop
//! is a newer manifest version, so `DoGet` streams the pinned rows, as a
//! segment pin streams segments a later deletion removed. The tenant's grants
//! are the one thing not pinned: `DoGet` reads them again, and a grant removed
//! since `GetFlightInfo` fails it with `LocationNotGranted` (ADR-2040 D3). A
//! pinned manifest that has been swept fails `DoGet` with
//! `SnapshotInvalidated`. The ticket also pins the request's lowered budgets,
//! so `DoGet` scans under the limits `GetFlightInfo` applied. A Parquet
//! statement is never distributed, and a slice ticket that names a Parquet
//! table is refused.
//!
//! # A client ticket's tenant is never trusted
//!
//! A client whole-set ticket carries a tenant field, but it is not a trust
//! boundary: a ticket is bytes a client holds and can replay. Every client
//! method resolves the authoritative tenant from the caller's gRPC metadata
//! through [`FlightAuth`], and `DoGet` additionally compares that tenant
//! against the ticket's embedded tenant and rejects a mismatch with
//! `PERMISSION_DENIED` before touching the pinned snapshot. A ticket minted for
//! tenant A and presented with tenant B's credentials reads nothing.
//!
//! A slice ticket is the one exception (ADR-1689 decision 2). A coordinator
//! mints it under a separate slice key after resolving the client's tenant, a
//! worker `DoGet` for it carries no credential, and the worker executes under
//! the ticket's tenant once the capability verifies (`slice.rs`). A client
//! ticket fails the slice MAC by construction, so no client-held ticket can
//! take this path.
//!
//! The catalog/metadata methods resolve the tenant too, before returning
//! anything. There is exactly one logical table (`samples`) per tenant and the
//! metadata answers are therefore identical for every tenant, but "the answer
//! happens to be constant" is not a reason to answer an unauthenticated
//! caller: default-deny is the invariant, not a consequence of the data.
//!
//! # Deadline and the GC protection horizon
//!
//! A ticket's `deadline_ns` bounds the *whole* two-RPC flow: it is set at
//! `GetFlightInfo` to `now_ns + min(request deadline, GC protection horizon)`
//! and is not extended at `DoGet`. Two consequences, both intended:
//!
//! - A client cannot enlarge its wall budget by sitting on the ticket. `DoGet`
//!   runs with whatever is left, and a slow consumer that crosses the deadline
//!   mid-stream fails `SnapshotInvalidated` rather than receiving batches read
//!   under a pin the GC no longer protects.
//! - The pin never outlives the guarantee that its segments still exist. A
//!   pinned segment is protected until the GC protection horizon
//!   (`protection_horizon >= max_query_duration + grace`,
//!   docs/consistency-model.md "Deletion and GC"), so a ticket redeemed before
//!   its deadline never races superseded-input or retention GC.
//!
//! # Scope: prepared statements are not implemented
//!
//! Every prepared-statement method answers `UNIMPLEMENTED`
//! Statement execution and the
//! catalog/metadata surface are the v1 Flight SQL contract.

mod metadata;
mod receipt;
mod request;
mod service;
mod slice;
mod stream;

use std::sync::Arc;
use std::time::Duration;

use ravel_types::TenantHash;
use tonic::Status;
use tonic::metadata::MetadataMap;

use crate::min_commit_token::MinCommitToken;

pub use metadata::{CATALOG_NAME, SCHEMA_NAME, TABLE_TYPE};
pub use request::{END_KEY, QUERY_ID_KEY, START_KEY, TIMEOUT_KEY, min_commit_tokens_from_metadata};
pub use service::{DISTRIB_SLICE_CONNECT_TIMEOUT, RavelFlightSqlService};
pub use slice::{FlightListenerRole, SliceReject, SliceRejectCounters};

/// The subject a [`FlightAuth::audit_subject`] returns, re-exported so an
/// implementation names it without depending on ravel-maintain.
pub use ravel_maintain::AuditSubject;

/// The injected wall clock the Flight path reads.
///
/// Library logic never calls `SystemTime::now()` (CLAUDE.md "Time is
/// injected"); the service reads this once per RPC and threads the value
/// through resolve, ticket minting, and expiry checks, so a test can drive
/// ticket expiry deterministically instead of sleeping.
///
/// This restates the one-method contract `ravel_ingest::Clock` already
/// defines rather than depending on it: ravel-sql is the datafusion isolation
/// boundary (ADR-0013) and linking the ingest crate into it to reach a
/// single-method trait would trade a real structural property for a saved
/// six lines. services/ravel-server adapts its `ravel_ingest::Clock` to this
/// in one impl.
pub trait FlightClock: Send + Sync + 'static {
    /// Wall-clock nanoseconds since the Unix epoch.
    fn now_ns(&self) -> i64;
}

/// Authoritative request identity, resolved from gRPC metadata.
///
/// Implemented by the deployment (services/ravel-server), which owns the
/// tenant resolver and the metadata-to-header translation. ravel-sql states
/// only what it needs and never sees a credential.
pub trait FlightAuth: Send + Sync + 'static {
    /// The tenant this request authenticates as, or a rejection.
    ///
    /// This is the only tenant any Flight method may act on. Returning `Err`
    /// must deny the request; there is no anonymous fallback.
    fn tenant(&self, metadata: &MetadataMap) -> Result<TenantHash, Status>;

    /// The read-your-write commit tokens attached to the request, in the
    /// order given, each `<token>` or `<table>:<token>` as the HTTP
    /// `min_commit_token` parameter takes them. Zero tokens is the normal
    /// case. [`min_commit_tokens_from_metadata`] is the parse the HTTP path
    /// uses, read from one metadata key.
    fn min_commit_tokens(&self, metadata: &MetadataMap) -> Result<Vec<MinCommitToken>, Status>;

    /// The subject of the principal this request authenticates as, for the
    /// statement's query-audit record (ADR-3541), or `None` when the
    /// principal has none. Called once per audited statement `DoGet`, after
    /// [`tenant`](Self::tenant) has accepted the same metadata; never on a
    /// slice `DoGet`, which writes no audit record. The value goes on the
    /// audit record and nowhere else.
    fn audit_subject(&self, metadata: &MetadataMap) -> Result<Option<AuditSubject>, Status>;
}

/// Default cap on how long a Flight ticket may stay valid, standing in for
/// the deployment's GC protection horizon.
///
/// docs/consistency-model.md requires `protection_horizon >=
/// max_query_duration + grace` with a 24 h default `grace`, and there is no
/// process-wide GC configuration in the codebase yet to read the real figure
/// from. 24 h is therefore a conservative default *ceiling*, not a tuned
/// value: it is only ever an upper bound on a ticket's life, and the request
/// deadline (seconds) is what actually decides it in every normal case. A
/// deployment that configures a shorter horizon must lower
/// [`FlightSqlConfig::gc_protection_horizon`] to match, or a very long
/// per-request deadline could mint a ticket outliving its pin's protection.
pub const DEFAULT_GC_PROTECTION_HORIZON: Duration = Duration::from_secs(24 * 60 * 60);

/// Deployment knobs for the Flight SQL service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlightSqlConfig {
    /// Server wall-deadline ceiling. A request's own timeout may only lower
    /// it, never raise it (the same rule the HTTP endpoint applies to this
    /// transport).
    pub max_deadline: Duration,
    /// Upper bound on a ticket's validity, the deployment's GC protection
    /// horizon. See [`DEFAULT_GC_PROTECTION_HORIZON`].
    pub gc_protection_horizon: Duration,
    /// Event-time window used when the request names none. Bounds which
    /// commits are listed; every predicate is still re-applied above the
    /// scan, so this never changes a row's value, only which segments are
    /// candidates.
    pub default_window: Duration,
}

impl Default for FlightSqlConfig {
    fn default() -> Self {
        FlightSqlConfig {
            max_deadline: ravel_query::EngineConfig::default().deadline,
            gc_protection_horizon: DEFAULT_GC_PROTECTION_HORIZON,
            default_window: Duration::from_secs(60 * 60),
        }
    }
}

impl FlightSqlConfig {
    /// The absolute deadline a ticket minted at `now_ns` for a request whose
    /// (already clamped) wall deadline is `deadline` must carry.
    ///
    /// `min` of the two bounds: the request deadline is the budget, the GC
    /// horizon is the hard ceiling past which the pin is no longer protected.
    /// Saturating arithmetic so an absurd clock reading cannot wrap the
    /// deadline into the past or the far future.
    fn ticket_deadline_ns(&self, now_ns: i64, deadline: Duration) -> i64 {
        let ttl = deadline.min(self.gc_protection_horizon);
        let ttl_ns = i64::try_from(ttl.as_nanos()).unwrap_or(i64::MAX);
        now_ns.saturating_add(ttl_ns)
    }

    /// The effective deadline `DoGet` may use when redeeming a ticket whose
    /// embedded deadline is `ticket_deadline_ns`.
    ///
    /// `DoGet` cannot simply trust `ticket_deadline_ns`: it is bytes a client
    /// holds, read back from the wire at redemption, possibly long after
    /// minting and possibly against a deployment whose config has since
    /// changed. Re-deriving `now_ns + max_deadline` bounded by
    /// `gc_protection_horizon` the same way [`Self::ticket_deadline_ns`] does
    /// at mint time, and taking the minimum with the ticket's own value,
    /// means the embedded deadline can only ever shorten the effective
    /// budget below what this deployment would mint today, never lengthen
    /// it.
    pub(crate) fn clamp_ticket_deadline_ns(&self, ticket_deadline_ns: i64, now_ns: i64) -> i64 {
        ticket_deadline_ns.min(self.ticket_deadline_ns(now_ns, self.max_deadline))
    }
}

/// Convenience alias for the shared clock handle the service holds.
type ClockRef = Arc<dyn FlightClock>;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn the_ticket_deadline_is_the_lesser_of_the_request_budget_and_the_gc_horizon() {
        let config = FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            gc_protection_horizon: Duration::from_secs(10),
            default_window: Duration::from_secs(3600),
        };
        // Request budget below the horizon: the budget decides.
        assert_eq!(
            config.ticket_deadline_ns(1_000, Duration::from_secs(5)),
            1_000 + 5_000_000_000
        );
        // Request budget above the horizon: the horizon decides, so no
        // ticket can outlive the protection its pin depends on.
        assert_eq!(
            config.ticket_deadline_ns(1_000, Duration::from_secs(30)),
            1_000 + 10_000_000_000
        );
    }

    /// The redemption-side half of the deadline contract: a ticket that honestly claims
    /// a deadline far beyond this deployment's GC protection horizon (minted
    /// under a looser config, or simply tampered with, though tampering is
    /// caught earlier by the ticket's MAC) must still be clamped down to the
    /// horizon at redemption. The embedded deadline may only shorten the
    /// effective budget, never lengthen it.
    #[test]
    fn redemption_clamps_a_ticket_deadline_that_outlives_the_gc_horizon() {
        let config = FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            gc_protection_horizon: Duration::from_secs(5),
            default_window: Duration::from_secs(3600),
        };
        let now_ns = 1_000;
        let far_future_ns = now_ns + 3_600_000_000_000; // one hour out
        assert_eq!(
            config.clamp_ticket_deadline_ns(far_future_ns, now_ns),
            now_ns + 5_000_000_000,
            "the gc horizon wins even though the ticket asked for far more",
        );
    }

    /// The embedded deadline is still honored when it is the tighter bound:
    /// clamping never lengthens a ticket's budget past what it asked for.
    #[test]
    fn redemption_honors_a_ticket_deadline_tighter_than_the_gc_horizon() {
        let config = FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            gc_protection_horizon: Duration::from_secs(5),
            default_window: Duration::from_secs(3600),
        };
        let now_ns = 1_000;
        let tight_ns = now_ns + 1_000_000_000; // 1 s, tighter than the 5 s horizon
        assert_eq!(config.clamp_ticket_deadline_ns(tight_ns, now_ns), tight_ns);
    }

    #[test]
    fn an_extreme_clock_reading_cannot_wrap_the_ticket_deadline() {
        let config = FlightSqlConfig::default();
        assert_eq!(
            config.ticket_deadline_ns(i64::MAX, Duration::from_secs(5)),
            i64::MAX
        );
    }
}
