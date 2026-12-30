//! The `POST /mcp` route and the [`ServerHandler`] behind it (ADR-1374
//! decision 7).
//!
//! The route is one axum handler rather than a mounted tower service, because
//! the checks in [`super::auth`] must run on the request before the protocol
//! layer parses it. The handler runs them, then hands the request to a cloned
//! [`StreamableHttpService`], which is the only thing in this file that speaks
//! Streamable HTTP.
//!
//! Nothing here spawns. A tool call is awaited on the task rmcp already
//! dispatched the request on, alongside the request's own cancellation token:
//! when the client cancels (a `notifications/cancelled` on the legacy
//! revision, a closed stream on the current one) the tool future is dropped,
//! and the usage guard inside the query service bills what the dropped call
//! had already spent.

use std::borrow::Cow;
use std::sync::{Arc, OnceLock};

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE, TRANSFER_ENCODING};
use axum::http::{HeaderMap, HeaderValue, Method, Request};
use axum::response::Response;
use axum::routing::post;
use rand::TryRng;
use rand::rngs::SysRng;
use ravel_ingest::Clock;
use ravel_maintain::AuditSubject;
use ravel_mcp::budget::{McpBudgetConfig, McpEffectiveBudgets, McpRequestBudgets};
use ravel_mcp::catalog::{agents_tool_catalog, tool_catalog};
use ravel_mcp::compact;
use ravel_mcp::cursor::{CURSOR_KEY_LEN, CursorKey};
use ravel_mcp::envelope::{Envelope, NextStep, Status};
use ravel_mcp::tools::agents::{
    AGENTS_TOOLS, AgentsBackend, AgentsCall, AgentsMethod, AgentsReply, DeadlinePassed,
    dispatch_agents,
};
use ravel_mcp::tools::{ToolContext, ToolError, dispatch};
use ravel_query::{ByteLimit, EngineConfig, RequestBudgets, RequestLimit};
use ravel_types::TenantHash;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, CancelledNotificationParam,
    ContentBlock, ErrorCode, Implementation, InitializeResult, ListToolsResult,
    PaginatedRequestParams, ProtocolVersion, ServerCapabilities, ServerConfig,
};
use rmcp::service::{NotificationContext, RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData as McpError, ServerHandler};
use serde_json::Value;
use tower::Service as _;

use crate::service::QueryService;

use super::auth::{self, AuthenticatedTenant, McpAuth};
use super::envelope as d4;
use super::service_impl::{AlertRules, ProgressReporter, ServiceBackend};

/// The one path this adapter serves. D7 mounts no GET stream and no DELETE:
/// every message is a POST, and the two revisions this build speaks need
/// nothing else.
const MCP_PATH: &str = "/mcp";

/// What the deployment configures about this route. The engine ceilings and
/// the clock are passed in rather than read from the query service, which
/// exposes neither.
pub struct McpSettings {
    /// Browser origins the route accepts, as `scheme://host[:port]`.
    pub allowed_origins: Vec<String>,
    /// Cap on a request body, in bytes.
    pub max_body_bytes: usize,
    /// The query-engine ceilings every tool call's budgets clamp down to.
    pub engine_config: EngineConfig,
    /// The MCP-layer ceilings (today only the response-byte ceiling).
    pub budget_config: McpBudgetConfig,
    /// The deployment's GC protection horizon, as a duration in nanoseconds:
    /// how long a pinned snapshot stays protected from the sweeper.
    pub protection_horizon_ns: i64,
    pub clock: Arc<dyn Clock>,
    /// The listener's Ravel Agents client routes, when the server runs with
    /// `--agents`. Present, the six agents tools join `tools/list` and their
    /// calls are served through these routes in process (ADR-3331 decision
    /// 10); absent, `tools/list` is the query catalog alone.
    pub agents: Option<Router>,
}

/// The per-listener state the route handler needs: the checks, the resolver
/// that runs them, and the protocol layer they gate.
struct McpRoute {
    auth: McpAuth,
    service: QueryService,
    transport: StreamableHttpService<RavelMcp, LocalSessionManager>,
}

/// Mount the MCP route on its own router, for the caller to merge into the
/// listener's.
///
/// `service` is the listener's own [`QueryService`], so the credential this
/// route authenticates is the one that listener issues: a bearer token on the
/// primary listener, a peer certificate on the mTLS one.
///
/// Fails only if the OS entropy source cannot produce this process's cursor
/// key, which is a deployment that cannot mint a cursor at all and so must
/// not start.
///
/// The route has no alert rules, so `ravel_correlate_signals` skips the
/// exemplars phase of an alert start and says why. [`crate::start`] mounts
/// [`router_with_alert_rules`] instead, on both listeners.
pub fn router(service: QueryService, settings: McpSettings) -> anyhow::Result<Router> {
    mount(service, settings, None)
}

/// [`router`], with the alert rules this process loaded. They tell
/// `ravel_correlate_signals` which metrics an alert's rule reads and which
/// labels the rule adds.
pub fn router_with_alert_rules(
    service: QueryService,
    settings: McpSettings,
    alert_rules: AlertRules,
) -> anyhow::Result<Router> {
    mount(service, settings, Some(alert_rules))
}

fn mount(
    service: QueryService,
    settings: McpSettings,
    alert_rules: Option<AlertRules>,
) -> anyhow::Result<Router> {
    let handler = RavelMcp {
        service: service.clone(),
        engine_config: settings.engine_config,
        budget_config: settings.budget_config,
        protection_horizon_ns: settings.protection_horizon_ns,
        clock: settings.clock,
        cursor_key: cursor_key()?,
        agents: settings.agents,
        alert_rules,
    };

    // `max_request_body_bytes` repeats the cap `auth` already enforces, so a
    // request that somehow reaches the protocol layer unchecked is still
    // bounded. `disable_allowed_hosts` turns off rmcp's own loopback-only
    // `Host` allowlist, which would refuse every request to a deployment
    // reachable under its own name; `allowed_origins` stays empty for the
    // same division of labour, because `auth` owns the origin check and a
    // second allowlist would refuse or admit on rules the operator did not
    // configure.
    let config = StreamableHttpServerConfig::default()
        .with_max_request_body_bytes(settings.max_body_bytes)
        .disable_allowed_hosts();
    let transport = StreamableHttpService::new(
        move || Ok(handler.clone()),
        Arc::new(LocalSessionManager::default()),
        config,
    );

    let state = Arc::new(McpRoute {
        auth: McpAuth {
            allowed_origins: settings.allowed_origins,
            max_body_bytes: settings.max_body_bytes,
        },
        service,
        transport,
    });
    Ok(Router::new()
        .route(MCP_PATH, post(handle))
        .with_state(state))
}

/// Run the pre-protocol checks, then serve the request.
async fn handle(State(state): State<Arc<McpRoute>>, request: Request<Body>) -> Response {
    let request = match auth::check(&state.auth, &state.service, request).await {
        Ok(request) => request,
        Err(refusal) => return refusal,
    };
    // Cloning the service is how rmcp's tower adapter is used: the clone
    // shares the session manager and the configuration, and `call` needs it
    // by value.
    let mut transport = state.transport.clone();
    match transport.call(request).await {
        Ok(response) => response.map(Body::new),
        // The transport's error type is `Infallible`, so this arm has no
        // value to handle.
        Err(never) => match never {},
    }
}

/// The process's cursor MAC key (D5), drawn once from the OS entropy source.
///
/// Never derived from a configured or shared secret: two processes deriving
/// one key would each honour cursors the other minted, and a restarted
/// process would redeem cursors describing a snapshot it no longer has. A
/// fresh key per process makes both cases a `cursor_expired` refusal: the
/// codec reads a token minted under another key as one from a process that
/// is gone, and [`ravel_mcp::cursor::CursorError::failure`] maps that to
/// `cursor_expired`, not `cursor_invalid`.
static CURSOR_KEY: OnceLock<CursorKey> = OnceLock::new();

fn cursor_key() -> anyhow::Result<&'static CursorKey> {
    if let Some(key) = CURSOR_KEY.get() {
        return Ok(key);
    }
    let mut secret = [0u8; CURSOR_KEY_LEN];
    SysRng.try_fill_bytes(&mut secret)?;
    Ok(CURSOR_KEY.get_or_init(|| CursorKey::from_process_secret(secret)))
}

/// The MCP server this process is. One instance per session (rmcp builds it
/// from the factory), all of them sharing the process's cursor key and the
/// listener's query service.
#[derive(Clone)]
struct RavelMcp {
    service: QueryService,
    engine_config: EngineConfig,
    budget_config: McpBudgetConfig,
    protection_horizon_ns: i64,
    clock: Arc<dyn Clock>,
    cursor_key: &'static CursorKey,
    agents: Option<Router>,
    alert_rules: Option<AlertRules>,
}

impl ServerHandler for RavelMcp {
    fn get_info(&self) -> ServerConfig {
        InitializeResult::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new(
                "ravel-server",
                env!("CARGO_PKG_VERSION"),
            ))
            .with_instructions(
                "Ravel telemetry database. Every tool returns one result envelope: \
                 `data` holds the rows, `budget` what the call was allowed and what \
                 it spent, `coverage` whether the answer is complete, and \
                 `next_steps` what to call next. Start with ravel_capabilities.",
            )
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(auth::SUPPORTED_REVISIONS.as_slice())
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        let mut tools = tool_catalog();
        if self.agents.is_some() {
            tools.extend(agents_tool_catalog());
        }
        Ok(ListToolsResult::with_all_items(tools))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        let started = tokio::time::Instant::now();
        let (tenant_hash, subject) = tenant(&context)?;
        // One id per query tool call, on its envelope and on every audit
        // record its service calls write (ADR-1374 decision 3 item 6).
        let query_id = uuid::Uuid::new_v4().to_string();
        let is_agents = self.agents.is_some() && AGENTS_TOOLS.contains(&request.name.as_ref());
        let stamp = |envelope: Envelope| {
            if is_agents {
                envelope
            } else {
                envelope.with_query_id(&query_id)
            }
        };
        let args = Value::Object(request.arguments.unwrap_or_default());
        let (requested, budgets) = match requested_budgets(&args) {
            Ok(requested) => (
                requested.query,
                requested.clamp(&self.engine_config, &self.budget_config),
            ),
            // Nothing runs on a budget block this layer could not read. The
            // refusal is serialized under the deployment's own default
            // response cap, since the caller's cap is part of what failed.
            Err(message) => {
                let default =
                    McpRequestBudgets::default().clamp(&self.engine_config, &self.budget_config);
                return tool_result(&stamp(invalid_budget(message, &default)), tenant_hash);
            }
        };
        let ctx = build_tool_context(
            tenant_hash,
            self.clock.as_ref(),
            self.protection_horizon_ns,
            budgets,
            self.cursor_key,
            self.agents.is_some(),
        );

        // A notification stream the client did not ask for is traffic it did
        // not ask for, so the reporter exists only when a `progressToken`
        // does.
        let progress = context
            .meta
            .get_progress_token()
            .map(|token| ProgressReporter::new(context.peer.clone(), token));
        let mut backend =
            ServiceBackend::new(self.service.clone().with_audit_subject(subject), budgets)
                .with_requested_budgets(requested)
                .with_call_start(started)
                .with_progress(progress)
                .with_audit_call(&request.name, &query_id)
                .with_alert_rules(self.alert_rules.clone());
        if HELD_AUDIT_TOOLS.contains(&request.name.as_ref()) {
            backend = backend.holding_sql_audit();
        } else if request.name == HELD_DESCRIBE_TOOL {
            backend = backend.holding_describe_audit();
        }

        let agents = match &self.agents {
            Some(router) if is_agents => Some(AgentsRoute::new(router.clone(), &context)),
            _ => None,
        };
        // Both tool futures are boxed: inline, this block's state holds them
        // side by side, and an unoptimized build's poll frame for it alone
        // took over 250 KiB of the runtime thread's stack.
        let call = async {
            match &agents {
                Some(route) => Box::pin(dispatch_agents(&request.name, args, &ctx, route))
                    .await
                    .ok_or_else(|| ToolError::UnknownTool(request.name.to_string())),
                None => {
                    let envelope = Box::pin(dispatch(&request.name, args, &ctx, &backend)).await?;
                    Ok(Box::pin(backend.submit_held_audit(envelope)).await)
                }
            }
        };
        // The cancellation arm is biased first so a token already cancelled
        // drops the tool future before it is ever polled, rather than
        // spending a store request on a call whose client is gone.
        let dispatched = tokio::select! {
            biased;
            () = context.ct.cancelled() => {
                return Err(McpError::new(
                    ErrorCode::INTERNAL_ERROR,
                    "the tool call was cancelled",
                    None,
                ));
            }
            dispatched = call => dispatched,
        };

        match dispatched {
            Ok(envelope) => tool_result(&stamp(envelope), tenant_hash),
            // D4 reserves protocol errors for malformed JSON-RPC and for a
            // tool that cannot be routed. Both of these are the latter: a
            // name outside the catalog, and a catalog name whose body this
            // build does not carry. Neither ran, so neither has an envelope.
            Err(error @ (ToolError::UnknownTool(_) | ToolError::NotShipped(_))) => Err(
                // mcp-error-display-allow: both variants' `Display` is a fixed
                // sentence around the requested tool name, which the caller
                // sent (and for `NotShipped` is also a published catalog name).
                McpError::new(ErrorCode::METHOD_NOT_FOUND, error.to_string(), None),
            ),
        }
    }

    async fn on_cancelled(
        &self,
        notification: CancelledNotificationParam,
        _context: NotificationContext<RoleServer>,
    ) {
        // rmcp cancels the request's own token before calling this, which is
        // what drops the tool future awaiting in `call_tool`. Nothing to do
        // here but record which call went away, and why the client said so.
        tracing::debug!(
            request_id = ?notification.request_id,
            reason = ?notification.reason,
            "mcp tool call cancelled",
        );
    }
}

/// The tools whose SQL record waits for the tool's caps, so it says how many
/// rows the response carries. Each runs one SQL statement and awaits nothing
/// after it. `ravel_get_trace` runs its logs leg after its span lookup, so its
/// records are submitted as each statement ends.
const HELD_AUDIT_TOOLS: [&str; 2] = ["ravel_query_sql", "ravel_search_logs"];

/// The tool whose `describe_data` record waits for the tool's cursor check,
/// which reads what that call returned. It makes the one service call and
/// awaits nothing after it. `ravel_search_logs` makes the same call before its
/// statement, and that record is submitted before the statement runs.
const HELD_DESCRIBE_TOOL: &str = "ravel_describe_data";

/// The bound on an agents route's answer read back into a tool body. The
/// route bounds its own bodies (a state is at most `--agents-max-state-bytes`
/// and an events page at most 1,000 events); this only keeps a defect there
/// from growing without limit here.
const MAX_AGENTS_REPLY_BYTES: usize = 64 * 1024 * 1024;

/// The listener's agents client routes, called in process with the MCP
/// request's own headers. The route authenticates the caller with the
/// listener's resolver and checks the `agents` capability, takes its
/// admission permit and runs the coordinator, exactly as it does for an HTTP
/// request: the MCP layer adds no check of its own and skips none.
struct AgentsRoute {
    router: Router,
    headers: HeaderMap,
}

impl AgentsRoute {
    fn new(router: Router, context: &RequestContext<RoleServer>) -> Self {
        let mut headers = context
            .extensions
            .get::<axum::http::request::Parts>()
            .map(|parts| parts.headers.clone())
            .unwrap_or_default();
        for name in [CONTENT_LENGTH, CONTENT_TYPE, TRANSFER_ENCODING] {
            headers.remove(name);
        }
        AgentsRoute { router, headers }
    }
}

impl AgentsBackend for AgentsRoute {
    /// The route and the read of its body together run under the call's
    /// deadline. Past it the route future is dropped, the same cancellation a
    /// client cancel applies.
    async fn call(&self, call: AgentsCall) -> Result<AgentsReply, DeadlinePassed> {
        let deadline = call.deadline;
        tokio::time::timeout(deadline, self.route(call))
            .await
            .map_err(|_| DeadlinePassed)
    }
}

impl AgentsRoute {
    async fn route(&self, call: AgentsCall) -> AgentsReply {
        let mut uri = format!("/api/v1/agents/{}", call.route);
        for (index, (name, value)) in call.query.iter().enumerate() {
            uri.push(if index == 0 { '?' } else { '&' });
            uri.push_str(name);
            uri.push('=');
            percent_encode(value, &mut uri);
        }
        let method = match call.method {
            AgentsMethod::Get => Method::GET,
            AgentsMethod::Post => Method::POST,
        };
        let body = match &call.body {
            Some(body) => Body::from(serde_json::to_vec(body).unwrap_or_default()),
            None => Body::empty(),
        };
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(headers) = builder.headers_mut() {
            headers.extend(self.headers.clone());
            if call.body.is_some() {
                headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            }
        }
        let request = match builder.body(body) {
            Ok(request) => request,
            Err(_) => return unanswered(),
        };
        let response = match tower::ServiceExt::oneshot(self.router.clone(), request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let status = response.status().as_u16();
        match axum::body::to_bytes(response.into_body(), MAX_AGENTS_REPLY_BYTES).await {
            Ok(bytes) => AgentsReply {
                status,
                body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
            },
            Err(_) => unanswered(),
        }
    }
}

/// A request this adapter could not build or a reply it could not read: the
/// body renders it as an internal failure.
fn unanswered() -> AgentsReply {
    AgentsReply {
        status: 500,
        body: Value::Null,
    }
}

/// Percent-encode a query value, keeping only RFC 3986 unreserved bytes.
fn percent_encode(value: &str, out: &mut String) {
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
}

/// The tenant [`super::auth`] resolved, and the subject its tool calls'
/// audit records carry, from the HTTP parts rmcp carries into the request
/// extensions.
///
/// Absent means the request did not pass through the checks, which cannot
/// happen on this route. It is an internal error rather than a fallback to an
/// anonymous tenant: guessing one would serve another tenant's data.
fn tenant(
    context: &RequestContext<RoleServer>,
) -> Result<(TenantHash, Option<AuditSubject>), McpError> {
    context
        .extensions
        .get::<axum::http::request::Parts>()
        .and_then(|parts| parts.extensions.get::<AuthenticatedTenant>())
        .map(|AuthenticatedTenant(principal)| {
            (
                principal.tenant.hash(),
                ravel_query::http::audit_subject(principal),
            )
        })
        .ok_or_else(|| {
            McpError::internal_error("the request carries no authenticated tenant", None)
        })
}

/// One optional budget field, by name, out of arguments whose remaining
/// fields belong to the tool.
///
/// An absent or null field is the caller declining to lower that budget. A
/// field that is present but not of the declared type is named and refused,
/// never dropped: running the call at a default the caller did not ask for
/// and then reporting that default as `budget.effective` is a silent
/// substitution the caller has no way to notice.
fn budget_field<T: serde::de::DeserializeOwned>(
    args: &Value,
    name: &str,
) -> Result<Option<T>, String> {
    match args.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => serde_json::from_value(value.clone())
            .map(Some)
            .map_err(|error| format!("{name}: {error}")),
    }
}

/// The six lowerable budget knobs, as every data-returning tool's input
/// schema declares them (docs/reference/mcp.md). The first field that does
/// not parse is the reported one.
fn requested_budgets(args: &Value) -> Result<McpRequestBudgets, String> {
    Ok(McpRequestBudgets {
        max_rows: budget_field(args, "max_rows")?,
        max_response_bytes: budget_field(args, "max_response_bytes")?,
        deadline_ms: budget_field(args, "deadline_ms")?,
        query: RequestBudgets {
            max_bytes_scanned: budget_field::<u64>(args, "max_bytes_scanned")?
                .map(ByteLimit::Bounded),
            max_store_requests: budget_field::<u64>(args, "max_store_requests")?
                .map(RequestLimit::Bounded),
            max_segments: budget_field(args, "max_segments")?,
        },
    })
}

/// A budget block this adapter could not read, as a D4 `invalid_argument`
/// envelope.
///
/// The `budget` block stays null rather than reporting the defaults: no
/// budget was resolved and no operation ran, so a ceiling there would claim
/// the call was allowed something. The response is still serialized under the
/// default response cap, which is the cap actually in force for it.
fn invalid_budget(message: String, budgets: &McpEffectiveBudgets) -> Envelope {
    let envelope = Envelope {
        status: Status::Error,
        failure: Some(d4::invalid_argument(format!("budget argument {message}"))),
        next_steps: vec![NextStep {
            action: "correct_the_budget_argument".to_string(),
            detail: "send the named field with the type this tool's input schema declares, or \
                     omit it to run at the server's effective ceiling"
                .to_string(),
        }],
        ..Envelope::default()
    };
    envelope.fit(budgets.max_response_bytes).finish(false)
}

/// The deadline as a nanosecond offset. A duration too large for an `i64` is
/// the largest one that fits: the clamp already lowered it to the engine
/// ceiling, so this only guards the arithmetic.
fn deadline_ns(budgets: &McpEffectiveBudgets) -> i64 {
    i64::try_from(budgets.deadline.as_nanos()).unwrap_or(i64::MAX)
}

/// Builds the per-call [`ToolContext`] handed to a tool body.
///
/// `protection_horizon_ns` here is the deployment's configured horizon as a
/// *duration*, added to the call's own instant to get the *instant* through
/// which the pin the horizon protects stays alive -- the field the cursor
/// codec (`crates/ravel-mcp/src/cursor.rs`) expects. A saturating add, not a
/// subtraction: subtracting would hand the codec a past instant, which makes
/// every `effective_deadline_ns` clamp resolve to the past and every cursor
/// redemption expire unconditionally.
fn build_tool_context<'a>(
    tenant_hash: TenantHash,
    clock: &dyn Clock,
    protection_horizon_ns: i64,
    budgets: McpEffectiveBudgets,
    cursor_key: &'a CursorKey,
    agents_served: bool,
) -> ToolContext<'a> {
    let now_ns = clock.now_ns();
    ToolContext {
        tenant_hash,
        now_ns,
        deadline_ns: now_ns.saturating_add(deadline_ns(&budgets)),
        protection_horizon_ns: now_ns.saturating_add(protection_horizon_ns),
        budgets,
        cursor_key,
        agents_served,
    }
}

/// One envelope, as an MCP tool result.
///
/// Both forms carry the same envelope: `structured_content` for a client that
/// reads fields, and the compact text rendering for a model that reads the
/// result as text. An error envelope sets `isError`, so a client does not
/// have to inspect the envelope's own `status` to know the call failed.
fn tool_result(envelope: &Envelope, tenant_hash: TenantHash) -> Result<CallToolResponse, McpError> {
    let structured = serde_json::to_value(envelope)
        .map_err(|error| envelope_serialization_failure(&error, tenant_hash))?;
    let mut result = match envelope.status {
        Status::Error => CallToolResult::structured_error(structured),
        Status::Ok | Status::OkBounded | Status::OkPage => CallToolResult::structured(structured),
    };
    result.content = vec![ContentBlock::text(compact::render(envelope))];
    Ok(result.into())
}

/// The caller's message when a finished envelope cannot be serialized.
const ENVELOPE_NOT_SERIALIZED: &str = "the result envelope could not be serialized";

/// An envelope this adapter could not serialize, as a protocol-level internal
/// error. The caller receives only the fixed message and no `data`; the
/// serializer's error goes to the log through [`d4::log_redacted`].
fn envelope_serialization_failure(error: &serde_json::Error, tenant_hash: TenantHash) -> McpError {
    d4::log_redacted(ENVELOPE_NOT_SERIALIZED, error, tenant_hash);
    McpError::internal_error(ENVELOPE_NOT_SERIALIZED, None)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use ravel_mcp::budget::{McpBudgetConfig, McpRequestBudgets};
    use ravel_query::EngineConfig;

    use super::*;

    /// Deterministic injected clock: `now_ns()` always answers a fixed
    /// instant, so a test built on it needs no wall-clock tolerance.
    struct FixedClock(i64);

    impl Clock for FixedClock {
        fn now_ns(&self) -> i64 {
            self.0
        }
    }

    /// Issue #1560: the adapter must hand the cursor codec a FUTURE
    /// instant for `protection_horizon_ns` (the one through which a pinned
    /// snapshot stays protected), not a past one. Demonstrated against the
    /// pre-fix arithmetic: with `protection_horizon_ns:
    /// now_ns.saturating_sub(self.protection_horizon_ns)` in
    /// `build_tool_context`, this assertion fails with
    /// `assertion failed: ctx.protection_horizon_ns > now_ns` (both sides
    /// equal 1_700_000_000_000_000_000 minus/plus nothing meaningful --
    /// concretely the built value is `1_700_000_000_000_000_000 -
    /// 3_600_000_000_000 = 1_699_996_400_000_000_000`, which is less than
    /// `now_ns`, not greater). Restoring the `saturating_add` fixes it.
    #[test]
    fn built_context_carries_a_future_protection_horizon() {
        let now_ns: i64 = 1_700_000_000_000_000_000;
        let configured_horizon_ns: i64 = 3_600_000_000_000; // 1 h
        let clock = FixedClock(now_ns);
        let key = CursorKey::from_process_secret([0x11u8; CURSOR_KEY_LEN]);
        let budgets = McpRequestBudgets::default()
            .clamp(&EngineConfig::default(), &McpBudgetConfig::default());

        let ctx = build_tool_context(
            TenantHash([0x42u8; 16]),
            &clock,
            configured_horizon_ns,
            budgets,
            &key,
            false,
        );

        assert!(
            ctx.protection_horizon_ns > now_ns,
            "protection_horizon_ns must be strictly after the call's own instant \
             (now_ns={now_ns}, got={})",
            ctx.protection_horizon_ns
        );
        assert_eq!(ctx.protection_horizon_ns, now_ns + configured_horizon_ns);
    }

    /// `ravel_capabilities` reports exactly the revisions the route accepts:
    /// every reported revision passes the revision check, and the list is
    /// the one the check and `supported_protocol_versions` read.
    ///
    /// FLIP: a hardcoded list in `capability_rows` with one entry changed
    /// fails the equality, and its changed entry is refused by the check.
    #[test]
    fn capabilities_reports_the_revisions_the_route_accepts() {
        let clock = FixedClock(1_700_000_000_000_000_000);
        let key = CursorKey::from_process_secret([0x11u8; CURSOR_KEY_LEN]);
        let budgets = McpRequestBudgets::default()
            .clamp(&EngineConfig::default(), &McpBudgetConfig::default());
        let ctx = build_tool_context(TenantHash([0x42u8; 16]), &clock, 0, budgets, &key, false);

        let envelope = ravel_mcp::tools::capabilities::run(serde_json::json!({}), &ctx);
        let value = serde_json::to_value(&envelope).expect("envelope serializes");
        let reported: Vec<String> = value["data"]["rows"][0][1]["revisions"]
            .as_array()
            .expect("revisions is an array")
            .iter()
            .map(|revision| revision.as_str().expect("a string").to_string())
            .collect();
        let accepted: Vec<String> = auth::SUPPORTED_REVISIONS
            .iter()
            .map(|revision| revision.as_str().to_string())
            .collect();
        assert_eq!(reported, accepted);

        let body = axum::body::Bytes::from_static(
            br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"ravel_capabilities"}}"#,
        );
        for revision in &reported {
            let mut headers = HeaderMap::new();
            headers.insert(
                "mcp-protocol-version",
                HeaderValue::from_str(revision).expect("header value"),
            );
            headers.insert("mcp-method", HeaderValue::from_static("tools/call"));
            headers.insert("mcp-name", HeaderValue::from_static("ravel_capabilities"));
            assert!(
                auth::check_standard_headers(&headers, &body).is_ok(),
                "{revision} is reported but refused"
            );
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            "mcp-protocol-version",
            HeaderValue::from_static("2025-06-18"),
        );
        assert!(auth::check_standard_headers(&headers, &body).is_err());
    }

    /// An envelope the serializer refuses becomes an `INTERNAL_ERROR` with the
    /// fixed message and no `data`: nothing of the serializer's error reaches
    /// the caller, in any field of the serialized error. The error goes to the
    /// log once, with the tenant hash.
    ///
    /// FLIP (the pre-fix closure, which put `error.to_string()` into `data` as
    /// `reason`): the `data` and fragment assertions fail.
    /// FLIP (the fixed message with `: {error}` appended): the exact-message
    /// and fragment assertions fail.
    #[test]
    fn an_unserializable_envelope_reaches_the_caller_as_the_fixed_message() {
        const DETAIL: &str = "planted envelope fault at key s3://tenant-9/obj-0042";
        let planted = <serde_json::Error as serde::ser::Error>::custom(DETAIL);
        let tenant = TenantHash([0x6E; 16]);
        let (error, log) = super::super::service_impl::tests::capture_warn(|| {
            envelope_serialization_failure(&planted, tenant)
        });
        assert_eq!(error.code, ErrorCode::INTERNAL_ERROR);
        assert_eq!(error.message, ENVELOPE_NOT_SERIALIZED);
        assert_eq!(error.data, None);
        let wire = serde_json::to_string(&error).expect("an error serializes");
        super::super::service_impl::tests::assert_no_fragment(&wire, DETAIL);
        super::super::service_impl::tests::assert_logged_once(&log, DETAIL, tenant);
    }
}
