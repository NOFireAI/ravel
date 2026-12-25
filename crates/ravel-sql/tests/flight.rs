//! Flight SQL service tests (ticket C1d).
//!
//! These drive [`RavelFlightSqlService`] directly rather than through a tonic
//! listener. The trait methods are the contract these tests exercise, and
//! calling them in-process keeps the assertions about *behaviour* -- which
//! rows, which status, which tenant -- instead of about transport plumbing,
//! which services/ravel-server's own Flight test covers end to end over a
//! real channel.
//!
//! The single most important assertion here is the first one: a Flight query
//! returns exactly what `SqlExecutor::execute` returns for the equivalent
//! HTTP request, batch for batch. Everything else in this file is a rule
//! about what must *not* happen -- a foreign tenant redeeming a ticket, an
//! expired ticket still reading, a metadata method answering an
//! unauthenticated caller.
//!
//! The broader cross-cutting differential/tenancy/e2e suite lives in
//! tests/flight_differential.rs and tests/flight_tenancy.rs; these are this
//! file's own tests. The shared in-process harness lives in
//! [`util::flight_harness`], which those suites reuse.

#![cfg(feature = "flight-sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use crate::util;

use std::sync::Arc;
use std::time::Duration;

use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest, CommandGetCatalogs,
    CommandGetDbSchemas, CommandGetSqlInfo, CommandGetTableTypes, CommandGetTables,
    CommandPreparedStatementQuery, CommandStatementQuery, ProstMessageExt, TicketStatementQuery,
};
use arrow_flight::{FlightDescriptor, Ticket};
use datafusion::arrow::array::RecordBatch;
use futures::StreamExt;
use prost::Message;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::fault::{FaultKind, FaultPlan, Occurrence, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_query::{QueryAdmissionController, QueryConcurrencyLimit};
use ravel_sql::{FlightClock, FlightSqlConfig, FlightTicket, RavelFlightSqlService};
use ravel_types::accounting::{
    CostEstimate, NoopQueryCostRecorder, QueryAccountingSnapshot, QueryCostRecorder,
    QueryWorkloadClass,
};
use ravel_types::{TenantHash, TenantId};
use tonic::Request;
use tonic::metadata::MetadataMap;
use util::flight_harness::{
    Harness, TOKEN_KEY, TestAuth, collect, insert, merged, specs, statement_ticket,
};
use util::{NOW_NS, SegSpec, SeriesSpec, StallingStore, request, tenant_id};

const QUERY: &str = "SELECT ts, value FROM samples ORDER BY series_id, ts";

// ---------------------------------------------------------------------------
// Parity with the HTTP path
// ---------------------------------------------------------------------------

/// The load-bearing test: the two RPCs together return exactly what
/// `SqlExecutor::execute` returns for the equivalent HTTP request.
#[tokio::test]
async fn get_flight_info_then_do_get_returns_the_http_rows() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let harness = Harness::memory(&[(&tenant, &seg_specs)]).await;

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    let flight = harness.do_get("acme", &ticket).await.expect("do get");

    let http = harness
        .executor
        .execute(tenant.hash(), &request(QUERY))
        .await
        .expect("http execute");

    assert!(http.output.num_rows() > 0, "fixture must produce rows");
    assert_eq!(
        merged(&flight),
        merged(http.output.batches()),
        "flight and http must return identical rows"
    );
}

// ---------------------------------------------------------------------------
// No-null columns through a client reader (#4695)
// ---------------------------------------------------------------------------

/// The IPC validity-buffer length written for a column with no nulls:
/// arrow-ipc 59.3.3 writes none, where 59.3.0 wrote the full bitmap.
fn no_null_validity_len(_rows: usize) -> usize {
    0
}

/// One IPC record batch message header: its row count, each column's
/// FieldNode as `(length, null_count)`, and each buffer's length.
#[derive(Debug)]
struct RecordBatchLayout {
    length: usize,
    nodes: Vec<(usize, usize)>,
    buffer_lengths: Vec<usize>,
}

/// The layout of `message` when it is a record batch message.
fn record_batch_layout(message: &datafusion::arrow::ipc::Message<'_>) -> Option<RecordBatchLayout> {
    let header = message.header_as_record_batch()?;
    let count = |n: i64| usize::try_from(n).expect("non-negative count");
    Some(RecordBatchLayout {
        length: count(header.length()),
        nodes: header
            .nodes()
            .expect("field nodes")
            .iter()
            .map(|node| (count(node.length()), count(node.null_count())))
            .collect(),
        buffer_lengths: header
            .buffers()
            .expect("buffers")
            .iter()
            .map(|buffer| count(buffer.length()))
            .collect(),
    })
}

/// Walk the framing of an IPC stream (continuation marker, little-endian
/// metadata length, metadata, body) and return every record batch message's
/// layout, in stream order.
fn stream_record_batch_layouts(bytes: &[u8]) -> Vec<RecordBatchLayout> {
    use datafusion::arrow::ipc::root_as_message;

    let mut layouts = Vec::new();
    let mut offset = 0;
    loop {
        let prefix = bytes.get(offset..offset + 8).expect("message prefix");
        assert_eq!(
            &prefix[..4],
            &[0xFF_u8; 4],
            "continuation marker at {offset}"
        );
        let metadata_len = i32::from_le_bytes(prefix[4..].try_into().expect("four bytes"));
        offset += 8;
        if metadata_len == 0 {
            break;
        }
        let metadata_len = usize::try_from(metadata_len).expect("non-negative length");
        let metadata = bytes
            .get(offset..offset + metadata_len)
            .expect("message metadata");
        let message = root_as_message(metadata).expect("message header");
        offset += metadata_len + usize::try_from(message.bodyLength()).expect("body length");
        layouts.extend(record_batch_layout(&message));
    }
    assert_eq!(
        offset,
        bytes.len(),
        "the end-of-stream marker ends the bytes"
    );
    layouts
}

/// Assert the record batch messages of one answer: their rows sum to `rows`,
/// each column's null counts sum to `nulls[column]`, every column is fixed
/// width (one validity and one values buffer), every column a message carries
/// no nulls for has validity length `no_null_validity_len` of that message's
/// FieldNode length, and one message holds 9 rows or more, so the full bitmap
/// 59.3.0 wrote would be 2 bytes there and could not pass as the empty one.
fn assert_validity_layout(form: &str, layouts: &[RecordBatchLayout], rows: usize, nulls: &[usize]) {
    assert!(!layouts.is_empty(), "{form}: no record batch message");
    assert_eq!(
        layouts.iter().map(|layout| layout.length).sum::<usize>(),
        rows,
        "{form}: rows across messages: {layouts:?}"
    );
    for (column, expected) in nulls.iter().enumerate() {
        assert_eq!(
            layouts
                .iter()
                .map(|layout| layout.nodes[column].1)
                .sum::<usize>(),
            *expected,
            "{form}: nulls of column {column}: {layouts:?}"
        );
    }
    for layout in layouts {
        assert_eq!(layout.nodes.len(), nulls.len(), "{form}: {layout:?}");
        assert_eq!(
            layout.buffer_lengths.len(),
            2 * nulls.len(),
            "{form}: a validity and a values buffer per column: {layout:?}"
        );
        for (column, &(length, null_count)) in layout.nodes.iter().enumerate() {
            assert_eq!(length, layout.length, "{form}: {layout:?}");
            if null_count == 0 {
                assert_eq!(
                    layout.buffer_lengths[2 * column],
                    no_null_validity_len(length),
                    "{form}: validity of no-null column {column}: {layout:?}"
                );
            }
        }
    }
    assert!(
        layouts.iter().any(|layout| layout.length >= 9),
        "{form}: no message holds 9 rows or more: {layouts:?}"
    );
}

/// One series, ten samples, one segment. The value 1.0 occurs exactly three
/// times.
fn validity_specs() -> Vec<SegSpec> {
    let values = [0.5, 1.0, 2.5, 4.0, 1.0, -3.0, 6.25, 1.0, 8.0, 9.5];
    let samples = (1_i64..).zip(values).map(|(i, v)| (100 * i, v)).collect();
    vec![SegSpec::new(
        10,
        1,
        1,
        vec![SeriesSpec::new("cpu", samples)],
    )]
}

/// Read `sql`'s answer back through a client reader in both wire forms, the
/// `/api/v1/sql` Arrow stream (`to_arrow_ipc`) and Flight SQL `DoGet`, and
/// check each against the executor's batches and the validity layout pin.
/// `nulls` is the expected null count of each column.
async fn assert_no_null_answer_reads_back(
    harness: &Harness,
    tenant: &TenantId,
    sql: &str,
    nulls: &[usize],
) {
    use arrow_flight::FlightData;
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::error::FlightError;
    use datafusion::arrow::ipc::reader::StreamReader;
    use datafusion::arrow::ipc::root_as_message;
    use futures::TryStreamExt;

    let http = harness
        .executor
        .execute(tenant.hash(), &request(sql))
        .await
        .expect("http execute");
    let expected = merged(http.output.batches());
    assert_eq!(expected.num_rows(), 10, "{sql}: fixture rows");

    let bytes = http.output.to_arrow_ipc().expect("arrow ipc");
    let read: Vec<RecordBatch> = StreamReader::try_new(bytes.as_slice(), None)
        .expect("stream reader")
        .map(|batch| batch.expect("stream batch"))
        .collect();
    let read = merged(&read);
    assert_eq!(read, expected, "{sql}: arrow stream read back");
    for (column, expected_nulls) in nulls.iter().enumerate() {
        assert_eq!(
            read.column(column).null_count(),
            *expected_nulls,
            "{sql}: arrow stream nulls of column {column}"
        );
    }
    assert_validity_layout(
        "arrow stream",
        &stream_record_batch_layouts(&bytes),
        10,
        nulls,
    );

    let ticket = harness
        .get_flight_info("acme", sql)
        .await
        .expect("flight info");
    let data: Vec<FlightData> = harness
        .do_get_stream("acme", &ticket)
        .await
        .expect("do get")
        .try_collect()
        .await
        .expect("flight data");
    let layouts: Vec<RecordBatchLayout> = data
        .iter()
        .filter_map(|item| {
            record_batch_layout(&root_as_message(&item.data_header).expect("data header"))
        })
        .collect();
    let decoded: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
        futures::stream::iter(data.into_iter().map(Ok::<_, FlightError>)),
    )
    .try_collect()
    .await
    .expect("flight decode");
    let decoded = merged(&decoded);
    assert_eq!(decoded, expected, "{sql}: flight read back");
    for (column, expected_nulls) in nulls.iter().enumerate() {
        assert_eq!(
            decoded.column(column).null_count(),
            *expected_nulls,
            "{sql}: flight nulls of column {column}"
        );
    }
    assert_validity_layout("flight", &layouts, 10, nulls);
}

/// A client reads a SQL answer whose columns have no nulls back from both the
/// `/api/v1/sql` Arrow stream bytes and the Flight SQL `DoGet` stream, and
/// each equals the executor's answer. Both writers are the production ones,
/// called unchanged: `QueryOutput::to_arrow_ipc` and the statement path's
/// encoder.
///
/// The record batch headers of both forms pin the validity length written for
/// each no-null column at arrow-ipc 59.3.3's empty validity buffer (#4695),
/// so these same reads prove the client readers accept it. The `NULLIF`
/// statement is a control: its value column holds exactly 3 nulls.
///
/// Limit: the readers here are this build's arrow-rs. No non-Rust client runs
/// in CI, and the claim that a 59.3.0 reader accepts the new layout rests on
/// that reader ignoring the validity buffer when null_count is 0; no
/// assertion here covers it.
///
/// FLIP: `no_null_validity_len` returning the full bitmap length,
/// `rows.div_ceil(8)`, fails the layout pin; changing
/// one value of the expected batch fails the equality; a `NULLIF` operand the
/// fixture does not hold fails the control's null count.
#[tokio::test]
async fn no_null_columns_read_back_through_client_readers_with_the_pinned_validity_length() {
    let tenant = tenant_id("acme");
    let seg_specs = validity_specs();
    let harness = Harness::memory(&[(&tenant, &seg_specs)]).await;

    assert_no_null_answer_reads_back(
        &harness,
        &tenant,
        "SELECT ts, value FROM samples ORDER BY ts",
        &[0, 0],
    )
    .await;
    assert_no_null_answer_reads_back(
        &harness,
        &tenant,
        "SELECT ts, NULLIF(value, 1.0) AS value FROM samples ORDER BY ts",
        &[0, 3],
    )
    .await;
}

// ---------------------------------------------------------------------------
// Evidential audit at stream completion (ADR-0062 §2a)
// ---------------------------------------------------------------------------

/// Captures every submitted audit event, reporting durability success.
struct RecordingSink {
    events: Arc<std::sync::Mutex<Vec<ravel_maintain::AuditEvent>>>,
}

#[async_trait::async_trait]
impl ravel_maintain::QueryAuditSink for RecordingSink {
    async fn submit(
        &self,
        event: ravel_maintain::AuditEvent,
    ) -> Result<(), ravel_maintain::MaintainError> {
        self.events.lock().expect("lock").push(event);
        Ok(())
    }
}

/// A full `GetFlightInfo` -> `DoGet` over the real service submits exactly one
/// audit event, at stream completion, with `ok` status and the statement text.
/// The audit fires only once the result stream is fully drained (`do_get`
/// collects it), proving the audit is bound to completion, not construction.
#[tokio::test]
async fn a_completed_do_get_records_one_ok_audit_event_at_stream_end() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let mut harness = Harness::memory(&[(&tenant, &seg_specs)]).await;

    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    harness.service = RavelFlightSqlService::new(
        Arc::clone(&harness.executor),
        TestAuth::new(&[("acme", &tenant)]),
        Arc::clone(&harness.clock) as Arc<dyn FlightClock>,
        FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            ..FlightSqlConfig::default()
        },
        Arc::new(NoopQueryCostRecorder),
        QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
    )
    .with_audit_sink(Arc::new(RecordingSink {
        events: Arc::clone(&events),
    }));

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    // No audit yet: GetFlightInfo only plans; nothing has executed.
    assert!(
        events.lock().expect("lock").is_empty(),
        "GetFlightInfo must not audit; the statement has not executed"
    );

    let rows = harness.do_get("acme", &ticket).await.expect("do get");
    assert!(!rows.is_empty(), "the fixture produces rows");

    let guard = events.lock().expect("lock");
    assert_eq!(guard.len(), 1, "exactly one audit event per executed DoGet");
    let event = &guard[0];
    assert_eq!(
        event.severity_text, "INFO",
        "a fully-drained successful stream records ok"
    );
    let text = event
        .attrs
        .iter()
        .find(|(k, _)| k == "query.text")
        .and_then(|(_, v)| match v {
            ravel_logseg::AttrValue::Str(s) => Some(s.as_str()),
            _ => None,
        });
    assert_eq!(text, Some(QUERY), "the audited text is the statement");
}

/// The pin is what makes the two RPCs one query: a commit landing between
/// `GetFlightInfo` and `DoGet` must not appear in the results, because the
/// ticket already fixed the snapshot. A `DoGet` that re-resolved would return
/// the new row and quietly give two different answers to one query.
#[tokio::test]
async fn a_commit_landing_between_the_two_rpcs_is_not_visible() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let harness = Harness::memory(&[(&tenant, &seg_specs)]).await;

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");

    // A new segment is committed after the ticket was minted.
    let extra = SegSpec::new(30, 1, 3, vec![SeriesSpec::new("cpu", vec![(400, 4.0)])]);
    util::publish_segment(harness.store.as_ref(), &tenant, 99, &extra).await;

    let pinned = harness.do_get("acme", &ticket).await.expect("do get");
    let pinned_rows: usize = pinned.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(pinned_rows, 4, "the ticket's pinned segment set, unchanged");

    // A fresh GetFlightInfo resolves again and does see it, which is what
    // makes the assertion above about pinning rather than about caching.
    let fresh = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    let fresh_rows: usize = harness
        .do_get("acme", &fresh)
        .await
        .expect("do get")
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(fresh_rows, 5, "a new resolve sees the new commit");
}

// ---------------------------------------------------------------------------
// Tenancy
// ---------------------------------------------------------------------------

/// The security decision enforced here: the ticket's embedded tenant is
/// a value to check, never a source of authority. A ticket minted for one
/// tenant and presented with another's credentials is denied before the pinned
/// snapshot is touched.
#[tokio::test]
async fn a_ticket_redeemed_by_another_tenant_is_denied() {
    let acme = tenant_id("acme");
    let other = tenant_id("other");
    let seg_specs = specs();
    let harness = Harness::memory(&[(&acme, &seg_specs), (&other, &seg_specs)]).await;

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    let status = harness
        .do_get("other", &ticket)
        .await
        .expect_err("cross-tenant redemption is denied");
    assert_eq!(status.code(), tonic::Code::PermissionDenied);
}

#[tokio::test]
async fn an_unauthenticated_statement_request_is_rejected() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let harness = Harness::memory(&[(&tenant, &seg_specs)]).await;

    let status = harness
        .get_flight_info("nope", QUERY)
        .await
        .expect_err("rejected");
    assert_eq!(status.code(), tonic::Code::Unauthenticated);
}

// ---------------------------------------------------------------------------
// Ticket expiry
// ---------------------------------------------------------------------------

/// Replaying a ticket after its deadline fails `SnapshotInvalidated`
/// (`UNAVAILABLE`), never with data read under a pin the GC no longer
/// protects.
#[tokio::test]
async fn an_expired_ticket_is_rejected() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let harness = Harness::memory(&[(&tenant, &seg_specs)]).await;

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    // Valid right now.
    harness.do_get("acme", &ticket).await.expect("do get");

    // Past the 30 s deadline the ticket carries.
    harness.clock.advance(31 * 1_000_000_000);
    let status = harness
        .do_get("acme", &ticket)
        .await
        .expect_err("expired ticket is refused");
    assert_eq!(status.code(), tonic::Code::Unavailable);
}

/// The deadline is minted from the clock at `GetFlightInfo` and bounded by the
/// GC protection horizon, so a request cannot buy a longer pin than the
/// horizon allows.
#[tokio::test]
async fn the_ticket_deadline_is_bounded_by_the_gc_protection_horizon() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let mut harness = Harness::memory(&[(&tenant, &seg_specs)]).await;
    harness.service = RavelFlightSqlService::new(
        Arc::clone(&harness.executor),
        TestAuth::new(&[("acme", &tenant)]),
        Arc::clone(&harness.clock) as Arc<dyn FlightClock>,
        FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            gc_protection_horizon: Duration::from_secs(5),
            ..FlightSqlConfig::default()
        },
        Arc::new(NoopQueryCostRecorder),
        ravel_query::QueryAdmissionController::shared(
            ravel_query::QueryConcurrencyLimit::Unlimited,
        ),
    );

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    let decoded = FlightTicket::decode(
        &statement_ticket(&ticket).statement_handle,
        harness.service.ticket_key(),
    )
    .expect("ticket decodes");
    assert_eq!(decoded.deadline_ns, NOW_NS + 5_000_000_000);
    assert_eq!(decoded.tenant, tenant.hash());
    assert_eq!(decoded.now_ns, NOW_NS);
    assert!(!decoded.segments.is_empty());
}

/// A ticket tampered with after minting -- here, its deadline
/// extended -- and re-signed under a key an attacker does not have (they
/// cannot have the server's in-process secret, so any key they pick stands
/// in for that) is refused at `DoGet` with a MAC mismatch, never silently
/// honored.
#[tokio::test]
async fn a_tampered_ticket_is_rejected_by_do_get() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let harness = Harness::memory(&[(&tenant, &seg_specs)]).await;

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    let mut decoded = FlightTicket::decode(
        &statement_ticket(&ticket).statement_handle,
        harness.service.ticket_key(),
    )
    .expect("ticket decodes");

    // Tamper with the pinned deadline, then re-encode under a key that is
    // not the server's: an attacker without the in-process secret cannot
    // reproduce the real MAC over the modified bytes.
    decoded.deadline_ns += 1_000_000_000_000;
    let attacker_key = [0xAAu8; ravel_sql::TICKET_KEY_LEN];
    let forged = decoded.encode(&attacker_key).expect("encode");
    let forged_ticket = Ticket::new(
        TicketStatementQuery {
            statement_handle: forged.into(),
        }
        .as_any()
        .encode_to_vec(),
    );

    let status = harness
        .do_get("acme", &forged_ticket)
        .await
        .expect_err("tampered ticket is refused");
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

/// A ticket honestly carrying a deadline far beyond this
/// deployment's GC protection horizon -- re-signed with the real key, not
/// tampered -- must not hand `DoGet` a multi-hour wall budget. The read never
/// completes ([`StallingStore`]), so the only way this call can end is a
/// deadline firing; without the pin, `DoGet` would trust the ticket's own
/// `deadline_ns` verbatim and this would have hung far past any reasonable
/// test bound. The fix re-derives the deployment's own horizon-bounded budget
/// at redemption and takes the minimum with the ticket's value, so the
/// embedded deadline can only ever shorten the effective budget, never
/// lengthen it past what this deployment allows today.
#[tokio::test]
async fn do_get_bounds_a_stalled_read_to_the_gc_horizon_not_the_tickets_own_deadline() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();

    // Publish through a plain store...
    let inner: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let plain = Harness::build(Arc::clone(&inner), &[(&tenant, &seg_specs)]).await;
    drop(plain);

    // ...then redeem through a wrapper whose segment reads never complete, so
    // the only possible outcome is a deadline firing, not a race against how
    // fast an in-memory read happens to be.
    let stalling: Arc<dyn ObjectStoreBackend> = StallingStore::new(inner);
    let mut harness = Harness::build(stalling, &[]).await;
    harness.service = RavelFlightSqlService::new(
        Arc::clone(&harness.executor),
        TestAuth::new(&[("acme", &tenant)]),
        Arc::clone(&harness.clock) as Arc<dyn FlightClock>,
        FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            gc_protection_horizon: Duration::from_millis(50),
            ..FlightSqlConfig::default()
        },
        Arc::new(NoopQueryCostRecorder),
        ravel_query::QueryAdmissionController::shared(
            ravel_query::QueryConcurrencyLimit::Unlimited,
        ),
    );

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    let mut decoded = FlightTicket::decode(
        &statement_ticket(&ticket).statement_handle,
        harness.service.ticket_key(),
    )
    .expect("ticket decodes");
    // Honestly far beyond the 50 ms horizon -- simulates a ticket this same
    // server signed under a looser policy than the one redemption enforces
    // today.
    decoded.deadline_ns = NOW_NS + 3_600_000_000_000;
    let re_encoded = decoded
        .encode(harness.service.ticket_key())
        .expect("re-encode under the real key");
    let far_future_ticket = Ticket::new(
        TicketStatementQuery {
            statement_handle: re_encoded.into(),
        }
        .as_any()
        .encode_to_vec(),
    );

    let status = harness
        .do_get("acme", &far_future_ticket)
        .await
        .expect_err("bounded by the gc horizon, not the ticket's own deadline");
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
}

// ---------------------------------------------------------------------------
// The snapshot retry contract on the pinned path
// ---------------------------------------------------------------------------

/// A pinned segment that blips missing before the first batch is retried
/// exactly once, against the *same* pin, and the query then succeeds.
#[tokio::test]
async fn a_vanished_segment_before_the_first_batch_retries_once_and_succeeds() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::NotFoundBlip)
            .with_key_contains(".rseg")
            .with_occurrence(Occurrence::Nth(1)),
    );
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(ravel_object_store::fault::FaultStore::new(
        MemoryStore::new(),
        plan,
    ));
    let harness = Harness::build(store, &[(&tenant, &seg_specs)]).await;

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    let batches = harness
        .do_get("acme", &ticket)
        .await
        .expect("the retry against the same pin succeeds");
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 4, "every fixture sample survives the retry");
}

/// A pinned segment that stays missing fails `SnapshotInvalidated`. There is
/// no re-resolve to fall back on: the ticket fixed the snapshot, and
/// substituting a different one is exactly what the pin forbids.
#[tokio::test]
async fn a_segment_that_stays_missing_fails_snapshot_invalidated() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::NotFoundBlip)
            .with_key_contains(".rseg")
            .with_occurrence(Occurrence::Always),
    );
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(ravel_object_store::fault::FaultStore::new(
        MemoryStore::new(),
        plan,
    ));
    let harness = Harness::build(store, &[(&tenant, &seg_specs)]).await;

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    let status = harness
        .do_get("acme", &ticket)
        .await
        .expect_err("a permanently missing segment fails");
    assert_eq!(status.code(), tonic::Code::Unavailable);
}

// ---------------------------------------------------------------------------
// Permanent versus transient storage faults
// ---------------------------------------------------------------------------

/// A corrupt RSEG object fails the same way on every read, so the statement
/// answers `INTERNAL` with the corruption message, never the retryable
/// `UNAVAILABLE` a client would retry forever.
#[tokio::test]
async fn a_corrupt_segment_answers_internal_not_unavailable() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::CorruptRange)
            .with_key_contains(".rseg")
            .with_occurrence(Occurrence::Always),
    );
    let faults = Arc::new(ravel_object_store::fault::FaultStore::new(
        MemoryStore::new(),
        plan,
    ));
    let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&faults) as Arc<dyn ObjectStoreBackend>;
    let harness = Harness::build(store, &[(&tenant, &seg_specs)]).await;

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    let status = harness
        .do_get("acme", &ticket)
        .await
        .expect_err("a corrupt segment fails the statement");
    assert!(
        faults.fault_count(Op::Get, FaultKind::CorruptRange) >= 1,
        "the corruption fault never fired"
    );
    assert_eq!(status.code(), tonic::Code::Internal, "{status:?}");
    assert_eq!(status.message(), ravel_sql::MSG_CORRUPT);
}

/// A transient store fault on the same read keeps the retryable class.
#[tokio::test]
async fn a_transient_segment_fault_answers_unavailable() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::Transient("store blip".to_string()))
            .with_key_contains(".rseg")
            .with_occurrence(Occurrence::Always),
    );
    let faults = Arc::new(ravel_object_store::fault::FaultStore::new(
        MemoryStore::new(),
        plan,
    ));
    let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&faults) as Arc<dyn ObjectStoreBackend>;
    let harness = Harness::build(store, &[(&tenant, &seg_specs)]).await;

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    let status = harness
        .do_get("acme", &ticket)
        .await
        .expect_err("a failing store fails the statement");
    assert!(
        faults.fault_count(Op::Get, FaultKind::Transient) >= 1,
        "the transient fault never fired"
    );
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert_eq!(status.message(), ravel_sql::MSG_UNAVAILABLE);
}

// ---------------------------------------------------------------------------
// Cancellation
// ---------------------------------------------------------------------------

/// Dropping a `DoGet` stream mid-flight returns the tenant's reserved bytes,
/// with no explicit release path: the stream owns the session, the session
/// owns the delegating pool, and every reservation shrinks through it into the
/// tenant accountant on the way down.
#[tokio::test]
async fn dropping_a_do_get_stream_returns_the_tenant_reservation() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let harness = Harness::memory(&[(&tenant, &seg_specs)]).await;
    let budget = harness.executor.tenant_budget(tenant.hash());

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    let statement = statement_ticket(&ticket);
    let mut request = Request::new(ticket.clone());
    insert(request.metadata_mut(), TOKEN_KEY, "acme");

    let mut stream = harness
        .service
        .do_get_statement(statement, request)
        .await
        .expect("do get")
        .into_inner();
    // Pull one message, then abandon the stream the way a disconnecting
    // client does.
    let _first = stream.next().await.expect("a first message");
    drop(stream);

    assert_eq!(
        budget.reserved(),
        0,
        "a dropped stream must return every reserved byte to the tenant"
    );
}

// ---------------------------------------------------------------------------
// Catalog / metadata
// ---------------------------------------------------------------------------

/// Every catalog/metadata method denies a caller with no valid tenant
/// credentials. The payloads are constants, but default-deny is the invariant
/// regardless.
#[tokio::test]
async fn catalog_and_metadata_methods_reject_a_request_without_a_tenant() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let harness = Harness::memory(&[(&tenant, &seg_specs)]).await;
    let service = &harness.service;

    macro_rules! deny {
        ($call:expr) => {{
            let status = $call
                .await
                .map(|_| ())
                .expect_err("rejected without a tenant");
            assert_eq!(status.code(), tonic::Code::Unauthenticated);
        }};
    }

    let descriptor = || Request::new(FlightDescriptor::new_cmd(Vec::new()));
    let ticket = || Request::new(Ticket::new(Vec::new()));

    deny!(service.get_flight_info_catalogs(CommandGetCatalogs::default(), descriptor()));
    deny!(service.get_flight_info_schemas(CommandGetDbSchemas::default(), descriptor()));
    deny!(service.get_flight_info_tables(CommandGetTables::default(), descriptor()));
    deny!(service.get_flight_info_table_types(CommandGetTableTypes::default(), descriptor()));
    deny!(service.get_flight_info_sql_info(CommandGetSqlInfo::default(), descriptor()));
    deny!(service.do_get_catalogs(CommandGetCatalogs::default(), ticket()));
    deny!(service.do_get_schemas(CommandGetDbSchemas::default(), ticket()));
    deny!(service.do_get_tables(CommandGetTables::default(), ticket()));
    deny!(service.do_get_table_types(CommandGetTableTypes::default(), ticket()));
    deny!(service.do_get_sql_info(CommandGetSqlInfo::default(), ticket()));
    // The statement path too, on both RPCs.
    deny!(service.get_flight_info_statement(
        CommandStatementQuery {
            query: QUERY.to_string(),
            transaction_id: None,
        },
        descriptor(),
    ));
    deny!(service.do_get_statement(TicketStatementQuery::default(), ticket()));
}

/// An authenticated caller sees exactly one catalog, one schema, one table,
/// and one table type.
#[tokio::test]
async fn catalog_and_metadata_methods_answer_an_authenticated_caller() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let harness = Harness::memory(&[(&tenant, &seg_specs)]).await;

    let authed = |request: &mut MetadataMap| insert(request, TOKEN_KEY, "acme");

    let mut request = Request::new(Ticket::new(Vec::new()));
    authed(request.metadata_mut());
    let batches = collect(
        harness
            .service
            .do_get_tables(CommandGetTables::default(), request)
            .await
            .expect("tables")
            .into_inner(),
    )
    .await
    .expect("decodes");
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 5, "one row per registered table");

    let mut request = Request::new(FlightDescriptor::new_cmd(Vec::new()));
    authed(request.metadata_mut());
    let info = harness
        .service
        .get_flight_info_catalogs(CommandGetCatalogs::default(), request)
        .await
        .expect("catalogs info")
        .into_inner();
    assert_eq!(info.endpoint.len(), 1);
    assert!(info.endpoint[0].ticket.is_some());
}

// ---------------------------------------------------------------------------
// Out-of-scope surfaces
// ---------------------------------------------------------------------------

/// Prepared statements are out of the v1 scope and say so explicitly.
#[tokio::test]
async fn prepared_statement_methods_are_unimplemented() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let harness = Harness::memory(&[(&tenant, &seg_specs)]).await;
    let service = &harness.service;

    // Authenticated on purpose: the refusal must not depend on credentials
    // being absent.
    let mut descriptor = Request::new(FlightDescriptor::new_cmd(Vec::new()));
    insert(descriptor.metadata_mut(), TOKEN_KEY, "acme");
    let status = service
        .get_flight_info_prepared_statement(
            CommandPreparedStatementQuery {
                prepared_statement_handle: Vec::new().into(),
            },
            descriptor,
        )
        .await
        .map(|_| ())
        .expect_err("prepared statements must be refused");
    assert_eq!(status.code(), tonic::Code::Unimplemented);

    let mut ticket = Request::new(Ticket::new(Vec::new()));
    insert(ticket.metadata_mut(), TOKEN_KEY, "acme");
    let status = service
        .do_get_prepared_statement(
            CommandPreparedStatementQuery {
                prepared_statement_handle: Vec::new().into(),
            },
            ticket,
        )
        .await
        .map(|_| ())
        .expect_err("prepared statements must be refused");
    assert_eq!(status.code(), tonic::Code::Unimplemented);

    let mut action = Request::new(arrow_flight::Action::new("CreatePreparedStatement", vec![]));
    insert(action.metadata_mut(), TOKEN_KEY, "acme");
    let status = service
        .do_action_create_prepared_statement(
            ActionCreatePreparedStatementRequest {
                query: QUERY.to_string(),
                transaction_id: None,
            },
            action,
        )
        .await
        .map(|_| ())
        .expect_err("prepared statements must be refused");
    assert_eq!(status.code(), tonic::Code::Unimplemented);

    let mut action = Request::new(arrow_flight::Action::new("ClosePreparedStatement", vec![]));
    insert(action.metadata_mut(), TOKEN_KEY, "acme");
    let status = service
        .do_action_close_prepared_statement(
            ActionClosePreparedStatementRequest {
                prepared_statement_handle: Vec::new().into(),
            },
            action,
        )
        .await
        .map(|_| ())
        .expect_err("prepared statements must be refused");
    assert_eq!(status.code(), tonic::Code::Unimplemented);
}

/// The security gate runs before the catalog is touched, on this transport
/// too: a write statement is refused at `GetFlightInfo` with no LIST.
#[tokio::test]
async fn a_write_statement_is_rejected_before_any_catalog_work() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let store = util::CountingStore::new(Arc::new(MemoryStore::new()));
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    let harness = Harness::build(backend, &[(&tenant, &seg_specs)]).await;
    let before = store.total_ops();

    let status = harness
        .get_flight_info("acme", "INSERT INTO samples VALUES (1, 2)")
        .await
        .expect_err("rejected");
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        store.total_ops(),
        before,
        "a rejected statement must cost no store operation"
    );
}

// ---------------------------------------------------------------------------
// Query audit (ADR-0042 decision 4)
// ---------------------------------------------------------------------------
//
// A statement executed over Flight SQL must leave the same durable, unforgeable
// query-audit trail an HTTP `POST /api/v1/sql` request leaves. These mirror the
// `a_successful_query_writes_one_ok_audit_record` family in
// services/ravel-server/tests/sql_endpoint.rs: read the written record straight
// back off the store and assert its tenant, text, and status.

/// Read back every query-audit record written to `tenant`'s audit shard, the
/// same round trip the writer's own tests in ravel-maintain use.
async fn read_query_audit(
    store: &dyn ObjectStoreBackend,
    tenant: &ravel_types::TenantHash,
) -> Vec<ravel_logseg::LogRecord> {
    use ravel_commit::{keys, record};
    use ravel_logseg::{Predicate, RlogConfig, RlogReader};
    use ravel_object_store::{GetRange, list_all};
    use ravel_types::Signal;

    let prefix =
        keys::commit_shard_prefix(tenant, Signal::Audit, ravel_maintain::QUERY_AUDIT_SHARD)
            .expect("audit shard prefix");
    let metas = list_all(store, &prefix).await.expect("list audit shard");
    let cfg = RlogConfig::default();
    let mut out = Vec::new();
    for meta in metas {
        let got = store
            .get(&meta.key, GetRange::Full)
            .await
            .expect("get commit record");
        let commit = record::decode(&got.data).expect("decode commit record");
        let data_key = keys::reconstruct_data_key(&commit).expect("reconstruct data key");
        let object = store
            .get(&data_key, GetRange::Full)
            .await
            .expect("get audit object");
        let reader = RlogReader::new(object.data.as_ref(), &cfg).expect("rlog reader");
        let (rows, _stats) = reader
            .scan(&Predicate::And(Vec::new()))
            .expect("scan audit object");
        out.extend(rows);
    }
    out
}

/// One string-valued attr off a decoded audit record, or `None`.
fn str_attr<'a>(row: &'a ravel_logseg::LogRecord, key: &str) -> Option<&'a str> {
    row.attrs.iter().find(|(k, _)| k == key).and_then(|(_, v)| {
        if let ravel_logseg::AttrValue::Str(s) = v {
            Some(s.as_str())
        } else {
            None
        }
    })
}

/// Install a group-commit [`AuditPipeline`] over `store` as `harness`'s audit
/// sink (EL-5 routes Flight audit through the sink; EL-7 installs the real
/// process pipeline). `max_batch = 1` flushes on every submit so a single
/// statement's record is durable by the time the audited stream ends, which is
/// what lets `read_query_audit` read it straight back out of `store`.
fn install_pipeline_sink(
    harness: &mut Harness,
    tenant: &TenantId,
    store: Arc<dyn ObjectStoreBackend>,
    mode: ravel_maintain::AuditMode,
) {
    let config = ravel_maintain::AuditPipelineConfig {
        max_batch: 1,
        max_age: Duration::from_millis(5),
        shard: ravel_maintain::QUERY_AUDIT_SHARD,
        audit_mode: mode,
        channel_capacity: 64,
    };
    let sink: Arc<dyn ravel_maintain::QueryAuditSink> =
        Arc::new(ravel_maintain::AuditPipeline::spawn(store, config));
    harness.service = RavelFlightSqlService::new(
        Arc::clone(&harness.executor),
        TestAuth::new(&[("acme", tenant)]),
        Arc::clone(&harness.clock) as Arc<dyn FlightClock>,
        FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            ..FlightSqlConfig::default()
        },
        Arc::new(NoopQueryCostRecorder),
        QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
    )
    .with_audit_sink(sink);
}

/// A successful Flight statement execution writes exactly one `ok` query-audit
/// record, attributed to the resolved tenant, carrying the statement text
/// verbatim. This is the transport-level analogue of
/// `a_successful_query_writes_one_ok_audit_record` on the HTTP endpoint. The
/// record is written by the pipeline at stream completion, so a fully-drained
/// `DoGet` is what makes it durable.
#[tokio::test]
async fn a_successful_flight_statement_writes_one_ok_audit_record() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let mut harness = Harness::memory(&[(&tenant, &seg_specs)]).await;
    let store = Arc::clone(&harness.store);
    install_pipeline_sink(
        &mut harness,
        &tenant,
        store,
        ravel_maintain::AuditMode::Required,
    );

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    let batches = harness.do_get("acme", &ticket).await.expect("do get");
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert!(rows > 0, "the fixture must produce rows");

    // Exactly one record: `GetFlightInfo` only plans (it writes no audit), and
    // the single `DoGet` executes the statement once and audits at completion.
    let audit = read_query_audit(harness.store.as_ref(), &tenant.hash()).await;
    assert_eq!(
        audit.len(),
        1,
        "one executed statement writes exactly one audit record"
    );
    let row = &audit[0];
    assert_eq!(str_attr(row, "kind"), Some("query"));
    assert_eq!(str_attr(row, "query.language"), Some("sql"));
    assert_eq!(
        str_attr(row, "query.tenant"),
        Some(tenant.hash().to_hex().as_str()),
        "the record is attributed to the resolved tenant"
    );
    assert_eq!(str_attr(row, "query.status"), Some("ok"));
    assert_eq!(str_attr(row, "query.text"), Some(QUERY));
    assert_eq!(row.severity_text, "INFO");
}

/// A statement that plans cleanly at `GetFlightInfo` but fails at `DoGet` (its
/// pinned segments have vanished) still writes exactly one audit record, with
/// `status = error`. The fault targets only metric L0 segment reads (`/m/l0/`),
/// so snapshot resolution, the audit write (`/u/`), and the audit read-back all
/// work: only the scan fails, which is what turns a planned statement into a
/// failed execution -- and the audited status reflects that failure, not a
/// blind "started".
#[tokio::test]
async fn a_failed_flight_statement_writes_a_status_error_audit_record() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::NotFoundBlip)
            .with_key_contains("/m/l0/")
            .with_occurrence(Occurrence::Always),
    );
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(ravel_object_store::fault::FaultStore::new(
        MemoryStore::new(),
        plan,
    ));
    let mut harness = Harness::build(Arc::clone(&store), &[(&tenant, &seg_specs)]).await;
    install_pipeline_sink(
        &mut harness,
        &tenant,
        Arc::clone(&store),
        ravel_maintain::AuditMode::Required,
    );

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info plans without touching segments");
    let status = harness
        .do_get("acme", &ticket)
        .await
        .expect_err("a permanently missing segment fails execution");
    assert_eq!(status.code(), tonic::Code::Unavailable);

    let audit = read_query_audit(harness.store.as_ref(), &tenant.hash()).await;
    assert_eq!(audit.len(), 1, "a failed statement is audited too");
    assert_eq!(str_attr(&audit[0], "query.status"), Some("error"));
    assert_eq!(str_attr(&audit[0], "query.text"), Some(QUERY));
    assert_eq!(audit[0].severity_text, "ERROR");
}

/// An audit-write failure fails a Flight query CLOSED in `audit_mode=required`
/// (ADR-0062 §2b). The fault fails every PUT under the audit signal path
/// (`/u/`), so the pipeline's completion flush cannot land; the audited stream
/// then ends in an `Unavailable` error rather than a silent success, so a
/// client never believes an unaudited query completed. This is the deliberate
/// inversion of the pre-EL "log and swallow" behavior -- the transport-level
/// analogue of the HTTP endpoint's fail-closed test.
#[tokio::test]
async fn an_audit_write_failure_fails_the_flight_response_closed() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Permanent("audit store unavailable".to_string()),
        )
        .with_key_contains("/u/")
        .with_occurrence(Occurrence::Always),
    );
    let store = Arc::new(ravel_object_store::fault::FaultStore::new(
        MemoryStore::new(),
        plan,
    ));
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    let mut harness = Harness::build(Arc::clone(&backend), &[(&tenant, &seg_specs)]).await;
    install_pipeline_sink(
        &mut harness,
        &tenant,
        Arc::clone(&backend),
        ravel_maintain::AuditMode::Required,
    );

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    // The reads all succeed, but the completion audit flush fails, so the
    // stream ends in an Unavailable error: the query fails closed.
    let status = harness
        .do_get("acme", &ticket)
        .await
        .expect_err("a required-mode audit flush failure must fail the query closed");
    assert_eq!(status.code(), tonic::Code::Unavailable);

    // Prove the fault actually fired against the audit write.
    assert!(
        store.fault_count(Op::Put, FaultKind::Permanent) >= 1,
        "the audit write must have attempted a PUT and been faulted"
    );
    // And the record genuinely did not land.
    let audit = read_query_audit(harness.store.as_ref(), &tenant.hash()).await;
    assert!(
        audit.is_empty(),
        "the faulted audit write leaves no durable record behind"
    );
}

/// A [`ravel_sql::FlightAuth`] over a configured token map that also names
/// each token's subject, counting every `audit_subject` call.
struct SubjectAuth {
    tokens:
        std::collections::HashMap<String, (TenantHash, Option<ravel_sql::flight::AuditSubject>)>,
    subject_calls: std::sync::atomic::AtomicUsize,
}

impl SubjectAuth {
    fn subject_calls(&self) -> usize {
        self.subject_calls.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn entry(
        &self,
        metadata: &MetadataMap,
    ) -> Result<&(TenantHash, Option<ravel_sql::flight::AuditSubject>), tonic::Status> {
        metadata
            .get(TOKEN_KEY)
            .and_then(|value| value.to_str().ok())
            .and_then(|token| self.tokens.get(token))
            .ok_or_else(|| tonic::Status::unauthenticated("invalid or missing tenant credentials"))
    }
}

impl ravel_sql::FlightAuth for SubjectAuth {
    fn tenant(&self, metadata: &MetadataMap) -> Result<TenantHash, tonic::Status> {
        self.entry(metadata).map(|(tenant, _)| *tenant)
    }

    fn min_commit_tokens(
        &self,
        _metadata: &MetadataMap,
    ) -> Result<Vec<ravel_sql::MinCommitToken>, tonic::Status> {
        Ok(Vec::new())
    }

    fn audit_subject(
        &self,
        metadata: &MetadataMap,
    ) -> Result<Option<ravel_sql::flight::AuditSubject>, tonic::Status> {
        self.subject_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.entry(metadata).map(|(_, subject)| subject.clone())
    }
}

/// A Flight statement's audit record names the subject the caller's
/// credential carries, with its source, and a credential without one leaves
/// both attributes off the record. The subject is asked for once per audited
/// statement: never by `GetFlightInfo`, and never by a slice `DoGet`, which
/// writes no audit record.
#[tokio::test]
async fn a_successful_flight_statement_records_the_callers_subject() {
    const PLAIN_QUERY: &str = "SELECT ts FROM samples ORDER BY series_id, ts";
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let mut harness = Harness::memory(&[(&tenant, &seg_specs)]).await;
    let alice = ravel_sql::flight::AuditSubject {
        value: "alice".to_string(),
        source: "static_token".to_string(),
    };
    let auth = Arc::new(SubjectAuth {
        tokens: [
            ("labelled".to_string(), (tenant.hash(), Some(alice))),
            ("plain".to_string(), (tenant.hash(), None)),
        ]
        .into_iter()
        .collect(),
        subject_calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let config = ravel_maintain::AuditPipelineConfig {
        max_batch: 1,
        max_age: Duration::from_millis(5),
        shard: ravel_maintain::QUERY_AUDIT_SHARD,
        audit_mode: ravel_maintain::AuditMode::Required,
        channel_capacity: 64,
    };
    let sink: Arc<dyn ravel_maintain::QueryAuditSink> = Arc::new(
        ravel_maintain::AuditPipeline::spawn(Arc::clone(&harness.store), config),
    );
    let service = |role: ravel_sql::FlightListenerRole| {
        RavelFlightSqlService::new(
            Arc::clone(&harness.executor),
            Arc::clone(&auth) as Arc<dyn ravel_sql::FlightAuth>,
            Arc::clone(&harness.clock) as Arc<dyn FlightClock>,
            FlightSqlConfig {
                max_deadline: Duration::from_secs(30),
                ..FlightSqlConfig::default()
            },
            Arc::new(NoopQueryCostRecorder),
            QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
        )
        .with_audit_sink(Arc::clone(&sink))
        .with_listener_role(role)
    };
    harness.service = service(ravel_sql::FlightListenerRole::Combined);

    let labelled = harness
        .get_flight_info("labelled", QUERY)
        .await
        .expect("labelled flight info");
    let plain = harness
        .get_flight_info("plain", PLAIN_QUERY)
        .await
        .expect("plain flight info");
    assert_eq!(
        auth.subject_calls(),
        0,
        "GetFlightInfo audits nothing and asks for no subject"
    );
    harness
        .do_get("labelled", &labelled)
        .await
        .expect("labelled do get");
    harness.do_get("plain", &plain).await.expect("plain do get");
    assert_eq!(
        auth.subject_calls(),
        2,
        "one subject lookup per audited statement"
    );

    let audit = read_query_audit(harness.store.as_ref(), &tenant.hash()).await;
    assert_eq!(audit.len(), 2, "two executed statements, two audit records");
    let by_text = |text: &str| {
        audit
            .iter()
            .find(|row| str_attr(row, "query.text") == Some(text))
            .unwrap_or_else(|| panic!("no audit record for {text:?}"))
    };
    let labelled_row = by_text(QUERY);
    assert_eq!(
        str_attr(labelled_row, ravel_maintain::ATTR_PRINCIPAL_SUBJECT),
        Some("alice")
    );
    assert_eq!(
        str_attr(labelled_row, ravel_maintain::ATTR_PRINCIPAL_SUBJECT_SOURCE),
        Some("static_token")
    );
    let plain_row = by_text(PLAIN_QUERY);
    for key in [
        ravel_maintain::ATTR_PRINCIPAL_SUBJECT,
        ravel_maintain::ATTR_PRINCIPAL_SUBJECT_SOURCE,
    ] {
        assert!(
            !plain_row.attrs.iter().any(|(k, _)| k == key),
            "a principal without a subject leaves {key} off the record"
        );
    }
    for row in [labelled_row, plain_row] {
        assert_eq!(
            str_attr(row, "query.tenant"),
            Some(tenant.hash().to_hex().as_str())
        );
    }

    // A slice listener takes the slice branch for every ticket and returns
    // before any audit, so it never asks for a subject.
    harness.service = service(ravel_sql::FlightListenerRole::SliceOnly);
    harness
        .do_get("labelled", &labelled)
        .await
        .expect_err("a client ticket is not a slice ticket");
    assert_eq!(
        auth.subject_calls(),
        2,
        "a slice DoGet never asks for a subject"
    );
}

// ---------------------------------------------------------------------------
// The audit record's investigation receipt (ADR-5060 decision 8)
// ---------------------------------------------------------------------------
//
// Every record below is written by the service through a required-mode pipeline
// and read back off the store.

/// The audit token key the receipt keys of these tests derive from.
const RECEIPT_TOKEN_KEY: [u8; 32] = [9; 32];
/// The rows of [`long_specs`], which the plan emits in more than one batch.
const LONG_ROWS: usize = 20_000;
/// DataFusion's batch size, which the first batch of [`LONG_QUERY`] fills.
const FIRST_BATCH_ROWS: usize = 8_192;
const LONG_QUERY: &str = "SELECT ts, value FROM samples ORDER BY ts";

/// One series of [`LONG_ROWS`] distinct samples.
fn long_specs() -> Vec<SegSpec> {
    let samples = (1..=LONG_ROWS as i64).map(|i| (i, i as f64)).collect();
    vec![SegSpec::new(
        10,
        1,
        1,
        vec![SeriesSpec::new("cpu", samples)],
    )]
}

/// A required-mode pipeline over `store`, behind the sink that holds the
/// receipt keys, as the server installs one.
fn receipt_sink(store: &Arc<dyn ObjectStoreBackend>) -> Arc<dyn ravel_maintain::QueryAuditSink> {
    let config = ravel_maintain::AuditPipelineConfig {
        max_batch: 1,
        max_age: Duration::from_millis(5),
        shard: ravel_maintain::QUERY_AUDIT_SHARD,
        audit_mode: ravel_maintain::AuditMode::Required,
        channel_capacity: 64,
    };
    Arc::new(ravel_maintain::ReceiptSink::new(
        Arc::new(ravel_maintain::AuditPipeline::spawn(
            Arc::clone(store),
            config,
        )),
        Arc::new(ravel_maintain::ReceiptKeys::derive(&RECEIPT_TOKEN_KEY)),
        None,
    ))
}

/// A service over `executor` whose records carry keyed receipts.
fn receipt_service(
    executor: &Arc<ravel_sql::SqlExecutor>,
    clock: &Arc<util::flight_harness::TestClock>,
    store: &Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
) -> RavelFlightSqlService {
    RavelFlightSqlService::new(
        Arc::clone(executor),
        TestAuth::new(&[("acme", tenant)]),
        Arc::clone(clock) as Arc<dyn FlightClock>,
        FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            ..FlightSqlConfig::default()
        },
        Arc::new(NoopQueryCostRecorder),
        QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
    )
    .with_audit_sink(receipt_sink(store))
}

/// A harness over `store` whose records carry keyed receipts.
async fn receipt_harness(
    store: Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
    seg_specs: &[SegSpec],
) -> Harness {
    let mut harness = Harness::build(store, &[(tenant, seg_specs)]).await;
    harness.service = receipt_service(&harness.executor, &harness.clock, &harness.store, tenant);
    harness
}

/// The one audit record of `tenant`, waited for: a cancelled stream submits
/// its record on a detached task.
async fn one_audit_record(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
) -> ravel_logseg::LogRecord {
    for _ in 0..400 {
        let mut audit = read_query_audit(store, &tenant.hash()).await;
        if let Some(row) = audit.pop() {
            assert!(audit.is_empty(), "one statement writes one record");
            return row;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("no audit record within two seconds");
}

fn decoded_ticket(service: &RavelFlightSqlService, ticket: &Ticket) -> FlightTicket {
    FlightTicket::decode(
        &statement_ticket(ticket).statement_handle,
        service.ticket_key(),
    )
    .expect("the service's own ticket")
}

/// `ticket` re-signed under the service's own key.
fn signed_ticket(service: &RavelFlightSqlService, ticket: &FlightTicket) -> Ticket {
    Ticket::new(
        TicketStatementQuery {
            statement_handle: ticket.encode(service.ticket_key()).expect("encode").into(),
        }
        .as_any()
        .encode_to_vec(),
    )
}

/// The object-set digest of `ticket`'s pins, as the record writes it.
fn pins_digest(ticket: &FlightTicket) -> String {
    hex::encode(ravel_maintain::receipt::object_set_digest(
        ticket
            .segments
            .iter()
            .map(|pin| pin.data_object_key.as_str()),
    ))
}

/// The result digest of the first `rows` rows of `sql`'s HTTP answer, as the
/// record writes it.
async fn http_digest(
    executor: &ravel_sql::SqlExecutor,
    tenant: &TenantId,
    sql: &str,
    rows: usize,
) -> String {
    let http = executor
        .execute(tenant.hash(), &request(sql))
        .await
        .expect("http execute");
    let keys = ravel_maintain::ReceiptKeys::derive(&RECEIPT_TOKEN_KEY).for_tenant(&tenant.hash());
    let digest = ravel_sql::result_digest::digest_output(keys.result, &http.output, Some(rows))
        .await
        .expect("digest");
    assert_eq!(digest.rows, rows as u64, "the HTTP answer has the rows");
    format!("v1:{}", hex::encode(digest.digest))
}

/// `row`'s attributes under `names`, for one comparison of several values.
fn attrs<'a, const N: usize>(
    row: &'a ravel_logseg::LogRecord,
    names: [&str; N],
) -> [Option<&'a str>; N] {
    names.map(|name| str_attr(row, name))
}

/// How a record says its statement ended.
const ENDED: [&str; 3] = ["query.status", "query.outcome", "query.refusal"];
/// What a record says of the result.
const RESULT: [&str; 4] = [
    "query.result.state",
    "query.result.rows",
    "query.result.digest.rows",
    "query.result.digest",
];

/// Pull `stream` until it has yielded one record batch, and return its rows.
/// The first item is the schema message, which holds none.
async fn pull_one_batch(stream: &mut util::flight_harness::DoGetRawStream) -> usize {
    use datafusion::arrow::ipc::root_as_message;
    loop {
        let item = stream
            .next()
            .await
            .expect("a batch before the end")
            .expect("a batch before any error");
        let message = root_as_message(&item.data_header).expect("data header");
        if let Some(layout) = record_batch_layout(&message) {
            return layout.length;
        }
    }
}

/// The window of a Flight statement lives in its pinned ticket: the record
/// says so and carries neither window key, on a statement that answered and on
/// one that failed. Everything else the record cannot supply is named, so no
/// field is silently missing.
///
/// FLIP: passing the basis `None` with `0, 0` bounds, or the basis `request`,
/// writes both window keys and fails here.
#[tokio::test]
async fn a_flight_statement_records_no_fabricated_window() {
    let tenant = tenant_id("acme");
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let harness = receipt_harness(store, &tenant, &specs()).await;
    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    harness.do_get("acme", &ticket).await.expect("do get");

    let row = one_audit_record(harness.store.as_ref(), &tenant).await;
    assert_eq!(str_attr(&row, "query.window.basis"), Some("pinned"));
    for key in ["query.window_start_ns", "query.window_end_ns"] {
        assert!(
            !row.attrs.iter().any(|(name, _)| name == key),
            "{key} is left off: {:?}",
            row.attrs
        );
    }
    assert_eq!(
        str_attr(&row, "query.receipt.unknown"),
        Some(
            "budgets.exceeded,budgets.report,cost.basis,objects.samples.head,result.unstable,\
             strategy,strategy.count_index"
        ),
        "every other field is on the record"
    );
}

/// The record names the objects the ticket pins, not the ones a resolve at
/// `DoGet` would return: a commit between the two RPCs changes nothing.
///
/// FLIP: a digest over all but the first pin fails here.
#[tokio::test]
async fn a_flight_record_carries_the_pinned_object_set_digest() {
    let tenant = tenant_id("acme");
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let harness = receipt_harness(store, &tenant, &specs()).await;
    let at_pin = harness
        .executor
        .execute(tenant.hash(), &request(QUERY))
        .await
        .expect("http execute");
    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    let extra = SegSpec::new(30, 1, 3, vec![SeriesSpec::new("cpu", vec![(400, 4.0)])]);
    util::publish_segment(harness.store.as_ref(), &tenant, 99, &extra).await;
    harness.do_get("acme", &ticket).await.expect("do get");

    let pins = pins_digest(&decoded_ticket(&harness.service, &ticket));
    assert_eq!(
        pins,
        hex::encode(
            ravel_maintain::receipt::ObjectSet::of(at_pin.segment_set.iter().map(String::as_str))
                .digest
        ),
        "the SQL receipt of the same snapshot has the same digest"
    );
    let row = one_audit_record(harness.store.as_ref(), &tenant).await;
    assert_eq!(
        attrs(
            &row,
            [
                "query.objects.digest",
                "query.objects.count",
                "query.objects.samples.digest",
                "query.objects.samples.count",
                "query.erasure.count",
                "query.coverage",
            ]
        ),
        [
            Some(pins.as_str()),
            Some("2"),
            Some(pins.as_str()),
            Some("2"),
            Some("0"),
            Some("complete"),
        ]
    );
}

/// A result of several batches is digested whole, and its digest is the one
/// the HTTP surface records for the same rows.
///
/// FLIP: finalising the digest after the first batch covers 8,192 of the
/// 20,000 rows and fails here; so does digesting the first batch twice.
#[tokio::test]
async fn a_completed_flight_stream_digests_every_batch() {
    let tenant = tenant_id("acme");
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let harness = receipt_harness(store, &tenant, &long_specs()).await;
    let ticket = harness
        .get_flight_info("acme", LONG_QUERY)
        .await
        .expect("flight info");
    let batches = harness.do_get("acme", &ticket).await.expect("do get");
    assert!(batches.len() > 1, "the result spans batches");

    let row = one_audit_record(harness.store.as_ref(), &tenant).await;
    let digest = http_digest(&harness.executor, &tenant, LONG_QUERY, LONG_ROWS).await;
    assert_eq!(attrs(&row, ENDED), [Some("ok"), Some("ok"), None]);
    assert_eq!(
        attrs(&row, RESULT),
        [
            Some("complete"),
            Some("20000"),
            Some("20000"),
            Some(digest.as_str()),
        ]
    );
}

/// A client that drops the stream after its first batch: the record says the
/// result is incomplete, counts and digests exactly that batch, and still names
/// the objects the ticket pinned.
///
/// FLIP: recording the drop as a finished stream says `complete` and `ok`;
/// recording it as a failed one says `error`. Both fail here.
#[tokio::test]
async fn a_cancelled_flight_stream_records_an_incomplete_result() {
    let tenant = tenant_id("acme");
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let harness = receipt_harness(store, &tenant, &long_specs()).await;
    let ticket = harness
        .get_flight_info("acme", LONG_QUERY)
        .await
        .expect("flight info");
    let mut stream = harness
        .do_get_stream("acme", &ticket)
        .await
        .expect("do get");
    assert_eq!(pull_one_batch(&mut stream).await, FIRST_BATCH_ROWS);
    drop(stream);

    let row = one_audit_record(harness.store.as_ref(), &tenant).await;
    let digest = http_digest(&harness.executor, &tenant, LONG_QUERY, FIRST_BATCH_ROWS).await;
    let pins = pins_digest(&decoded_ticket(&harness.service, &ticket));
    assert_eq!(attrs(&row, ENDED), [Some("error"), Some("canceled"), None]);
    assert_eq!(
        attrs(&row, RESULT),
        [
            Some("incomplete"),
            Some("8192"),
            Some("8192"),
            Some(digest.as_str()),
        ]
    );
    assert_eq!(
        attrs(&row, ["query.objects.digest", "query.objects.count"]),
        [Some(pins.as_str()), Some("1")]
    );
    assert_eq!(
        str_attr(&row, "query.receipt.unknown"),
        Some(
            "budgets.exceeded,budgets.report,cost.basis,coverage,objects.samples.head,\
             result.unstable,strategy,strategy.count_index"
        )
    );
}

/// A stream that fails after its first batch, here because the ticket's
/// deadline passes under it: outcome `error`, and the same incomplete result a
/// cancelled stream records. The batch the deadline withheld is not counted.
///
/// FLIP: digesting a batch before the deadline check counts 16,384 rows.
#[tokio::test]
async fn a_flight_stream_failing_midway_records_an_incomplete_result() {
    let tenant = tenant_id("acme");
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let harness = receipt_harness(store, &tenant, &long_specs()).await;
    let ticket = harness
        .get_flight_info("acme", LONG_QUERY)
        .await
        .expect("flight info");
    let mut stream = harness
        .do_get_stream("acme", &ticket)
        .await
        .expect("do get");
    assert_eq!(pull_one_batch(&mut stream).await, FIRST_BATCH_ROWS);
    harness.clock.advance(31_000_000_000);
    let status = stream
        .next()
        .await
        .expect("an item")
        .expect_err("the deadline passed");
    assert_eq!(status.code(), tonic::Code::Unavailable);

    let row = one_audit_record(harness.store.as_ref(), &tenant).await;
    let digest = http_digest(&harness.executor, &tenant, LONG_QUERY, FIRST_BATCH_ROWS).await;
    assert_eq!(attrs(&row, ENDED), [Some("error"), Some("error"), None]);
    assert_eq!(
        attrs(&row, RESULT),
        [
            Some("incomplete"),
            Some("8192"),
            Some("8192"),
            Some(digest.as_str()),
        ]
    );
}

/// A stream that fails after its first batch records that failure's own
/// outcome: `refused` with its code when the second object's read takes the
/// statement past its byte budget, `error` when that object is gone. Both
/// count and digest exactly the first object's rows.
///
/// The logs scan emits an object's rows before it needs the next object. The
/// second object's GET is held until the first batch is out, so neither
/// failure can come before it.
///
/// FLIP: dropping `receipt.failed` from the stream's batches records the
/// refusal as `error`; recording every failure in the stream as a byte-budget
/// refusal fails the second leg.
#[tokio::test]
async fn a_flight_stream_failing_midway_records_the_failures_own_outcome() {
    const LOGS: &str = "SELECT ts, body FROM logs";
    const FIRST_OBJECT_ROWS: usize = 3;
    for (gone, code, ended) in [
        (
            false,
            tonic::Code::FailedPrecondition,
            [Some("error"), Some("refused"), Some("budget_bytes")],
        ),
        (
            true,
            tonic::Code::Unavailable,
            [Some("error"), Some("error"), None],
        ),
    ] {
        let tenant = tenant_id("acme");
        let faulted = Arc::new(ravel_object_store::fault::FaultStore::new(
            MemoryStore::new(),
            FaultPlan::empty(),
        ));
        let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&faulted) as _;
        let harness = receipt_harness(store, &tenant, &[]).await;
        util::publish_logs(harness.store.as_ref(), &tenant, 0, &[100, 200, 300]).await;
        let digest = http_digest(&harness.executor, &tenant, LOGS, FIRST_OBJECT_ROWS).await;
        let (_, second) = util::publish_logs(harness.store.as_ref(), &tenant, 1, &[400, 500]).await;

        let minted = harness
            .get_flight_info("acme", LOGS)
            .await
            .expect("flight info");
        let mut pinned = decoded_ticket(&harness.service, &minted);
        assert_eq!(pinned.segments.len(), 2, "one pin per object");
        if !gone {
            // Either object fits; the two together are one byte over.
            let both: u64 = pinned.segments.iter().map(|pin| pin.object_size).sum();
            pinned.budgets = Some(ravel_query::RequestBudgets {
                max_bytes_scanned: Some(ravel_query::ByteLimit::Bounded(both - 1)),
                max_store_requests: None,
                max_segments: None,
            });
        }
        let ticket = signed_ticket(&harness.service, &pinned);

        let gate = faulted.hold(Op::Get, Some(second.clone()), Occurrence::Nth(1));
        let mut stream = harness
            .do_get_stream("acme", &ticket)
            .await
            .expect("do get");
        assert_eq!(pull_one_batch(&mut stream).await, FIRST_OBJECT_ROWS);
        gate.wait_until_held(1).await;
        if gone {
            harness.store.delete(&second).await.expect("delete");
        }
        for id in gate.held() {
            assert!(gate.release(id));
        }
        let status = stream
            .next()
            .await
            .expect("an item")
            .expect_err("the second object's read fails the statement");
        assert_eq!(status.code(), code);

        let row = one_audit_record(harness.store.as_ref(), &tenant).await;
        assert_eq!(attrs(&row, ENDED), ended);
        assert_eq!(
            attrs(&row, RESULT),
            [
                Some("incomplete"),
                Some("3"),
                Some("3"),
                Some(digest.as_str()),
            ]
        );
    }
}

/// A deadline that passes while the server produces the first batch is a
/// `timeout`; a ticket redeemed after its deadline is an `error`. A deadline
/// that passes midway through the stream is the `error` of
/// `a_flight_stream_failing_midway_records_an_incomplete_result`.
///
/// FLIP: failing the first-batch timeout with `SnapshotInvalidated` fails the
/// first leg.
#[tokio::test]
async fn a_deadline_before_the_first_batch_records_timeout_unless_the_ticket_had_expired() {
    let tenant = tenant_id("acme");
    for (left_ns, code, outcome) in [
        (50_000_000, tonic::Code::DeadlineExceeded, "timeout"),
        (0, tonic::Code::Unavailable, "error"),
    ] {
        // The service's segment reads never complete, so only the deadline can
        // end the run. The record is read back past the stall.
        let inner: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let store: Arc<dyn ObjectStoreBackend> = StallingStore::new(Arc::clone(&inner));
        let harness = receipt_harness(store, &tenant, &specs()).await;
        let minted = harness
            .get_flight_info("acme", QUERY)
            .await
            .expect("flight info reads no segment");
        let mut pinned = decoded_ticket(&harness.service, &minted);
        pinned.deadline_ns = NOW_NS + left_ns;
        let ticket = signed_ticket(&harness.service, &pinned);
        let Err(status) = harness.do_get_stream("acme", &ticket).await else {
            panic!("the statement fails before it has a stream");
        };
        assert_eq!(status.code(), code);

        let row = one_audit_record(inner.as_ref(), &tenant).await;
        assert_eq!(attrs(&row, ENDED), [Some("error"), Some(outcome), None]);
        assert_eq!(attrs(&row, RESULT), [Some("none"), None, None, None]);
    }
}

/// A statement that fails before it has a stream records why, and what its
/// ticket pinned: once for a segment that is gone, which is an error, and once
/// for a budget the ticket carries, which is a refusal with its code. Neither
/// has a result, and neither carries a window.
///
/// FLIP: leaving the receipt off the pre-stream exit loses every asserted
/// field; classifying every failure as `error` fails the second leg.
#[tokio::test]
async fn a_flight_error_before_the_stream_records_its_outcome_and_the_ticket_receipt() {
    let ceiling = ravel_query::EngineConfig::default();
    let requests = match ceiling.max_s3_requests {
        ravel_query::RequestLimit::Bounded(max) => max.to_string(),
        ravel_query::RequestLimit::Unlimited => "unlimited".to_string(),
    };
    let bytes = match ceiling.max_bytes_scanned {
        ravel_query::ByteLimit::Bounded(max) => max.to_string(),
        ravel_query::ByteLimit::Unlimited => "unlimited".to_string(),
    };
    let segments = ceiling.max_segments;
    let one_byte = ravel_query::RequestBudgets {
        max_bytes_scanned: Some(ravel_query::ByteLimit::Bounded(1)),
        max_store_requests: None,
        max_segments: None,
    };
    for (gone, budgets, code, ended, requested, enforced) in [
        (
            true,
            None,
            tonic::Code::Unavailable,
            [Some("error"), Some("error"), None],
            None,
            format!("bytes={bytes},requests={requests},segments={segments}"),
        ),
        (
            false,
            Some(one_byte),
            tonic::Code::FailedPrecondition,
            [Some("error"), Some("refused"), Some("budget_bytes")],
            Some("bytes=1"),
            format!("bytes=1,requests={requests},segments={segments}"),
        ),
    ] {
        let tenant = tenant_id("acme");
        let plan = if gone {
            FaultPlan::empty().with_rule(
                Rule::new(Op::Get, ScriptedFault::NotFoundBlip)
                    .with_key_contains("/m/l0/")
                    .with_occurrence(Occurrence::Always),
            )
        } else {
            FaultPlan::empty()
        };
        let faulted = Arc::new(ravel_object_store::fault::FaultStore::new(
            MemoryStore::new(),
            plan,
        ));
        let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&faulted) as _;
        let harness = receipt_harness(store, &tenant, &specs()).await;
        let minted = harness
            .get_flight_info("acme", QUERY)
            .await
            .expect("flight info reads no segment");
        let mut pinned = decoded_ticket(&harness.service, &minted);
        pinned.budgets = budgets;
        let ticket = signed_ticket(&harness.service, &pinned);
        let Err(status) = harness.do_get_stream("acme", &ticket).await else {
            panic!("the statement fails before it has a stream");
        };
        assert_eq!(status.code(), code);
        assert_eq!(
            faulted.fault_count(Op::Get, FaultKind::NotFoundBlip) > 0,
            gone,
            "the fault fired on the leg that has one"
        );

        let row = one_audit_record(harness.store.as_ref(), &tenant).await;
        let pins = pins_digest(&pinned);
        assert_eq!(attrs(&row, ENDED), ended);
        assert_eq!(attrs(&row, RESULT), [Some("none"), None, None, None]);
        let unknown = "budgets.exceeded,budgets.report,cost.basis,coverage,\
                           objects.samples.head,strategy,strategy.count_index";
        assert_eq!(str_attr(&row, "query.receipt.unknown"), Some(unknown));
        assert_eq!(
            attrs(
                &row,
                [
                    "query.window.basis",
                    "query.window_start_ns",
                    "query.window_end_ns",
                    "query.objects.digest",
                    "query.objects.count",
                    "query.erasure.count",
                    "query.budgets.requested",
                    "query.budgets.enforced",
                ]
            ),
            [
                Some("pinned"),
                None,
                None,
                Some(pins.as_str()),
                Some("2"),
                Some("0"),
                requested,
                Some(enforced.as_str()),
            ]
        );
    }
}

/// Write one RSEG segment of `metric` on `shard` and publish its commit record.
async fn publish_on_shard(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    shard: u32,
    samples: &[(i64, f64)],
) {
    use ravel_commit::publish::{self, RetryPolicy};
    use ravel_commit::{keys, record};
    use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
    use ravel_types::{Sample, SeriesId, Signal};

    let writer_id = uuid::Uuid::from_u128(5_070 + u128::from(shard));
    let written = SegmentWriter::write(
        vec![SeriesInput {
            series_id: SeriesId(util::series_id_for(tenant, "cpu")),
            labels: util::labels_for("cpu"),
            samples: samples
                .iter()
                .map(|&(ts_ns, value)| Sample { ts_ns, value })
                .collect(),
        }],
        SegmentIdentity {
            tenant_hash: tenant.hash().0,
            shard,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
    )
    .expect("write segment");
    let commit = record::build(record::NewCommitRecord {
        tenant_hash: tenant.hash(),
        signal: Signal::Metrics,
        shard,
        writer_id,
        writer_epoch: 1,
        writer_seq: 1,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: written.summary.min_event_ts_ns,
        max_ingest_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: 1,
        created_unix_ns: 10 + i64::from(shard),
        ingest_hour_bucket: 0,
    })
    .expect("commit record");
    store
        .put(
            &keys::reconstruct_data_key(&commit).expect("data key"),
            written.bytes,
            ravel_object_store::PutOptions::default(),
        )
        .await
        .expect("put data object");
    publish::publish(store, &commit, &RetryPolicy::default())
        .await
        .expect("publish");
}

/// A statement fanned out to two workers, one shard's slice each: its one
/// record digests both shards' objects. The worker listener writes no record
/// and serves two slices, so the fan-out happened.
///
/// FLIP: a digest over one slice ticket's pins counts 1 and fails here.
#[tokio::test]
async fn a_distributed_statement_digests_the_whole_pinned_set_not_one_slice() {
    use arrow_flight::flight_service_server::FlightServiceServer;
    use ravel_sql::{
        DistributedFlightConfig, FlightListenerRole, SqlConfig, SqlExecutor, SqlTicketKeys,
        StaticWorkerEndpoints,
    };

    const SQL: &str = "SELECT ts, value FROM samples ORDER BY ts";
    let keys = || SqlTicketKeys::from_file_key(b"issue 5070 receipt file key");
    let tenant = tenant_id("acme");
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_on_shard(store.as_ref(), &tenant, 0, &[(100, 1.0), (200, 2.0)]).await;
    publish_on_shard(store.as_ref(), &tenant, 1, &[(300, 3.0)]).await;
    let catalog = ravel_catalog::Catalog::new(
        Arc::clone(&store),
        ravel_catalog::CatalogConfig {
            shard_count: 2,
            ..ravel_catalog::CatalogConfig::default()
        },
    )
    .expect("catalog");
    let executor = Arc::new(SqlExecutor::new(
        Arc::new(catalog),
        ravel_query::SegmentFetcher::new(Arc::clone(&store)),
        ravel_query::LogSegmentFetcher::new(Arc::clone(&store)),
        ravel_sql::SpanSegmentFetcher::new(Arc::clone(&store)),
        SqlConfig::default(),
        1 << 30,
    ));
    let clock = util::flight_harness::TestClock::at(NOW_NS);

    let slices = Arc::new(CapturingRecorder::default());
    let worker = RavelFlightSqlService::new(
        Arc::clone(&executor),
        TestAuth::new(&[]),
        Arc::clone(&clock) as Arc<dyn FlightClock>,
        FlightSqlConfig::default(),
        Arc::clone(&slices) as Arc<dyn QueryCostRecorder>,
        QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
    )
    .with_ticket_keys(keys())
    .with_audit_sink(receipt_sink(&store))
    .with_listener_role(FlightListenerRole::SliceOnly);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let location = format!("http://{}", listener.local_addr().expect("addr"));
    let (shutdown, stopped) = tokio::sync::oneshot::channel::<()>();
    let served = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(FlightServiceServer::new(worker))
            .serve_with_incoming_shutdown(
                tonic::transport::server::TcpIncoming::from(listener),
                async {
                    let _ = stopped.await;
                },
            )
            .await
            .expect("serve");
    });

    let service = receipt_service(&executor, &clock, &store, &tenant)
        .with_ticket_keys(keys())
        .with_distributed_scan(DistributedFlightConfig {
            workers: Arc::new(StaticWorkerEndpoints::new([location])),
            thresholds: ravel_query::distrib::partition::DistribThresholds {
                min_store_bytes: 0,
                min_segments: 2,
                max_parallel_slices: 8,
            },
            shared_ticket_key: None,
        });
    let harness = Harness {
        service,
        executor,
        clock,
        store,
    };
    let ticket = harness
        .get_flight_info("acme", SQL)
        .await
        .expect("flight info");
    let batches = harness.do_get("acme", &ticket).await.expect("do get");
    assert_eq!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        3,
        "both shards' rows"
    );
    let _ = shutdown.send(());
    served.await.expect("worker task");
    assert_eq!(
        slices.calls.lock().expect("recorder mutex").len(),
        2,
        "the worker served one slice per shard"
    );

    let row = one_audit_record(harness.store.as_ref(), &tenant).await;
    let pins = pins_digest(&decoded_ticket(&harness.service, &ticket));
    let digest = http_digest(&harness.executor, &tenant, SQL, 3).await;
    assert_eq!(
        attrs(
            &row,
            [
                "query.objects.digest",
                "query.objects.count",
                "query.objects.samples.digest",
                "query.objects.samples.count",
            ]
        ),
        [
            Some(pins.as_str()),
            Some("2"),
            Some(pins.as_str()),
            Some("2"),
        ]
    );
    assert_eq!(
        attrs(&row, RESULT),
        [
            Some("complete"),
            Some("3"),
            Some("3"),
            Some(digest.as_str())
        ]
    );
}

// ---------------------------------------------------------------------------
// Per-query cost recording (ADR-0044 section 4)
// ---------------------------------------------------------------------------

/// A recorder that keeps every fold, so a test can prove the Flight path folded
/// its cost and that the numbers are real.
#[derive(Default)]
struct CapturingRecorder {
    calls: std::sync::Mutex<
        Vec<(
            QueryAccountingSnapshot,
            CostEstimate,
            TenantHash,
            QueryWorkloadClass,
        )>,
    >,
}

impl QueryCostRecorder for CapturingRecorder {
    fn record(
        &self,
        accounting: &QueryAccountingSnapshot,
        estimate: &CostEstimate,
        tenant_hash: TenantHash,
        workload_class: QueryWorkloadClass,
    ) {
        self.calls.lock().expect("recorder mutex").push((
            *accounting,
            *estimate,
            tenant_hash,
            workload_class,
        ));
    }
}

/// A full `GetFlightInfo` then `DoGet` folds its cost into the aggregator: one
/// fold per RPC, and the combined cost observed a real object-store request.
/// Before this wiring both RPCs built a `QueryAccounting`, used it, and dropped
/// it, so nothing reached `/metrics`.
#[tokio::test]
async fn a_flight_statement_folds_its_cost_into_the_recorder() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let recorder = Arc::new(CapturingRecorder::default());
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let harness = Harness::build_with_recorder(
        store,
        &[(&tenant, &seg_specs)],
        Arc::clone(&recorder) as Arc<dyn QueryCostRecorder>,
    )
    .await;

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("flight info");
    // Draining the DoGet stream to completion drops it, which fires the
    // execution fold: the recorded DoGet cost is the whole RPC, not just its
    // first batch.
    let _batches = harness.do_get("acme", &ticket).await.expect("do get");

    let calls = recorder.calls.lock().expect("recorder mutex");
    assert_eq!(
        calls.len(),
        2,
        "GetFlightInfo folds resolve+plan, DoGet folds execution: two folds"
    );
    for (_, _, tenant_hash, workload) in calls.iter() {
        assert_eq!(
            *tenant_hash,
            tenant.hash(),
            "folded under the query's tenant"
        );
        assert_eq!(
            *workload,
            QueryWorkloadClass::Interactive,
            "a Flight query is interactive"
        );
    }
    let total_requests: u64 = calls.iter().map(|(a, ..)| a.total_s3_requests()).sum();
    assert!(
        total_requests > 0,
        "the flight query read the catalog and a segment, so the summed folds must record > 0 s3 requests"
    );
}

// ---------------------------------------------------------------------------
// Fleet-global query concurrency ceiling (ADR-0061 decision 2)
// ---------------------------------------------------------------------------

/// Build a harness whose Flight service shares `controller` as its concurrency
/// ceiling (ADR-0061 decision 2), so a test can hold or inspect slots directly.
async fn ceiling_harness(
    tenant: &TenantId,
    seg_specs: &[SegSpec],
    limit: QueryConcurrencyLimit,
) -> (Harness, Arc<QueryAdmissionController>) {
    let mut harness = Harness::memory(&[(tenant, seg_specs)]).await;
    let controller = QueryAdmissionController::shared(limit);
    harness.service = RavelFlightSqlService::new(
        Arc::clone(&harness.executor),
        TestAuth::new(&[("acme", tenant)]),
        Arc::clone(&harness.clock) as Arc<dyn FlightClock>,
        FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            ..FlightSqlConfig::default()
        },
        Arc::new(NoopQueryCostRecorder),
        Arc::clone(&controller),
    );
    (harness, controller)
}

/// `get_flight_info_statement` is gated by the shared concurrency controller.
/// With a ceiling of 1, a `GetFlightInfo` issued while the single slot is
/// already held is rejected with `RESOURCE_EXHAUSTED` before it resolves or
/// plans; freeing the slot restores admission. Its own permit covers only the
/// resolve+plan RPC and releases when that RPC returns.
#[tokio::test]
async fn get_flight_info_is_gated_at_the_ceiling() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let (harness, controller) =
        ceiling_harness(&tenant, &seg_specs, QueryConcurrencyLimit::Bounded(1)).await;

    // With headroom, GetFlightInfo is admitted and mints a redeemable ticket.
    // Its own permit is released when the RPC returns.
    harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("admitted while the ceiling has headroom");
    assert_eq!(
        controller.in_flight(),
        0,
        "the GetFlightInfo permit released on return"
    );

    // Fill the single slot, simulating another query in flight. The next
    // GetFlightInfo must be rejected before it resolves or plans.
    let held = controller.try_admit().expect("hold the one slot");
    assert_eq!(controller.in_flight(), 1);
    let err = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect_err("at the ceiling, GetFlightInfo is rejected");
    assert_eq!(
        err.code(),
        tonic::Code::ResourceExhausted,
        "the concurrency rejection surfaces as RESOURCE_EXHAUSTED, got {err:?}"
    );

    // Releasing the held slot restores admission for the next GetFlightInfo.
    drop(held);
    assert_eq!(controller.in_flight(), 0);
    harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("a freed slot admits the next GetFlightInfo");
}

/// The load-bearing test: `do_get_statement` -- the RPC that
/// actually scans segments and streams rows -- is itself gated, so the ceiling
/// bounds Flight's *execution* phase, not merely its planning phase. A held
/// `DoGet` stream occupies the one slot; a second `DoGet` redeeming a ticket
/// minted earlier (while there was headroom) is rejected with
/// `RESOURCE_EXHAUSTED`, even though its ticket is perfectly valid. Before the
/// fix `do_get` took no permit, so a client that serialized its `GetFlightInfo`
/// calls could run unbounded concurrent `DoGet`s.
#[tokio::test]
async fn do_get_is_gated_at_the_ceiling() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let (harness, controller) =
        ceiling_harness(&tenant, &seg_specs, QueryConcurrencyLimit::Bounded(1)).await;

    // Two tickets minted while the ceiling had headroom (each GetFlightInfo took
    // and released the one slot in turn). Both are valid and redeemable.
    let ticket_a = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("first ticket minted");
    let ticket_b = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("second ticket minted");
    assert_eq!(
        controller.in_flight(),
        0,
        "no GetFlightInfo permit outlives its RPC"
    );

    // Redeem the first ticket and hold the stream open without draining it: the
    // execution permit lives inside the stream's guard, so the one slot is now
    // occupied for as long as this stream is held.
    let held_stream = harness
        .do_get_stream("acme", &ticket_a)
        .await
        .expect("first DoGet admitted with headroom");
    assert_eq!(
        controller.in_flight(),
        1,
        "the in-flight DoGet holds the execution slot"
    );

    // A second DoGet, redeeming an equally valid ticket, is now rejected: the
    // execution phase is gated, so the ceiling genuinely bounds concurrent Flight
    // execution and not just concurrent planning.
    // `.err()` rather than `expect_err`: the Ok variant is a boxed stream that
    // is not `Debug`, so `expect_err` would not compile.
    let err = harness
        .do_get_stream("acme", &ticket_b)
        .await
        .err()
        .expect("at the ceiling, the second DoGet is rejected");
    assert_eq!(
        err.code(),
        tonic::Code::ResourceExhausted,
        "the redemption-time concurrency rejection surfaces as RESOURCE_EXHAUSTED, got {err:?}"
    );

    // The rejection is admission back-pressure, not a ticket problem: once the
    // held stream is dropped and its slot freed, the very same ticket redeems.
    drop(held_stream);
    assert_eq!(
        controller.in_flight(),
        0,
        "the dropped stream released its slot"
    );
    let batches = harness
        .do_get("acme", &ticket_b)
        .await
        .expect("with the slot freed, the previously rejected ticket redeems");
    assert!(!batches.is_empty(), "the redeemed ticket streamed rows");
}

/// A `DoGet`'s execution permit is held for the whole streaming lifetime and
/// released exactly when the stream ends (the same instant the cost fold fires),
/// not when `do_get_statement` returns its first batch.
#[tokio::test]
async fn a_held_do_get_stream_holds_its_permit_until_it_ends() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let (harness, controller) =
        ceiling_harness(&tenant, &seg_specs, QueryConcurrencyLimit::Bounded(1)).await;

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("ticket minted");

    let stream = harness
        .do_get_stream("acme", &ticket)
        .await
        .expect("DoGet admitted");
    assert_eq!(
        controller.in_flight(),
        1,
        "the permit is held while the stream is open and undrained"
    );

    // Draining the stream to completion drops its guard, which releases the slot.
    let batches = collect(stream).await.expect("stream drains");
    assert!(!batches.is_empty(), "the query streamed rows");
    assert_eq!(
        controller.in_flight(),
        0,
        "the permit released when the stream ended"
    );
}

/// A client that abandons a `DoGet` mid-stream (drops it without draining)
/// releases its execution permit, mirroring how the cost fold fires on drop.
#[tokio::test]
async fn abandoning_a_do_get_stream_releases_its_permit() {
    let tenant = tenant_id("acme");
    let seg_specs = specs();
    let (harness, controller) =
        ceiling_harness(&tenant, &seg_specs, QueryConcurrencyLimit::Bounded(1)).await;

    let ticket = harness
        .get_flight_info("acme", QUERY)
        .await
        .expect("ticket minted");

    let stream = harness
        .do_get_stream("acme", &ticket)
        .await
        .expect("DoGet admitted");
    assert_eq!(
        controller.in_flight(),
        1,
        "the in-flight DoGet holds the slot"
    );

    // The client walks away without reading the rest: dropping the stream drops
    // its guard, which releases the slot exactly as a clean end would.
    drop(stream);
    assert_eq!(
        controller.in_flight(),
        0,
        "abandoning the stream released the permit"
    );

    // The freed slot admits the next DoGet.
    let _resumed = harness
        .do_get_stream("acme", &ticket)
        .await
        .expect("a freed slot admits the next DoGet");
}
