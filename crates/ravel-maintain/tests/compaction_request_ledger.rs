//! The compaction read ledger (ADR-0996 task 996-8): per-run store requests and
//! wire bytes, split by the phase that issued them.
//!
//! The headline test uses an [`InstrumentedStore`] as an ORACLE. It is the only
//! independent account of what a run actually spent, and it knows nothing about
//! phases, so two properties are checkable at once: each phase's count is what
//! that phase's call sites issued (pinned as exact integers for this fixture),
//! and the sum over phases equals the wrapper's grand total exactly -- no
//! request uncounted, none counted twice.
//!
//! Every request count asserted here is exact; ranged-read byte figures use
//! per-object proportional bands (backed by the oracle's exact grand-total
//! reconciliation), never flat floors. A suite that only checked `> 0` would
//! pass on a ledger that double-counts, which is the failure this seam
//! exists to make impossible.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use common::*;
use ravel_commit::{keys, signal};
use ravel_maintain::request_ledger::RunRequestReport;
use ravel_maintain::{
    Bucket, CompactionOutcome, CompactorConfig, FixedClock, MaintainError, MaintainMemo, NoLeases,
    PendingErasureRequest, PublishOutcome, RequestLedger, RlogCodec, compact_bucket,
    conserve_exact, erasure_rewrite_bucket, migrate_bucket_format, read, rewrite_and_publish,
};
use ravel_object_store::instrument::{InstrumentedStore, StoreMetricsSnapshot};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, list_all};
use ravel_proto::commit::v1::{ErasurePredicateMatcher, ErasureRequest};
use ravel_types::Signal;
use uuid::Uuid;

/// A config with a ledger installed and nothing else changed from the shipped
/// defaults, so the figures pinned below are the default geometry's.
fn config_with(ledger: &RequestLedger) -> CompactorConfig {
    CompactorConfig {
        request_ledger: Some(ledger.clone()),
        ..CompactorConfig::default()
    }
}

/// Every store call the wrapper saw, as one figure: GET + PUT + HEAD + LIST.
/// This is what the ledger's `total_requests()` must equal.
fn oracle_requests(before: &StoreMetricsSnapshot, after: &StoreMetricsSnapshot) -> u64 {
    (after.get.calls - before.get.calls)
        + (after.put.calls - before.put.calls)
        + (after.head.calls - before.head.calls)
        + (after.list_calls() - before.list_calls())
}

/// Assert the ledger's totals reconcile against the wrapper's, per byte kind.
/// `wire_bytes_received` is checked against the wrapper's GET bytes (the only
/// op whose returned payload it counts) and `wire_bytes_sent` against its PUT
/// bytes; the two are never added together.
fn assert_reconciles(
    report: &RunRequestReport,
    before: &StoreMetricsSnapshot,
    after: &StoreMetricsSnapshot,
) {
    assert_eq!(
        report.total_requests(),
        oracle_requests(before, after),
        "every store call must be attributed to exactly one phase"
    );
    assert_eq!(
        report.total_wire_bytes_received(),
        after.get.bytes - before.get.bytes,
        "received bytes must equal the wrapper's GET payload total"
    );
    assert_eq!(
        report.total_wire_bytes_sent(),
        after.put.bytes - before.put.bytes,
        "sent bytes must equal the wrapper's PUT payload total"
    );
}

/// The byte size of every object under `prefix`, summed.
async fn bytes_under(store: &dyn ObjectStoreBackend, prefix: &str) -> u64 {
    list_all(store, prefix)
        .await
        .expect("list")
        .iter()
        .map(|m| m.size)
        .sum()
}

/// Headline: a real RLOG compaction over the two-input logs fixture, with the
/// instrumented wrapper as the oracle. Each phase's request count is pinned
/// exactly and the phases reconcile to the wrapper's grand total.
///
/// Where each expected integer comes from (two L0 `.rlog` inputs, one part):
///
/// - `list` 2: one listing page over the bucket's commit prefix (2 keys, well
///   under `MemoryStore`'s default page size) to plan from, and one more for
///   the pre-publish re-list (ADR-1029, the 2026-10-03 amendment).
/// - `record_read` 2: one whole-object GET per input commit record.
/// - `catalog_read` 2: per input, the footer suffix probe and nothing else.
///   The default 128 KiB probe holds each of these small objects whole, so the
///   four directory sections the RLOG merge reads (STREAM_DIR, FIELD_DIR,
///   SKIP_IDX, PAGE_DIR) are sliced from it, and there is no POSTINGS read
///   (the fixture indexes no fields, so the section is absent).
/// - `block_read` 2: one ranged GET per (input, row group), each input's single
///   row group fetched once and held resident (ADR-3819 D1). The fixture's
///   streams are stream 0 in both inputs, stream 1 in the first and stream 2
///   in the second, so a GET per (stream, input) cursor would read 4.
/// - `part_put` 1: the single L1 part's `CreateIfAbsent` PUT.
/// - `publish` 1 (plus one re-read GET when invariants evaluate): the
///   compaction record's PUT. No post-publish HEAD: no part answered
///   `AlreadyExists` on a first run. The winning publish re-reads its own
///   record to judge `OwnershipIsNotPublicationAuthority` (ADR-4326), but only
///   when `ravel_invariant::EVALUATES`; the default build issues no such GET, so
///   `record_rereads` is zero there.
///
/// Flip proofs, each run against this test:
///
/// - dropping the `note_get` at `rlog.rs`'s `fetch_block`: `block_read` reads
///   0 against the expected 2.
/// - attributing the commit-record GET to `CatalogRead` instead of
///   `RecordRead` in `read.rs`'s `load_one_input`: `record_read` reads 0
///   against the expected 2, so the pinned split, not just the total, is what
///   holds attribution in place.
/// - making `rewrite_and_publish` reset unconditionally instead of
///   `reset_for_run_unless_open`: `list` falls below the expected 2,
///   because the rewrite would wipe the LIST its driver had already counted.
///
/// The reconciliation assertion is proved non-vacuous separately, in
/// `the_rseg_and_rspan_paths_report_under_the_same_phases`.
#[tokio::test]
async fn per_phase_counts_match_the_instrumented_oracle_exactly() {
    let store = InstrumentedStore::new(MemoryStore::new());
    let bucket = seed_rlog_two_inputs(&store).await;
    let metrics = store.metrics();
    let before = metrics.snapshot();

    let ledger = RequestLedger::new();
    let clock = FixedClock::new(sealed_now_ns());
    let outcome = compact_bucket(&store, &clock, &config_with(&ledger), &bucket)
        .await
        .expect("compact");
    assert_eq!(
        outcome,
        CompactionOutcome::Compacted {
            parts: 1,
            publish: PublishOutcome::Published,
        }
    );
    let after = metrics.snapshot();
    let report = ledger.report();

    assert_eq!(
        report.list.requests, 2,
        "one listing page to plan from, one for the pre-publish re-list"
    );
    assert_eq!(report.record_read.requests, 2, "one GET per commit record");
    assert_eq!(
        report.catalog_read.requests, 2,
        "one footer probe per input, which holds its directory sections"
    );
    assert_eq!(
        report.block_read.requests, 2,
        "one block GET per (input, row group), not per (stream, input)"
    );
    assert_eq!(report.part_put.requests, 1, "one L1 part PUT");
    let record_rereads = u64::from(ravel_invariant::EVALUATES);
    assert_eq!(
        report.publish.requests,
        1 + record_rereads,
        "the compaction record PUT, plus the re-read when invariants evaluate"
    );
    assert_eq!(report.total_requests(), 10 + record_rereads);

    assert_reconciles(&report, &before, &after);

    // LIST reports requests only: its response body is not visible at the store
    // seam, so neither byte figure may move for that phase.
    assert_eq!(report.list.wire_bytes_received, 0);
    assert_eq!(report.list.wire_bytes_sent, 0);
    // Read phases move no bytes upward and write phases move none downward, so
    // the two kinds stay separable per phase.
    assert_eq!(report.record_read.wire_bytes_sent, 0);
    assert_eq!(report.catalog_read.wire_bytes_sent, 0);
    assert_eq!(report.block_read.wire_bytes_sent, 0);
    assert_eq!(report.part_put.wire_bytes_received, 0);
}

/// The headline fixture with string attribute columns: input 0 carries two
/// (`route`, `user`) and an `I64` one (`code`), input 1 carries one (`route`).
async fn seed_rlog_two_inputs_with_strings(store: &dyn ObjectStoreBackend) -> Bucket {
    use ravel_types::logstream::AttrValue;
    let with = |mut r: ravel_logseg::LogRecord, attrs: &[(&str, AttrValue)]| {
        r.attrs = attrs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        r
    };
    let s = |v: &str| AttrValue::Str(v.to_string());
    seed_rlog_input(
        store,
        Uuid::from_u128(1),
        10,
        1,
        &[
            with(
                log_record(0, 10, "alpha"),
                &[
                    ("code", AttrValue::I64(200)),
                    ("route", s("/a")),
                    ("user", s("u1")),
                ],
            ),
            with(log_record(1, 20, "bravo"), &[("route", s("/b"))]),
        ],
    )
    .await;
    seed_rlog_input(
        store,
        Uuid::from_u128(2),
        10,
        2,
        &[
            with(log_record(0, 15, "charlie"), &[("route", s("/c"))]),
            log_record(2, 5, "delta"),
        ],
    )
    .await;
    logs_bucket()
}

/// One input object's layout, as [`rlog_input_layout`] reads it.
struct InputLayout {
    size: u64,
    /// The offset of the first of the four directory sections the merge reads
    /// whole; they and the footer run from here to the object's end.
    directories_start: u64,
    bloom: ravel_logseg::footer::SectionDesc,
    /// The number of `Str` FIELD_DIR entries.
    strings: u64,
}

/// Per input, in canonical input order.
async fn rlog_input_layout(store: &dyn ObjectStoreBackend, bucket: &Bucket) -> Vec<InputLayout> {
    use ravel_logseg::field_dir::FieldDir;
    use ravel_logseg::footer::{self, kind};
    let listing = read::list_bucket(store, bucket).await.expect("list");
    let inputs = read::load_inputs(store, bucket, &listing.commit_keys, 1)
        .await
        .expect("inputs");
    let mut out = Vec::new();
    for input in &inputs {
        let key = keys::reconstruct_data_key(&input.record).expect("data key");
        let object = store
            .get(&key, GetRange::Full)
            .await
            .expect("get input")
            .data;
        let ftr = footer::open(&object).expect("open footer");
        let directories_start = [
            kind::STREAM_DIR,
            kind::FIELD_DIR,
            kind::SKIP_IDX,
            kind::PAGE_DIR,
        ]
        .iter()
        .map(|&k| ftr.section(k).expect("directory section").offset)
        .min()
        .expect("four directory sections");
        let dir_raw = ravel_logseg::read_section(
            &object,
            ftr.section(kind::FIELD_DIR).expect("FIELD_DIR"),
            &ravel_logseg::RlogConfig::default(),
        )
        .expect("FIELD_DIR");
        let strings = FieldDir::decode(&dir_raw, u64::MAX, ftr.version)
            .expect("decode FIELD_DIR")
            .entries()
            .iter()
            .filter(|e| matches!(e.ty, ravel_logseg::FieldType::Str))
            .count() as u64;
        let bloom = *ftr.section(kind::BLOOM).expect("BLOOM");
        out.push(InputLayout {
            size: object.len() as u64,
            directories_start,
            bloom,
            strings,
        });
    }
    out
}

/// The bloom-scope read (ADR-2135 decision 5) reads the chosen input's BLOOM
/// covered-column prefix, `8 + 5 x (10 + n)` bytes for its `n` string columns,
/// and nothing else. Both inputs carry generation 0, so the chosen input is
/// input 0, whose `n` is 2 (the `I64` column does not count): 68 bytes, against
/// a BLOOM section longer than that, so the figure is the prefix rather than
/// the section.
///
/// The footer probe is set to the longer of the two inputs' directory-and-footer
/// tails, so it holds every directory section but not input 0's BLOOM, and the
/// prefix read is one `catalog_read` GET of its own. Every other phase matches
/// the headline fixture's counts, and the catalog figures are pinned exactly:
/// one probe per input and the prefix GET, 3 requests, and two probes' bytes
/// plus the prefix. With the default probe, which holds each input whole, the
/// prefix is sliced from input 0's probe: the catalog phase is the two probes
/// and nothing else, and it receives the two objects' bytes exactly.
///
/// Flip proofs, each run against this test, with the figure that failed:
/// charging the read to `BlockRead` (catalog requests 2 against 3); fetching
/// the whole BLOOM section (catalog bytes 1112 against 1084); dropping its
/// `note_get` (catalog requests 2 against 3); and leaving `FIRST_DYNAMIC_COL`
/// out of the bound (an 18-byte range, catalog bytes 1034 against 1084).
#[tokio::test]
async fn the_bloom_scope_read_is_one_catalog_get_of_the_list_prefix() {
    let store = InstrumentedStore::new(MemoryStore::new());
    let bucket = seed_rlog_two_inputs_with_strings(&store).await;
    let layout = rlog_input_layout(&store, &bucket).await;
    assert_eq!(layout.len(), 2);
    assert_eq!(
        layout.iter().map(|l| l.strings).collect::<Vec<_>>(),
        [2, 1],
        "string columns per input"
    );
    let (bloom, strings) = (layout[0].bloom, layout[0].strings);
    let prefix = 8 + 5 * (10 + strings);
    assert_eq!(prefix, 68);
    assert_eq!(bloom.comp, ravel_logseg::footer::COMP_NONE);
    assert!(
        bloom.len > prefix,
        "the BLOOM section ({} bytes) must outrun the prefix",
        bloom.len
    );

    let probe = layout
        .iter()
        .map(|l| l.size - l.directories_start)
        .max()
        .expect("two inputs");
    assert!(
        layout[0].size - probe > bloom.offset,
        "the {probe}-byte probe must start past input 0's BLOOM at {}",
        bloom.offset
    );

    let metrics = store.metrics();
    let before = metrics.snapshot();
    let ledger = RequestLedger::new();
    let config = CompactorConfig {
        rlog_footer_probe_bytes: probe,
        ..config_with(&ledger)
    };
    let clock = FixedClock::new(sealed_now_ns());
    let outcome = compact_bucket(&store, &clock, &config, &bucket)
        .await
        .expect("compact");
    assert_eq!(
        outcome,
        CompactionOutcome::Compacted {
            parts: 1,
            publish: PublishOutcome::Published,
        }
    );
    let after = metrics.snapshot();
    let report = ledger.report();

    assert_eq!(report.list.requests, 2);
    assert_eq!(report.record_read.requests, 2);
    assert_eq!(
        report.catalog_read.requests, 3,
        "one probe per input plus one bloom-scope GET"
    );
    assert_eq!(report.block_read.requests, 2);
    assert_eq!(report.part_put.requests, 1);
    let record_rereads = u64::from(ravel_invariant::EVALUATES);
    assert_eq!(report.publish.requests, 1 + record_rereads);
    assert_eq!(report.total_requests(), 11 + record_rereads);
    assert_reconciles(&report, &before, &after);
    assert_eq!(
        report.catalog_read.wire_bytes_received,
        2 * probe + prefix,
        "two {probe}-byte probes plus the {prefix}-byte list prefix"
    );

    // The default probe holds input 0's BLOOM too, so the prefix costs nothing.
    let store = MemoryStore::new();
    let bucket = seed_rlog_two_inputs_with_strings(&store).await;
    let layout = rlog_input_layout(&store, &bucket).await;
    assert!(
        layout
            .iter()
            .all(|l| l.size <= CompactorConfig::default().rlog_footer_probe_bytes),
        "the default footer probe covers each whole input object"
    );
    let ledger = RequestLedger::new();
    compact_bucket(&store, &clock, &config_with(&ledger), &bucket)
        .await
        .expect("compact");
    let report = ledger.report();
    assert_eq!(report.catalog_read.requests, 2, "one probe per input");
    assert_eq!(
        report.catalog_read.wire_bytes_received,
        layout.iter().map(|l| l.size).sum::<u64>(),
        "each probe is its whole input object"
    );
}

/// Wire bytes are proportional to the fixture's ACTUAL object sizes, per
/// object, not to a flat floor:
///
/// - `record_read` received bytes equal the summed size of the two commit
///   record objects, exactly (each is read whole, once).
/// - `part_put` sent bytes equal the L1 part object's own size, exactly.
/// - `publish` sent bytes equal the compaction record object's own size,
///   exactly.
/// - `publish` received bytes equal that size once per record re-read: zero
///   in the default build, the record's size when invariants evaluate.
/// - the ranged read phases are banded against the inputs' OWN sizes, per
///   object: the catalog phase must cover at least every input's footer probe
///   (`min(rlog_footer_probe_bytes, that object's size)`, which on this fixture's
///   small objects is the whole object) and at most one further object's worth
///   of directory sections; the block phase must be positive and cannot exceed
///   the inputs' bytes, since every block is fetched by range exactly once.
///
/// Flip proof (run): charging `read.rs`'s `load_one_input` a constant 1 byte
/// instead of the response payload length reports 2 received bytes against the
/// fixture's real 582, so the byte figures track the objects rather than the
/// request count.
#[tokio::test]
async fn wire_bytes_track_the_fixtures_real_object_sizes() {
    let store = MemoryStore::new();
    let bucket = seed_rlog_two_inputs(&store).await;

    let commit_prefix = ravel_commit::keys::commit_shard_hour_prefix(
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        bucket.ingest_hour_bucket,
    )
    .expect("prefix");
    let commit_record_bytes = bytes_under(&store, &commit_prefix).await;
    // The inputs' own object sizes, read per object from their commit records
    // rather than from a flat assumption about the fixture.
    let listing = read::list_bucket(&store, &bucket).await.expect("list");
    let input_object_bytes: u64 = read::load_inputs(&store, &bucket, &listing.commit_keys, 1)
        .await
        .expect("inputs")
        .iter()
        .map(|i| i.record.object_size)
        .sum();

    let ledger = RequestLedger::new();
    let clock = FixedClock::new(sealed_now_ns());
    compact_bucket(&store, &clock, &config_with(&ledger), &bucket)
        .await
        .expect("compact");
    let report = ledger.report();

    assert_eq!(
        report.record_read.wire_bytes_received, commit_record_bytes,
        "each input commit record is read whole, exactly once"
    );

    let record = fetch_compaction_record(&store, &bucket).await;
    let part_bytes: u64 = record.parts.iter().map(|p| p.object_size).sum();
    assert_eq!(
        report.part_put.wire_bytes_sent, part_bytes,
        "the part PUT offered exactly the part object's bytes"
    );

    let record_key =
        ravel_commit::keys::compaction_record_key_for(&record).expect("compaction record key");
    let published = store
        .get(&record_key, GetRange::Full)
        .await
        .expect("get record")
        .data
        .len() as u64;
    assert_eq!(
        report.publish.wire_bytes_sent, published,
        "the record PUT offered exactly the record object's bytes"
    );
    // The winning publish re-reads its own record only when invariants evaluate,
    // so the received bytes for this phase are the record's length then and zero
    // in the default build (ADR-4326 OwnershipIsNotPublicationAuthority).
    let record_rereads = u64::from(ravel_invariant::EVALUATES);
    assert_eq!(
        report.publish.wire_bytes_received,
        published * record_rereads,
        "the re-read returns the record object's own bytes, and only under EVALUATES"
    );

    // Per-object band, not a flat floor: each input's probe window is capped by
    // that object's own size.
    let probe_floor: u64 = read::load_inputs(&store, &bucket, &listing.commit_keys, 1)
        .await
        .expect("inputs")
        .iter()
        .map(|i| {
            i.record
                .object_size
                .min(CompactorConfig::default().rlog_footer_probe_bytes)
        })
        .sum();
    let catalog = report.catalog_read.wire_bytes_received;
    assert!(
        catalog >= probe_floor,
        "the catalog phase covers every input's footer probe: {catalog} < {probe_floor}"
    );
    assert!(
        catalog <= probe_floor + input_object_bytes,
        "the directory sections add at most one further object's worth: \
         {catalog} > {probe_floor} + {input_object_bytes}"
    );
    let blocks = report.block_read.wire_bytes_received;
    assert!(blocks > 0, "the merge read its inputs' blocks");
    assert!(
        blocks <= input_object_bytes,
        "every block is fetched by range exactly once: {blocks} > {input_object_bytes}"
    );
}

/// One LIST request per listing PAGE, not per listing. Driving the same
/// compaction over a store paginating at one key per page turns each of the
/// fixture's two listings (the one it plans from and the pre-publish re-list)
/// into three requests (a page per commit record, then the terminating empty
/// page), six in all, and every other phase is unchanged.
///
/// Flip proof: moving the `note_metadata` in `read.rs`'s `list_all_counted`
/// out of the loop to after it counts one request per listing, 2 here
/// against the expected 6.
#[tokio::test]
async fn list_counts_every_page_of_a_paginated_drain() {
    let store = InstrumentedStore::new(MemoryStore::with_page_size(1));
    let bucket = seed_rlog_two_inputs(&store).await;
    let metrics = store.metrics();
    let before = metrics.snapshot();

    let ledger = RequestLedger::new();
    let clock = FixedClock::new(sealed_now_ns());
    compact_bucket(&store, &clock, &config_with(&ledger), &bucket)
        .await
        .expect("compact");
    let after = metrics.snapshot();
    let report = ledger.report();

    assert_eq!(
        report.list.requests, 6,
        "per listing, two single-key pages plus the terminating page"
    );
    assert_eq!(report.record_read.requests, 2);
    assert_eq!(report.catalog_read.requests, 2);
    assert_eq!(report.block_read.requests, 2);
    assert_reconciles(&report, &before, &after);
}

/// A converging rerun still counts its part PUT: the `CreateIfAbsent` answered
/// `AlreadyExists`, but the request was issued and the body was sent, so it is
/// an attempt like any other. The rerun's publish phase is the record PUT that
/// lost, the winner-record GET, and one HEAD per referenced part.
///
/// Flip proof (run): moving `put_part_with_ledger`'s `note_put` onto the `Ok`
/// arm of the outcome match reports `part_put.requests == 0` here against the
/// expected 1.
#[tokio::test]
async fn an_already_exists_part_put_still_counts_as_an_attempt() {
    let store = InstrumentedStore::new(MemoryStore::new());
    let bucket = seed_rlog_two_inputs(&store).await;
    let listing = read::list_bucket(&store, &bucket).await.expect("list");
    let clock = FixedClock::new(sealed_now_ns());
    let ledger = RequestLedger::new();
    let config = config_with(&ledger);

    let first = rewrite_and_publish::<RlogCodec>(
        &store,
        &clock,
        &config,
        &bucket,
        &listing.commit_keys,
        conserve_exact(),
        sealed_now_ns(),
    )
    .await
    .expect("first run");
    assert_eq!(first.publish, PublishOutcome::Published);
    assert_eq!(first.parts, 1);
    assert_eq!(
        ledger.report().part_put.requests,
        1,
        "the first run created the part"
    );

    // Re-run from scratch, as a crashed run would: identical content-addressed
    // parts, so every part PUT answers AlreadyExists and the record PUT loses.
    let metrics = store.metrics();
    let before = metrics.snapshot();
    let second = rewrite_and_publish::<RlogCodec>(
        &store,
        &clock,
        &config,
        &bucket,
        &listing.commit_keys,
        conserve_exact(),
        sealed_now_ns(),
    )
    .await
    .expect("second run");
    assert_eq!(
        second.publish,
        PublishOutcome::Converged { parts_repaired: 0 }
    );
    let after = metrics.snapshot();
    let report = ledger.report();

    assert_eq!(
        report.part_put.requests, 1,
        "the AlreadyExists part PUT is still an attempt"
    );
    assert!(
        report.part_put.wire_bytes_sent > 0,
        "the rejected PUT still sent the part's body"
    );
    assert_eq!(
        report.publish.requests, 3,
        "the losing record PUT, the winner-record GET, and one part HEAD"
    );
    assert_eq!(
        report.list.requests, 0,
        "this run was driven straight into the rewrite; it listed nothing"
    );
    assert_reconciles(&report, &before, &after);
}

/// A publish that aborts on the conservation gate reports the phases that ran
/// and ZERO publish-phase requests: the gate fires before the record PUT, so no
/// publish request was ever issued, and the ledger must not imply one was.
///
/// Flip proof (run): accounting the record PUT before the conservation gate
/// rather than at the call reports `publish.requests == 1` here against the
/// expected 0.
#[tokio::test]
async fn a_conservation_abort_reports_zero_publish_requests() {
    let store = InstrumentedStore::new(MemoryStore::new());
    let bucket = seed_rlog_two_inputs(&store).await;
    let listing = read::list_bucket(&store, &bucket).await.expect("list");
    let metrics = store.metrics();
    let before = metrics.snapshot();

    let ledger = RequestLedger::new();
    let clock = FixedClock::new(sealed_now_ns());
    let err = rewrite_and_publish::<RlogCodec>(
        &store,
        &clock,
        &config_with(&ledger),
        &bucket,
        &listing.commit_keys,
        // Demand one dropped record where the merge drops none.
        |input: u64, output: u64| input == output + 1,
        sealed_now_ns(),
    )
    .await
    .expect_err("a rejected count must abort");
    assert!(
        matches!(err, MaintainError::ConservationViolation { .. }),
        "expected ConservationViolation, got {err:?}"
    );
    let after = metrics.snapshot();
    let report = ledger.report();

    assert_eq!(
        report.publish.requests, 0,
        "the gate fires before the record PUT; nothing was published"
    );
    assert_eq!(report.publish.wire_bytes_sent, 0);
    assert_eq!(report.publish.wire_bytes_received, 0);
    // The phases that did run are reported in full, including the part PUTs the
    // aborted run already spent.
    assert_eq!(report.record_read.requests, 2);
    assert_eq!(report.catalog_read.requests, 2);
    assert_eq!(report.block_read.requests, 2);
    assert_eq!(report.part_put.requests, 1);
    assert_reconciles(&report, &before, &after);
}

/// Run scoping: a second run reports only its own figures. The rerun here is
/// gated `AlreadyCompacted` after its LIST, so its report is exactly one
/// listing request and nothing else -- none of the first run's 10 requests
/// (plus the winning publish's re-read when invariants evaluate) survive into
/// it.
///
/// Flip proofs, both run against this test before the pre-publish re-list
/// added the first run's second LIST:
///
/// - making `RequestLedger::reset_for_run` clear nothing: the second run's
///   `list` reads more than the expected 1, the accumulation this scoping
///   exists to prevent.
/// - removing `compact_bucket`'s `reset_for_run` entirely: the FIRST run's
///   `list` reads below the expected 2, because `rewrite_and_publish`
///   then finds no open scope and resets over the LIST its driver counted.
#[tokio::test]
async fn a_second_run_reports_only_its_own_figures() {
    let store = MemoryStore::new();
    let bucket = seed_rlog_two_inputs(&store).await;
    let ledger = RequestLedger::new();
    let config = config_with(&ledger);
    let clock = FixedClock::new(sealed_now_ns());

    compact_bucket(&store, &clock, &config, &bucket)
        .await
        .expect("first compaction");
    let first = ledger.report();
    assert_eq!(
        first.list.requests, 2,
        "the driver's LIST survives the rewrite, beside the pre-publish re-list"
    );
    let record_rereads = u64::from(ravel_invariant::EVALUATES);
    assert_eq!(first.total_requests(), 10 + record_rereads);

    let outcome = compact_bucket(&store, &clock, &config, &bucket)
        .await
        .expect("second compaction");
    assert_eq!(outcome, CompactionOutcome::AlreadyCompacted);
    let second = ledger.report();

    assert_eq!(second.list.requests, 1, "its own listing page");
    assert_eq!(
        second.total_requests(),
        1,
        "an already-compacted bucket spends one LIST and nothing else"
    );
    assert_eq!(second.record_read, Default::default());
    assert_eq!(second.catalog_read, Default::default());
    assert_eq!(second.block_read, Default::default());
    assert_eq!(second.part_put, Default::default());
    assert_eq!(second.publish, Default::default());
}

/// The RSEG (metrics) and RSPAN (spans) paths report under the same phases: a
/// compaction of either signal attributes every request it makes and reconciles
/// against the oracle, so the ledger is not RLOG-only.
///
/// This is also where the reconciliation assertion is shown non-vacuous. Flip
/// proof (run): dropping the `note_get` on RSPAN's SKIP_IDX section fetch
/// leaves every per-phase assertion here passing (the footer probe still puts
/// `catalog_read` above zero) and fails only the reconciliation, 9 attributed
/// against the wrapper's 11 in the default build (the invariants build adds the
/// attributed record re-read to both sides) -- exactly the "a request went
/// uncounted" case a per-phase floor cannot see.
#[tokio::test]
async fn the_rseg_and_rspan_paths_report_under_the_same_phases() {
    for signal in ["metrics", "spans"] {
        let store = InstrumentedStore::new(MemoryStore::new());
        let bucket = if signal == "metrics" {
            seed_input(
                &store,
                &InputSpec::new(
                    Uuid::from_u128(1),
                    10,
                    1,
                    vec![raw_series("m", &[], &[(10, 1.0)])],
                ),
            )
            .await;
            seed_input(
                &store,
                &InputSpec::new(
                    Uuid::from_u128(2),
                    10,
                    2,
                    vec![raw_series("m", &[], &[(20, 2.0)])],
                ),
            )
            .await;
            common::bucket()
        } else {
            seed_rspan_two_inputs(&store).await
        };
        let metrics = store.metrics();
        let before = metrics.snapshot();

        let ledger = RequestLedger::new();
        let clock = FixedClock::new(sealed_now_ns());
        let outcome = compact_bucket(&store, &clock, &config_with(&ledger), &bucket)
            .await
            .expect("compact");
        assert!(
            matches!(outcome, CompactionOutcome::Compacted { .. }),
            "{signal} fixture must compact, got {outcome:?}"
        );
        let after = metrics.snapshot();
        let report = ledger.report();

        assert_eq!(
            report.list.requests, 2,
            "{signal}: one listing page, and one for the pre-publish re-list"
        );
        assert_eq!(
            report.record_read.requests, 2,
            "{signal}: two commit records"
        );
        assert!(
            report.catalog_read.requests > 0,
            "{signal}: catalog reads attributed"
        );
        assert!(
            report.block_read.requests > 0,
            "{signal}: page/block reads attributed"
        );
        assert!(
            report.part_put.requests > 0,
            "{signal}: part PUTs attributed"
        );
        let record_rereads = u64::from(ravel_invariant::EVALUATES);
        assert_eq!(
            report.publish.requests,
            1 + record_rereads,
            "{signal}: the record PUT, plus the re-read when invariants evaluate"
        );
        assert_reconciles(&report, &before, &after);
    }
}

/// The four RLOG-writing entry points a `CompactorConfig` reaches.
#[derive(Clone, Copy, Debug)]
enum RlogEntry {
    Compact,
    Migrate,
    Rewrite,
    Erasure,
}

const RLOG_ENTRIES: [RlogEntry; 4] = [
    RlogEntry::Compact,
    RlogEntry::Migrate,
    RlogEntry::Rewrite,
    RlogEntry::Erasure,
];

/// A windowless logs erasure request whose predicate matches nothing in the
/// fixture.
fn logs_erasure_request() -> PendingErasureRequest {
    let request_id = Uuid::from_u128(42);
    PendingErasureRequest {
        request_key: keys::erasure_request_key(&tenant_hash(), Signal::Logs, request_id)
            .expect("dreq key"),
        request: ErasureRequest {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: signal::to_proto(Signal::Logs) as i32,
            request_id: request_id.to_string(),
            created_unix_ns: 0,
            predicate: vec![ErasurePredicateMatcher {
                key: "service.name".to_string(),
                value: "absent".to_string(),
            }],
            window_start_ns: 0,
            window_end_ns: 0,
            reason: String::new(),
        },
    }
}

/// Run `entry` once over a freshly seeded two-input logs bucket at `level` and
/// return its result with the store requests it issued, as the oracle counts
/// them and as the ledger attributes them.
async fn run_rlog_entry_at(entry: RlogEntry, level: i32) -> (Result<(), MaintainError>, u64, u64) {
    run_rlog_entry_with(entry, |config| config.rlog_zstd_level = level).await
}

/// [`run_rlog_entry_at`] with `tweak` applied to the ledger-installed default
/// config instead of a zstd level.
async fn run_rlog_entry_with(
    entry: RlogEntry,
    tweak: impl FnOnce(&mut CompactorConfig),
) -> (Result<(), MaintainError>, u64, u64) {
    let store = InstrumentedStore::new(MemoryStore::new());
    let bucket = seed_rlog_two_inputs(&store).await;
    let listing = read::list_bucket(&store, &bucket).await.expect("list");
    let metrics = store.metrics();
    let before = metrics.snapshot();
    let ledger = RequestLedger::new();
    let mut config = config_with(&ledger);
    tweak(&mut config);
    let clock = FixedClock::new(sealed_now_ns());
    let result = match entry {
        RlogEntry::Compact => compact_bucket(&store, &clock, &config, &bucket)
            .await
            .map(drop),
        RlogEntry::Migrate => migrate_bucket_format(&store, &clock, &config, &bucket, u32::MAX)
            .await
            .map(drop),
        RlogEntry::Rewrite => rewrite_and_publish::<RlogCodec>(
            &store,
            &clock,
            &config,
            &bucket,
            &listing.commit_keys,
            conserve_exact(),
            sealed_now_ns(),
        )
        .await
        .map(drop),
        RlogEntry::Erasure => {
            let mut memo = MaintainMemo::with_default_interval();
            erasure_rewrite_bucket(
                &store,
                &clock,
                &config,
                &NoLeases,
                &bucket,
                &[logs_erasure_request()],
                &mut memo,
            )
            .await
            .map(drop)
        }
    };
    let after = metrics.snapshot();
    (
        result,
        oracle_requests(&before, &after),
        ledger.report().total_requests(),
    )
}

/// An erasure rewrite merges through the same logs merge as compaction and
/// opens no pre-spill stretch, so a ledger installed over it reads 0 for every
/// interval although its merge read the inputs' blocks.
///
/// Fails against a `cut_prespill` that opens a stretch when none is open.
#[tokio::test]
async fn an_erasure_rewrite_reports_no_prespill_interval() {
    let mut ledger = None;
    let (result, _, _) = run_rlog_entry_with(RlogEntry::Erasure, |config| {
        ledger = config.request_ledger.clone();
    })
    .await;
    result.expect("erasure rewrite");
    let ledger = ledger.expect("installed ledger");
    assert!(ledger.report().block_read.requests > 0, "its merge ran");
    assert_eq!(
        ledger.latency_report().prespill,
        ravel_maintain::PrespillWalls::default()
    );
}

/// An out-of-range `rlog_zstd_level` is refused by every RLOG-writing entry
/// point before its first store request: the oracle sees zero requests and the
/// ledger attributes zero, at both ends of the refused range.
///
/// The control below runs each entry point over the same fixture at the
/// default level and pins the requests it then issues, so a zero here is the
/// check firing first and not an entry point that never touches the store.
#[tokio::test]
async fn a_bad_rlog_zstd_level_is_refused_before_any_store_request() {
    for level in [0, 23] {
        for entry in RLOG_ENTRIES {
            let (result, oracle, attributed) = run_rlog_entry_at(entry, level).await;
            match result {
                Err(MaintainError::InvalidRlogZstdLevel(e)) => assert_eq!(e.level, level),
                other => panic!("{entry:?} at level {level}: expected a refusal, got {other:?}"),
            }
            assert_eq!(oracle, 0, "{entry:?} at level {level}: store requests");
            assert_eq!(attributed, 0, "{entry:?} at level {level}: ledger requests");
        }
    }
}

/// A zero `rlog_run_block_target_records` is refused by every RLOG-writing
/// entry point before its first store request, the same way and at the same
/// place as a bad zstd level. The zstd test's control pins each entry's
/// nonzero request count over the same fixture at the default target.
#[tokio::test]
async fn a_zero_rlog_run_block_target_is_refused_before_any_store_request() {
    for entry in RLOG_ENTRIES {
        let (result, oracle, attributed) =
            run_rlog_entry_with(entry, |config| config.rlog_run_block_target_records = 0).await;
        assert!(
            matches!(result, Err(MaintainError::InvalidRlogRunBlockTarget(_))),
            "{entry:?}: expected a refusal, got {result:?}"
        );
        assert_eq!(oracle, 0, "{entry:?}: store requests");
        assert_eq!(attributed, 0, "{entry:?}: ledger requests");
    }
}

/// A zero `level2_workers` or `rlog_range_records` is refused by every
/// RLOG-writing entry point before its first store request, at the same place
/// as a zero run block target, with the field it names (ADR-3853 D5
/// amendment).
#[tokio::test]
async fn a_zero_level2_setting_is_refused_before_any_store_request() {
    type Zero = fn(&mut CompactorConfig);
    let zeroes: [(&str, Zero); 2] = [
        ("level2_workers", |c| c.level2_workers = Some(0)),
        ("rlog_range_records", |c| c.rlog_range_records = 0),
    ];
    for entry in RLOG_ENTRIES {
        for (field, zero) in zeroes {
            let (result, oracle, attributed) = run_rlog_entry_with(entry, zero).await;
            assert!(
                matches!(
                    &result,
                    Err(MaintainError::InvalidRlogLevel2Setting(e)) if e.field == field
                ),
                "{entry:?} {field}: expected a refusal, got {result:?}"
            );
            assert_eq!(oracle, 0, "{entry:?} {field}: store requests");
            assert_eq!(attributed, 0, "{entry:?} {field}: ledger requests");
        }
    }
}

/// `build_rewrite_logs` is public and callable without `erasure_rewrite_bucket`
/// in front of it, so it checks the run block target itself: a zero target
/// issues no store request, while the same call at the default target reads
/// the inputs' catalogs.
#[tokio::test]
async fn build_rewrite_logs_refuses_a_zero_run_block_target_before_any_store_request() {
    for target in [0, CompactorConfig::default().rlog_run_block_target_records] {
        let store = InstrumentedStore::new(MemoryStore::new());
        let bucket = seed_rlog_two_inputs(&store).await;
        let object_keys: Vec<String> = list_all(&store, "")
            .await
            .expect("list")
            .into_iter()
            .map(|m| m.key)
            .filter(|k| k.contains("/l0/"))
            .collect();
        assert_eq!(object_keys.len(), 2, "the two seeded inputs");
        let metrics = store.metrics();
        let before = metrics.snapshot();
        let config = CompactorConfig {
            rlog_run_block_target_records: target,
            ..CompactorConfig::default()
        };
        let result = ravel_maintain::erasure_rewrite::build_rewrite_logs(
            &store,
            &bucket,
            &config,
            &object_keys,
            &[],
            &[0u8; 32],
        )
        .await;
        let requests = oracle_requests(&before, &metrics.snapshot());
        if target == 0 {
            assert!(
                matches!(result, Err(MaintainError::InvalidRlogRunBlockTarget(_))),
                "expected a refusal, got {result:?}"
            );
            assert_eq!(requests, 0, "store requests at a zero target");
        } else {
            assert!(result.is_ok(), "default target: {result:?}");
            assert!(requests > 0, "the default target reads the catalogs");
        }
    }
}

/// The control for the refusal test: at the default level each entry point
/// issues requests over the same fixture. Figures are the oracle's, pinned as
/// measured on this fixture: compaction's 10 is the headline test's figure,
/// and the bare rewrite's 8 is that less the two LISTs a compaction issues
/// around it (the listing it plans from and the pre-publish re-list). The
/// migration's 12 is the bare rewrite's 8 plus its planning LIST, its two
/// eligibility reads of the commit records, and its pre-publish re-list. The
/// erasure rewrite's 10 includes its own pre-publish re-list.
///
/// Compaction, migration and the bare rewrite each publish through
/// `publish_compaction_record`, whose winning Ok arm re-reads the record when
/// `ravel_invariant::EVALUATES`, so each gains one GET there (`rr`). The erasure
/// rewrite publishes through `publish_rewrite_record`, which does not call
/// `assert_record_is_ours`, so its 10 is unchanged.
#[tokio::test]
async fn the_default_level_runs_each_rlog_entry_point_against_the_store() {
    let rr = u64::from(ravel_invariant::EVALUATES);
    for (entry, expected) in RLOG_ENTRIES.into_iter().zip([10 + rr, 12 + rr, 8 + rr, 10]) {
        let (result, oracle, _) = run_rlog_entry_at(entry, 9).await;
        assert!(result.is_ok(), "{entry:?}: {result:?}");
        assert_eq!(oracle, expected, "{entry:?}: store requests");
    }
}

/// A bucket that writes no `.rlog` part is not checked: a metrics compaction
/// at level 0 issues exactly the requests it issues at the default level.
#[tokio::test]
async fn a_metrics_bucket_ignores_the_rlog_zstd_level() {
    let mut requests = Vec::new();
    for level in [0, 9] {
        let store = InstrumentedStore::new(MemoryStore::new());
        for (i, ts) in [(1u128, 10), (2, 20)] {
            seed_input(
                &store,
                &InputSpec::new(
                    Uuid::from_u128(i),
                    10,
                    i as u64,
                    vec![raw_series("m", &[], &[(ts, 1.0)])],
                ),
            )
            .await;
        }
        let metrics = store.metrics();
        let before = metrics.snapshot();
        let config = CompactorConfig {
            rlog_zstd_level: level,
            ..CompactorConfig::default()
        };
        let clock = FixedClock::new(sealed_now_ns());
        let outcome = compact_bucket(&store, &clock, &config, &common::bucket())
            .await
            .expect("metrics compaction");
        assert!(
            matches!(outcome, CompactionOutcome::Compacted { parts: 1, .. }),
            "level {level}: {outcome:?}"
        );
        requests.push(oracle_requests(&before, &metrics.snapshot()));
    }
    assert_eq!(requests[0], requests[1]);
}
