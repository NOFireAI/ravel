//! Query-audit retention: a dedicated age-based sweep of the
//! query-audit shard ([`crate::query_audit::QUERY_AUDIT_SHARD`]).
//!
//! Query-audit records are an ever-growing, server-written activity log
//! ([`crate::query_audit`]): one immutable RLOG record per SQL request. Left
//! unmaintained they are unbounded, permanent growth. This module gives them a
//! dedicated retention window (`CompactorConfig::audit_retention_window_ns`,
//! default 90 days), separate from the ADR-0019 per-tenant *data* retention
//! ([`crate::config::RetentionConfig`]): audit is not tenant data and is not
//! excluded from any resolver snapshot, so it needs no tombstone flow -- an
//! expired record is simply deleted in place.
//!
//! # What the sweep mirrors
//!
//! The delete mechanics mirror the sweeper's **superseded-input sweep**
//! ([`crate::sweep::sweep_superseded`], rule 2): a candidate is gated on the
//! durable `created_unix_ns` plus `protection_horizon_ns` before any physical
//! delete, records are deleted before the data objects they name, and every
//! delete consults the [`LeaseCheck`] hook (so a legal hold blocks it). The
//! *expiry* test itself is modelled on age-based retention
//! ([`crate::retention::is_expired`]): a record is expired when its newest
//! event (`max_event_ts_ns`) is strictly older than `now - window`.
//!
//! Both gates are load-bearing, and for distinct reasons:
//!
//! - The **window** is anchored on the record's newest *event* time, so a
//!   record is retired by the age of the activity it logs, not by when its
//!   object happened to be written. For an L0 record these coincide
//!   (`created_unix_ns == max_event_ts_ns`, see `audit_write.rs`); for an L1
//!   compaction record they diverge -- the parts carry the original events'
//!   timestamps while the record's `created_unix_ns` is the (recent) compaction
//!   time -- so the window must read the parts' `max_event_ts_ns`, or a freshly
//!   compacted old record would look brand new and never expire.
//! - The **horizon** is anchored on `created_unix_ns` (when *this* object was
//!   written), exactly as the superseded sweep and `retention.rs`'s physical
//!   sweep anchor on their records' `created_unix_ns` / `retired_at_ns`. It
//!   spares an object for `protection_horizon_ns` after it was written, so a
//!   query that resolved just before the object appeared still has time to read
//!   it. This is what makes the just-compacted L1 case safe: the compaction
//!   record's recent `created_unix_ns` keeps its parts for the horizon even
//!   though the events they hold are already past the window.
//!
//! # The hour prefilter
//!
//! An L0 commit record's key-derived `ingest_hour_bucket` lower-bounds its
//! `max_event_ts_ns` exactly (see `hour_certainly_not_expired`), so before
//! GETting and decoding a commit record the sweep first checks whether that
//! bound alone already proves the record cannot be expired. At the default
//! 90-day window, almost every record on a healthy shard clears this check
//! on the key alone; only records in hours near or past the retention
//! horizon still pay for a GET, decode, and the authoritative
//! [`expired_and_past_horizon`] check.
//!
//! # The version hold
//!
//! Before an hour's expired records are deleted, every data object and L1 part
//! they name is probed with the RLOG trailer gate the retention sweep uses
//! ([`crate::retention::held_out_of_window_rlog`], ADR-4233 decision 4, H7).
//! One object outside this build's reader window holds the whole hour: no
//! record or object in it is deleted this pass, and each held object is
//! counted in [`crate::retention::held_out_of_window_objects_total`]. Such an
//! object is readable by the other side of a rolling upgrade, so deleting it
//! here destroys data only this build cannot read. A corrupt object is not
//! held, as in the retention sweep. The probe is one 16-byte suffix GET per
//! object, paid only for records the pass would otherwise delete.
//!
//! # Shard 0 (legal hold) is unreachable, forever
//!
//! This sweep is hard-scoped to [`QUERY_AUDIT_SHARD`]: it lists only that
//! shard's commit prefix and deletes only keys under it. The legal-hold shard
//! ([`crate::legal_hold::AUDIT_HOLD_SHARD`] = 0) is a different prefix that is
//! never listed and never deleted -- the deny-delete-forever precedent for hold
//! records (ADR-0055 §3) holds here structurally, not by policy. Only the
//! query-audit shard gains a delete path.

use ravel_commit::keys::{self, BucketEntry, KeyError};
use ravel_commit::record;
use std::collections::BTreeMap;

use ravel_object_store::{GetRange, ObjectStoreBackend, list_all};
use ravel_proto::commit::v1::CompactionRecord;
use ravel_types::{Signal, TenantHash};

#[cfg(test)]
use prost::Message;

use crate::clock::Clock;
use crate::config::{CompactorConfig, NS_PER_HOUR};
use crate::error::{MaintainError, Result};
use crate::legal_hold::{Admit, DeleteBatch};
use crate::query_audit::QUERY_AUDIT_SHARD;
use crate::read::verify_commit_key;
use crate::retention::held_out_of_window_rlog;
use crate::sweep::LeaseCheck;

/// What one [`sweep_audit_retention`] pass over a tenant's query-audit shard
/// deleted (or, under `dry_run`, would have).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuditRetentionOutcome {
    /// Expired L0 commit records and L1 compaction records deleted.
    pub records_deleted: usize,
    /// Expired L0 data objects deleted.
    pub data_deleted: usize,
    /// L1 part objects of expired compaction records deleted.
    pub parts_deleted: usize,
    /// Records left in place: not yet expired, still within the protection
    /// horizon, lease/legal-hold protected, or in an hour the version hold
    /// kept.
    pub kept: usize,
    /// Data objects and L1 parts outside this build's reader window that held
    /// their hour this pass (the module docs' version hold).
    pub held_out_of_window: usize,
    /// L0 commit records whose GET+decode was skipped because the key's
    /// `ingest_hour_bucket` alone proved the record cannot be expired. A
    /// subset of `kept`.
    pub gets_skipped_by_hour_prefilter: usize,
}

/// Sweep expired query-audit records from a tenant's
/// [`QUERY_AUDIT_SHARD`].
///
/// A record is deleted only when it is BOTH expired (its newest event is older
/// than `config.audit_retention_window_ns`) AND past the protection horizon
/// (`now >= created_unix_ns + config.protection_horizon_ns`), and only when the
/// [`LeaseCheck`] does not protect it -- so a legal hold covering the
/// query-audit shard blocks every delete, exactly as it does in the other sweep
/// rules. See the module docs for why both gates are load-bearing.
///
/// Hard-scoped to [`QUERY_AUDIT_SHARD`]: the legal-hold shard
/// ([`crate::legal_hold::AUDIT_HOLD_SHARD`]) is never listed and never deleted.
/// Stateless and idempotent: a crashed pass re-run from scratch converges
/// (every delete is a no-op if the object is already gone).
pub async fn sweep_audit_retention(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    lease: &dyn LeaseCheck,
    tenant: &TenantHash,
) -> Result<AuditRetentionOutcome> {
    let signal = Signal::Audit;
    let shard = QUERY_AUDIT_SHARD;
    let now = clock.now_ns();
    // A record is expired when its newest event is strictly older than this
    // (mirrors `retention::is_expired`, the impossibility floor).
    let expiry_floor = now.saturating_sub(config.audit_retention_window_ns);
    let horizon = config.protection_horizon_ns;

    let prefix = keys::commit_shard_prefix(tenant, signal, shard)?;
    let metas = list_all(store, &prefix).await?;

    let mut outcome = AuditRetentionOutcome::default();
    // Delete candidates by ingest hour, so the version hold covers the hour.
    let mut candidates: BTreeMap<u32, Vec<Candidate>> = BTreeMap::new();
    for meta in metas {
        match keys::partition_bucket_entry(&meta.key) {
            Ok(BucketEntry::CommitRecord(parsed)) => {
                // Every writer onto this shard (`audit_write::write_audit_batch`,
                // the sole place `ingest_hour_bucket` is minted for an audit L0
                // record) sets it to `floor(max_event_ts_ns / NS_PER_HOUR)`
                // exactly, so the key alone lower-bounds the record's newest
                // event without a GET. See `hour_certainly_not_expired`.
                if hour_certainly_not_expired(parsed.ingest_hour_bucket, expiry_floor) {
                    outcome.kept += 1;
                    outcome.gets_skipped_by_hour_prefilter += 1;
                    continue;
                }
                let commit = record::decode(&store.get(&meta.key, GetRange::Full).await?.data)?;
                // The record's key must reconstruct to the key we listed it at
                // (ADR-0010 §7): a corrupted-but-decodable record's own fields,
                // which reconstruct_data_key trusts, must not name a data object
                // outside the bucket this key implies.
                verify_commit_key(&commit, &meta.key)?;
                if !expired_and_past_horizon(
                    commit.max_event_ts_ns,
                    commit.created_unix_ns,
                    expiry_floor,
                    now,
                    horizon,
                ) {
                    outcome.kept += 1;
                    continue;
                }
                let data_key = keys::reconstruct_data_key(&commit)?;
                // Skip the whole record if either object is held: never leave a
                // commit record pointing at a deleted data object, or vice versa.
                if lease.is_protected(&meta.key) || lease.is_protected(&data_key) {
                    outcome.kept += 1;
                    continue;
                }
                candidates
                    .entry(parsed.ingest_hour_bucket)
                    .or_default()
                    .push(Candidate {
                        record_key: meta.key,
                        objects: vec![data_key],
                        compacted: false,
                    });
            }
            Ok(BucketEntry::CompactionRecord(parsed)) => {
                let crec = get_compaction_record(store, &meta.key).await?;
                // The window reads the parts' events, not the record's
                // (recent) compaction time; see the module docs.
                let newest_event = crec.parts.iter().map(|p| p.max_event_ts_ns).max();
                let expired = newest_event.is_some_and(|m| m < expiry_floor);
                if !(expired && now >= crec.created_unix_ns.saturating_add(horizon)) {
                    outcome.kept += 1;
                    continue;
                }
                let mut part_keys = Vec::with_capacity(crec.parts.len());
                for part in &crec.parts {
                    part_keys.push(keys::reconstruct_l1_part_key(&crec, part)?);
                }
                if lease.is_protected(&meta.key) || part_keys.iter().any(|k| lease.is_protected(k))
                {
                    outcome.kept += 1;
                    continue;
                }
                candidates
                    .entry(parsed.ingest_hour_bucket)
                    .or_default()
                    .push(Candidate {
                        record_key: meta.key,
                        objects: part_keys,
                        compacted: true,
                    });
            }
            // The query-audit shard is written only by the audit pipeline (L0
            // records) and compacted by this crate (compaction records + L1
            // parts). A selective-erasure rewrite record (ADR-0064) never
            // targets the audit keyspace, and this shard is never
            // tombstone-retired (it has this age sweep instead), so neither
            // shape is expected here; classify both explicitly and leave them
            // alone rather than fail loud on a shape that is safe to skip.
            Ok(BucketEntry::RewriteRecord(_) | BucketEntry::Tombstone(_)) => {
                outcome.kept += 1;
            }
            Err(KeyError::UnknownBucketEntryShape(k)) => {
                return Err(MaintainError::UnknownBucketEntry(k));
            }
            Err(e) => return Err(MaintainError::Key(e)),
        }
    }

    for (hour, hour_candidates) in candidates {
        let objects: Vec<String> = hour_candidates
            .iter()
            .flat_map(|c| c.objects.iter().cloned())
            .collect();
        let held = held_out_of_window_rlog(store, &objects).await?;
        if !held.is_empty() {
            tracing::warn!(
                tenant = %tenant.to_hex(),
                shard,
                ingest_hour_bucket = hour,
                held_objects = held.len(),
                versions = ?held.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
                "audit retention held an hour: format versions outside this build's reader window"
            );
            outcome.held_out_of_window += held.len();
            outcome.kept += hour_candidates.len();
            continue;
        }
        // Each hour's deletes are one delete batch (#4501): it re-reads the
        // hold set before its first delete and judges each record and the
        // objects it names from that read.
        let mut batch = DeleteBatch::new(lease, tenant, "audit retention hour");
        for candidate in hour_candidates {
            let judged: Vec<&str> = std::iter::once(candidate.record_key.as_str())
                .chain(candidate.objects.iter().map(String::as_str))
                .collect();
            if batch.admit(store, &judged).await != Admit::Delete {
                outcome.kept += 1;
                continue;
            }
            // Record before its objects (mirrors the superseded sweep): a crash
            // between the two leaves record-less data for orphan GC, never a
            // record pointing at a deleted object.
            if !config.dry_run {
                batch.assert_delete(&judged);
                store.delete(&candidate.record_key).await?;
                for key in &candidate.objects {
                    store.delete(key).await?;
                }
            }
            outcome.records_deleted += 1;
            if candidate.compacted {
                outcome.parts_deleted += candidate.objects.len();
            } else {
                outcome.data_deleted += candidate.objects.len();
            }
        }
    }
    Ok(outcome)
}

/// One expired record the pass would delete, with the data object or L1 parts
/// it names.
struct Candidate {
    record_key: String,
    objects: Vec<String>,
    compacted: bool,
}

/// Conservative, GET-free prefilter: true only when the key's
/// `ingest_hour_bucket` alone *proves* an L0 commit record cannot be expired,
/// so the caller may skip fetching and decoding it.
///
/// `audit_write::write_audit_batch` is the only place that mints
/// `ingest_hour_bucket` for a record on this shard, and it sets it to
/// `u32::try_from(max_ts_ns / NS_PER_HOUR)` where `max_ts_ns` is exactly the
/// record's `max_event_ts_ns` (event time is never later than the hour that
/// name derives from -- there is no separate "ingest time" for audit records
/// to diverge against, `created_unix_ns` and `max_event_ts_ns` are the same
/// `now_ns`). Integer floor division gives
/// `ingest_hour_bucket * NS_PER_HOUR <= max_event_ts_ns`, unconditionally, for
/// every record ever written to this shard -- so the bucket's lower edge is a
/// sound (not approximate) lower bound on the record's newest event, and no
/// extra margin is needed on top of it.
///
/// A record is expired when `max_event_ts_ns < expiry_floor` (see
/// [`expired_and_past_horizon`]). If the bucket's lower edge already clears
/// `expiry_floor`, then `max_event_ts_ns >= bucket_start_ns >= expiry_floor`,
/// so the record cannot be expired regardless of where exactly its event
/// falls inside the hour, and regardless of the horizon gate (not-expired
/// alone is enough to keep it). When the bucket's lower edge is still below
/// `expiry_floor`, the record's exact event time could fall on either side,
/// so this returns `false` and the caller must GET, decode, and run the
/// authoritative per-record check.
pub(crate) fn hour_certainly_not_expired(ingest_hour_bucket: u32, expiry_floor: i64) -> bool {
    let bucket_start_ns = i64::from(ingest_hour_bucket).saturating_mul(NS_PER_HOUR);
    bucket_start_ns >= expiry_floor
}

/// A record is a delete candidate when it is expired (its newest event is
/// strictly older than `expiry_floor`) AND past the protection horizon
/// (`now >= created_unix_ns + horizon`). Both gates, both anchored on durable
/// record fields; see the module docs for why each is needed.
pub(crate) fn expired_and_past_horizon(
    max_event_ts_ns: i64,
    created_unix_ns: i64,
    expiry_floor: i64,
    now: i64,
    horizon: i64,
) -> bool {
    let expired = max_event_ts_ns < expiry_floor;
    let past_horizon = now >= created_unix_ns.saturating_add(horizon);
    expired && past_horizon
}

/// GET, decode, and key-verify a compaction record (ADR-0010 §7), matching the
/// discipline `retention.rs` and `sweep.rs` apply to every record they read.
async fn get_compaction_record(
    store: &dyn ObjectStoreBackend,
    key: &str,
) -> Result<CompactionRecord> {
    let got = store.get(key, GetRange::Full).await?;
    let record = record::decode_compaction(got.data.as_ref())
        .map_err(|e| MaintainError::Invariant(format!("compaction record decode failed: {e}")))?;
    keys::verify_compaction_record_key(&record, key)?;
    Ok(record)
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    use ravel_logseg::{LogRecord, Predicate, RlogConfig, RlogReader};
    use ravel_object_store::InstrumentedStore;
    use ravel_object_store::instrument::StoreOp;
    use ravel_object_store::memory::MemoryStore;
    use uuid::Uuid;

    use crate::bucket::Bucket;
    use crate::clock::FixedClock;
    use crate::compact::{CompactionOutcome, compact_bucket};
    use crate::legal_hold::{AUDIT_HOLD_SHARD, LegalHoldCheck, shard_hold_scopes, write_hold_set};
    use crate::query_audit::{QueryStatus, write_query_audit};
    use crate::sweep::NoLeases;

    const NS_PER_HOUR: i64 = 3_600_000_000_000;
    const NS_PER_DAY: i64 = 24 * NS_PER_HOUR;

    fn tenant() -> TenantHash {
        TenantHash([3u8; 16])
    }

    /// Write one query-audit L0 record for `tenant` at `ts_ns` (event time ==
    /// created time, exactly as `write_audit_batch` stamps it), on
    /// [`QUERY_AUDIT_SHARD`].
    async fn seed_audit(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        ts_ns: i64,
        text: &str,
    ) {
        write_query_audit(
            store,
            tenant,
            ts_ns,
            text,
            "sql",
            QueryStatus::Ok,
            ts_ns,
            ts_ns,
        )
        .await
        .expect("write query-audit record");
    }

    /// Number of L0 data objects on the query-audit shard.
    async fn l0_data_count(store: &dyn ObjectStoreBackend, tenant: &TenantHash) -> usize {
        let prefix = format!("t/{}/u/l0/{:04}/", tenant.to_hex(), QUERY_AUDIT_SHARD);
        list_all(store, &prefix).await.unwrap().len()
    }

    /// Number of commit records (L0 + compaction) on the query-audit shard.
    async fn commit_count(store: &dyn ObjectStoreBackend, tenant: &TenantHash) -> usize {
        let prefix = keys::commit_shard_prefix(tenant, Signal::Audit, QUERY_AUDIT_SHARD).unwrap();
        list_all(store, &prefix).await.unwrap().len()
    }

    /// Signal::Audit / QUERY_AUDIT_SHARD records compact through the existing
    /// RLOG machinery, parameterized only by the new signal/shard.
    /// Two L0 audit records in one sealed bucket merge into one L1 part carrying
    /// both records (conservation), proving the codec seam handles Audit.
    #[tokio::test]
    async fn query_audit_records_compact_through_the_existing_machinery() {
        let store = MemoryStore::new();
        let tenant = tenant();
        // Two records in the same ingest hour, so they share one bucket.
        let hour: u32 = 4_000;
        let base = i64::from(hour) * NS_PER_HOUR;
        seed_audit(&store, &tenant, base + 10, "SELECT 1").await;
        seed_audit(&store, &tenant, base + 20, "SELECT 2").await;

        // Two L0 inputs before compaction.
        assert_eq!(l0_data_count(&store, &tenant).await, 2);

        // A clock well past the seal margin for `hour`.
        let now = base + 5 * NS_PER_HOUR;
        let clock = FixedClock::new(now);
        let bucket = Bucket::new(tenant, Signal::Audit, QUERY_AUDIT_SHARD, hour);
        let outcome = compact_bucket(&store, &clock, &CompactorConfig::default(), &bucket)
            .await
            .expect("audit compaction");
        assert!(
            matches!(outcome, CompactionOutcome::Compacted { .. }),
            "the two audit records must compact, got {outcome:?}"
        );

        // The one L1 part carries both records: conservation through the merge.
        let (record, parts) = read_output(&store, &tenant, hour).await;
        assert_eq!(record.level, 1);
        assert_eq!(parts.len(), 1, "a two-record corpus fits one part");
        let rows = decode_rlog(&parts[0]);
        assert_eq!(rows.len(), 2, "both audit records survive compaction");
    }

    /// The merge copies attributes it knows nothing about: a record with a
    /// full receipt, one with an empty receipt and one written before receipts
    /// existed all come out of compaction with every attribute as written.
    #[tokio::test]
    async fn an_older_shape_record_survives_query_audit_compaction_with_receipt_attrs() {
        /// Every attribute of the record with the full receipt, sorted.
        const FULL_NAMES: [&str; 31] = [
            "kind",
            "query.budgets.enforced",
            "query.budgets.exceeded",
            "query.budgets.report",
            "query.budgets.requested",
            "query.cost.basis",
            "query.cost.scan",
            "query.coverage",
            "query.erasure.count",
            "query.erasure.digest",
            "query.language",
            "query.objects.count",
            "query.objects.digest",
            "query.objects.logs.count",
            "query.objects.logs.digest",
            "query.outcome",
            "query.receipt.unknown",
            "query.receipt.version",
            "query.result.digest",
            "query.result.digest.rows",
            "query.result.rows",
            "query.result.state",
            "query.result.unstable",
            "query.status",
            "query.strategy",
            "query.strategy.count_index",
            "query.tenant",
            "query.text",
            "query.window.basis",
            "query.window_end_ns",
            "query.window_start_ns",
        ];
        use crate::audit_write::{AuditWrite, write_audit_object_with_compat};
        use crate::receipt::{
            BudgetFigures, BudgetLimit, ErasureSet, ObjectSet, PhaseCost, QueryReceipt,
            ReceiptCost, ReceiptCoverage, ReceiptOutcome, ReceiptPhase, ReceiptResult,
            ReceiptTable, RequestFigures, ResultDigest, ResultInstability, ResultState,
            TableObjects, WindowBasis,
        };

        let store = MemoryStore::new();
        let tenant = tenant();
        let hour: u32 = 4_000;
        let base = i64::from(hour) * NS_PER_HOUR;
        let objects = ObjectSet::of(["a.rlog", "b.rlog"].into_iter());
        let full = QueryReceipt {
            window_basis: Some(WindowBasis::Request),
            objects: Some(objects),
            tables: Some(vec![TableObjects {
                table: ReceiptTable::Logs,
                objects,
            }]),
            erasure: Some(ErasureSet::of(Some(&[1; 32]), vec![b"p".to_vec()])),
            coverage: Some(ReceiptCoverage::Complete),
            strategy: Some("unclassified"),
            count_index: Some(vec![("covered", 1)]),
            budgets_requested: Some(BudgetFigures {
                bytes: Some(BudgetLimit::Bounded(1)),
                ..BudgetFigures::default()
            }),
            budgets_enforced: Some(BudgetFigures {
                bytes: Some(BudgetLimit::Bounded(1)),
                requests: Some(BudgetLimit::Unlimited),
                segments: Some(BudgetLimit::Bounded(2)),
            }),
            budgets_report: Some(vec![("wireBytes", 3)]),
            budgets_exceeded: Some(Vec::new()),
            cost: Some(ReceiptCost::Phases(vec![PhaseCost {
                phase: ReceiptPhase::Scan,
                figures: RequestFigures::default(),
                retried: 0,
                retried_wire_bytes: 0,
            }])),
            outcome: Some(ReceiptOutcome::Ok),
            result: Some(ReceiptResult {
                state: ResultState::Complete,
                digest: Some(ResultDigest {
                    digest: [9; 32],
                    rows: 4,
                }),
                rows: Some(4),
                unstable: Some(vec![ResultInstability::FloatAggregate]),
            }),
        };
        let mut written = Vec::new();
        for (offset, receipt) in [(10, full), (20, QueryReceipt::default())] {
            written.push(crate::query_audit_event_with_receipt(
                &tenant,
                base + offset,
                "SELECT 1",
                "sql",
                QueryStatus::Ok,
                None,
                base,
                base + offset,
                &receipt,
            ));
        }
        let mut older = written[1].clone();
        older.now_ns = base + 30;
        older
            .attrs
            .retain(|(key, _)| !key.starts_with("query.receipt."));
        written.push(older);
        for event in &written {
            write_audit_object_with_compat(
                &store,
                &tenant,
                AuditWrite {
                    shard: QUERY_AUDIT_SHARD,
                    record_id: Uuid::new_v4(),
                    now_ns: event.now_ns,
                    stream_id: event.stream_id,
                    stream_attrs: event.stream_attrs.clone(),
                    severity_num: event.severity_num,
                    severity_text: event.severity_text.clone(),
                    body: event.body.clone(),
                    attrs: event.attrs.clone(),
                },
                None,
            )
            .await
            .expect("write record");
        }
        assert_eq!(l0_data_count(&store, &tenant).await, 3);

        let clock = FixedClock::new(base + 5 * NS_PER_HOUR);
        let bucket = Bucket::new(tenant, Signal::Audit, QUERY_AUDIT_SHARD, hour);
        let outcome = compact_bucket(&store, &clock, &CompactorConfig::default(), &bucket)
            .await
            .expect("audit compaction");
        assert!(
            matches!(outcome, CompactionOutcome::Compacted { .. }),
            "{outcome:?}"
        );
        let (record, parts) = read_output(&store, &tenant, hour).await;
        assert_eq!(record.level, 1);
        let mut rows: Vec<_> = parts.iter().flat_map(|part| decode_rlog(part)).collect();
        rows.sort_by_key(|row| row.ts_ns);
        assert_eq!(rows.len(), written.len());
        for (row, event) in rows.iter().zip(&written) {
            let mut want = event.attrs.clone();
            want.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(row.ts_ns, event.now_ns);
            assert_eq!(row.attrs, want, "every attribute survives byte for byte");
        }
        let names: Vec<&str> = rows[0].attrs.iter().map(|(key, _)| key.as_str()).collect();
        assert_eq!(names, FULL_NAMES, "the full receipt is what was compacted");
    }

    /// ADR-5255 decision 1, logs only: the query-audit shard compacts through
    /// the RLOG codec, and with `count_index_build` on its output builds no
    /// count index. The report says why, nothing is abandoned, and the
    /// compaction publishes both records.
    #[tokio::test]
    async fn audit_output_builds_no_index() {
        let store = MemoryStore::new();
        let tenant = tenant();
        let hour: u32 = 4_000;
        let base = i64::from(hour) * NS_PER_HOUR;
        seed_audit(&store, &tenant, base + 10, "SELECT 1").await;
        seed_audit(&store, &tenant, base + 20, "SELECT 2").await;
        let clock = FixedClock::new(base + 5 * NS_PER_HOUR);
        let bucket = Bucket::new(tenant, Signal::Audit, QUERY_AUDIT_SHARD, hour);
        let report = crate::CountIndexReport::new();
        let config = CompactorConfig {
            count_index_build: true,
            count_index_report: Some(report.clone()),
            ..CompactorConfig::default()
        };
        let outcome = compact_bucket(&store, &clock, &config, &bucket)
            .await
            .expect("audit compaction");
        assert!(
            matches!(outcome, CompactionOutcome::Compacted { .. }),
            "{outcome:?}"
        );
        assert_eq!(
            report.take_outputs(),
            vec![crate::CountIndexResult::NotBuilt {
                reason: crate::NOT_BUILT_SIGNAL
            }]
        );
        assert_eq!(report.count_index_abandoned(), 0);
        let (_, parts) = read_output(&store, &tenant, hour).await;
        assert_eq!(parts.len(), 1);
        assert_eq!(decode_rlog(&parts[0]).len(), 2);
    }

    /// Compaction is refused on the legal-hold shard (shard 0): the fold reads
    /// L0 records only, so compacting them would silently drop holds. This pins
    /// the guard in `compact_bucket`.
    #[tokio::test]
    async fn compaction_refused_on_legal_hold_shard() {
        let store = MemoryStore::new();
        let tenant = tenant();
        let clock = FixedClock::new(1_000 * NS_PER_HOUR);
        let bucket = Bucket::new(tenant, Signal::Audit, AUDIT_HOLD_SHARD, 5);
        // An empty bucket is `BelowMinInputs` before the codec dispatch, so seed
        // two hold records to reach the signal/shard dispatch and hit the guard.
        write_hold_set(
            &store,
            &tenant,
            Uuid::from_u128(1),
            5 * NS_PER_HOUR,
            "t/x/",
            "r",
        )
        .await
        .expect("hold 1");
        write_hold_set(
            &store,
            &tenant,
            Uuid::from_u128(2),
            5 * NS_PER_HOUR + 1,
            "t/y/",
            "r",
        )
        .await
        .expect("hold 2");
        let err = compact_bucket(&store, &clock, &CompactorConfig::default(), &bucket)
            .await
            .expect_err("legal-hold shard must never compact");
        assert!(matches!(err, MaintainError::Invariant(_)), "got {err:?}");
    }

    /// An expired query-audit record (past the 90-day window and past the
    /// horizon) is swept; one still inside the window is not.
    #[tokio::test]
    async fn expired_record_swept_recent_kept() {
        let store = MemoryStore::new();
        let tenant = tenant();
        let now = 400 * NS_PER_DAY;
        let clock = FixedClock::new(now);
        let config = CompactorConfig::default(); // 90-day window

        // Expired: 100 days old (past the 90-day window; created == event, so
        // also far past the 25h horizon).
        seed_audit(&store, &tenant, now - 100 * NS_PER_DAY, "old query").await;
        // Recent: 10 days old, well inside the window.
        seed_audit(&store, &tenant, now - 10 * NS_PER_DAY, "recent query").await;

        assert_eq!(l0_data_count(&store, &tenant).await, 2);

        let outcome = sweep_audit_retention(&store, &clock, &config, &NoLeases, &tenant)
            .await
            .expect("sweep");
        assert_eq!(outcome.records_deleted, 1, "only the expired record");
        assert_eq!(outcome.data_deleted, 1);
        assert_eq!(outcome.kept, 1, "the in-window record is kept");

        assert_eq!(
            l0_data_count(&store, &tenant).await,
            1,
            "the expired record's data object is gone; the recent one remains"
        );
        assert_eq!(commit_count(&store, &tenant).await, 1);
    }

    /// On a shard with many hours of retained-but-unexpired audit records,
    /// the sweep must not GET or decode any of them -- the key's
    /// `ingest_hour_bucket` alone proves every one of them is still within
    /// the 90-day window. Before the fix, `sweep_audit_retention` GET'd and
    /// decoded every commit record to read `max_event_ts_ns`; this asserts
    /// the GET counter directly, not just the (unchanged) outcome, so a
    /// regression that starts GETting again fails here even though every
    /// other assertion in this file would still pass.
    #[tokio::test]
    async fn hour_prefilter_skips_every_get_when_all_records_are_within_window() {
        let store = InstrumentedStore::new(MemoryStore::new());
        let tenant = tenant();
        const NUM_HOURS: i64 = 60;
        let now_hour = 5_000i64;
        let now = now_hour * NS_PER_HOUR;
        let config = CompactorConfig::default(); // 90-day window >> 60h spread

        // 60 records, one per hour, all recent (well within the window).
        for i in 0..NUM_HOURS {
            let ts = (now_hour - 1 - i) * NS_PER_HOUR + 1;
            seed_audit(&store, &tenant, ts, &format!("query {i}")).await;
        }
        assert_eq!(commit_count(&store, &tenant).await, NUM_HOURS as usize);

        let gets_before = store.metrics().snapshot().op(StoreOp::Get).calls;
        let clock = FixedClock::new(now);
        let outcome = sweep_audit_retention(&store, &clock, &config, &NoLeases, &tenant)
            .await
            .expect("sweep");
        let gets_after = store.metrics().snapshot().op(StoreOp::Get).calls;

        assert_eq!(
            gets_after - gets_before,
            0,
            "the hour prefilter must clear every record without a single GET"
        );
        assert_eq!(outcome.kept, NUM_HOURS as usize);
        assert_eq!(outcome.gets_skipped_by_hour_prefilter, NUM_HOURS as usize);
        assert_eq!(outcome.records_deleted, 0);
    }

    /// GET volume must scale with the number of records whose hour could
    /// plausibly hold expired data, not with the total record count. 50
    /// recent (unexpired) records plus 3 genuinely-expired records (past
    /// both the window and the horizon) must cost exactly 3 GETs, and the 3
    /// expired records must still be swept -- exact retention semantics are
    /// preserved, the prefilter only removes wasted GETs.
    #[tokio::test]
    async fn hour_prefilter_get_count_bounded_by_expired_hours_not_total_records() {
        let store = InstrumentedStore::new(MemoryStore::new());
        let tenant = tenant();
        let now_hour = 5_000i64;
        let now = now_hour * NS_PER_HOUR;
        let config = CompactorConfig::default(); // 90-day window (2160h)

        const RECENT: i64 = 50;
        for i in 0..RECENT {
            let ts = (now_hour - 1 - i) * NS_PER_HOUR + 1;
            seed_audit(&store, &tenant, ts, &format!("recent {i}")).await;
        }

        const EXPIRED: i64 = 3;
        // 2200h ago: past the 2160h (90-day) window and far past the 25h
        // horizon, in three distinct hours so each needs its own GET.
        for i in 0..EXPIRED {
            let ts = (now_hour - 2_200 - i) * NS_PER_HOUR + 1;
            seed_audit(&store, &tenant, ts, &format!("expired {i}")).await;
        }
        assert_eq!(
            commit_count(&store, &tenant).await,
            (RECENT + EXPIRED) as usize
        );

        let gets_before = store.metrics().snapshot().op(StoreOp::Get).calls;
        let clock = FixedClock::new(now);
        let outcome = sweep_audit_retention(&store, &clock, &config, &NoLeases, &tenant)
            .await
            .expect("sweep");
        let gets_after = store.metrics().snapshot().op(StoreOp::Get).calls;

        // One record GET per expired-hour record, plus the version hold's one
        // suffix GET per data object the pass deletes.
        assert_eq!(
            gets_after - gets_before,
            2 * EXPIRED as u64,
            "GET count must follow the boundary/expired-hour records, not all {} records",
            RECENT + EXPIRED
        );
        assert_eq!(outcome.kept, RECENT as usize);
        assert_eq!(outcome.gets_skipped_by_hour_prefilter, RECENT as usize);
        assert_eq!(
            outcome.records_deleted, EXPIRED as usize,
            "every genuinely expired record is still swept"
        );
    }

    /// A record whose hour straddles `expiry_floor` (the hour's start is
    /// before the floor, so the prefilter cannot clear it, but the record's
    /// own timestamp may fall on either side) must be resolved by the
    /// authoritative GET+decode check, never by the hour alone. Two
    /// records share one ambiguous hour: one just past `expiry_floor` (not
    /// expired, must be kept) and one just before it (expired, must be
    /// swept). Both must cost a GET; neither may be decided by the prefilter.
    #[tokio::test]
    async fn hour_prefilter_boundary_hour_defers_to_authoritative_get_check() {
        let store = InstrumentedStore::new(MemoryStore::new());
        let tenant = tenant();
        let now_hour = 5_000i64;
        let now = now_hour * NS_PER_HOUR;

        // A window that puts `expiry_floor` 30 minutes into hour (now_hour -
        // 10), not on an hour boundary, so both records below land in the
        // same `ingest_hour_bucket` as each other and as the floor. The
        // horizon is zeroed out so it cannot mask the window boundary this
        // test is about: both records are only ~10h old, well under the
        // default 25h horizon, which would otherwise spare the expired one
        // regardless of the window check under test here.
        let config = CompactorConfig {
            audit_retention_window_ns: 10 * NS_PER_HOUR - 30 * 60_000_000_000,
            protection_horizon_ns: 0,
            ..CompactorConfig::default()
        };
        let expiry_floor = now.saturating_sub(config.audit_retention_window_ns);

        let ts_kept = expiry_floor + 1_000; // not expired, same hour
        let ts_deleted = expiry_floor - 1_000; // expired, same hour
        assert_eq!(
            ts_kept / NS_PER_HOUR,
            ts_deleted / NS_PER_HOUR,
            "both timestamps must land in the same ingest_hour_bucket for this to test the boundary"
        );

        seed_audit(&store, &tenant, ts_kept, "boundary kept").await;
        seed_audit(&store, &tenant, ts_deleted, "boundary deleted").await;

        let gets_before = store.metrics().snapshot().op(StoreOp::Get).calls;
        let clock = FixedClock::new(now);
        let outcome = sweep_audit_retention(&store, &clock, &config, &NoLeases, &tenant)
            .await
            .expect("sweep");
        let gets_after = store.metrics().snapshot().op(StoreOp::Get).calls;

        // Both record GETs, plus the version hold's suffix GET of the one data
        // object the pass deletes.
        assert_eq!(
            gets_after - gets_before,
            3,
            "the ambiguous hour cannot be cleared by the prefilter; both records need a GET"
        );
        assert_eq!(
            outcome.gets_skipped_by_hour_prefilter, 0,
            "the boundary hour must never be decided by the prefilter alone"
        );
        assert_eq!(
            outcome.kept, 1,
            "the not-yet-expired boundary record survives"
        );
        assert_eq!(
            outcome.records_deleted, 1,
            "the genuinely expired boundary record is still swept"
        );
    }

    /// The horizon gate is real: a record whose events are past the window but
    /// whose object was written recently (a compaction record's recent
    /// `created_unix_ns`) is spared until the horizon elapses. Exercised on the
    /// L1 path, where `created_unix_ns` (compaction time) and the parts'
    /// `max_event_ts_ns` (original events) diverge.
    #[tokio::test]
    async fn just_compacted_old_records_spared_by_horizon() {
        let store = MemoryStore::new();
        let tenant = tenant();
        // Two audit records whose events are ~100 days before the compaction,
        // in one hour bucket.
        let hour: u32 = 4_000;
        let base = i64::from(hour) * NS_PER_HOUR;
        seed_audit(&store, &tenant, base + 10, "old a").await;
        seed_audit(&store, &tenant, base + 20, "old b").await;

        // Compact "now" == far after the events (so the compaction record's
        // created_unix_ns is this recent time).
        let compact_now = base + 100 * NS_PER_DAY;
        let clock = FixedClock::new(compact_now);
        let config = CompactorConfig::default();
        let bucket = Bucket::new(tenant, Signal::Audit, QUERY_AUDIT_SHARD, hour);
        compact_bucket(&store, &clock, &config, &bucket)
            .await
            .expect("compact");

        // Sweep at a time only just past the compaction: the events are far past
        // the 90-day window, but the compaction record is younger than the 25h
        // horizon, so its L1 parts must be spared.
        let sweep_now = compact_now + NS_PER_HOUR; // < protection horizon (25h)
        let sweep_clock = FixedClock::new(sweep_now);
        let outcome = sweep_audit_retention(&store, &sweep_clock, &config, &NoLeases, &tenant)
            .await
            .expect("sweep");
        assert_eq!(
            outcome.parts_deleted, 0,
            "a just-compacted record's parts are spared by the horizon despite old events"
        );

        // Well past the horizon: now the compaction record and its parts are
        // both expired and past the horizon, so they are swept.
        let later = compact_now + 2 * NS_PER_DAY;
        let later_clock = FixedClock::new(later);
        let outcome = sweep_audit_retention(&store, &later_clock, &config, &NoLeases, &tenant)
            .await
            .expect("sweep");
        assert!(
            outcome.records_deleted >= 1 && outcome.parts_deleted >= 1,
            "past the horizon the compaction record and its parts are swept, got {outcome:?}"
        );
    }

    /// The legal-hold shard (shard 0) is excluded from the delete path forever.
    /// An old hold record on shard 0 survives a sweep that would
    /// have deleted it by age if the sweep ever reached shard 0.
    #[tokio::test]
    async fn legal_hold_shard_zero_survives_the_sweep() {
        let store = MemoryStore::new();
        let tenant = tenant();
        let now = 400 * NS_PER_DAY;

        // A hold record on shard 0, timestamped 200 days ago -- old enough that
        // a shard-agnostic age sweep would delete it.
        write_hold_set(
            &store,
            &tenant,
            Uuid::from_u128(9),
            now - 200 * NS_PER_DAY,
            "t/held/",
            "hold",
        )
        .await
        .expect("set hold");

        let hold_prefix =
            keys::commit_shard_prefix(&tenant, Signal::Audit, AUDIT_HOLD_SHARD).unwrap();
        let before = list_all(&store, &hold_prefix).await.unwrap().len();
        assert_eq!(before, 1, "one hold commit record on shard 0");

        let clock = FixedClock::new(now);
        let outcome = sweep_audit_retention(
            &store,
            &clock,
            &CompactorConfig::default(),
            &NoLeases,
            &tenant,
        )
        .await
        .expect("sweep");
        assert_eq!(
            outcome,
            AuditRetentionOutcome::default(),
            "the sweep touches nothing: shard 0 is not even listed"
        );
        assert_eq!(
            list_all(&store, &hold_prefix).await.unwrap().len(),
            before,
            "the legal-hold shard-0 record must survive the query-audit sweep"
        );
    }

    /// The hold over the query-audit shard, written on all three prefixes.
    async fn hold_query_audit_shard(store: &dyn ObjectStoreBackend, tenant: &TenantHash, ts: i64) {
        let scopes = shard_hold_scopes(tenant, Signal::Audit, QUERY_AUDIT_SHARD).unwrap();
        for (i, scope) in scopes.iter().enumerate() {
            write_hold_set(
                store,
                tenant,
                Uuid::from_u128(0x4501 + i as u128),
                ts,
                scope,
                "mid-pass",
            )
            .await
            .expect("set hold on scope");
        }
    }

    /// A hold written after the pass's snapshot is honored by the hour's
    /// delete batch: both expired records are kept.
    #[tokio::test]
    async fn a_hold_placed_after_the_snapshot_stops_the_audit_retention_batch() {
        let tenant = tenant();
        let now = 400 * NS_PER_DAY;
        let clock = FixedClock::new(now);
        let config = CompactorConfig::default();
        let old_ts = now - 200 * NS_PER_DAY;
        let store = MemoryStore::new();
        seed_audit(&store, &tenant, old_ts, "first").await;
        seed_audit(&store, &tenant, old_ts + 1, "second").await;
        let snapshot = LegalHoldCheck::refresh(&store, &tenant)
            .await
            .expect("refresh");
        assert!(snapshot.is_empty());
        hold_query_audit_shard(&store, &tenant, old_ts).await;

        let outcome = sweep_audit_retention(&store, &clock, &config, &snapshot, &tenant)
            .await
            .expect("sweep");
        assert_eq!(
            (outcome.records_deleted, outcome.data_deleted, outcome.kept),
            (0, 0, 2)
        );
        assert_eq!(l0_data_count(&store, &tenant).await, 2);
    }

    /// Two expired hours are two delete batches. A hold written while the
    /// first hour's first delete is in flight is honored by the second hour,
    /// whose re-read comes after it; the first hour, which read before it, is
    /// deleted. A pass that re-read once would delete both hours.
    #[tokio::test]
    async fn a_hold_written_between_two_audit_hours_holds_the_second() {
        use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op};

        let tenant = tenant();
        let now = 400 * NS_PER_DAY;
        let clock = FixedClock::new(now);
        let config = CompactorConfig::default();
        let old_ts = now - 200 * NS_PER_DAY;
        let store = FaultStore::new(MemoryStore::new(), FaultPlan::empty());
        seed_audit(store.inner(), &tenant, old_ts, "first hour").await;
        seed_audit(
            store.inner(),
            &tenant,
            old_ts + 2 * NS_PER_HOUR,
            "second hour",
        )
        .await;
        let snapshot = LegalHoldCheck::refresh(store.inner(), &tenant)
            .await
            .expect("refresh");
        let gate = store.hold(Op::Delete, None, Occurrence::Nth(1));

        let driver = async {
            gate.wait_until_held(1).await;
            let held = gate.held_details();
            hold_query_audit_shard(store.inner(), &tenant, old_ts).await;
            gate.release(held[0].0);
        };
        let (outcome, ()) = tokio::join!(
            sweep_audit_retention(&store, &clock, &config, &snapshot, &tenant),
            driver
        );
        let outcome = outcome.expect("sweep");
        assert_eq!(
            (outcome.records_deleted, outcome.data_deleted, outcome.kept),
            (1, 1, 1),
            "the first hour is deleted, the second is held"
        );
        assert_eq!(l0_data_count(store.inner(), &tenant).await, 1);
    }

    /// LegalHoldCheck genuinely gates the new sweep. A held
    /// query-audit record past its retention window is NOT deleted; the same
    /// record with no hold IS deleted (the control), so the assertion is not
    /// vacuous.
    #[tokio::test]
    async fn legal_hold_gates_the_audit_retention_sweep() {
        let tenant = tenant();
        let now = 400 * NS_PER_DAY;
        let clock = FixedClock::new(now);
        let config = CompactorConfig::default();
        let old_ts = now - 200 * NS_PER_DAY;

        // Control: with no hold, an old record is swept.
        {
            let store = MemoryStore::new();
            seed_audit(&store, &tenant, old_ts, "held query").await;
            let outcome = sweep_audit_retention(&store, &clock, &config, &NoLeases, &tenant)
                .await
                .expect("control sweep");
            assert_eq!(outcome.records_deleted, 1, "control: no hold, record swept");
            assert_eq!(l0_data_count(&store, &tenant).await, 0);
        }

        // With a legal hold over the query-audit shard, the same old record
        // survives. The hold is set on all three of the shard's key prefixes
        // (shard_hold_scopes), refreshed into a LegalHoldCheck snapshot, and
        // passed as the sweep's LeaseCheck.
        {
            let store = MemoryStore::new();
            seed_audit(&store, &tenant, old_ts, "held query").await;
            let scopes = shard_hold_scopes(&tenant, Signal::Audit, QUERY_AUDIT_SHARD).unwrap();
            for (i, scope) in scopes.iter().enumerate() {
                write_hold_set(
                    &store,
                    &tenant,
                    Uuid::from_u128(100 + i as u128),
                    old_ts,
                    scope,
                    "audit hold",
                )
                .await
                .expect("set hold on scope");
            }
            let hold = LegalHoldCheck::refresh(&store, &tenant)
                .await
                .expect("refresh");
            assert!(!hold.is_empty(), "the hold must be active");

            let outcome = sweep_audit_retention(&store, &clock, &config, &hold, &tenant)
                .await
                .expect("held sweep");
            assert_eq!(
                outcome.records_deleted, 0,
                "a held query-audit record past its window must not be deleted"
            );
            assert_eq!(
                outcome.kept, 1,
                "the held record is counted kept, not deleted"
            );
            assert_eq!(
                l0_data_count(&store, &tenant).await,
                1,
                "the held record's data object must survive"
            );
        }
    }

    /// Every L0 data object key on the query-audit shard.
    async fn l0_data_keys(store: &dyn ObjectStoreBackend, tenant: &TenantHash) -> Vec<String> {
        let prefix = format!("t/{}/u/l0/{:04}/", tenant.to_hex(), QUERY_AUDIT_SHARD);
        list_all(store, &prefix)
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.key)
            .collect()
    }

    /// Rewrite one stored RLOG object's trailer bytes with `edit`.
    async fn edit_trailer(store: &dyn ObjectStoreBackend, key: &str, edit: impl Fn(&mut [u8])) {
        let mut bytes = store
            .get(key, GetRange::Full)
            .await
            .expect("object present")
            .data
            .to_vec();
        let at = bytes.len() - ravel_logseg::footer::TRAILER_LEN;
        edit(&mut bytes[at..]);
        store
            .put(key, bytes::Bytes::from(bytes), Default::default())
            .await
            .expect("overwrite");
    }

    /// ADR-4233 decision 4, H7: an expired audit object whose trailer version
    /// is outside this build's reader window holds its whole ingest hour,
    /// including the in-window object beside it, and the hour after it is
    /// still swept. Hour A holds two expired objects, one of them out of
    /// window; hour B holds one expired, readable object.
    #[tokio::test]
    async fn unreadable_version_audit_object_is_held() {
        let store = MemoryStore::new();
        let tenant = tenant();
        let now = 400 * NS_PER_DAY;
        let clock = FixedClock::new(now);
        let config = CompactorConfig::default();
        let hour_a = now - 100 * NS_PER_DAY;
        seed_audit(&store, &tenant, hour_a, "held query").await;
        let held_key = l0_data_keys(&store, &tenant).await.remove(0);
        seed_audit(&store, &tenant, hour_a + 10, "held neighbour").await;
        seed_audit(&store, &tenant, hour_a + 5 * NS_PER_HOUR, "swept query").await;
        let version = ravel_logseg::footer::SUPPORTED_VERSIONS.newest() + 1;
        edit_trailer(&store, &held_key, |trailer| {
            trailer[8..10].copy_from_slice(&version.to_le_bytes());
        })
        .await;
        let before = crate::retention::held_out_of_window_objects_total();

        let outcome = sweep_audit_retention(&store, &clock, &config, &NoLeases, &tenant)
            .await
            .expect("sweep");

        assert_eq!(outcome.held_out_of_window, 1, "{outcome:?}");
        assert_eq!(
            outcome.kept, 2,
            "both records of the held hour: {outcome:?}"
        );
        assert_eq!(outcome.records_deleted, 1, "hour B is swept: {outcome:?}");
        assert_eq!(outcome.data_deleted, 1, "{outcome:?}");
        let remaining = l0_data_keys(&store, &tenant).await;
        assert_eq!(remaining.len(), 2, "hour A's objects stay: {remaining:?}");
        assert!(remaining.contains(&held_key), "{remaining:?}");
        assert_eq!(commit_count(&store, &tenant).await, 2);
        assert!(
            crate::retention::held_out_of_window_objects_total() > before,
            "the hold counter moved"
        );
    }

    /// Seed one expired audit transition whose data object is a real `.rlog`
    /// object carrying a POSTINGS section, bumped above the read set when
    /// `bump` is set. Unlike [`seed_audit`] this writes the commit record by
    /// hand so the data object can be an arbitrary RLOG body, which the
    /// query-audit writer never emits with nested sections.
    async fn seed_audit_rlog(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        seq: u64,
        ts_ns: i64,
        bump: bool,
    ) -> String {
        use ravel_commit::record::NewCommitRecord;

        let bytes = bytes::Bytes::from(crate::compat_certify::rlog_object_with_sections(bump));
        let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
        let hour = u32::try_from(ts_ns.div_euclid(NS_PER_HOUR)).expect("hour");
        let commit = record::build(NewCommitRecord {
            tenant_hash: *tenant,
            signal: Signal::Audit,
            shard: QUERY_AUDIT_SHARD,
            writer_id: Uuid::from_u128(u128::from(seq)),
            writer_epoch: 1,
            writer_seq: seq,
            object_size: bytes.len() as u64,
            content_hash,
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: ts_ns,
            max_event_ts_ns: ts_ns,
            min_ingest_ts_ns: ts_ns,
            max_ingest_ts_ns: ts_ns,
            segment_format_version: u32::from(ravel_logseg::footer::WriteVersion::CURRENT.number()),
            created_unix_ns: ts_ns,
            ingest_hour_bucket: hour,
        })
        .expect("build audit commit record");
        let data_key = keys::reconstruct_data_key(&commit).expect("data key");
        store
            .put(&data_key, bytes, Default::default())
            .await
            .expect("put audit data object");
        let commit_key = keys::commit_key_for_record(&commit).expect("commit key");
        store
            .put(&commit_key, record::encode(&commit), Default::default())
            .await
            .expect("put audit commit record");
        data_key
    }

    /// Whether `key` is present; any store error other than `NotFound` is a
    /// harness failure, not absence.
    async fn exists(store: &dyn ObjectStoreBackend, key: &str) -> bool {
        match store.head(key).await {
            Ok(_) => true,
            Err(ravel_object_store::StoreError::NotFound) => false,
            Err(e) => panic!("head({key}) failed: {e}"),
        }
    }

    /// ADR-4233 decision 4, hazard H5: an expired audit object whose trailer
    /// version is in window but whose nested POSTINGS section is at a grammar
    /// version this build cannot read is held, not deleted. A build that read
    /// only the trailer would delete it. The readable control in the hour after
    /// it is swept normally, proving the hold is section-specific.
    #[tokio::test]
    async fn unreadable_section_version_audit_object_is_held() {
        let store = MemoryStore::new();
        let tenant = tenant();
        let now = 400 * NS_PER_DAY;
        let clock = FixedClock::new(now);
        let config = CompactorConfig::default();
        let held_key = seed_audit_rlog(&store, &tenant, 1, now - 100 * NS_PER_DAY, true).await;
        let swept_key = seed_audit_rlog(
            &store,
            &tenant,
            2,
            now - 100 * NS_PER_DAY + 5 * NS_PER_HOUR,
            false,
        )
        .await;

        let outcome = sweep_audit_retention(&store, &clock, &config, &NoLeases, &tenant)
            .await
            .expect("sweep");

        assert_eq!(outcome.held_out_of_window, 1, "{outcome:?}");
        assert_eq!(outcome.records_deleted, 1, "the readable hour is swept");
        assert!(exists(&store, &held_key).await, "the held object stays");
        assert!(
            !exists(&store, &swept_key).await,
            "the readable object goes"
        );
    }

    /// A corrupt expired audit object is not a version hold: it is deleted as
    /// before.
    #[tokio::test]
    async fn corrupt_audit_object_is_still_deleted() {
        let store = MemoryStore::new();
        let tenant = tenant();
        let now = 400 * NS_PER_DAY;
        let clock = FixedClock::new(now);
        let config = CompactorConfig::default();
        seed_audit(&store, &tenant, now - 100 * NS_PER_DAY, "corrupt query").await;
        let key = l0_data_keys(&store, &tenant).await.remove(0);
        edit_trailer(&store, &key, |trailer| {
            let last = trailer.len() - 1;
            trailer[last] ^= 0xFF;
        })
        .await;

        let outcome = sweep_audit_retention(&store, &clock, &config, &NoLeases, &tenant)
            .await
            .expect("sweep");

        assert_eq!(outcome.held_out_of_window, 0, "{outcome:?}");
        assert_eq!(outcome.records_deleted, 1, "{outcome:?}");
        assert_eq!(outcome.data_deleted, 1, "{outcome:?}");
        assert_eq!(l0_data_count(&store, &tenant).await, 0);
        assert_eq!(commit_count(&store, &tenant).await, 0);
    }

    // --- helpers ------------------------------------------------------------

    /// The single compaction record in the query-audit bucket plus every L1
    /// part it names.
    async fn read_output(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        hour: u32,
    ) -> (CompactionRecord, Vec<bytes::Bytes>) {
        let prefix =
            keys::commit_shard_hour_prefix(tenant, Signal::Audit, QUERY_AUDIT_SHARD, hour).unwrap();
        let metas = list_all(store, &prefix).await.unwrap();
        let mut rec_keys: Vec<String> = metas
            .into_iter()
            .map(|m| m.key)
            .filter(|k| {
                matches!(
                    keys::partition_bucket_entry(k),
                    Ok(BucketEntry::CompactionRecord(_))
                )
            })
            .collect();
        rec_keys.sort();
        assert_eq!(rec_keys.len(), 1, "exactly one compaction record");
        let got = store.get(&rec_keys[0], GetRange::Full).await.unwrap();
        let record = CompactionRecord::decode(got.data.as_ref()).unwrap();
        let mut parts = Vec::new();
        for p in &record.parts {
            let key = keys::reconstruct_l1_part_key(&record, p).unwrap();
            parts.push(store.get(&key, GetRange::Full).await.unwrap().data);
        }
        (record, parts)
    }

    /// Decode every record of an RLOG object (no predicate).
    fn decode_rlog(bytes: &[u8]) -> Vec<LogRecord> {
        let reader = RlogReader::new(bytes, &RlogConfig::default()).expect("open rlog");
        let (rows, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
        rows
    }
}
