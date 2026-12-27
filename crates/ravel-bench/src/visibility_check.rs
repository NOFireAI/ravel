//! The harness's read-your-write check of a strict receipt, at two
//! granularities (ADR-5559 decision 5).
//!
//! Every commit token of a strict receipt has to resolve to its segment. A
//! caller can ask the catalog once per token or once for the whole receipt,
//! and `bench_report` does both, so the two can be compared on one run. The
//! ingest and end-to-end benches ask once per token. Each
//! [`VisibilityChecker`] has a catalog and a request counter of its own; the
//! calls still pass through the store it is given, so they also count there,
//! under the task that store's handle is tagged with.
//!
//! The checks run between acknowledgements, so a bench that reads its clock
//! after them charges them to ingest. [`AckTiming`] is how the three benches
//! keep them out of the accepted-points rate.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use ravel_catalog::{Catalog, CatalogConfig, CatalogError};
use ravel_object_store::{InstrumentedStore, ObjectStoreBackend, StoreMetrics};
use ravel_types::{CommitToken, Signal, TenantHash, TimeRange};
use serde::{Deserialize, Serialize};

/// How many of a receipt's tokens one resolve asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Granularity {
    PerToken,
    PerReceipt,
}

impl Granularity {
    pub fn name(self) -> &'static str {
        match self {
            Granularity::PerToken => "per-token",
            Granularity::PerReceipt => "per-receipt",
        }
    }

    fn tokens_per_resolve(self, receipt_tokens: usize) -> usize {
        match self {
            Granularity::PerToken => 1,
            Granularity::PerReceipt => receipt_tokens.max(1),
        }
    }
}

/// The requests of one group of harness resolves, counted by their own
/// [`InstrumentedStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolveRequests {
    /// Catalog resolves issued.
    pub resolves: u64,
    /// Completed LIST-family calls of those resolves.
    pub list_calls: u64,
    /// Completed GET calls of those resolves.
    pub get_calls: u64,
}

/// An acknowledged token that a check could not see.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Miss {
    pub granularity: Granularity,
    pub token: CommitToken,
    pub reason: String,
}

/// A run in which at least one acknowledged token was not visible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingVisibility {
    /// Every miss of every check; never empty.
    pub misses: Vec<Miss>,
}

impl MissingVisibility {
    pub fn count(&self, granularity: Granularity) -> usize {
        self.misses
            .iter()
            .filter(|miss| miss.granularity == granularity)
            .count()
    }
}

impl fmt::Display for MissingVisibility {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "acknowledged tokens not visible: {} by the per-token check, {} by the per-receipt \
             check",
            self.count(Granularity::PerToken),
            self.count(Granularity::PerReceipt)
        )?;
        if let Some(first) = self.misses.first() {
            write!(
                f,
                "; first: {} check, shard {} seq {}: {}",
                first.granularity.name(),
                first.token.shard,
                first.token.seq,
                first.reason
            )?;
        }
        Ok(())
    }
}

impl std::error::Error for MissingVisibility {}

/// A catalog whose requests are counted on their own, for one group of harness
/// resolves.
pub struct CountedCatalog {
    catalog: Catalog,
    metrics: Arc<StoreMetrics>,
    resolves: AtomicU64,
}

impl CountedCatalog {
    pub fn new(
        store: Arc<dyn ObjectStoreBackend>,
        config: CatalogConfig,
    ) -> Result<Self, CatalogError> {
        let counted = Arc::new(InstrumentedStore::new(store));
        let metrics = counted.metrics();
        Ok(CountedCatalog {
            catalog: Catalog::new(counted, config)?,
            metrics,
            resolves: AtomicU64::new(0),
        })
    }

    /// [`Catalog::resolve`], counted.
    pub async fn resolve(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
    ) -> Result<ravel_catalog::Snapshot, CatalogError> {
        self.resolves.fetch_add(1, Ordering::Relaxed);
        self.catalog
            .resolve(tenant, signal, range, min_tokens, now_ns)
            .await
    }

    pub fn requests(&self) -> ResolveRequests {
        let snapshot = self.metrics.snapshot();
        ResolveRequests {
            resolves: self.resolves.load(Ordering::Relaxed),
            list_calls: snapshot.list_calls(),
            get_calls: snapshot.get.calls,
        }
    }
}

/// Checks receipts at one [`Granularity`] and keeps every miss.
pub struct VisibilityChecker {
    granularity: Granularity,
    catalog: CountedCatalog,
    misses: Mutex<Vec<Miss>>,
}

impl VisibilityChecker {
    pub fn new(
        granularity: Granularity,
        store: Arc<dyn ObjectStoreBackend>,
        config: CatalogConfig,
    ) -> Result<Self, CatalogError> {
        Ok(VisibilityChecker {
            granularity,
            catalog: CountedCatalog::new(store, config)?,
            misses: Mutex::new(Vec::new()),
        })
    }

    /// Resolves `tokens`, the tokens of one receipt, as of `now_ns` and returns
    /// the data-object keys that serve them. A token whose resolve fails, or
    /// whose segment is not in the snapshot, is a miss.
    pub async fn check(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        tokens: &[CommitToken],
        now_ns: i64,
    ) -> Vec<String> {
        let range = TimeRange {
            start_ns: now_ns,
            end_ns: now_ns,
        };
        let mut keys = Vec::with_capacity(tokens.len());
        for asked in tokens.chunks(self.granularity.tokens_per_resolve(tokens.len())) {
            match self
                .catalog
                .resolve(tenant, signal, range, asked, now_ns)
                .await
            {
                Ok(snapshot) => {
                    for token in asked {
                        let segment = snapshot.segments.iter().find(|segment| {
                            segment.shard == token.shard
                                && segment.writer_id == token.writer_id
                                && segment.writer_epoch == token.epoch
                                && segment.writer_seq == token.seq
                        });
                        match segment {
                            Some(segment) => keys.push(segment.data_object_key.clone()),
                            None => self.miss(token, "its segment is not in the snapshot"),
                        }
                    }
                }
                Err(err) => {
                    let reason = format!("resolve failed: {err}");
                    for token in asked {
                        self.miss(token, &reason);
                    }
                }
            }
        }
        keys
    }

    fn miss(&self, token: &CommitToken, reason: &str) {
        self.lock_misses().push(Miss {
            granularity: self.granularity,
            token: token.clone(),
            reason: reason.to_string(),
        });
    }

    fn lock_misses(&self) -> MutexGuard<'_, Vec<Miss>> {
        self.misses.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The catalog the checks resolve through, record cache included.
    pub fn catalog(&self) -> &CountedCatalog {
        &self.catalog
    }

    pub fn misses(&self) -> Vec<Miss> {
        self.lock_misses().clone()
    }

    pub fn requests(&self) -> ResolveRequests {
        self.catalog.requests()
    }
}

/// `Err` with every miss when any of `checkers` has one.
pub fn require_visible(checkers: &[&VisibilityChecker]) -> Result<(), MissingVisibility> {
    let misses: Vec<Miss> = checkers
        .iter()
        .flat_map(|checker| checker.misses())
        .collect();
    if misses.is_empty() {
        Ok(())
    } else {
        Err(MissingVisibility { misses })
    }
}

/// A strict write the router accepted.
#[derive(Debug, Clone, Copy)]
pub struct AcceptedBatch {
    pub points: u64,
    /// Commit tokens of its receipt.
    pub tokens: u64,
    /// When the write returned, before any check of its receipt.
    pub acked_at: Instant,
    /// When the last check of its receipt finished. `None` when the run
    /// checks nothing.
    pub checked_at: Option<Instant>,
}

/// The accepted-points rate of a run and the two times around its last
/// acknowledgement.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AckTiming {
    pub accepted_points: u64,
    /// From the start of dispatch to the last acknowledgement. `None` when no
    /// batch was accepted.
    pub time_to_last_ack_secs: Option<f64>,
    /// From the last acknowledgement until the last check finished. `None`
    /// when nothing was checked.
    pub after_last_ack_secs: Option<f64>,
}

impl AckTiming {
    /// `dispatch_start` has to be read before the first batch is dispatched.
    pub fn new(dispatch_start: Instant, accepted: &[AcceptedBatch]) -> Self {
        let last_ack = accepted.iter().map(|batch| batch.acked_at).max();
        let last_check = accepted.iter().filter_map(|batch| batch.checked_at).max();
        AckTiming {
            accepted_points: accepted.iter().map(|batch| batch.points).sum(),
            time_to_last_ack_secs: last_ack.map(|at| (at - dispatch_start).as_secs_f64()),
            after_last_ack_secs: last_ack
                .zip(last_check)
                .map(|(acked, checked)| (checked - acked).as_secs_f64()),
        }
    }

    /// Accepted points over [`Self::time_to_last_ack_secs`], and zero when no
    /// batch was accepted.
    pub fn accepted_points_per_sec(&self) -> f64 {
        self.time_to_last_ack_secs
            .map_or(0.0, |secs| self.accepted_points as f64 / secs.max(1e-9))
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::time::Duration;

    use ravel_ingest::{
        Clock, IngestConfig, IngestRouter, PendingAckBudget, SystemClock, WriteMode,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_types::TenantId;

    use super::*;
    use crate::generator::{WorkloadConfig, generate_batches};

    const SHARDS: u32 = 2;

    /// A real strict receipt over `SHARDS` shards passes both checks. The same
    /// receipt with one token whose record was never written fails each check:
    /// the per-token check loses that token, the per-receipt check loses the
    /// receipt, since its one resolve is refused.
    #[tokio::test]
    async fn a_token_with_no_record_is_a_miss_at_each_granularity() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let router = IngestRouter::new(
            IngestConfig {
                shard_count: SHARDS,
                max_flush_delay: Duration::from_millis(20),
                ..IngestConfig::default()
            },
            Arc::clone(&store),
            Signal::Metrics,
            Arc::clone(&clock),
            Arc::new(PendingAckBudget::new(0)),
        );
        let tenant = TenantId::new("visibility-check");
        let points = generate_batches(&WorkloadConfig {
            tenant: tenant.as_str().to_string(),
            series_count: 40,
            samples_per_series: 1,
            start_ts_ns: clock.now_ns(),
            ..WorkloadConfig::default()
        })
        .expect("generate workload")
        .concat();
        let receipt = router
            .write(
                tenant.clone(),
                points,
                WriteMode::Strict,
                Duration::from_secs(5),
            )
            .await
            .expect("strict write");
        assert_eq!(receipt.tokens.len(), 2, "one token per shard");

        let mut lost = receipt.tokens.clone();
        lost[1].seq += 1_000;
        for (granularity, expected_misses) in
            [(Granularity::PerToken, 1), (Granularity::PerReceipt, 2)]
        {
            let checker = || {
                VisibilityChecker::new(
                    granularity,
                    Arc::clone(&store),
                    CatalogConfig {
                        shard_count: SHARDS,
                        ..CatalogConfig::default()
                    },
                )
                .expect("catalog config")
            };
            let present = checker();
            let keys = present
                .check(
                    &tenant.hash(),
                    Signal::Metrics,
                    &receipt.tokens,
                    clock.now_ns(),
                )
                .await;
            assert_eq!(keys.len(), 2, "{}", granularity.name());
            assert_eq!(require_visible(&[&present]), Ok(()));

            let absent = checker();
            absent
                .check(&tenant.hash(), Signal::Metrics, &lost, clock.now_ns())
                .await;
            let missing = require_visible(&[&present, &absent]).expect_err("a token is missing");
            assert_eq!(missing.count(granularity), expected_misses);
            assert_eq!(missing.misses.len(), expected_misses);
            assert!(missing.misses.iter().any(|miss| miss.token == lost[1]));
        }
    }
}
