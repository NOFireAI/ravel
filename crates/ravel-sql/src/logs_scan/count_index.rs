//! The logs scan's half of the count-index shortcut (ADR-5255 decisions 9
//! and 10): which scans the shortcut may replace, and the run that answers
//! one from the reader's plan plus this scan's own reads. The plan node and
//! the optimizer rule are [`crate::count_index`].

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::{Mutex, PoisonError};

use ravel_logseg::FieldSel;
use ravel_query::count_index_read::{
    CountIndexOutcome, CountIndexPlan, CountIndexReadError, CountIndexRequest, OutcomeCounts,
    QueryToken, ReadFigures, ReadRefused, ScanBlocks, TsWindow, plan_count_index_read,
};
use ravel_query::key_index_route::{BudgetRefused, LeafDecodeBudget, LeafDecodeGuard};

use super::*;
use crate::rlog_attrs::retain_unerased;

/// A scan the shortcut may replace: its one `has_word(body, w)` token, the
/// window its rows are filtered by, and the resolve's own snapshot and
/// parts.
pub(crate) struct CountIndexShape {
    pub(crate) word: String,
    pub(crate) token: QueryToken,
    pub(crate) window: TsWindow,
    pub(crate) source: Arc<CountIndexSource>,
}

/// One shortcut run: the answer and what it read.
#[derive(Debug, Clone, Default)]
pub(crate) struct CountIndexAnswer {
    pub(crate) rows: u64,
    pub(crate) reasons: OutcomeCounts,
    pub(crate) covered_rows: u64,
    /// Outputs answered by the DICT entry's `rows_total`, with no payload.
    pub(crate) rows_total_outputs: u64,
    /// The `.cidx` reads, charged to the probe phase.
    pub(crate) index_reads: ReadFigures,
    /// The SKIP_IDX reads of straddling objects, charged to the plan phase.
    pub(crate) skip_idx_reads: ReadFigures,
    /// Blocks the verify list decoded, voided outputs' included.
    pub(crate) verify_blocks_decoded: u64,
    /// Edge blocks of straddling objects decoded.
    pub(crate) edge_blocks_decoded: u64,
    /// Erasure-pending outputs scanned whole because an object's real block
    /// count was not the one OBJECTS states.
    pub(crate) voided_outputs: u64,
    /// Segments handed whole to the existing scan.
    pub(crate) scan_segments: u64,
}

/// Rows one open of a segment yielded from the blocks asked for.
struct BlockRead {
    rows: u64,
    decoded: u64,
    /// The object's SKIP_IDX block count differs from the one asked to check.
    mismatch: bool,
}

/// The statement's memory pool, as the reader's reservation handle.
struct PoolIndexBudget(Arc<dyn MemoryPool>);

impl LeafDecodeBudget for PoolIndexBudget {
    fn try_reserve(&self, bytes: u64) -> Result<LeafDecodeGuard, BudgetRefused> {
        let reservation = MemoryConsumer::new("logs count-index read").register(&self.0);
        let size = usize::try_from(bytes).map_err(|_| BudgetRefused { bytes })?;
        reservation
            .try_grow(size)
            .map_err(|_| BudgetRefused { bytes })?;
        Ok(LeafDecodeGuard::new(reservation))
    }
}

impl LogsScanExec {
    /// This scan carrying the resolve's snapshot and parts, which makes it a
    /// candidate for [`crate::count_index::CountIndexAggregate`].
    pub(crate) fn with_count_index(mut self, source: Option<Arc<CountIndexSource>>) -> Self {
        self.count_index = source;
        self
    }

    /// The event-time row filter this scan applies, as the reader's window:
    /// the fetch's inclusive `[ts_min, ts_max]`, which the provider built from
    /// every pushed `ts` bound, the request window's when `row_window` put
    /// one above the scan included, and which the reader re-checks per row.
    /// An open bound `ts < x` reaches the scan as the inclusive `x - 1`,
    /// which admits the same integer timestamps.
    pub(crate) fn row_filter_window(&self) -> TsWindow {
        TsWindow {
            lower: if self.ts_min == i64::MIN {
                Bound::Unbounded
            } else {
                Bound::Included(self.ts_min)
            },
            upper: if self.ts_max == i64::MAX {
                Bound::Unbounded
            } else {
                Bound::Included(self.ts_max)
            },
        }
    }

    /// The shortcut's inputs when this scan applies exactly one
    /// `has_word(body, w)` whose word is one token and its `ts` window, and
    /// nothing else that can drop a row or a block: no other content arm, no
    /// prune arm, no key arm, no row filter, no fetch, no TopK threshold, no
    /// row refs and no per-key columns. `None` plans the scan as it is.
    pub(crate) fn count_index_shape(&self) -> Option<CountIndexShape> {
        let source = self.count_index.as_ref()?;
        let [Predicate::HasWord { field, word }] = self.content.as_slice() else {
            return None;
        };
        if *field != FieldSel::Body
            || !self.prune.is_empty()
            || !self.key_equals.is_empty()
            || self.key_in.is_some()
            || !self.row_filters.is_empty()
            || self.fetch.is_some()
            || self.topk.is_some()
            || self.row_refs
            || !self.attr_keys.is_empty()
            || self.ts_min > self.ts_max
        {
            return None;
        }
        let token = QueryToken::from_word(word)?;
        Some(CountIndexShape {
            word: word.clone(),
            token,
            window: self.row_filter_window(),
            source: Arc::clone(source),
        })
    }

    /// This scan over `segments` alone, sharing its metric set and its
    /// wanted-bytes rule so the statement's figures read the restricted scan's
    /// work. The rule carries what the plan owes after this scan
    /// ([`note_reads_owed_after_scan`]), and that is what it owes after the
    /// restricted one: the index, verify and edge reads finish before it starts.
    fn restricted_to(&self, segments: &[SegmentRef]) -> DFResult<Self> {
        let mut scan = Self::build(
            self.tenant_hash,
            self.fetcher.clone(),
            segments,
            self.target_partitions,
            self.ts_min,
            self.ts_max,
            Arc::clone(&self.content),
            Arc::clone(&self.prune),
            Arc::clone(&self.erasure),
            Some(self.projection.as_ref().clone()),
            self.phase_accounting.clone(),
            Arc::clone(&self.full_schema),
            Arc::clone(&self.declared),
            self.attr_keys.as_ref().clone(),
            self.row_refs,
            self.row_filters.clone(),
        )?
        .with_column_stats(self.column_stats.clone())
        .with_segment_timing(self.segment_timing)
        .with_scan_executions(self.scan_executions.clone())
        .with_scan_budget(self.budget.clone());
        scan.segments_pruned_by_stats = self.segments_pruned_by_stats;
        scan.metrics = self.metrics.clone();
        scan.unit_tallies = Arc::clone(&self.unit_tallies);
        scan.fallback_objects = Arc::clone(&self.fallback_objects);
        scan.wanted = Arc::clone(&self.wanted);
        Ok(scan)
    }

    /// The fetch this scan runs, erasure included.
    fn count_query(&self) -> LogQuery {
        let mut query =
            LogQuery::new(self.ts_min, self.ts_max).with_erasure((*self.erasure).clone());
        for c in self.content.iter() {
            query = query.with_content(c.clone());
        }
        query
    }

    /// Answers `count(*)` for this scan's statement from the count index
    /// (ADR-5255 decision 9): the reader's plan over the resolve's snapshot
    /// and parts, the verify list and the edge blocks read here, and every
    /// segment the plan leaves to the scan read by this scan restricted to
    /// them. Every read applies this scan's filter and the pending erasure
    /// predicates, over the merged resource, scope and record view as the
    /// scan does. A verify item whose object's real block count differs from
    /// the one OBJECTS states voids its output's verify items, and every
    /// segment of that output not already scanned whole is scanned whole.
    ///
    /// Before any read, a segment of the snapshot inside this scan's window
    /// whose recorded format version this build cannot read fails the
    /// statement with the scan's `UnsupportedVersion` error, counted from the
    /// index or not ([`refuse_unreadable_version`]).
    ///
    /// The statement's byte and request budgets are checked after every
    /// completed read, the reader's included, and the first refusal fails
    /// the statement with the scan's typed error; no read starts after it.
    pub(crate) async fn count_from_index(
        &self,
        shape: &CountIndexShape,
        context: Arc<TaskContext>,
    ) -> DFResult<CountIndexAnswer> {
        let source = &shape.source;
        // The scan refuses an unreadable version for every segment its window
        // keeps before its first read, and a covered output is counted here
        // without opening its objects, so the refusal runs over the same set
        // first.
        for seg in source
            .snapshot
            .segments
            .iter()
            .filter(|s| LogSegmentFetcher::ts_range_relevant(s, self.ts_min, self.ts_max))
        {
            refuse_unreadable_version(seg)?;
        }
        let budget = PoolIndexBudget(Arc::clone(context.memory_pool()));
        let refusal: Mutex<Option<SqlError>> = Mutex::new(None);
        let read_check = || {
            self.budget.check().map_err(|e| {
                refusal
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get_or_insert(e);
                ReadRefused
            })
        };
        let planned = plan_count_index_read(&CountIndexRequest {
            store: source.store.as_ref(),
            fetcher: &self.fetcher,
            tenant: self.tenant_hash,
            snapshot: &source.snapshot,
            parts: &source.parts,
            token: &shape.token,
            window: shape.window,
            phases: &self.phase_accounting,
            budget: Some(&budget),
            read_check: Some(&read_check),
        })
        .await;
        let plan = match planned {
            Ok(plan) => plan,
            Err(CountIndexReadError::Fetch(e)) => return Err(SqlError::from(e).into()),
            Err(CountIndexReadError::Refused) => {
                let refused = refusal
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
                return Err(match refused {
                    Some(e) => e.into(),
                    None => DataFusionError::Internal(
                        "count-index read check refused with no recorded error".into(),
                    ),
                });
            }
        };
        self.budget.check()?;
        self.answer_plan(&plan, &source.snapshot.segments, context)
            .await
    }

    async fn answer_plan(
        &self,
        plan: &CountIndexPlan,
        segments: &[SegmentRef],
        context: Arc<TaskContext>,
    ) -> DFResult<CountIndexAnswer> {
        let query = self.count_query();
        let concurrency = self.target_partitions.max(1);
        let pool = Arc::clone(context.memory_pool());
        let mut answer = CountIndexAnswer {
            reasons: plan.reasons,
            covered_rows: plan.covered_rows,
            ..CountIndexAnswer::default()
        };
        for out in &plan.outputs {
            answer.rows_total_outputs += u64::from(out.used_rows_total);
            answer.index_reads.gets += out.index_reads.gets;
            answer.index_reads.bytes += out.index_reads.bytes;
            answer.skip_idx_reads.gets += out.skip_idx_reads.gets;
            answer.skip_idx_reads.bytes += out.skip_idx_reads.bytes;
        }

        // The verify list: each item's open checks the object's real block
        // count against OBJECTS' before its rows are trusted.
        // Indices, not borrowed items, so the future stays `Send` for the
        // node's `'static` stream (rust-lang/rust#64552). The first error
        // returns and drops the stream, so no read starts after it.
        let mut verify_rows: BTreeMap<usize, u64> = BTreeMap::new();
        let mut void: BTreeSet<usize> = BTreeSet::new();
        let mut verified = futures::stream::iter(0..plan.verify.len())
            .map(|i| {
                let item = &plan.verify[i];
                let (query, pool) = (&query, &pool);
                async move {
                    let read = self
                        .read_blocks(
                            &segments[item.segment],
                            &item.blocks,
                            Some(item.listed_blocks),
                            query,
                            pool,
                        )
                        .await;
                    (item, read)
                }
            })
            .buffer_unordered(concurrency);
        while let Some((item, read)) = verified.next().await {
            let read = read?;
            answer.verify_blocks_decoded += read.decoded;
            if read.mismatch {
                void.insert(item.output);
            }
            *verify_rows.entry(item.output).or_default() += read.rows;
        }
        drop(verified);
        answer.voided_outputs = void.len() as u64;
        let verified_rows: u64 = verify_rows
            .iter()
            .filter(|(output, _)| !void.contains(output))
            .map(|(_, rows)| rows)
            .sum();

        // Whole segments: the plan's, then every segment of a voided output
        // the plan does not already scan whole.
        let mut whole: BTreeSet<usize> = plan
            .scan
            .iter()
            .filter(|s| s.blocks == ScanBlocks::All)
            .map(|s| s.segment)
            .collect();
        for &output in &void {
            whole.extend(plan.outputs[output].segments.iter().copied());
        }

        // Edge blocks of straddling objects, unless the segment is scanned
        // whole anyway.
        let edges: Vec<usize> = plan
            .scan
            .iter()
            .enumerate()
            .filter(|(_, s)| {
                matches!(s.blocks, ScanBlocks::Blocks(_)) && !whole.contains(&s.segment)
            })
            .map(|(i, _)| i)
            .collect();
        let mut edge_reads = futures::stream::iter(edges)
            .map(|i| {
                let item = &plan.scan[i];
                let blocks = match &item.blocks {
                    ScanBlocks::Blocks(blocks) => blocks.as_slice(),
                    ScanBlocks::All => &[],
                };
                self.read_blocks(&segments[item.segment], blocks, None, &query, &pool)
            })
            .buffer_unordered(concurrency);
        let mut edge_rows = 0u64;
        while let Some(read) = edge_reads.next().await {
            let read = read?;
            answer.edge_blocks_decoded += read.decoded;
            edge_rows += read.rows;
        }
        drop(edge_reads);

        let whole: Vec<SegmentRef> = whole.iter().map(|&i| segments[i].clone()).collect();
        answer.scan_segments = whole.len() as u64;
        let scanned_rows = if whole.is_empty() {
            0
        } else {
            self.scan_rows(&whole, context).await?
        };

        answer.rows = answer
            .covered_rows
            .saturating_add(verified_rows)
            .saturating_add(edge_rows)
            .saturating_add(scanned_rows);
        Ok(answer)
    }

    /// The rows this scan, restricted to `segments`, emits.
    async fn scan_rows(&self, segments: &[SegmentRef], context: Arc<TaskContext>) -> DFResult<u64> {
        let scan = Arc::new(self.restricted_to(segments)?);
        let partitions = scan.properties().output_partitioning().partition_count();
        let streams = (0..partitions)
            .map(|p| scan.execute(p, Arc::clone(&context)))
            .collect::<DFResult<Vec<_>>>()?;
        let mut merged = futures::stream::select_all(streams);
        let mut rows = 0u64;
        while let Some(batch) = merged.next().await {
            rows = rows.saturating_add(batch?.num_rows() as u64);
        }
        Ok(rows)
    }

    /// Opens `seg` with this scan's fetch, fetching only `blocks`' pages
    /// (SKIP_IDX level-0 indices, ascending), and decodes only `blocks`,
    /// counting the rows the filter and the pending erasure predicates keep:
    /// the fetcher's per-record pre-filter, then the merged-view exclusion
    /// the scan applies ([`retain_unerased`]). With `listed`, the object's
    /// real block count, which the block subset does not change, is compared
    /// first, and a difference returns a mismatch with nothing decoded.
    async fn read_blocks(
        &self,
        seg: &SegmentRef,
        blocks: &[usize],
        listed: Option<u64>,
        query: &LogQuery,
        pool: &Arc<dyn MemoryPool>,
    ) -> DFResult<BlockRead> {
        refuse_unreadable_version(seg)?;
        let opened = self
            .fetcher
            .scan_accounted_with_tenant_blocks(
                seg,
                self.tenant_hash,
                query,
                &self.columns,
                blocks,
                self.phase_accounting.scan(),
            )
            .await
            .map_err(SqlError::from)?;
        self.budget.check()?;
        let mismatch = BlockRead {
            rows: 0,
            decoded: 0,
            mismatch: true,
        };
        // The catalog summary proved the segment outside the window, so no
        // block is read. A verify item disagrees with that proof, and its
        // output is voided and scanned whole.
        let Some(mut scan) = opened else {
            return Ok(if listed.is_some() {
                mismatch
            } else {
                BlockRead {
                    rows: 0,
                    decoded: 0,
                    mismatch: false,
                }
            });
        };
        if listed.is_some_and(|listed| u64::from(scan.stats().blocks_total) != listed) {
            return Ok(mismatch);
        }
        let reservation = MemoryConsumer::new("logs count-index block").register(pool);
        let mut read = BlockRead {
            rows: 0,
            decoded: 0,
            mismatch: false,
        };
        while let Some(index) = scan.next_block_index() {
            if blocks.binary_search(&index).is_err() {
                scan.skip_next_block();
                continue;
            }
            let Some(mut records) = scan.next_block_on_gate().await.map_err(SqlError::from)? else {
                break;
            };
            reservation.try_resize(records_memory(&records))?;
            retain_unerased(&mut records, &self.erasure)?;
            read.decoded += 1;
            read.rows = read.rows.saturating_add(records.len() as u64);
            self.budget.check()?;
        }
        reservation.free();
        Ok(read)
    }
}

/// The reason names in [`CountIndexOutcome::ALL`] order, for a caller that
/// registers one counter per outcome.
pub(crate) fn outcome_names() -> impl Iterator<Item = (CountIndexOutcome, &'static str)> {
    CountIndexOutcome::ALL.into_iter().map(|o| (o, o.name()))
}
