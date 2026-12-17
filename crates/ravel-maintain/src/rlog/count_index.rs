//! The count-index builder inside compaction
//! (docs/adrs/5255-persistent-count-index.md decision 7).
//!
//! Each sink that writes published L1 parts holds one [`CountIndexWorker`]: a
//! single-level merge one, and each level-2 range worker its own, with an
//! equal share of [`CompactorConfig::count_index_builder_budget_bytes`].
//! Level-1 runs hold none. Every encode of a final part, the stored-target
//! probe included, stages its per-block body-token counts through a
//! [`PartStaging`] passed to the RLOG writer as its [`BodyTokenSink`]. A
//! staging whose encode is not the one PUT is dropped, which releases its
//! reservation at once; when a part closes, the staging of the encode whose
//! bytes are PUT is committed, in part-index order. At the end of the output
//! the workers' builders merge, each worker's blocks placed at the ordinal of
//! its first part ([`merge_output`]).
//!
//! The result is held in memory only: nothing here encodes or PUTs an index
//! object or sets a record field.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use ravel_codec::count_index::{
    CountIndexBuilder, CountIndexError, CountIndexOutput, StagedPart, WorkerResult,
    merge_scratch_bytes, merge_workers,
};
use ravel_codec::tokenizer::TOKENIZER_ID;
use ravel_logseg::BodyTokenSink;
use ravel_logseg::bloom::TokenSink;

#[cfg(doc)]
use crate::CompactorConfig;
use crate::error::{MaintainError, Result};

/// What one compaction output's count index came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CountIndexResult {
    /// The builders ran over every published part. `abandoned` is set on an
    /// output whose index was abandoned, which then holds no terms.
    Built(CountIndexOutput),
    /// The output was written by a route that builds no index (the scatter
    /// route); its parts carry no counts.
    NotBuilt { route: &'static str },
}

/// Where compaction leaves each output's [`CountIndexResult`] and counts
/// abandoned indexes, for tests and the census (#5263). Installed through
/// [`CompactorConfig::count_index_report`]; clones share one report.
#[derive(Clone, Debug, Default)]
pub struct CountIndexReport {
    inner: Arc<ReportInner>,
}

#[derive(Debug, Default)]
struct ReportInner {
    abandoned: AtomicU64,
    outputs: Mutex<Vec<CountIndexResult>>,
}

impl CountIndexReport {
    pub fn new() -> Self {
        Self::default()
    }

    /// `count_index_abandoned`: outputs whose index was abandoned.
    pub fn count_index_abandoned(&self) -> u64 {
        self.inner.abandoned.load(Ordering::Relaxed)
    }

    /// Every output's result recorded so far, oldest first, leaving none.
    pub fn take_outputs(&self) -> Vec<CountIndexResult> {
        std::mem::take(&mut *lock(&self.inner.outputs))
    }

    pub(crate) fn record(&self, result: CountIndexResult) {
        if let CountIndexResult::Built(out) = &result
            && out.abandoned.is_some()
        {
            self.inner.abandoned.fetch_add(1, Ordering::Relaxed);
        }
        lock(&self.inner.outputs).push(result);
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn index_error(e: CountIndexError) -> MaintainError {
    MaintainError::Invariant(format!("count index: {e}"))
}

/// A builder's own error, or `Ok` for the abandonment the builder already
/// recorded: an abandoned builder keeps counting blocks, and the output it
/// finishes is marked abandoned.
fn unless_abandoned(r: std::result::Result<(), CountIndexError>) -> Result<()> {
    match r {
        Ok(()) | Err(CountIndexError::Abandoned(_)) => Ok(()),
        Err(e) => Err(index_error(e)),
    }
}

struct WorkerState {
    builder: CountIndexBuilder,
    /// Each committed part's index and block count, in commit order.
    parts: Vec<(u32, u64)>,
}

/// One sink's builder: a single-level merge's, or one level-2 range
/// worker's.
pub(crate) struct CountIndexWorker {
    state: Arc<Mutex<WorkerState>>,
}

/// An encode's staging, shared with the encode task while it runs.
pub(crate) type StagingSlot = Arc<Mutex<PartStaging>>;

impl CountIndexWorker {
    /// A worker whose builder holds at most `share_bytes`.
    pub(crate) fn new(share_bytes: u64) -> Result<Self> {
        let builder = CountIndexBuilder::new(share_bytes, TOKENIZER_ID).map_err(index_error)?;
        Ok(CountIndexWorker {
            state: Arc::new(Mutex::new(WorkerState {
                builder,
                parts: Vec::new(),
            })),
        })
    }

    /// An empty staging for one encode of a final part.
    pub(crate) fn stage(&self) -> StagingSlot {
        let staged = lock(&self.state).builder.stage_part();
        Arc::new(Mutex::new(PartStaging {
            worker: Arc::clone(&self.state),
            staged: Some(staged),
            row: Vec::new(),
            ends: Vec::new(),
            in_row: false,
            error: None,
        }))
    }

    /// Commits the staging of the encode whose bytes are PUT as part
    /// `part_index`, whose encode must have ended.
    pub(crate) fn commit(&self, slot: StagingSlot, part_index: u32) -> Result<()> {
        let mut staging = Arc::try_unwrap(slot)
            .map_err(|_| {
                MaintainError::Invariant(
                    "a part's count staging is still held by its encode".to_string(),
                )
            })?
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(e) = staging.error.take() {
            return Err(index_error(e));
        }
        let Some(staged) = staging.staged.take() else {
            return Err(MaintainError::Invariant(
                "a part's count staging was already spent".to_string(),
            ));
        };
        let blocks = staged.blocks();
        let mut state = lock(&self.state);
        unless_abandoned(state.builder.commit_staged(staged))?;
        state.parts.push((part_index, blocks));
        Ok(())
    }

    /// Ends the worker once every staging is committed or dropped.
    pub(crate) fn finish(self) -> Result<WorkerDone> {
        let state = Arc::try_unwrap(self.state)
            .map_err(|_| MaintainError::Invariant("a count staging outlived its sink".to_string()))?
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        Ok(WorkerDone {
            worker: state.builder.finish_worker().map_err(index_error)?,
            parts: state.parts,
        })
    }
}

/// A finished worker and the parts it committed.
pub(crate) struct WorkerDone {
    worker: WorkerResult,
    parts: Vec<(u32, u64)>,
}

/// Merges the workers of one output whose published parts are `published`
/// (their part indexes, any order). Each worker's first block goes at the sum
/// of the blocks of every part before its first part, which is where OBJECTS
/// lists it; a worker that committed nothing goes at 0.
pub(crate) fn merge_output(done: Vec<WorkerDone>, published: &[u32]) -> Result<CountIndexOutput> {
    let mut all: Vec<(u32, u64)> = done.iter().flat_map(|d| d.parts.iter().copied()).collect();
    all.sort_unstable();
    let mut want = published.to_vec();
    want.sort_unstable();
    if !all.iter().map(|p| p.0).eq(want.iter().copied()) {
        return Err(MaintainError::Invariant(format!(
            "count index committed parts {:?}, the output published {want:?}",
            all.iter().map(|p| p.0).collect::<Vec<_>>()
        )));
    }
    let ordinals: Vec<u64> = done
        .iter()
        .map(|d| {
            d.parts.iter().map(|p| p.0).min().map_or(0, |first| {
                all.iter()
                    .take_while(|p| p.0 < first)
                    .map(|p| p.1)
                    .sum::<u64>()
            })
        })
        .collect();
    let workers = done.len();
    merge_workers(
        done.into_iter().map(|d| d.worker).collect(),
        &ordinals,
        merge_scratch_bytes(workers),
    )
    .map_err(index_error)
}

/// One encode's per-block counts, staged in its worker's builder as the
/// writer hands over each row's body tokens. Dropping it uncommitted
/// releases its reservation.
pub(crate) struct PartStaging {
    worker: Arc<Mutex<WorkerState>>,
    staged: Option<StagedPart>,
    /// The open row's tokens back to back, and where each ends.
    row: Vec<u8>,
    ends: Vec<usize>,
    in_row: bool,
    /// The first builder error other than abandonment; staging stops there
    /// and the commit fails with it.
    error: Option<CountIndexError>,
}

impl PartStaging {
    fn stage(
        &mut self,
        f: impl FnOnce(
            &mut CountIndexBuilder,
            &mut StagedPart,
        ) -> std::result::Result<(), CountIndexError>,
    ) {
        if self.error.is_some() {
            return;
        }
        let Some(staged) = self.staged.as_mut() else {
            return;
        };
        let r = f(&mut lock(&self.worker).builder, staged);
        if let Err(e) = r
            && !matches!(e, CountIndexError::Abandoned(_))
        {
            self.error = Some(e);
        }
    }

    fn close_row(&mut self) {
        if !std::mem::replace(&mut self.in_row, false) {
            return;
        }
        let row = std::mem::take(&mut self.row);
        let ends = std::mem::take(&mut self.ends);
        let mut start = 0;
        let tokens = ends.iter().map(|&end| {
            let t = row.get(start..end).unwrap_or_default();
            start = end;
            t
        });
        self.stage(|b, s| b.stage_row(s, tokens));
        self.row = row;
        self.row.clear();
        self.ends = ends;
        self.ends.clear();
    }
}

impl TokenSink for PartStaging {
    fn token(&mut self, token: &[u8]) {
        if self.in_row {
            self.row.extend_from_slice(token);
            self.ends.push(self.row.len());
        }
    }
}

impl BodyTokenSink for PartStaging {
    fn begin_block(&mut self) {
        self.close_row();
        self.stage(|b, s| b.stage_begin_block(s));
    }

    fn begin_row(&mut self) {
        self.close_row();
        self.in_row = true;
    }

    fn end_block(&mut self) {
        self.close_row();
        self.stage(|b, s| b.stage_end_block(s));
    }
}

impl Drop for PartStaging {
    fn drop(&mut self) {
        if let Some(staged) = self.staged.take() {
            let _ = lock(&self.worker).builder.discard_staged(staged);
        }
    }
}
