//! The fetch side of the wanted-bytes rule (ADR-2677, wanted-bytes
//! amendment): what a scan wanted of an object it read, what the scan's own
//! GETs measured, and the open that probes an object and reads only the
//! surviving chunks. `ravel_sql::logs_scan` holds the estimate and decides
//! each segment; nothing here decides.

use super::*;

use std::sync::{Mutex, PoisonError};

use crate::config::{LogsFetchPolicy, RateTerm, resolve_logs_fetch};
use ravel_object_store::{InstrumentedStore, StoreMetrics};
use ravel_types::cost_profile::StoreCostProfile;

/// What one scan's completed GETs measured of a connection: the sums behind a
/// mean time to first byte and a throughput after it.
///
/// Only a GET whose store reported its first byte
/// ([`ravel_object_store::get_latency::mark_first_byte`]) to this timer, and
/// whose body took measurable time, is in the sums. A store that never
/// reports it leaves them empty.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MeasuredGets {
    /// GETs in the sums.
    pub gets: u64,
    /// Time from each GET's start to its first byte, summed.
    pub first_byte_ns: u64,
    /// Bytes the GETs returned.
    pub body_bytes: u64,
    /// Time from each GET's first byte to its last, summed.
    pub body_ns: u64,
}

impl MeasuredGets {
    /// The mean time to first byte, in whole microseconds; `None` with no GET.
    #[must_use]
    pub fn first_byte_micros(&self) -> Option<u64> {
        (self.first_byte_ns / 1_000).checked_div(self.gets)
    }

    /// Bytes per second after the first byte, per connection: the GETs' body
    /// times are summed, so overlapping GETs do not raise it. `None` with no
    /// GET.
    #[must_use]
    pub fn bytes_per_second(&self) -> Option<u64> {
        let scaled = u128::from(self.body_bytes) * 1_000_000_000;
        scaled
            .checked_div(u128::from(self.body_ns))
            .map(|rate| u64::try_from(rate).unwrap_or(u64::MAX))
    }

    /// The bytes one connection transfers in one mean time to first byte:
    /// measured latency times measured throughput. `None` with no GET.
    #[must_use]
    pub fn latency_bytes(&self) -> Option<u64> {
        let bytes = u128::from(self.first_byte_ns) * u128::from(self.body_bytes);
        bytes
            .checked_div(u128::from(self.gets) * u128::from(self.body_ns))
            .map(|bytes| u64::try_from(bytes).unwrap_or(u64::MAX))
    }
}

/// Times every GET of the fetchers it is installed on
/// ([`LogSegmentFetcher::with_get_timings`]), shared by one scan's partitions.
pub struct GetTimings {
    clock: Arc<dyn MonotonicClock>,
    /// Where the per-GET decorator records; read by nothing.
    metrics: Arc<StoreMetrics>,
    sums: Mutex<MeasuredGets>,
}

impl std::fmt::Debug for GetTimings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GetTimings")
            .field("measured", &self.measured())
            .finish()
    }
}

impl GetTimings {
    /// A timer reading `clock`.
    #[must_use]
    pub fn new(clock: Arc<dyn MonotonicClock>) -> Self {
        GetTimings {
            clock,
            metrics: Arc::new(StoreMetrics::default()),
            sums: Mutex::new(MeasuredGets::default()),
        }
    }

    /// The sums over every GET measured so far.
    #[must_use]
    pub fn measured(&self) -> MeasuredGets {
        *self.sums.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn get(
        &self,
        store: &Arc<dyn ObjectStoreBackend>,
        key: &str,
        range: GetRange,
    ) -> Result<GetOutcome, StoreError> {
        let readings = Arc::new(ClockReadings {
            clock: Arc::clone(&self.clock),
            taken: Mutex::new(Vec::with_capacity(3)),
        });
        let timed = InstrumentedStore::with_clock_and_metrics(
            Arc::clone(store),
            Arc::clone(&readings) as Arc<dyn MonotonicClock>,
            Arc::clone(&self.metrics),
        );
        let got = timed.get(key, range).await?;
        self.record(&readings.take(), got.data.len() as u64);
        Ok(got)
    }

    /// Adds one GET. `InstrumentedStore` reads its clock when the call
    /// starts, when the store reports the first byte, and when the call
    /// returns; two readings mean the store reported no first byte.
    fn record(&self, readings: &[u64], bytes: u64) {
        let &[start, first_byte, end] = readings else {
            return;
        };
        let body_ns = end.saturating_sub(first_byte);
        if body_ns == 0 || bytes == 0 {
            return;
        }
        let mut sums = self.sums.lock().unwrap_or_else(PoisonError::into_inner);
        sums.gets = sums.gets.saturating_add(1);
        sums.first_byte_ns = sums
            .first_byte_ns
            .saturating_add(first_byte.saturating_sub(start));
        sums.body_bytes = sums.body_bytes.saturating_add(bytes);
        sums.body_ns = sums.body_ns.saturating_add(body_ns);
    }
}

/// One GET's clock readings, kept as they are taken.
struct ClockReadings {
    clock: Arc<dyn MonotonicClock>,
    taken: Mutex<Vec<u64>>,
}

impl ClockReadings {
    fn take(&self) -> Vec<u64> {
        std::mem::take(&mut *self.taken.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl MonotonicClock for ClockReadings {
    fn now_nanos(&self) -> u64 {
        let now = self.clock.now_nanos();
        self.taken
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(now);
        now
    }
}

/// One store GET, timed when `timings` is set.
pub(super) async fn timed_get(
    store: &Arc<dyn ObjectStoreBackend>,
    timings: Option<&Arc<GetTimings>>,
    key: &str,
    range: GetRange,
) -> Result<GetOutcome, StoreError> {
    match timings {
        Some(timings) => timings.get(store, key, range).await,
        None => store.get(key, range).await,
    }
}

/// How many GETs a read issues and the wire bytes they transfer, as an upper
/// bound or an expectation: what the wanted-bytes rule reserves from a
/// statement's request and byte budgets.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadBound {
    pub requests: u64,
    pub bytes: u64,
}

impl ReadBound {
    /// Field-wise saturating sum.
    #[must_use]
    pub fn saturating_add(self, other: ReadBound) -> ReadBound {
        ReadBound {
            requests: self.requests.saturating_add(other.requests),
            bytes: self.bytes.saturating_add(other.bytes),
        }
    }

    /// Field-wise saturating difference.
    #[must_use]
    pub fn saturating_sub(self, other: ReadBound) -> ReadBound {
        ReadBound {
            requests: self.requests.saturating_sub(other.requests),
            bytes: self.bytes.saturating_sub(other.bytes),
        }
    }

    /// Whether `other` is within this bound in both fields.
    #[must_use]
    pub fn covers(self, other: ReadBound) -> bool {
        other.requests <= self.requests && other.bytes <= self.bytes
    }
}

/// What one extra request costs a scan, each as a byte volume on one
/// connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestCost {
    /// Time to first byte times per-connection throughput.
    pub time_bytes: u64,
    /// The bytes one request's price buys, where bytes are billed; `None`
    /// where they are not, or where no profile was given
    /// ([`LogSegmentFetcher::with_wanted_request_cost`]).
    pub price_bytes: Option<u64>,
}

impl RequestCost {
    /// The latency, the per-connection throughput and the request price of
    /// `profile`. Without both timings the time is `untimed_bytes`.
    #[must_use]
    pub fn of_profile(profile: &StoreCostProfile, untimed_bytes: u64) -> Self {
        let untimed = StoreCostProfile {
            request_latency_micros: None,
            per_connection_throughput_bytes_per_s: None,
            ..profile.clone()
        };
        let priced = resolve_logs_fetch(LogsFetchPolicy::CostBased, &untimed, None, 0, 0, None);
        RequestCost {
            time_bytes: profile
                .request_cost_bytes_from_timings()
                .unwrap_or(untimed_bytes),
            price_bytes: (priced.rate_term == Some(RateTerm::Price))
                .then_some(priced.request_cost_bytes),
        }
    }
}

/// What a scan wanted of one object, and what reading only that takes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WantedBytes {
    /// The object's size.
    pub object_bytes: u64,
    /// The projected chunks of the blocks that survive pruning, with the gaps
    /// between them that the rule's own coalescing gap bridges.
    pub wanted_bytes: u64,
    /// Chunk ranges a ranged read issues beside the suffix probe.
    pub ranges: u64,
    /// GETs for the directory and filter sections the suffix probe's window
    /// does not cover.
    pub section_gets: u64,
    /// The bytes of those GETs.
    pub section_bytes: u64,
}

/// The GETs one ranged open issued, whether or not it then read the object
/// whole. Bytes are wire bytes as transferred.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WantedReads {
    /// Suffix probe and section GETs.
    pub probe_gets: u64,
    pub probe_bytes: u64,
    /// Chunk range GETs.
    pub range_gets: u64,
    pub range_bytes: u64,
    /// The part of [`Self::range_bytes`] no projected chunk asked for: the
    /// gaps coalescing bridged.
    pub bridged_bytes: u64,
}

impl WantedReads {
    /// Field-wise saturating sum.
    #[must_use]
    pub fn saturating_add(&self, other: &WantedReads) -> WantedReads {
        WantedReads {
            probe_gets: self.probe_gets.saturating_add(other.probe_gets),
            probe_bytes: self.probe_bytes.saturating_add(other.probe_bytes),
            range_gets: self.range_gets.saturating_add(other.range_gets),
            range_bytes: self.range_bytes.saturating_add(other.range_bytes),
            bridged_bytes: self.bridged_bytes.saturating_add(other.bridged_bytes),
        }
    }
}

/// One open of [`LogSegmentFetcher::scan_wanted_ranges`].
pub struct WantedOpen {
    pub scan: LogSegmentScan,
    /// `None` when the object has no page directory to measure.
    pub wanted: Option<WantedBytes>,
    /// Whether the chunks were range-read; otherwise the object was read
    /// whole after the probe.
    pub ranged: bool,
    pub reads: WantedReads,
}

impl LogSegmentFetcher {
    /// Lets a scan reading through this fetcher take the wanted-bytes rule
    /// (`EngineConfig::logs_wanted_bytes_reads`). `false`, the default, keeps
    /// the rule off. Changes no read this fetcher issues itself: the scan asks
    /// [`Self::wanted_bytes_reads`] before it applies the rule.
    #[must_use]
    pub fn with_wanted_bytes_reads(mut self, on: bool) -> Self {
        self.wanted_bytes_reads = on;
        self
    }

    /// Whether [`Self::with_wanted_bytes_reads`] turned the rule on.
    #[must_use]
    pub fn wanted_bytes_reads(&self) -> bool {
        self.wanted_bytes_reads
    }

    /// This fetcher timing every GET it and its block-range fetcher issue
    /// into `timings`. Changes no read.
    #[must_use]
    pub fn with_get_timings(mut self, timings: Arc<GetTimings>) -> Self {
        self.block_range.get_timings = Some(Arc::clone(&timings));
        self.get_timings = Some(timings);
        self
    }

    /// Replaces the clock [`Self::new_get_timings`] reads, for a caller that
    /// drives time itself.
    #[must_use]
    pub fn with_get_clock(mut self, clock: Arc<dyn MonotonicClock>) -> Self {
        self.get_clock = clock;
        self
    }

    /// An empty timer on this fetcher's clock, one per scan, for
    /// [`Self::with_get_timings`].
    #[must_use]
    pub fn new_get_timings(&self) -> Arc<GetTimings> {
        Arc::new(GetTimings::new(Arc::clone(&self.get_clock)))
    }

    /// At most how many GETs an open of `seg_ref` restricted to the
    /// whole-object block indices `blocks` issues, given its decoded
    /// directories, and the bytes they read. `None` when `blocks` is not in
    /// the directories.
    ///
    /// The GETs are at most ten for the tail window, the tail bytes and the
    /// sections beside BLOCKS, then one range per projected page run or a
    /// whole read. The bytes are at most five times the object: the probe, the
    /// footer and sections, the gaps bridged between the tail directories, the
    /// front directory span, and the chunks or the whole read, each inside the
    /// object.
    #[must_use]
    pub fn subset_read_bound(
        &self,
        seg_ref: &SegmentRef,
        columns: &ColumnSelection,
        blocks: &[usize],
        dirs: &SegmentDirectories,
    ) -> Option<ReadBound> {
        const BESIDE_THE_CHUNKS: u64 = 10;
        const OBJECT_READS: u64 = 5;
        let chunks = projected_page_extents(
            &seg_ref.data_object_key,
            dirs.page_dir(),
            0,
            blocks,
            columns.resolve(dirs.field_dir()).as_ref(),
        )
        .ok()?;
        let whole = self.whole_read_bound(seg_ref.object_size);
        Some(ReadBound {
            requests: BESIDE_THE_CHUNKS + (chunks.len() as u64).max(whole.requests),
            bytes: whole.bytes.saturating_mul(OBJECT_READS),
        })
    }

    /// The latency, throughput and price [`Self::request_cost`] starts from,
    /// usually [`RequestCost::of_profile`]'s. `None`, the default, starts from
    /// the resolved request cost and no price. The fetch policy, the
    /// break-even and the global coalescing gap are unchanged.
    #[must_use]
    pub fn with_wanted_request_cost(mut self, cost: Option<RequestCost>) -> Self {
        self.wanted_request_cost = cost;
        self
    }

    /// What one extra request costs this scan. The time is the one this
    /// fetcher's own GETs measured ([`Self::with_get_timings`]); until they
    /// have, it is the one [`Self::with_wanted_request_cost`] gave, or the
    /// resolved request cost without one.
    #[must_use]
    pub fn request_cost(&self) -> RequestCost {
        let seed = self.wanted_request_cost.unwrap_or(RequestCost {
            time_bytes: self.block_range.request_cost_bytes,
            price_bytes: None,
        });
        let measured = self
            .get_timings
            .as_ref()
            .and_then(|timings| timings.measured().latency_bytes());
        RequestCost {
            time_bytes: measured.unwrap_or(seed.time_bytes),
            ..seed
        }
    }

    /// The gap the rule coalesces its ranges at: one request's time, and never
    /// less than the floor every other coalescing gap has.
    fn wanted_coalesce_gap(&self) -> u64 {
        self.request_cost().time_bytes.max(DEFAULT_LOG_COALESCE_GAP)
    }

    /// The bytes the suffix probe of an object of `object_size` bytes reads.
    #[must_use]
    pub fn suffix_probe_bytes(&self, object_size: u64) -> u64 {
        self.block_range.effective_suffix_len(object_size)
    }

    /// The GETs a whole read of an object of `object_size` bytes takes
    /// uncached: one, or one per fetch bound's worth of it.
    #[must_use]
    pub fn whole_read_requests(&self, object_size: u64) -> u64 {
        object_size
            .div_ceil(self.block_range.max_fetch_run_bytes.max(1))
            .max(1)
    }

    /// What a whole read of an object of `object_size` bytes takes uncached.
    #[must_use]
    pub fn whole_read_bound(&self, object_size: u64) -> ReadBound {
        ReadBound {
            requests: self.whole_read_requests(object_size),
            bytes: object_size,
        }
    }

    /// Whether the read cache holds the whole object, so a whole read of it
    /// issues no GET. Counts no hit and no miss.
    pub async fn whole_object_cached(
        &self,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        accounting: &QueryAccounting,
    ) -> bool {
        self.extent_cached(seg_ref, tenant_hash, seg_ref.object_size, accounting)
            .await
    }

    /// Whether the read cache holds the object's suffix probe, so a ranged
    /// open issues no GET for it. Counts no hit and no miss.
    pub async fn suffix_probe_cached(
        &self,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        accounting: &QueryAccounting,
    ) -> bool {
        let probe = self.suffix_probe_bytes(seg_ref.object_size);
        self.extent_cached(seg_ref, tenant_hash, probe, accounting)
            .await
    }

    /// Whether the read cache holds the last `len` bytes of the object as one
    /// extent.
    async fn extent_cached(
        &self,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        len: u64,
        accounting: &QueryAccounting,
    ) -> bool {
        let Some(cache) = &self.cache else {
            return false;
        };
        let offset = seg_ref.object_size.saturating_sub(len);
        let key = CacheKey::new(tenant_hash.0, seg_ref.content_hash, offset, len);
        cache
            .peek_uncounted(&key, accounting.access_intent())
            .await
            .is_some()
    }

    /// [`scan_whole_accounted_with_tenant_uncounted`](Self::scan_whole_accounted_with_tenant_uncounted),
    /// also measuring what the scan wanted of the object from the directories
    /// that open decodes. The GETs, the bytes and the decodes are that
    /// function's.
    pub async fn scan_whole_measuring_wanted(
        &self,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        query: &LogQuery,
        columns: &ColumnSelection,
        accounting: &QueryAccounting,
    ) -> Result<Option<(LogSegmentScan, Option<WantedBytes>)>, LogFetchError> {
        if !Self::ts_range_relevant(seg_ref, query.ts_min_ns, query.ts_max_ns) {
            return Ok(None);
        }
        let result = async {
            let bytes = self
                .whole_object_bytes(seg_ref, tenant_hash, ReadPhases::SCAN.blocks, accounting)
                .await?;
            self.open_measuring_wanted(seg_ref, bytes, query, columns, accounting)
                .await
                .map(Some)
        }
        .await;
        self.settle_version_refusal(seg_ref, ReadPhases::SCAN.blocks, accounting, result)
            .await
    }

    /// Opens an object above the block-range threshold through one suffix
    /// probe and coalesced ranges over the projected chunks of the blocks the
    /// whole prune keeps, joining two chunks when the gap between them is at
    /// most [`Self::request_cost`]'s time or 64 KiB, whichever is more.
    ///
    /// `admit` is asked before each GET after the probe, with the GETs this
    /// open needs in total and their bytes, as far as it then knows: once the
    /// footer is read, and again once the directories are. When it refuses, or the
    /// object is one this cannot range-read, the object is read whole. Every
    /// GET charges `accounting`.
    pub async fn scan_wanted_ranges(
        &self,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        query: &LogQuery,
        columns: &ColumnSelection,
        admit: &(dyn Fn(ReadBound) -> bool + Send + Sync),
        accounting: &QueryAccounting,
    ) -> Result<Option<WantedOpen>, LogFetchError> {
        if !Self::ts_range_relevant(seg_ref, query.ts_min_ns, query.ts_max_ns) {
            return Ok(None);
        }
        let result = self
            .scan_wanted_ranges_unsettled(seg_ref, tenant_hash, query, columns, admit, accounting)
            .await;
        self.settle_version_refusal(seg_ref, ReadPhases::SCAN.metadata, accounting, result)
            .await
            .map(Some)
    }

    async fn scan_wanted_ranges_unsettled(
        &self,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        query: &LogQuery,
        columns: &ColumnSelection,
        admit: &(dyn Fn(ReadBound) -> bool + Send + Sync),
        accounting: &QueryAccounting,
    ) -> Result<WantedOpen, LogFetchError> {
        let ranges = self
            .block_range
            .clone()
            .with_coalesce_gap(self.wanted_coalesce_gap());
        let fetch_span = tracing::debug_span!(
            "page_fetch",
            signal = "logs",
            s3_requests = tracing::field::Empty,
            s3_bytes = tracing::field::Empty,
            probe_misses = tracing::field::Empty,
        );
        let own = accounting.child();
        let mut stats = BlockRangeStats::default();
        let fetched = ranges
            .fetch_wanted(
                seg_ref,
                tenant_hash,
                query,
                columns,
                admit,
                &own,
                &mut stats,
            )
            .instrument(fetch_span.clone())
            .await?;
        let issued = own.snapshot();
        let wire = issued.s3_bytes(AccountedOp::Get);
        fetch_span.record("s3_requests", issued.s3_requests(AccountedOp::Get));
        fetch_span.record("s3_bytes", wire);
        self.record_probe_misses(&fetch_span, &stats, ProbePhase::Scan);
        let reads = WantedReads {
            probe_gets: stats.probe_gets + stats.metadata_gets,
            probe_bytes: wire.saturating_sub(stats.block_bytes_fetched),
            range_gets: stats.block_range_gets,
            range_bytes: stats.block_bytes_fetched,
            bridged_bytes: stats.block_bridged_bytes,
        };
        let Some((bytes, wanted)) = fetched else {
            let bytes = self
                .whole_object_bytes(seg_ref, tenant_hash, ReadPhases::SCAN.blocks, accounting)
                .await?;
            let (scan, wanted) = self
                .open_measuring_wanted(seg_ref, bytes, query, columns, accounting)
                .await?;
            return Ok(WantedOpen {
                scan,
                wanted,
                ranged: false,
                reads,
            });
        };
        let key = &seg_ref.data_object_key;
        let span = decode_span();
        let (scan, block_job_bytes) = self
            .open_scan_on_gate(
                key,
                &bytes,
                query,
                columns,
                None,
                false,
                &[],
                true,
                accounting,
                &span,
            )
            .await?;
        Ok(WantedOpen {
            scan: self.scan_handle(key, bytes, scan, block_job_bytes, query, span, accounting),
            wanted: Some(wanted),
            ranged: true,
            reads,
        })
    }

    /// Opens a whole object's scan as
    /// [`open_scan_on_gate`](Self::open_scan_on_gate) does, in one gate job
    /// that also measures what the scan wanted.
    async fn open_measuring_wanted(
        &self,
        seg_ref: &SegmentRef,
        bytes: LogObjectBytes,
        query: &LogQuery,
        columns: &ColumnSelection,
        accounting: &QueryAccounting,
    ) -> Result<(LogSegmentScan, Option<WantedBytes>), LogFetchError> {
        let key = &seg_ref.data_object_key;
        let span = decode_span();
        let gap = self.wanted_coalesce_gap();
        let open = {
            let fetcher = self.clone();
            let (seg_ref, bytes) = (seg_ref.clone(), bytes.clone());
            let (query, columns) = (query.clone(), columns.clone());
            let (accounting, span) = (accounting.clone(), span.clone());
            let block_sizes = self.read_gate.is_some();
            move || {
                span.in_scope(|| {
                    let (scan, dirs) = fetcher.open_scan_with_directories(
                        &seg_ref.data_object_key,
                        &bytes,
                        &query,
                        &columns,
                        &accounting,
                    )?;
                    let block_job_bytes = if block_sizes {
                        max_block_uncompressed_len(&bytes, &fetcher.cfg, &accounting)
                    } else {
                        0
                    };
                    let wanted = footer::open_source(&bytes).ok().and_then(|footer| {
                        fetcher.block_range.wanted_of(
                            &seg_ref,
                            &footer,
                            scan.page_dir(),
                            &scan.survivor_block_indices(),
                            columns.resolve(dirs.field_dir()).as_ref(),
                            FilterSections::for_query(&query),
                            gap,
                        )
                    });
                    Ok((scan, block_job_bytes, wanted))
                })
            }
        };
        let opened: Result<_, LogFetchError> = match &self.read_gate {
            None => open(),
            Some(gate) => gate
                .run(
                    ReadSite::LogPostings,
                    JobSize::Bytes(open_job_len(&bytes, true)),
                    open,
                )
                .await
                .map_err(|err| log_gate_failed(key, err))?,
        };
        let (scan, block_job_bytes, wanted) = opened?;
        Ok((
            self.scan_handle(key, bytes, scan, block_job_bytes, query, span, accounting),
            wanted,
        ))
    }
}

impl BlockRangeFetcher {
    /// What a scan wants of an object whose surviving blocks are `survivors`,
    /// judged against the suffix probe's window rather than what any read
    /// holds. `None` when the directories do not describe such a read.
    #[allow(clippy::too_many_arguments)]
    fn wanted_of(
        &self,
        seg_ref: &SegmentRef,
        footer: &footer::LogFooter,
        page_dir: &PageDir,
        survivors: &[usize],
        selected: Option<&HashSet<u32>>,
        filter_sections: FilterSections,
        gap: u64,
    ) -> Option<WantedBytes> {
        let object_bytes = seg_ref.object_size;
        let probe_start = object_bytes.checked_sub(self.effective_suffix_len(object_bytes))?;
        footer.section(kind::PAGE_DIR)?;
        let blocks = footer.section(kind::BLOCKS)?;
        let chunks = projected_page_extents(
            &seg_ref.data_object_key,
            page_dir,
            blocks.offset,
            survivors,
            selected,
        )
        .ok()?;
        let runs: Vec<(u64, u64)> = coalesce_byte_extents(&chunks, gap)
            .iter()
            .map(|r| (r.abs_start, r.abs_end()))
            .collect();
        let outside: Vec<(u64, u64)> = runs
            .iter()
            .copied()
            .filter(|&(start, _)| start < probe_start)
            .collect();
        let cap = chunk_run_cap(&seg_ref.level);
        let sections = section_reads(footer, filter_sections, gap, |start, _| {
            start >= probe_start
        });
        Some(WantedBytes {
            object_bytes,
            wanted_bytes: bound_runs(runs, cap).iter().map(|(s, e)| e - s).sum(),
            ranges: bound_runs(outside, cap).len() as u64,
            section_gets: sections.len() as u64,
            section_bytes: sections.iter().map(|s| s.len).sum(),
        })
    }

    /// The probe, the sections and the chunk ranges of
    /// [`LogSegmentFetcher::scan_wanted_ranges`], coalesced at this fetcher's
    /// gap. `Ok(None)` when the object is to be read whole instead: `admit`
    /// refused, the probe did not hold the footer, or the object has no page
    /// directory. `stats` holds what was issued either way.
    #[allow(clippy::too_many_arguments)]
    async fn fetch_wanted(
        &self,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        query: &LogQuery,
        columns: &ColumnSelection,
        admit: &(dyn Fn(ReadBound) -> bool + Send + Sync),
        accounting: &QueryAccounting,
        stats: &mut BlockRangeStats,
    ) -> Result<Option<(LogObjectBytes, WantedBytes)>, LogFetchError> {
        let key = seg_ref.data_object_key.as_str();
        let total_size = seg_ref.object_size;
        if total_size == 0 {
            return Ok(None);
        }
        let phases = ReadPhases::SCAN;
        let filter_sections = FilterSections::for_query(query);
        let pin = EtagPin::default();
        let mut asm = ObjectAssembler::new(&self.assembly_gauge, total_size);

        let suffix = self.effective_suffix_len(total_size);
        let probe_start = total_size - suffix;
        let reservation = self.reserve_fetch(suffix)?;
        let (probe, outcome) = self
            .cached_extent_outcome(
                seg_ref,
                tenant_hash,
                probe_start,
                suffix,
                GetRange::Suffix(suffix),
                ExtentClass::Probe,
                phases.metadata,
                &pin,
                accounting,
            )
            .await?;
        let live = outcome == ReadOutcome::Fetched;
        stats.probe_gets = u64::from(live);
        if probe_start == 0 {
            settle_held_version(seg_ref, &probe)?;
        }
        let SuffixOutcome::Ready(footer) =
            open_from_suffix(&probe, total_size).map_err(|source| corrupt(key, source))?
        else {
            stats.probe_misses += 1;
            return Ok(None);
        };
        let settled = live
            && self
                .settle_probe(
                    seg_ref,
                    tenant_hash,
                    &footer,
                    probe_start,
                    &probe,
                    outcome,
                    &pin,
                    accounting,
                )
                .await;
        self.hold_placement(
            &mut asm,
            reservation,
            !live || self.admits(ExtentClass::Probe) || settled,
        );
        asm.place(key, probe_start, probe)?;

        let (Some(&blocks), Some(&skip_desc), Some(&page_desc)) = (
            footer.section(kind::BLOCKS),
            footer.section(kind::SKIP_IDX),
            footer.section(kind::PAGE_DIR),
        ) else {
            return Ok(None);
        };
        for desc in [&skip_desc, &page_desc] {
            if !probe_window_covers(desc, total_size, suffix) {
                stats.probe_misses += 1;
            }
        }
        let gap = self.effective_coalesce_gap();
        let sections = section_reads(&footer, filter_sections, gap, |s, e| asm.covers(s, e));
        let with_issued = |reads: &[ByteExtent]| {
            let issued = accounting.snapshot();
            ReadBound {
                requests: issued.s3_requests(AccountedOp::Get),
                bytes: issued.s3_bytes(AccountedOp::Get),
            }
            .saturating_add(ReadBound {
                requests: reads.len() as u64,
                bytes: reads.iter().map(|r| r.len).sum(),
            })
        };
        if !sections.is_empty() && !admit(with_issued(&sections)) {
            return Ok(None);
        }
        self.place_sections_coalesced(
            seg_ref,
            tenant_hash,
            &footer,
            &[skip_desc, page_desc],
            phases.metadata,
            &pin,
            &mut asm,
            accounting,
            stats,
        )
        .await?;
        let skip_raw = self
            .placed_section_raw(key, &asm, &skip_desc, accounting)
            .await?;
        let skip = Arc::new(
            SkipIndex::decode(&skip_raw, MAX_BLOCKS).map_err(|source| corrupt(key, source))?,
        );
        let page_raw = self
            .placed_section_raw(key, &asm, &page_desc, accounting)
            .await?;
        let page_dir = Arc::new(PageDir::decode(&page_raw).map_err(|source| corrupt(key, source))?);
        page_dir
            .validate_extents(blocks.len)
            .map_err(|source| corrupt(key, source))?;
        let field_dir = Arc::new(
            self.place_and_decode_field_dir(
                seg_ref,
                tenant_hash,
                &footer,
                phases.metadata,
                &pin,
                &mut asm,
                accounting,
                stats,
            )
            .await?,
        );
        self.place_scan_sections(
            seg_ref,
            tenant_hash,
            &footer,
            true,
            false,
            filter_sections,
            phases,
            &pin,
            &mut asm,
            accounting,
            stats,
        )
        .await?;

        // The blocks the open itself keeps, POSTINGS and BLOOM included, not
        // the skip index's wider candidate set.
        let resolved = std::sync::OnceLock::new();
        let survivors = self
            .resolve_ordinal_blocks(
                key,
                &asm,
                &skip,
                &page_dir,
                Some(&field_dir),
                OrdinalBlocks {
                    positions: &[],
                    query,
                    resolved: &resolved,
                },
                columns,
                accounting,
            )
            .await?
            .survivors;
        stats.candidate_blocks = survivors.len() as u64;
        let selected = columns.resolve(&field_dir);
        let wanted = self
            .wanted_of(
                seg_ref,
                &footer,
                &page_dir,
                &survivors,
                selected.as_ref(),
                filter_sections,
                gap,
            )
            .ok_or_else(|| corrupt_range(key))?;
        let chunks =
            projected_page_extents(key, &page_dir, blocks.offset, &survivors, selected.as_ref())?;
        let runs = self.bounded_chunk_runs(&seg_ref.level, &chunks, &[], &asm);
        if !runs.is_empty() && !admit(with_issued(&runs)) {
            return Ok(None);
        }
        self.fetch_chunk_ranges(
            seg_ref,
            tenant_hash,
            &pin,
            &chunks,
            &[],
            phases.blocks,
            &mut asm,
            accounting,
            stats,
        )
        .await?;
        let bytes = asm.into_bytes_with(FetchedDirectories {
            skip,
            page_dir,
            field_dir: Some(field_dir),
        });
        Ok(Some((bytes, wanted)))
    }
}

/// The GETs [`BlockRangeFetcher::fetch_wanted`] issues for the sections
/// `covered` does not report held: one per coalesced run of SKIP_IDX and
/// PAGE_DIR, one over STREAM_DIR and FIELD_DIR together, and one per filter
/// section the scan reads. A run that also brings a filter section makes this
/// an upper bound.
fn section_reads(
    footer: &footer::LogFooter,
    filter_sections: FilterSections,
    gap: u64,
    covered: impl Fn(u64, u64) -> bool,
) -> Vec<ByteExtent> {
    let missing = |wanted: &dyn Fn(u32) -> bool| -> Vec<ByteExtent> {
        footer
            .sections
            .iter()
            .filter(|s| wanted(s.kind) && !covered(s.offset, s.offset + s.len))
            .map(|s| ByteExtent {
                abs_start: s.offset,
                len: s.len,
            })
            .collect()
    };
    let mut reads = coalesce_byte_extents(
        &missing(&|k| matches!(k, kind::SKIP_IDX | kind::PAGE_DIR)),
        gap,
    );
    let front = missing(&|k| matches!(k, kind::STREAM_DIR | kind::FIELD_DIR));
    if let Some((start, end)) = extents_span(&front) {
        reads.push(ByteExtent {
            abs_start: start,
            len: end - start,
        });
    }
    reads.extend(missing(&|k| {
        !matches!(
            k,
            kind::BLOCKS
                | kind::KEY_IDX
                | kind::SKIP_IDX
                | kind::PAGE_DIR
                | kind::STREAM_DIR
                | kind::FIELD_DIR
        ) && !filter_sections.skips(k)
    }));
    reads
}
