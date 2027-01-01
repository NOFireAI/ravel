//! Where the CPU time of one L1 metrics part's catalog decode goes
//! (issue #4861), for the `catalog_decode_cost` bin.
//!
//! The explanation the bench was written to test: a selector for one series
//! pays for every sample of the part, because
//! `decode_catalog_matching_v4_charged` decoded the per-sample provenance
//! extension of the whole part before it matched a single series. The decoder
//! now matches first. It still reads the four provenance columns to their end,
//! a few values at a time, and builds and charges records for the samples of
//! the matching series only.
//!
//! [`build_fixture`] writes the L0 flushes of `l1_listing_charge`'s series mix
//! on a grid stated in scrapes per flush, compacts them with
//! `ravel_maintain::compact_bucket` into one part, and keeps that part's three
//! catalog sections in memory. It does so twice: the full part, and one with
//! the same series and about a quarter of the samples. The flushes' creation
//! stamps are spread evenly over their ingest hour.
//!
//! [`measure`] then decodes those bytes through
//! `ravel_segment::decode_catalog_matching_v4_charged`, with no store involved,
//! for the cases in [`CASES`]. The two cases with a regex (issue #5943) go
//! through `ravel_segment::decode_catalog_filtered_v4_charged` with the pairs
//! and the predicate `ravel_query`'s fetcher passes it; the fetcher's own
//! function that calls it is private. The timed region is the decoder call;
//! dropping the entries it returned is outside it. A case's wall time,
//! allocated bytes and `/proc/self/stat` deltas are taken around the same call.
//! `/proc/self/stat` counts CPU time in clock ticks and for the whole process,
//! so a case's CPU figures are means over its repetitions with a resolution of
//! about one tick divided by the repetitions.
//!
//! `peak_charge_bytes` is the peak of what the decoder admits to its
//! `CatalogCharge`: 32 B for each sample of a series it returns, and 0 for a
//! selector that matches nothing and for the listing. It leaves out the
//! sections' inflated length, which the fetcher reserves before the decode.
//!
//! The split of the one-series case times two parts of it alone: inflating the
//! three sections with `ravel_codec::zstd_frame::decompress`, and decoding the
//! four provenance columns into arrays with
//! `ravel_codec::encoding::decode_i64`. Each includes freeing what it
//! allocated. The reader streams the columns instead of decoding them into
//! arrays, so the second time is what that decode would cost, not a part of the
//! one-series case, and the two differences it is subtracted in are negative
//! when it costs more than the whole case does.
//! [`locate_provenance`] finds the columns by the SERIES_META layout in
//! `docs/segment-format.md`. The remainder is a subtraction.
//!
//! [`verdict`] states the rule, fixed before the first measurement.
//! [`check_report`] fails a report whose sample, series or matched counts or
//! whose charge are not the expected ones, or in which a figure is missing or
//! repeated. Times are reported and not banded.

use std::hint::black_box;
use std::time::Instant;

use ravel_codec::encoding::{Enc, decode_i64};
use ravel_object_store::{GetRange, ObjectStoreBackend};
use ravel_promql::{LabelMatcher, MatchOp, matches_series};
use ravel_segment::{
    CatalogCharge, Footer, ReaderLimits, SAMPLE_PROVENANCE_BYTES, SegmentError, SeriesEntryV4,
    decode_catalog_filtered_v4_charged, decode_catalog_matching_v4_charged, open_from_full,
};
use ravel_types::{LabelSet, METRIC_NAME_LABEL};
use serde_json::{Value, json};

use crate::bench_env;
use crate::l1_listing_charge::{
    BucketGrid, ListingChargeError, NS_PER_HOUR, SECTION_LABEL_DICT, SECTION_SERIES_IDS,
    SECTION_SERIES_META, build_bucket_on, compact_window, series_labels,
};

/// Series in the part, the figure of issue #4861's production shape.
pub const DEFAULT_SERIES: usize = 360;
/// Samples in the full part, small enough for a laptop.
pub const DEFAULT_SAMPLES: u64 = 2_000_000;
pub const DEFAULT_SCRAPE_SECS: i64 = 15;
/// Scrapes one L0 flush holds for a series, the figure of issue #4861's
/// production shape.
pub const DEFAULT_SCRAPES_PER_FLUSH: i64 = 11;
/// Timed repetitions per case, the fewest a run accepts.
pub const MIN_REPETITIONS: usize = 7;
/// Untimed decodes before a case's first timed one.
pub const WARMUPS: usize = 2;
/// The fewest flushes in the full part: the quarter part then holds two, and a
/// series found in only one input is copied by the compactor with no
/// provenance.
pub const MIN_FLUSHES: i64 = 8;

/// The label value no series of the fixture carries.
const ABSENT_INSTANCE: &str = "metricsbench-instance-absent";
const INSTANCE_LABEL: &str = "instance";

/// Section compression ids (docs/segment-format.md).
const COMP_NONE: i32 = 0;
const COMP_ZSTD: i32 = 2;

/// Errors of a run.
#[derive(Debug, thiserror::Error)]
pub enum CatalogCostError {
    #[error("{0}")]
    Setup(String),
    #[error("fixture: {0}")]
    Fixture(#[from] ListingChargeError),
    #[error("segment: {0}")]
    Segment(#[from] SegmentError),
}

fn setup(what: &str, e: impl std::fmt::Display) -> CatalogCostError {
    CatalogCostError::Setup(format!("{what}: {e}"))
}

/// One run's shape.
#[derive(Debug, Clone)]
pub struct RunConfig {
    pub series: usize,
    /// Samples wanted in the full part; the part holds the nearest whole
    /// number of flushes.
    pub samples: u64,
    pub scrape_secs: i64,
    pub scrapes_per_flush: i64,
    pub repetitions: usize,
}

impl Default for RunConfig {
    fn default() -> Self {
        Self {
            series: DEFAULT_SERIES,
            samples: DEFAULT_SAMPLES,
            scrape_secs: DEFAULT_SCRAPE_SECS,
            scrapes_per_flush: DEFAULT_SCRAPES_PER_FLUSH,
            repetitions: MIN_REPETITIONS,
        }
    }
}

impl RunConfig {
    fn validate(&self) -> Result<(), CatalogCostError> {
        let fail = |m: String| Err(CatalogCostError::Setup(m));
        if self.series == 0 || self.scrape_secs <= 0 || self.scrapes_per_flush <= 0 {
            return fail(
                "--series, --scrape-secs and --scrapes-per-flush must be positive".to_string(),
            );
        }
        if self.repetitions < MIN_REPETITIONS {
            return fail(format!("--repetitions must be at least {MIN_REPETITIONS}"));
        }
        if self.flushes(PartSize::Full) < MIN_FLUSHES {
            return fail(format!(
                "--samples ({}) fills fewer than {MIN_FLUSHES} flushes of {} series by {} scrapes",
                self.samples, self.series, self.scrapes_per_flush
            ));
        }
        Ok(())
    }

    /// L0 flushes compacted into the part of `size`.
    pub fn flushes(&self, size: PartSize) -> i64 {
        let per_flush = (self.series as u64).saturating_mul(self.scrapes_per_flush as u64);
        let full = (self.samples + per_flush / 2)
            .checked_div(per_flush)
            .and_then(|n| i64::try_from(n).ok())
            .unwrap_or(0);
        match size {
            PartSize::Full => full,
            PartSize::Quarter => (full + 2) / 4,
        }
    }

    fn grid(&self, size: PartSize) -> BucketGrid {
        let flushes = self.flushes(size);
        BucketGrid {
            series: self.series,
            scrape_secs: self.scrape_secs,
            steps: flushes * self.scrapes_per_flush,
            steps_per_flush: self.scrapes_per_flush,
            created_step_ns: NS_PER_HOUR / (flushes + 1),
        }
    }

    /// Samples the part of `size` holds.
    pub fn part_samples(&self, size: PartSize) -> u64 {
        self.series as u64 * (self.flushes(size) * self.scrapes_per_flush) as u64
    }
}

/// Which of the run's two parts a case decodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartSize {
    Full,
    Quarter,
}

impl PartSize {
    pub fn name(self) -> &'static str {
        match self {
            PartSize::Full => "full",
            PartSize::Quarter => "quarter",
        }
    }
}

/// What a case selects and how it charges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaseKind {
    /// Case a: an equality whose value is not in the part's dictionary.
    AbsentValue,
    /// Case b: an equality one series matches.
    OneSeries,
    /// Case c: an equality on `__name__` every series of one metric matches.
    WholeMetric,
    /// Case d: case b's selector through a charge that decodes no provenance.
    ListingOneSeries,
    /// An equality on `__name__` and a regex on `instance`, which one series
    /// matches (issue #5943).
    Mixed,
    /// [`Mixed`](Self::Mixed) with a regex on `__name__` too, so no matcher is
    /// an equality. The same series matches.
    RegexOnly,
}

impl CaseKind {
    pub fn name(self) -> &'static str {
        match self {
            CaseKind::AbsentValue => "a_absent_value",
            CaseKind::OneSeries => "b_one_series",
            CaseKind::WholeMetric => "c_whole_metric",
            CaseKind::ListingOneSeries => "d_listing_one_series",
            CaseKind::Mixed => "mixed",
            CaseKind::RegexOnly => "regex_only",
        }
    }

    /// Whether a matcher of the case is a regex.
    fn has_regex(self) -> bool {
        matches!(self, CaseKind::Mixed | CaseKind::RegexOnly)
    }

    /// What the case's charge returns from `decodes_provenance`.
    pub fn decodes_provenance(self) -> bool {
        !matches!(self, CaseKind::ListingOneSeries)
    }
}

/// Every case of a run, in measuring order.
pub const CASES: [(PartSize, CaseKind); 9] = [
    (PartSize::Full, CaseKind::AbsentValue),
    (PartSize::Full, CaseKind::OneSeries),
    (PartSize::Full, CaseKind::WholeMetric),
    (PartSize::Full, CaseKind::ListingOneSeries),
    (PartSize::Quarter, CaseKind::AbsentValue),
    (PartSize::Quarter, CaseKind::OneSeries),
    (PartSize::Quarter, CaseKind::ListingOneSeries),
    (PartSize::Full, CaseKind::Mixed),
    (PartSize::Full, CaseKind::RegexOnly),
];

/// The matchers a case selects by, and how many of the fixture's own label
/// sets match them.
#[derive(Debug, Clone)]
struct Selector {
    matchers: Vec<LabelMatcher>,
    matches: u64,
}

impl Selector {
    /// The `(name, value)` pairs of the equalities among the matchers.
    fn equals(&self) -> Vec<(&str, &str)> {
        self.matchers
            .iter()
            .filter(|m| m.op == MatchOp::Eq)
            .map(|m| (m.name.as_str(), m.value.as_str()))
            .collect()
    }
}

fn selector(labels: &[LabelSet], kind: CaseKind) -> Result<Selector, CatalogCostError> {
    let first = labels
        .first()
        .ok_or_else(|| CatalogCostError::Setup("the bucket holds no series".to_string()))?;
    let of_first = |name: &str| {
        first
            .iter()
            .find(|l| l.name == name)
            .map(|l| l.value.clone())
            .ok_or_else(|| CatalogCostError::Setup(format!("the first series has no {name}")))
    };
    let regex = |name: &str, pattern: String| {
        LabelMatcher::regex(name, pattern).map_err(|e| setup(name, e))
    };
    // The fixture's names and values hold no regex metacharacter.
    let instance_regex = || {
        let instance = of_first(INSTANCE_LABEL)?;
        regex(INSTANCE_LABEL, format!("{instance}|{ABSENT_INSTANCE}"))
    };
    let matchers = match kind {
        CaseKind::AbsentValue => vec![LabelMatcher::equal(INSTANCE_LABEL, ABSENT_INSTANCE)],
        CaseKind::OneSeries | CaseKind::ListingOneSeries => {
            vec![LabelMatcher::equal(
                INSTANCE_LABEL,
                of_first(INSTANCE_LABEL)?,
            )]
        }
        CaseKind::WholeMetric => vec![LabelMatcher::equal(
            METRIC_NAME_LABEL,
            of_first(METRIC_NAME_LABEL)?,
        )],
        CaseKind::Mixed => vec![
            LabelMatcher::equal(METRIC_NAME_LABEL, of_first(METRIC_NAME_LABEL)?),
            instance_regex()?,
        ],
        CaseKind::RegexOnly => {
            let metric = of_first(METRIC_NAME_LABEL)?;
            let stem = metric.rsplit_once('_').map_or(metric.as_str(), |(s, _)| s);
            vec![
                regex(METRIC_NAME_LABEL, format!("{stem}_.*"))?,
                instance_regex()?,
            ]
        }
    };
    let matches = labels
        .iter()
        .filter(|set| matches_series(&matchers, set))
        .count() as u64;
    Ok(Selector { matchers, matches })
}

/// One L1 part's catalog sections as stored, and what it holds.
pub struct Part {
    footer: Footer,
    version: u16,
    label_dict: Vec<u8>,
    series_ids: Vec<u8>,
    series_meta: Vec<u8>,
    pub wire_bytes: u64,
    /// Runs over every series.
    pub runs: u64,
    /// Samples in runs that carry per-sample provenance.
    pub flagged_samples: u64,
    /// Inflated length of SERIES_META.
    pub series_meta_inflated: u64,
    pub samples: u64,
    pub series: u64,
}

impl Part {
    fn sections(&self) -> [(u32, &[u8]); 3] {
        [
            (SECTION_LABEL_DICT, &self.label_dict),
            (SECTION_SERIES_IDS, &self.series_ids),
            (SECTION_SERIES_META, &self.series_meta),
        ]
    }

    /// The inflated bytes of SERIES_META.
    pub fn inflate_series_meta(&self) -> Result<Vec<u8>, CatalogCostError> {
        inflate(&self.footer, SECTION_SERIES_META, &self.series_meta)
    }

    /// Every series of the part with its runs' provenance, through the same
    /// decoder the cases time.
    pub fn decode_all(&self) -> Result<Vec<SeriesEntryV4>, CatalogCostError> {
        Ok(self.decode(&[], &mut PeakCharge::new(true))?)
    }

    fn decode(
        &self,
        equals: &[(&str, &str)],
        charge: &mut dyn CatalogCharge,
    ) -> Result<Vec<SeriesEntryV4>, SegmentError> {
        decode_catalog_matching_v4_charged(
            &self.footer,
            self.version,
            &self.label_dict,
            &self.series_ids,
            &self.series_meta,
            equals,
            ReaderLimits::default(),
            charge,
        )
    }

    /// The decode a sample read runs for a matcher set that is not all
    /// non-empty equalities: `equals` are those it holds, and every matcher is
    /// in the predicate.
    fn decode_filtered(
        &self,
        equals: &[(&str, &str)],
        matchers: &[LabelMatcher],
        charge: &mut dyn CatalogCharge,
    ) -> Result<Vec<SeriesEntryV4>, SegmentError> {
        decode_catalog_filtered_v4_charged(
            &self.footer,
            self.version,
            &self.label_dict,
            &self.series_ids,
            &self.series_meta,
            equals,
            &|labels| matches_series(matchers, labels),
            ReaderLimits::default(),
            charge,
        )
        .map(|(entries, _)| entries)
    }

    /// `base_created_unix_ns`, which the created-delta column is relative to.
    pub fn base_created_unix_ns(&self) -> i64 {
        self.footer.base_created_unix_ns
    }
}

/// Inflates one catalog section the way the reader does, without its crc check.
fn inflate(footer: &Footer, kind: u32, stored: &[u8]) -> Result<Vec<u8>, CatalogCostError> {
    let section = footer
        .sections
        .iter()
        .find(|s| s.kind == kind)
        .ok_or_else(|| CatalogCostError::Setup(format!("no section of kind {kind}")))?;
    match section.comp {
        COMP_NONE => Ok(stored.to_vec()),
        COMP_ZSTD => ravel_codec::zstd_frame::decompress(stored, section.uncompressed_len as usize)
            .map_err(|e| setup("inflate", e)),
        other => Err(CatalogCostError::Setup(format!(
            "section kind {kind} has compression {other}, which the split does not time"
        ))),
    }
}

/// The two parts a run decodes.
pub struct Fixture {
    pub config: RunConfig,
    pub full: Part,
    pub quarter: Part,
    labels: Vec<LabelSet>,
}

impl Fixture {
    pub fn part(&self, size: PartSize) -> &Part {
        match size {
            PartSize::Full => &self.full,
            PartSize::Quarter => &self.quarter,
        }
    }
}

/// Builds both parts. The stores and L0 objects are dropped before it returns.
pub async fn build_fixture(config: &RunConfig) -> Result<Fixture, CatalogCostError> {
    config.validate()?;
    Ok(Fixture {
        config: config.clone(),
        full: build_part(&config.grid(PartSize::Full)).await?,
        quarter: build_part(&config.grid(PartSize::Quarter)).await?,
        labels: series_labels(config.series)?,
    })
}

async fn build_part(grid: &BucketGrid) -> Result<Part, CatalogCostError> {
    let bucket = build_bucket_on(grid, None)?;
    let compacted = compact_window(&bucket, grid.window(), u64::MAX >> 1).await?;
    let [part] = compacted.parts.as_slice() else {
        return Err(CatalogCostError::Setup(format!(
            "the bucket compacted into {} parts, expected one: lower --samples",
            compacted.parts.len()
        )));
    };
    let object = compacted
        .store
        .get(&part.data_object_key, GetRange::Full)
        .await
        .map_err(|e| setup("get part", e))?
        .data;
    let location = open_from_full(&object, ReaderLimits::default())?;
    let footer = location.footer;
    let section = |kind: u32| {
        footer
            .sections
            .iter()
            .find(|s| s.kind == kind)
            .and_then(|s| object.get(s.offset as usize..(s.offset + s.len) as usize))
            .map(<[u8]>::to_vec)
            .ok_or_else(|| {
                CatalogCostError::Setup(format!(
                    "the part has no catalog section of kind {kind}; a part of many series \
                     carries the chunked catalog, which this bench does not decode"
                ))
            })
    };
    let (label_dict, series_ids, series_meta) = (
        section(SECTION_LABEL_DICT)?,
        section(SECTION_SERIES_IDS)?,
        section(SECTION_SERIES_META)?,
    );
    let mut built = Part {
        version: location.version,
        label_dict,
        series_ids,
        series_meta,
        wire_bytes: object.len() as u64,
        runs: 0,
        flagged_samples: 0,
        series_meta_inflated: 0,
        samples: 0,
        series: 0,
        footer,
    };
    let inflated = built.inflate_series_meta()?;
    let blocks = locate_provenance(&inflated)?;
    built.series_meta_inflated = inflated.len() as u64;
    built.runs = blocks.flagged_runs.len() as u64;
    built.flagged_samples = blocks.flagged_samples as u64;
    let listed = built.decode(&[], &mut PeakCharge::new(false))?;
    built.series = listed.len() as u64;
    built.samples = listed.iter().map(|e| u64::from(e.entry.sample_count)).sum();
    Ok(built)
}

/// A [`CatalogCharge`] that admits everything and keeps the peak admitted.
struct PeakCharge {
    decodes_provenance: bool,
    live: u64,
    peak: u64,
}

impl PeakCharge {
    fn new(decodes_provenance: bool) -> Self {
        Self {
            decodes_provenance,
            live: 0,
            peak: 0,
        }
    }
}

impl CatalogCharge for PeakCharge {
    fn admit(&mut self, bytes: u64) -> bool {
        self.live += bytes;
        self.peak = self.peak.max(self.live);
        true
    }

    fn release(&mut self, bytes: u64) {
        self.live = self.live.saturating_sub(bytes);
    }

    fn decodes_provenance(&self) -> bool {
        self.decodes_provenance
    }
}

/// Where SERIES_META's per-sample provenance columns lie in its inflated bytes.
pub struct ProvenanceBlocks {
    /// The presence column, one flag per run.
    pub flagged_runs: Vec<bool>,
    /// Samples in the flagged runs, the value count of each column.
    pub flagged_samples: usize,
    /// Created delta, writer epoch, writer seq and in-page index: each
    /// column's encoding and the range of its payload.
    pub columns: [(Enc, std::ops::Range<usize>); 4],
}

impl ProvenanceBlocks {
    /// Decodes the four columns of the inflated section `meta` into arrays, in
    /// the order the reader reads them.
    pub fn decode(&self, meta: &[u8]) -> Result<[Vec<i64>; 4], CatalogCostError> {
        let column = |i: usize| {
            let (enc, range) = &self.columns[i];
            let payload = meta
                .get(range.clone())
                .ok_or_else(|| CatalogCostError::Setup("column out of bounds".to_string()))?;
            decode_i64(*enc, payload, self.flagged_samples)
                .map_err(|e| setup("provenance column", e))
        };
        Ok([column(0)?, column(1)?, column(2)?, column(3)?])
    }
}

/// A cursor over SERIES_META's inflated bytes.
struct MetaCursor<'a> {
    meta: &'a [u8],
    pos: usize,
}

impl MetaCursor<'_> {
    fn truncated() -> CatalogCostError {
        CatalogCostError::Setup("SERIES_META ends early".to_string())
    }

    fn take(&mut self, len: usize) -> Result<std::ops::Range<usize>, CatalogCostError> {
        let end = self
            .pos
            .checked_add(len)
            .filter(|&end| end <= self.meta.len())
            .ok_or_else(Self::truncated)?;
        let range = self.pos..end;
        self.pos = end;
        Ok(range)
    }

    fn u32(&mut self) -> Result<u32, CatalogCostError> {
        let range = self.take(4)?;
        let bytes: [u8; 4] = self.meta[range].try_into().map_err(|_| Self::truncated())?;
        Ok(u32::from_le_bytes(bytes))
    }

    fn varint(&mut self) -> Result<usize, CatalogCostError> {
        let mut rest = self.meta.get(self.pos..).ok_or_else(Self::truncated)?;
        let before = rest.len();
        // The same LEB128 form as the segment format's varint.
        let value =
            prost::encoding::decode_varint(&mut rest).map_err(|e| setup("SERIES_META", e))?;
        self.pos += before - rest.len();
        usize::try_from(value).map_err(|e| setup("SERIES_META", e))
    }

    fn block(&mut self) -> Result<std::ops::Range<usize>, CatalogCostError> {
        let len = self.varint()?;
        self.take(len)
    }

    fn column(&mut self) -> Result<(Enc, std::ops::Range<usize>), CatalogCostError> {
        let block = self.block()?;
        let tag = self
            .meta
            .get(block.start)
            .filter(|_| !block.is_empty())
            .ok_or_else(Self::truncated)?;
        let enc = Enc::from_u8(*tag).map_err(|e| setup("column tag", e))?;
        Ok((enc, block.start + 1..block.end))
    }
}

/// Finds the provenance columns in the inflated whole-section SERIES_META
/// `meta` by the layout docs/segment-format.md states: the schema dictionary,
/// `run_total`, sixteen length-prefixed blocks, then the presence column and
/// the four sample columns, which must end at the section's end.
pub fn locate_provenance(meta: &[u8]) -> Result<ProvenanceBlocks, CatalogCostError> {
    /// Block 8, `run_sample_count`, counted from zero.
    const RUN_SAMPLE_COUNT: usize = 7;
    let mut at = MetaCursor { meta, pos: 0 };
    at.u32()?;
    for _ in 0..at.u32()? {
        for _ in 0..at.varint()? {
            at.varint()?;
        }
    }
    let run_total = at.u32()? as usize;
    let mut sample_counts = 0..0;
    for block in 0..16 {
        let range = at.block()?;
        if block == RUN_SAMPLE_COUNT {
            sample_counts = range;
        }
    }
    let (presence_enc, presence) = at.column()?;
    let columns = [at.column()?, at.column()?, at.column()?, at.column()?];
    if at.pos != meta.len() {
        return Err(CatalogCostError::Setup(format!(
            "the provenance columns end at {} of SERIES_META's {} bytes",
            at.pos,
            meta.len()
        )));
    }
    let flagged_runs: Vec<bool> = decode_i64(presence_enc, &meta[presence], run_total)
        .map_err(|e| setup("presence column", e))?
        .into_iter()
        .map(|flag| flag == 1)
        .collect();
    let mut counts = MetaCursor {
        meta: &meta[sample_counts],
        pos: 0,
    };
    let mut flagged_samples = 0usize;
    for &flagged in &flagged_runs {
        let count = counts.varint()?;
        if flagged {
            flagged_samples += count;
        }
    }
    Ok(ProvenanceBlocks {
        flagged_runs,
        flagged_samples,
        columns,
    })
}

/// What the running binary's allocator is, and how to read the bytes it has
/// handed out so far. The binary owns its global allocator, so it passes this.
#[derive(Clone, Copy)]
pub struct AllocProbe {
    pub allocator: &'static str,
    /// Bytes allocated since the process started; `None` when the allocator does not count.
    pub allocated_bytes: Option<fn() -> u64>,
}

/// `utime`, `stime` and `minflt` of this process.
#[derive(Clone, Copy)]
struct ProcStat {
    user_ticks: u64,
    system_ticks: u64,
    minor_faults: u64,
}

fn proc_stat() -> Option<ProcStat> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    parse_proc_stat(&stat)
}

/// Reads fields 10, 14 and 15 of a `/proc/<pid>/stat` line. Field 2 is the
/// command name in parentheses and may hold spaces, so fields are counted from
/// the last `)`, after which field 3 comes first.
fn parse_proc_stat(stat: &str) -> Option<ProcStat> {
    let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
    let field = |number: usize| fields.get(number - 3)?.parse().ok();
    Some(ProcStat {
        minor_faults: field(10)?,
        user_ticks: field(14)?,
        system_ticks: field(15)?,
    })
}

/// Nanoseconds in one `/proc/self/stat` clock tick, from the `AT_CLKTCK` entry
/// of the auxiliary vector.
fn tick_ns() -> Option<u64> {
    const AT_CLKTCK: usize = 17;
    const WORD: usize = std::mem::size_of::<usize>();
    let auxv = std::fs::read("/proc/self/auxv").ok()?;
    let words: Vec<usize> = auxv
        .as_chunks::<WORD>()
        .0
        .iter()
        .map(|word| usize::from_ne_bytes(*word))
        .collect();
    let hz = words
        .as_chunks::<2>()
        .0
        .iter()
        .find(|[key, _]| *key == AT_CLKTCK)
        .map(|[_, value]| *value as u64)?;
    1_000_000_000u64.checked_div(hz)
}

/// What the repetitions of one timed call cost.
#[derive(Debug, Clone, Copy)]
pub struct Cost {
    pub median_ns: u64,
    pub min_ns: u64,
    /// Means over the repetitions, `None` where /proc/self/stat is not readable.
    pub user_cpu_ns: Option<u64>,
    pub system_cpu_ns: Option<u64>,
    pub minor_faults: Option<u64>,
    /// Median over the repetitions.
    pub allocated_bytes: Option<u64>,
}

/// The middle value, or the mean of the middle two.
fn median(values: &mut [u64]) -> u64 {
    values.sort_unstable();
    let mid = values.len() / 2;
    match values.len() {
        0 => 0,
        n if n % 2 == 1 => values[mid],
        _ => values[mid - 1].midpoint(values[mid]),
    }
}

/// Runs `call` [`WARMUPS`] times and then `repetitions` times timed. Its
/// result is dropped outside the timed region; the last one is returned.
fn time_reps<T>(
    repetitions: usize,
    probe: AllocProbe,
    mut call: impl FnMut() -> Result<T, CatalogCostError>,
) -> Result<(Cost, T), CatalogCostError> {
    let tick = tick_ns();
    let mut last = black_box(call()?);
    for _ in 1..WARMUPS {
        drop(last);
        last = black_box(call()?);
    }
    let mut times = Vec::with_capacity(repetitions);
    let mut allocated = Vec::with_capacity(repetitions);
    let mut spent = Some((0u64, 0u64, 0u64));
    for _ in 0..repetitions {
        drop(last);
        let stat_before = proc_stat();
        let allocated_before = probe.allocated_bytes.map(|read| read());
        let start = Instant::now();
        last = black_box(call()?);
        let elapsed = start.elapsed();
        let allocated_after = probe.allocated_bytes.map(|read| read());
        let stat_after = proc_stat();
        times.push(u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX));
        if let (Some(before), Some(after)) = (allocated_before, allocated_after) {
            allocated.push(after - before);
        }
        spent = match (spent, stat_before, stat_after) {
            (Some((user, system, faults)), Some(before), Some(after)) => Some((
                user + (after.user_ticks - before.user_ticks),
                system + (after.system_ticks - before.system_ticks),
                faults + (after.minor_faults - before.minor_faults),
            )),
            _ => None,
        };
    }
    let reps = repetitions.max(1) as u64;
    let cpu = |ticks: u64| tick.map(|ns| ticks * ns / reps);
    Ok((
        Cost {
            min_ns: times.iter().copied().min().unwrap_or(0),
            median_ns: median(&mut times),
            user_cpu_ns: spent.and_then(|s| cpu(s.0)),
            system_cpu_ns: spent.and_then(|s| cpu(s.1)),
            minor_faults: spent.map(|s| s.2 / reps),
            allocated_bytes: (!allocated.is_empty()).then(|| median(&mut allocated)),
        },
        last,
    ))
}

/// One case's figures.
#[derive(Debug, Clone)]
pub struct CaseFigures {
    pub size: PartSize,
    pub kind: CaseKind,
    pub cost: Cost,
    pub samples: u64,
    pub flagged_samples: u64,
    pub series: u64,
    pub matched_series: u64,
    pub series_meta_stored_bytes: u64,
    pub series_meta_inflated_bytes: u64,
    pub peak_charge_bytes: u64,
}

impl CaseFigures {
    fn per_sample(&self, figure: u64) -> f64 {
        figure as f64 / self.samples.max(1) as f64
    }

    pub fn peak_charge_per_sample(&self) -> f64 {
        self.per_sample(self.peak_charge_bytes)
    }
}

/// Times one case over `fixture`'s part of `size`.
pub fn measure_case(
    fixture: &Fixture,
    size: PartSize,
    kind: CaseKind,
    probe: AllocProbe,
) -> Result<CaseFigures, CatalogCostError> {
    let part = fixture.part(size);
    let selector = selector(&fixture.labels, kind)?;
    let equals = selector.equals();
    let mut peak = 0;
    let (cost, entries) = time_reps(fixture.config.repetitions, probe, || {
        let mut charge = PeakCharge::new(kind.decodes_provenance());
        let entries = if kind.has_regex() {
            part.decode_filtered(&equals, &selector.matchers, &mut charge)?
        } else {
            part.decode(&equals, &mut charge)?
        };
        peak = charge.peak;
        Ok(entries)
    })?;
    Ok(CaseFigures {
        size,
        kind,
        cost,
        samples: part.samples,
        flagged_samples: part.flagged_samples,
        series: part.series,
        matched_series: entries.len() as u64,
        series_meta_stored_bytes: part.series_meta.len() as u64,
        series_meta_inflated_bytes: part.series_meta_inflated,
        peak_charge_bytes: peak,
    })
}

/// The one-series case on the full part, split.
#[derive(Debug, Clone)]
pub struct Split {
    /// Inflating the three sections alone, and freeing them.
    pub inflate: Cost,
    /// Decoding the four provenance columns alone, and freeing them.
    pub columns: Cost,
    /// Each column's encoding and payload bytes, in column order.
    pub encodings: Vec<(String, u64)>,
}

/// Times the two measured parts of [`Split`] over `part`.
pub fn measure_split(
    part: &Part,
    repetitions: usize,
    probe: AllocProbe,
) -> Result<Split, CatalogCostError> {
    let (inflate_cost, ()) = time_reps(repetitions, probe, || {
        let mut held = Vec::with_capacity(3);
        for (kind, stored) in part.sections() {
            held.push(inflate(&part.footer, kind, stored)?);
        }
        black_box(&held);
        Ok(())
    })?;
    let meta = part.inflate_series_meta()?;
    let blocks = locate_provenance(&meta)?;
    let (columns, ()) = time_reps(repetitions, probe, || {
        black_box(&blocks.decode(&meta)?);
        Ok(())
    })?;
    Ok(Split {
        inflate: inflate_cost,
        columns,
        encodings: blocks
            .columns
            .iter()
            .map(|(enc, payload)| (format!("{enc:?}"), payload.len() as u64))
            .collect(),
    })
}

/// The median times the verdict is drawn from, in nanoseconds.
#[derive(Debug, Clone, Copy)]
pub struct VerdictTimes {
    /// Case a on the full part.
    pub absent: u64,
    /// Case b on the full part.
    pub one_series: u64,
    /// Case d on the full part.
    pub listing: u64,
    /// Case b on the quarter part.
    pub quarter_one_series: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Holds,
    Partly,
    Fails,
}

impl Verdict {
    pub fn name(self) -> &'static str {
        match self {
            Verdict::Holds => "holds",
            Verdict::Partly => "partly",
            Verdict::Fails => "fails",
        }
    }
}

/// Whether the explanation holds, on median times:
///
/// - holds: b is at least 5 times d, and a and b differ by less than 15 % of
///   b, and b on the quarter part is between 0.15 and 0.40 of b, both ends
///   included;
/// - fails: d is more than half of b;
/// - partly: anything else.
///
/// The rule was fixed for the decoder that built a record for every sample,
/// and is kept as it was. The decoder that replaced it was expected to give
/// fails or partly. Measured 2027-01-01 over 14,398,560 samples in 360 series,
/// it gives partly with jemalloc, where b is 2.8 times d, and holds with the
/// system allocator, where it is 5.8 times. Before, b was 34 and 70 times d. It
/// can still hold because b still grows with the samples of the part and not
/// with what matches: every column is read to its end. The verdict is about
/// that shape; the size of the cost is `median_ns`.
pub fn verdict(times: &VerdictTimes) -> Verdict {
    let b = u128::from(times.one_series);
    let d = u128::from(times.listing);
    let quarter = u128::from(times.quarter_one_series) * 100;
    let apart = u128::from(times.absent.abs_diff(times.one_series)) * 100;
    if b >= 5 * d && apart < 15 * b && (15 * b..=40 * b).contains(&quarter) {
        Verdict::Holds
    } else if 2 * d > b {
        Verdict::Fails
    } else {
        Verdict::Partly
    }
}

/// A whole run.
pub struct RunReport {
    pub config: RunConfig,
    pub allocator: &'static str,
    pub full_wire_bytes: u64,
    pub full_runs: u64,
    pub cases: Vec<CaseFigures>,
    pub split: Split,
}

impl RunReport {
    fn median_of(&self, size: PartSize, kind: CaseKind) -> u64 {
        self.cases
            .iter()
            .find(|c| c.size == size && c.kind == kind)
            .map_or(0, |c| c.cost.median_ns)
    }

    pub fn verdict_times(&self) -> VerdictTimes {
        VerdictTimes {
            absent: self.median_of(PartSize::Full, CaseKind::AbsentValue),
            one_series: self.median_of(PartSize::Full, CaseKind::OneSeries),
            listing: self.median_of(PartSize::Full, CaseKind::ListingOneSeries),
            quarter_one_series: self.median_of(PartSize::Quarter, CaseKind::OneSeries),
        }
    }
}

/// Measures every case of [`CASES`] and the split.
pub fn measure(fixture: &Fixture, probe: AllocProbe) -> Result<RunReport, CatalogCostError> {
    let cases = CASES
        .iter()
        .map(|&(size, kind)| measure_case(fixture, size, kind, probe))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(RunReport {
        config: fixture.config.clone(),
        allocator: probe.allocator,
        full_wire_bytes: fixture.full.wire_bytes,
        full_runs: fixture.full.runs,
        cases,
        split: measure_split(&fixture.full, fixture.config.repetitions, probe)?,
    })
}

/// The figures every case carries, each exactly once.
pub const CASE_FIGURES: [&str; 15] = [
    "median_ns",
    "min_ns",
    "ns_per_sample",
    "samples",
    "flagged_samples",
    "series",
    "matched_series",
    "series_meta_stored_bytes",
    "series_meta_inflated_bytes",
    "peak_charge_bytes",
    "peak_charge_per_sample_bytes",
    "allocated_bytes",
    "user_cpu_ns",
    "system_cpu_ns",
    "minor_faults",
];

/// The case figures read from /proc/self/stat, null off Linux.
pub const LINUX_FIGURES: [&str; 3] = ["user_cpu_ns", "system_cpu_ns", "minor_faults"];

/// The figures of the split, each exactly once in the report.
pub const SPLIT_FIGURES: [&str; 6] = [
    "inflate_sections",
    "provenance_columns",
    "remainder",
    "provenance_total",
    "provenance_records_and_frees",
    "outside_provenance",
];

/// The ratios the verdict is drawn from, each exactly once in the report.
pub const VERDICT_FIGURES: [&str; 3] = [
    "one_series_over_listing",
    "absent_from_one_series_percent",
    "quarter_over_full",
];

/// The report as one JSON document.
pub fn report_json(report: &RunReport) -> Value {
    let cases: Vec<Value> = report
        .cases
        .iter()
        .map(|c| {
            json!({
                "part": c.size.name(),
                "case": c.kind.name(),
                "median_ns": c.cost.median_ns,
                "min_ns": c.cost.min_ns,
                "ns_per_sample": c.per_sample(c.cost.median_ns),
                "samples": c.samples,
                "flagged_samples": c.flagged_samples,
                "series": c.series,
                "matched_series": c.matched_series,
                "series_meta_stored_bytes": c.series_meta_stored_bytes,
                "series_meta_inflated_bytes": c.series_meta_inflated_bytes,
                "peak_charge_bytes": c.peak_charge_bytes,
                "peak_charge_per_sample_bytes": c.peak_charge_per_sample(),
                "allocated_bytes": c.cost.allocated_bytes,
                "user_cpu_ns": c.cost.user_cpu_ns,
                "system_cpu_ns": c.cost.system_cpu_ns,
                "minor_faults": c.cost.minor_faults,
            })
        })
        .collect();
    let times = report.verdict_times();
    let signed = |v: u64| i64::try_from(v).unwrap_or(i64::MAX);
    let (b, d) = (signed(times.one_series), signed(times.listing));
    let inflate = signed(report.split.inflate.median_ns);
    let columns = signed(report.split.columns.median_ns);
    let ratio = |a: u64, b: u64| a as f64 / b.max(1) as f64;
    let measured = |ns: i64, what: &str| json!({"ns": ns, "basis": "measured", "what": what});
    let derived = |ns: i64, what: &str| json!({"ns": ns, "basis": "derived", "what": what});
    json!({
        "bench": "catalog_decode_cost",
        "issue": 4861,
        "call": "ravel_segment::decode_catalog_matching_v4_charged",
        "call_with_regex": "ravel_segment::decode_catalog_filtered_v4_charged",
        "host": {
            "git_commit": bench_env::git_commit(),
            "arch": std::env::consts::ARCH,
            "cpu_model": bench_env::cpu_model(),
            "available_parallelism":
                std::thread::available_parallelism().map_or(0, std::num::NonZero::get),
            "allocator": report.allocator,
            "optimized": !cfg!(debug_assertions),
            "proc_stat_tick_ns": tick_ns(),
        },
        "shape": {
            "scrape_secs": report.config.scrape_secs,
            "scrapes_per_flush": report.config.scrapes_per_flush,
            "full_flushes": report.config.flushes(PartSize::Full),
            "quarter_flushes": report.config.flushes(PartSize::Quarter),
            "full_part_wire_bytes": report.full_wire_bytes,
            "full_part_runs": report.full_runs,
            "warmups": WARMUPS,
            "repetitions": report.config.repetitions,
        },
        "bands": {
            "peak_charge": "exactly kept_record_bytes for each sample of a matched series, \
                            0 for the listing",
            "kept_record_bytes": SAMPLE_PROVENANCE_BYTES,
        },
        "cases": cases,
        "split_of_b_one_series": {
            "statistic": "median",
            "inflate_sections":
                measured(inflate, "zstd inflation of LABEL_DICT, SERIES_IDS and SERIES_META"),
            "provenance_columns":
                measured(columns, "decode_i64 of the four provenance columns into arrays"),
            "remainder": derived(b - inflate - columns, "b - inflate_sections - provenance_columns"),
            "provenance_total": derived(b - d, "b - d"),
            "provenance_records_and_frees": derived(b - d - columns, "b - d - provenance_columns"),
            "outside_provenance": measured(d, "case d on the full part"),
            "column_encodings": report.split.encodings.iter()
                .map(|(enc, bytes)| json!({"enc": enc, "payload_bytes": bytes}))
                .collect::<Vec<_>>(),
        },
        "verdict_inputs": {
            "statistic": "median",
            "one_series_over_listing": ratio(times.one_series, times.listing),
            "absent_from_one_series_percent":
                100.0 * ratio(times.absent.abs_diff(times.one_series), times.one_series),
            "quarter_over_full": ratio(times.quarter_one_series, times.one_series),
        },
        "verdict": verdict(&times).name(),
    })
}

/// A human table of the report.
pub fn report_table(report: &RunReport) -> String {
    let ms = |ns: u64| ns as f64 / 1e6;
    let opt_ms = |ns: Option<u64>| ns.map_or("-".to_string(), |v| format!("{:.1}", ms(v)));
    let opt = |v: Option<u64>| v.map_or("-".to_string(), |v| v.to_string());
    let mut out = format!(
        "catalog_decode_cost: {} repetitions after {WARMUPS} warm-ups, {} allocator\n\
         {:>7} {:>20} {:>10} {:>10} {:>8} {:>10} {:>6} {:>7} {:>9} {:>11} {:>9} {:>9} {:>8}\n",
        report.config.repetitions,
        report.allocator,
        "part",
        "case",
        "median ms",
        "min ms",
        "ns/smp",
        "samples",
        "series",
        "matched",
        "chg/smp",
        "alloc B",
        "user ms",
        "sys ms",
        "faults",
    );
    for c in &report.cases {
        out.push_str(&format!(
            "{:>7} {:>20} {:>10.3} {:>10.3} {:>8.3} {:>10} {:>6} {:>7} {:>9.2} {:>11} {:>9} \
             {:>9} {:>8}\n",
            c.size.name(),
            c.kind.name(),
            ms(c.cost.median_ns),
            ms(c.cost.min_ns),
            c.per_sample(c.cost.median_ns),
            c.samples,
            c.series,
            c.matched_series,
            c.peak_charge_per_sample(),
            opt(c.cost.allocated_bytes),
            opt_ms(c.cost.user_cpu_ns),
            opt_ms(c.cost.system_cpu_ns),
            opt(c.cost.minor_faults),
        ));
    }
    let times = report.verdict_times();
    out.push_str(&format!(
        "split of b: {:.3} ms inflation, {:.3} ms provenance columns; d is {:.3} ms of {:.3} ms\n\
         verdict: {}\n",
        ms(report.split.inflate.median_ns),
        ms(report.split.columns.median_ns),
        ms(times.listing),
        ms(times.one_series),
        verdict(&times).name(),
    ));
    out
}

/// What [`check_report`] holds the counts of `config`'s report to, taken from
/// the configured grid and the fixture's label sets, not from a decode.
pub struct Expected {
    series: u64,
    cases: Vec<ExpectedCase>,
}

/// One entry of [`CASES`].
struct ExpectedCase {
    /// Samples in the part.
    samples: u64,
    matched: u64,
    /// The peak charge: a record for each sample of each matched series.
    charge: u64,
}

impl Expected {
    pub fn of(config: &RunConfig) -> Result<Self, CatalogCostError> {
        let labels = series_labels(config.series)?;
        let cases = CASES
            .iter()
            .map(|&(size, kind)| {
                let samples = config.part_samples(size);
                let matched = selector(&labels, kind)?.matches;
                // The grid gives every series the same number of samples.
                let kept = if kind.decodes_provenance() {
                    matched * (samples / config.series as u64)
                } else {
                    0
                };
                Ok(ExpectedCase {
                    samples,
                    matched,
                    charge: kept * SAMPLE_PROVENANCE_BYTES,
                })
            })
            .collect::<Result<Vec<_>, CatalogCostError>>()?;
        Ok(Self {
            series: config.series as u64,
            cases,
        })
    }
}

/// Checks the rendered report `text`. Every figure of [`CASE_FIGURES`] appears
/// once per case of [`CASES`]; those of [`SPLIT_FIGURES`] and
/// [`VERDICT_FIGURES`] and the verdict appear once. The sample, flagged sample,
/// series and matched counts and the peak charge equal `expected`, the charge
/// per sample is that charge over the samples, and the verdict is the one the
/// case medians give. Returns every violation.
pub fn check_report(text: &str, expected: &Expected) -> Result<(), Vec<String>> {
    let doc: Value = match serde_json::from_str(text) {
        Ok(doc) => doc,
        Err(e) => return Err(vec![format!("report is not JSON: {e}")]),
    };
    let mut failures = Vec::new();
    // A key repeated inside one object survives `from_str` as its last value,
    // so the raw text is counted.
    let mut count = |figure: &str, want: usize| {
        let seen = text.matches(&format!("\"{figure}\":")).count();
        if seen != want {
            failures.push(format!("{figure}: emitted {seen} times, expected {want}"));
        }
    };
    for figure in CASE_FIGURES {
        count(figure, CASES.len());
    }
    for figure in SPLIT_FIGURES.iter().chain(&VERDICT_FIGURES) {
        count(figure, 1);
    }
    count("verdict", 1);

    for figure in SPLIT_FIGURES {
        let entry = &doc["split_of_b_one_series"][figure];
        let basis = entry["basis"].as_str();
        if !entry["ns"].is_i64() || !matches!(basis, Some("measured" | "derived")) {
            failures.push(format!("{figure}: no time with a basis"));
        }
    }
    for figure in VERDICT_FIGURES {
        if !doc["verdict_inputs"][figure].is_number() {
            failures.push(format!("{figure}: not a number"));
        }
    }

    let none = Vec::new();
    let entries = doc["cases"].as_array().unwrap_or(&none);
    let counts_allocations = doc["host"]["allocator"] != "jemalloc";
    let mut medians = Vec::with_capacity(CASES.len());
    for (&(size, kind), case) in CASES.iter().zip(&expected.cases) {
        let at = format!("{} {}", size.name(), kind.name());
        let matching: Vec<&Value> = entries
            .iter()
            .filter(|e| e["part"] == size.name() && e["case"] == kind.name())
            .collect();
        let [entry] = matching.as_slice() else {
            failures.push(format!(
                "{at}: {} entries, expected exactly one",
                matching.len()
            ));
            continue;
        };
        for figure in CASE_FIGURES {
            let nullable = (LINUX_FIGURES.contains(&figure) && !cfg!(target_os = "linux"))
                || (figure == "allocated_bytes" && !counts_allocations);
            if !entry[figure].is_number() && !(nullable && entry[figure].is_null()) {
                failures.push(format!("{at}: {figure} is not a number"));
            }
        }
        for (figure, want) in [
            ("samples", case.samples),
            ("flagged_samples", case.samples),
            ("series", expected.series),
            ("matched_series", case.matched),
            ("peak_charge_bytes", case.charge),
        ] {
            if entry[figure].as_u64() != Some(want) {
                failures.push(format!(
                    "{at}: {figure} is {}, expected {want}",
                    entry[figure]
                ));
            }
        }
        let per_sample = entry["peak_charge_per_sample_bytes"]
            .as_f64()
            .unwrap_or(f64::NAN);
        let want = case.charge as f64 / case.samples.max(1) as f64;
        if (per_sample - want).abs().partial_cmp(&1e-9) != Some(std::cmp::Ordering::Less) {
            failures.push(format!(
                "{at}: peak charge per sample is {per_sample} B, expected {want}"
            ));
        }
        medians.extend(entry["median_ns"].as_u64().map(|ns| ((size, kind), ns)));
    }
    let median_of = |size, kind| {
        medians
            .iter()
            .find(|(case, _)| *case == (size, kind))
            .map(|&(_, ns)| ns)
    };
    if let (Some(absent), Some(one_series), Some(listing), Some(quarter_one_series)) = (
        median_of(PartSize::Full, CaseKind::AbsentValue),
        median_of(PartSize::Full, CaseKind::OneSeries),
        median_of(PartSize::Full, CaseKind::ListingOneSeries),
        median_of(PartSize::Quarter, CaseKind::OneSeries),
    ) {
        let want = verdict(&VerdictTimes {
            absent,
            one_series,
            listing,
            quarter_one_series,
        });
        if doc["verdict"] != want.name() {
            failures.push(format!(
                "verdict is {}, the case medians give {}",
                doc["verdict"],
                want.name()
            ));
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures)
    }
}

#[cfg(test)]
mod tests {
    use super::{median, parse_proc_stat};

    #[test]
    fn proc_stat_fields_are_counted_after_the_command_name() {
        let line = "42 (a b) c) R 1 2 3 4 5 6 700 8 9 10 1100 1200 13 14";
        let stat = parse_proc_stat(line);
        assert_eq!(
            stat.map(|s| (s.minor_faults, s.user_ticks, s.system_ticks)),
            Some((700, 1100, 1200))
        );
    }

    #[test]
    fn the_median_is_the_middle_or_the_mean_of_the_middle_two() {
        assert_eq!(median(&mut [9, 1, 5]), 5);
        assert_eq!(median(&mut [9, 1, 5, 7]), 6);
    }
}
