//! S1c (issue #5263, docs/adrs/5255-persistent-count-index.md decisions 7 and
//! 11): the shipping count-index builder in the census. Report-only: nothing
//! in production calls this module, and nothing it builds leaves memory.
//!
//! Per compaction output the census groups, [`S1cSeed`] decodes the rows of
//! the output's served objects and writes them as L0 inputs of the same
//! `(shard, ingest_hour_bucket)` into a [`MemoryStore`]: rows are dealt round
//! robin to [`S1cGeometry::seed_writers`] writers, each input closing at
//! [`S1cGeometry::seed_input_rows`] rows, so every input spans the output's
//! streams as ingest flushes do. [`run_output`] then compacts that bucket with
//! `ravel_maintain::compact_bucket`, the code a server compaction runs, at the
//! cell's [`S1cGeometry`]: `count_index_build` on at the builder budget, the
//! stored-target probe and its reuse at the geometry's stored target, and the
//! level-2 worker count the compactor derives itself. The scatter route is
//! off, because it builds no index.
//!
//! The reference is the unbounded census ([`super::CensusBuilder`]) over the
//! parts that compaction published, read back in part order, so the builder
//! and the census number the same blocks. An abandoned or not-built output
//! counts as not indexed in every coverage row, and its block count is the
//! census's: an abandoned builder's `total_blocks` counts only the blocks it
//! committed before it gave up.
//!
//! The build CPU is process CPU around each compaction, the index-on run
//! minus the index-off run of the same seeded inputs, paired per repeat.

use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use ravel_codec::count_index::{CountIndexBuilder, CountIndexOutput};
use ravel_codec::didx::{CountIndexBinding, CountIndexMeta, CoveredObject, encode_count_index};
use ravel_codec::tokenizer::{TOKENIZER_ID as CODEC_TOKENIZER_ID, for_each_token_bytes};
use ravel_commit::keys;
use ravel_commit::record::{self, NewCommitRecord};
use ravel_logseg::{
    ColumnSelection, LogRecord, ObjectIdentity, Predicate, RlogConfig, RlogReader, RlogWriter,
};
use ravel_maintain::{
    Bucket, CompactionOutcome, CompactorConfig, CountIndexReport, CountIndexResult,
    DEFAULT_COUNT_INDEX_BUILDER_BUDGET_BYTES, FixedClock, MergeMemoryTracker, RequestLedger,
    ResolvedL1PartMemoryTarget, compact_bucket, deduct_count_index_budget,
    host_memory_budget_bytes, merge_memory_budget_bytes,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::commit::v1::CompactionRecord;
use ravel_types::{Signal, TenantHash};
use serde::Serialize;
use uuid::Uuid;

use super::count_index::{
    ExpectRows, TermDigest, counts_digest, decide_band, parse_expect_rows, single_token,
};
use super::{CensusBuilder, CensusConfig, Decision, Figure, OutputKey};

const NS_PER_HOUR: i64 = 3_600_000_000_000;

/// The stored-size cap of the server-parts geometry: `--max-l1-part-bytes
/// 5500000`, the cap A2, C2 and D2 were compacted at (ADR-5255, "How A2 was
/// compacted").
pub const SERVER_PART_BYTES: u64 = 5_500_000;
/// Writers the seeded rows are dealt to, round robin.
pub const SEED_WRITERS: usize = 16;
/// Rows at which a seeded L0 input closes.
pub const SEED_INPUT_ROWS: usize = 65_536;
/// META's builder id on the encoded index whose bytes `s1c_ci_share` counts.
pub const BUILDER_ID: &str = "ravel-bench-s1c";

/// Count index share at or under which a cell may go, and above which it
/// stops (ADR-5255 decision 11, `5165.md:364`).
pub const S1C_GO_SHARE: f64 = 0.02;
pub const S1C_STOP_SHARE: f64 = 0.04;
/// Build CPU over the same encode without the sink, µs per row.
pub const S1C_GO_CPU_US_PER_ROW: f64 = 2.5;
pub const S1C_STOP_CPU_US_PER_ROW: f64 = 4.0;

/// The compaction settings one cell runs at.
#[derive(Clone, Debug, Serialize)]
pub struct S1cGeometry {
    /// The server-parts geometry: parts close on the stored-target probe at
    /// [`SERVER_PART_BYTES`]. Otherwise the CLI's: the derived memory target,
    /// which also sets the stored target to itself.
    pub server_parts: bool,
    /// `count_index_builder_budget_bytes`.
    pub budget_bytes: u64,
    /// `rlog_l1_part_memory_target_bytes`.
    pub memory_target_bytes: u64,
    /// Where the memory target came from: `derived`, `fallback` or `flag`.
    pub memory_target_source: &'static str,
    /// `rlog_max_l1_part_bytes`, the stored-size target the probe closes on.
    pub stored_target_bytes: u64,
    /// The two-level merge's scratch root.
    pub scratch_dir: PathBuf,
    pub seed_writers: usize,
    pub seed_input_rows: usize,
}

impl S1cGeometry {
    /// The production settings of one geometry, as `ravel-cli maintain`
    /// derives them for one merge at a time (`build_compactor_config`): the
    /// RLOG memory target from `host_memory_total_bytes` less the overhead
    /// reserve, the merge cursor budget and the builder budget, and the
    /// stored target following it, or [`SERVER_PART_BYTES`] with
    /// `server_parts`. The level-2 worker count is left to the compactor's own
    /// derivation.
    pub fn production(
        server_parts: bool,
        host_memory_total_bytes: Option<u64>,
        scratch_dir: PathBuf,
    ) -> Self {
        let budget = DEFAULT_COUNT_INDEX_BUILDER_BUDGET_BYTES;
        let base = CompactorConfig::default();
        let memory_budget = host_memory_total_bytes.map(|total| {
            deduct_count_index_budget(
                merge_memory_budget_bytes(
                    host_memory_budget_bytes(total),
                    base.merge_cursor_budget_bytes,
                ),
                true,
                budget,
                1,
            )
        });
        let target = ResolvedL1PartMemoryTarget::resolve(
            None,
            memory_budget,
            1,
            ravel_maintain::config::DEFAULT_CLAIM_LEASE_DURATION,
        );
        let mut config = base;
        target.apply_to(&mut config);
        let stored_target_bytes = if server_parts {
            SERVER_PART_BYTES
        } else {
            config.rlog_stored_target_bytes()
        };
        S1cGeometry {
            server_parts,
            budget_bytes: budget,
            memory_target_bytes: config.rlog_memory_target_bytes(),
            memory_target_source: target.source_name(),
            stored_target_bytes,
            scratch_dir,
            seed_writers: SEED_WRITERS,
            seed_input_rows: SEED_INPUT_ROWS,
        }
    }

    /// The compactor configuration of one run, with the build on or off.
    pub fn config(
        &self,
        build: bool,
        report: &CountIndexReport,
        tracker: &MergeMemoryTracker,
        ledger: &RequestLedger,
    ) -> CompactorConfig {
        let base = CompactorConfig::default();
        CompactorConfig {
            merge_memory_tracker: Some(tracker.clone()),
            request_ledger: Some(ledger.clone()),
            scratch_dir: Some(self.scratch_dir.clone()),
            rlog_scatter_route: false,
            // An output of one served object seeds one input when it holds
            // under `seed_input_rows` rows.
            min_compaction_inputs: 1,
            rlog_l1_part_memory_target_bytes: Some(self.memory_target_bytes),
            rlog_max_l1_part_bytes: Some(self.stored_target_bytes),
            max_l1_part_bytes: if self.server_parts {
                self.stored_target_bytes
            } else {
                base.max_l1_part_bytes
            },
            count_index_build: build,
            count_index_builder_budget_bytes: self.budget_bytes,
            count_index_report: build.then(|| report.clone()),
            ..base
        }
    }

    pub fn name(&self) -> &'static str {
        if self.server_parts {
            "server_parts"
        } else {
            "cli_parts"
        }
    }
}

/// `--expect-indexed TOKEN=N`: the outputs that must index the token for its
/// coverage row to go.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ExpectIndexed {
    pub token: String,
    pub outputs: u64,
}

/// Parses `TOKEN=N` as [`parse_expect_rows`] does, `N` an output count.
pub fn parse_expect_indexed(s: &str) -> Result<ExpectIndexed, String> {
    let e = parse_expect_rows(s).map_err(|e| e.replace("--expect-rows", "--expect-indexed"))?;
    Ok(ExpectIndexed {
        token: e.token,
        outputs: e.rows,
    })
}

/// The tokens S1c reports coverage for, in order and each once: the single
/// tokens of `terms`, then the tokens of `expect_rows` and `expect_indexed`
/// not already named.
pub fn s1c_tokens(
    terms: &[String],
    expect_rows: &[ExpectRows],
    expect_indexed: &[ExpectIndexed],
) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let named = terms
        .iter()
        .filter_map(|t| single_token(t))
        .map(|t| String::from_utf8_lossy(&t).into_owned())
        .chain(expect_rows.iter().map(|e| e.token.clone()))
        .chain(expect_indexed.iter().map(|e| e.token.clone()));
    for t in named {
        if !out.contains(&t) {
            out.push(t);
        }
    }
    out
}

/// One output's rows written as L0 inputs into a fresh store.
pub struct S1cSeed {
    tenant: TenantHash,
    output: OutputKey,
    writers: usize,
    input_rows: usize,
    store: MemoryStore,
    pending: Vec<Vec<LogRecord>>,
    deal: usize,
    next_seq: u64,
    rows: u64,
    source_objects: u64,
    source_bytes: u64,
}

/// What [`S1cSeed::finish`] seeded.
pub struct SeededOutput {
    pub tenant: TenantHash,
    pub output: OutputKey,
    pub store: MemoryStore,
    pub rows: u64,
    pub inputs: u64,
    pub source_objects: u64,
    pub source_bytes: u64,
}

impl S1cSeed {
    pub fn new(tenant: TenantHash, output: OutputKey, geometry: &S1cGeometry) -> Self {
        let writers = geometry.seed_writers.max(1);
        S1cSeed {
            tenant,
            output,
            writers,
            input_rows: geometry.seed_input_rows.max(1),
            store: MemoryStore::new(),
            pending: vec![Vec::new(); writers],
            deal: 0,
            next_seq: 1,
            rows: 0,
            source_objects: 0,
            source_bytes: 0,
        }
    }

    /// Decodes every row of one served object of the output and deals it to
    /// the writers, writing each input that fills.
    pub async fn add_object(&mut self, key: &str, bytes: &[u8]) -> Result<(), String> {
        let cfg = RlogConfig::default();
        let reader = RlogReader::new(bytes, &cfg).map_err(|e| format!("{key}: open: {e}"))?;
        let mut scan = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .map_err(|e| format!("{key}: scan: {e}"))?;
        while let Some(rows) = scan
            .next_block(bytes)
            .map_err(|e| format!("{key}: decode: {e}"))?
        {
            for row in rows {
                let w = self.deal % self.writers;
                self.deal += 1;
                self.rows += 1;
                self.pending[w].push(row);
                if self.pending[w].len() >= self.input_rows {
                    let records = std::mem::take(&mut self.pending[w]);
                    self.write_input(records).await?;
                }
            }
        }
        self.source_objects += 1;
        self.source_bytes += bytes.len() as u64;
        Ok(())
    }

    /// Writes every partly filled input.
    pub async fn finish(mut self) -> Result<SeededOutput, String> {
        for w in 0..self.writers {
            let records = std::mem::take(&mut self.pending[w]);
            if !records.is_empty() {
                self.write_input(records).await?;
            }
        }
        Ok(SeededOutput {
            tenant: self.tenant,
            output: self.output,
            store: self.store,
            rows: self.rows,
            inputs: self.next_seq - 1,
            source_objects: self.source_objects,
            source_bytes: self.source_bytes,
        })
    }

    async fn write_input(&mut self, records: Vec<LogRecord>) -> Result<(), String> {
        let seq = self.next_seq;
        self.next_seq += 1;
        let writer_id =
            Uuid::from_u128(0x5263_0000_0000_0000_0000_0000_0000_0000 | u128::from(seq));
        let OutputKey {
            shard,
            ingest_hour_bucket: hour,
        } = self.output;
        let identity = ObjectIdentity {
            tenant_hash: self.tenant.0,
            shard,
            writer_id: writer_id.into_bytes(),
            writer_epoch: 1,
            writer_seq: seq,
        };
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        let mut streams = std::collections::BTreeSet::new();
        for r in &records {
            min_ts = min_ts.min(r.ts_ns);
            max_ts = max_ts.max(r.ts_ns);
            streams.insert(r.stream_id);
        }
        let rows = records.len() as u64;
        let mut w = RlogWriter::new(RlogConfig::default(), identity);
        for r in records {
            w.push(r)
                .map_err(|e| format!("seed input {seq}: push: {e}"))?;
        }
        let bytes = w
            .finish()
            .map_err(|e| format!("seed input {seq}: finish: {e}"))?;
        let version = u32::from(
            ravel_logseg::footer::trailer_version(&bytes)
                .map_err(|e| format!("seed input {seq}: trailer: {e}"))?,
        );
        let content_hash = *blake3::hash(&bytes).as_bytes();
        let ingest_ns = i64::from(hour) * NS_PER_HOUR + i64::try_from(seq).unwrap_or(0) * 1_000;
        let rec = record::build(NewCommitRecord {
            tenant_hash: self.tenant,
            signal: Signal::Logs,
            shard,
            writer_id,
            writer_epoch: 1,
            writer_seq: seq,
            object_size: bytes.len() as u64,
            content_hash,
            sample_count: rows,
            series_count: streams.len() as u64,
            min_event_ts_ns: min_ts,
            max_event_ts_ns: max_ts,
            min_ingest_ts_ns: ingest_ns,
            max_ingest_ts_ns: ingest_ns,
            segment_format_version: version,
            created_unix_ns: ingest_ns,
            ingest_hour_bucket: hour,
        })
        .map_err(|e| format!("seed input {seq}: commit record: {e}"))?;
        let data_key = keys::data_key(
            &self.tenant,
            Signal::Logs,
            shard,
            writer_id,
            1,
            seq,
            &content_hash,
        )
        .map_err(|e| format!("seed input {seq}: data key: {e}"))?;
        self.store
            .put(
                &data_key,
                Bytes::from(bytes),
                PutOptions::create_if_absent(),
            )
            .await
            .map_err(|e| format!("put {data_key}: {e}"))?;
        let commit_key =
            keys::commit_key_for_record(&rec).map_err(|e| format!("commit key: {e}"))?;
        self.store
            .put(
                &commit_key,
                record::encode(&rec),
                PutOptions::create_if_absent(),
            )
            .await
            .map_err(|e| format!("put {commit_key}: {e}"))?;
        Ok(())
    }
}

/// What the builder came to for one output, from its [`CountIndexResult`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum S1cResult {
    Indexed,
    /// The builder abandoned the output's index; it counts as not indexed.
    Abandoned {
        cause: String,
    },
    NotBuilt {
        reason: String,
    },
}

impl S1cResult {
    pub fn label(&self) -> String {
        match self {
            S1cResult::Indexed => "indexed".to_string(),
            S1cResult::Abandoned { cause } => format!("abandoned({cause})"),
            S1cResult::NotBuilt { reason } => format!("not_built({reason})"),
        }
    }
}

/// One coverage token in one output.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct S1cTerm {
    pub token: String,
    /// Rows holding the token in the output, from the census.
    pub rows: u64,
    /// The output's index holds the token.
    pub indexed: bool,
    /// The index's `rows_total` for the token; 0 when not indexed.
    pub rows_indexed: u64,
}

/// One compaction output's S1c run.
#[derive(Clone, Debug, Serialize)]
pub struct S1cOutput {
    pub output: OutputKey,
    pub source_objects: u64,
    pub inputs: u64,
    /// Rows and blocks of the published parts, from the census.
    pub rows: u64,
    pub blocks: u64,
    /// Each published part's block count, in part order.
    pub part_blocks: Vec<u32>,
    pub parts: u64,
    /// Parts closed by the stored-target probe (its bytes reused) and by the
    /// memory target; the rest close at the end of a range.
    pub probe_closed_parts: u64,
    pub memory_closed_parts: u64,
    pub probes_run: u64,
    /// Zero for a single-level merge.
    pub level1_groups: u64,
    /// The level-2 workers the compactor ran, each with its own builder; 1
    /// for a single-level merge.
    pub builders: u64,
    pub result: S1cResult,
    /// The abandoned builder's `total_blocks`, kept for the report only.
    pub abandoned_total_blocks: Option<u64>,
    pub indexed_terms: u64,
    pub passing_terms: u64,
    pub share_bytes: u64,
    pub evictions: u64,
    pub room_refusals: u64,
    pub filter_refusals: u64,
    pub tracked_peak_bytes: u64,
    pub merge_peak_bytes: u64,
    /// Indexed terms whose counts differ from the census's, plus 1 when the
    /// index's block count differs from the census's.
    pub mismatches: u64,
    /// The encoded `.cidx` bytes; 0 when not indexed.
    pub index_bytes: u64,
    /// The largest staging any published part takes, restaged from its rows.
    pub peak_staged_bytes: u64,
    /// Parts whose restaging the share refused; their peak is a lower bound.
    pub staged_capped_parts: u64,
    pub terms: Vec<S1cTerm>,
    /// Process CPU of each repeat's index-on and index-off compaction.
    pub cpu_on_s: Vec<f64>,
    pub cpu_off_s: Vec<f64>,
    #[serde(skip)]
    pub index: Option<CountIndexOutput>,
    #[serde(skip)]
    pub census_passing: Vec<TermDigest>,
}

impl S1cOutput {
    pub fn indexed(&self) -> bool {
        self.result == S1cResult::Indexed
    }

    /// Recomputes [`Self::mismatches`] from [`Self::index`] against the
    /// census.
    pub fn recheck(&mut self) -> Result<(), String> {
        self.mismatches = match &self.index {
            Some(out) => exactness_mismatches(out, &self.census_passing, self.blocks)?,
            None => 0,
        };
        Ok(())
    }

    /// `s1c_output ...`: the per-output table row.
    pub fn line(&self) -> String {
        format!(
            "s1c_output shard={} hour={} source_objects={} inputs={} rows={} blocks={} parts={} \
             probe_closed_parts={} memory_closed_parts={} probes_run={} level1_groups={} \
             builders={} result={} indexed_terms={} passing_terms={} share_bytes={} \
             evicted_terms={} room_refusals={} filter_refusals={} tracked_peak_bytes={} \
             merge_peak_bytes={} mismatches={} index_bytes={} peak_staged_bytes={} \
             staged_capped_parts={}",
            self.output.shard,
            self.output.ingest_hour_bucket,
            self.source_objects,
            self.inputs,
            self.rows,
            self.blocks,
            self.parts,
            self.probe_closed_parts,
            self.memory_closed_parts,
            self.probes_run,
            self.level1_groups,
            self.builders,
            self.result.label(),
            self.indexed_terms,
            self.passing_terms,
            self.share_bytes,
            self.evictions,
            self.room_refusals,
            self.filter_refusals,
            self.tracked_peak_bytes,
            self.merge_peak_bytes,
            self.mismatches,
            self.index_bytes,
            self.peak_staged_bytes,
            self.staged_capped_parts,
        )
    }
}

/// Indexed terms of `out` whose block count, `rows_total` or any per-block
/// count differs from the unbounded census's `passing` terms (term order),
/// or that the census does not hold as passing; plus 1 when `out`'s block
/// count is not the census's `census_blocks`.
pub fn exactness_mismatches(
    out: &CountIndexOutput,
    passing: &[TermDigest],
    census_blocks: u64,
) -> Result<u64, String> {
    let mut n = u64::from(out.total_blocks != census_blocks);
    for t in &out.terms {
        let counts: Vec<(u64, u64)> = t.counts.iter().collect::<Result<_, _>>().map_err(|e| {
            format!(
                "index counts of {:?}: {e}",
                String::from_utf8_lossy(&t.term)
            )
        })?;
        let rows: u64 = counts.iter().map(|c| c.1).sum();
        let same = passing
            .binary_search_by(|d| d.term.as_ref().cmp(t.term.as_slice()))
            .ok()
            .and_then(|i| passing.get(i))
            .is_some_and(|d| {
                d.df == t.df
                    && counts.len() as u64 == t.df
                    && rows == t.rows_total
                    && counts_digest(&counts) == d.digest
            });
        if !same {
            n += 1;
        }
    }
    Ok(n)
}

/// A fresh store holding `template`'s objects; the bytes are shared.
async fn copy_of(template: &MemoryStore) -> Result<MemoryStore, String> {
    let store = MemoryStore::new();
    for meta in list_all(template, "")
        .await
        .map_err(|e| format!("list: {e}"))?
    {
        let got = template
            .get(&meta.key, GetRange::Full)
            .await
            .map_err(|e| format!("get {}: {e}", meta.key))?;
        store
            .put(&meta.key, got.data, PutOptions::default())
            .await
            .map_err(|e| format!("put {}: {e}", meta.key))?;
    }
    Ok(store)
}

fn process_cpu_s() -> f64 {
    let ts = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    ts.tv_sec as f64 + ts.tv_nsec as f64 / 1e9
}

struct Compacted {
    store: MemoryStore,
    cpu_s: f64,
    results: Vec<CountIndexResult>,
    tracker: MergeMemoryTracker,
    ledger: RequestLedger,
}

async fn compact_once(
    seeded: &SeededOutput,
    geometry: &S1cGeometry,
    build: bool,
) -> Result<Compacted, String> {
    let store = copy_of(&seeded.store).await?;
    let report = CountIndexReport::new();
    let tracker = MergeMemoryTracker::new();
    let ledger = RequestLedger::new();
    let config = geometry.config(build, &report, &tracker, &ledger);
    let hour = seeded.output.ingest_hour_bucket;
    let clock = FixedClock::new((i64::from(hour) + 3) * NS_PER_HOUR);
    let bucket = Bucket::new(seeded.tenant, Signal::Logs, seeded.output.shard, hour);
    let t0 = process_cpu_s();
    let outcome = compact_bucket(&store, &clock, &config, &bucket)
        .await
        .map_err(|e| format!("compact shard {} hour {hour}: {e}", seeded.output.shard))?;
    let cpu_s = process_cpu_s() - t0;
    if !matches!(outcome, CompactionOutcome::Compacted { .. }) {
        return Err(format!(
            "compact shard {} hour {hour}: {outcome:?}",
            seeded.output.shard
        ));
    }
    Ok(Compacted {
        store,
        cpu_s,
        results: report.take_outputs(),
        tracker,
        ledger,
    })
}

async fn compaction_record(
    store: &MemoryStore,
    seeded: &SeededOutput,
) -> Result<CompactionRecord, String> {
    let prefix = keys::commit_shard_hour_prefix(
        &seeded.tenant,
        Signal::Logs,
        seeded.output.shard,
        seeded.output.ingest_hour_bucket,
    )
    .map_err(|e| format!("prefix: {e}"))?;
    let mut found = Vec::new();
    for meta in list_all(store, &prefix)
        .await
        .map_err(|e| format!("list {prefix}: {e}"))?
    {
        if matches!(
            keys::partition_bucket_entry(&meta.key),
            Ok(keys::BucketEntry::CompactionRecord(_))
        ) {
            found.push(meta.key);
        }
    }
    let [key] = found.as_slice() else {
        return Err(format!(
            "{} compaction records under {prefix}, expected 1",
            found.len()
        ));
    };
    let got = store
        .get(key, GetRange::Full)
        .await
        .map_err(|e| format!("get {key}: {e}"))?;
    record::decode_compaction(&got.data).map_err(|e| format!("decode {key}: {e}"))
}

/// The largest staging one part takes: its rows staged into a builder of
/// `share` bytes, the staged part's heap bytes read at each block's end.
/// `true` beside it when the share refused the staging before the part
/// ended, so the figure is a lower bound.
fn restage_part(key: &str, bytes: &[u8], share: u64) -> Result<(u64, bool), String> {
    let mut b = CountIndexBuilder::new(share, CODEC_TOKENIZER_ID)
        .map_err(|e| format!("{key}: restage builder: {e}"))?;
    let mut staged = b.stage_part();
    let mut peak = 0u64;
    let mut capped = false;
    let mut tokens: Vec<Vec<u8>> = Vec::new();
    super::scan_object(key, bytes, &RlogConfig::default(), |_, view| {
        if capped {
            return Ok(());
        }
        let mut step = b.stage_begin_block(&mut staged);
        for i in 0..view.surviving_count() {
            if step.is_err() {
                break;
            }
            tokens.clear();
            if let Some(body) = view.body(i) {
                for_each_token_bytes(body, |t| tokens.push(t.to_vec()));
            }
            step = b.stage_row(&mut staged, tokens.iter());
            peak = peak.max(staged.heap_bytes());
        }
        if step.is_ok() {
            step = b.stage_end_block(&mut staged);
        }
        peak = peak.max(staged.heap_bytes());
        if step.is_err() || b.is_abandoned() {
            capped = true;
        }
        Ok(())
    })?;
    let _ = b.discard_staged(staged);
    Ok((peak, capped))
}

/// One output's S1c: `repeat` pairs of compactions of `seeded`, index on and
/// off, alternating which runs first; the first index-on run is the one
/// compared with the census of the parts it published. `tokens` are the
/// coverage tokens ([`s1c_tokens`]).
pub async fn run_output(
    seeded: &SeededOutput,
    geometry: &S1cGeometry,
    tokens: &[String],
    repeat: usize,
) -> Result<S1cOutput, String> {
    if repeat == 0 {
        return Err("--repeat must be at least 1".into());
    }
    let mut cpu_on_s = Vec::with_capacity(repeat);
    let mut cpu_off_s = Vec::with_capacity(repeat);
    let mut analysed: Option<S1cOutput> = None;
    for pass in 0..repeat {
        let order = if pass % 2 == 0 {
            [true, false]
        } else {
            [false, true]
        };
        for build in order {
            let run = compact_once(seeded, geometry, build).await?;
            if build {
                cpu_on_s.push(run.cpu_s);
                // Analysed at once, so its store is dropped before the next
                // compaction copies the inputs again.
                if analysed.is_none() {
                    analysed = Some(analyse(run, seeded, geometry, tokens).await?);
                }
            } else {
                if !run.results.is_empty() {
                    return Err("the index-off compaction reported a count index".into());
                }
                cpu_off_s.push(run.cpu_s);
            }
        }
    }
    let mut out = analysed.ok_or("no index-on compaction ran")?;
    out.cpu_on_s = cpu_on_s;
    out.cpu_off_s = cpu_off_s;
    Ok(out)
}

/// The figures of one index-on compaction `run` against the census of the
/// parts it published; the CPU vectors are left empty.
async fn analyse(
    run: Compacted,
    seeded: &SeededOutput,
    geometry: &S1cGeometry,
    tokens: &[String],
) -> Result<S1cOutput, String> {
    let rec = compaction_record(&run.store, seeded).await?;

    // The census of the published parts, in part order: the order OBJECTS
    // lists them and the builders number their blocks in.
    let mut parts: Vec<_> = rec.parts.iter().collect();
    parts.sort_by_key(|p| p.part_index);
    let mut census_builder = CensusBuilder::new(CensusConfig {
        indexing: true,
        count_index: true,
        query_terms: tokens.to_vec(),
        ..CensusConfig::default()
    });
    let cfg = RlogConfig::default();
    let share = geometry
        .budget_bytes
        .max(ravel_codec::count_index::MIN_SHARE_BYTES);
    let (mut peak_staged, mut capped) = (0u64, 0u64);
    let mut covered = Vec::with_capacity(parts.len());
    for p in &parts {
        let key = keys::reconstruct_l1_part_key(&rec, p).map_err(|e| format!("part key: {e}"))?;
        let got = run
            .store
            .get(&key, GetRange::Full)
            .await
            .map_err(|e| format!("get {key}: {e}"))?;
        super::census_object(&mut census_builder, &key, &got.data, &cfg)?;
        let (peak, cap) = restage_part(&key, &got.data, share)?;
        peak_staged = peak_staged.max(peak);
        capped += u64::from(cap);
        covered.push(*blake3::hash(&got.data).as_bytes());
    }
    let census = census_builder.finish()?;
    if census.rows != seeded.rows {
        return Err(format!(
            "shard {} hour {}: the parts hold {} rows, the seeded inputs {}",
            seeded.output.shard, seeded.output.ingest_hour_bucket, census.rows, seeded.rows
        ));
    }
    let part_blocks: Vec<u32> = census.objects.iter().map(|o| o.blocks).collect();

    let [result] = run.results.as_slice() else {
        return Err(format!(
            "{} count index results for one output, expected 1",
            run.results.len()
        ));
    };
    let report = run.ledger.report();
    let mut out = S1cOutput {
        output: seeded.output,
        source_objects: seeded.source_objects,
        inputs: seeded.inputs,
        rows: census.rows,
        blocks: census.blocks,
        part_blocks,
        parts: parts.len() as u64,
        probe_closed_parts: run.tracker.stored_target_flushes(),
        memory_closed_parts: run.tracker.memory_target_flushes(),
        probes_run: run.tracker.probes_run(),
        level1_groups: report.level1_groups,
        builders: report.level2_workers.max(1),
        result: S1cResult::Indexed,
        abandoned_total_blocks: None,
        indexed_terms: 0,
        passing_terms: 0,
        share_bytes: 0,
        evictions: 0,
        room_refusals: 0,
        filter_refusals: 0,
        tracked_peak_bytes: 0,
        merge_peak_bytes: 0,
        mismatches: 0,
        index_bytes: 0,
        peak_staged_bytes: peak_staged,
        staged_capped_parts: capped,
        terms: Vec::new(),
        cpu_on_s: Vec::new(),
        cpu_off_s: Vec::new(),
        index: None,
        census_passing: census.count_index.passing.clone(),
    };
    match result {
        CountIndexResult::NotBuilt { reason } => {
            out.result = S1cResult::NotBuilt {
                reason: (*reason).to_string(),
            };
        }
        CountIndexResult::Built(built) => {
            let s = &built.stats;
            out.passing_terms = s.passing_terms;
            out.share_bytes = s.share_bytes;
            out.evictions = s.evictions;
            out.room_refusals = s.room_refusals;
            out.filter_refusals = s.filter_refusals;
            out.tracked_peak_bytes = s.peak_accounted_bytes;
            out.merge_peak_bytes = s.merge_peak_bytes;
            match &built.abandoned {
                Some(cause) => {
                    out.result = S1cResult::Abandoned {
                        cause: format!("{cause:?}"),
                    };
                    out.abandoned_total_blocks = Some(built.total_blocks);
                }
                None => {
                    out.indexed_terms = built.terms.len() as u64;
                    out.index_bytes =
                        encoded_index_bytes(&rec, &covered, &out.part_blocks, built, geometry)?;
                    out.index = Some(built.clone());
                }
            }
        }
    }
    out.recheck()?;
    out.terms = coverage(tokens, &census.count_index.terms, out.index.as_ref());
    Ok(out)
}

/// The length of `built` encoded as the `.cidx` object of `rec`.
fn encoded_index_bytes(
    rec: &CompactionRecord,
    covered: &[[u8; 32]],
    part_blocks: &[u32],
    built: &CountIndexOutput,
    geometry: &S1cGeometry,
) -> Result<u64, String> {
    let tenant_hash: [u8; 16] = rec
        .tenant_hash
        .as_slice()
        .try_into()
        .map_err(|_| "record tenant hash is not 16 bytes")?;
    let input_set_hash: [u8; 32] = rec
        .input_set_hash
        .as_slice()
        .try_into()
        .map_err(|_| "record input set hash is not 32 bytes")?;
    let binding = CountIndexBinding {
        tenant_hash,
        signal: u32::try_from(rec.signal).map_err(|_| "record signal is negative")?,
        shard: rec.shard,
        ingest_hour: rec.ingest_hour_bucket,
        input_set_hash,
    };
    let objects: Vec<CoveredObject> = covered
        .iter()
        .zip(part_blocks)
        .map(|(h, b)| CoveredObject {
            content_hash: *h,
            block_count: *b,
        })
        .collect();
    let meta = CountIndexMeta {
        builder_budget_bytes: geometry.budget_bytes,
        builder_id: BUILDER_ID.to_string(),
    };
    encode_count_index(&binding, &objects, built, &meta)
        .map(|e| e.bytes.len() as u64)
        .map_err(|e| format!("encode the index: {e}"))
}

/// Each token's rows in the output (from the census's term figures) and
/// whether `index`, an index that was not abandoned, holds it.
fn coverage(
    tokens: &[String],
    census_terms: &[super::count_index::CiTermFigures],
    index: Option<&CountIndexOutput>,
) -> Vec<S1cTerm> {
    tokens
        .iter()
        .map(|tok| {
            let rows = census_terms
                .iter()
                .find(|t| t.token == *tok)
                .map_or(0, |t| t.rows_total);
            let hit = index.and_then(|out| {
                out.terms
                    .binary_search_by(|t| t.term.as_slice().cmp(tok.as_bytes()))
                    .ok()
                    .and_then(|i| out.terms.get(i))
            });
            S1cTerm {
                token: tok.clone(),
                rows,
                indexed: hit.is_some(),
                rows_indexed: hit.map_or(0, |t| t.rows_total),
            }
        })
        .collect()
}

/// One cell's outputs and the live bytes their objects hold.
#[derive(Clone, Debug, Serialize)]
pub struct S1cCell {
    pub geometry: S1cGeometry,
    pub live_bytes: u64,
    pub outputs: Vec<S1cOutput>,
}

impl S1cCell {
    /// Each repeat's CPU summed over outputs: `(on, off)`.
    pub fn cpu_per_repeat(&self) -> (Vec<f64>, Vec<f64>) {
        let n = self
            .outputs
            .iter()
            .map(|o| o.cpu_on_s.len().min(o.cpu_off_s.len()))
            .min()
            .unwrap_or(0);
        let sum = |pick: fn(&S1cOutput) -> &Vec<f64>| -> Vec<f64> {
            (0..n)
                .map(|r| self.outputs.iter().map(|o| pick(o)[r]).sum())
                .collect()
        };
        (sum(|o| &o.cpu_on_s), sum(|o| &o.cpu_off_s))
    }

    /// The level-2 worker counts the outputs ran, each once, ascending.
    pub fn builder_counts(&self) -> Vec<u64> {
        let mut v: Vec<u64> = self.outputs.iter().map(|o| o.builders).collect();
        v.sort_unstable();
        v.dedup();
        v
    }

    /// How the published parts closed: `probe` when every part but each
    /// output's last closed on the stored-target probe, `memory_target` when
    /// none did, `mixed` otherwise.
    pub fn part_closing(&self) -> &'static str {
        let probe: u64 = self.outputs.iter().map(|o| o.probe_closed_parts).sum();
        let parts: u64 = self.outputs.iter().map(|o| o.parts).sum();
        let ends = self.outputs.len() as u64;
        if probe == 0 {
            "memory_target"
        } else if probe + ends >= parts {
            "probe"
        } else {
            "mixed"
        }
    }

    /// `s1c_stamp ...`: the geometry, worker counts and part-closing path.
    pub fn stamp_line(&self, repeat: usize) -> String {
        let g = &self.geometry;
        let builders: Vec<String> = self.builder_counts().iter().map(u64::to_string).collect();
        let two_level = self.outputs.iter().filter(|o| o.level1_groups > 0).count();
        format!(
            "s1c_stamp geometry={} budget_bytes={} memory_target_bytes={} \
             memory_target_source={} stored_target_bytes={} scatter_route=off \
             unit_concurrency=1 level2_workers=derived builders_per_output={} \
             two_level_outputs={two_level} part_closing={} parts={} probe_closed_parts={} \
             memory_closed_parts={} seed_writers={} seed_input_rows={} repeat={repeat} \
             cpu_clock=process_cpu_index_on_minus_index_off_compaction \
             peak_staged=restaged_published_parts",
            g.name(),
            g.budget_bytes,
            g.memory_target_bytes,
            g.memory_target_source,
            g.stored_target_bytes,
            if builders.is_empty() {
                "none".to_string()
            } else {
                builders.join(",")
            },
            self.part_closing(),
            self.outputs.iter().map(|o| o.parts).sum::<u64>(),
            self.outputs
                .iter()
                .map(|o| o.probe_closed_parts)
                .sum::<u64>(),
            self.outputs
                .iter()
                .map(|o| o.memory_closed_parts)
                .sum::<u64>(),
            g.seed_writers,
            g.seed_input_rows,
        )
    }
}

/// The build CPU in µs per row: the median over repeats of each repeat's
/// index-on CPU minus its index-off CPU, over `rows`.
pub fn build_cpu_us_per_row(on_s: &[f64], off_s: &[f64], rows: u64) -> Option<f64> {
    if on_s.len() != off_s.len() || rows == 0 {
        return None;
    }
    let diffs: Vec<f64> = on_s.iter().zip(off_s).map(|(a, b)| a - b).collect();
    crate::t13::median(&diffs).map(|d| d * 1e6 / rows as f64)
}

/// The figure names a cell reports, in order, for coverage `tokens` and the
/// registered totals `expect_rows`.
pub fn s1c_figure_names(tokens: &[String], expect_rows: &[ExpectRows]) -> Vec<String> {
    let mut v: Vec<String> = [
        "s1c_outputs",
        "s1c_outputs_indexed",
        "s1c_rows",
        "s1c_blocks",
        "s1c_live_bytes",
        "s1c_index_bytes",
        "s1c_exactness_mismatches",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    v.extend(
        expect_rows
            .iter()
            .map(|e| format!("s1c_expect_rows.{}", e.token)),
    );
    for t in tokens {
        v.push(format!("s1c_{t}_outputs_indexed"));
        v.push(format!("s1c_{t}_rows_indexed"));
        v.push(format!("s1c_{t}_rows_scanned"));
    }
    v.extend(
        [
            "s1c_ci_share",
            "s1c_tracked_peak_max",
            "s1c_merge_peak_max",
            "s1c_build_cpu_us_per_row",
            "s1c_evicted_terms",
            "s1c_room_refusals",
            "s1c_filter_refusals",
            "s1c_abandoned_outputs",
            "s1c_not_built_outputs",
            "s1c_unindexed_blocks",
            "s1c_peak_staged_bytes",
        ]
        .iter()
        .map(|s| s.to_string()),
    );
    v
}

/// The cell's figures in [`s1c_figure_names`] order.
pub fn s1c_figures(cell: &S1cCell, tokens: &[String], expect_rows: &[ExpectRows]) -> Vec<Figure> {
    let outs = &cell.outputs;
    let sum = |f: fn(&S1cOutput) -> u64| -> u64 { outs.iter().map(f).sum() };
    let max = |f: fn(&S1cOutput) -> u64| -> u64 { outs.iter().map(f).max().unwrap_or(0) };
    let mut figs = Vec::new();
    let mut put = |name: String, value: Option<f64>| {
        let noisy = name == "s1c_build_cpu_us_per_row"
            && value.is_some_and(|v| !(v.is_finite() && v >= 0.0));
        figs.push(Figure { name, value, noisy });
    };
    let rows = sum(|o| o.rows);
    let index_bytes = sum(|o| o.index_bytes);
    put("s1c_outputs".into(), Some(outs.len() as f64));
    put(
        "s1c_outputs_indexed".into(),
        Some(outs.iter().filter(|o| o.indexed()).count() as f64),
    );
    put("s1c_rows".into(), Some(rows as f64));
    put("s1c_blocks".into(), Some(sum(|o| o.blocks) as f64));
    put("s1c_live_bytes".into(), Some(cell.live_bytes as f64));
    put("s1c_index_bytes".into(), Some(index_bytes as f64));
    put(
        "s1c_exactness_mismatches".into(),
        Some(sum(|o| o.mismatches) as f64),
    );
    let term_rows = |tok: &str| -> (u64, u64, u64) {
        let (mut outputs, mut indexed, mut scanned) = (0u64, 0u64, 0u64);
        for o in outs {
            for t in o.terms.iter().filter(|t| t.token == tok) {
                // Only an output whose index stands covers a token; an
                // abandoned or not-built one scans.
                if o.indexed() && t.indexed {
                    outputs += 1;
                    indexed += t.rows_indexed;
                } else {
                    scanned += t.rows;
                }
            }
        }
        (outputs, indexed, scanned)
    };
    for e in expect_rows {
        let (_, indexed, scanned) = term_rows(&e.token);
        put(
            format!("s1c_expect_rows.{}", e.token),
            Some((indexed + scanned) as f64),
        );
    }
    for t in tokens {
        let (outputs, indexed, scanned) = term_rows(t);
        put(format!("s1c_{t}_outputs_indexed"), Some(outputs as f64));
        put(format!("s1c_{t}_rows_indexed"), Some(indexed as f64));
        put(format!("s1c_{t}_rows_scanned"), Some(scanned as f64));
    }
    put(
        "s1c_ci_share".into(),
        (cell.live_bytes > 0).then(|| index_bytes as f64 / cell.live_bytes as f64),
    );
    put(
        "s1c_tracked_peak_max".into(),
        Some(max(|o| o.tracked_peak_bytes) as f64),
    );
    put(
        "s1c_merge_peak_max".into(),
        Some(max(|o| o.merge_peak_bytes) as f64),
    );
    let (on, off) = cell.cpu_per_repeat();
    put(
        "s1c_build_cpu_us_per_row".into(),
        build_cpu_us_per_row(&on, &off, rows),
    );
    put(
        "s1c_evicted_terms".into(),
        Some(sum(|o| o.evictions) as f64),
    );
    put(
        "s1c_room_refusals".into(),
        Some(sum(|o| o.room_refusals) as f64),
    );
    put(
        "s1c_filter_refusals".into(),
        Some(sum(|o| o.filter_refusals) as f64),
    );
    put(
        "s1c_abandoned_outputs".into(),
        Some(
            outs.iter()
                .filter(|o| matches!(o.result, S1cResult::Abandoned { .. }))
                .count() as f64,
        ),
    );
    put(
        "s1c_not_built_outputs".into(),
        Some(
            outs.iter()
                .filter(|o| matches!(o.result, S1cResult::NotBuilt { .. }))
                .count() as f64,
        ),
    );
    // The census's blocks, never an abandoned builder's `total_blocks`.
    put(
        "s1c_unindexed_blocks".into(),
        Some(
            outs.iter()
                .filter(|o| !o.indexed())
                .map(|o| o.blocks)
                .sum::<u64>() as f64,
        ),
    );
    put(
        "s1c_peak_staged_bytes".into(),
        Some(max(|o| o.peak_staged_bytes) as f64),
    );
    figs
}

/// True when every name of [`s1c_figure_names`] appears exactly once with a
/// value and nothing else appears.
pub fn s1c_complete(figures: &[Figure], tokens: &[String], expect_rows: &[ExpectRows]) -> bool {
    let names = s1c_figure_names(tokens, expect_rows);
    figures.len() == names.len()
        && names.iter().all(|name| {
            let mut hits = figures.iter().filter(|f| f.name == *name);
            matches!((hits.next(), hits.next()), (Some(f), None) if f.value.is_some())
        })
}

/// The S1c bands, one line each.
pub fn s1c_band_lines(budget_bytes: u64) -> Vec<String> {
    vec![
        "s1c_band s1c_exactness_mismatches GO 0 STOP any".to_string(),
        "s1c_band s1c_expect_rows GO equal STOP any difference".to_string(),
        "s1c_band s1c_<token>_outputs_indexed GO >= --expect-indexed, fewer is between, no STOP"
            .to_string(),
        format!("s1c_band s1c_ci_share GO <= {S1C_GO_SHARE} STOP > {S1C_STOP_SHARE}"),
        format!("s1c_band s1c_tracked_peak_max GO <= {budget_bytes} STOP > {budget_bytes}"),
        format!(
            "s1c_band s1c_build_cpu_us_per_row GO <= {S1C_GO_CPU_US_PER_ROW} STOP > {S1C_STOP_CPU_US_PER_ROW}"
        ),
        "s1c_band s1c_abandoned_outputs GO 0 STOP any with --server-parts, else any is between"
            .to_string(),
        "s1c_band s1c_evicted_terms s1c_filter_refusals s1c_peak_staged_bytes reported, no band"
            .to_string(),
    ]
}

fn decision_name(d: Decision) -> &'static str {
    match d {
        Decision::Go => "GO",
        Decision::Experimental => "EXPERIMENTAL",
        Decision::Stop => "STOP",
    }
}

fn shown(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{}", v as i64)
    } else {
        format!("{v:.6}")
    }
}

/// One `ci_decide s1c.<row>` line per gated row, then the cell's decision:
/// GO only when every gated row is GO, STOP when any is STOP, EXPERIMENTAL
/// otherwise; `None` when a gated figure is missing. A noisy CPU figure is
/// neither GO nor STOP.
pub fn s1c_decide(
    figures: &[Figure],
    expect_rows: &[ExpectRows],
    expect_indexed: &[ExpectIndexed],
    budget_bytes: u64,
    server_parts: bool,
) -> (Vec<String>, Option<Decision>) {
    let mut lines = Vec::new();
    let mut decisions: Vec<Option<Decision>> = Vec::new();
    let mut row = |row: &str, name: &str, bands: &str, decide: &dyn Fn(f64) -> Decision| {
        let mut hits = figures.iter().filter(|f| f.name == name);
        match (hits.next(), hits.next()) {
            (Some(f), None) if f.noisy => {
                lines.push(format!(
                    "ci_decide s1c.{row} EXPERIMENTAL {name} is noisy ({bands})"
                ));
                decisions.push(Some(Decision::Experimental));
            }
            (Some(Figure { value: Some(v), .. }), None) => {
                let d = decide(*v);
                lines.push(format!(
                    "ci_decide s1c.{row} {} {name}={} ({bands})",
                    decision_name(d),
                    shown(*v)
                ));
                decisions.push(Some(d));
            }
            _ => {
                lines.push(format!(
                    "ci_decide s1c.{row} missing: {name} absent or repeated"
                ));
                decisions.push(None);
            }
        }
    };
    row(
        "exactness",
        "s1c_exactness_mismatches",
        "GO 0, STOP any",
        &|v| {
            if v == 0.0 {
                Decision::Go
            } else {
                Decision::Stop
            }
        },
    );
    for e in expect_rows {
        let expected = e.rows as f64;
        row(
            &format!("expect_rows.{}", e.token),
            &format!("s1c_expect_rows.{}", e.token),
            &format!("GO = {}, STOP any difference", e.rows),
            &move |v| {
                if v == expected {
                    Decision::Go
                } else {
                    Decision::Stop
                }
            },
        );
    }
    for e in expect_indexed {
        let want = e.outputs as f64;
        row(
            &format!("outputs_indexed.{}", e.token),
            &format!("s1c_{}_outputs_indexed", e.token),
            &format!("GO >= {}, fewer is between, no STOP", e.outputs),
            &move |v| {
                if v >= want {
                    Decision::Go
                } else {
                    Decision::Experimental
                }
            },
        );
    }
    row(
        "ci_share",
        "s1c_ci_share",
        &format!("GO <= {S1C_GO_SHARE}, STOP > {S1C_STOP_SHARE}"),
        &|v| decide_band(v, S1C_GO_SHARE, S1C_STOP_SHARE),
    );
    let budget = budget_bytes as f64;
    row(
        "tracked_peak",
        "s1c_tracked_peak_max",
        &format!("GO <= {budget_bytes}, STOP > {budget_bytes}"),
        &move |v| decide_band(v, budget, budget),
    );
    row(
        "cpu",
        "s1c_build_cpu_us_per_row",
        &format!("GO <= {S1C_GO_CPU_US_PER_ROW}, STOP > {S1C_STOP_CPU_US_PER_ROW}"),
        &|v| decide_band(v, S1C_GO_CPU_US_PER_ROW, S1C_STOP_CPU_US_PER_ROW),
    );
    row(
        "abandoned",
        "s1c_abandoned_outputs",
        if server_parts {
            "GO 0, STOP any (server parts)"
        } else {
            "GO 0, any is between (CLI parts)"
        },
        &move |v| {
            if v == 0.0 {
                Decision::Go
            } else if server_parts {
                Decision::Stop
            } else {
                Decision::Experimental
            }
        },
    );
    let cell = if decisions.iter().any(Option::is_none) {
        None
    } else if decisions.contains(&Some(Decision::Stop)) {
        Some(Decision::Stop)
    } else if decisions.iter().all(|d| *d == Some(Decision::Go)) {
        Some(Decision::Go)
    } else {
        Some(Decision::Experimental)
    };
    lines.push(match cell {
        Some(d) => format!("s1c_decide {}", decision_name(d)),
        None => "s1c_decide missing: a gated figure is absent or repeated".to_string(),
    });
    (lines, cell)
}

/// Runs S1c over `outputs`, each `(output, its objects' keys)`, fetching
/// each object with `get` one at a time; one output's stores are dropped
/// before the next output starts.
pub async fn run_cell<F, Fut>(
    tenant: TenantHash,
    outputs: &[(OutputKey, Vec<String>)],
    live_bytes: u64,
    geometry: &S1cGeometry,
    tokens: &[String],
    repeat: usize,
    mut get: F,
) -> Result<S1cCell, String>
where
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = Result<Bytes, String>>,
{
    let mut done = Vec::with_capacity(outputs.len());
    for (key, objects) in outputs {
        let mut seed = S1cSeed::new(tenant, *key, geometry);
        for object in objects {
            let data = get(object.clone()).await?;
            seed.add_object(object, &data).await?;
        }
        let seeded = seed.finish().await?;
        let out = run_output(&seeded, geometry, tokens, repeat).await?;
        eprintln!("{}", out.line());
        done.push(out);
    }
    Ok(S1cCell {
        geometry: geometry.clone(),
        live_bytes,
        outputs: done,
    })
}

/// A store's objects by key, for [`run_cell`] over a store.
pub fn store_getter(
    store: Arc<dyn ObjectStoreBackend>,
) -> impl FnMut(
    String,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Bytes, String>> + Send>> {
    move |key: String| {
        let store = Arc::clone(&store);
        Box::pin(async move {
            store
                .get(&key, GetRange::Full)
                .await
                .map(|g| g.data)
                .map_err(|e| format!("get {key}: {e}"))
        })
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    /// The CPU figure is the median of each repeat's index-on minus index-off
    /// CPU, per row: without the subtraction it would read 3.0 µs/row here.
    #[test]
    fn build_cpu_subtracts_the_index_off_compaction() {
        let on = [3.0, 3.2, 2.9];
        let off = [2.0, 2.1, 2.0];
        let v = build_cpu_us_per_row(&on, &off, 1_000_000).unwrap();
        assert!((v - 1.0).abs() < 1e-9, "{v}");
        assert_eq!(build_cpu_us_per_row(&on, &off[..2], 1_000_000), None);
        assert_eq!(build_cpu_us_per_row(&on, &off, 0), None);
    }

    /// A negative CPU figure is noisy: its row and the cell are between,
    /// neither GO nor STOP.
    #[test]
    fn a_noisy_cpu_row_is_between() {
        let names = s1c_figure_names(&[], &[]);
        let figs: Vec<Figure> = names
            .iter()
            .map(|n| {
                let cpu = n == "s1c_build_cpu_us_per_row";
                Figure {
                    name: n.clone(),
                    value: Some(if cpu { -0.5 } else { 0.0 }),
                    noisy: cpu,
                }
            })
            .collect();
        let (lines, d) = s1c_decide(&figs, &[], &[], 160 << 20, true);
        assert_eq!(d, Some(Decision::Experimental), "{lines:#?}");
        assert!(lines.iter().any(|l| {
            l.starts_with("ci_decide s1c.cpu EXPERIMENTAL s1c_build_cpu_us_per_row is noisy")
        }));
    }

    #[test]
    fn expect_indexed_parses_token_and_count() {
        assert_eq!(
            parse_expect_indexed("Error=5").unwrap(),
            ExpectIndexed {
                token: "error".into(),
                outputs: 5
            }
        );
        let e = parse_expect_indexed("two words=1").unwrap_err();
        assert!(e.contains("--expect-indexed"), "{e}");
    }

    #[test]
    fn tokens_are_named_once_in_order() {
        let rows = vec![ExpectRows {
            token: "payment".into(),
            rows: 1,
        }];
        let idx = vec![ExpectIndexed {
            token: "error".into(),
            outputs: 1,
        }];
        let terms = vec!["ERROR".to_string(), "two words".to_string()];
        assert_eq!(s1c_tokens(&terms, &rows, &idx), ["error", "payment"]);
    }

    #[test]
    fn the_server_parts_geometry_closes_on_the_probe_cap() {
        let dir = std::env::temp_dir();
        let server = S1cGeometry::production(true, Some(32 << 30), dir.clone());
        assert_eq!(server.stored_target_bytes, SERVER_PART_BYTES);
        assert_eq!(
            server.budget_bytes,
            DEFAULT_COUNT_INDEX_BUILDER_BUDGET_BYTES
        );
        let cli = S1cGeometry::production(false, Some(32 << 30), dir);
        assert_eq!(cli.stored_target_bytes, cli.memory_target_bytes);
        assert_eq!(cli.memory_target_source, "derived");
        let cfg = server.config(
            true,
            &CountIndexReport::new(),
            &MergeMemoryTracker::new(),
            &RequestLedger::new(),
        );
        assert!(cfg.count_index_build && !cfg.rlog_scatter_route);
        assert_eq!(cfg.rlog_stored_target_bytes(), SERVER_PART_BYTES);
        assert_eq!(cfg.level2_workers, None);
    }
}
