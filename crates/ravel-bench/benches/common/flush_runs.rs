//! Run-form writer input from the logs L0 flush, prototyped in the bench only
//! (issue #3853). `benches/logs_flush_runs.rs` runs it at full size and
//! `tests/logs_flush_runs.rs` pins its byte checks small; see
//! benchmarks/logs-ingest-cpu/README.md.
//!
//! One shard buffer's flush, rows in arrival order, is encoded five ways:
//!
//! - R, the flush today: the stream-attribute check,
//!   `ColumnarLogBatch::try_from_rows` over the rows as they arrived, the
//!   cell batch into the writer, finish.
//! - R-SORTED: R over the rows put in the order the writer sorts them into.
//! - RUN-A: the cell batch built in writer order, then runs classified on
//!   the batch's columns and their cells moved out of the cell tier into a
//!   run tier.
//! - RUN-B: the rows put in writer order and classified before any cell is
//!   built, so a run-form cell is never copied into the cell tier.
//! - RUN-B-CAP: RUN-B under ADR-3853 R6's starting set cap.
//!
//! The run arms intern set contents and table values as `plan_runs` in
//! ravel-logseg does, so the cap counts distinct set contents, not runs.
//! All five finish the same writer configuration, and their objects must be
//! byte-identical.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{anyhow, bail};
use ravel_ingest::IngestConfig;
use ravel_logseg::{
    AttrValue, Bitmap, BloomScope, ColumnarLogBatch, DynCells, DynColumn, FieldType, LogRowRef,
    LogSegError, LogStreamId, ObjectIdentity, RlogConfig, RlogWriter, RunColumn, RunLogBatch,
    SetCap, VarBytes, WriteVersion, stream_attrs_bytes,
};
use ravel_otlp::{LogIngestLimits, NormalizedLogRecord};
use ravel_server::ipcrypt::IpcryptPolicy;
use ravel_types::logstream::log_stream_id_from_preimage;
use ravel_types::{TenantId, shard_for_log};

use crate::logs_ingest_cpu::{Fixture, TENANT};

/// A stream id and its STREAM_DIR blob, shared by its records.
type StreamIdentity = (LogStreamId, Arc<[u8]>);

/// The fewest rows of one stream that form a run.
pub const MIN_RUN_ROWS: usize = 4;

pub fn thread_cpu_ns() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

/// The fixture's requests replayed in order through the server's projection
/// and normalization, each request's records for `shard` appended to one
/// buffer, cut into a flush at the first whole request that takes the buffer
/// to `rows_per_flush` rows. A trailing partial buffer is dropped.
pub fn shard_flushes(
    fixture: &Fixture,
    shard: u32,
    rows_per_flush: usize,
    max_flushes: usize,
) -> anyhow::Result<Vec<Vec<NormalizedLogRecord>>> {
    let tenant = TenantId::new(TENANT);
    let rules = IpcryptPolicy::disabled()
        .rules_for(&tenant)
        .map_err(|e| anyhow!("ipcrypt rules: {e:?}"))?;
    let limits = LogIngestLimits::default();
    let ingest_ts_ns = crate::logs_ingest_cpu::now_ns();
    let mut flushes = Vec::new();
    let mut buffer: Vec<NormalizedLogRecord> = Vec::with_capacity(rows_per_flush * 11 / 10);
    for i in 0..fixture.bodies.len() {
        if flushes.len() == max_flushes {
            break;
        }
        let req = fixture.decode_request(i)?;
        let projected = ravel_otlp::project_log_resolved_label_bytes(&req, &limits, &rules);
        let normalized =
            ravel_otlp::normalize_logs_projected(req, &limits, &rules, ingest_ts_ns, projected);
        if !normalized.rejected.is_empty() {
            bail!("request {i}: normalization rejected records");
        }
        buffer.extend(
            normalized
                .records
                .into_iter()
                .filter(|r| shard_for_log(&r.stream_id, fixture.config.shards) == shard),
        );
        if buffer.len() >= rows_per_flush {
            flushes.push(std::mem::replace(
                &mut buffer,
                Vec::with_capacity(rows_per_flush * 11 / 10),
            ));
        }
    }
    Ok(flushes)
}

/// `rows` with each stream's rows, in arrival order, split into pairs, each
/// pair its own stream: one or two rows per stream, so no run qualifies.
pub fn sparse_shape(rows: &[NormalizedLogRecord]) -> Vec<NormalizedLogRecord> {
    let mut seen: HashMap<LogStreamId, usize> = HashMap::new();
    let mut ids: HashMap<(LogStreamId, usize), StreamIdentity> = HashMap::new();
    rows.iter()
        .map(|r| {
            let k = seen.entry(r.stream_id).or_insert(0);
            let chunk = *k / 2;
            *k += 1;
            let (id, blob) = ids
                .entry((r.stream_id, chunk))
                .or_insert_with(|| {
                    let blob = stream_attrs_bytes(
                        &[(
                            "bypass.stream".to_string(),
                            AttrValue::Str(format!("{}-{chunk}", r.stream_id.to_hex())),
                        )],
                        "",
                        "",
                        &[],
                    );
                    (log_stream_id_from_preimage(&blob), Arc::from(blob))
                })
                .clone();
            let mut out = r.clone();
            out.stream_id = id;
            out.stream_attrs = blob;
            out
        })
        .collect()
}

/// `rows` with every attribute value changed per row, so no attribute is
/// constant over two rows of a stream: strings get the row number appended,
/// integers have it added above bit 32, floats are replaced by it, bytes get
/// it appended. A boolean has two values and cannot differ on every row, so
/// it alternates over its stream's rows in arrival order: any stream of two
/// or more rows holds both values. Nested values are left as they are; no
/// run carries one.
pub fn churn_shape(rows: &[NormalizedLogRecord]) -> Vec<NormalizedLogRecord> {
    let mut seen: HashMap<LogStreamId, usize> = HashMap::new();
    rows.iter()
        .enumerate()
        .map(|(i, r)| {
            let k = seen.entry(r.stream_id).or_insert(0);
            let parity = k.is_multiple_of(2);
            *k += 1;
            let mut out = r.clone();
            for (_, v) in &mut out.attrs {
                match v {
                    AttrValue::Str(s) => {
                        s.push('~');
                        s.push_str(&i.to_string());
                    }
                    AttrValue::I64(x) => *x = x.wrapping_add(((i as i64) + 1) << 32),
                    AttrValue::Bool(b) => *b = parity,
                    AttrValue::F64(f) => *f = i as f64,
                    AttrValue::Bytes(b) => b.extend_from_slice(&(i as u64).to_le_bytes()),
                    AttrValue::List(_) | AttrValue::Map(_) => {}
                }
            }
            out
        })
        .collect()
}

/// The writer configuration of an ingest flush at `IngestConfig::default()`
/// (log_shard.rs, `flush_rlog_config`).
pub fn flush_rlog_config() -> RlogConfig {
    let config = IngestConfig::default();
    RlogConfig {
        zstd_level: config.rlog_zstd_level.get(),
        group_target_blocks: config.rlog_group_target_blocks.get(),
        chunk_order: config.rlog_chunk_order.get(),
        page_choice: config.rlog_page_choice,
        ..RlogConfig::default()
    }
}

/// The writer as the flush configures it for a tenant with no indexed field,
/// no key index field and no clustering layout.
fn flush_writer(cfg: RlogConfig, seq: u64) -> RlogWriter {
    let identity = ObjectIdentity {
        tenant_hash: [7; 16],
        shard: 0,
        writer_id: [9; 16],
        writer_epoch: 1,
        writer_seq: seq,
    };
    RlogWriter::new(cfg, identity)
        .with_write_version(WriteVersion::CURRENT)
        .with_indexed_fields(Vec::new())
        .with_key_index_fields(Vec::new())
        .with_sort_descriptor(None, 0)
        .with_bloom_scope(BloomScope::All)
}

/// Writer section times of one encode, ns, when built with `stage-timing`.
#[derive(Clone, Copy, Debug, Default)]
pub struct Sections {
    pub sort_group_ns: u64,
    pub column_build_ns: u64,
    pub page_encode_ns: u64,
    pub group_layout_ns: u64,
    pub section_zstd_ns: u64,
    pub bloom_ns: u64,
    pub postings_ns: u64,
    pub skip_key_idx_ns: u64,
    pub framing_ns: u64,
}

impl Sections {
    pub const NAMES: [&'static str; 9] = [
        "sort_group",
        "column_build",
        "page_encode",
        "group_layout",
        "section_zstd",
        "bloom",
        "postings",
        "skip_key_idx",
        "framing",
    ];

    pub fn values(&self) -> [u64; 9] {
        [
            self.sort_group_ns,
            self.column_build_ns,
            self.page_encode_ns,
            self.group_layout_ns,
            self.section_zstd_ns,
            self.bloom_ns,
            self.postings_ns,
            self.skip_key_idx_ns,
            self.framing_ns,
        ]
    }
}

/// Finish as the flush does. With `stage-timing` the L0 identity goes
/// through `finish_compacted_with_sections`, which builds through the same
/// path as `finish_with_stats` with the same level, input set hash and part
/// index, and returns the section split as well.
fn finish(writer: RlogWriter) -> Result<(Vec<u8>, Option<Sections>), LogSegError> {
    #[cfg(feature = "stage-timing")]
    {
        let (bytes, _, s) = writer.finish_compacted_with_sections(0, Vec::new(), 0)?;
        Ok((
            bytes,
            Some(Sections {
                sort_group_ns: s.sort_group_ns,
                column_build_ns: s.column_build_ns,
                page_encode_ns: s.page_encode_ns,
                group_layout_ns: s.group_layout_ns,
                section_zstd_ns: s.section_zstd_ns,
                bloom_ns: s.bloom_ns,
                postings_ns: s.postings_ns,
                skip_key_idx_ns: s.skip_key_idx_ns,
                framing_ns: s.framing_ns,
            }),
        ))
    }
    #[cfg(not(feature = "stage-timing"))]
    {
        let (bytes, _) = writer.finish_with_stats()?;
        Ok((bytes, None))
    }
}

/// The ingest flush's stream-attribute check (log_shard.rs,
/// `check_stream_attrs`): every record of a stream id carries the first blob
/// seen for it.
pub fn check_stream_attrs(records: &[NormalizedLogRecord]) -> Result<(), LogSegError> {
    let mut streams: HashMap<LogStreamId, &Arc<[u8]>> = HashMap::new();
    for r in records {
        let first = *streams.entry(r.stream_id).or_insert(&r.stream_attrs);
        if !Arc::ptr_eq(first, &r.stream_attrs) && first[..] != r.stream_attrs[..] {
            return Err(LogSegError::InconsistentStreamAttrs(format!(
                "stream {} carries two different stream_attrs blobs",
                r.stream_id.to_hex()
            )));
        }
    }
    Ok(())
}

/// Row positions in the order the writer sorts rows into with no clustering
/// key: by stream id, then timestamp, ties in arrival order.
pub fn writer_order(rows: &[NormalizedLogRecord]) -> Vec<u32> {
    let mut keys: Vec<(u128, i64, u32)> = rows
        .iter()
        .enumerate()
        .map(|(i, r)| (u128::from_be_bytes(r.stream_id.0), r.ts_ns, i as u32))
        .collect();
    keys.sort_unstable();
    keys.into_iter().map(|(_, _, i)| i).collect()
}

/// A row by reference, so a batch can be built over rows in another order.
struct RowRef<'a>(&'a NormalizedLogRecord);

impl LogRowRef for RowRef<'_> {
    fn stream_id(&self) -> LogStreamId {
        self.0.stream_id
    }
    fn stream_attrs(&self) -> &[u8] {
        &self.0.stream_attrs
    }
    fn ts_ns(&self) -> i64 {
        self.0.ts_ns
    }
    fn observed_ts_ns(&self) -> i64 {
        self.0.observed_ts_ns
    }
    fn severity_num(&self) -> u8 {
        self.0.severity_num
    }
    fn flags(&self) -> u32 {
        self.0.flags
    }
    fn severity_text(&self) -> &str {
        &self.0.severity_text
    }
    fn body(&self) -> &str {
        &self.0.body
    }
    fn trace_id(&self) -> Option<&[u8; 16]> {
        self.0.trace_id.as_ref()
    }
    fn span_id(&self) -> Option<&[u8; 8]> {
        self.0.span_id.as_ref()
    }
    fn attrs(&self) -> &[(String, AttrValue)] {
        &self.0.attrs
    }
}

/// Run-tier counts of one flush.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RunCounts {
    pub rows: u64,
    /// Attribute entries over all rows, duplicates included.
    pub attr_cells: u64,
    /// Attribute cells carried by a constant set instead of the cell tier.
    pub run_cells: u64,
    /// Runs whose set is not empty.
    pub runs: u64,
    /// Distinct non-empty constant sets: runs whose constant columns and
    /// values are the same share one set, as `plan_runs` in ravel-logseg
    /// interns them.
    pub sets: u64,
    /// Values over all run columns' tables, each distinct value of a column
    /// held once.
    pub table_entries: u64,
}

impl RunCounts {
    pub fn add(&mut self, o: &RunCounts) {
        self.rows += o.rows;
        self.attr_cells += o.attr_cells;
        self.run_cells += o.run_cells;
        self.runs += o.runs;
        self.sets += o.sets;
        self.table_entries += o.table_entries;
    }

    pub fn run_share(&self) -> f64 {
        if self.attr_cells == 0 {
            return 0.0;
        }
        self.run_cells as f64 / self.attr_cells as f64
    }
}

/// The run tier as `RunLogBatch::new` takes it.
struct RunTier {
    run_columns: Vec<RunColumn>,
    set_pairs: Vec<(u32, u32)>,
    set_ends: Vec<u32>,
    run_sets: Vec<u32>,
    run_ends: Vec<u32>,
}

impl RunTier {
    fn new() -> Self {
        RunTier {
            run_columns: Vec::new(),
            set_pairs: Vec::new(),
            set_ends: vec![0],
            run_sets: Vec::new(),
            run_ends: Vec::new(),
        }
    }

    /// Ends a run at `end` with `set`, joining it to the previous run when
    /// both carry the empty set.
    fn push_run(&mut self, end: u32, set: u32) {
        if set == 0
            && self.run_sets.last() == Some(&0)
            && let Some(last) = self.run_ends.last_mut()
        {
            *last = end;
            return;
        }
        self.run_sets.push(set);
        self.run_ends.push(end);
    }

    fn close_set(&mut self) -> u32 {
        self.set_ends.push(self.set_pairs.len() as u32);
        (self.set_ends.len() - 1) as u32
    }

    fn into_batch(self, cells: ColumnarLogBatch) -> Result<RunLogBatch, LogSegError> {
        RunLogBatch::new(
            cells,
            self.run_columns,
            self.set_pairs,
            self.set_ends,
            self.run_sets,
            self.run_ends,
        )
        .map_err(LogSegError::from)
    }
}

/// Thread CPU of one arm's phases over one flush, ns.
#[derive(Clone, Copy, Debug, Default)]
pub struct ArmTimes {
    /// Writer ordering and run classification, the cell tier's run-form
    /// cells moved out included (RUN-A).
    pub classify_ns: u64,
    /// Stream-attribute check, cell and run tier build, `RunLogBatch`
    /// validation.
    pub build_ns: u64,
    /// `push_runs` and finish.
    pub encode_ns: u64,
}

impl ArmTimes {
    pub fn total_ns(&self) -> u64 {
        self.classify_ns + self.build_ns + self.encode_ns
    }
}

pub struct ArmOutput {
    pub times: ArmTimes,
    pub sections: Option<Sections>,
    pub counts: RunCounts,
    pub hash: [u8; 32],
    pub object_bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arm {
    R,
    /// Control: R with the rows in writer order, no run tier. It separates
    /// what ordering alone changes from what run form changes.
    Sorted,
    RunA,
    RunB,
    /// RUN-B under ADR-3853 R6's per-batch distinct-set cap at its starting
    /// value: a run whose set would be a new distinct one past the cap stays
    /// cell-form; a run whose set content is already held shares it.
    RunBCapped,
}

impl Arm {
    pub const ALL: [Arm; 5] = [Arm::R, Arm::Sorted, Arm::RunA, Arm::RunB, Arm::RunBCapped];

    pub fn name(self) -> &'static str {
        match self {
            Arm::R => "R",
            Arm::Sorted => "R-SORTED",
            Arm::RunA => "RUN-A",
            Arm::RunB => "RUN-B",
            Arm::RunBCapped => "RUN-B-CAP",
        }
    }

    pub fn index(self) -> usize {
        self as usize
    }

    pub fn run(self, rows: &[NormalizedLogRecord], seq: u64) -> anyhow::Result<ArmOutput> {
        match self {
            Arm::R => arm_r(rows, seq),
            Arm::Sorted => arm_sorted(rows, seq),
            Arm::RunA => arm_run_a(rows, seq),
            Arm::RunB => arm_run_b(rows, seq, None),
            Arm::RunBCapped => {
                let cap = SetCap::DEFAULT.sets_for(rows.len());
                arm_run_b(rows, seq, Some(cap))
            }
        }
    }
}

fn attr_entries(rows: &[NormalizedLogRecord]) -> u64 {
    rows.iter().map(|r| r.attrs.len() as u64).sum()
}

fn encode(batch: RunLogBatch, seq: u64) -> anyhow::Result<(Vec<u8>, Option<Sections>, u64)> {
    let t0 = thread_cpu_ns();
    let mut writer = flush_writer(flush_rlog_config(), seq);
    writer.push_runs(batch)?;
    let (bytes, sections) = finish(writer)?;
    Ok((bytes, sections, thread_cpu_ns() - t0))
}

fn output(
    times: ArmTimes,
    sections: Option<Sections>,
    counts: RunCounts,
    bytes: Vec<u8>,
) -> ArmOutput {
    let hash = *blake3::hash(&bytes).as_bytes();
    ArmOutput {
        times,
        sections,
        counts,
        hash,
        object_bytes: bytes.len(),
    }
}

/// The flush today. `RunLogBatch::from_cells` then `push_runs` is the body of
/// `RlogWriter::push_columnar`; it is spelled out so the batch's validation is
/// charged to the build here as in the run arms.
fn arm_r(rows: &[NormalizedLogRecord], seq: u64) -> anyhow::Result<ArmOutput> {
    let t0 = thread_cpu_ns();
    check_stream_attrs(rows)?;
    let cells = ColumnarLogBatch::try_from_rows(rows)?;
    let batch = RunLogBatch::from_cells(cells).map_err(LogSegError::from)?;
    let build_ns = thread_cpu_ns() - t0;
    let (bytes, sections, encode_ns) = encode(batch, seq)?;
    let counts = RunCounts {
        rows: rows.len() as u64,
        attr_cells: attr_entries(rows),
        ..RunCounts::default()
    };
    let times = ArmTimes {
        classify_ns: 0,
        build_ns,
        encode_ns,
    };
    Ok(output(times, sections, counts, bytes))
}

/// The flush exactly as today but with `push_columnar` itself, for the check
/// that the R arm's spelled-out push writes the same object.
pub fn literal_push_columnar(rows: &[NormalizedLogRecord], seq: u64) -> anyhow::Result<[u8; 32]> {
    check_stream_attrs(rows)?;
    let cells = ColumnarLogBatch::try_from_rows(rows)?;
    let mut writer = flush_writer(flush_rlog_config(), seq);
    writer.push_columnar(cells)?;
    let (bytes, _) = writer.finish_with_stats()?;
    Ok(*blake3::hash(&bytes).as_bytes())
}

/// Whether slot `a` of `x` and slot `b` of `y`, two cell buffers of one type,
/// hold the same value: bytes for strings and bytes, bit patterns for floats.
fn cells_equal(x: &DynCells, a: usize, y: &DynCells, b: usize) -> bool {
    match (x, y) {
        (DynCells::Str(p), DynCells::Str(q)) => p.get(a) == q.get(b),
        (DynCells::Bytes(p), DynCells::Bytes(q)) => p.values.get(a) == q.values.get(b),
        (DynCells::I64(p), DynCells::I64(q)) => p[a] == q[b],
        (DynCells::F64(p), DynCells::F64(q)) => p[a].to_bits() == q[b].to_bits(),
        (DynCells::Bool(p), DynCells::Bool(q)) => p[a] == q[b],
        _ => false,
    }
}

/// Whether slot `slot` of a cell buffer is a nested `List`/`Map` original,
/// which no run carries.
fn is_nested(cells: &DynCells, slot: usize) -> bool {
    match cells {
        DynCells::Bytes(b) => b
            .nested
            .binary_search_by_key(&(slot as u32), |(s, _)| *s)
            .is_ok(),
        _ => false,
    }
}

/// A run value as a hash key within one column, so equal keys mean
/// `cells_equal` and `run_equal` values: bytes for strings and bytes, bit
/// patterns for floats.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum RunKey<'a> {
    Bytes(&'a [u8]),
    I64(i64),
    Bits(u64),
    Bool(bool),
}

fn cell_key(cells: &DynCells, slot: usize) -> RunKey<'_> {
    match cells {
        DynCells::Str(p) => RunKey::Bytes(p.get(slot)),
        DynCells::Bytes(p) => RunKey::Bytes(p.values.get(slot)),
        DynCells::I64(p) => RunKey::I64(p[slot]),
        DynCells::F64(p) => RunKey::Bits(p[slot].to_bits()),
        DynCells::Bool(p) => RunKey::Bool(p[slot]),
    }
}

/// The key of a run-eligible value; `None` for a nested value, which no run
/// carries.
fn value_key(v: &AttrValue) -> Option<RunKey<'_>> {
    match v {
        AttrValue::Str(s) => Some(RunKey::Bytes(s.as_bytes())),
        AttrValue::Bytes(b) => Some(RunKey::Bytes(b)),
        AttrValue::I64(x) => Some(RunKey::I64(*x)),
        AttrValue::F64(f) => Some(RunKey::Bits(f.to_bits())),
        AttrValue::Bool(b) => Some(RunKey::Bool(*b)),
        AttrValue::List(_) | AttrValue::Map(_) => None,
    }
}

/// RUN-A: the cell batch built in writer order, as today, then classified on
/// its columns.
fn arm_run_a(rows: &[NormalizedLogRecord], seq: u64) -> anyhow::Result<ArmOutput> {
    let t0 = thread_cpu_ns();
    let order = writer_order(rows);
    let t1 = thread_cpu_ns();
    check_stream_attrs(rows)?;
    let sorted: Vec<RowRef<'_>> = order.iter().map(|&i| RowRef(&rows[i as usize])).collect();
    let cells = ColumnarLogBatch::try_from_rows(&sorted)?;
    drop(sorted);
    let t2 = thread_cpu_ns();
    let (cells, tier, mut counts) = classify_batch(cells)?;
    let t3 = thread_cpu_ns();
    let batch = tier.into_batch(cells)?;
    let t4 = thread_cpu_ns();
    let (bytes, sections, encode_ns) = encode(batch, seq)?;
    counts.attr_cells = attr_entries(rows);
    let times = ArmTimes {
        classify_ns: (t1 - t0) + (t3 - t2),
        build_ns: (t2 - t1) + (t4 - t3),
        encode_ns,
    };
    Ok(output(times, sections, counts, bytes))
}

/// R-SORTED: RUN-A's ordering and batch build, no classification.
fn arm_sorted(rows: &[NormalizedLogRecord], seq: u64) -> anyhow::Result<ArmOutput> {
    let t0 = thread_cpu_ns();
    let order = writer_order(rows);
    let t1 = thread_cpu_ns();
    check_stream_attrs(rows)?;
    let sorted: Vec<RowRef<'_>> = order.iter().map(|&i| RowRef(&rows[i as usize])).collect();
    let cells = ColumnarLogBatch::try_from_rows(&sorted)?;
    drop(sorted);
    let batch = RunLogBatch::from_cells(cells).map_err(LogSegError::from)?;
    let t2 = thread_cpu_ns();
    let (bytes, sections, encode_ns) = encode(batch, seq)?;
    let counts = RunCounts {
        rows: rows.len() as u64,
        attr_cells: attr_entries(rows),
        ..RunCounts::default()
    };
    let times = ArmTimes {
        classify_ns: t1 - t0,
        build_ns: t2 - t1,
        encode_ns,
    };
    Ok(output(times, sections, counts, bytes))
}

/// The run tier of a cell batch whose rows are in writer order: for each
/// stream's rows, at least [`MIN_RUN_ROWS`] of them, every dynamic column
/// present on each row with one value (nested originals excluded) is moved
/// into a constant set.
fn classify_batch(
    mut cells: ColumnarLogBatch,
) -> anyhow::Result<(ColumnarLogBatch, RunTier, RunCounts)> {
    let n = cells.num_rows;
    // Stream groups: maximal ranges of equal stream refs.
    let mut groups: Vec<(usize, usize)> = Vec::new();
    let mut s = 0;
    while s < n {
        let mut e = s + 1;
        while e < n && cells.stream_refs[e] == cells.stream_refs[s] {
            e += 1;
        }
        groups.push((s, e));
        s = e;
    }
    // Per group, the (column, first slot) pairs constant over it.
    let mut constant: Vec<Vec<(u32, u32)>> = vec![Vec::new(); groups.len()];
    // Per column, the groups whose rows leave its cell tier.
    let mut moved: Vec<Vec<u32>> = vec![Vec::new(); cells.dyn_columns.len()];
    for (ci, col) in cells.dyn_columns.iter().enumerate() {
        let mut slot = 0usize;
        for (g, &(s, e)) in groups.iter().enumerate() {
            let len = e - s;
            if len < MIN_RUN_ROWS {
                for row in s..e {
                    slot += usize::from(col.validity.get(row));
                }
                continue;
            }
            let first = slot;
            let mut all = true;
            for row in s..e {
                if col.validity.get(row) {
                    if all
                        && (is_nested(&col.cells, slot)
                            || !cells_equal(&col.cells, first, &col.cells, slot))
                    {
                        all = false;
                    }
                    slot += 1;
                } else {
                    all = false;
                }
            }
            if all {
                constant[g].push((ci as u32, first as u32));
                moved[ci].push(g as u32);
            }
        }
    }

    let mut tier = RunTier::new();
    let mut counts = RunCounts {
        rows: n as u64,
        ..RunCounts::default()
    };
    {
        let cols = &cells.dyn_columns;
        // Distinct set contents, interned as `plan_runs` interns them: a
        // group whose (column, value) list is already held shares its set.
        // `constant[g]` is in column order, so equal contents give equal keys.
        let mut set_of: HashMap<Vec<(u32, RunKey<'_>)>, u32> = HashMap::new();
        let mut distinct: Vec<usize> = Vec::new();
        let mut group_set: Vec<u32> = vec![0; groups.len()];
        for (g, members) in constant.iter().enumerate() {
            if members.is_empty() {
                continue;
            }
            let key: Vec<(u32, RunKey<'_>)> = members
                .iter()
                .map(|&(ci, slot)| (ci, cell_key(&cols[ci as usize].cells, slot as usize)))
                .collect();
            let next = distinct.len() as u32 + 1;
            let set = *set_of.entry(key).or_insert(next);
            if set == next {
                distinct.push(g);
            }
            group_set[g] = set;
        }

        // Run columns: every cell column some set lists, in the cell tier's
        // (name, type) order, each holding its distinct values once.
        let mut run_index: Vec<u32> = vec![NONE; cols.len()];
        let mut tables: Vec<(DynCells, HashMap<RunKey<'_>, u32>)> = Vec::new();
        for (ci, col) in cols.iter().enumerate() {
            if !moved[ci].is_empty() {
                run_index[ci] = tables.len() as u32;
                tables.push((DynCells::new(col.field_type), HashMap::new()));
            }
        }
        for &g in &distinct {
            for &(ci, slot) in &constant[g] {
                let col = &cols[ci as usize];
                let rc = run_index[ci as usize];
                let (values, entry_of) = &mut tables[rc as usize];
                let key = cell_key(&col.cells, slot as usize);
                let entry = match entry_of.get(&key) {
                    Some(&entry) => entry,
                    None => {
                        let entry = values.len() as u32;
                        values.push_from(&col.cells, slot as usize)?;
                        entry_of.insert(key, entry);
                        entry
                    }
                };
                tier.set_pairs.push((rc, entry));
            }
            tier.close_set();
        }
        tier.run_columns = cols
            .iter()
            .zip(&run_index)
            .filter(|(_, rc)| **rc != NONE)
            .zip(tables)
            .map(|((col, _), (values, _))| RunColumn::new(col.name.clone(), values))
            .collect();
        for (g, &(s, e)) in groups.iter().enumerate() {
            tier.push_run(e as u32, group_set[g]);
            if group_set[g] != 0 {
                counts.runs += 1;
                counts.run_cells += (constant[g].len() * (e - s)) as u64;
            }
        }
        counts.sets = distinct.len() as u64;
        counts.table_entries = tier
            .run_columns
            .iter()
            .map(|c| c.values().len() as u64)
            .sum();
    }

    // The cell tier without the moved cells.
    for (ci, col) in cells.dyn_columns.iter_mut().enumerate() {
        if moved[ci].is_empty() {
            continue;
        }
        let mut leaving = vec![false; n];
        for &g in &moved[ci] {
            let (s, e) = groups[g as usize];
            leaving[s..e].iter_mut().for_each(|x| *x = true);
        }
        let mut kept = DynCells::with_capacity(col.field_type, col.cells.len(), 0);
        let mut validity = Bitmap::with_capacity(n);
        let mut slot = 0usize;
        for (row, &leave) in leaving.iter().enumerate() {
            if col.validity.get(row) {
                if !leave {
                    kept.push_from(&col.cells, slot)?;
                }
                validity.push(!leave);
                slot += 1;
            } else {
                validity.push(false);
            }
        }
        col.cells = kept;
        col.validity = validity;
    }
    if !cells.dyn_col_dicts.is_empty() {
        bail!("a batch built from rows carries no column dictionaries");
    }
    Ok((cells, tier, counts))
}

/// No column resolved yet, or an attribute that is not a column cell.
const NONE: u32 = u32::MAX;
/// Marks an attribute whose column cell moves to the run tier.
const RUN_FORM: u32 = 1 << 31;

/// The type a value's column has (`attr_field_type` in ravel-logseg).
fn field_type_of(v: &AttrValue) -> FieldType {
    match v {
        AttrValue::Str(_) => FieldType::Str,
        AttrValue::I64(_) => FieldType::I64,
        AttrValue::F64(_) => FieldType::F64,
        AttrValue::Bool(_) => FieldType::Bool,
        AttrValue::Bytes(_) | AttrValue::List(_) | AttrValue::Map(_) => FieldType::Bytes,
    }
}

/// Run equality of two values of one type: bytes, floats by bit pattern;
/// nested values never.
fn run_equal(a: &AttrValue, b: &AttrValue) -> bool {
    match (a, b) {
        (AttrValue::Str(x), AttrValue::Str(y)) => x == y,
        (AttrValue::I64(x), AttrValue::I64(y)) => x == y,
        (AttrValue::F64(x), AttrValue::F64(y)) => x.to_bits() == y.to_bits(),
        (AttrValue::Bool(x), AttrValue::Bool(y)) => x == y,
        (AttrValue::Bytes(x), AttrValue::Bytes(y)) => x == y,
        _ => false,
    }
}

fn run_eligible(v: &AttrValue) -> bool {
    !matches!(v, AttrValue::List(_) | AttrValue::Map(_))
}

/// A dynamic column under construction in RUN-B.
struct Col<'a> {
    name: &'a str,
    field_type: FieldType,
    /// Last sorted row that took this (name, type), so a later occurrence in
    /// the row is a residual.
    last_row: u32,
    /// Classification: the group whose run is being checked, the rows of it
    /// that carried the first row's value so far, and that value.
    group: u32,
    matched: u32,
    value: Option<&'a AttrValue>,
    /// The group whose constant set lists this column.
    in_set: u32,
}

/// RUN-B: rows classified in writer order before any cell is built, with at
/// most `set_cap` non-empty sets when one is given.
fn arm_run_b(
    rows: &[NormalizedLogRecord],
    seq: u64,
    set_cap: Option<usize>,
) -> anyhow::Result<ArmOutput> {
    let t0 = thread_cpu_ns();
    let order = writer_order(rows);
    let plan = classify_rows(rows, &order, set_cap)?;
    let t1 = thread_cpu_ns();
    let batch = build_run_batch(rows, &order, plan)?;
    let counts = batch.1;
    let batch = batch.0;
    let t2 = thread_cpu_ns();
    let (bytes, sections, encode_ns) = encode(batch, seq)?;
    let times = ArmTimes {
        classify_ns: t1 - t0,
        build_ns: t2 - t1,
        encode_ns,
    };
    Ok(output(times, sections, counts, bytes))
}

/// What RUN-B's classification hands its batch build.
struct RowPlan<'a> {
    cols: Vec<Col<'a>>,
    /// Per sorted row, where its attributes start in `attr_col`; one more
    /// entry than rows.
    attr_start: Vec<u32>,
    /// Per attribute of each sorted row: its column, its column with
    /// [`RUN_FORM`] set, or [`NONE`] for a residual.
    attr_col: Vec<u32>,
    /// Stream groups `(end, set)`, set 0 for a group with no set.
    groups: Vec<(u32, u32)>,
    /// Distinct set contents: each column a set carries with its value, in
    /// column order. Entry 0 is the empty set.
    sets: Vec<Vec<(u32, &'a AttrValue)>>,
}

/// One pass over the rows in writer order: the stream-attribute check, each
/// attribute resolved to its column (per stream position hints checked by
/// name and type, then a map by name, as `try_from_rows` resolves them), and
/// for each stream of at least [`MIN_RUN_ROWS`] rows the columns whose first
/// occurrence carries one value on every row. Set contents are interned, as
/// `plan_runs` in ravel-logseg interns them: a stream whose content is
/// already held shares that set, and only a new content spends `set_cap`.
/// Past the cap, a stream whose content would be a new set stays cell-form.
fn classify_rows<'a>(
    rows: &'a [NormalizedLogRecord],
    order: &[u32],
    set_cap: Option<usize>,
) -> anyhow::Result<RowPlan<'a>> {
    let limit = set_cap.unwrap_or(usize::MAX);
    let n = order.len();
    let total_attrs: usize = rows.iter().map(|r| r.attrs.len()).sum();
    let mut plan = RowPlan {
        cols: Vec::new(),
        attr_start: Vec::with_capacity(n + 1),
        attr_col: Vec::with_capacity(total_attrs),
        groups: Vec::new(),
        sets: vec![Vec::new()],
    };
    plan.attr_start.push(0);
    let mut col_index: HashMap<&'a str, [u32; 5]> = HashMap::new();
    let mut set_of: HashMap<Vec<(u32, RunKey<'a>)>, u32> = HashMap::new();
    let mut content: Vec<(u32, &'a AttrValue)> = Vec::new();
    let mut hints: Vec<u32> = Vec::new();
    let mut touched: Vec<u32> = Vec::new();
    let mut s = 0usize;
    while s < n {
        let first = &rows[order[s] as usize];
        let mut e = s + 1;
        while e < n && rows[order[e] as usize].stream_id == first.stream_id {
            e += 1;
        }
        let g = plan.groups.len() as u32;
        let classify = e - s >= MIN_RUN_ROWS;
        hints.clear();
        touched.clear();
        for (i, &ri) in order[s..e].iter().enumerate() {
            let row = (s + i) as u32;
            let r = &rows[ri as usize];
            if !Arc::ptr_eq(&first.stream_attrs, &r.stream_attrs)
                && first.stream_attrs[..] != r.stream_attrs[..]
            {
                return Err(LogSegError::InconsistentStreamAttrs(format!(
                    "stream {} carries two different stream_attrs blobs",
                    r.stream_id.to_hex()
                ))
                .into());
            }
            for (j, (k, v)) in r.attrs.iter().enumerate() {
                let ty = field_type_of(v);
                let hinted = hints.get(j).copied().filter(|&c| {
                    let col = &plan.cols[c as usize];
                    col.field_type == ty && col.name == k.as_str()
                });
                let c = match hinted {
                    Some(c) => c,
                    None => {
                        let slots = col_index.entry(k.as_str()).or_insert([NONE; 5]);
                        let slot = &mut slots[ty.to_u8() as usize - 1];
                        if *slot == NONE {
                            *slot = plan.cols.len() as u32;
                            plan.cols.push(Col {
                                name: k.as_str(),
                                field_type: ty,
                                last_row: NONE,
                                group: NONE,
                                matched: 0,
                                value: None,
                                in_set: NONE,
                            });
                        }
                        let c = *slot;
                        match hints.get_mut(j) {
                            Some(h) => *h = c,
                            None => hints.push(c),
                        }
                        c
                    }
                };
                let col = &mut plan.cols[c as usize];
                if col.last_row == row {
                    plan.attr_col.push(NONE);
                    continue;
                }
                col.last_row = row;
                plan.attr_col.push(c);
                if !classify {
                    continue;
                }
                if i == 0 {
                    if run_eligible(v) {
                        col.group = g;
                        col.matched = 1;
                        col.value = Some(v);
                        touched.push(c);
                    }
                } else if col.group == g
                    && col.matched == i as u32
                    && col.value.is_some_and(|first| run_equal(first, v))
                {
                    col.matched += 1;
                }
            }
            plan.attr_start.push(plan.attr_col.len() as u32);
        }
        let mut set = 0u32;
        if classify {
            let len = (e - s) as u32;
            content.clear();
            for &c in &touched {
                let col = &plan.cols[c as usize];
                if col.matched == len
                    && let Some(v) = col.value
                {
                    content.push((c, v));
                }
            }
            if !content.is_empty() {
                content.sort_unstable_by_key(|&(c, _)| c);
                let key = content
                    .iter()
                    .map(|&(c, v)| {
                        value_key(v)
                            .map(|k| (c, k))
                            .ok_or_else(|| anyhow!("a nested value in a constant set"))
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?;
                if let Some(&id) = set_of.get(&key) {
                    set = id;
                } else if set_of.len() < limit {
                    set = plan.sets.len() as u32;
                    plan.sets.push(content.clone());
                    set_of.insert(key, set);
                }
            }
            if set != 0 {
                for &(c, _) in &content {
                    plan.cols[c as usize].in_set = g;
                }
                let lo = plan.attr_start[s] as usize;
                let hi = plan.attr_start[e] as usize;
                for a in &mut plan.attr_col[lo..hi] {
                    if *a != NONE && plan.cols[*a as usize].in_set == g {
                        *a |= RUN_FORM;
                    }
                }
            }
        }
        plan.groups.push((e as u32, set));
        s = e;
    }
    Ok(plan)
}

/// Heap bytes at the push of one flush: R's cell batch, RUN-B's run batch,
/// RUN-B's classification scratch (row order, per-attribute columns, row
/// offsets, group sets and set members) that lives until its batch is built,
/// and RUN-B-CAP's run batch. The interning maps are dropped before the push
/// and are not counted.
#[derive(Clone, Copy, Debug)]
pub struct HeapBytes {
    pub r_batch: usize,
    pub run_b_batch: usize,
    pub run_b_scratch: usize,
    pub run_b_cap_batch: usize,
}

pub fn heap_bytes(rows: &[NormalizedLogRecord]) -> anyhow::Result<HeapBytes> {
    let r_batch = ColumnarLogBatch::try_from_rows(rows)?.heap_bytes();
    let order = writer_order(rows);
    let capped = classify_rows(rows, &order, Some(SetCap::DEFAULT.sets_for(rows.len())))?;
    let run_b_cap_batch = build_run_batch(rows, &order, capped)?.0.heap_bytes();
    let plan = classify_rows(rows, &order, None)?;
    let run_b_scratch = order.capacity() * 4
        + plan.attr_col.capacity() * 4
        + plan.attr_start.capacity() * 4
        + plan.groups.capacity() * std::mem::size_of::<(u32, u32)>()
        + plan.sets.capacity() * std::mem::size_of::<Vec<(u32, &AttrValue)>>()
        + plan
            .sets
            .iter()
            .map(|m| m.capacity() * std::mem::size_of::<(u32, &AttrValue)>())
            .sum::<usize>();
    let (batch, _) = build_run_batch(rows, &order, plan)?;
    Ok(HeapBytes {
        r_batch,
        run_b_batch: batch.heap_bytes(),
        run_b_scratch,
        run_b_cap_batch,
    })
}

/// The run batch from RUN-B's plan: fixed columns and the stream directory
/// in writer order, each attribute's cell pushed to its resolved column
/// unless it is run-form or a residual, then the run tier.
fn build_run_batch(
    rows: &[NormalizedLogRecord],
    order: &[u32],
    plan: RowPlan<'_>,
) -> anyhow::Result<(RunLogBatch, RunCounts)> {
    let n = order.len();
    let mut batch = ColumnarLogBatch::new();
    batch.num_rows = n;
    let (mut sev_bytes, mut body_bytes, mut traces, mut spans) = (0usize, 0usize, 0, 0);
    for r in rows {
        sev_bytes += r.severity_text.len();
        body_bytes += r.body.len();
        traces += usize::from(r.trace_id.is_some());
        spans += usize::from(r.span_id.is_some());
    }
    batch.ts_ns = Vec::with_capacity(n);
    batch.observed_ts_ns = Vec::with_capacity(n);
    batch.severity_num = Vec::with_capacity(n);
    batch.flags = Vec::with_capacity(n);
    batch.severity_text = VarBytes::with_capacity(n, sev_bytes);
    batch.body = VarBytes::with_capacity(n, body_bytes);
    batch.trace_id = Vec::with_capacity(traces * 16);
    batch.trace_id_validity = Bitmap::with_capacity(n);
    batch.span_id = Vec::with_capacity(spans * 8);
    batch.span_id_validity = Bitmap::with_capacity(n);
    batch.stream_refs = Vec::with_capacity(n);
    batch.residual_attrs = vec![Vec::new(); n];
    batch.stream_ids = Vec::with_capacity(plan.groups.len());
    batch.stream_attrs = Vec::with_capacity(plan.groups.len());

    let mut cells: Vec<DynCells> = plan
        .cols
        .iter()
        .map(|c| DynCells::new(c.field_type))
        .collect();
    let mut validity: Vec<Bitmap> = plan.cols.iter().map(|_| Bitmap::with_capacity(n)).collect();

    let mut start = 0usize;
    for (g, (end, _)) in plan.groups.iter().enumerate() {
        let end = *end as usize;
        let first = &rows[order[start] as usize];
        batch.stream_ids.push(first.stream_id);
        batch.stream_attrs.push(first.stream_attrs.to_vec());
        for row in start..end {
            let r = &rows[order[row] as usize];
            batch.ts_ns.push(r.ts_ns);
            batch.observed_ts_ns.push(r.observed_ts_ns);
            batch.severity_num.push(r.severity_num);
            batch.flags.push(r.flags);
            batch.severity_text.push(r.severity_text.as_bytes());
            batch.body.push(r.body.as_bytes());
            match &r.trace_id {
                Some(t) => {
                    batch.trace_id.extend_from_slice(t);
                    batch.trace_id_validity.push(true);
                }
                None => batch.trace_id_validity.push(false),
            }
            match &r.span_id {
                Some(s) => {
                    batch.span_id.extend_from_slice(s);
                    batch.span_id_validity.push(true);
                }
                None => batch.span_id_validity.push(false),
            }
            batch.stream_refs.push(g as u32);
            let lo = plan.attr_start[row] as usize;
            for (j, (k, v)) in r.attrs.iter().enumerate() {
                let a = plan.attr_col[lo + j];
                if a == NONE {
                    batch.residual_attrs[row].push((k.clone(), v.clone()));
                } else if a & RUN_FORM == 0 {
                    let c = a as usize;
                    cells[c].push_value(v)?;
                    validity[c].pad_to(row);
                    validity[c].push(true);
                }
            }
        }
        start = end;
    }

    // Column ids in (name, type) order, the order of the cell and run tiers.
    let mut sorted: Vec<u32> = (0..plan.cols.len() as u32).collect();
    sorted.sort_unstable_by(|&a, &b| {
        let (x, y) = (&plan.cols[a as usize], &plan.cols[b as usize]);
        (x.name, x.field_type.to_u8()).cmp(&(y.name, y.field_type.to_u8()))
    });
    let mut cells: Vec<Option<DynCells>> = cells.into_iter().map(Some).collect();
    let mut validity: Vec<Option<Bitmap>> = validity.into_iter().map(Some).collect();
    batch.dyn_columns = Vec::with_capacity(sorted.len());
    for &c in &sorted {
        let col = &plan.cols[c as usize];
        let mut v = validity[c as usize].take().unwrap_or_default();
        v.pad_to(n);
        batch.dyn_columns.push(DynColumn {
            name: col.name.to_owned(),
            field_type: col.field_type,
            cells: cells[c as usize]
                .take()
                .unwrap_or_else(|| DynCells::new(col.field_type)),
            validity: v,
        });
    }

    // Run columns: every column some set lists, in (name, type) order, each
    // holding its distinct values once, as `plan_runs` interns them.
    let mut in_any = vec![false; plan.cols.len()];
    for members in &plan.sets {
        for &(c, _) in members {
            in_any[c as usize] = true;
        }
    }
    let mut run_index = vec![NONE; plan.cols.len()];
    let mut tables: Vec<(DynCells, HashMap<RunKey<'_>, u32>)> = Vec::new();
    let mut names: Vec<&str> = Vec::new();
    for &c in &sorted {
        if in_any[c as usize] {
            run_index[c as usize] = tables.len() as u32;
            let col = &plan.cols[c as usize];
            tables.push((DynCells::new(col.field_type), HashMap::new()));
            names.push(col.name);
        }
    }
    // Set ids are the plan's; each set's pairs in run column order.
    let mut tier = RunTier::new();
    let mut pairs: Vec<(u32, u32)> = Vec::new();
    for members in plan.sets.iter().skip(1) {
        pairs.clear();
        for &(c, value) in members {
            let rc = run_index[c as usize];
            let (values, entry_of) = &mut tables[rc as usize];
            let key = value_key(value).ok_or_else(|| anyhow!("a nested value in a set"))?;
            let entry = match entry_of.get(&key) {
                Some(&entry) => entry,
                None => {
                    let entry = values.len() as u32;
                    values.push_value(value)?;
                    entry_of.insert(key, entry);
                    entry
                }
            };
            pairs.push((rc, entry));
        }
        pairs.sort_unstable();
        tier.set_pairs.extend_from_slice(&pairs);
        tier.close_set();
    }
    let mut counts = RunCounts {
        rows: n as u64,
        attr_cells: plan.attr_col.len() as u64,
        sets: (plan.sets.len() - 1) as u64,
        ..RunCounts::default()
    };
    let mut start = 0u32;
    for &(end, set) in &plan.groups {
        tier.push_run(end, set);
        if set != 0 {
            counts.runs += 1;
            counts.run_cells += plan.sets[set as usize].len() as u64 * u64::from(end - start);
        }
        start = end;
    }
    tier.run_columns = names
        .into_iter()
        .zip(tables)
        .map(|(name, (values, _))| RunColumn::new(name.to_owned(), values))
        .collect();
    counts.table_entries = tier
        .run_columns
        .iter()
        .map(|c| c.values().len() as u64)
        .sum();
    Ok((tier.into_batch(batch)?, counts))
}

/// How a flush's runs share set contents and table values, from RUN-B's
/// classification with no cap. Untimed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SetSharing {
    /// Runs whose set is not empty.
    pub runs: u64,
    /// Distinct non-empty set contents.
    pub sets: u64,
    /// Distinct sets that more than one run carries.
    pub shared_sets: u64,
    /// Runs that carry a set another run of the flush also carries.
    pub runs_in_shared_sets: u64,
    /// (column, value) pairs over all runs' sets, one set per run.
    pub pairs_per_run: u64,
    /// (column, value) pairs over the distinct sets.
    pub pairs_per_set: u64,
    /// Columns some set lists.
    pub run_columns: u64,
    /// Distinct values over all run columns' tables.
    pub table_entries: u64,
    /// Run columns whose table holds one value: the same value on every run
    /// that lists the column.
    pub one_value_columns: u64,
    /// Run columns every run lists with one value: a constant of the whole
    /// flush's runs.
    pub flush_constant_columns: u64,
}

impl SetSharing {
    pub fn add(&mut self, o: &SetSharing) {
        self.runs += o.runs;
        self.sets += o.sets;
        self.shared_sets += o.shared_sets;
        self.runs_in_shared_sets += o.runs_in_shared_sets;
        self.pairs_per_run += o.pairs_per_run;
        self.pairs_per_set += o.pairs_per_set;
        self.run_columns += o.run_columns;
        self.table_entries += o.table_entries;
        self.one_value_columns += o.one_value_columns;
        self.flush_constant_columns += o.flush_constant_columns;
    }
}

pub fn set_sharing(rows: &[NormalizedLogRecord]) -> anyhow::Result<SetSharing> {
    let order = writer_order(rows);
    let plan = classify_rows(rows, &order, None)?;
    let mut uses = vec![0u64; plan.sets.len()];
    for &(_, set) in &plan.groups {
        uses[set as usize] += 1;
    }
    let mut out = SetSharing::default();
    // Per column: runs listing it, and its distinct values.
    let mut listed = vec![0u64; plan.cols.len()];
    let mut values: Vec<std::collections::HashSet<RunKey<'_>>> =
        vec![std::collections::HashSet::new(); plan.cols.len()];
    for (set, members) in plan.sets.iter().enumerate().skip(1) {
        let u = uses[set];
        out.runs += u;
        out.sets += 1;
        if u > 1 {
            out.shared_sets += 1;
            out.runs_in_shared_sets += u;
        }
        out.pairs_per_set += members.len() as u64;
        out.pairs_per_run += members.len() as u64 * u;
        for &(c, v) in members {
            listed[c as usize] += u;
            let key = value_key(v).ok_or_else(|| anyhow!("a nested value in a set"))?;
            values[c as usize].insert(key);
        }
    }
    for (c, vals) in values.iter().enumerate() {
        if vals.is_empty() {
            continue;
        }
        out.run_columns += 1;
        out.table_entries += vals.len() as u64;
        if vals.len() == 1 {
            out.one_value_columns += 1;
            if listed[c] == out.runs {
                out.flush_constant_columns += 1;
            }
        }
    }
    Ok(out)
}

/// The object hash of every arm, and of `push_columnar` itself, over one
/// flush; an error names the first arm whose object differs from R's.
pub fn byte_check(rows: &[NormalizedLogRecord], seq: u64) -> anyhow::Result<[u8; 32]> {
    let reference = literal_push_columnar(rows, seq)?;
    for arm in Arm::ALL {
        let out = arm.run(rows, seq)?;
        if out.hash != reference {
            bail!(
                "{} wrote different bytes from push_columnar ({} rows, {} runs)",
                arm.name(),
                rows.len(),
                out.counts.runs
            );
        }
    }
    Ok(reference)
}

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

/// One stream's identity, as normalization builds it.
fn stream_identity(name: &str) -> StreamIdentity {
    let blob = stream_attrs_bytes(
        &[("edge.stream".to_string(), AttrValue::Str(name.to_string()))],
        "",
        "",
        &[],
    );
    (log_stream_id_from_preimage(&blob), Arc::from(blob))
}

fn record(
    stream: &StreamIdentity,
    ts_ns: i64,
    body: String,
    attrs: Vec<(String, AttrValue)>,
) -> NormalizedLogRecord {
    NormalizedLogRecord {
        stream_id: stream.0,
        stream_attrs: Arc::clone(&stream.1),
        ts_ns,
        observed_ts_ns: 0,
        severity_num: 9,
        severity_text: "INFO".to_string(),
        body,
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs,
    }
}

fn s(v: &str) -> AttrValue {
    AttrValue::Str(v.to_string())
}

/// Rows that put every rule a run must keep in one flush, in an arrival
/// order that is not writer order:
///
/// - stream `a`, 6 rows: a name repeated in one record whose first
///   occurrence is constant and second is not; one name under two types,
///   both constant; an attribute absent on one row; a float that is `0.0` on
///   some rows and `-0.0` on others; a constant NaN; a constant list; a list
///   and a bytes value under one name; two rows with equal timestamps; one
///   row with its attributes in another order.
/// - stream `b`, 3 rows: too short for a run.
/// - stream `c`, 5 rows: a repeated name whose first occurrence varies and
///   second is constant.
/// - stream `d`, 4 rows, the shortest run, every attribute constant.
pub fn edge_rows() -> Vec<NormalizedLogRecord> {
    let a = stream_identity("a");
    let b = stream_identity("b");
    let c = stream_identity("c");
    let d = stream_identity("d");
    let mut out = Vec::new();
    let a_ts = [50, 10, 30, 30, 20, 60];
    for (i, ts) in a_ts.iter().enumerate() {
        let mut attrs = vec![
            ("dup".to_string(), s("x")),
            ("k".to_string(), s("same")),
            ("dup".to_string(), AttrValue::Str(format!("v{i}"))),
            ("two".to_string(), s("1")),
            ("two".to_string(), AttrValue::I64(1)),
            (
                "f".to_string(),
                AttrValue::F64(if i < 3 { 0.0 } else { -0.0 }),
            ),
            ("nan".to_string(), AttrValue::F64(f64::NAN)),
            ("list".to_string(), AttrValue::List(vec![AttrValue::I64(1)])),
            ("lb".to_string(), AttrValue::List(vec![s("q")])),
            ("lb".to_string(), AttrValue::Bytes(b"z".to_vec())),
            ("flag".to_string(), AttrValue::Bool(true)),
            ("raw".to_string(), AttrValue::Bytes(vec![1, 2])),
            ("var".to_string(), AttrValue::I64(i as i64)),
        ];
        if i != 3 {
            attrs.push(("gap".to_string(), s("g")));
        }
        if i == 4 {
            attrs.reverse();
        }
        out.push(record(&a, *ts, format!("a{i}"), attrs));
        if i % 2 == 0 {
            out.push(record(
                &b,
                100 - i as i64,
                format!("b{i}"),
                vec![("k".to_string(), s("same"))],
            ));
        }
    }
    for i in 0..5 {
        out.insert(
            i * 2,
            record(
                &c,
                5 - i as i64,
                format!("c{i}"),
                vec![
                    ("d2".to_string(), AttrValue::Str(format!("w{i}"))),
                    ("d2".to_string(), s("c")),
                    ("k".to_string(), s("same")),
                ],
            ),
        );
    }
    for i in 0..4 {
        out.push(record(
            &d,
            7,
            format!("d{i}"),
            vec![
                ("k".to_string(), s("same")),
                ("n".to_string(), AttrValue::I64(42)),
                ("e".to_string(), AttrValue::F64(-0.0)),
            ],
        ));
    }
    out
}

/// `streams` streams of `rows_per_stream` rows each, every attribute
/// constant over its stream, rows arriving round robin over the streams.
pub fn many_stream_rows(streams: usize, rows_per_stream: usize) -> Vec<NormalizedLogRecord> {
    let ids: Vec<_> = (0..streams)
        .map(|st| stream_identity(&format!("many{st}")))
        .collect();
    let mut out = Vec::with_capacity(streams * rows_per_stream);
    for i in 0..rows_per_stream {
        for (st, id) in ids.iter().enumerate() {
            out.push(record(
                id,
                i as i64,
                format!("{st}-{i}"),
                vec![
                    ("host".to_string(), AttrValue::Str(format!("h{st}"))),
                    ("replicas".to_string(), AttrValue::I64(st as i64 % 7)),
                    ("seq".to_string(), AttrValue::I64(i as i64)),
                ],
            ));
        }
    }
    out
}

/// `streams` streams of `rows_per_stream` rows each, rows arriving round
/// robin, where stream `st` carries constant set content `st % contents`:
/// `host` is `h{st % contents}` and `zone` is `z{st % contents % 3}`, and
/// `seq` varies. Different streams share a set content, and different
/// contents share a `zone` value.
pub fn shared_content_rows(
    streams: usize,
    rows_per_stream: usize,
    contents: usize,
) -> Vec<NormalizedLogRecord> {
    let ids: Vec<_> = (0..streams)
        .map(|st| stream_identity(&format!("shared{st}")))
        .collect();
    let mut out = Vec::with_capacity(streams * rows_per_stream);
    for i in 0..rows_per_stream {
        for (st, id) in ids.iter().enumerate() {
            let content = st % contents.max(1);
            out.push(record(
                id,
                i as i64,
                format!("{st}-{i}"),
                vec![
                    ("host".to_string(), AttrValue::Str(format!("h{content}"))),
                    (
                        "zone".to_string(),
                        AttrValue::Str(format!("z{}", content % 3)),
                    ),
                    ("seq".to_string(), AttrValue::I64(i as i64)),
                ],
            ));
        }
    }
    out
}

/// A random flush of a few streams, each row a copy of its stream's
/// template with values changed, attributes dropped, repeated or reordered
/// at random, timestamps drawn from a narrow range so ties occur, and rows
/// in random arrival order.
pub fn fuzz_rows(seed: u64) -> Vec<NormalizedLogRecord> {
    const NAMES: [&str; 6] = ["a", "b", "c", "d", "e", "f"];
    let mut rng = Rng(seed);
    let streams = 1 + rng.below(6) as usize;
    let value = |rng: &mut Rng| -> AttrValue {
        let pick = rng.below(2);
        match rng.below(7) {
            0 => AttrValue::Str(format!("s{pick}")),
            1 => AttrValue::I64(pick as i64),
            2 => AttrValue::F64(if pick == 0 { 0.0 } else { -0.0 }),
            3 => AttrValue::Bool(pick == 0),
            4 => AttrValue::Bytes(vec![pick as u8]),
            5 => AttrValue::List(vec![AttrValue::I64(pick as i64)]),
            _ => AttrValue::F64(f64::from_bits(0x7ff8_0000_0000_0000 | pick)),
        }
    };
    let mut out = Vec::new();
    for st in 0..streams {
        let id = stream_identity(&format!("fuzz{st}"));
        let width = rng.below(6) as usize;
        let template: Vec<(String, AttrValue)> = (0..width)
            .map(|_| {
                let name = NAMES[rng.below(NAMES.len() as u64) as usize].to_string();
                (name, value(&mut rng))
            })
            .collect();
        let rows = 1 + rng.below(12);
        for i in 0..rows {
            let mut attrs = Vec::with_capacity(template.len() + 1);
            for (k, v) in &template {
                if rng.chance(8) {
                    continue;
                }
                let v = if rng.chance(12) {
                    value(&mut rng)
                } else {
                    v.clone()
                };
                attrs.push((k.clone(), v));
                if rng.chance(5) {
                    attrs.push((k.clone(), value(&mut rng)));
                }
            }
            if rng.chance(10) {
                attrs.reverse();
            }
            out.push(record(&id, rng.below(8) as i64, format!("{st}-{i}"), attrs));
        }
    }
    for i in (1..out.len()).rev() {
        let j = rng.below(i as u64 + 1) as usize;
        out.swap(i, j);
    }
    out
}
