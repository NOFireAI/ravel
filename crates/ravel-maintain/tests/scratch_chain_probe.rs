//! Measurement probe for the one-pass scatter route's scratch and ordering
//! chain at its real grain (issue #4944, #3853 phase 4): about 8 rows per
//! fragment.
//!
//! A generated fixture of L0-shaped inputs (9,400 rows over 1,250 streams each,
//! sorted by stream then timestamp) runs through five stages, each timed on its
//! own with thread CPU time and wall time on one thread:
//!
//! 1. slice: cut each stream's run out of the input batch (the fragment);
//! 2. push: `ExtentWriter::push` every fragment, then finish;
//! 3. read: `ExtentReader::read_range` for each of the 16 ranges;
//! 4. order: `ScatterOrderIter` per stream over the fragments read back;
//! 5. assemble: encoder batches of 8,192 rows per stream with slice and
//!    append (a run covering a whole fragment is appended without a slice),
//!    plus an alternative (5b) that copies row ranges into the growing batch
//!    through the batch's public fields, with no intermediate slice.
//!
//! Two arms alternate: raw frames and zstd level 1 frames. The probe asserts
//! its own counts, so a run that did less work than the table claims fails.
//!
//! Ignored by default. Build it in release, then run the test executable
//! cargo prints, so compile time stays out of the numbers:
//!
//! ```sh
//! cargo test --release -p ravel-maintain --test scratch_chain_probe --no-run
//! <executable> --ignored --nocapture
//! ```
//!
//! `RAVEL_SCRATCH_PROBE_INPUTS` (default 200) sets the input count,
//! `RAVEL_SCRATCH_PROBE_REPS` (default 5, at least 5) the timed repetitions per
//! arm, and `RAVEL_SCRATCH_PROBE_DIR` the scratch root (default: the system
//! temporary directory).
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use ravel_logseg::columnar_batch::{ColumnarLogBatch, DynColumn};
use ravel_logseg::{AttrValue, LogRecord, LogStreamId};
use ravel_maintain::rlog_scatter_order::{
    OrderRun, ScatterOrderConfig, ScatterOrderIter, ScatterOrderStats, StreamFragment,
};
use ravel_maintain::rlog_scratch_extent::{
    ByteAllowance, ExtentConfig, ExtentCounters, ExtentWriter, ScratchFragment, StreamKey,
};

const ROWS_PER_INPUT: usize = 9_400;
const STREAMS: u32 = 1_250;
const RANGES: u32 = 16;
/// The stream holding about 5 percent of each input's rows.
const BIG_STREAM: u32 = 617;
const BIG_STREAM_ROWS: usize = ROWS_PER_INPUT * 5 / 100;
const ENCODER_BATCH_ROWS: usize = 8_192;
const VOCABULARY: usize = 3_000;
/// Each input's own time span; an interleaving stream reaches back 1 to 6
/// spans.
const INPUT_SPAN_NS: i64 = 10_000_000_000;
const BASE_NS: i64 = 1_767_225_600_000_000_000;
const SEED: u64 = 0x4944_3853_0004_0001;

const STAGES: [&str; 6] = [
    "1 slice",
    "2 push+finish",
    "3 read_range",
    "4 order",
    "5 assemble slice+append",
    "5b assemble copy (alt)",
];

/// splitmix64.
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
        self.next() % n
    }
}

fn mix(a: u64, b: u64) -> u64 {
    Rng(a.wrapping_mul(0x2545_f491_4f6c_dd1d) ^ b).next()
}

fn stream_key(ordinal: u32) -> StreamKey {
    let mut id = [0u8; 16];
    id[..4].copy_from_slice(&ordinal.to_be_bytes());
    id[4..12].copy_from_slice(&mix(SEED, u64::from(ordinal)).to_be_bytes());
    StreamKey {
        ordinal,
        id: LogStreamId(id),
    }
}

/// One generated L0 input: its batch, sorted by (stream, ts), and each
/// stream's run of rows in it.
struct Input {
    batch: ColumnarLogBatch,
    runs: Vec<(u32, Range<usize>)>,
}

struct Fixture {
    inputs: Vec<Input>,
    /// Per stream, the reference order: a stable sort by (ts, input ordinal,
    /// row ordinal in the input).
    reference: Vec<Vec<(i64, u32, u64)>>,
    /// The source row ordinals 0..ROWS_PER_INPUT, sliced per fragment.
    row_ordinals: Vec<u64>,
    rows: u64,
    fragments: u64,
}

fn vocabulary(rng: &mut Rng) -> Vec<String> {
    (0..VOCABULARY)
        .map(|_| {
            let len = 3 + rng.below(8) as usize;
            (0..len)
                .map(|_| char::from(b'a' + rng.below(26) as u8))
                .collect()
        })
        .collect()
}

/// Rows per stream in input `input`: the big stream holds 5 percent, the rest
/// split by a fixed per-stream weight of 1 to 12, every stream at least one.
fn stream_rows(input: u32) -> Vec<usize> {
    let weight = |s: u32| 1 + mix(SEED ^ 0x77, u64::from(s)) % 12;
    let rest = (ROWS_PER_INPUT - BIG_STREAM_ROWS) as u64;
    let total_weight: u64 = (0..STREAMS).filter(|&s| s != BIG_STREAM).map(weight).sum();
    let mut counts: Vec<usize> = (0..STREAMS)
        .map(|s| {
            if s == BIG_STREAM {
                BIG_STREAM_ROWS
            } else {
                ((weight(s) * rest / total_weight) as usize).max(1)
            }
        })
        .collect();
    let mut left = ROWS_PER_INPUT - counts.iter().sum::<usize>();
    let others: Vec<u32> = (0..STREAMS).filter(|&s| s != BIG_STREAM).collect();
    let mut at = (mix(SEED ^ 0x99, u64::from(input)) % others.len() as u64) as usize;
    while left > 0 {
        counts[others[at] as usize] += 1;
        left -= 1;
        at = (at + 1) % others.len();
    }
    counts
}

fn build_input(input: u32, vocab: &[String], rng: &mut Rng) -> Input {
    const SEVERITY: [(&str, u8); 5] = [
        ("TRACE", 1),
        ("DEBUG", 5),
        ("INFO", 9),
        ("WARN", 13),
        ("ERROR", 17),
    ];
    const SEVERITY_PICK: [usize; 10] = [0, 1, 1, 2, 2, 2, 2, 2, 3, 4];
    const ZONES: [&str; 3] = ["zone-a", "zone-b", "zone-c"];
    const STATUS: [i64; 5] = [200, 200, 200, 404, 503];
    let counts = stream_rows(input);
    let base = BASE_NS + i64::from(input) * INPUT_SPAN_NS;
    let mut records = Vec::with_capacity(ROWS_PER_INPUT);
    let mut runs = Vec::with_capacity(STREAMS as usize);
    for s in 0..STREAMS {
        let key = stream_key(s);
        let n = counts[s as usize];
        // A third of the streams interleave with the previous 1 to 6 inputs.
        let lo = if s % 3 == 0 {
            let back = 1 + (mix(u64::from(s), u64::from(input)) % 6) as i64;
            base - back * INPUT_SPAN_NS
        } else {
            base
        };
        let width = (base + INPUT_SPAN_NS - lo) as u64;
        let mut ts: Vec<i64> = (0..n).map(|_| lo + rng.below(width) as i64).collect();
        ts.sort_unstable();
        let app = format!("app-{:04}", s);
        let stream_attrs =
            format!("service.name=svc-{s:04};k8s.cluster=probe;region=r1").into_bytes();
        let start = records.len();
        for t in ts {
            let (sev_text, sev_num) = SEVERITY[SEVERITY_PICK[rng.below(10) as usize]];
            let target = 150 + rng.below(101) as usize;
            let mut body = String::with_capacity(target + 12);
            while body.len() < target {
                if !body.is_empty() {
                    body.push(' ');
                }
                body.push_str(&vocab[rng.below(VOCABULARY as u64) as usize]);
            }
            body.truncate(target);
            let attrs = vec![
                (
                    "k8s.pod.name".to_string(),
                    AttrValue::Str(format!("{app}-7f9c-{}", rng.below(3))),
                ),
                (
                    "k8s.namespace.name".to_string(),
                    AttrValue::Str(format!("ns-{:02}", s % 40)),
                ),
                (
                    "k8s.container.name".to_string(),
                    AttrValue::Str(format!("{app}-c{}", rng.below(2))),
                ),
                (
                    "k8s.node.name".to_string(),
                    AttrValue::Str(format!(
                        "node-{:03}",
                        (u64::from(s) * 7 + rng.below(2)) % 60
                    )),
                ),
                ("app".to_string(), AttrValue::Str(app.clone())),
                (
                    "zone".to_string(),
                    AttrValue::Str(ZONES[(s % 3) as usize].to_string()),
                ),
                (
                    "http.status".to_string(),
                    AttrValue::I64(STATUS[rng.below(5) as usize]),
                ),
                (
                    "duration_ms".to_string(),
                    AttrValue::I64(rng.below(5_000) as i64),
                ),
            ];
            records.push(LogRecord {
                stream_id: key.id,
                stream_attrs: stream_attrs.clone(),
                ts_ns: t,
                observed_ts_ns: t + rng.below(1_000_000) as i64,
                severity_num: sev_num,
                severity_text: sev_text.to_string(),
                body,
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs,
            });
        }
        runs.push((s, start..records.len()));
    }
    let batch = ColumnarLogBatch::try_from_records(&records).expect("fixture batch");
    Input { batch, runs }
}

fn build_fixture(inputs_n: u32) -> Fixture {
    let mut rng = Rng(SEED);
    let vocab = vocabulary(&mut rng);
    let mut inputs = Vec::with_capacity(inputs_n as usize);
    let mut reference: Vec<Vec<(i64, u32, u64)>> = vec![Vec::new(); STREAMS as usize];
    let mut rows = 0u64;
    let mut fragments = 0u64;
    for i in 0..inputs_n {
        let input = build_input(i, &vocab, &mut rng);
        assert_eq!(input.batch.num_rows, ROWS_PER_INPUT);
        assert_eq!(input.batch.stream_ids.len(), STREAMS as usize);
        for (s, run) in &input.runs {
            assert!(!run.is_empty(), "every stream is present in every input");
            for r in run.clone() {
                reference[*s as usize].push((input.batch.ts_ns[r], i, r as u64));
            }
        }
        rows += input.batch.num_rows as u64;
        fragments += input.runs.len() as u64;
        inputs.push(input);
    }
    for r in &mut reference {
        r.sort();
    }
    Fixture {
        inputs,
        reference,
        row_ordinals: (0..ROWS_PER_INPUT as u64).collect(),
        rows,
        fragments,
    }
}

fn thread_cpu_ns() -> u64 {
    let ts = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

#[derive(Clone, Copy, Debug, Default)]
struct Spent {
    cpu_ns: u64,
    wall_ns: u64,
}

struct Mark {
    cpu: u64,
    wall: Instant,
}

fn mark() -> Mark {
    Mark {
        cpu: thread_cpu_ns(),
        wall: Instant::now(),
    }
}

impl Mark {
    fn add_to(self, spent: &mut Spent) {
        spent.cpu_ns += thread_cpu_ns().saturating_sub(self.cpu);
        spent.wall_ns += self.wall.elapsed().as_nanos() as u64;
    }
}

/// Adapter: the order stage reads a [`ScratchFragment`] through
/// [`StreamFragment`], which the extent module does not implement for it.
struct Frag<'a>(&'a ScratchFragment);

impl StreamFragment for Frag<'_> {
    fn input_ordinal(&self) -> u32 {
        self.0.input_ordinal
    }
    fn len(&self) -> usize {
        self.0.batch.num_rows
    }
    fn ts(&self, index: usize) -> i64 {
        self.0.batch.ts_ns[index]
    }
    fn row_ordinal(&self, index: usize) -> u64 {
        self.0.source_rows[index]
    }
}

fn present_before(validity: &ravel_logseg::columnar_batch::Bitmap, row: usize) -> usize {
    (0..row).filter(|&r| validity.get(r)).count()
}

/// Copies rows `rows` of `src` onto the end of `dst` through the batch's
/// public fields, with no intermediate batch: the per-row stand-in for a
/// range append the public API lacks. Refuses dictionary-shaped batches. The
/// verifying pass checks it produces what `dst.append(&src.slice(rows))`
/// produces, on this fixture's batches only.
fn append_rows(
    dst: &mut ColumnarLogBatch,
    src: &ColumnarLogBatch,
    rows: Range<usize>,
) -> Result<(), String> {
    if !src.dyn_col_dicts.is_empty() || !dst.dyn_col_dicts.is_empty() {
        return Err("the copy adapter does not merge dictionaries".into());
    }
    let n = dst.num_rows;
    let total = n + rows.len();
    dst.ts_ns.extend_from_slice(&src.ts_ns[rows.clone()]);
    dst.observed_ts_ns
        .extend_from_slice(&src.observed_ts_ns[rows.clone()]);
    dst.severity_num
        .extend_from_slice(&src.severity_num[rows.clone()]);
    dst.flags.extend_from_slice(&src.flags[rows.clone()]);
    for r in rows.clone() {
        dst.severity_text
            .try_push(src.severity_text.get(r))
            .map_err(|e| e.to_string())?;
        dst.body
            .try_push(src.body.get(r))
            .map_err(|e| e.to_string())?;
    }
    dst.trace_id_validity.pad_to(n);
    let mut slot = present_before(&src.trace_id_validity, rows.start);
    for r in rows.clone() {
        let present = src.trace_id_validity.get(r);
        dst.trace_id_validity.push(present);
        if present {
            dst.trace_id.extend_from_slice(src.trace_id_at(slot));
            slot += 1;
        }
    }
    dst.span_id_validity.pad_to(n);
    let mut slot = present_before(&src.span_id_validity, rows.start);
    for r in rows.clone() {
        let present = src.span_id_validity.get(r);
        dst.span_id_validity.push(present);
        if present {
            dst.span_id.extend_from_slice(src.span_id_at(slot));
            slot += 1;
        }
    }
    dst.residual_attrs
        .extend_from_slice(&src.residual_attrs[rows.clone()]);
    for r in rows.clone() {
        let sref = src.stream_refs[r] as usize;
        let id = src.stream_ids[sref];
        let at = match dst.stream_ids.iter().position(|d| *d == id) {
            Some(at) => {
                if dst.stream_attrs[at] != src.stream_attrs[sref] {
                    return Err(format!("stream {} has two blobs", id.to_hex()));
                }
                at
            }
            None => {
                dst.stream_ids.push(id);
                dst.stream_attrs.push(src.stream_attrs[sref].clone());
                dst.stream_ids.len() - 1
            }
        };
        dst.stream_refs.push(at as u32);
    }
    for c in &src.dyn_columns {
        let mut slot = present_before(&c.validity, rows.start);
        if (rows.start..rows.end).all(|r| !c.validity.get(r)) {
            continue;
        }
        let di = match dst
            .dyn_columns
            .iter()
            .position(|d| d.name == c.name && d.field_type == c.field_type)
        {
            Some(di) => di,
            None => {
                let mut validity = ravel_logseg::columnar_batch::Bitmap::with_capacity(total);
                validity.pad_to(n);
                dst.dyn_columns.push(DynColumn {
                    name: c.name.clone(),
                    field_type: c.field_type,
                    cells: ravel_logseg::columnar_batch::DynCells::new(c.field_type),
                    validity,
                });
                dst.dyn_columns.len() - 1
            }
        };
        let d = &mut dst.dyn_columns[di];
        d.validity.pad_to(n);
        for r in rows.clone() {
            let present = c.validity.get(r);
            d.validity.push(present);
            if present {
                d.cells
                    .push_from(&c.cells, slot)
                    .map_err(|e| e.to_string())?;
                slot += 1;
            }
        }
    }
    for c in &mut dst.dyn_columns {
        c.validity.pad_to(total);
    }
    dst.num_rows = total;
    Ok(())
}

/// One timed run of the whole chain.
struct RepResult {
    stages: [Spent; 6],
    counters: ExtentCounters,
    order: ScatterOrderStats,
    runs_full: u64,
    runs_partial: u64,
    encoder_batches: u64,
}

fn ranges() -> Vec<Range<u32>> {
    (0..RANGES)
        .map(|i| i * STREAMS / RANGES..(i + 1) * STREAMS / RANGES)
        .collect()
}

/// Per stream group in one range's fragments: the fragments' index range and
/// the ordered runs over them.
type Ordered = Vec<(Range<usize>, Vec<OrderRun>)>;

/// Encoder batches of one stream's ordered runs through slice and append.
fn assemble_slice_append(
    frags: &[ScratchFragment],
    group: &Range<usize>,
    runs: &[OrderRun],
    mut emit: impl FnMut(ColumnarLogBatch),
    full: &mut u64,
    partial: &mut u64,
) {
    let mut cur = ColumnarLogBatch::new();
    for run in runs {
        let frag = &frags[group.start + run.fragment].batch;
        let mut at = run.rows.start;
        while at < run.rows.end {
            let take = (run.rows.end - at).min(ENCODER_BATCH_ROWS - cur.num_rows);
            if at == 0 && take == frag.num_rows {
                *full += 1;
                cur.append(frag).expect("append fragment");
            } else {
                *partial += 1;
                let piece = frag.slice(at..at + take).expect("slice run");
                cur.append(&piece).expect("append run");
            }
            at += take;
            if cur.num_rows == ENCODER_BATCH_ROWS {
                emit(std::mem::take(&mut cur));
            }
        }
    }
    if cur.num_rows > 0 {
        emit(cur);
    }
}

/// Encoder batches of one stream's ordered runs through the copy adapter.
fn assemble_copy(
    frags: &[ScratchFragment],
    group: &Range<usize>,
    runs: &[OrderRun],
    mut emit: impl FnMut(ColumnarLogBatch),
) {
    let mut cur = ColumnarLogBatch::new();
    for run in runs {
        let frag = &frags[group.start + run.fragment].batch;
        let mut at = run.rows.start;
        while at < run.rows.end {
            let take = (run.rows.end - at).min(ENCODER_BATCH_ROWS - cur.num_rows);
            append_rows(&mut cur, frag, at..at + take).expect("copy rows");
            at += take;
            if cur.num_rows == ENCODER_BATCH_ROWS {
                emit(std::mem::take(&mut cur));
            }
        }
    }
    if cur.num_rows > 0 {
        emit(cur);
    }
}

/// Runs the chain once. With `verify`, also checks every assembled batch's
/// timestamps against the reference and that the two assembly paths produce
/// identical batches; those checks keep batches alive, so a verifying run is
/// not timed.
fn run_chain(fx: &Fixture, root: &Path, zstd_level: Option<i32>, verify: bool) -> RepResult {
    let mut stages = [Spent::default(); 6];
    let config = ExtentConfig {
        zstd_level,
        ..ExtentConfig::default()
    };
    let allowance = Arc::new(ByteAllowance::new(u64::MAX));
    let mut writer =
        ExtentWriter::create(root, ranges(), config, allowance).expect("create writer");
    let keys: Vec<StreamKey> = (0..STREAMS).map(stream_key).collect();

    for (i, input) in fx.inputs.iter().enumerate() {
        let t = mark();
        let fragments: Vec<ColumnarLogBatch> = input
            .runs
            .iter()
            .map(|(_, rows)| input.batch.slice(rows.clone()).expect("slice fragment"))
            .collect();
        t.add_to(&mut stages[0]);

        let t = mark();
        for ((s, rows), batch) in input.runs.iter().zip(&fragments) {
            writer
                .push(
                    keys[*s as usize],
                    i as u32,
                    &fx.row_ordinals[rows.clone()],
                    batch,
                )
                .expect("push fragment");
        }
        drop(fragments);
        t.add_to(&mut stages[1]);
    }
    let t = mark();
    let mut reader = writer.finish().expect("finish");
    t.add_to(&mut stages[1]);

    let order_config = ScatterOrderConfig {
        quantum_ns: 1,
        ..ScatterOrderConfig::default()
    };
    let mut order = ScatterOrderStats::default();
    let mut rows_out = vec![0u64; STREAMS as usize];
    let mut rows_out_copy = vec![0u64; STREAMS as usize];
    let (mut runs_full, mut runs_partial, mut encoder_batches) = (0u64, 0u64, 0u64);
    let mut fragments_back = 0u64;
    for range in 0..RANGES as usize {
        let t = mark();
        let frags = reader.read_range(range).expect("read range");
        t.add_to(&mut stages[2]);
        fragments_back += frags.len() as u64;

        let t = mark();
        let mut ordered: Ordered = Vec::new();
        let mut start = 0;
        while start < frags.len() {
            let s = frags[start].stream.ordinal;
            let end = start
                + frags[start..]
                    .iter()
                    .take_while(|f| f.stream.ordinal == s)
                    .count();
            let wrapped: Vec<Frag<'_>> = frags[start..end].iter().map(Frag).collect();
            let mut iter = ScatterOrderIter::new(&wrapped, order_config).expect("order");
            let mut runs = Vec::new();
            for run in iter.by_ref() {
                runs.push(run.expect("order run"));
            }
            let st = iter.stats();
            order.rows_emitted += st.rows_emitted;
            order.fast_path_rows += st.fast_path_rows;
            order.merge_path_rows += st.merge_path_rows;
            order.runs += st.runs;
            order.peak_open_heads = order.peak_open_heads.max(st.peak_open_heads);
            order.overlap_depth = order.overlap_depth.max(st.overlap_depth);
            ordered.push((start..end, runs));
            start = end;
        }
        t.add_to(&mut stages[3]);

        // Untimed: each stream's emitted order is the reference order.
        for (group, runs) in &ordered {
            let s = frags[group.start].stream.ordinal as usize;
            let reference = &fx.reference[s];
            let mut k = 0;
            for run in runs {
                let f = &frags[group.start + run.fragment];
                for r in run.rows.clone() {
                    let got = (f.batch.ts_ns[r], f.input_ordinal, f.source_rows[r]);
                    assert_eq!(Some(&got), reference.get(k), "stream {s} row {k} order");
                    k += 1;
                }
            }
            assert_eq!(k, reference.len(), "stream {s} rows ordered");
            assert_eq!(
                group.len(),
                fx.inputs.len(),
                "stream {s}: one fragment per input"
            );
        }

        let mut kept: Vec<ColumnarLogBatch> = Vec::new();
        let t = mark();
        for (group, runs) in &ordered {
            let s = frags[group.start].stream.ordinal as usize;
            assemble_slice_append(
                &frags,
                group,
                runs,
                |b| {
                    rows_out[s] += b.num_rows as u64;
                    encoder_batches += 1;
                    if verify {
                        kept.push(b);
                    }
                },
                &mut runs_full,
                &mut runs_partial,
            );
        }
        t.add_to(&mut stages[4]);

        let mut kept_copy: Vec<ColumnarLogBatch> = Vec::new();
        let t = mark();
        for (group, runs) in &ordered {
            let s = frags[group.start].stream.ordinal as usize;
            assemble_copy(&frags, group, runs, |b| {
                rows_out_copy[s] += b.num_rows as u64;
                if verify {
                    kept_copy.push(b);
                }
            });
        }
        t.add_to(&mut stages[5]);

        if verify {
            assert_eq!(kept.len(), kept_copy.len(), "encoder batch counts");
            for (a, b) in kept.iter().zip(&kept_copy) {
                assert!(a == b, "the copy adapter's batch differs from slice+append");
            }
            let mut it = kept.iter();
            for (group, _) in &ordered {
                let s = frags[group.start].stream.ordinal as usize;
                let mut ts = Vec::new();
                while ts.len() < fx.reference[s].len() {
                    let b = it.next().expect("a batch per stream");
                    assert_eq!(b.stream_ids, vec![keys[s].id], "batch holds one stream");
                    assert!(b.num_rows <= ENCODER_BATCH_ROWS);
                    ts.extend_from_slice(&b.ts_ns);
                }
                let want: Vec<i64> = fx.reference[s].iter().map(|k| k.0).collect();
                assert_eq!(ts, want, "stream {s} assembled timestamps");
            }
            assert!(it.next().is_none(), "no extra batches");
        }
    }

    let counters = reader.counters();
    drop(reader);
    for s in 0..STREAMS as usize {
        let rows_in = fx.reference[s].len() as u64;
        assert_eq!(rows_out[s], rows_in, "stream {s}: rows out of slice+append");
        assert_eq!(rows_out_copy[s], rows_in, "stream {s}: rows out of copy");
    }
    assert_eq!(fragments_back, fx.fragments, "fragments read back");
    assert_eq!(counters.fragments_written, fx.fragments);
    assert_eq!(counters.fragments_read, fx.fragments);
    assert_eq!(counters.rows_written, fx.rows);
    assert_eq!(order.rows_emitted, fx.rows);
    RepResult {
        stages,
        counters,
        order,
        runs_full,
        runs_partial,
        encoder_batches,
    }
}

fn loadavg() -> String {
    std::fs::read_to_string("/proc/loadavg")
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|e| format!("unreadable: {e}"))
}

fn env_usize(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(v) => v
            .parse()
            .unwrap_or_else(|_| panic!("{name}={v:?} is not a count")),
        Err(_) => default,
    }
}

fn min_med_max(mut v: Vec<f64>) -> (f64, f64, f64) {
    v.sort_by(f64::total_cmp);
    (v[0], v[v.len() / 2], v[v.len() - 1])
}

fn arm_name(level: Option<i32>) -> &'static str {
    match level {
        None => "raw",
        Some(_) => "zstd1",
    }
}

#[test]
#[ignore = "measurement probe: run in release with --ignored --nocapture"]
fn scratch_chain_probe() {
    let inputs_n = env_usize("RAVEL_SCRATCH_PROBE_INPUTS", 200);
    let reps = env_usize("RAVEL_SCRATCH_PROBE_REPS", 5);
    assert!(inputs_n > 0, "at least one input");
    assert!(reps >= 5, "at least 5 repetitions per arm");
    let root: PathBuf = std::env::var_os("RAVEL_SCRATCH_PROBE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join(format!("ravel-scratch-chain-probe-{}", std::process::id()));
    std::fs::create_dir_all(&root).expect("scratch root");

    let cpu = std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|c| {
            c.lines()
                .find(|l| l.starts_with("model name"))
                .map(str::to_string)
        })
        .unwrap_or_else(|| "model name: unknown".into());
    println!("host: {cpu}");
    println!(
        "host: available_parallelism {}",
        std::thread::available_parallelism().map_or(0, |n| n.get())
    );
    println!("scratch root: {}", root.display());

    let t = Instant::now();
    let fx = build_fixture(inputs_n as u32);
    println!(
        "fixture: {} inputs, {} rows, {} streams, {} fragments ({:.2} rows/fragment), built in {:.1}s",
        fx.inputs.len(),
        fx.rows,
        STREAMS,
        fx.fragments,
        fx.rows as f64 / fx.fragments as f64,
        t.elapsed().as_secs_f64()
    );
    assert_eq!(fx.fragments, inputs_n as u64 * u64::from(STREAMS));
    assert_eq!(fx.rows, (inputs_n * ROWS_PER_INPUT) as u64);
    let biggest = fx.reference.iter().map(Vec::len).max().unwrap_or(0);
    println!(
        "fixture: largest stream {} rows ({:.1}% of rows), smallest {} rows",
        biggest,
        100.0 * biggest as f64 / fx.rows as f64,
        fx.reference.iter().map(Vec::len).min().unwrap_or(0)
    );

    let arms = [None, Some(1)];
    for level in arms {
        let t = Instant::now();
        let r = run_chain(&fx, &root, level, true);
        println!(
            "verify {}: passed in {:.1}s (untimed; also checks assembled timestamps and slice+append == copy)",
            arm_name(level),
            t.elapsed().as_secs_f64()
        );
        println!(
            "verify {}: order runs {}, fast-path rows {}, merge-path rows {}, peak open heads {}, max overlap depth {}; assemble runs full {} partial {}, encoder batches {}",
            arm_name(level),
            r.order.runs,
            r.order.fast_path_rows,
            r.order.merge_path_rows,
            r.order.peak_open_heads,
            r.order.overlap_depth,
            r.runs_full,
            r.runs_partial,
            r.encoder_batches
        );
    }

    let mut results: Vec<Vec<RepResult>> = vec![Vec::new(), Vec::new()];
    for rep in 0..reps {
        for (a, level) in arms.iter().enumerate() {
            let before = loadavg();
            let r = run_chain(&fx, &root, *level, false);
            let after = loadavg();
            let cpu_ms = r.stages[..5].iter().map(|s| s.cpu_ns).sum::<u64>() as f64 / 1e6;
            println!(
                "rep {rep} {:5}: stages 1-5 cpu {cpu_ms:.0} ms | loadavg before [{before}] after [{after}]",
                arm_name(*level)
            );
            results[a].push(r);
        }
    }
    std::fs::remove_dir_all(&root).expect("remove scratch root");

    let rows = fx.rows as f64;
    let frags = fx.fragments as f64;
    println!();
    println!(
        "{:5} {:24} {:5} | {:>8} {:>8} {:>8} ns/row | {:>9} {:>9} {:>9} ns/fragment",
        "arm", "stage", "clock", "min", "median", "max", "min", "median", "max"
    );
    let mut medians_cpu: Vec<[f64; 8]> = Vec::new();
    for (a, level) in arms.iter().enumerate() {
        let mut med = [0f64; 8];
        let lines: Vec<(&str, Box<dyn Fn(&RepResult, bool) -> u64>)> = {
            let mut l: Vec<(&str, Box<dyn Fn(&RepResult, bool) -> u64>)> = Vec::new();
            for (i, name) in STAGES.iter().enumerate() {
                l.push((
                    name,
                    Box::new(move |r: &RepResult, cpu: bool| {
                        if cpu {
                            r.stages[i].cpu_ns
                        } else {
                            r.stages[i].wall_ns
                        }
                    }),
                ));
            }
            l.push((
                "total 2-5",
                Box::new(|r: &RepResult, cpu: bool| {
                    r.stages[1..5]
                        .iter()
                        .map(|s| if cpu { s.cpu_ns } else { s.wall_ns })
                        .sum()
                }),
            ));
            l.push((
                "total 1-5",
                Box::new(|r: &RepResult, cpu: bool| {
                    r.stages[..5]
                        .iter()
                        .map(|s| if cpu { s.cpu_ns } else { s.wall_ns })
                        .sum()
                }),
            ));
            l
        };
        for (k, (name, get)) in lines.iter().enumerate() {
            for cpu in [true, false] {
                let ns: Vec<f64> = results[a].iter().map(|r| get(r, cpu) as f64).collect();
                let (lo, mid, hi) = min_med_max(ns);
                if cpu {
                    med[k] = mid;
                }
                println!(
                    "{:5} {:24} {:5} | {:8.1} {:8.1} {:8.1}        | {:9.1} {:9.1} {:9.1}",
                    arm_name(*level),
                    name,
                    if cpu { "cpu" } else { "wall" },
                    lo / rows,
                    mid / rows,
                    hi / rows,
                    lo / frags,
                    mid / frags,
                    hi / frags
                );
            }
        }
        medians_cpu.push(med);
        let c = results[a][0].counters;
        println!(
            "{:5} scratch: {:.1} bytes/row stored, {:.1} bytes/row payload, {} write calls, {} read calls, peak live {} bytes",
            arm_name(*level),
            c.bytes_written as f64 / rows,
            c.payload_bytes as f64 / rows,
            c.write_calls,
            c.read_calls,
            c.peak_live_bytes
        );
    }
    let (raw, z) = (medians_cpu[0][6], medians_cpu[1][6]);
    println!(
        "median cpu total 2-5: raw {:.1} ns/row, zstd1 {:.1} ns/row; difference {:.1} ns/row = {:.1}% of zstd1 total 2-5",
        raw / rows,
        z / rows,
        (z - raw) / rows,
        100.0 * (z - raw) / z
    );
    println!(
        "fragments {}, rows {}, streams {}, inputs {}, repetitions {} per arm",
        fx.fragments,
        fx.rows,
        STREAMS,
        fx.inputs.len(),
        reps
    );
    for (a, level) in arms.iter().enumerate() {
        assert_eq!(results[a].len(), reps, "{} repetitions", arm_name(*level));
    }
    attribute(&fx);
}

/// Splits per-fragment fixed costs the chain pays into parts the public API
/// can isolate, each over the same fragments, CPU time, median of 5 passes.
/// The zstd lines compress a stand-in (the fragment's body bytes): the real
/// payload encoder is private.
fn attribute(fx: &Fixture) {
    let inputs = &fx.inputs[..fx.inputs.len().min(40)];
    let frags: Vec<ColumnarLogBatch> = inputs
        .iter()
        .flat_map(|i| {
            i.runs
                .iter()
                .map(|(_, r)| i.batch.slice(r.clone()).expect("slice"))
        })
        .collect();
    let n = frags.len() as f64;
    let rows: usize = frags.iter().map(|f| f.num_rows).sum();
    let stand_in: Vec<Vec<u8>> = frags.iter().map(|f| f.body.data().to_vec()).collect();
    let compressed: Vec<Vec<u8>> = stand_in
        .iter()
        .map(|b| zstd::bulk::compress(b, 1).expect("compress"))
        .collect();
    let stand_in_bytes: usize = stand_in.iter().map(Vec::len).sum();

    let time = |f: &mut dyn FnMut() -> usize| -> f64 {
        let mut v: Vec<f64> = (0..5)
            .map(|_| {
                let t = thread_cpu_ns();
                std::hint::black_box(f());
                (thread_cpu_ns() - t) as f64
            })
            .collect();
        v.sort_by(f64::total_cmp);
        v[2] / n
    };
    let mut lines: Vec<(&str, f64)> = Vec::new();
    lines.push((
        "slice run out of the 9,400-row input (stage 1)",
        time(&mut || {
            inputs
                .iter()
                .flat_map(|i| i.runs.iter().map(move |(_, r)| (i, r)))
                .map(|(i, r)| i.batch.slice(r.clone()).expect("slice").num_rows)
                .sum()
        }),
    ));
    // Slice cost by where the run starts in the input: the optional-column
    // slot lookups count present bits from row 0, so a late run pays more.
    for (name, tenth) in [
        ("slice, runs starting in the input's first tenth", 0),
        ("slice, runs starting in the input's last tenth", 9),
    ] {
        let lo = ROWS_PER_INPUT * tenth / 10;
        let hi = ROWS_PER_INPUT * (tenth + 1) / 10;
        let picked: Vec<(&Input, &Range<usize>)> = inputs
            .iter()
            .flat_map(|i| i.runs.iter().map(move |(_, r)| (i, r)))
            .filter(|(_, r)| (lo..hi).contains(&r.start))
            .collect();
        let scale = n / picked.len() as f64;
        let ns = time(&mut || {
            picked
                .iter()
                .map(|(i, r)| i.batch.slice((*r).clone()).expect("slice").num_rows)
                .sum()
        });
        lines.push((name, ns * scale));
    }
    lines.push((
        "slice same rows out of a one-stream batch",
        time(&mut || {
            frags
                .iter()
                .map(|f| f.slice(0..f.num_rows).expect("slice").num_rows)
                .sum()
        }),
    ));
    lines.push((
        "ColumnarLogBatch::validate on the fragment",
        time(&mut || {
            frags
                .iter()
                .map(|f| usize::from(f.validate().is_ok()))
                .sum()
        }),
    ));
    lines.push((
        "append fragment into an empty batch",
        time(&mut || {
            frags
                .iter()
                .map(|f| {
                    let mut b = ColumnarLogBatch::new();
                    b.append(f).expect("append");
                    b.num_rows
                })
                .sum()
        }),
    ));
    lines.push((
        "zstd::bulk::compress level 1 (new context)",
        time(&mut || {
            stand_in
                .iter()
                .map(|b| zstd::bulk::compress(b, 1).expect("compress").len())
                .sum()
        }),
    ));
    let mut compressor = zstd::bulk::Compressor::new(1).expect("compressor");
    lines.push((
        "zstd Compressor level 1, one context reused",
        time(&mut || {
            stand_in
                .iter()
                .map(|b| compressor.compress(b).expect("compress").len())
                .sum()
        }),
    ));
    lines.push((
        "zstd::bulk::decompress (new context)",
        time(&mut || {
            compressed
                .iter()
                .zip(&stand_in)
                .map(|(z, b)| {
                    zstd::bulk::decompress(z, b.len())
                        .expect("decompress")
                        .len()
                })
                .sum()
        }),
    ));
    let mut decompressor = zstd::bulk::Decompressor::new().expect("decompressor");
    lines.push((
        "zstd Decompressor, one context reused",
        time(&mut || {
            compressed
                .iter()
                .zip(&stand_in)
                .map(|(z, b)| {
                    decompressor
                        .decompress(z, b.len())
                        .expect("decompress")
                        .len()
                })
                .sum()
        }),
    ));
    println!();
    println!(
        "attribution: {} fragments, {:.2} rows/fragment, zstd stand-in {:.0} bytes/fragment (body bytes)",
        frags.len(),
        rows as f64 / n,
        stand_in_bytes as f64 / n
    );
    for (name, ns) in lines {
        println!("attribution: {name:48} {ns:9.1} ns/fragment");
    }
}
