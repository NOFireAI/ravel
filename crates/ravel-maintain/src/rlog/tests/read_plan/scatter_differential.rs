//! ADR-3853 scatter amendment (issue #4963): with
//! [`CompactorConfig::rlog_scatter_route`] on, a unit bound for the two-level
//! merge publishes the same segment keys, the same segment bytes and the
//! same compaction record bytes as with it off, whether the scatter route
//! builds the unit or refuses it and the two-level merge does. Each pair of
//! legs seeds its own [`MemoryStore`] and compacts under the same fixed
//! clock, and every object the two stores hold afterwards is compared.
//!
//! F1 and F2 run an L8 cross of the range quantum, zstd level, spill and
//! range workers, window budget, group memory and typed attribute
//! aggregates, and the route builds every unit. F1 with one spill worker and
//! one group of all its inputs has every input after the first read ahead,
//! with one block read per input. F3 runs a stream past the
//! quantum. Every unit the route builds logs its window plan's figures
//! equal to its build's. F2 under a small window budget and F4 to F8 must
//! fall back: a carry past the budget, a sort descriptor, a column
//! overflow, a stored-size target below the memory target, a spill past the
//! scratch need under a cap that leaves no room for a second need, and more
//! dynamic column pairs than the route's cap. F9 runs 16 cores under a
//! ceiling that covers 3 range workers, and the route sizes its workers,
//! encode tasks and window budget under it; under a ceiling just under one
//! range worker's need it falls back with `worker_memory`. F1 with unit
//! admission on falls back with `estimate_over_lifetime` when the route's
//! after-plan estimate passes the lifetime and the two-level merge's does
//! not, and with both past it the two-level merge's check abandons the run.
//! F10 is the cluster shape the spill carries in run form (ADR-3853,
//! run-space input amendment, R5): fields constant per stream over its run,
//! one changing mid-run, one absent in some inputs and one constant in some
//! streams and varying in others, which the consistent columns rule leaves
//! cell-form; the spill logs the run-form cell count the fixture's shape
//! gives.
//! F11 runs inputs shaped for run form (columns constant per stream, one
//! changing mid-run, one absent on some inputs) with a part cut inside a
//! stream, and the route builds the unit. Every unit the route builds logs
//! the run-form cells and sets its batches handed the writers.
//!
//! The `widened` tests (ADR-3853, widened route measurement amendment) set
//! [`CompactorConfig::rlog_scatter_min_unit_rows`] on units the single-level
//! merge would build, and compare what the route or its refusal publishes
//! with that merge.

use super::*;
use crate::config::{DEFAULT_RLOG_ZSTD_LEVEL, ScratchPunch};
use ravel_commit::declared_stats::stamp_commit_record;

/// The cores every leg sees, so the derived worker counts do not follow the
/// host.
const CORES: usize = 4;

const STATUS: &str = "status";
const CACHED: &str = "cached";

/// One input of a fixture: its records and writer config as [`L0Input`]
/// holds them, the writer and sequence it is seeded as, and the typed
/// attribute columns its commit record is stamped with.
#[derive(Clone)]
struct Seeded {
    input: L0Input,
    writer: u128,
    seq: u64,
    typed: Vec<(&'static str, DeclaredStatType)>,
}

/// Inputs seeded as [`seed_inputs`] seeds them: input `i` as writer and
/// sequence `i + 1`, with no typed attribute column.
fn plain(inputs: Vec<L0Input>) -> Vec<Seeded> {
    inputs
        .into_iter()
        .enumerate()
        .map(|(i, input)| Seeded {
            input,
            writer: i as u128 + 1,
            seq: i as u64 + 1,
            typed: Vec::new(),
        })
        .collect()
}

fn unit_rows(fixture: &[Seeded]) -> u64 {
    fixture.iter().map(|s| s.input.records.len() as u64).sum()
}

/// The value typed attribute `name` of type `ty` resolves to for `r`: the
/// record's last occurrence of `name`, NULL when that occurrence has another
/// type, and the stream's own value when the record has none.
fn resolved(r: &LogRecord, name: &str, ty: DeclaredStatType) -> Option<DeclaredStatValue> {
    let value = match r.attrs.iter().rev().find(|(k, _)| k == name) {
        Some((_, v)) => v.clone(),
        None => stream_attr_pairs(&r.stream_attrs)
            .expect("stream attrs")
            .into_iter()
            .find(|(k, v)| k == name && !matches!(v, AttrValue::List(_) | AttrValue::Map(_)))
            .map(|(_, v)| v)?,
    };
    match (ty, value) {
        (DeclaredStatType::I64, AttrValue::I64(v)) => Some(DeclaredStatValue::I64(v)),
        (DeclaredStatType::Bool, AttrValue::Bool(b)) => Some(DeclaredStatValue::Bool(b)),
        _ => None,
    }
}

/// The commit record stamp of typed attribute `name` over `records`.
fn stamp(records: &[LogRecord], name: &str, ty: DeclaredStatType) -> DeclaredColumnStat {
    let mut ints = Vec::new();
    let mut bools = Vec::new();
    for r in records {
        match resolved(r, name, ty) {
            Some(DeclaredStatValue::I64(v)) => ints.push(v),
            Some(DeclaredStatValue::Bool(b)) => bools.push(b),
            _ => {}
        }
    }
    let (min, max, present) = match ty {
        DeclaredStatType::Bool => (
            bools.iter().min().map(|b| DeclaredStatValue::Bool(*b)),
            bools.iter().max().map(|b| DeclaredStatValue::Bool(*b)),
            bools.len(),
        ),
        _ => (
            ints.iter().min().map(|v| DeclaredStatValue::I64(*v)),
            ints.iter().max().map(|v| DeclaredStatValue::I64(*v)),
            ints.len(),
        ),
    };
    DeclaredColumnStat::new(name, ty, min, max, (records.len() - present) as u64).expect("stamp")
}

/// Seeds `fixture` on `store`, stamping each input's commit record with its
/// typed attribute columns, and returns the data keys in fixture order.
async fn seed_fixture(store: &dyn ObjectStoreBackend, fixture: &[Seeded]) -> Vec<String> {
    let mut data_keys = Vec::with_capacity(fixture.len());
    for s in fixture {
        let writer_id = Uuid::from_u128(s.writer);
        let bytes = seed_l0_clustered(
            store,
            writer_id,
            s.seq,
            &s.input.records,
            s.input.cfg,
            &[],
            s.input.clustering.clone(),
        )
        .await;
        data_keys.push(seeded_data_key(writer_id, s.seq, &bytes));
    }
    let prefix =
        keys::commit_shard_hour_prefix(&tenant_hash(), Signal::Logs, SHARD, HOUR).expect("prefix");
    for meta in list_all(store, &prefix).await.expect("list") {
        let got = store.get(&meta.key, GetRange::Full).await.expect("get");
        let mut rec = record::decode(got.data.as_ref()).expect("commit record");
        let at = data_keys
            .iter()
            .position(|k| *k == rec.object_key)
            .expect("a seeded input's record");
        let s = &fixture[at];
        if s.typed.is_empty() {
            continue;
        }
        let stats: Vec<DeclaredColumnStat> = s
            .typed
            .iter()
            .map(|(name, ty)| stamp(&s.input.records, name, *ty))
            .collect();
        stamp_commit_record(&mut rec, &stats);
        store
            .put(&meta.key, record::encode(&rec), PutOptions::default())
            .await
            .expect("put stamped record");
    }
    data_keys
}

/// Every object `store` holds, by key.
async fn snapshot(store: &dyn ObjectStoreBackend) -> BTreeMap<String, Bytes> {
    let mut out = BTreeMap::new();
    for meta in list_all(store, "").await.expect("list") {
        let got = store.get(&meta.key, GetRange::Full).await.expect("get");
        out.insert(meta.key, got.data);
    }
    out
}

/// The bucket's one compaction record, key and bytes.
async fn compaction_record(store: &dyn ObjectStoreBackend) -> (String, Bytes) {
    let prefix =
        keys::commit_shard_hour_prefix(&tenant_hash(), Signal::Logs, SHARD, HOUR).expect("prefix");
    let found: Vec<String> = list_all(store, &prefix)
        .await
        .expect("list")
        .into_iter()
        .map(|m| m.key)
        .filter(|k| {
            matches!(
                keys::partition_bucket_entry(k),
                Ok(keys::BucketEntry::CompactionRecord(_))
            )
        })
        .collect();
    assert_eq!(found.len(), 1, "one compaction record: {found:?}");
    let got = store.get(&found[0], GetRange::Full).await.expect("get");
    (found[0].clone(), got.data)
}

/// The settings a leg pair runs under beyond its fixture's config.
#[derive(Debug, Clone, Copy)]
struct Settings {
    quantum: u64,
    zstd: i32,
    spill_workers: usize,
    range_workers: usize,
    window_budget: Option<u64>,
    group_memory: Option<u64>,
    aggregates: bool,
}

/// Row `row` of an L8 orthogonal array over the seven two-level settings:
/// `a`, `b` and `d` are the row's bits, and spill workers `a ^ b`, range
/// workers `a ^ d`, the window budget `b ^ d` and the group memory
/// `a ^ b ^ d`, so every pair of settings meets at each of its four level
/// pairs in exactly two rows.
fn l8(row: u32, quantum: [u64; 2], tiny_budget: u64) -> Settings {
    let a = ((row >> 2) & 1) as usize;
    let b = ((row >> 1) & 1) as usize;
    let d = (row & 1) as usize;
    Settings {
        quantum: quantum[a],
        zstd: [DEFAULT_RLOG_ZSTD_LEVEL, 1][b],
        spill_workers: [1, 3][a ^ b],
        range_workers: [1, 2][a ^ d],
        window_budget: [Some(tiny_budget), None][b ^ d],
        group_memory: [Some(1), None][a ^ b ^ d],
        aggregates: d == 1,
    }
}

/// The thread-local knobs a leg runs under.
#[derive(Debug, Clone, Copy, Default)]
struct Knobs {
    tuning: scatter::RouteTuning,
    part_keys: Option<u64>,
    need_percent: Option<u64>,
    /// The cores the leg sees in place of [`CORES`].
    cores: Option<usize>,
    /// Unit admission on, with a fresh pacing per leg, and this compaction
    /// lifetime.
    lifetime_ns: Option<i64>,
}

impl Settings {
    fn apply(&self, config: &CompactorConfig) -> CompactorConfig {
        CompactorConfig {
            level2_workers: Some(self.range_workers),
            rlog_range_records: self.quantum,
            rlog_zstd_level: self.zstd,
            emit_declared_stat_aggregates: self.aggregates,
            ..config.clone()
        }
    }

    /// A spill under one-byte group memory writes a fragment per input and
    /// stream, about 2 times F1's stored bytes and 3 times F2's, past D2's
    /// 130% need, so those rows raise the need to 400% (F7 refuses at the
    /// default).
    fn knobs(&self) -> Knobs {
        Knobs {
            tuning: scatter::RouteTuning {
                spill_workers: Some(self.spill_workers),
                group_memory_bytes: self.group_memory,
                window_budget_bytes: self.window_budget,
                column_pair_cap: None,
            },
            part_keys: None,
            need_percent: self.group_memory.map(|_| 400),
            cores: None,
            lifetime_ns: None,
        }
    }
}

/// Which route the switched-on leg must take.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Expect {
    Scatter,
    Fallback(&'static str),
}

/// One leg's store and run.
struct Leg {
    store: MemoryStore,
    run: Run,
    /// The leg's pacing, when [`Knobs::lifetime_ns`] turned admission on.
    pacing: Option<Arc<crate::compact::UnitPacing>>,
}

/// Seeds `fixture` on a fresh store and compacts it under `config` with the
/// scratch directory `dir` and `knobs`, whatever the outcome.
async fn run_leg(
    fixture: &[Seeded],
    config: &CompactorConfig,
    dir: &std::path::Path,
    knobs: Knobs,
) -> (Result<CompactionOutcome>, Leg) {
    let store = MemoryStore::new();
    seed_fixture(&store, fixture).await;
    let cores = knobs.cores.unwrap_or(CORES);
    let mut config = CompactorConfig {
        scratch_dir: Some(dir.to_path_buf()),
        ..config.clone()
    };
    if let Some(lifetime_ns) = knobs.lifetime_ns {
        let clock = FixedClock::new(sealed_now_ns());
        let pacing = crate::compact::UnitPacing::new(Arc::new(clock)).with_admission(
            crate::compact::DEFAULT_ADMISSION_SAFETY_FRACTION,
            Some(cores),
        );
        config.max_compaction_lifetime_ns = lifetime_ns;
        config.unit_pacing = Some(Arc::new(pacing));
    }
    USABLE_CORES_OVERRIDE.with(|c| c.set(Some(cores)));
    scatter::ROUTE_TUNING.with(|t| t.set(knobs.tuning));
    PART_KEYS_OVERRIDE.with(|o| o.set(knobs.part_keys));
    SCRATCH_NEED_PERCENT.with(|p| p.set(knobs.need_percent));
    let (outcome, run) = compact_logged(&store, &config).await;
    SCRATCH_NEED_PERCENT.with(|p| p.set(None));
    PART_KEYS_OVERRIDE.with(|o| o.set(None));
    scatter::ROUTE_TUNING.with(|t| t.set(scatter::RouteTuning::default()));
    USABLE_CORES_OVERRIDE.with(|c| c.set(None));
    let pacing = knobs
        .lifetime_ns
        .and(config.unit_pacing.as_ref().map(Arc::clone));
    (outcome, Leg { store, run, pacing })
}

/// [`run_leg`], which must publish.
async fn leg(
    fixture: &[Seeded],
    config: &CompactorConfig,
    dir: std::path::PathBuf,
    knobs: Knobs,
) -> Leg {
    let (outcome, leg) = run_leg(fixture, config, &dir, knobs).await;
    assert!(
        matches!(
            outcome,
            Ok(CompactionOutcome::Compacted {
                publish: crate::PublishOutcome::Published,
                ..
            })
        ),
        "{}: {outcome:?}\n{}",
        dir.display(),
        leg.run.log
    );
    assert!(
        scratch_entries(&dir).is_empty(),
        "{}: scratch left behind",
        dir.display()
    );
    leg
}

/// What a leg pair measured, for the fixtures that size a setting from it.
struct Pair {
    oracle: Leg,
    candidate: Leg,
    parts: usize,
}

/// Compacts `fixture` under `config` with the switch off, then on, each on
/// its own store and in its own scratch directory, and asserts both publish
/// the same objects, the oracle through the two-level merge and the
/// candidate through the route `expect` names.
async fn differential(
    name: &str,
    fixture: &[Seeded],
    config: &CompactorConfig,
    knobs: Knobs,
    expect: Expect,
) -> Pair {
    let rows = unit_rows(fixture);
    let off = CompactorConfig {
        rlog_scatter_route: false,
        ..config.clone()
    };
    let on = CompactorConfig {
        rlog_scatter_route: true,
        ..config.clone()
    };
    let oracle = leg(fixture, &off, fresh_scratch(&format!("{name}-off")), knobs).await;
    let candidate = leg(fixture, &on, fresh_scratch(&format!("{name}-on")), knobs).await;

    let o = &oracle.run.report;
    assert!(
        o.level1_groups > 0,
        "{name}: the oracle ran two levels: {o:?}"
    );
    assert_eq!(
        (o.scatter_rows, o.fallback_rows, o.fallback_reason),
        (0, 0, None),
        "{name}: the oracle never reached the route"
    );
    assert!(
        !oracle.run.log.contains("scatter "),
        "{name}: {}",
        oracle.run.log
    );

    let c = &candidate.run.report;
    let route: Vec<&str> = candidate
        .run
        .log
        .lines()
        .filter(|l| l.contains("scatter "))
        .collect();
    match expect {
        Expect::Scatter => {
            assert_eq!(
                (c.scatter_rows, c.fallback_rows, c.fallback_reason),
                (rows, 0, None),
                "{name}: the route built every row: {route:#?}"
            );
            assert_eq!(c.level1_groups, 0, "{name}: no level 1 ran: {c:?}");
            let line = candidate.run.line("scatter route built the unit");
            assert_eq!(log_field(&line, "rows"), rows, "{name}: {line}");
            for (planned, built) in [
                ("planned_windows", "windows"),
                ("planned_peak_carried_bytes", "peak_carried_bytes"),
            ] {
                assert_eq!(
                    log_field(&line, planned),
                    log_field(&line, built),
                    "{name}: the window plan and the build disagree on {built}: {line}"
                );
            }
            assert_eq!(
                log_field(&line, "fragments_past_recorded"),
                0,
                "{name}: a fragment read back holds more than the spill recorded: {line}"
            );
            // Every leg runs with a tracker ([`compact_logged`]).
            let tracked = log_field(&line, "peak_window_tracked_bytes");
            assert_eq!(
                tracked,
                log_field(&line, "peak_held_bytes"),
                "{name}: the windows charged the tracker other than they counted: {line}"
            );
            assert!(
                tracked
                    <= log_field(&line, "window_budget_bytes")
                        .saturating_add(log_field(&line, "largest_fragment_bytes")),
                "{name}: a window held more than its budget and one fragment: {line}"
            );
            let spill = candidate.run.line("scatter spill wrote the unit's rows");
            assert_eq!(log_field(&spill, "rows"), rows, "{name}: {spill}");
            assert_eq!(log_field(&spill, "overflow_rows"), 0, "{name}: {spill}");
            let runs = candidate
                .run
                .line("scatter build handed run-form batches to the writers");
            assert_eq!(log_field(&runs, "rows"), rows, "{name}: {runs}");
            for field in ["batches", "run_cells", "run_sets"] {
                log_field(&runs, field);
            }
        }
        Expect::Fallback(reason) => {
            assert_eq!(
                (c.scatter_rows, c.fallback_rows, c.fallback_reason),
                (0, rows, Some(reason)),
                "{name}: the route refused every row: {route:#?}"
            );
            assert!(
                c.level1_groups > 0,
                "{name}: the two-level merge ran: {c:?}"
            );
            let line = candidate.run.line("scatter route refused the unit");
            assert!(
                line.contains(&format!("reason={reason:?}")),
                "{name}: {line}"
            );
            assert_eq!(log_field(&line, "unit_rows"), rows, "{name}: {line}");
            assert!(
                !candidate.run.log.contains("scatter route built the unit"),
                "{name}"
            );
        }
    }

    let parts = same_objects(name, &oracle.store, &candidate.store).await;
    Pair {
        parts,
        oracle,
        candidate,
    }
}

/// Asserts `got` holds what `want` does: the same segment keys, segment bytes
/// and compaction record bytes, and every other object equal. Returns the
/// segment count.
async fn same_objects(name: &str, want: &MemoryStore, got: &MemoryStore) -> usize {
    let (want_keys, want_out) = published(want).await;
    let (got_keys, got_out) = published(got).await;
    assert_eq!(got_keys, want_keys, "{name}: segment keys");
    assert!(got_out.parts == want_out.parts, "{name}: segment bytes");
    assert!(
        compaction_record(got).await == compaction_record(want).await,
        "{name}: compaction record bytes"
    );
    let (want, got) = (snapshot(want).await, snapshot(got).await);
    let differ: Vec<&String> = want
        .keys()
        .chain(got.keys())
        .filter(|k| want.get(*k) != got.get(*k))
        .collect();
    assert!(differ.is_empty(), "{name}: objects differ: {differ:?}");
    want_keys.len()
}

/// The resident ceiling of a fixture: `groups` level-1 groups' worth over
/// its largest per-input cost and the run target, times `scale`, at which
/// the single-level plan must be the cursor plan D0 refuses.
async fn two_level_ceiling(fixture: &[Seeded], groups: u64, scale: u64) -> u64 {
    let store = MemoryStore::new();
    let keys = seed_fixture(&store, fixture).await;
    let per_input = level1_per_input(&store, &keys).await;
    let ceiling = scale * group_ceiling(per_input, TWO_LEVEL_RUN_TARGET, groups);
    let config = two_level_config(ceiling, TWO_LEVEL_RUN_TARGET, None);
    let (plan, _) = plan_for(&store, &keys, &config).await;
    assert_eq!(plan.mode, MergeReadMode::Cursor, "ceiling {ceiling}");
    assert!(
        plan.predicted_decoded_rows > 16 * plan.input_records,
        "D0 refuses it: {} decoded rows for {} records",
        plan.predicted_decoded_rows,
        plan.input_records
    );
    ceiling
}

/// F1, ADR-3853's two-level fixture ([`two_level_inputs`]).
fn f1() -> Vec<Seeded> {
    plain(two_level_inputs())
}

/// The inputs of F2.
const F2_INPUTS: u32 = 24;

/// The streams of F2.
const F2_STREAMS: u32 = 40;

/// Stream `s` of F2: stream 1's resource carries typed attribute `status`
/// and stream 2's carries `cached`, the values a record without its own
/// falls back to.
fn f2_stream(s: u32) -> (LogStreamId, Vec<u8>) {
    let mut res = vec![(
        "service.name".to_string(),
        AttrValue::Str(format!("svc{s}")),
    )];
    match s {
        1 => res.push((STATUS.to_string(), AttrValue::I64(7))),
        2 => res.push((CACHED.to_string(), AttrValue::Bool(true))),
        _ => {}
    }
    (
        log_stream_id(&res, "scope", "1", &[]),
        stream_attrs_bytes(&res, "scope", "1", &[]),
    )
}

/// The attributes of row `k` of stream `s` in input `i`, every kind and a
/// nested one, with `status` and `cached` taking each type they can, and
/// every sixth row (`row`) repeating three keys under other types.
fn f2_attrs(i: u32, s: u32, k: u32, row: usize) -> Vec<(String, AttrValue)> {
    let at = |key: &str, v: AttrValue| (key.to_string(), v);
    let mut attrs = vec![
        at("u", AttrValue::Str(format!("i{i}s{s}k{k}"))),
        at(
            "level",
            AttrValue::Str(["debug", "info", "warn"][((i + k) % 3) as usize].into()),
        ),
        at("n", AttrValue::I64(i64::from(i * 1000 + s * 10 + k))),
        at(
            "f",
            AttrValue::F64(
                [f64::from_bits(0x7ff8_0000_0000_0001), -0.0, 1.5][((i + s + k) % 3) as usize],
            ),
        ),
        at("ok", AttrValue::Bool(k.is_multiple_of(2))),
        at("raw", AttrValue::Bytes(vec![i as u8, s as u8, k as u8])),
        at(
            "list",
            AttrValue::List(vec![
                AttrValue::I64(i64::from(k)),
                AttrValue::Str("x".into()),
            ]),
        ),
        at(
            "maybe",
            if (i + s).is_multiple_of(2) {
                AttrValue::Str("m".into())
            } else {
                AttrValue::I64(i64::from(k))
            },
        ),
        at(
            "nested",
            AttrValue::Map(vec![
                (
                    "inner".into(),
                    AttrValue::List(vec![AttrValue::Map(vec![(
                        "deep".into(),
                        AttrValue::Bool(true),
                    )])]),
                ),
                (
                    "m".into(),
                    AttrValue::Map(vec![("x".into(), AttrValue::F64(0.5))]),
                ),
            ]),
        ),
    ];
    match (i + s + k) % 4 {
        1 => attrs.push(at(STATUS, AttrValue::Str("bad".into()))),
        2 => attrs.push(at(STATUS, AttrValue::I64(i64::from(s * k) - 5))),
        3 => attrs.push(at(STATUS, AttrValue::I64(200))),
        _ => {}
    }
    match k % 3 {
        1 => attrs.push(at(CACHED, AttrValue::Bool(true))),
        2 => attrs.push(at(CACHED, AttrValue::Bool(false))),
        _ => {}
    }
    if row.is_multiple_of(6) {
        attrs.push(at("level", AttrValue::Str("dup".into())));
        attrs.push(at("n", AttrValue::Str("n-dup".into())));
        attrs.push(at(STATUS, AttrValue::I64(999)));
    }
    attrs
}

/// F2: 24 inputs of 40 streams from two writers, input `i` as writer `0xA1`
/// or `0xB2` by parity and sequence `i / 2 + 1`, in blocks of 64 records and
/// row groups of 2 blocks. A stream has 1 to 3 rows per input and stream 0
/// has 90 in input 5, so it spans two blocks. Rows `k` and `k + 1` of a
/// stream share a timestamp, and so do inputs `3j` to `3j + 2`. Every third
/// stream is late: its rows in input `i` carry the timestamps of input
/// `i - ((i + s) % 7)`, up to 6 inputs back. Both typed attribute columns
/// are stamped on every commit record.
fn f2() -> Vec<Seeded> {
    (0..F2_INPUTS)
        .map(|i| {
            let mut records = Vec::new();
            for s in 0..F2_STREAMS {
                let (stream_id, stream_attrs) = f2_stream(s);
                let rows = if i == 5 && s == 0 {
                    90
                } else {
                    1 + (i * 7 + s * 3) % 3
                };
                let late = if s % 3 == 0 { ((i + s) % 7).min(i) } else { 0 };
                let base = 1_000 + i64::from((i - late) / 3 * 3) * 100;
                for k in 0..rows {
                    let ts = base + i64::from(k / 2) * 10;
                    let row = records.len();
                    records.push(LogRecord {
                        stream_id,
                        stream_attrs: stream_attrs.clone(),
                        ts_ns: ts,
                        observed_ts_ns: ts + i64::from(i),
                        severity_num: [5, 9, 13][(k % 3) as usize],
                        severity_text: ["DEBUG", "INFO", "WARN"][(k % 3) as usize].into(),
                        body: format!("in{i} s{s} k{k}"),
                        trace_id: (k % 2 == 1).then_some([i as u8; 16]),
                        span_id: (k % 2 == 1).then_some([s as u8; 8]),
                        flags: k % 2,
                        attrs: f2_attrs(i, s, k, row),
                    });
                }
            }
            Seeded {
                input: L0Input {
                    records,
                    cfg: RlogConfig {
                        block_target_records: 64,
                        group_target_blocks: 2,
                        ..RlogConfig::default()
                    },
                    clustering: None,
                },
                writer: if i % 2 == 0 { 0xA1 } else { 0xB2 },
                seq: u64::from(i / 2 + 1),
                typed: vec![
                    (STATUS, DeclaredStatType::I64),
                    (CACHED, DeclaredStatType::Bool),
                ],
            }
        })
        .collect()
}

/// F2's config: the two-level fixture's under twice the ceiling of 2 groups,
/// with run blocks of 8 records, since a 40-record run block of F2's
/// attributes prices level 2 past that ceiling.
async fn f2_config(fixture: &[Seeded]) -> CompactorConfig {
    let ceiling = two_level_ceiling(fixture, 2, 2).await;
    CompactorConfig {
        rlog_run_block_target_records: 8,
        ..two_level_config(ceiling, TWO_LEVEL_RUN_TARGET, None)
    }
}

/// The stored bytes of `fixture`'s inputs, which D2's need is a share of.
async fn stored_bytes(fixture: &[Seeded]) -> u64 {
    let store = MemoryStore::new();
    let mut stored = 0;
    for key in seed_fixture(&store, fixture).await {
        let got = store.get(&key, GetRange::Full).await.expect("get");
        stored += got.data.len() as u64;
    }
    stored
}

/// `fixture` through the L8 cross under `base`, with window budget
/// `tiny_budget` at its low level and every row's need at `need_percent`
/// when it is set: every leg pair publishes the same objects and the route
/// builds every unit. One-byte group memory spills a group per input, and
/// with the low budget too opens more windows than the unit has streams.
/// Returns the most window cost any row carried into a next window.
async fn cross(
    name: &str,
    fixture: &[Seeded],
    base: &CompactorConfig,
    tiny_budget: u64,
    need_percent: Option<u64>,
) -> u64 {
    let streams: BTreeSet<LogStreamId> = fixture
        .iter()
        .flat_map(|s| s.input.records.iter().map(|r| r.stream_id))
        .collect();
    let stored = stored_bytes(fixture).await;
    let mut peak_carried = 0;
    for row in 0..8 {
        let s = l8(
            row,
            [RANGE_QUANTUM, crate::rlog::LEVEL2_RANGE_RECORDS],
            tiny_budget,
        );
        let name = format!("{name}-{row}");
        let knobs = Knobs {
            need_percent: need_percent.or(s.knobs().need_percent),
            ..s.knobs()
        };
        let pair = differential(&name, fixture, &s.apply(base), knobs, Expect::Scatter).await;
        assert!(pair.parts >= 4, "{name} {s:?}: {} segments", pair.parts);
        let spill = pair
            .candidate
            .run
            .line("scatter spill wrote the unit's rows");
        let built = pair.candidate.run.line("scatter route built the unit");
        assert_eq!(
            log_field(&spill, "workers"),
            s.spill_workers as u64,
            "{name}: {spill}"
        );
        if s.group_memory.is_some() {
            assert_eq!(
                log_field(&spill, "groups"),
                fixture.len() as u64,
                "{name}: {spill}"
            );
            // A group per input spills more than D2's 130% need, which is
            // why these rows run at a raised need.
            assert!(
                log_field(&spill, "scratch_bytes") * 100 > stored * 130,
                "{name}: {stored} stored bytes: {spill}"
            );
            if s.window_budget.is_some() {
                assert!(
                    log_field(&built, "windows") > streams.len() as u64,
                    "{name}: {built}"
                );
            }
        }
        peak_carried = peak_carried.max(log_field(&built, "peak_carried_bytes"));
    }
    peak_carried
}

/// The F1 config: the G = 12 two-level ceiling, 4 times over.
async fn f1_config(fixture: &[Seeded]) -> CompactorConfig {
    let ceiling = two_level_ceiling(fixture, 12, 4).await;
    two_level_config(ceiling, TWO_LEVEL_RUN_TARGET, None)
}

/// F1 through the L8 cross. F1's fragments of one stream overlap whole
/// across groups, so the low window budget takes every group's fragment
/// of a stream in one window when the groups are whole.
#[tokio::test]
async fn f1_scatter_publishes_the_two_level_bytes_across_settings() {
    let fixture = f1();
    let base = f1_config(&fixture).await;
    let carried = cross("scatter-f1", &fixture, &base, 16384, None).await;
    assert_eq!(carried, 0, "F1's windows each take whole fragments");
}

/// F1 with the spill pinned to one worker and one group of all 60 inputs,
/// each of one row group, at the default `input_read_concurrency` of 32:
/// the worker admits every input of the group before its first decode
/// starts, so 59 inputs are ahead of its current one, it issues one block
/// read per input, the route's line repeats the spill's read figures, and
/// the route publishes the two-level merge's bytes.
#[tokio::test]
async fn f1_scatter_reads_a_whole_group_ahead_and_publishes_the_two_level_bytes() {
    let fixture = f1();
    let inputs = fixture.len() as u64;
    assert_eq!(inputs, 60);
    let config = f1_config(&fixture).await;
    assert_eq!(config.input_read_concurrency, 32);
    let knobs = Knobs {
        tuning: scatter::RouteTuning {
            spill_workers: Some(1),
            group_memory_bytes: Some(u64::MAX),
            ..scatter::RouteTuning::default()
        },
        ..Knobs::default()
    };
    let name = "scatter-f1-read-ahead";
    let pair = differential(name, &fixture, &config, knobs, Expect::Scatter).await;
    let spill = pair
        .candidate
        .run
        .line("scatter spill wrote the unit's rows");
    let built = pair.candidate.run.line("scatter route built the unit");
    assert_eq!(
        ["inputs", "groups", "workers"].map(|field| log_field(&spill, field)),
        [inputs, 1, 1],
        "{spill}"
    );
    assert_eq!(
        log_field(&spill, "read_ahead_inputs_max"),
        inputs - 1,
        "{spill}"
    );
    let ahead = log_field(&spill, "read_ahead_bytes_peak");
    let stored = stored_bytes(&fixture).await;
    assert!(ahead > 0 && ahead < stored, "{stored} stored: {spill}");
    assert!(
        log_field(&spill, "fetch_wait_ns") <= log_field(&spill, "spill_wall_ns"),
        "{spill}"
    );
    for (route, spilled) in [
        ("spill_wall_ns", "spill_wall_ns"),
        ("spill_fetch_wait_ns", "fetch_wait_ns"),
        ("read_ahead_inputs_max", "read_ahead_inputs_max"),
        ("read_ahead_bytes_peak", "read_ahead_bytes_peak"),
    ] {
        assert_eq!(
            log_field(&built, route),
            log_field(&spill, spilled),
            "{route}: {built}\n{spill}"
        );
    }
    assert_eq!(
        pair.candidate.run.report.block_read.requests, inputs,
        "one block read per input"
    );
    // The encode's sections and its bloom staging counts, each on the line
    // exactly once. The sections lie inside the encode tasks' time.
    let sections = ENCODE_SECTION_FIELDS.map(|field| log_field_once(&built, field));
    let section_sum: u64 = sections.iter().sum();
    let encode_ns = log_field_once(&built, "encode_ns");
    assert!(
        section_sum > 0 && section_sum <= encode_ns,
        "{section_sum} ns of sections in {encode_ns} ns: {built}"
    );
    // The bloom section's stages, each once, add to exactly that section.
    let stages = BLOOM_STAGE_FIELDS.map(|field| log_field_once(&built, field));
    assert_eq!(
        stages.iter().sum::<u64>(),
        log_field_once(&built, "encode_sections_bloom_ns"),
        "{built}"
    );
    let [short_texts, keys, cached, probes, staged, hashed] =
        BLOOM_STAGING_FIELDS.map(|field| log_field_once(&built, field));
    assert!(short_texts > 0, "{built}");
    assert_eq!(keys, cached + probes, "a key is cached or probed: {built}");
    assert!(staged > 0 && staged <= probes, "{built}");
    assert_eq!(hashed, staged, "every staged key is hashed once: {built}");
    // The unit CPU budget's fields beside them, each once and 0 with the
    // budget off.
    assert_eq!(cpu_fields(&built), [0, 0, 0, 0], "{built}");
}

/// F1 spilled by 3 workers over a group per input: the spill's line carries
/// each stage sum exactly once, none of them zero, adding to no more than 3
/// times the spill's wall time, and the route's line repeats each.
#[tokio::test]
async fn f1_scatter_reports_each_spill_stage_once_on_the_spill_line() {
    let fixture = f1();
    let config = f1_config(&fixture).await;
    let knobs = Knobs {
        tuning: scatter::RouteTuning {
            spill_workers: Some(3),
            group_memory_bytes: Some(1),
            ..scatter::RouteTuning::default()
        },
        need_percent: Some(400),
        ..Knobs::default()
    };
    let name = "scatter-f1-stage-sums";
    let pair = differential(name, &fixture, &config, knobs, Expect::Scatter).await;
    let spill = pair
        .candidate
        .run
        .line("scatter spill wrote the unit's rows");
    let built = pair.candidate.run.line("scatter route built the unit");
    assert_eq!(
        ["groups", "workers"].map(|field| log_field(&spill, field)),
        [fixture.len() as u64, 3],
        "{spill}"
    );
    let stages = ["decode_ns_sum", "partition_ns_sum", "push_ns_sum"];
    let sums = stages.map(|field| log_field_once(&spill, field));
    assert!(sums.iter().all(|&ns| ns > 0), "{spill}");
    assert!(
        sums.iter().sum::<u64>() <= 3 * log_field(&spill, "spill_wall_ns"),
        "{spill}"
    );
    assert_eq!(
        stages.map(|field| log_field_once(&built, &format!("spill_{field}"))),
        sums,
        "{built}\n{spill}"
    );
}

/// F1 under two configured group memories
/// ([`CompactorConfig::rlog_scatter_group_memory_bytes`]), a 64th and a half
/// of the unit's ceiling: the smaller cuts the inputs into more groups and
/// runs more spill workers, each run's line carries its value as
/// `configured`, and both publish the same objects, byte for byte.
#[tokio::test]
async fn f1_scatter_at_two_configured_group_memories_publishes_the_same_parts() {
    let fixture = f1();
    let base = f1_config(&fixture).await;
    let ceiling = base.merge_resident_ceiling();
    let mut runs = Vec::new();
    for (divisor, workers) in [(64, CORES as u64), (2, 2)] {
        let group_memory = ceiling / divisor;
        let config = CompactorConfig {
            rlog_scatter_group_memory_bytes: Some(group_memory),
            ..base.clone()
        };
        let name = format!("scatter-f1-group-memory-{divisor}");
        let knobs = Knobs::default();
        let pair = differential(&name, &fixture, &config, knobs, Expect::Scatter).await;
        let built = pair.candidate.run.line("scatter route built the unit");
        assert_eq!(
            log_field_once(&built, "group_memory_bytes"),
            group_memory,
            "{name}: {built}"
        );
        assert!(
            built.contains(" group_memory_bound=\"configured\""),
            "{name}: {built}"
        );
        assert_eq!(
            log_field_once(&built, "spill_workers"),
            workers,
            "{name}: {built}"
        );
        let spill = pair
            .candidate
            .run
            .line("scatter spill wrote the unit's rows");
        runs.push((
            log_field(&spill, "groups"),
            pair.parts,
            snapshot(&pair.candidate.store).await,
        ));
    }
    let [(small_groups, parts, small), (large_groups, _, large)] = &runs[..] else {
        panic!("two runs");
    };
    assert!(
        small_groups > large_groups,
        "{small_groups} groups at the smaller group memory, {large_groups} at the larger"
    );
    assert!(*parts > 1, "{parts} parts");
    assert!(small == large, "the two runs published different objects");
}

/// 32 inputs of one block of 400 rows over 8 streams, each row with 2 of 800
/// string attributes. The group price counts every column for every row, so
/// one input prices at 18 to 19 MB and the unit at more than 512 MiB.
fn priced_past_a_group() -> Vec<Seeded> {
    let inputs = (0..32u32)
        .map(|i| {
            (0..400u32)
                .map(|row| {
                    let attrs = (0..2)
                        .map(|a| {
                            let key = format!("a{:03}", (row * 2 + a) % 800);
                            (key, AttrValue::Str(format!("v{}", (i + row) % 7)))
                        })
                        .collect();
                    record(
                        row / 50,
                        1_000 + i64::from(i / 3 * 3) * 100 + i64::from(row % 50) * 10,
                        &format!("in{i} r{row}"),
                        attrs,
                    )
                })
                .collect()
        })
        .collect();
    plain(blocked(inputs, 400))
}

/// One unit spilled at the default group memory and at 256 MiB
/// ([`CompactorConfig::rlog_scatter_group_memory_bytes`] at 268,435,456),
/// under a ceiling that holds either: the default is 512 MiB with bound
/// `default` and cuts fewer groups and fragments, 256 MiB is `configured`,
/// both are sized for the same spill workers, and both publish the same
/// objects, byte for byte.
#[tokio::test]
async fn the_default_group_memory_publishes_the_same_parts_as_256_mib() {
    let fixture = priced_past_a_group();
    let base = CompactorConfig {
        rlog_l1_part_memory_target_bytes: Some(1 << 20),
        ..widened(&CompactorConfig::default(), 8 << 30, Some(1))
    };
    let mut runs = Vec::new();
    for (name, set, bytes, bound) in [
        ("scatter-group-default", None, 512u64 << 20, "default"),
        (
            "scatter-group-256",
            Some(268_435_456),
            256 << 20,
            "configured",
        ),
    ] {
        let config = CompactorConfig {
            rlog_scatter_group_memory_bytes: set,
            ..base.clone()
        };
        let leg = leg(&fixture, &config, fresh_scratch(name), Knobs::default()).await;
        assert_eq!(
            route_figures(&leg.run),
            (unit_rows(&fixture), 0, None, 0),
            "{name}: the route built every row"
        );
        let built = leg.run.line("scatter route built the unit");
        assert_eq!(
            log_field_once(&built, "group_memory_bytes"),
            bytes,
            "{name}: {built}"
        );
        assert!(
            built.contains(&format!(" group_memory_bound={bound:?}")),
            "{name}: {built}"
        );
        let spill = leg.run.line("scatter spill wrote the unit's rows");
        let [groups, fragments] = ["groups", "fragments"].map(|field| log_field(&spill, field));
        assert_eq!(
            log_field_once(&built, "spill_workers"),
            CORES as u64,
            "{name}: {built}"
        );
        runs.push((groups, fragments, leg));
    }
    let [
        (groups, fragments, at_512),
        (small_groups, small_fragments, at_256),
    ] = &runs[..]
    else {
        panic!("two runs");
    };
    assert_eq!(
        (*groups, *small_groups),
        (2, 3),
        "groups at 512 and 256 MiB"
    );
    assert!(
        fragments < small_fragments,
        "{fragments} fragments at 512 MiB, {small_fragments} at 256 MiB"
    );
    let parts = same_objects("scatter-group-memory", &at_256.store, &at_512.store).await;
    assert!(parts > 1, "{parts} parts");
}

/// The route line's encode section fields, one per `EncodeSections` field.
const ENCODE_SECTION_FIELDS: [&str; 9] = [
    "encode_sections_sort_group_ns",
    "encode_sections_column_build_ns",
    "encode_sections_page_encode_ns",
    "encode_sections_group_layout_ns",
    "encode_sections_section_zstd_ns",
    "encode_sections_bloom_ns",
    "encode_sections_postings_ns",
    "encode_sections_skip_key_idx_ns",
    "encode_sections_framing_ns",
];

/// The route line's split of `encode_sections_bloom_ns`, one per
/// `BloomStages` field.
const BLOOM_STAGE_FIELDS: [&str; 4] = [
    "encode_sections_bloom_gather_ns",
    "encode_sections_bloom_feed_ns",
    "encode_sections_bloom_finish_ns",
    "encode_sections_bloom_section_encode_ns",
];

/// The route line's bloom staging fields, in `BloomStaging` field order.
const BLOOM_STAGING_FIELDS: [&str; 6] = [
    "bloom_short_texts",
    "bloom_keys",
    "bloom_keys_cached",
    "bloom_probes",
    "bloom_staged",
    "bloom_hashed",
];

/// [`log_field`], for a field the line must carry exactly once.
fn log_field_once(line: &str, name: &str) -> u64 {
    let times = line.matches(&format!(" {name}=")).count();
    assert_eq!(times, 1, "{name} appears {times} times in {line}");
    log_field(line, name)
}

/// F2 through the L8 cross. Under one-byte group memory the low window
/// budget carries late rows from one window into the next. F2's spill
/// writes about 3 times its stored bytes whenever a group holds one or two
/// inputs, which 3 spill workers give it too, so every row's need is 400%.
#[tokio::test]
async fn f2_scatter_publishes_the_two_level_bytes_across_settings() {
    let fixture = f2();
    let base = f2_config(&fixture).await;
    let carried = cross("scatter-f2", &fixture, &base, 131072, Some(400)).await;
    assert!(carried > 0, "no row carried a fragment into a next window");
}

/// F2 with the groups whole and a window budget below what a late stream
/// carries into its next window: the route refuses the unit after its
/// spill, and the two-level merge publishes it.
///
/// The budget comes from what the fragments hold. A first pair runs at the
/// route's own budget and builds; its build logs the smallest window charge
/// of any fragment it loaded, a fragment's charge being the larger of the
/// run-form [`fragment_cost`] the spill recorded and that of the batch read
/// back, so the recorded cost since no fragment held more
/// (`fragments_past_recorded=0`, which [`differential`] asserts). Under
/// one byte less than that, every window loads a single fragment, so a late
/// stream whose next fragment starts below the last row of the one held
/// carries a whole fragment, more than the budget.
///
/// [`fragment_cost`]: crate::rlog::scatter_build::fragment_cost
#[tokio::test]
async fn f2_scatter_refuses_a_carry_past_the_window_budget() {
    let fixture = f2();
    let base = f2_config(&fixture).await;
    let tuning = scatter::RouteTuning {
        spill_workers: Some(1),
        group_memory_bytes: Some(base.merge_resident_ceiling() / 2),
        window_budget_bytes: None,
        column_pair_cap: None,
    };
    let sized = differential(
        "scatter-f2-carry-sized",
        &fixture,
        &base,
        Knobs {
            tuning,
            ..Knobs::default()
        },
        Expect::Scatter,
    )
    .await;
    let built = sized.candidate.run.line("scatter route built the unit");
    let smallest = log_field(&built, "smallest_fragment_bytes");
    assert_eq!(smallest, F2_SMALLEST_FRAGMENT_BYTES, "{built}");
    let knobs = Knobs {
        tuning: scatter::RouteTuning {
            window_budget_bytes: Some(smallest - 1),
            ..tuning
        },
        ..Knobs::default()
    };
    let pair = differential(
        "scatter-f2-carry",
        &fixture,
        &base,
        knobs,
        Expect::Fallback("carry_over_budget"),
    )
    .await;
    let line = pair.candidate.run.line("scatter route refused the unit");
    assert_eq!(log_field(&line, "rows_read"), unit_rows(&fixture), "{line}");
}

/// The smallest window charge of F2's fragments under whole groups and one
/// spill worker, as measured: their recorded run-form [`fragment_cost`],
/// since none reads back past it.
///
/// [`fragment_cost`]: crate::rlog::scatter_build::fragment_cost
const F2_SMALLEST_FRAGMENT_BYTES: u64 = 8_593;

/// F3, the past-quantum fixture: 60 inputs of 40 streams in blocks of 20
/// streams, every 60-record stream past a quantum of 10, and part keys of
/// 240 indexes, so a range's parts outgrow its key window.
#[tokio::test]
async fn f3_scatter_numbers_a_stream_past_the_quantum_as_two_level_does() {
    let fixture = plain(blocked(wide_inputs(60, 40, 1), 20));
    let ceiling = two_level_ceiling(&fixture, 12, 2).await;
    for (spill_workers, range_workers) in [(1, 1), (3, 2)] {
        let config = CompactorConfig {
            level2_workers: Some(range_workers),
            rlog_range_records: 10,
            rlog_l1_part_memory_target_bytes: Some(4 * TWO_LEVEL_PART),
            ..two_level_config(ceiling, TWO_LEVEL_RUN_TARGET, None)
        };
        let knobs = Knobs {
            tuning: scatter::RouteTuning {
                spill_workers: Some(spill_workers),
                ..scatter::RouteTuning::default()
            },
            part_keys: Some(240),
            ..Knobs::default()
        };
        let name = format!("scatter-f3-{spill_workers}-{range_workers}");
        let pair = differential(&name, &fixture, &config, knobs, Expect::Scatter).await;
        assert!(pair.parts >= 4, "{name}: {} segments", pair.parts);
    }
}

/// F11, the run-shaped fixture: 24 inputs of 40 streams with 6 rows each in
/// blocks of 192 records, F2's streams and typed attributes. A stream's
/// `region` and `env` are constant over the unit; typed `status` changes
/// once, at the fourth row of every input's run; typed `cached` and
/// `tenant` are constant per stream and absent on odd inputs; `req`
/// differs on every row. Inputs `3j` to `3j + 2` share timestamps, so one
/// stream's constant values arrive from several inputs interleaved.
fn f11() -> Vec<Seeded> {
    (0..24u32)
        .map(|i| {
            let mut records = Vec::new();
            for s in 0..F2_STREAMS {
                let (stream_id, stream_attrs) = f2_stream(s);
                for k in 0..6u32 {
                    let ts = 1_000 + i64::from(i / 3 * 3) * 100 + i64::from(k) * 10;
                    let at = |key: &str, v: AttrValue| (key.to_string(), v);
                    let mut attrs = vec![
                        at(
                            "region",
                            AttrValue::Str(["eu", "us", "ap"][(s % 3) as usize].into()),
                        ),
                        at("env", AttrValue::Str(format!("env-{}", s % 2))),
                        at(
                            STATUS,
                            AttrValue::I64(i64::from(s) + if k < 3 { 0 } else { 100 }),
                        ),
                        at("req", AttrValue::Str(format!("i{i}s{s}k{k}"))),
                    ];
                    if i.is_multiple_of(2) {
                        attrs.push(at(CACHED, AttrValue::Bool(s.is_multiple_of(2))));
                        attrs.push(at("tenant", AttrValue::Str(format!("t{}", s % 4))));
                    }
                    records.push(LogRecord {
                        stream_id,
                        stream_attrs: stream_attrs.clone(),
                        ts_ns: ts,
                        observed_ts_ns: ts + i64::from(i),
                        severity_num: 9,
                        severity_text: "INFO".into(),
                        body: format!("in{i} s{s} k{k}"),
                        trace_id: None,
                        span_id: None,
                        flags: 0,
                        attrs,
                    });
                }
            }
            Seeded {
                input: L0Input {
                    records,
                    cfg: RlogConfig {
                        block_target_records: 192,
                        group_target_blocks: 2,
                        ..RlogConfig::default()
                    },
                    clustering: None,
                },
                writer: 0xC3,
                seq: u64::from(i + 1),
                typed: vec![
                    (STATUS, DeclaredStatType::I64),
                    (CACHED, DeclaredStatType::Bool),
                ],
            }
        })
        .collect()
}

/// F11 under one and three spill workers and one and two range workers,
/// with a memory split target that cuts parts inside streams: the route
/// publishes the two-level merge's segment keys, segment bytes and
/// compaction record bytes.
#[tokio::test]
async fn f11_scatter_publishes_the_two_level_bytes_for_run_shaped_inputs() {
    let fixture = f11();
    let base = f2_config(&fixture).await;
    for (spill_workers, range_workers) in [(1, 1), (3, 2)] {
        let config = CompactorConfig {
            level2_workers: Some(range_workers),
            ..base.clone()
        };
        let knobs = Knobs {
            tuning: scatter::RouteTuning {
                spill_workers: Some(spill_workers),
                ..scatter::RouteTuning::default()
            },
            need_percent: Some(400),
            ..Knobs::default()
        };
        let name = format!("scatter-f11-{spill_workers}-{range_workers}");
        let pair = differential(&name, &fixture, &config, knobs, Expect::Scatter).await;
        assert!(pair.parts >= 4, "{name}: {} segments", pair.parts);
        let (rec, _) = read_output(&pair.oracle.store).await;
        assert!(
            rec.parts
                .windows(2)
                .any(|w| w[0].last_series_id == w[1].first_series_id),
            "{name}: no part cut inside a stream"
        );
    }
}

/// F1 clustered on `k` at a one-hour width.
fn f4() -> Vec<Seeded> {
    let mut fixture = f1();
    for (i, s) in fixture.iter_mut().enumerate() {
        s.input.clustering = Some((keyed_on_k(footer::SortBucketWidth::OneHour), 1));
        for r in &mut s.input.records {
            r.attrs = vec![(
                "k".to_string(),
                AttrValue::Str(["a", "b", "c"][i % 3].into()),
            )];
        }
    }
    fixture
}

/// F4: the route refuses a unit with a sort descriptor before it reads
/// anything.
#[tokio::test]
async fn f4_scatter_refuses_a_sort_descriptor() {
    let fixture = f4();
    let base = f1_config(&fixture).await;
    let pair = differential(
        "scatter-f4",
        &fixture,
        &base,
        Knobs::default(),
        Expect::Fallback("sort_descriptor"),
    )
    .await;
    assert!(
        !pair.candidate.run.log.contains("scatter spill"),
        "{}",
        pair.candidate.run.log
    );
}

/// F5: F1 written under a dynamic column cap of 2 with a list and a string
/// attribute beside `k`, so rows carry an attribute their input holds in
/// no column. The route refuses the unit after its spill.
#[tokio::test]
async fn f5_scatter_refuses_a_column_overflow() {
    let mut fixture = f1();
    for s in &mut fixture {
        s.input.cfg.max_dynamic_columns = 2;
        for r in &mut s.input.records {
            r.attrs.push((
                "tags".to_string(),
                AttrValue::List(vec![AttrValue::Str("a".into())]),
            ));
            r.attrs
                .push(("host".to_string(), AttrValue::Str("h".into())));
        }
    }
    let base = f1_config(&fixture).await;
    let pair = differential(
        "scatter-f5",
        &fixture,
        &base,
        Knobs::default(),
        Expect::Fallback("column_overflow"),
    )
    .await;
    let spill = pair
        .candidate
        .run
        .line("scatter spill wrote the unit's rows");
    assert!(log_field(&spill, "overflow_rows") > 0, "{spill}");
}

/// F8: F5's attributes under the writer's default dynamic column cap, so no
/// row overflows, with the route's column pair cap at 1 against a unit
/// whose rows carry `k`, `tags` and `host`. The route refuses the unit after
/// its spill.
#[tokio::test]
async fn f8_scatter_refuses_more_column_pairs_than_the_cap() {
    let mut fixture = f1();
    for s in &mut fixture {
        for r in &mut s.input.records {
            r.attrs.push((
                "tags".to_string(),
                AttrValue::List(vec![AttrValue::Str("a".into())]),
            ));
            r.attrs
                .push(("host".to_string(), AttrValue::Str("h".into())));
        }
    }
    let base = f1_config(&fixture).await;
    let knobs = Knobs {
        tuning: scatter::RouteTuning {
            column_pair_cap: Some(1),
            ..scatter::RouteTuning::default()
        },
        ..Knobs::default()
    };
    let pair = differential(
        "scatter-f8",
        &fixture,
        &base,
        knobs,
        Expect::Fallback("column_pairs"),
    )
    .await;
    let spill = pair
        .candidate
        .run
        .line("scatter spill wrote the unit's rows");
    assert_eq!(log_field(&spill, "overflow_rows"), 0, "{spill}");
    assert_eq!(log_field(&spill, "column_pairs"), 1, "{spill}");
    let line = pair.candidate.run.line("scatter route refused the unit");
    assert_eq!(log_field(&line, "rows_read"), unit_rows(&fixture), "{line}");
}

/// F6: F1 under a stored-size target of half the memory target. The route
/// refuses the unit from its configuration.
#[tokio::test]
async fn f6_scatter_refuses_a_stored_target_below_the_memory_target() {
    let fixture = f1();
    let base = CompactorConfig {
        rlog_max_l1_part_bytes: Some(TWO_LEVEL_PART / 2),
        ..f1_config(&fixture).await
    };
    let pair = differential(
        "scatter-f6",
        &fixture,
        &base,
        Knobs::default(),
        Expect::Fallback("stored_target_below_memory"),
    )
    .await;
    assert!(
        !pair.candidate.run.log.contains("scatter spill"),
        "{}",
        pair.candidate.run.log
    );
}

/// F7: F1 under one-byte group memory with the route's need set to D2's 130%,
/// the two-level merge's, and a scratch cap of 1.5 times that need. The
/// spill writes past the need and the route refuses the unit. The two-level
/// merge then needs the same admission, which fits under the cap only once
/// the route's reservation is released: the cap leaves less than one need
/// beside a second one.
#[tokio::test]
async fn f7_scatter_releases_its_scratch_before_the_two_level_merge() {
    let fixture = f1();
    let need = (stored_bytes(&fixture).await * 130).div_ceil(100);
    let base = CompactorConfig {
        scratch_max_bytes: Some(need + need / 2),
        rlog_scatter_scratch_need_percent: 130,
        ..f1_config(&fixture).await
    };
    let knobs = Knobs {
        tuning: scatter::RouteTuning {
            group_memory_bytes: Some(1),
            ..scatter::RouteTuning::default()
        },
        ..Knobs::default()
    };
    let pair = differential(
        "scatter-f7",
        &fixture,
        &base,
        knobs,
        Expect::Fallback("scratch_need"),
    )
    .await;
    let written = pair.oracle.run.report.scratch_write_bytes;
    assert!(
        written > 0 && written <= need,
        "the two-level merge writes {written} of its need {need}"
    );
}

/// F10 (issue #3853): F1 at the default route need, 300%, under a scratch cap
/// of 200% of its stored bytes. The route's admission refuses the unit as
/// `scratch_headroom`, and the two-level merge, whose need stays at D2's
/// 130%, fits under the cap and publishes the bytes it publishes with the
/// route off.
#[tokio::test]
async fn f10_scatter_at_the_default_need_falls_back_under_a_cap_the_two_level_need_fits() {
    let fixture = f1();
    let stored = stored_bytes(&fixture).await;
    let base = CompactorConfig {
        scratch_max_bytes: Some(stored * 2),
        ..f1_config(&fixture).await
    };
    assert_eq!(
        base.rlog_scatter_scratch_need_percent,
        crate::config::DEFAULT_RLOG_SCATTER_SCRATCH_NEED_PERCENT
    );
    let pair = differential(
        "scatter-f10",
        &fixture,
        &base,
        Knobs::default(),
        Expect::Fallback("scratch_headroom"),
    )
    .await;
    let line = pair.candidate.run.line("scatter route refused the unit");
    assert!(
        line.contains(&format!("a need of {} bytes", (stored * 300).div_ceil(100))),
        "{line}"
    );
}

/// F9: 60 inputs of 40 streams, two records per stream, each input over a
/// time span of its own, so a stream's fragments do not overlap and a
/// window of one fragment carries nothing into the next.
fn f9() -> Vec<Seeded> {
    let inputs = (0..60u32)
        .map(|i| {
            (0..40u32)
                .flat_map(|s| {
                    (0..2i64).map(move |k| {
                        record(
                            s,
                            1_000 + i64::from(i) * 1_000 + k * 10,
                            &format!("in{i} s{s} k{k}"),
                            vec![("k".to_string(), AttrValue::I64(k))],
                        )
                    })
                })
                .collect()
        })
        .collect();
    plain(blocked(inputs, TWO_LEVEL_RUN_BLOCK))
}

/// F9 on 16 cores under the G = 12 two-level ceiling `U` at scales 1 and 2,
/// with the part target 64 bytes under `U / 8`: 16 range workers'
/// shares of `U` hold less than a part each. The plan falls to 3 range
/// workers of 2 encode tasks, and under the lower ceiling the largest
/// input's group price takes the spill to 13 workers. Tracked memory stays
/// at or below `U` and each range worker's at or below its share, the build
/// opens one or two windows per stream, not one per fragment, and the
/// output is the two-level merge's. One-input groups spill past D2's 130%
/// need, so the need is 400%.
#[tokio::test]
async fn f9_scatter_sizes_its_workers_under_the_ceiling() {
    let fixture = f9();
    let streams = 40;
    // (scale, spill workers, spill bound, windows)
    for (scale, spill_workers, spill_bound, windows) in
        [(1, 13, "memory", 2 * streams), (2, 16, "cores", streams)]
    {
        let ceiling = two_level_ceiling(&fixture, 12, scale).await;
        let part = ceiling / 8 - 64;
        let config = CompactorConfig {
            rlog_l1_part_memory_target_bytes: Some(part),
            rlog_max_l1_part_bytes: Some(ceiling),
            rlog_range_records: RANGE_QUANTUM,
            ..two_level_config(ceiling, TWO_LEVEL_RUN_TARGET, None)
        };
        let knobs = Knobs {
            need_percent: Some(400),
            cores: Some(16),
            ..Knobs::default()
        };
        let name = format!("scatter-f9-worker-memory-{scale}");
        let pair = differential(&name, &fixture, &config, knobs, Expect::Scatter).await;
        let built = pair.candidate.run.line("scatter route built the unit");
        let spill = pair
            .candidate
            .run
            .line("scatter spill wrote the unit's rows");
        let tracker = &pair.candidate.run.tracker;
        let peak = tracker.peak_resident_bytes();
        assert!(
            peak <= ceiling,
            "{name}: peak {peak} over the ceiling {ceiling}"
        );
        let share = ceiling / 3;
        let workers = tracker.level2_worker_peak_bytes();
        assert!(
            workers.len() == 3 && workers.iter().all(|w| *w <= share),
            "{name}: range worker peaks {workers:?} over the share {share}"
        );
        assert_eq!(log_field(&spill, "fragments"), 60 * streams, "{spill}");
        assert_eq!(log_field(&built, "windows"), windows, "{built}");
        assert_eq!(log_field(&built, "range_workers"), 3, "{built}");
        assert_eq!(log_field(&built, "encode_tasks"), 2, "{built}");
        assert_eq!(log_field(&built, "worker_share_bytes"), share, "{built}");
        assert_eq!(
            log_field(&built, "window_budget_bytes"),
            share - 2 * part,
            "{built}"
        );
        assert!(built.contains("range_worker_bound=\"memory\""), "{built}");
        assert_eq!(log_field(&spill, "workers"), spill_workers, "{spill}");
        assert!(
            built.contains(&format!("spill_worker_bound=\"{spill_bound}\"")),
            "{built}"
        );
    }
}

/// F9 under its scale-1 two-level ceiling `U`, with the memory split target
/// the least `P` at which one range worker needs more than `U`: a ceiling
/// just under one worker's need. The route refuses the unit as
/// `worker_memory` for the build stage before its spill, leaves no scratch
/// behind, and the two-level merge builds the unit.
#[tokio::test]
async fn f9_scatter_refuses_a_range_worker_over_the_ceiling() {
    let fixture = f9();
    let ceiling = two_level_ceiling(&fixture, 12, 1).await;
    let part = (1..ceiling)
        .find(|p| (p * 8).div_ceil(3) > ceiling)
        .expect("a part target past the ceiling");
    let need = (part * 8).div_ceil(3);
    assert!(need > ceiling && need - ceiling <= 3, "{need} {ceiling}");
    let config = CompactorConfig {
        rlog_l1_part_memory_target_bytes: Some(part),
        rlog_max_l1_part_bytes: Some(ceiling),
        rlog_range_records: RANGE_QUANTUM,
        ..two_level_config(ceiling, TWO_LEVEL_RUN_TARGET, None)
    };
    let knobs = Knobs {
        need_percent: Some(400),
        cores: Some(16),
        ..Knobs::default()
    };
    let pair = differential(
        "scatter-f9-worker-memory-refused",
        &fixture,
        &config,
        knobs,
        Expect::Fallback("worker_memory"),
    )
    .await;
    let log = &pair.candidate.run.log;
    let line = pair.candidate.run.line("scatter route refused the unit");
    assert!(line.contains("1 build workers need"), "{line}");
    assert_eq!(log_field(&line, "rows_read"), 0, "{line}");
    assert!(!log.contains("scatter spill"), "{log}");
    assert_eq!(
        pair.candidate.run.report.scratch_write_bytes, pair.oracle.run.report.scratch_write_bytes,
        "the route wrote no scratch"
    );
}

/// F1 with unit admission on, the spill pinned to one worker and 150
/// encode tasks configured, which fit one range worker's share of F1's
/// ceiling and not two workers' shares, so the route derives one range
/// worker: the route's after-plan estimate ([`crate::compact::estimate_route_secs`]
/// at 1 spill and 1 range worker) sits above the two-level merge's
/// ([`crate::compact::estimate_unit_levels_secs`] at the level-1 and
/// level-2 workers its check prices). Under a lifetime between the two, the
/// route refuses the unit as `estimate_over_lifetime` before any scratch is
/// created, and the two-level merge builds it with the oracle's output.
/// Under a lifetime below both, the route still refuses, and the two-level
/// merge's own check is the run's first abandon: it logs the abandon line
/// once, and the run is abandoned with nothing published.
#[tokio::test]
async fn f1_scatter_refuses_an_estimate_past_the_lifetime() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let fixture = f1();
    let rows = unit_rows(&fixture);
    let base = f1_config(&fixture).await;
    let base = CompactorConfig {
        rlog_scatter_encode_tasks: Some(150),
        merge_cursor_budget_bytes: base.merge_resident_ceiling_bytes.expect("ceiling"),
        ..base
    };
    let probe = leg(
        &fixture,
        &base,
        fresh_scratch("scatter-f1-estimate-probe"),
        Knobs::default(),
    )
    .await;
    let line = probe.run.line("rlog two-level merge (ADR-3853)");
    let level1_workers = log_field(&line, "level1_workers") as usize;
    let share = log_field(&line, "cores_per_unit") as usize;
    // The after-plan check prices the joint derivation's `W2`, logged as
    // `level2_workers_predicted` where it differs from the re-derived one.
    let level2_workers = match log_field(&line, "level2_workers_predicted") {
        0 => log_field(&line, "level2_workers"),
        predicted => predicted,
    } as usize;
    assert!(level1_workers > 1, "{line}");
    let route_secs = crate::compact::estimate_route_secs(rows, 1, 1, share);
    let two_level_secs =
        crate::compact::estimate_unit_levels_secs(rows, level1_workers, level2_workers, share);
    assert!(two_level_secs < route_secs, "{two_level_secs} {route_secs}");

    let knobs = Knobs {
        tuning: scatter::RouteTuning {
            spill_workers: Some(1),
            ..scatter::RouteTuning::default()
        },
        lifetime_ns: Some(((route_secs + two_level_secs) / 2.0 * 1e9) as i64),
        ..Knobs::default()
    };
    let pair = differential(
        "scatter-f1-estimate",
        &fixture,
        &base,
        knobs,
        Expect::Fallback("estimate_over_lifetime"),
    )
    .await;
    // Issue #3853: the refusal is kept for admission of the bucket's next
    // attempt, which prices it as a unit that cannot take the route; the
    // oracle never reached the route and records nothing.
    let refused = |leg: &Leg| {
        leg.pacing
            .as_ref()
            .expect("admission on")
            .route_refused(&bucket())
    };
    assert!(refused(&pair.candidate));
    assert!(!refused(&pair.oracle));
    let log = &pair.candidate.run.log;
    let line = pair.candidate.run.line("scatter route refused the unit");
    assert!(line.contains("at 1 spill and 1 range workers"), "{line}");
    assert_eq!(log_field(&line, "rows_read"), 0, "{line}");
    assert!(!log.contains("scatter spill"), "{log}");
    assert!(!log.contains("compaction abandoned"), "{log}");
    assert_eq!(
        pair.candidate.run.report.scratch_write_bytes, pair.oracle.run.report.scratch_write_bytes,
        "the route wrote no scratch"
    );

    let on = CompactorConfig {
        rlog_scatter_route: true,
        ..base
    };
    let knobs = Knobs {
        lifetime_ns: Some((two_level_secs / 2.0 * 1e9) as i64),
        ..knobs
    };
    let dir = fresh_scratch("scatter-f1-estimate-abandoned");
    let (outcome, abandoned) = run_leg(&fixture, &on, &dir, knobs).await;
    let log = &abandoned.run.log;
    assert!(
        matches!(
            outcome,
            Ok(CompactionOutcome::Compacted {
                parts: 0,
                publish: crate::PublishOutcome::Abandoned,
            })
        ),
        "{outcome:?}\n{log}"
    );
    let line = abandoned.run.line("scatter route refused the unit");
    assert!(line.contains("reason=\"estimate_over_lifetime\""), "{line}");
    assert!(refused(&abandoned));
    let abandon = abandoned.run.line("compaction abandoned after its plan");
    assert!(
        abandon.contains("reason=\"estimate_after_plan\""),
        "{abandon}"
    );
    assert_eq!(
        log_field(&abandon, "level1_workers") as usize,
        level1_workers,
        "the two-level merge's check abandoned: {abandon}"
    );
    assert_eq!(
        log_field(&abandon, "level2_workers") as usize,
        level2_workers,
        "{abandon}"
    );
    assert_eq!(abandoned.run.report.scratch_write_bytes, 0, "{log}");
    assert!(scratch_entries(&dir).is_empty(), "scratch left behind");
}

/// A clock at the sealed now until it is armed and the run's ledger shows a
/// scratch write, then one nanosecond past the lifetime.
struct SpillTripClock {
    ledger: RequestLedger,
    lifetime_ns: i64,
    armed: std::sync::atomic::AtomicBool,
}

impl Clock for SpillTripClock {
    fn now_ns(&self) -> i64 {
        if self.armed.load(std::sync::atomic::Ordering::Relaxed)
            && self.ledger.report().scratch_writes > 0
        {
            sealed_now_ns() + self.lifetime_ns + 1
        } else {
            sealed_now_ns()
        }
    }
}

/// Issue #3853: F1 on a share of 2 of 8 cores while ingest is active, with
/// the route on, under an admission limit of 1 ms (the fraction scaled down
/// from the hour) that its 2,400 rows pass at every core count, since the
/// model's plan term alone prices them at 2.064 ms. The first attempt is
/// planned `share_route` on the share's 2 cores and the route takes it; the
/// clock crosses the lifetime once the spill has written scratch, so the
/// route's check between its spill and its build abandons the run. That
/// counts `between_levels` once, counts no widened unit, and records the
/// abandon on the bucket with no route refusal. The second attempt, inside
/// its lifetime, is planned `deadline_widening` on all 8 cores, counts one
/// widened unit and publishes.
#[tokio::test]
async fn f1_share_route_abandoned_after_the_spill_is_widened_next() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let fixture = f1();
    let rows = unit_rows(&fixture);
    assert_eq!(rows, 2_400);
    assert!(crate::compact::estimate_unit_wall_secs(rows, 8, 8, 8) > 0.001);
    let base = f1_config(&fixture).await;
    let dir = fresh_scratch("scatter-f1-share-route-abandoned");
    let ledger = RequestLedger::new();
    let clock = Arc::new(SpillTripClock {
        ledger: ledger.clone(),
        lifetime_ns: base.max_compaction_lifetime_ns,
        armed: std::sync::atomic::AtomicBool::new(true),
    });
    assert_eq!(base.max_compaction_lifetime_ns, 3_600_000_000_000);
    let activity = Arc::new(crate::cpu_share::IngestActivity::new(Arc::new(
        FixedClock::new(sealed_now_ns()),
    )));
    let pacing = Arc::new(
        crate::compact::UnitPacing::new(clock.clone())
            .with_admission(0.001 / 3_600.0, Some(8))
            .with_cpu_share(crate::cpu_share::CpuSharePolicy::new(
                // A quarter: 2 of 8 cores.
                0.25,
                crate::cpu_share::DEFAULT_INGEST_IDLE,
                activity,
            )),
    );
    let config = CompactorConfig {
        rlog_scatter_route: true,
        scratch_dir: Some(dir.clone()),
        merge_cursor_budget_bytes: base.merge_resident_ceiling_bytes.expect("ceiling"),
        unit_pacing: Some(Arc::clone(&pacing)),
        request_ledger: Some(ledger.clone()),
        merge_memory_tracker: Some(MergeMemoryTracker::new()),
        ..base
    };
    assert!(scatter_route_available(&config));
    let store = MemoryStore::new();
    seed_fixture(&store, &fixture).await;
    let attempt = || async {
        USABLE_CORES_OVERRIDE.with(|c| c.set(Some(8)));
        let (outcome, log) = compact_captured(&store, &config, false).await;
        USABLE_CORES_OVERRIDE.with(|c| c.set(None));
        let run = Run {
            report: ledger.report(),
            tracker: MergeMemoryTracker::new(),
            log,
        };
        let plan = run.line("compaction unit planned under a CPU share");
        (outcome, run, plan)
    };
    let between = crate::compact::DeadlineAbandonReason::BetweenLevels;
    let abandoned_before = crate::compact::compaction_deadline_abandoned_total(between);
    let widened_before = crate::compact::compaction_deadline_widened_total();
    let counted = || {
        (
            crate::compact::compaction_deadline_abandoned_total(between) - abandoned_before,
            crate::compact::compaction_deadline_widened_total() - widened_before,
        )
    };

    let (outcome, first, plan) = attempt().await;
    assert!(
        matches!(
            outcome,
            Ok(CompactionOutcome::Compacted {
                parts: 0,
                publish: crate::PublishOutcome::Abandoned,
            })
        ),
        "{outcome:?}\n{}",
        first.log
    );
    assert!(plan.contains("cpu_share_reason=\"share_route\""), "{plan}");
    assert_eq!(
        (
            log_field(&plan, "cpu_share_cores"),
            log_field(&plan, "share_cores"),
            log_field(&plan, "usable_cores"),
        ),
        (2, 2, 8),
        "{plan}"
    );
    assert!(plan.contains("deadline_fits=false"), "{plan}");
    // The route held the unit: it spilled, refused nothing, and the
    // two-level merge never ran, so the check that abandoned is the route's.
    let r = &first.report;
    assert!(r.scratch_writes > 0, "the spill ran: {r:?}");
    assert_eq!(
        (
            r.scatter_rows,
            r.fallback_rows,
            r.fallback_reason,
            r.level1_groups
        ),
        (0, 0, None, 0),
        "{r:?}"
    );
    assert_eq!(r.part_put.requests, 0, "{r:?}");
    assert!(
        !first.log.contains("scatter route refused the unit"),
        "{}",
        first.log
    );
    let abandon = first.line("compaction abandoned:");
    assert!(abandon.contains("reason=\"between_levels\""), "{abandon}");
    assert_eq!(
        counted(),
        (1, 0),
        "one between_levels abandon, and a share_route unit is not counted as widened"
    );

    clock
        .armed
        .store(false, std::sync::atomic::Ordering::Relaxed);
    let (outcome, second, plan) = attempt().await;
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        plan.contains("cpu_share_reason=\"deadline_widening\""),
        "the attempt after a share_route abandon is widened, not held on the share again: {plan}"
    );
    assert_eq!(
        (
            log_field(&plan, "cpu_share_cores"),
            log_field(&plan, "share_cores"),
            log_field(&plan, "usable_cores"),
        ),
        (8, 2, 8),
        "{plan}"
    );
    assert!(plan.contains("deadline_fits=false"), "{plan}");
    assert!(
        matches!(
            outcome,
            Ok(CompactionOutcome::Compacted {
                publish: crate::PublishOutcome::Published,
                ..
            })
        ),
        "{outcome:?}\n{}",
        second.log
    );
    assert_eq!(
        counted(),
        (1, 1),
        "the attempt after a recorded share_route abandon is counted as widened"
    );
    assert!(pacing.share_route_abandoned(&bucket()));
    assert!(!pacing.route_refused(&bucket()));
}

/// The inputs of F10.
const F10_INPUTS: u32 = 24;

/// The streams of F10, every one in every input.
const F10_STREAMS: u32 = 24;

/// The rows each stream has in each input of F10: one run per stream and
/// input, past the gather's minimum run length of 4.
const F10_ROWS: u32 = 8;

/// The attributes of row `k` of stream `s` in input `i` of F10. Over a
/// stream's rows in one input, `cpu`, `ratio` (-0.0, a NaN payload or a
/// plain float), `ok` and `zone` hold one value; `opt` holds one value and
/// is absent when `(i + s) % 3 == 0`; `mixed` holds one value in an even
/// stream and varies in an odd one; `phase` changes half way through the
/// run; `seq` varies per row. Neighbouring streams differ in `cpu`, `ratio`
/// and `ok`.
fn f10_attrs(i: u32, s: u32, k: u32) -> Vec<(String, AttrValue)> {
    let ratio = match s % 3 {
        0 => -0.0,
        1 => f64::from_bits(0x7ff8_0000_0000_0123),
        _ => f64::from(s) / 4.0,
    };
    let mut attrs = vec![
        ("cpu".to_string(), AttrValue::I64(i64::from(s) * 10)),
        ("ratio".to_string(), AttrValue::F64(ratio)),
        ("ok".to_string(), AttrValue::Bool(s.is_multiple_of(2))),
        (
            "zone".to_string(),
            AttrValue::Str(format!("zone-{}", s % 4)),
        ),
        (
            "phase".to_string(),
            AttrValue::I64(i64::from(k >= F10_ROWS / 2)),
        ),
        (
            "seq".to_string(),
            AttrValue::I64(i64::from(i * 1000 + s * 50 + k)),
        ),
    ];
    if !(i + s).is_multiple_of(3) {
        attrs.push(("opt".to_string(), AttrValue::I64(i64::from(s) + 100)));
    }
    let mixed = if s.is_multiple_of(2) { 7 } else { i64::from(k) };
    attrs.push(("mixed".to_string(), AttrValue::I64(mixed)));
    attrs
}

/// F10: [`F10_INPUTS`] inputs of [`F10_STREAMS`] streams of [`F10_ROWS`]
/// rows each ([`f10_attrs`]), each input one block, so a block holds every
/// stream boundary of its input. Inputs `i` and `i + 3` share timestamps.
fn f10() -> Vec<Seeded> {
    let per_block = (F10_STREAMS * F10_ROWS) as usize;
    let inputs = (0..F10_INPUTS)
        .map(|i| {
            (0..F10_STREAMS)
                .flat_map(|s| {
                    (0..F10_ROWS).map(move |k| {
                        record(
                            s,
                            1_000 + i64::from(k) * 10 + i64::from(i % 3),
                            &format!("in{i} s{s} k{k}"),
                            f10_attrs(i, s, k),
                        )
                    })
                })
                .collect()
        })
        .collect();
    plain(blocked(inputs, per_block))
}

/// F10's config: F2's run blocks under four times the ceiling of 2 groups,
/// since one block per input prices a stream past twice that ceiling at
/// level 2.
async fn f10_config(fixture: &[Seeded]) -> CompactorConfig {
    let ceiling = two_level_ceiling(fixture, 2, 4).await;
    CompactorConfig {
        rlog_run_block_target_records: 8,
        ..two_level_config(ceiling, TWO_LEVEL_RUN_TARGET, None)
    }
}

/// F10 through the route with whole groups and one spill worker, then with
/// a group per input and three: both publish the two-level merge's bytes,
/// and the spill logs the same run-form figures. Every run of the fixture
/// is one stream's 8 rows in one input, and the gather's default admission
/// rule (consistent columns) takes run-form each column that is consistent
/// over every run of the block: one value on every row, or absent on every
/// row. That is `cpu`, `ratio`, `ok` and `zone` on all 576 runs (24 inputs
/// by 24 streams) and `opt` on the 384 where `(i + s) % 3 != 0` (16 inputs
/// per stream): (576 x 4 + 384) x 8 = 21,504 cells. `mixed` varies inside
/// the runs of the odd streams, so the rule leaves it cell-form for the
/// whole block, even streams included. What stays cell-form is `phase`,
/// `seq` and `mixed` on all 4,608 rows: 13,824 cells.
#[tokio::test]
async fn f10_scatter_spills_the_cluster_shape_in_run_form() {
    let fixture = f10();
    assert_eq!(unit_rows(&fixture), 4_608);
    let base = f10_config(&fixture).await;
    for (spill_workers, group_memory, need_percent) in [(1, None, None), (3, Some(1), Some(400))] {
        let knobs = Knobs {
            tuning: scatter::RouteTuning {
                spill_workers: Some(spill_workers),
                group_memory_bytes: group_memory,
                ..scatter::RouteTuning::default()
            },
            need_percent,
            ..Knobs::default()
        };
        let name = format!("scatter-f10-{spill_workers}");
        let pair = differential(&name, &fixture, &base, knobs, Expect::Scatter).await;
        let spill = pair
            .candidate
            .run
            .line("scatter spill wrote the unit's rows");
        assert_eq!(
            log_field(&spill, "run_form_cells"),
            21_504,
            "{name}: {spill}"
        );
        assert_eq!(
            log_field(&spill, "cell_form_cells"),
            13_824,
            "{name}: {spill}"
        );
        assert!(log_field(&spill, "run_sets") > 0, "{name}: {spill}");
    }
}

/// The inputs of the set cap and high-flip fixtures.
const BOUND_INPUTS: u32 = 24;

/// The cap fixture: [`BOUND_INPUTS`] inputs of 96 streams of 4 rows each,
/// each input one block of 384 rows. Over a stream's rows in one input,
/// `pid` holds a value no other run holds, and `seq` varies per row. A
/// block holds 96 runs with 96 distinct sets, past R6's cap of 256 sets per
/// 8,192 rows (12 for 384 rows) and inside the spill's cap of one per 4
/// rows, so the spill carries `pid` run-form on every row.
fn bound_cap() -> Vec<Seeded> {
    let (streams, rows) = (96u32, 4u32);
    let inputs = (0..BOUND_INPUTS)
        .map(|i| {
            (0..streams)
                .flat_map(|s| {
                    (0..rows).map(move |k| {
                        let attrs = vec![
                            ("pid".to_string(), AttrValue::I64(i64::from(i * 1000 + s))),
                            ("seq".to_string(), AttrValue::I64(i64::from(k))),
                        ];
                        record(
                            s,
                            1_000 + i64::from(i / 3 * 3) * 100 + i64::from(k) * 10,
                            &format!("in{i} s{s} k{k}"),
                            attrs,
                        )
                    })
                })
                .collect()
        })
        .collect();
    plain(blocked(inputs, (streams * rows) as usize))
}

/// The high-flip fixture: [`BOUND_INPUTS`] inputs of 24 streams of 8 rows
/// each, each input one block. Every attribute takes few values and changes
/// inside most runs: `lvl` alternates per row, `code` changes half way
/// through a run, and `bit` is constant over the runs where `(i + s) % 5 ==
/// 0` and alternates over the rest. The gather's consistent columns rule
/// leaves every column of every block cell-form, so no cell is run-form.
fn bound_flip() -> Vec<Seeded> {
    let (streams, rows) = (24u32, 8u32);
    let inputs = (0..BOUND_INPUTS)
        .map(|i| {
            (0..streams)
                .flat_map(|s| {
                    (0..rows).map(move |k| {
                        let bit = if (i + s).is_multiple_of(5) { 1 } else { k % 2 };
                        let attrs = vec![
                            (
                                "lvl".to_string(),
                                AttrValue::Str(["a", "b"][((k + i + s) % 2) as usize].into()),
                            ),
                            ("code".to_string(), AttrValue::I64(i64::from(k / 4 + s % 3))),
                            ("bit".to_string(), AttrValue::I64(i64::from(bit))),
                        ];
                        record(
                            s,
                            1_000 + i64::from(i / 3 * 3) * 100 + i64::from(k) * 10,
                            &format!("in{i} s{s} k{k}"),
                            attrs,
                        )
                    })
                })
                .collect()
        })
        .collect();
    plain(blocked(inputs, (streams * rows) as usize))
}

/// What the bound test pins for one fixture: the spill's run-form cells,
/// the largest fragment's window charge and the most a window held at the
/// route's own budget, and the most bytes the windows charged the tracker
/// at four times that charge.
struct BoundCase {
    name: &'static str,
    fixture: fn() -> Vec<Seeded>,
    run_form_cells: u64,
    largest_fragment_bytes: u64,
    sized_peak_held_bytes: u64,
    peak_window_tracked_bytes: u64,
}

/// ADR-3853's window bound, over F11 (long runs, columns absent on odd
/// inputs), the cap fixture ([`bound_cap`], more sets per block than R6's
/// cap) and the high-flip fixture ([`bound_flip`], no cell run-form), each
/// spilled a group per input by one worker and built by one range worker.
/// A first pair at the route's own budget builds and logs its largest
/// fragment's charge; a second pair at a budget of four such fragments
/// builds over more windows than streams. In every leg [`differential`]
/// asserts that the most bytes the build's windows charged the tracker at
/// once equal the most a window counted after its load and are at most the
/// window budget plus the largest fragment's charge, and that no fragment
/// read back held more than the spill recorded for it. The run-form cells,
/// the largest charge, the first pair's window peak and the second pair's
/// tracked peak are pinned as measured. (F10 does not take part: its inputs
/// all overlap in time, so a window that splits a stream carries everything
/// it loaded, which is at least the budget, and the route refuses the carry
/// unless the two are equal.)
///
/// [`fragment_cost`]: crate::rlog::scatter_build::fragment_cost
#[tokio::test]
async fn scatter_windows_charge_at_most_the_budget_and_one_fragment() {
    let cases = [
        BoundCase {
            name: "f11",
            fixture: f11,
            run_form_cells: 17_280,
            largest_fragment_bytes: 2_174,
            sized_peak_held_bytes: 49_032,
            peak_window_tracked_bytes: 10_366,
        },
        BoundCase {
            name: "cap",
            fixture: bound_cap,
            run_form_cells: 9_216,
            largest_fragment_bytes: 1_496,
            sized_peak_held_bytes: 35_864,
            peak_window_tracked_bytes: 7_476,
        },
        BoundCase {
            name: "flip",
            fixture: bound_flip,
            run_form_cells: 0,
            largest_fragment_bytes: 2_558,
            sized_peak_held_bytes: 61_312,
            peak_window_tracked_bytes: 12_782,
        },
    ];
    for case in cases {
        let fixture = (case.fixture)();
        let base = CompactorConfig {
            level2_workers: Some(1),
            ..f10_config(&fixture).await
        };
        let streams: BTreeSet<LogStreamId> = fixture
            .iter()
            .flat_map(|s| s.input.records.iter().map(|r| r.stream_id))
            .collect();
        let tuning = scatter::RouteTuning {
            spill_workers: Some(1),
            group_memory_bytes: Some(1),
            ..scatter::RouteTuning::default()
        };
        let knobs = |tuning| Knobs {
            tuning,
            need_percent: Some(400),
            ..Knobs::default()
        };
        let name = format!("scatter-bound-{}", case.name);
        let sized = differential(&name, &fixture, &base, knobs(tuning), Expect::Scatter).await;
        let spill = sized
            .candidate
            .run
            .line("scatter spill wrote the unit's rows");
        let built = sized.candidate.run.line("scatter route built the unit");
        assert_eq!(
            log_field(&spill, "run_form_cells"),
            case.run_form_cells,
            "{name}: {spill}"
        );
        let largest = log_field(&built, "largest_fragment_bytes");
        let held = log_field(&built, "peak_held_bytes");
        assert_eq!(
            (largest, held),
            (case.largest_fragment_bytes, case.sized_peak_held_bytes),
            "{name}: {built}"
        );

        let budget = 4 * largest;
        let name = format!("{name}-small");
        let small = differential(
            &name,
            &fixture,
            &base,
            knobs(scatter::RouteTuning {
                window_budget_bytes: Some(budget),
                ..tuning
            }),
            Expect::Scatter,
        )
        .await;
        let built = small.candidate.run.line("scatter route built the unit");
        assert!(
            log_field(&built, "windows") > streams.len() as u64,
            "{name}: the budget splits no stream: {built}"
        );
        let tracked = log_field(&built, "peak_window_tracked_bytes");
        assert!(tracked <= budget + largest, "{name}: {built}");
        assert_eq!(tracked, case.peak_window_tracked_bytes, "{name}: {built}");
    }
}

/// The four unit CPU budget fields of a route line, each of which the line
/// carries exactly once: `cpu_budget_cores`, `cpu_peak_running`,
/// `cpu_wait_ns` and `cpu_busy_ns`.
fn cpu_fields(line: &str) -> [u64; 4] {
    [
        "cpu_budget_cores",
        "cpu_peak_running",
        "cpu_wait_ns",
        "cpu_busy_ns",
    ]
    .map(|name| log_field_once(line, name))
}

/// The encode's bloom staging counts of a route line, after checking that
/// the line carries each of them, each encode section and bloom stage field
/// and `spill_carry_inputs` exactly once, that the sections ran and lie
/// inside the encode tasks' time, and that the stages add to the bloom
/// section.
fn encode_fields(line: &str) -> [u64; 6] {
    let section_sum: u64 = ENCODE_SECTION_FIELDS
        .map(|field| log_field_once(line, field))
        .iter()
        .sum();
    let encode_ns = log_field_once(line, "encode_ns");
    assert!(
        section_sum > 0 && section_sum <= encode_ns,
        "{section_sum} ns of sections in {encode_ns} ns: {line}"
    );
    assert_eq!(
        BLOOM_STAGE_FIELDS
            .map(|field| log_field_once(line, field))
            .iter()
            .sum::<u64>(),
        log_field_once(line, "encode_sections_bloom_ns"),
        "{line}"
    );
    log_field_once(line, "spill_carry_inputs");
    BLOOM_STAGING_FIELDS.map(|field| log_field_once(line, field))
}

/// F2 built by the route on a unit share of 3 cores with no CPU budget,
/// then under [`CompactorConfig::rlog_unit_cpu_budget`] on shares of 3 cores
/// and of 1: the three legs leave the same objects, byte for byte. The
/// route's line carries the four budget fields once each, all 0 with no
/// budget, and with one the share as `cpu_budget_cores`, a peak at or under
/// it (exactly 1 on a share of 1) and the time its steps ran. Each leg's
/// line also carries the encode section and bloom staging fields once each,
/// and the staging counts are the same in the three legs.
#[tokio::test]
async fn f2_scatter_under_a_unit_cpu_budget_publishes_the_same_bytes_and_logs_its_figures() {
    let fixture = f2();
    let route = CompactorConfig {
        rlog_scatter_route: true,
        ..f2_config(&fixture).await
    };
    assert!(!route.rlog_unit_cpu_budget, "the budget is off by default");
    let budgeted = CompactorConfig {
        rlog_unit_cpu_budget: true,
        ..route.clone()
    };
    let on = |cores: usize| Knobs {
        cores: Some(cores),
        ..Knobs::default()
    };
    let built = |leg: &Leg| {
        assert_eq!(leg.run.report.scatter_rows, unit_rows(&fixture));
        leg.run.line("scatter route built the unit")
    };

    let off = leg(&fixture, &route, fresh_scratch("scatter-cpu-off"), on(3)).await;
    let line = built(&off);
    assert_eq!(cpu_fields(&line), [0, 0, 0, 0], "{line}");
    let staging = encode_fields(&line);
    assert!(staging[0] > 0, "the encodes staged bloom keys: {line}");
    let reference = snapshot(&off.store).await;
    assert!(reference.len() > fixture.len(), "the unit was published");

    for cores in [3usize, 1] {
        let name = format!("scatter-cpu-on-{cores}");
        let leg = leg(&fixture, &budgeted, fresh_scratch(&name), on(cores)).await;
        let line = built(&leg);
        let [budget, peak, _wait_ns, busy_ns] = cpu_fields(&line);
        assert_eq!(budget, cores as u64, "{name}: {line}");
        assert!((1..=budget).contains(&peak), "{name}: {line}");
        if cores == 1 {
            assert_eq!(peak, 1, "{name}: {line}");
        }
        assert!(busy_ns > 0, "{name}: {line}");
        assert_eq!(encode_fields(&line), staging, "{name}: {line}");
        println!(
            "{name}: budget {budget}, peak {peak}, {} objects",
            reference.len()
        );
        let objects = snapshot(&leg.store).await;
        assert_eq!(
            objects.keys().collect::<Vec<_>>(),
            reference.keys().collect::<Vec<_>>(),
            "{name}: the same keys"
        );
        for (key, bytes) in &reference {
            assert!(objects.get(key) == Some(bytes), "{name}: {key} differs");
        }
    }
}

/// The route line's `scratch_punch` (whether it is `release`; the only other
/// value accepted is `off`), `scratch_punch_calls` and `scratch_punch_bytes`,
/// each of which the line carries exactly once.
fn punch_fields(line: &str) -> (bool, u64, u64) {
    let times = line.matches(" scratch_punch=").count();
    assert_eq!(times, 1, "scratch_punch appears {times} times in {line}");
    let on = line.contains(" scratch_punch=\"release\" ");
    assert!(on || line.contains(" scratch_punch=\"off\" "), "{line}");
    (
        on,
        log_field_once(line, "scratch_punch_calls"),
        log_field_once(line, "scratch_punch_bytes"),
    )
}

/// Issue #5385: F2 built by the route with the unit CPU budget off and on,
/// each with [`CompactorConfig::rlog_scatter_scratch_punch`] at its default
/// and at the value the default does not resolve to, all cut into ranges of
/// [`RANGE_QUANTUM`] records so a worker's extent holds several ranges. A
/// line that says `release` counts, on Linux, the holes punched and their
/// bytes; one that says `off` reads 0 for both. Every line's
/// `scratch_allocated_peak_bytes` is the bytes the spill wrote: nothing is
/// released before the spill's last write. All legs spill the same bytes and
/// publish the same objects.
///
/// Issue #5488: after each leg the process figures hold that unit's: no
/// scratch allocated, the line's punch calls, the spilled bytes as the peak
/// and the line's need as the reservation, and permit waits only under the
/// budget. The clock moves 1 ms at every read, so the line's byte-seconds
/// are above 0.
#[tokio::test]
async fn f2_scatter_under_the_cpu_budget_punches_no_scratch_and_publishes_the_same_bytes() {
    #[derive(Default)]
    struct Ticking(std::sync::atomic::AtomicU64);
    impl ravel_cpu_gate::MonotonicClock for Ticking {
        fn now_nanos(&self) -> u64 {
            self.0
                .fetch_add(1_000_000, std::sync::atomic::Ordering::SeqCst)
        }
    }
    let fixture = f2();
    let base = CompactorConfig {
        rlog_scatter_route: true,
        rlog_range_records: RANGE_QUANTUM,
        ..f2_config(&fixture).await
    };
    let mut first = None;
    for (name, budget, setting, punches) in [
        ("scatter-auto", false, ScratchPunch::Auto, true),
        ("scatter-budget-auto", true, ScratchPunch::Auto, false),
        ("scatter-off", false, ScratchPunch::Off, false),
        ("scatter-budget-release", true, ScratchPunch::Release, true),
    ] {
        let config = CompactorConfig {
            rlog_unit_cpu_budget: budget,
            rlog_scatter_scratch_punch: setting,
            ..base.clone()
        };
        let knobs = Knobs {
            cores: Some(3),
            ..Knobs::default()
        };
        let (impact, _impact) =
            crate::unit_impact::UnitImpact::scoped(Arc::new(Ticking::default()));
        let leg = leg(&fixture, &config, fresh_scratch(name), knobs).await;
        assert_eq!(leg.run.report.scatter_rows, unit_rows(&fixture), "{name}");
        let line = leg.run.line("scatter route built the unit");
        let spill = leg.run.line("scatter spill wrote the unit's rows");
        let spilled = log_field(&spill, "scratch_bytes");
        let fields = punch_fields(&line);
        let figures = impact.snapshot();
        assert_eq!(
            (
                figures.scratch_allocated_bytes,
                figures.scratch_punch_calls,
                figures.scratch_peak_bytes,
                figures.scratch_reserved_bytes,
            ),
            (0, fields.1, spilled, log_field(&line, "scratch_need_bytes")),
            "{name}: {line}"
        );
        assert_eq!(figures.cpu_permit_wait.count() > 0, budget, "{name}");
        let held: f64 = line
            .split(" scratch_allocated_byte_seconds=")
            .nth(1)
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|value| value.parse().ok())
            .expect("scratch_allocated_byte_seconds");
        assert!(held > 0.0, "{name}: {line}");
        println!("{name}: {fields:?} of {spilled}");
        if punches && cfg!(target_os = "linux") {
            let (chosen, calls, bytes) = fields;
            assert!(chosen && calls > 0, "{name}: {fields:?}");
            assert!((calls..=spilled).contains(&bytes), "{name}: {fields:?}");
        } else {
            assert_eq!(fields, (punches, 0, 0), "{name}");
        }
        assert!(spilled > 0, "{name}");
        assert_eq!(
            log_field_once(&line, "scratch_allocated_peak_bytes"),
            spilled,
            "{name}: {line}"
        );
        let objects = snapshot(&leg.store).await;
        let (same_spill, reference) = first.get_or_insert_with(|| (spilled, objects.clone()));
        assert_eq!(spilled, *same_spill, "{name}");
        assert!(reference.len() > fixture.len(), "the unit was published");
        assert!(objects == *reference, "{name}: the objects differ");
    }
}

/// Issue #5350: F9 built by the route on a CPU share of 3 of 8 usable cores
/// of 4 physical ones, three times, each on a fresh store and scratch
/// directory: with [`CompactorConfig::rlog_unit_cpu_low_priority`] off, on
/// with the low-priority seam giving a pool of 8 stated nice 19, and on with
/// the seam giving no pool. F9's ceiling holds 13 spill workers at scale 1
/// (`f9_scatter_sizes_its_workers_under_the_ceiling`), so the cap of 5 the
/// mode derives here is reachable. The unit is planned alone on the share's
/// 3 cores, under an admission limit of 1 ms its estimate does not fit, a
/// clock that never passes the lifetime and a resident ceiling a one-unit
/// grant keeps. Its reason is `share_route` here, a unit that does not fit
/// the limit on the share and can take the route; a change to how admission
/// prices it can plan it `share` instead, which holds it on the same 3
/// cores and is a unit the mode takes too, so either is accepted. The three
/// legs leave the same
/// objects, byte for byte. The route's line carries `cpu_low_priority` and
/// `cpu_sched_policy` once each: `true` and `nice19` only in the leg on the
/// pool, with the permits (8) as `cpu_idle_cores`, an idle peak from 1 to 8,
/// the steps' time as idle busy time, the share figures 0, 5 spill workers
/// bound by `physical_cores`, and a CPU source asked 0 times; `false` and
/// `none` in the other two, with 3 spill workers bound by `cores`. Under the
/// default [`ScratchPunch::Auto`] the line says `scratch_punch` `off` in the
/// leg on the pool, with 0 punches, and `release` in the other two, the one
/// with the setting on and no pool included (issue #5417).
#[tokio::test]
async fn f9_scatter_on_the_low_priority_pool_publishes_the_same_bytes_and_logs_its_fields() {
    type Pool = crate::unit_cpu::MaintainCpuPool;

    /// One leg: the store it published to, the route's built line, and how
    /// often the low-priority seam was asked.
    async fn run(
        fixture: &[Seeded],
        base: &CompactorConfig,
        name: &str,
        low_priority: bool,
        pool: Option<Arc<Pool>>,
    ) -> (MemoryStore, String, u64) {
        let dir = fresh_scratch(name);
        let ledger = RequestLedger::new();
        let activity = Arc::new(crate::cpu_share::IngestActivity::new(Arc::new(
            FixedClock::new(sealed_now_ns()),
        )));
        let pacing = crate::compact::UnitPacing::new(Arc::new(FixedClock::new(sealed_now_ns())))
            .with_admission(0.001 / 3_600.0, Some(8))
            .with_cpu_share(crate::cpu_share::CpuSharePolicy::new(
                // 3 of 8 cores.
                0.375,
                crate::cpu_share::DEFAULT_INGEST_IDLE,
                activity,
            ));
        let config = CompactorConfig {
            rlog_unit_cpu_low_priority: low_priority,
            scratch_dir: Some(dir.clone()),
            unit_pacing: Some(Arc::new(pacing)),
            request_ledger: Some(ledger.clone()),
            merge_memory_tracker: Some(MergeMemoryTracker::new()),
            ..base.clone()
        };
        let store = MemoryStore::new();
        seed_fixture(&store, fixture).await;
        let (seam, _scope) = Pool::scoped_low_priority(pool);
        USABLE_CORES_OVERRIDE.with(|c| c.set(Some(8)));
        crate::unit_cpu::PHYSICAL_CORES_OVERRIDE.with(|c| c.set(Some(Some(4))));
        let (outcome, log) = compact_captured(&store, &config, false).await;
        crate::unit_cpu::PHYSICAL_CORES_OVERRIDE.with(|c| c.set(None));
        USABLE_CORES_OVERRIDE.with(|c| c.set(None));
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            matches!(
                outcome,
                Ok(CompactionOutcome::Compacted {
                    publish: crate::PublishOutcome::Published,
                    ..
                })
            ),
            "{name}: {outcome:?}\n{log}"
        );
        let run = Run {
            report: ledger.report(),
            tracker: MergeMemoryTracker::new(),
            log,
        };
        let plan = run.line("compaction unit planned under a CPU share");
        assert!(
            plan.contains("cpu_share_reason=\"share_route\"")
                || plan.contains("cpu_share_reason=\"share\""),
            "{name}: {plan}"
        );
        assert_eq!(
            (
                log_field(&plan, "cpu_share_cores"),
                log_field(&plan, "usable_cores"),
                log_field(&plan, "unit_concurrency"),
            ),
            (3, 8, 1),
            "{name}: {plan}"
        );
        assert_eq!(run.report.scatter_rows, unit_rows(fixture), "{name}");
        let built = run.line("scatter route built the unit");
        println!(
            "{name}: {}",
            plan.split_whitespace()
                .find(|f| f.starts_with("cpu_share_reason="))
                .unwrap_or("no reason")
        );
        (store, built, seam.asked())
    }

    /// The line's `cpu_low_priority` and `cpu_sched_policy`, each of which
    /// it must carry exactly once.
    fn mode_fields(line: &str) -> (bool, String) {
        for name in ["cpu_low_priority", "cpu_sched_policy"] {
            let times = line.matches(&format!(" {name}=")).count();
            assert_eq!(times, 1, "{name} appears {times} times in {line}");
        }
        let value = |name: &str| {
            line.split(&format!(" {name}="))
                .nth(1)
                .and_then(|rest| rest.split_whitespace().next())
                .unwrap_or_default()
                .trim_matches('"')
                .to_string()
        };
        (
            value("cpu_low_priority") == "true",
            value("cpu_sched_policy"),
        )
    }

    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let source = crate::unit_cpu::FakeCpuSource::reporting(0);
    let (_process, _own_process) = crate::unit_cpu::ProcessCpu::scoped_with_source(Arc::clone(
        &source,
    )
        as Arc<dyn crate::unit_cpu::CpuSource>);
    let fixture = f9();
    let ceiling = two_level_ceiling(&fixture, 12, 1).await;
    let base = CompactorConfig {
        rlog_l1_part_memory_target_bytes: Some(ceiling / 8 - 64),
        rlog_max_l1_part_bytes: Some(ceiling),
        rlog_range_records: RANGE_QUANTUM,
        rlog_scatter_route: true,
        rlog_scatter_scratch_need_percent: 400,
        merge_cursor_budget_bytes: ceiling,
        ..two_level_config(ceiling, TWO_LEVEL_RUN_TARGET, None)
    };
    let same_objects =
        |name: &str, reference: &BTreeMap<String, Bytes>, objects: &BTreeMap<String, Bytes>| {
            assert_eq!(
                objects.keys().collect::<Vec<_>>(),
                reference.keys().collect::<Vec<_>>(),
                "{name}: the same keys"
            );
            for (key, bytes) in reference {
                assert!(objects.get(key) == Some(bytes), "{name}: {key} differs");
            }
        };

    let name = "scatter-f9-low-priority-off";
    let nice19 = Pool::start_reporting(8, crate::unit_cpu::PoolPriority::Nice19).expect("pool");
    let (store, line, asked) = run(&fixture, &base, name, false, Some(Arc::clone(&nice19))).await;
    let reference = snapshot(&store).await;
    assert!(reference.len() > fixture.len(), "the unit was published");
    assert_eq!(
        mode_fields(&line),
        (false, "none".to_string()),
        "{name}: {line}"
    );
    assert_eq!(cpu_fields(&line), [0, 0, 0, 0], "{name}: {line}");
    assert_eq!(cpu_idle_fields(&line), [0, 0, 0], "{name}: {line}");
    assert_eq!(log_field_once(&line, "spill_workers"), 3, "{name}: {line}");
    assert!(
        line.contains("spill_worker_bound=\"cores\""),
        "{name}: {line}"
    );
    assert_eq!(asked, 0, "{name}: the seam was asked");
    assert!(punch_fields(&line).0, "{name}: {line}");

    let name = "scatter-f9-low-priority-nice19";
    let (store, line, asked) = run(&fixture, &base, name, true, Some(nice19)).await;
    same_objects(name, &reference, &snapshot(&store).await);
    assert_eq!(
        mode_fields(&line),
        (true, "nice19".to_string()),
        "{name}: {line}"
    );
    let [budget, peak, _wait_ns, busy_ns] = cpu_fields(&line);
    assert_eq!((budget, peak, busy_ns), (0, 0, 0), "{name}: {line}");
    let [idle_cores, idle_peak, idle_busy_ns] = cpu_idle_fields(&line);
    assert_eq!(idle_cores, 8, "{name}: {line}");
    assert!((1..=8).contains(&idle_peak), "{name}: {line}");
    assert!(idle_busy_ns > 0, "{name}: {line}");
    let [oncpu_ns, idle_oncpu_ns] = cpu_oncpu_fields(&line);
    assert_eq!(oncpu_ns, 0, "{name}: {line}");
    if cfg!(target_os = "linux") {
        assert!(idle_oncpu_ns > 0, "{name}: {line}");
    }
    assert_eq!(log_field_once(&line, "spill_workers"), 5, "{name}: {line}");
    assert!(
        line.contains("spill_worker_bound=\"physical_cores\""),
        "{name}: {line}"
    );
    assert_eq!(asked, 1, "{name}");
    assert_eq!(source.asked(), 0, "{name}: the CPU source was asked");
    assert_eq!(punch_fields(&line), (false, 0, 0), "{name}: {line}");

    let name = "scatter-f9-low-priority-no-pool";
    let (store, line, asked) = run(&fixture, &base, name, true, None).await;
    same_objects(name, &reference, &snapshot(&store).await);
    assert_eq!(
        mode_fields(&line),
        (false, "none".to_string()),
        "{name}: {line}"
    );
    assert_eq!(cpu_idle_fields(&line), [0, 0, 0], "{name}: {line}");
    assert_eq!(log_field_once(&line, "spill_workers"), 3, "{name}: {line}");
    assert!(
        line.contains("spill_worker_bound=\"cores\""),
        "{name}: {line}"
    );
    assert_eq!(asked, 1, "{name}");
    assert!(punch_fields(&line).0, "{name}: {line}");
    println!(
        "{} objects the same in the three legs; {idle_peak} of 8 permits at once on the pool",
        reference.len()
    );
}

/// The two on-CPU fields of a route line, each of which the line carries
/// exactly once: `cpu_busy_oncpu_ns` and `cpu_idle_busy_oncpu_ns`.
fn cpu_oncpu_fields(line: &str) -> [u64; 2] {
    ["cpu_busy_oncpu_ns", "cpu_idle_busy_oncpu_ns"].map(|name| log_field_once(line, name))
}

/// Issue #5202: F2 built by the route on a unit share of 2 of 8 cores with
/// 4 spill workers, under the budget and
/// [`CompactorConfig::rlog_unit_cpu_idle_cores`], so through the route's own
/// `UnitCpu::for_unit_with_idle`, on a process whose CPU source the test
/// sets. With the source measuring the cores busy, the route asks it and no
/// step runs on the idle tier: the line's idle peak, idle wall time and idle
/// on-CPU time are 0, beside 6 idle cores. With it measuring 6 idle cores,
/// steps run there. With no budget the two on-CPU fields are 0. The line
/// carries `cpu_busy_oncpu_ns` and `cpu_idle_busy_oncpu_ns` once each; on
/// Linux each tier that ran steps reports on-CPU time above 0 and no more
/// than its wall time plus 1 ms of skew between the thread CPU clock and
/// the monotonic clock. The three legs leave the same objects.
#[tokio::test]
async fn f2_scatter_idle_tier_follows_the_measured_cpu_and_logs_on_cpu_time() {
    let source = crate::unit_cpu::FakeCpuSource::reporting(0);
    let (process, _own_process) = crate::unit_cpu::ProcessCpu::scoped_with_source(Arc::clone(
        &source,
    )
        as Arc<dyn crate::unit_cpu::CpuSource>);
    let fixture = f2();
    let route = CompactorConfig {
        rlog_scatter_route: true,
        unit_concurrency: 4,
        ..f2_config(&fixture).await
    };
    let knobs = || Knobs {
        cores: Some(8),
        tuning: scatter::RouteTuning {
            spill_workers: Some(4),
            ..scatter::RouteTuning::default()
        },
        ..Knobs::default()
    };
    let built = |leg: &Leg| {
        assert_eq!(leg.run.report.scatter_rows, unit_rows(&fixture));
        leg.run.line("scatter route built the unit")
    };

    let off = leg(
        &fixture,
        &route,
        fresh_scratch("scatter-oncpu-off"),
        knobs(),
    )
    .await;
    let line = built(&off);
    assert_eq!(cpu_oncpu_fields(&line), [0, 0], "{line}");
    let reference = snapshot(&off.store).await;
    assert!(reference.len() > fixture.len(), "the unit was published");
    let same_objects = |name: &str, objects: &BTreeMap<String, Bytes>| {
        assert_eq!(
            objects.keys().collect::<Vec<_>>(),
            reference.keys().collect::<Vec<_>>(),
            "{name}: the same keys"
        );
        for (key, bytes) in &reference {
            assert!(objects.get(key) == Some(bytes), "{name}: {key} differs");
        }
    };
    // Each tier that ran steps spent some of its wall time on a CPU, up to
    // the skew between the two clocks.
    let on_cpu_within_wall = |name: &str, line: &str, oncpu: u64, wall: u64| {
        assert!(oncpu <= wall + 1_000_000, "{name}: {line}");
        if cfg!(target_os = "linux") {
            assert!(oncpu > 0, "{name}: {line}");
        }
    };

    let on_idle = CompactorConfig {
        rlog_unit_cpu_budget: true,
        rlog_unit_cpu_idle_cores: true,
        ..route.clone()
    };
    let name = "scatter-oncpu-measured-busy";
    let busy = leg(&fixture, &on_idle, fresh_scratch(name), knobs()).await;
    let line = built(&busy);
    let [budget, peak, _wait_ns, busy_ns] = cpu_fields(&line);
    assert_eq!((budget, peak), (2, 2), "{name}: {line}");
    assert_eq!(cpu_idle_fields(&line), [6, 0, 0], "{name}: {line}");
    let [oncpu_ns, idle_oncpu_ns] = cpu_oncpu_fields(&line);
    on_cpu_within_wall(name, &line, oncpu_ns, busy_ns);
    assert_eq!(idle_oncpu_ns, 0, "{name}: {line}");
    assert!(
        source.asked() > 0,
        "{name}: the route never asked the source"
    );
    assert_eq!(process.snapshot().idle_peak_running, 0, "{name}");
    same_objects(name, &snapshot(&busy.store).await);

    source.set(6000);
    let name = "scatter-oncpu-measured-idle";
    let idle = leg(&fixture, &on_idle, fresh_scratch(name), knobs()).await;
    let line = built(&idle);
    let [budget, peak, _wait_ns, busy_ns] = cpu_fields(&line);
    assert_eq!((budget, peak), (2, 2), "{name}: {line}");
    let [idle_cores, idle_peak, idle_busy_ns] = cpu_idle_fields(&line);
    assert_eq!(idle_cores, 6, "{name}: {line}");
    assert!((1..=6).contains(&idle_peak), "{name}: {line}");
    let [oncpu_ns, idle_oncpu_ns] = cpu_oncpu_fields(&line);
    on_cpu_within_wall(name, &line, oncpu_ns, busy_ns);
    on_cpu_within_wall(name, &line, idle_oncpu_ns, idle_busy_ns);
    same_objects(name, &snapshot(&idle.store).await);
    println!(
        "{name}: share {busy_ns} ns wall, {oncpu_ns} ns on-CPU; idle {idle_busy_ns} ns wall, \
         {idle_oncpu_ns} ns on-CPU"
    );
}

/// The three idle tier fields of a route line, each of which the line
/// carries exactly once: `cpu_idle_cores`, `cpu_idle_peak_running` and
/// `cpu_idle_busy_ns`.
fn cpu_idle_fields(line: &str) -> [u64; 3] {
    [
        "cpu_idle_cores",
        "cpu_idle_peak_running",
        "cpu_idle_busy_ns",
    ]
    .map(|name| log_field_once(line, name))
}

/// F2 built by the route on a unit share of 2 of 8 cores (four units at
/// once), with 4 spill workers: with no CPU budget, under the budget alone,
/// and under the budget with
/// [`CompactorConfig::rlog_unit_cpu_idle_cores`], and with that setting and
/// no budget. The four legs leave the same objects, byte for byte. The
/// route's line carries the three idle fields once each: all 0 in the legs
/// with the setting or the budget off, and in the leg with both on 6 idle
/// cores (the 8 usable less the share of 2, the most the unit could hold),
/// a peak from 1 to 6 and the time steps ran under idle permits, beside a
/// share of 2 whose peak is 2. The legs count on a process of their own,
/// where the unit is alone: its permits of both tiers peak at 8 at most,
/// and every idle step started with fewer than 8 held.
#[tokio::test]
async fn f2_scatter_on_idle_cores_publishes_the_same_bytes_and_logs_its_figures() {
    let (process, _own_process) = crate::unit_cpu::ProcessCpu::scoped();
    let fixture = f2();
    let route = CompactorConfig {
        rlog_scatter_route: true,
        unit_concurrency: 4,
        ..f2_config(&fixture).await
    };
    assert!(
        !route.rlog_unit_cpu_idle_cores,
        "idle cores are off by default"
    );
    let knobs = || Knobs {
        cores: Some(8),
        tuning: scatter::RouteTuning {
            spill_workers: Some(4),
            ..scatter::RouteTuning::default()
        },
        ..Knobs::default()
    };
    let built = |leg: &Leg| {
        assert_eq!(leg.run.report.scatter_rows, unit_rows(&fixture));
        leg.run.line("scatter route built the unit")
    };

    let off = leg(&fixture, &route, fresh_scratch("scatter-idle-off"), knobs()).await;
    let line = built(&off);
    assert_eq!(cpu_fields(&line), [0, 0, 0, 0], "{line}");
    assert_eq!(cpu_idle_fields(&line), [0, 0, 0], "{line}");
    let reference = snapshot(&off.store).await;
    assert!(reference.len() > fixture.len(), "the unit was published");
    let same_objects = |name: &str, objects: &BTreeMap<String, Bytes>| {
        assert_eq!(
            objects.keys().collect::<Vec<_>>(),
            reference.keys().collect::<Vec<_>>(),
            "{name}: the same keys"
        );
        for (key, bytes) in &reference {
            assert!(objects.get(key) == Some(bytes), "{name}: {key} differs");
        }
    };

    let idle_alone = CompactorConfig {
        rlog_unit_cpu_idle_cores: true,
        ..route.clone()
    };
    let name = "scatter-idle-without-budget";
    let alone = leg(&fixture, &idle_alone, fresh_scratch(name), knobs()).await;
    let line = built(&alone);
    assert_eq!(cpu_fields(&line), [0, 0, 0, 0], "{name}: {line}");
    assert_eq!(cpu_idle_fields(&line), [0, 0, 0], "{name}: {line}");
    same_objects(name, &snapshot(&alone.store).await);

    let budgeted = CompactorConfig {
        rlog_unit_cpu_budget: true,
        ..route.clone()
    };
    let name = "scatter-idle-budget-alone";
    let share_only = leg(&fixture, &budgeted, fresh_scratch(name), knobs()).await;
    let line = built(&share_only);
    let [budget, peak, _wait_ns, busy_ns] = cpu_fields(&line);
    assert_eq!((budget, peak), (2, 2), "{name}: {line}");
    assert!(busy_ns > 0, "{name}: {line}");
    assert_eq!(cpu_idle_fields(&line), [0, 0, 0], "{name}: {line}");
    same_objects(name, &snapshot(&share_only.store).await);

    let on_idle = CompactorConfig {
        rlog_unit_cpu_idle_cores: true,
        ..budgeted.clone()
    };
    let before = process.snapshot();
    assert!(
        (1..=2).contains(&before.peak_running),
        "the budgeted leg ran on its share: {before:?}"
    );
    assert_eq!(
        (before.idle_peak_running, before.idle_start_peak),
        (0, 0),
        "no leg so far has an idle tier: {before:?}"
    );
    let name = "scatter-idle-on";
    let idle = leg(&fixture, &on_idle, fresh_scratch(name), knobs()).await;
    let line = built(&idle);
    let [budget, peak, _wait_ns, busy_ns] = cpu_fields(&line);
    assert_eq!((budget, peak), (2, 2), "{name}: {line}");
    assert!(busy_ns > 0, "{name}: {line}");
    let [idle_cores, idle_peak, idle_busy_ns] = cpu_idle_fields(&line);
    assert_eq!(idle_cores, 6, "{name}: {line}");
    assert!((1..=6).contains(&idle_peak), "{name}: {line}");
    assert!(idle_busy_ns > 0, "{name}: {line}");
    same_objects(name, &snapshot(&idle.store).await);
    let counted = process.snapshot();
    // The unit is alone on its process. An idle step starts with both
    // share permits held, so as the third at least, and below 8.
    assert!(
        (idle_peak..=6).contains(&(counted.idle_peak_running as u64)),
        "{name}: {counted:?} beside {line}"
    );
    assert!(
        (3..=8).contains(&counted.idle_start_peak),
        "{name}: {counted:?}"
    );
    assert!(
        (counted.idle_start_peak..=8).contains(&counted.peak_running),
        "{name}: {counted:?}"
    );
    assert_eq!((counted.running, counted.idle_running), (0, 0), "{name}");
    println!(
        "{name}: share {budget} peak {peak}, idle {idle_cores} peak {idle_peak}, process \
         {counted:?}, {} objects",
        reference.len()
    );
}

/// 64 inputs that each carry one row of every one of 1,024 streams, in blocks
/// of 128: exactly the visits at which a unit's stream pass leaves its task.
fn plan_threshold_fixture() -> Vec<Seeded> {
    let inputs = (0..64u32)
        .map(|i| {
            (0..1_024u32)
                .map(|s| {
                    record(
                        s,
                        1_000 + i64::from(i),
                        &format!("in{i} s{s}"),
                        vec![("k".to_string(), AttrValue::I64(i64::from(i)))],
                    )
                })
                .collect()
        })
        .collect();
    plain(blocked(inputs, 128))
}

/// Compacts the L0 objects `seeded` on a share of 3 of 8 cores under
/// `ceiling`, planning off the unit's task from `min_visits` visits on, or
/// from the production threshold. Asserts the scatter route published the unit
/// from a cursor plan of `workers` threads, and returns every object the
/// store then holds.
async fn planned_on_the_share(
    name: &str,
    seeded: &BTreeMap<String, Bytes>,
    ceiling: u64,
    min_visits: Option<usize>,
    unit_cpu_budget: bool,
    workers: u64,
) -> BTreeMap<String, Bytes> {
    use super::super::super::plan_streams::{OFFLOAD_MIN_VISITS, OFFLOAD_MIN_VISITS_OVERRIDE};

    let (_process, _own_process) = crate::unit_cpu::ProcessCpu::scoped();
    let clock = FixedClock::new(sealed_now_ns());
    let activity = crate::cpu_share::IngestActivity::new(Arc::new(clock.clone()));
    let pacing = crate::compact::UnitPacing::new(Arc::new(clock))
        .with_admission(0.001 / 3_600.0, Some(8))
        .with_cpu_share(crate::cpu_share::CpuSharePolicy::new(
            0.375,
            crate::cpu_share::DEFAULT_INGEST_IDLE,
            Arc::new(activity),
        ));
    let dir = fresh_scratch(name);
    let config = CompactorConfig {
        rlog_l1_part_memory_target_bytes: Some(ceiling / 4),
        rlog_max_l1_part_bytes: Some(ceiling),
        rlog_scatter_route: true,
        rlog_scatter_scratch_need_percent: 400,
        rlog_unit_cpu_budget: unit_cpu_budget,
        merge_cursor_budget_bytes: ceiling,
        unit_pacing: Some(Arc::new(pacing)),
        ..two_level_config(ceiling, TWO_LEVEL_RUN_TARGET, Some(dir.clone()))
    };
    let store = MemoryStore::new();
    for (key, bytes) in seeded {
        store
            .put(key, bytes.clone(), PutOptions::default())
            .await
            .expect("put");
    }
    USABLE_CORES_OVERRIDE.with(|c| c.set(Some(8)));
    OFFLOAD_MIN_VISITS_OVERRIDE.with(|o| o.set(min_visits));
    let (outcome, run) = compact_logged(&store, &config).await;
    OFFLOAD_MIN_VISITS_OVERRIDE.with(|o| o.set(None));
    USABLE_CORES_OVERRIDE.with(|c| c.set(None));
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        matches!(
            outcome,
            Ok(CompactionOutcome::Compacted {
                publish: crate::PublishOutcome::Published,
                ..
            })
        ),
        "{name}: {outcome:?}\n{}",
        run.log
    );
    let share = run.line("compaction unit planned under a CPU share");
    assert_eq!(log_field(&share, "cpu_share_cores"), 3, "{share}");
    let mode = run.mode_line();
    assert!(mode.contains("mode=\"cursor\""), "{mode}");
    assert_eq!(mode.matches(" plan_stream_workers=").count(), 1, "{mode}");
    assert_eq!(log_field(&mode, "plan_stream_workers"), workers, "{mode}");
    assert_eq!(run.report.scatter_rows, OFFLOAD_MIN_VISITS as u64, "{name}");
    snapshot(&store).await
}

/// Issue #5418, through `compact_bucket`: a unit on a share of 3 of 8 cores,
/// whose 65,536 visits are the production threshold, plans its streams on 3
/// threads, with the unit CPU budget and without it. With the threshold out of
/// reach it plans them on one. The scatter route builds the unit each time,
/// and the three stores hold the same objects, byte for byte. The read mode
/// line carries the thread count. The legs run on a thread each, since the
/// overrides they set are the thread's.
#[test]
fn a_unit_planned_on_its_share_publishes_the_same_bytes_as_one_planned_in_sequence() {
    fn run<F: Future>(leg: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(leg)
    }

    let _serial = crate::test_serial::COUNTER_SERIAL.blocking_lock();
    let fixture = plan_threshold_fixture();
    let (seeded, ceiling) = run(async {
        let store = MemoryStore::new();
        let keys = seed_fixture(&store, &fixture).await;
        let (plan, _) = plan_for(&store, &keys, &CompactorConfig::default()).await;
        // Half of what the cheapest stream's pass holds, so no pass fits.
        let ceiling = plan.estimates.iter().min().expect("streams") / 2;
        (snapshot(&store).await, ceiling)
    });
    let seeded = &seeded;
    let [sequential, off_task, budgeted] = std::thread::scope(|threads| {
        [
            ("plan-sequential", Some(usize::MAX), false, 1),
            ("plan-off-task", None, false, 3),
            ("plan-off-task-budget", None, true, 3),
        ]
        .map(|(name, min_visits, budget, workers)| {
            threads.spawn(move || {
                run(planned_on_the_share(
                    name, seeded, ceiling, min_visits, budget, workers,
                ))
            })
        })
        .map(|leg| leg.join().expect("the leg published"))
    });
    assert!(sequential.len() > seeded.len() + 1, "parts and a record");
    for (name, objects) in [("off the task", off_task), ("budgeted", budgeted)] {
        assert_eq!(
            objects.keys().collect::<Vec<_>>(),
            sequential.keys().collect::<Vec<_>>(),
            "{name}"
        );
        for (key, bytes) in &sequential {
            assert!(objects.get(key) == Some(bytes), "{name}: {key} differs");
        }
    }
}

/// A ceiling every widened fixture plans resident under, with room for the
/// route's workers.
const RESIDENT_CEILING: u64 = 64 << 20;

/// `base` under `ceiling` with the route's switch on and
/// `rlog_scatter_min_unit_rows` at `min_rows`.
fn widened(base: &CompactorConfig, ceiling: u64, min_rows: Option<u64>) -> CompactorConfig {
    CompactorConfig {
        merge_resident_ceiling_bytes: Some(ceiling),
        rlog_scatter_route: true,
        rlog_scatter_min_unit_rows: min_rows,
        ..base.clone()
    }
}

/// The plan of `fixture` under `config`.
async fn plan_of(fixture: &[Seeded], config: &CompactorConfig) -> MergePlan {
    let store = MemoryStore::new();
    let keys = seed_fixture(&store, fixture).await;
    plan_for(&store, &keys, config).await.0
}

/// A leg's scatter rows, fallback rows, fallback reason and level-1 groups.
fn route_figures(run: &Run) -> (u64, u64, Option<&'static str>, u64) {
    let r = &run.report;
    (
        r.scatter_rows,
        r.fallback_rows,
        r.fallback_reason,
        r.level1_groups,
    )
}

/// Asserts a leg's read mode line names `mode`, the plan's `ceiling` and
/// `scatter_widened` at `widened`.
fn assert_mode_line(name: &str, run: &Run, mode: MergeReadMode, ceiling: u64, widened: bool) {
    let line = run.mode_line();
    assert!(
        line.contains(&format!(" mode={:?} ", mode.name())),
        "{name}: {line}"
    );
    assert!(
        line.contains(&format!(" scatter_widened={widened}")),
        "{name}: {line}"
    );
    assert_eq!(log_field(&line, "ceiling_bytes"), ceiling, "{name}: {line}");
}

/// Compacts `fixture` under `base` and `ceiling`, where its plan is `mode`,
/// with the knob `None` and then `Some(1)`. The first leg is the single-level
/// merge and never reaches the route; the route builds the second whole,
/// under the configured ceiling, and both stores hold the same objects.
async fn widened_pair(
    name: &str,
    fixture: &[Seeded],
    base: &CompactorConfig,
    mode: MergeReadMode,
    ceiling: u64,
) {
    let rows = unit_rows(fixture);
    let none = leg(
        fixture,
        &widened(base, ceiling, None),
        fresh_scratch(&format!("{name}-none")),
        Knobs::default(),
    )
    .await;
    assert_eq!(route_figures(&none.run), (0, 0, None, 0), "{name}");
    assert!(
        !none.run.log.contains("scatter route"),
        "{name}: {}",
        none.run.log
    );
    assert_mode_line(name, &none.run, mode, ceiling, false);

    let built = leg(
        fixture,
        &widened(base, ceiling, Some(1)),
        fresh_scratch(&format!("{name}-widened")),
        Knobs::default(),
    )
    .await;
    assert_eq!(
        route_figures(&built.run),
        (rows, 0, None, 0),
        "{name}: the route built every row: {}",
        built.run.log
    );
    assert_mode_line(name, &built.run, mode, ceiling, true);
    // A range worker's share is the unit's ceiling over the range workers, so
    // it states the ceiling the route sized itself under.
    let line = built.run.line("scatter route built the unit");
    assert_eq!(
        log_field(&line, "worker_share_bytes"),
        ceiling / log_field(&line, "range_workers"),
        "{name}: {line}"
    );
    assert_eq!(log_field(&line, "rows"), rows, "{name}: {line}");

    let parts = same_objects(name, &none.store, &built.store).await;
    assert!(parts >= 4, "{name}: {parts} segments");
}

/// F2 under a resident plan: with the knob set the route builds the unit the
/// single-level merge would, and publishes that merge's objects.
#[tokio::test]
async fn widened_unit_publishes_the_single_level_bytes() {
    let fixture = f2();
    let base = f2_config(&fixture).await;
    widened_pair(
        "widened-resident",
        &fixture,
        &base,
        MergeReadMode::Resident,
        RESIDENT_CEILING,
    )
    .await;
}

/// The lowest ceiling up to [`RESIDENT_CEILING`] at which `fixture` does not
/// plan a cursor merge under `base`, by bisection.
async fn lowest_pass_ceiling(fixture: &[Seeded], base: &CompactorConfig) -> u64 {
    let store = MemoryStore::new();
    let keys = seed_fixture(&store, fixture).await;
    let catalogs = catalogs_of(&store, &keys).await;
    let stream_ids = stream_ids_of(&catalogs);
    let cursor_at = |ceiling: u64| {
        let config = with_ceiling(base, Some(ceiling));
        let plan = plan_merge(&config, &catalogs, &stream_ids, 1).expect("plan");
        plan.mode == MergeReadMode::Cursor
    };
    let (mut cursor, mut passes) = (1, RESIDENT_CEILING);
    assert!(cursor_at(cursor) && !cursor_at(passes));
    while passes - cursor > 1 {
        let mid = cursor + (passes - cursor) / 2;
        if cursor_at(mid) {
            cursor = mid;
        } else {
            passes = mid;
        }
    }
    passes
}

/// F1 at the range fixture's quantum and part target, under the lowest ceiling
/// that plans no cursor merge, where the plan is fetch-per-pass.
#[tokio::test]
async fn widened_unit_under_a_fetch_per_pass_plan_publishes_the_single_level_bytes() {
    let fixture = f1();
    let base = at_range_quantum(two_level_config(
        RESIDENT_CEILING,
        TWO_LEVEL_RUN_TARGET,
        None,
    ));
    let ceiling = lowest_pass_ceiling(&fixture, &base).await;
    widened_pair(
        "widened-fetch-per-pass",
        &fixture,
        &base,
        MergeReadMode::FetchPerPass,
        ceiling,
    )
    .await;
}

/// F2 under a resident plan with the knob set and `knobs`, under which the
/// route refuses the widened unit for `reason`. The single-level merge, not
/// the two-level one, builds it with the objects it publishes with the knob
/// `None`, and the refusal line says so. The merge memory tracker holds
/// nothing when the route hands the unit back, nor once the run ends.
/// Returns the refused leg's run.
async fn widened_refusal(name: &str, base: &CompactorConfig, knobs: Knobs, reason: &str) -> Run {
    let fixture = f2();
    let rows = unit_rows(&fixture);
    let none = leg(
        &fixture,
        &widened(base, RESIDENT_CEILING, None),
        fresh_scratch(&format!("{name}-none")),
        Knobs::default(),
    )
    .await;
    assert_eq!(route_figures(&none.run), (0, 0, None, 0), "{name}");
    scatter::LIVE_AT_REFUSAL.with(|l| l.set(None));
    let refused = leg(
        &fixture,
        &widened(base, RESIDENT_CEILING, Some(1)),
        fresh_scratch(name),
        knobs,
    )
    .await;
    assert_eq!(
        route_figures(&refused.run),
        (0, rows, Some(reason), 0),
        "{name}: {}",
        refused.run.log
    );
    assert_mode_line(
        name,
        &refused.run,
        MergeReadMode::Resident,
        RESIDENT_CEILING,
        true,
    );
    let line = refused.run.line("scatter route refused the unit");
    assert!(line.contains(&format!(" reason={reason:?}")), "{line}");
    assert!(line.contains(" fallback=\"single_level\""), "{line}");
    assert!(line.contains("the single-level merge builds it"), "{line}");
    assert_eq!(log_field(&line, "unit_rows"), rows, "{line}");
    assert!(
        !refused.run.log.contains("rlog two-level merge"),
        "{name}: {}",
        refused.run.log
    );
    assert_eq!(
        scatter::LIVE_AT_REFUSAL.with(std::cell::Cell::take),
        Some(MergeLiveBytes::default()),
        "{name}: what the tracker held when the route refused"
    );
    assert_eq!(
        refused.run.tracker.live_bytes(),
        MergeLiveBytes::default(),
        "{name}: what the tracker held after the run"
    );
    same_objects(name, &none.store, &refused.store).await;
    refused.run
}

/// A scratch need of 1 percent, which the spill passes: the refusal comes
/// partway through the spill, so its line carries no `rows_read`.
#[tokio::test]
async fn widened_refusal_runs_the_single_level_merge() {
    let base = f2_config(&f2()).await;
    let knobs = Knobs {
        need_percent: Some(1),
        ..Knobs::default()
    };
    let run = widened_refusal("widened-refusal", &base, knobs, "scratch_need").await;
    let line = run.line("scatter route refused the unit");
    assert!(
        !line.contains(" rows_read="),
        "the spill stopped partway: {line}"
    );
    assert!(!run.log.contains("scatter spill wrote"), "{}", run.log);
}

/// Refusals after a complete spill: by the check of what the spill reports
/// (`column_pairs`) and by the window plan (`carry_over_budget`, under a
/// 1-byte window budget, so each window loads one fragment). The line's
/// `rows_read` is the rows the spill's own line reports, the whole unit.
#[tokio::test]
async fn widened_refusal_after_the_spill_runs_the_single_level_merge() {
    let fixture = f2();
    let base = f2_config(&fixture).await;
    for (reason, tuning) in [
        (
            "column_pairs",
            scatter::RouteTuning {
                column_pair_cap: Some(1),
                ..scatter::RouteTuning::default()
            },
        ),
        (
            "carry_over_budget",
            scatter::RouteTuning {
                spill_workers: Some(1),
                group_memory_bytes: Some(base.merge_resident_ceiling() / 2),
                window_budget_bytes: Some(1),
                column_pair_cap: None,
            },
        ),
    ] {
        let knobs = Knobs {
            tuning,
            ..Knobs::default()
        };
        let run = widened_refusal(&format!("widened-late-{reason}"), &base, knobs, reason).await;
        let spilled = log_field(&run.line("scatter spill wrote the unit's rows"), "rows");
        assert_eq!(spilled, unit_rows(&fixture), "{reason}");
        let line = run.line("scatter route refused the unit");
        assert_eq!(log_field(&line, "rows_read"), spilled, "{line}");
    }
}

/// A known interaction of the knob: a widened unit holds the route's scratch
/// need, 300 percent of its stored bytes, while it runs, where the
/// single-level merge holds none. F2, resident, is stopped at its first part
/// PUT with the knob `None` and then at 1, under a scratch cap one byte short
/// of its need plus the two-level need of F1, a D0 unit whose own route run is
/// refused. F1 then compacts in two levels with the knob `None`, and is
/// refused as `ScratchHeadroom` beside the widened unit, whose need is
/// `reserved` and whose extents on disk come off the cap's free figure.
#[tokio::test]
async fn a_widened_unit_takes_the_headroom_a_d0_unit_needs() {
    use std::sync::atomic::Ordering::SeqCst;
    let (wide, d0) = (f2(), f1());
    let wide_need = stored_bytes(&wide).await * 3;
    let d0_need = (stored_bytes(&d0).await * 130).div_ceil(100);
    let cap = wide_need + d0_need - 1;
    let wide_base = f2_config(&wide).await;
    let d0_base = f1_config(&d0).await;
    for (min_rows, held) in [(None, 0), (Some(1), wide_need)] {
        let name = format!("widened-headroom-{}", min_rows.is_some());
        let dir = fresh_scratch(&name);
        let ledger = RequestLedger::new();
        let wide_config = CompactorConfig {
            scratch_dir: Some(dir.clone()),
            scratch_max_bytes: Some(cap),
            request_ledger: Some(ledger.clone()),
            ..widened(&wide_base, RESIDENT_CEILING, min_rows)
        };
        let store = StallStore {
            inner: MemoryStore::new(),
            armed: std::sync::atomic::AtomicBool::new(false),
            stalled: std::sync::atomic::AtomicBool::new(false),
        };
        seed_fixture(&store, &wide).await;
        store.armed.store(true, SeqCst);
        let clock = FixedClock::new(sealed_now_ns());
        let target = bucket();
        USABLE_CORES_OVERRIDE.with(|c| c.set(Some(CORES)));
        let mut running = Box::pin(compact_bucket(&store, &clock, &wide_config, &target));
        tokio::select! {
            out = &mut running => panic!("{name}: finished past a stalled PUT: {out:?}"),
            () = async {
                while !store.stalled.load(SeqCst) {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
        assert_eq!(scratch_reserved(&dir), held, "{name}: the running unit");
        let written = ledger.report().scratch_write_bytes;

        let d0_config = CompactorConfig {
            scratch_max_bytes: Some(cap),
            rlog_scatter_route: true,
            rlog_scatter_min_unit_rows: min_rows,
            ..d0_base.clone()
        };
        let knobs = Knobs {
            tuning: scatter::RouteTuning {
                column_pair_cap: Some(0),
                ..scatter::RouteTuning::default()
            },
            ..Knobs::default()
        };
        let (outcome, got) = run_leg(&d0, &d0_config, &dir, knobs).await;
        let line = got.run.line("scatter route refused the unit");
        assert!(line.contains(" fallback=\"two_level\""), "{line}");
        if min_rows.is_none() {
            assert!(
                matches!(
                    outcome,
                    Ok(CompactionOutcome::Compacted {
                        publish: crate::PublishOutcome::Published,
                        ..
                    })
                ),
                "{outcome:?}"
            );
            assert!(got.run.report.level1_groups > 0, "{:?}", got.run.report);
        } else {
            match outcome {
                Ok(CompactionOutcome::ScratchHeadroom {
                    need,
                    free,
                    reserved,
                    path,
                }) => assert_eq!(
                    (need, free, reserved, path),
                    (d0_need, cap - written, wide_need, dir.clone())
                ),
                other => panic!("the D0 unit was admitted: {other:?}"),
            }
            // Refused twice at admission, by the route and then the two-level
            // merge, so it read no block and wrote nothing.
            assert!(line.contains(" reason=\"scratch_headroom\""), "{line}");
            let r = &got.run.report;
            assert_eq!(
                (
                    r.block_read.requests,
                    r.scratch_write_bytes,
                    r.part_put.requests
                ),
                (0, 0, 0),
                "{r:?}"
            );
        }
        drop(running);
        assert_eq!(scratch_reserved(&dir), 0, "{name}");
    }
}

/// L0 format migration builds its output through the same merge as
/// compaction, so the knob widens the route to its units too: F2 migrated
/// with the knob at 1 is built whole by the route and holds the objects it
/// holds with the knob `None`. With the index build on and the scatter one
/// off, the route's unit reports `NotBuilt` where the single-level merge
/// builds an index, and a failed free-space read fails the migration with
/// nothing published.
#[tokio::test]
async fn widened_route_takes_a_migration_unit() {
    let fixture = f2();
    let rows = unit_rows(&fixture);
    let base = f2_config(&fixture).await;
    let migrate = async |name: &str, min_rows: Option<u64>, scratch_fault: bool| {
        let dir = fresh_scratch(name);
        let ledger = RequestLedger::new();
        let report = crate::CountIndexReport::new();
        let config = CompactorConfig {
            scratch_dir: Some(dir.clone()),
            request_ledger: Some(ledger.clone()),
            count_index_build: true,
            count_index_scatter_build: false,
            count_index_report: Some(report.clone()),
            ..widened(&base, RESIDENT_CEILING, min_rows)
        };
        let store = MemoryStore::new();
        seed_fixture(&store, &fixture).await;
        let clock = FixedClock::new(sealed_now_ns());
        USABLE_CORES_OVERRIDE.with(|c| c.set(Some(CORES)));
        SCRATCH_FREE_OVERRIDE.with(|f| f.set(scratch_fault.then_some(Err(5))));
        // Every input is below this target, so the bucket needs migrating.
        let outcome =
            crate::migrate_bucket_format(&store, &clock, &config, &bucket(), u32::MAX).await;
        SCRATCH_FREE_OVERRIDE.with(|f| f.set(None));
        USABLE_CORES_OVERRIDE.with(|c| c.set(None));
        assert!(scratch_entries(&dir).is_empty(), "{name}");
        (outcome, store, ledger.report(), report.take_outputs())
    };
    let figures = |r: &RunRequestReport| {
        (
            r.scatter_rows,
            r.fallback_rows,
            r.fallback_reason,
            r.level1_groups,
        )
    };
    let rewritten = |outcome: &Result<crate::MigrateOutcome>| {
        matches!(
            outcome,
            Ok(crate::MigrateOutcome::Rewritten {
                publish: crate::PublishOutcome::Published,
                ..
            })
        )
    };

    let (outcome, none, report, index) = migrate("widened-migrate-none", None, false).await;
    assert!(rewritten(&outcome), "{outcome:?}");
    assert_eq!(figures(&report), (0, 0, None, 0));
    assert!(
        matches!(index.as_slice(), [crate::CountIndexResult::Built(_)]),
        "{index:?}"
    );

    let (outcome, built, report, index) = migrate("widened-migrate", Some(1), false).await;
    assert!(rewritten(&outcome), "{outcome:?}");
    assert_eq!(figures(&report), (rows, 0, None, 0));
    assert_eq!(
        index,
        vec![crate::CountIndexResult::NotBuilt {
            reason: crate::rlog::count_index::NOT_BUILT_SCATTER
        }]
    );
    let parts = same_objects("widened-migrate", &none, &built).await;
    assert!(parts >= 4, "{parts} segments");

    let (outcome, _, report, _) = migrate("widened-migrate-fault", Some(1), true).await;
    assert!(
        matches!(outcome, Err(MaintainError::ScratchFreeUnreadable { .. })),
        "{outcome:?}"
    );
    assert_eq!(report.part_put.requests, 0);
}

/// A unit D0 stops names the two-level merge on its refusal line, whatever
/// the knob says, and is not a widened one.
#[tokio::test]
async fn a_refused_d0_unit_falls_back_to_the_two_level_merge_with_the_knob_set() {
    let fixture = f1();
    let base = CompactorConfig {
        rlog_scatter_min_unit_rows: Some(1),
        ..f1_config(&fixture).await
    };
    let ceiling = base.merge_resident_ceiling();
    let pair = differential(
        "widened-d0-refusal",
        &fixture,
        &base,
        Knobs {
            tuning: scatter::RouteTuning {
                column_pair_cap: Some(0),
                ..scatter::RouteTuning::default()
            },
            ..Knobs::default()
        },
        Expect::Fallback("column_pairs"),
    )
    .await;
    let run = &pair.candidate.run;
    assert_mode_line("d0", run, MergeReadMode::Cursor, ceiling, false);
    let line = run.line("scatter route refused the unit");
    assert!(line.contains(" fallback=\"two_level\""), "{line}");
    assert!(line.contains("the two-level merge builds it"), "{line}");
}

/// A scratch fault is not a refusal: a widened unit whose free-space read
/// fails is failed whole, with nothing published, though the single-level
/// merge needs no scratch.
#[tokio::test]
async fn widened_unit_with_a_scratch_fault_fails() {
    let fixture = f2();
    let config = widened(&f2_config(&fixture).await, RESIDENT_CEILING, Some(1));
    let dir = fresh_scratch("widened-scratch-fault");
    SCRATCH_FREE_OVERRIDE.with(|f| f.set(Some(Err(5))));
    let (outcome, got) = run_leg(&fixture, &config, &dir, Knobs::default()).await;
    SCRATCH_FREE_OVERRIDE.with(|f| f.set(None));
    assert!(
        matches!(outcome, Err(MaintainError::ScratchFreeUnreadable { .. })),
        "{outcome:?}"
    );
    assert_eq!(route_figures(&got.run), (0, 0, None, 0));
    assert_eq!(got.run.report.part_put.requests, 0);
}

/// A widened unit whose clock crosses its lifetime once the spill has written
/// scratch is abandoned by the route's check after the spill as
/// `before_part_put`: it has no levels to be between.
#[tokio::test]
async fn widened_unit_past_its_deadline_after_the_spill_abandons_before_part_put() {
    use crate::compact::DeadlineAbandonReason::{BeforePartPut, BetweenLevels};
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let fixture = f2();
    let base = f2_config(&fixture).await;
    let dir = fresh_scratch("widened-deadline");
    let ledger = RequestLedger::new();
    let clock = Arc::new(SpillTripClock {
        ledger: ledger.clone(),
        lifetime_ns: base.max_compaction_lifetime_ns,
        armed: std::sync::atomic::AtomicBool::new(true),
    });
    let config = CompactorConfig {
        scratch_dir: Some(dir.clone()),
        unit_pacing: Some(Arc::new(crate::compact::UnitPacing::new(clock))),
        request_ledger: Some(ledger.clone()),
        ..widened(&base, RESIDENT_CEILING, Some(1))
    };
    let store = MemoryStore::new();
    seed_fixture(&store, &fixture).await;
    let counted =
        || [BetweenLevels, BeforePartPut].map(crate::compact::compaction_deadline_abandoned_total);
    let before = counted();
    USABLE_CORES_OVERRIDE.with(|c| c.set(Some(CORES)));
    let (outcome, log) = compact_captured(&store, &config, false).await;
    USABLE_CORES_OVERRIDE.with(|c| c.set(None));
    let after = counted();
    let run = Run {
        report: ledger.report(),
        tracker: MergeMemoryTracker::new(),
        log,
    };
    assert!(
        matches!(
            outcome,
            Ok(CompactionOutcome::Compacted {
                parts: 0,
                publish: crate::PublishOutcome::Abandoned,
            })
        ),
        "{outcome:?}\n{}",
        run.log
    );
    let spill = run.line("scatter spill wrote the unit's rows");
    assert_eq!(log_field(&spill, "rows"), unit_rows(&fixture), "{spill}");
    let (written, stored) = (run.report.scratch_write_bytes, stored_bytes(&fixture).await);
    assert_eq!(written, log_field(&spill, "scratch_bytes"), "{spill}");
    assert!(
        (stored / 2..=stored * 3).contains(&written),
        "the spill wrote {written} bytes for {stored} stored, outside half of it to the need"
    );
    assert_eq!(route_figures(&run), (0, 0, None, 0));
    assert!(
        !run.log.contains("scatter build handed"),
        "the build never ran: {}",
        run.log
    );
    assert_eq!(run.report.part_put.requests, 0);
    let abandon = run.line("compaction abandoned:");
    assert!(abandon.contains("reason=\"before_part_put\""), "{abandon}");
    assert_eq!(
        [after[0] - before[0], after[1] - before[1]],
        [0, 1],
        "one before_part_put abandon and no between_levels one"
    );
    assert!(scratch_entries(&dir).is_empty(), "scratch left behind");
}

/// [`scatter_widened`] over F1's plan with one condition broken per row, the
/// eligibility being the route's own ([`scatter::widen_eligible`]) over real
/// catalogs.
#[tokio::test]
async fn scatter_widened_needs_every_condition() {
    use MergeReadMode::{Cursor, FetchPerPass, Resident};
    let fixture = f1();
    let rows = unit_rows(&fixture);
    let store = MemoryStore::new();
    let keys = seed_fixture(&store, &fixture).await;
    let plain = catalogs_of(&store, &keys).await;
    let keyed_store = MemoryStore::new();
    let mut one_keyed = f1();
    let at = one_keyed.len() - 1;
    one_keyed[at] = f4()[at].clone();
    let keyed_keys = seed_fixture(&keyed_store, &one_keyed).await;
    let keyed = catalogs_of(&keyed_store, &keyed_keys).await;
    assert_eq!(
        keyed.iter().filter(|c| c.sort_descriptor.is_some()).count(),
        1
    );

    let base = CompactorConfig {
        scratch_dir: Some(fresh_scratch("widened-table")),
        ..two_level_config(RESIDENT_CEILING, TWO_LEVEL_RUN_TARGET, None)
    };
    let at_rows = |n: Option<u64>| widened(&base, RESIDENT_CEILING, n);
    let on = at_rows(Some(rows));
    let switch_off = CompactorConfig {
        rlog_scatter_route: false,
        ..on.clone()
    };
    let no_scratch = CompactorConfig {
        scratch_dir: None,
        ..on.clone()
    };
    let low_stored_target = CompactorConfig {
        rlog_max_l1_part_bytes: Some(TWO_LEVEL_PART / 2),
        ..on.clone()
    };
    let (mut plan, _) = plan_for(&store, &keys, &on).await;
    assert_eq!((plan.mode, plan.input_records), (Resident, rows));

    type Row<'a> = (
        &'a str,
        CompactorConfig,
        MergeReadMode,
        &'a [RlogInputCatalog],
        bool,
    );
    let table: [Row<'_>; 10] = [
        ("rows equal to n", on.clone(), Resident, &plain, true),
        ("fetch-per-pass", on.clone(), FetchPerPass, &plain, true),
        ("knob None", at_rows(None), Resident, &plain, false),
        (
            "rows below n",
            at_rows(Some(rows + 1)),
            Resident,
            &plain,
            false,
        ),
        ("cursor plan", on.clone(), Cursor, &plain, false),
        ("route switch off", switch_off, Resident, &plain, false),
        ("one keyed input", on.clone(), Resident, &keyed, false),
        ("no scratch directory", no_scratch, Resident, &plain, false),
        (
            "stored target below memory",
            low_stored_target,
            Resident,
            &plain,
            false,
        ),
        ("n under the rows", at_rows(Some(1)), Resident, &plain, true),
    ];
    for (name, config, mode, catalogs, want) in table {
        plan.mode = mode;
        let got = scatter_widened(&config, &plan, || {
            scatter::widen_eligible(&config, catalogs, RangeCut::On)
        });
        assert_eq!(got, want, "{name}");
    }
    assert!(
        !scatter::widen_eligible(&on, &plain, RangeCut::Off),
        "range cutting off"
    );
}

/// The eligibility check runs only once every other condition holds: not with
/// the knob `None`, the switch off, too few rows or a cursor plan, and once
/// when they all pass.
#[tokio::test]
async fn scatter_widened_asks_nothing_with_the_knob_none() {
    let fixture = f1();
    let rows = unit_rows(&fixture);
    let base = two_level_config(RESIDENT_CEILING, TWO_LEVEL_RUN_TARGET, None);
    let resident = plan_of(&fixture, &base).await;
    assert_eq!(resident.mode, MergeReadMode::Resident);
    let mut cursor = plan_of(&fixture, &base).await;
    cursor.mode = MergeReadMode::Cursor;
    let on = widened(&base, RESIDENT_CEILING, Some(1));
    let switch_off = CompactorConfig {
        rlog_scatter_route: false,
        ..on.clone()
    };
    let none = widened(&base, RESIDENT_CEILING, None);
    let too_many = widened(&base, RESIDENT_CEILING, Some(rows + 1));
    for (name, config, plan, asks) in [
        ("knob None", &none, &resident, 0u32),
        ("switch off", &switch_off, &resident, 0),
        ("rows below n", &too_many, &resident, 0),
        ("cursor plan", &on, &cursor, 0),
        ("every other condition", &on, &resident, 1),
    ] {
        let mut asked = 0u32;
        let got = scatter_widened(config, plan, || {
            asked += 1;
            true
        });
        assert_eq!((got, asked), (asks == 1, asks), "{name}");
    }
}

/// F2 at its two-level ceiling under D0's default floor: the plan is a cursor
/// plan D0 leaves on the single-level merge, and the knob does not send it to
/// the route.
#[tokio::test]
async fn widened_route_leaves_a_cursor_plan_under_the_floor_alone() {
    let fixture = f2();
    let base = f2_config(&fixture).await;
    let ceiling = base.merge_resident_ceiling();
    let config = CompactorConfig {
        geometry_floor_decoded_rows: MIN_GEOMETRY_PREDICTED_DECODED_ROWS,
        ..widened(&base, ceiling, Some(1))
    };
    let plan = plan_of(&fixture, &config).await;
    assert!(
        plan.predicted_decoded_rows > MAX_CURSOR_DECODE_AMPLIFICATION * plan.input_records
            && plan.predicted_decoded_rows <= MIN_GEOMETRY_PREDICTED_DECODED_ROWS,
        "only the floor keeps it from D0: {} decoded rows for {} records",
        plan.predicted_decoded_rows,
        plan.input_records
    );
    let got = leg(
        &fixture,
        &config,
        fresh_scratch("widened-cursor"),
        Knobs::default(),
    )
    .await;
    assert_eq!(route_figures(&got.run), (0, 0, None, 0));
    assert_eq!(got.run.report.scratch_write_bytes, 0);
    assert_mode_line("cursor", &got.run, MergeReadMode::Cursor, ceiling, false);
    assert!(!got.run.log.contains("scatter route"), "{}", got.run.log);
}

/// The erasure rewrite of a unit whose compaction the knob sends to the route
/// runs the single-level merge, which drops the records its request matches;
/// the route takes no record filter and would keep them.
#[tokio::test]
async fn widened_route_is_not_reached_by_the_erasure_rewrite() {
    let fixture = f2();
    let rows = unit_rows(&fixture);
    let base = f2_config(&fixture).await;
    let config = widened(&base, RESIDENT_CEILING, Some(1));
    let compacted = leg(
        &fixture,
        &config,
        fresh_scratch("widened-erasure-compacted"),
        Knobs::default(),
    )
    .await;
    assert_eq!(route_figures(&compacted.run), (rows, 0, None, 0));

    // Stream 3's records carry `service.name` on their resource alone.
    let (stream, _) = f2_stream(3);
    let matching = fixture
        .iter()
        .flat_map(|s| &s.input.records)
        .filter(|r| r.stream_id == stream)
        .count() as u64;
    assert!(matching > 0 && matching < rows, "{matching} of {rows}");
    let request = ravel_proto::commit::v1::ErasureRequest {
        request_id: Uuid::from_u128(1).to_string(),
        predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
            key: "service.name".to_string(),
            value: "svc3".to_string(),
        }],
        ..Default::default()
    };
    let applicable = [crate::erasure_rewrite::ApplicableLogRequest {
        request_id: request.request_id.clone(),
        matcher: crate::erasure_rewrite::LogErasureMatcher::from_request(&request),
    }];
    let dir = fresh_scratch("widened-erasure");
    let ledger = RequestLedger::new();
    let config = CompactorConfig {
        scratch_dir: Some(dir.clone()),
        request_ledger: Some(ledger.clone()),
        ..config
    };
    let store = MemoryStore::new();
    let keys = seed_fixture(&store, &fixture).await;
    let build = crate::erasure_rewrite::build_rewrite_logs(
        &store,
        &bucket(),
        &config,
        &keys,
        &applicable,
        &[7u8; 32],
    )
    .await
    .expect("rewrite");
    assert_eq!(
        (build.input_sample_count, build.output_sample_count),
        (rows, rows - matching)
    );
    let r = ledger.report();
    assert_eq!(
        (r.scatter_rows, r.fallback_rows, r.fallback_reason),
        (0, 0, None)
    );
    assert_eq!(r.scratch_write_bytes, 0);
    assert!(scratch_entries(&dir).is_empty());
}
