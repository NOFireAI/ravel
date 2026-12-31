//! Issue #5418: the merge plan prices every merged stream from per-input
//! tables, on one or several threads. Each plan here is compared with
//! [`oracle_plan`], the sequential loop it replaced, which looks every merged
//! stream up in every input.
//!
//! The inputs are synthetic catalogs ([`InputShape::catalog`]): a real
//! object's PAGE_DIR and FIELD_DIR under a STREAM_DIR and a SKIP_IDX the test
//! writes, so a stream can have no block, blocks that are not consecutive, or
//! a block its input's SKIP_IDX figures do not frame.

use std::sync::OnceLock;

use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;
use ravel_cpu_gate::InstantClock;
use ravel_logseg::stream_dir::{StreamDir, StreamEntry};

use super::super::super::plan_streams::{
    OFFLOAD_MIN_VISITS_OVERRIDE, Prepared, STREAM_BLOCKS_CALLS, UnframedBlock,
};
use super::*;
use crate::unit_cpu::probe::{PROBE_PANIC, StepProbe};
use crate::unit_cpu::{ProcessCpu, UnitCpuBudget};

/// The reader calls [`oracle_plan`] made.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct ReaderCalls {
    ts_bounds: u64,
    stream_blocks: u64,
}

/// What [`oracle_plan`] derived: the plan, and each stream's cursor charges,
/// which the plan carries only through the figures they decide.
struct OraclePlan {
    plan: MergePlan,
    d3_resident: Vec<u64>,
    d3_fetched: Vec<u64>,
}

/// The merge plan's loop before issue #5418, kept as it was but for the call
/// counts and the cursor charges it also returns.
fn oracle_plan(
    config: &CompactorConfig,
    catalogs: &[RlogInputCatalog],
    stream_ids: &[LogStreamId],
    width_ns: i64,
    ceiling: u64,
    floor: u64,
    calls: &mut ReaderCalls,
) -> Result<OraclePlan> {
    let concurrency = config.input_read_concurrency.max(1);
    let streams = stream_ids.len();

    // Per input: its candidate row groups, and every block's pass cost.
    let mut groups: Vec<Vec<(u64, u64)>> = Vec::with_capacity(catalogs.len());
    let mut block_costs: Vec<Vec<u64>> = Vec::with_capacity(catalogs.len());
    for catalog in catalogs {
        let mut extents: BTreeSet<(u64, u64)> = BTreeSet::new();
        for entry in catalog.reader.stream_dir().entries() {
            calls.stream_blocks += 1;
            let Some(locs) = catalog.reader.stream_blocks(&entry.stream_id)? else {
                continue;
            };
            extents.extend(locs.iter().map(|loc| (loc.start(), loc.end())));
        }
        groups.push(extents.into_iter().collect());
        let costs = (0..catalog.pricing.block_rows.len())
            .map(|b| pass_block_cost(&catalog.pricing, b))
            .collect::<Result<Vec<u64>>>()?;
        block_costs.push(costs);
    }
    let raw_bytes = groups
        .iter()
        .flatten()
        .fold(0u64, |a, (s, e)| a.saturating_add(e.saturating_sub(*s)));
    let mut lens: Vec<u64> = groups
        .iter()
        .flatten()
        .map(|(s, e)| e.saturating_sub(*s))
        .collect();
    lens.sort_unstable_by(|a, b| b.cmp(a));
    let in_flight = lens
        .iter()
        .take(concurrency)
        .fold(0u64, |a, l| a.saturating_add(*l));
    let largest_group = lens.first().copied().unwrap_or(0);

    let budget = config.merge_cursor_budget_bytes;
    let mut estimates = Vec::with_capacity(streams);
    let mut stream_blocks = Vec::with_capacity(streams);
    let mut d3_resident = Vec::with_capacity(streams);
    let mut d3_fetched = Vec::with_capacity(streams);
    let mut two_g = vec![0u64; catalogs.len()];
    let mut largest_block = 0u64;
    let mut predicted_decoded_rows = 0u64;
    for stream_id in stream_ids {
        let mut estimate = 0u64;
        let mut carriers: Vec<PendingCursor> = Vec::new();
        let mut blocks_of: Vec<(usize, Vec<usize>)> = Vec::new();
        for (input_index, catalog) in catalogs.iter().enumerate() {
            calls.ts_bounds += 1;
            let Some((lower_bound, upper_bound)) = catalog.reader.stream_ts_bounds(stream_id)
            else {
                continue;
            };
            calls.stream_blocks += 1;
            let Some(locs) = catalog.reader.stream_blocks(stream_id)? else {
                continue;
            };
            if locs.is_empty() {
                continue;
            }
            let reservation = reservation_of_locs(&catalog.pricing, &locs)?;
            if let Some(slot) = two_g.get_mut(input_index) {
                *slot = reservation.two_g;
            }
            carriers.push(PendingCursor {
                input_index,
                lower_bound,
                upper_bound,
                reservation: reservation.total(),
            });
            let mut blocks: Vec<usize> = locs
                .iter()
                .flat_map(|loc| loc.block_indices().iter().copied())
                .collect();
            blocks.sort_unstable();
            blocks.dedup();
            let costs = block_costs
                .get(input_index)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            for &b in &blocks {
                predicted_decoded_rows = predicted_decoded_rows.saturating_add(u64::from(
                    catalog.pricing.block_rows.get(b).copied().unwrap_or(0),
                ));
                let cost = costs.get(b).copied().ok_or_else(|| {
                    MaintainError::Invariant(
                        "stream candidate block index past the input's SKIP_IDX block count"
                            .to_string(),
                    )
                })?;
                largest_block = largest_block.max(cost);
                estimate = estimate.saturating_add(cost);
            }
            blocks_of.push((input_index, blocks));
        }
        let mut worst_held = 0u64;
        let mut worst_fetched = 0u64;
        for batch in reservation_batches(&carriers, width_ns, budget) {
            let fetched = batch
                .iter()
                .fold(0u64, |a, p| a.saturating_add(p.reservation));
            let held = batch.iter().fold(0u64, |a, p| {
                let g = two_g.get(p.input_index).copied().unwrap_or(0);
                a.saturating_add(p.reservation.saturating_sub(g))
            });
            worst_fetched = worst_fetched.max(fetched);
            worst_held = worst_held.max(held);
        }
        estimates.push(estimate);
        stream_blocks.push(blocks_of);
        d3_resident.push(worst_held.min(budget));
        d3_fetched.push(worst_fetched.min(budget));
    }
    let (renew_every_fetches, renew_every_blocks) =
        lease_renewal_spacing(config, largest_group, largest_block);
    let input_records = catalogs
        .iter()
        .fold(0u64, |a, c| a.saturating_add(c.record_count));
    let input_blocks = catalogs
        .iter()
        .fold(0usize, |a, c| a.saturating_add(c.pricing.block_rows.len()));

    let cursor_plan = |compared_bytes: u64, estimates: Vec<u64>| MergePlan {
        mode: MergeReadMode::Cursor,
        pass_budget: 0,
        hot: vec![true; streams],
        estimates,
        stream_blocks: Vec::new(),
        block_costs: Vec::new(),
        raw_bytes,
        compared_bytes,
        ceiling_bytes: ceiling,
        groups: Vec::new(),
        renew_every_fetches,
        renew_every_blocks,
        predicted_decoded_rows,
        input_records,
        input_blocks,
    };
    // No pass budget can reach the floor under a ceiling below it; the sum
    // logged is the fetch-per-pass one with no hot stream, the smallest any
    // mode could have compared.
    if ceiling == 0 || ceiling < floor {
        let plan = cursor_plan(in_flight.saturating_add(floor), estimates);
        return Ok(OraclePlan {
            plan,
            d3_resident,
            d3_fetched,
        });
    }

    let mut order: Vec<usize> = (0..streams).collect();
    order.sort_by(|&a, &b| estimates[b].cmp(&estimates[a]).then(a.cmp(&b)));

    let resident_base = ceiling.saturating_sub(raw_bytes);
    let (resident_hot, resident_c) = hot_split(&order, &estimates, &d3_resident, resident_base);
    let resident_compared = raw_bytes.saturating_add(floor).saturating_add(resident_c);
    let resident_budget = resident_base.saturating_sub(resident_c);
    let (chosen, compared_bytes) = if resident_compared <= ceiling && resident_budget > 0 {
        (
            Some((MergeReadMode::Resident, resident_hot, resident_budget)),
            resident_compared,
        )
    } else {
        let base = ceiling.saturating_sub(in_flight);
        let (hot, c) = hot_split(&order, &estimates, &d3_fetched, base);
        let pass_budget = base.saturating_sub(c);
        let compared = in_flight.saturating_add(c).saturating_add(floor);
        let fits = compared <= ceiling && pass_budget > 0;
        (
            fits.then_some((MergeReadMode::FetchPerPass, hot, pass_budget)),
            compared,
        )
    };
    let Some((mode, hot_count, pass_budget)) = chosen else {
        let plan = cursor_plan(compared_bytes, estimates);
        return Ok(OraclePlan {
            plan,
            d3_resident,
            d3_fetched,
        });
    };
    let mut hot = vec![false; streams];
    for &j in order.iter().take(hot_count) {
        hot[j] = true;
    }
    let plan = MergePlan {
        mode,
        pass_budget,
        hot,
        estimates,
        stream_blocks,
        block_costs,
        raw_bytes,
        compared_bytes,
        ceiling_bytes: ceiling,
        groups: if mode == MergeReadMode::Resident {
            groups
        } else {
            Vec::new()
        },
        renew_every_fetches,
        renew_every_blocks,
        predicted_decoded_rows,
        input_records,
        input_blocks,
    };
    Ok(OraclePlan {
        plan,
        d3_resident,
        d3_fetched,
    })
}

/// How an input's pricing figures disagree with its SKIP_IDX.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Damage {
    None,
    /// The last `n` blocks have no rows figure, so a stream with one of them
    /// fails in the stream pass.
    RowsCut(usize),
    /// The last block has no string payload figure, so the input fails in the
    /// row group pass.
    StringsCut,
}

/// One block: the stream refs it spans, its ts bounds and its rows.
#[derive(Debug, Clone, Copy)]
struct Block {
    first_ref: u32,
    last_ref: u32,
    min_ts: i64,
    max_ts: i64,
    rows: u32,
}

#[derive(Debug, Clone)]
struct InputShape {
    /// Merged stream numbers, each one STREAM_DIR entry.
    streams: BTreeSet<u8>,
    blocks: Vec<Block>,
    /// Blocks per row group.
    per_group: usize,
    damage: Damage,
}

fn id(n: u8) -> LogStreamId {
    let mut bytes = [0u8; 16];
    bytes[0] = n;
    LogStreamId(bytes)
}

/// An object of `blocks` one-record blocks, `per_group` to a row group. The
/// bodies differ in length, so the row groups differ in stored bytes.
fn object(blocks: usize, per_group: usize) -> Bytes {
    static OBJECTS: OnceLock<Mutex<HashMap<(usize, usize), Bytes>>> = OnceLock::new();
    let mut objects = OBJECTS
        .get_or_init(Mutex::default)
        .lock()
        .expect("objects lock");
    objects
        .entry((blocks, per_group))
        .or_insert_with(|| {
            let cfg = RlogConfig {
                block_target_records: 1,
                group_target_blocks: per_group,
                ..RlogConfig::default()
            };
            let identity = ObjectIdentity {
                tenant_hash: tenant_hash().0,
                shard: SHARD,
                writer_id: Uuid::from_u128(1).into_bytes(),
                writer_epoch: EPOCH,
                writer_seq: 1,
            };
            let mut writer = RlogWriter::new(cfg, identity);
            for b in 0..blocks {
                let body: String = (0..(b * 53) % 211)
                    .map(|i| char::from(b'a' + ((i * i + b) % 26) as u8))
                    .collect();
                writer
                    .push(record(0, b as i64, &body, Vec::new()))
                    .expect("push");
            }
            Bytes::from(writer.finish().expect("finish"))
        })
        .clone()
}

impl InputShape {
    fn catalog(&self) -> RlogInputCatalog {
        let bytes = object(self.blocks.len(), self.per_group);
        let cfg = RlogConfig::default();
        let ftr = footer::open(&bytes).expect("open");
        let section =
            |k| read_section(&bytes, ftr.section(k).expect("section"), &cfg).expect("read section");
        let field_dir = section(kind::FIELD_DIR);
        let page_dir = section(kind::PAGE_DIR);
        let mut l0 = SkipIndex::decode(&section(kind::SKIP_IDX), MAX_BLOCKS)
            .expect("skip index")
            .l0;
        assert_eq!(l0.len(), self.blocks.len(), "one record per block");
        for (entry, block) in l0.iter_mut().zip(&self.blocks) {
            entry.min_stream_ref = block.first_ref;
            entry.max_stream_ref = block.last_ref;
            entry.min_ts = block.min_ts;
            entry.max_ts = block.max_ts;
            entry.record_count = block.rows;
        }
        let skip = SkipIndex::build(l0).encode();
        let entries = self.streams.iter().map(|&n| StreamEntry {
            stream_id: id(n),
            blob: Vec::new(),
            first_blk: 0,
            last_blk: 0,
        });
        let stream_dir = StreamDir::new(entries.collect()).encode();
        let mut pricing =
            input_cursor_pricing(ftr.version, &field_dir, &skip, &page_dir).expect("pricing");
        match self.damage {
            Damage::None => {}
            Damage::RowsCut(n) => {
                let left = pricing.block_rows.len().saturating_sub(n);
                pricing.block_rows.truncate(left);
            }
            Damage::StringsCut => {
                pricing.block_string_uncomp_lens.pop();
            }
        }
        RlogInputCatalog {
            object_key: "synthetic".to_string(),
            reader: RlogRangeReader::from_sections_with_page_dir(
                &ftr,
                &stream_dir,
                &field_dir,
                &skip,
                Some(&page_dir),
            )
            .expect("reader"),
            indexed_fields: Vec::new(),
            body_paths: Vec::new(),
            record_count: self.blocks.iter().map(|b| u64::from(b.rows)).sum(),
            pricing,
            sort_descriptor: None,
            clustering_generation: 0,
            bloom_section: None,
            bloom_scope_bytes: None,
            string_fields: FieldDir::new(Vec::new()),
            key_index_fields: Vec::new(),
            object_size: bytes.len() as u64,
        }
    }
}

fn catalogs(shapes: &[InputShape]) -> Vec<RlogInputCatalog> {
    shapes.iter().map(InputShape::catalog).collect()
}

/// The ceiling a case plans under, in terms of what its inputs hold.
#[derive(Debug, Clone, Copy)]
enum Ceiling {
    Zero,
    BelowFloor,
    /// Every row group, the floor and this many sixteenths of the streams'
    /// estimates.
    Resident(u64),
    /// One byte under the least at which row groups can be resident: every row
    /// group and the floor.
    UnderResident,
    Huge,
}

#[derive(Debug, Clone)]
struct Case {
    inputs: Vec<InputShape>,
    /// Merged streams no input carries.
    absent: BTreeSet<u8>,
    /// Plans over the streams from `.0` on, at most `.1` of them, as a
    /// level-2 worker does over its ranges.
    part: Option<(usize, usize)>,
    width_ns: i64,
    budget: u64,
    floor: u64,
    ceiling: Ceiling,
    concurrency: usize,
}

fn block() -> impl Strategy<Value = Block> {
    (0u32..14, 0u32..6, 0i64..400, 0i64..150, 0u32..3_000).prop_map(
        |(first_ref, refs, min_ts, ts, rows)| Block {
            first_ref,
            last_ref: first_ref + refs,
            min_ts,
            max_ts: min_ts + ts,
            rows,
        },
    )
}

fn input() -> impl Strategy<Value = InputShape> {
    (
        proptest::collection::btree_set(0u8..24, 0..16),
        proptest::collection::vec(block(), 1..7),
        1usize..4,
        prop_oneof![
            60 => Just(Damage::None),
            2 => (1usize..3).prop_map(Damage::RowsCut),
            1 => Just(Damage::StringsCut),
        ],
    )
        .prop_map(|(streams, blocks, per_group, damage)| InputShape {
            streams,
            blocks,
            per_group,
            damage,
        })
}

fn case() -> impl Strategy<Value = Case> {
    (
        proptest::collection::vec(input(), 0..9),
        proptest::collection::btree_set(24u8..30, 0..3),
        proptest::option::weighted(0.2, (0usize..20, 1usize..12)),
        prop_oneof![Just(1i64), Just(10), Just(100)],
        prop_oneof![
            Just(1u64),
            Just(500_000),
            Just(3_000_000),
            Just(20_000_000),
            Just(u64::MAX)
        ],
        prop_oneof![Just(1u64), Just(65_536), Just(2_000_000), Just(50_000_000)],
        prop_oneof![
            1 => Just(Ceiling::Zero),
            1 => Just(Ceiling::BelowFloor),
            6 => (0u64..17).prop_map(Ceiling::Resident),
            4 => Just(Ceiling::UnderResident),
            1 => Just(Ceiling::Huge),
        ],
        1usize..5,
    )
        .prop_map(
            |(inputs, absent, part, width_ns, budget, floor, ceiling, concurrency)| Case {
                inputs,
                absent,
                part,
                width_ns,
                budget,
                floor,
                ceiling,
                concurrency,
            },
        )
}

/// A [`Case`] with its catalogs built and its ceiling in bytes.
struct Setup {
    config: CompactorConfig,
    catalogs: Vec<RlogInputCatalog>,
    stream_ids: Vec<LogStreamId>,
    width_ns: i64,
    ceiling: u64,
    floor: u64,
}

/// A ceiling no fixture's bytes reach.
const HUGE: u64 = 1 << 50;

impl Case {
    fn setup(&self) -> Setup {
        let mut streams = self.absent.clone();
        for input in &self.inputs {
            streams.extend(&input.streams);
        }
        let (skip, take) = self.part.unwrap_or((0, usize::MAX));
        let mut setup = Setup {
            config: CompactorConfig {
                input_read_concurrency: self.concurrency,
                merge_cursor_budget_bytes: self.budget,
                ..CompactorConfig::default()
            },
            catalogs: catalogs(&self.inputs),
            stream_ids: streams.into_iter().skip(skip).take(take).map(id).collect(),
            width_ns: self.width_ns,
            ceiling: HUGE,
            floor: self.floor,
        };
        let Ok(whole) = setup.oracle() else {
            return setup;
        };
        let estimates = &whole.plan.estimates;
        setup.ceiling = match self.ceiling {
            Ceiling::Zero => 0,
            Ceiling::BelowFloor => self.floor - 1,
            Ceiling::Resident(n) => {
                whole.plan.raw_bytes + self.floor + estimates.iter().sum::<u64>() / 16 * n
            }
            Ceiling::UnderResident => whole.plan.raw_bytes + self.floor - 1,
            Ceiling::Huge => HUGE,
        };
        setup
    }
}

impl Setup {
    fn with_ceiling(&self, ceiling: u64) -> Setup {
        Setup {
            config: self.config.clone(),
            catalogs: self.catalogs.clone(),
            stream_ids: self.stream_ids.clone(),
            ceiling,
            ..*self
        }
    }

    fn oracle(&self) -> Result<OraclePlan> {
        self.oracle_counted(&mut ReaderCalls::default())
    }

    fn oracle_counted(&self, calls: &mut ReaderCalls) -> Result<OraclePlan> {
        oracle_plan(
            &self.config,
            &self.catalogs,
            &self.stream_ids,
            self.width_ns,
            self.ceiling,
            self.floor,
            calls,
        )
    }

    /// The plan on the calling thread.
    fn plan_here(&self) -> Result<MergePlan> {
        plan_merge_with(
            &self.config,
            &self.catalogs,
            &self.stream_ids,
            self.width_ns,
            self.ceiling,
            self.floor,
        )
    }

    fn prepared(&self) -> Result<Prepared> {
        Prepared::read(
            &self.config,
            &self.catalogs,
            &self.stream_ids,
            self.width_ns,
            self.ceiling,
            self.floor,
        )
    }

    /// The plan on up to `workers` threads under `cpu`, and the threads used.
    async fn plan_on(&self, cpu: &UnitCpu, workers: usize) -> Result<(MergePlan, usize)> {
        let unit = self
            .prepared()?
            .finish_off_task(&self.config, cpu, workers)
            .await?;
        Ok((unit.plan, unit.stream_workers))
    }

    /// The plan and every stream's cursor charges at 1, 2, 3 and 8 threads and
    /// on the calling thread, each against the oracle's: equal plans, or the
    /// same error.
    async fn matches_the_oracle(&self) -> Result<OraclePlan> {
        let oracle = self.oracle();
        let plans = |got: Result<MergePlan>, how: &str| match (&oracle, got) {
            (Ok(want), Ok(got)) => assert!(want.plan == got, "{how}: {:#?}\n{got:#?}", want.plan),
            (Err(want), Err(got)) => assert_eq!(format!("{want:?}"), format!("{got:?}"), "{how}"),
            (want, got) => panic!(
                "{how}: {:?} against {got:?}",
                want.as_ref().map(|w| &w.plan)
            ),
        };
        plans(self.plan_here(), "on the calling thread");
        for workers in [1, 2, 3, 8] {
            let how = format!("on {workers} threads");
            let got = self.plan_on(&UnitCpu::off(), workers).await;
            plans(got.map(|(plan, _)| plan), &how);
            let Ok(want) = &oracle else { continue };
            let figures = self
                .prepared()?
                .stream_figures_off_task(&UnitCpu::off(), workers)
                .await?
                .expect("the oracle priced every stream");
            let resident: Vec<u64> = figures.iter().map(|f| f.d3_resident).collect();
            let fetched: Vec<u64> = figures.iter().map(|f| f.d3_fetched).collect();
            assert_eq!(resident, want.d3_resident, "{how}");
            assert_eq!(fetched, want.d3_fetched, "{how}");
        }
        oracle
    }
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .expect("runtime")
    })
}

proptest! {
    /// Any set of inputs gives the plan, field for field, that the loop it
    /// replaced gives, or the same error, at every thread count.
    #[test]
    fn the_plan_is_the_sequential_loops_at_every_thread_count(case in case()) {
        let _ = runtime().block_on(case.setup().matches_the_oracle());
    }
}

/// The cases [`case`] draws reach every read mode, hot streams beside passes,
/// every kind of failure, inputs with no stream, streams with no block and
/// blocks that are not consecutive.
#[test]
fn the_generated_cases_reach_every_shape_the_plan_branches_on() {
    let mut runner = TestRunner::deterministic();
    let mut seen: BTreeMap<&str, u32> = BTreeMap::new();
    let mut note = |what: &'static str, reached: bool| {
        *seen.entry(what).or_default() += u32::from(reached);
    };
    for _ in 0..600 {
        let case = case().new_tree(&mut runner).expect("a case").current();
        let setup = case.setup();
        let oracle = setup.oracle();
        note("no input", case.inputs.is_empty());
        note(
            "an input with no stream",
            case.inputs.iter().any(|i| i.streams.is_empty()),
        );
        let (mut no_block, mut gap) = (false, false);
        for catalog in &setup.catalogs {
            for entry in catalog.reader.stream_dir().entries() {
                match catalog.reader.stream_blocks(&entry.stream_id) {
                    Ok(Some(locs)) => {
                        let blocks: Vec<usize> = locs
                            .iter()
                            .flat_map(|l| l.block_indices().to_vec())
                            .collect();
                        gap |= blocks.windows(2).any(|w| w[1] != w[0] + 1);
                    }
                    Ok(None) => no_block = true,
                    Err(e) => panic!("stream blocks: {e}"),
                }
            }
        }
        note("a stream with no block", no_block);
        note("blocks that are not consecutive", gap);
        match &oracle {
            Ok(OraclePlan {
                plan,
                d3_resident,
                d3_fetched,
            }) => {
                let hot = plan.hot.iter().any(|h| *h);
                let resident = plan.mode == MergeReadMode::Resident;
                let fetched = plan.mode == MergeReadMode::FetchPerPass;
                note("resident", resident && !hot);
                note("resident with a hot stream", resident && hot);
                note("fetch-per-pass", fetched && !hot);
                note("fetch-per-pass with a hot stream", fetched && hot);
                note(
                    "cursor above the floor",
                    plan.mode == MergeReadMode::Cursor && setup.ceiling >= setup.floor,
                );
                note("a ceiling of 0", setup.ceiling == 0);
                note(
                    "a ceiling below the floor",
                    setup.ceiling > 0 && setup.ceiling < setup.floor,
                );
                note("a raw term that counts", d3_resident != d3_fetched);
            }
            Err(e) => {
                let e = e.to_string();
                note("a stream pass failure", e.contains("SKIP_IDX"));
                note("a row group pass failure", e.contains("PAGE_DIR"));
            }
        }
    }
    let missed: Vec<_> = seen.iter().filter(|(_, n)| **n < 3).collect();
    assert!(missed.is_empty(), "reached under 3 times: {missed:?}");
    assert_eq!(seen.len(), 14, "{seen:?}");
}

/// 64 inputs over 200 streams, each input carrying about two thirds of them
/// in up to 12 blocks of differing figures.
fn large_fixture() -> Vec<InputShape> {
    let mut state = 0x5418u64;
    let mut draw = move |below: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % below
    };
    (0..64)
        .map(|_| {
            let streams: BTreeSet<u8> = (0..200u8).filter(|_| draw(3) != 0).collect();
            let count = 1 + draw(12);
            let per_block = (streams.len() as u64).div_ceil(count);
            let blocks = (0..count)
                .map(|b| {
                    let min_ts = draw(5_000) as i64;
                    Block {
                        first_ref: (b * per_block) as u32,
                        last_ref: ((b + 1) * per_block + draw(4)) as u32,
                        min_ts,
                        max_ts: min_ts + draw(900) as i64,
                        rows: 1 + draw(3_000) as u32,
                    }
                })
                .collect();
            InputShape {
                streams,
                blocks,
                per_group: 1 + draw(3) as usize,
                damage: Damage::None,
            }
        })
        .collect()
}

/// On 64 inputs by 200 streams the plan is the replaced loop's at every thread
/// count, in each read mode, with streams of more than one reservation batch.
#[tokio::test]
async fn a_large_fixture_plans_the_same_at_every_thread_count() {
    let inputs = large_fixture();
    let case = |(ceiling, floor)| Case {
        inputs: inputs.clone(),
        absent: BTreeSet::new(),
        part: None,
        width_ns: 1_000,
        budget: 20_000_000,
        floor,
        ceiling,
        concurrency: 4,
    };
    let mut modes = BTreeSet::new();
    for shape in [
        (Ceiling::Zero, 65_536),
        (Ceiling::Resident(0), 65_536),
        (Ceiling::Resident(1), 65_536),
        (Ceiling::UnderResident, 1 << 30),
        (Ceiling::Huge, 65_536),
    ] {
        let setup = case(shape).setup();
        assert_eq!((setup.catalogs.len(), setup.stream_ids.len()), (64, 200));
        let oracle = setup.matches_the_oracle().await.expect("the fixture plans");
        modes.insert(oracle.plan.mode.name());
        let whole: u64 = oracle.plan.estimates.iter().sum();
        assert!(whole > 20 * setup.config.merge_cursor_budget_bytes);
    }
    assert_eq!(modes.len(), 3, "{modes:?}");
}

/// Ten inputs over 40 streams. Input `i` carries streams `4i` to `4i + 3`,
/// and inputs 0 to 8 also list stream 39 with no block for it: 40 visits in
/// 49 directory entries.
fn sparse_fixture() -> Setup {
    let inputs = (0..10u8)
        .map(|i| InputShape {
            streams: (4 * i..4 * i + 4).chain([39]).collect(),
            blocks: vec![Block {
                first_ref: 0,
                last_ref: 3,
                min_ts: 0,
                max_ts: 10,
                rows: 100,
            }],
            per_group: 1,
            damage: Damage::None,
        })
        .collect();
    Case {
        inputs,
        absent: BTreeSet::new(),
        part: None,
        width_ns: 1,
        budget: u64::MAX,
        floor: 1,
        ceiling: Ceiling::Huge,
        concurrency: 4,
    }
    .setup()
}

/// What a visit costs in reader calls. The replaced loop asked every input
/// for every merged stream's ts bounds, 400 calls, and for the blocks of the
/// 40 it carries, after the row group pass had asked for the blocks of each of
/// the 49 directory entries: 489 calls. The plan now makes the 49 and no
/// other, on the calling thread or on 3.
#[tokio::test]
async fn the_plan_calls_the_reader_once_per_directory_entry() {
    let setup = sparse_fixture();
    assert_eq!((setup.catalogs.len(), setup.stream_ids.len()), (10, 40));
    let mut calls = ReaderCalls::default();
    let oracle = setup.oracle_counted(&mut calls).expect("oracle");
    assert_eq!(
        calls,
        ReaderCalls {
            ts_bounds: 10 * 40,
            stream_blocks: 49 + 40,
        }
    );
    let visits: usize = oracle.plan.stream_blocks.iter().map(Vec::len).sum();
    assert_eq!(visits, 40);

    let calls = || STREAM_BLOCKS_CALLS.with(std::cell::Cell::get);
    let before = calls();
    assert!(setup.plan_here().expect("plan") == oracle.plan);
    assert_eq!(calls() - before, 49);
    let before = calls();
    let (plan, _) = setup.plan_on(&UnitCpu::off(), 3).await.expect("plan");
    assert!(plan == oracle.plan);
    assert_eq!(calls() - before, 49);
}

/// Ten inputs that carry streams 0 to 11. In input 3 only stream 5 has a block
/// past the block count, in inputs 7 and 8 only stream 2.
fn failing_fixture() -> Setup {
    let block = |first_ref, last_ref| Block {
        first_ref,
        last_ref,
        min_ts: 0,
        max_ts: 10,
        rows: 100,
    };
    let inputs = (0..10)
        .map(|i| {
            let failing = match i {
                3 => Some(5),
                7 | 8 => Some(2),
                _ => None,
            };
            InputShape {
                streams: (0..12).collect(),
                blocks: std::iter::once(block(0, 11))
                    .chain(failing.map(|s| block(s, s)))
                    .collect(),
                per_group: 1,
                damage: failing.map_or(Damage::None, |_| Damage::RowsCut(1)),
            }
        })
        .collect();
    Case {
        inputs,
        absent: BTreeSet::new(),
        part: None,
        width_ns: 1,
        budget: u64::MAX,
        floor: 1,
        ceiling: Ceiling::Huge,
        concurrency: 4,
    }
    .setup()
}

/// With several failing visits the error is the replaced loop's: the first
/// stream in stream order, and that stream's first input, though a later
/// stream fails on an earlier input. On one run of all 12 streams and on runs
/// of one stream at 3 threads.
#[tokio::test]
async fn the_first_failing_stream_gives_the_error_at_every_thread_count() {
    let setup = failing_fixture();
    let first = UnframedBlock {
        stream: 2,
        input: 7,
    };
    let here = setup.prepared().expect("prepared").stream_figures();
    assert_eq!(here.expect_err("stream 2 fails"), first);
    for workers in [1, 2, 3, 8] {
        let priced = setup
            .prepared()
            .expect("prepared")
            .stream_figures_off_task(&UnitCpu::off(), workers)
            .await
            .expect("no worker panicked");
        assert_eq!(priced.expect_err("stream 2 fails"), first, "{workers}");
    }
    assert!(setup.matches_the_oracle().await.is_err());
}

/// Streams out of order or repeated are refused, not mispriced.
#[test]
fn streams_out_of_order_are_refused() {
    let setup = sparse_fixture();
    for streams in [vec![id(2), id(1)], vec![id(1), id(1)]] {
        let setup = Setup {
            stream_ids: streams,
            ..setup.with_ceiling(HUGE)
        };
        let error = setup.plan_here().expect_err("refused").to_string();
        assert!(error.contains("not strictly ascending"), "{error}");
    }
}

/// A budget of `permits` share permits on a process of its own.
fn budgeted(permits: usize, probe: StepProbe) -> (UnitCpu, Arc<UnitCpuBudget>, Arc<StepProbe>) {
    let cpu = UnitCpu::budgeted(UnitCpuBudget::new(
        permits,
        Arc::new(ProcessCpu::default()),
        Arc::new(InstantClock::new()),
    ));
    let budget = Arc::clone(cpu.budget().expect("budget"));
    let probe = Arc::new(probe);
    (cpu.with_probe(Arc::clone(&probe)), budget, probe)
}

/// Asked for more workers than the budget has permits, the plan never runs
/// more steps than permits, on a budget of 1 and of 3. The probe holds the
/// first `permits` steps inside until another waits for a permit, so the
/// extra worker did ask while every permit was held. No step runs on the
/// calling thread, and every permit is back at the end.
#[tokio::test]
async fn the_plan_never_runs_more_steps_than_the_budget_has_permits() {
    let setup = sparse_fixture();
    let oracle = setup.oracle().expect("oracle");
    for permits in [1, 3] {
        let workers = permits + 1;
        let (cpu, budget, probe) = budgeted(permits, StepProbe::holding(permits));
        let (plan, used) = setup.plan_on(&cpu, workers).await.expect("plan");
        assert!(plan == oracle.plan, "{permits} permits");
        assert_eq!(used, workers);
        let report = probe.report();
        assert!(!report.timed_out, "{report:?}");
        assert_eq!(report.peak, permits, "{report:?}");
        assert_eq!(report.home_steps, 0, "{report:?}");
        assert_eq!(budget.snapshot().peak_running, permits as u64);
        assert_eq!(
            budget.granted(),
            workers as u64 + 1,
            "one permit per worker and one for the choice of read mode"
        );
        assert_eq!((budget.running(), budget.free_permits()), (0, permits));
    }
}

/// A unit's plan runs one worker per permit when its budget has fewer permits
/// than the share has cores, one per core of its share when it has no budget,
/// and stays on the calling task below the threshold, where it builds no
/// budget.
#[tokio::test]
async fn a_unit_plans_on_its_share_and_permits_from_the_threshold_on() {
    let setup = sparse_fixture();
    let config = CompactorConfig {
        merge_resident_ceiling_bytes: Some(HUGE),
        rlog_l1_part_memory_target_bytes: Some(1),
        ..setup.config.clone()
    };
    let oracle = setup.oracle().expect("oracle");
    let unit = async |min_visits: usize, share: usize, cpu: Option<UnitCpu>| {
        OFFLOAD_MIN_VISITS_OVERRIDE.with(|o| o.set(Some(min_visits)));
        let unit = plan_unit_merge(
            &config,
            &setup.catalogs,
            &setup.stream_ids,
            setup.width_ns,
            share,
            || cpu.expect("a plan on the unit's task builds no budget"),
            None,
        )
        .await;
        OFFLOAD_MIN_VISITS_OVERRIDE.with(|o| o.set(None));
        let unit = unit.expect("plan");
        assert!(unit.plan == oracle.plan);
        unit.stream_workers
    };
    assert_eq!(unit(41, 8, None).await, 1, "40 visits are below 41");
    assert_eq!(unit(40, 3, Some(UnitCpu::off())).await, 3);
    for permits in [1usize, 3] {
        let (cpu, budget, probe) = budgeted(permits, StepProbe::counting());
        assert_eq!(unit(40, 8, Some(cpu)).await, permits);
        assert!(budget.snapshot().peak_running <= permits as u64);
        assert_eq!(budget.granted(), permits as u64 + 1);
        assert_eq!(probe.report().home_steps, 0);
        assert_eq!((budget.running(), budget.free_permits()), (0, permits));
    }
    let (cpu, budget, probe) = budgeted(1, StepProbe::counting());
    assert_eq!(unit(40, 1, Some(cpu)).await, 1, "a share of one core");
    assert_eq!(budget.granted(), 2);
    assert_eq!(probe.report().home_steps, 0, "off the unit's task");
}

/// A step that panics is the plan's error, whichever step it is, and the plan
/// returns only once every step it started has returned: on one permit, the
/// two workers queued behind the first have both had it. A failing visit does
/// the same.
#[tokio::test]
async fn a_failed_step_is_the_plans_error_and_leaves_no_step_running() {
    const WORKERS: u64 = 3;
    let setup = sparse_fixture();
    for (step, granted) in [(1, WORKERS), (3, WORKERS), (4, WORKERS + 1)] {
        let (cpu, budget, probe) = budgeted(1, StepProbe::panicking_at(step));
        let error = setup
            .plan_on(&cpu, WORKERS as usize)
            .await
            .expect_err("a step panicked");
        assert!(matches!(error, MaintainError::Invariant(_)), "{error:?}");
        assert!(error.to_string().contains(PROBE_PANIC), "{error}");
        assert_eq!(budget.granted(), granted, "step {step}");
        assert_eq!(probe.report().entered, granted, "step {step}");
        assert_eq!((budget.running(), budget.free_permits()), (0, 1));
    }

    let probe = Arc::new(StepProbe::panicking_at(2));
    let cpu = UnitCpu::off().with_probe(Arc::clone(&probe));
    let error = setup.plan_on(&cpu, 3).await.expect_err("a step panicked");
    assert!(error.to_string().contains(PROBE_PANIC), "{error}");
    assert_eq!(probe.report().entered, WORKERS, "every worker was joined");

    let (cpu, budget, _) = budgeted(1, StepProbe::counting());
    let error = failing_fixture()
        .plan_on(&cpu, WORKERS as usize)
        .await
        .expect_err("stream 2 fails");
    assert!(
        error.to_string().contains("SKIP_IDX block count"),
        "{error}"
    );
    assert_eq!(budget.granted(), WORKERS, "no read mode was chosen");
    assert_eq!((budget.running(), budget.free_permits()), (0, 1));
}
