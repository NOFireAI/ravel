//! Issue #5014 (ADR-5007): the cursor merge ([`merge_cursor_batch`]) and the
//! stream pass ([`run_stream_pass`]) pick their next row from a [`HeadHeap`]
//! instead of scanning every head per row. Each merge here runs twice on the
//! same catalogs, once through the heap and once through the linear-scan
//! reference ([`scan_reference`]), and the two must emit the same record
//! sequence and write the same part bytes.

use super::*;

const BASE: i64 = 20_000 * 24 * NS_PER_HOUR;
const STREAMS: u32 = 3;
const ROWS: i64 = 4;

/// `inputs` inputs heavily overlapping in time, each carrying up to
/// [`STREAMS`] streams of [`ROWS`] rows in two-record blocks, so a head is
/// refilled across blocks. Input `i` carries no row of stream `s` when
/// `(i + s) % 7 == 3`, and with more than one input, input 1 carries one row
/// of stream 0 and nothing else, the emptiest input a bucket can hold: the
/// writer refuses an object with no record.
///
/// Unkeyed, every input writes the same timestamps, so the merge order rests
/// on the `input_index` tie-break alone. Keyed (`k` at a one-hour width),
/// row `r` of every input falls in hour `r / 2`, and input `i` writes it
/// `inputs - i` microseconds into its slot: a bucket holds rows of every
/// input at different timestamps, in descending input order.
fn overlapping_inputs(inputs: u32, keyed: bool) -> Vec<L0Input> {
    let cfg = RlogConfig {
        block_target_records: 2,
        group_target_blocks: 2,
        ..RlogConfig::default()
    };
    let clustering = keyed.then(|| (keyed_on_k(footer::SortBucketWidth::OneHour), 1));
    (0..inputs)
        .map(|i| {
            let sparse = inputs > 1 && i == 1;
            let rows = if sparse { 1 } else { ROWS };
            let records = (0..STREAMS)
                .filter(|s| (i + s) % 7 != 3 && !(sparse && *s != 0))
                .flat_map(|s| {
                    (0..rows).map(move |r| {
                        let ts = if keyed {
                            BASE + (r / 2) * NS_PER_HOUR
                                + (r % 2) * 1_000_000_000
                                + i64::from(inputs - i) * 1_000
                        } else {
                            BASE + r * 10
                        };
                        record(
                            s,
                            ts,
                            &format!("in{i} s{s} r{r}"),
                            vec![(
                                "k".to_string(),
                                AttrValue::Str(["a", "b"][(r % 2) as usize].into()),
                            )],
                        )
                    })
                })
                .collect();
            L0Input {
                records,
                cfg,
                clustering: clustering.clone(),
            }
        })
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Selection {
    Heap,
    Scan,
}

/// One merge's emitted records in order, its parts' keys and bytes, its
/// stream passes, and the head keys it computed.
struct Merged {
    records: Vec<LogRecord>,
    parts: Vec<(String, Bytes)>,
    passes: u64,
    key_computations: u64,
}

async fn merge(
    store: &MemoryStore,
    catalogs: &[RlogInputCatalog],
    config: &CompactorConfig,
    selection: Selection,
) -> Merged {
    let ledger = RequestLedger::new();
    let config = CompactorConfig {
        request_ledger: Some(ledger.clone()),
        ..config.clone()
    };
    let mut records = Vec::new();
    let mut keep = |r: &LogRecord| -> Result<bool> {
        records.push(r.clone());
        Ok(true)
    };
    SCAN_REFERENCE.with(|s| s.set(selection == Selection::Scan));
    HEAD_KEY_COMPUTATIONS.with(|n| n.set(0));
    let out = merge_catalogs(
        store,
        &config,
        &bucket(),
        catalogs,
        &[0u8; 32],
        Vec::new(),
        Vec::new(),
        false,
        true,
        RangeCut::Off,
        CountIndexChoice::Off,
        &mut keep,
    )
    .await;
    SCAN_REFERENCE.with(|s| s.set(false));
    let key_computations = HEAD_KEY_COMPUTATIONS.with(std::cell::Cell::get);
    let out = out.expect("merge");
    assert_eq!(out.input_record_count, records.len() as u64);
    assert_eq!(out.output_record_count, records.len() as u64);
    Merged {
        records,
        parts: out
            .parts
            .into_iter()
            .map(|p| (p.key, p.bytes.expect("retained part bytes")))
            .collect(),
        passes: ledger.report().merge_passes,
        key_computations,
    }
}

#[derive(Clone, Copy, Debug)]
enum Route {
    CursorOverlap,
    CursorEager,
    Pass,
}

const ROUTES: [Route; 3] = [Route::CursorOverlap, Route::CursorEager, Route::Pass];

/// The config that sends every stream down `route`, with a cursor budget
/// that keeps 1 024 inputs in one reservation batch.
fn route_config(route: Route) -> CompactorConfig {
    let base = CompactorConfig {
        rlog_l1_part_memory_target_bytes: Some(FLOOR),
        input_read_concurrency: 4,
        geometry_floor_decoded_rows: 0,
        merge_cursor_budget_bytes: 1 << 40,
        ..CompactorConfig::default()
    };
    match route {
        Route::CursorOverlap => CompactorConfig {
            merge_resident_ceiling_bytes: Some(0),
            merge_admission: AdmissionMode::Overlap,
            ..base
        },
        Route::CursorEager => CompactorConfig {
            merge_resident_ceiling_bytes: Some(0),
            merge_admission: AdmissionMode::EagerAll,
            ..base
        },
        Route::Pass => CompactorConfig {
            merge_resident_ceiling_bytes: None,
            ..base
        },
    }
}

/// The index of the first record two sequences differ at, for a failure
/// message that does not print thousands of records.
fn first_difference(a: &[LogRecord], b: &[LogRecord]) -> Option<usize> {
    (0..a.len().max(b.len())).find(|&i| a.get(i) != b.get(i))
}

/// Seeds `inputs` and returns the store and its catalogs in input order.
async fn seeded(inputs: &[L0Input]) -> (MemoryStore, Vec<RlogInputCatalog>) {
    let store = MemoryStore::new();
    let keys = seed_inputs(&store, inputs).await;
    let catalogs = catalogs_of(&store, &keys).await;
    (store, catalogs)
}

/// At k = 1, 2, 64 and 1 024 inputs, unkeyed and keyed, through the
/// cursor merge under both admission modes and through the stream pass, the
/// heap merge emits the scan reference's record sequence and writes its part
/// keys and bytes.
///
/// Demonstrated red against:
/// - a heap keyed by the raw timestamp (`head_bucket(ts, width_ns)` in
///   [`HeadHeap::push`] changed to `ts`, or only the stream pass's pushes
///   given a width of 1): the keyed sequences differ at k = 2, on the cursor
///   route and on the pass route respectively;
/// - a heap that is pushed at admission only (the `heads.push` after the
///   refill in [`merge_cursor_batch`] removed): at k = 1 the cursor merge
///   emits 3 rows of 12, one per stream; with only the `queue.push` after
///   `input.pop` in [`run_stream_pass`] removed, the pass fails with "stream
///   pass left rows of an earlier stream unemitted".
#[tokio::test]
async fn heap_merge_output_identical_to_scan_merge() {
    for k in [1u32, 2, 64, 1_024] {
        for keyed in [false, true] {
            let inputs = overlapping_inputs(k, keyed);
            let total: usize = inputs.iter().map(|i| i.records.len()).sum();
            let (store, catalogs) = seeded(&inputs).await;
            let width = OutputClustering::from_inputs(&catalogs).merge_width_ns;
            assert_eq!(
                width,
                if keyed { NS_PER_HOUR } else { 1 },
                "k={k} keyed={keyed}"
            );
            for route in ROUTES {
                let config = route_config(route);
                let heap = merge(&store, &catalogs, &config, Selection::Heap).await;
                let scan = merge(&store, &catalogs, &config, Selection::Scan).await;
                let at = format!("k={k} keyed={keyed} {route:?}");
                match route {
                    Route::Pass => assert!(heap.passes >= 1, "{at}: no stream pass ran"),
                    Route::CursorOverlap | Route::CursorEager => {
                        assert_eq!(heap.passes, 0, "{at}: a stream pass ran")
                    }
                }
                assert_eq!(scan.passes, heap.passes, "{at}");
                assert_eq!(heap.records.len(), total, "{at}");
                assert_eq!(
                    first_difference(&heap.records, &scan.records),
                    None,
                    "{at}: the emitted sequences differ"
                );
                assert!(heap.parts == scan.parts, "{at}: the part bytes differ");
                assert!(!heap.parts.is_empty(), "{at}");
                // The fixture shows the property each wrong order breaks.
                let pairs = heap
                    .records
                    .windows(2)
                    .filter(|w| w[0].stream_id == w[1].stream_id);
                if keyed && k > 2 {
                    assert!(
                        pairs.clone().any(|w| w[0].ts_ns > w[1].ts_ns
                            && w[0].ts_ns.div_euclid(width) == w[1].ts_ns.div_euclid(width)),
                        "{at}: no bucket emitted out of raw ts order"
                    );
                }
                if !keyed && k > 2 {
                    assert!(
                        pairs
                            .clone()
                            .any(|w| w[0].ts_ns == w[1].ts_ns && w[0].body != w[1].body),
                        "{at}: no equal-ts tie across inputs"
                    );
                }
            }
        }
    }
}

/// At k = 1 024 inputs, the heap merge computes at most
/// `2 + 2 * ceil(log2 k)` head keys per emitted row on each route, and the
/// scan reference computes more on the same inputs, so the bound separates
/// the two.
///
/// What it pins: no head's key is recomputed for every emitted row, which is
/// what made the scan linear in k. It counts key computations
/// (`head_bucket` calls), not heap comparisons, so it does not by itself
/// show a pop is O(log k). A selection that scanned cached keys would pass
/// it. Order equality is pinned by
/// `heap_merge_output_identical_to_scan_merge`, and cost per row against
/// the input count by the re-measure on #5015.
///
/// Demonstrated red against the scan selection in production (`scan: false`
/// in [`HeadHeap::new`] changed to `scan: true`): the heap legs compute over
/// a thousand keys per row.
#[tokio::test]
async fn heap_merge_recomputes_no_key_per_row() {
    let k: u32 = 1_024;
    let bound = 2 + 2 * u64::from(k.next_power_of_two().trailing_zeros());
    assert_eq!(bound, 22);
    for keyed in [false, true] {
        let inputs = overlapping_inputs(k, keyed);
        let (store, catalogs) = seeded(&inputs).await;
        for route in ROUTES {
            let config = route_config(route);
            let at = format!("keyed={keyed} {route:?}");
            let heap = merge(&store, &catalogs, &config, Selection::Heap).await;
            let scan = merge(&store, &catalogs, &config, Selection::Scan).await;
            let rows = heap.records.len() as u64;
            assert!(rows > 0, "{at}");
            assert!(
                heap.key_computations <= bound * rows,
                "{at}: heap computed {} keys for {rows} rows",
                heap.key_computations
            );
            assert!(
                scan.key_computations > bound * rows,
                "{at}: scan computed {} keys for {rows} rows",
                scan.key_computations
            );
        }
    }
}
