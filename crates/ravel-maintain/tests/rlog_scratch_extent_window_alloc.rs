//! `ExtentReader::read_entries` allocates for the entries it is given and
//! nothing in proportion to the rest of their range, so the scatter route
//! bounds a stream window's memory by the entries it passes (#4947).
//!
//! It counts through `stats_alloc`'s instrumented global allocator, which
//! counts every thread, so this binary holds this one test only.
#![allow(clippy::expect_used)]

use std::alloc::System;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use ravel_logseg::columnar_batch::ColumnarLogBatch;
use ravel_logseg::{AttrValue, LogRecord, LogStreamId};
use ravel_maintain::rlog_scratch_extent::{
    ByteAllowance, ChunkEntry, ExtentConfig, ExtentReader, ExtentWriter, StreamKey,
};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

fn stream() -> StreamKey {
    StreamKey {
        ordinal: 0,
        id: LogStreamId([0x5a; 16]),
    }
}

/// One stream, `fragments` fragments of eight rows from inputs 0, 1, ...
/// Every input carries the same rows and source ordinals, so every frame is
/// the same bytes and a window of `k` entries holds the same bytes whatever
/// range it comes from.
fn reader(unit: &Path, fragments: u32) -> ExtentReader {
    let config = ExtentConfig {
        buffer_budget_bytes: 64 << 10,
        extent_target_bytes: 1 << 20,
        directory_memory_budget_bytes: 1 << 30,
        zstd_level: Some(1),
        ..ExtentConfig::default()
    };
    let mut w = ExtentWriter::create(
        unit,
        std::iter::once(0..1).collect(),
        config,
        Arc::new(ByteAllowance::new(u64::MAX)),
    )
    .expect("writer");
    let records: Vec<LogRecord> = (0..8)
        .map(|i| LogRecord {
            stream_id: stream().id,
            stream_attrs: b"service=window".to_vec(),
            ts_ns: 1_000 + i,
            observed_ts_ns: 1_000 + i,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: format!("row {i} of a window test"),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: vec![("k".into(), AttrValue::Str(format!("v{i}")))],
        })
        .collect();
    let batch = ColumnarLogBatch::try_from_records(&records).expect("batch");
    let source_rows: Vec<u64> = (0..8).collect();
    for input in 0..fragments {
        w.push(stream(), input, &source_rows, &batch).expect("push");
    }
    w.finish().expect("finish")
}

fn unit_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "ravel-scratch-window-alloc-{}-{name}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("unit dir");
    dir
}

/// Bytes allocated while `reader` reads `entries`.
fn allocated(reader: &ExtentReader, entries: &[ChunkEntry]) -> usize {
    let region = Region::new(GLOBAL);
    let fragments = reader.read_entries(entries).expect("read");
    let bytes = region.change().bytes_allocated;
    assert_eq!(fragments.len(), entries.len());
    drop(fragments);
    bytes
}

#[test]
fn a_window_allocates_for_its_entries_not_for_its_range() {
    const SMALL: u32 = 64;
    const LARGE: u32 = 4_096;
    // Scattered over the range and in no particular order.
    const WINDOW: [usize; 8] = [3, 40, 17, 5, 60, 22, 9, 33];
    let unit = unit_dir("a");
    let small = reader(&unit, SMALL);
    let large = reader(&unit, LARGE);
    let small_entries = small.entries(0).expect("entries");
    let large_entries = large.entries(0).expect("entries");
    assert_eq!(small_entries.len(), SMALL as usize);
    assert_eq!(large_entries.len(), LARGE as usize);
    let pick = |entries: &[ChunkEntry]| -> Vec<ChunkEntry> {
        WINDOW.iter().map(|&k| entries[k]).collect()
    };
    let small_window = pick(&small_entries);
    let large_window = pick(&large_entries);
    assert!(
        small_window
            .iter()
            .zip(&large_window)
            .all(|(a, b)| a.len == b.len),
        "the windows hold frames of the same length"
    );

    // A reader keeps its read buffers between calls: the first read on each
    // reader allocates them, the windows after it reuse them.
    let cold = allocated(&small, &small_window);
    let one = allocated(&large, &large_window[..1]);
    let in_small = allocated(&small, &small_window);
    let in_large = allocated(&large, &large_window);
    let whole = allocated(&large, &large_entries);
    let frame = u64::from(large_window[0].len) as usize;
    eprintln!(
        "window of 8: {cold} B cold, {in_small} B from a {SMALL}-chunk range, {in_large} B \
         from a {LARGE}-chunk range; one entry cold {one} B; whole range {whole} B; \
         frame {frame} B"
    );
    // The same window costs the same bytes whatever the range's size.
    assert_eq!(in_small, in_large);
    // It holds at least its own frames, and at most eight cold single-entry
    // reads; reading it again allocates less than its first read.
    assert!(in_large >= WINDOW.len() * frame, "{in_large} B");
    assert!(
        in_large <= WINDOW.len() * one,
        "{in_large} B against {one} B"
    );
    assert!(in_small < cold, "{in_small} B warm against {cold} B cold");
    // The measurement sees range-sized reads: the whole range costs about
    // LARGE / 8 windows.
    assert!(whole >= 256 * in_large, "{whole} B against {in_large} B");

    drop((small, large));
    std::fs::remove_dir_all(&unit).expect("cleanup");
}
