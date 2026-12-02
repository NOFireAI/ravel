//! Peak resident memory of objects mode of `metricsbench_series_classes` on
//! each analysis path (issue #4146).
//!
//! Each path runs in its own child process (this test binary started again
//! with this test's name), which reports its `VmHWM`: glibc keeps freed heap
//! for reuse, so a second path measured in the same process would show
//! almost no growth whatever it allocated.
#![cfg(target_os = "linux")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Instant;

use ravel_bench::metrics_holders::ListedObject;
use ravel_bench::metrics_series_classes::{ObjectsPath, run_objects_at};
use ravel_bench::segment_support::build_segment_v5;
use ravel_catalog::{KeyIndexLeafEntry, KeyIndexLeafLimits, encoded_entry_len};
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantId};

const TEST_NAME: &str = "streaming_objects_mode_peaks_under_32_bytes_per_holder_pair";
const PATH_VAR: &str = "RAVEL_SERIES_CLASSES_MEMORY_PATH";
const DIR_VAR: &str = "RAVEL_SERIES_CLASSES_MEMORY_DIR";
const CEILING_VAR: &str = "RAVEL_SERIES_CLASSES_MEMORY_CEILING";

const SHARDS: u32 = 4;
const OBJECTS_PER_SHARD: u64 = 250;
const SERIES_PER_SHARD: u64 = 6_000;
/// Objects of its shard each series is missing from, seeded per series.
const DROPPED_PER_SERIES: usize = 3;

/// The streaming path's bound: bytes per holder pair, plus a fixed allowance
/// for the process, one object's bytes and one leaf's window.
const BYTES_PER_PAIR: u64 = 32;
const FIXED_BYTES: u64 = 96 << 20;

fn splitmix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The objects of its shard series `n` is missing from.
fn dropped(n: u64) -> BTreeSet<u64> {
    let mut out = BTreeSet::new();
    let mut draw = 0u64;
    while out.len() < DROPPED_PER_SERIES {
        out.insert(splitmix(n.wrapping_mul(64) + draw) % OBJECTS_PER_SHARD);
        draw += 1;
    }
    out
}

fn vm_hwm_kb() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").expect("read /proc/self/status");
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|rest| rest.trim().strip_suffix("kB"))
        .and_then(|kb| kb.trim().parse().ok())
        .expect("a VmHWM line in kB")
}

fn read_list(dir: &Path) -> Vec<ListedObject> {
    std::fs::read_to_string(dir.join("list.jsonl"))
        .expect("read list")
        .lines()
        .map(|line| serde_json::from_str(line).expect("list line"))
        .collect()
}

/// Writes the fixture under `dir` and returns its holder pairs and a body
/// ceiling of a twelfth of `class_objects`' body, at which it takes at
/// least 8 leaves (the test asserts the count each child reports).
fn write_fixture(dir: &Path) -> (u64, u64) {
    let tenant = TenantId::new("series-classes-memory");
    let mut objects: Vec<(u32, u64)> = Vec::new();
    for shard in 0..SHARDS {
        for seq in 1..=OBJECTS_PER_SHARD {
            objects.push((shard, seq));
        }
    }
    let series_of = |shard: u32, i: u64| -> (SeriesId, LabelSet) {
        let n = u64::from(shard) * SERIES_PER_SHARD + i;
        let name = format!("m{}", n % 97);
        let labels = LabelSet::new(vec![
            Label {
                name: "__name__".into(),
                value: name.clone(),
            },
            Label {
                name: "a".into(),
                value: (n % 13).to_string(),
            },
            Label {
                name: "b".into(),
                value: n.to_string(),
            },
            Label {
                name: "c".into(),
                value: shard.to_string(),
            },
        ])
        .expect("labels");
        let id = SeriesId::compute(&tenant, &name, &labels).expect("id");
        (id, labels)
    };
    let series: Vec<Vec<(SeriesId, LabelSet, BTreeSet<u64>)>> = (0..SHARDS)
        .map(|shard| {
            (0..SERIES_PER_SHARD)
                .map(|i| {
                    let (id, labels) = series_of(shard, i);
                    (id, labels, dropped(u64::from(shard) * SERIES_PER_SHARD + i))
                })
                .collect()
        })
        .collect();

    let objects_dir = dir.join("objects");
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    let keys: Vec<String> = std::thread::scope(|scope| {
        let handles: Vec<_> = objects
            .chunks(objects.len().div_ceil(threads))
            .map(|chunk| {
                let series = &series;
                let tenant = &tenant;
                let objects_dir = &objects_dir;
                scope.spawn(move || {
                    let mut keys = Vec::new();
                    for &(shard, seq) in chunk {
                        let raw = series[shard as usize]
                            .iter()
                            .filter(|(_, _, dropped)| !dropped.contains(&(seq - 1)))
                            .map(|(id, labels, _)| {
                                (
                                    *id,
                                    labels.clone(),
                                    vec![Sample {
                                        ts_ns: 1,
                                        value: 1.0,
                                    }],
                                )
                            })
                            .collect();
                        let key = ravel_commit::keys::data_key(
                            &tenant.hash(),
                            Signal::Metrics,
                            shard,
                            uuid::Uuid::from_bytes([shard as u8 + 1; 16]),
                            1,
                            seq,
                            &[seq as u8; 32],
                        )
                        .expect("key");
                        let path = objects_dir.join(&key);
                        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
                        std::fs::write(&path, build_segment_v5(raw).bytes.as_ref())
                            .expect("write object");
                        keys.push(key);
                    }
                    keys
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().expect("fixture thread"))
            .collect()
    });
    let mut lines = String::new();
    for key in keys {
        let listed = ListedObject {
            key,
            level: "L0".to_string(),
            min_event_ts_ns: 0,
            max_event_ts_ns: 0,
        };
        lines.push_str(&serde_json::to_string(&listed).expect("json"));
        lines.push('\n');
    }
    std::fs::write(dir.join("list.jsonl"), lines).expect("write list");

    // Part order is (shard, writer, epoch, seq) with one writer per shard,
    // so the object at seq s of shard h is ordinal h * OBJECTS_PER_SHARD +
    // s - 1. A class is a distinct holder set; its class_objects body does
    // not depend on its number.
    let mut pairs = 0u64;
    let mut class_sets: BTreeSet<(u32, Vec<u64>)> = BTreeSet::new();
    for (shard, shard_series) in series.iter().enumerate() {
        for (_, _, dropped) in shard_series {
            pairs += OBJECTS_PER_SHARD - dropped.len() as u64;
            class_sets.insert((shard as u32, dropped.iter().copied().collect()));
        }
    }
    let mut body = 0u64;
    for (shard, dropped) in &class_sets {
        for seq in 0..OBJECTS_PER_SHARD {
            if !dropped.contains(&seq) {
                body += encoded_entry_len(&KeyIndexLeafEntry {
                    key8: [0; 8],
                    entry_ordinal: u64::from(*shard) * OBJECTS_PER_SHARD + seq,
                    blocks: vec![0],
                });
            }
        }
    }
    let series_count = u64::from(SHARDS) * SERIES_PER_SHARD;
    assert!(
        class_sets.len() as u64 * 5 >= series_count * 4,
        "classes {} of {series_count} series",
        class_sets.len()
    );
    (pairs, body / 12)
}

fn child(path: &str, dir: &Path, ceiling: u64) {
    let path = match path {
        "streaming" => ObjectsPath::Streaming,
        "whole" => ObjectsPath::WholeLoad,
        other => panic!("unknown path {other}"),
    };
    let listed = read_list(dir);
    let objects_dir = dir.join("objects");
    let run = run_objects_at(
        &listed,
        |key| std::fs::read(objects_dir.join(key)).map_err(|e| format!("{key}: {e}")),
        &KeyIndexLeafLimits {
            max_body_bytes: ceiling,
        },
        path,
    )
    .expect("objects mode");
    let hwm = vm_hwm_kb();
    println!(
        "CLASS_OBJECTS_LEAVES {}",
        run.report.today.class_objects.leaves
    );
    println!("HOLDER_PAIRS {}", run.report.holder_incidence);
    println!("CLASSES {}", run.report.classes);
    println!("VMHWM_KB {hwm}");
}

/// Runs this test in a child process on `path` and returns its figures.
fn run_child(path: &str, dir: &Path, ceiling: u64) -> (u64, u64, u64, u64) {
    let output = std::process::Command::new(std::env::current_exe().expect("current exe"))
        .args([TEST_NAME, "--exact", "--nocapture"])
        .env(PATH_VAR, path)
        .env(DIR_VAR, dir)
        .env(CEILING_VAR, ceiling.to_string())
        .output()
        .expect("start the child");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "{path} child failed: {}\nstdout: {stdout}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let figure = |name: &str| -> u64 {
        let prefix = format!("{name} ");
        let values: Vec<&str> = stdout
            .lines()
            .filter_map(|line| line.strip_prefix(prefix.as_str()))
            .collect();
        assert_eq!(
            values.len(),
            1,
            "{path} child: {name} printed {} times\n{stdout}",
            values.len()
        );
        values[0].trim().parse().expect("a number")
    };
    (
        figure("VMHWM_KB"),
        figure("HOLDER_PAIRS"),
        figure("CLASS_OBJECTS_LEAVES"),
        figure("CLASSES"),
    )
}

/// M: on a fixture of about 5.9 million holder pairs (24,000 series, each
/// in 247 of its shard's 250 objects, 4 label pairs each, nearly every
/// series its own class), objects mode on the streaming path peaks at no
/// more than 32 B per holder pair plus 96 MiB of resident memory, and the
/// whole-load path peaks above that bound.
#[test]
fn streaming_objects_mode_peaks_under_32_bytes_per_holder_pair() {
    if let Ok(path) = std::env::var(PATH_VAR) {
        let dir = PathBuf::from(std::env::var(DIR_VAR).expect("fixture dir"));
        let ceiling = std::env::var(CEILING_VAR)
            .expect("ceiling")
            .parse()
            .expect("ceiling");
        child(&path, &dir, ceiling);
        return;
    }

    let started = Instant::now();
    let dir = tempfile::tempdir().expect("tempdir");
    let (pairs, ceiling) = write_fixture(dir.path());
    let built = started.elapsed();
    assert!(pairs >= 5_000_000, "holder pairs {pairs}");
    let bound_kb = (BYTES_PER_PAIR * pairs + FIXED_BYTES) / 1024;

    let (streaming_kb, streaming_pairs, streaming_leaves, classes) =
        run_child("streaming", dir.path(), ceiling);
    let (whole_kb, whole_pairs, whole_leaves, whole_classes) =
        run_child("whole", dir.path(), ceiling);
    eprintln!(
        "M: {pairs} holder pairs, {classes} classes, ceiling {ceiling} B, class_objects \
         leaves {streaming_leaves}; VmHWM streaming {streaming_kb} kB ({:.1} B per pair), \
         whole load {whole_kb} kB ({:.1} B per pair); bound {bound_kb} kB; fixture built in \
         {:.1} s, total {:.1} s",
        streaming_kb as f64 * 1024.0 / pairs as f64,
        whole_kb as f64 * 1024.0 / pairs as f64,
        built.as_secs_f64(),
        started.elapsed().as_secs_f64()
    );
    assert_eq!(streaming_pairs, pairs, "streaming holder pairs");
    assert_eq!(whole_pairs, pairs, "whole-load holder pairs");
    assert_eq!(whole_classes, classes, "class counts");
    assert!(
        streaming_leaves >= 8 && whole_leaves == streaming_leaves,
        "class_objects leaves: streaming {streaming_leaves}, whole {whole_leaves}"
    );
    assert!(
        streaming_kb <= bound_kb,
        "streaming VmHWM {streaming_kb} kB over the {bound_kb} kB bound"
    );
    assert!(
        whole_kb > bound_kb,
        "whole-load VmHWM {whole_kb} kB not above the {bound_kb} kB bound"
    );
}
