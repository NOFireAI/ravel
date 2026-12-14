//! The body regex pre-check (issue #5172): today's per-cell loop, copied here
//! as the reference, against the kernel's page-level pre-check over one
//! writer-built, decoded block of 8,192 rows.
//!
//! Corpus: log-like bodies of 20 to 200 bytes averaging about 42, mixed case,
//! built from a fixed word list in which `c` and `C` start many words, so the
//! needles' first byte is common. The needle (`charg` under the Q16 regex, or
//! `conn` under `(?i)conn`) is written into about 7% or about 2% of the
//! cells. `plain` stores a value per row (a plain page); `dict` draws the
//! bodies from 2,000 (the first block of four sharing a row group
//! dictionary). `dense` selects every row and `sparse` one row in 64.
//!
//! `reference` is the kernel as it was before the page-level pre-check: one
//! `matches_cell` per selected row, or per dictionary entry a selected row
//! uses. `kernel` is the kernel as it is, which pre-checks the whole page
//! when the selection is dense enough. Throughput is in block rows, so ns per
//! row is the reciprocal of the reported elem/s. Before timing, the rows each
//! one keeps are checked against a naive count.
//!
//! The `body_kernel_density` group times the plain `charg` 7% case at
//! selections of one row in 1 to 64, the page-level pre-check forced on, to
//! place the density threshold. The `body_dict_search` group times the
//! pre-check alone over a dictionary's entries, per entry and per page.

#![allow(clippy::expect_used)]

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use std::hint::black_box;

use ravel_logseg::reader::BodyKernelBench;
use ravel_logseg::stream_attrs_bytes;
use ravel_logseg::{
    AttrValue, BodyMatch, LogRecord, LogStreamId, ObjectIdentity, RlogConfig, RlogWriter,
};
use ravel_types::logstream::log_stream_id;

const ROWS: usize = 8192;
/// Distinct bodies in the dictionary case.
const DICT_VALUES: usize = 2000;
/// Blocks in the dictionary case's row group.
const DICT_BLOCKS: usize = 4;

/// Words of the corpus. Many start with `c` or `C`; none holds `charg` or
/// `conn`, in either case, and none ends in a prefix of either.
const WORDS: &[&str] = &[
    "cache",
    "Cache",
    "client",
    "Client",
    "config",
    "commit",
    "Commit",
    "CPU",
    "call",
    "count",
    "check",
    "cluster",
    "Container",
    "create",
    "closed",
    "cancel",
    "code",
    "cert",
    "chunk",
    "Cursor",
    "cron",
    "copy",
    "cpu=",
    "cold",
    "csv",
    "cgroup",
    "ctx",
    "clear",
    "cookie",
    "request",
    "user",
    "id=42",
    "error",
    "GET",
    "POST",
    "/api/v1/items",
    "200",
    "500",
    "ms",
    "took",
    "the",
    "for",
    "WARN",
    "INFO",
    "status",
    "path",
    "retry",
    "upstream",
    "timeout",
    "ok",
    "done",
    "queue",
    "worker",
    "shard",
    "key=",
    "value",
    "-",
    "|",
    "at",
];

/// The next draw of a deterministic LCG.
fn next(state: &mut u64) -> usize {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    (*state >> 33) as usize
}

/// `n` bodies; body `i` holds `needle` (as one of its case variants, at a
/// word start) when `i % 100 < percent`. Lengths are 20 to 56 bytes for 15
/// in 16 bodies and 64 to about 200 for the rest.
fn bodies(n: usize, needle: &str, percent: usize, seed: u64) -> Vec<String> {
    let mut state = seed;
    let variants = [
        needle.to_owned(),
        needle.to_ascii_uppercase(),
        format!("{}{}", needle[..1].to_ascii_uppercase(), &needle[1..]),
    ];
    (0..n)
        .map(|i| {
            let len = if next(&mut state).is_multiple_of(16) {
                64 + next(&mut state) % 120
            } else {
                20 + next(&mut state) % 37
            };
            let mut words: Vec<String> = Vec::new();
            let mut total = 0;
            while total < len {
                let w = WORDS[next(&mut state) % WORDS.len()];
                total += w.len() + 1;
                words.push(w.to_owned());
            }
            if i % 100 < percent {
                let at = next(&mut state) % words.len();
                let v = &variants[next(&mut state) % variants.len()];
                words[at] = format!("{v}ing");
            }
            let mut body = words.join(" ");
            while body.len() < 20 {
                body.push_str(" ok");
            }
            body
        })
        .collect()
}

fn stream() -> (LogStreamId, Vec<u8>) {
    let resource = vec![("service.name".to_string(), AttrValue::Str("svc".into()))];
    (
        log_stream_id(&resource, "scope", "1", &[]),
        stream_attrs_bytes(&resource, "scope", "1", &[]),
    )
}

/// `blocks` blocks of `ROWS` rows in one row group, record `i` with body
/// `values[pick(i)]`.
fn block_object(
    values: &[String],
    pick: impl Fn(usize) -> usize,
    blocks: usize,
) -> (Vec<u8>, RlogConfig) {
    let cfg = RlogConfig {
        block_target_records: ROWS,
        group_target_blocks: blocks,
        ..RlogConfig::default()
    };
    let identity = ObjectIdentity {
        tenant_hash: [7u8; 16],
        shard: 1,
        writer_id: [9u8; 16],
        writer_epoch: 1,
        writer_seq: 1,
    };
    let (stream_id, stream_attrs) = stream();
    let mut w = RlogWriter::new(cfg, identity);
    for i in 0..ROWS * blocks {
        w.push(LogRecord {
            stream_id,
            stream_attrs: stream_attrs.clone(),
            ts_ns: i as i64,
            observed_ts_ns: i as i64,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: values[pick(i)].clone(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        })
        .expect("push");
    }
    (w.finish().expect("finish"), cfg)
}

/// Today's plain-page loop: one `matches_cell` per selected row.
fn reference_plain(m: &BodyMatch, cells: &[Option<&[u8]>], every: usize) -> usize {
    let mut kept = 0;
    for row in (0..cells.len()).step_by(every) {
        if m.matches_cell(cells[row].unwrap_or_default())
            .expect("match")
        {
            kept += 1;
        }
    }
    kept
}

/// Today's dictionary-page loop: one `matches_cell` per entry a selected row
/// uses, memoised, and one for the absent cell.
fn reference_dict(
    k: &BodyKernelBench,
    keys: &[Option<usize>],
    entries: usize,
    every: usize,
) -> usize {
    let m = k.matcher();
    let mut memo: Vec<Option<bool>> = vec![None; entries];
    let mut absent: Option<bool> = None;
    let mut kept = 0;
    for row in (0..keys.len()).step_by(every) {
        let hit = match keys[row] {
            None => *absent.get_or_insert_with(|| m.matches_cell(b"").expect("match")),
            Some(key) => match memo[key] {
                Some(hit) => hit,
                None => {
                    let hit = m
                        .matches_cell(k.body_entry(key).expect("entry"))
                        .expect("match");
                    memo[key] = Some(hit);
                    hit
                }
            },
        };
        kept += usize::from(hit);
    }
    kept
}

fn matcher(needle: &str) -> BodyMatch {
    match needle {
        "charg" => BodyMatch::regex(r"(^|[^\p{Alphabetic}\p{N}])charg", Some("i"), false),
        _ => BodyMatch::regex(needle, Some("i"), false),
    }
    .expect("compiles")
}

/// Cells holding `needle` ASCII case-insensitively, among every `every`th.
fn naive_hits(cells: &[Option<&[u8]>], needle: &str, every: usize) -> usize {
    (0..cells.len())
        .step_by(every)
        .filter(|&r| {
            cells[r].is_some_and(|c| {
                c.to_ascii_lowercase()
                    .windows(needle.len())
                    .any(|w| w == needle.as_bytes())
            })
        })
        .count()
}

fn bench(c: &mut Criterion) {
    let draws: Vec<usize> = {
        let mut state: u64 = 0x5851_f42d_4c95_7f2d;
        (0..ROWS * DICT_BLOCKS)
            .map(|_| next(&mut state) % DICT_VALUES)
            .collect()
    };
    let mut group = c.benchmark_group("body_kernel");
    group.throughput(Throughput::Elements(ROWS as u64));
    for (needle, percent) in [("charg", 7), ("charg", 2), ("conn", 7), ("conn", 2)] {
        let plain = bodies(ROWS, needle, percent, 0x2545_f491_4f6c_dd1d);
        let pooled = bodies(DICT_VALUES, needle, percent, 0x9e37_79b9_7f4a_7c15);
        let mean = plain.iter().map(String::len).sum::<usize>() / plain.len();
        assert!((38..=48).contains(&mean), "mean body {mean} bytes");
        assert!(plain.iter().all(|b| (20..=200).contains(&b.len())));
        for (page, (object, cfg), dict) in [
            ("plain", block_object(&plain, |i| i, 1), None),
            (
                "dict",
                block_object(&pooled, |i| draws[i], DICT_BLOCKS),
                Some(DICT_VALUES),
            ),
        ] {
            let k = BodyKernelBench::new(&object, &cfg, matcher(needle)).expect("open");
            assert_eq!(k.rows(), ROWS, "{page}: rows");
            assert_eq!(k.dict_entries(), dict, "{page}: page kind");
            let cells = k.body_cells();
            let all = naive_hits(&cells, needle, 1);
            let want = ROWS * percent / 100;
            assert!(
                all * 10 >= want * 8 && all * 10 <= want * 12,
                "{needle} {percent}% {page}: {all} hits, about {want} wanted"
            );
            let keys = k.body_keys();
            for (selection, every) in [("dense", 1), ("sparse", 64)] {
                let name = format!("{needle}_{percent}pct/{page}/{selection}");
                let expected = naive_hits(&cells, needle, every);
                let reference = || match &keys {
                    None => reference_plain(k.matcher(), &cells, every),
                    Some(keys) => reference_dict(&k, keys, DICT_VALUES, every),
                };
                assert_eq!(reference(), expected, "{name}: reference rows kept");
                assert_eq!(k.run(every).expect("kernel"), expected, "{name}: rows kept");
                group.bench_function(BenchmarkId::new("reference", &name), |b| {
                    b.iter(|| black_box(reference()));
                });
                group.bench_function(BenchmarkId::new("kernel", &name), |b| {
                    b.iter(|| black_box(&k).run(every).expect("kernel"));
                });
            }
        }
    }
    group.finish();
}

fn bench_density(c: &mut Criterion) {
    let plain = bodies(ROWS, "charg", 7, 0x2545_f491_4f6c_dd1d);
    let (object, cfg) = block_object(&plain, |i| i, 1);
    let k = BodyKernelBench::new(&object, &cfg, matcher("charg")).expect("open");
    let cells = k.body_cells();
    let mut group = c.benchmark_group("body_kernel_density");
    group.throughput(Throughput::Elements(ROWS as u64));
    for every in [1, 2, 4, 8, 16, 32, 64] {
        let expected = naive_hits(&cells, "charg", every);
        assert_eq!(reference_plain(k.matcher(), &cells, every), expected);
        assert_eq!(k.run_page(every).expect("kernel"), expected);
        group.bench_function(BenchmarkId::new("reference", every), |b| {
            b.iter(|| black_box(reference_plain(k.matcher(), &cells, every)));
        });
        group.bench_function(BenchmarkId::new("page", every), |b| {
            b.iter(|| black_box(&k).run_page(every).expect("kernel"));
        });
    }
    group.finish();
}

/// The pre-check alone over a body dictionary's 2,000 entries: one search per
/// entry against one search over the entries concatenated.
fn bench_dict_search(c: &mut Criterion) {
    let draws: Vec<usize> = {
        let mut state: u64 = 0x5851_f42d_4c95_7f2d;
        (0..ROWS * DICT_BLOCKS)
            .map(|_| next(&mut state) % DICT_VALUES)
            .collect()
    };
    let mut group = c.benchmark_group("body_dict_search");
    group.throughput(Throughput::Elements(DICT_VALUES as u64));
    for (needle, percent) in [("charg", 7), ("conn", 2)] {
        let pooled = bodies(DICT_VALUES, needle, percent, 0x9e37_79b9_7f4a_7c15);
        let (object, cfg) = block_object(&pooled, |i| draws[i], DICT_BLOCKS);
        let k = BodyKernelBench::new(&object, &cfg, matcher(needle)).expect("open");
        let dict = k.dict_as_page().expect("a dictionary page");
        assert_eq!(dict.1.len(), DICT_VALUES + 1);
        let per_entry = k.dict_precheck(&dict, false);
        assert_eq!(per_entry, k.dict_precheck(&dict, true));
        assert!(per_entry * 100 >= DICT_VALUES * percent * 8 / 10);
        let name = format!("{needle}_{percent}pct");
        group.bench_function(BenchmarkId::new("per_entry", &name), |b| {
            b.iter(|| black_box(&k).dict_precheck(&dict, false));
        });
        group.bench_function(BenchmarkId::new("page", &name), |b| {
            b.iter(|| black_box(&k).dict_precheck(&dict, true));
        });
    }
    group.finish();
}

criterion_group!(benches, bench, bench_density, bench_dict_search);
criterion_main!(benches);
