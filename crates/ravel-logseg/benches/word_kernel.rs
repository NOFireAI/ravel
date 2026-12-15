//! The word arm's page pre-check (issue #5198): the loop before it, as the
//! reference, against the kernel over one writer-built, decoded block of
//! 8,192 rows.
//!
//! Corpus: log-like ASCII bodies of 20 to about 200 bytes, mixed case, from a
//! fixed word list that holds none of the query words; the plain page's mean
//! body is 44 to 52 bytes, longer where more phrases are planted. A query's
//! word (in one of three cases) is planted in a share of the bodies; the rest
//! are "absent" rows, at shares 0.50, 0.80 and 0.95. One body in 128 also
//! holds a non-ASCII word, so the pre-check's per-cell ASCII test runs.
//! Queries: `error` (one token), `failed to connect` (a three-token phrase)
//! and any of `timeout`, `refused`, `panic`, `deadlock` (four words). `plain`
//! stores a value per row; `dict` draws the bodies from 2,000 (the first
//! block of four sharing a row group dictionary). `dense` selects every row
//! and `sparse` one row in 64.
//!
//! `reference` is the word arm as it was before the pre-check, the kernel run
//! with none: the matcher on each selected present cell, or once per
//! dictionary entry a selected row uses, through the same selection bitmap
//! and memo. `kernel` is the arm as it is. Throughput is in block rows. Before
//! timing, the rows each keeps are checked against a naive count.
//!
//! The `word_kernel_density` group times the plain `error` case at absent
//! share 0.80 at selections of one row in 1 to 64, the page pre-check forced
//! on, to place `WORD_PAGE_DENSITY`.

#![allow(clippy::expect_used)]

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use std::hint::black_box;

use ravel_logseg::reader::WordKernelBench;
use ravel_logseg::stream_attrs_bytes;
use ravel_logseg::{
    AttrValue, FieldSel, LogRecord, LogStreamId, ObjectIdentity, Predicate, RlogConfig, RlogWriter,
};
use ravel_types::logstream::log_stream_id;

const ROWS: usize = 8192;
/// Distinct bodies in the dictionary case.
const DICT_VALUES: usize = 2000;
/// Blocks in the dictionary case's row group.
const DICT_BLOCKS: usize = 4;

/// Words of the corpus. None holds a query word's bytes in either case.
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
    "copy",
    "request",
    "user",
    "id=42",
    "GET",
    "POST",
    "/api/v1/items",
    "200",
    "500",
    "ms",
    "took",
    "the",
    "for",
    "to",
    "WARN",
    "INFO",
    "status",
    "path",
    "retry",
    "upstream",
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

/// A query: its name, the predicate, and the phrases a kept body holds.
struct Query {
    name: &'static str,
    pred: Predicate,
    phrases: Vec<&'static str>,
}

fn queries() -> Vec<Query> {
    let any = vec!["timeout", "refused", "panic", "deadlock"];
    vec![
        Query {
            name: "one_token",
            pred: Predicate::HasWord {
                field: FieldSel::Body,
                word: "error".into(),
            },
            phrases: vec!["error"],
        },
        Query {
            name: "phrase3",
            pred: Predicate::HasWord {
                field: FieldSel::Body,
                word: "failed to connect".into(),
            },
            phrases: vec!["failed to connect"],
        },
        Query {
            name: "any4",
            pred: Predicate::AnyHasWord {
                field: FieldSel::Body,
                words: any.iter().map(|w| w.to_string()).collect(),
            },
            phrases: any,
        },
    ]
}

/// The next draw of a deterministic LCG.
fn next(state: &mut u64) -> usize {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    (*state >> 33) as usize
}

/// `n` bodies; body `i` holds one of `phrases` (in one of three cases, as
/// whole words) when `i % 100 < percent`, and a non-ASCII word when
/// `i % 128 == 127`. Lengths are 20 to 56 bytes for 15 in 16 bodies and 64
/// to about 200 for the rest.
fn bodies(n: usize, phrases: &[&str], percent: usize, seed: u64) -> Vec<String> {
    let mut state = seed;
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
                let p = phrases[next(&mut state) % phrases.len()];
                let v = match next(&mut state) % 3 {
                    0 => p.to_owned(),
                    1 => p.to_ascii_uppercase(),
                    _ => format!("{}{}", p[..1].to_ascii_uppercase(), &p[1..]),
                };
                let at = next(&mut state) % words.len();
                words[at] = v;
            }
            if i % 128 == 127 {
                words.push("café".into());
            }
            let mut body = words.join(" ");
            while body.len() < 20 {
                body.push_str(" ok");
            }
            body
        })
        .collect()
}

/// Whether `body`, split into lowercased ASCII alphanumeric runs, holds one
/// of `phrases` as a run of whole words: the naive count's test.
fn naive_holds(body: &str, phrases: &[&str]) -> bool {
    let words: Vec<String> = body
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_ascii_lowercase)
        .collect();
    phrases.iter().any(|p| {
        let want: Vec<&str> = p.split(' ').collect();
        words
            .windows(want.len())
            .any(|w| w.iter().zip(&want).all(|(a, b)| a == b))
    })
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

/// Rows among every `every`th whose body holds a phrase, by [`naive_holds`].
fn naive_kept(bodies: &[&str], phrases: &[&str], every: usize) -> usize {
    (0..bodies.len())
        .step_by(every)
        .filter(|&r| naive_holds(bodies[r], phrases))
        .count()
}

fn draws() -> Vec<usize> {
    let mut state: u64 = 0x5851_f42d_4c95_7f2d;
    (0..ROWS * DICT_BLOCKS)
        .map(|_| next(&mut state) % DICT_VALUES)
        .collect()
}

fn bench(c: &mut Criterion) {
    let draws = draws();
    let mut group = c.benchmark_group("word_kernel");
    group.throughput(Throughput::Elements(ROWS as u64));
    for q in queries() {
        for absent in [50usize, 80, 95] {
            let percent = 100 - absent;
            let plain = bodies(ROWS, &q.phrases, percent, 0x2545_f491_4f6c_dd1d);
            let pooled = bodies(DICT_VALUES, &q.phrases, percent, 0x9e37_79b9_7f4a_7c15);
            let mean = plain.iter().map(String::len).sum::<usize>() / plain.len();
            assert!((44..=52).contains(&mean), "mean body {mean} bytes");
            let planted = (0..ROWS).filter(|i| i % 100 < percent).count();
            let plain_rows: Vec<&str> = plain.iter().map(String::as_str).collect();
            let dict_rows: Vec<&str> = (0..ROWS).map(|i| pooled[draws[i]].as_str()).collect();
            assert_eq!(
                naive_kept(&plain_rows, &q.phrases, 1),
                planted,
                "{}: planted",
                q.name
            );
            for (page, (object, cfg), dict, rows) in [
                ("plain", block_object(&plain, |i| i, 1), None, &plain_rows),
                (
                    "dict",
                    block_object(&pooled, |i| draws[i], DICT_BLOCKS),
                    Some(DICT_VALUES),
                    &dict_rows,
                ),
            ] {
                let k = WordKernelBench::new(&object, &cfg, &q.pred).expect("open");
                assert_eq!(k.rows(), ROWS, "{page}: rows");
                assert_eq!(k.dict_entries(), dict, "{page}: page kind");
                assert!(k.has_precheck(), "{}: a pre-check", q.name);
                for (selection, every) in [("dense", 1), ("sparse", 64)] {
                    let name = format!("{}_absent{absent}/{page}/{selection}", q.name);
                    let expected = naive_kept(rows, &q.phrases, every);
                    assert_eq!(
                        k.reference(every).expect("reference"),
                        expected,
                        "{name}: reference rows kept"
                    );
                    assert_eq!(
                        k.run_default(every).expect("kernel"),
                        expected,
                        "{name}: rows kept"
                    );
                    group.bench_function(BenchmarkId::new("reference", &name), |b| {
                        b.iter(|| black_box(&k).reference(every));
                    });
                    group.bench_function(BenchmarkId::new("kernel", &name), |b| {
                        b.iter(|| black_box(&k).run_default(every).expect("kernel"));
                    });
                }
            }
        }
    }
    group.finish();
}

fn bench_density(c: &mut Criterion) {
    let q = queries().into_iter().next().expect("one_token");
    let plain = bodies(ROWS, &q.phrases, 20, 0x2545_f491_4f6c_dd1d);
    let rows: Vec<&str> = plain.iter().map(String::as_str).collect();
    let (object, cfg) = block_object(&plain, |i| i, 1);
    let k = WordKernelBench::new(&object, &cfg, &q.pred).expect("open");
    let mut group = c.benchmark_group("word_kernel_density");
    group.throughput(Throughput::Elements(ROWS as u64));
    for every in [1, 2, 4, 8, 10, 12, 16, 32, 64] {
        let expected = naive_kept(&rows, &q.phrases, every);
        assert_eq!(k.reference(every).expect("reference"), expected);
        assert_eq!(k.run(every, usize::MAX).expect("kernel"), expected);
        group.bench_function(BenchmarkId::new("reference", every), |b| {
            b.iter(|| black_box(&k).reference(every));
        });
        group.bench_function(BenchmarkId::new("page", every), |b| {
            b.iter(|| black_box(&k).run(every, usize::MAX).expect("kernel"));
        });
    }
    group.finish();
}

criterion_group!(benches, bench, bench_density);
criterion_main!(benches);
