//! Bloom staging over the fixture in `support/bloom_fixture.rs` (issue #4943).
//!
//! `staging_counts_over_the_fixture` replays the writer's row-path staging
//! calls block by block, proves the replay faithful by rebuilding the object's
//! BLOOM section from it byte for byte, and pins how many of those calls stage
//! nothing new. `bloom_staging_probe.rs` times the two write paths.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{HashMap, HashSet};

use ravel_logseg::bloom::{BloomBuilder, StagingCounts};
use ravel_logseg::field_dir::FieldDir;
use ravel_logseg::footer::{kind, open};
use ravel_logseg::record::{COL_BODY, COL_SEVERITY_TEXT};
use ravel_logseg::rlog_bloom::{RlogBloomSection, encode_rlog_bloom_section};
use ravel_logseg::tokenizer::for_each_token;
use ravel_logseg::writer::bloom_probe::insert_text;
use ravel_logseg::{
    AttrValue, ColumnarLogBatch, FieldType, Predicate, RlogConfig, RlogReader, read_section,
};

#[path = "support/bloom_fixture.rs"]
mod support;
use support::{RECORDS, fixture_records, write_columnar, write_rows};

const EXACT_MAX: usize = 64;

fn section(object: &[u8], k: u32) -> Vec<u8> {
    let ftr = open(object).expect("open");
    let desc = ftr.section(k).expect("section");
    read_section(object, desc, &RlogConfig::default()).expect("read section")
}

/// Which staging source a call came from.
#[derive(Clone, Copy)]
enum Source {
    Body,
    SeverityText,
    Attr,
}

#[derive(Default, Debug, Clone, Copy)]
struct Tally {
    /// `insert_text` calls (one per text value).
    values: u64,
    /// Of `values`, those whose `(column, value)` was already staged in the
    /// block.
    repeated_values: u64,
    /// Of `values`, those equal to the previous value of the same column.
    previous_equal: u64,
    /// `BloomBuilder::insert` calls `insert_text` makes.
    keys: u64,
    /// Of `keys`, those whose `(column, key)` was already staged in the block.
    duplicate_keys: u64,
    /// Of `keys`, those made by a repeated value: what a value-level skip
    /// avoids.
    keys_of_repeated_values: u64,
    /// Of `values`, those the builder's value front cache skipped.
    skipped_values: u64,
    /// SipHash staged-set probes the builder made.
    probes: u64,
    /// Of `probes`, those that staged a new key.
    staged: u64,
}

impl Tally {
    fn add(&mut self, o: &Tally) {
        self.values += o.values;
        self.repeated_values += o.repeated_values;
        self.previous_equal += o.previous_equal;
        self.keys += o.keys;
        self.duplicate_keys += o.duplicate_keys;
        self.keys_of_repeated_values += o.keys_of_repeated_values;
        self.skipped_values += o.skipped_values;
        self.probes += o.probes;
        self.staged += o.staged;
    }

    fn add_builder(&mut self, before: StagingCounts, after: StagingCounts) {
        self.skipped_values += after.texts_skipped - before.texts_skipped;
        self.probes += after.probes - before.probes;
        self.staged += after.staged - before.staged;
    }
}

#[derive(Default)]
struct BlockCounter {
    keys: HashSet<(u32, Vec<u8>)>,
    values: HashSet<(u32, Vec<u8>)>,
    previous: HashMap<u32, Vec<u8>>,
    tallies: [Tally; 3],
}

impl BlockCounter {
    fn stage(&mut self, source: Source, column_id: u32, value: &[u8]) {
        let t = &mut self.tallies[source as usize];
        t.values += 1;
        let repeated = !self.values.insert((column_id, value.to_vec()));
        if repeated {
            t.repeated_values += 1;
        }
        if self.previous.get(&column_id).map(Vec::as_slice) == Some(value) {
            t.previous_equal += 1;
        }
        self.previous.insert(column_id, value.to_vec());
        let mut key = |k: &[u8]| {
            t.keys += 1;
            if repeated {
                t.keys_of_repeated_values += 1;
            }
            if !self.keys.insert((column_id, k.to_vec())) {
                t.duplicate_keys += 1;
            }
        };
        if let Ok(s) = std::str::from_utf8(value) {
            for_each_token(s, &mut key);
        }
        if value.len() <= EXACT_MAX {
            key(value);
        }
    }
}

fn share(part: u64, whole: u64) -> f64 {
    part as f64 / whole.max(1) as f64
}

/// Replays the row path's staging calls over `object`'s blocks: the body, the
/// severity text, then each in-scope string attribute of each row, in row
/// order. Returns one rebuilt filter and one counter per block.
fn replay(object: &[u8], block_records: usize) -> (Vec<Vec<u8>>, Vec<BlockCounter>, Vec<u32>) {
    let cfg = RlogConfig::default();
    let reader = RlogReader::new(object, &cfg).expect("open");
    let (rows, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
    let dir = FieldDir::decode(
        &section(object, kind::FIELD_DIR),
        u64::MAX,
        open(object).expect("open").version,
    )
    .expect("FIELD_DIR");
    let raw = section(object, kind::BLOOM);
    let covered = RlogBloomSection::parse(&raw, &dir)
        .expect("BLOOM")
        .covered()
        .to_vec();
    let mut entries = Vec::new();
    let mut counters = Vec::new();
    for block in rows.chunks(block_records) {
        let mut builder = BloomBuilder::new(cfg.bloom_seed);
        let mut counter = BlockCounter::default();
        for r in block {
            let mut stage = |source: Source, cid, value: &[u8]| {
                let before = builder.staging_counts();
                insert_text(&mut builder, cid, value);
                counter.tallies[source as usize].add_builder(before, builder.staging_counts());
                counter.stage(source, cid, value);
            };
            stage(Source::Body, COL_BODY, r.body.as_bytes());
            stage(
                Source::SeverityText,
                COL_SEVERITY_TEXT,
                r.severity_text.as_bytes(),
            );
            let mut attrs: Vec<(u32, &[u8])> = r
                .attrs
                .iter()
                .filter_map(|(name, v)| match v {
                    AttrValue::Str(s) => Some((
                        dir.column(name, FieldType::Str).expect("column").column_id,
                        s.as_bytes(),
                    )),
                    _ => None,
                })
                .collect();
            // The writer stages a row's columns in column id order.
            attrs.sort_by_key(|(cid, _)| *cid);
            for (cid, value) in attrs {
                stage(Source::Attr, cid, value);
            }
        }
        entries.push(builder.finish_exact());
        counters.push(counter);
    }
    (entries, counters, covered)
}

#[test]
fn staging_counts_over_the_fixture() {
    let records = fixture_records(RECORDS);
    let object = write_rows(records.clone(), true);
    let block_records = RlogConfig::default().block_target_records;
    let (entries, counters, covered) = replay(&object, block_records);
    assert_eq!(entries.len(), RECORDS / block_records);
    assert_eq!(
        encode_rlog_bloom_section(&covered, &entries),
        section(&object, kind::BLOOM),
        "the replay must stage exactly what the writer staged"
    );
    assert_eq!(
        write_columnar(ColumnarLogBatch::from_records(&records), true),
        object,
        "the columnar path writes the same object"
    );

    for c in &counters {
        let staged: u64 = c.tallies.iter().map(|t| t.staged).sum();
        assert_eq!(
            staged,
            c.keys.len() as u64,
            "the builder stages each distinct key once"
        );
    }

    let names = ["body", "severity_text", "attributes"];
    let mut total = [Tally::default(); 3];
    for c in &counters {
        for (t, add) in total.iter_mut().zip(&c.tallies) {
            t.add(add);
        }
    }
    let n = RECORDS as u64;
    let per_record = |x: u64| share(x, n);
    let mut all = Tally::default();
    for (name, t) in names.iter().zip(&total) {
        all.add(t);
        eprintln!(
            "{name}: {:.3} values/record, {:.3} repeated, {:.3} equal to previous, \
             {:.3} skipped; {:.3} keys/record, {:.3} duplicate, {:.3} made by repeated \
             values; SipHash probes/record {:.3} before, {:.3} after",
            per_record(t.values),
            share(t.repeated_values, t.values),
            share(t.previous_equal, t.values),
            share(t.skipped_values, t.values),
            per_record(t.keys),
            share(t.duplicate_keys, t.keys),
            share(t.keys_of_repeated_values, t.keys),
            per_record(t.keys),
            per_record(t.probes),
        );
    }
    let distinct: Vec<usize> = counters.iter().map(|c| c.keys.len()).collect();
    eprintln!(
        "all: {:.3} keys/record, {:.3} duplicate, {:.3} made by repeated values; \
         SipHash probes/record {:.3} before, {:.3} after; new keys/record {:.3}; \
         distinct keys per block {distinct:?}",
        per_record(all.keys),
        share(all.duplicate_keys, all.keys),
        share(all.keys_of_repeated_values, all.keys),
        per_record(all.keys),
        per_record(all.probes),
        per_record(all.staged),
    );

    // Bands pre-registered from the fixture's shape before the front caches
    // ran: each figure is printed once above and asserted once here.
    let [body, severity, attrs] = total;
    let band = |what: &str, got: f64, lo: f64, hi: f64| {
        assert!(
            (lo..=hi).contains(&got),
            "{what} {got:.5} outside {lo}..={hi}"
        );
    };
    band("body keys/record", per_record(body.keys), 7.5, 9.0);
    band(
        "body duplicate share",
        share(body.duplicate_keys, body.keys),
        0.85,
        0.95,
    );
    band(
        "severity duplicate share",
        share(severity.duplicate_keys, severity.keys),
        0.99,
        1.0,
    );
    band(
        "attribute repeated-value share",
        share(attrs.repeated_values, attrs.values),
        0.55,
        0.75,
    );
    band("all keys/record", per_record(all.keys), 14.0, 16.5);
    band(
        "all duplicate share",
        share(all.duplicate_keys, all.keys),
        0.85,
        0.95,
    );
    for d in &distinct {
        band("distinct keys per block", *d as f64, 11_000.0, 13_500.0);
    }
    band(
        "severity skipped share",
        share(severity.skipped_values, severity.values),
        0.98,
        1.0,
    );
    band(
        "attribute skipped share",
        share(attrs.skipped_values, attrs.values),
        0.45,
        0.70,
    );
    band(
        "body probes/record after",
        per_record(body.probes),
        0.6,
        2.5,
    );
    band("all probes/record after", per_record(all.probes), 1.5, 4.0);
}
