//! `encoded_count_index_len` against `encode_count_index`: the size a writer
//! checks against its budget before encoding is the length of the object it
//! then gets (docs/adrs/5255-persistent-count-index.md decision 7, "Memory
//! budget").

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeMap;

use proptest::prelude::*;
use ravel_codec::count_index::{
    AbandonCause, CountIndexOutput, CountIndexStats, CountStream, IndexedTerm,
};
use ravel_codec::didx::{
    CountIndexBinding, CountIndexMeta, CoveredObject, DICT_BLOCK_TERMS, ENCODE_TABLE_BYTES,
    encode_count_index, encode_scratch_bytes, encode_working_bytes, encoded_count_index_len,
};
use ravel_codec::tokenizer::TOKENIZER_ID;

type Terms = BTreeMap<Vec<u8>, Vec<(u64, u64)>>;

fn binding() -> CountIndexBinding {
    CountIndexBinding {
        tenant_hash: [0x5a; 16],
        signal: 2,
        shard: 7,
        ingest_hour: 495_734,
        input_set_hash: [0x11; 32],
    }
}

fn meta(builder_id: &str) -> CountIndexMeta {
    CountIndexMeta {
        builder_budget_bytes: 160 << 20,
        builder_id: builder_id.to_string(),
    }
}

fn output(total_blocks: u64, terms: &Terms) -> CountIndexOutput {
    CountIndexOutput {
        total_blocks,
        terms: terms
            .iter()
            .map(|(t, c)| IndexedTerm {
                term: t.clone(),
                df: c.len() as u64,
                rows_total: c.iter().map(|&(_, r)| r).sum(),
                counts: CountStream::from_counts(c.iter().copied()).unwrap(),
            })
            .collect(),
        stats: CountIndexStats {
            tokenizer: TOKENIZER_ID,
            share_bytes: 0,
            evictions: 0,
            room_refusals: 0,
            filter_refusals: 0,
            peak_accounted_bytes: 0,
            merge_peak_bytes: 0,
            merge_dropped: 0,
            passing_terms: 0,
        },
        abandoned: None,
    }
}

fn objects(block_counts: &[u32]) -> Vec<CoveredObject> {
    block_counts
        .iter()
        .enumerate()
        .map(|(i, &block_count)| CoveredObject {
            content_hash: *blake3::hash(&(i as u64).to_le_bytes()).as_bytes(),
            block_count,
        })
        .collect()
}

fn assert_len_matches(objects: &[CoveredObject], output: &CountIndexOutput, meta: &CountIndexMeta) {
    let len = encoded_count_index_len(&binding(), objects, output, meta).unwrap();
    let enc = encode_count_index(&binding(), objects, output, meta).unwrap();
    assert_eq!(len, enc.bytes.len() as u64);
    assert_eq!(
        encode_working_bytes(len, output.total_blocks),
        3 * len + ENCODE_TABLE_BYTES + encode_scratch_bytes(output.total_blocks)
    );
}

/// Empty, one-term and many-term outputs (the last over several DICT blocks,
/// both payload forms, and a term at the 64-byte cap): the size equals the
/// encoded length exactly.
#[test]
fn encoded_len_matches_encode() {
    let blocks = objects(&[3, 5, 2, 6]);
    assert_len_matches(&blocks, &output(16, &Terms::new()), &meta("b"));

    let one: Terms = [(b"error".to_vec(), vec![(0, 3), (4, 1), (9, 2)])].into();
    assert_len_matches(&blocks, &output(16, &one), &meta("ravel-maintain"));

    let total = 16u64;
    let mut many = Terms::new();
    for i in 0..(3 * DICT_BLOCK_TERMS as u64 + 7) {
        let mut term = format!("t{i:06}").into_bytes();
        if i == 5 {
            term.resize(64, b'z');
        }
        let counts: Vec<(u64, u64)> = if i.is_multiple_of(2) {
            (0..total).map(|b| (b, 1 + (b * i) % 4_000)).collect()
        } else {
            vec![(i % 8, 1 + i), (8 + i % 8, 2)]
        };
        many.insert(term, counts);
    }
    assert_len_matches(&blocks, &output(total, &many), &meta(&"m".repeat(64)));
}

/// The size refuses what the encoder refuses, before anything is sized.
#[test]
fn encoded_len_refuses_an_abandoned_output() {
    let mut out = output(16, &Terms::new());
    out.abandoned = Some(AbandonCause::EncodeBudget);
    assert!(encoded_count_index_len(&binding(), &objects(&[16]), &out, &meta("b")).is_err());
    assert!(encode_count_index(&binding(), &objects(&[16]), &out, &meta("b")).is_err());
}

#[test]
fn scratch_bound_grows_with_blocks() {
    assert_eq!(encode_scratch_bytes(0), 4096);
    assert_eq!(encode_scratch_bytes(1_000), 98_000 + 4096);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Random outputs over random object splits: the size equals the encoded
    /// length.
    #[test]
    fn encoded_len_matches_encode_random(
        blocks in proptest::collection::vec(1u32..40, 1..6),
        seed in any::<u64>(),
        n_terms in 0usize..300,
    ) {
        let total: u64 = blocks.iter().map(|&b| u64::from(b)).sum();
        let mut terms = Terms::new();
        let mut z = seed;
        for i in 0..n_terms {
            z = z.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            let len = 1 + (z >> 58) as usize;
            let mut term = format!("{i:05}").into_bytes();
            term.resize(len.max(5), b'a' + (z % 26) as u8);
            let df = total / 16 + 1 + (z >> 40) % (total - total / 16);
            let step = (total / df).max(1);
            let counts: Vec<(u64, u64)> = (0..df)
                .map(|k| (k * step, 1 + ((z >> (k % 32)) % 9_000)))
                .take_while(|&(b, _)| b < total)
                .collect();
            if (counts.len() as u64) * 16 > total {
                terms.insert(term, counts);
            }
        }
        let out = output(total, &terms);
        let objs = objects(&blocks);
        let len = encoded_count_index_len(&binding(), &objs, &out, &meta("p")).unwrap();
        let enc = encode_count_index(&binding(), &objs, &out, &meta("p")).unwrap();
        prop_assert_eq!(len, enc.bytes.len() as u64);
    }
}
