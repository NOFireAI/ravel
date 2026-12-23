//! The token-sink calls (docs/adrs/5255-persistent-count-index.md decision 7):
//! the sink sees every value's tokens, cache hits included, and the bloom's
//! bytes do not change.

use std::collections::BTreeSet;

use super::*;
use proptest::prelude::*;

const EXACT_MAX: usize = 64;

/// Each call's tokens, one entry per call.
#[derive(Default)]
struct Rows {
    rows: Vec<Vec<Vec<u8>>>,
}

impl TokenSink for Rows {
    fn token(&mut self, token: &[u8]) {
        if let Some(row) = self.rows.last_mut() {
            row.push(token.to_vec());
        }
    }
}

fn distinct(tokens: &[Vec<u8>]) -> BTreeSet<Vec<u8>> {
    tokens.iter().cloned().collect()
}

fn expected(value: &str) -> BTreeSet<Vec<u8>> {
    crate::tokenizer::tokens(value).into_iter().collect()
}

#[test]
fn a_cache_hit_replays_the_memoized_distinct_tokens() {
    let mut b = BloomBuilder::new(0);
    let mut sink = Rows::default();
    for _ in 0..8_192 {
        sink.rows.push(Vec::new());
        b.insert_text_str_sink(1, "error error", EXACT_MAX, &mut sink);
    }
    let c = b.staging_counts();
    assert_eq!(c.texts, 8_192);
    assert_eq!(c.texts_skipped, 8_191, "every row after the first hits");
    assert_eq!(sink.rows[0], vec![b"error".to_vec(), b"error".to_vec()]);
    for row in &sink.rows[1..] {
        assert_eq!(
            row,
            &vec![b"error".to_vec()],
            "the memo holds distinct tokens"
        );
    }
}

/// A list keeps distinct tokens in first-appearance order and stops fitting,
/// rather than truncating, once its bytes run out.
#[test]
fn a_memo_list_dedups_and_refuses_what_does_not_fit() {
    let mut list = MemoList::new();
    for t in [&b"b"[..], b"a", b"b", b"a"] {
        list.add(t);
    }
    assert!(list.fits);
    let got: Vec<&[u8]> = memo_tokens(&list.bytes[..list.used]).collect();
    assert_eq!(got, vec![&b"b"[..], b"a"]);
    let mut full = MemoList::new();
    for i in 0..26u8 {
        full.add(&[b'a' + i; 4]);
    }
    assert_eq!(full.used, 125);
    full.add(b"zzz");
    assert!(!full.fits, "126 + 4 bytes pass {MEMO_BYTES}");
}

/// The widest fold the tokenizer makes, two-byte capitals folding to three
/// bytes, still fits a full value's distinct tokens in the memo, so a hit
/// replays them.
#[test]
fn a_value_whose_tokens_grow_under_folding_is_memoized() {
    let wide: String = (0..8)
        .map(|i| format!("\u{23A}\u{23A}\u{23A}{}", char::from(b'a' + i as u8)))
        .collect::<Vec<_>>()
        .join(" ");
    assert!(wide.len() <= RECENT_MAX, "{} bytes", wide.len());
    let listed: usize = expected(&wide).iter().map(|t| t.len() + 1).sum();
    assert!(listed > wide.len(), "{listed} memo bytes");
    let mut b = BloomBuilder::new(0);
    let mut sink = Rows::default();
    for _ in 0..3 {
        sink.rows.push(Vec::new());
        b.insert_text_str_sink(1, &wide, EXACT_MAX, &mut sink);
    }
    assert_eq!(b.staging_counts().texts_skipped, 2);
    let i = recent_index(1, wide.as_bytes(), RECENT_VALUE_BITS);
    assert_eq!(usize::from(b.memo[i * MEMO_SLOT_BYTES]), listed);
    for row in &sink.rows {
        assert_eq!(distinct(row), expected(&wide));
    }
}

#[test]
fn a_value_cached_without_a_sink_still_reaches_the_sink() {
    let mut b = BloomBuilder::new(0);
    b.insert_text(1, b"warn disk full", EXACT_MAX);
    let mut sink = Rows::default();
    sink.rows.push(Vec::new());
    b.insert_text_sink(1, b"warn disk full", EXACT_MAX, &mut sink);
    assert_eq!(b.staging_counts().texts_skipped, 1);
    assert_eq!(distinct(&sink.rows[0]), expected("warn disk full"));
}

/// A sink-less call that overwrites a memoized slot clears its memo, so a
/// later hit on the new value never replays the old value's tokens.
#[test]
fn a_sink_less_overwrite_clears_the_slot_memo() {
    let mut b = BloomBuilder::new(0);
    let mut sink = Rows::default();
    sink.rows.push(Vec::new());
    b.insert_text_sink(1, b"alpha beta", EXACT_MAX, &mut sink);
    let i = recent_index(1, b"alpha beta", RECENT_VALUE_BITS);
    assert_ne!(b.memo[i * MEMO_SLOT_BYTES], MEMO_NONE);
    // Find another value that lands in the same slot.
    let other = (0..100_000u32)
        .map(|n| format!("gamma {n}"))
        .find(|v| recent_index(1, v.as_bytes(), RECENT_VALUE_BITS) == i)
        .expect("a colliding value");
    b.insert_text(1, other.as_bytes(), EXACT_MAX);
    assert_eq!(b.memo[i * MEMO_SLOT_BYTES], MEMO_NONE);
    sink.rows.push(Vec::new());
    b.insert_text_sink(1, other.as_bytes(), EXACT_MAX, &mut sink);
    assert_eq!(distinct(&sink.rows[1]), expected(&other));
}

/// A builder no sink-taking call reaches never allocates the memo: sink-less
/// values that fill every value-cache slot, hit each one again and overflow
/// the cache leave its capacity at 0 after every call. The first sink-taking
/// call then allocates exactly [`VALUE_MEMO_BYTES`].
#[test]
fn a_builder_with_no_sink_never_allocates_the_memo() {
    let slots = 1usize << RECENT_VALUE_BITS;
    let mut per_slot: Vec<Option<String>> = vec![None; slots];
    let mut n = 0u32;
    while per_slot.iter().any(Option::is_none) {
        let v = format!("value {n}");
        let i = recent_index(1, v.as_bytes(), RECENT_VALUE_BITS);
        per_slot[i].get_or_insert(v);
        n += 1;
        assert!(n < 1_000_000, "no value for some slot");
    }
    let mut b = BloomBuilder::new(0);
    for round in 0..2 {
        for (i, v) in per_slot.iter().flatten().enumerate() {
            if (i + round) % 2 == 0 {
                b.insert_text(1, v.as_bytes(), EXACT_MAX);
            } else {
                b.insert_text_str(1, v, EXACT_MAX);
            }
            assert_eq!(b.memo.capacity(), 0, "slot {i}, round {round}");
        }
    }
    assert_eq!(b.recent_values.len(), slots);
    assert!(
        per_slot
            .iter()
            .flatten()
            .enumerate()
            .all(|(i, v)| b.recent_values[i].holds(1, v.as_bytes())),
        "every slot holds its value"
    );
    b.insert_text(1, &[b'w'; RECENT_MAX + 1], EXACT_MAX);
    b.insert(1, b"key");
    assert_eq!(b.memo.capacity(), 0);

    let mut sink = Rows::default();
    sink.rows.push(Vec::new());
    b.insert_text_sink(1, b"first sink", EXACT_MAX, &mut sink);
    assert_eq!(b.memo.capacity() as u64, VALUE_MEMO_BYTES);
    assert_eq!(VALUE_MEMO_BYTES, 33_024);
}

/// The token sequence a sink receives over value-cache misses, hits and
/// evictions, pinned from the builder at commit a0ce462. A miss hands over
/// every token with its repeats and a hit only the distinct ones, so the
/// sequence depends on which values the value cache still holds:
/// `word0 word0` and `word156 word156` share a slot of 256 but not of 512,
/// and `word1 word1` and `word100 word100` a slot of 128 but not of 256.
#[test]
fn the_sink_token_sequence_is_pinned() {
    let long = "late late late words past the exact cap so that no value slot holds this one";
    assert!(long.len() > RECENT_MAX);
    let mut b = BloomBuilder::new(0);
    let mut sink = Rows::default();
    for v in [
        "word0 word0",
        "word156 word156",
        "word0 word0",
        "word0 word0",
        "word1 word1",
        "word100 word100",
        "word1 word1",
        long,
        long,
    ] {
        sink.rows.push(Vec::new());
        b.insert_text_str_sink(1, v, EXACT_MAX, &mut sink);
        sink.rows.push(Vec::new());
        b.insert_text_sink(2, v.as_bytes(), EXACT_MAX, &mut sink);
    }
    let long: Vec<&str> = long.split(' ').collect();
    let want: [&[&str]; 9] = [
        &["word0", "word0"],
        &["word156", "word156"],
        &["word0", "word0"],
        &["word0"],
        &["word1", "word1"],
        &["word100", "word100"],
        &["word1"],
        &long,
        &long,
    ];
    let got: Vec<Vec<&str>> = sink
        .rows
        .iter()
        .step_by(2)
        .map(|row| {
            row.iter()
                .map(|t| std::str::from_utf8(t).expect("utf-8"))
                .collect()
        })
        .collect();
    assert_eq!(got, want);

    // Thousands of calls over more values than the cache has slots, under
    // two columns, as one digest of every call's token list.
    for i in 0..6_000u32 {
        let n = i * 7 % 401;
        let v = format!("w{n} x{} w{n}", n % 5);
        sink.rows.push(Vec::new());
        b.insert_text_str_sink(1 + i % 2, &v, EXACT_MAX, &mut sink);
    }
    let mut digest = blake3::Hasher::new();
    let mut tokens = 0;
    for row in &sink.rows {
        digest.update(&[row.len() as u8]);
        for t in row {
            digest.update(&[t.len() as u8]);
            digest.update(t);
            tokens += 1;
        }
    }
    assert_eq!(
        (
            tokens,
            b.staging_counts().texts_skipped,
            digest.finalize().to_hex().to_string()
        ),
        (
            17_873,
            219,
            "7aca876e650092eb80b32fbfe8f1a4940564f19174563e58e5a1d1197a37b05b".to_string()
        )
    );
}

fn value() -> impl Strategy<Value = String> {
    prop::collection::vec(
        prop_oneof![
            Just("err".to_string()),
            Just("Err".to_string()),
            Just("disk".to_string()),
            Just("\u{130}x".to_string()),
            "[a-z]{1,6}",
            "[ -~]{0,90}",
        ],
        0..12,
    )
    .prop_map(|words| words.join(" "))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Every call hands the sink exactly its value's distinct tokens, and the
    /// finished bloom equals the sink-less builder's.
    #[test]
    fn the_sink_sees_every_value_and_the_bytes_do_not_move(
        values in prop::collection::vec(value(), 1..200),
        cols in prop::collection::vec(1u32..3, 1..200),
    ) {
        let mut with = BloomBuilder::new(7);
        let mut without = BloomBuilder::new(7);
        let mut sink = Rows::default();
        for (i, v) in values.iter().enumerate() {
            let col = cols[i % cols.len()];
            sink.rows.push(Vec::new());
            if i % 2 == 0 {
                with.insert_text_str_sink(col, v, EXACT_MAX, &mut sink);
            } else {
                with.insert_text_sink(col, v.as_bytes(), EXACT_MAX, &mut sink);
            }
            without.insert_text(col, v.as_bytes(), EXACT_MAX);
            prop_assert_eq!(distinct(&sink.rows[i]), expected(v));
        }
        prop_assert_eq!(with.staging_counts(), without.staging_counts());
        prop_assert_eq!(with.finish_exact(), without.finish_exact());
    }
}
