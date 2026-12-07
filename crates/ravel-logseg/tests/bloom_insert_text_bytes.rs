//! The writer's bloom text insert stages exactly the keys it staged before it
//! tokenized long values from their bytes (issue #4960): the oracle is the
//! insert it replaced, `BloomBuilder::insert_text` at the 64-byte exact cap.
#![allow(clippy::expect_used)]

use std::collections::HashSet;

use proptest::prelude::*;
use ravel_logseg::bloom::{BloomBuilder, BloomView};
use ravel_logseg::tokenizer::for_each_token;
use ravel_logseg::writer::bloom_probe::insert_text;

const EXACT_MAX: usize = 64;
const SEED: u64 = 0x5eed_4960;

/// The writer's insert before issue #4960.
fn old_insert_text(builder: &mut BloomBuilder, column_id: u32, bytes: &[u8]) {
    builder.insert_text(column_id, bytes, EXACT_MAX);
}

/// The distinct keys a sequence of inserts must stage, from the BLOOM
/// definition: every token of a valid UTF-8 value, and the value itself when
/// at most 64 bytes.
fn expected_keys(values: &[(u32, Vec<u8>)]) -> HashSet<(u32, Vec<u8>)> {
    let mut keys = HashSet::new();
    for (cid, v) in values {
        if let Ok(s) = std::str::from_utf8(v) {
            for_each_token(s, |t| {
                keys.insert((*cid, t.to_vec()));
            });
        }
        if v.len() <= EXACT_MAX {
            keys.insert((*cid, v.clone()));
        }
    }
    keys
}

/// Stages `values` through the new and the old insert and checks that both
/// builders staged the same distinct keys, made the same key inserts and
/// probes, and finish to the same filter bytes.
fn check(values: &[(u32, Vec<u8>)]) -> Result<(), TestCaseError> {
    let mut new = BloomBuilder::new(SEED);
    let mut old = BloomBuilder::new(SEED);
    for (cid, v) in values {
        insert_text(&mut new, *cid, v);
        old_insert_text(&mut old, *cid, v);
    }
    let (n, o) = (new.staging_counts(), old.staging_counts());
    let want = expected_keys(values).len() as u64;
    prop_assert_eq!(o.staged, want, "the oracle stages the BLOOM key set");
    prop_assert_eq!(n.staged, want, "staged distinct keys");
    prop_assert_eq!(n.keys, o.keys, "key inserts");
    prop_assert_eq!(n.keys_cached, o.keys_cached, "key front-cache hits");
    prop_assert_eq!(n.probes, o.probes, "staged-set probes");
    prop_assert_eq!(n.texts_skipped, o.texts_skipped, "value front-cache hits");
    let (new, old) = (new.finish_exact(), old.finish_exact());
    prop_assert_eq!(&new, &old, "filter bytes");
    let view = BloomView::parse_exact(&new).expect("parse");
    for (cid, v) in values {
        if v.len() <= EXACT_MAX {
            prop_assert!(view.may_contain(*cid, v), "whole-value key {:?}", v);
        }
    }
    Ok(())
}

#[test]
fn staged_keys_match_the_old_insert() {
    let long_ascii = format!(
        "GET /api/v1/orders/48213 completed in 12ms status=200 {}",
        "Z".repeat(90)
    );
    let long_unicode = format!(
        "Größe überschritten: İstanbul café naïve {}",
        "é".repeat(40)
    );
    let mut prefix_then_invalid = b"connection reset by peer while reading the response header \
        from upstream server "
        .to_vec();
    prefix_then_invalid.push(0xff);
    let mut truncated_tail =
        b"user 7f3a9c2e retried checkout after a timeout of 30 seconds".to_vec();
    truncated_tail.extend_from_slice(b" \xe4\xb8");
    let values: Vec<(u32, Vec<u8>)> = vec![
        (1, long_ascii.clone().into_bytes()),
        (2, b"ERROR".to_vec()),
        (1, long_unicode.into_bytes()),
        (1, prefix_then_invalid),
        (1, truncated_tail),
        (3, b"short value".to_vec()),
        (3, b"\xff\xfe".to_vec()),
        (3, b"ok \xff".to_vec()),
        (3, "x".repeat(64).into_bytes()),
        (3, "x".repeat(65).into_bytes()),
        (1, long_ascii.into_bytes()),
        (2, b"ERROR".to_vec()),
        (2, Vec::new()),
    ];
    check(&values).expect("staged keys");
}

/// A long value that is invalid UTF-8 after an ASCII prefix of whole words
/// stages nothing at all, as before.
#[test]
fn long_invalid_value_stages_no_key() {
    let mut v = b"timeout while reading the response header from the upstream peer ".to_vec();
    v.push(0xc3);
    assert!(v.len() > EXACT_MAX);
    let mut builder = BloomBuilder::new(SEED);
    insert_text(&mut builder, 1, &v);
    assert_eq!(builder.staging_counts().staged, 0);
    let mut builder = BloomBuilder::new(SEED);
    old_insert_text(&mut builder, 1, &v);
    assert_eq!(builder.staging_counts().staged, 0);
}

fn value() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        "[ -~]{0,80}".prop_map(String::into_bytes),
        "[a-zA-Z0-9 /=:.,_-]{60,260}".prop_map(String::into_bytes),
        ".{0,120}".prop_map(String::into_bytes),
        proptest::collection::vec(any::<u8>(), 0..200),
        (
            "[ -~]{0,200}",
            any::<u8>(),
            any::<proptest::sample::Index>()
        )
            .prop_map(|(t, b, at)| {
                let mut v = t.into_bytes();
                v.insert(at.index(v.len() + 1), b);
                v
            }),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn staged_keys_match_the_old_insert_for_any_values(
        values in proptest::collection::vec((0u32..3, value()), 0..40)
    ) {
        // Repeats exercise the value front cache.
        let mut values = values;
        let again: Vec<_> = values.iter().step_by(3).cloned().collect();
        values.extend(again);
        check(&values)?;
    }
}
