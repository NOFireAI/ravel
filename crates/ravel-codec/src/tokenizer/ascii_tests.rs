//! `ascii_tokens` against `ascii_tokens_reference`, the byte-at-a-time loop:
//! the same tokens, in the same order, repeats included, through every public
//! entry point, and the same bloom bytes and sink stream over the bench's
//! cluster blocks.

use std::collections::HashSet;

use proptest::prelude::*;

use super::*;
use crate::bloom::{BloomBuilder, TokenSink};

#[allow(dead_code)]
#[path = "../../benches/common/cluster_blocks.rs"]
mod cluster_blocks;

fn reference(text: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let _ = ascii_tokens_reference::<()>(text, &mut |t| {
        out.push(t.to_vec());
        ControlFlow::Continue(())
    });
    out
}

/// The tokens `run` yields to a closure that breaks at token `n`, and what
/// `run` returned.
fn until_nth(
    n: usize,
    run: impl FnOnce(&mut dyn FnMut(&[u8]) -> ControlFlow<usize>) -> ControlFlow<usize>,
) -> (Vec<Vec<u8>>, ControlFlow<usize>) {
    let mut out = Vec::new();
    let flow = run(&mut |t| {
        out.push(t.to_vec());
        if out.len() == n {
            ControlFlow::Break(n)
        } else {
            ControlFlow::Continue(())
        }
    });
    (out, flow)
}

/// Asserts that all three entry points yield the reference loop's sequence
/// for `text`, and that a break at token `n` stops both at the same token.
fn assert_matches_reference(text: &str, n: usize) {
    assert!(text.is_ascii());
    let want = reference(text.as_bytes());
    let mut got = Vec::new();
    for_each_token(text, |t| got.push(t.to_vec()));
    assert_eq!(got, want, "for_each_token {text:?}");
    got.clear();
    for_each_token_bytes(text.as_bytes(), |t| got.push(t.to_vec()));
    assert_eq!(got, want, "for_each_token_bytes {text:?}");

    let stopped = until_nth(n, |f| try_for_each_token(text, f));
    assert_eq!(
        stopped,
        until_nth(n, |mut f| ascii_tokens_reference(text.as_bytes(), &mut f)),
        "try_for_each_token breaking at {n} {text:?}"
    );
    let want_flow = if (1..=want.len()).contains(&n) {
        ControlFlow::Break(n)
    } else {
        ControlFlow::Continue(())
    };
    assert_eq!(stopped.1, want_flow, "break at {n} {text:?}");
}

/// Every ASCII byte at every offset 0 to 15 of a buffer of separators and of
/// a buffer of word bytes.
#[test]
fn every_ascii_byte_at_every_offset_matches_the_reference() {
    for fill in *b" a" {
        for byte in 0x00..=0x7Fu8 {
            for at in 0..16 {
                let mut buf = [fill; 24];
                buf[at] = byte;
                let text = std::str::from_utf8(&buf).unwrap_or_default();
                assert_eq!(text.len(), buf.len());
                assert_matches_reference(text, 1);
            }
        }
    }
}

/// Words around the 64-byte cap at every start offset 0 to 7: all lowercase,
/// all uppercase, and lowercase with one uppercase letter at each position.
#[test]
fn long_words_at_every_offset_match_the_reference() {
    for len in [63usize, 64, 65, 200] {
        for offset in 0..8 {
            let lower: String = (b'a'..=b'z').cycle().take(len).map(char::from).collect();
            let mut words = vec![lower.clone(), lower.to_ascii_uppercase()];
            words.extend((0..len).map(|at| {
                let mut w = lower.clone();
                w[at..=at].make_ascii_uppercase();
                w
            }));
            for word in &words {
                for tail in ["", " tail"] {
                    assert_matches_reference(&format!("{}{word}{tail}", " ".repeat(offset)), 1);
                }
            }
        }
    }
}

/// One ASCII character, weighted to letters, digits and a few separators.
fn ascii_char() -> impl Strategy<Value = char> {
    prop_oneof![
        8 => proptest::char::range('a', 'z'),
        2 => proptest::char::range('A', 'Z'),
        3 => proptest::char::range('0', '9'),
        3 => proptest::sample::select(vec![' ', '/', ':', '-', '_', '{', '@']),
        1 => proptest::char::range('\u{0}', '\u{7F}'),
    ]
}

/// Arbitrary ASCII of 0 to 300 bytes, or a word of 63, 64, 65 or 200 bytes
/// after 0 to 7 separators, with more text behind it.
fn ascii_text() -> impl Strategy<Value = String> {
    let word = proptest::sample::select(vec![63usize, 64, 65, 200]).prop_flat_map(|len| {
        prop_oneof![
            proptest::collection::vec(proptest::char::range('a', 'z'), len),
            proptest::collection::vec(
                prop_oneof![
                    proptest::char::range('a', 'z'),
                    proptest::char::range('A', 'Z'),
                    proptest::char::range('0', '9'),
                ],
                len,
            ),
        ]
    });
    prop_oneof![
        proptest::collection::vec(ascii_char(), 0..=300).prop_map(String::from_iter),
        (
            0..8usize,
            word,
            proptest::collection::vec(ascii_char(), 0..40)
        )
            .prop_map(|(offset, word, tail)| {
                let mut s = " ".repeat(offset);
                s.extend(word);
                if !tail.is_empty() {
                    s.push(' ');
                }
                s.extend(tail);
                s
            }),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(4096))]

    /// The full sequence through each entry point, and a break at the `n`-th
    /// token.
    #[test]
    fn ascii_text_matches_the_reference(text in ascii_text(), n in 1..12usize) {
        assert_matches_reference(&text, n);
    }
}

#[derive(Default)]
struct Recorded(Vec<Vec<u8>>);

impl TokenSink for Recorded {
    fn token(&mut self, token: &[u8]) {
        self.0.push(token.to_vec());
    }
}

/// Over the bench's L0 and L1 cluster blocks, the crate builder's filter
/// equals the one built from the reference loop's tokens and the exact
/// values, and `insert_text_sink` records the reference loop's stream.
#[test]
fn cluster_blocks_build_the_reference_filter_and_sink_stream() {
    const SEED: u64 = 0x5421;
    let (l0, l1) = cluster_blocks::l0_and_l1();
    for (name, block) in [("L0", l0), ("L1", l1)] {
        let mut plain = BloomBuilder::new(SEED);
        let mut sinking = BloomBuilder::new(SEED);
        let mut oracle = BloomBuilder::new(SEED);
        let mut got = Recorded::default();
        let mut want: Vec<Vec<u8>> = Vec::new();
        block.for_each_text(|column_id, value| {
            plain.insert_text(column_id, value, cluster_blocks::EXACT_MAX);
            sinking.insert_text_sink(column_id, value, cluster_blocks::EXACT_MAX, &mut got);
            let tokens = reference(value);
            // A cached value replays its distinct tokens, so the recorded
            // stream is the full one only while no cacheable value repeats a
            // token.
            if value.len() <= cluster_blocks::EXACT_MAX {
                let distinct: HashSet<&Vec<u8>> = tokens.iter().collect();
                assert_eq!(distinct.len(), tokens.len(), "{name}: {value:?}");
            }
            for token in &tokens {
                oracle.insert(column_id, token);
            }
            if value.len() <= cluster_blocks::EXACT_MAX {
                oracle.insert(column_id, value);
            }
            want.extend(tokens);
        });
        assert!(want.len() > 100_000, "{name}: {} tokens", want.len());
        assert!(
            sinking.staging_counts().texts_skipped > 0,
            "{name}: the sink stream covers value cache hits"
        );
        assert_eq!(got.0.len(), want.len(), "{name}: sink token count");
        let differs = got.0.iter().zip(&want).position(|(g, w)| g != w);
        assert_eq!(differs, None, "{name}: first differing sink token");
        let want_bytes = oracle.finish_exact();
        assert!(
            plain.finish_exact() == want_bytes,
            "{name}: filter bytes differ"
        );
        assert!(
            sinking.finish_exact() == want_bytes,
            "{name}: sink filter bytes differ"
        );
    }
}
