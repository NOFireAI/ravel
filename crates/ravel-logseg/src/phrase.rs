//! Phrase/word match over a tokenized value (docs/log-segment-format.md
//! "Tokenizer"): `word` tokenizes to one or more query tokens; a single token
//! requires containment, multiple tokens require an in-order contiguous run in
//! the tokenized value.
//!
//! The value is tokenized once, left to right, by the allocation-free
//! tokenizer, and matched against the query tokens with the Knuth-Morris-Pratt
//! failure function over tokens: on a mismatch the match state falls back to
//! the longest query prefix that is still a suffix of the tokens seen, so an
//! overlapping phrase (`a a b` in `a a a b`) is found without keeping the
//! value's tokens. The scan stops at the first full match.

use std::ops::ControlFlow;

use crate::tokenizer::{for_each_token, tokens, try_for_each_token_bytes};

/// Query tokens [`phrase_match`] holds on the stack. A query with more tokens
/// builds a [`PhraseMatcher`] on the heap for the call.
const STACK_TOKENS: usize = 8;
/// The tokenizer's byte cap on one token, the size of each stack slot.
const TOKEN_MAX_BYTES: usize = 64;

/// A phrase query tokenized once, matched against many values.
#[derive(Clone, Debug)]
pub struct PhraseMatcher {
    query: Vec<Vec<u8>>,
    fail: Vec<usize>,
}

impl PhraseMatcher {
    /// Tokenizes `word` and precomputes its failure function.
    pub fn new(word: &str) -> Self {
        let query = tokens(word);
        let mut fail = vec![0; query.len()];
        failure(&query, &mut fail);
        Self { query, fail }
    }

    /// Whether `value` holds the query's tokens as a contiguous run. An empty
    /// query matches every value; otherwise a value that is not valid UTF-8
    /// matches nothing. Allocates nothing.
    pub fn matches(&self, value: &[u8]) -> bool {
        stream_match(&self.query, &self.fail, value)
    }
}

/// Phrase/word match of `value` against `word` (see the module docs).
///
/// `pub` (re-exported as `reader::phrase_match`) so `ravel-sql`'s `has_word`
/// UDF calls this directly instead of keeping its own copy: the pushed
/// `Predicate::HasWord` filter and the UDF re-applied above the scan must
/// agree on every row for the pushdown to stay sound.
///
/// Allocates nothing when `word` has at most 8 tokens; a longer query
/// allocates its [`PhraseMatcher`]. Callers matching one query against many
/// values should build a [`PhraseMatcher`] once instead.
pub fn phrase_match(value: &[u8], word: &str) -> bool {
    let mut bufs = [[0u8; TOKEN_MAX_BYTES]; STACK_TOKENS];
    let mut lens = [0usize; STACK_TOKENS];
    let mut count = 0usize;
    let mut fits = true;
    for_each_token(word, |tok| {
        match (bufs.get_mut(count), lens.get_mut(count)) {
            (Some(buf), Some(len)) => match buf.get_mut(..tok.len()) {
                Some(slot) => {
                    slot.copy_from_slice(tok);
                    *len = tok.len();
                }
                None => fits = false,
            },
            _ => fits = false,
        }
        count += 1;
    });
    if !fits {
        return PhraseMatcher::new(word).matches(value);
    }
    let all: [&[u8]; STACK_TOKENS] = std::array::from_fn(|i| &bufs[i][..lens[i]]);
    let query = &all[..count];
    let mut fail = [0usize; STACK_TOKENS];
    let fail = &mut fail[..count];
    failure(query, fail);
    stream_match(query, fail, value)
}

/// `fail[i]` is the length of the longest proper prefix of `query[..=i]` that
/// is also its suffix.
fn failure<T: AsRef<[u8]>>(query: &[T], fail: &mut [usize]) {
    let mut k = 0usize;
    for i in 1..query.len() {
        while k > 0 && query[i].as_ref() != query[k].as_ref() {
            k = fail[k - 1];
        }
        if query[i].as_ref() == query[k].as_ref() {
            k += 1;
        }
        fail[i] = k;
    }
}

fn stream_match<T: AsRef<[u8]>>(query: &[T], fail: &[usize], value: &[u8]) -> bool {
    let n = query.len();
    if n == 0 {
        return true;
    }
    // Query tokens matched by the most recent value tokens.
    let mut state = 0usize;
    try_for_each_token_bytes(value, |tok| {
        loop {
            if tok == query[state].as_ref() {
                state += 1;
                if state == n {
                    return ControlFlow::Break(());
                }
                break;
            }
            if state == 0 {
                break;
            }
            state = fail[state - 1];
        }
        ControlFlow::Continue(())
    })
    .is_break()
}

/// The implementation before #5020, kept as the oracle for the differential
/// test.
#[cfg(test)]
pub(crate) fn reference_phrase_match(value: &[u8], word: &str) -> bool {
    let query = tokens(word);
    if query.is_empty() {
        return true;
    }
    let text = match std::str::from_utf8(value) {
        Ok(s) => s,
        Err(_) => return false,
    };
    let toks = tokens(text);
    toks.windows(query.len()).any(|w| w == query.as_slice())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn known_cases() {
        let cases: &[(&[u8], &str, bool)] = &[
            (b"connection timeout", "timeout", true),
            (b"connection timeout", "time", false),
            (b"GET /api/v1 TIMEOUT", "timeout", true),
            (b"a a a b", "a a b", true),
            (b"a b a b a c", "a b a c", true),
            (b"a b a b a b", "a b a c", false),
            (b"x y", "", true),
            (b"\xff x", "", true),
            (b"\xff x", "x", false),
            (b"", "x", false),
            ("İstanbul calling".as_bytes(), "ISTANBUL calling", true),
            (
                b"one two three four five six seven eight nine ten",
                "two three four five six seven eight nine ten",
                true,
            ),
            (
                b"one two three four five six seven eight nine ten",
                "two three four five six seven eight nine eleven",
                false,
            ),
        ];
        for &(value, word, want) in cases {
            assert_eq!(
                reference_phrase_match(value, word),
                want,
                "{value:?} {word:?}"
            );
            assert_eq!(phrase_match(value, word), want, "{value:?} {word:?}");
            assert_eq!(
                PhraseMatcher::new(word).matches(value),
                want,
                "{value:?} {word:?}"
            );
        }
    }

    /// Words drawn from a small vocabulary so phrases repeat and overlap.
    const VOCAB: &[&str] = &[
        "a",
        "A",
        "b",
        "time",
        "timeout",
        "TimeOut",
        "x9",
        "42",
        "İstanbul",
        "istanbul",
        "STRASSE",
        "straße",
        "ΑΒΓ",
        "αβγ",
        "世界",
        "ǅemal",
    ];
    const SEPS: &[&str] = &[" ", "  ", ",", "/", "-", "\u{00b7}", "\u{3000}", "\t", ""];

    fn vocab_text(max: usize) -> impl Strategy<Value = String> {
        proptest::collection::vec(
            (
                proptest::sample::select(VOCAB),
                proptest::sample::select(SEPS),
            ),
            0..max,
        )
        .prop_map(|parts| parts.into_iter().map(|(w, s)| format!("{w}{s}")).collect())
    }

    fn body() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            vocab_text(40).prop_map(String::into_bytes),
            "[ -~]{0,200}".prop_map(String::into_bytes),
            ".{0,80}".prop_map(String::into_bytes),
            "[ \t\r\n]{0,8}".prop_map(String::into_bytes),
            "[ab ]{0,40}".prop_map(String::into_bytes),
            proptest::collection::vec(any::<u8>(), 0..120),
            (
                vocab_text(20),
                any::<proptest::sample::Index>(),
                0x80u8..=0xff
            )
                .prop_map(|(t, at, b)| {
                    let mut v = t.into_bytes();
                    v.insert(at.index(v.len() + 1), b);
                    v
                }),
        ]
    }

    fn query() -> impl Strategy<Value = String> {
        prop_oneof![
            vocab_text(2),
            vocab_text(5),
            vocab_text(12),
            "[ab ]{0,12}",
            "[ \t]{0,4}",
            Just(String::new()),
            ".{0,16}",
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(4096))]

        /// `phrase_match` and `PhraseMatcher::matches` return exactly what the
        /// pre-#5020 implementation returns, on every generated input. A query
        /// taken from a window of the body's own text makes matches common.
        #[test]
        fn phrase_match_streaming_matches_reference(
            value in body(),
            word in query(),
            from_body in any::<bool>(),
            start in any::<proptest::sample::Index>(),
            len in 0usize..40,
        ) {
            let word = if from_body {
                let text = String::from_utf8_lossy(&value);
                let chars: Vec<char> = text.chars().collect();
                let s = start.index(chars.len() + 1);
                chars[s..(s + len).min(chars.len())].iter().collect()
            } else {
                word
            };
            let want = reference_phrase_match(&value, &word);
            prop_assert_eq!(phrase_match(&value, &word), want);
            prop_assert_eq!(PhraseMatcher::new(&word).matches(&value), want);
        }
    }
}
