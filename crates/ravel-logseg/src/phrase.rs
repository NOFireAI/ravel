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

use crate::record::WordTree;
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

    /// The query's tokens, in order, as the tokenizer emits them.
    pub(crate) fn query_tokens(&self) -> &[Vec<u8>] {
        &self.query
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
    if query.is_empty() {
        return true;
    }
    // Query tokens matched by the most recent value tokens.
    let mut state = 0usize;
    try_for_each_token_bytes(value, |tok| {
        if step(query, fail, &mut state, tok) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}

/// Advances the match state of a non-empty `query` by one value token and
/// reports whether the whole query has now matched.
fn step<T: AsRef<[u8]>>(query: &[T], fail: &[usize], state: &mut usize, tok: &[u8]) -> bool {
    loop {
        let Some(want) = query.get(*state) else {
            return true;
        };
        if tok == want.as_ref() {
            *state += 1;
            return *state == query.len();
        }
        if *state == 0 {
            return false;
        }
        *state = fail.get(*state - 1).copied().unwrap_or(0);
    }
}

/// Words whose match states [`AnyPhraseMatcher::matches`] keeps on the stack.
/// A matcher with more words allocates its states once per call.
const STACK_WORDS: usize = 32;

/// A disjunction of phrase queries, each tokenized once, matched against many
/// values. A value matches when any word's phrase matches it, exactly as the
/// OR of [`phrase_match`] over the words would say.
///
/// [`AnyPhraseMatcher::matches`] tokenizes the value once and advances every
/// word's match state on each token, stopping at the first word that matches.
#[derive(Clone, Debug)]
pub struct AnyPhraseMatcher {
    words: Vec<PhraseMatcher>,
    /// Some word has no tokens, so every value matches.
    any_empty: bool,
}

impl AnyPhraseMatcher {
    /// Tokenizes each word and precomputes its failure function.
    pub fn new<W: AsRef<str>>(words: &[W]) -> Self {
        let words: Vec<PhraseMatcher> = words
            .iter()
            .map(|w| PhraseMatcher::new(w.as_ref()))
            .collect();
        let any_empty = words.iter().any(|m| m.query.is_empty());
        Self { words, any_empty }
    }

    /// Whether any word's tokens appear in `value` as a contiguous run. A word
    /// with no tokens matches every value, and no words match nothing;
    /// otherwise a value that is not valid UTF-8 matches nothing. Allocates
    /// nothing for up to 32 words.
    pub fn matches(&self, value: &[u8]) -> bool {
        if self.any_empty {
            return true;
        }
        match self.words.len() {
            0 => false,
            1 => self
                .words
                .first()
                .is_some_and(|m| stream_match(&m.query, &m.fail, value)),
            n if n <= STACK_WORDS => {
                let mut states = [0usize; STACK_WORDS];
                self.run(value, &mut states[..n])
            }
            n => self.run(value, &mut vec![0usize; n]),
        }
    }

    /// Each word's tokens, in word order, and whether some word has none
    /// (so every value matches).
    pub(crate) fn word_tokens(&self) -> (impl ExactSizeIterator<Item = &[Vec<u8>]>, bool) {
        (
            self.words.iter().map(PhraseMatcher::query_tokens),
            self.any_empty,
        )
    }

    fn run(&self, value: &[u8], states: &mut [usize]) -> bool {
        try_for_each_token_bytes(value, |tok| {
            for (m, state) in self.words.iter().zip(states.iter_mut()) {
                if step(&m.query, &m.fail, state, tok) {
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        })
        .is_break()
    }
}

/// Distinct leaf queries whose match states [`WordTreeMatcher::matches`]
/// keeps on the stack. A tree with more distinct leaves allocates its states
/// once per call.
pub const TREE_STACK_LEAVES: usize = 32;

/// A boolean tree of phrase queries ([`WordTree`]), each leaf tokenized once,
/// matched against many values. A value matches exactly when the tree is
/// true with each leaf read as [`phrase_match`] of its word.
///
/// Leaves whose words tokenize alike share one match state.
/// [`WordTreeMatcher::matches`] tokenizes the value once and advances every
/// unmatched leaf's state on each token, stopping as soon as the leaves
/// matched so far decide the tree whatever the rest turn out to be.
#[derive(Clone, Debug)]
pub struct WordTreeMatcher {
    leaves: Vec<PhraseMatcher>,
    nodes: Vec<TreeNode>,
    root: usize,
}

/// A node of a [`WordTreeMatcher`]; children are indices into its `nodes`,
/// a leaf an index into its `leaves`.
#[derive(Clone, Debug)]
enum TreeNode {
    Leaf(usize),
    Not(usize),
    And(Vec<usize>),
    Or(Vec<usize>),
}

impl WordTreeMatcher {
    /// Tokenizes each leaf's word once and precomputes its failure function.
    pub fn new(tree: &WordTree) -> Self {
        let mut m = Self {
            leaves: Vec::new(),
            nodes: Vec::new(),
            root: 0,
        };
        let mut by_tokens = std::collections::HashMap::new();
        m.root = m.compile(tree, &mut by_tokens);
        m
    }

    fn compile(
        &mut self,
        tree: &WordTree,
        by_tokens: &mut std::collections::HashMap<Vec<Vec<u8>>, usize>,
    ) -> usize {
        let node = match tree {
            WordTree::Leaf(word) => {
                let matcher = PhraseMatcher::new(word);
                let next = self.leaves.len();
                let leaf = *by_tokens.entry(matcher.query.clone()).or_insert(next);
                if leaf == next {
                    self.leaves.push(matcher);
                }
                TreeNode::Leaf(leaf)
            }
            WordTree::Not(child) => TreeNode::Not(self.compile(child, by_tokens)),
            WordTree::And(children) => TreeNode::And(
                children
                    .iter()
                    .map(|c| self.compile(c, by_tokens))
                    .collect(),
            ),
            WordTree::Or(children) => TreeNode::Or(
                children
                    .iter()
                    .map(|c| self.compile(c, by_tokens))
                    .collect(),
            ),
        };
        self.nodes.push(node);
        self.nodes.len() - 1
    }

    /// The number of distinct leaf queries (leaves that tokenize alike count
    /// once).
    pub fn distinct_leaves(&self) -> usize {
        self.leaves.len()
    }

    /// Whether the tree is true for `value`, each leaf being whether its
    /// word's tokens appear in `value` as a contiguous run: a leaf with no
    /// tokens is true for every value, and any other leaf is false for a
    /// value that is not valid UTF-8, as [`phrase_match`] says. Allocates
    /// nothing for up to [`TREE_STACK_LEAVES`] distinct leaves.
    pub fn matches(&self, value: &[u8]) -> bool {
        let n = self.leaves.len();
        if n <= TREE_STACK_LEAVES {
            let mut states = [0usize; TREE_STACK_LEAVES];
            let mut matched = [false; TREE_STACK_LEAVES];
            self.run(value, &mut states[..n], &mut matched[..n])
        } else {
            self.run(value, &mut vec![0usize; n], &mut vec![false; n])
        }
    }

    fn run(&self, value: &[u8], states: &mut [usize], matched: &mut [bool]) -> bool {
        for (m, hit) in self.leaves.iter().zip(matched.iter_mut()) {
            *hit = m.query.is_empty();
        }
        let pending =
            |matched: &[bool], i: usize| matched.get(i).copied().unwrap_or(false).then_some(true);
        if let Some(v) = self.eval(self.root, &|i| pending(&*matched, i)) {
            return v;
        }
        let _ = try_for_each_token_bytes(value, |tok| {
            let mut flipped = false;
            for ((m, state), hit) in self
                .leaves
                .iter()
                .zip(states.iter_mut())
                .zip(matched.iter_mut())
            {
                if !*hit && step(&m.query, &m.fail, state, tok) {
                    *hit = true;
                    flipped = true;
                }
            }
            if flipped && self.eval(self.root, &|i| pending(&*matched, i)).is_some() {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        self.eval(self.root, &|i| {
            Some(matched.get(i).copied().unwrap_or(false))
        }) == Some(true)
    }

    /// The tree's value under three-valued (Kleene) logic, `None` being
    /// unknown: a leaf takes `leaf`'s value, `Not` negates, `And` is false
    /// when a child is false and true when all are, `Or` the dual.
    fn eval(&self, node: usize, leaf: &impl Fn(usize) -> Option<bool>) -> Option<bool> {
        match self.nodes.get(node)? {
            TreeNode::Leaf(i) => leaf(*i),
            TreeNode::Not(c) => self.eval(*c, leaf).map(|v| !v),
            TreeNode::And(children) => {
                let mut all = Some(true);
                for &c in children {
                    match self.eval(c, leaf) {
                        Some(false) => return Some(false),
                        None => all = None,
                        Some(true) => {}
                    }
                }
                all
            }
            TreeNode::Or(children) => {
                let mut any = Some(false);
                for &c in children {
                    match self.eval(c, leaf) {
                        Some(true) => return Some(true),
                        None => any = None,
                        Some(false) => {}
                    }
                }
                any
            }
        }
    }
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

        /// `AnyPhraseMatcher` matches a value exactly when some word's
        /// `phrase_match` does, on ASCII, Unicode and invalid-UTF-8 values,
        /// for zero words, words with no tokens, and more words than the
        /// stack holds. Some words are windows of the body's own text so
        /// matches are common.
        #[test]
        fn any_phrase_match_equals_or_of_phrase_match(
            value in body(),
            words in proptest::collection::vec(query(), 0..6),
            from_body in proptest::collection::vec(
                (any::<proptest::sample::Index>(), 0usize..20),
                0..3,
            ),
            many in any::<bool>(),
        ) {
            let text = String::from_utf8_lossy(&value);
            let chars: Vec<char> = text.chars().collect();
            let mut words = words;
            for (start, len) in from_body {
                let s = start.index(chars.len() + 1);
                words.push(chars[s..(s + len).min(chars.len())].iter().collect());
            }
            if many {
                // Past the stack's word count: the states go on the heap.
                let pad = STACK_WORDS + 1 - words.len().min(STACK_WORDS + 1);
                words.extend(std::iter::repeat_n("absent".to_string(), pad));
                words.rotate_right(pad);
            }
            let want = words.iter().any(|w| phrase_match(&value, w));
            prop_assert_eq!(AnyPhraseMatcher::new(&words).matches(&value), want);
            let reference = words.iter().any(|w| reference_phrase_match(&value, w));
            prop_assert_eq!(want, reference);
        }

        /// `WordTreeMatcher` matches a value exactly when the tree, each
        /// leaf read as `reference_phrase_match`, is true: on ASCII,
        /// Unicode and invalid-UTF-8 values, for trees up to depth 4 with
        /// NOT, empty AND and OR, repeated and token-less leaves, and more
        /// distinct leaves than the stack holds.
        #[test]
        fn word_tree_match_equals_tree_of_phrase_match(
            value in body(),
            tree in word_tree(),
            window in (any::<proptest::sample::Index>(), 0usize..20),
            many in any::<bool>(),
        ) {
            let text = String::from_utf8_lossy(&value);
            let chars: Vec<char> = text.chars().collect();
            let s = window.0.index(chars.len() + 1);
            let from_body: String = chars[s..(s + window.1).min(chars.len())].iter().collect();
            let mut tree = WordTree::Or(vec![
                tree,
                WordTree::And(vec![
                    WordTree::Leaf(from_body),
                    WordTree::Not(Box::new(WordTree::Leaf("timeout".into()))),
                ]),
            ]);
            if many {
                // Past the stack's leaf count: the states go on the heap.
                let pad: Vec<WordTree> = (0..=TREE_STACK_LEAVES)
                    .map(|i| WordTree::Leaf(format!("absent{i}")))
                    .collect();
                tree = WordTree::And(vec![WordTree::Not(Box::new(WordTree::Or(pad))), tree]);
            }
            let m = WordTreeMatcher::new(&tree);
            if many {
                prop_assert!(m.distinct_leaves() > TREE_STACK_LEAVES);
            }
            prop_assert_eq!(m.matches(&value), reference_tree(&value, &tree));
        }
    }

    fn reference_tree(value: &[u8], tree: &WordTree) -> bool {
        match tree {
            WordTree::Leaf(w) => reference_phrase_match(value, w),
            WordTree::And(c) => c.iter().all(|t| reference_tree(value, t)),
            WordTree::Or(c) => c.iter().any(|t| reference_tree(value, t)),
            WordTree::Not(c) => !reference_tree(value, c),
        }
    }

    fn word_tree() -> impl Strategy<Value = WordTree> {
        query()
            .prop_map(WordTree::Leaf)
            .prop_recursive(4, 32, 4, |inner| {
                prop_oneof![
                    proptest::collection::vec(inner.clone(), 0..4).prop_map(WordTree::And),
                    proptest::collection::vec(inner.clone(), 0..4).prop_map(WordTree::Or),
                    inner.prop_map(|t| WordTree::Not(Box::new(t))),
                ]
            })
    }

    fn l(w: &str) -> WordTree {
        WordTree::Leaf(w.to_string())
    }

    fn n(t: WordTree) -> WordTree {
        WordTree::Not(Box::new(t))
    }

    /// Hand-picked trees: NOT, AND inside OR at depth 2, phrases, a
    /// token-less leaf and an invalid-UTF-8 value.
    #[test]
    fn word_tree_match_known_cases() {
        let and = WordTree::And;
        let or = WordTree::Or;
        let cases: Vec<(&[u8], WordTree, bool)> = vec![
            (
                b"error in cache",
                and(vec![l("error"), n(l("cache"))]),
                false,
            ),
            (b"error in disk", and(vec![l("error"), n(l("cache"))]), true),
            (b"cache only", n(l("error")), true),
            // Q09: at least two of four.
            (
                b"failed charge",
                or(vec![
                    and(vec![l("error"), l("failed")]),
                    and(vec![l("failed"), l("charge")]),
                ]),
                true,
            ),
            (
                b"failed alone",
                or(vec![
                    and(vec![l("error"), l("failed")]),
                    and(vec![l("failed"), l("charge")]),
                ]),
                false,
            ),
            // An AND at depth 2 is not an OR.
            (
                b"error",
                or(vec![and(vec![l("error"), l("failed")]), l("absent")]),
                false,
            ),
            (b"a a a b", and(vec![l("a a b"), n(l("b a"))]), true),
            (b"a b a", and(vec![l("a b"), n(l("b a"))]), false),
            (b"x", or(vec![]), false),
            (b"x", and(vec![]), true),
            (b"\xff x", l("x"), false),
            (b"\xff x", n(l("x")), true),
            (b"\xff x", l(" - "), true),
            (b"\xff x", n(l(" - ")), false),
            (b"x y", and(vec![l(""), n(l("y"))]), false),
        ];
        for (value, tree, want) in cases {
            assert_eq!(reference_tree(value, &tree), want, "{value:?} {tree:?}");
            assert_eq!(
                WordTreeMatcher::new(&tree).matches(value),
                want,
                "{value:?} {tree:?}"
            );
        }
    }

    #[test]
    fn any_phrase_match_known_cases() {
        let cases: &[(&[u8], &[&str], bool)] = &[
            (b"disk failed to place pod", &["failed to place"], true),
            (b"failed: could not place", &["failed to place"], false),
            (b"failed to place", &["x", "y", "failed to place"], true),
            (b"x y z", &["a", "b"], false),
            (b"x y z", &[], false),
            (b"\xff x", &[], false),
            (b"\xff x", &["a", ""], true),
            (b"\xff x", &["x"], false),
            (b"a a a b", &["c", "a a b"], true),
            (b"a b a b a c", &["a b a c", "z"], true),
            ("İstanbul calling".as_bytes(), &["nope", "ISTANBUL"], true),
        ];
        for &(value, words, want) in cases {
            assert_eq!(
                AnyPhraseMatcher::new(words).matches(value),
                want,
                "{value:?} {words:?}"
            );
            assert_eq!(
                words.iter().any(|w| phrase_match(value, w)),
                want,
                "{value:?} {words:?}"
            );
        }
    }
}
