//! Word tokenizer for bloom keys and word/phrase match
//! (docs/log-segment-format.md "Tokenizer").
//!
//! This is a normative part of the format: it defines word semantics
//! identically on the write path (bloom insertion) and the read path (word
//! match), so the two can never disagree about what a "word" is.

use std::ops::ControlFlow;

/// Byte cap on a single token (docs/log-segment-format.md constant).
const TOKEN_MAX_BYTES: usize = 64;

/// Tokens of `text`: lowercase words split on any non-alphanumeric character.
///
/// - split on `!char::is_alphanumeric` (Unicode-aware);
/// - lowercase each character with `char::to_lowercase` (Unicode-aware),
///   dropping any resulting character that is not alphanumeric. Full case
///   mapping can emit a combining mark (U+0130 `İ` lowercases to `i` +
///   U+0307 COMBINING DOT ABOVE, a Mark); dropping it keeps every emitted
///   character alphanumeric, and folds `İ` to `i` exactly as a query typed
///   `istanbul` folds;
/// - truncate each token to its longest character-boundary prefix of at most
///   64 bytes, measured on the folded characters so a length-changing
///   lowercase can neither exceed the cap nor split a codepoint;
/// - drop empty tokens; keep duplicates (deduplication is the bloom's job).
///
/// Allocates one `Vec` per token; [`for_each_token`] yields the same tokens
/// without allocating.
pub fn tokens(text: &str) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    for_each_token(text, |tok| out.push(tok.to_vec()));
    out
}

/// Calls `f` with each of [`tokens`]`(text)`, in order, as a byte slice
/// borrowed from a stack buffer. Allocates nothing.
///
/// All-ASCII `text` takes a byte-wise path, where `char::is_alphanumeric`
/// and `char::to_lowercase` agree with their ASCII forms; any byte at or
/// above 0x80 sends the whole text through the Unicode path.
pub fn for_each_token(text: &str, mut f: impl FnMut(&[u8])) {
    let _ = try_for_each_token::<()>(text, |tok| {
        f(tok);
        ControlFlow::Continue(())
    });
}

/// [`for_each_token`] that stops at the first token for which `f` returns
/// `ControlFlow::Break`, and returns that break. Allocates nothing.
pub fn try_for_each_token<B>(
    text: &str,
    mut f: impl FnMut(&[u8]) -> ControlFlow<B>,
) -> ControlFlow<B> {
    if text.is_ascii() {
        ascii_tokens(text.as_bytes(), &mut f)
    } else {
        unicode_tokens(text, &mut f)
    }
}

/// Calls `f` with the tokens [`for_each_token`] yields for `bytes` read as
/// UTF-8, and with nothing at all when `bytes` is not valid UTF-8. Allocates
/// nothing.
///
/// All-ASCII `bytes` is tokenized without UTF-8 validation: a scan for a
/// byte at or above 0x80, then the byte-wise path. Any such byte sends
/// the whole value through `std::str::from_utf8` and the Unicode path, so an
/// invalid value yields no token, not even from an all-ASCII prefix.
pub fn for_each_token_bytes(bytes: &[u8], mut f: impl FnMut(&[u8])) {
    let _ = try_for_each_token_bytes::<()>(bytes, |tok| {
        f(tok);
        ControlFlow::Continue(())
    });
}

/// [`for_each_token_bytes`] that stops at the first token for which `f`
/// returns `ControlFlow::Break`, and returns that break. Invalid UTF-8 yields
/// no token and returns `Continue`. Allocates nothing.
pub fn try_for_each_token_bytes<B>(
    bytes: &[u8],
    mut f: impl FnMut(&[u8]) -> ControlFlow<B>,
) -> ControlFlow<B> {
    if bytes.is_ascii() {
        ascii_tokens(bytes, &mut f)
    } else if let Ok(text) = std::str::from_utf8(bytes) {
        unicode_tokens(text, &mut f)
    } else {
        ControlFlow::Continue(())
    }
}

fn ascii_tokens<B>(text: &[u8], f: &mut impl FnMut(&[u8]) -> ControlFlow<B>) -> ControlFlow<B> {
    let mut buf = [0u8; TOKEN_MAX_BYTES];
    let mut len = 0;
    for &b in text {
        if b.is_ascii_alphanumeric() {
            // Every character is one byte here, so a word past the cap just
            // stops appending.
            if len < TOKEN_MAX_BYTES {
                buf[len] = b.to_ascii_lowercase();
                len += 1;
            }
        } else if len > 0 {
            f(&buf[..len])?;
            len = 0;
        }
    }
    if len > 0 {
        f(&buf[..len])?;
    }
    ControlFlow::Continue(())
}

fn unicode_tokens<B>(text: &str, f: &mut impl FnMut(&[u8]) -> ControlFlow<B>) -> ControlFlow<B> {
    let mut buf = [0u8; TOKEN_MAX_BYTES];
    let mut len = 0;
    // Set once appending the next folded character would pass the cap: the
    // rest of the word is consumed but not appended.
    let mut truncated = false;
    for ch in text.chars() {
        if ch.is_alphanumeric() {
            if truncated {
                continue;
            }
            for lc in ch.to_lowercase() {
                // Full case mapping can emit a non-alphanumeric character
                // (U+0130 lowercases to 'i' + U+0307 COMBINING DOT ABOVE).
                // Drop it so every emitted character stays alphanumeric.
                if !lc.is_alphanumeric() {
                    continue;
                }
                let w = lc.len_utf8();
                if len + w > TOKEN_MAX_BYTES {
                    truncated = true;
                    break;
                }
                lc.encode_utf8(&mut buf[len..len + w]);
                len += w;
            }
        } else {
            if len > 0 {
                f(&buf[..len])?;
            }
            len = 0;
            truncated = false;
        }
    }
    if len > 0 {
        f(&buf[..len])?;
    }
    ControlFlow::Continue(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn toks(s: &str) -> Vec<Vec<u8>> {
        tokens(s)
    }

    fn bytes_toks(bytes: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        for_each_token_bytes(bytes, |t| out.push(t.to_vec()));
        out
    }

    /// What the bloom's `insert_text` tokenizes for a byte value before
    /// `for_each_token_bytes`: validate as UTF-8, then `for_each_token`.
    fn validated_toks(bytes: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if let Ok(s) = std::str::from_utf8(bytes) {
            for_each_token(s, |t| out.push(t.to_vec()));
        }
        out
    }

    #[test]
    fn bytes_entry_matches_for_each_token() {
        let long = format!("{} tail {}", "A".repeat(100), "b9".repeat(40));
        let cases: &[&str] = &[
            "GET /api/v1?x=1 timeout",
            "ERROR: Disk FULL on /dev/sda1 (errno=28); retry_in=5s",
            &long,
            &"x".repeat(64),
            &"y".repeat(65),
            "",
            " \t\r\n  ",
            "İstanbul İSTANBUL",
            "STRASSE straße ẞ",
            "ǅemal Ⅻ ﬀ ＡＢＣ",
            "a\u{00b7}b\u{3000}c",
            "éabc def",
            "abcédef ghi",
            "abc def é",
            &format!("{}é{}", "z".repeat(63), "q".repeat(10)),
        ];
        for s in cases {
            assert_eq!(bytes_toks(s.as_bytes()), toks(s), "{s:?}");
        }
        // A non-ASCII letter inside a word keeps the word whole.
        assert_eq!(
            bytes_toks("abcédef ghi".as_bytes()),
            vec!["abcédef".as_bytes().to_vec(), b"ghi".to_vec()]
        );
    }

    /// Invalid UTF-8 yields no token at all, wherever the invalid byte sits.
    #[test]
    fn invalid_utf8_yields_no_token() {
        let cases: &[&[u8]] = &[
            b"\xffabc def",
            b"GET /api/v1 timeout \xfe rest",
            b"time\xffout later",
            b"hello world caf\xc3",
            b"hello world \xe4\xb8",
            b"ab \xed\xa0\x80 cd",
        ];
        for b in cases {
            assert!(std::str::from_utf8(b).is_err(), "{b:?} must be invalid");
            assert_eq!(validated_toks(b), Vec::<Vec<u8>>::new(), "{b:?}");
            assert_eq!(bytes_toks(b), Vec::<Vec<u8>>::new(), "{b:?}");
        }
    }

    /// The `try_` variants stop at the first break and return it; invalid
    /// UTF-8 yields no token and continues.
    #[test]
    fn try_variants_stop_at_first_break() {
        for text in ["a B c d", "a É c d"] {
            let mut seen = Vec::new();
            let flow = try_for_each_token_bytes(text.as_bytes(), |t| {
                seen.push(t.to_vec());
                if seen.len() == 2 {
                    ControlFlow::Break(seen.len())
                } else {
                    ControlFlow::Continue(())
                }
            });
            assert_eq!(flow, ControlFlow::Break(2), "{text:?}");
            assert_eq!(seen, toks(text)[..2].to_vec(), "{text:?}");
            let mut n = 0;
            let flow = try_for_each_token(text, |_| {
                n += 1;
                ControlFlow::<()>::Continue(())
            });
            assert_eq!(flow, ControlFlow::Continue(()));
            assert_eq!(n, 4);
        }
        let flow = try_for_each_token_bytes(b"a \xff b", |_| ControlFlow::Break(()));
        assert_eq!(flow, ControlFlow::Continue(()));
    }

    #[test]
    fn splits_and_lowercases() {
        assert_eq!(
            toks("GET /api/v1?x=1 timeout"),
            vec![
                b"get".to_vec(),
                b"api".to_vec(),
                b"v1".to_vec(),
                b"x".to_vec(),
                b"1".to_vec(),
                b"timeout".to_vec(),
            ]
        );
    }

    #[test]
    fn truncates_at_64_bytes_on_char_boundary() {
        let long = "a".repeat(100);
        assert_eq!(tokens(&long)[0].len(), 64);
        // 'é' is two UTF-8 bytes; the prefix must land on a char boundary and
        // never exceed 64 bytes.
        let multi = "é".repeat(64);
        assert!(tokens(&multi)[0].len() <= 64);
        assert_eq!(tokens(&multi)[0].len() % 2, 0);
    }

    #[test]
    fn drops_empties_and_keeps_duplicates() {
        assert_eq!(toks("  ,, .. "), Vec::<Vec<u8>>::new());
        assert_eq!(
            toks("a a a"),
            vec![b"a".to_vec(), b"a".to_vec(), b"a".to_vec()]
        );
    }

    #[test]
    fn unicode_word_is_lowercased() {
        // A single uppercase multi-byte word lowercases and stays one token.
        assert_eq!(toks("STRASSE"), vec![b"strasse".to_vec()]);
    }

    #[test]
    fn full_case_mapping_stays_alphanumeric() {
        // U+0130 LATIN CAPITAL LETTER I WITH DOT ABOVE lowercases under the
        // full Unicode case mapping to "i" + U+0307 COMBINING DOT ABOVE.
        // U+0307 is a Mark, not alphanumeric: the fold drops it so the token
        // is plain "i".
        assert_eq!(toks("İ"), vec![b"i".to_vec()]);
        for tok in toks("İ") {
            let s = std::str::from_utf8(&tok).expect("valid utf-8");
            assert!(s.chars().all(|c| c.is_alphanumeric()));
        }
    }

    #[test]
    fn dotted_i_folds_to_ascii_across_case() {
        // "İstanbul", "ISTANBUL" and "istanbul" must all fold to the same
        // single token, so a query for any casing hits a document written
        // with any other.
        let expected = vec![b"istanbul".to_vec()];
        assert_eq!(toks("İstanbul"), expected);
        assert_eq!(toks("ISTANBUL"), expected);
        assert_eq!(toks("istanbul"), expected);
    }

    #[test]
    fn combining_marks_after_letter_fold_to_letter() {
        // Combining marks are not alphanumeric, so they act as separators:
        // a letter followed only by marks yields just the letter.
        assert_eq!(toks("a\u{0301}\u{0300}\u{0307}"), vec![b"a".to_vec()]);
    }

    #[test]
    fn fold_expanding_near_cap_never_splits_a_codepoint() {
        // Each 'İ' folds to a single ASCII 'i' (the combining mark is
        // dropped), so 100 of them fill the 64-byte token exactly and the
        // cap lands on a character boundary.
        let dotted = "İ".repeat(100);
        let out = tokens(&dotted);
        assert_eq!(out.len(), 1);
        assert!(out[0].len() <= 64);
        let s = std::str::from_utf8(&out[0])
            .expect("cap must stay on a char boundary, never splitting a codepoint");
        assert!(s.chars().all(|c| c.is_alphanumeric()));

        // A word built from characters whose lowercase is two bytes wide
        // ('Α' -> 'α', 2 bytes) reaches the byte cap on a whole character:
        // 32 characters is 64 bytes, so the token is capped at 32 chars and
        // never straddles a codepoint.
        let greek = "Α".repeat(64);
        let out = tokens(&greek);
        assert_eq!(out.len(), 1);
        assert!(out[0].len() <= 64);
        let s = std::str::from_utf8(&out[0])
            .expect("cap must stay on a char boundary, never splitting a codepoint");
        assert_eq!(s.chars().count(), 32);
        assert!(s.chars().all(|c| c.is_alphanumeric()));
    }

    /// Symmetry: the write path (bloom insertion / POSTINGS) and the read
    /// path (word/phrase match) must fold identically. They can only do so
    /// because both call this one `tokens` function; this test pins that a
    /// query term and the indexed body fold to the same token through the
    /// same function, so the two sides cannot drift.
    #[test]
    fn write_and_read_paths_fold_through_one_function() {
        // Simulates the ingest side (indexing a body) and the query side
        // (folding a user's search word) for the same word in different
        // casings.
        let indexed = tokens("İstanbul was Constantinople");
        let query = tokens("ISTANBUL");
        assert_eq!(query, vec![b"istanbul".to_vec()]);
        assert!(indexed.contains(&query[0]));
    }

    /// Acceptance test: pins the four normative rules from
    /// docs/log-segment-format.md "Tokenizer" in one place, independent of
    /// the smaller unit tests above.
    #[test]
    fn tokens_match_the_rlog_normative_definition() {
        // Rule 1 (split on any non-alphanumeric char, Unicode-aware) and
        // rule 4 (drop empty tokens, keep duplicates).
        assert_eq!(
            toks("GET /api/v1?x=1, timeout timeout"),
            vec![
                b"get".to_vec(),
                b"api".to_vec(),
                b"v1".to_vec(),
                b"x".to_vec(),
                b"1".to_vec(),
                b"timeout".to_vec(),
                b"timeout".to_vec(),
            ]
        );
        assert_eq!(toks("   ,,..  "), Vec::<Vec<u8>>::new());

        // Rule 1 again, with non-ASCII separators. The assertions above use
        // only ASCII punctuation, so on their own they would also pass for an
        // implementation that split on a hardcoded ASCII punctuation set and
        // treated every non-ASCII character as a word character. These pin
        // `char::is_alphanumeric` specifically: U+00B7 MIDDLE DOT and U+3000
        // IDEOGRAPHIC SPACE are both non-ASCII and both non-alphanumeric.
        assert_eq!(toks("a\u{00b7}b"), vec![b"a".to_vec(), b"b".to_vec()]);
        assert_eq!(
            toks("\u{03b1}\u{3000}\u{03b2}"),
            vec![
                "\u{03b1}".as_bytes().to_vec(),
                "\u{03b2}".as_bytes().to_vec()
            ]
        );

        // Rule 2: lowercase each token, Unicode-aware (`char::to_lowercase`,
        // not an ASCII-only lowercasing). Greek and Cyrillic letters
        // lowercase to their own multi-byte lowercase codepoints.
        assert_eq!(toks("ΑΒΓ"), vec!["αβγ".as_bytes().to_vec()]);
        assert_eq!(toks("МОСКВА"), vec!["москва".as_bytes().to_vec()]);

        // Rule 3: truncate to the longest character-boundary prefix of at
        // most 64 bytes. '世' is 3 bytes in UTF-8, so 64 is not a multiple
        // of its width: naive truncation at raw byte offset 64 would land 1
        // byte into the 22nd character (21 * 3 = 63, 22 * 3 = 66) and split
        // it. The tokenizer must instead stop at the last whole character,
        // 21 of them (63 bytes), never producing invalid UTF-8.
        let long = "世".repeat(30);
        let toks = toks(&long);
        assert_eq!(toks.len(), 1);
        assert!(toks[0].len() <= 64);
        assert_eq!(toks[0].len(), 63);
        let s = std::str::from_utf8(&toks[0])
            .expect("truncation must stay on a char boundary, never splitting a codepoint");
        assert_eq!(s.chars().count(), 21);
        assert_eq!(s, "世".repeat(21));
    }
}

/// Every token is at most 64 bytes, valid UTF-8, and contains no
/// non-alphanumeric character.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod proptests {
    use super::*;
    use proptest::prelude::*;

    /// The tokenizer as it was before ADR-3492 D4, code unchanged and
    /// comments removed, kept as the oracle for `tokens_are_unchanged`.
    fn oracle_tokens(text: &str) -> Vec<Vec<u8>> {
        /// Byte cap on a single token (docs/log-segment-format.md constant).
        const TOKEN_MAX_BYTES: usize = 64;

        let mut out = Vec::new();
        let mut cur = String::new();
        let mut truncated = false;

        let mut flush = |cur: &mut String, truncated: &mut bool| {
            if !cur.is_empty() {
                out.push(std::mem::take(cur).into_bytes());
            } else {
                cur.clear();
            }
            *truncated = false;
        };

        for ch in text.chars() {
            if ch.is_alphanumeric() {
                if truncated {
                    continue;
                }
                for lc in ch.to_lowercase() {
                    if !lc.is_alphanumeric() {
                        continue;
                    }
                    if cur.len() + lc.len_utf8() > TOKEN_MAX_BYTES {
                        truncated = true;
                        break;
                    }
                    cur.push(lc);
                }
            } else {
                flush(&mut cur, &mut truncated);
            }
        }
        flush(&mut cur, &mut truncated);
        out
    }

    /// Characters whose case mapping or class is an edge for the fold:
    /// expanding lowercase (`İ`), non-ASCII letters with ASCII lowercase
    /// (KELVIN SIGN), multi-byte lowercase (`Α`, `Σ`), titlecase (`ǅ`),
    /// non-alphanumeric non-ASCII separators and combining marks.
    const EDGE_CHARS: &[char] = &[
        '\u{0130}', '\u{212A}', '\u{0391}', '\u{03A3}', '\u{00DF}', '\u{00C9}', '\u{1E9E}',
        '\u{01C5}', '\u{216B}', '\u{FB00}', '\u{4E16}', '\u{0301}', '\u{0307}', '\u{00B7}',
        '\u{3000}', '\u{00A0}', '\u{0410}', '\u{FF21}',
    ];

    /// One run of text: ASCII, mixed-case, punctuation-only, a long word,
    /// edge characters, or arbitrary Unicode.
    fn piece() -> impl Strategy<Value = String> {
        prop_oneof![
            "[ -~]{0,40}",
            "[A-Za-z0-9]{1,24}",
            "[ -/:-@\\[-`{-~]{0,16}",
            "[a-zA-Z0-9]{60,140}",
            proptest::collection::vec(proptest::sample::select(EDGE_CHARS), 1..80)
                .prop_map(|cs| cs.into_iter().collect()),
            ".{0,24}",
        ]
    }

    fn text() -> impl Strategy<Value = String> {
        prop_oneof![
            Just(String::new()),
            "[ -~]{0,300}",
            proptest::collection::vec(piece(), 0..24).prop_map(|ps| ps.concat()),
            ".{0,200}",
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2048))]

        /// The new tokenizer yields exactly the oracle's tokens for each
        /// generated input, through both `tokens` and `for_each_token`.
        #[test]
        fn tokens_are_unchanged(text in text()) {
            let want = oracle_tokens(&text);
            prop_assert_eq!(tokens(&text), want.clone());
            let mut got = Vec::new();
            for_each_token(&text, |t| got.push(t.to_vec()));
            prop_assert_eq!(got, want);
        }
    }

    /// Byte values: arbitrary bytes, valid text, valid text with one byte
    /// inserted anywhere, and ASCII text cut off inside a multi-byte sequence.
    fn bytes() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            proptest::collection::vec(any::<u8>(), 0..300),
            text().prop_map(String::into_bytes),
            (text(), any::<proptest::sample::Index>(), any::<u8>()).prop_map(|(t, at, b)| {
                let mut v = t.into_bytes();
                v.insert(at.index(v.len() + 1), b);
                v
            }),
            (
                "[ -~]{0,250}",
                proptest::sample::select(vec![
                    &b"\xc3"[..],
                    &b"\xe4\xb8"[..],
                    &b"\xf0\x9f\x98"[..],
                ]),
            )
                .prop_map(|(t, tail)| [t.as_bytes(), tail].concat()),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2048))]

        /// `for_each_token_bytes` yields the oracle's tokens for valid UTF-8
        /// and no token for anything else, exactly as validating with
        /// `from_utf8` and then calling `for_each_token` does.
        #[test]
        fn bytes_tokens_match_validated_path(bytes in bytes()) {
            let mut got = Vec::new();
            for_each_token_bytes(&bytes, |t| got.push(t.to_vec()));
            let mut validated = Vec::new();
            if let Ok(s) = std::str::from_utf8(&bytes) {
                for_each_token(s, |t| validated.push(t.to_vec()));
                prop_assert_eq!(&got, &oracle_tokens(s));
            }
            prop_assert_eq!(got, validated);
        }
    }

    proptest! {
        #[test]
        fn token_invariants(text in ".*") {
            for tok in tokens(&text) {
                prop_assert!(tok.len() <= 64);
                let s = std::str::from_utf8(&tok).expect("valid utf-8");
                prop_assert!(!s.is_empty());
                prop_assert!(s.chars().all(|c| c.is_alphanumeric()));
            }
        }
    }
}
