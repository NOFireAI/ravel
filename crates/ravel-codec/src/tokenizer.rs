//! Word tokenizer for bloom keys and word/phrase match
//! (docs/log-segment-format.md "Tokenizer").
//!
//! This is a normative part of the format: it defines word semantics
//! identically on the write path (bloom insertion) and the read path (word
//! match), so the two can never disagree about what a "word" is.

use std::ops::ControlFlow;
use std::sync::OnceLock;

use crate::bloom::padded_word;

/// Byte cap on a single token (docs/log-segment-format.md constant).
pub const TOKEN_MAX_BYTES: usize = 64;

/// Identifies the tokenizer a derived index was built under (ADR-5255
/// decision 2). An index stamped with a different identifier is incompatible.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TokenizerId {
    /// Version of the rules in docs/log-segment-format.md "Tokenizer".
    pub rules: u16,
    /// First 16 bytes of [`tables_digest`]: the Unicode answers the
    /// tokenizer uses.
    pub tables: [u8; 16],
}

/// The identifier of this tokenizer.
///
/// `rules` moves when any rule of docs/log-segment-format.md "Tokenizer"
/// changes: the split, the fold, the dropped marks, or the 64-byte
/// truncation. `tables` moves when [`tables_digest`] changes: it hashes every
/// scalar value's alphanumeric answer and filtered lowercase, so it also moves
/// on a fold change for a character the tokenizer never folds;
/// `tokenizer_tables_digest_matches_constant` fails until it is moved, and
/// `tokenizer_rules_pin` fails when output changes under the same `rules`.
pub const TOKENIZER_ID: TokenizerId = TokenizerId {
    rules: 1,
    tables: [
        0x34, 0x24, 0xb0, 0x93, 0x3b, 0xf5, 0x26, 0x3e, 0x3b, 0x45, 0xf4, 0xe8, 0x3b, 0xb1, 0x9f,
        0xea,
    ],
};

/// Whether `c` is a word character. The one split answer the Unicode path
/// uses, and the one [`tables_digest`] hashes.
fn is_word_char(c: char) -> bool {
    c.is_alphanumeric()
}

/// The characters word character `c` contributes to its token: its full
/// lowercase mapping with every non-word character dropped. The one fold
/// answer the Unicode path uses, and the one [`tables_digest`] hashes.
fn fold_char(c: char) -> impl Iterator<Item = char> {
    c.to_lowercase().filter(|&lc| is_word_char(lc))
}

/// First 16 bytes of a blake3 digest over every Unicode scalar value `c`, in
/// ascending order, of `c` as `u32` little-endian, `is_word_char(c)` as one
/// byte, and the UTF-8 bytes of `fold_char(c)`.
///
/// The folded bytes carry no length, yet the stream is unambiguous: they hold
/// no zero byte (NUL is not a word character) while every following `c`, a
/// known value, has a zero high byte.
pub fn tables_digest() -> [u8; 16] {
    let mut hasher = blake3::Hasher::new();
    let mut buf = [0u8; 4];
    for c in (0..=u32::from(char::MAX)).filter_map(char::from_u32) {
        hasher.update(&u32::from(c).to_le_bytes());
        hasher.update(&[u8::from(is_word_char(c))]);
        for lc in fold_char(c) {
            hasher.update(lc.encode_utf8(&mut buf).as_bytes());
        }
    }
    let mut out = [0u8; 16];
    out.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    out
}

/// Whether [`tables_digest`] on this build equals [`TOKENIZER_ID`]`.tables`.
/// Computed once per process; a `false` means the toolchain's Unicode
/// answers differ from the ones the constant was taken under.
pub fn tokenizer_id_matches_runtime() -> bool {
    static MATCHES: OnceLock<bool> = OnceLock::new();
    *MATCHES.get_or_init(|| tables_digest() == TOKENIZER_ID.tables)
}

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
/// borrowed from a stack buffer or, for an ASCII word with no uppercase
/// letter, from `text`. Allocates nothing.
///
/// All-ASCII `text` takes an ASCII path, where `char::is_alphanumeric`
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
/// byte at or above 0x80, then the ASCII path. Any such byte sends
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

/// Bytes [`ascii_tokens`] classifies at a time.
const ASCII_BLOCK: usize = 64;

/// The tokens of `text`, which must be all ASCII: a byte at or above 0x80
/// breaks the byte-lane arithmetic of [`ascii_classes`].
///
/// A word with no uppercase letter is passed as a slice of `text`, any other
/// as a slice of a lowercased copy on the stack.
fn ascii_tokens<B>(text: &[u8], f: &mut impl FnMut(&[u8]) -> ControlFlow<B>) -> ControlFlow<B> {
    // The word the previous block ended inside: where it starts, and whether
    // it holds an uppercase letter so far.
    let mut open: Option<(usize, bool)> = None;
    let mut base = 0;
    // `<=`: when the text ends at a block boundary, the empty block after it
    // closes an open word.
    while base <= text.len() {
        let AsciiBlock {
            mut word,
            upper,
            lower,
        } = ascii_block(&text[base..text.len().min(base + ASCII_BLOCK)]);
        if let Some((start, had_upper)) = open {
            let run = word.trailing_ones();
            if run == u64::BITS {
                open = Some((start, had_upper || upper != 0));
                base += ASCII_BLOCK;
                continue;
            }
            let in_run = (1u64 << run) - 1;
            let end = (base + run as usize).min(start + TOKEN_MAX_BYTES);
            let token = &text[start..end];
            if had_upper || upper & in_run != 0 {
                let mut buf = [0u8; TOKEN_MAX_BYTES];
                for (folded, b) in buf.iter_mut().zip(token) {
                    *folded = b.to_ascii_lowercase();
                }
                f(&buf[..token.len()])?;
            } else {
                f(token)?;
            }
            open = None;
            word &= !in_run;
        }
        while word != 0 {
            let start = word.trailing_zeros();
            let end = start + (word >> start).trailing_ones();
            if end == u64::BITS {
                open = Some((base + start as usize, upper >> start != 0));
                break;
            }
            // The word ends inside the block, so it is under the cap.
            let after = u64::MAX << end;
            let (start, end) = (start as usize, end as usize);
            f(if upper & word & !after == 0 {
                &text[base + start..base + end]
            } else {
                &lower[start..end]
            })?;
            word &= after;
        }
        base += ASCII_BLOCK;
    }
    ControlFlow::Continue(())
}

/// At most [`ASCII_BLOCK`] ASCII bytes, classified. Bit `i` of a mask is byte
/// `i`; bits past the end are clear.
struct AsciiBlock {
    /// The ASCII letters and digits.
    word: u64,
    /// The uppercase letters.
    upper: u64,
    /// The bytes with bit 5 set, which lowercases a letter and leaves a digit
    /// as it is. A byte that is neither holds no meaningful value.
    lower: [u8; ASCII_BLOCK],
}

#[inline(always)]
fn ascii_block(bytes: &[u8]) -> AsciiBlock {
    let mut block = AsciiBlock {
        word: 0,
        upper: 0,
        lower: [0; ASCII_BLOCK],
    };
    let (chunks, rest) = bytes.as_chunks::<8>();
    // NUL is not a word byte, so the padding ends the last word.
    let last = (!rest.is_empty()).then(|| padded_word(rest));
    let eights = chunks.iter().map(|c| u64::from_le_bytes(*c)).chain(last);
    let (lowers, _) = block.lower.as_chunks_mut::<8>();
    let mut shift = 0;
    for (x, lower) in eights.zip(lowers) {
        let folded = x | (ONES * 0x20);
        let (word, upper) = ascii_classes(x, folded);
        block.word |= word << shift;
        block.upper |= upper << shift;
        *lower = folded.to_le_bytes();
        shift += 8;
    }
    block
}

/// A 1 in each byte.
const ONES: u64 = 0x0101_0101_0101_0101;

/// Of the eight ASCII bytes of `x`, the word bytes and the uppercase letters,
/// bit `i` for byte `i` counted from the least significant. `folded` is `x`
/// with bit 5 of each byte set.
#[inline(always)]
fn ascii_classes(x: u64, folded: u64) -> (u64, u64) {
    // The top bit of each byte that is at least `c`. Bytes and addend are at
    // most 0x7F and 0x80, so no lane carries into the next.
    let at_least = |x: u64, c: u8| x + ONES * u64::from(0x80 - c);
    let digit = at_least(x, b'0') & !at_least(x, b'9' + 1);
    let letter = at_least(folded, b'a') & !at_least(folded, b'z' + 1);
    // Bit 5 is clear in an uppercase letter; the shift moves it to the top.
    let upper = letter & !(x << 2);
    // Gathers the eight top bits into the low byte.
    let pack = |m: u64| ((m >> 7) & ONES).wrapping_mul(0x0102_0408_1020_4080) >> 56;
    (pack(digit | letter), pack(upper))
}

/// The byte-at-a-time ASCII loop: the oracle `ascii_tokens` is tested
/// against.
#[cfg(test)]
fn ascii_tokens_reference<B>(
    text: &[u8],
    f: &mut impl FnMut(&[u8]) -> ControlFlow<B>,
) -> ControlFlow<B> {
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
        if is_word_char(ch) {
            if truncated {
                continue;
            }
            // Full case mapping can emit a non-alphanumeric character
            // (U+0130 lowercases to 'i' + U+0307 COMBINING DOT ABOVE);
            // `fold_char` drops it so every emitted character stays
            // alphanumeric.
            for lc in fold_char(ch) {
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
mod ascii_tests;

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

    fn owned(want: &[&str]) -> Vec<Vec<u8>> {
        want.iter().map(|t| t.as_bytes().to_vec()).collect()
    }

    /// ADR-5255 decision 2: the constant equals the digest of this build's
    /// Unicode answers.
    #[test]
    fn tokenizer_tables_digest_matches_constant() {
        assert_eq!(tables_digest(), TOKENIZER_ID.tables);
        assert_eq!(TOKENIZER_ID.rules, 1);
    }

    #[test]
    fn tokenizer_id_matches_runtime_true() {
        assert!(tokenizer_id_matches_runtime());
        assert!(tokenizer_id_matches_runtime());
    }

    /// ADR-5255 decision 2: fixed inputs and their exact token sequences
    /// under `rules` 1. A change here moves `TOKENIZER_ID.rules`.
    #[test]
    fn tokenizer_rules_pin() {
        let x65 = format!("{}Y", "x".repeat(64));
        let ab200 = "Ab".repeat(100);
        let e200 = "É".repeat(100);
        let cjk201 = "世".repeat(67);
        let cases: Vec<(&str, Vec<Vec<u8>>)> = vec![
            (
                "GET /api/v1?x=1 timeout",
                owned(&["get", "api", "v1", "x", "1", "timeout"]),
            ),
            ("HeLLo WoRLD_42", owned(&["hello", "world", "42"])),
            (
                "\u{0130}stanbul \u{0130}STANBUL \u{0130}",
                owned(&["istanbul", "istanbul", "i"]),
            ),
            (
                "e\u{0301}te cafe\u{0301}\u{0300}s",
                owned(&["e", "te", "cafe", "s"]),
            ),
            (
                "日本語のテキスト、中文 ＡＢＣ",
                owned(&["日本語のテキスト", "中文", "ａｂｃ"]),
            ),
            (&x65, vec![vec![b'x'; 64]]),
            (&ab200, owned(&[&"ab".repeat(32)])),
            (&e200, owned(&[&"é".repeat(32)])),
            (&cjk201, owned(&[&"世".repeat(21)])),
            ("", Vec::new()),
        ];
        for (input, want) in &cases {
            assert_eq!(&toks(input), want, "{input:?}");
            assert_eq!(&bytes_toks(input.as_bytes()), want, "{input:?}");
        }
        assert_eq!(bytes_toks(b"ok \xff fine"), Vec::<Vec<u8>>::new());
        assert_eq!(bytes_toks(b"ok caf\xc3"), Vec::<Vec<u8>>::new());
        assert_eq!(bytes_toks(b""), Vec::<Vec<u8>>::new());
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
