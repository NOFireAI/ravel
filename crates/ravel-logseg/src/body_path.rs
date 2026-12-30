//! The value of a declared log body path, read from the stored body text
//! (ADR-5699 decision 3).
//!
//! [`body_path_value`] is a single-pass scanner. It builds no tree, keeps one
//! bit per open container instead of recursing, and records where the value is
//! while it checks the rest of the text.
//!
//! The rules:
//!
//! - The whole text must be one JSON object (RFC 8259) with optional JSON
//!   whitespace around it. A defect anywhere, also after the value, makes the
//!   result null.
//! - The path is walked through nested objects by key, compared after
//!   unescaping. A missing key, or anything but an object before the last key,
//!   is null.
//! - When an object on the path repeats the key, its first occurrence in text
//!   order is taken, and a later one is not looked at even if the first gives
//!   null.
//! - The value's token must have the declared type. Nothing is cast.
//! - A text with more than [`MAX_BODY_JSON_DEPTH`] containers open at once is
//!   null.

use std::borrow::Cow;

/// The most objects and arrays a body may have open at one point, the outer
/// object included. OTLP ingest stores bodies nested up to 100 levels
/// (`MAX_ATTRIBUTE_NESTING_DEPTH` in `ravel-otlp`), so this must not go below
/// that. The scanner keeps one bit per level in a `u128`, so it cannot go
/// above 128 either.
pub const MAX_BODY_JSON_DEPTH: u32 = 128;

/// The declared type of a body path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BodyPathType {
    /// A JSON string.
    Str,
    /// A JSON number with no fraction and no exponent, within `i64`.
    I64,
    /// `true` or `false`.
    Bool,
}

/// The value at a body path. A string borrows the body text unless it holds an
/// escape.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BodyPathValue<'a> {
    Str(Cow<'a, str>),
    I64(i64),
    Bool(bool),
}

/// The value of type `ty` at `path` (object keys, outermost first) in the body
/// `text`, or `None` for null. The module documentation has the rules. An empty
/// `path` names no value and is null.
///
/// Allocates only to return a string that holds an escape.
pub fn body_path_value<'a, K: AsRef<str>>(
    text: &'a str,
    path: &[K],
    ty: BodyPathType,
) -> Option<BodyPathValue<'a>> {
    if path.is_empty() {
        return None;
    }
    match find(text, path, ty)? {
        Found::Str(token) if token.escaped => {
            let mut out = String::with_capacity(token.raw.len());
            unescape(token.raw, |piece| {
                out.push_str(piece);
                true
            })?;
            Some(BodyPathValue::Str(Cow::Owned(out)))
        }
        Found::Str(token) => Some(BodyPathValue::Str(Cow::Borrowed(token.raw))),
        Found::I64(v) => Some(BodyPathValue::I64(v)),
        Found::Bool(v) => Some(BodyPathValue::Bool(v)),
    }
}

/// A string token without its quotes, already checked.
#[derive(Clone, Copy)]
struct StrToken<'a> {
    raw: &'a str,
    escaped: bool,
}

impl StrToken<'_> {
    fn equals(self, key: &str) -> bool {
        if !self.escaped {
            return self.raw == key;
        }
        let mut rest = key;
        let all_matched = unescape(self.raw, |piece| match rest.strip_prefix(piece) {
            Some(tail) => {
                rest = tail;
                true
            }
            None => false,
        });
        all_matched.is_some() && rest.is_empty()
    }
}

enum Found<'a> {
    Str(StrToken<'a>),
    I64(i64),
    Bool(bool),
}

/// What the scanner expects next.
enum Step {
    /// A key, or the end of an object just opened.
    FirstKey,
    Key,
    /// An element, or the end of an array just opened.
    FirstElement,
    Element,
    /// A comma or the end of the innermost container.
    AfterValue,
}

/// Bytes that end a run of plain string characters: a quote, a backslash or a
/// control character. The lowest set bit is in the first such byte of `word`;
/// a bit above it may be set for a byte that is not one.
fn string_stops(word: u64) -> u64 {
    const ONES: u64 = 0x0101_0101_0101_0101;
    // Swapping 0x20 with 0x22 puts the quote right after the control
    // characters, so one comparison finds both.
    let quote_or_control = (word ^ (ONES * 0x02)).wrapping_sub(ONES * 0x21);
    let backslash = (word ^ (ONES * b'\\' as u64)).wrapping_sub(ONES);
    (quote_or_control | backslash) & !word & (ONES * 0x80)
}

/// Checks the whole text and returns the token at `path` if it has type
/// `ty`. `None` is a malformed text or a null value.
fn find<'a, K: AsRef<str>>(text: &'a str, path: &[K], ty: BodyPathType) -> Option<Found<'a>> {
    let bytes = text.as_bytes();
    let (first, mut pos) = token(bytes, 0)?;
    if first != b'{' {
        return None;
    }
    pos += 1;
    let mut depth: u32 = 1;
    // One bit per open container, the innermost lowest: 1 is an object.
    let mut objects: u128 = 1;
    // The part of the path not matched yet, and the depth of the object
    // whose keys are compared with its first key. Empty once the value is
    // decided.
    let mut rest: &[K] = path;
    let mut search_depth: u32 = 1;
    let mut found = None;
    let mut step = Step::FirstKey;
    loop {
        // Whether the value about to be read is the one the path names.
        let mut on_path = false;
        match step {
            Step::FirstKey | Step::Key => {
                let (byte, at) = token(bytes, pos)?;
                pos = at;
                if byte == b'}' && matches!(step, Step::FirstKey) {
                    step = Step::AfterValue;
                    continue;
                }
                if byte != b'"' {
                    return None;
                }
                let start = pos + 1;
                let (end, escaped) = string_end(bytes, start)?;
                let (colon, at) = token(bytes, end + 1)?;
                if colon != b':' {
                    return None;
                }
                pos = at + 1;
                if depth == search_depth
                    && let Some((want, tail)) = rest.split_first()
                    && (StrToken {
                        raw: text.get(start..end)?,
                        escaped,
                    })
                    .equals(want.as_ref())
                {
                    on_path = true;
                    rest = tail;
                }
            }
            Step::FirstElement => {
                if token(bytes, pos)?.0 == b']' {
                    step = Step::AfterValue;
                    continue;
                }
            }
            Step::Element => {}
            Step::AfterValue => {
                let in_object = objects & 1 == 1;
                let (byte, at) = token(bytes, pos)?;
                pos = at + 1;
                match byte {
                    b',' if in_object => step = Step::Key,
                    b',' => step = Step::Element,
                    b'}' | b']' if in_object == (byte == b'}') => {
                        if depth == search_depth {
                            rest = &[];
                        }
                        depth -= 1;
                        objects >>= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    _ => return None,
                }
                continue;
            }
        }

        let is_value = on_path && rest.is_empty();
        step = Step::AfterValue;
        let (byte, start) = token(bytes, pos)?;
        match byte {
            open @ (b'{' | b'[') => {
                if depth == MAX_BODY_JSON_DEPTH {
                    return None;
                }
                pos = start + 1;
                depth += 1;
                let object = open == b'{';
                objects = objects << 1 | u128::from(object);
                step = if object {
                    Step::FirstKey
                } else {
                    Step::FirstElement
                };
                if on_path && object {
                    search_depth = depth;
                } else if on_path {
                    rest = &[];
                }
                continue;
            }
            b'"' => {
                let (end, escaped) = string_end(bytes, start + 1)?;
                pos = end + 1;
                if is_value && ty == BodyPathType::Str {
                    let raw = text.get(start + 1..end)?;
                    found = Some(Found::Str(StrToken { raw, escaped }));
                }
            }
            b't' => {
                pos = literal(bytes, start, b"true")?;
                if is_value && ty == BodyPathType::Bool {
                    found = Some(Found::Bool(true));
                }
            }
            b'f' => {
                pos = literal(bytes, start, b"false")?;
                if is_value && ty == BodyPathType::Bool {
                    found = Some(Found::Bool(false));
                }
            }
            b'n' => pos = literal(bytes, start, b"null")?,
            _ => {
                let (end, integer) = number_end(bytes, start)?;
                pos = end;
                if is_value && integer && ty == BodyPathType::I64 {
                    found = text.get(start..end)?.parse().ok().map(Found::I64);
                }
            }
        }
        if on_path {
            rest = &[];
        }
    }
    if skip_space(bytes, pos) == bytes.len() {
        found
    } else {
        None
    }
}

fn skip_space(bytes: &[u8], mut pos: usize) -> usize {
    while let Some(b' ' | b'\t' | b'\n' | b'\r') = bytes.get(pos) {
        pos += 1;
    }
    pos
}

/// The first byte at or after `pos` that is not whitespace, and its position.
#[inline(always)]
fn token(bytes: &[u8], pos: usize) -> Option<(u8, usize)> {
    let byte = *bytes.get(pos)?;
    if byte > b' ' {
        return Some((byte, pos));
    }
    let pos = skip_space(bytes, pos);
    Some((*bytes.get(pos)?, pos))
}

/// The end of `word`, if it is at `pos`.
fn literal(bytes: &[u8], pos: usize, word: &[u8]) -> Option<usize> {
    let found = bytes.get(pos..)?.starts_with(word);
    found.then_some(pos + word.len())
}

/// The end of the digits at `pos`, of which there must be at least one.
fn digits_end(bytes: &[u8], pos: usize) -> Option<usize> {
    let mut end = pos;
    while let Some(b'0'..=b'9') = bytes.get(end) {
        end += 1;
    }
    (end > pos).then_some(end)
}

/// The end of the number at `pos`, and whether it has neither a fraction nor
/// an exponent.
fn number_end(bytes: &[u8], mut pos: usize) -> Option<(usize, bool)> {
    if bytes.get(pos) == Some(&b'-') {
        pos += 1;
    }
    if bytes.get(pos) == Some(&b'0') {
        pos += 1;
    } else {
        pos = digits_end(bytes, pos)?;
    }
    let mut integer = true;
    if bytes.get(pos) == Some(&b'.') {
        integer = false;
        pos = digits_end(bytes, pos + 1)?;
    }
    if let Some(b'e' | b'E') = bytes.get(pos) {
        integer = false;
        pos += 1;
        if let Some(b'+' | b'-') = bytes.get(pos) {
            pos += 1;
        }
        pos = digits_end(bytes, pos)?;
    }
    Some((pos, integer))
}

/// The position of the quote that ends the string whose first character is at
/// `pos`, and whether the string holds an escape.
#[inline(always)]
fn string_end(bytes: &[u8], mut pos: usize) -> Option<(usize, bool)> {
    let mut escaped = false;
    loop {
        while let Some(chunk) = bytes.get(pos..)?.first_chunk::<8>() {
            let stops = string_stops(u64::from_le_bytes(*chunk));
            if stops != 0 {
                pos += (stops.trailing_zeros() / 8) as usize;
                break;
            }
            pos += 8;
        }
        match *bytes.get(pos)? {
            b'"' => return Some((pos, escaped)),
            b'\\' => {
                escaped = true;
                pos += escape(bytes.get(pos..)?)?.1;
            }
            0..=0x1f => return None,
            _ => pos += 1,
        }
    }
}

/// The character the escape at the start of `bytes` stands for, and the
/// escape's length. `None` for an unknown escape or a lone surrogate.
fn escape(bytes: &[u8]) -> Option<(char, usize)> {
    let c = match bytes.get(1)? {
        b'"' => '"',
        b'\\' => '\\',
        b'/' => '/',
        b'b' => '\u{8}',
        b'f' => '\u{c}',
        b'n' => '\n',
        b'r' => '\r',
        b't' => '\t',
        b'u' => {
            let first = hex4(bytes.get(2..6)?)?;
            if !(0xd800..0xdc00).contains(&first) {
                // `from_u32` refuses a low surrogate that no high one precedes.
                return Some((char::from_u32(first)?, 6));
            }
            if bytes.get(6..8)? != b"\\u" {
                return None;
            }
            let second = hex4(bytes.get(8..12)?)?;
            if !(0xdc00..0xe000).contains(&second) {
                return None;
            }
            let code = 0x10000 + ((first - 0xd800) << 10) + (second - 0xdc00);
            return Some((char::from_u32(code)?, 12));
        }
        _ => return None,
    };
    Some((c, 2))
}

fn hex4(digits: &[u8]) -> Option<u32> {
    digits
        .iter()
        .try_fold(0, |n, &d| Some(n << 4 | char::from(d).to_digit(16)?))
}

/// Passes the unescaped text of `raw` to `piece`, in order and in parts, until
/// it returns false. `None` if it did, or if an escape is invalid.
fn unescape(raw: &str, mut piece: impl FnMut(&str) -> bool) -> Option<()> {
    let mut rest = raw;
    while let Some(at) = rest.find('\\') {
        let (plain, tail) = rest.split_at_checked(at)?;
        let (c, len) = escape(tail.as_bytes())?;
        if !piece(plain) || !piece(c.encode_utf8(&mut [0; 4])) {
            return None;
        }
        rest = tail.get(len..)?;
    }
    piece(rest).then_some(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::fmt;

    use proptest::prelude::*;
    use serde::de::{Deserializer as _, MapAccess, Visitor};
    use serde_json::value::RawValue;

    use super::BodyPathType::{Bool, I64, Str};
    use super::*;

    fn s(v: &str) -> Option<BodyPathValue<'_>> {
        Some(BodyPathValue::Str(Cow::Borrowed(v)))
    }

    fn i(v: i64) -> Option<BodyPathValue<'static>> {
        Some(BodyPathValue::I64(v))
    }

    fn b(v: bool) -> Option<BodyPathValue<'static>> {
        Some(BodyPathValue::Bool(v))
    }

    #[test]
    fn value_follows_the_token_type_rules() {
        type Case<'a> = (
            &'a str,
            &'a [&'a str],
            BodyPathType,
            Option<BodyPathValue<'a>>,
        );
        let cases: &[Case<'_>] = &[
            // The three types, and no cast between them.
            (r#"{"a":"x"}"#, &["a"], Str, s("x")),
            (r#"{"a":""}"#, &["a"], Str, s("")),
            (r#"{"a":7}"#, &["a"], I64, i(7)),
            (r#"{"a":true}"#, &["a"], Bool, b(true)),
            (r#"{"a":false}"#, &["a"], Bool, b(false)),
            (r#"{"a":"7"}"#, &["a"], I64, None),
            (r#"{"a":"true"}"#, &["a"], Bool, None),
            (r#"{"a":7}"#, &["a"], Str, None),
            (r#"{"a":1}"#, &["a"], Bool, None),
            (r#"{"a":true}"#, &["a"], Str, None),
            (r#"{"a":true}"#, &["a"], I64, None),
            (r#"{"a":null}"#, &["a"], Str, None),
            (r#"{"a":null}"#, &["a"], I64, None),
            (r#"{"a":null}"#, &["a"], Bool, None),
            (r#"{"a":{"b":1}}"#, &["a"], I64, None),
            (r#"{"a":["x"]}"#, &["a"], Str, None),
            // Integers. A double of 1000 is stored without a fraction.
            (r#"{"a":1000}"#, &["a"], I64, i(1000)),
            (r#"{"a":0}"#, &["a"], I64, i(0)),
            (r#"{"a":-0}"#, &["a"], I64, i(0)),
            (r#"{"a":-5}"#, &["a"], I64, i(-5)),
            (r#"{"a":9007199254740993}"#, &["a"], I64, i((1 << 53) + 1)),
            (r#"{"a":9223372036854775807}"#, &["a"], I64, i(i64::MAX)),
            (r#"{"a":9223372036854775808}"#, &["a"], I64, None),
            (r#"{"a":-9223372036854775808}"#, &["a"], I64, i(i64::MIN)),
            (r#"{"a":-9223372036854775809}"#, &["a"], I64, None),
            (r#"{"a":1.0}"#, &["a"], I64, None),
            (r#"{"a":-0.0}"#, &["a"], I64, None),
            (r#"{"a":1e2}"#, &["a"], I64, None),
            (r#"{"a":1E+2}"#, &["a"], I64, None),
            (r#"{"a":10e-1}"#, &["a"], I64, None),
            // A number that is malformed, or valid beside the value.
            (r#"{"a":01}"#, &["a"], I64, None),
            (r#"{"a":+1}"#, &["a"], I64, None),
            (r#"{"a":-}"#, &["a"], I64, None),
            (r#"{"a":1,"b":1.}"#, &["a"], I64, None),
            (r#"{"a":1,"b":.5}"#, &["a"], I64, None),
            (r#"{"a":1,"b":1e}"#, &["a"], I64, None),
            (r#"{"a":1,"b":NaN}"#, &["a"], I64, None),
            (r#"{"a":1,"b":-1.5e-300}"#, &["a"], I64, i(1)),
            // The walk.
            (r#"{"a":{"b":{"c":1}}}"#, &["a", "b", "c"], I64, i(1)),
            (r#"{"x":{"id":1},"id":2}"#, &["id"], I64, i(2)),
            (r#"{"user":{"id":1}}"#, &["id"], I64, None),
            (r#"{"a":{"x":{"b":1},"b":2}}"#, &["a", "b"], I64, i(2)),
            (r#"{"a":{"x":1},"b":2}"#, &["a", "b"], I64, None),
            (r#"{"x":[{"a":1}],"a":2}"#, &["a"], I64, i(2)),
            (r#"{"a.b":1}"#, &["a", "b"], I64, None),
            (r#"{"a.b":1}"#, &["a.b"], I64, i(1)),
            (r#"{"":1}"#, &[""], I64, i(1)),
            (r#"{"ab":1}"#, &["a"], I64, None),
            (r#"{"a":1}"#, &["ab"], I64, None),
            (r#"{"a":1}"#, &["b"], I64, None),
            (r#"{"a":1}"#, &["a", "b"], I64, None),
            (r#"{"a":"b"}"#, &["a", "b"], Str, None),
            (r#"{"a":null}"#, &["a", "b"], Str, None),
            (r#"{"a":[{"b":1}]}"#, &["a", "b"], I64, None),
            (r#"{"a":[{"b":1}]}"#, &["a", "0", "b"], I64, None),
            ("{}", &["a"], I64, None),
            (r#"{"a":1}"#, &[], I64, None),
            // The first occurrence of a repeated key, at every level.
            (r#"{"a":1,"a":2}"#, &["a"], I64, i(1)),
            (r#"{"a":"x","a":2}"#, &["a"], I64, None),
            (r#"{"a":{"b":1,"b":2}}"#, &["a", "b"], I64, i(1)),
            (r#"{"a":{"b":1},"a":{"b":2}}"#, &["a", "b"], I64, i(1)),
            (r#"{"a":{"c":1},"a":{"b":2}}"#, &["a", "b"], I64, None),
            (r#"{"a":{},"a":{"b":2}}"#, &["a", "b"], I64, None),
            (r#"{"a":1,"a":{"b":2}}"#, &["a", "b"], I64, None),
            (r#"{"a":[],"a":{"b":2}}"#, &["a", "b"], I64, None),
            (r#"{"\u0061":1,"a":2}"#, &["a"], I64, i(1)),
            // Bodies that are not one object.
            ("", &["a"], I64, None),
            ("  ", &["a"], I64, None),
            (r#"[{"a":1}]"#, &["a"], I64, None),
            ("1", &["a"], I64, None),
            ("null", &["a"], I64, None),
            (r#""{\"a\":1}""#, &["a"], I64, None),
            ("plain text", &["a"], I64, None),
            (r#"{"a":1} x"#, &["a"], I64, None),
            (r#"{"a":1}{"a":1}"#, &["a"], I64, None),
            (r#"{"a":1}}"#, &["a"], I64, None),
            ("\u{feff}{\"a\":1}", &["a"], I64, None),
            // Whitespace: the four JSON characters and no other.
            (
                " \t\r\n{ \"a\" : [ ] , \"b\" :\n1 } \t\r\n",
                &["b"],
                I64,
                i(1),
            ),
            ("{ }", &["a"], I64, None),
            ("{\"a\":\u{b}1}", &["a"], I64, None),
            ("{\"a\":1}\u{a0}", &["a"], I64, None),
            // Malformed after the value.
            (r#"{"a":1"#, &["a"], I64, None),
            (r#"{"a":1,}"#, &["a"], I64, None),
            (r#"{"a":1,"b"}"#, &["a"], I64, None),
            (r#"{"a":1,"b":}"#, &["a"], I64, None),
            (r#"{"a":1 "b":2}"#, &["a"], I64, None),
            (r#"{"a":1,"b":tru}"#, &["a"], I64, None),
            (r#"{"a":1,"b":nul"#, &["a"], I64, None),
            (r#"{"a":1,"b":[1,]}"#, &["a"], I64, None),
            (r#"{"a":1,"b":[1}}"#, &["a"], I64, None),
            (r#"{"a":1,"b":{]}"#, &["a"], I64, None),
            (r#"{"a":1]"#, &["a"], I64, None),
            (r#"{"a":1,"b":"x}"#, &["a"], I64, None),
            (r#"{"a":1,'b':2}"#, &["a"], I64, None),
            (r#"{,"a":1}"#, &["a"], I64, None),
            // Escapes.
            (
                r#"{"a":"\"\\\/\b\f\n\r\t\u00e9\u0000"}"#,
                &["a"],
                Str,
                s("\"\\/\u{8}\u{c}\n\r\t\u{e9}\0"),
            ),
            (r#"{"a":"x\uD83D\ude00y"}"#, &["a"], Str, s("x\u{1f600}y")),
            (r#"{"a":"é😀"}"#, &["a"], Str, s("é😀")),
            (r#"{"\u0061\n":"x"}"#, &["a\n"], Str, s("x")),
            (r#"{"\u0061b":"x"}"#, &["a"], Str, None),
            (r#"{"\u0061":"x"}"#, &["ab"], Str, None),
            (r#"{"a\u002eb":1}"#, &["a.b"], I64, i(1)),
            (r#"{"a":{"\ud83d\ude00":1}}"#, &["a", "😀"], I64, i(1)),
            (r#"{"a":"\x"}"#, &["a"], Str, None),
            (r#"{"a":"\u00g0"}"#, &["a"], Str, None),
            (r#"{"a":"\u+123"}"#, &["a"], Str, None),
            (r#"{"a":"\u12"}"#, &["a"], Str, None),
            (r#"{"a":"\ud800"}"#, &["a"], Str, None),
            (r#"{"a":"\ud800\ud800"}"#, &["a"], Str, None),
            (r#"{"a":"\ud800\u0061"}"#, &["a"], Str, None),
            (r#"{"a":"\ud800xxxxxx"}"#, &["a"], Str, None),
            (r#"{"a":"\udc00"}"#, &["a"], Str, None),
            (r#"{"a":1,"b":"\udc00"}"#, &["a"], I64, None),
            (r#"{"a":1,"\x":2}"#, &["a"], I64, None),
            ("{\"a\":\"x\ny\"}", &["a"], Str, None),
            ("{\"a\":\"0123456789\u{1f}\"}", &["a"], Str, None),
            ("{\"a\":\"\u{7f}\"}", &["a"], Str, s("\u{7f}")),
        ];
        for (text, path, ty, want) in cases {
            assert_eq!(
                &body_path_value(text, path, *ty),
                want,
                "{text} at {path:?} as {ty:?}"
            );
        }
    }

    /// `depth` containers around `inner`, the outer ones objects under `k`.
    fn nested(depth: usize, array: impl Fn(usize) -> bool, inner: &str) -> String {
        let kinds: Vec<bool> = (0..depth).map(|level| level > 0 && array(level)).collect();
        let mut text = String::new();
        for &array in &kinds {
            text.push_str(if array { "[" } else { "{\"k\":" });
        }
        text.push_str(inner);
        for &array in kinds.iter().rev() {
            text.push(if array { ']' } else { '}' });
        }
        text
    }

    #[test]
    fn nesting_past_the_limit_is_null() {
        let limit = MAX_BODY_JSON_DEPTH as usize;
        assert_eq!(limit, 128);
        // The nesting OTLP ingest accepts.
        assert!(limit >= 100);
        for (depth, want) in [(100, i(1)), (limit, i(1)), (limit + 1, None)] {
            // The value itself at that depth.
            let text = nested(depth, |_| false, "1");
            assert_eq!(body_path_value(&text, &vec!["k"; depth], I64), want);
            // A value beside a container that reaches that depth.
            for array in [true, false] {
                let deep = nested(depth, |level| array || level % 2 == 0, "0");
                let inner = deep.strip_prefix("{\"k\":").expect("an object");
                let text = format!("{{\"a\":1,\"k\":{inner}");
                assert_eq!(body_path_value(&text, &["a"], I64), want, "{depth}");
            }
        }
        // Far past it, closed and not closed.
        let text = nested(1_000_000, |_| true, "0");
        assert_eq!(body_path_value(&text, &["k"], I64), None);
        assert_eq!(body_path_value(&text[..1_000_000], &["k"], I64), None);
    }

    /// The string scan reads eight bytes at a time.
    #[test]
    fn a_string_character_is_accepted_at_any_offset() {
        for c in (0..=0x7f).map(char::from).chain(['é', '😀']) {
            for before in 0..17 {
                let value = format!("{}{c}{}", "x".repeat(before), "x".repeat(9));
                let text = format!("{{\"a\":\"{value}\"}}");
                let plain = c >= ' ' && c != '"' && c != '\\';
                let want = if plain { s(&value) } else { None };
                assert_eq!(body_path_value(&text, &["a"], Str), want, "{text:?}");
            }
        }
    }

    #[test]
    fn a_string_is_owned_only_when_it_holds_an_escape() {
        let value = |text| match body_path_value(text, &["a"], Str) {
            Some(BodyPathValue::Str(v)) => v,
            other => panic!("{other:?}"),
        };
        assert!(matches!(value(r#"{"a":"plain é"}"#), Cow::Borrowed(_)));
        assert!(matches!(value(r#"{"a":"pl\u0061in"}"#), Cow::Owned(_)));
        assert!(matches!(value(r#"{"\u0061":"x"}"#), Cow::Borrowed(_)));
    }

    /// A full parse. An object is the list of its entries in text order, so a
    /// repeated key keeps every occurrence; scalars other than strings keep
    /// their token text.
    enum Tree<'a> {
        Object(Vec<(String, Tree<'a>)>),
        Array,
        Str(String),
        Scalar(&'a str),
    }

    struct Entries;

    impl<'de> Visitor<'de> for Entries {
        type Value = Vec<(String, &'de RawValue)>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an object")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut entries = Vec::new();
            while let Some(entry) = map.next_entry()? {
                entries.push(entry);
            }
            Ok(entries)
        }
    }

    /// serde_json reads the tokens. A `RawValue` is checked only loosely (a
    /// lone surrogate passes), so every nested value is parsed again as what
    /// it is.
    fn parse(text: &str, depth: u32) -> Option<Tree<'_>> {
        let raw: &RawValue = serde_json::from_str(text).ok()?;
        let token = raw.get();
        let nested = depth + 1;
        match token.as_bytes().first()? {
            b'{' if nested <= MAX_BODY_JSON_DEPTH => serde_json::Deserializer::from_str(token)
                .deserialize_map(Entries)
                .ok()?
                .into_iter()
                .map(|(key, value)| Some((key, parse(value.get(), nested)?)))
                .collect::<Option<_>>()
                .map(Tree::Object),
            b'[' if nested <= MAX_BODY_JSON_DEPTH => {
                for value in serde_json::from_str::<Vec<&RawValue>>(token).ok()? {
                    parse(value.get(), nested)?;
                }
                Some(Tree::Array)
            }
            b'{' | b'[' => None,
            b'"' => serde_json::from_str(token).ok().map(Tree::Str),
            _ => Some(Tree::Scalar(token)),
        }
    }

    fn reference(text: &str, path: &[String], ty: BodyPathType) -> Option<BodyPathValue<'static>> {
        let mut at = &parse(text, 0)?;
        if path.is_empty() || !matches!(at, Tree::Object(_)) {
            return None;
        }
        for want in path {
            let Tree::Object(entries) = at else {
                return None;
            };
            // `find` stops at the first occurrence in text order.
            at = &entries.iter().find(|(key, _)| key == want)?.1;
        }
        match (ty, at) {
            (Str, Tree::Str(v)) => Some(BodyPathValue::Str(Cow::Owned(v.clone()))),
            (Bool, Tree::Scalar("true")) => b(true),
            (Bool, Tree::Scalar("false")) => b(false),
            (I64, Tree::Scalar(token)) if !token.contains(['.', 'e', 'E']) => {
                token.parse().ok().and_then(i)
            }
            _ => None,
        }
    }

    /// Few keys, so that objects repeat them and paths hit them.
    const KEYS: [&str; 5] = ["a", "b", "id", "é\n", ""];

    /// `text` as a JSON string; `style` picks per character whether it is
    /// written as itself, as a short escape or as `\u`.
    fn quote(text: &str, style: u32) -> String {
        let mut out = String::from("\"");
        for (at, c) in text.chars().enumerate() {
            let must = matches!(c, '"' | '\\' | '\0'..='\x1f');
            let choice = style.rotate_right(at as u32 * 2) % 4;
            match c {
                '\n' if choice > 1 => out.push_str("\\n"),
                '"' | '\\' | '/' if choice > 1 => out.extend(['\\', c]),
                _ if must || choice == 0 => {
                    for unit in c.encode_utf16(&mut [0; 2]) {
                        out.push_str(&if style.is_multiple_of(2) {
                            format!("\\u{unit:04x}")
                        } else {
                            format!("\\u{unit:04X}")
                        });
                    }
                }
                _ => out.push(c),
            }
        }
        out.push('"');
        out
    }

    fn space() -> impl Strategy<Value = &'static str> {
        prop_oneof![6 => Just(""), 1 => Just(" "), 1 => Just("\n\t\r ")]
    }

    fn string() -> impl Strategy<Value = String> {
        let text = prop_oneof![
            "[a-z\"\\\\/\n\u{0}é😀]{0,12}",
            any::<String>(),
            Just("id".to_string()),
        ];
        (text, any::<u32>()).prop_map(|(text, style)| quote(&text, style))
    }

    fn number() -> impl Strategy<Value = String> {
        prop_oneof![
            any::<i64>().prop_map(|v| v.to_string()),
            (-3i64..3).prop_map(|v| v.to_string()),
            (i128::from(i64::MAX) - 2..i128::from(i64::MAX) + 3).prop_map(|v| v.to_string()),
            (i128::from(i64::MIN) - 2..i128::from(i64::MIN) + 3).prop_map(|v| v.to_string()),
            "-?(0|[1-9][0-9]{0,20})(\\.[0-9]{1,4})?([eE][+-]?[0-9]{1,3})?",
        ]
    }

    fn key() -> impl Strategy<Value = String> {
        (prop::sample::select(&KEYS[..]), any::<u32>()).prop_map(|(key, style)| quote(key, style))
    }

    fn object(value: impl Strategy<Value = String>) -> impl Strategy<Value = String> {
        let entry = (space(), key(), space(), space(), value, space())
            .prop_map(|(a, key, b, c, value, d)| format!("{a}{key}{b}:{c}{value}{d}"));
        (space(), prop::collection::vec(entry, 0..5))
            .prop_map(|(a, entries)| format!("{{{a}{}}}", entries.join(",")))
    }

    fn value() -> impl Strategy<Value = String> {
        let scalar = prop_oneof![
            string(),
            number(),
            Just("true".to_string()),
            Just("false".to_string()),
            Just("null".to_string()),
        ];
        scalar.prop_recursive(4, 24, 5, |inner| {
            let element = (space(), inner.clone(), space())
                .prop_map(|(a, value, b)| format!("{a}{value}{b}"));
            prop_oneof![
                3 => object(inner),
                1 => (space(), prop::collection::vec(element, 0..4))
                    .prop_map(|(a, elements)| format!("[{a}{}]", elements.join(","))),
            ]
        })
    }

    fn path() -> impl Strategy<Value = Vec<String>> {
        prop::collection::vec(prop::sample::select(&KEYS[..]).prop_map(String::from), 1..4)
    }

    fn agrees(text: &str, path: &[String]) -> Result<(), TestCaseError> {
        for ty in [Str, I64, Bool] {
            prop_assert_eq!(
                body_path_value(text, path, ty),
                reference(text, path, ty),
                "{} at {:?} as {:?}",
                text,
                path,
                ty
            );
        }
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2048))]

        #[test]
        fn agrees_with_a_full_parse(
            before in space(), text in object(value()), after in space(), path in path(),
        ) {
            prop_assert!(parse(&text, 0).is_some(), "the generator made invalid JSON: {}", text);
            agrees(&format!("{before}{text}{after}"), &path)?;
        }

        #[test]
        fn a_truncated_text_is_null(
            text in object(value()), at in any::<prop::sample::Index>(), path in path(),
        ) {
            let cut = text.floor_char_boundary(at.index(text.len()));
            for ty in [Str, I64, Bool] {
                prop_assert_eq!(body_path_value(&text[..cut], &path, ty), None);
            }
        }

        #[test]
        fn a_corrupted_text_agrees_with_a_full_parse(
            text in object(value()),
            at in any::<prop::sample::Index>(),
            byte in prop_oneof![
                any::<u8>(),
                prop::sample::select(&b"{}[]\",:\\ut0-.e \n\x1f"[..]),
            ],
            path in path(),
        ) {
            let mut bytes = text.into_bytes();
            let at = at.index(bytes.len());
            bytes[at] = byte;
            agrees(&String::from_utf8_lossy(&bytes), &path)?;
        }

        #[test]
        fn arbitrary_bytes_agree_with_a_full_parse(
            bytes in prop_oneof![
                prop::collection::vec(any::<u8>(), 0..64),
                prop::collection::vec(
                    prop::sample::select(&b"{}[]\"\"\",::\\ud80c1-.etrufalsn b"[..]), 0..24),
            ],
            path in path(),
        ) {
            let text = String::from_utf8_lossy(&bytes);
            agrees(&text, &path)?;
            agrees(&format!("{{\"a\":{text}}}"), &path)?;
        }
    }

    proptest! {
        // The reference parses a value again at each level around it, and the
        // interesting inputs are the few depths around the limit.
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn the_depth_limit_agrees_with_a_full_parse(
            arrays in prop::collection::vec(any::<bool>(), 120..136),
        ) {
            let deep = nested(arrays.len(), |level| arrays[level], "0");
            agrees(&format!("{{\"a\":1,\"a\":[],{}", &deep[1..]), &["a".to_string()])?;
        }
    }
}
