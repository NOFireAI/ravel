//! The value of a declared log body path, read from the stored body text
//! (ADR-5699 decision 3), and the encoding of a path as one string.
//!
//! [`body_path_value`] answers one path. [`BodyPathSet::extract`] answers any
//! number of them in one pass and says whether the text was an object.
//! [`walk_body_paths`] names the paths a text has. All run
//! the same single-pass scanner. It builds no tree, keeps one bit per open
//! container instead of recursing, and records where a value is while it checks
//! the rest of the text.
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
use std::collections::HashSet;

use crate::error::LogSegError;
use crate::record::FieldType;

/// The most objects and arrays a body may have open at one point, the outer
/// object included. OTLP ingest stores bodies nested up to 100 levels
/// (`MAX_ATTRIBUTE_NESTING_DEPTH` in `ravel-otlp`), so this must not go below
/// that. The scanner keeps one bit per level in a `u128`, so it cannot go
/// above 128 either.
pub const MAX_BODY_JSON_DEPTH: u32 = 128;

/// The declared type of a body path.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum BodyPathType {
    /// A JSON string.
    Str,
    /// A JSON number with no fraction and no exponent, within `i64`.
    I64,
    /// `true` or `false`.
    Bool,
}

impl BodyPathType {
    const COUNT: usize = 3;

    /// The type a column of these values is stored under.
    pub fn field_type(self) -> FieldType {
        match self {
            BodyPathType::Str => FieldType::Str,
            BodyPathType::I64 => FieldType::I64,
            BodyPathType::Bool => FieldType::Bool,
        }
    }

    /// The body path type stored under `ty`, `None` for the two types a body
    /// path cannot have.
    pub fn from_field_type(ty: FieldType) -> Option<BodyPathType> {
        match ty {
            FieldType::Str => Some(BodyPathType::Str),
            FieldType::I64 => Some(BodyPathType::I64),
            FieldType::Bool => Some(BodyPathType::Bool),
            FieldType::F64 | FieldType::Bytes => None,
        }
    }
}

/// The prefix of the name a body path's column has where a column is known by
/// name and type only, KEY_IDX among them (ADR-5699 decision 5). FIELD_DIR does
/// not use it: an entry there has an origin.
pub const BODY_COLUMN_PREFIX: &str = "__ravel_body:";

/// `path` as one string: for each key its length in bytes in decimal, a colon
/// and the key, so `["user", "id"]` is `4:user2:id` and `["user.id"]` is
/// `7:user.id`. The length says where a key ends whatever it contains, so two
/// paths never share an encoding. This is the name of a body-path FIELD_DIR
/// entry, and after [`BODY_COLUMN_PREFIX`] it is the reserved name.
///
/// An empty path or key has an encoding too, and [`decode_body_path`] refuses
/// it: a caller checks its paths first.
pub fn encode_body_path<K: AsRef<str>>(path: &[K]) -> String {
    let mut out = String::new();
    for key in path {
        let key = key.as_ref();
        out.push_str(&key.len().to_string());
        out.push(':');
        out.push_str(key);
    }
    out
}

/// The path `encoded` stands for. Refused with [`LogSegError::Corrupted`]: an
/// empty path, an empty key, a length with a leading zero or none at all, and a
/// length that runs past the end or into the middle of a character. So a string
/// this accepts is the one [`encode_body_path`] gives for its result.
pub fn decode_body_path(encoded: &str) -> Result<Vec<String>, LogSegError> {
    let bad = |why: &str| LogSegError::Corrupted(format!("body path {encoded:?}: {why}"));
    let mut path = Vec::new();
    let mut rest = encoded;
    while !rest.is_empty() {
        let (len, tail) = rest
            .split_once(':')
            .ok_or_else(|| bad("a key has no length"))?;
        if len.is_empty() || len.starts_with('0') || !len.bytes().all(|b| b.is_ascii_digit()) {
            return Err(bad("a key length is not a positive decimal number"));
        }
        let (key, tail) = len
            .parse()
            .ok()
            .and_then(|len: usize| tail.split_at_checked(len))
            .ok_or_else(|| bad("a key length does not end at a character of the path"))?;
        path.push(key.to_string());
        rest = tail;
    }
    if path.is_empty() {
        return Err(bad("no keys"));
    }
    Ok(path)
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
    let mut target = OnePath {
        rest: path,
        ty,
        found: None,
    };
    match scan(text, &mut target) {
        BodyJson::Object => target.found?.value(),
        BodyJson::NotObject | BodyJson::Malformed => None,
    }
}

/// Calls `visit` with every path of the body `text` that leads to a value other
/// than an object, in text order, and the type [`body_path_value`] reads it as:
/// `None` for a value no declarable type reads (a number with a fraction or an
/// exponent, or outside `i64`, `null`, an array). An array is not entered, and a
/// repeated key counts its first occurrence, so no path is visited twice.
///
/// The number is how many keys the path has in common with the path visited
/// before it, 0 for the first. A caller that keeps what it found for those looks
/// at each key of the text once, where the whole path of every value can be
/// quadratic in the size of the text.
///
/// The text is scanned twice, first to check all of it: `visit` is not called
/// for a text that is not [`BodyJson::Object`].
pub fn walk_body_paths(
    text: &str,
    visit: impl FnMut(&[String], usize, Option<BodyPathType>),
) -> BodyJson {
    let json = scan(text, &mut NoPath);
    if json == BodyJson::Object {
        scan(
            text,
            &mut EveryPath {
                path: Vec::new(),
                shared: 0,
                seen: vec![HashSet::new()],
                key: String::new(),
                visit,
            },
        );
    }
    json
}

/// What a body text is to the scanner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BodyJson {
    /// One valid JSON object, no deeper than [`MAX_BODY_JSON_DEPTH`].
    Object,
    /// The first byte that is not JSON whitespace is not `{`, or there is none.
    /// Nothing after that byte was read.
    NotObject,
    /// It starts like an object and is not a valid one, or is nested too deep.
    Malformed,
}

/// Declared body paths prepared for [`Self::extract`].
///
/// One call scans the text once, whatever the number of paths, where one
/// [`body_path_value`] call per path scans it once per path. Beyond that single
/// scan it searches, for each key of an object on a declared path, the sorted
/// keys the paths have at that place, and before each text it clears one flag
/// per place and one slot per path.
#[derive(Clone, Debug)]
pub struct BodyPathSet {
    paths: usize,
    /// The declared paths as a tree by key. Node 0 is the outer object.
    nodes: Vec<PathNode>,
}

#[derive(Clone, Debug)]
struct PathNode {
    parent: usize,
    /// `(key, node)`, ascending by key.
    children: Vec<(String, usize)>,
    /// Per [`BodyPathType`], the declared path that ends here with it.
    ends: [Option<usize>; BodyPathType::COUNT],
}

/// The state [`BodyPathSet::extract`] keeps between calls, so that a call
/// allocates nothing once it has seen a set of this size.
#[derive(Clone, Debug, Default)]
pub struct BodyPathScratch {
    /// Per declared path, its value in the last text.
    slots: Vec<Option<Slot>>,
    /// Per tree node, whether its key has occurred.
    seen: Vec<bool>,
}

/// A value without a borrow of its text, so a scratch outlives the text.
#[derive(Clone, Copy, Debug)]
enum Slot {
    Str {
        start: usize,
        end: usize,
        escaped: bool,
    },
    I64(i64),
    Bool(bool),
}

/// What [`BodyPathSet::extract`] found in one text.
#[derive(Clone, Copy, Debug)]
pub struct ExtractedBody<'s, 'a> {
    text: &'a str,
    json: BodyJson,
    slots: &'s [Option<Slot>],
}

impl<'a> ExtractedBody<'_, 'a> {
    pub fn json(&self) -> BodyJson {
        self.json
    }

    /// The value of the set's path `index`, in the order the set was given:
    /// what [`body_path_value`] returns for it. Allocates only for a string
    /// that holds an escape.
    pub fn value(&self, index: usize) -> Option<BodyPathValue<'a>> {
        match (*self.slots.get(index)?)? {
            Slot::Str {
                start,
                end,
                escaped,
            } => Found::Str(StrToken {
                raw: self.text.get(start..end)?,
                escaped,
            })
            .value(),
            Slot::I64(v) => Some(BodyPathValue::I64(v)),
            Slot::Bool(v) => Some(BodyPathValue::Bool(v)),
        }
    }
}

impl BodyPathSet {
    /// Paths may share a prefix, be a prefix of one another, and repeat under
    /// another type. A `(path, type)` pair given twice has its value at the
    /// first place only, and an empty path is null in every text.
    pub fn new<'p, K: AsRef<str> + 'p>(
        paths: impl IntoIterator<Item = (&'p [K], BodyPathType)>,
    ) -> Self {
        let node = |parent| PathNode {
            parent,
            children: Vec::new(),
            ends: [None; BodyPathType::COUNT],
        };
        let mut nodes = vec![node(0)];
        let mut count = 0;
        for (index, (path, ty)) in paths.into_iter().enumerate() {
            count = index + 1;
            let mut at = 0;
            for key in path {
                let key = key.as_ref();
                let next = nodes.len();
                let found = nodes[at]
                    .children
                    .binary_search_by(|(k, _)| k.as_str().cmp(key));
                at = match found {
                    Ok(i) => nodes[at].children[i].1,
                    Err(i) => {
                        nodes[at].children.insert(i, (key.to_string(), next));
                        nodes.push(node(at));
                        next
                    }
                };
            }
            if !path.is_empty() {
                nodes[at].ends[ty as usize].get_or_insert(index);
            }
        }
        BodyPathSet {
            paths: count,
            nodes,
        }
    }

    /// Reads every path of the set from `text` in one pass, by the rules in the
    /// module documentation. A text that is not a valid object is null at every
    /// path. Allocates nothing once `scratch` has served a set of this size.
    pub fn extract<'s, 'a>(
        &self,
        text: &'a str,
        scratch: &'s mut BodyPathScratch,
    ) -> ExtractedBody<'s, 'a> {
        let BodyPathScratch { slots, seen } = scratch;
        slots.clear();
        slots.resize(self.paths, None);
        seen.clear();
        seen.resize(self.nodes.len(), false);
        let json = scan(
            text,
            &mut ManyPaths {
                nodes: &self.nodes,
                at: 0,
                matched: 0,
                slots,
                seen,
            },
        );
        if json != BodyJson::Object {
            slots.fill(None);
        }
        ExtractedBody { text, json, slots }
    }

    /// [`Self::extract`] over stored body bytes. JSON text is UTF-8, so bytes
    /// that are not are malformed when they start like an object.
    pub fn extract_bytes<'s, 'a>(
        &self,
        body: &'a [u8],
        scratch: &'s mut BodyPathScratch,
    ) -> ExtractedBody<'s, 'a> {
        if body.get(skip_space(body, 0)) != Some(&b'{') {
            return self.extract("", scratch);
        }
        // `{` alone is malformed, as such bytes are.
        self.extract(std::str::from_utf8(body).unwrap_or("{"), scratch)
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

#[derive(Clone, Copy)]
enum Found<'a> {
    Str(StrToken<'a>),
    I64(i64),
    Bool(bool),
}

impl<'a> Found<'a> {
    fn value(self) -> Option<BodyPathValue<'a>> {
        Some(match self {
            Found::Str(token) if token.escaped => {
                let mut out = String::with_capacity(token.raw.len());
                unescape(token.raw, |piece| {
                    out.push_str(piece);
                    true
                })?;
                BodyPathValue::Str(Cow::Owned(out))
            }
            Found::Str(token) => BodyPathValue::Str(Cow::Borrowed(token.raw)),
            Found::I64(v) => BodyPathValue::I64(v),
            Found::Bool(v) => BodyPathValue::Bool(v),
        })
    }
}

/// The token a value starts with.
#[derive(Clone, Copy)]
enum Token<'a> {
    Object,
    Array,
    /// A string and the position of its first character in the text.
    Str(StrToken<'a>, usize),
    /// A number with no fraction and no exponent.
    Integer(&'a str),
    /// Any other number.
    Decimal,
    Bool(bool),
    Null,
}

/// The paths a scan answers. The scanner shows it the keys of the objects on
/// those paths, and the value of each key it matches.
trait Targets<'a> {
    /// Whether a path goes through `key`, a key of the innermost object
    /// entered and not left.
    fn key(&mut self, key: StrToken<'_>) -> bool;

    /// The value of the last key matched. Whether to enter it, which only an
    /// object can be.
    fn value(&mut self, token: Token<'a>) -> bool;

    /// The end of the innermost object entered.
    fn leave(&mut self);
}

/// [`body_path_value`]'s target.
struct OnePath<'p, 'a, K> {
    /// The part of the path not matched yet. Empty once the value is decided.
    rest: &'p [K],
    ty: BodyPathType,
    found: Option<Found<'a>>,
}

impl<'a, K: AsRef<str>> Targets<'a> for OnePath<'_, 'a, K> {
    #[inline(always)]
    fn key(&mut self, key: StrToken<'_>) -> bool {
        match self.rest.split_first() {
            Some((want, tail)) if key.equals(want.as_ref()) => {
                self.rest = tail;
                true
            }
            _ => false,
        }
    }

    #[inline(always)]
    fn value(&mut self, token: Token<'a>) -> bool {
        if !self.rest.is_empty() {
            let object = matches!(token, Token::Object);
            if !object {
                self.rest = &[];
            }
            return object;
        }
        self.found = match (self.ty, token) {
            (BodyPathType::Str, Token::Str(v, _)) => Some(Found::Str(v)),
            (BodyPathType::I64, Token::Integer(v)) => v.parse().ok().map(Found::I64),
            (BodyPathType::Bool, Token::Bool(v)) => Some(Found::Bool(v)),
            _ => None,
        };
        false
    }

    #[inline(always)]
    fn leave(&mut self) {
        self.rest = &[];
    }
}

/// [`BodyPathSet::extract`]'s target.
struct ManyPaths<'r> {
    nodes: &'r [PathNode],
    /// The node of the innermost object entered.
    at: usize,
    /// The node of the last key matched.
    matched: usize,
    slots: &'r mut [Option<Slot>],
    seen: &'r mut [bool],
}

impl<'a> Targets<'a> for ManyPaths<'_> {
    #[inline(always)]
    fn key(&mut self, key: StrToken<'_>) -> bool {
        let children = &self.nodes[self.at].children;
        let found = if key.escaped {
            children.iter().position(|(k, _)| key.equals(k))
        } else {
            children
                .binary_search_by(|(k, _)| k.as_str().cmp(key.raw))
                .ok()
        };
        let Some(child) = found.map(|i| children[i].1) else {
            return false;
        };
        self.matched = child;
        // Only a key's first occurrence counts.
        !std::mem::replace(&mut self.seen[child], true)
    }

    #[inline(always)]
    fn value(&mut self, token: Token<'a>) -> bool {
        let node = &self.nodes[self.matched];
        let (ty, slot) = match token {
            Token::Object if !node.children.is_empty() => {
                self.at = self.matched;
                return true;
            }
            Token::Str(StrToken { raw, escaped }, start) => {
                let end = start + raw.len();
                let slot = Slot::Str {
                    start,
                    end,
                    escaped,
                };
                (BodyPathType::Str, Some(slot))
            }
            Token::Integer(v) => (BodyPathType::I64, v.parse().ok().map(Slot::I64)),
            Token::Bool(v) => (BodyPathType::Bool, Some(Slot::Bool(v))),
            Token::Object | Token::Array | Token::Decimal | Token::Null => return false,
        };
        if let Some(path) = node.ends[ty as usize] {
            self.slots[path] = slot;
        }
        false
    }

    #[inline(always)]
    fn leave(&mut self) {
        self.at = self.nodes[self.at].parent;
    }
}

/// The target that matches nothing, for the scanner's verdict alone.
struct NoPath;

impl Targets<'_> for NoPath {
    fn key(&mut self, _key: StrToken<'_>) -> bool {
        false
    }

    fn value(&mut self, _token: Token<'_>) -> bool {
        false
    }

    fn leave(&mut self) {}
}

/// [`walk_body_paths`]'s target.
struct EveryPath<F> {
    /// The keys from the outer object to the innermost one entered.
    path: Vec<String>,
    /// How many of them were in the last path visited.
    shared: usize,
    /// Per object entered and not left, the keys it has shown.
    seen: Vec<HashSet<String>>,
    /// The last key matched.
    key: String,
    visit: F,
}

impl<'a, F: FnMut(&[String], usize, Option<BodyPathType>)> Targets<'a> for EveryPath<F> {
    fn key(&mut self, key: StrToken<'_>) -> bool {
        let Some(BodyPathValue::Str(key)) = Found::Str(key).value() else {
            return false;
        };
        self.key = key.into_owned();
        // Only a key's first occurrence counts.
        self.seen
            .last_mut()
            .is_some_and(|seen| seen.insert(self.key.clone()))
    }

    fn value(&mut self, token: Token<'a>) -> bool {
        self.path.push(std::mem::take(&mut self.key));
        let ty = match token {
            Token::Object => {
                self.seen.push(HashSet::new());
                return true;
            }
            Token::Str(..) => Some(BodyPathType::Str),
            Token::Integer(v) => v.parse::<i64>().ok().map(|_| BodyPathType::I64),
            Token::Bool(_) => Some(BodyPathType::Bool),
            Token::Array | Token::Decimal | Token::Null => None,
        };
        (self.visit)(&self.path, self.shared, ty);
        self.path.pop();
        self.shared = self.path.len();
        false
    }

    fn leave(&mut self) {
        self.seen.pop();
        self.path.pop();
        self.shared = self.shared.min(self.path.len());
    }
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

/// Checks the whole text and shows `targets` the keys and values on its paths.
/// What `targets` recorded counts only when this returns [`BodyJson::Object`].
fn scan<'a>(text: &'a str, targets: &mut impl Targets<'a>) -> BodyJson {
    let bytes = text.as_bytes();
    let pos = skip_space(bytes, 0);
    if bytes.get(pos) != Some(&b'{') {
        return BodyJson::NotObject;
    }
    match scan_object(text, pos + 1, targets) {
        Some(end) if skip_space(bytes, end) == bytes.len() => BodyJson::Object,
        _ => BodyJson::Malformed,
    }
}

/// [`scan`] from after the outer opening brace. The position after the closing
/// one, or `None` for a malformed text.
#[inline(always)]
fn scan_object<'a>(text: &'a str, mut pos: usize, targets: &mut impl Targets<'a>) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut depth: u32 = 1;
    // One bit per open container, the innermost lowest: 1 is an object.
    let mut objects: u128 = 1;
    // The depth of the innermost object `targets` entered.
    let mut entered: u32 = 1;
    let mut step = Step::FirstKey;
    loop {
        // Whether the value about to be read is that of a key `targets` matched.
        let mut wanted = false;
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
                if depth == entered {
                    wanted = targets.key(StrToken {
                        raw: text.get(start..end)?,
                        escaped,
                    });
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
                        if depth == entered {
                            targets.leave();
                            entered -= 1;
                        }
                        depth -= 1;
                        objects >>= 1;
                        if depth == 0 {
                            return Some(pos);
                        }
                    }
                    _ => return None,
                }
                continue;
            }
        }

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
                let token = if object { Token::Object } else { Token::Array };
                if wanted && targets.value(token) {
                    entered = depth;
                }
            }
            b'"' => {
                let (end, escaped) = string_end(bytes, start + 1)?;
                pos = end + 1;
                if wanted {
                    let raw = text.get(start + 1..end)?;
                    targets.value(Token::Str(StrToken { raw, escaped }, start + 1));
                }
            }
            b't' => {
                pos = literal(bytes, start, b"true")?;
                if wanted {
                    targets.value(Token::Bool(true));
                }
            }
            b'f' => {
                pos = literal(bytes, start, b"false")?;
                if wanted {
                    targets.value(Token::Bool(false));
                }
            }
            b'n' => {
                pos = literal(bytes, start, b"null")?;
                if wanted {
                    targets.value(Token::Null);
                }
            }
            _ => {
                let (end, integer) = number_end(bytes, start)?;
                pos = end;
                if wanted {
                    targets.value(if integer {
                        Token::Integer(text.get(start..end)?)
                    } else {
                        Token::Decimal
                    });
                }
            }
        }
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

    /// Every type at each of `paths`, as [`BodyPathSet::extract`] reads them
    /// and as one [`body_path_value`] call each does.
    fn one_pass_agrees(
        text: &str,
        paths: &[Vec<String>],
        scratch: &mut BodyPathScratch,
    ) -> Result<(), TestCaseError> {
        let mut declared: Vec<(&[String], BodyPathType)> = Vec::new();
        for path in paths {
            for ty in [Bool, Str, I64] {
                if !declared.contains(&(path.as_slice(), ty)) {
                    declared.push((path, ty));
                }
            }
        }
        let set = BodyPathSet::new(declared.iter().copied());
        let got = set.extract(text, scratch);
        for (index, &(path, ty)) in declared.iter().enumerate() {
            prop_assert_eq!(
                got.value(index),
                body_path_value(text, path, ty),
                "{} at {:?} as {:?}",
                text,
                path,
                ty
            );
        }
        let start = text.trim_start_matches([' ', '\t', '\n', '\r']);
        let want = match (start.starts_with('{'), parse(text, 0)) {
            (false, _) => BodyJson::NotObject,
            (true, Some(_)) => BodyJson::Object,
            (true, None) => BodyJson::Malformed,
        };
        prop_assert_eq!(got.json(), want, "{}", text);
        Ok(())
    }

    #[test]
    fn one_pass_reads_paths_that_share_keys() {
        let text = r#"{"a":{"b":{"c":1},"b":2,"d":"x\ny"},"a":{"e":true},"e":false,"f":"p"}"#;
        let declared: &[(&[&str], BodyPathType, Option<BodyPathValue<'_>>)] = &[
            (&["f"], Str, s("p")),
            (&["a", "b", "c"], I64, i(1)),
            // A prefix of the path above, whose first value is an object.
            (&["a", "b"], I64, None),
            (&["a", "d"], Str, s("x\ny")),
            // The same path under another type.
            (&["a", "d"], I64, None),
            // Only a second `a` has it.
            (&["a", "e"], Bool, None),
            (&["e"], Bool, b(false)),
            (&["missing"], Str, None),
            (&[], Str, None),
        ];
        let set = BodyPathSet::new(declared.iter().map(|(path, ty, _)| (*path, *ty)));
        let mut scratch = BodyPathScratch::default();
        for _ in 0..2 {
            let got = set.extract(text, &mut scratch);
            assert_eq!(got.json(), BodyJson::Object);
            for (index, (path, ty, want)) in declared.iter().enumerate() {
                assert_eq!(&got.value(index), want, "{path:?} as {ty:?}");
            }
            assert_eq!(got.value(declared.len()), None);
            // A text that fails after the values leaves none of them behind.
            let got = set.extract(&text[..text.len() - 1], &mut scratch);
            assert_eq!(got.json(), BodyJson::Malformed);
            assert!((0..declared.len()).all(|index| got.value(index).is_none()));
        }
    }

    type Visit = (Vec<String>, Option<BodyPathType>);

    /// What [`walk_body_paths`] visits. Each path comes with the number of its
    /// leading keys that the one before has too.
    fn walked(text: &str) -> (BodyJson, Vec<Visit>) {
        let mut visits: Vec<Visit> = Vec::new();
        let json = walk_body_paths(text, |path, shared, ty| {
            let before = visits.last().map_or(&[][..], |(path, _)| path);
            let common = path.iter().zip(before).take_while(|(a, b)| a == b).count();
            assert_eq!(shared, common, "{path:?} after {before:?}");
            visits.push((path.to_vec(), ty));
        });
        (json, visits)
    }

    #[test]
    fn a_walk_visits_every_value_that_is_not_an_object() {
        let text = r#"{"s":"x","i":-0,"b":true,"f":1.0,"e":1e2,"big":9223372036854775808,
            "n":null,"l":[{"in":1}],"o":{"a.b":1,"\u00e9\n\"":{"z":false},"":2},"none":{},
            "i":"again","o":{"late":1}}"#;
        let (json, visits) = walked(text);
        assert_eq!(json, BodyJson::Object);
        let want: &[(&[&str], Option<BodyPathType>)] = &[
            (&["s"], Some(Str)),
            (&["i"], Some(I64)),
            (&["b"], Some(Bool)),
            (&["f"], None),
            (&["e"], None),
            (&["big"], None),
            (&["n"], None),
            (&["l"], None),
            (&["o", "a.b"], Some(I64)),
            (&["o", "\u{e9}\n\"", "z"], Some(Bool)),
            (&["o", ""], Some(I64)),
        ];
        let got: Vec<_> = visits
            .iter()
            .map(|(path, ty)| (path.iter().map(String::as_str).collect::<Vec<_>>(), *ty))
            .collect();
        let want: Vec<_> = want.iter().map(|(path, ty)| (path.to_vec(), *ty)).collect();
        assert_eq!(got, want);

        let limit = MAX_BODY_JSON_DEPTH as usize;
        let deepest = nested(limit, |_| false, "1");
        assert_eq!(
            walked(&deepest).1,
            [(vec!["k".to_string(); limit], Some(I64))]
        );
        for (text, json) in [
            ("{}", BodyJson::Object),
            ("plain", BodyJson::NotObject),
            (r#"[{"a":1}]"#, BodyJson::NotObject),
            (r#"{"a":1,"b":tru}"#, BodyJson::Malformed),
            (r#"{"a":1} x"#, BodyJson::Malformed),
            (&nested(limit + 1, |_| false, "1"), BodyJson::Malformed),
        ] {
            assert_eq!(walked(text), (json, Vec::new()), "{text}");
        }
    }

    /// The path of every value of `at` that is not an object, a repeated key
    /// standing for its first occurrence.
    fn leaves(at: &Tree<'_>, path: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
        let Tree::Object(entries) = at else {
            return out.push(path.clone());
        };
        for (index, (key, value)) in entries.iter().enumerate() {
            if entries[..index].iter().all(|(earlier, _)| earlier != key) {
                path.push(key.clone());
                leaves(value, path, out);
                path.pop();
            }
        }
    }

    /// A walk visits the values a full parse has, and [`body_path_value`] reads
    /// each at the visited type and at no other.
    fn walk_agrees(text: &str) -> Result<(), TestCaseError> {
        let (json, visits) = walked(text);
        let mut want = Vec::new();
        if let Some(tree @ Tree::Object(_)) = &parse(text, 0) {
            leaves(tree, &mut Vec::new(), &mut want);
            prop_assert_eq!(json, BodyJson::Object, "{}", text);
        } else {
            prop_assert_ne!(json, BodyJson::Object, "{}", text);
        }
        let paths: Vec<_> = visits.iter().map(|(path, _)| path.clone()).collect();
        prop_assert_eq!(paths, want, "{}", text);
        for (path, visited) in &visits {
            for ty in [Str, I64, Bool] {
                prop_assert_eq!(
                    body_path_value(text, path, ty).is_some(),
                    *visited == Some(ty),
                    "{} at {:?} as {:?}",
                    text,
                    path,
                    ty
                );
            }
        }
        Ok(())
    }

    #[test]
    fn body_bytes_that_are_not_utf_8_are_malformed_only_as_an_object() {
        let set = BodyPathSet::new([(&["a"][..], I64)]);
        let mut scratch = BodyPathScratch::default();
        for (body, json, value) in [
            (&b" {\"a\":1}"[..], BodyJson::Object, i(1)),
            (b" {\"a\":1,\"b\":\"\xff\"}", BodyJson::Malformed, None),
            (b"\xff{\"a\":1}", BodyJson::NotObject, None),
            (b"", BodyJson::NotObject, None),
        ] {
            let got = set.extract_bytes(body, &mut scratch);
            assert_eq!((got.json(), got.value(0)), (json, value), "{body:?}");
        }
    }

    #[test]
    fn a_path_encodes_as_length_prefixed_keys_and_back() {
        for (path, want) in [
            (&["user", "id"][..], "4:user2:id"),
            (&["user.id"], "7:user.id"),
            (&["2:id"], "4:2:id"),
            (&["é", "😀:"], "2:é5:😀:"),
            (&["0123456789"], "10:0123456789"),
        ] {
            assert_eq!(encode_body_path(path), want);
            assert_eq!(decode_body_path(want).expect(want), path);
        }
        for bad in [
            "",
            "0:",
            "4:user0:",
            "4user",
            "4",
            ":user",
            "04:user",
            "+4:user",
            "5:user",
            "1:é",
            "4:user2",
            "4:user2:i",
            "-1:a",
            "99999999999999999999999:a",
            "4:userx",
        ] {
            assert!(
                matches!(decode_body_path(bad), Err(LogSegError::Corrupted(_))),
                "{bad:?}"
            );
        }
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

    fn paths() -> impl Strategy<Value = Vec<Vec<String>>> {
        prop::collection::vec(path(), 0..8)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2048))]

        #[test]
        fn one_pass_agrees_with_one_call_per_path(
            before in space(), text in object(value()), paths in paths(),
        ) {
            let mut scratch = BodyPathScratch::default();
            one_pass_agrees(&format!("{before}{text}"), &paths, &mut scratch)?;
        }

        #[test]
        fn a_walk_agrees_with_one_call_per_path(
            text in object(value()),
            at in any::<prop::sample::Index>(),
            byte in prop::sample::select(&b"{}[]\",:\\ut0-.e \n\x1f"[..]),
        ) {
            walk_agrees(&text)?;
            let mut bytes = text.into_bytes();
            let at = at.index(bytes.len());
            bytes[at] = byte;
            walk_agrees(&String::from_utf8_lossy(&bytes))?;
        }

        /// One scratch serves a valid text, a cut one and a corrupted one.
        #[test]
        fn one_pass_agrees_over_malformed_texts(
            text in object(value()),
            at in any::<prop::sample::Index>(),
            byte in prop_oneof![
                any::<u8>(),
                prop::sample::select(&b"{}[]\",:\\ut0-.e \n\x1f"[..]),
            ],
            other in prop::collection::vec(
                prop::sample::select(&b"{}[]\"\"\",::\\ud80c1-.etrufalsn b"[..]), 0..24),
            paths in paths(),
        ) {
            let mut scratch = BodyPathScratch::default();
            one_pass_agrees(&text, &paths, &mut scratch)?;
            let cut = text.floor_char_boundary(at.index(text.len()));
            one_pass_agrees(&text[..cut], &paths, &mut scratch)?;
            let mut bytes = text.into_bytes();
            let at = at.index(bytes.len());
            bytes[at] = byte;
            one_pass_agrees(&String::from_utf8_lossy(&bytes), &paths, &mut scratch)?;
            one_pass_agrees(&String::from_utf8_lossy(&other), &paths, &mut scratch)?;
        }

        #[test]
        fn a_path_survives_its_encoding(path in prop::collection::vec("[0-9:a-cé]{1,12}", 1..5)) {
            prop_assert_eq!(decode_body_path(&encode_body_path(&path)).expect("decode"), path);
        }

        #[test]
        fn a_decoded_path_encodes_as_the_same_string(
            keys in prop::collection::vec(
                (
                    prop_oneof![3 => Just(""), 1 => Just("0"), 1 => Just("+")],
                    "[0-9:a-cé]{0,3}",
                    prop_oneof![3 => Just(0), 1 => Just(-1), 1 => Just(1)],
                ),
                1..3,
            ),
        ) {
            // Each key's length is right, one off, or written another way.
            let mut text = String::new();
            let mut canonical = true;
            for (pad, key, off) in &keys {
                text.push_str(&format!("{pad}{}:{key}", (key.len() as i32 + off).max(0_i32)));
                canonical &= pad.is_empty() && *off == 0 && !key.is_empty();
            }
            match decode_body_path(&text) {
                Ok(path) => prop_assert_eq!(encode_body_path(&path), text),
                Err(_) => prop_assert!(!canonical, "{} is refused", text),
            }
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
            let text = format!("{{\"a\":1,\"a\":[],{}", &deep[1..]);
            agrees(&text, &["a".to_string()])?;
            let paths = [vec!["a".to_string()], vec!["k".to_string(); arrays.len()]];
            one_pass_agrees(&text, &paths, &mut BodyPathScratch::default())?;
        }
    }
}
