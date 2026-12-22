//! Body regex and `LIKE`/`ILIKE` matching for the logs reader (ADR-5086
//! decision 4).
//!
//! A [`BodyMatch`] is built once from a pattern, compiled with the `regex`
//! crate exactly as the SQL path compiles it, and shared by every scan of a
//! statement through an `Arc`. The reader evaluates it on each surviving
//! row's decoded body cell in place ([`BodyMatch::matches_cell`]).
//!
//! # Pattern semantics
//!
//! - **Regex** ([`BodyMatch::regex`]): Ravel's `regexp_like(body, pattern[,
//!   flags])` and the `~`, `~*`, `!~` and `!~*` operators. The flags are
//!   embedded as `(?flags)pattern`, a `g` flag is refused, and an empty
//!   pattern with no flags matches every value, as `regexp_like_udf.rs` and
//!   arrow-string's `regexp_is_match_scalar` do.
//! - **LIKE** ([`BodyMatch::like`]): the whole value matches the pattern, `%`
//!   any run of characters, `_` exactly one character, and the escape
//!   character makes the next character literal (a trailing escape is itself
//!   literal). This is `like_udf.rs`'s `LikeMatcher` and arrow-string's
//!   `regex_like`, written as a regex with `.` matching any character.
//!   `ILIKE` is the same regex compiled case-insensitively, which is how
//!   arrow-string evaluates it (its ASCII shortcuts agree with it on ASCII
//!   input).
//!
//! # The literal pre-check
//!
//! The pattern's parse tree (`regex-syntax`'s HIR, from the same parser and
//! flags the regex uses) yields byte strings every match must contain: runs
//! of literal characters inside a concatenation, through captures and
//! repetitions of at least one. An alternation, an optional or starred
//! part, and any class of more than one character end a run and contribute
//! nothing. A row whose body lacks one of them cannot match, so it is
//! rejected without running the regex. A pattern with no such run gets no
//! pre-check.
//!
//! Case-insensitive parts are read from the HIR too: under the `i` flag the
//! parser turns a character into the class of its simple case folding,
//! from `regex-syntax`'s own table. A class counts as a literal character
//! only when every member is ASCII, and it is then searched for ASCII
//! case-insensitively. So `c` (class `[Cc]`) qualifies, while `k` (class
//! `[Kk\u{212A}]`, KELVIN SIGN), `s` (`[Ss\u{17F}]`, LONG S) and any
//! non-ASCII letter end the run: an ASCII-only search for `mass` would reject
//! `maſſ`, which `(?i)mass` matches.
//!
//! When enough of a page's rows are selected, the reader runs the pre-check
//! over the page's whole value buffer instead of cell by cell
//! (`BodyMatch::precheck_page`): one search per needle, an ASCII
//! case-insensitive needle over one lowercased copy of the buffer, a hit
//! counting for a row only when it lies wholly inside the row's cell. Its
//! answer for every row is the per-cell one's.
//!
//! The regex runs only on rows that pass the pre-check, so a body that is not
//! UTF-8 is reported as corrupt only when it passes; a rejected one is
//! dropped unread, as the `has_word` arms drop it.

use std::fmt;
use std::sync::Arc;

use regex::Regex;
use regex_syntax::hir::{Class, Hir, HirKind};

use crate::dict_values::Validity;
use crate::error::LogSegError;

/// How a [`BodyMatch`] was specified: what equality and `Debug` compare.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BodyPattern {
    /// `regexp_like(body, pattern[, flags])`.
    Regex {
        pattern: String,
        flags: Option<String>,
    },
    /// `body LIKE pattern ESCAPE escape`, or `ILIKE` when `case_insensitive`.
    Like {
        pattern: String,
        escape: char,
        case_insensitive: bool,
    },
}

/// Why a pattern cannot be pushed into the reader. The SQL path reports the
/// same pattern as an error of its own, so the caller leaves it there.
#[derive(Debug, thiserror::Error)]
pub enum BodyMatchError {
    /// `regexp_like` refuses the `g` flag.
    #[error("regexp_like() does not support the \"global\" option")]
    GlobalFlag,
    #[error("regular expression did not compile: {0}")]
    Regex(#[from] regex::Error),
}

/// A compiled body regex or `LIKE`/`ILIKE` match, negated for `NOT LIKE` and
/// `!~`. Cloning shares the compiled form.
#[derive(Clone)]
pub struct BodyMatch {
    spec: BodyPattern,
    negated: bool,
    compiled: Arc<Compiled>,
}

struct Compiled {
    /// `None` for the empty pattern, which matches every value.
    regex: Option<Regex>,
    precheck: Precheck,
}

impl BodyMatch {
    /// `regexp_like(body, pattern[, flags])`, or `NOT` of it when `negated`.
    pub fn regex(
        pattern: &str,
        flags: Option<&str>,
        negated: bool,
    ) -> Result<Self, BodyMatchError> {
        if flags.is_some_and(|f| f.contains('g')) {
            return Err(BodyMatchError::GlobalFlag);
        }
        let full = match flags {
            Some(flags) => format!("(?{flags}){pattern}"),
            None => pattern.to_owned(),
        };
        Ok(BodyMatch {
            spec: BodyPattern::Regex {
                pattern: pattern.to_owned(),
                flags: flags.map(str::to_owned),
            },
            negated,
            compiled: Arc::new(Compiled::new(&full)?),
        })
    }

    /// `body LIKE pattern ESCAPE escape`, `ILIKE` when `case_insensitive`, or
    /// `NOT` of it when `negated`.
    pub fn like(
        pattern: &str,
        escape: char,
        case_insensitive: bool,
        negated: bool,
    ) -> Result<Self, BodyMatchError> {
        let regex = like_regex(pattern, escape, case_insensitive);
        Ok(BodyMatch {
            spec: BodyPattern::Like {
                pattern: pattern.to_owned(),
                escape,
                case_insensitive,
            },
            negated,
            compiled: Arc::new(Compiled::new(&regex)?),
        })
    }

    /// The pattern this matcher was built from.
    pub fn pattern(&self) -> &BodyPattern {
        &self.spec
    }

    /// Whether the match is negated (`NOT LIKE`, `!~`).
    pub fn negated(&self) -> bool {
        self.negated
    }

    /// Whether the row whose body cell is `cell` passes. An absent cell is
    /// the empty string, as the SQL `body` column reads it.
    pub fn matches_cell(&self, cell: &[u8]) -> Result<bool, LogSegError> {
        if self.compiled.regex.is_none() {
            return Ok(!self.negated);
        }
        if !self.compiled.precheck.passes(cell) {
            return Ok(self.rejected());
        }
        self.matches_passed(cell)
    }

    /// The result for a row the pre-check rejected: the negated flag.
    pub(crate) fn rejected(&self) -> bool {
        #[cfg(test)]
        PRECHECK_REJECTS.with(|c| c.set(c.get() + 1));
        self.negated
    }

    /// [`Self::matches_cell`] for a cell the pre-check already passed.
    pub(crate) fn matches_passed(&self, cell: &[u8]) -> Result<bool, LogSegError> {
        let Some(regex) = &self.compiled.regex else {
            return Ok(!self.negated);
        };
        let text = std::str::from_utf8(cell)
            .map_err(|_| LogSegError::Corrupted("log body not utf-8".into()))?;
        #[cfg(test)]
        REGEX_RUNS.with(|c| c.set(c.get() + 1));
        Ok(regex.is_match(text) != self.negated)
    }

    /// The per-cell pre-check alone: whether `cell` holds every needle.
    pub(crate) fn precheck_passes(&self, cell: &[u8]) -> bool {
        self.compiled.precheck.passes(cell)
    }

    /// The pre-check over a whole page: bit `r` of the result is what the
    /// per-cell pre-check answers for row `r`'s cell, an absent row read as
    /// the empty cell. `None` when the matcher has no pre-check, so every row
    /// goes to [`Self::matches_cell`].
    pub(crate) fn precheck_page<'s, O: PageOffset>(
        &self,
        page: ValuePage<'_, O>,
        scratch: &'s mut PageScratch,
    ) -> Option<&'s [u64]> {
        if self.compiled.regex.is_none() || self.compiled.precheck.needles.is_empty() {
            return None;
        }
        Some(self.compiled.precheck.passes_page(page, scratch))
    }

    /// The pre-check's needles as `(bytes, ascii_case_insensitive)`.
    #[cfg(test)]
    pub(crate) fn precheck_needles(&self) -> Vec<(Vec<u8>, bool)> {
        self.compiled
            .precheck
            .needles
            .iter()
            .map(|n| (n.bytes.clone(), n.ascii_ci))
            .collect()
    }
}

impl PartialEq for BodyMatch {
    fn eq(&self, other: &Self) -> bool {
        self.spec == other.spec && self.negated == other.negated
    }
}

impl fmt::Debug for BodyMatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BodyMatch")
            .field("spec", &self.spec)
            .field("negated", &self.negated)
            .finish()
    }
}

#[cfg(test)]
thread_local! {
    /// Rows the pre-check rejected on this thread.
    pub(crate) static PRECHECK_REJECTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Rows the regex ran on, on this thread.
    pub(crate) static REGEX_RUNS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

impl Compiled {
    fn new(full: &str) -> Result<Self, regex::Error> {
        if full.is_empty() {
            return Ok(Compiled {
                regex: None,
                precheck: Precheck::default(),
            });
        }
        let regex = Regex::new(full)?;
        // `Regex::new` parses with `regex-syntax`'s default parser options,
        // the ones `Parser::new` uses, so the tree is the one the regex runs.
        let precheck = regex_syntax::Parser::new()
            .parse(full)
            .map(|hir| Precheck::from_hir(&hir))
            .unwrap_or_default();
        Ok(Compiled {
            regex: Some(regex),
            precheck,
        })
    }
}

/// The regex a `LIKE` pattern denotes. A leading `%` drops the start anchor
/// and a trailing one the end anchor, which leaves what matches unchanged
/// since `.` matches any character.
fn like_regex(pattern: &str, escape: char, case_insensitive: bool) -> String {
    enum Elem {
        Any,
        One,
        Lit(char),
    }
    let mut elems = Vec::new();
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        elems.push(if c == escape {
            Elem::Lit(chars.next().unwrap_or(escape))
        } else if c == '%' {
            Elem::Any
        } else if c == '_' {
            Elem::One
        } else {
            Elem::Lit(c)
        });
    }
    let mut out = String::from(if case_insensitive { "(?is)" } else { "(?s)" });
    let lead = elems.iter().take_while(|e| matches!(e, Elem::Any)).count();
    let trail = elems[lead..]
        .iter()
        .rev()
        .take_while(|e| matches!(e, Elem::Any))
        .count();
    if lead == 0 {
        out.push_str(r"\A");
    }
    for e in &elems[lead..elems.len() - trail] {
        match e {
            Elem::Any => out.push_str(".*"),
            Elem::One => out.push('.'),
            Elem::Lit(c) => out.push_str(&regex_syntax::escape(c.encode_utf8(&mut [0; 4]))),
        }
    }
    if trail == 0 {
        out.push_str(r"\z");
    }
    out
}

/// One character position of a required run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unit {
    /// This exact byte.
    Byte(u8),
    /// This ASCII letter (lowercase) in either case.
    AsciiCi(u8),
}

/// What every match of a HIR node is known to hold.
struct Facts {
    /// Every match is exactly a string of these units.
    exact: Option<Vec<Unit>>,
    /// Every match contains each of these runs.
    required: Vec<Vec<Unit>>,
}

impl Facts {
    fn exact(units: Vec<Unit>) -> Self {
        Facts {
            exact: Some(units),
            required: Vec::new(),
        }
    }

    fn unknown() -> Self {
        Facts {
            exact: None,
            required: Vec::new(),
        }
    }
}

fn facts(hir: &Hir) -> Facts {
    match hir.kind() {
        // A look-around assertion matches the empty string at its position.
        HirKind::Empty | HirKind::Look(_) => Facts::exact(Vec::new()),
        HirKind::Literal(lit) => Facts::exact(lit.0.iter().map(|&b| Unit::Byte(b)).collect()),
        HirKind::Class(class) => match class_unit(class) {
            Some(u) => Facts::exact(vec![u]),
            None => Facts::unknown(),
        },
        HirKind::Capture(cap) => facts(&cap.sub),
        HirKind::Repetition(rep) => {
            let sub = facts(&rep.sub);
            if rep.min == 1 && rep.max == Some(1) {
                return sub;
            }
            if rep.min == 0 {
                return Facts::unknown();
            }
            let mut required = sub.required;
            required.extend(sub.exact);
            Facts {
                exact: None,
                required,
            }
        }
        HirKind::Concat(children) => {
            let mut required = Vec::new();
            let mut run = Vec::new();
            let mut all_exact = true;
            for child in children {
                let f = facts(child);
                match f.exact {
                    Some(units) => run.extend(units),
                    None => {
                        all_exact = false;
                        required.push(std::mem::take(&mut run));
                        required.extend(f.required);
                    }
                }
            }
            if all_exact {
                Facts {
                    exact: Some(run),
                    required,
                }
            } else {
                required.push(run);
                Facts {
                    exact: None,
                    required,
                }
            }
        }
        HirKind::Alternation(_) => Facts::unknown(),
    }
}

/// The unit a class denotes, if it is one ASCII character or one ASCII letter
/// in both cases. A class with any non-ASCII member (the case folding class
/// of `k` or `s`) is no unit.
fn class_unit(class: &Class) -> Option<Unit> {
    let mut members: Vec<u32> = Vec::with_capacity(2);
    let mut push_range = |start: u32, end: u32| -> Option<()> {
        for m in start..=end {
            if members.len() == 2 {
                return None;
            }
            members.push(m);
        }
        Some(())
    };
    match class {
        Class::Unicode(c) => {
            for r in c.ranges() {
                push_range(u32::from(r.start()), u32::from(r.end()))?;
            }
        }
        Class::Bytes(c) => {
            for r in c.ranges() {
                push_range(u32::from(r.start()), u32::from(r.end()))?;
            }
        }
    }
    let bytes: Vec<u8> = members
        .iter()
        .map(|&m| u8::try_from(m).ok().filter(u8::is_ascii))
        .collect::<Option<_>>()?;
    match bytes.as_slice() {
        [b] => Some(Unit::Byte(*b)),
        [a, b] if a.eq_ignore_ascii_case(b) => Some(Unit::AsciiCi(a.to_ascii_lowercase())),
        _ => None,
    }
}

/// At most this many needles are checked per row; each is required, so any
/// subset is sound.
const MAX_NEEDLES: usize = 3;

#[derive(Clone, Default)]
struct Precheck {
    needles: Vec<Needle>,
}

#[derive(Clone)]
struct Needle {
    bytes: Vec<u8>,
    /// Searched ASCII case-insensitively.
    ascii_ci: bool,
    finder: memchr::memmem::Finder<'static>,
    /// The needle ASCII-lowercased, for a lowercased page.
    lower_finder: memchr::memmem::Finder<'static>,
}

impl Precheck {
    fn from_hir(hir: &Hir) -> Self {
        let f = facts(hir);
        let mut runs = f.required;
        runs.extend(f.exact);
        let mut needles: Vec<(Vec<u8>, bool)> = runs
            .into_iter()
            .filter(|r| !r.is_empty())
            .map(|run| {
                let ascii_ci = run.iter().any(|u| matches!(u, Unit::AsciiCi(_)));
                let bytes = run
                    .iter()
                    .map(|u| match *u {
                        Unit::Byte(b) | Unit::AsciiCi(b) => b,
                    })
                    .collect();
                (bytes, ascii_ci)
            })
            .collect();
        // Longest first; a needle another one holds adds nothing.
        needles.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.cmp(b)));
        needles.dedup();
        let mut kept: Vec<(Vec<u8>, bool)> = Vec::new();
        for n in needles {
            let held = kept
                .iter()
                .any(|k| contains_ascii_ci(&k.0, &n.0) && (n.1 || !k.1));
            if !held && kept.len() < MAX_NEEDLES {
                kept.push(n);
            }
        }
        Precheck::with_needles(kept)
    }

    /// The pre-check for `needles`, each `(bytes, ascii_case_insensitive)`.
    fn with_needles(needles: Vec<(Vec<u8>, bool)>) -> Self {
        Precheck {
            needles: needles
                .into_iter()
                .map(|(bytes, ascii_ci)| Needle {
                    finder: memchr::memmem::Finder::new(&bytes).into_owned(),
                    lower_finder: memchr::memmem::Finder::new(&bytes.to_ascii_lowercase())
                        .into_owned(),
                    bytes,
                    ascii_ci,
                })
                .collect(),
        }
    }

    fn passes(&self, hay: &[u8]) -> bool {
        self.needles.iter().all(|n| {
            if n.ascii_ci {
                contains_ascii_ci(hay, &n.bytes)
            } else {
                n.finder.find(hay).is_some()
            }
        })
    }

    /// [`Self::passes`] for every row of `page` at once: one search per
    /// needle over the whole value buffer, an ASCII case-insensitive needle
    /// in one lowercased copy of it. An empty needle is skipped: every cell
    /// holds it, as [`contains_ascii_ci`] answers.
    fn passes_page<'s, O: PageOffset>(
        &self,
        page: ValuePage<'_, O>,
        scratch: &'s mut PageScratch,
    ) -> &'s [u64] {
        self.page_bits(page, scratch, Combine::All)
    }

    /// One bit per row of `page`: under [`Combine::All`] the row's cell holds
    /// every needle, under [`Combine::Any`] at least one. An empty needle is
    /// skipped under either.
    fn page_bits<'s, O: PageOffset>(
        &self,
        page: ValuePage<'_, O>,
        scratch: &'s mut PageScratch,
        combine: Combine,
    ) -> &'s [u64] {
        let PageScratch { lower, pass, hits } = scratch;
        let rows = page.offsets.len().saturating_sub(1);
        let words = rows.div_ceil(64);
        pass.clear();
        pass.reserve_exact(words);
        match combine {
            Combine::All => {
                pass.resize(words, u64::MAX);
                if let Some(last) = pass.last_mut()
                    && !rows.is_multiple_of(64)
                {
                    *last = (1u64 << (rows % 64)) - 1;
                }
            }
            Combine::Any => pass.resize(words, 0),
        }
        let values = page.values;
        let mut lowered = false;
        for n in self.needles.iter().filter(|n| !n.bytes.is_empty()) {
            hits.clear();
            hits.reserve_exact(words);
            hits.resize(words, 0);
            let len = n.bytes.len();
            if n.ascii_ci {
                if !lowered {
                    lower.clear();
                    lower.reserve_exact(values.len());
                    lower.extend_from_slice(values);
                    lower.make_ascii_lowercase();
                    lowered = true;
                }
                let lower = lower.as_slice();
                page_hits(page, len, hits, |pos| {
                    n.lower_finder.find(lower.get(pos..)?).map(|o| pos + o)
                });
            } else {
                page_hits(page, len, hits, |pos| {
                    n.finder.find(values.get(pos..)?).map(|o| pos + o)
                });
            }
            match combine {
                Combine::All => {
                    for (p, h) in pass.iter_mut().zip(hits.iter()) {
                        *p &= *h;
                    }
                }
                Combine::Any => {
                    for (p, h) in pass.iter_mut().zip(hits.iter()) {
                        *p |= *h;
                    }
                }
            }
        }
        pass
    }
}

/// How [`Precheck::page_bits`] combines its needles' hits for a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Combine {
    /// Every needle is required.
    All,
    /// One needle is enough.
    Any,
}

/// Words an any-of [`WordPrecheck`] is built for; a longer list gets none.
const MAX_ANY_WORDS: usize = 8;

/// A byte pre-check for a `HasWord` or `AnyHasWord` arm over a whole page
/// (ADR-5009, 2026-12-15 amendment): which rows' cells hold the query
/// tokens' bytes, ASCII case-insensitively, as the query requires.
///
/// It may only reject. For a cell that is all ASCII, the tokenizer emits the
/// ASCII-lowercased bytes of each alphanumeric run cut at 64 bytes, so a
/// query token it emits for that cell occurs in the cell ASCII
/// case-insensitively: a clear bit then proves no match. A cell with a byte
/// at or above 0x80 can hold a token without holding its bytes (U+212A KELVIN
/// SIGN lowercases to `k`, U+0130 to `i`), so the caller rejects on a clear
/// bit only for an all-ASCII cell. A set bit proves nothing; the matcher
/// decides that row.
#[derive(Clone)]
pub(crate) struct WordPrecheck {
    needles: Precheck,
    combine: Combine,
}

impl fmt::Debug for WordPrecheck {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let needles: Vec<String> = self
            .needles
            .needles
            .iter()
            .map(|n| String::from_utf8_lossy(&n.bytes).into_owned())
            .collect();
        f.debug_struct("WordPrecheck")
            .field("needles", &needles)
            .field("combine", &self.combine)
            .finish()
    }
}

impl WordPrecheck {
    /// The pre-check for one phrase given its query tokens: each of its
    /// distinct tokens is required, longest first, at most [`MAX_NEEDLES`] of
    /// them. `None` when the phrase has no tokens.
    pub(crate) fn all(tokens: &[Vec<u8>]) -> Option<Self> {
        let mut needles: Vec<Vec<u8>> = tokens.iter().filter(|t| !t.is_empty()).cloned().collect();
        needles.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        needles.dedup();
        needles.truncate(MAX_NEEDLES);
        Self::with_needles(needles, Combine::All)
    }

    /// The pre-check for a list of phrases given each one's query tokens: a
    /// row needs the longest token of at least one phrase. `None` for no
    /// phrases, more than [`MAX_ANY_WORDS`], or any phrase with no tokens
    /// (which matches every value).
    pub(crate) fn any_of<'a>(
        mut words: impl ExactSizeIterator<Item = &'a [Vec<u8>]>,
        any_empty: bool,
    ) -> Option<Self> {
        if any_empty || words.len() > MAX_ANY_WORDS {
            return None;
        }
        let mut needles: Vec<Vec<u8>> = Vec::with_capacity(words.len());
        for tokens in words.by_ref() {
            let longest = tokens
                .iter()
                .filter(|t| !t.is_empty())
                .reduce(|a, b| if b.len() > a.len() { b } else { a })?;
            needles.push(longest.clone());
        }
        needles.sort();
        needles.dedup();
        Self::with_needles(needles, Combine::Any)
    }

    fn with_needles(needles: Vec<Vec<u8>>, combine: Combine) -> Option<Self> {
        if needles.is_empty() {
            return None;
        }
        Some(WordPrecheck {
            needles: Precheck::with_needles(needles.into_iter().map(|n| (n, true)).collect()),
            combine,
        })
    }

    /// One bit per row of `page`: bit `r` is set when row `r`'s cell holds the
    /// needles as the mode requires, each searched in one ASCII-lowercased
    /// copy of the page and counted only wholly inside the cell. An absent
    /// row's bit is clear.
    pub(crate) fn page_pass<'s, O: PageOffset>(
        &self,
        page: ValuePage<'_, O>,
        scratch: &'s mut PageScratch,
    ) -> &'s [u64] {
        self.needles.page_bits(page, scratch, self.combine)
    }

    /// Whether `cell` holds the needles as the mode requires, searched ASCII
    /// case-insensitively: what [`Self::page_pass`] answers for its row.
    #[cfg(test)]
    pub(crate) fn cell_passes(&self, cell: &[u8]) -> bool {
        let hit = |n: &Needle| contains_ascii_ci(cell, &n.bytes);
        match self.combine {
            Combine::All => self.needles.needles.iter().all(hit),
            Combine::Any => self.needles.needles.iter().any(hit),
        }
    }

    /// The needles, in search order.
    #[cfg(test)]
    pub(crate) fn needle_bytes(&self) -> Vec<Vec<u8>> {
        self.needles
            .needles
            .iter()
            .map(|n| n.bytes.clone())
            .collect()
    }
}

/// A page's value buffer and its `rows + 1` offsets, row `r` spanning
/// `offsets[r]..offsets[r + 1]`, and for a plain page the rows' presence.
#[derive(Clone, Copy)]
pub(crate) struct ValuePage<'a, O> {
    pub(crate) values: &'a [u8],
    pub(crate) offsets: &'a [O],
    /// `None` when every row is present (a dictionary's entries).
    pub(crate) present: Option<&'a Validity>,
}

/// A page offset: `u32` for a plain column, `i32` for a dictionary.
pub(crate) trait PageOffset: Copy {
    fn at(self) -> usize;
}

impl PageOffset for u32 {
    fn at(self) -> usize {
        self as usize
    }
}

impl PageOffset for i32 {
    fn at(self) -> usize {
        usize::try_from(self).unwrap_or(0)
    }
}

/// Buffers the page-level pre-check reuses from page to page. Each is reserved
/// exactly, so its memory is bounded by the largest page it has served: that
/// page's value bytes, and one bit per row in each of two bitmaps of whole
/// 64-bit words. None of it is charged to a memory reservation.
#[derive(Default)]
pub(crate) struct PageScratch {
    /// The page's value buffer ASCII-lowercased.
    lower: Vec<u8>,
    /// One bit per row: every needle held so far.
    pass: Vec<u64>,
    /// One bit per row: the current needle held.
    hits: Vec<u64>,
}

/// Sets in `hits` the bit of every present row whose cell holds a match of a
/// `len`-byte needle. `find(pos)` is the first match starting at or after
/// `pos`. A match counts for a row only when it lies wholly inside the row's
/// cell; after one that crosses into the next cell the search resumes one
/// byte after its start, and after one inside a cell at the next cell.
fn page_hits<O: PageOffset>(
    page: ValuePage<'_, O>,
    len: usize,
    hits: &mut [u64],
    mut find: impl FnMut(usize) -> Option<usize>,
) {
    let offsets = page.offsets;
    let rows = offsets.len().saturating_sub(1);
    let mut row = 0;
    let mut pos = 0;
    while let Some(start) = find(pos) {
        while row < rows && offsets[row + 1].at() <= start {
            row += 1;
        }
        if row == rows {
            return;
        }
        let end = offsets[row + 1].at();
        if start + len <= end {
            if page.present.is_none_or(|p| p.get(row)) {
                hits[row / 64] |= 1u64 << (row % 64);
            }
            pos = end;
            row += 1;
        } else {
            pos = start + 1;
        }
    }
}

/// Whether `hay` holds `needle` with ASCII letters compared case-insensitively
/// and every other byte exactly.
fn contains_ascii_ci(hay: &[u8], needle: &[u8]) -> bool {
    let Some((&first, _)) = needle.split_first() else {
        return true;
    };
    let Some(last_start) = hay.len().checked_sub(needle.len()) else {
        return false;
    };
    let (lo, up) = (first.to_ascii_lowercase(), first.to_ascii_uppercase());
    let mut pos = 0;
    while pos <= last_start {
        let window = &hay[pos..=last_start];
        let found = if lo == up {
            memchr::memchr(lo, window)
        } else {
            memchr::memchr2(lo, up, window)
        };
        let Some(off) = found else {
            return false;
        };
        let start = pos + off;
        if hay[start..start + needle.len()].eq_ignore_ascii_case(needle) {
            return true;
        }
        pos = start + 1;
    }
    false
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::block::PlainColumn;
    use crate::dict_values::DictValues;

    fn needles(m: &BodyMatch) -> Vec<(String, bool)> {
        m.precheck_needles()
            .into_iter()
            .map(|(b, ci)| (String::from_utf8(b).expect("utf-8"), ci))
            .collect()
    }

    fn re(pattern: &str, flags: Option<&str>) -> BodyMatch {
        BodyMatch::regex(pattern, flags, false).expect("compiles")
    }

    /// Q16's required run is `charg`, every character of which folds within
    /// ASCII; Q19 keeps its longest run; Q26 and Q27 keep theirs.
    #[test]
    fn searchbench_patterns_yield_their_runs() {
        let q16 = re(r"(^|[^\p{Alphabetic}\p{N}])charg", Some("i"));
        assert_eq!(needles(&q16), vec![("charg".to_owned(), true)]);
        let q19 = re(
            r"(^|[^\p{Alphabetic}\p{N}])c[\p{Alphabetic}\p{N}]che([^\p{Alphabetic}\p{N}]|$)",
            Some("i"),
        );
        assert_eq!(needles(&q19), vec![("che".to_owned(), true)]);
        let q26 = re(r"tion([^\p{Alphabetic}\p{N}]|$)", Some("i"));
        assert_eq!(needles(&q26), vec![("tion".to_owned(), true)]);
        assert_eq!(
            needles(&re("nnec", Some("i"))),
            vec![("nnec".to_owned(), true)]
        );
        assert_eq!(
            needles(&re("connection (refused|reset)", None)),
            vec![("connection ".to_owned(), false)]
        );
    }

    /// Under `i`, a character whose simple case folding class leaves ASCII
    /// ends the run: `k` (KELVIN SIGN), `s` (LONG S) and non-ASCII letters.
    #[test]
    fn non_ascii_fold_classes_end_the_run() {
        assert_eq!(
            needles(&re("make", Some("i"))),
            vec![("ma".to_owned(), true), ("e".to_owned(), true)]
        );
        assert_eq!(
            needles(&re("mass", Some("i"))),
            vec![("ma".to_owned(), true)]
        );
        assert_eq!(needles(&re("ks", Some("i"))), Vec::<(String, bool)>::new());
        assert_eq!(
            needles(&re("caféx", Some("i"))),
            vec![("caf".to_owned(), true), ("x".to_owned(), true)]
        );
        // Case-sensitive, the same characters are exact bytes.
        assert_eq!(needles(&re("café", None)), vec![("café".to_owned(), false)]);
        // The rule follows the fold table, not the pattern's spelling.
        let mass = re("mass", Some("i"));
        assert!(mass.matches_cell("MAſſ".as_bytes()).unwrap());
        assert!(
            re("k", Some("i"))
                .matches_cell("\u{212A}".as_bytes())
                .unwrap()
        );
    }

    #[test]
    fn a_pattern_with_no_provable_run_has_no_precheck() {
        for p in ["a|b", "(foo)?", "x*", r"\w+", "[ab]c|d", ""] {
            assert!(needles(&re(p, None)).is_empty(), "{p}");
        }
        // A run under a repetition of at least one still counts.
        assert_eq!(
            needles(&re("(?:abc)+x?", None)),
            vec![("abc".to_owned(), false)]
        );
    }

    #[test]
    fn like_runs_are_the_literals_between_wildcards() {
        let like = BodyMatch::like("%conn_ction%re\\%fused", '\\', false, false).unwrap();
        assert_eq!(
            needles(&like),
            vec![
                ("re%fused".to_owned(), false),
                ("ction".to_owned(), false),
                ("conn".to_owned(), false)
            ]
        );
        let ilike = BodyMatch::like("%Timeout%", '\\', true, false).unwrap();
        assert_eq!(needles(&ilike), vec![("timeout".to_owned(), true)]);
    }

    #[test]
    fn like_semantics() {
        let m = |p: &str, t: &str| {
            BodyMatch::like(p, '\\', false, false)
                .unwrap()
                .matches_cell(t.as_bytes())
                .unwrap()
        };
        assert!(m("abc", "abc"));
        assert!(!m("abc", "abcd"));
        assert!(m("a_c", "aéc"));
        assert!(!m("a_c", "ac"));
        assert!(m("a%c", "a\nb\nc"));
        assert!(m("%", ""));
        assert!(m("", ""));
        assert!(!m("", "x"));
        assert!(m("100\\%", "100%"));
        assert!(!m("100\\%", "1000"));
        assert!(m("ends\\", "ends\\"));
        assert!(m("a.c", "a.c"));
        assert!(!m("a.c", "abc"));
        let custom = BodyMatch::like("a#%b", '#', false, false).unwrap();
        assert!(custom.matches_cell(b"a%b").unwrap());
        assert!(!custom.matches_cell(b"axb").unwrap());
        let ilike = BodyMatch::like("%ÉTÉ%", '\\', true, false).unwrap();
        assert!(ilike.matches_cell("un été".as_bytes()).unwrap());
        let not_like = BodyMatch::like("%x%", '\\', false, true).unwrap();
        assert!(not_like.matches_cell(b"").unwrap());
        assert!(!not_like.matches_cell(b"axb").unwrap());
    }

    #[test]
    fn regex_flags_follow_regexp_like() {
        assert!(matches!(
            BodyMatch::regex("a", Some("ig"), false),
            Err(BodyMatchError::GlobalFlag)
        ));
        assert!(BodyMatch::regex("(", None, false).is_err());
        assert!(BodyMatch::regex("a", Some("q"), false).is_err());
        // The empty pattern matches every value, the empty one included.
        assert!(re("", None).matches_cell(b"").unwrap());
        assert!(re("^$", None).matches_cell(b"").unwrap());
        assert!(!re("^$", None).matches_cell(b"x").unwrap());
        assert!(re("A.B", Some("is")).matches_cell(b"a\nb").unwrap());
        assert!(
            !BodyMatch::regex("a", None, true)
                .unwrap()
                .matches_cell(b"cat")
                .unwrap()
        );
    }

    /// Rows the pre-check rejects never reach the regex; a pattern with no
    /// provable run runs the regex on every row.
    #[test]
    fn precheck_rejects_before_the_regex() {
        let bodies: [&[u8]; 4] = [b"charging now", b"no match", b"CHARGE", b"other"];
        let q16 = re(r"(^|[^\p{Alphabetic}\p{N}])charg", Some("i"));
        let reset = || {
            PRECHECK_REJECTS.with(|c| c.set(0));
            REGEX_RUNS.with(|c| c.set(0));
        };
        let counts = || {
            (
                PRECHECK_REJECTS.with(std::cell::Cell::get),
                REGEX_RUNS.with(std::cell::Cell::get),
            )
        };
        reset();
        let hits: Vec<bool> = bodies
            .iter()
            .map(|b| q16.matches_cell(b).unwrap())
            .collect();
        assert_eq!(hits, [true, false, true, false]);
        assert_eq!(counts(), (2, 2));
        reset();
        let open = re(r"\w+\s\d*", None);
        assert!(needles(&open).is_empty());
        for b in bodies {
            open.matches_cell(b).unwrap();
        }
        assert_eq!(counts(), (0, 4));
    }

    #[test]
    fn a_body_that_is_not_utf8_is_corrupt_once_it_passes() {
        let m = re("ab", None);
        assert!(!m.matches_cell(b"\xff\xfe").unwrap());
        assert!(matches!(
            m.matches_cell(b"ab\xff"),
            Err(LogSegError::Corrupted(_))
        ));
    }

    #[test]
    fn ascii_ci_search() {
        assert!(contains_ascii_ci(b"xxChArGe", b"charg"));
        assert!(!contains_ascii_ci(b"xxchar", b"charg"));
        assert!(contains_ascii_ci(b"", b""));
        assert!(!contains_ascii_ci(b"", b"a"));
        assert!(contains_ascii_ci(b"a-1B", b"-1b"));
        assert!(!contains_ascii_ci(b"a_1B", b"-1b"));
    }

    /// Pattern pieces: case-sensitive and folded letters, the letters whose
    /// fold class leaves ASCII, non-ASCII letters, classes, anchors,
    /// alternation, repetition and inline flags.
    const PIECES: &[&str] = &[
        "a",
        "k",
        "s",
        "K",
        "S",
        "mass",
        "ma",
        "charg",
        "é",
        "ß",
        "x",
        "-",
        "1",
        ".",
        r"\p{Alphabetic}",
        r"[^\p{Alphabetic}\p{N}]",
        r"\b",
        "^",
        "$",
        "(?i)",
        "(?-i)",
        "(?:ab|k)",
        "(s)+",
        "c?",
        "[ks]",
        r"\w",
        " ",
        "(^|-)",
        "(?i:k)",
    ];

    /// Body pieces: the same letters in both cases, KELVIN SIGN, LONG S,
    /// other case folding partners and separators.
    const TEXT: &[&str] = &[
        "a", "A", "k", "K", "\u{212A}", "s", "S", "\u{17F}", "mass", "MAſſ", "ma", "charg",
        "CHARG", "é", "É", "ß", "ẞ", "x", "-", "1", " ", "\n", "ab",
    ];

    fn arb_pattern() -> impl Strategy<Value = String> {
        proptest::collection::vec(proptest::sample::select(PIECES), 1..6).prop_map(|p| p.concat())
    }

    fn arb_text() -> impl Strategy<Value = String> {
        proptest::collection::vec(proptest::sample::select(TEXT), 0..8).prop_map(|p| p.concat())
    }

    /// `%`, `_` and escapes among the same letters.
    fn arb_like() -> impl Strategy<Value = String> {
        const LIKE: &[&str] = &[
            "%", "_", "\\%", "\\_", "\\\\", "a", "k", "s", "K", "mass", "é", "x", "-", "charg",
        ];
        proptest::collection::vec(proptest::sample::select(LIKE), 0..6).prop_map(|p| p.concat())
    }

    /// Bytes a generated cell draws from besides the needles' own: a
    /// separator, a letter no needle holds, and bytes above 0x7F.
    const EXTRA: &[u8] = b" z\xc3\xa9\xff\x80";

    /// One to three needles of 1 to 4 bytes from a small alphabet, so they
    /// share bytes and overlap, each case-sensitive or not.
    fn arb_needles() -> impl Strategy<Value = Vec<(Vec<u8>, bool)>> {
        let byte = proptest::sample::select(b"abAB-\xc3\xa9".to_vec());
        proptest::collection::vec(
            (proptest::collection::vec(byte, 1..5), any::<bool>()),
            1..=3,
        )
    }

    /// Where an injected needle copy goes: the first or last bytes of a
    /// cell, split over a cell and the next, or split over a cell and the
    /// one after an absent row.
    #[derive(Clone, Copy, Debug)]
    enum Place {
        First,
        Last,
        Split,
        SplitOverAbsent,
    }

    /// `needle` with the case of each ASCII letter flipped where `mask` has
    /// its bit set.
    fn recase(needle: &[u8], mask: u64) -> Vec<u8> {
        needle
            .iter()
            .enumerate()
            .map(|(i, &b)| {
                if mask >> (i % 64) & 1 == 1 && b.is_ascii_alphabetic() {
                    b ^ 0x20
                } else {
                    b
                }
            })
            .collect()
    }

    /// Needles and a page: cells drawn mostly from the needles' bytes in
    /// both cases, empty and absent ones among them, then needle copies
    /// injected at the first and last positions and split over adjacent
    /// cells.
    #[allow(clippy::type_complexity)]
    fn arb_page() -> impl Strategy<Value = (Vec<(Vec<u8>, bool)>, Vec<Option<Vec<u8>>>)> {
        arb_needles().prop_flat_map(|needles| {
            let mut alphabet: Vec<u8> = Vec::new();
            for (n, _) in &needles {
                for &b in n {
                    for _ in 0..3 {
                        alphabet.push(b.to_ascii_lowercase());
                        alphabet.push(b.to_ascii_uppercase());
                    }
                }
            }
            alphabet.extend_from_slice(EXTRA);
            let cell = proptest::option::weighted(
                0.85,
                proptest::collection::vec(proptest::sample::select(alphabet), 0..8),
            );
            let place = proptest::sample::select(vec![
                Place::First,
                Place::Last,
                Place::Split,
                Place::SplitOverAbsent,
            ]);
            let injection = (
                any::<proptest::sample::Index>(),
                place,
                any::<proptest::sample::Index>(),
                any::<u64>(),
            );
            (
                Just(needles),
                proptest::collection::vec(cell, 0..200),
                proptest::collection::vec(injection, 0..6),
            )
                .prop_map(|(needles, mut cells, injections)| {
                    for (row, place, which, mask) in injections {
                        if cells.is_empty() {
                            break;
                        }
                        let r = row.index(cells.len());
                        let n = recase(&which.get(&needles).0, mask);
                        let k = 1 + (mask as usize >> 8) % n.len().max(2).saturating_sub(1);
                        let k = k.min(n.len());
                        let skip = usize::from(matches!(place, Place::SplitOverAbsent));
                        match place {
                            Place::First => {
                                let c = cells[r].get_or_insert_with(Vec::new);
                                c.splice(0..0, n.iter().copied());
                            }
                            Place::Last => cells[r].get_or_insert_with(Vec::new).extend(&n),
                            Place::Split | Place::SplitOverAbsent => {
                                let Some(next) =
                                    r.checked_add(1 + skip).filter(|&x| x < cells.len())
                                else {
                                    continue;
                                };
                                if skip == 1 {
                                    cells[r + 1] = None;
                                }
                                cells[r].get_or_insert_with(Vec::new).extend(&n[..k]);
                                let c = cells[next].get_or_insert_with(Vec::new);
                                c.splice(0..0, n[k..].iter().copied());
                            }
                        }
                    }
                    (needles, cells)
                })
        })
    }

    fn bit(words: &[u64], i: usize) -> bool {
        words.get(i / 64).is_some_and(|w| w >> (i % 64) & 1 == 1)
    }

    /// A pre-check with no needles passes every row of a page.
    #[test]
    fn no_needles_pass_every_row() {
        let col = PlainColumn::from_cells(&[Some(b"x".to_vec()), None, Some(Vec::new())])
            .expect("column");
        let mut scratch = PageScratch::default();
        let pass = Precheck::default().passes_page(col.page(), &mut scratch);
        assert_eq!(pass, [0b111]);
    }

    /// Runs the page pre-check over `cells` as a plain page with `scratch`
    /// and asserts every row's bit equals [`Precheck::passes`] on its cell,
    /// an absent row read as the empty cell, with no bit set past the last
    /// row.
    fn assert_page_equals_per_cell(
        pc: &Precheck,
        scratch: &mut PageScratch,
        cells: &[Option<Vec<u8>>],
    ) {
        let col = PlainColumn::from_cells(cells).expect("column");
        let pass = pc.passes_page(col.page(), scratch);
        assert_eq!(pass.len(), cells.len().div_ceil(64), "{cells:?}");
        for (row, cell) in cells.iter().enumerate() {
            let want = pc.passes(cell.as_deref().unwrap_or_default());
            assert_eq!(bit(pass, row), want, "row {row} of {cells:?}");
        }
        if let Some(last) = pass.last()
            && !cells.len().is_multiple_of(64)
        {
            assert_eq!(last >> (cells.len() % 64), 0, "bits past the last row");
        }
    }

    /// An empty needle rejects no row on the page path, as on the per-cell
    /// path, including an empty cell and an absent row, alone and beside a
    /// non-empty needle.
    #[test]
    fn empty_needle_rejects_no_row_on_a_page() {
        let cells = [
            Some(Vec::new()),
            None,
            Some(b"ab".to_vec()),
            Some(b"x".to_vec()),
            None,
            Some(Vec::new()),
        ];
        for needles in [
            vec![(Vec::new(), true)],
            vec![(Vec::new(), false)],
            vec![(b"ab".to_vec(), false), (Vec::new(), true)],
            vec![(Vec::new(), false), (b"AB".to_vec(), true)],
        ] {
            let only_empty = needles.iter().all(|(n, _)| n.is_empty());
            let pc = Precheck::with_needles(needles);
            assert_eq!(
                pc.passes(b""),
                only_empty,
                "the per-cell path on an empty cell"
            );
            assert_page_equals_per_cell(&pc, &mut PageScratch::default(), &cells);
        }
    }

    /// One scratch serves pages one after another and each answer equals the
    /// per-cell one: two pages whose value buffers have equal length and
    /// different bytes (so a lowercased buffer left from the first would
    /// answer the second wrongly), then pages of 130, 3 and 70 rows, then a
    /// dictionary's entries.
    #[test]
    fn one_scratch_serves_pages_of_any_contents() {
        let pc = Precheck::with_needles(vec![(b"charg".to_vec(), true)]);
        let mut scratch = PageScratch::default();
        let a = [Some(b"xxCHARGyy".to_vec()), Some(b"abcde".to_vec())];
        let b = [Some(b"abcdefghi".to_vec()), Some(b"Charg".to_vec())];
        assert_eq!(a.iter().flatten().flatten().count(), 14);
        assert_eq!(b.iter().flatten().flatten().count(), 14);
        assert_page_equals_per_cell(&pc, &mut scratch, &a);
        assert_page_equals_per_cell(&pc, &mut scratch, &b);
        let rows = |n: usize, every: usize| -> Vec<Option<Vec<u8>>> {
            (0..n)
                .map(|r| match r % every {
                    0 => Some(b"a CHARGE".to_vec()),
                    1 => None,
                    _ => Some(b"no".to_vec()),
                })
                .collect()
        };
        for cells in [rows(130, 3), rows(3, 2), rows(70, 5)] {
            assert_page_equals_per_cell(&pc, &mut scratch, &cells);
        }
        let entries = [b"charging".to_vec(), b"nope".to_vec(), b"xCHARG".to_vec()];
        let dict = DictValues::from_entries(&entries).expect("dictionary");
        let pass = pc.passes_page(dict.page(), &mut scratch);
        assert_eq!(pass, [0b101]);
    }

    /// A phrase's needles are its distinct tokens, longest first, at most
    /// three; a word list's are each word's longest token, for up to eight
    /// words with tokens; nothing to check gives no pre-check.
    #[test]
    fn word_precheck_needles() {
        let t = |s: &[&str]| -> Vec<Vec<u8>> { s.iter().map(|w| w.as_bytes().to_vec()).collect() };
        let all = WordPrecheck::all(&t(&["a", "connect", "to", "a", "failed"])).expect("tokens");
        assert_eq!(all.needle_bytes(), t(&["connect", "failed", "to"]));
        assert_eq!(all.combine, Combine::All);
        assert!(WordPrecheck::all(&[]).is_none());

        let words = [t(&["place", "order"]), t(&["key"]), t(&["a", "bb"])];
        let any = WordPrecheck::any_of(words.iter().map(Vec::as_slice), false).expect("words");
        assert_eq!(any.needle_bytes(), t(&["bb", "key", "place"]));
        assert_eq!(any.combine, Combine::Any);
        assert!(WordPrecheck::any_of(words.iter().map(Vec::as_slice), true).is_none());
        let empty = [t(&["key"]), Vec::new()];
        assert!(WordPrecheck::any_of(empty.iter().map(Vec::as_slice), false).is_none());
        let eight = vec![t(&["x"]); 8];
        assert!(WordPrecheck::any_of(eight.iter().map(Vec::as_slice), false).is_some());
        let nine = vec![t(&["x"]); 9];
        assert!(WordPrecheck::any_of(nine.iter().map(Vec::as_slice), false).is_none());
        let none: [Vec<Vec<u8>>; 0] = [];
        assert!(WordPrecheck::any_of(none.iter().map(Vec::as_slice), false).is_none());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(4096))]

        /// The page-level pre-check answers for every row exactly what the
        /// per-cell one does, an absent row read as the empty cell, over a
        /// plain page and over a dictionary's entries. One scratch serves
        /// both pages, so the pass bitmap left from the first does not leak
        /// into the second; `one_scratch_serves_pages_of_any_contents` pins
        /// the same for the lowercased buffer and for row counts that differ.
        #[test]
        fn page_precheck_equals_per_cell((needles, cells) in arb_page()) {
            let pc = Precheck::with_needles(needles.clone());
            let mut scratch = PageScratch::default();
            let col = PlainColumn::from_cells(&cells).expect("column");
            let pass = pc.passes_page(col.page(), &mut scratch).to_vec();
            prop_assert_eq!(pass.len(), cells.len().div_ceil(64));
            for (row, cell) in cells.iter().enumerate() {
                let want = pc.passes(cell.as_deref().unwrap_or_default());
                prop_assert_eq!(bit(&pass, row), want, "row {} of {:?}, needles {:?}", row, cells, needles);
            }
            prop_assert!(pass.last().is_none_or(|w| cells.len() % 64 == 0 || w >> (cells.len() % 64) == 0));
            let entries: Vec<Vec<u8>> = cells.iter().flatten().cloned().collect();
            let dict = DictValues::from_entries(&entries).expect("dictionary");
            let pass = pc.passes_page(dict.page(), &mut scratch);
            for (k, entry) in entries.iter().enumerate() {
                prop_assert_eq!(bit(pass, k), pc.passes(entry), "entry {} of {:?}, needles {:?}", k, entries, needles);
            }
        }

        /// A word pre-check's page bitmap is, for every row, the OR over its
        /// needles of an ASCII case-insensitive search of the row's cell in
        /// any-of mode and the AND in all mode, an absent row's bit clear,
        /// over a plain page and a dictionary's entries. The needles are
        /// the page's own, so hits are common and split over cells.
        #[test]
        fn word_page_pass_is_the_per_cell_or_and_and((needles, cells) in arb_page()) {
            let raw: Vec<Vec<u8>> = needles.into_iter().map(|(n, _)| n).collect();
            for combine in [Combine::Any, Combine::All] {
                let wp = WordPrecheck::with_needles(raw.clone(), combine).expect("needles");
                prop_assert_eq!(wp.needle_bytes(), raw.clone());
                let per_cell = |cell: &[u8]| {
                    let mut hits = raw.iter().map(|n| contains_ascii_ci(cell, n));
                    match combine {
                        Combine::Any => hits.any(|h| h),
                        Combine::All => hits.all(|h| h),
                    }
                };
                let mut scratch = PageScratch::default();
                let col = PlainColumn::from_cells(&cells).expect("column");
                let pass = wp.page_pass(col.page(), &mut scratch).to_vec();
                prop_assert_eq!(pass.len(), cells.len().div_ceil(64));
                for (row, cell) in cells.iter().enumerate() {
                    let want = cell.as_deref().is_some_and(per_cell);
                    prop_assert_eq!(bit(&pass, row), want, "{:?} row {} of {:?}, needles {:?}", combine, row, cells, raw);
                    if let Some(c) = cell {
                        prop_assert_eq!(wp.cell_passes(c), want);
                    }
                }
                prop_assert!(pass.last().is_none_or(|w| cells.len() % 64 == 0 || w >> (cells.len() % 64) == 0));
                let entries: Vec<Vec<u8>> = cells.iter().flatten().cloned().collect();
                let dict = DictValues::from_entries(&entries).expect("dictionary");
                let pass = wp.page_pass(dict.page(), &mut scratch);
                for (k, entry) in entries.iter().enumerate() {
                    prop_assert_eq!(bit(pass, k), per_cell(entry), "{:?} entry {} of {:?}", combine, k, entries);
                }
            }
        }

        /// The pre-check never rejects a row the regex matches, under any
        /// flags, including KELVIN SIGN and LONG S bodies under `i`.
        #[test]
        fn precheck_never_rejects_a_match(
            pattern in arb_pattern(),
            ci in any::<bool>(),
            text in arb_text(),
        ) {
            let flags = ci.then_some("i");
            let Ok(m) = BodyMatch::regex(&pattern, flags, false) else {
                return Ok(());
            };
            let full = match flags {
                Some(f) => format!("(?{f}){pattern}"),
                None => pattern.clone(),
            };
            let truth = Regex::new(&full).unwrap().is_match(&text);
            if truth {
                prop_assert!(m.compiled.precheck.passes(text.as_bytes()), "{} on {:?}", full, text);
            }
            prop_assert_eq!(m.matches_cell(text.as_bytes()).unwrap(), truth, "{} on {:?}", full, text);
        }

        /// The same for `LIKE` and `ILIKE`, against a character-wise LIKE
        /// walk (ILIKE against it over simple-case-folded characters).
        #[test]
        fn like_precheck_never_rejects_a_match(
            pattern in arb_like(),
            ci in any::<bool>(),
            text in arb_text(),
        ) {
            let m = BodyMatch::like(&pattern, '\\', ci, false).unwrap();
            let regex = Regex::new(&like_regex(&pattern, '\\', ci)).unwrap();
            let truth = regex.is_match(&text);
            if !ci {
                prop_assert_eq!(truth, like_walk(&pattern, &text), "{} on {:?}", pattern, text);
            }
            if truth {
                prop_assert!(m.compiled.precheck.passes(text.as_bytes()), "{} on {:?}", pattern, text);
            }
            prop_assert_eq!(m.matches_cell(text.as_bytes()).unwrap(), truth);
        }
    }

    /// A plain backtracking LIKE over characters, backslash escape.
    fn like_walk(pattern: &str, text: &str) -> bool {
        #[derive(Clone, Copy, PartialEq)]
        enum E {
            Any,
            One,
            Lit(char),
        }
        let mut elems = Vec::new();
        let mut it = pattern.chars();
        while let Some(c) = it.next() {
            elems.push(match c {
                '\\' => E::Lit(it.next().unwrap_or('\\')),
                '%' => E::Any,
                '_' => E::One,
                c => E::Lit(c),
            });
        }
        fn go(e: &[E], t: &[char]) -> bool {
            match e.split_first() {
                None => t.is_empty(),
                Some((E::Any, rest)) => (0..=t.len()).any(|i| go(rest, &t[i..])),
                Some((E::One, rest)) => !t.is_empty() && go(rest, &t[1..]),
                Some((E::Lit(c), rest)) => t.first() == Some(c) && go(rest, &t[1..]),
            }
        }
        let t: Vec<char> = text.chars().collect();
        go(&elems, &t)
    }
}
