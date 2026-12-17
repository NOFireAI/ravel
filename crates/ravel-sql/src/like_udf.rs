//! The SQL `col LIKE 'pattern'` / `col NOT LIKE 'pattern'` predicate for the
//! `logs` table (#479), evaluated by a Ravel-owned scalar UDF instead of
//! DataFusion's built-in `LIKE`.
//!
//! # Why a UDF and a rewrite, not the built-in operator
//!
//! A declared `Str` column reaches the query as `Dictionary(Int32, Utf8)`
//! (ADR-0099 decision 5). DataFusion's built-in `LIKE` coercion casts a
//! dictionary operand back to one value per row before matching, so a `LIKE`
//! over a low-cardinality declared column pays a match per row rather than a
//! match per distinct value, and the dictionary is gone by the time any Ravel
//! code runs. This is the same wall the `has_word` UDF hit ([`crate::logs_udf`]):
//! an exact signature makes DataFusion hydrate the dictionary away.
//!
//! The fix is the same shape as `has_word`: a [`ScalarUDFImpl`] whose
//! [`LikeUdf::coerce_types`] leaves a `Dictionary(Int32, Utf8)` first argument
//! **unchanged** (so no coercing `CAST` hydrates it) while coercing every other
//! first-argument type, and the second argument, to `Utf8` exactly as the
//! built-in accepted. A [`FunctionRewrite`] ([`LikeToUdf`]) rewrites a
//! case-sensitive `Expr::Like` into a call to this UDF; [`LikeScope`] says
//! which ones, per session shape.
//! It is registered as a *function rewrite*, not an analyzer rule, so it runs
//! BEFORE type coercion:
//! the rewrite sees the original operands (a dictionary still a dictionary), and
//! coercion then applies [`LikeUdf::coerce_types`] to the UDF call it produced.
//!
//! `ILIKE` (`case_insensitive`) is left to the built-in: Ravel's matcher folds
//! case with ASCII rules only, which would silently diverge from the built-in's
//! full-Unicode `ILIKE` on non-ASCII input, and ClickBench needs only
//! case-sensitive `LIKE`. Leaving `ILIKE` native keeps its existing (correct, if
//! dictionary-hydrating) behavior rather than replacing it with a subtly wrong
//! one.
//!
//! # Two evaluation paths
//!
//! - **Dictionary path** for a declared `Str` column's `Dictionary(Int32, Utf8)`
//!   first argument with a constant pattern: the pattern is matched once per
//!   DISTINCT dictionary value, then results are gathered by key. A dictionary
//!   may retain values no surviving row references; matching them is redundant
//!   but correct, so there is no compaction pass.
//! - **Row-wise path** for a plain `Utf8` first argument (`body` is a fixed
//!   `Utf8` column and stays plain), and for the rare non-constant pattern.
//!
//! Neither path is a fallback for the other; the array type of the first
//! argument selects the path.
//!
//! # Pushdown
//!
//! `col LIKE '%literal%'` and `col NOT LIKE '%literal%'` on a declared `Str`
//! column, as a top-level conjunct, are pushed to the RLOG reader as a
//! [`ravel_logseg::Predicate::Contains`] arm (ADR-2773, contains-arm
//! amendment): [`pushable_contains`] reads the shape, from either a raw
//! `Expr::Like` or this UDF's call, and [`crate::logs_pushdown`] checks the
//! column. The arm is a byte-substring test on the cell, which for a UTF-8
//! cell and a UTF-8 literal equals the character-wise substring match. It is
//! not a token test: `HasWord{word:"foo"}` would drop `"foobar"`, which
//! `LIKE '%foo%'` matches. The filter stays `Inexact`, so this UDF still
//! evaluates every row the scan returns. A `LIKE` or `ILIKE` on `body` against
//! a literal is pushed whole instead, as a
//! [`ravel_logseg::Predicate::BodyMatch`] ([`pushable_like`], ADR-5086
//! decision 4), and is `Exact`. Every other `LIKE` pushes nothing.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, DictionaryArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int32Type};
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::{
    ColumnarValue, Expr, Like, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::scalar::ScalarValue;

use crate::session::LOGS_TABLE;

/// The name of the `like` scalar UDF the `LIKE` rewrite produces.
pub const LIKE_UDF: &str = "like";

/// The default `LIKE` escape character when a statement gives no `ESCAPE`
/// clause, matching DataFusion's built-in `LIKE` (and Postgres): a backslash
/// escapes the next character, so `\%` and `\_` are literal `%`/`_`.
const DEFAULT_ESCAPE: char = '\\';

/// The `col LIKE 'pattern' -> Boolean` (or `NOT LIKE`) scalar UDF.
///
/// One instance is built per `Expr::Like` by [`LikeToUdf`], carrying that
/// predicate's `negated` flag and `ESCAPE` character. The UDF is embedded in the
/// expression tree directly (never registered by name), so the per-predicate
/// configuration travels with the call and the session's scalar allowlist
/// (which gates the *registry*, [`crate::session`]) is unaffected.
#[derive(Debug, PartialEq, Eq, Hash)]
struct LikeUdf {
    signature: Signature,
    /// `true` for `NOT LIKE`: the per-row match is inverted (a NULL stays NULL).
    negated: bool,
    /// The escape character; `None` means [`DEFAULT_ESCAPE`].
    escape_char: Option<char>,
}

impl LikeUdf {
    fn new(negated: bool, escape_char: Option<char>) -> Self {
        LikeUdf {
            signature: Signature::user_defined(Volatility::Immutable),
            negated,
            escape_char,
        }
    }
}

impl ScalarUDFImpl for LikeUdf {
    fn name(&self) -> &str {
        LIKE_UDF
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Boolean)
    }

    /// Leave a declared `Str` column's `Dictionary(Int32, Utf8)` first argument
    /// unchanged so no coercing `CAST` hydrates the dictionary away (the whole
    /// point; see the module doc). Every other first-argument type, and the
    /// pattern, coerce to `Utf8` -- exactly what DataFusion's built-in `LIKE`
    /// accepted, so `LargeUtf8`, `Utf8View` (SQL `VARCHAR`), a NULL literal, a
    /// dictionary over any other key/value pair, and any other castable type all
    /// still plan. Coercing the second argument (rather than leaving it verbatim
    /// and failing at execution) keeps a wrong pattern type a typed *planning*
    /// error.
    fn coerce_types(&self, arg_types: &[DataType]) -> DFResult<Vec<DataType>> {
        if arg_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "like() expects 2 arguments, got {}",
                arg_types.len()
            )));
        }
        let first = match &arg_types[0] {
            DataType::Dictionary(k, v) if **k == DataType::Int32 && **v == DataType::Utf8 => {
                arg_types[0].clone()
            }
            _ => DataType::Utf8,
        };
        Ok(vec![first, DataType::Utf8])
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        like_impl(&args.args, self.negated, self.escape_char)
    }
}

/// A [`FunctionRewrite`] that turns a case-sensitive `Expr::Like` into a
/// call to [`LikeUdf`], so the Ravel evaluator (and its dictionary fast path)
/// runs instead of DataFusion's built-in `LIKE`. Registered only in a session
/// that registers `logs` ([`crate::session::build_session_with_tables`]); its
/// [`LikeScope`] says which `LIKE`s it rewrites. It runs before type
/// coercion, so it sees the original (un-hydrated) operands. `ILIKE` is left
/// untouched (see the module doc).
#[derive(Debug)]
pub(crate) struct LikeToUdf {
    scope: LikeScope,
}

/// Which `LIKE`s [`LikeToUdf`] rewrites.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LikeScope {
    /// Every case-sensitive `LIKE`, including one over a derived table, CTE or
    /// alias of `logs`: the session registers `logs` and no other table, so
    /// single-signal statements keep today's behaviour (ADR-2904, LIKE-scope
    /// amendment).
    Every,
    /// Only a `LIKE` that meets both of: its operands' own columns number at
    /// least one and each resolves, through the schema the rewrite is given,
    /// with the qualifier `logs`; and neither operand contains an outer
    /// reference. Any other `LIKE`, including one over an aliased `logs` scan
    /// (`FROM logs AS l`) or a column the schema cannot resolve, is left to
    /// the built-in operator. A rewritten `LIKE` runs exactly as it would in a
    /// logs-only session, whatever its operand types and escape.
    ///
    /// The qualifier test is exact because the executor refuses, before the
    /// session is built, a statement reading two or more tables that declares
    /// a relation alias, derived-table alias or CTE name equal to a table name
    /// (ADR-2904, LIKE-scope amendment, #3026): the qualifier `logs` then
    /// names the `logs` table's relation and nothing else. `FROM logs AS logs`
    /// is admitted, since it still names that relation.
    ///
    /// A scalar subquery operand is a value: its columns belong to its own
    /// plan, which this rewrite visits separately with the subquery's own
    /// schema, so only the operands' own columns are tested here.
    LogsColumnsOnly,
}

impl LikeToUdf {
    pub(crate) fn new(scope: LikeScope) -> Self {
        Self { scope }
    }
}

/// Whether every column `operands` reference resolves through `schema` to the
/// `logs` relation, with at least one column referenced. A column the schema
/// cannot resolve (unknown, or an ambiguous unqualified name) answers false.
/// The columns inside a scalar subquery operand are not the operand's own and
/// are not tested.
fn references_only_logs_columns(operands: [&Expr; 2], schema: &DFSchema) -> bool {
    let mut columns = operands.into_iter().flat_map(Expr::column_refs).peekable();
    if columns.peek().is_none() {
        return false;
    }
    columns.all(|column| {
        matches!(
            schema.qualified_field_from_column(column),
            Ok((Some(qualifier), _)) if qualifier.table() == LOGS_TABLE
        )
    })
}

/// Whether either operand's own expression tree contains an outer reference.
/// A scalar subquery operand's plan is not entered. A walk error answers
/// true, which leaves the `LIKE` unrewritten.
fn references_outer_columns(operands: [&Expr; 2]) -> bool {
    operands.into_iter().any(|operand| {
        operand
            .exists(|e| Ok(matches!(e, Expr::OuterReferenceColumn(..))))
            .unwrap_or(true)
    })
}

impl FunctionRewrite for LikeToUdf {
    fn name(&self) -> &str {
        "ravel_logs_like_to_udf"
    }

    fn rewrite(
        &self,
        expr: Expr,
        schema: &DFSchema,
        _config: &ConfigOptions,
    ) -> DFResult<Transformed<Expr>> {
        if let Expr::Like(Like {
            negated,
            expr: inner,
            pattern,
            escape_char,
            case_insensitive: false,
        }) = &expr
        {
            if self.scope == LikeScope::LogsColumnsOnly
                && !(references_only_logs_columns([inner, pattern], schema)
                    && !references_outer_columns([inner, pattern]))
            {
                return Ok(Transformed::no(expr));
            }
            let udf = Arc::new(ScalarUDF::new_from_impl(LikeUdf::new(
                *negated,
                *escape_char,
            )));
            let call = Expr::ScalarFunction(ScalarFunction::new_udf(
                udf,
                vec![(**inner).clone(), (**pattern).clone()],
            ));
            return Ok(Transformed::yes(call));
        }
        Ok(Transformed::no(expr))
    }
}

/// A `col LIKE '%literal%'` or `col NOT LIKE '%literal%'` predicate whose
/// match is a plain byte-substring test for `needle`, the shape the logs scan
/// pushes as a [`ravel_logseg::Predicate::Contains`] arm (ADR-2773,
/// contains-arm amendment). Whether `column` is a declared `Str` column is the
/// caller's question ([`crate::logs_pushdown`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PushableContains<'a> {
    /// The `LIKE`'s first operand, unresolved.
    pub column: &'a Expr,
    /// The literal between the two `%`s, never empty.
    pub needle: String,
    /// `true` for `NOT LIKE`.
    pub negated: bool,
}

/// The [`PushableContains`] `expr` denotes, if any. Two shapes are read: a
/// raw `Expr::Like`, and the [`LIKE_UDF`] call [`LikeToUdf`] rewrites one into
/// (the shape a session registering `logs` hands the provider). Either must be
/// case-sensitive, carry no `ESCAPE` clause, and take a string literal pattern.
///
/// The pattern must classify as `%literal%` with a non-empty literal. Every
/// exclusion the amendment lists answers `None`: a `_` anywhere, an escape
/// character anywhere (an escaped `%` or `_`, or any other escape sequence),
/// an `ESCAPE` clause, a `%` anywhere but the two ends (`'a%b'`), an anchored
/// pattern (`'abc%'`, `'%abc'`), `ILIKE`, and a pattern that is not a literal.
/// `'%%'` and `''` answer `None` too: the first matches every non-NULL value
/// and the second only the empty string, neither a substring test. A `LIKE`
/// that is not a top-level conjunct never reaches here; the caller only
/// passes conjuncts.
pub(crate) fn pushable_contains(expr: &Expr) -> Option<PushableContains<'_>> {
    let (column, pattern, negated) = match expr {
        Expr::Like(Like {
            negated,
            expr: inner,
            pattern,
            escape_char: None,
            case_insensitive: false,
        }) => (&**inner, &**pattern, *negated),
        Expr::ScalarFunction(sf) if sf.func.name() == LIKE_UDF => {
            let udf = sf.func.inner().downcast_ref::<LikeUdf>()?;
            if udf.escape_char.is_some() {
                return None;
            }
            let [inner, pattern] = sf.args.as_slice() else {
                return None;
            };
            (inner, pattern, udf.negated)
        }
        _ => return None,
    };
    let Expr::Literal(
        ScalarValue::Utf8(Some(pattern))
        | ScalarValue::LargeUtf8(Some(pattern))
        | ScalarValue::Utf8View(Some(pattern)),
        _,
    ) = pattern
    else {
        return None;
    };
    if pattern.contains(['_', DEFAULT_ESCAPE]) {
        return None;
    }
    match LikeMatcher::compile(pattern.as_str(), DEFAULT_ESCAPE).kind {
        MatchKind::Substring(needle) if !needle.is_empty() => Some(PushableContains {
            column,
            needle,
            negated,
        }),
        _ => None,
    }
}

/// A `LIKE` or `ILIKE` against a non-NULL string literal, as the logs
/// reader's body match evaluates it (ADR-5086 decision 4). Whether `column`
/// is `body` is the caller's question ([`crate::logs_pushdown`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PushableLike<'a> {
    /// The `LIKE`'s first operand, unresolved.
    pub column: &'a Expr,
    pub pattern: String,
    /// The escape character the evaluator uses.
    pub escape: char,
    /// `true` for `ILIKE`.
    pub case_insensitive: bool,
    /// `true` for `NOT LIKE` / `NOT ILIKE`.
    pub negated: bool,
}

/// The [`PushableLike`] `expr` denotes, if any: a [`LIKE_UDF`] call, with
/// its own escape character, or a raw `Expr::Like` (`ILIKE` included) with
/// no `ESCAPE` clause or a backslash one, the only escape DataFusion's
/// built-in plans. The pattern must be a non-NULL string literal.
pub(crate) fn pushable_like(expr: &Expr) -> Option<PushableLike<'_>> {
    let (column, pattern, escape, case_insensitive, negated) = match expr {
        Expr::Like(Like {
            negated,
            expr: inner,
            pattern,
            escape_char: None | Some(DEFAULT_ESCAPE),
            case_insensitive,
        }) => (
            &**inner,
            &**pattern,
            DEFAULT_ESCAPE,
            *case_insensitive,
            *negated,
        ),
        Expr::ScalarFunction(sf) if sf.func.name() == LIKE_UDF => {
            let udf = sf.func.inner().downcast_ref::<LikeUdf>()?;
            let [inner, pattern] = sf.args.as_slice() else {
                return None;
            };
            (
                inner,
                pattern,
                udf.escape_char.unwrap_or(DEFAULT_ESCAPE),
                false,
                udf.negated,
            )
        }
        _ => return None,
    };
    let Expr::Literal(
        ScalarValue::Utf8(Some(pattern))
        | ScalarValue::LargeUtf8(Some(pattern))
        | ScalarValue::Utf8View(Some(pattern)),
        _,
    ) = pattern
    else {
        return None;
    };
    Some(PushableLike {
        column,
        pattern: pattern.clone(),
        escape,
        case_insensitive,
        negated,
    })
}

/// Evaluate `text LIKE pattern` (or `NOT LIKE`) over `args`. After coercion the
/// text is `Utf8` (a `StringArray`) or `Dictionary(Int32, Utf8)`, and the
/// pattern is `Utf8` (scalar or, rarely, an array).
pub(crate) fn like_impl(
    args: &[ColumnarValue],
    negated: bool,
    escape_char: Option<char>,
) -> DFResult<ColumnarValue> {
    if args.len() != 2 {
        return Err(DataFusionError::Execution(format!(
            "like() expects 2 arguments, got {}",
            args.len()
        )));
    }
    let escape = escape_char.unwrap_or(DEFAULT_ESCAPE);
    let text: ArrayRef = match &args[0] {
        ColumnarValue::Array(a) => Arc::clone(a),
        ColumnarValue::Scalar(s) => s.to_array()?,
    };

    match &args[1] {
        // The common case: a constant pattern, compiled once. This is where the
        // dictionary fast path lives.
        ColumnarValue::Scalar(sv) => {
            let pattern = scalar_utf8_opt(sv, "like() pattern")?;
            let matcher = pattern.as_deref().map(|p| LikeMatcher::compile(p, escape));
            eval_constant_pattern(&text, matcher.as_ref(), negated)
        }
        // A per-row (non-constant) pattern: rare, and never a dictionary fast
        // path. Hydrate the text to plain `Utf8` and match row by row.
        ColumnarValue::Array(patterns) => {
            let patterns = patterns
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("like() pattern column must be Utf8".into())
                })?;
            eval_array_pattern(&text, patterns, escape, negated)
        }
    }
}

/// Apply `negated` to a per-row match, preserving SQL NULL (`NOT NULL` is NULL).
#[inline]
fn apply_negation(matched: Option<bool>, negated: bool) -> Option<bool> {
    matched.map(|m| m != negated)
}

/// Match a constant `matcher` (or a NULL pattern, `None`) against every cell of
/// `text`. `text` is either a `StringArray` (row-wise path) or a
/// `Dictionary(Int32, Utf8)` (dictionary path: match once per distinct value).
fn eval_constant_pattern(
    text: &ArrayRef,
    matcher: Option<&LikeMatcher>,
    negated: bool,
) -> DFResult<ColumnarValue> {
    // A NULL pattern makes every comparison NULL (`x LIKE NULL` is NULL), which
    // NOT LIKE does not flip.
    let Some(matcher) = matcher else {
        let out = BooleanArray::from(vec![None; text.len()]);
        return Ok(ColumnarValue::Array(Arc::new(out)));
    };

    if let Some(strings) = text.as_any().downcast_ref::<StringArray>() {
        let out: BooleanArray = (0..strings.len())
            .map(|i| {
                let m = if strings.is_null(i) {
                    None
                } else {
                    Some(matcher.matches(strings.value(i)))
                };
                apply_negation(m, negated)
            })
            .collect();
        return Ok(ColumnarValue::Array(Arc::new(out)));
    }

    if let Some(dict) = text.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
        let values = dict
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Execution("like() dictionary column must have Utf8 values".into())
            })?;
        // Match once per distinct value; a NULL value stays NULL.
        let per_value: Vec<Option<bool>> = (0..values.len())
            .map(|k| {
                if values.is_null(k) {
                    None
                } else {
                    Some(matcher.matches(values.value(k)))
                }
            })
            .collect();
        let keys = dict.keys();
        let mut out: Vec<Option<bool>> = Vec::with_capacity(dict.len());
        for i in 0..dict.len() {
            if dict.is_null(i) {
                out.push(None);
                continue;
            }
            // A key that resolves to no value is a corrupt column, not a
            // non-match; error rather than serve a wrong answer on a read path
            // (mirrors `has_word_impl` and `output.rs`'s `resolve_key`).
            let key = keys.value(i);
            let idx = usize::try_from(key).map_err(|_| {
                DataFusionError::Execution(format!("like() negative dictionary key {key}"))
            })?;
            let matched = *per_value.get(idx).ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "like() dictionary key {idx} out of range for {} values",
                    per_value.len()
                ))
            })?;
            out.push(apply_negation(matched, negated));
        }
        return Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(out))));
    }

    Err(DataFusionError::Execution(
        "like() first argument must be a Utf8 or Dictionary(Int32, Utf8) column".into(),
    ))
}

/// Match a per-row `patterns` array against `text`, compiling the matcher for
/// each row. The text is hydrated to plain `Utf8` first: a per-row pattern is
/// rare and never worth a dictionary fast path.
fn eval_array_pattern(
    text: &ArrayRef,
    patterns: &StringArray,
    escape: char,
    negated: bool,
) -> DFResult<ColumnarValue> {
    let hydrated: ArrayRef = if text.data_type() == &DataType::Utf8 {
        Arc::clone(text)
    } else {
        cast(text, &DataType::Utf8)?
    };
    let strings = hydrated
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            DataFusionError::Execution("like() first argument must be castable to Utf8".into())
        })?;
    let rows = strings.len();
    let out: BooleanArray = (0..rows)
        .map(|i| {
            let m = if strings.is_null(i) || patterns.is_null(i) {
                None
            } else {
                let matcher = LikeMatcher::compile(patterns.value(i), escape);
                Some(matcher.matches(strings.value(i)))
            };
            apply_negation(m, negated)
        })
        .collect();
    Ok(ColumnarValue::Array(Arc::new(out)))
}

/// A non-null `Utf8`/`LargeUtf8`/`Utf8View` scalar as an owned string, or `None`
/// for the corresponding NULL scalar. After coercion the pattern is `Utf8`; the
/// other string types are accepted defensively.
fn scalar_utf8_opt(sv: &ScalarValue, what: &str) -> DFResult<Option<String>> {
    match sv {
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
            Ok(v.clone())
        }
        _ => Err(DataFusionError::Execution(format!(
            "{what} must be a Utf8 literal"
        ))),
    }
}

/// One element of a compiled `LIKE` pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Elem {
    /// `%`: matches any sequence of zero or more characters.
    Any,
    /// `_`: matches exactly one character.
    Single,
    /// A literal character (an escaped `%`/`_`/escape, or an ordinary char).
    Lit(char),
}

/// The dispatch shape of a compiled `LIKE` pattern. All but [`MatchKind::General`]
/// are degenerate shapes that reduce to a byte-level `str` operation over a
/// resolved literal (`str::contains`/`starts_with`/`ends_with`/`==`, each of
/// which handles UTF-8 boundaries correctly because both needle and haystack are
/// valid `&str`). ClickBench's string filters are all `%literal%`
/// ([`MatchKind::Substring`]), whose byte-level `str::contains` is O(n+m) rather
/// than the general walk's character-wise backtracking.
///
/// Classification reads the compiled [`Elem`] vector, not the raw pattern text,
/// so escapes are already resolved: in `%\%foo\%%` the literal is `%foo%` and the
/// needle itself contains `%`. Any [`Elem::Single`] (`_` counts characters, not
/// bytes) or any [`Elem::Any`] between two literals (a real gap the shortcuts
/// cannot express) forces [`MatchKind::General`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum MatchKind {
    /// `_` present, or `%` not only at the ends: walk the [`Elem`] vector.
    General,
    /// No wildcard at all: `text == literal`.
    Exact(String),
    /// `literal%`: `text.starts_with(literal)`.
    Prefix(String),
    /// `%literal`: `text.ends_with(literal)`.
    Suffix(String),
    /// `%literal%`: `text.contains(literal)` (i.e. `str::find(literal).is_some()`).
    Substring(String),
}

/// Classify a compiled [`Elem`] vector into a [`MatchKind`]. Reads the resolved
/// elements, so escaped wildcards are already ordinary [`Elem::Lit`] here.
fn classify(elems: &[Elem]) -> MatchKind {
    // `_` counts a character, not a byte, so no byte/`str`-level shortcut is
    // valid when one is present anywhere in the pattern.
    if elems.iter().any(|e| matches!(e, Elem::Single)) {
        return MatchKind::General;
    }
    // With no `_`, the pattern is a run of `%` and literals. Locate the literal
    // core: everything from the first literal to the last.
    let Some(first_lit) = elems.iter().position(|e| matches!(e, Elem::Lit(_))) else {
        // No literals at all: the empty pattern (`''`) matches only the empty
        // string; a run of `%` (`%`, `%%`) matches every string, which an empty
        // substring needle expresses (`str::contains("")` is always true).
        return if elems.is_empty() {
            MatchKind::Exact(String::new())
        } else {
            MatchKind::Substring(String::new())
        };
    };
    let Some(last_lit) = elems.iter().rposition(|e| matches!(e, Elem::Lit(_))) else {
        return MatchKind::General;
    };
    // The core must be one contiguous literal run: a `%` between two literals
    // (e.g. `a%b`) is a gap the substring shortcuts cannot express.
    if elems[first_lit..=last_lit]
        .iter()
        .any(|e| matches!(e, Elem::Any))
    {
        return MatchKind::General;
    }
    let literal: String = elems[first_lit..=last_lit]
        .iter()
        .filter_map(|e| match e {
            Elem::Lit(c) => Some(*c),
            _ => None,
        })
        .collect();
    let leading = first_lit > 0; // at least one `%` before the core
    let trailing = last_lit + 1 < elems.len(); // at least one `%` after the core
    match (leading, trailing) {
        (true, true) => MatchKind::Substring(literal),
        (true, false) => MatchKind::Suffix(literal),
        (false, true) => MatchKind::Prefix(literal),
        (false, false) => MatchKind::Exact(literal),
    }
}

/// A `LIKE` pattern compiled into a sequence of [`Elem`]s, matched
/// character-wise (Unicode scalar values, not bytes) and case-sensitively. A
/// `kind` computed once at compile time dispatches the degenerate shapes to a
/// byte-level `str` operation and everything else to the [`Elem`] walk.
#[derive(Debug)]
struct LikeMatcher {
    elems: Vec<Elem>,
    /// Precomputed dispatch shape; built once per compile, never per row.
    kind: MatchKind,
}

impl LikeMatcher {
    /// Compile `pattern` with `escape` as the escape character. An escape
    /// followed by any character makes that character a literal; a trailing
    /// escape with nothing after it is itself literal.
    fn compile(pattern: &str, escape: char) -> Self {
        let mut elems = Vec::new();
        let mut chars = pattern.chars();
        while let Some(c) = chars.next() {
            if c == escape {
                match chars.next() {
                    Some(n) => elems.push(Elem::Lit(n)),
                    None => elems.push(Elem::Lit(escape)),
                }
            } else if c == '%' {
                elems.push(Elem::Any);
            } else if c == '_' {
                elems.push(Elem::Single);
            } else {
                elems.push(Elem::Lit(c));
            }
        }
        let kind = classify(&elems);
        LikeMatcher { elems, kind }
    }

    /// Whether `text` matches the whole pattern. Dispatches on the precomputed
    /// [`MatchKind`]: a degenerate shape reduces to one `str` operation over the
    /// resolved literal, everything else falls to [`LikeMatcher::matches_general`].
    fn matches(&self, text: &str) -> bool {
        match &self.kind {
            MatchKind::General => self.matches_general(text),
            MatchKind::Exact(s) => text == s,
            MatchKind::Prefix(s) => text.starts_with(s.as_str()),
            MatchKind::Suffix(s) => text.ends_with(s.as_str()),
            MatchKind::Substring(s) => text.contains(s.as_str()),
        }
    }

    /// The general character-wise wildcard match. Classic two-pointer match with
    /// backtracking to the last `%`, over character slices so multi-byte
    /// characters count as one for `_`. This is the correct answer for every
    /// pattern; [`LikeMatcher::matches`] only shortcuts the shapes that provably
    /// agree with it.
    fn matches_general(&self, text: &str) -> bool {
        let text: Vec<char> = text.chars().collect();
        let elems = &self.elems;
        let (n, m) = (text.len(), elems.len());
        let mut i = 0usize; // index into text
        let mut j = 0usize; // index into elems
        let mut star_j: Option<usize> = None;
        let mut star_i = 0usize;

        while i < n {
            if j < m {
                match elems[j] {
                    Elem::Single => {
                        i += 1;
                        j += 1;
                        continue;
                    }
                    Elem::Lit(c) => {
                        if text[i] == c {
                            i += 1;
                            j += 1;
                            continue;
                        }
                    }
                    Elem::Any => {
                        star_j = Some(j);
                        star_i = i;
                        j += 1;
                        continue;
                    }
                }
            }
            // A mismatch (or the pattern ran out before the text did): stretch
            // the most recent `%` by one more character, if there was one.
            match star_j {
                Some(sj) => {
                    j = sj + 1;
                    star_i += 1;
                    i = star_i;
                }
                None => return false,
            }
        }
        // The text is consumed; the match succeeds iff every remaining pattern
        // element is a `%` (which can match the empty tail).
        while j < m && elems[j] == Elem::Any {
            j += 1;
        }
        j == m
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn matches(pattern: &str, text: &str) -> bool {
        LikeMatcher::compile(pattern, DEFAULT_ESCAPE).matches(text)
    }

    #[test]
    fn literal_and_substring_patterns() {
        assert!(matches("abc", "abc"));
        assert!(!matches("abc", "abcd"));
        assert!(matches("%abc%", "xxabcyy"));
        assert!(matches("%google%", "http://google.com/"));
        assert!(!matches("%google%", "http://example.com/"));
        // Bare `%` matches anything, including the empty string.
        assert!(matches("%", ""));
        assert!(matches("%", "anything"));
        // Empty pattern matches only the empty string.
        assert!(matches("", ""));
        assert!(!matches("", "x"));
    }

    /// The needle is the literal between the `%`s, character for character;
    /// repeated end `%`s and every string literal type are accepted, and a
    /// non-literal pattern is not.
    #[test]
    fn pushable_contains_reads_the_needle() {
        use datafusion::prelude::{col, lit};

        let raw = |pattern: Expr, negated| {
            Expr::Like(Like {
                negated,
                expr: Box::new(col("region")),
                pattern: Box::new(pattern),
                escape_char: None,
                case_insensitive: false,
            })
        };
        let e = raw(lit("%%é-ü%%"), true);
        let got = pushable_contains(&e).expect("pushable");
        assert_eq!(
            (got.column, got.needle.as_str(), got.negated),
            (&col("region"), "é-ü", true)
        );
        for pattern in [
            lit(ScalarValue::LargeUtf8(Some("%x%".into()))),
            lit(ScalarValue::Utf8View(Some("%x%".into()))),
        ] {
            let e = raw(pattern, false);
            assert_eq!(pushable_contains(&e).map(|p| p.needle), Some("x".into()));
        }
        assert_eq!(pushable_contains(&raw(col("other"), false)), None);
        assert_eq!(
            pushable_contains(&raw(lit(ScalarValue::Utf8(None)), false)),
            None
        );
    }

    /// The scoped rewrite resolves an unqualified column through the schema
    /// and leaves an unresolvable one (ambiguous or unknown) unrewritten
    /// rather than returning an error.
    #[test]
    fn scoped_rewrite_resolves_unqualified_columns_and_never_errs() {
        use datafusion::arrow::datatypes::{Field, Schema};
        use datafusion::common::{Column, TableReference};

        let relation = |name: &str, fields: &[&str]| {
            DFSchema::try_from_qualified_schema(
                name,
                &Schema::new(
                    fields
                        .iter()
                        .map(|f| Field::new(*f, DataType::Utf8, false))
                        .collect::<Vec<_>>(),
                ),
            )
            .unwrap()
        };
        let mut schema = relation(LOGS_TABLE, &["body", "shared"]);
        schema.merge(&relation("samples", &["metric", "shared"]));
        let like = |column: Column| {
            Expr::Like(Like {
                negated: false,
                expr: Box::new(Expr::Column(column)),
                pattern: Box::new(Expr::Literal(ScalarValue::from("%x%"), None)),
                escape_char: None,
                case_insensitive: false,
            })
        };
        let rewritten = |scope: LikeScope, column: Column| {
            LikeToUdf::new(scope)
                .rewrite(like(column), &schema, &ConfigOptions::default())
                .expect("the rewrite never errs")
                .transformed
        };
        let scoped = LikeScope::LogsColumnsOnly;
        assert!(rewritten(scoped, Column::from_name("body")));
        assert!(rewritten(
            scoped,
            Column::new(Some(TableReference::bare(LOGS_TABLE)), "body")
        ));
        assert!(!rewritten(scoped, Column::from_name("metric")));
        assert!(!rewritten(scoped, Column::from_name("shared")), "ambiguous");
        assert!(!rewritten(scoped, Column::from_name("missing")), "unknown");
        assert!(!rewritten(
            scoped,
            Column::new(Some(TableReference::bare("l")), "body")
        ));
        assert!(rewritten(LikeScope::Every, Column::from_name("metric")));
    }

    #[test]
    fn an_outer_reference_operand_is_not_rewritten() {
        use datafusion::arrow::datatypes::{Field, Schema};
        use datafusion::common::{Column, TableReference};

        let schema = DFSchema::try_from_qualified_schema(
            LOGS_TABLE,
            &Schema::new(vec![Field::new("body", DataType::Utf8, false)]),
        )
        .unwrap();
        let logs_body = Expr::Column(Column::new(Some(TableReference::bare(LOGS_TABLE)), "body"));
        let outer = Expr::OuterReferenceColumn(
            Arc::new(Field::new("name", DataType::Utf8, false)),
            Column::new(Some(TableReference::bare("s")), "name"),
        );
        let rewrite = |expr: Expr| {
            LikeToUdf::new(LikeScope::LogsColumnsOnly)
                .rewrite(
                    Expr::Like(Like {
                        negated: false,
                        expr: Box::new(expr),
                        pattern: Box::new(logs_body.clone()),
                        escape_char: None,
                        case_insensitive: false,
                    }),
                    &schema,
                    &ConfigOptions::default(),
                )
                .expect("the rewrite never errs")
                .transformed
        };
        assert!(rewrite(logs_body.clone()), "the control is rewritten");
        assert!(!rewrite(outer), "an outer reference operand stays built-in");
    }

    #[test]
    fn like_is_case_sensitive() {
        // The load-bearing property for ClickBench Q23, which pairs
        // `Title LIKE '%Google%'` with `URL NOT LIKE '%.google.%'`.
        assert!(matches("%Google%", "The Google Homepage"));
        assert!(!matches("%Google%", "the google homepage"));
        assert!(matches("%.google.%", "www.google.com"));
        assert!(!matches("%.Google.%", "www.google.com"));
    }

    #[test]
    fn underscore_matches_exactly_one_character() {
        assert!(matches("a_c", "abc"));
        assert!(!matches("a_c", "ac"));
        assert!(!matches("a_c", "abbc"));
        // One multi-byte character is one `_`, not one per byte.
        assert!(matches("a_c", "aéc"));
    }

    #[test]
    fn escaped_wildcards_are_literal() {
        // `\%` is a literal percent, so this matches only a real `%`.
        assert!(matches("100\\%", "100%"));
        assert!(!matches("100\\%", "1000"));
        // `%\%foo\%%` looks for the literal substring `%foo%`.
        assert!(matches("%\\%foo\\%%", "bar %foo% baz"));
        assert!(!matches("%\\%foo\\%%", "bar foo baz"));
        // `\_` is a literal underscore.
        assert!(matches("a\\_c", "a_c"));
        assert!(!matches("a\\_c", "abc"));
    }

    #[test]
    fn adjacent_and_trailing_wildcards() {
        assert!(matches("%%abc%%", "zzabczz"));
        assert!(matches("abc%", "abcdef"));
        assert!(matches("%abc", "defabc"));
        assert!(matches("a%b%c", "axxbyyc"));
        assert!(!matches("a%b%c", "axxbyy"));
    }

    /// Assert the compiled shape so the differential is anchored to the arm it
    /// is meant to exercise (a refactor that quietly routed everything through
    /// `General` would still pass the differential but prove nothing).
    #[test]
    fn compile_classifies_the_degenerate_shapes() {
        let k = |p: &str| LikeMatcher::compile(p, DEFAULT_ESCAPE).kind;
        assert_eq!(k("%google%"), MatchKind::Substring("google".into()));
        assert_eq!(k("abc%"), MatchKind::Prefix("abc".into()));
        assert_eq!(k("%abc"), MatchKind::Suffix("abc".into()));
        assert_eq!(k("abc"), MatchKind::Exact("abc".into()));
        // Escapes resolved before classifying: the needle itself holds `%`.
        assert_eq!(k("%\\%foo\\%%"), MatchKind::Substring("%foo%".into()));
        assert_eq!(k("\\_abc"), MatchKind::Exact("_abc".into()));
        // `%%` / `%` are an empty substring needle (match every string); `''`
        // is an exact empty needle (match only "").
        assert_eq!(k("%%"), MatchKind::Substring(String::new()));
        assert_eq!(k("%"), MatchKind::Substring(String::new()));
        assert_eq!(k(""), MatchKind::Exact(String::new()));
        // Any `_`, or a `%` between literals, stays on the general walk.
        assert_eq!(k("%_foo%"), MatchKind::General);
        assert_eq!(k("%foo_%"), MatchKind::General);
        assert_eq!(k("a_c"), MatchKind::General);
        assert_eq!(k("a%b%c"), MatchKind::General);
        assert_eq!(k("a%b"), MatchKind::General);
    }

    /// The differential corpus: pairs biased toward the shapes that break naive
    /// substring specializations. The table is enumerated; the proptest below
    /// adds generated fill over the same alphabet.
    fn differential_corpus() -> Vec<(&'static str, &'static str)> {
        let patterns = [
            // Degenerate shapes.
            "%google%",
            "google%",
            "%google",
            "google",
            // Empty needles / empty pattern.
            "%%",
            "%",
            "",
            // Escaped wildcards: the needle contains `%`/`_`.
            "%\\%foo\\%%",
            "\\%foo\\%",
            "\\_abc",
            "abc\\", // trailing lone escape -> literal backslash
            "100\\%",
            // `_` adjacent to `%` (forces the general path).
            "%_foo%",
            "%foo_%",
            "_google",
            "google_",
            "a_c",
            // `%` between literals (general path).
            "a%b%c",
            "a%b",
            // Multi-byte literals.
            "%é%",
            "café%",
            "%café",
            "%naïve%",
            // A repeated-first-character needle (O(n+m) vs naive O(nm)).
            "%aaab%",
            "aaab%",
            "%aaab",
        ];
        let haystacks = [
            "",
            "google",
            "http://google.com/",
            "http://example.com/",
            "foobar",
            "barfoo",
            "%foo%",
            "bar %foo% baz",
            "_abc",
            "xabc",
            "100%",
            "1000",
            "café",
            "cafe",
            "naïve",
            "naive",
            "é",
            // Repeats of a needle's first byte: separates O(n+m) from O(nm).
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaab",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "aaabaaabaaab",
            // Needle only at the very end / very start.
            "zzzzzgoogle",
            "googlezzzzz",
        ];
        let mut corpus = Vec::new();
        for p in patterns {
            for h in haystacks {
                corpus.push((p, h));
            }
        }
        corpus
    }

    /// ACCEPTANCE (#518): for every (pattern, haystack) pair the specialized
    /// dispatch [`LikeMatcher::matches`] and the general [`Elem`] walk
    /// [`LikeMatcher::matches_general`] must return the identical boolean. A
    /// specialization that changed any answer would surface here as a named
    /// disagreement.
    #[test]
    fn specialized_shapes_agree_with_the_general_walk() {
        for (pattern, haystack) in differential_corpus() {
            let m = LikeMatcher::compile(pattern, DEFAULT_ESCAPE);
            let specialized = m.matches(haystack);
            let general = m.matches_general(haystack);
            assert_eq!(
                specialized, general,
                "disagreement for pattern {pattern:?} haystack {haystack:?} \
                 (kind {:?}): specialized={specialized} general={general}",
                m.kind
            );
        }
    }

    proptest! {
        /// Generated fill for the differential over an alphabet dense in
        /// wildcards, the escape char, and a multi-byte character, so escapes,
        /// `_`/`%` adjacency, and UTF-8 boundaries all recur.
        #[test]
        fn prop_specialized_agrees_with_general_walk(
            pattern in "[a-c%_\\\\é]{0,8}",
            haystack in "[a-c é]{0,10}",
        ) {
            let m = LikeMatcher::compile(&pattern, DEFAULT_ESCAPE);
            prop_assert_eq!(
                m.matches(&haystack),
                m.matches_general(&haystack),
                "pattern {:?} haystack {:?} kind {:?}",
                pattern, haystack, m.kind
            );
        }
    }

    /// Prove the differential has teeth: a deliberately mis-routed `%literal`
    /// (sent to `starts_with` instead of `ends_with`) disagrees with the general
    /// walk on a concrete corpus pair, so the acceptance test above would fail
    /// and name it. This keeps the mutation demonstration in the tree without
    /// leaving the production dispatch mis-wired.
    #[test]
    fn misrouting_a_suffix_is_caught_by_the_differential() {
        // `%foo` is a Suffix needle; route it (wrongly) through starts_with.
        let m = LikeMatcher::compile("%foo", DEFAULT_ESCAPE);
        let MatchKind::Suffix(needle) = &m.kind else {
            panic!("expected Suffix kind, got {:?}", m.kind);
        };
        let haystack = "foobar"; // starts with foo, does not end with foo
        let misrouted = haystack.starts_with(needle.as_str());
        let general = m.matches_general(haystack);
        // The mutation flips the answer, which is exactly what the differential
        // detects and reports.
        assert!(misrouted);
        assert!(!general);
        assert_ne!(misrouted, general);
    }
}
