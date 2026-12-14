//! `regexp_like(str, regexp[, flags])`, registered in place of DataFusion's
//! built-in so a pattern is compiled once per SQL session instead of once per
//! record batch, for up to 64 distinct (pattern, flags) keys (ADR-5086
//! decision 1, issue #5095).
//!
//! DataFusion 55.2's built-in, and the `~` / `~*` operators its `simplify`
//! rewrites a two-argument or `'i'`-flagged call into, compile a scalar pattern
//! through arrow-string's `regexp_is_match_scalar` on every invocation, and an
//! invocation is one record batch. [`RegexpLikeUdf`] keeps compiled regexes in
//! a cache owned by the UDF instance, keyed by the pattern with its flags
//! embedded, which is the exact string the built-in compiles
//! (`tests::flags_are_part_of_the_cache_key`). `build_session_inner`, behind
//! both session builders, registers one instance per session, so the cache
//! lives as long as the session: a statement that rebuilds its session (a
//! bucket retry) compiles again, and a 65th distinct key clears the cache
//! (`tests::cache_is_bounded`). Every batch matches through the one cached
//! `Arc<Regex>`, whose internal search-cache pool is shared across threads, so
//! the lazy DFA stays warm across batches
//! (`tests::cached_regex_is_shared_across_batches`).
//!
//! Evaluation is a port of the built-in's: the same argument shapes, the same
//! flag embedding (`(?flags)pattern`), the same refusal of the `g` flag, the
//! same null handling (a NULL value or pattern gives NULL, a NULL flags
//! argument means no flags) and the same "empty pattern matches everything"
//! rule. A pattern that does not compile is an error in both, at the same
//! point (plan time or run time); the text is the built-in function's, which
//! differs from the built-in's regex operator path for a pattern the parser
//! accepts and `Regex::new` rejects, such as one over the size limit. Arguments
//! that are not `Utf8`, `LargeUtf8` or `Utf8View` are passed to the built-in.
//!
//! Planning follows the built-in too: where the built-in's `simplify` rewrites
//! the call into a regex operator, [`RegexpLikeUdf`] runs DataFusion's
//! simplifier over that operator form, and takes the result when the
//! simplifier lowers it to something other than a regex operator (`LIKE`,
//! `=`, `IS NOT NULL`, a constant), or returns the simplifier's error for an
//! invalid pattern (`session::tests::regexp_like_matches_builtin_and_compiles_once::lowerable_literal_patterns_still_lower`).
//! A call that would stay a regex operator stays this UDF.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, BooleanBufferBuilder};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::error::ArrowError;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Documentation, Expr, Operator, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, binary_expr, cast,
};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::scalar::ScalarValue;
use regex::Regex;

/// Distinct compiled patterns one instance keeps; the cache is cleared when an
/// insert would exceed it (`tests::cache_is_bounded`).
const CACHE_CAPACITY: usize = 64;

const GLOBAL_FLAG_REFUSED: &str = "regexp_like() does not support the \"global\" option";

/// Build the `regexp_like` scalar UDF.
pub(crate) fn regexp_like_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(RegexpLikeUdf::new())
}

pub(crate) struct RegexpLikeUdf {
    /// DataFusion's own `regexp_like`: the source of the signature, the return
    /// type and the documentation, and the evaluator for non-string arguments.
    builtin: Arc<ScalarUDF>,
    /// Keyed by the pattern with its flags embedded, as the built-in compiles it.
    cache: Mutex<HashMap<String, Arc<Regex>>>,
    compiles: AtomicUsize,
    invocations: AtomicUsize,
    /// Address of every regex a match ran through, to pin that batches share
    /// the cached instance.
    #[cfg(test)]
    used: Mutex<Vec<usize>>,
}

impl RegexpLikeUdf {
    fn new() -> Self {
        RegexpLikeUdf {
            builtin: datafusion::functions::regex::regexp_like(),
            cache: Mutex::new(HashMap::new()),
            compiles: AtomicUsize::new(0),
            invocations: AtomicUsize::new(0),
            #[cfg(test)]
            used: Mutex::new(Vec::new()),
        }
    }

    #[cfg(test)]
    fn note_use(&self, re: &Regex) {
        self.used
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(std::ptr::from_ref(re).addr());
    }

    #[cfg(not(test))]
    fn note_use(&self, _re: &Regex) {}

    /// The cached regex for `pattern` (flags already embedded), compiling it on
    /// a miss. A pattern that does not compile returns the compile error's
    /// message and caches nothing.
    fn compiled(&self, pattern: &str) -> Result<Arc<Regex>, String> {
        let mut cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(hit) = cache.get(pattern) {
            return Ok(Arc::clone(hit));
        }
        self.compiles.fetch_add(1, Ordering::Relaxed);
        let re = Regex::new(pattern)
            .map_err(|err| format!("Regular expression did not compile: {err:?}"))?;
        if cache.len() >= CACHE_CAPACITY {
            cache.clear();
        }
        let re = Arc::new(re);
        cache.insert(pattern.to_owned(), Arc::clone(&re));
        Ok(re)
    }

    #[cfg(test)]
    pub(crate) fn compile_count(&self) -> usize {
        self.compiles.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn invocation_count(&self) -> usize {
        self.invocations.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn used_addresses(&self) -> Vec<usize> {
        self.used
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Address of the cached regex for `pattern` (flags embedded).
    #[cfg(test)]
    fn cached_address(&self, pattern: &str) -> Option<usize> {
        self.cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(pattern)
            .map(|re| Arc::as_ptr(re).addr())
    }

    #[cfg(test)]
    fn cache_len(&self) -> usize {
        self.cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

impl fmt::Debug for RegexpLikeUdf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegexpLikeUdf").finish_non_exhaustive()
    }
}

// The cache and counters are evaluation state, not part of the function's
// identity: every instance computes the same function.
impl PartialEq for RegexpLikeUdf {
    fn eq(&self, other: &Self) -> bool {
        self.builtin == other.builtin
    }
}

impl Eq for RegexpLikeUdf {}

impl Hash for RegexpLikeUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.builtin.hash(state);
    }
}

impl ScalarUDFImpl for RegexpLikeUdf {
    fn name(&self) -> &str {
        self.builtin.name()
    }

    fn signature(&self) -> &Signature {
        self.builtin.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        self.builtin.inner().return_type(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        self.invocations.fetch_add(1, Ordering::Relaxed);
        if !matches!(args.args.len(), 2 | 3)
            || !args.args.iter().all(|arg| is_string_type(&arg.data_type()))
        {
            return self.builtin.invoke_with_args(args);
        }
        let flags = args.args.get(2);
        match (&args.args[0], &args.args[1], flags) {
            (
                ColumnarValue::Scalar(value),
                ColumnarValue::Scalar(pattern),
                None | Some(ColumnarValue::Scalar(_)),
            ) => {
                let flags = scalar_flags(flags);
                self.match_scalar(scalar_str(value), scalar_str(pattern), flags)
            }
            (
                ColumnarValue::Array(values),
                ColumnarValue::Scalar(pattern),
                None | Some(ColumnarValue::Scalar(_)),
            ) => {
                let flags = scalar_flags(flags);
                if flags.is_some_and(|flags| flags.contains('g')) {
                    return Err(DataFusionError::Plan(GLOBAL_FLAG_REFUSED.to_owned()));
                }
                self.match_array_scalar(values, scalar_str(pattern), flags)
                    .map(ColumnarValue::Array)
            }
            _ => {
                let arrays = ColumnarValue::values_to_arrays(&args.args)?;
                self.match_arrays(&arrays).map(ColumnarValue::Array)
            }
        }
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> DFResult<ExprSimplifyResult> {
        let Some(op) = derive_operator(&args) else {
            return Ok(ExprSimplifyResult::Original(args));
        };
        let string_type = info.get_data_type(&args[0])?;
        let regexp_type = info.get_data_type(&args[1])?;
        let Ok((coerced_string_type, coerced_regexp_type)) =
            BinaryTypeCoercer::new(&string_type, &op, &regexp_type).get_input_types()
        else {
            return Ok(ExprSimplifyResult::Original(args));
        };
        let string = coerce(args[0].clone(), &string_type, coerced_string_type);
        let regexp = coerce(args[1].clone(), &regexp_type, coerced_regexp_type);
        let lowered =
            ExprSimplifier::new(info.clone()).simplify(binary_expr(string, op, regexp))?;
        if matches!(
            lowered,
            Expr::BinaryExpr(BinaryExpr {
                op: Operator::RegexMatch | Operator::RegexIMatch,
                ..
            })
        ) {
            // The built-in's operator form of a literal `''` flags argument
            // compiles the pattern without flags, where the function itself
            // would compile `(?)pattern`; keep the call and drop the flags.
            // `Original` rebuilds the call from the arguments given back.
            let mut args = args;
            if op == Operator::RegexMatch {
                args.truncate(2);
            }
            Ok(ExprSimplifyResult::Original(args))
        } else {
            Ok(ExprSimplifyResult::Simplified(lowered))
        }
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.builtin.inner().documentation()
    }
}

fn coerce(expr: Expr, from: &DataType, to: DataType) -> Expr {
    if *from == to { expr } else { cast(expr, to) }
}

/// The built-in's `derive_operator`: the regex operator its `simplify` rewrites
/// the call into, if any.
fn derive_operator(args: &[Expr]) -> Option<Operator> {
    match args {
        [_, _] => Some(Operator::RegexMatch),
        [_, _, Expr::Literal(ScalarValue::Utf8(Some(flags)), _)] => match flags.as_str() {
            "i" => Some(Operator::RegexIMatch),
            "" => Some(Operator::RegexMatch),
            _ => None,
        },
        _ => None,
    }
}

fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// A string scalar's value; the caller has checked the type.
fn scalar_str(value: &ScalarValue) -> Option<&str> {
    value.try_as_str().flatten()
}

fn scalar_flags(flags: Option<&ColumnarValue>) -> Option<&str> {
    match flags {
        Some(ColumnarValue::Scalar(flags)) => scalar_str(flags),
        _ => None,
    }
}

/// The pattern the built-in compiles: the flags embedded as `(?flags)`.
fn full_pattern(pattern: &str, flags: Option<&str>) -> String {
    match flags {
        Some(flags) => format!("(?{flags}){pattern}"),
        None => pattern.to_owned(),
    }
}

impl RegexpLikeUdf {
    /// The built-in's `regexp_like_scalar`.
    fn match_scalar(
        &self,
        value: Option<&str>,
        pattern: Option<&str>,
        flags: Option<&str>,
    ) -> DFResult<ColumnarValue> {
        if flags.is_some_and(|flags| flags.contains('g')) {
            return Err(DataFusionError::Plan(GLOBAL_FLAG_REFUSED.to_owned()));
        }
        let (Some(value), Some(pattern)) = (value, pattern) else {
            return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(None)));
        };
        let pattern = full_pattern(pattern, flags);
        let matched = pattern.is_empty() || {
            let re = self
                .compiled(&pattern)
                .map_err(DataFusionError::Execution)?;
            self.note_use(&re);
            re.is_match(value)
        };
        Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(matched))))
    }

    /// The built-in's `regexp_like_array_scalar`, over arrow-string's
    /// `regexp_is_match_scalar` with the regex taken from the cache.
    fn match_array_scalar(
        &self,
        values: &ArrayRef,
        pattern: Option<&str>,
        flags: Option<&str>,
    ) -> DFResult<ArrayRef> {
        let Some(pattern) = pattern else {
            return Ok(Arc::new(BooleanArray::new_null(values.len())));
        };
        let pattern = full_pattern(pattern, flags);
        let mut result = BooleanBufferBuilder::new(values.len());
        if pattern.is_empty() {
            result.append_n(values.len(), true);
        } else {
            let re = self
                .compiled(&pattern)
                .map_err(|msg| DataFusionError::from(ArrowError::ComputeError(msg)))?;
            self.note_use(&re);
            match values.data_type() {
                DataType::Utf8 => append_matches(&mut result, values.as_string::<i32>(), &re),
                DataType::LargeUtf8 => {
                    append_matches(&mut result, values.as_string::<i64>(), &re);
                }
                DataType::Utf8View => {
                    append_matches(&mut result, values.as_string_view(), &re);
                }
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "Unsupported data type {other:?} for function `regexp_like`"
                    )));
                }
            }
        }
        Ok(Arc::new(BooleanArray::new(
            result.finish(),
            values.nulls().cloned(),
        )))
    }

    /// The built-in's `regexp_like` over arrays (a per-row pattern or flags),
    /// over arrow-string's `regexp_is_match`: the result is NULL where the value
    /// or the pattern is, and a NULL flag means no flags.
    fn match_arrays(&self, args: &[ArrayRef]) -> DFResult<ArrayRef> {
        let values = &args[0];
        let patterns = string_rows(&args[1])?;
        let flags = match args.get(2) {
            Some(flags) => {
                let flags = string_rows(flags)?;
                if flags
                    .iter()
                    .any(|flags| flags.is_some_and(|flags| flags.contains('g')))
                {
                    return Err(DataFusionError::Plan(GLOBAL_FLAG_REFUSED.to_owned()));
                }
                Some(flags)
            }
            None => None,
        };
        let value_rows = string_rows(values)?;
        if value_rows.len() != patterns.len() {
            return Err(DataFusionError::from(ArrowError::ComputeError(
                "Cannot perform comparison operation on arrays of different length".to_owned(),
            )));
        }
        let nulls = NullBuffer::union(values.nulls(), args[1].nulls());
        // Per invocation, in front of the shared cache, so a row does not take
        // the cache lock.
        let mut local: HashMap<String, Arc<Regex>> = HashMap::new();
        let mut result = BooleanBufferBuilder::new(value_rows.len());
        for (row, (value, pattern)) in value_rows.iter().zip(&patterns).enumerate() {
            let (Some(value), Some(pattern)) = (value, pattern) else {
                result.append(false);
                continue;
            };
            let flags = flags.as_ref().and_then(|flags| flags[row]);
            let pattern = full_pattern(pattern, flags);
            if pattern.is_empty() {
                result.append(true);
                continue;
            }
            let re = match local.entry(pattern) {
                Entry::Occupied(hit) => hit.into_mut(),
                Entry::Vacant(miss) => {
                    let re = self
                        .compiled(miss.key())
                        .map_err(|msg| DataFusionError::from(ArrowError::ComputeError(msg)))?;
                    miss.insert(re)
                }
            };
            self.note_use(re);
            result.append(re.is_match(value));
        }
        Ok(Arc::new(BooleanArray::new(result.finish(), nulls)))
    }
}

fn append_matches<'a>(
    result: &mut BooleanBufferBuilder,
    values: impl IntoIterator<Item = Option<&'a str>>,
    re: &Regex,
) {
    for value in values {
        result.append(value.is_some_and(|value| re.is_match(value)));
    }
}

fn string_rows(array: &ArrayRef) -> DFResult<Vec<Option<&str>>> {
    match array.data_type() {
        DataType::Utf8 => Ok(array.as_string::<i32>().iter().collect()),
        DataType::LargeUtf8 => Ok(array.as_string::<i64>().iter().collect()),
        DataType::Utf8View => Ok(array.as_string_view().iter().collect()),
        other => Err(DataFusionError::Internal(format!(
            "Unsupported data type {other:?} for function `regexp_like`"
        ))),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, LargeStringArray, StringArray, StringViewArray};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::config::ConfigOptions;
    use datafusion::error::Result as DFResult;
    use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF};
    use datafusion::scalar::ScalarValue;
    use proptest::prelude::*;

    use super::{CACHE_CAPACITY, RegexpLikeUdf};

    fn call(udf: &ScalarUDF, args: &[ColumnarValue]) -> DFResult<ColumnarValue> {
        let types: Vec<DataType> = args.iter().map(ColumnarValue::data_type).collect();
        let number_rows = args
            .iter()
            .find_map(|arg| match arg {
                ColumnarValue::Array(array) => Some(array.len()),
                ColumnarValue::Scalar(_) => None,
            })
            .unwrap_or(1);
        let return_type = udf.return_type(&types)?;
        udf.invoke_with_args(ScalarFunctionArgs {
            args: args.to_vec(),
            arg_fields: types
                .iter()
                .enumerate()
                .map(|(i, t)| Arc::new(Field::new(format!("a{i}"), t.clone(), true)))
                .collect(),
            number_rows,
            return_field: Arc::new(Field::new("r", return_type, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })
    }

    fn render(result: DFResult<ColumnarValue>) -> String {
        match result {
            Ok(ColumnarValue::Scalar(value)) => format!("scalar {value:?}"),
            Ok(ColumnarValue::Array(array)) => {
                let rows: Vec<String> = (0..array.len())
                    .map(|i| match ScalarValue::try_from_array(&array, i) {
                        Ok(value) => format!("{value:?}"),
                        Err(err) => format!("row error {err}"),
                    })
                    .collect();
                format!("array {:?} {rows:?}", array.data_type())
            }
            // The built-in's error carries a backtrace slot; compare the text
            // without it.
            Err(err) => format!("error {}", err.strip_backtrace()),
        }
    }

    fn assert_same(ravel: &ScalarUDF, args: &[ColumnarValue]) {
        let builtin = datafusion::functions::regex::regexp_like();
        assert_eq!(
            render(call(ravel, args)),
            render(call(&builtin, args)),
            "args {args:?}"
        );
    }

    fn string_array(kind: u8, values: &[Option<&str>]) -> ArrayRef {
        match kind {
            0 => Arc::new(StringArray::from(values.to_vec())),
            1 => Arc::new(LargeStringArray::from(values.to_vec())),
            _ => Arc::new(StringViewArray::from(values.to_vec())),
        }
    }

    fn string_scalar(kind: u8, value: Option<&str>) -> ScalarValue {
        let value = value.map(str::to_owned);
        match kind {
            0 => ScalarValue::Utf8(value),
            1 => ScalarValue::LargeUtf8(value),
            _ => ScalarValue::Utf8View(value),
        }
    }

    fn ravel() -> (ScalarUDF, Arc<RegexpLikeUdf>) {
        let inner = Arc::new(RegexpLikeUdf::new());
        (ScalarUDF::new_from_shared_impl(inner.clone()), inner)
    }

    fn scalar_args(
        kind: u8,
        values: &[Option<&str>],
        pattern: &str,
        flags: Option<&str>,
    ) -> Vec<ColumnarValue> {
        let mut args = vec![
            ColumnarValue::Array(string_array(kind, values)),
            ColumnarValue::Scalar(string_scalar(kind, Some(pattern))),
        ];
        if let Some(flags) = flags {
            args.push(ColumnarValue::Scalar(string_scalar(kind, Some(flags))));
        }
        args
    }

    const PATTERNS: &[&str] = &[
        r"(^|[^\p{Alphabetic}\p{N}])charg",
        r"^a[bc]",
        r"é$",
        r"\p{Greek}+",
        "",
        "(",
        "a{",
    ];
    const FLAGS: &[&str] = &["", "i", "s", "im", "g", "ig", "z"];

    #[derive(Debug, Clone)]
    struct Case {
        kind: u8,
        values: Vec<Option<String>>,
        scalar_value: bool,
        patterns: Vec<Option<&'static str>>,
        array_pattern: bool,
        /// `None`: two arguments.
        flags: Option<Vec<Option<&'static str>>>,
        array_flags: bool,
    }

    fn case() -> impl Strategy<Value = Case> {
        let value = prop::option::weighted(
            0.85,
            prop_oneof![
                "[abcAB ]{0,6}",
                "[aéÉΣσς ,0-9]{0,6}",
                "Charge|xcharg|ÉCHARGE"
            ],
        );
        (
            0u8..3,
            prop::collection::vec(value, 0..6),
            prop::bool::weighted(0.15),
            prop::collection::vec(
                prop::option::weighted(0.9, prop::sample::select(PATTERNS)),
                6,
            ),
            prop::bool::weighted(0.3),
            prop::option::of(prop::collection::vec(
                prop::option::weighted(0.9, prop::sample::select(FLAGS)),
                6,
            )),
            prop::bool::weighted(0.3),
        )
            .prop_map(
                |(kind, values, scalar_value, patterns, array_pattern, flags, array_flags)| Case {
                    kind,
                    values,
                    scalar_value,
                    patterns,
                    array_pattern,
                    flags,
                    array_flags,
                },
            )
    }

    fn case_args(case: &Case) -> Vec<ColumnarValue> {
        let rows: Vec<Option<&str>> = case.values.iter().map(Option::as_deref).collect();
        let n = rows.len();
        let arrays = !case.scalar_value;
        let column = |items: &[Option<&'static str>], as_array: bool| {
            if as_array && arrays {
                let items: Vec<Option<&str>> = (0..n).map(|i| items[i % items.len()]).collect();
                ColumnarValue::Array(string_array(case.kind, &items))
            } else {
                ColumnarValue::Scalar(string_scalar(case.kind, items[0]))
            }
        };
        let mut args = vec![
            if arrays {
                ColumnarValue::Array(string_array(case.kind, &rows))
            } else {
                ColumnarValue::Scalar(string_scalar(case.kind, rows.first().copied().flatten()))
            },
            column(&case.patterns, case.array_pattern),
        ];
        if let Some(flags) = &case.flags {
            args.push(column(flags, case.array_flags));
        }
        args
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(1024))]

        /// The Ravel UDF and DataFusion's built-in agree on every generated
        /// argument shape, on a first invocation (cache miss) and a second one
        /// with different rows (cache hit).
        #[test]
        fn differential(first in case(), values in prop::collection::vec(
            prop::option::weighted(0.85, "[abcé ]{0,5}"), 0..6)) {
            let (udf, _) = ravel();
            assert_same(&udf, &case_args(&first));
            let second = Case { values, ..first };
            assert_same(&udf, &case_args(&second));
        }
    }

    #[test]
    fn one_scalar_pattern_compiles_once_across_batches() {
        let (udf, inner) = ravel();
        for batch in 0..50 {
            let row = format!("x charge {batch}");
            let args = scalar_args(
                batch % 3,
                &[Some(row.as_str()), None],
                r"(^|[^\p{Alphabetic}\p{N}])charg",
                Some("i"),
            );
            assert_same(&udf, &args);
        }
        assert_eq!(inner.compile_count(), 1);
    }

    /// Every batch matches through the cached `Arc<Regex>` itself, not a
    /// per-batch clone, whose fresh search-cache pool would warm up again.
    #[test]
    fn cached_regex_is_shared_across_batches() {
        let (udf, inner) = ravel();
        for batch in 0..4 {
            let rows = [Some("ABC"), Some("xyz"), None];
            call(&udf, &scalar_args(batch % 3, &rows, "a[bc]", Some("i"))).expect("matches");
            call(
                &udf,
                &[
                    ColumnarValue::Array(string_array(batch % 3, &rows)),
                    ColumnarValue::Array(string_array(batch % 3, &[Some("b+"), Some("y"), None])),
                ],
            )
            .expect("matches");
        }
        let scalar = inner.cached_address("(?i)a[bc]").expect("cached");
        let per_row = [
            inner.cached_address("b+").expect("cached"),
            inner.cached_address("y").expect("cached"),
        ];
        let used = inner.used_addresses();
        assert_eq!(used.len(), 4 * 3, "{used:?}");
        assert_eq!(used.iter().filter(|addr| **addr == scalar).count(), 4);
        for addr in per_row {
            assert_eq!(used.iter().filter(|used| **used == addr).count(), 4);
        }
        assert_eq!(inner.compile_count(), 3);
    }

    #[test]
    fn flags_are_part_of_the_cache_key() {
        let (udf, inner) = ravel();
        let rows = [Some("ABC"), Some("abc")];
        let sensitive = call(&udf, &scalar_args(0, &rows, "a[bc]", None)).expect("matches");
        let insensitive = call(&udf, &scalar_args(0, &rows, "a[bc]", Some("i"))).expect("matches");
        assert_ne!(
            format!("{sensitive:?}"),
            format!("{insensitive:?}"),
            "flags ignored"
        );
        assert_eq!(inner.compile_count(), 2);
        assert_same(&udf, &scalar_args(0, &rows, "a[bc]", None));
        assert_same(&udf, &scalar_args(0, &rows, "a[bc]", Some("i")));
        assert_eq!(inner.compile_count(), 2);
    }

    #[test]
    fn per_row_patterns_compile_once_each() {
        let (udf, inner) = ravel();
        for _ in 0..10 {
            let patterns = string_array(0, &[Some("a+"), Some("b+"), Some("a+"), Some("")]);
            let args = [
                ColumnarValue::Array(string_array(0, &[Some("aa"), Some("aa"), None, Some("x")])),
                ColumnarValue::Array(patterns),
            ];
            assert_same(&udf, &args);
        }
        assert_eq!(inner.compile_count(), 2);
    }

    #[test]
    fn invalid_pattern_errors_every_time_and_is_not_cached() {
        let (udf, inner) = ravel();
        for _ in 0..3 {
            let args = scalar_args(1, &[Some("abc")], "(", None);
            assert!(call(&udf, &args).is_err());
            assert_same(&udf, &args);
        }
        assert_eq!(inner.cache_len(), 0);
    }

    #[test]
    fn cache_is_bounded() {
        let (udf, inner) = ravel();
        for i in 0..(CACHE_CAPACITY * 2 + 3) {
            let pattern = format!("a{{{i}}}");
            assert_same(&udf, &scalar_args(0, &[Some("aaaa"), None], &pattern, None));
            assert!(inner.cache_len() <= CACHE_CAPACITY);
        }
    }

    #[test]
    fn identity_matches_across_instances() {
        let (a, _) = ravel();
        let (b, _) = ravel();
        assert_eq!(a, b);
        assert_eq!(a.name(), "regexp_like");
        assert_eq!(
            a.signature(),
            datafusion::functions::regex::regexp_like().signature()
        );
    }
}
