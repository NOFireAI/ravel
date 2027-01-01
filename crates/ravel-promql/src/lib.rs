//! PromQL front end and evaluator (ADR-0007, ADR-0021).
//!
//! A typed recursive-descent evaluator over the promql-parser AST: paren
//! expressions, unary minus, number/string literals, and vector/matrix
//! selectors (all matcher types, offset, the `@` modifier), 5m default
//! lookback, staleness-aware iteration, and a resolution cap on range
//! queries. The counter/regression function family (`rate`, `irate`,
//! `increase`, `delta`, `idelta`, `resets`, `changes`, `deriv`,
//! `predict_linear`) is evaluated via [`functions`]; binary operators
//! (arithmetic, comparison, vector matching, set operators) are evaluated
//! via `binop`; aggregation operators (`sum`, `avg`, `min`, `max`, `count`,
//! `group`, `stddev`, `stdvar`, `topk`, `bottomk`, `quantile`,
//! `count_values`) are evaluated via `aggregate`. Subqueries (`expr[5m:1m]`,
//! nested, with their own offset/`@`) are evaluated recursively over an
//! epoch-aligned step grid; every range/matrix function argument accepts a
//! subquery wherever it accepts a matrix selector. A range query keeps each
//! selector read in a per-query cache and answers later grid and subquery
//! steps by slicing it, reading again only when a step asks for a window
//! outside the cached one (ADR-3072 decision 1b); each entry is charged to a
//! per-query byte cap and the query's memory budget, and a selector whose
//! entry does not fit is read at every step instead (issue #3105). [`plan_selectors`] reports
//! every selector reachable through them, for prefetch. The evaluator
//! consumes a storage-agnostic series stream trait.

mod aggregate;
mod binop;
pub mod complexity_guard;
#[cfg(test)]
#[allow(clippy::expect_used)]
mod delta_tests;
mod eval;
mod functions;
pub mod histogram;
pub mod hour_stats;
mod matchers;
mod plan;
pub mod redact;
mod selector_cache;
pub mod series_merge;
mod source;
pub mod testsource;

pub use eval::{
    Annotations, DEFAULT_LOOKBACK_NS, DEFAULT_MAX_RANGE_POINTS, DEFAULT_MAX_TOTAL_EVAL_POINTS,
    DEFAULT_SUBQUERY_STEP_NS, Error, Evaluator, HistogramAwareMatrix, InstantSample, InstantVector,
    MixedTemporality, QueryWindow, RangeMatrix, RangeSample, RangeValue, Value, ms_to_ns,
    ns_to_ms_floor, selector_cache_cap_for_pool,
};
// ADR-0103 aggregation pushdown: the coordinator (`ravel-query`) derives a
// count_over_time reduction window on the distributed path and asserts it
// byte-for-byte against the evaluator's own `range_window`, so these are
// public for that cross-crate check. Visibility only; behavior unchanged.
pub use functions::{MatrixArg, RangeWindow, matrix_arg, range_window};
pub use histogram::{FloatHistogram, ResetHint, Span};
pub use matchers::{from_ast_matcher, from_ast_matchers, has_or_group, matches_series};
pub use plan::{
    PlanAnchor, PlannedSelector, SelectorPlan, plan_selectors, plan_selectors_with_rows,
};
pub use ravel_segment::merge::{Temporality, TemporalityRun, TemporalityRuns, temporality_of};
pub use redact::{RedactError, audit_token, redact};
pub use source::{
    HistogramSample, HistogramSeriesData, LabelMatcher, MatchOp, MatcherError, SeriesData,
    SeriesSource, SourceError,
};
