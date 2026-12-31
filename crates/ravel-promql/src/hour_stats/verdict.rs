//! The rows of the exact acceleration matrix and their verdicts.

use promql_parser::parser::{Call, Expr, MatrixSelector};

use crate::functions::{MatrixArg, matrix_arg};

/// What the matrix says about answering a row from hour statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RollupVerdict {
    /// EXACT: served from hour rows.
    Served,
    /// EXACT UNDER CONDITION: served from hour rows that each hold at most one
    /// in-hour reset.
    ServedUnderCondition,
    /// RAW ONLY: read from raw samples.
    RawOnly,
    /// NO VALUE: the evaluator returns no element for the window.
    NoValue,
}

/// The rows of the matrix's float table, one per function that takes a range
/// vector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FloatRow {
    CountOverTime,
    MinOverTime,
    MaxOverTime,
    LastOverTime,
    PresentOverTime,
    AbsentOverTime,
    Resets,
    Changes,
    Irate,
    Idelta,
    Delta,
    Increase,
    Rate,
    SumOverTime,
    AvgOverTime,
    StdvarOverTime,
    StddevOverTime,
    QuantileOverTime,
    PredictLinear,
    Deriv,
}

impl FloatRow {
    /// Every row, in the order of the matrix's float table.
    pub const ALL: [FloatRow; 20] = [
        FloatRow::CountOverTime,
        FloatRow::MinOverTime,
        FloatRow::MaxOverTime,
        FloatRow::LastOverTime,
        FloatRow::PresentOverTime,
        FloatRow::AbsentOverTime,
        FloatRow::Resets,
        FloatRow::Changes,
        FloatRow::Irate,
        FloatRow::Idelta,
        FloatRow::Delta,
        FloatRow::Increase,
        FloatRow::Rate,
        FloatRow::SumOverTime,
        FloatRow::AvgOverTime,
        FloatRow::StdvarOverTime,
        FloatRow::StddevOverTime,
        FloatRow::QuantileOverTime,
        FloatRow::PredictLinear,
        FloatRow::Deriv,
    ];

    /// The PromQL function the row belongs to.
    pub fn function(self) -> &'static str {
        match self {
            FloatRow::CountOverTime => "count_over_time",
            FloatRow::MinOverTime => "min_over_time",
            FloatRow::MaxOverTime => "max_over_time",
            FloatRow::LastOverTime => "last_over_time",
            FloatRow::PresentOverTime => "present_over_time",
            FloatRow::AbsentOverTime => "absent_over_time",
            FloatRow::Resets => "resets",
            FloatRow::Changes => "changes",
            FloatRow::Irate => "irate",
            FloatRow::Idelta => "idelta",
            FloatRow::Delta => "delta",
            FloatRow::Increase => "increase",
            FloatRow::Rate => "rate",
            FloatRow::SumOverTime => "sum_over_time",
            FloatRow::AvgOverTime => "avg_over_time",
            FloatRow::StdvarOverTime => "stdvar_over_time",
            FloatRow::StddevOverTime => "stddev_over_time",
            FloatRow::QuantileOverTime => "quantile_over_time",
            FloatRow::PredictLinear => "predict_linear",
            FloatRow::Deriv => "deriv",
        }
    }

    /// The row's verdict for float samples.
    pub fn verdict(self) -> RollupVerdict {
        match self {
            FloatRow::CountOverTime
            | FloatRow::MinOverTime
            | FloatRow::MaxOverTime
            | FloatRow::LastOverTime
            | FloatRow::PresentOverTime
            | FloatRow::AbsentOverTime
            | FloatRow::Resets
            | FloatRow::Changes
            | FloatRow::Irate
            | FloatRow::Idelta
            | FloatRow::Delta => RollupVerdict::Served,
            FloatRow::Increase | FloatRow::Rate => RollupVerdict::ServedUnderCondition,
            FloatRow::SumOverTime
            | FloatRow::AvgOverTime
            | FloatRow::StdvarOverTime
            | FloatRow::StddevOverTime
            | FloatRow::QuantileOverTime
            | FloatRow::PredictLinear
            | FloatRow::Deriv => RollupVerdict::RawOnly,
        }
    }

    /// The row of a function that takes a range vector, whatever its verdict.
    pub fn of_function(name: &str) -> Option<FloatRow> {
        Self::ALL.into_iter().find(|row| row.function() == name)
    }
}

/// The registered functions that take no range vector. The matrix has no row
/// for them, so a selector under one of them reads raw.
const WITHOUT_RANGE_VECTOR: &[&str] = &[
    "abs",
    "absent",
    "acos",
    "acosh",
    "asin",
    "asinh",
    "atan",
    "atanh",
    "ceil",
    "clamp",
    "clamp_max",
    "clamp_min",
    "cos",
    "cosh",
    "day_of_month",
    "day_of_week",
    "day_of_year",
    "days_in_month",
    "deg",
    "exp",
    "floor",
    "histogram_avg",
    "histogram_count",
    "histogram_fraction",
    "histogram_quantile",
    "histogram_sum",
    "hour",
    "label_join",
    "label_replace",
    "ln",
    "log10",
    "log2",
    "minute",
    "month",
    "pi",
    "rad",
    "round",
    "scalar",
    "sgn",
    "sin",
    "sinh",
    "sort",
    "sort_desc",
    "sqrt",
    "tan",
    "tanh",
    "time",
    "timestamp",
    "vector",
    "year",
];

/// The float verdict of a registered function, or `None` for a name this table
/// does not hold. A function added to the registry needs an entry here.
pub fn float_verdict(function: &str) -> Option<RollupVerdict> {
    if let Some(row) = FloatRow::of_function(function) {
        return Some(row.verdict());
    }
    WITHOUT_RANGE_VECTOR
        .contains(&function)
        .then_some(RollupVerdict::RawOnly)
}

/// The expression forms the matrix's native-histogram table names. A verdict
/// belongs to the whole form: `rate(h[w])` alone is not one of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HistogramForm {
    /// `histogram_count(increase(h[w]))`
    CountOfIncrease,
    /// `histogram_sum(rate(h[w]))`
    SumOfRate,
    /// `histogram_quantile(0.9, rate(h[w]))`
    Quantile90OfRate,
    Delta,
    Irate,
    Idelta,
    Resets,
    Changes,
    CountOverTime,
    PresentOverTime,
    AbsentOverTime,
    LastOverTime,
    SumOverTime,
    AvgOverTime,
    MinOverTime,
    MaxOverTime,
    StddevOverTime,
    StdvarOverTime,
    QuantileOverTime,
    PredictLinear,
    Deriv,
}

/// Every form of the matrix's native-histogram table with its verdict, which
/// holds for exponential and for custom-bucket histograms alike.
pub const HISTOGRAM_FORMS: &[(HistogramForm, RollupVerdict)] = &[
    (
        HistogramForm::CountOfIncrease,
        RollupVerdict::ServedUnderCondition,
    ),
    (
        HistogramForm::SumOfRate,
        RollupVerdict::ServedUnderCondition,
    ),
    (
        HistogramForm::Quantile90OfRate,
        RollupVerdict::ServedUnderCondition,
    ),
    (HistogramForm::Delta, RollupVerdict::Served),
    (HistogramForm::Irate, RollupVerdict::Served),
    (HistogramForm::Idelta, RollupVerdict::Served),
    (HistogramForm::Resets, RollupVerdict::Served),
    (HistogramForm::Changes, RollupVerdict::Served),
    (HistogramForm::CountOverTime, RollupVerdict::Served),
    (HistogramForm::PresentOverTime, RollupVerdict::Served),
    (HistogramForm::AbsentOverTime, RollupVerdict::Served),
    (HistogramForm::LastOverTime, RollupVerdict::Served),
    (HistogramForm::SumOverTime, RollupVerdict::RawOnly),
    (HistogramForm::AvgOverTime, RollupVerdict::RawOnly),
    (HistogramForm::MinOverTime, RollupVerdict::NoValue),
    (HistogramForm::MaxOverTime, RollupVerdict::NoValue),
    (HistogramForm::StddevOverTime, RollupVerdict::NoValue),
    (HistogramForm::StdvarOverTime, RollupVerdict::NoValue),
    (HistogramForm::QuantileOverTime, RollupVerdict::NoValue),
    (HistogramForm::PredictLinear, RollupVerdict::NoValue),
    (HistogramForm::Deriv, RollupVerdict::NoValue),
];

/// The quantile the matrix proves.
pub(crate) const SERVED_QUANTILE: f64 = 0.9;

impl HistogramForm {
    /// The form as the matrix's table writes it: the whole expression for a
    /// nested form, the function name for a bare one.
    pub fn table_name(self) -> &'static str {
        match self {
            HistogramForm::CountOfIncrease => "histogram_count(increase(h[w]))",
            HistogramForm::SumOfRate => "histogram_sum(rate(h[w]))",
            HistogramForm::Quantile90OfRate => "histogram_quantile(0.9, rate(h[w]))",
            HistogramForm::Delta => "delta",
            HistogramForm::Irate => "irate",
            HistogramForm::Idelta => "idelta",
            HistogramForm::Resets => "resets",
            HistogramForm::Changes => "changes",
            HistogramForm::CountOverTime => "count_over_time",
            HistogramForm::PresentOverTime => "present_over_time",
            HistogramForm::AbsentOverTime => "absent_over_time",
            HistogramForm::LastOverTime => "last_over_time",
            HistogramForm::SumOverTime => "sum_over_time",
            HistogramForm::AvgOverTime => "avg_over_time",
            HistogramForm::MinOverTime => "min_over_time",
            HistogramForm::MaxOverTime => "max_over_time",
            HistogramForm::StddevOverTime => "stddev_over_time",
            HistogramForm::StdvarOverTime => "stdvar_over_time",
            HistogramForm::QuantileOverTime => "quantile_over_time",
            HistogramForm::PredictLinear => "predict_linear",
            HistogramForm::Deriv => "deriv",
        }
    }

    /// The form's verdict. A form missing from [`HISTOGRAM_FORMS`] reads raw.
    pub fn verdict(self) -> RollupVerdict {
        HISTOGRAM_FORMS
            .iter()
            .find(|(form, _)| *form == self)
            .map_or(RollupVerdict::RawOnly, |(_, verdict)| *verdict)
    }

    /// The form `expr` is an instance of, parentheses ignored. `None` for
    /// every other expression, a bare `rate(h[w])`, another quantile and a
    /// subquery argument among them.
    pub fn of_expr(expr: &Expr) -> Option<HistogramForm> {
        match strip_parens(expr) {
            Expr::Call(call) => Self::of_call(call),
            _ => None,
        }
    }

    pub(crate) fn of_call(call: &Call) -> Option<HistogramForm> {
        let args: Vec<&Expr> = call.args.args.iter().map(|arg| &**arg).collect();
        match (call.func.name, args.as_slice()) {
            ("histogram_count", [v]) => {
                is_call_over_selector(v, "increase").then_some(HistogramForm::CountOfIncrease)
            }
            ("histogram_sum", [v]) => {
                is_call_over_selector(v, "rate").then_some(HistogramForm::SumOfRate)
            }
            ("histogram_quantile", [phi, v]) => (is_served_quantile(phi)
                && is_call_over_selector(v, "rate"))
            .then_some(HistogramForm::Quantile90OfRate),
            (name, args) => {
                // The nested forms' table names hold a parenthesis, so no
                // function name equals one of them.
                let (form, _) = HISTOGRAM_FORMS
                    .iter()
                    .find(|(form, _)| form.table_name() == name)?;
                args.iter()
                    .any(|arg| is_matrix_selector(arg))
                    .then_some(*form)
            }
        }
    }
}

/// A call the evaluator asks an hour source for: a range function with a
/// served float row over a matrix selector, or a nested histogram form around
/// one.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ServedCall<'e> {
    /// The range function, which is the inner call of a nested form.
    pub(crate) function: &'static str,
    pub(crate) selector: &'e MatrixSelector,
    pub(crate) float_row: FloatRow,
    pub(crate) histogram_form: Option<HistogramForm>,
}

impl<'e> ServedCall<'e> {
    /// `None` when the call reads raw samples or takes no matrix selector. The
    /// rows are those `plan_selectors_with_rows` gives the selector.
    pub(crate) fn of(call: &'e Call) -> Option<ServedCall<'e>> {
        let histogram_form =
            HistogramForm::of_call(call).filter(|form| form.verdict() != RollupVerdict::RawOnly);
        let range_call = match histogram_form {
            Some(
                HistogramForm::CountOfIncrease
                | HistogramForm::SumOfRate
                | HistogramForm::Quantile90OfRate,
            ) => match strip_parens(call.args.args.last()?) {
                Expr::Call(inner) => inner,
                _ => return None,
            },
            _ => call,
        };
        let float_row = FloatRow::of_function(range_call.func.name)
            .filter(|row| row.verdict() != RollupVerdict::RawOnly)?;
        // Every function with a served float row takes the range vector alone.
        let Ok(MatrixArg::Selector(selector)) = matrix_arg(range_call.args.args.first()?) else {
            return None;
        };
        Some(ServedCall {
            function: float_row.function(),
            selector,
            float_row,
            histogram_form,
        })
    }
}

fn strip_parens(expr: &Expr) -> &Expr {
    let mut cur = expr;
    while let Expr::Paren(paren) = cur {
        cur = &paren.expr;
    }
    cur
}

/// Whether `expr` is a matrix selector rather than a subquery or a value.
pub(crate) fn is_matrix_selector(expr: &Expr) -> bool {
    matches!(matrix_arg(expr), Ok(MatrixArg::Selector(_)))
}

fn is_call_over_selector(expr: &Expr, name: &str) -> bool {
    match strip_parens(expr) {
        Expr::Call(call) => {
            call.func.name == name
                && call
                    .args
                    .args
                    .first()
                    .is_some_and(|arg| is_matrix_selector(arg))
        }
        _ => false,
    }
}

fn is_served_quantile(expr: &Expr) -> bool {
    match strip_parens(expr) {
        Expr::NumberLiteral(n) => n.val.to_bits() == SERVED_QUANTILE.to_bits(),
        _ => false,
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::complexity_guard::parse_guarded;
    use crate::functions::FAMILIES;

    #[test]
    fn every_function_has_a_rollup_verdict() {
        let mut registered: Vec<&str> = FAMILIES
            .iter()
            .flat_map(|family| family.iter())
            .map(|f| f.name)
            .collect();
        for name in &registered {
            assert!(
                matches!(
                    float_verdict(name),
                    Some(
                        RollupVerdict::Served
                            | RollupVerdict::ServedUnderCondition
                            | RollupVerdict::RawOnly
                    )
                ),
                "{name} has no float verdict"
            );
        }
        // A fallback verdict for unknown names would hide a missing entry.
        assert_eq!(float_verdict("not_a_function"), None);

        let mut listed: Vec<&str> = FloatRow::ALL
            .iter()
            .map(|row| row.function())
            .chain(WITHOUT_RANGE_VECTOR.iter().copied())
            .collect();
        registered.sort_unstable();
        listed.sort_unstable();
        assert_eq!(listed, registered, "verdict table and registry differ");
    }

    #[test]
    fn histogram_forms_are_matched_as_whole_expressions() {
        let form = |query: &str| HistogramForm::of_expr(&parse_guarded(query).expect("parses"));
        for (query, want) in [
            (
                "histogram_count(increase(h[1h]))",
                Some(HistogramForm::CountOfIncrease),
            ),
            (
                "(histogram_sum((rate((h[1h])))))",
                Some(HistogramForm::SumOfRate),
            ),
            (
                "histogram_quantile(0.9, rate(h[1h] offset 5m))",
                Some(HistogramForm::Quantile90OfRate),
            ),
            ("delta(h[1h])", Some(HistogramForm::Delta)),
            (
                "quantile_over_time(0.5, h[1h])",
                Some(HistogramForm::QuantileOverTime),
            ),
            ("histogram_quantile(0.5, rate(h[1h]))", None),
            ("histogram_quantile(scalar(q), rate(h[1h]))", None),
            ("histogram_quantile(0.9, increase(h[1h]))", None),
            ("histogram_quantile(0.9, sum(rate(h[1h])))", None),
            ("histogram_count(rate(h[1h]))", None),
            ("histogram_sum(increase(h[1h]))", None),
            ("histogram_avg(rate(h[1h]))", None),
            ("rate(h[1h])", None),
            ("increase(h[1h])", None),
            ("delta(h[1h:5m])", None),
            ("histogram_count(increase(h[1h:5m]))", None),
            ("histogram_count(h)", None),
            ("h", None),
        ] {
            assert_eq!(form(query), want, "{query}");
        }
    }
}
