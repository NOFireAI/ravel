//! The text-to-text page planner behind the paging MCP tools (ADR-1374 D5).
//!
//! [`plan_page`] takes a statement and an optional resume position and returns
//! the statement to execute for that page, the effective `ORDER BY` it will be
//! ordered by, and whether that ordering is a TOTAL order. It executes
//! nothing, resolves nothing, and is not async: the only thing it touches is
//! SQL text.
//!
//! It lives here rather than in `ravel-mcp` because this crate already owns
//! the SQL parser (ADR-1374 D1 keeps SQL parsing behind the engine boundary):
//! a second front end in the MCP crate could classify a statement differently
//! from the one that plans it, which is the gap `crate::validate` exists to
//! close for the security gate and this module closes for paging.
//!
//! # What a total order means here
//!
//! D5 mints a cursor for `ravel_query_sql` "only when the `ORDER BY`, plus a
//! deterministic tiebreak that the tool appends, is a total order over the
//! projection". Total means the effective ordering uniquely determines the row
//! sequence, so a strict keyset predicate cannot skip a row: with two rows
//! equal on every term, the predicate that excludes the page's last row
//! excludes its twin as well.
//!
//! Exactly one table has a row identity to build that on. The `samples` scan
//! emits at most one row per `(series_id, ts, temporality)` (`crate::dedup`
//! picks one winner per group under the full dedup total order), so that triple
//! is a key. `(series_id, ts)` alone is not: a series holding a cumulative and
//! a delta sample at one timestamp has two rows there (ADR-5698). The four
//! RLOG- and RSPAN-backed tables have none, because ingest is at-least-once and
//! nothing above their scans dedups: the same record can arrive twice and two
//! rows can then tie on every orderable column
//! (`docs/adrs/1374-agent-mcp-server.md` D5 says this of `logs`, and the
//! at-least-once argument carries to `spans`, `alerts`, and `audit`).
//!
//! `alerts` is the one that looks like an exception and is not. Its public
//! schema does carry a non-nullable `(writer_id, writer_epoch, writer_seq)`
//! triple, but that triple is the write identity of the OBJECT a row was read
//! from, stamped by the scan (ADR-1101 decision 1), not of the row: every row
//! decoded from one segment carries the same three values. So it cannot break
//! a tie between two rows of one object, and a retried write puts the second
//! copy in a different object under a different triple. The conclusion is
//! [`NotTotalOrder::NoRowIdentity`] for all four either way; D5's own answer
//! for that case is the equal-group rule the tool applies (fetch `k + 1` rows,
//! drop the whole trailing group of equal tuples), which is the caller's half
//! and not this module's.
//!
//! The identity claim also depends on the statement's shape, not only on its
//! target: a `GROUP BY`, a join, a `DISTINCT`, a CTE, or a set operation
//! projects rows the scan's dedup says nothing about. Those report
//! [`NotTotalOrder::ShapeNotIdentityPreserving`] rather than a tiebreak that
//! would be unsound.
//!
//! # Two things the text has to be read for, not around
//!
//! A pipe operator (`|> ...`) is refused outright
//! ([`PagePlanError::PipeOperator`]). The parser's default dialect accepts
//! them, `Display for Query` re-emits them, and every clause this module reads
//! to classify a statement lives in the `SELECT` body that a pipe runs AFTER:
//! a pipe can impose a row limit, a join, a set operation, a new projection,
//! or an ordering, none of which the body carries. So no pipe is admitted, and
//! the refusal is on the presence of any pipe rather than on a list of pipe
//! kinds, so a pipe kind added by a later sqlparser is refused too instead of
//! being silently admitted.
//!
//! That refusal, the row-limit one ([`PagePlanError::RowLimitInStatement`])
//! and the `SELECT ... INTO` one ([`PagePlanError::SelectInto`]) are taken
//! over EVERY `Query` in the statement, not the outermost one alone. The wrap
//! re-emits the caller's text verbatim, so a `LIMIT` inside a `WHERE`
//! subquery, a scalar subquery, a derived table, an arm of a set operation,
//! or a CTE is still there on every page, picking a fresh arbitrary set of
//! rows each time it runs. See [`reject_nested_unpageable_clauses`] for what
//! that walk covers and for why a nested limit is refused even when its own
//! subquery is deterministic.
//!
//! # What an effective order term has to be
//!
//! One rule, and every refusal below is a way of failing it: **a term may
//! participate in the effective ordering only if the text proves it NON NULL,
//! and a [`ResumeValue`] variant can carry every value its column admits,
//! exactly -- rendered to a literal the engine reads back as the same value,
//! so the keyset comparison against it is the comparison the sort made.**
//!
//! Both clauses fail the same way, which is why they are one rule: a row the
//! keyset predicate cannot place, or cannot resume from, is a row that appears
//! on no page, with no error. And both are refusals rather than
//! `not_total: Some(..)`,
//! because the keyset predicate is rendered whenever a resume is given and is
//! therefore what resumes BOTH the total and the not-total path. Reporting is
//! not a substitute for refusing.
//!
//! An `ORDER BY` term that can be NULL fails the first clause
//! ([`PagePlanError::OrderTermNullable`]): a keyset comparison against NULL is
//! NULL, so the rows whose term is NULL match no disjunct and appear on no
//! page at all.
//!
//! Only a term the text proves NON NULL is admitted, and a term reaches that
//! proof by one of two routes.
//!
//! A [`Provenance::BaseColumn`] goes through the target table's public
//! schema. That lookup holds end to end by construction of the variant: it
//! exists only where the output name is a bare reference to a column of the
//! `FROM` relation AND that relation is the target base table itself, under
//! its own column names. A derived table, a CTE, a join, a positional
//! column-rename list on the relation, or a `ROLLUP`/`CUBE`/`GROUPING SETS`
//! grouping each leave the schema answering about a column the ordered value
//! did not come from, so none of them yields that variant.
//!
//! A [`Provenance::Expression`] is answered by the expression itself
//! ([`expression_is_non_null`]), with no schema involved: a literal is NON
//! NULL wherever it is selected from, and so is `count(...)`, which is 0
//! over no rows. `count` is the one function that proof admits, and an
//! aggregate reaches it only through the next section. A `min`, `max`, `sum`
//! or `avg` is answered by [`aggregate_proof`] instead: under a plain `GROUP
//! BY` every group holds at least one row, so the extreme, the sum or the mean
//! of a NOT NULL column of the target table is never NULL. An extreme's type
//! is the column's; an integer sum's is `Int64` or `UInt64`; an integer
//! avg's is `Float64`.
//!
//! # A term computed from other rows has a position only over fixed segments
//!
//! An aggregate, a window function and a subquery each compute a row's value
//! from rows other than that one ([`depends_on_other_rows`]), and such a
//! value is a keyset position only while the rows it is computed from stay
//! the same. A cursor's resolve instant pins the ingest hours it lists, not
//! what those hours hold, so a row committed into one of them after the mint
//! changes `count(*)` for its group, or `count(*) OVER ()` for every row. A
//! group already served then sorts back in after the cursor and is served
//! again, and ADR-1374's 2026-09-12 amendment, item 4, says a row is never
//! repeated.
//!
//! So a term that names or is such an expression plans only when it is
//! proven: by [`expression_is_non_null`], which for an aggregate means
//! `count(...)`, and only when no window inside it counts over a `ROWS`
//! frame or a named window ([`calls_a_positional_window`]); or, for a `min`,
//! `max`, `sum` or `avg` call, by [`aggregate_proof`]. That proof needs a plain `GROUP
//! BY` with at least one key (no `ROLLUP`, `CUBE`, `GROUPING SETS`, `WITH
//! TOTALS` or `GROUP BY ALL`, and not an ungrouped aggregate, any of which
//! can produce a group over no rows), no `FILTER`, `OVER`, `WITHIN GROUP`,
//! null treatment or argument clause on the call (`DISTINCT` is allowed: it
//! removes duplicates and never a group's last value), one argument that is
//! a bare column name read from the target table's schema (never through
//! the projection, so an alias of the same name does not stand in for it), a
//! NOT NULL column, and a column type on the allowlist: for `min` and `max`
//! the signed and unsigned integers, `Utf8`, `LargeUtf8` and nanosecond
//! `Timestamp` with no zone; for `sum` the signed and unsigned integers
//! only; for `avg` `Int8` to `Int64` and `UInt8` to `UInt32`. Its plan sets
//! [`PagePlan::order_from_other_rows`], and the paging tool then serves a
//! later page only over the segment set page one resolved, which it pins in
//! the cursor (ADR-1374, pinned segment set amendment): over the same
//! segments the value is the same, and a walk whose segments changed ends
//! rather than repeating a row. An integer `sum` is the session's checked
//! UDAF (`crate::sum`, issue #3838): it adds in `i128` and fails the query
//! when the total does not fit `Int64` (signed argument) or `UInt64`
//! (unsigned), so its value is exact and the same at any partition count, and
//! it plans with [`ResumeKind::Int`] or [`ResumeKind::UInt`]. A total that
//! overflows is an error, not a value: the page that computes it fails, and
//! no page is served in a wrapped order. A float `sum` is refused at the
//! argument's type, because the engine merges partial sums in the order its
//! partitions finish, so its last bits are not a fixed position. An integer
//! `avg` is the session's `crate::avg`: over `Int8` to `Int64` and `UInt8` to
//! `UInt32` it adds the group in `i128` and divides once, so its `Float64` is
//! the same at any partition count, finite, and never `-0.0`, and it plans
//! with [`ResumeKind::FiniteFloat`]. An `avg` over `UInt64` or a float column
//! is a sequential `f64` fold whose partial sums merge in partition finish
//! order, and is refused at the argument's type. Every other such term (a
//! float `sum` or `avg`, a `UInt64` `avg`, a `min`, `max`, `sum` or `avg` the
//! proof does not reach, any other window function, a subquery) is
//! [`PagePlanError::OrderTermFromOtherRows`], which the paging
//! tool answers by running the statement as written, with no cursor, the way
//! it answers [`PagePlanError::NoOrdering`]. A `count`, `min`, `max`, `sum` or
//! `avg` written in the `ORDER BY` rather than named there plans as the one output
//! column the projection defines as that same expression, and is that
//! refusal when there is none.
//!
//! The other clauses of the rule are read off the term's TYPE, from the same
//! two routes: the public schema's field type for a base column
//! ([`cursor_support`]), and the expression itself
//! ([`expression_cursor_support`]). Both answer
//! [`PagePlanError::OrderTermNotRepresentable`], and a type fails that check
//! in either of two ways.
//!
//! It can have no [`ResumeValue`] variant at all. Nothing carries a
//! `Dictionary`, a `Map`, a `Struct`, a list, a decimal, or a timestamp of any
//! unit but nanoseconds, so a page's last row cannot be recorded as a cursor
//! position: `samples.labels` and the four `attrs` columns are the reachable
//! cases, and each of them used to produce a plan whose first page could never
//! be redeemed for a second.
//!
//! Or it can have a variant that does not carry every value the column admits,
//! which is the float case. A `Float64` column admits NaN and the infinities,
//! and [`ResumeValue::Float`] refuses all three
//! ([`PagePlanError::NonFiniteResumeValue`]), because none has a SQL literal
//! to splice. A page whose last row carries NaN mints no cursor, so under
//! `ORDER BY value` the walk dies on the last page and under `ORDER BY value
//! DESC` it dies on the first, and every row it had not reached appears on no
//! page. Carrying NaN in a cursor instead of refusing the term needs a literal
//! DataFusion parses back to the same bit pattern; until that exists, every
//! float column is refused, and `samples.value` is the one reachable case.
//! The one float term that plans is an integer `avg`, which is never NaN or
//! infinite (above).
//!
//! Comparison is a problem too, at the zeros. DataFusion SORTS floats by a
//! total order, `-0.0` before `0.0`, but its comparison operators normalise a
//! zero's sign first, so `-0.0 = 0.0` is TRUE, `0.0 > -0.0` is FALSE and
//! `-0.0 < 0.0` is FALSE. Written as literals, a `-0.0` boundary would skip
//! the `0.0` rows the sort places next, and as an earlier term's equality it
//! would take the `0.0` rows for its peers. [`keyset_predicate`] therefore
//! compares a zero boundary as `0.0` and reads the sign through
//! `atan2(c, -1.0)`, which is π for `0.0` and -π for `-0.0`. NaN is not
//! normalised: `NaN = NaN` is TRUE, and a negative NaN sorts first and
//! compares below zero while a positive one sorts last and compares above it;
//! a NaN boundary is refused, as above. Only an integer `avg` term mints a
//! float cursor, and that float is never `-0.0`. [`plan_page`] refuses a float
//! in a caller's resume tuple at any other term, and a non-finite one at an
//! `avg` term ([`PagePlanError::ResumeValueTypeMismatch`]): every position of
//! the tuple is checked against the kind its term's type was proven to take,
//! before the predicate is written. A caller's `-0.0` at an `avg` term is
//! admitted and compared through the zero handling in [`keyset_predicate`],
//! which writes whatever tuple it is given.
//!
//! # Every clause of the body is read, or discarded by name
//!
//! Five classifications here read the parser's AST, and each one names every
//! field it decides about with no `..` pattern: [`relation_of`] over
//! `TableFactor::Table`, `resolution::projection_of` over the `SELECT` list,
//! [`shape_of`] over the `SELECT` body itself, [`NestedShapeGuard`] over the
//! `Query`, and [`statement_order_terms`] over the `OrderBy`. A field that
//! cannot change the row set is discarded by name with the reason, not by a
//! wildcard.
//!
//! The cost of the wildcard has been paid five times. [`shape_of`] read
//! thirteen of the body's twenty-four fields, so `SELECT ts, series_id INTO t2
//! FROM samples ORDER BY ts` was planned as a total order and `Display for
//! Query` re-emitted the `INTO` into the derived table, and every page would
//! have written the table again. [`NestedShapeGuard`] read three of the
//! `Query`'s ten, so `SETTINGS limit = 2` was a row limit nothing refused, and
//! three more dialect clauses went into the derived table unread.
//! [`statement_order_terms`] read one of the `OrderBy`'s two, so an
//! `INTERPOLATE` was dropped along with the ordering it hangs off. What the
//! naming buys is not the fields that were missed: it is that the field a
//! later sqlparser adds is a compile error rather than silence.
//!
//! # One resolution from an output name
//!
//! Both of those routes, the row-identity claim behind `not_total`, and the
//! projected-output-column check are all the same question -- what does this
//! statement's text prove the output name `x` is built from? -- and they are
//! all asked through [`OutputResolution::resolve`], which is the only way to
//! ask it. Its [`Provenance`] answer distinguishes a genuine column of the
//! target base table (the only answer that carries row identity) from an
//! expression, from a name whose source the text does not settle, and from a
//! name the statement does not project.
//!
//! That the raw output name is unreachable from those consumers is the point
//! rather than a tidiness. Three rounds of fixes to this defect class each
//! converted one consumer and left another matching the name itself, so the
//! same wrong answer came back through a different door.
//!
//! The refusal says which of two things went wrong.
//! [`PagePlanError::OrderTermNullable`] means the term CAN be NULL: the
//! schema declares that column nullable, and the caller has to order by
//! something else. [`PagePlanError::OrderTermNullabilityUnknown`] means the
//! text does not settle it, and names the missing link, because a caller told
//! that `sum(value)` "is not known to be NON NULL" has no repair to make.
//!
//! # The rewrite
//!
//! The page statement wraps the caller's own statement as a derived table:
//!
//! ```text
//! SELECT * FROM (<statement, its own ORDER BY removed when it only orders>) AS ravel_page
//!   [WHERE <keyset predicate>]
//!   ORDER BY <effective terms>
//! ```
//!
//! The caller's own `ORDER BY` is dropped from the derived table only where it
//! ORDERS the result. Where it SELECTS the result, it is preserved, because
//! dropping it changes which rows come back rather than which order they come
//! back in. [`ordering_selects_rows`] is that distinction, and the module's
//! other refusals are what make its list short: every construct whose row set
//! reads the statement's own ordering is refused before the rewrite runs,
//! except one.
//!
//! `DISTINCT ON (...)` is that one. The ordering chooses WHICH row of each
//! `ON` group survives, so `SELECT DISTINCT ON (series_id) ts, series_id FROM
//! samples ORDER BY series_id, ts DESC` asks for each series' LAST sample and a
//! page rendered without the inner ordering returned its first, with no error
//! and `not_total` reported as usual.
//!
//! The rest of that class does not reach here:
//!
//! - a row limit in any spelling (`LIMIT`, `OFFSET`, `FETCH`, ClickHouse's
//!   `LIMIT ... BY`, and `TOP`) is [`PagePlanError::RowLimitInStatement`] at
//!   every depth, which also takes `FETCH ... WITH TIES` with it;
//! - a pipe operator is [`PagePlanError::PipeOperator`], so a `|> limit` or a
//!   `|> order_by` cannot reshape the rows after the body;
//! - `WITH FILL` is [`PagePlanError::UnsupportedOrderOption`], which is the
//!   only ClickHouse ordering form that adds rows, and its clause-level
//!   sibling `INTERPOLATE` is [`PagePlanError::UnsupportedOrderingClause`] at
//!   every depth: the clause is refused rather than reproduced, and only the
//!   outermost `ORDER BY` reaches [`statement_order_terms`];
//! - the four dialect clauses that hang off a `Query` rather than off its
//!   body -- `SETTINGS`, `FORMAT`, a `FOR UPDATE`/`FOR SHARE` lock, and
//!   `FOR XML`/`FOR JSON` -- are
//!   [`PagePlanError::UnsupportedQueryClause`] at every depth, because the
//!   wrap re-emits each of them verbatim and `SETTINGS limit = 2` is a row
//!   limit spelled in a way the row-limit refusal does not recognise.
//!
//! A window function is NOT in the class: `OVER (ORDER BY ...)` carries its
//! own ordering and no SQL window inherits the statement's. The wrap computes
//! the window inside the derived table over all the statement's rows, while
//! the keyset predicate filters outside it, so the walk advancing does not
//! change a window's value: `count(*) OVER ()` is not counted down page by
//! page. A late row does change it, because a later page reads the rows
//! committed since the mint into the hours the mint lists, so a window value
//! is an order term a cursor resumes on only when it is a `count` and the
//! paging tool holds the walk to page one's segment set (see "A term computed
//! from other rows has a position only over fixed segments" above); any other
//! window value is projected on every page and ordered by nothing a cursor
//! carries.
//!
//! The wrap is what makes the keyset predicate land on the statement's OUTPUT
//! rows. Injected into the caller's own `WHERE`, it would filter before any
//! aggregation, so a page of an aggregate result would drop input rows instead
//! of resuming after the last emitted one. The wrap is also why every
//! effective term has to name a projected output column: a page's rows are all
//! the redeeming caller has to read the next cursor position from.
//!
//! The keyset predicate is the expanded lexicographic form
//! (`(a > v1) OR (a = v1 AND b > v2) OR ...`), with the comparison flipped per
//! `DESC` term, rather than a row-value comparison: the expanded form needs no
//! support for comparing tuples, and each conjunct is a plain binary
//! comparison the providers can push down.

use std::ops::ControlFlow;

use datafusion::arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use datafusion::sql::parser::Statement as DFStatement;
use datafusion::sql::sqlparser::ast::{
    Distinct, Expr as SqlExpr, Function, FunctionArguments, GroupByExpr, Ident, ObjectName,
    OrderBy, OrderByExpr, OrderByKind, OrderByOptions, Query, Select, SetExpr, Statement,
    TableFactor, UnaryOperator, Value, Visit, Visitor, WindowFrameUnits, WindowType,
};

use crate::alerts_schema::alerts_schema;
use crate::audit_schema::audit_schema;
use crate::exemplars_schema::exemplars_schema;
use crate::logs_schema::logs_schema;
use crate::schema::public_schema;
use crate::session::{
    ADMITTED_AGGREGATES, ADMITTED_WINDOWS, ALERTS_TABLE, AUDIT_TABLE, EXEMPLARS_TABLE, LOGS_TABLE,
    REWRITE_ONLY_AGGREGATES, SAMPLES_TABLE, SPANS_TABLE,
};
use crate::spans_schema::spans_schema;
use crate::validate::{ValidationError, referenced_base_tables, validate_query};

/// The alias the page statement gives the caller's own statement as a derived
/// table. Exposed because it is part of the rewritten text: an operator reading
/// a page statement (or a plan for one) sees this name.
pub const PAGE_ALIAS: &str = "ravel_page";

/// The `samples` row identity: post-dedup, at most one row exists per
/// `(series_id, ts, temporality)`, so ordering by all three uniquely determines
/// the sequence. In `ORDER BY` order, event time first, which is the order
/// every paging caller wants. [`SAMPLES_LATE_IDENTITY`] is the last key.
const SAMPLES_ROW_IDENTITY: [&str; 3] = ["ts", "series_id", SAMPLES_LATE_IDENTITY];

/// The identity column a statement written before the `temporality` column
/// existed does not project. See [`tiebreak`] for what such a statement still
/// gets.
const SAMPLES_LATE_IDENTITY: &str = "temporality";

/// One term of the effective ordering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderTerm {
    /// The output column this term orders on, unquoted.
    pub column: String,
    /// `DESC` when true, `ASC` when false. An absent `ASC`/`DESC` in the
    /// statement is `ASC`, matching SQL's own default, and is rendered
    /// explicitly into the page statement so the pinned ordering and the
    /// executed one cannot disagree.
    pub descending: bool,
}

impl OrderTerm {
    /// An ascending term on `column`.
    pub fn ascending(column: impl Into<String>) -> Self {
        OrderTerm {
            column: column.into(),
            descending: false,
        }
    }

    /// A descending term on `column`.
    pub fn descending(column: impl Into<String>) -> Self {
        OrderTerm {
            column: column.into(),
            descending: true,
        }
    }

    /// This term as it is rendered into the page statement's `ORDER BY`.
    pub fn render(&self) -> String {
        let direction = if self.descending { "DESC" } else { "ASC" };
        format!("{} {}", quote_ident(&self.column), direction)
    }
}

/// Why an effective ordering is not a total order. A plan carrying one of
/// these is still executable and still pageable under D5's equal-group rule;
/// what it cannot support is a strict keyset predicate that assumes no ties.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NotTotalOrder {
    /// The target table has no row identity: ingest is at-least-once and two
    /// rows can tie on every orderable column, so no appended tiebreak makes
    /// the ordering unique.
    #[error(
        "the {table} table has no row identity, so no appended tiebreak makes \
         an ordering over it unique"
    )]
    NoRowIdentity { table: &'static str },

    /// The statement does not project the target's rows one-for-one, so the
    /// scan's row identity says nothing about the result's.
    #[error(
        "the statement's shape ({shape}) does not preserve the scanned rows \
         one-for-one, so the target's row identity does not carry to the result"
    )]
    ShapeNotIdentityPreserving { shape: &'static str },

    /// The tiebreak columns exist on the target, and the statement does not
    /// project each of them AS ITSELF: either it does not project the name at
    /// all, so a page's own rows would not carry the values the next cursor
    /// position needs, or it projects that name off something else, so
    /// ordering on it would not order on the identity column.
    #[error(
        "the tiebreak columns ({}) are not projected as themselves",
        missing.join(", ")
    )]
    TiebreakNotProjected { missing: Vec<String> },
}

/// A statement that cannot be paged at all.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PagePlanError {
    /// The statement is not a single read-only `SELECT`. The gate is
    /// `crate::validate`, the same one the executor runs, so a statement this
    /// accepts is one the executor would accept too.
    #[error("{0}")]
    Invalid(#[from] ValidationError),

    /// The statement names two or more of the six signal tables, or one
    /// beside any other table. A page cursor pins one signal snapshot and one
    /// commit token, and one signal row can join many rows of another table,
    /// so there is no page to plan.
    #[error(
        "a statement naming two signals, or a signal table beside another \
         table, cannot be paged"
    )]
    CrossSignal,

    /// The statement carries its own `LIMIT`, `OFFSET`, `FETCH`, or `TOP`. The
    /// paging tool owns the row cap; a statement-level one would either be
    /// re-applied per page (returning rows past the bound the caller set) or
    /// silently dropped.
    #[error(
        "a statement carrying its own LIMIT, OFFSET, FETCH or TOP cannot be \
         paged; the page size is the tool's row cap"
    )]
    RowLimitInStatement,

    /// The statement uses a pipe operator (`|> ...`).
    ///
    /// Every classification this module makes reads the `SELECT` body, and a
    /// pipe runs after it: it can impose a row limit, a join, a set operation,
    /// a projection, or an ordering that the body does not carry, while
    /// `Display for Query` re-emits the pipe into the derived table. The
    /// refusal is on the presence of a pipe rather than on its kind, so a kind
    /// a later sqlparser adds is refused rather than admitted unexamined.
    #[error(
        "a statement using a pipe operator cannot be paged; a pipe reshapes \
         the rows after the SELECT body a page is planned from"
    )]
    PipeOperator,

    /// There is nothing to order by: the statement carries no `ORDER BY` and
    /// the target has no row identity to impose one from.
    #[error(
        "no deterministic page exists: the statement carries no ORDER BY and \
         {target} has no row identity to impose one"
    )]
    NoOrdering { target: &'static str },

    /// `ORDER BY ALL`: the term list is not known from the text alone.
    ///
    /// Not reachable through today's front end: `DFParser`'s dialect parses
    /// `ORDER BY all` as a column reference named `all`, so the AST variant
    /// this maps is never produced. It stays a typed refusal rather than an
    /// `unreachable!()` because the alternative to a refusal here is planning
    /// a page over an ordering whose terms were never read.
    #[error("ORDER BY ALL cannot be paged")]
    OrderByAll,

    /// An `ORDER BY` term that is not a plain column reference. A keyset
    /// predicate has to name the term on the left of a comparison, and an
    /// expression term would have to be re-derived rather than read off a row.
    #[error("the ORDER BY term `{term}` is not a column reference")]
    OrderTermNotColumn { term: String },

    /// An `ORDER BY` term that names a column the statement does not project.
    #[error(
        "the ORDER BY term `{column}` is not in the projection, so a page's \
         own rows do not carry the next cursor position"
    )]
    OrderTermNotProjected { column: String },

    /// `NULLS FIRST`/`NULLS LAST` or a `WITH FILL` modifier on a term. A
    /// keyset predicate over a NULL is NULL, so neither can be reproduced by
    /// the rewrite.
    #[error("the ORDER BY option `{option}` on `{column}` cannot be paged")]
    UnsupportedOrderOption {
        column: String,
        option: &'static str,
    },

    /// A clause hanging off the `ORDER BY` itself rather than off one of its
    /// terms. `INTERPOLATE (...)` is the only spelling this dialect produces.
    ///
    /// Its sibling [`Self::UnsupportedOrderOption`] refuses the TERM-level
    /// options, which is where this refusal was missing: the clause-level one
    /// sat behind an `OrderBy { kind, .. }` pattern and was neither read nor
    /// reproduced. The rewrite drops the statement's own `ORDER BY` when it
    /// only orders, so the clause went with it, and `SELECT ts, series_id FROM
    /// samples ORDER BY ts, series_id INTERPOLATE (value AS value)` planned
    /// with a total-order claim. DataFusion refuses that statement outright,
    /// so the page was not a differently ordered answer: it was a success
    /// where the caller's own statement is an error, under semantics the
    /// caller never asked for.
    ///
    /// Raised at every depth, by [`NestedShapeGuard`] rather than by
    /// [`statement_order_terms`], because that reads the outermost `ORDER BY`
    /// alone: a clause on a subquery's ordering went into the derived table
    /// verbatim and the same false total-order claim came back one level down.
    #[error("the ORDER BY clause `{clause}` cannot be paged")]
    UnsupportedOrderingClause { clause: &'static str },

    /// A dialect clause on a `Query` at any depth that the rewrite re-emits
    /// verbatim into the derived table: ClickHouse's `SETTINGS` and `FORMAT`,
    /// a `FOR UPDATE`/`FOR SHARE` lock, and MSSQL's `FOR XML`/`FOR JSON`.
    ///
    /// `SETTINGS` is the one that shows why a wildcard over the `Query` fields
    /// is not good enough here: `SETTINGS limit = 2` is a row limit under a
    /// name [`Self::RowLimitInStatement`] does not recognise, so the statement
    /// that caps its own rows was reported as a pageable total order. `FORMAT`
    /// reshapes the result, `FOR XML`/`FOR JSON` collapse it into one value,
    /// and a lock clause is not a read. All four are inert against today's
    /// engine only because DataFusion's planner drops what it does not
    /// implement, which is not a property of this planner to rely on.
    #[error("the `{clause}` clause cannot be paged")]
    UnsupportedQueryClause { clause: &'static str },

    /// An `ORDER BY` term the text does not prove NON NULL.
    ///
    /// Refusing the `NULLS FIRST`/`NULLS LAST` spellings is not enough:
    /// omitting the option does not remove NULLs from the sequence, it leaves
    /// their position to a session default. A keyset comparison against a NULL
    /// is NULL, so every row whose term is NULL matches no disjunct and lands
    /// on no page, which is a dropped row rather than a mis-ordered one. See
    /// the module docs for what counts as proof of NON NULL here.
    #[error(
        "the ORDER BY term `{column}` is not known to be NON NULL, and a \
         keyset comparison against NULL selects no rows, so the rows whose \
         `{column}` is NULL would appear on no page"
    )]
    OrderTermNullable { column: String },

    /// An `ORDER BY` term whose nullability the text does not settle either
    /// way.
    ///
    /// Distinct from [`Self::OrderTermNullable`], which says the term CAN be
    /// NULL, and the distinction is the caller's repair. A caller told that
    /// `count(*)` "is not known to be NON NULL" has nothing to fix and no way
    /// to tell a planner gap from a real hazard; a caller told which link of
    /// the proof is missing can rewrite around it, by ordering on a schema
    /// column rather than a declared one, or by lifting the term out of a
    /// derived table.
    #[error(
        "the ORDER BY term `{column}` cannot be proved NON NULL from the statement \
         text ({reason}), and a keyset comparison against NULL selects no rows, so \
         the rows whose `{column}` is NULL would appear on no page"
    )]
    OrderTermNullabilityUnknown {
        column: String,
        reason: &'static str,
    },

    /// An `ORDER BY` term whose values a [`ResumeValue`] cannot carry.
    ///
    /// The second clause of the one rule in the module docs. A page's cursor
    /// position is the previous page's last row read back as a resume tuple,
    /// so a term whose value cannot be read back into a variant cannot be
    /// resumed at: the caller either cannot build the second page's position
    /// at all, or builds it out of something that is not the ordered value.
    ///
    /// Two shapes fail it. A type with no variant at all: `samples.labels` and
    /// the four `attrs` columns, all of them `Map` or `Dictionary`. And a type
    /// whose variant does not cover it, which is every float column, because
    /// `Float64` admits NaN and the infinities and
    /// [`Self::NonFiniteResumeValue`] refuses all three. `samples.value` is
    /// the reachable case of the second shape.
    #[error(
        "the ORDER BY term `{column}` has values no resume position can carry \
         ({kind}), so a page ending on one would mint no cursor and every row \
         after it would appear on no page"
    )]
    OrderTermNotRepresentable { column: String, kind: String },

    /// An `ORDER BY` term whose value is computed from rows other than its
    /// own (an aggregate, a window function, or a subquery, anywhere in the
    /// expression the term names or is) and that is not proven NON NULL:
    /// anything but `count(...)` and a `min`, `max`, integer `sum` or integer
    /// `avg` that `aggregate_proof` proves, and a `count` over a `ROWS` frame or a
    /// named window.
    ///
    /// Not a refusal of the statement, and the paging tool does not answer it
    /// as one: like [`Self::NoOrdering`], it says the statement has no
    /// position a cursor can resume from, so it runs as written and its first
    /// page carries no cursor. `sum`, `min`, `max` and `avg` are NULL over an
    /// empty input, and a keyset predicate resumed at NULL selects nothing; a
    /// window function other than `count` and a subquery are not read for
    /// nullability at all.
    #[error(
        "the ORDER BY term `{term}` is computed from rows other than its own \
         (an aggregate, a window function or a subquery) and is not proven \
         non-null, so no cursor is minted on it; count(...) is, and so are min, max, \
         and an integer sum or avg over a NOT NULL column under a plain GROUP BY"
    )]
    OrderTermFromOtherRows { term: String },

    /// `SELECT ... INTO ...` at any depth.
    ///
    /// The page statement re-emits the caller's text verbatim into a derived
    /// table, so the `INTO` is re-emitted with it and every page of the walk
    /// would try to create the same table again. Refused at every depth for
    /// the same reason a nested row limit is: an inner `Query` is re-emitted
    /// as faithfully as the outer one.
    #[error(
        "a statement carrying SELECT ... INTO cannot be paged; every page \
         re-emits the INTO and would write the table again"
    )]
    SelectInto,

    /// The resume tuple does not have one value per effective term.
    #[error("the resume position has {found} values for {expected} ORDER BY terms")]
    ResumeArity { expected: usize, found: usize },

    /// A resume value whose variant is not the one its term's proven type
    /// takes. `position` counts from 1, in [`PagePlan::order_by`] order.
    ///
    /// Every effective term's type is proven before a tuple is read, and the
    /// tuple is checked against those types at every position before it is
    /// rendered. A value of another variant renders a literal of another type,
    /// which the engine would coerce under rules this planner does not choose,
    /// or refuse.
    #[error(
        "resume value {position} is {found}, but the ORDER BY term `{column}` at \
         that position takes {expected}"
    )]
    ResumeValueTypeMismatch {
        position: usize,
        column: String,
        expected: String,
        found: String,
    },

    /// A NaN or infinite resume value. Neither has a SQL literal to splice, so
    /// there is no page to plan rather than a page that is wrong by a row.
    #[error("a resume value is not finite, so it has no SQL literal")]
    NonFiniteResumeValue,
}

/// One value of a resume tuple: the previous page's last row, one value per
/// effective `ORDER BY` term.
///
/// A typed value rather than caller-supplied literal text. The rewrite splices
/// these into a statement, and a `String` of SQL would put the caller in
/// control of that statement's text.
///
/// There is no NULL variant, which is deliberate: every comparison against
/// NULL is NULL, so a keyset predicate resumed at a NULL selects no rows at
/// all. A term that can be NULL cannot be paged by this form at all, which is
/// why [`PagePlanError::OrderTermNullable`] refuses one before a resume tuple
/// is ever rendered against it. [`PagePlanError::UnsupportedOrderOption`]
/// refuses the `NULLS FIRST`/`NULLS LAST` spellings on top of that, but it is
/// not what closes this hole: an omitted option still leaves NULL rows in the
/// sequence.
#[derive(Debug, Clone, PartialEq)]
pub enum ResumeValue {
    /// A signed integer column.
    Int(i64),
    /// An unsigned integer column (`generation`, `writer_seq`).
    UInt(u64),
    /// A boolean column (a declared `Bool` attribute).
    Bool(bool),
    /// A float column (`value`). NaN and the infinities are refused.
    Float(f64),
    /// A string column, rendered as a single-quoted literal with `'` doubled.
    Str(String),
    /// A nanosecond event time (`ts`, `start_ts`, `ts_ns`), rendered as an
    /// `arrow_cast` into the column's own `Timestamp(Nanosecond, None)` type
    /// so the comparison needs no coercion and no calendar formatting.
    TimestampNanos(i64),
    /// A variable-width binary column, rendered as a hex `decode`.
    Binary(Vec<u8>),
    /// A fixed-width binary column (`series_id`, `trace_id`, `span_id`),
    /// rendered as the same `decode` cast to the width of the value given.
    FixedSizeBinary(Vec<u8>),
}

impl ResumeValue {
    /// This value as a SQL literal expression.
    fn render(&self) -> Result<String, PagePlanError> {
        Ok(match self {
            ResumeValue::Int(v) => v.to_string(),
            ResumeValue::UInt(v) => v.to_string(),
            ResumeValue::Bool(v) => if *v { "TRUE" } else { "FALSE" }.to_string(),
            ResumeValue::Float(v) => {
                if !v.is_finite() {
                    return Err(PagePlanError::NonFiniteResumeValue);
                }
                // `{:?}`, not `{}`: Debug for f64 prints the shortest text that
                // round-trips to the same bits, and this repo compares floats
                // by bit pattern.
                format!("{v:?}")
            }
            ResumeValue::Str(s) => format!("'{}'", s.replace('\'', "''")),
            ResumeValue::TimestampNanos(ns) => {
                format!("arrow_cast({ns}, 'Timestamp(Nanosecond, None)')")
            }
            ResumeValue::Binary(bytes) => format!("decode('{}', 'hex')", hex::encode(bytes)),
            ResumeValue::FixedSizeBinary(bytes) => format!(
                "arrow_cast(decode('{}', 'hex'), 'FixedSizeBinary({})')",
                hex::encode(bytes),
                bytes.len()
            ),
        })
    }

    /// This value's variant, as [`PagePlanError::ResumeValueTypeMismatch`]
    /// names it.
    fn variant_label(&self) -> String {
        match self {
            ResumeValue::Int(_) => "Int".to_string(),
            ResumeValue::UInt(_) => "UInt".to_string(),
            ResumeValue::Bool(_) => "Bool".to_string(),
            ResumeValue::Float(_) => "Float".to_string(),
            ResumeValue::Str(_) => "Str".to_string(),
            ResumeValue::TimestampNanos(_) => "TimestampNanos".to_string(),
            ResumeValue::Binary(_) => "Binary".to_string(),
            ResumeValue::FixedSizeBinary(bytes) => format!("FixedSizeBinary({})", bytes.len()),
        }
    }
}

/// The [`ResumeValue`] variant that carries every value of a proven order
/// term, as [`cursor_support`] and [`expression_cursor_support`] prove it.
///
/// No column type plans as a float kind: a float column admits NaN and the
/// infinities. [`ResumeKind::FiniteFloat`] is reached only through
/// [`aggregate_proof`], for an `avg` over an exact integer column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResumeKind {
    Int,
    UInt,
    Bool,
    Str,
    TimestampNanos,
    Binary,
    /// With the column's byte width, which the value's length must equal.
    FixedSizeBinary(i32),
    /// A finite [`ResumeValue::Float`]: the `Float64` of an `avg` over an
    /// exact integer column, which is never NaN or infinite.
    FiniteFloat,
}

impl ResumeKind {
    /// Whether `value` is this kind's variant.
    pub(crate) fn admits(self, value: &ResumeValue) -> bool {
        match (self, value) {
            (ResumeKind::Int, ResumeValue::Int(_))
            | (ResumeKind::UInt, ResumeValue::UInt(_))
            | (ResumeKind::Bool, ResumeValue::Bool(_))
            | (ResumeKind::Str, ResumeValue::Str(_))
            | (ResumeKind::TimestampNanos, ResumeValue::TimestampNanos(_))
            | (ResumeKind::Binary, ResumeValue::Binary(_)) => true,
            (ResumeKind::FixedSizeBinary(width), ResumeValue::FixedSizeBinary(bytes)) => {
                i32::try_from(bytes.len()).is_ok_and(|len| len == width)
            }
            (ResumeKind::FiniteFloat, ResumeValue::Float(v)) => v.is_finite(),
            _ => false,
        }
    }

    /// This kind as [`PagePlanError::ResumeValueTypeMismatch`] names it, in
    /// the same spelling as [`ResumeValue::variant_label`], except
    /// `FiniteFloat`, which only a finite `Float` matches.
    fn label(self) -> String {
        match self {
            ResumeKind::Int => "Int".to_string(),
            ResumeKind::UInt => "UInt".to_string(),
            ResumeKind::Bool => "Bool".to_string(),
            ResumeKind::Str => "Str".to_string(),
            ResumeKind::TimestampNanos => "TimestampNanos".to_string(),
            ResumeKind::Binary => "Binary".to_string(),
            ResumeKind::FixedSizeBinary(width) => format!("FixedSizeBinary({width})"),
            ResumeKind::FiniteFloat => "FiniteFloat".to_string(),
        }
    }
}

/// Refuse a resume tuple unless it has one value per term and each value is
/// the variant its term's proven kind takes. `kinds` is in `terms` order.
fn check_resume_types(
    terms: &[OrderTerm],
    kinds: &[ResumeKind],
    tuple: &[ResumeValue],
) -> Result<(), PagePlanError> {
    if terms.len() != tuple.len() {
        return Err(PagePlanError::ResumeArity {
            expected: terms.len(),
            found: tuple.len(),
        });
    }
    for (index, ((term, kind), value)) in terms.iter().zip(kinds).zip(tuple).enumerate() {
        if !kind.admits(value) {
            return Err(PagePlanError::ResumeValueTypeMismatch {
                position: index + 1,
                column: term.column.clone(),
                expected: kind.label(),
                found: value.variant_label(),
            });
        }
    }
    Ok(())
}

/// Where the previous page stopped: its last row's values, in the order of the
/// [`PagePlan::order_by`] the page was taken under.
#[derive(Debug, Clone, PartialEq)]
pub struct ResumePosition {
    pub tuple: Vec<ResumeValue>,
}

impl ResumePosition {
    /// A position from one value per term.
    pub fn new(tuple: Vec<ResumeValue>) -> Self {
        ResumePosition { tuple }
    }
}

/// One page's plan: what to execute, what ordering it runs under, and whether
/// that ordering admits a strict keyset predicate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PagePlan {
    /// The statement to execute for this page.
    pub statement: String,
    /// The effective ordering, in term order: the statement's own terms
    /// followed by whatever [`Self::tiebreak_appended`] names.
    pub order_by: Vec<OrderTerm>,
    /// The columns this planner appended to the statement's own `ORDER BY`,
    /// in the order they were appended. Empty when the statement's own
    /// ordering already determined the sequence, and when nothing could make
    /// it total, except that a `samples` statement which lacks only the
    /// `temporality` column gets the rest of the row identity while
    /// [`Self::not_total`] stays set.
    pub tiebreak_appended: Vec<String>,
    /// Why [`Self::order_by`] is not a total order, or `None` when it is.
    pub not_total: Option<NotTotalOrder>,
    /// Whether one of the statement's own order terms is computed from other
    /// rows (a `count`, `min`, `max`, integer `sum` or integer `avg`, the such
    /// terms that plan): its value
    /// moves when a row lands in the segments the walk reads, so a later page
    /// is exact only over the segment set page one resolved (ADR-1374, pinned
    /// segment set amendment). A tiebreak column never sets it.
    pub order_from_other_rows: bool,
    /// The proven kind of each [`Self::order_by`] term, in term order.
    resume_kinds: Vec<ResumeKind>,
}

impl PagePlan {
    /// Whether the effective ordering uniquely determines the row sequence.
    /// True is what D5 requires before a cursor with a strict keyset predicate
    /// may be minted.
    pub fn total_order(&self) -> bool {
        self.not_total.is_none()
    }

    /// Whether `tuple` would be accepted as a [`ResumePosition`] for this
    /// plan: one value per [`Self::order_by`] term, each the variant that
    /// term's proven kind takes. The same check [`plan_page`] applies to a
    /// resume position, answered before a cursor carrying `tuple` is minted.
    pub fn admits_resume(&self, tuple: &[ResumeValue]) -> bool {
        tuple.len() == self.resume_kinds.len()
            && self
                .resume_kinds
                .iter()
                .zip(tuple)
                .all(|(kind, value)| kind.admits(value))
    }
}

/// Plan one page of `sql`, resuming after `resume` when one is given.
///
/// See the module docs for the rewrite's shape and for what total order means
/// here. Pure text-to-text: nothing is resolved, planned, or executed.
pub fn plan_page(sql: &str, resume: Option<&ResumePosition>) -> Result<PagePlan, PagePlanError> {
    // The security gate first, exactly as the executor runs it, so this
    // function never rewrites a statement the executor would refuse.
    validate_query(sql)?;
    let query = parse_query(sql)?;

    // Before anything else reads the `SELECT` body: a pipe operator makes that
    // body an incomplete description of the statement, a row limit at any depth
    // re-evaluates per page, and an `INTO` writes a table per page. So every
    // check below either answers about the wrong rows, answers about rows that
    // change under it, or answers about a statement that is not a read.
    reject_nested_unpageable_clauses(&query)?;

    let target = page_target(sql)?;
    // The one resolution from an output name to what the text proves it holds.
    // Every check below goes through it; none of them looks a name up for
    // itself.
    let names = OutputResolution::of(&query, target);

    let (mut terms, order_from_other_rows) = statement_order_terms(&query, &names)?;
    for term in &terms {
        if matches!(names.resolve(&term.column), Provenance::NotProjected) {
            return Err(PagePlanError::OrderTermNotProjected {
                column: term.column.clone(),
            });
        }
    }

    let (tiebreak_appended, not_total) = tiebreak(&query, target, &names, &terms);
    for column in &tiebreak_appended {
        terms.push(OrderTerm::ascending(column.clone()));
    }
    if terms.is_empty() {
        return Err(PagePlanError::NoOrdering {
            target: target.describe(),
        });
    }
    // Every effective term, the appended tiebreak included. One rule in two
    // clauses (see the module docs): a term participates only if the text
    // proves it NON NULL, and a `ResumeValue` variant carries every value its
    // column admits, exactly. Both fail the same way, by leaving a row on no
    // page with no error raised.
    let mut kinds = Vec::with_capacity(terms.len());
    for term in &terms {
        match term_admissibility(&names, &term.column) {
            TermProof::Admissible(kind) => kinds.push(kind),
            TermProof::Nullable => {
                return Err(PagePlanError::OrderTermNullable {
                    column: term.column.clone(),
                });
            }
            TermProof::NotRepresentable(kind) => {
                return Err(PagePlanError::OrderTermNotRepresentable {
                    column: term.column.clone(),
                    kind,
                });
            }
            TermProof::Unproven(reason) => {
                return Err(PagePlanError::OrderTermNullabilityUnknown {
                    column: term.column.clone(),
                    reason,
                });
            }
        }
    }

    if let Some(position) = resume {
        check_resume_types(&terms, &kinds, &position.tuple)?;
    }
    let statement = render_statement(&query, &terms, resume)?;
    Ok(PagePlan {
        statement,
        order_by: terms,
        tiebreak_appended,
        not_total,
        order_from_other_rows,
        resume_kinds: kinds,
    })
}

/// The single `Statement::Query` of `sql`. Every other shape is unreachable:
/// [`validate_query`] has already accepted the text, and it accepts exactly one
/// statement and only a `Statement::Query`.
fn parse_query(sql: &str) -> Result<Query, PagePlanError> {
    // The complexity guard runs here as part of the parse rather than on the
    // claim that `validate` already ran over this text: the rewrites below walk
    // the tree once per level, and the guard being somebody else's job is how
    // it came to be missing from a parse site in the first place (issue #1760).
    // The scan stops one token past the bound, so text that already passed
    // `validate` pays a bounded rescan and nothing else.
    let statements = crate::complexity_guard::parse_guarded(sql)
        .map_err(|e| PagePlanError::Invalid(ValidationError::from(e)))?;
    match statements.front() {
        Some(DFStatement::Statement(inner)) => match inner.as_ref() {
            Statement::Query(query) => Ok(query.as_ref().clone()),
            _ => Err(PagePlanError::Invalid(ValidationError::NotReadOnly {
                kind: "the statement",
            })),
        },
        _ => Err(PagePlanError::Invalid(ValidationError::Empty)),
    }
}

/// Refuse a pipe operator, a row limit and a `SELECT ... INTO` wherever any of
/// them sits, not only on the outermost `Query`.
///
/// The first two used to be read off the top-level `Query` alone, which made a
/// pipe or a limit on any inner query invisible: a subquery in `WHERE`, a scalar
/// subquery in the projection, a derived table in `FROM`, an arm of a set
/// operation, and a CTE all carry their own `Query`, and `Display for Query`
/// re-emits every one of them verbatim into the derived table the rewrite
/// wraps. An inner `LIMIT 5` then re-evaluates against a fresh arbitrary five
/// rows on every page, so consecutive pages of one cursor are pages of
/// different results, with `not_total: None` reported for the whole thing.
///
/// Every nested row limit is refused, including one whose own subquery is
/// totally ordered and therefore picks the same rows every time. Telling those
/// apart means reading each inner query's ordering and proving it total, which
/// is a design change; this is a correctness fix, so the conservative refusal
/// is the decision.
///
/// `SELECT ... INTO` is refused on the same reasoning one level down: it is a
/// write, and the wrap re-emits it once per page.
///
/// The `SELECT ... INTO` and lock-clause arms are reached only by a direct
/// call: `plan_page` runs `validate_query` first, which refuses both.
///
/// The pipe check is keyed on a pipe being PRESENT rather than on a list of
/// pipe kinds, so a kind a later sqlparser adds fails closed.
fn reject_nested_unpageable_clauses(query: &Query) -> Result<(), PagePlanError> {
    let mut found: Option<PagePlanError> = None;
    let _ = query.visit(&mut NestedShapeGuard { found: &mut found });
    match found {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

struct NestedShapeGuard<'a> {
    found: &'a mut Option<PagePlanError>,
}

impl Visitor for NestedShapeGuard<'_> {
    type Break = ();

    /// Read every field of the `Query`, naming each one, for the same reason
    /// [`shape_of`] names every field of the `SELECT` body: this was the other
    /// place the rewrite decided about a node from a subset of it. It read
    /// three of the ten fields, and the four dialect clauses it did not read
    /// are re-emitted verbatim by `Display for Query` into the derived table.
    ///
    /// `order_by` is read here for its `INTERPOLATE` alone, which is the one
    /// part of an ordering this module refuses rather than reproduces. The
    /// terms are [`statement_order_terms`]'s, and that reads the outermost
    /// `Query` only.
    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        let Query {
            // Each CTE carries its own `Query`, which this same visitor
            // reaches on its own; a statement carrying a `WITH` at the top is
            // separately outside the row-identity claim
            // (`non_identity_shape`).
            with: _,
            // Visited in turn. Its `SELECT` bodies are `pre_visit_select`
            // below, which is where `TOP` and `INTO` are read.
            body: _,
            // The ordering ITSELF is not this guard's business: the outermost
            // one is the effective ordering, read by `statement_order_terms`,
            // and an inner one is re-emitted verbatim, so every page runs the
            // same ordering over the same rows. Its `INTERPOLATE` is, because
            // that clause is refused rather than reproduced and only the
            // outermost `OrderBy` reaches `statement_order_terms`.
            order_by,
            limit_clause,
            fetch,
            locks,
            for_clause,
            settings,
            format_clause,
            pipe_operators,
        } = query;

        if !pipe_operators.is_empty() {
            *self.found = Some(PagePlanError::PipeOperator);
            return ControlFlow::Break(());
        }
        if limit_clause.is_some() || fetch.is_some() {
            *self.found = Some(PagePlanError::RowLimitInStatement);
            return ControlFlow::Break(());
        }
        // ClickHouse's `SETTINGS` first, because it is the one that carries a
        // row limit (`SETTINGS limit = 2`) under a name the check above does
        // not recognise.
        let clause = if settings.is_some() {
            Some("SETTINGS")
        } else if format_clause.is_some() {
            Some("FORMAT")
        } else if !locks.is_empty() {
            Some("FOR UPDATE/FOR SHARE")
        } else if for_clause.is_some() {
            Some("FOR XML/FOR JSON")
        } else {
            None
        };
        if let Some(clause) = clause {
            *self.found = Some(PagePlanError::UnsupportedQueryClause { clause });
            return ControlFlow::Break(());
        }
        // Last, so the clause a statement spells alongside this one still
        // reports itself: `SETTINGS limit = 2` is the row limit, and naming
        // the `INTERPOLATE` instead would point the caller at the wrong repair.
        if order_by.as_ref().is_some_and(|o| o.interpolate.is_some()) {
            *self.found = Some(PagePlanError::UnsupportedOrderingClause {
                clause: "INTERPOLATE",
            });
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// `TOP` and `INTO` hang off the `SELECT` body rather than the `Query`,
    /// and an arm of a set operation is a bare `SetExpr::Select` with no
    /// `Query` of its own, so they need their own hook to be seen in every
    /// position.
    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        if select.top.is_some() {
            *self.found = Some(PagePlanError::RowLimitInStatement);
            return ControlFlow::Break(());
        }
        if select.into.is_some() {
            *self.found = Some(PagePlanError::SelectInto);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

/// The table a page is taken over, for the row-identity question alone.
///
/// Mirrors `SqlExecutor::target_signal`'s mapping of the `FROM` clause,
/// including its CTE handling (both read `referenced_base_tables`) and its
/// refusal of a statement naming two tables. It does not reuse `TargetSignal`
/// because the distinction that matters here is not the signal: it is whether
/// the target has a row identity, and whether it has a real table at all (a
/// constant statement resolves as metrics and has neither).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageTarget {
    /// The `samples` table, the one target with a row identity.
    Samples,
    /// One of the five tables that have none.
    NoIdentity(&'static str),
    /// A statement naming no real table (`SELECT 1`, or one whose only source
    /// is a CTE over no base table).
    NoTable,
}

impl PageTarget {
    /// The table this target's rows come from, or `None` for a statement with
    /// no base table.
    fn table_name(self) -> Option<&'static str> {
        match self {
            PageTarget::Samples => Some(SAMPLES_TABLE),
            PageTarget::NoIdentity(table) => Some(table),
            PageTarget::NoTable => None,
        }
    }

    /// This target as a refusal message names it.
    fn describe(self) -> &'static str {
        self.table_name()
            .unwrap_or("a statement with no base table")
    }
}

fn page_target(sql: &str) -> Result<PageTarget, PagePlanError> {
    let tables = referenced_base_tables(sql)?;
    let named: Vec<PageTarget> = [
        (SAMPLES_TABLE, PageTarget::Samples),
        (LOGS_TABLE, PageTarget::NoIdentity(LOGS_TABLE)),
        (SPANS_TABLE, PageTarget::NoIdentity(SPANS_TABLE)),
        (ALERTS_TABLE, PageTarget::NoIdentity(ALERTS_TABLE)),
        (AUDIT_TABLE, PageTarget::NoIdentity(AUDIT_TABLE)),
        (EXEMPLARS_TABLE, PageTarget::NoIdentity(EXEMPLARS_TABLE)),
    ]
    .into_iter()
    .filter(|(name, _)| tables.contains(*name))
    .map(|(_, target)| target)
    .collect();
    match named.as_slice() {
        // A statement naming only Parquet tables has no signal snapshot to
        // page over.
        [] => Ok(PageTarget::NoTable),
        [one] if tables.len() == 1 => Ok(*one),
        _ => Err(PagePlanError::CrossSignal),
    }
}

/// The one resolution from an output name of the statement to what the text
/// PROVES that name is built from, and the only way to ask the question.
///
/// The internals are private to this module for a structural reason rather
/// than a stylistic one. Three rounds of fixes to one defect class each
/// converted ONE consumer to a provenance check and left another matching the
/// raw output name itself, so the same wrong answer came back through a
/// different door: the nullability prover was gated on whether the `FROM`
/// relation is the target base table, while the tiebreak went on proving row
/// identity by looking the string `"series_id"` up among the output names,
/// which any alias may take (`SELECT ts, value AS series_id FROM samples`
/// reported a total order over `(ts, value)`, which is not a key, and a walk
/// over it left a row on no page).
///
/// So nothing in here hands a consumer a name to look up for itself:
/// [`OutputResolution::resolve`] is the only entry point, a [`Provenance`] is
/// the only thing it returns, and a consumer that wants a base column has to
/// name the one variant that carries one. Adopting the resolution in some
/// consumers and not others does not compile.
mod resolution {
    use std::collections::{BTreeMap, BTreeSet};

    use datafusion::arrow::datatypes::Field;
    use datafusion::sql::sqlparser::ast::{
        Expr as SqlExpr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
        FunctionArguments, GroupByExpr, Query, SelectItem, SetExpr, WildcardAdditionalOptions,
    };

    use super::{
        PageTarget, Relation, bare_name, column_of, grouping_can_null_a_grouping_column,
        ident_name, relation_of, table_schema, unproven,
    };

    /// What the statement's text proves one of its output names is built
    /// from.
    pub(super) enum Provenance<'a> {
        /// A genuine column of the target base table: the value under this
        /// output name IS the value of `column` in `table`'s public schema.
        ///
        /// The only variant that carries row identity. A uniqueness claim
        /// about a set of the scan's columns carries to the output only for
        /// names that resolve to those columns themselves, so
        /// [`super::tiebreak`] may claim identity here and nowhere else.
        BaseColumn {
            table: &'static str,
            column: &'a str,
        },
        /// A computed expression, carried in full. No schema describes it and
        /// no row identity attaches to it, but the expression alone settles
        /// some nullability cases outright: a literal is NON NULL wherever it
        /// is selected from.
        Expression(&'a SqlExpr),
        /// The statement projects this name and the text does not say what it
        /// is built from, for this reason.
        Opaque(&'static str),
        /// The statement does not project this name at all.
        NotProjected,
    }

    /// What one output column of a `SELECT` list is built from, as far as the
    /// text says.
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum OutputSource {
        /// A bare reference to this column of the `FROM` relation, under its
        /// own name or an alias.
        Column(String),
        /// A computed expression, carried rather than discarded. Boxed: a
        /// sqlparser `Expr` is an order of magnitude larger than the other
        /// variants, and one is held per projected output name.
        Expression(Box<SqlExpr>),
        /// An output name the projection gives twice from different sources.
        /// Which of them an order term means is not readable from the text.
        Ambiguous,
        /// A name a projection item declares while what it holds is not
        /// readable from the text (a multi-alias item's expansion).
        Unmodelled(&'static str),
    }

    /// How a name the projection does not declare explicitly is answered.
    enum Rest {
        /// Nothing else projects a name, so an undeclared one is not
        /// projected.
        Nothing,
        /// A wildcard projects every column of the `FROM` relation under its
        /// own name, except the ones `removed` names (an `EXCEPT`, an
        /// `EXCLUDE`, or a `REPLACE` that supplies its own value instead).
        Wildcard { removed: BTreeSet<String> },
        /// The projected names are not readable from the text, for this
        /// reason.
        Unreadable(&'static str),
    }

    /// What the statement projects, as far as its text says.
    struct Projection {
        /// The names the projection declares, with what each is built from.
        /// An item that declares none -- a bare expression with no alias --
        /// contributes nothing.
        declared: BTreeMap<String, OutputSource>,
        /// How a name absent from `declared` is answered.
        rest: Rest,
    }

    /// Whether an output name that is a bare column reference may be resolved
    /// against the target table's public schema at all.
    ///
    /// Sound only when the `FROM` relation IS that base table under its own
    /// column names: otherwise the schema answers about a column the ordered
    /// value did not come from, and a NOT NULL declaration there says nothing
    /// about the value.
    enum Basis {
        /// Bare column references resolve against this table's public schema.
        Table(&'static str),
        /// They do not, for this reason, which the refusal quotes.
        Unresolvable(&'static str),
    }

    pub(super) struct OutputResolution {
        projection: Projection,
        basis: Basis,
        /// Whether every output row is one group of a plain `GROUP BY`, so
        /// that each row's aggregates are computed over at least one input
        /// row ([`groups_of`]).
        groups: bool,
    }

    impl OutputResolution {
        /// Read `query`'s projection and `FROM` relation once.
        pub(super) fn of(query: &Query, target: PageTarget) -> Self {
            OutputResolution {
                projection: projection_of(query),
                basis: basis_of(query, target),
                groups: groups_of(query),
            }
        }

        /// The schema field of the column a grouped aggregate call reads, when
        /// the text proves the call sees at least one value of it in every
        /// group: the `FROM` relation is the target table under its own
        /// column names, the statement groups by a plain `GROUP BY`, the call
        /// carries no clause that drops rows or values from its input, and
        /// its one argument is a bare column the static schema declares NOT
        /// NULL. `DISTINCT` removes duplicates and never the last value, so
        /// it is allowed.
        ///
        /// The argument is looked up in the schema directly, never through
        /// the projection: an aggregate's argument names a column of the
        /// `FROM` relation even where an output alias shares its name.
        ///
        /// Every refusal names the link of the proof that is missing.
        pub(super) fn aggregate_argument(
            &self,
            function: &Function,
        ) -> Result<Field, &'static str> {
            let table = match self.basis {
                Basis::Table(table) => table,
                Basis::Unresolvable(reason) => return Err(reason),
            };
            if !self.groups {
                return Err(unproven::AGGREGATE_UNGROUPED);
            }
            let Function {
                // The caller has already matched the name.
                name: _,
                uses_odbc_syntax: _,
                parameters,
                args,
                filter,
                null_treatment,
                over,
                within_group,
            } = function;
            if filter.is_some()
                || over.is_some()
                || null_treatment.is_some()
                || !within_group.is_empty()
                || !matches!(parameters, FunctionArguments::None)
            {
                return Err(unproven::AGGREGATE_FILTERED);
            }
            let FunctionArguments::List(FunctionArgumentList {
                duplicate_treatment: _,
                args,
                clauses,
            }) = args
            else {
                return Err(unproven::AGGREGATE_ARGUMENT_NOT_A_COLUMN);
            };
            if !clauses.is_empty() {
                return Err(unproven::AGGREGATE_FILTERED);
            }
            let [FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr::Identifier(ident)))] =
                args.as_slice()
            else {
                return Err(unproven::AGGREGATE_ARGUMENT_NOT_A_COLUMN);
            };
            let schema = table_schema(table).ok_or(unproven::NO_PUBLIC_SCHEMA)?;
            let field = schema
                .field_with_name(&ident_name(ident))
                .map_err(|_| unproven::NOT_A_SCHEMA_COLUMN)?;
            if field.is_nullable() {
                return Err(unproven::AGGREGATE_ARGUMENT_NULLABLE);
            }
            Ok(field.clone())
        }

        /// What the text proves the output name `name` is built from.
        pub(super) fn resolve<'r>(&'r self, name: &'r str) -> Provenance<'r> {
            match self.projection.source_of(name) {
                Source::Column(column) => match self.basis {
                    Basis::Table(table) => Provenance::BaseColumn { table, column },
                    Basis::Unresolvable(reason) => Provenance::Opaque(reason),
                },
                Source::Expression(expr) => Provenance::Expression(expr),
                Source::Opaque(reason) => Provenance::Opaque(reason),
                Source::Absent => Provenance::NotProjected,
            }
        }

        /// The one output name the projection declares as exactly `expr`,
        /// compared by its rendered text, or `None` when no name or more than
        /// one does.
        pub(super) fn name_defined_as(&self, expr: &SqlExpr) -> Option<&str> {
            let written = expr.to_string();
            let mut names =
                self.projection
                    .declared
                    .iter()
                    .filter_map(|(name, source)| match source {
                        OutputSource::Expression(defining) if defining.to_string() == written => {
                            Some(name.as_str())
                        }
                        _ => None,
                    });
            let name = names.next()?;
            names.next().is_none().then_some(name)
        }
    }

    /// What the projection alone says, before the `FROM` relation is
    /// consulted. Private: a `Column` here is a name in the `FROM` relation,
    /// which is the target table's own column only once [`Basis`] says so,
    /// and that pairing is what [`OutputResolution::resolve`] exists to make
    /// unskippable.
    enum Source<'a> {
        Column(&'a str),
        Expression(&'a SqlExpr),
        Opaque(&'static str),
        Absent,
    }

    impl Projection {
        fn source_of<'p>(&'p self, name: &'p str) -> Source<'p> {
            if let Some(source) = self.declared.get(name) {
                // A wildcard that still projects a declared name gives the
                // statement two output columns of it.
                if let Rest::Wildcard { removed } = &self.rest
                    && !removed.contains(name)
                {
                    return Source::Opaque(unproven::AMBIGUOUS_NAME);
                }
                return match source {
                    OutputSource::Column(column) => Source::Column(column.as_str()),
                    OutputSource::Expression(expr) => Source::Expression(expr),
                    OutputSource::Ambiguous => Source::Opaque(unproven::AMBIGUOUS_NAME),
                    OutputSource::Unmodelled(reason) => Source::Opaque(reason),
                };
            }
            match &self.rest {
                Rest::Nothing => Source::Absent,
                Rest::Wildcard { removed } if removed.contains(name) => Source::Absent,
                Rest::Wildcard { .. } => Source::Column(name),
                Rest::Unreadable(reason) => Source::Opaque(reason),
            }
        }
    }

    /// Read the whole `SELECT` list, wildcard included.
    ///
    /// The wildcard is not a stopping point. It used to return outright, so a
    /// projection item AFTER one was never read and a name the wildcard
    /// removed and a later item redefined resolved to the base column of that
    /// name: `SELECT * EXCEPT (ts), nullif(value, 0) AS ts FROM samples
    /// ORDER BY ts` proved `ts` NON NULL off `samples.ts` while the ordered
    /// value was `nullif(value, 0)`, and delivered one of three rows.
    fn projection_of(query: &Query) -> Projection {
        let SetExpr::Select(select) = query.body.as_ref() else {
            return Projection {
                declared: BTreeMap::new(),
                rest: Rest::Unreadable(unproven::SET_OPERATION),
            };
        };
        let mut declared: BTreeMap<String, OutputSource> = BTreeMap::new();
        let mut rest = Rest::Nothing;
        let mut wildcards = 0usize;
        for item in &select.projection {
            match item {
                SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options) => {
                    wildcards += 1;
                    rest = if wildcards > 1 {
                        // Two wildcards project one relation's columns twice
                        // over, so which output column a name means is not
                        // readable from the text.
                        Rest::Unreadable(unproven::SEVERAL_WILDCARDS)
                    } else {
                        wildcard_rest(options)
                    };
                    for (name, source) in wildcard_replacements(options) {
                        record(&mut declared, name, source);
                    }
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let source = match column_of(expr) {
                        Some(name) => OutputSource::Column(name),
                        None => OutputSource::Expression(Box::new(expr.clone())),
                    };
                    record(&mut declared, ident_name(alias), source);
                }
                SelectItem::UnnamedExpr(expr) => {
                    if let Some(column) = column_of(expr) {
                        record(&mut declared, column.clone(), OutputSource::Column(column));
                    }
                }
                // A multi-alias item declares these names over an expansion
                // this planner does not model, so each is recorded as a name
                // it holds nothing readable for rather than left out: left
                // out, a wildcard beside it would answer for the name with
                // the base column of that name.
                SelectItem::ExprWithAliases { aliases, .. } => {
                    for alias in aliases {
                        record(
                            &mut declared,
                            ident_name(alias),
                            OutputSource::Unmodelled(unproven::MULTI_ALIAS),
                        );
                    }
                }
            }
        }
        Projection { declared, rest }
    }

    /// A name the projection gives twice is ambiguous even when both sources
    /// are columns, so it degrades rather than resolving to whichever item
    /// came last.
    fn record(declared: &mut BTreeMap<String, OutputSource>, name: String, source: OutputSource) {
        let entry = declared.entry(name).or_insert_with(|| source.clone());
        if *entry != source {
            *entry = OutputSource::Ambiguous;
        }
    }

    /// What a wildcard leaves for the names no projection item declares.
    ///
    /// `EXCEPT`, `EXCLUDE` and `REPLACE` each remove a name from the
    /// expansion, the last because it supplies its own value for it. `ILIKE`,
    /// `RENAME` and a trailing `AS` alias select or rename the expanded
    /// columns by a rule this planner does not model, so a name under one is
    /// answered with a reason rather than with the base column of that name.
    /// (DataFusion 55 refuses to plan the last two outright, which makes the
    /// refusal here the same answer the caller would have got for the
    /// statement it handed in.)
    ///
    /// Every field is named, with no `..`, so an option a later sqlparser
    /// adds is a compile error here rather than a name it silently removes.
    fn wildcard_rest(options: &WildcardAdditionalOptions) -> Rest {
        let WildcardAdditionalOptions {
            // Source span of the `*`. Carries no semantics.
            wildcard_token: _,
            opt_ilike,
            opt_exclude,
            opt_except,
            opt_replace,
            opt_rename,
            opt_alias,
        } = options;
        if opt_ilike.is_some() || opt_rename.is_some() || opt_alias.is_some() {
            return Rest::Unreadable(unproven::WILDCARD_OPTION);
        }
        let mut removed: BTreeSet<String> = BTreeSet::new();
        if let Some(except) = opt_except {
            for ident in std::iter::once(&except.first_element).chain(&except.additional_elements) {
                removed.insert(ident_name(ident));
            }
        }
        if let Some(exclude) = opt_exclude {
            let names = match exclude {
                datafusion::sql::sqlparser::ast::ExcludeSelectItem::Single(name) => {
                    std::slice::from_ref(name)
                }
                datafusion::sql::sqlparser::ast::ExcludeSelectItem::Multiple(names) => {
                    names.as_slice()
                }
            };
            for name in names {
                match bare_name(name) {
                    Some(name) => {
                        removed.insert(name);
                    }
                    // A qualified EXCLUDE name is not a plain output column,
                    // so which name it removes is not readable here.
                    None => return Rest::Unreadable(unproven::WILDCARD_OPTION),
                }
            }
        }
        if let Some(replace) = opt_replace {
            for item in &replace.items {
                removed.insert(ident_name(&item.column_name));
            }
        }
        Rest::Wildcard { removed }
    }

    /// The output names a wildcard's `REPLACE` declares, with the expressions
    /// they are built from. `* REPLACE (nullif(value, 0) AS ts)` projects `ts`
    /// from that expression, not from `samples.ts`.
    ///
    /// Every field is named, with no `..`, for the reason [`wildcard_rest`]
    /// gives.
    fn wildcard_replacements(options: &WildcardAdditionalOptions) -> Vec<(String, OutputSource)> {
        let WildcardAdditionalOptions {
            wildcard_token: _,
            // The options that remove or rename a name rather than declare
            // one. `wildcard_rest` reads each of them.
            opt_ilike: _,
            opt_exclude: _,
            opt_except: _,
            opt_rename: _,
            opt_alias: _,
            opt_replace,
        } = options;
        let Some(replace) = opt_replace else {
            return Vec::new();
        };
        replace
            .items
            .iter()
            .map(|item| {
                let source = match column_of(&item.expr) {
                    Some(name) => OutputSource::Column(name),
                    None => OutputSource::Expression(Box::new(item.expr.clone())),
                };
                (ident_name(&item.column_name), source)
            })
            .collect()
    }

    /// Whether the statement's own `FROM` relation is the target base table
    /// under its own column names, so that the table's public schema
    /// describes the values it projects.
    ///
    /// The shapes this refuses each produced a plan whose keyset predicate
    /// silently dropped rows from every page with no error:
    ///
    /// - a derived table or a CTE, where the output name is the inner query's
    ///   own (`SELECT * FROM (SELECT nullif(value, 0) AS ts, series_id FROM
    ///   samples) x ORDER BY ts` proved `ts` off `samples.ts` while the value
    ///   was `nullif(value, 0)`);
    /// - a positional column-rename list on the relation itself
    ///   (`FROM samples AS x (ts, series_id, a, b)`), where the schema is
    ///   asked about `series_id` and the value is `value`;
    /// - the nullable side of an outer join, where the base column really is
    ///   NOT NULL and is still NULL for every unmatched row;
    /// - `ROLLUP`, `CUBE` and `GROUPING SETS`, where the schema lookup is
    ///   correct and the grouping construct introduces the NULL in the
    ///   super-aggregate row.
    ///
    /// Two of the refusals are wider than those shapes strictly need, and
    /// both are deliberate. An inner or cross join is refused alongside the
    /// outer ones, because an output name under a join is resolvable against
    /// more than one relation and a single-table lookup cannot say which. A
    /// `WITH` clause is refused even when the `FROM` names the base table,
    /// because a CTE can declare that same name and shadow it.
    fn basis_of(query: &Query, target: PageTarget) -> Basis {
        let Some(table) = target.table_name() else {
            return Basis::Unresolvable(unproven::NO_BASE_TABLE);
        };
        if query.with.is_some() {
            return Basis::Unresolvable(unproven::WITH_CLAUSE);
        }
        let SetExpr::Select(select) = query.body.as_ref() else {
            return Basis::Unresolvable(unproven::SET_OPERATION);
        };
        let [only] = select.from.as_slice() else {
            return Basis::Unresolvable(unproven::NOT_ONE_RELATION);
        };
        if !only.joins.is_empty() {
            return Basis::Unresolvable(unproven::JOINED);
        }
        let name = match relation_of(&only.relation) {
            Relation::BareTable(name) => name,
            Relation::Other(reason) => return Basis::Unresolvable(reason),
        };
        if bare_name(name).as_deref() != Some(table) {
            return Basis::Unresolvable(unproven::OTHER_RELATION);
        }
        if grouping_can_null_a_grouping_column(&select.group_by) {
            return Basis::Unresolvable(unproven::GROUPING_NULLS);
        }
        Basis::Table(table)
    }

    /// Whether the statement groups by a plain `GROUP BY` over at least one
    /// expression, so that it emits a row only for a group with at least one
    /// input row in it.
    ///
    /// An ungrouped aggregate emits one row over an empty input, and so does
    /// the empty grouping set `()`. `GROUP BY ALL` groups by whatever the
    /// projection leaves unaggregated, which can be nothing, and a grouping
    /// modifier (`WITH ROLLUP`, `WITH TOTALS`) adds a super-aggregate row, so
    /// neither is a plain `GROUP BY` here.
    fn groups_of(query: &Query) -> bool {
        let SetExpr::Select(select) = query.body.as_ref() else {
            return false;
        };
        match &select.group_by {
            GroupByExpr::All(_) => false,
            GroupByExpr::Expressions(exprs, modifiers) => {
                modifiers.is_empty()
                    && !exprs.is_empty()
                    && !exprs
                        .iter()
                        .any(|expr| matches!(expr, SqlExpr::Tuple(items) if items.is_empty()))
            }
        }
    }
}

use resolution::{OutputResolution, Provenance};

/// The `FROM` relation of a single `SELECT` body, for the two questions this
/// module asks of it: whether the target table's public schema describes the
/// names it projects, and whether it emits the target's rows one-for-one.
///
/// Both answers used to be read off a `TableFactor::Table { name, args: None,
/// .. }` pattern, in two independent places. The `..` swallowed `alias`, whose
/// `columns` field is a POSITIONAL rename list: `FROM samples AS x (ts,
/// series_id, a, b)` was judged to be `samples` while every column was renamed
/// underneath it, so `series_id` named `value` and both the row-identity claim
/// and the schema lookup answered about a different column. It swallowed
/// `sample` too, so a `TABLESAMPLE` was planned as a total order over rows
/// that a later DataFusion will re-draw per page.
///
/// So the pattern below names every field, with no `..`: a field a later
/// sqlparser adds is a compile error here rather than a third instance of the
/// same defect.
enum Relation<'a> {
    /// A bare reference to this table: nothing renames its columns, selects a
    /// subset of its rows, or adds a column to it.
    BareTable(&'a ObjectName),
    /// Anything else, with the reason it is not that.
    Other(&'static str),
}

fn relation_of(factor: &TableFactor) -> Relation<'_> {
    let TableFactor::Table {
        name,
        alias,
        args,
        with_hints,
        version,
        with_ordinality,
        partitions,
        json_path,
        sample,
        index_hints,
    } = factor
    else {
        return Relation::Other(unproven::DERIVED_RELATION);
    };
    if args.is_some() {
        return Relation::Other(unproven::DERIVED_RELATION);
    }
    if alias
        .as_ref()
        .is_some_and(|alias| !alias.columns.is_empty())
    {
        return Relation::Other(unproven::RENAMED_COLUMNS);
    }
    if sample.is_some() {
        return Relation::Other(unproven::SAMPLED_RELATION);
    }
    if *with_ordinality
        || version.is_some()
        || json_path.is_some()
        || !with_hints.is_empty()
        || !partitions.is_empty()
        || !index_hints.is_empty()
    {
        return Relation::Other(unproven::RELATION_MODIFIER);
    }
    Relation::BareTable(name)
}

/// The reasons a [`PagePlanError::OrderTermNullabilityUnknown`] can carry,
/// named rather than written inline so a test pins which link of the proof
/// was missing without restating the sentence, and so two paths cannot drift
/// into two spellings of one reason.
mod unproven {
    pub(super) const NOT_A_BARE_COLUMN: &str = "it is not a bare reference to a column of the FROM relation, so no schema \
         lookup describes it";
    pub(super) const NO_BASE_TABLE: &str = "the statement has no base table";
    pub(super) const WITH_CLAUSE: &str =
        "a WITH clause can declare the target table's own name and shadow it";
    pub(super) const SET_OPERATION: &str = "a set operation's projection is not readable here";
    pub(super) const NOT_ONE_RELATION: &str = "its FROM clause is not one relation";
    pub(super) const JOINED: &str = "a join leaves an output name resolvable against more than one relation, and an \
         outer join nulls one side of it";
    pub(super) const DERIVED_RELATION: &str =
        "its FROM relation is a derived table or a table function, not the target table";
    pub(super) const OTHER_RELATION: &str = "its FROM relation is not the target table itself";
    pub(super) const GROUPING_NULLS: &str = "a ROLLUP, CUBE or GROUPING SETS grouping nulls a grouping column in its \
         super-aggregate rows";
    pub(super) const NOT_A_SCHEMA_COLUMN: &str = "it is not a column of the target table's public schema, so it is a declared \
         column whose nullability the text does not carry";
    pub(super) const NO_PUBLIC_SCHEMA: &str = "the target table has no public schema here";
    pub(super) const AMBIGUOUS_NAME: &str =
        "the projection gives that output name twice, from different sources";
    pub(super) const EXPRESSION_NOT_PROVABLE: &str =
        "the expression it is defined by is not one this planner proves NON NULL";
    pub(super) const RENAMED_COLUMNS: &str = "its FROM relation carries a positional column-rename list, so an output name \
         is not the base column of that name";
    pub(super) const SAMPLED_RELATION: &str =
        "its FROM relation is sampled, so it does not emit the target's rows";
    pub(super) const RELATION_MODIFIER: &str = "its FROM relation carries a modifier that can change the columns or the rows \
         it emits";
    pub(super) const SEVERAL_WILDCARDS: &str =
        "the projection has more than one wildcard, so an output name is given twice";
    pub(super) const WILDCARD_OPTION: &str = "the wildcard carries an ILIKE, RENAME or AS option, which selects or renames \
         the expanded columns by a rule this planner does not model";
    pub(super) const MULTI_ALIAS: &str = "the projection item that names it carries a multi-alias list, whose expansion \
         this planner does not model";
    pub(super) const AGGREGATE_FILTERED: &str = "the aggregate carries a FILTER, OVER, WITHIN GROUP, null-treatment or other \
         clause that can leave it no value to read in a group";
    pub(super) const AGGREGATE_UNGROUPED: &str = "the statement has no plain GROUP BY, so an aggregate can be computed over no \
         rows at all";
    pub(super) const AGGREGATE_ARGUMENT_NOT_A_COLUMN: &str =
        "the aggregate's argument is not one bare column of the FROM relation";
    pub(super) const AGGREGATE_ARGUMENT_NULLABLE: &str = "the target table's public schema declares the aggregate's argument \
         nullable, so a group can hold no value of it";
    pub(super) const AGGREGATE_ARGUMENT_TYPE: &str = "the aggregate's argument is not of a type min and max are proven to return \
         unchanged and a resume value carries exactly";
    pub(super) const AGGREGATE_SUM_FLOAT: &str = "a sum over a float column merges partial sums in the order the engine's \
         partitions finish, so two runs over the same segments can differ in the last bits";
    pub(super) const AGGREGATE_SUM_ARGUMENT_TYPE: &str =
        "the aggregate's argument is not an integer or float column";
    pub(super) const AGGREGATE_AVG_FLOAT: &str = "an avg over a float column merges partial sums in the order the engine's \
         partitions finish, so two runs over the same segments can differ in the last bits";
    pub(super) const AGGREGATE_AVG_UINT64: &str = "an avg over a UInt64 column is a Float64 fold, not an exact integer sum, so \
         two runs over the same segments can differ in the last bits";
}

/// Whether the `GROUP BY` can emit a row where a grouping column is NULL even
/// though that column is declared NOT NULL.
///
/// `ROLLUP`, `CUBE`, `GROUPING SETS` and ClickHouse's `WITH TOTALS` each add
/// a super-aggregate row whose unaggregated grouping columns are NULL. Both
/// spellings count, and so does either grouping form carrying them: the
/// modifier form (`GROUP BY a WITH ROLLUP`, `GROUP BY ALL WITH ROLLUP`) and
/// the expression form (`GROUP BY ROLLUP(a)`). A plain `GROUP BY` and a bare
/// `GROUP BY ALL` add no such row, so neither is refused here.
///
/// The modifier list has to be read off BOTH grouping forms. Reading it off
/// the expression form alone refused `GROUP BY a WITH ROLLUP` and admitted
/// `GROUP BY ALL WITH ROLLUP`, which is the same construct over a column list
/// the parser did not have to spell out.
fn grouping_can_null_a_grouping_column(group_by: &GroupByExpr) -> bool {
    let (exprs, modifiers) = match group_by {
        GroupByExpr::All(modifiers) => ([].as_slice(), modifiers),
        GroupByExpr::Expressions(exprs, modifiers) => (exprs.as_slice(), modifiers),
    };
    !modifiers.is_empty()
        || exprs.iter().any(|expr| {
            matches!(
                expr,
                SqlExpr::Rollup(_) | SqlExpr::Cube(_) | SqlExpr::GroupingSets(_)
            )
        })
}

/// What the statement's text says about whether an effective term may
/// participate in the effective ordering at all.
///
/// One rule in two clauses, and each negative answer names which clause
/// failed, because each calls for a different repair: `Nullable` says the term
/// CAN be NULL, `NotRepresentable` says no cursor value can carry every value
/// it admits, and `Unproven` says the text does not settle the question and
/// names what would.
enum TermProof {
    /// NON NULL, and carried exactly by a [`ResumeValue`] variant for every
    /// value the column admits. The kind is that variant, which a resume
    /// tuple's value at this term's position must be.
    Admissible(ResumeKind),
    /// The target table's public schema declares this column nullable.
    Nullable,
    /// No [`ResumeValue`] variant carries every value of this term's type. The
    /// string names the type and, where the type is partly carried, what it
    /// admits that no variant holds.
    NotRepresentable(String),
    /// Neither of the above is proved. The string is the reason the refusal
    /// quotes.
    Unproven(&'static str),
}

/// Whether a cursor can carry every value of an arrow type.
///
/// `Exact` is the whole domain of the type, rendered to a literal the engine
/// reads back as the same value. Anything short of that is
/// `Unrepresentable`, whether the type has no [`ResumeValue`] variant at all
/// (a `Map`) or has one that does not cover it (a `Float64`, whose NaN and
/// infinities [`ResumeValue::Float`] refuses). The two are one answer here
/// because they have one consequence: a page ending on such a value mints no
/// cursor, so the string carries the distinction into the refusal instead.
pub(crate) enum CursorSupport {
    /// A [`ResumeValue`] variant carries every value of the type, and the
    /// literal it renders reads back as the same value. The kind names that
    /// variant.
    Exact(ResumeKind),
    /// Some value of the type reaches no [`ResumeValue`]. The string names the
    /// type and what it admits that no variant holds.
    Unrepresentable(String),
}

/// The cursor support of an arrow type.
///
/// Listed positively, with the catch-all on the unrepresentable side: a type a
/// later arrow adds, or a schema column whose type changes, is refused rather
/// than assumed to have a variant. The `Timestamp` arm is pinned to
/// `Nanosecond` with no timezone because that is what
/// [`ResumeValue::TimestampNanos`] renders; another unit or a timezone would
/// compare a nanosecond count against a differently scaled column.
pub(crate) fn cursor_support(data_type: &DataType) -> CursorSupport {
    match data_type {
        DataType::Boolean => CursorSupport::Exact(ResumeKind::Bool),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            CursorSupport::Exact(ResumeKind::Int)
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            CursorSupport::Exact(ResumeKind::UInt)
        }
        DataType::Utf8 | DataType::LargeUtf8 => CursorSupport::Exact(ResumeKind::Str),
        DataType::Binary | DataType::LargeBinary => CursorSupport::Exact(ResumeKind::Binary),
        DataType::FixedSizeBinary(width) => {
            CursorSupport::Exact(ResumeKind::FixedSizeBinary(*width))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, None) => {
            CursorSupport::Exact(ResumeKind::TimestampNanos)
        }
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            CursorSupport::Unrepresentable(format!(
                "type {} admits NaN and the infinities, which no resume value carries",
                type_label(data_type),
            ))
        }
        other => CursorSupport::Unrepresentable(format!("type {}", type_label(other))),
    }
}

/// An arrow type as a refusal message names it.
///
/// `Display for DataType` is `Debug`, and the `Debug` of the one type a caller
/// actually hits here (`samples.labels`, a `Dictionary` over a `Map`) prints
/// every `Field` of the map's entry struct. A refusal a caller has to scroll
/// is a refusal a caller does not read, so the nested types are named and not
/// expanded.
fn type_label(data_type: &DataType) -> String {
    match data_type {
        DataType::Dictionary(key, value) => {
            format!("Dictionary({}, {})", type_label(key), type_label(value))
        }
        DataType::Map(..) => "Map".to_string(),
        DataType::Struct(_) => "Struct".to_string(),
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) => {
            "List".to_string()
        }
        other => format!("{other:?}"),
    }
}

/// The cursor support of an expression term, from the expression alone.
///
/// Only reached for an expression [`expression_is_non_null`] admits, so the
/// shapes that arrive are a non-NULL literal, parentheses and a unary sign.
/// Everything else is unrepresentable rather than assumed, on
/// the same fail-closed reading as [`cursor_support`]'s catch-all.
///
/// A sign follows DataFusion's typing of it. A minus written directly on a
/// number literal is folded into the literal, so the signed text is what gets
/// classified ([`negated_number_cursor_support`]). Any other minus negates its
/// operand in that operand's type, which DataFusion admits only for a signed
/// type, so it keeps `Int` and refuses the rest. A plus is the operand itself,
/// admitted only for a number.
fn expression_cursor_support(expr: &SqlExpr) -> CursorSupport {
    match expr {
        SqlExpr::Value(value) => literal_cursor_support(&value.value),
        SqlExpr::Nested(inner) => expression_cursor_support(inner),
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: operand,
        } => match operand.as_ref() {
            SqlExpr::Value(value) => match &value.value {
                Value::Number(text, _) => negated_number_cursor_support(text),
                _ => CursorSupport::Unrepresentable(format!("the expression `{expr}`")),
            },
            _ => match expression_cursor_support(operand) {
                CursorSupport::Exact(ResumeKind::Int) => CursorSupport::Exact(ResumeKind::Int),
                _ => CursorSupport::Unrepresentable(format!("the expression `{expr}`")),
            },
        },
        SqlExpr::UnaryOp {
            op: UnaryOperator::Plus,
            expr: operand,
        } => match expression_cursor_support(operand) {
            CursorSupport::Exact(kind @ (ResumeKind::Int | ResumeKind::UInt)) => {
                CursorSupport::Exact(kind)
            }
            _ => CursorSupport::Unrepresentable(format!("the expression `{expr}`")),
        },
        // `count` is typed `Int64` in every spelling.
        SqlExpr::Function(function) if is_count_call(function) => {
            CursorSupport::Exact(ResumeKind::Int)
        }
        other => CursorSupport::Unrepresentable(format!("the expression `{other}`")),
    }
}

/// The cursor support of a literal term.
///
/// A literal column admits exactly the one value written, so the question is
/// only whether a variant renders that value back identically. An integer
/// does. A decimal or exponent literal is parsed to a type the dialect
/// chooses, `Decimal128` among them, and comparing it against a rendered
/// float is neither of this planner's decisions to make, so it is refused.
/// An unsigned integer literal that fits `i64` is typed `Int64` and one that
/// only fits `u64` is typed `UInt64`, so the two take [`ResumeKind::Int`] and
/// [`ResumeKind::UInt`]. A negated literal is not classified here; see
/// [`negated_number_cursor_support`].
fn literal_cursor_support(value: &Value) -> CursorSupport {
    match value {
        Value::Number(text, _) => {
            if text.parse::<i64>().is_ok() {
                CursorSupport::Exact(ResumeKind::Int)
            } else if text.parse::<u64>().is_ok() {
                CursorSupport::Exact(ResumeKind::UInt)
            } else {
                CursorSupport::Unrepresentable(format!("the numeric literal {text}"))
            }
        }
        Value::SingleQuotedString(_) | Value::DoubleQuotedString(_) => {
            CursorSupport::Exact(ResumeKind::Str)
        }
        Value::Boolean(_) => CursorSupport::Exact(ResumeKind::Bool),
        other => CursorSupport::Unrepresentable(format!("the literal {other}")),
    }
}

/// The cursor support of `-text`, a minus written directly on a number
/// literal.
///
/// DataFusion folds the sign into the literal and parses the signed text: a
/// value that fits `i64` is typed `Int64`, and anything below `i64::MIN` is
/// typed `Float64` (or `Decimal128` under `parse_float_as_decimal`), never
/// `UInt64`. So `-9223372036854775808` is [`ResumeKind::Int`], although its
/// unsigned text only fits `u64`, and `-9223372036854775809` is refused.
fn negated_number_cursor_support(text: &str) -> CursorSupport {
    if format!("-{text}").parse::<i64>().is_ok() {
        CursorSupport::Exact(ResumeKind::Int)
    } else {
        CursorSupport::Unrepresentable(format!("the numeric literal -{text}"))
    }
}

/// What the text says about the effective term `column`.
///
/// There are two routes to a proof and the term takes whichever one its
/// projection offers.
///
/// A [`Provenance::BaseColumn`] goes through the schema, and that proof holds
/// end to end by construction of the variant: it exists only where the name is
/// a column of the `FROM` relation AND that relation is the target base table
/// itself under its own column names. What is left for this function is the
/// declaration and the declared type. A declared column is absent from the
/// static schema, and whether it exists at all depends on the tenant's
/// declarations rather than on the text, so it is `Unproven` rather than any
/// other answer.
///
/// A [`Provenance::Expression`] is answered by [`expression_is_non_null`] and
/// [`expression_cursor_support`] reading the expression itself, with no schema
/// consulted and no basis required: a literal is NON NULL whatever relation it
/// is selected from, including under an outer join or a `ROLLUP`, because it
/// is not a grouping column that a super-aggregate row can null, and the same
/// holds for `count`. A `min`, `max`, `sum` or `avg` call is the exception
/// that needs both, and is answered by [`aggregate_proof`] instead. An
/// expression computed from other rows arrives here only when
/// [`statement_order_terms`] admitted it, which is a `count`, a `min`, a
/// `max`, an integer `sum` or an integer `avg`.
fn term_admissibility(names: &OutputResolution, column: &str) -> TermProof {
    let (table, source) = match names.resolve(column) {
        Provenance::BaseColumn { table, column } => (table, column),
        Provenance::Expression(expr) => {
            if let Some((aggregate, function)) = proven_aggregate_call(expr) {
                return match aggregate_proof(aggregate, function, names) {
                    Ok(kind) => TermProof::Admissible(kind),
                    Err(reason) => TermProof::Unproven(reason),
                };
            }
            if !expression_is_non_null(expr) {
                return TermProof::Unproven(unproven::EXPRESSION_NOT_PROVABLE);
            }
            return match expression_cursor_support(expr) {
                CursorSupport::Exact(kind) => TermProof::Admissible(kind),
                CursorSupport::Unrepresentable(kind) => TermProof::NotRepresentable(kind),
            };
        }
        Provenance::Opaque(reason) => return TermProof::Unproven(reason),
        // `plan_page` refuses an order term the statement does not project
        // before it asks this, and `tiebreak` reports a tiebreak column it
        // cannot find as not-a-total-order rather than appending it. Answering
        // rather than asserting keeps that ordering a property of the code
        // above instead of a panic on a production path.
        Provenance::NotProjected => return TermProof::Unproven(unproven::NOT_A_BARE_COLUMN),
    };
    let Some(schema) = table_schema(table) else {
        return TermProof::Unproven(unproven::NO_PUBLIC_SCHEMA);
    };
    let Ok(field) = schema.field_with_name(source) else {
        return TermProof::Unproven(unproven::NOT_A_SCHEMA_COLUMN);
    };
    if field.is_nullable() {
        return TermProof::Nullable;
    }
    match cursor_support(field.data_type()) {
        CursorSupport::Exact(kind) => TermProof::Admissible(kind),
        CursorSupport::Unrepresentable(kind) => TermProof::NotRepresentable(kind),
    }
}

/// The static public schema of a target table, or `None` for a table this
/// planner has none for.
fn table_schema(table: &str) -> Option<SchemaRef> {
    match table {
        SAMPLES_TABLE => Some(public_schema()),
        LOGS_TABLE => Some(logs_schema()),
        SPANS_TABLE => Some(spans_schema()),
        ALERTS_TABLE => Some(alerts_schema()),
        AUDIT_TABLE => Some(audit_schema()),
        EXEMPLARS_TABLE => Some(exemplars_schema()),
        _ => None,
    }
}

/// The aggregates [`aggregate_proof`] reads.
#[derive(Clone, Copy)]
enum ProvenAggregate {
    /// `min` or `max`.
    Extreme,
    /// `sum`.
    Sum,
    /// `avg`.
    Avg,
}

/// The call and which aggregate it is, when `expr` is a call of `min`, `max`,
/// `sum` or `avg` under a one-part name in any case. Parentheses and other
/// wrappers are not looked through.
fn proven_aggregate_call(expr: &SqlExpr) -> Option<(ProvenAggregate, &Function)> {
    let SqlExpr::Function(function) = expr else {
        return None;
    };
    let [part] = function.name.0.as_slice() else {
        return None;
    };
    let ident = part.as_ident()?;
    let name = ident.value.as_str();
    if name.eq_ignore_ascii_case("min") || name.eq_ignore_ascii_case("max") {
        Some((ProvenAggregate::Extreme, function))
    } else if name.eq_ignore_ascii_case("sum") {
        Some((ProvenAggregate::Sum, function))
    } else if name.eq_ignore_ascii_case("avg") {
        Some((ProvenAggregate::Avg, function))
    } else {
        None
    }
}

/// The resume kind of a `min`, `max`, `sum` or `avg` order term, when the text
/// proves it NON NULL and of a type a resume value carries exactly, or the
/// reason it is not proven.
///
/// NON NULL comes from [`OutputResolution::aggregate_argument`]: a group of a
/// plain `GROUP BY` holds at least one row, the call reads every row of its
/// group, and its argument is a column the schema declares NOT NULL, so the
/// call sees at least one value. The type comes from an allowlist of argument
/// types for which `min` and `max` return the input type unchanged and
/// [`cursor_support`] is exact: the signed and unsigned integers, `Utf8` and
/// `LargeUtf8`, and nanosecond timestamps with no timezone. A float argument
/// is refused (NaN and the infinities have no resume value), and so are
/// `Boolean`, `Binary` and `FixedSizeBinary`, whose `min` and `max` return
/// types no test here has executed.
///
/// A `sum` passes the same NON NULL proof, and its argument's type decides
/// the rest. Over an integer column the session's `sum` is the checked UDAF
/// of `crate::sum`: it returns `Int64` for a signed argument and `UInt64` for
/// an unsigned one, adds in `i128`, and fails the query on a total out of
/// that range, so the value is exact, the same at any partition count, or an
/// error, never a wrapped total. A signed argument takes [`ResumeKind::Int`]
/// and an unsigned one [`ResumeKind::UInt`]. Over a float column the engine
/// merges partial sums in the order its partitions finish, so the value is
/// not a fixed position, and the term is refused.
///
/// An `avg` passes the same NON NULL proof too. Over `Int8` to `Int64` and
/// `UInt8` to `UInt32` the session's `avg` (`crate::avg`) adds the group's
/// values exactly in `i128`, counts them, and divides once, converting the sum
/// to `f64` and dividing it by the count: the value depends only on the
/// group's values, so it is the same at any partition count. It is finite (the
/// count is at least one and the sum is an integer), and never `-0.0`: a zero
/// sum converts to `+0.0`, and a sum of magnitude at least 1 over a count of
/// at most `i64::MAX` is nowhere near the subnormal range. It plans with
/// [`ResumeKind::FiniteFloat`]. Over `UInt64` and over a float column the
/// session's `avg` is a sequential `f64` fold whose partial sums merge in the
/// order the engine's partitions finish, so the term is refused.
fn aggregate_proof(
    aggregate: ProvenAggregate,
    function: &Function,
    names: &OutputResolution,
) -> Result<ResumeKind, &'static str> {
    let field = names.aggregate_argument(function)?;
    match aggregate {
        ProvenAggregate::Extreme => match field.data_type() {
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                Ok(ResumeKind::Int)
            }
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                Ok(ResumeKind::UInt)
            }
            DataType::Utf8 | DataType::LargeUtf8 => Ok(ResumeKind::Str),
            DataType::Timestamp(TimeUnit::Nanosecond, None) => Ok(ResumeKind::TimestampNanos),
            _ => Err(unproven::AGGREGATE_ARGUMENT_TYPE),
        },
        ProvenAggregate::Sum => match field.data_type() {
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                Ok(ResumeKind::Int)
            }
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                Ok(ResumeKind::UInt)
            }
            DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                Err(unproven::AGGREGATE_SUM_FLOAT)
            }
            _ => Err(unproven::AGGREGATE_SUM_ARGUMENT_TYPE),
        },
        ProvenAggregate::Avg => match field.data_type() {
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32 => Ok(ResumeKind::FiniteFloat),
            DataType::UInt64 => Err(unproven::AGGREGATE_AVG_UINT64),
            DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                Err(unproven::AGGREGATE_AVG_FLOAT)
            }
            _ => Err(unproven::AGGREGATE_SUM_ARGUMENT_TYPE),
        },
    }
}

/// Whether an expression is NON NULL for every row, from the expression alone.
///
/// Deliberately narrow, and the narrowness is the point: this answers only
/// where the answer needs no schema, no statistics and no knowledge of what
/// the inputs contain. What it admits:
///
/// - a literal other than `NULL`, and other than a placeholder, whose value
///   arrives at execution time;
/// - parentheses, and a unary `+` or `-`, which are NULL exactly when their
///   operand is;
/// - a call of `count` ([`is_count_call`]), in any spelling and with any
///   arguments, `FILTER`, `DISTINCT` or `OVER`: it counts rows or non-null
///   values, so an empty input is 0 rather than NULL.
///
/// `count` is the one function admitted here. Every other aggregate is NULL
/// over an empty input, and no other function's nullability is read here; a
/// `min`, `max`, `sum` or `avg` is answered by [`aggregate_proof`] instead, which
/// reads the grouping and the schema this function does not.
///
/// Anything else answers `false`, which is a refusal rather than a plan. A
/// case added here has to hold for every input, not merely for the inputs a
/// caller had in mind.
fn expression_is_non_null(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Value(value) => !matches!(value.value, Value::Null | Value::Placeholder(_)),
        SqlExpr::Nested(inner) => expression_is_non_null(inner),
        SqlExpr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr,
        } => expression_is_non_null(expr),
        SqlExpr::Function(function) => is_count_call(function),
        _ => false,
    }
}

/// Whether a call is `count`: its name's last part is `count` in any case,
/// quoted or qualified. Its arguments and clauses are not read.
fn is_count_call(function: &Function) -> bool {
    function
        .name
        .0
        .last()
        .and_then(|part| part.as_ident())
        .is_some_and(|ident| ident.value.eq_ignore_ascii_case("count"))
}

/// Whether an expression calls a window function over a `ROWS` frame or a
/// named window, anywhere inside it.
///
/// A `ROWS` frame counts positions, and the engine places rows that tie under
/// the window's own ordering in no fixed order, so the same rows can give a
/// row a different value on the next execution. A named window's frame is
/// written in the `WINDOW` clause, which this does not resolve. Either way the
/// value is no position a later page can resume from, so a `count` written
/// with one is not admitted as an order term.
fn calls_a_positional_window(expr: &SqlExpr) -> bool {
    struct Positional;
    impl Visitor for Positional {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<()> {
            let SqlExpr::Function(function) = expr else {
                return ControlFlow::Continue(());
            };
            let positional = match &function.over {
                None => false,
                Some(WindowType::NamedWindow(_)) => true,
                Some(WindowType::WindowSpec(spec)) => {
                    spec.window_name.is_some()
                        || spec
                            .window_frame
                            .as_ref()
                            .is_some_and(|frame| frame.units == WindowFrameUnits::Rows)
                }
            };
            if positional {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
    }
    expr.visit(&mut Positional).is_break()
}

/// Whether an expression's value for a row is computed from rows other than
/// that one: it calls an aggregate or a window function, or reads a subquery,
/// anywhere inside it.
///
/// Such a value is a keyset position only over the rows page one read. A row
/// committed after a cursor was minted, into an ingest hour the mint lists,
/// changes `count(*)` for its group and `count(*) OVER ()` for every row, so
/// a row already served can sort back in after the cursor and be served
/// twice. ADR-1374's 2026-09-12 amendment, item 4, says a row is never
/// repeated, so a term this answers true for sets
/// [`PagePlan::order_from_other_rows`], and the paging tool serves a later
/// page only over the segment set page one resolved.
///
/// A function is an aggregate or a window function when its name is one the
/// session registers as either ([`ADMITTED_AGGREGATES`],
/// [`REWRITE_ONLY_AGGREGATES`], [`ADMITTED_WINDOWS`]), or when its call
/// carries a clause only those take: `OVER`, `FILTER`, `WITHIN GROUP`, a
/// null treatment, `DISTINCT`/`ALL` or an argument-list clause, or a
/// parameter list. The name is matched on its last part, in any case, so a
/// qualified or quoted spelling is caught too. Reading too wide here is safe:
/// a term this answers true for runs once with no cursor unless it is proven,
/// and only two proofs admit one, each paging under the Required segment-set
/// pin: a `count`, by [`expression_is_non_null`], and a `min`, `max`,
/// integer `sum` or integer `avg`, by [`aggregate_proof`]. Each of those is an
/// aggregate whichever way its name is read.
fn depends_on_other_rows(expr: &SqlExpr) -> bool {
    struct OtherRows;
    impl Visitor for OtherRows {
        type Break = ();

        fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            ControlFlow::Break(())
        }

        fn pre_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<()> {
            match expr {
                SqlExpr::Function(function) if function_reads_other_rows(function) => {
                    ControlFlow::Break(())
                }
                _ => ControlFlow::Continue(()),
            }
        }
    }
    expr.visit(&mut OtherRows).is_break()
}

/// Whether one call is an aggregate or a window function, by the rule
/// [`depends_on_other_rows`] states. Every field is named, with no `..`, so
/// a clause a later sqlparser adds is a compile error here.
fn function_reads_other_rows(function: &Function) -> bool {
    let Function {
        name,
        // ODBC `{fn ...}` braces; the name inside is what is called.
        uses_odbc_syntax: _,
        parameters,
        args,
        filter,
        null_treatment,
        over,
        within_group,
    } = function;
    let named = name
        .0
        .last()
        .and_then(|part| part.as_ident())
        .is_some_and(|ident| {
            ADMITTED_AGGREGATES
                .iter()
                .chain(&REWRITE_ONLY_AGGREGATES)
                .chain(&ADMITTED_WINDOWS)
                .any(|known| ident.value.eq_ignore_ascii_case(known))
        });
    let aggregate_clause = match args {
        FunctionArguments::List(list) => {
            list.duplicate_treatment.is_some() || !list.clauses.is_empty()
        }
        FunctionArguments::None | FunctionArguments::Subquery(_) => false,
    };
    named
        || aggregate_clause
        || !matches!(parameters, FunctionArguments::None)
        || filter.is_some()
        || null_treatment.is_some()
        || over.is_some()
        || !within_group.is_empty()
}

/// The parts of a single `SELECT` body that decide whether it projects the
/// scanned rows one-for-one.
struct SelectShape<'a> {
    top: Option<()>,
    from_table: Option<&'a ObjectName>,
    joined: bool,
    distinct: Option<&'a Distinct>,
    grouped: bool,
    having: bool,
    qualify: bool,
    into: bool,
    exclude: bool,
    select_modifier: bool,
    value_table_mode: bool,
    other_clause: bool,
}

/// Read the whole `SELECT` body, naming every field.
///
/// [`relation_of`] already destructures `TableFactor::Table` with no `..`, and
/// [`resolution::projection_of`] already reads every `SelectItem`; this was the
/// one classification left reading a subset of what it decided about. It read
/// thirteen of the body's twenty-four fields and said nothing about the other
/// eleven, so `SELECT ts INTO t2 FROM samples ORDER BY ts` was planned as a
/// total order and the `INTO` was re-emitted into the derived table, once per
/// page.
///
/// So the pattern below binds every field, with no `..`. Each one is either
/// classified or discarded by name with the reason it cannot change the row
/// set. Field twenty-five of a later sqlparser is then a compile error here
/// rather than another clause this function silently did not read.
fn shape_of<'a>(query: &'a Query) -> Option<SelectShape<'a>> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let Select {
        // Source span of the `SELECT` keyword. Carries no semantics.
        select_token: _,
        // Advisory. A hint may change the plan a statement runs under, never
        // which rows it returns, and `Display` re-emits it into the derived
        // table unchanged, so every page runs under the same hint.
        optimizer_hints: _,
        distinct,
        select_modifiers,
        top,
        // Says only where a `TOP` was written relative to `DISTINCT`. `top`
        // itself is the reason, and is refused outright before this runs.
        top_before_distinct: _,
        // Read by `resolution::projection_of`, which is the one place an
        // output name resolves to what it is built from. Reading it a second
        // time here is exactly how the same wrong answer came back through a
        // second door in earlier rounds.
        projection: _,
        exclude,
        into,
        from,
        lateral_views,
        prewhere,
        // `WHERE` selects a subset of the target's rows, and each surviving row
        // is still one scanned row under its own identity, so it does not
        // change this classification. The keyset predicate is applied outside
        // the derived table, so it composes with this rather than replacing it.
        selection: _,
        connect_by,
        group_by,
        cluster_by,
        distribute_by,
        sort_by,
        having,
        named_window,
        qualify,
        // Says only where `QUALIFY` was written relative to `WINDOW`. Both
        // clauses are reasons in their own right below.
        window_before_qualify: _,
        value_table_mode,
        // `FROM t SELECT ...` is this same body written the other way round.
        // It selects the same rows, and `Display` re-emits whichever spelling
        // it read, so the derived table is the caller's statement either way.
        flavor: _,
    } = select.as_ref();

    let (from_table, joined) = match from.as_slice() {
        [only] => (
            match relation_of(&only.relation) {
                Relation::BareTable(name) => Some(name),
                Relation::Other(_) => None,
            },
            !only.joins.is_empty(),
        ),
        _ => (None, from.len() > 1),
    };
    let grouped = match group_by {
        GroupByExpr::All(_) => true,
        GroupByExpr::Expressions(exprs, modifiers) => !exprs.is_empty() || !modifiers.is_empty(),
    };
    Some(SelectShape {
        top: top.as_ref().map(|_| ()),
        from_table,
        joined,
        distinct: distinct.as_ref(),
        grouped,
        having: having.is_some(),
        qualify: qualify.is_some(),
        into: into.is_some(),
        exclude: exclude.is_some(),
        select_modifier: select_modifiers.is_some(),
        value_table_mode: value_table_mode.is_some(),
        other_clause: !cluster_by.is_empty()
            || !distribute_by.is_empty()
            || !sort_by.is_empty()
            || !lateral_views.is_empty()
            || !connect_by.is_empty()
            || prewhere.is_some()
            || !named_window.is_empty(),
    })
}

/// The statement's own `ORDER BY`, as effective terms.
///
/// Both fields of the `OrderBy` are named, with no `..`. The wildcard hid
/// `interpolate`, and the rewrite drops the statement's own `ORDER BY`
/// whenever it only orders, so the clause was dropped with it and the page
/// ran under an ordering the caller had not written. Each term's
/// `OrderByExpr` and its `OrderByOptions` are named the same way.
///
/// A term computed from other rows is looked for across every term before any
/// other term is read, whether it is written in the `ORDER BY` or names an
/// output column defined by one. One that is not proven (by
/// [`aggregate_proof`] for a `min`, `max`, `sum` or `avg` call, by
/// [`expression_is_non_null`] otherwise), or that calls a window function
/// over a `ROWS` frame or a named window ([`calls_a_positional_window`]), is
/// [`PagePlanError::OrderTermFromOtherRows`]: such a statement runs as written
/// with no cursor, so no other term's refusal applies to it. One that is
/// proven pages, and the second value returned says so
/// ([`PagePlan::order_from_other_rows`]). Written in the `ORDER BY` rather
/// than named, it is taken as the one output column the projection defines as
/// that same expression ([`OutputResolution::name_defined_as`]), and is
/// [`PagePlanError::OrderTermFromOtherRows`] when there is no such column.
fn statement_order_terms(
    query: &Query,
    names: &OutputResolution,
) -> Result<(Vec<OrderTerm>, bool), PagePlanError> {
    let Some(OrderBy {
        kind,
        // `INTERPOLATE` is defined only in terms of a `WITH FILL`, which is
        // refused per term below, so it cannot add a row on its own. It is
        // still refused rather than ignored, because DataFusion rejects the
        // statement and a page that silently drops the clause answers a
        // statement the engine itself calls an error. The refusal is
        // `NestedShapeGuard`'s, which has already run over this same `Query`:
        // this function sees the outermost `ORDER BY` only, and the clause
        // reaches the derived table from any depth.
        interpolate: _,
    }) = &query.order_by
    else {
        return Ok((Vec::new(), false));
    };
    let exprs = match kind {
        OrderByKind::All(_) => return Err(PagePlanError::OrderByAll),
        OrderByKind::Expressions(exprs) => exprs,
    };
    let proven = |defining: &SqlExpr| match proven_aggregate_call(defining) {
        Some((aggregate, function)) => aggregate_proof(aggregate, function, names).is_ok(),
        None => expression_is_non_null(defining) && !calls_a_positional_window(defining),
    };
    let mut order_from_other_rows = false;
    // The output column each written term orders by, where it is not a column
    // reference but an expression the projection defines under a name.
    let mut named = Vec::with_capacity(exprs.len());
    for OrderByExpr {
        expr,
        // Read per term by the loop below.
        options: _,
        with_fill: _,
    } in exprs
    {
        let (from_other_rows, admitted, defined_as) = match column_of(expr) {
            Some(column) => match names.resolve(&column) {
                Provenance::Expression(defining) if depends_on_other_rows(defining) => {
                    (true, proven(defining), None)
                }
                _ => (false, true, None),
            },
            None if depends_on_other_rows(expr) => {
                let defined_as = names.name_defined_as(expr).filter(|name| {
                    matches!(names.resolve(name), Provenance::Expression(defining) if proven(defining))
                });
                (true, defined_as.is_some(), defined_as.map(str::to_owned))
            }
            None => (false, true, None),
        };
        if !admitted {
            return Err(PagePlanError::OrderTermFromOtherRows {
                term: expr.to_string(),
            });
        }
        order_from_other_rows |= from_other_rows;
        named.push(defined_as);
    }
    let mut terms = Vec::with_capacity(exprs.len());
    for (
        OrderByExpr {
            expr,
            options: OrderByOptions { asc, nulls_first },
            with_fill,
        },
        defined_as,
    ) in exprs.iter().zip(named)
    {
        let Some(column) = defined_as.or_else(|| column_of(expr)) else {
            return Err(PagePlanError::OrderTermNotColumn {
                term: expr.to_string(),
            });
        };
        if nulls_first.is_some() {
            return Err(PagePlanError::UnsupportedOrderOption {
                column,
                option: "NULLS FIRST/LAST",
            });
        }
        if with_fill.is_some() {
            return Err(PagePlanError::UnsupportedOrderOption {
                column,
                option: "WITH FILL",
            });
        }
        terms.push(OrderTerm {
            column,
            descending: *asc == Some(false),
        });
    }
    Ok((terms, order_from_other_rows))
}

/// The tiebreak columns to append, and why the result is not total when it is
/// not.
///
/// The two are decided together because they are one question: a target with a
/// row identity whose columns are all projected gets the missing ones
/// appended and is total; every other case appends nothing and names its
/// reason. Appending a column that cannot make the ordering unique would put
/// a term in the pinned `ORDER BY` that buys the caller nothing and costs a
/// sort.
///
/// One case appends and is still not total: a statement that projects `ts` and
/// `series_id` but not [`SAMPLES_LATE_IDENTITY`]. The two appended keys leave at
/// most two rows equal, a cumulative and a delta sample of one series at one
/// timestamp, so the caller that breaks pages between groups of equal rows
/// keeps pages of its requested size. Without them every series' sample at one
/// timestamp would be one group.
fn tiebreak(
    query: &Query,
    target: PageTarget,
    names: &OutputResolution,
    terms: &[OrderTerm],
) -> (Vec<String>, Option<NotTotalOrder>) {
    let identity: &[&str] = match target {
        PageTarget::Samples => &SAMPLES_ROW_IDENTITY,
        PageTarget::NoIdentity(table) => {
            return (Vec::new(), Some(NotTotalOrder::NoRowIdentity { table }));
        }
        PageTarget::NoTable => {
            return (
                Vec::new(),
                Some(NotTotalOrder::ShapeNotIdentityPreserving {
                    shape: "no base table",
                }),
            );
        }
    };

    if let Some(shape) = non_identity_shape(query, target) {
        return (
            Vec::new(),
            Some(NotTotalOrder::ShapeNotIdentityPreserving { shape }),
        );
    }

    let mut missing = Vec::new();
    let mut append = Vec::new();
    for column in identity {
        // The output name has to BE the identity column, not merely carry its
        // name. `SELECT ts, value AS series_id FROM samples` projects the name
        // `series_id` off `value`, and `(ts, value)` is not a key: the ordering
        // ties on it and the keyset predicate leaves a tied row on no page.
        let identical = matches!(
            names.resolve(column),
            Provenance::BaseColumn { column: source, .. } if source == *column
        );
        if !identical {
            missing.push((*column).to_string());
            continue;
        }
        if !terms.iter().any(|term| term.column == *column) {
            append.push((*column).to_string());
        }
    }
    if !missing.is_empty() {
        if missing != [SAMPLES_LATE_IDENTITY] {
            append.clear();
        }
        return (
            append,
            Some(NotTotalOrder::TiebreakNotProjected { missing }),
        );
    }
    (append, None)
}

/// The first shape reason this statement does not project its target's rows
/// one-for-one, or `None` when it does.
///
/// Conservative by construction: it names a reason for everything except a
/// single `SELECT` straight off the target table with no CTE, no join, no
/// grouping, and no dialect clause that reshapes rows. A statement this
/// passes is one whose result rows are the scan's rows, so the scan's row
/// identity is the result's.
///
/// A pipe operator, a `TOP` clause and a `SELECT ... INTO` are refused
/// outright by [`plan_page`] before this runs, so none of those reasons can
/// reach a returned plan. They are named here anyway: this classification has
/// to be complete on its own reading, not only in combination with what its
/// one caller happens to check first.
fn non_identity_shape(query: &Query, target: PageTarget) -> Option<&'static str> {
    if query.with.is_some() {
        return Some("a WITH clause");
    }
    if !query.pipe_operators.is_empty() {
        return Some("a pipe operator");
    }
    let Some(shape) = shape_of(query) else {
        return Some("a set operation");
    };
    if shape.top.is_some() {
        return Some("a TOP clause");
    }
    if shape.joined {
        return Some("a join");
    }
    if shape.distinct.is_some() {
        return Some("DISTINCT");
    }
    if shape.grouped {
        return Some("GROUP BY");
    }
    if shape.having {
        return Some("HAVING");
    }
    if shape.qualify {
        return Some("QUALIFY");
    }
    if shape.into {
        return Some("SELECT ... INTO");
    }
    // An `EXCLUDE` list drops columns from the projection, so an output name
    // the resolution answered for may not be projected at all. Its own reason
    // rather than the alias-column-list one the generic dialect's misparse
    // produces today: the refusal has to still be right when a dialect that
    // parses `EXCLUDE` as `EXCLUDE` reaches here.
    if shape.exclude {
        return Some("an EXCLUDE list");
    }
    // MySQL's `SQL_CALC_FOUND_ROWS`, `HIGH_PRIORITY` and `STRAIGHT_JOIN`.
    // Refused rather than modelled: one of them is defined in terms of a
    // `LIMIT` this planner owns.
    if shape.select_modifier {
        return Some("a dialect SELECT modifier");
    }
    // `SELECT AS VALUE` and `SELECT AS STRUCT` re-wrap each row into one
    // struct-valued column, so the output names the resolution resolved are
    // not the output names at all.
    if shape.value_table_mode {
        return Some("SELECT AS VALUE or AS STRUCT");
    }
    if shape.other_clause {
        return Some("a row-reshaping clause");
    }
    match (shape.from_table, target.table_name()) {
        // The `FROM` has to be the target table itself: a derived table or a
        // table function projects rows this planner cannot reason about, and
        // `referenced_base_tables` would still report the target underneath it.
        (Some(name), Some(table)) if bare_name(name).as_deref() == Some(table) => None,
        _ => Some("a FROM clause that is not the target table"),
    }
}

/// Whether the statement's own `ORDER BY` decides WHICH rows it returns rather
/// than only the order they come back in.
///
/// The distinction is what [`render_statement`] strips the inner ordering on.
/// For a statement where the ordering only orders, the outer one dominates and
/// the inner one is a second sort of the same rows; for a statement where it
/// selects, dropping it delivers different rows under the same `not_total`
/// report, which is a wrong answer rather than a slow one.
///
/// `DISTINCT ON (...)` is the only construct that reaches here and reads the
/// ordering: it keeps the FIRST row of each `ON` group under it. The rest of
/// the class -- every row limit spelling, a pipe operator, and `WITH FILL` --
/// is refused before the rewrite runs (see the module docs), and a window
/// function is not in the class at all, because `OVER (ORDER BY ...)` carries
/// its own ordering and no window inherits the statement's.
///
/// Read off the outermost body alone, which is the only ordering
/// [`render_statement`] removes. An inner `Query` keeps its own `ORDER BY`
/// verbatim, and a set operation's arm is a bare `SetExpr::Select` that has no
/// ordering of its own to read: the ordering written after a set operation
/// belongs to the operation's result, so no arm's `DISTINCT ON` can consume
/// it.
fn ordering_selects_rows(query: &Query) -> bool {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    matches!(select.distinct, Some(Distinct::On(_)))
}

/// Render the page statement.
fn render_statement(
    query: &Query,
    terms: &[OrderTerm],
    resume: Option<&ResumePosition>,
) -> Result<String, PagePlanError> {
    // The caller's own `ORDER BY` is dropped from the derived table when it
    // only orders: the effective ordering is applied once, outside, where the
    // keyset predicate is, and leaving it would order the same rows twice. It
    // is kept when the row set itself reads it, which is a different statement
    // rather than the same one sorted twice.
    let mut inner = query.clone();
    if !ordering_selects_rows(&inner) {
        inner.order_by = None;
    }

    let ordering = terms
        .iter()
        .map(OrderTerm::render)
        .collect::<Vec<String>>()
        .join(", ");
    let filter = match resume {
        Some(position) => format!(" WHERE {}", keyset_predicate(terms, &position.tuple)?),
        None => String::new(),
    };
    Ok(format!(
        "SELECT * FROM ({inner}) AS {PAGE_ALIAS}{filter} ORDER BY {ordering}"
    ))
}

/// The strict lexicographic keyset predicate for `terms` at `tuple`.
///
/// A float zero in `tuple` is written through [`zero_sign`]; see the module
/// docs for why `-0.0` and `0.0` cannot be compared as literals.
fn keyset_predicate(terms: &[OrderTerm], tuple: &[ResumeValue]) -> Result<String, PagePlanError> {
    if terms.len() != tuple.len() {
        return Err(PagePlanError::ResumeArity {
            expected: terms.len(),
            found: tuple.len(),
        });
    }
    let values = tuple
        .iter()
        .map(ResumeValue::render)
        .collect::<Result<Vec<String>, PagePlanError>>()?;
    let mut disjuncts = Vec::with_capacity(terms.len());
    for (index, term) in terms.iter().enumerate() {
        let mut conjuncts = Vec::with_capacity(index + 1);
        for ((earlier, value), rendered) in terms.iter().zip(tuple).zip(&values).take(index) {
            let column = quote_ident(&earlier.column);
            conjuncts.push(match zero_sign(value) {
                Some(negative) => same_zero(&column, negative),
                None => format!("{column} = {rendered}"),
            });
        }
        let column = quote_ident(&term.column);
        let operator = if term.descending { "<" } else { ">" };
        let value = values.get(index).map_or("", String::as_str);
        conjuncts.push(match tuple.get(index).and_then(zero_sign) {
            // The other zero sorts after this one: `0.0` after `-0.0`
            // ascending, `-0.0` after `0.0` descending.
            Some(negative) if negative != term.descending => {
                format!(
                    "({column} {operator} 0.0 OR {})",
                    same_zero(&column, !negative)
                )
            }
            _ => format!("{column} {operator} {value}"),
        });
        disjuncts.push(format!("({})", conjuncts.join(" AND ")));
    }
    Ok(format!("({})", disjuncts.join(" OR ")))
}

/// For a float zero, whether it is `-0.0`; `None` for every other value.
///
/// DataFusion's comparison operators normalise a zero's sign before
/// comparing, so `"c" = -0.0` holds for a `0.0` row and `"c" > -0.0` does not,
/// while its sort places `-0.0` before `0.0`. A zero boundary therefore
/// compares as `0.0` and reads the sign through [`same_zero`].
fn zero_sign(value: &ResumeValue) -> Option<bool> {
    match value {
        ResumeValue::Float(v) if v.classify() == std::num::FpCategory::Zero => {
            Some(v.is_sign_negative())
        }
        _ => None,
    }
}

/// The predicate holding exactly for a row whose `column` is the zero of the
/// given sign.
///
/// `atan2(c, -1.0)` is π for `0.0` and -π for `-0.0` (IEEE 754 `atan2` keeps
/// the sign of its first argument), and `atan2` is an admitted scalar, so the
/// sign is read inside the statement rather than lost to the comparison.
fn same_zero(column: &str, negative: bool) -> String {
    let sign = if negative { "<" } else { ">" };
    format!("({column} = 0.0 AND atan2({column}, -1.0) {sign} 0.0)")
}

/// The column an expression names, or `None` when it is not a column
/// reference. A qualified reference (`logs.ts`) contributes its last part,
/// which is the output column name.
fn column_of(expr: &SqlExpr) -> Option<String> {
    match expr {
        SqlExpr::Identifier(ident) => Some(ident_name(ident)),
        SqlExpr::CompoundIdentifier(parts) => parts.last().map(ident_name),
        _ => None,
    }
}

/// An identifier's name. An unquoted identifier is lowercased, matching how
/// the planner resolves one; a quoted identifier keeps its case.
fn ident_name(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

/// A table's bare name, lowercased, or `None` when it is qualified or built by
/// a dialect-specific function part.
fn bare_name(name: &ObjectName) -> Option<String> {
    match name.0.as_slice() {
        [only] => only.as_ident().map(ident_name),
        _ => None,
    }
}

/// `column` as it is written into the page statement: always double-quoted,
/// with `"` doubled.
///
/// Unconditionally, with no bare spelling for a plain-looking name. A name
/// that is all lowercase, digits and underscores can still be a reserved word
/// (`select`, `order`, `from`), reachable here through a quoted alias, and
/// emitting one of those bare re-parses it as syntax rather than as the
/// column: the ordering and the keyset predicate would then be about
/// something other than the row. Quoting every name is what makes the rewrite
/// independent of the keyword list of whatever dialect parses it back.
fn quote_ident(column: &str) -> String {
    format!("\"{}\"", column.replace('"', "\"\""))
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;

    use super::*;

    /// The `series_id` value used in every keyset assertion: sixteen `0xab`
    /// bytes, which is a canonical series id's width (ADR-0005).
    const SERIES_ID: [u8; 16] = [0xab; 16];

    /// The page plan's own parse refuses an over-bound statement, rather than
    /// resting on `validate` having run over the same text first (issue #1760).
    /// `plan_page` does call `validate`, but `parse_query` is reachable without
    /// it, and the rewrites below walk the tree it returns once per level.
    ///
    /// The chain runs at [`MAX_STATEMENT_COMPLEXITY`] + 1 rather than deeper:
    /// the claim is that the bound is enforced on this entry point at all, and
    /// the guard is what keeps the depth away from the walks below.
    ///
    /// Flip to watch it fail: replace the `complexity_guard::parse_guarded`
    /// call in `parse_query` with a bare parser build. The parser's own
    /// recursion limit does not bound a flat operator chain, so the over-bound
    /// tree is built and the clone below overflows the stack, aborting the test
    /// binary with SIGABRT rather than reaching a clean `expect_err`. The test
    /// still bites; an abort is a failure.
    #[test]
    fn the_page_plan_parse_refuses_an_over_complex_statement_itself() {
        let chain = "+1".repeat(crate::complexity_guard::MAX_STATEMENT_COMPLEXITY);
        let sql = format!("SELECT 1{chain} FROM samples ORDER BY ts");
        assert!(
            crate::complexity_guard::structural_count(&sql)
                > crate::complexity_guard::MAX_STATEMENT_COMPLEXITY,
            "the probe must exceed the bound to be testing anything"
        );

        let err = parse_query(&sql).expect_err("an over-bound statement is refused");
        assert!(
            matches!(err, PagePlanError::Invalid(ValidationError::TooComplex(_))),
            "expected TooComplex, got {err:?}"
        );
    }

    /// Its hex rendering, spelled out so the assertions below pin the exact
    /// literal text rather than recomputing it the way the code under test
    /// does.
    const SERIES_ID_HEX: &str = "abababababababababababababababab";

    /// ADR-1374 D5: `ravel_query_sql` mints a cursor only when the ORDER BY
    /// plus an appended deterministic tiebreak is a total order. A `samples`
    /// statement ordered by `ts` alone is not unique (one timestamp, many
    /// series), so the planner appends the rest of the row identity and reports
    /// a total order.
    #[test]
    fn appends_the_row_identity_tiebreak_and_reports_a_total_order() {
        let plan = plan_page("SELECT * FROM samples ORDER BY ts", None).expect("planned");

        assert_eq!(plan.tiebreak_appended, ["series_id", "temporality"]);
        assert_eq!(
            plan.order_by,
            vec![
                OrderTerm::ascending("ts"),
                OrderTerm::ascending("series_id"),
                OrderTerm::ascending("temporality"),
            ],
        );
        assert_eq!(plan.not_total, None);
        assert!(plan.total_order());
        assert_eq!(
            plan.statement,
            "SELECT * FROM (SELECT * FROM samples) AS ravel_page \
             ORDER BY \"ts\" ASC, \"series_id\" ASC, \"temporality\" ASC",
        );

        // A statement already ordered by the whole identity needs no tiebreak,
        // and the appended list is empty rather than a repeat of its terms.
        let complete = plan_page(
            "SELECT * FROM samples ORDER BY series_id DESC, temporality, ts",
            None,
        )
        .expect("planned");
        assert_eq!(complete.tiebreak_appended, Vec::<String>::new());
        assert_eq!(
            complete.order_by,
            vec![
                OrderTerm::descending("series_id"),
                OrderTerm::ascending("temporality"),
                OrderTerm::ascending("ts"),
            ],
        );
        assert!(complete.total_order());
        assert_eq!(
            complete.statement,
            "SELECT * FROM (SELECT * FROM samples) AS ravel_page \
             ORDER BY \"series_id\" DESC, \"temporality\" ASC, \"ts\" ASC",
        );
    }

    /// The two ways an ordering cannot be made unique, each reported rather
    /// than guessed at. `logs` has no row identity, so no tiebreak exists to
    /// append; a grouped `samples` statement does not project the scan's rows
    /// one-for-one, so the identity that exists does not carry to its result.
    /// Both are reported as not-total plans, not refusals: D5 pages them under
    /// the equal-group rule instead of a keyset predicate.
    #[test]
    fn reports_not_total_for_an_ordering_it_cannot_make_unique() {
        let logs = plan_page("SELECT * FROM logs ORDER BY ts", None).expect("planned");
        assert_eq!(
            logs.not_total,
            Some(NotTotalOrder::NoRowIdentity { table: "logs" }),
        );
        assert!(!logs.total_order());
        assert_eq!(logs.tiebreak_appended, Vec::<String>::new());
        assert_eq!(logs.order_by, vec![OrderTerm::ascending("ts")]);
        assert_eq!(
            logs.statement,
            "SELECT * FROM (SELECT * FROM logs) AS ravel_page ORDER BY \"ts\" ASC",
        );

        let grouped = plan_page(
            "SELECT ts, count(*) AS hits FROM samples GROUP BY ts ORDER BY ts",
            None,
        )
        .expect("planned");
        assert_eq!(
            grouped.not_total,
            Some(NotTotalOrder::ShapeNotIdentityPreserving { shape: "GROUP BY" }),
        );
        assert!(!grouped.total_order());
        assert_eq!(grouped.tiebreak_appended, Vec::<String>::new());
        assert_eq!(grouped.order_by, vec![OrderTerm::ascending("ts")]);

        // A projection that omits an identity column is the third case: the
        // columns exist on the table but a page's own rows would not carry the
        // values the next cursor position needs.
        let narrow = plan_page("SELECT ts FROM samples ORDER BY ts", None).expect("planned");
        assert_eq!(
            narrow.not_total,
            Some(NotTotalOrder::TiebreakNotProjected {
                missing: vec!["series_id".to_string(), "temporality".to_string()],
            }),
        );
        assert!(!narrow.total_order());
        assert_eq!(narrow.tiebreak_appended, Vec::<String>::new());
    }

    /// A statement that projects `ts` and `series_id` but not `temporality` is
    /// not a total order, because a cumulative and a delta sample of one series
    /// at one timestamp tie on both. It keeps the two keys it does project as
    /// its tiebreak, so a group of equal rows is at most that pair, and with no
    /// ORDER BY of its own it still plans.
    ///
    /// FLIP: clearing the appended keys whenever one is missing leaves `ts`
    /// alone as the order of the first statement and refuses the second with
    /// `NoOrdering`.
    /// FLIP: an identity of `ts` and `series_id` reports both as total.
    #[test]
    fn a_statement_without_temporality_keeps_the_rest_of_the_identity() {
        for (sql, appended) in [
            (
                "SELECT ts, series_id, value FROM samples ORDER BY ts",
                vec!["series_id"],
            ),
            (
                "SELECT ts, series_id, value FROM samples",
                vec!["ts", "series_id"],
            ),
            (
                "SELECT ts, series_id FROM samples ORDER BY ts, series_id",
                vec![],
            ),
        ] {
            let plan = plan_page(sql, None).expect("planned");
            assert_eq!(plan.tiebreak_appended, appended, "{sql}");
            assert_eq!(
                plan.order_by,
                [
                    OrderTerm::ascending("ts"),
                    OrderTerm::ascending("series_id")
                ],
                "{sql}"
            );
            assert_eq!(
                plan.not_total,
                Some(NotTotalOrder::TiebreakNotProjected {
                    missing: vec!["temporality".to_string()],
                }),
                "{sql}"
            );
        }
    }

    /// A resume position becomes the strict lexicographic keyset predicate,
    /// with the comparison flipped per DESC term. Asserted as exact statement
    /// text: the whole point of the planner is the text it emits.
    #[test]
    fn a_resume_position_becomes_the_expected_keyset_predicate() {
        let resume = ResumePosition::new(vec![
            ResumeValue::TimestampNanos(500),
            ResumeValue::FixedSizeBinary(SERIES_ID.to_vec()),
            ResumeValue::Str("cumulative".to_string()),
        ]);
        let same_series = format!(
            "\"series_id\" = arrow_cast(decode('{SERIES_ID_HEX}', 'hex'), 'FixedSizeBinary(16)')"
        );

        let plan = plan_page("SELECT * FROM samples ORDER BY ts", Some(&resume)).expect("planned");
        assert_eq!(
            plan.statement,
            format!(
                "SELECT * FROM (SELECT * FROM samples) AS ravel_page \
                 WHERE ((\"ts\" > arrow_cast(500, 'Timestamp(Nanosecond, None)')) \
                 OR (\"ts\" = arrow_cast(500, 'Timestamp(Nanosecond, None)') \
                 AND \"series_id\" > arrow_cast(decode('{SERIES_ID_HEX}', 'hex'), \
                 'FixedSizeBinary(16)')) \
                 OR (\"ts\" = arrow_cast(500, 'Timestamp(Nanosecond, None)') \
                 AND {same_series} AND \"temporality\" > 'cumulative')) \
                 ORDER BY \"ts\" ASC, \"series_id\" ASC, \"temporality\" ASC"
            ),
        );

        // Descending on the leading term flips only that term's comparison;
        // the equality conjunct and the appended ascending tiebreak are
        // unchanged.
        let descending =
            plan_page("SELECT * FROM samples ORDER BY ts DESC", Some(&resume)).expect("planned");
        assert_eq!(
            descending.statement,
            format!(
                "SELECT * FROM (SELECT * FROM samples) AS ravel_page \
                 WHERE ((\"ts\" < arrow_cast(500, 'Timestamp(Nanosecond, None)')) \
                 OR (\"ts\" = arrow_cast(500, 'Timestamp(Nanosecond, None)') \
                 AND \"series_id\" > arrow_cast(decode('{SERIES_ID_HEX}', 'hex'), \
                 'FixedSizeBinary(16)')) \
                 OR (\"ts\" = arrow_cast(500, 'Timestamp(Nanosecond, None)') \
                 AND {same_series} AND \"temporality\" > 'cumulative')) \
                 ORDER BY \"ts\" DESC, \"series_id\" ASC, \"temporality\" ASC"
            ),
        );

        // The caller's own predicate survives inside the derived table, and
        // the keyset lands outside it.
        let filtered = plan_page(
            "SELECT * FROM samples WHERE value > 1 ORDER BY ts",
            Some(&resume),
        )
        .expect("planned");
        assert_eq!(
            filtered.statement,
            format!(
                "SELECT * FROM (SELECT * FROM samples WHERE value > 1) AS ravel_page \
                 WHERE ((\"ts\" > arrow_cast(500, 'Timestamp(Nanosecond, None)')) \
                 OR (\"ts\" = arrow_cast(500, 'Timestamp(Nanosecond, None)') \
                 AND \"series_id\" > arrow_cast(decode('{SERIES_ID_HEX}', 'hex'), \
                 'FixedSizeBinary(16)')) \
                 OR (\"ts\" = arrow_cast(500, 'Timestamp(Nanosecond, None)') \
                 AND {same_series} AND \"temporality\" > 'cumulative')) \
                 ORDER BY \"ts\" ASC, \"series_id\" ASC, \"temporality\" ASC"
            ),
        );
    }

    /// A resume tuple that does not match the effective terms is refused
    /// rather than truncated: the effective terms include whatever tiebreak
    /// was appended, so the arity a caller has to supply is the plan's, not
    /// the statement's. The two-value tuple is the position a build before the
    /// `temporality` column recorded for the same statement: it is refused, not
    /// resumed from, because it does not say which of two rows at its boundary
    /// was served.
    ///
    /// FLIP: an identity of `ts` and `series_id` admits the two-value tuple.
    #[test]
    fn a_resume_tuple_of_the_wrong_arity_is_refused() {
        let previous_identity = vec![
            ResumeValue::TimestampNanos(500),
            ResumeValue::FixedSizeBinary(SERIES_ID.to_vec()),
        ];
        for tuple in [vec![ResumeValue::TimestampNanos(500)], previous_identity] {
            let found = tuple.len();
            let err = plan_page(
                "SELECT * FROM samples ORDER BY ts",
                Some(&ResumePosition::new(tuple)),
            )
            .expect_err("refused");
            assert_eq!(err, PagePlanError::ResumeArity { expected: 3, found });
        }
    }

    /// A resume tuple of the right length is refused when a value is not the
    /// variant its term's proven type takes, at the first position and at a
    /// later one, and the refusal names the position and both types. A
    /// fixed-width binary of another width is another type.
    ///
    /// FLIP: with `check_resume_types`'s loop reading
    /// `.zip(tuple).enumerate().take(1)`, only the first position is checked
    /// and the two later-position cases plan.
    /// FLIP: with the loop removed, so only the length is checked, every case
    /// plans.
    #[test]
    fn a_resume_value_of_another_type_is_refused_at_any_position() {
        let mismatch = |position: usize, column: &str, expected: &str, found: &str| {
            PagePlanError::ResumeValueTypeMismatch {
                position,
                column: column.to_string(),
                expected: expected.to_string(),
                found: found.to_string(),
            }
        };
        let cases = [
            (
                "SELECT * FROM samples ORDER BY ts",
                vec![
                    ResumeValue::Int(500),
                    ResumeValue::FixedSizeBinary(SERIES_ID.to_vec()),
                    ResumeValue::Str("delta".to_string()),
                ],
                mismatch(1, "ts", "TimestampNanos", "Int"),
            ),
            (
                "SELECT * FROM samples ORDER BY ts",
                vec![
                    ResumeValue::TimestampNanos(500),
                    ResumeValue::FixedSizeBinary(vec![0x11; 8]),
                    ResumeValue::Str("delta".to_string()),
                ],
                mismatch(2, "series_id", "FixedSizeBinary(16)", "FixedSizeBinary(8)"),
            ),
            (
                "SELECT * FROM logs ORDER BY severity_text, ts, flags",
                vec![
                    ResumeValue::Str("info".to_string()),
                    ResumeValue::TimestampNanos(500),
                    ResumeValue::Int(5),
                ],
                mismatch(3, "flags", "UInt", "Int"),
            ),
        ];
        for (sql, tuple, expected) in cases {
            let err =
                plan_page(sql, Some(&ResumePosition::new(tuple.clone()))).expect_err("refused");
            assert_eq!(err, expected, "{sql} at {tuple:?}");
        }
        assert_eq!(
            mismatch(3, "flags", "UInt", "Int").to_string(),
            "resume value 3 is Int, but the ORDER BY term `flags` at that position \
             takes UInt",
        );

        // The same tuples with every value of its term's type plan.
        for (sql, tuple) in [
            (
                "SELECT * FROM samples ORDER BY ts",
                vec![
                    ResumeValue::TimestampNanos(500),
                    ResumeValue::FixedSizeBinary(SERIES_ID.to_vec()),
                    ResumeValue::Str("delta".to_string()),
                ],
            ),
            (
                "SELECT * FROM logs ORDER BY severity_text, ts, flags",
                vec![
                    ResumeValue::Str("info".to_string()),
                    ResumeValue::TimestampNanos(500),
                    ResumeValue::UInt(5),
                ],
            ),
        ] {
            let plan = plan_page(sql, Some(&ResumePosition::new(tuple)));
            assert!(plan.is_ok(), "{sql} should plan, got {plan:?}");
        }
    }

    /// The types DataFusion gives the expressions and literals whose kinds
    /// `expression_cursor_support` and `literal_cursor_support` prove, read
    /// off a planned statement's schema, and the planner's kind for each one
    /// equal to [`cursor_support`] of that type.
    ///
    /// A sign is part of the expression: `-9223372036854775808` is `Int64`
    /// although its unsigned text only fits `u64`, and a literal below
    /// `i64::MIN` is `Float64`, which no resume kind carries exactly.
    ///
    /// FLIP: with `expression_cursor_support` stripping a sign before it
    /// classifies the literal by its text, `min` is proven `UInt` against
    /// DataFusion's `Int64`, and `below_min` and `neg_u64_max` are proven
    /// `UInt` against `Float64`.
    #[tokio::test]
    async fn datafusion_types_the_proven_expressions_as_their_kinds_say() {
        let cases = [
            ("signed", "9223372036854775807", DataType::Int64),
            ("unsigned", "9223372036854775808", DataType::UInt64),
            ("s", "'x'", DataType::Utf8),
            ("b", "TRUE", DataType::Boolean),
            ("neg_one", "-1", DataType::Int64),
            ("min", "-9223372036854775808", DataType::Int64),
            ("below_min", "-9223372036854775809", DataType::Float64),
            ("neg_u64_max", "-18446744073709551615", DataType::Float64),
            ("neg_nested", "-(5)", DataType::Int64),
            ("neg_neg", "-(-5)", DataType::Int64),
            ("plus", "+5", DataType::Int64),
            ("plus_unsigned", "+9223372036854775808", DataType::UInt64),
        ];
        let projection = cases
            .iter()
            .map(|(name, expr, _)| format!("{expr} AS {name}"))
            .collect::<Vec<String>>()
            .join(", ");
        let ctx = SessionContext::new();
        let frame = ctx
            .sql(&format!("SELECT {projection} FROM (VALUES (1)) AS t(c)"))
            .await
            .expect("planned");
        let types: Vec<(String, DataType)> = frame
            .schema()
            .fields()
            .iter()
            .map(|field| (field.name().clone(), field.data_type().clone()))
            .collect();
        assert_eq!(
            types,
            cases
                .iter()
                .map(|(name, _, ty)| ((*name).to_string(), ty.clone()))
                .collect::<Vec<_>>(),
        );

        let query = parse_query(&format!("SELECT {projection}")).expect("parsed");
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("not a select");
        };
        for ((name, text, ty), item) in cases.iter().zip(&select.projection) {
            let datafusion::sql::sqlparser::ast::SelectItem::ExprWithAlias { expr, .. } = item
            else {
                panic!("{name} is not an aliased expression");
            };
            let planned = match expression_cursor_support(expr) {
                CursorSupport::Exact(kind) => Some(kind),
                CursorSupport::Unrepresentable(_) => None,
            };
            let engine = match cursor_support(ty) {
                CursorSupport::Exact(kind) => Some(kind),
                CursorSupport::Unrepresentable(_) => None,
            };
            assert_eq!(planned, engine, "{name} = {text}, typed {ty} by DataFusion");
        }
    }

    /// The kinds an expression term and a literal term are proven to take:
    /// `-3` is `Int64`, an integer literal past `i64::MAX` is `UInt64`, a
    /// quoted string is `Utf8`.
    ///
    /// FLIP: with `literal_cursor_support` answering `ResumeKind::Int` for
    /// every number, the `u64` literal's `UInt` value is refused.
    #[test]
    fn expression_and_literal_terms_take_their_engine_types() {
        let sql = "SELECT severity_text, -3 AS n, 18446744073709551615 AS big, \
                   'x' AS s FROM logs GROUP BY severity_text \
                   ORDER BY n, big, s, severity_text";
        let plan = plan_page(sql, None).expect("planned");
        assert_eq!(plan.order_by.len(), 4, "{:?}", plan.order_by);
        let tuple = vec![
            ResumeValue::Int(3),
            ResumeValue::UInt(u64::MAX),
            ResumeValue::Str("x".to_string()),
            ResumeValue::Str("info".to_string()),
        ];
        let plan = plan_page(sql, Some(&ResumePosition::new(tuple)));
        assert!(plan.is_ok(), "{sql} should plan, got {plan:?}");
        let err = plan_page(
            sql,
            Some(&ResumePosition::new(vec![
                ResumeValue::UInt(3),
                ResumeValue::UInt(u64::MAX),
                ResumeValue::Str("x".to_string()),
                ResumeValue::Str("info".to_string()),
            ])),
        )
        .expect_err("refused");
        assert_eq!(
            err,
            PagePlanError::ResumeValueTypeMismatch {
                position: 1,
                column: "n".to_string(),
                expected: "Int".to_string(),
                found: "UInt".to_string(),
            },
        );
    }

    /// A float zero in a tuple is written as `0.0` with its sign read through
    /// `atan2`, in the earlier term's equality and in the last term's
    /// comparison alike. `plan_page` refuses a float against the `ts` term by
    /// type, so the statements are rendered through [`render_statement`], the
    /// step that writes the keyset predicate.
    ///
    /// FLIP: with `keyset_predicate` splicing the rendered literal for a zero
    /// (the planner before #3682), the statement reads `"ts" > -0.0` and
    /// `"ts" = -0.0`, and both comparisons fail.
    #[test]
    fn a_float_zero_in_a_callers_tuple_is_compared_with_its_sign() {
        let series = format!("arrow_cast(decode('{SERIES_ID_HEX}', 'hex'), 'FixedSizeBinary(16)')");
        let query = parse_query("SELECT * FROM samples").expect("parsed");
        let render = |descending: bool, position: &ResumePosition| {
            let ts = if descending {
                OrderTerm::descending("ts")
            } else {
                OrderTerm::ascending("ts")
            };
            render_statement(
                &query,
                &[ts, OrderTerm::ascending("series_id")],
                Some(position),
            )
            .expect("rendered")
        };
        let negative = ResumePosition::new(vec![
            ResumeValue::Float(-0.0),
            ResumeValue::FixedSizeBinary(SERIES_ID.to_vec()),
        ]);
        assert_eq!(
            plan_page(
                "SELECT ts, series_id FROM samples ORDER BY ts",
                Some(&negative)
            )
            .expect_err("refused"),
            PagePlanError::ResumeValueTypeMismatch {
                position: 1,
                column: "ts".to_string(),
                expected: "TimestampNanos".to_string(),
                found: "Float".to_string(),
            },
        );
        assert_eq!(
            render(false, &negative),
            format!(
                "SELECT * FROM (SELECT * FROM samples) AS ravel_page \
                 WHERE (((\"ts\" > 0.0 OR (\"ts\" = 0.0 AND atan2(\"ts\", -1.0) > 0.0))) \
                 OR ((\"ts\" = 0.0 AND atan2(\"ts\", -1.0) < 0.0) \
                 AND \"series_id\" > {series})) \
                 ORDER BY \"ts\" ASC, \"series_id\" ASC"
            ),
        );
        assert_eq!(
            render(true, &negative),
            format!(
                "SELECT * FROM (SELECT * FROM samples) AS ravel_page \
                 WHERE ((\"ts\" < -0.0) \
                 OR ((\"ts\" = 0.0 AND atan2(\"ts\", -1.0) < 0.0) \
                 AND \"series_id\" > {series})) \
                 ORDER BY \"ts\" DESC, \"series_id\" ASC"
            ),
        );

        let positive = ResumePosition::new(vec![
            ResumeValue::Float(0.0),
            ResumeValue::FixedSizeBinary(SERIES_ID.to_vec()),
        ]);
        assert_eq!(
            render(true, &positive),
            format!(
                "SELECT * FROM (SELECT * FROM samples) AS ravel_page \
                 WHERE (((\"ts\" < 0.0 OR (\"ts\" = 0.0 AND atan2(\"ts\", -1.0) < 0.0))) \
                 OR ((\"ts\" = 0.0 AND atan2(\"ts\", -1.0) > 0.0) \
                 AND \"series_id\" > {series})) \
                 ORDER BY \"ts\" DESC, \"series_id\" ASC"
            ),
        );
    }

    /// Each resume value renders as the literal form its column type compares
    /// against without coercion, and a string closes over its own quote.
    #[test]
    fn resume_values_render_as_their_sql_literals() {
        // The signed variant, on the non-nullable Int64 `spans.duration_ns`.
        let plan = plan_page(
            "SELECT * FROM spans ORDER BY name, duration_ns",
            Some(&ResumePosition::new(vec![
                ResumeValue::Str("it's here".to_string()),
                ResumeValue::Int(-7),
            ])),
        )
        .expect("planned");
        assert_eq!(
            plan.statement,
            "SELECT * FROM (SELECT * FROM spans) AS ravel_page \
             WHERE ((\"name\" > 'it''s here') \
             OR (\"name\" = 'it''s here' AND \"duration_ns\" > -7)) \
             ORDER BY \"name\" ASC, \"duration_ns\" ASC",
        );

        // The unsigned variant, on the one non-nullable UInt column any public
        // schema declares: `alerts.writer_seq`.
        let unsigned = plan_page(
            "SELECT * FROM alerts ORDER BY writer_seq",
            Some(&ResumePosition::new(vec![ResumeValue::UInt(
                18_446_744_073_709_551_615,
            )])),
        )
        .expect("planned");
        assert_eq!(
            unsigned.statement,
            "SELECT * FROM (SELECT * FROM alerts) AS ravel_page \
             WHERE ((\"writer_seq\" > 18446744073709551615)) \
             ORDER BY \"writer_seq\" ASC",
        );

        // The fixed-width binary variant, on `samples.series_id`.
        let fixed = plan_page(
            "SELECT * FROM samples ORDER BY series_id, ts",
            Some(&ResumePosition::new(vec![
                ResumeValue::FixedSizeBinary(SERIES_ID.to_vec()),
                ResumeValue::TimestampNanos(1),
                ResumeValue::Str("delta".to_string()),
            ])),
        )
        .expect("planned");
        assert!(
            fixed.statement.contains(&format!(
                "\"series_id\" > arrow_cast(decode('{SERIES_ID_HEX}', 'hex'), \
                 'FixedSizeBinary(16)')"
            )),
            "unexpected fixed size binary literal in {}",
            fixed.statement
        );

        // `severity_text` is not a float term, so `plan_page` refuses a NaN by
        // its type before rendering it; rendering one is refused on its own.
        let nan = ResumePosition::new(vec![
            ResumeValue::Float(f64::NAN),
            ResumeValue::TimestampNanos(1),
        ]);
        let err = plan_page("SELECT * FROM logs ORDER BY severity_text, ts", Some(&nan))
            .expect_err("refused");
        assert_eq!(
            err,
            PagePlanError::ResumeValueTypeMismatch {
                position: 1,
                column: "severity_text".to_string(),
                expected: "Str".to_string(),
                found: "Float".to_string(),
            },
        );
        let query = parse_query("SELECT * FROM logs").expect("parsed");
        let terms = [
            OrderTerm::ascending("severity_text"),
            OrderTerm::ascending("ts"),
        ];
        assert_eq!(
            render_statement(&query, &terms, Some(&nan)).expect_err("refused"),
            PagePlanError::NonFiniteResumeValue,
        );
    }

    /// Every [`ResumeValue`] variant's exact rendered literal, including the
    /// three no statement-level assertion can reach.
    ///
    /// `Bool` and `Binary` describe declared attribute columns, and `UInt`
    /// beyond `alerts.writer_seq` likewise: a declared column is nullable, so
    /// [`PagePlanError::OrderTermNullable`] refuses an ordering on one and no
    /// page statement can carry the literal. `Float` reaches a page statement
    /// only at an integer `avg` term, which is never `-0.0`, so the negative
    /// zero is pinned here too. The literal is
    /// still this module's contract with whatever mints a cursor and with
    /// [`render_statement`], which writes whatever tuple it is given, so it is
    /// pinned here rather than left unasserted.
    #[test]
    fn every_resume_variant_renders_its_exact_sql_literal() {
        let cases: Vec<(ResumeValue, String)> = vec![
            (ResumeValue::Int(-7), "-7".to_string()),
            (ResumeValue::Int(0), "0".to_string()),
            (ResumeValue::UInt(0), "0".to_string()),
            (
                ResumeValue::UInt(18_446_744_073_709_551_615),
                "18446744073709551615".to_string(),
            ),
            (ResumeValue::Bool(true), "TRUE".to_string()),
            (ResumeValue::Bool(false), "FALSE".to_string()),
            (ResumeValue::Float(-0.5), "-0.5".to_string()),
            (ResumeValue::Float(-0.0), "-0.0".to_string()),
            (
                ResumeValue::Str("it's here".to_string()),
                "'it''s here'".to_string(),
            ),
            (
                ResumeValue::TimestampNanos(500),
                "arrow_cast(500, 'Timestamp(Nanosecond, None)')".to_string(),
            ),
            (
                ResumeValue::Binary(Vec::new()),
                "decode('', 'hex')".to_string(),
            ),
            (
                ResumeValue::Binary(vec![0x00, 0xde, 0xad, 0xff]),
                "decode('00deadff', 'hex')".to_string(),
            ),
            (
                ResumeValue::FixedSizeBinary(vec![0x01, 0x02]),
                "arrow_cast(decode('0102', 'hex'), 'FixedSizeBinary(2)')".to_string(),
            ),
            (
                ResumeValue::FixedSizeBinary(SERIES_ID.to_vec()),
                format!("arrow_cast(decode('{SERIES_ID_HEX}', 'hex'), 'FixedSizeBinary(16)')"),
            ),
        ];
        for (value, expected) in &cases {
            assert_eq!(
                &value.render().expect("rendered"),
                expected,
                "unexpected literal for {value:?}"
            );
        }
    }

    /// Everything the planner refuses outright, with the reason each carries.
    /// A refusal is the deliverable for these: a page planned from any of them
    /// would either return rows past a bound the caller set or resume at a
    /// position it cannot reproduce.
    #[test]
    fn refuses_the_statements_that_have_no_deterministic_page() {
        let cases: Vec<(&str, PagePlanError)> = vec![
            (
                "SELECT * FROM samples ORDER BY ts LIMIT 10",
                PagePlanError::RowLimitInStatement,
            ),
            (
                "SELECT * FROM samples ORDER BY ts OFFSET 10 ROWS",
                PagePlanError::RowLimitInStatement,
            ),
            // A `TOP` clause is a row limit whatever the projection is. The
            // wildcard spelling used to slip the check and be planned as a
            // not-total page that re-applied the caller's own cap per page.
            (
                "SELECT TOP 5 * FROM samples ORDER BY ts",
                PagePlanError::RowLimitInStatement,
            ),
            (
                "SELECT TOP 5 ts, series_id FROM samples ORDER BY ts",
                PagePlanError::RowLimitInStatement,
            ),
            // Pipe operators. The parser's dialect accepts them and `Display`
            // re-emits them, so a pipe not read here survives into the derived
            // table with every guard above it satisfied by the SELECT body.
            (
                "SELECT * FROM samples |> LIMIT 10",
                PagePlanError::PipeOperator,
            ),
            (
                "SELECT * FROM samples ORDER BY ts |> LIMIT 10",
                PagePlanError::PipeOperator,
            ),
            (
                "SELECT * FROM samples ORDER BY ts |> UNION ALL (SELECT * FROM samples)",
                PagePlanError::PipeOperator,
            ),
            (
                "SELECT * FROM samples ORDER BY ts |> JOIN samples AS s2 ON true",
                PagePlanError::PipeOperator,
            ),
            // Nullable ordering terms: a projected expression whose
            // nullability no schema lookup answers, and a column the schema
            // declares nullable outright. The two carry different refusals,
            // because the repairs differ.
            (
                "SELECT nullif(value, 0) AS v, ts, series_id FROM samples ORDER BY v",
                PagePlanError::OrderTermNullabilityUnknown {
                    column: "v".to_string(),
                    reason: unproven::EXPRESSION_NOT_PROVABLE,
                },
            ),
            (
                "SELECT * FROM logs ORDER BY trace_id, ts",
                PagePlanError::OrderTermNullable {
                    column: "trace_id".to_string(),
                },
            ),
            (
                "SELECT * FROM samples ORDER BY ts + 1",
                PagePlanError::OrderTermNotColumn {
                    term: "ts + 1".to_string(),
                },
            ),
            (
                "SELECT ts, series_id FROM samples ORDER BY value",
                PagePlanError::OrderTermNotProjected {
                    column: "value".to_string(),
                },
            ),
            (
                "SELECT * FROM samples ORDER BY ts NULLS LAST",
                PagePlanError::UnsupportedOrderOption {
                    column: "ts".to_string(),
                    option: "NULLS FIRST/LAST",
                },
            ),
            (
                "SELECT * FROM logs JOIN samples ON logs.ts = samples.ts ORDER BY logs.ts",
                PagePlanError::CrossSignal,
            ),
            (
                "SELECT * FROM logs",
                PagePlanError::NoOrdering { target: "logs" },
            ),
            (
                "SELECT 1",
                PagePlanError::NoOrdering {
                    target: "a statement with no base table",
                },
            ),
        ];
        for (sql, expected) in cases {
            let err = plan_page(sql, None).expect_err("refused");
            assert_eq!(err, expected, "unexpected refusal for {sql:?}");
        }
    }

    /// One signal table beside a Parquet table is not paged, in either order
    /// and however the other table is reached (ADR-2904 decision 11): the
    /// cursor pins one signal snapshot, and one signal row can join many
    /// Parquet rows.
    #[test]
    fn a_signal_table_beside_a_parquet_table_is_not_paged() {
        for sql in [
            "SELECT s.ts, s.series_id FROM samples s JOIN hits h ON s.ts = h.ts \
             ORDER BY s.ts, s.series_id",
            "SELECT h.id, l.ts FROM hits h JOIN logs l ON h.ts = l.ts ORDER BY l.ts",
            "SELECT ts FROM logs WHERE body IN (SELECT name FROM hits) ORDER BY ts",
        ] {
            assert_eq!(page_target(sql), Err(PagePlanError::CrossSignal), "{sql}");
            assert_eq!(
                plan_page(sql, None).expect_err("refused"),
                PagePlanError::CrossSignal,
                "{sql}"
            );
        }
    }

    /// A statement naming only Parquet tables, one or a join of two, has no
    /// signal snapshot to page and keeps reporting no table.
    #[test]
    fn a_parquet_only_join_still_reports_no_table() {
        for sql in [
            "SELECT id FROM hits ORDER BY id",
            "SELECT h.id FROM hits h JOIN visits v ON h.id = v.id ORDER BY h.id",
        ] {
            assert_eq!(page_target(sql), Ok(PageTarget::NoTable), "{sql}");
        }
    }

    /// The validation gate runs first and unchanged, so a statement the
    /// executor would refuse is never rewritten into a pageable one.
    #[test]
    fn refuses_what_the_read_only_gate_refuses() {
        let err = plan_page("DELETE FROM samples", None).expect_err("refused");
        assert!(
            matches!(err, PagePlanError::Invalid(_)),
            "expected a validation refusal, got {err:?}"
        );
    }

    /// Every pipe operator is refused, whatever the pipe carries.
    ///
    /// The first three are the demonstrated defects of the first cut of this
    /// module: a pipe row limit was planned with `total_order() == true` and
    /// the caller's own cap re-applied per page, and a pipe union or join
    /// reported a total order while the tiebreak columns were no longer a key.
    /// Every guard above them was satisfied because they all read the `SELECT`
    /// body, which a pipe runs after. The rest are here because the refusal
    /// has to rest on the presence of a pipe rather than on a list of kinds:
    /// one that only reprojects or renames still makes the body an incomplete
    /// description of the rows, and a kind a later sqlparser adds has to be
    /// refused without this test being edited.
    #[test]
    fn refuses_every_pipe_operator_whatever_it_carries() {
        let cases = [
            "SELECT * FROM samples ORDER BY ts |> LIMIT 10",
            "SELECT * FROM samples ORDER BY ts |> UNION ALL (SELECT * FROM samples)",
            "SELECT * FROM samples ORDER BY ts |> JOIN samples AS s2 ON true",
            "SELECT * FROM samples ORDER BY ts |> INTERSECT DISTINCT (SELECT * FROM samples)",
            "SELECT * FROM samples ORDER BY ts |> EXCEPT DISTINCT (SELECT * FROM samples)",
            "SELECT * FROM samples ORDER BY ts |> AGGREGATE count(*)",
            "SELECT * FROM samples ORDER BY ts |> WHERE value > 1",
            "SELECT * FROM samples ORDER BY ts |> ORDER BY value",
            "SELECT * FROM samples ORDER BY ts |> SELECT ts",
            "SELECT * FROM samples ORDER BY ts |> DROP value",
            "SELECT * FROM samples ORDER BY ts |> AS renamed",
            "SELECT * FROM samples |> LIMIT 10",
        ];
        for sql in cases {
            let err = plan_page(sql, None).expect_err("refused");
            assert_eq!(err, PagePlanError::PipeOperator, "unexpected for {sql:?}");
            assert_eq!(
                err.to_string(),
                "a statement using a pipe operator cannot be paged; a pipe \
                 reshapes the rows after the SELECT body a page is planned from",
            );
        }
    }

    /// A pipe operator is refused wherever it sits, not only on the outermost
    /// `Query`.
    ///
    /// The five positions below each carry their own `Query`, and the guard
    /// used to read the top-level one alone: every one of these planned, with
    /// the pipe re-emitted verbatim into the derived table by `Display`. The
    /// `WHERE`-subquery case is the demonstrated defect -- `SELECT * FROM
    /// samples WHERE series_id IN (SELECT series_id FROM samples |> LIMIT 5)
    /// ORDER BY ts` planned with `not_total: None`, so the tool minted a
    /// cursor over an inner relation that re-picks five arbitrary series on
    /// every page.
    #[test]
    fn refuses_a_pipe_at_every_nesting_depth() {
        let cases = [
            // A subquery in WHERE.
            "SELECT * FROM samples WHERE series_id IN \
             (SELECT series_id FROM samples |> LIMIT 5) ORDER BY ts",
            // A scalar subquery in the projection.
            "SELECT ts, series_id, (SELECT max(value) FROM samples |> LIMIT 1) AS m \
             FROM samples ORDER BY ts",
            // A derived table in FROM.
            "SELECT * FROM (SELECT ts, series_id FROM samples |> WHERE value > 1) AS x \
             ORDER BY ts",
            // An arm of a set operation.
            "SELECT ts FROM samples UNION ALL (SELECT ts FROM samples |> LIMIT 5) ORDER BY ts",
            // A CTE in a WITH clause.
            "WITH c AS (SELECT ts, series_id FROM samples |> LIMIT 5) \
             SELECT * FROM c ORDER BY ts",
        ];
        for sql in cases {
            let err = plan_page(sql, None).expect_err("refused");
            assert_eq!(err, PagePlanError::PipeOperator, "unexpected for {sql:?}");
        }
    }

    /// A row limit is refused wherever it sits, for the same reason and by the
    /// same walk.
    ///
    /// An inner `LIMIT 5` with no ordering of its own selects five arbitrary
    /// rows, and it is re-evaluated on every page because the wrap re-emits
    /// it: page 2 resumes past page 1's last row of a relation that no longer
    /// contains the same rows. The refusal covers a nested limit that WOULD be
    /// deterministic too; see [`reject_nested_unpageable_clauses`].
    #[test]
    fn refuses_a_row_limit_at_every_nesting_depth() {
        let cases = [
            // A subquery in WHERE.
            "SELECT * FROM samples WHERE series_id IN \
             (SELECT series_id FROM samples LIMIT 5) ORDER BY ts",
            // A scalar subquery in the projection.
            "SELECT ts, series_id, (SELECT max(value) FROM samples LIMIT 1) AS m \
             FROM samples ORDER BY ts",
            // A derived table in FROM, in all three spellings a row cap has.
            "SELECT * FROM (SELECT ts, series_id FROM samples LIMIT 5) AS x ORDER BY ts",
            "SELECT * FROM (SELECT ts, series_id FROM samples OFFSET 5 ROWS) AS x ORDER BY ts",
            "SELECT * FROM (SELECT TOP 5 ts, series_id FROM samples) AS x ORDER BY ts",
            // An arm of a set operation, as a Query operand and as a bare
            // SELECT body carrying a TOP.
            "SELECT ts FROM samples UNION ALL (SELECT ts FROM samples LIMIT 5) ORDER BY ts",
            "SELECT ts FROM samples UNION ALL SELECT TOP 5 ts FROM samples ORDER BY ts",
            // A CTE in a WITH clause.
            "WITH c AS (SELECT ts, series_id FROM samples LIMIT 5) SELECT * FROM c ORDER BY ts",
        ];
        for sql in cases {
            let err = plan_page(sql, None).expect_err("refused");
            assert_eq!(
                err,
                PagePlanError::RowLimitInStatement,
                "unexpected for {sql:?}"
            );
        }
    }

    /// An ordering term that can be NULL is refused rather than served as if
    /// it were sound.
    ///
    /// Refusing the `NULLS FIRST`/`NULLS LAST` spellings does not cover this:
    /// omitting the option leaves the NULL rows in the sequence at a session
    /// default's position, and every keyset disjunct is NULL for those rows,
    /// so they land on no page at all. That is a dropped row on both the total
    /// and the not-total path, because the keyset predicate is what resumes
    /// both. Proof of NON NULL has to come from the statement's own text, and
    /// it does for a bare reference to a column the target's public schema
    /// declares non-nullable and for nothing else.
    ///
    /// These are the cases where the schema ANSWERS, and answers nullable.
    /// The cases where it cannot answer carry
    /// [`PagePlanError::OrderTermNullabilityUnknown`] instead and are pinned
    /// by the tests below; the split matters because only these have a repair
    /// the caller can make from the message alone.
    #[test]
    fn refuses_an_ordering_term_that_can_be_null() {
        let cases: Vec<(&str, &str)> = vec![
            // Columns the schemas declare nullable, one per table that has
            // one.
            ("SELECT * FROM logs ORDER BY span_id, ts", "span_id"),
            ("SELECT * FROM spans ORDER BY service_name", "service_name"),
            ("SELECT * FROM alerts ORDER BY alert_id", "alert_id"),
        ];
        for (sql, column) in cases {
            let err = plan_page(sql, None).expect_err("refused");
            assert_eq!(
                err,
                PagePlanError::OrderTermNullable {
                    column: column.to_string(),
                },
                "unexpected refusal for {sql:?}"
            );
            assert_eq!(
                err.to_string(),
                format!(
                    "the ORDER BY term `{column}` is not known to be NON NULL, \
                     and a keyset comparison against NULL selects no rows, so \
                     the rows whose `{column}` is NULL would appear on no page"
                ),
            );
        }

        // The cases the schema cannot answer for. Each names the link of the
        // proof that is missing, so a caller can tell a planner gap from a
        // column that really can be NULL.
        let unproven_cases: Vec<(&str, &str, &str)> = vec![
            // A projected expression: the case reachable on the TOTAL path.
            // This used to report `total_order() == true` while every keyset
            // disjunct was NULL for the rows `nullif` nulled out.
            (
                "SELECT nullif(value, 0) AS v, ts, series_id FROM samples ORDER BY v",
                "v",
                unproven::EXPRESSION_NOT_PROVABLE,
            ),
            // An output name the projection gives twice from different
            // columns: both are columns, but which one the term means is not
            // readable from the text, so the nullable one cannot be ruled out.
            (
                "SELECT ts AS a, trace_id AS a FROM logs ORDER BY a",
                "a",
                unproven::AMBIGUOUS_NAME,
            ),
            // A set-operation body carries no readable projection at all.
            (
                "SELECT ts FROM logs UNION ALL SELECT ts FROM logs ORDER BY ts",
                "ts",
                unproven::SET_OPERATION,
            ),
        ];
        for (sql, column, reason) in unproven_cases {
            let err = plan_page(sql, None).expect_err("refused");
            assert_eq!(
                err,
                PagePlanError::OrderTermNullabilityUnknown {
                    column: column.to_string(),
                    reason,
                },
                "unexpected refusal for {sql:?}"
            );
            assert_eq!(
                err.to_string(),
                format!(
                    "the ORDER BY term `{column}` cannot be proved NON NULL from the \
                     statement text ({reason}), and a keyset comparison against NULL \
                     selects no rows, so the rows whose `{column}` is NULL would \
                     appear on no page"
                ),
            );
        }

        // The non-nullable columns of those same tables still page, including
        // through an alias over one, so the refusal is about nullability and
        // not about the table or about aliasing.
        for sql in [
            "SELECT * FROM logs ORDER BY ts, observed_ts, severity_num, body, flags",
            "SELECT * FROM spans ORDER BY trace_id, span_id, name, start_ts, duration_ns",
            "SELECT * FROM alerts ORDER BY ts_ns, writer_id, writer_epoch, writer_seq",
            "SELECT * FROM audit ORDER BY ts_ns, severity_text, body",
            "SELECT body AS message, ts FROM logs ORDER BY message, ts",
        ] {
            let plan = plan_page(sql, None);
            assert!(plan.is_ok(), "{sql:?} should plan, got {plan:?}");
        }
    }

    /// An order term whose type no [`ResumeValue`] variant can carry is
    /// refused.
    ///
    /// The second clause of the one rule. Before this, the term-type set was
    /// never checked against the cursor's at all: `ORDER BY labels` planned
    /// with `not_total: None`, so the planner claimed a total order over a
    /// term no caller could read a resume position off. The failure surfaced
    /// one layer out, in the page-walk harness, as `no resume value for an
    /// order term of type Dictionary(Int32, Map(...))`: the harness was
    /// panicking on a plan the planner had already blessed.
    #[test]
    fn refuses_an_order_term_no_cursor_value_can_carry() {
        let cases: Vec<(&str, &str, &str)> = vec![
            (
                "SELECT * FROM samples ORDER BY labels",
                "labels",
                "type Dictionary(Int32, Map)",
            ),
            ("SELECT * FROM logs ORDER BY attrs, ts", "attrs", "type Map"),
            (
                "SELECT * FROM spans ORDER BY attrs, trace_id",
                "attrs",
                "type Map",
            ),
            (
                "SELECT * FROM alerts ORDER BY attrs, ts_ns",
                "attrs",
                "type Map",
            ),
            (
                "SELECT * FROM audit ORDER BY attrs, ts_ns",
                "attrs",
                "type Map",
            ),
            // A projected literal is NON NULL, so it passes the first clause
            // and reaches this one. An integer literal has a variant; a
            // decimal literal's type is the dialect's choice, so it does not.
            (
                "SELECT 1.5 AS a, ts, series_id FROM samples ORDER BY a",
                "a",
                "the numeric literal 1.5",
            ),
        ];
        for (sql, column, kind) in cases {
            let err = plan_page(sql, None).expect_err("refused");
            assert_eq!(
                err,
                PagePlanError::OrderTermNotRepresentable {
                    column: column.to_string(),
                    kind: kind.to_string(),
                },
                "unexpected refusal for {sql:?}"
            );
            assert_eq!(
                err.to_string(),
                format!(
                    "the ORDER BY term `{column}` has values no resume position can \
                     carry ({kind}), so a page ending on one would mint no cursor \
                     and every row after it would appear on no page"
                ),
            );
        }

        // An integer literal still plans, so the refusal is about the cursor's
        // variant set and not about literals.
        let plan = plan_page("SELECT 1 AS a, ts, series_id FROM samples ORDER BY a", None)
            .expect("an integer literal term plans");
        assert_eq!(plan.order_by.len(), 3, "a, ts, series_id");
    }

    /// A float order term is refused, because no cursor can carry the NaN and
    /// the infinities the column admits.
    ///
    /// The half of the second clause where a variant EXISTS and does not cover
    /// the type. `ResumeValue::Float` carries any FINITE float, so nothing
    /// upstream refuses `ORDER BY value`. NaN comparison is not the problem:
    /// DataFusion compares NaN by its total order, so `NaN = NaN` is TRUE and
    /// a keyset disjunct does place a NaN row on a page (the zeros are the
    /// one place its comparison and its sort part, which [`keyset_predicate`]
    /// handles). What no caller can do is resume FROM a NaN row. Rendering its cursor position hits
    /// [`PagePlanError::NonFiniteResumeValue`], so the page after it is never
    /// planned and every row the walk had not reached appears on no page.
    ///
    /// Refusal rather than a NaN-carrying cursor, and the cost is why: it
    /// needs a literal DataFusion parses back to the same bit pattern (the
    /// variant renders none today, and `'NaN'::double` is not `{:?}` output),
    /// plus a disjunct that places it where the sort does, at the DESC end
    /// under `ORDER BY value` and at the ASC end under `DESC`.
    #[test]
    fn refuses_a_float_order_term_because_no_cursor_carries_nan() {
        for sql in [
            "SELECT * FROM samples ORDER BY value, ts, series_id",
            "SELECT ts, series_id, value FROM samples ORDER BY value DESC, ts",
            "SELECT value AS v, ts, series_id FROM samples ORDER BY v",
        ] {
            let err = plan_page(sql, None).expect_err("refused");
            assert_eq!(
                err,
                PagePlanError::OrderTermNotRepresentable {
                    column: match sql.contains(" AS v") {
                        true => "v".to_string(),
                        false => "value".to_string(),
                    },
                    kind: "type Float64 admits NaN and the infinities, which no \
                           resume value carries"
                        .to_string(),
                },
                "unexpected refusal for {sql:?}"
            );
        }

        // The refusal's own premise: the value a page over a float term would
        // end at is exactly the one no cursor renders.
        assert_eq!(
            ResumeValue::Float(f64::NAN).render().expect_err("refused"),
            PagePlanError::NonFiniteResumeValue,
        );
        assert_eq!(
            ResumeValue::Float(f64::INFINITY)
                .render()
                .expect_err("refused"),
            PagePlanError::NonFiniteResumeValue,
        );

        // The same table still pages on its identity columns, so the refusal
        // is about the term's type and not about `samples`.
        let plan = plan_page("SELECT * FROM samples ORDER BY ts DESC, series_id", None)
            .expect("the identity columns still page");
        assert_eq!(plan.not_total, None);
    }

    /// `SELECT ... INTO` is refused at every depth.
    ///
    /// The one field of the `SELECT` body this dialect reaches that the shape
    /// classification did not read. `SELECT ts, series_id INTO t2 FROM samples
    /// ORDER BY ts` planned with `not_total: None` and re-emitted `INTO t2`
    /// into the derived table, so every page of the walk would have tried to
    /// write the table again. `plan_page` now meets the read-only gate's own
    /// refusal first; the walk's is checked directly.
    #[test]
    fn refuses_select_into_at_every_nesting_depth() {
        for sql in [
            "SELECT ts, series_id INTO t2 FROM samples ORDER BY ts",
            "SELECT * FROM samples WHERE ts IN (SELECT ts INTO t3 FROM samples) ORDER BY ts",
            "WITH c AS (SELECT ts INTO t4 FROM samples) SELECT * FROM samples ORDER BY ts",
        ] {
            let query = parse_query(sql).expect("parses");
            assert_eq!(
                reject_nested_unpageable_clauses(&query),
                Err(PagePlanError::SelectInto),
                "unexpected refusal for {sql:?}"
            );
            assert_eq!(
                plan_page(sql, None).expect_err("refused"),
                PagePlanError::Invalid(ValidationError::WriteInQuery {
                    kind: "SELECT INTO"
                }),
                "unexpected refusal for {sql:?}"
            );
        }
        assert_eq!(
            PagePlanError::SelectInto.to_string(),
            "a statement carrying SELECT ... INTO cannot be paged; every page \
             re-emits the INTO and would write the table again",
        );
    }

    /// An `INTERPOLATE` on the `ORDER BY` is refused, because the rewrite drops
    /// the ordering it hangs off.
    ///
    /// The clause-level half of what [`PagePlanError::UnsupportedOrderOption`]
    /// refuses per term. It sat behind an `OrderBy { kind, .. }` pattern, so
    /// nothing read it and nothing reproduced it: `render_statement` removes
    /// the statement's own `ORDER BY` whenever it only orders, which took the
    /// `INTERPOLATE` with it, and the plan reported a total order over an
    /// ordering the caller had not written.
    ///
    /// [`interpolate_is_an_error_datafusion_raises_and_the_page_would_not`]
    /// is the half of this that text cannot settle: the dropped clause turns
    /// an engine error into a success.
    ///
    /// [`refuses_an_interpolate_clause_at_every_nesting_depth`] is the other
    /// half: the outermost `ORDER BY` is one of five positions the clause
    /// reaches the derived table from.
    #[test]
    fn refuses_an_interpolate_clause_on_the_ordering() {
        let sql = "SELECT ts, series_id FROM samples ORDER BY ts, series_id \
                   INTERPOLATE (value AS value)";
        let err = plan_page(sql, None).expect_err("refused");
        assert_eq!(
            err,
            PagePlanError::UnsupportedOrderingClause {
                clause: "INTERPOLATE",
            },
        );
        assert_eq!(
            err.to_string(),
            "the ORDER BY clause `INTERPOLATE` cannot be paged"
        );

        // An empty `INTERPOLATE` is the same clause with no expression list,
        // and is refused on the same reading rather than on the list's
        // contents.
        assert_eq!(
            plan_page(
                "SELECT ts, series_id FROM samples ORDER BY ts, series_id INTERPOLATE",
                None,
            )
            .expect_err("refused"),
            PagePlanError::UnsupportedOrderingClause {
                clause: "INTERPOLATE",
            },
        );

        // Without the clause the same statement still pages, so the refusal is
        // about the clause and not about the ordering it was written on.
        let plan = plan_page(
            "SELECT ts, series_id, temporality FROM samples ORDER BY ts, series_id",
            None,
        )
        .expect("the same ordering without the clause pages");
        assert_eq!(plan.not_total, None);
    }

    /// `INTERPOLATE` is refused wherever the clause sits, not on the outermost
    /// `ORDER BY` alone.
    ///
    /// [`statement_order_terms`] reads the outermost `ORDER BY` and nothing
    /// else, so the refusal above covered one position out of five. Every
    /// other position is a `Query` of its own that `Display for Query`
    /// re-emits verbatim into the derived table, and the page then planned
    /// with `not_total: None` over a statement DataFusion raises on. The
    /// derived-table and CTE spellings were refused before this, but by the
    /// nullability guards on an unrelated term, so neither said anything about
    /// the clause.
    #[test]
    fn refuses_an_interpolate_clause_at_every_nesting_depth() {
        let inner = "SELECT ts FROM samples ORDER BY ts INTERPOLATE (value AS value)";
        let cases = [
            // The outermost position, which `statement_order_terms` already
            // covered. Here so the case list is every position rather than
            // every position the guard added.
            "SELECT ts, series_id FROM samples ORDER BY ts INTERPOLATE (value AS value)"
                .to_string(),
            // A subquery in `WHERE`.
            format!("SELECT * FROM samples WHERE ts IN ({inner})"),
            // A scalar subquery in the projection.
            format!("SELECT ts, series_id, ({inner}) AS m FROM samples ORDER BY ts, series_id"),
            // A derived table in `FROM`.
            format!("SELECT ts FROM ({inner}) AS d ORDER BY ts"),
            // A CTE.
            format!("WITH c AS ({inner}) SELECT ts FROM samples ORDER BY ts"),
            // An arm of a set operation.
            format!("SELECT ts FROM samples UNION ALL {inner}"),
        ];
        for sql in cases {
            let err = plan_page(&sql, None).expect_err("refused");
            assert_eq!(
                err,
                PagePlanError::UnsupportedOrderingClause {
                    clause: "INTERPOLATE",
                },
                "unexpected refusal for {sql:?}"
            );
            assert_eq!(
                err.to_string(),
                "the ORDER BY clause `INTERPOLATE` cannot be paged"
            );
        }

        // The same statements with the clause gone are not refused for this
        // reason, so the refusal is about the clause rather than about the
        // nesting it was written in.
        let clean = "SELECT ts FROM samples ORDER BY ts";
        for sql in [
            format!("SELECT * FROM samples WHERE ts IN ({clean})"),
            format!(
                "SELECT ts, series_id, temporality, ({clean}) AS m FROM samples \
                 ORDER BY ts, series_id"
            ),
        ] {
            let plan = plan_page(&sql, None).expect("the same nesting without the clause pages");
            assert_eq!(plan.not_total, None, "{sql:?}");
        }
    }

    /// The four dialect clauses that hang off a `Query` are refused at every
    /// depth.
    ///
    /// `SETTINGS` is why this is not a tidiness: `SETTINGS limit = 2` caps the
    /// statement's rows under a name [`PagePlanError::RowLimitInStatement`]
    /// does not match, and `Display for Query` re-emits it into the derived
    /// table, so every page would have re-applied it. The other three are
    /// refused on the reasoning that put them in the same pattern: a `FORMAT`
    /// reshapes the result, a `FOR XML`/`FOR JSON` collapses it into one
    /// value, and a lock clause is not a read.
    #[test]
    fn refuses_every_dialect_query_clause_at_every_nesting_depth() {
        let cases = [
            (
                "SELECT ts, series_id FROM samples ORDER BY ts SETTINGS limit = 2",
                "SETTINGS",
            ),
            (
                "SELECT ts, series_id FROM samples ORDER BY ts FORMAT JSONCompact",
                "FORMAT",
            ),
            (
                "SELECT ts, series_id FROM samples ORDER BY ts FOR UPDATE",
                "FOR UPDATE/FOR SHARE",
            ),
            (
                "SELECT ts, series_id FROM samples ORDER BY ts FOR XML RAW",
                "FOR XML/FOR JSON",
            ),
            // The same four one level down, where the wrap re-emits them just
            // as faithfully.
            (
                "SELECT * FROM samples WHERE ts IN (SELECT ts FROM samples SETTINGS limit = 2) \
                 ORDER BY ts",
                "SETTINGS",
            ),
            (
                "WITH c AS (SELECT ts FROM samples FORMAT JSONCompact) SELECT * FROM samples \
                 ORDER BY ts",
                "FORMAT",
            ),
            (
                "SELECT * FROM samples WHERE ts IN (SELECT ts FROM samples FOR UPDATE) \
                 ORDER BY ts",
                "FOR UPDATE/FOR SHARE",
            ),
            (
                "SELECT * FROM samples WHERE ts IN (SELECT ts FROM samples FOR XML RAW) \
                 ORDER BY ts",
                "FOR XML/FOR JSON",
            ),
        ];
        for (sql, clause) in cases {
            let query = parse_query(sql).expect("parses");
            let err = reject_nested_unpageable_clauses(&query).expect_err("refused");
            assert_eq!(
                err,
                PagePlanError::UnsupportedQueryClause { clause },
                "unexpected refusal for {sql:?}"
            );
            assert_eq!(
                err.to_string(),
                format!("the `{clause}` clause cannot be paged")
            );
            // `plan_page` runs the read-only gate first, which refuses a lock
            // clause itself.
            let want = if clause == "FOR UPDATE/FOR SHARE" {
                PagePlanError::Invalid(ValidationError::NotReadOnly { kind: "FOR UPDATE" })
            } else {
                err
            };
            assert_eq!(
                plan_page(sql, None).expect_err("refused"),
                want,
                "unexpected refusal for {sql:?}"
            );
        }

        // The row-limit refusal still wins where both are written, so
        // `SETTINGS` did not become the answer for an ordinary `LIMIT`.
        assert_eq!(
            plan_page(
                "SELECT ts, series_id FROM samples ORDER BY ts LIMIT 2",
                None
            )
            .expect_err("refused"),
            PagePlanError::RowLimitInStatement,
        );
    }

    /// The premise behind refusing `INTERPOLATE` rather than ignoring it:
    /// DataFusion raises on the caller's statement, and the page the planner
    /// used to render succeeds.
    ///
    /// Answered against the real planner, because it is a claim about what
    /// DataFusion implements rather than about this module's text. Without the
    /// refusal the caller hands in an error and gets a page back, under an
    /// ordering the engine never agreed to.
    #[tokio::test]
    async fn interpolate_is_an_error_datafusion_raises_and_the_page_would_not() {
        let ctx = SessionContext::new();
        let table = MemTable::try_new(public_schema(), vec![vec![]]).expect("mem table");
        ctx.register_table(SAMPLES_TABLE, Arc::new(table))
            .expect("registered");

        let sql = "SELECT ts, series_id FROM samples ORDER BY ts, series_id \
                   INTERPOLATE (value AS value)";
        ctx.state()
            .create_logical_plan(sql)
            .await
            .expect_err("DataFusion refuses an INTERPOLATE clause");

        // The statement the rewrite would have produced for it, which is the
        // same text with the clause gone.
        ctx.state()
            .create_logical_plan(&format!(
                "SELECT * FROM (SELECT ts, series_id FROM samples) AS {PAGE_ALIAS} \
                 ORDER BY \"ts\" ASC, \"series_id\" ASC"
            ))
            .await
            .expect("the page the dropped clause would have planned");
    }

    /// The three `SELECT` body fields this front end cannot reach still carry
    /// their own shape reason.
    ///
    /// `EXCLUDE`, MySQL's `SELECT` modifiers and BigQuery's `SELECT AS
    /// VALUE`/`AS STRUCT` are each gated on a dialect `DFParser` does not use,
    /// so none of them can arrive through [`plan_page`] today. They are
    /// classified anyway, and parsed here through the dialect that produces
    /// them, because the alternative to a reason is silence: a front end that
    /// later admits one of these would otherwise page it as a total order
    /// without anything failing.
    ///
    /// `EXCLUDE` is the case that shows why the reason has to be its own.
    /// Through this front end, `SELECT ts, series_id FROM samples EXCLUDE
    /// (value) ORDER BY ts` is not an `EXCLUDE` at all: the generic dialect
    /// reads `EXCLUDE` as a table alias with a positional column list, so it
    /// is refused as `RENAMED_COLUMNS`, which is the right outcome for the
    /// wrong statement.
    #[test]
    fn every_unreachable_select_body_field_still_carries_a_reason() {
        use datafusion::sql::sqlparser::dialect::{
            BigQueryDialect, Dialect, MySqlDialect, RedshiftSqlDialect,
        };
        // guarded-parse-allow: this case exists to parse fixed test text
        // through dialects the production front end never uses, which is the
        // only way to build the shapes it classifies.
        use datafusion::sql::sqlparser::parser::Parser;

        fn query_of(dialect: &dyn Dialect, sql: &str) -> Query {
            // guarded-parse-allow: fixed test text through a non-production
            // dialect, as above.
            let statements = Parser::parse_sql(dialect, sql).expect("parsed");
            match statements.first() {
                Some(Statement::Query(query)) => query.as_ref().clone(),
                other => panic!("{sql:?} did not parse as a query: {other:?}"),
            }
        }

        let cases: Vec<(&dyn Dialect, &str, &str)> = vec![
            (
                // After a non-wildcard projection: an `EXCLUDE` straight after
                // a wildcard is a `WildcardAdditionalOptions` field instead,
                // which `resolution::wildcard_rest` already reads.
                &RedshiftSqlDialect {},
                "SELECT ts, series_id EXCLUDE (value) FROM samples",
                "an EXCLUDE list",
            ),
            (
                &MySqlDialect {},
                "SELECT SQL_CALC_FOUND_ROWS ts, series_id FROM samples",
                "a dialect SELECT modifier",
            ),
            (
                &BigQueryDialect {},
                "SELECT AS STRUCT ts, series_id FROM samples",
                "SELECT AS VALUE or AS STRUCT",
            ),
        ];
        for (dialect, sql, reason) in cases {
            let query = query_of(dialect, sql);
            assert_eq!(
                non_identity_shape(&query, PageTarget::Samples),
                Some(reason),
                "unexpected shape reason for {sql:?}",
            );
        }

        // The same three statements through this front end's own dialect: two
        // do not parse as those constructs at all, and the third is refused
        // for a different reason. That is what makes the classifications above
        // unreachable today rather than redundant.
        assert_eq!(
            plan_page(
                "SELECT ts, series_id FROM samples EXCLUDE (value) ORDER BY ts",
                None
            ),
            Err(PagePlanError::OrderTermNullabilityUnknown {
                column: "ts".to_string(),
                reason: unproven::RENAMED_COLUMNS,
            }),
            "the generic dialect reads EXCLUDE as a positional alias list",
        );
    }

    /// A wildcard over a derived table or a CTE resolves against the inner
    /// query's output names, not the base table's schema, so no schema lookup
    /// proves anything about it.
    ///
    /// The demonstrated defect: `SELECT * FROM (SELECT nullif(value, 0) AS
    /// ts, series_id FROM samples) x ORDER BY ts` planned. `referenced_base_
    /// tables` still reported `samples` underneath the derived table, the
    /// wildcard answered `ts` with the name itself, and `samples.ts` is
    /// declared NOT NULL, so the term was proved non-null while the value
    /// being ordered on was `nullif(value, 0)`. Every row where `value` is 0
    /// was dropped from every page by the keyset predicate, with no error.
    #[test]
    fn refuses_a_wildcard_over_a_derived_table_or_cte() {
        let derived = plan_page(
            "SELECT * FROM (SELECT nullif(value, 0) AS ts, series_id FROM samples) AS x \
             ORDER BY ts",
            None,
        )
        .expect_err("refused");
        assert_eq!(
            derived,
            PagePlanError::OrderTermNullabilityUnknown {
                column: "ts".to_string(),
                reason: unproven::DERIVED_RELATION,
            },
        );

        let cte = plan_page(
            "WITH x AS (SELECT nullif(value, 0) AS ts, series_id FROM samples) \
             SELECT * FROM x ORDER BY ts",
            None,
        )
        .expect_err("refused");
        assert_eq!(
            cte,
            PagePlanError::OrderTermNullabilityUnknown {
                column: "ts".to_string(),
                reason: unproven::WITH_CLAUSE,
            },
        );

        // A CTE that shadows the target table's own name is the same hole
        // spelled so the `FROM` relation reads as the base table. It refuses
        // one step earlier: `referenced_base_tables` subtracts a CTE-declared
        // name, so the statement resolves to no base table at all.
        let shadowing = plan_page(
            "WITH samples AS (SELECT nullif(value, 0) AS ts, series_id FROM samples) \
             SELECT * FROM samples ORDER BY ts",
            None,
        )
        .expect_err("refused");
        assert_eq!(
            shadowing,
            PagePlanError::OrderTermNullabilityUnknown {
                column: "ts".to_string(),
                reason: unproven::NO_BASE_TABLE,
            },
        );
    }

    /// A term aliased off the nullable side of an outer join is NULL for
    /// every unmatched row, whatever the base column's schema says.
    ///
    /// `logs.body` is declared NOT NULL, and `b.body` under a `LEFT JOIN` is
    /// still NULL for every left row with no match. The schema lookup was
    /// correct about `logs.body` and wrong about the value.
    #[test]
    fn refuses_a_term_from_the_nullable_side_of_an_outer_join() {
        for join in ["LEFT JOIN", "RIGHT JOIN", "FULL OUTER JOIN"] {
            let sql = format!(
                "SELECT a.ts AS ts, b.body AS b_body FROM logs AS a \
                 {join} logs AS b ON a.ts = b.ts ORDER BY b_body, ts"
            );
            let err = plan_page(&sql, None).expect_err("refused");
            assert_eq!(
                err,
                PagePlanError::OrderTermNullabilityUnknown {
                    column: "b_body".to_string(),
                    reason: unproven::JOINED,
                },
                "unexpected refusal for {sql:?}"
            );
        }

        // An inner join is refused by the same rule, for the narrower reason
        // stated on `unproven::JOINED`: nothing nulls a column, but an output
        // name under a join resolves against more than one relation.
        let inner = plan_page(
            "SELECT a.ts AS ts, b.body AS b_body FROM logs AS a \
             INNER JOIN logs AS b ON a.ts = b.ts ORDER BY b_body, ts",
            None,
        )
        .expect_err("refused");
        assert_eq!(
            inner,
            PagePlanError::OrderTermNullabilityUnknown {
                column: "b_body".to_string(),
                reason: unproven::JOINED,
            },
        );
    }

    /// `ROLLUP`, `CUBE` and `GROUPING SETS` null a grouping column in their
    /// super-aggregate rows.
    ///
    /// Here the schema lookup is CORRECT -- `logs.severity_text` really is
    /// NOT NULL -- and the grouping construct introduces the NULL anyway. The
    /// prover modelled nothing about it, so the super-aggregate row was
    /// dropped from every page by the keyset predicate.
    #[test]
    fn refuses_a_grouping_column_under_rollup_cube_or_grouping_sets() {
        let groupings = [
            // The expression spelling.
            "ROLLUP(severity_text)",
            "CUBE(severity_text)",
            "GROUPING SETS ((severity_text), ())",
            // The modifier spelling of the same thing.
            "severity_text WITH ROLLUP",
            "severity_text WITH CUBE",
        ];
        for grouping in groupings {
            let sql = format!(
                "SELECT severity_text, count(*) AS c FROM logs \
                 GROUP BY {grouping} ORDER BY severity_text"
            );
            let err = plan_page(&sql, None).expect_err("refused");
            assert_eq!(
                err,
                PagePlanError::OrderTermNullabilityUnknown {
                    column: "severity_text".to_string(),
                    reason: unproven::GROUPING_NULLS,
                },
                "unexpected refusal for {sql:?}"
            );
        }

        // A plain GROUP BY adds no super-aggregate row, so it is not refused
        // by this rule: the narrowing is about the grouping construct, not
        // about grouping.
        let plain = plan_page(
            "SELECT severity_text, count(*) AS c FROM logs GROUP BY severity_text \
             ORDER BY severity_text",
            None,
        )
        .expect("planned");
        assert_eq!(
            plain.not_total,
            Some(NotTotalOrder::NoRowIdentity { table: "logs" }),
        );
    }

    /// Every order term is quoted, so a column aliased with a quoted keyword
    /// stays a column reference in the page statement.
    ///
    /// The term text is the one place caller-supplied text reaches the
    /// rewritten statement. Rendered bare, `select` re-parses as syntax rather
    /// than as the column: the ordering becomes a constant and the keyset
    /// predicate evaluates to NULL, so the page comes back empty with nothing
    /// to say why.
    #[test]
    fn quotes_every_order_term_so_a_keyword_alias_stays_a_column() {
        let plan = plan_page(
            "SELECT ts, body AS \"select\" FROM logs ORDER BY \"select\", ts",
            Some(&ResumePosition::new(vec![
                ResumeValue::Str("x".to_string()),
                ResumeValue::TimestampNanos(9),
            ])),
        )
        .expect("planned");
        assert_eq!(
            plan.order_by,
            vec![OrderTerm::ascending("select"), OrderTerm::ascending("ts")],
        );
        assert_eq!(
            plan.statement,
            "SELECT * FROM (SELECT ts, body AS \"select\" FROM logs) AS ravel_page \
             WHERE ((\"select\" > 'x') OR (\"select\" = 'x' \
             AND \"ts\" > arrow_cast(9, 'Timestamp(Nanosecond, None)'))) \
             ORDER BY \"select\" ASC, \"ts\" ASC",
        );
    }

    /// The one property of the wrap that text alone cannot settle: whether the
    /// derived-table alias changes how an inner statement with two output
    /// columns of the same name is planned. Answered against the real planner
    /// rather than by reasoning about it, on the `samples` schema registered
    /// as a plain in-memory table, because the question is DataFusion's own
    /// name resolution and the Ravel session does not touch it.
    ///
    /// It does not: the duplicate is rejected inside the inner projection,
    /// before an alias or an outer `ORDER BY` is reached, so both spellings
    /// fail with the identical message. That is what lets the planner emit
    /// such a statement without a check of its own -- the caller gets the same
    /// plan error for the page as for the statement it handed in, which is the
    /// property [`Projection::projects`] already relies on.
    #[tokio::test]
    async fn duplicate_output_names_fail_the_same_wrapped_as_at_top_level() {
        let ctx = SessionContext::new();
        let table = MemTable::try_new(public_schema(), vec![vec![]]).expect("mem table");
        ctx.register_table(SAMPLES_TABLE, Arc::new(table))
            .expect("registered");

        let inner = "SELECT ts AS a, series_id AS a FROM samples";
        let top_level = ctx
            .state()
            .create_logical_plan(&format!("{inner} ORDER BY a"))
            .await
            .expect_err("duplicate output names are a plan error")
            .to_string();
        let wrapped = ctx
            .state()
            .create_logical_plan(&format!(
                "SELECT * FROM ({inner}) AS {PAGE_ALIAS} ORDER BY \"a\" ASC"
            ))
            .await
            .expect_err("duplicate output names are a plan error")
            .to_string();

        assert_eq!(top_level, wrapped);
        assert!(
            top_level.contains("Projections require unique expression names"),
            "unexpected plan error: {top_level}"
        );
    }

    /// A literal order term plans: no schema describes it and none needs to.
    ///
    /// The prover reached a defining COLUMN REFERENCE or nothing, so an alias
    /// over `1` refused with the same message as a term that can really be
    /// NULL. A literal is NON NULL in every row of every relation.
    #[test]
    fn a_literal_order_term_plans() {
        for sql in [
            "SELECT 1 AS a ORDER BY a",
            "SELECT 'x' AS a ORDER BY a",
            "SELECT -1 AS a ORDER BY a",
            "SELECT (1) AS a ORDER BY a",
            "SELECT 1 AS a, ts, series_id FROM samples ORDER BY a, ts, series_id",
        ] {
            let plan = plan_page(sql, None);
            assert!(plan.is_ok(), "refused {sql:?}: {plan:?}");
        }

        // A literal NULL and a placeholder are not literals this admits: the
        // first IS the hazard, and the second carries a value that only
        // arrives at execution time.
        for (sql, column) in [
            ("SELECT NULL AS a ORDER BY a", "a"),
            ("SELECT $1 AS a ORDER BY a", "a"),
        ] {
            let err = plan_page(sql, None).expect_err("refused");
            assert_eq!(
                err,
                PagePlanError::OrderTermNullabilityUnknown {
                    column: column.to_string(),
                    reason: unproven::EXPRESSION_NOT_PROVABLE,
                },
                "unexpected refusal for {sql:?}"
            );
        }
    }

    /// An order term computed from other rows that is not proven NON NULL
    /// carries no cursor, whether it is an aggregate, a window function or a
    /// subquery, written in ORDER BY or reached through an alias, bare or
    /// inside another expression. Only `count(...)`, where no window inside
    /// it counts positions, and a grouped `min` or `max` over a NOT NULL
    /// column (`an_unproven_min_or_max_stays_unpaged` covers the refusals)
    /// are proven.
    ///
    /// FLIP C: with `expression_is_non_null` and `expression_cursor_support`
    /// admitting every `SqlExpr::Function` rather than `count` alone, the
    /// `sum`, `avg`, `row_number` and `rank` cases plan (the `sum` direct
    /// case fails first).
    #[test]
    fn an_order_term_from_other_rows_carries_no_cursor() {
        let cases: Vec<(&str, &str)> = vec![
            (
                "SELECT series_id, sum(value) AS s FROM samples GROUP BY series_id \
                 ORDER BY s, series_id",
                "s",
            ),
            (
                "SELECT series_id, SUM(value) AS s FROM samples GROUP BY series_id ORDER BY s",
                "s",
            ),
            (
                "SELECT series_id, avg(value) AS s FROM samples GROUP BY series_id ORDER BY s",
                "s",
            ),
            // Written in ORDER BY itself rather than through an alias.
            (
                "SELECT series_id FROM samples GROUP BY series_id ORDER BY sum(value)",
                "sum(value)",
            ),
            // A count written in ORDER BY that no output column is defined
            // as: there is no output name to resume on.
            ("SELECT count(*) FROM logs ORDER BY count(*)", "count(*)"),
            (
                "SELECT count(*) AS a, count(*) AS b FROM logs ORDER BY count(*)",
                "count(*)",
            ),
            // Inside another expression that is not proven.
            (
                "SELECT nullif(count(*), 0) AS c FROM logs GROUP BY severity_text ORDER BY c",
                "c",
            ),
            (
                "SELECT count(*) + 1 AS c FROM logs GROUP BY severity_text ORDER BY c",
                "c",
            ),
            // A count over a ROWS frame or a named window counts positions,
            // which ties under the window's ordering leave unfixed.
            (
                "SELECT ts, series_id, count(*) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING \
                 AND CURRENT ROW) AS c FROM samples ORDER BY c, ts, series_id",
                "c",
            ),
            (
                "SELECT ts, series_id, count(*) OVER w AS c FROM samples \
                 WINDOW w AS (ORDER BY ts) ORDER BY c, ts, series_id",
                "c",
            ),
            // Window functions, over an ungrouped statement whose rows are the
            // table's own.
            (
                "SELECT ts, series_id, row_number() OVER (ORDER BY ts, series_id) AS rn \
                 FROM samples ORDER BY rn",
                "rn",
            ),
            (
                "SELECT ts, series_id, rank() OVER (ORDER BY ts) AS r FROM samples \
                 ORDER BY r, ts, series_id",
                "r",
            ),
            (
                "SELECT ts, series_id FROM samples ORDER BY row_number() OVER (ORDER BY ts)",
                "row_number() OVER (ORDER BY ts)",
            ),
            // A scalar subquery reads the whole table.
            (
                "SELECT ts, series_id, (SELECT count(*) FROM samples) AS n FROM samples \
                 ORDER BY n, ts, series_id",
                "n",
            ),
        ];
        for (sql, term) in cases {
            let err = plan_page(sql, None).expect_err("no cursor");
            assert_eq!(
                err,
                PagePlanError::OrderTermFromOtherRows {
                    term: term.to_string(),
                },
                "unexpected answer for {sql:?}"
            );
        }

        // A grouping column beside the aggregate is a group key: a late row
        // can add a group but cannot move one, so it still pages.
        let keyed = plan_page(
            "SELECT ts, count(*) AS c FROM samples GROUP BY ts ORDER BY ts",
            None,
        );
        assert!(keyed.is_ok(), "refused the group key: {keyed:?}");
    }

    /// A `count(...)` order term plans, through an alias or written in ORDER
    /// BY, bare or negated, grouped or as a window over the whole result, and
    /// its plan says the order is computed from other rows. Its resume value
    /// is an `Int`.
    ///
    /// FLIP A: with `order_from_other_rows` hardcoded to `false` in
    /// `plan_page`, the first case's flag assertion fails.
    /// FLIP B: with the pre-pass in `statement_order_terms` refusing every
    /// term that `depends_on_other_rows`, as before, the first case is
    /// `OrderTermFromOtherRows`.
    #[test]
    fn a_count_order_term_plans_and_marks_the_order_as_from_other_rows() {
        let cases: Vec<(&str, Vec<&str>)> = vec![
            (
                "SELECT ts, count(*) AS c FROM samples GROUP BY ts ORDER BY c, ts",
                vec!["c", "ts"],
            ),
            (
                "SELECT ts, count(*) AS c FROM samples GROUP BY ts ORDER BY count(*), ts",
                vec!["c", "ts"],
            ),
            (
                "SELECT ts, count(DISTINCT series_id) AS c FROM samples GROUP BY ts ORDER BY c",
                vec!["c"],
            ),
            (
                "SELECT ts, -count(*) AS n FROM samples GROUP BY ts ORDER BY n",
                vec!["n"],
            ),
            (
                "SELECT ts, series_id, count(*) OVER () AS total FROM samples \
                 ORDER BY total, ts, series_id",
                vec!["total", "ts", "series_id"],
            ),
            (
                "SELECT severity_text, COUNT(trace_id) AS c FROM logs GROUP BY severity_text \
                 ORDER BY c DESC",
                vec!["c"],
            ),
            (
                "SELECT count(*) AS c FROM logs GROUP BY ROLLUP(severity_text) ORDER BY c",
                vec!["c"],
            ),
        ];
        for (sql, order) in cases {
            let plan = plan_page(sql, None).unwrap_or_else(|e| panic!("{sql:?}: {e}"));
            assert!(plan.order_from_other_rows, "flag for {sql:?}");
            assert_eq!(
                plan.order_by
                    .iter()
                    .map(|term| term.column.as_str())
                    .collect::<Vec<_>>(),
                order,
                "order for {sql:?}"
            );
        }

        // The window over the whole result is a total order over samples.
        let window = plan_page(
            "SELECT ts, series_id, temporality, count(*) OVER () AS total FROM samples \
             ORDER BY total, ts, series_id",
            None,
        )
        .expect("planned");
        assert!(window.total_order());

        // The resume value is an Int, and only an Int.
        let grouped = "SELECT ts, count(*) AS c FROM samples GROUP BY ts ORDER BY c, ts";
        let resumed = plan_page(
            grouped,
            Some(&ResumePosition::new(vec![
                ResumeValue::Int(3),
                ResumeValue::TimestampNanos(10),
            ])),
        )
        .expect("an Int resumes");
        assert!(
            resumed.statement.contains("\"c\" > 3"),
            "{}",
            resumed.statement
        );
        assert_eq!(
            plan_page(
                grouped,
                Some(&ResumePosition::new(vec![
                    ResumeValue::Str("3".to_string()),
                    ResumeValue::TimestampNanos(10),
                ])),
            ),
            Err(PagePlanError::ResumeValueTypeMismatch {
                position: 1,
                column: "c".to_string(),
                expected: "Int".to_string(),
                found: "Str".to_string(),
            }),
        );

        // Own-row orders, a count projected but not ordered by, and an
        // appended tiebreak column leave the flag unset.
        for sql in [
            "SELECT ts, series_id FROM samples ORDER BY ts, series_id",
            "SELECT ts, count(*) AS c FROM samples GROUP BY ts ORDER BY ts",
            "SELECT ts, series_id FROM samples ORDER BY ts",
        ] {
            let plan = plan_page(sql, None).expect("planned");
            assert!(!plan.order_from_other_rows, "flag for {sql:?}");
        }
    }

    /// `count` is recognised by its name's last part in any case, quoted or
    /// qualified, whatever its arguments and clauses, and no other function
    /// is proven NON NULL. Parsed without the security gate, so a spelling
    /// the allowlist would refuse still reaches the rule.
    ///
    /// FLIP C: with `expression_is_non_null` answering `true` for every
    /// `SqlExpr::Function`, the `sum(value)` row fails.
    #[test]
    fn count_is_the_one_function_proven_non_null() {
        for (text, expected) in [
            ("count(*)", true),
            ("COUNT(value)", true),
            ("\"Count\"(*)", true),
            ("ravel.count(*)", true),
            ("count(DISTINCT value)", true),
            ("count(*) FILTER (WHERE ts > 0)", true),
            ("count(*) OVER (PARTITION BY series_id)", true),
            ("-count(*)", true),
            ("sum(value)", false),
            ("min(ts)", false),
            ("avg(value)", false),
            ("row_number() OVER (ORDER BY ts)", false),
            ("coalesce(count(*), 0)", false),
            ("count_distinct(value)", false),
        ] {
            let query = parse_query(&format!("SELECT {text} AS t")).expect("parsed");
            let SetExpr::Select(select) = query.body.as_ref() else {
                panic!("not a select");
            };
            let Some(datafusion::sql::sqlparser::ast::SelectItem::ExprWithAlias { expr, .. }) =
                select.projection.first()
            else {
                panic!("{text} is not an aliased expression");
            };
            assert_eq!(expression_is_non_null(expr), expected, "{text}");
            assert_eq!(
                matches!(
                    expression_cursor_support(expr),
                    CursorSupport::Exact(ResumeKind::Int)
                ),
                expected,
                "{text}"
            );
        }
    }

    /// `PagePlan::admits_resume` answers exactly what `plan_page` answers for
    /// the same tuple as a resume position, and both answers are pinned: a
    /// `series_id` of the wrong width, a `Binary` where the column is fixed
    /// width, a `Float` or a `UInt` where a count is `Int`, and a tuple one
    /// value short are each refused; the planned kinds are admitted.
    ///
    /// FLIP: an `admits` that matches `FixedSizeBinary` without comparing the
    /// width admits the eight-byte `series_id`.
    /// FLIP: an `admits` that also takes a `Float` for an `Int` term admits
    /// the float count.
    #[test]
    fn admits_resume_matches_check_resume_types() {
        let total = "SELECT * FROM samples ORDER BY ts";
        let counted = "SELECT ts, count(*) AS c FROM samples GROUP BY ts ORDER BY c, ts";
        let cases: Vec<(&str, Vec<ResumeValue>, bool)> = vec![
            (
                total,
                vec![
                    ResumeValue::TimestampNanos(1),
                    ResumeValue::FixedSizeBinary(vec![1; 16]),
                    ResumeValue::Str("delta".to_string()),
                ],
                true,
            ),
            (
                total,
                vec![
                    ResumeValue::TimestampNanos(1),
                    ResumeValue::FixedSizeBinary(vec![1; 8]),
                    ResumeValue::Str("delta".to_string()),
                ],
                false,
            ),
            (
                total,
                vec![
                    ResumeValue::TimestampNanos(1),
                    ResumeValue::Binary(vec![1; 16]),
                    ResumeValue::Str("delta".to_string()),
                ],
                false,
            ),
            (total, vec![ResumeValue::TimestampNanos(1)], false),
            (
                counted,
                vec![ResumeValue::Int(3), ResumeValue::TimestampNanos(1)],
                true,
            ),
            (
                counted,
                vec![ResumeValue::Float(3.0), ResumeValue::TimestampNanos(1)],
                false,
            ),
            (
                counted,
                vec![ResumeValue::UInt(3), ResumeValue::TimestampNanos(1)],
                false,
            ),
        ];
        for (sql, tuple, expected) in cases {
            let plan = plan_page(sql, None).expect("planned");
            assert_eq!(plan.admits_resume(&tuple), expected, "{sql:?} {tuple:?}");
            let resumed = plan_page(sql, Some(&ResumePosition::new(tuple.clone())));
            assert_eq!(resumed.is_ok(), expected, "{sql:?} {tuple:?}: {resumed:?}");
        }
    }

    /// The proof `aggregate_proof` gives the `min`, `max` or `sum` call the
    /// output name `term` is defined as.
    fn min_or_max_proof(sql: &str, term: &str) -> Result<ResumeKind, &'static str> {
        let query = parse_query(sql).expect("parsed");
        let target = page_target(sql).expect("a target");
        let names = OutputResolution::of(&query, target);
        let Provenance::Expression(expr) = names.resolve(term) else {
            panic!("{term} is not an expression in {sql:?}");
        };
        let (aggregate, function) = proven_aggregate_call(expr).expect("a min, max or sum call");
        aggregate_proof(aggregate, function, &names)
    }

    /// A `min` or `max` over a NOT NULL column of the target table, under a
    /// plain `GROUP BY`, plans with the resume kind of its column's type and
    /// marks the order as computed from other rows: `Timestamp` is
    /// `TimestampNanos`, `UInt8` is `UInt`, `Int64` is `Int`, `Utf8` is
    /// `Str`. So it does written in the ORDER BY, under `DISTINCT`, and with
    /// an argument named like an output alias, which names the `FROM`
    /// column (`max(ts) AS ts` reads `samples.ts`; `value AS ts, max(ts)`
    /// still reads `samples.ts`, not `value`).
    ///
    /// FLIP: an allowlist arm mapping `Timestamp(ns)` to `Int` fails the
    /// first row.
    /// FLIP: an allowlist arm mapping the unsigned integers to `Int` fails
    /// the `max(severity_num)` row.
    /// FLIP: `order_from_other_rows` left `false` for a proven `min` or
    /// `max` fails the flag assertion of the first row.
    #[test]
    fn a_grouped_max_over_a_not_null_column_plans_with_its_column_kind() {
        let cases: Vec<(&str, &str, ResumeKind)> = vec![
            (
                "SELECT series_id, max(ts) AS m FROM samples GROUP BY series_id ORDER BY m DESC",
                "m",
                ResumeKind::TimestampNanos,
            ),
            (
                "SELECT severity_text, max(severity_num) AS m FROM logs \
                 GROUP BY severity_text ORDER BY m",
                "m",
                ResumeKind::UInt,
            ),
            (
                "SELECT name, MIN(duration_ns) AS d FROM spans GROUP BY name ORDER BY d",
                "d",
                ResumeKind::Int,
            ),
            (
                "SELECT severity_num, min(body) AS b FROM logs GROUP BY severity_num ORDER BY b",
                "b",
                ResumeKind::Str,
            ),
            (
                "SELECT series_id, max(ts) AS m FROM samples GROUP BY series_id ORDER BY max(ts)",
                "m",
                ResumeKind::TimestampNanos,
            ),
            (
                "SELECT series_id, max(DISTINCT ts) AS m FROM samples GROUP BY series_id \
                 ORDER BY m",
                "m",
                ResumeKind::TimestampNanos,
            ),
            (
                "SELECT series_id, max(ts) AS ts FROM samples GROUP BY series_id ORDER BY ts",
                "ts",
                ResumeKind::TimestampNanos,
            ),
            (
                "SELECT value AS ts, max(ts) AS m FROM samples GROUP BY value ORDER BY m",
                "m",
                ResumeKind::TimestampNanos,
            ),
        ];
        for (sql, term, kind) in cases {
            let plan = plan_page(sql, None).unwrap_or_else(|e| panic!("{sql:?}: {e}"));
            assert!(plan.order_from_other_rows, "flag for {sql:?}");
            assert_eq!(
                plan.order_by
                    .iter()
                    .map(|term| term.column.as_str())
                    .collect::<Vec<_>>(),
                [term],
                "order for {sql:?}"
            );
            assert_eq!(plan.resume_kinds, [kind], "kinds for {sql:?}");
            assert_eq!(min_or_max_proof(sql, term), Ok(kind), "proof for {sql:?}");
        }

        // The planned kind is the one a resume position must carry.
        let sql = "SELECT series_id, max(ts) AS m FROM samples GROUP BY series_id ORDER BY m DESC";
        let resumed = plan_page(
            sql,
            Some(&ResumePosition::new(vec![ResumeValue::TimestampNanos(7)])),
        )
        .expect("a TimestampNanos resumes");
        assert!(
            resumed
                .statement
                .contains("\"m\" < arrow_cast(7, 'Timestamp(Nanosecond, None)')"),
            "{}",
            resumed.statement
        );
        assert_eq!(
            plan_page(sql, Some(&ResumePosition::new(vec![ResumeValue::Int(7)]))),
            Err(PagePlanError::ResumeValueTypeMismatch {
                position: 1,
                column: "m".to_string(),
                expected: "TimestampNanos".to_string(),
                found: "Int".to_string(),
            }),
        );
    }

    /// Every `min` or `max` the proof does not cover runs unpaged, and each
    /// row is refused for its own one reason: the statement is otherwise
    /// one that pages (grouped, a NOT NULL argument of an allowed type, the
    /// target table under its own names) except for the one thing the row
    /// changes.
    #[test]
    fn an_unproven_min_or_max_stays_unpaged() {
        let cases: Vec<(&str, &'static str)> = vec![
            // A float argument: NaN and the infinities have no resume value.
            (
                "SELECT series_id, max(value) AS m FROM samples GROUP BY series_id ORDER BY m",
                unproven::AGGREGATE_ARGUMENT_TYPE,
            ),
            // Nullable arguments.
            (
                "SELECT severity_text, max(trace_id) AS m FROM logs GROUP BY severity_text \
                 ORDER BY m",
                unproven::AGGREGATE_ARGUMENT_NULLABLE,
            ),
            (
                "SELECT severity_text, min(span_id) AS m FROM logs GROUP BY severity_text \
                 ORDER BY m",
                unproven::AGGREGATE_ARGUMENT_NULLABLE,
            ),
            (
                "SELECT name, max(service_name) AS m FROM spans GROUP BY name ORDER BY m",
                unproven::AGGREGATE_ARGUMENT_NULLABLE,
            ),
            (
                "SELECT name, min(status_message) AS m FROM spans GROUP BY name ORDER BY m",
                unproven::AGGREGATE_ARGUMENT_NULLABLE,
            ),
            (
                "SELECT writer_id, max(generation) AS m FROM alerts GROUP BY writer_id \
                 ORDER BY m",
                unproven::AGGREGATE_ARGUMENT_NULLABLE,
            ),
            // A declared column: not in the static schema.
            (
                "SELECT severity_text, max(http_status) AS m FROM logs GROUP BY severity_text \
                 ORDER BY m",
                unproven::NOT_A_SCHEMA_COLUMN,
            ),
            // Clauses that can leave a group with no value to read.
            (
                "SELECT series_id, max(ts) FILTER (WHERE value > 0) AS m FROM samples \
                 GROUP BY series_id ORDER BY m",
                unproven::AGGREGATE_FILTERED,
            ),
            (
                "SELECT series_id, max(ts) OVER () AS m FROM samples GROUP BY series_id, ts \
                 ORDER BY m",
                unproven::AGGREGATE_FILTERED,
            ),
            // No plain GROUP BY.
            (
                "SELECT max(ts) AS m FROM samples ORDER BY m",
                unproven::AGGREGATE_UNGROUPED,
            ),
            (
                "SELECT series_id, max(ts) AS m FROM samples GROUP BY ALL ORDER BY m",
                unproven::AGGREGATE_UNGROUPED,
            ),
            (
                "SELECT max(ts) AS m FROM samples GROUP BY () ORDER BY m",
                unproven::AGGREGATE_UNGROUPED,
            ),
            // Groupings that add a super-aggregate row.
            (
                "SELECT max(ts) AS m FROM samples GROUP BY ROLLUP(series_id) ORDER BY m",
                unproven::GROUPING_NULLS,
            ),
            (
                "SELECT max(ts) AS m FROM samples GROUP BY CUBE(series_id) ORDER BY m",
                unproven::GROUPING_NULLS,
            ),
            (
                "SELECT max(ts) AS m FROM samples GROUP BY GROUPING SETS ((series_id)) \
                 ORDER BY m",
                unproven::GROUPING_NULLS,
            ),
            (
                "SELECT series_id, max(ts) AS m FROM samples GROUP BY series_id WITH TOTALS \
                 ORDER BY m",
                unproven::GROUPING_NULLS,
            ),
            // A FROM relation that is not the target table under its own names.
            (
                "SELECT series_id, max(ts) AS m FROM (SELECT * FROM samples) x \
                 GROUP BY series_id ORDER BY m",
                unproven::DERIVED_RELATION,
            ),
            (
                "WITH x AS (SELECT * FROM samples) SELECT series_id, max(ts) AS m FROM samples \
                 GROUP BY series_id ORDER BY m",
                unproven::WITH_CLAUSE,
            ),
            (
                "SELECT a.series_id, max(ts) AS m FROM samples a JOIN samples b \
                 ON a.series_id = b.series_id GROUP BY a.series_id ORDER BY m",
                unproven::JOINED,
            ),
            (
                "SELECT series_id, max(ts) AS m FROM samples AS x (value, ts, series_id, labels) \
                 GROUP BY series_id ORDER BY m",
                unproven::RENAMED_COLUMNS,
            ),
            (
                "SELECT series_id, max(ts) AS m FROM samples TABLESAMPLE SYSTEM (10) \
                 GROUP BY series_id ORDER BY m",
                unproven::SAMPLED_RELATION,
            ),
            // Arguments that are not one bare column.
            (
                "SELECT series_id, max(value + value) AS m FROM samples GROUP BY series_id \
                 ORDER BY m",
                unproven::AGGREGATE_ARGUMENT_NOT_A_COLUMN,
            ),
            (
                "SELECT series_id, max(CAST(ts AS BIGINT)) AS m FROM samples GROUP BY series_id \
                 ORDER BY m",
                unproven::AGGREGATE_ARGUMENT_NOT_A_COLUMN,
            ),
            (
                "SELECT severity_text, max(logs.ts) AS m FROM logs GROUP BY severity_text \
                 ORDER BY m",
                unproven::AGGREGATE_ARGUMENT_NOT_A_COLUMN,
            ),
            // A Parquet table has no page target.
            (
                "SELECT id, max(ts) AS m FROM hits GROUP BY id ORDER BY m",
                unproven::NO_BASE_TABLE,
            ),
        ];
        for (sql, reason) in cases {
            assert_eq!(min_or_max_proof(sql, "m"), Err(reason), "proof for {sql:?}");
            assert_eq!(
                plan_page(sql, None),
                Err(PagePlanError::OrderTermFromOtherRows {
                    term: "m".to_string()
                }),
                "plan for {sql:?}"
            );
        }
    }

    /// An integer `sum` order pages under the same proof as `min` and `max`,
    /// now that the session's `sum` is checked (issue #3838): a signed
    /// argument (`duration_ns`, `Int64`) plans with `Int`, an unsigned one
    /// (`severity_num`, `UInt8`; `flags`, `UInt32`; `writer_seq`, `UInt64`)
    /// with `UInt`, and `DISTINCT` plans as it does for `min` and `max`. A
    /// float `sum` stays unpaged with the float reason, and an argument that
    /// is not a bare column, a clause, a missing `GROUP BY` and a non-numeric
    /// column keep the reasons `min` and `max` give them.
    ///
    /// FLIP: the `Sum` arm mapping the unsigned integers to `Int` fails the
    /// `sum(severity_num)` row's kind.
    /// FLIP: the `Sum` arm admitting `Float64` as `Int` plans `sum(value)`
    /// and fails the float refusal.
    #[test]
    fn an_integer_sum_order_plans_and_a_float_sum_does_not() {
        let admitted: Vec<(&str, &str, ResumeKind)> = vec![
            (
                "SELECT name, sum(duration_ns) AS m FROM spans GROUP BY name ORDER BY m DESC",
                "m",
                ResumeKind::Int,
            ),
            (
                "SELECT name, SUM(DISTINCT duration_ns) AS m FROM spans GROUP BY name ORDER BY m",
                "m",
                ResumeKind::Int,
            ),
            (
                "SELECT severity_text, sum(severity_num) AS m FROM logs GROUP BY severity_text \
                 ORDER BY m",
                "m",
                ResumeKind::UInt,
            ),
            (
                "SELECT severity_text, sum(flags) AS m FROM logs GROUP BY severity_text \
                 ORDER BY m",
                "m",
                ResumeKind::UInt,
            ),
            (
                "SELECT writer_id, sum(writer_seq) AS m FROM alerts GROUP BY writer_id ORDER BY m",
                "m",
                ResumeKind::UInt,
            ),
            // Written in the ORDER BY rather than named there, the term is
            // the one output column defined as the call.
            (
                "SELECT name, sum(duration_ns) AS m FROM spans GROUP BY name \
                 ORDER BY sum(duration_ns)",
                "m",
                ResumeKind::Int,
            ),
        ];
        for (sql, term, kind) in admitted {
            let plan = plan_page(sql, None).unwrap_or_else(|e| panic!("{sql:?}: {e}"));
            assert!(plan.order_from_other_rows, "flag for {sql:?}");
            assert_eq!(
                plan.order_by
                    .iter()
                    .map(|term| term.column.as_str())
                    .collect::<Vec<_>>(),
                [term],
                "order for {sql:?}"
            );
            assert_eq!(plan.resume_kinds, [kind], "kinds for {sql:?}");
            assert_eq!(min_or_max_proof(sql, term), Ok(kind), "proof for {sql:?}");
        }

        // The planned kind is the one a resume position must carry.
        let sql = "SELECT name, sum(duration_ns) AS m FROM spans GROUP BY name ORDER BY m DESC";
        assert_eq!(
            plan_page(sql, Some(&ResumePosition::new(vec![ResumeValue::UInt(7)]))),
            Err(PagePlanError::ResumeValueTypeMismatch {
                position: 1,
                column: "m".to_string(),
                expected: "Int".to_string(),
                found: "UInt".to_string(),
            }),
        );

        let refused: Vec<(&str, &'static str)> = vec![
            (
                "SELECT series_id, sum(value) AS m FROM samples GROUP BY series_id ORDER BY m",
                unproven::AGGREGATE_SUM_FLOAT,
            ),
            (
                "SELECT series_id, sum(CAST(value AS BIGINT)) AS m FROM samples \
                 GROUP BY series_id ORDER BY m",
                unproven::AGGREGATE_ARGUMENT_NOT_A_COLUMN,
            ),
            (
                "SELECT name, sum(duration_ns) FILTER (WHERE duration_ns > 0) AS m FROM spans \
                 GROUP BY name ORDER BY m",
                unproven::AGGREGATE_FILTERED,
            ),
            (
                "SELECT sum(duration_ns) AS m FROM spans ORDER BY m",
                unproven::AGGREGATE_UNGROUPED,
            ),
            (
                "SELECT series_id, sum(ts) AS m FROM samples GROUP BY series_id ORDER BY m",
                unproven::AGGREGATE_SUM_ARGUMENT_TYPE,
            ),
        ];
        for (sql, reason) in refused {
            assert_eq!(min_or_max_proof(sql, "m"), Err(reason), "proof for {sql:?}");
            assert_eq!(
                plan_page(sql, None),
                Err(PagePlanError::OrderTermFromOtherRows {
                    term: "m".to_string()
                }),
                "plan for {sql:?}"
            );
        }

        // A float sum written in the ORDER BY with no output column defined
        // as it is refused as the call itself.
        let sql = "SELECT series_id FROM samples GROUP BY series_id ORDER BY sum(value)";
        assert_eq!(
            plan_page(sql, None),
            Err(PagePlanError::OrderTermFromOtherRows {
                term: "sum(value)".to_string()
            }),
        );
    }

    /// An `avg` over an exact integer column pages under the same proof as
    /// `sum`, with the `FiniteFloat` kind: `duration_ns` (`Int64`),
    /// `status_code` and `severity_num` (`UInt8`) and `flags` (`UInt32`) plan,
    /// as does `DISTINCT` and the call written in the ORDER BY. An `avg` over
    /// a float column (`value`) and over a `UInt64` column (`writer_seq`)
    /// stays unpaged, each with its own reason, and a non-numeric argument
    /// keeps the argument-type reason.
    ///
    /// A resume position at an `avg` term must carry a finite `Float`: a zero
    /// is admitted and compared as `0.0`, while NaN, an infinity and an `Int`
    /// are refused before any statement is written.
    ///
    /// FLIP: the `Avg` arm admitting `Float64` as `FiniteFloat` plans
    /// `avg(value)` and fails the float refusal.
    /// FLIP: the `Avg` arm admitting `UInt64` as `FiniteFloat` plans
    /// `avg(writer_seq)` and fails the `UInt64` refusal.
    #[test]
    fn avg_over_an_integer_column_plans_as_a_finite_float() {
        let admitted = [
            "SELECT name, avg(duration_ns) AS m FROM spans GROUP BY name ORDER BY m DESC",
            "SELECT name, avg(status_code) AS m FROM spans GROUP BY name ORDER BY m",
            "SELECT severity_text, avg(severity_num) AS m FROM logs GROUP BY severity_text \
             ORDER BY m",
            "SELECT severity_text, avg(flags) AS m FROM logs GROUP BY severity_text ORDER BY m",
            "SELECT name, AVG(DISTINCT duration_ns) AS m FROM spans GROUP BY name ORDER BY m",
            // Written in the ORDER BY rather than named there, the term is
            // the one output column defined as the call.
            "SELECT name, avg(duration_ns) AS m FROM spans GROUP BY name \
             ORDER BY avg(duration_ns)",
        ];
        for sql in admitted {
            let plan = plan_page(sql, None).unwrap_or_else(|e| panic!("{sql:?}: {e}"));
            assert!(plan.order_from_other_rows, "flag for {sql:?}");
            assert_eq!(
                plan.order_by
                    .iter()
                    .map(|term| term.column.as_str())
                    .collect::<Vec<_>>(),
                ["m"],
                "order for {sql:?}"
            );
            assert_eq!(
                plan.resume_kinds,
                [ResumeKind::FiniteFloat],
                "kinds for {sql:?}"
            );
            assert_eq!(
                min_or_max_proof(sql, "m"),
                Ok(ResumeKind::FiniteFloat),
                "proof for {sql:?}"
            );
        }

        let sql = "SELECT name, avg(duration_ns) AS m FROM spans GROUP BY name ORDER BY m";
        let resumed = |value: ResumeValue| plan_page(sql, Some(&ResumePosition::new(vec![value])));
        let page = |predicate: &str| {
            format!(
                "SELECT * FROM (SELECT name, avg(duration_ns) AS m FROM spans GROUP BY name) \
                 AS ravel_page WHERE ({predicate}) ORDER BY \"m\" ASC"
            )
        };
        assert_eq!(
            resumed(ResumeValue::Float(-2.5))
                .expect("planned")
                .statement,
            page("(\"m\" > -2.5)"),
        );
        assert_eq!(
            resumed(ResumeValue::Float(0.0)).expect("planned").statement,
            page("(\"m\" > 0.0)"),
        );
        for (value, found) in [
            (ResumeValue::Float(f64::NAN), "Float"),
            (ResumeValue::Float(f64::INFINITY), "Float"),
            (ResumeValue::Float(f64::NEG_INFINITY), "Float"),
            (ResumeValue::Int(-2), "Int"),
        ] {
            assert_eq!(
                resumed(value),
                Err(PagePlanError::ResumeValueTypeMismatch {
                    position: 1,
                    column: "m".to_string(),
                    expected: "FiniteFloat".to_string(),
                    found: found.to_string(),
                }),
            );
        }

        let refused: Vec<(&str, &'static str)> = vec![
            (
                "SELECT series_id, avg(value) AS m FROM samples GROUP BY series_id ORDER BY m",
                unproven::AGGREGATE_AVG_FLOAT,
            ),
            (
                "SELECT writer_id, avg(writer_seq) AS m FROM alerts GROUP BY writer_id ORDER BY m",
                unproven::AGGREGATE_AVG_UINT64,
            ),
            (
                "SELECT series_id, avg(ts) AS m FROM samples GROUP BY series_id ORDER BY m",
                unproven::AGGREGATE_SUM_ARGUMENT_TYPE,
            ),
            (
                "SELECT avg(duration_ns) AS m FROM spans ORDER BY m",
                unproven::AGGREGATE_UNGROUPED,
            ),
        ];
        for (sql, reason) in refused {
            assert_eq!(min_or_max_proof(sql, "m"), Err(reason), "proof for {sql:?}");
            assert_eq!(
                plan_page(sql, None),
                Err(PagePlanError::OrderTermFromOtherRows {
                    term: "m".to_string()
                }),
                "plan for {sql:?}"
            );
        }

        // `mean` is the same UDAF under another name, and is not admitted.
        let sql = "SELECT name, mean(duration_ns) AS m FROM spans GROUP BY name ORDER BY m";
        assert_eq!(
            plan_page(sql, None),
            Err(PagePlanError::OrderTermFromOtherRows {
                term: "m".to_string()
            }),
        );
    }

    /// The call-level rule reads the clauses, not only the name: a call with
    /// `OVER`, `FILTER`, `WITHIN GROUP` or `DISTINCT` reads other rows
    /// whatever it is called, and a plain scalar call does not.
    ///
    /// The statements are parsed without the security gate, so a name no
    /// allowlist carries reaches the rule.
    ///
    /// FLIP: with `function_reads_other_rows` answering from the name alone,
    /// `abs(value) OVER ()` and the other unlisted calls with a clause are
    /// not caught.
    #[test]
    fn a_call_with_an_aggregate_or_window_clause_reads_other_rows() {
        for (text, expected) in [
            ("count(*)", true),
            ("count(value)", true),
            ("sum(value)", true),
            ("count(*) OVER ()", true),
            ("row_number() OVER (ORDER BY ts)", true),
            ("abs(value) OVER ()", true),
            ("abs(value) OVER (PARTITION BY series_id)", true),
            ("abs(value) FILTER (WHERE ts > 0)", true),
            ("some_fn(DISTINCT value)", true),
            ("some_fn(value) WITHIN GROUP (ORDER BY ts)", true),
            ("-(1 + count(*))", true),
            ("coalesce(abs(value), (SELECT 1))", true),
            ("abs(value)", false),
            ("abs(-ts) + 1", false),
            ("lower('x')", false),
            ("ts", false),
        ] {
            let query = parse_query(&format!("SELECT {text} AS t")).expect("parsed");
            let SetExpr::Select(select) = query.body.as_ref() else {
                panic!("not a select");
            };
            let Some(datafusion::sql::sqlparser::ast::SelectItem::ExprWithAlias { expr, .. }) =
                select.projection.first()
            else {
                panic!("{text} is not an aliased expression");
            };
            assert_eq!(depends_on_other_rows(expr), expected, "{text}");
        }
    }

    /// An alias resolves through to the expression that defines it, so the
    /// answer is about that expression and not about the alias being an
    /// alias.
    #[test]
    fn an_alias_resolves_through_to_its_defining_expression() {
        // Same alias, same statement shape, opposite answers: the defining
        // expression is the only thing that differs.
        let provable = plan_page("SELECT -1 AS ordering ORDER BY ordering", None);
        assert!(provable.is_ok(), "refused the literal: {provable:?}");

        let not_provable = plan_page("SELECT nullif(1, 0) AS ordering ORDER BY ordering", None)
            .expect_err("refused");
        assert_eq!(
            not_provable,
            PagePlanError::OrderTermNullabilityUnknown {
                column: "ordering".to_string(),
                reason: unproven::EXPRESSION_NOT_PROVABLE,
            },
        );

        // Unary `+`/`-` and parentheses are NULL exactly when their operand
        // is, so the answer passes through them in both directions.
        let through = plan_page("SELECT -(+(2)) AS ordering ORDER BY ordering", None);
        assert!(through.is_ok(), "refused the negated literal: {through:?}");

        let through_null =
            plan_page("SELECT -(NULL) AS ordering ORDER BY ordering", None).expect_err("refused");
        assert_eq!(
            through_null,
            PagePlanError::OrderTermNullabilityUnknown {
                column: "ordering".to_string(),
                reason: unproven::EXPRESSION_NOT_PROVABLE,
            },
        );
    }

    /// The ClickBench corpus, the largest body of real statements this
    /// repository holds, read from where the benchmarks keep it rather than
    /// copied, so a corpus edit shows up here as a failing count.
    const CLICKBENCH_CORPUS: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../benchmarks/clickbench/hits.corpus.json"
    ));

    /// Whether a statement carries an `ORDER BY`, which is what makes it a
    /// candidate for paging at all.
    fn statement_has_an_order_by(sql: &str) -> bool {
        sql.split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_ascii_uppercase()
            .contains("ORDER BY")
    }

    /// The trailing `LIMIT n [OFFSET m]` of a statement, removed.
    ///
    /// A refusal for a row limit is not a prover gap: a page IS a limit, so a
    /// statement carrying its own is refused by design and there is nothing
    /// to widen. Setting that clause aside is what makes the rest of the
    /// tally a measurement of the nullability prover.
    fn without_a_trailing_row_limit(sql: &str) -> String {
        let upper = sql.to_ascii_uppercase();
        let Some(at) = upper.rfind("LIMIT ") else {
            return sql.to_string();
        };
        let tail = sql[at + "LIMIT ".len()..].trim();
        let mut words = tail.split_whitespace();
        let digits = |word: &str| !word.is_empty() && word.bytes().all(|b| b.is_ascii_digit());
        let trailing = match (words.next(), words.next(), words.next(), words.next()) {
            (Some(rows), None, ..) => digits(rows),
            (Some(rows), Some(offset), Some(skipped), None) => {
                digits(rows) && offset.eq_ignore_ascii_case("OFFSET") && digits(skipped)
            }
            _ => false,
        };
        if trailing {
            sql[..at].trim_end().to_string()
        } else {
            sql.to_string()
        }
    }

    /// One statement's outcome, as the label the tally counts.
    ///
    /// A refusal is labelled by its variant, and an unproven-nullability
    /// refusal also by which link of the proof is missing: the two are
    /// different findings, and collapsing them would hide a prover gap
    /// widening into a real hazard or the reverse.
    fn page_plan_outcome(sql: &str) -> String {
        match plan_page(sql, None) {
            Ok(plan) if plan.total_order() => "plans, total order".to_string(),
            Ok(_) => "plans, not a total order".to_string(),
            Err(PagePlanError::Invalid(_)) => "Invalid".to_string(),
            Err(PagePlanError::CrossSignal) => "CrossSignal".to_string(),
            Err(PagePlanError::RowLimitInStatement) => "RowLimitInStatement".to_string(),
            Err(PagePlanError::PipeOperator) => "PipeOperator".to_string(),
            Err(PagePlanError::NoOrdering { .. }) => "NoOrdering".to_string(),
            Err(PagePlanError::OrderByAll) => "OrderByAll".to_string(),
            Err(PagePlanError::OrderTermNotColumn { .. }) => "OrderTermNotColumn".to_string(),
            Err(PagePlanError::OrderTermNotProjected { .. }) => "OrderTermNotProjected".to_string(),
            Err(PagePlanError::UnsupportedOrderOption { .. }) => {
                "UnsupportedOrderOption".to_string()
            }
            Err(PagePlanError::UnsupportedOrderingClause { .. }) => {
                "UnsupportedOrderingClause".to_string()
            }
            Err(PagePlanError::UnsupportedQueryClause { .. }) => {
                "UnsupportedQueryClause".to_string()
            }
            Err(PagePlanError::OrderTermNullable { .. }) => "OrderTermNullable".to_string(),
            Err(PagePlanError::OrderTermNullabilityUnknown { reason, .. }) => {
                format!("OrderTermNullabilityUnknown: {reason}")
            }
            Err(PagePlanError::OrderTermNotRepresentable { .. }) => {
                "OrderTermNotRepresentable".to_string()
            }
            Err(PagePlanError::OrderTermFromOtherRows { .. }) => {
                "OrderTermFromOtherRows".to_string()
            }
            Err(PagePlanError::SelectInto) => "SelectInto".to_string(),
            Err(PagePlanError::ResumeArity { .. }) => "ResumeArity".to_string(),
            Err(PagePlanError::ResumeValueTypeMismatch { .. }) => {
                "ResumeValueTypeMismatch".to_string()
            }
            Err(PagePlanError::NonFiniteResumeValue) => "NonFiniteResumeValue".to_string(),
        }
    }

    fn tally(outcomes: &BTreeMap<String, usize>, prefix: &str) -> usize {
        outcomes
            .iter()
            .filter(|(label, _)| label.starts_with(prefix))
            .map(|(_, count)| *count)
            .sum()
    }

    fn expected(pairs: &[(&str, usize)]) -> BTreeMap<String, usize> {
        pairs
            .iter()
            .map(|(label, count)| ((*label).to_string(), *count))
            .collect()
    }

    /// What fraction of the ClickBench corpus this planner can page, pinned
    /// as exact counts.
    ///
    /// This is the figure the tool is judged on, so it is asserted rather
    /// than printed. Every number here is exact: a bare inequality would
    /// pass while the planner regressed to refusing everything, which is the
    /// direction that costs a caller a capability rather than correctness.
    ///
    /// Two passes. The first is the corpus as written, where 32 of the 43
    /// statements carry their own `LIMIT` and are refused for that alone.
    /// The second strips a trailing `LIMIT n [OFFSET m]`, which is what
    /// exposes the planner underneath: 22 of the 43 plan, 21 of them on a
    /// `count` (the corpus's top-N shape, `ORDER BY c DESC`), which pages
    /// over the segment set page one resolved. 6 order by a term computed
    /// from other rows that does not plan: 4 write `COUNT(*)` in the `ORDER
    /// BY` with no output column defined as it, and 2 order by an `AVG`. The
    /// paging tool runs those, and the 11 with no `ORDER BY`, unpaged. 1
    /// refusal is about
    /// nullability, and the remaining 3 are about the ordering itself -- a
    /// term that is not a column, a term the statement does not project.
    ///
    /// What this does NOT cover: the total-order path. The corpus is
    /// logs-only, `logs` has no row identity, and every statement in it is
    /// therefore `NotTotalOrder::NoRowIdentity` before the tiebreak, the
    /// row-identity claim, or the keyset predicate is exercised at all. Zero
    /// of the 43 statements produce a total-order plan, so no regression in
    /// that path can move a number here. The coverage for it is the executed
    /// page walk in `crates/ravel-sql/tests/page_walk.rs`, which pages a
    /// `samples` fixture with deliberate ties one row at a time and asserts
    /// that page k holds rows k of the same statement's ordering, as a
    /// sequence. A total-order claim is proven there and nowhere else: a plan
    /// assertion cannot tell a correct claim from one that drops a tied row
    /// from every page.
    #[test]
    fn the_clickbench_corpus_page_plan_outcomes_are_pinned() {
        let corpus: serde_json::Value =
            serde_json::from_str(CLICKBENCH_CORPUS).expect("corpus parses");
        let entries = corpus["entries"].as_array().expect("corpus has entries");

        let mut statements = 0usize;
        let mut ordered = 0usize;
        let mut as_written: BTreeMap<String, usize> = BTreeMap::new();
        let mut without_row_limit: BTreeMap<String, usize> = BTreeMap::new();

        for entry in entries {
            let sql = entry["sql"].as_str().expect("entry has sql");
            statements += 1;
            if statement_has_an_order_by(sql) {
                ordered += 1;
            }
            *as_written.entry(page_plan_outcome(sql)).or_default() += 1;
            *without_row_limit
                .entry(page_plan_outcome(&without_a_trailing_row_limit(sql)))
                .or_default() += 1;
        }

        assert_eq!(statements, 43, "corpus statement count");
        assert_eq!(ordered, 32, "corpus statements carrying an ORDER BY");

        assert_eq!(
            as_written,
            expected(&[
                ("NoOrdering", 10),
                ("OrderTermFromOtherRows", 1),
                ("RowLimitInStatement", 32),
            ]),
            "outcomes for the corpus as written",
        );
        assert_eq!(tally(&as_written, "plans"), 0, "plans, as written");
        assert_eq!(
            statements - tally(&as_written, "plans"),
            43,
            "refusals, as written",
        );

        let mut want = expected(&[
            ("NoOrdering", 11),
            ("OrderTermFromOtherRows", 6),
            ("OrderTermNotColumn", 1),
            ("OrderTermNotProjected", 2),
            ("plans, not a total order", 22),
        ]);
        want.insert(
            format!(
                "OrderTermNullabilityUnknown: {}",
                unproven::NOT_A_SCHEMA_COLUMN
            ),
            1,
        );
        assert_eq!(
            without_row_limit, want,
            "outcomes once a trailing row limit is set aside",
        );
        assert_eq!(
            tally(&without_row_limit, "plans"),
            22,
            "plans, row limit set aside",
        );
        assert_eq!(
            statements - tally(&without_row_limit, "plans"),
            21,
            "refusals, row limit set aside",
        );
        assert_eq!(
            tally(&without_row_limit, "OrderTermNullab"),
            1,
            "nullability refusals, row limit set aside",
        );
    }

    /// A `samples` statement with no ORDER BY at all is pageable: the row
    /// identity is a complete ordering on its own, so the planner imposes it
    /// rather than refusing.
    #[test]
    fn imposes_the_row_identity_on_a_statement_with_no_ordering() {
        let plan = plan_page("SELECT * FROM samples", None).expect("planned");
        assert_eq!(plan.tiebreak_appended, ["ts", "series_id", "temporality"],);
        assert_eq!(
            plan.order_by,
            vec![
                OrderTerm::ascending("ts"),
                OrderTerm::ascending("series_id"),
                OrderTerm::ascending("temporality"),
            ],
        );
        assert!(plan.total_order());
    }

    /// An output name is not a column. A projection may give an identity
    /// column's NAME to any expression, and the row-identity claim has to be
    /// about the column itself: `(ts, value)` is not a key of `samples`, and
    /// `crates/ravel-sql/tests/page_walk.rs` shows the tied row landing on no
    /// page when the claim is made on the name alone.
    #[test]
    fn an_alias_cannot_take_an_identity_columns_name() {
        for sql in [
            "SELECT ts, temporality, value AS series_id FROM samples ORDER BY ts",
            "SELECT ts, temporality, labels AS series_id FROM samples ORDER BY ts",
            "SELECT ts, temporality, nullif(value, 0) AS series_id FROM samples ORDER BY ts",
        ] {
            let plan = plan_page(sql, None).expect("planned");
            assert_eq!(
                plan.not_total,
                Some(NotTotalOrder::TiebreakNotProjected {
                    missing: vec!["series_id".to_string()],
                }),
                "unexpected total-order claim for {sql:?}"
            );
            assert!(!plan.total_order());
            assert_eq!(plan.tiebreak_appended, Vec::<String>::new());
        }

        // The same name from the column itself, qualified or aliased to
        // itself, still IS that column and still carries the identity.
        for sql in [
            "SELECT ts, series_id, temporality FROM samples ORDER BY ts",
            "SELECT ts, samples.series_id, samples.temporality FROM samples ORDER BY ts",
            "SELECT ts, series_id AS series_id, temporality AS temporality FROM samples \
             ORDER BY ts",
        ] {
            let plan = plan_page(sql, None).expect("planned");
            assert_eq!(plan.not_total, None, "unexpected refusal for {sql:?}");
            assert_eq!(plan.tiebreak_appended, ["series_id", "temporality"]);
        }

        // `temporality` is held to the same rule.
        let plan = plan_page(
            "SELECT ts, series_id, 'delta' AS temporality FROM samples ORDER BY ts",
            None,
        )
        .expect("planned");
        assert_eq!(
            plan.not_total,
            Some(NotTotalOrder::TiebreakNotProjected {
                missing: vec!["temporality".to_string()],
            }),
        );
    }

    /// A `TableAlias`'s `columns` field is a POSITIONAL rename list, so
    /// `FROM samples AS x (ts, series_id, a, b)` projects `value` under the
    /// name `series_id`. Both questions asked of the `FROM` relation have to
    /// see it: the row-identity claim and the schema lookup.
    #[test]
    fn a_positional_column_rename_list_is_not_the_target_relation() {
        // The nullability route is gated by the reading: `ts` and `series_id`
        // are NOT NULL in the public schema, and the values under those names
        // here are the first two columns of whatever `x` renames, so the
        // schema must not be consulted for either.
        for sql in [
            "SELECT ts, series_id FROM samples AS x (ts, series_id, a, b) \
             ORDER BY ts, series_id",
            "SELECT ts, a FROM samples AS x (ts, series_id, a, b) ORDER BY ts",
        ] {
            let err = plan_page(sql, None).expect_err("refused");
            assert_eq!(
                err,
                PagePlanError::OrderTermNullabilityUnknown {
                    column: "ts".to_string(),
                    reason: unproven::RENAMED_COLUMNS,
                },
                "unexpected outcome for {sql:?}"
            );
        }

        // The row-identity claim is gated by the same reading, which the
        // shape check reaches first: the relation is not the target table.
        let (_, not_total) = {
            let query = parse_query(
                "SELECT ts, series_id FROM samples AS x (ts, series_id, a, b) \
                 ORDER BY ts, series_id",
            )
            .expect("parsed");
            let names = OutputResolution::of(&query, PageTarget::Samples);
            let (terms, _) = statement_order_terms(&query, &names).expect("terms");
            tiebreak(&query, PageTarget::Samples, &names, &terms)
        };
        assert_eq!(
            not_total,
            Some(NotTotalOrder::ShapeNotIdentityPreserving {
                shape: "a FROM clause that is not the target table",
            }),
        );

        // An alias with NO column list renames the relation only, and both
        // questions still resolve.
        let aliased = plan_page("SELECT * FROM samples AS x ORDER BY ts", None).expect("planned");
        assert!(aliased.total_order());
    }

    /// A wildcard is not the end of the projection. `EXCEPT`, `EXCLUDE` and
    /// `REPLACE` each remove a name from the expansion, and an item that
    /// redefines that name supplies what the ordering actually sorts on.
    #[test]
    fn a_wildcard_does_not_answer_for_a_name_a_later_item_redefines() {
        for sql in [
            "SELECT * EXCEPT (ts), nullif(value, 0) AS ts FROM samples ORDER BY ts",
            "SELECT * EXCLUDE (ts), nullif(value, 0) AS ts FROM samples ORDER BY ts",
            "SELECT * REPLACE (nullif(value, 0) AS ts) FROM samples ORDER BY ts",
        ] {
            let err = plan_page(sql, None).expect_err("refused");
            assert_eq!(
                err,
                PagePlanError::OrderTermNullabilityUnknown {
                    column: "ts".to_string(),
                    reason: unproven::EXPRESSION_NOT_PROVABLE,
                },
                "unexpected outcome for {sql:?}"
            );
        }

        // A removed identity column is not projected at all, so the row
        // identity does not carry either.
        let removed =
            plan_page("SELECT * EXCEPT (series_id) FROM samples", None).expect_err("refused");
        assert_eq!(removed, PagePlanError::NoOrdering { target: "samples" });

        // A wildcard that does NOT remove the name still expands it, so the
        // statement gives that output name twice.
        let twice =
            plan_page("SELECT *, 1 AS ts FROM samples ORDER BY ts", None).expect_err("refused");
        assert_eq!(
            twice,
            PagePlanError::OrderTermNullabilityUnknown {
                column: "ts".to_string(),
                reason: unproven::AMBIGUOUS_NAME,
            },
        );

        // Two wildcards expand one relation twice over.
        let both = plan_page("SELECT *, * FROM samples ORDER BY ts", None).expect_err("refused");
        assert_eq!(
            both,
            PagePlanError::OrderTermNullabilityUnknown {
                column: "ts".to_string(),
                reason: unproven::SEVERAL_WILDCARDS,
            },
        );

        // A plain wildcard, and one whose removals do not touch the term,
        // both still resolve through to the base column.
        for sql in [
            "SELECT * FROM samples ORDER BY ts",
            "SELECT * EXCEPT (labels) FROM samples ORDER BY ts",
            "SELECT * REPLACE (value + 1 AS value) FROM samples ORDER BY ts",
        ] {
            let plan = plan_page(sql, None).expect("planned");
            assert!(plan.total_order(), "unexpected refusal for {sql:?}");
        }
    }

    /// `WITH ROLLUP`, `WITH CUBE` and `WITH TOTALS` are modifiers on the
    /// grouping, and either grouping form can carry them. `GROUP BY ALL WITH
    /// ROLLUP` is the same super-aggregate row as `GROUP BY a WITH ROLLUP`
    /// over a column list the parser did not have to spell out.
    #[test]
    fn a_grouping_modifier_counts_on_both_grouping_forms() {
        for sql in [
            "SELECT ts, count(*) AS hits FROM samples GROUP BY ts WITH ROLLUP ORDER BY ts",
            "SELECT ts, count(*) AS hits FROM samples GROUP BY ALL WITH ROLLUP ORDER BY ts",
            "SELECT ts, count(*) AS hits FROM samples GROUP BY ALL WITH CUBE ORDER BY ts",
            "SELECT ts, count(*) AS hits FROM samples GROUP BY ALL WITH TOTALS ORDER BY ts",
        ] {
            let err = plan_page(sql, None).expect_err("refused");
            assert_eq!(
                err,
                PagePlanError::OrderTermNullabilityUnknown {
                    column: "ts".to_string(),
                    reason: unproven::GROUPING_NULLS,
                },
                "unexpected outcome for {sql:?}"
            );
        }

        // A bare `GROUP BY ALL` adds no super-aggregate row, so the schema
        // still describes the grouping column. It is not a total order (the
        // grouping does not preserve rows one-for-one), but it plans.
        let plain = plan_page(
            "SELECT ts, count(*) AS hits FROM samples GROUP BY ALL ORDER BY ts",
            None,
        )
        .expect("planned");
        assert_eq!(
            plain.not_total,
            Some(NotTotalOrder::ShapeNotIdentityPreserving { shape: "GROUP BY" }),
        );
    }

    /// A sampled relation does not emit the target's rows: the sample is
    /// re-drawn per execution, so every page would be a fresh draw.
    #[test]
    fn a_sampled_relation_is_not_the_targets_rows() {
        for sql in [
            "SELECT * FROM samples TABLESAMPLE BERNOULLI (50) ORDER BY ts",
            "SELECT * FROM samples TABLESAMPLE SYSTEM (50) ORDER BY ts",
        ] {
            let plan = plan_page(sql, None);
            assert_eq!(
                plan,
                Err(PagePlanError::OrderTermNullabilityUnknown {
                    column: "ts".to_string(),
                    reason: unproven::SAMPLED_RELATION,
                }),
                "unexpected outcome for {sql:?}"
            );
        }
    }

    /// `(f, k)` rows holding each zero sign twice, under distinct `k`, stored
    /// in an order none of the walks below uses. The `k = 1` rows are a
    /// single-key fixture: `f` alone is a key over them.
    const ZERO_SIGN_ROWS: [(f64, i64); 6] = [
        (0.0, 2),
        (-1.0, 1),
        (1.0, 1),
        (-0.0, 2),
        (0.0, 1),
        (-0.0, 1),
    ];

    fn zero_sign_context() -> SessionContext {
        use datafusion::arrow::array::{Float64Array, Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{Field, Schema};

        let schema = Arc::new(Schema::new(vec![
            Field::new("f", DataType::Float64, false),
            Field::new("k", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Float64Array::from(
                    ZERO_SIGN_ROWS.iter().map(|row| row.0).collect::<Vec<f64>>(),
                )),
                Arc::new(Int64Array::from(
                    ZERO_SIGN_ROWS.iter().map(|row| row.1).collect::<Vec<i64>>(),
                )),
            ],
        )
        .expect("zero sign batch");
        let table = MemTable::try_new(schema, vec![vec![batch]]).expect("mem table");
        let ctx = SessionContext::new();
        ctx.register_table("zero_signs", Arc::new(table))
            .expect("registered");
        ctx
    }

    /// The `(f, k)` rows `statement` returns, in order, `f` as its bits so a
    /// comparison tells the zero signs apart.
    async fn zero_sign_rows(ctx: &SessionContext, statement: &str) -> Vec<(u64, i64)> {
        use datafusion::arrow::array::{Float64Array, Int64Array};

        let batches = ctx
            .sql(statement)
            .await
            .unwrap_or_else(|e| panic!("{statement} would not plan: {e}"))
            .collect()
            .await
            .unwrap_or_else(|e| panic!("{statement} would not execute: {e}"));
        let mut rows = Vec::new();
        for batch in &batches {
            let f = batch
                .column_by_name("f")
                .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
                .expect("an f column");
            let k = batch
                .column_by_name("k")
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
                .expect("a k column");
            for index in 0..batch.num_rows() {
                rows.push((f.value(index).to_bits(), k.value(index)));
            }
        }
        rows
    }

    fn zero_sign_position(terms: &[OrderTerm], row: (u64, i64)) -> ResumePosition {
        ResumePosition::new(
            terms
                .iter()
                .map(|term| match term.column.as_str() {
                    "f" => ResumeValue::Float(f64::from_bits(row.0)),
                    _ => ResumeValue::Int(row.1),
                })
                .collect(),
        )
    }

    fn shown(rows: &[(u64, i64)]) -> Vec<(f64, i64)> {
        rows.iter().map(|&(f, k)| (f64::from_bits(f), k)).collect()
    }

    /// Walks `sql` under `terms` one row per page, each page resumed at the
    /// previous page's row, and then resumes it after every row of its full
    /// ordering, failing unless every resumed page holds exactly the rows
    /// after its boundary, compared bit for bit.
    ///
    /// The statements go through [`render_statement`], the step of
    /// [`plan_page`] that writes the keyset predicate, because `plan_page`
    /// refuses a float order term before it gets there.
    async fn assert_pages_across_zero_signs(sql: &str, terms: &[OrderTerm]) {
        let ctx = zero_sign_context();
        let query = parse_query(sql).expect("parsed");
        let full = zero_sign_rows(
            &ctx,
            &render_statement(&query, terms, None).expect("first page"),
        )
        .await;
        for zero in [0.0f64, -0.0] {
            assert!(
                full.iter().any(|row| row.0 == zero.to_bits()),
                "{sql} returns a {zero:?} row: {:?}",
                shown(&full),
            );
        }

        let mut walked: Vec<(u64, i64)> = Vec::new();
        let mut resume: Option<ResumePosition> = None;
        for _ in 0..=full.len() {
            let statement = render_statement(&query, terms, resume.as_ref()).expect("page");
            let Some(&row) = zero_sign_rows(&ctx, &statement).await.first() else {
                break;
            };
            walked.push(row);
            resume = Some(zero_sign_position(terms, row));
        }
        let mut wrong = Vec::new();
        if walked != full {
            wrong.push(format!(
                "walked a row per page: {:?}, expected {:?}",
                shown(&walked),
                shown(&full),
            ));
        }

        for (index, &boundary) in full.iter().enumerate() {
            let position = zero_sign_position(terms, boundary);
            let statement = render_statement(&query, terms, Some(&position)).expect("page");
            let after = zero_sign_rows(&ctx, &statement).await;
            let expected = full.get(index + 1..).unwrap_or_default();
            if after != expected {
                wrong.push(format!(
                    "resumed after {:?}: {:?}, expected {:?}, from {statement}",
                    position.tuple,
                    shown(&after),
                    shown(expected),
                ));
            }
        }
        assert!(
            wrong.is_empty(),
            "{sql} under {terms:?}:\n{}",
            wrong.join("\n"),
        );
    }

    /// What the zero-sign predicate assumes about DataFusion, measured over
    /// column values rather than folded literals: comparisons treat the two
    /// zeros as one value, the sort does not, `atan2(c, -1.0)` tells them
    /// apart, and NaN is compared by the sort's total order, not normalised.
    ///
    /// FLIP: with `signum(f)` in place of `atan2(f, -1.0)` in the two sign
    /// queries, each returns no row, since `signum` returns a zero for both
    /// zeros. The same substitution in `same_zero` fails the three zero-sign
    /// walks below.
    #[tokio::test]
    async fn datafusion_compares_the_zeros_as_one_value_and_sorts_them_as_two() {
        use datafusion::arrow::array::{Float64Array, RecordBatch, StringArray};
        use datafusion::arrow::datatypes::{Field, Schema};

        assert!(
            crate::session::ADMITTED_SCALARS.contains(&"atan2"),
            "a page statement may call atan2",
        );

        let rows = [
            ("neg_zero", -0.0f64),
            ("zero", 0.0),
            ("nan", f64::NAN),
            ("neg_nan", -f64::NAN),
            ("one", 1.0),
        ];
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("f", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|row| row.0).collect::<Vec<&str>>(),
                )),
                Arc::new(Float64Array::from(
                    rows.iter().map(|row| row.1).collect::<Vec<f64>>(),
                )),
            ],
        )
        .expect("batch");
        let ctx = SessionContext::new();
        ctx.register_table(
            "fs",
            Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("mem table")),
        )
        .expect("registered");

        let names = |sql: &'static str| {
            let ctx = ctx.clone();
            async move {
                let batches = ctx
                    .sql(sql)
                    .await
                    .expect("planned")
                    .collect()
                    .await
                    .expect("executed");
                let mut names = Vec::new();
                for batch in &batches {
                    let column = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .expect("names");
                    names.extend(column.iter().flatten().map(str::to_string));
                }
                names
            }
        };

        assert_eq!(
            names("SELECT name FROM fs ORDER BY f").await,
            ["neg_nan", "neg_zero", "zero", "one", "nan"],
            "the sort places -0.0 before 0.0 and each NaN at its own end",
        );
        assert_eq!(
            names("SELECT name FROM fs WHERE f = -0.0 ORDER BY name").await,
            ["neg_zero", "zero"],
            "= compares the two zeros equal",
        );
        assert_eq!(
            names("SELECT name FROM fs WHERE f > -0.0 ORDER BY name").await,
            ["nan", "one"],
            "> -0.0 is false for 0.0",
        );
        assert_eq!(
            names("SELECT name FROM fs WHERE f < 0.0 ORDER BY name").await,
            ["neg_nan"],
            "< 0.0 is false for -0.0",
        );
        assert_eq!(
            names("SELECT name FROM fs WHERE f = 0.0 AND atan2(f, -1.0) < 0.0").await,
            ["neg_zero"],
            "atan2 reads the sign of -0.0",
        );
        assert_eq!(
            names("SELECT name FROM fs WHERE f = 0.0 AND atan2(f, -1.0) > 0.0").await,
            ["zero"],
            "atan2 reads the sign of 0.0",
        );
        assert_eq!(
            names("SELECT name FROM fs WHERE f = cast('NaN' AS double)").await,
            ["nan"],
            "NaN = NaN is TRUE for the same NaN, and a negative NaN is another value",
        );
    }

    /// A walk whose boundary is `-0.0` reaches the `0.0` row after it.
    ///
    /// DataFusion sorts `-0.0` before `0.0` but compares the two equal, so a
    /// boundary written as `"f" > -0.0` is false for the `0.0` row that sorts
    /// next.
    ///
    /// FLIP: with `keyset_predicate` comparing a zero boundary like any other
    /// value (`"f" > -0.0`, the planner before #3682) the walk returns `-1.0,
    /// -0.0, 1.0` and skips `0.0`.
    #[tokio::test]
    async fn a_walk_from_a_negative_zero_reaches_the_positive_zero() {
        assert_pages_across_zero_signs(
            "SELECT f, k FROM zero_signs WHERE k = 1",
            &[OrderTerm::ascending("f")],
        )
        .await;
    }

    /// The descending mirror: a walk whose boundary is `0.0` reaches the
    /// `-0.0` row after it.
    ///
    /// FLIP: with `keyset_predicate` writing `"f" < 0.0` for a `0.0` boundary
    /// (the planner before #3682) the walk returns `1.0, 0.0, -1.0` and skips
    /// `-0.0`.
    #[tokio::test]
    async fn a_descending_walk_from_a_positive_zero_reaches_the_negative_zero() {
        assert_pages_across_zero_signs(
            "SELECT f, k FROM zero_signs WHERE k = 1",
            &[OrderTerm::descending("f")],
        )
        .await;
    }

    /// Under a second key, the zero sign decides the equality conjunct too: at
    /// a `(-0.0, k)` boundary, `"f" = -0.0 AND "k" > k` holds for the `0.0`
    /// rows as well, so a boundary can both skip rows and repeat them.
    ///
    /// FLIP: with `keyset_predicate` writing `"f" = <zero>` for the earlier
    /// term and `"f" > <zero>` for the last (the planner before #3682), the
    /// ascending walk from `(-0.0, 2)` skips `(0.0, 1)` and `(0.0, 2)`, and a
    /// page resumed after `(0.0, 1)` repeats `(-0.0, 2)`.
    #[tokio::test]
    async fn a_second_key_pages_across_both_zero_signs_in_every_direction() {
        for terms in [
            [OrderTerm::ascending("f"), OrderTerm::ascending("k")],
            [OrderTerm::ascending("f"), OrderTerm::descending("k")],
            [OrderTerm::descending("f"), OrderTerm::ascending("k")],
            [OrderTerm::descending("f"), OrderTerm::descending("k")],
        ] {
            assert_pages_across_zero_signs("SELECT f, k FROM zero_signs", &terms).await;
        }
    }
}
