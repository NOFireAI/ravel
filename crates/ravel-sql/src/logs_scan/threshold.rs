use super::*;

use datafusion::arrow::compute::SortOptions;
use datafusion::physical_expr::expressions::IsNullExpr;

/// The `ts` threshold of an `ORDER BY ts [, ...] LIMIT k` TopK above a logs
/// scan (ADR-2677 decision 6), in either direction.
///
/// DataFusion's TopK publishes its heap's current worst row as a
/// [`DynamicFilterPhysicalExpr`]: `lit(true)` until the heap holds `k` rows,
/// then a bound on `ts` that only tightens after that.
///
/// - Ascending (`ORDER BY ts ASC NULLS LAST`): `ts < t`, or `ts < t OR (ts = t
///   AND ...)` with further sort keys. [`Self::ceiling`] reads `t` as a
///   ceiling: no row with `ts > t` can still enter the heap. A block or
///   segment whose stored minimum ts is strictly above `t` is skipped.
/// - Descending (`ORDER BY ts DESC`): `ts > t`, or `ts > t OR (ts = t AND
///   ...)`, and with `NULLS FIRST`, DataFusion's default for `DESC`, `ts IS
///   NULL OR ts > t`. [`Self::floor`] reads `t` as a floor: no row with `ts <
///   t` can still enter the heap. A block or segment whose stored maximum ts
///   is strictly below `t` is skipped.
///
/// In both directions a block whose bound equals `t` is read, because its
/// rows can tie on `ts` and win on a later key ([`TsBound::excludes`]).
///
/// Kept only when the filter's leading key is the bare `ts` column, named by
/// name so a rebuild that moves column indices keeps it valid.
///
/// The filter carries no sort direction, and a filter from an aggregate or a
/// join can also lead with `ts`. So a kept filter starts unconfirmed and
/// changes nothing: no skip, and the visit order and prefetch as without it.
/// [`ConfirmTopKThreshold`] confirms it, with the direction its bound is read
/// in, once it finds the `SortExec` that publishes it and that sort's leading
/// key is one [`confirmed_direction`] accepts, and drops it otherwise.
#[derive(Clone, Debug)]
pub(crate) struct TopKThreshold {
    pub(super) filter: Arc<DynamicFilterPhysicalExpr>,
    /// The direction [`ConfirmTopKThreshold`] confirmed the filter in; `None`
    /// while unconfirmed.
    pub(super) confirmed: Option<TopKDirection>,
}

/// The direction of a confirmed TopK's leading `ts` key: which side of its
/// threshold the heap's rows sit on, and which end of a segment's or row
/// group's stored `ts` range the scan visits it by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TopKDirection {
    /// `ts ASC NULLS LAST`: the threshold is a ceiling, and segments and row
    /// groups are visited by ascending minimum `ts`.
    Ascending,
    /// `ts DESC`: the threshold is a floor, and segments and row groups are
    /// visited by descending maximum `ts`.
    Descending,
}

impl fmt::Display for TopKDirection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            TopKDirection::Ascending => "ASC",
            TopKDirection::Descending => "DESC",
        })
    }
}

/// The bound a confirmed TopK's current filter places on the `ts` of every
/// row that can still enter its heap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TsBound {
    /// No row with `ts > t` can enter (an ascending TopK).
    Ceiling(i64),
    /// No row with `ts < t` can enter (a descending TopK).
    Floor(i64),
}

impl TsBound {
    /// Whether a block or segment whose stored ts bounds are `min..=max`
    /// holds no row the TopK can still accept: under a ceiling only when its
    /// minimum is strictly above it, under a floor only when its maximum is
    /// strictly below it, and never on inverted bounds (`min > max`), which
    /// prove nothing. A bound equal to `t` is read: its rows can tie on `ts`
    /// and win on a later sort key.
    pub(super) fn excludes(self, min: i64, max: i64) -> bool {
        min <= max
            && match self {
                TsBound::Ceiling(t) => min > t,
                TsBound::Floor(t) => max < t,
            }
    }
}

/// The logs table's event-timestamp column name.
pub(super) const TS_COLUMN: &str = "ts";

impl TopKThreshold {
    /// The unconfirmed threshold `filter` carries, when its leading key is the
    /// bare `ts` column.
    pub(super) fn from_filter(filter: &Arc<DynamicFilterPhysicalExpr>) -> Option<Self> {
        let leading = filter.children().first().map(|c| Arc::clone(c))?;
        is_ts_column(leading.as_ref()).then(|| Self {
            filter: Arc::clone(filter),
            confirmed: None,
        })
    }

    /// The id DataFusion gives the filter's shared state, the same in every
    /// copy remapped through a projection, so it names the producing sort.
    pub(super) fn expression_id(&self) -> Option<u64> {
        self.filter.expression_id()
    }

    /// `Some(t)` once the TopK's current filter bounds `ts` from above: no
    /// row with `ts > t` can still be accepted. `None` while the heap is not
    /// full (the filter is `lit(true)`), and for any filter shape
    /// [`ts_ceiling`] does not recognize, which skips nothing.
    fn ceiling(&self) -> Option<i64> {
        let current = self.filter.current().ok()?;
        ts_ceiling(current.as_ref())
    }

    /// `Some(t)` once the TopK's current filter bounds `ts` from below: no
    /// row with `ts < t` can still be accepted. `None` while the heap is not
    /// full, and for any filter shape [`ts_floor`] does not recognize.
    fn floor(&self) -> Option<i64> {
        let current = self.filter.current().ok()?;
        ts_floor(current.as_ref())
    }

    /// The current bound in the confirmed direction; `None` while
    /// unconfirmed.
    fn bound(&self) -> Option<TsBound> {
        match self.confirmed? {
            TopKDirection::Ascending => self.ceiling().map(TsBound::Ceiling),
            TopKDirection::Descending => self.floor().map(TsBound::Floor),
        }
    }
}

/// Whether `expr` is the bare `ts` column.
fn is_ts_column(expr: &dyn PhysicalExpr) -> bool {
    expr.downcast_ref::<Column>()
        .is_some_and(|c| c.name() == TS_COLUMN)
}

/// The `t` of `ts <op> t` when `expr` is the bare `ts` column compared by one
/// of `ops` to a non-null nanosecond timestamp literal.
fn ts_comparison(binary: &BinaryExpr, ops: [Operator; 3]) -> Option<i64> {
    if !ops.contains(binary.op()) || !is_ts_column(binary.left().as_ref()) {
        return None;
    }
    match binary.right().downcast_ref::<Literal>()?.value() {
        ScalarValue::TimestampNanosecond(Some(t), _) => Some(*t),
        _ => None,
    }
}

/// The largest `ts` a row satisfying `expr` can have, or `None` when `expr`
/// does not bound `ts` from above in a shape read here.
///
/// `ts < t`, `ts <= t` and `ts = t` bound it by `t`. A conjunction is bounded
/// by its tighter bounded side; a disjunction only when both sides are, by
/// the looser. Anything else, `lit(true)` included, bounds nothing. The bound
/// is never tighter than the predicate, so skipping a block whose minimum is
/// above it never drops a row the predicate accepts.
fn ts_ceiling(expr: &dyn PhysicalExpr) -> Option<i64> {
    let binary = expr.downcast_ref::<BinaryExpr>()?;
    match binary.op() {
        Operator::And => {
            match (
                ts_ceiling(binary.left().as_ref()),
                ts_ceiling(binary.right().as_ref()),
            ) {
                (Some(l), Some(r)) => Some(l.min(r)),
                (l, r) => l.or(r),
            }
        }
        Operator::Or => {
            let l = ts_ceiling(binary.left().as_ref())?;
            let r = ts_ceiling(binary.right().as_ref())?;
            Some(l.max(r))
        }
        _ => ts_comparison(binary, [Operator::Lt, Operator::LtEq, Operator::Eq]),
    }
}

/// Whether `expr` is `ts IS NULL`.
fn is_ts_null(expr: &dyn PhysicalExpr) -> bool {
    expr.downcast_ref::<IsNullExpr>()
        .is_some_and(|e| is_ts_column(e.arg().as_ref()))
}

/// The smallest `ts` a row satisfying `expr` can have, or `None` when `expr`
/// does not bound `ts` from below in a shape read here: the mirror of
/// [`ts_ceiling`].
///
/// `ts > t`, `ts >= t` and `ts = t` bound it by `t`. A conjunction is bounded
/// by its tighter bounded side; a disjunction only when both sides are, by
/// the looser. A `ts IS NULL` side of a disjunction, which a `DESC NULLS
/// FIRST` TopK publishes, admits no row of the scan and leaves the other side
/// as the bound: [`confirmed_direction`] confirms that shape only over a scan
/// whose `ts` column is non-nullable. Anything else bounds nothing.
fn ts_floor(expr: &dyn PhysicalExpr) -> Option<i64> {
    let binary = expr.downcast_ref::<BinaryExpr>()?;
    match binary.op() {
        Operator::And => {
            match (
                ts_floor(binary.left().as_ref()),
                ts_floor(binary.right().as_ref()),
            ) {
                (Some(l), Some(r)) => Some(l.max(r)),
                (l, r) => l.or(r),
            }
        }
        Operator::Or => {
            let (left, right) = (binary.left().as_ref(), binary.right().as_ref());
            if is_ts_null(left) {
                return ts_floor(right);
            }
            if is_ts_null(right) {
                return ts_floor(left);
            }
            Some(ts_floor(left)?.min(ts_floor(right)?))
        }
        _ => ts_comparison(binary, [Operator::Gt, Operator::GtEq, Operator::Eq]),
    }
}

/// The current bound of `topk` in its confirmed direction, if any; see
/// [`TopKThreshold::ceiling`] and [`TopKThreshold::floor`].
pub(super) fn topk_bound(topk: Option<&TopKThreshold>) -> Option<TsBound> {
    topk.and_then(TopKThreshold::bound)
}

/// The bound a logs scan reads from `filter` ([`topk_bound`]) when the sort
/// that publishes it leads with `ts` under `leading` and the scan's `ts`
/// column is `ts_nullable`: the filter is kept as [`TopKThreshold::from_filter`]
/// keeps it and confirmed as [`confirmed_direction`] confirms it. `leading`
/// is `None` for a filter no TopK was matched to, which stays unconfirmed.
/// For tests that drive DataFusion's own sort.
#[doc(hidden)]
pub fn topk_filter_bound(
    filter: &Arc<DynamicFilterPhysicalExpr>,
    leading: Option<SortOptions>,
    ts_nullable: bool,
) -> Option<TsBound> {
    let mut threshold = TopKThreshold::from_filter(filter)?;
    threshold.confirmed = leading.and_then(|options| confirmed_direction(options, ts_nullable));
    topk_bound(Some(&threshold))
}

/// The direction a kept filter is confirmed in when the TopK that publishes
/// it leads with `ts` sorted by `options`, over a scan whose `ts` column is
/// `ts_nullable`; `None` for a shape whose filter the scan cannot read a
/// bound from.
///
/// - `ASC NULLS LAST` publishes `ts < t`: [`TopKDirection::Ascending`].
/// - `ASC NULLS FIRST` publishes `ts IS NULL OR ts < t`: not confirmed.
/// - `DESC NULLS LAST` publishes `ts > t`: [`TopKDirection::Descending`].
/// - `DESC NULLS FIRST`, the default `ORDER BY ts DESC`, publishes `ts IS
///   NULL OR ts > t`: [`TopKDirection::Descending`] only when `ts` is
///   non-nullable, as the logs schema declares it, so no row the scan
///   produces satisfies the null branch and `ts > t` bounds every row that
///   can still enter the heap.
pub(super) fn confirmed_direction(
    options: SortOptions,
    ts_nullable: bool,
) -> Option<TopKDirection> {
    match (options.descending, options.nulls_first) {
        (false, false) => Some(TopKDirection::Ascending),
        (false, true) => None,
        (true, false) => Some(TopKDirection::Descending),
        (true, true) => (!ts_nullable).then_some(TopKDirection::Descending),
    }
}

/// The `expression_id` of `sort`'s dynamic filter and its leading key's sort
/// options, when `sort` is a TopK.
fn topk_filter_options(sort: &SortExec) -> Option<(u64, SortOptions)> {
    sort.fetch()?;
    let options = sort.expr().first().options;
    let id = sort
        .dynamic_expressions_produced()
        .first()?
        .expression_id()?;
    Some((id, options))
}

/// Confirms or drops each [`LogsScanExec`]'s kept TopK filter (ADR-2677
/// decision 6) by matching it to the sort that publishes it.
///
/// A scan keeps the first pushed dynamic filter whose leading child is `ts`,
/// and the filter alone does not say whether its producer is a TopK, nor in
/// which direction. This rule collects the filter id and leading-key options
/// of every TopK, confirms a scan whose kept filter has one of those ids in
/// the direction [`confirmed_direction`] gives, and drops any other kept
/// filter, so a scan under `ORDER BY ts ASC NULLS FIRST LIMIT k` keeps the
/// visit order and prefetch it has without one. Appended after every rule that
/// installs a filter: DataFusion's post-optimization filter pushdown and
/// [`crate::late_materialization::TopKLateMaterialization`]. A session
/// without this rule confirms nothing, so every scan skips nothing.
#[derive(Debug, Default)]
pub(crate) struct ConfirmTopKThreshold;

/// The name [`ConfirmTopKThreshold`] reports as a physical optimizer rule.
const CONFIRM_TOPK_THRESHOLD_RULE: &str = "confirm_logs_topk_threshold";

impl PhysicalOptimizerRule for ConfirmTopKThreshold {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let mut producers = HashMap::new();
        plan.apply(|node| {
            if let Some((id, options)) = node
                .downcast_ref::<SortExec>()
                .and_then(topk_filter_options)
            {
                producers.insert(id, options);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        plan.transform_up(|node| {
            let Some(scan) = node.downcast_ref::<LogsScanExec>() else {
                return Ok(Transformed::no(node));
            };
            Ok(match scan.confirm_topk(&producers) {
                Some(confirmed) => Transformed::yes(Arc::new(confirmed) as Arc<dyn ExecutionPlan>),
                None => Transformed::no(node),
            })
        })
        .data()
    }

    fn name(&self) -> &str {
        CONFIRM_TOPK_THRESHOLD_RULE
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Skips the blocks at the front of `scan` that `bound` excludes
/// ([`TsBound::excludes`]), before any of their columns is decoded, and
/// returns how many.
///
/// Every candidate block is checked, not only up to the first one that
/// survives: block bounds are not ordered within a segment (several streams
/// interleave), so a later block can be skippable after an earlier one is
/// read. The caller checks again before each decode, so the threshold it
/// reads is the latest the TopK has published.
pub(super) fn skip_excluded_blocks(scan: &mut LogSegmentScan, bound: TsBound) -> usize {
    let mut skipped = 0;
    while let Some((min, max)) = scan.next_block_ts_bounds() {
        if !bound.excludes(min, max) || !scan.skip_next_block() {
            break;
        }
        skipped += 1;
    }
    skipped
}

/// The order a scan under a confirmed TopK in `direction` visits `segments`
/// in, as snapshot indices: ascending `min_event_ts_ns` for an ascending
/// TopK ([`visit_order`]), descending `max_event_ts_ns` for a descending one,
/// ties broken by snapshot index in both, so the heap fills from the rows
/// most likely to stay in it. A segment's maximum covers every row it holds,
/// a late-arriving row included.
pub(super) fn topk_visit_order(
    segments: &[SegmentRef],
    direction: Option<TopKDirection>,
) -> Vec<usize> {
    match direction {
        Some(TopKDirection::Descending) => {
            let mut order: Vec<usize> = (0..segments.len()).collect();
            order.sort_by_key(|&i| (std::cmp::Reverse(segments[i].max_event_ts_ns), i));
            order
        }
        Some(TopKDirection::Ascending) => visit_order(segments, true),
        None => visit_order(segments, false),
    }
}

/// The overlap depth of ADR-5173 decision 2: the greatest number of the
/// segments relevant to the window `ts_min..=ts_max`
/// ([`LogSegmentFetcher::ts_range_relevant`]) whose inclusive catalog spans
/// `[min_event_ts_ns, max_event_ts_ns]` contain one common `ts`. Two spans
/// that only touch, one ending at the `ts` the other starts at, share that
/// `ts`. A segment outside the window is not counted, and neither is one
/// whose span is inverted (`min > max`), which contains no `ts`. From the
/// catalog alone, with no I/O.
///
/// It is the most relevant spans any one bound `t` can lie inside. The
/// segment-span skip ([`TsBound::excludes`]) drops a span that lies wholly
/// above a ceiling `t` or wholly below a floor `t`, and keeps one that
/// contains `t`.
pub(super) fn overlap_depth(segments: &[SegmentRef], ts_min: i64, ts_max: i64) -> usize {
    // One event per span end. At equal `ts` a start sorts ahead of an end,
    // so a span that starts where another ends is counted with it.
    let mut ends: Vec<(i64, bool)> = Vec::new();
    for seg in segments {
        if seg.min_event_ts_ns <= seg.max_event_ts_ns
            && LogSegmentFetcher::ts_range_relevant(seg, ts_min, ts_max)
        {
            ends.push((seg.min_event_ts_ns, false));
            ends.push((seg.max_event_ts_ns, true));
        }
    }
    ends.sort_unstable();
    let (mut open, mut depth) = (0usize, 0usize);
    for (_, closes) in ends {
        if closes {
            open = open.saturating_sub(1);
        } else {
            open += 1;
            depth = depth.max(open);
        }
    }
    depth
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod topk_threshold_tests {
    //! ADR-2677 decision 6: which TopK filters bound `ts`, and which stored
    //! bounds a block or segment may be skipped on.

    use super::*;
    use datafusion::physical_expr::expressions::{is_null, lit};

    const T: i64 = 1_700_000_000_000_000_000;

    fn col(name: &str, index: usize) -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new(name, index))
    }

    fn ts_lit(t: i64) -> Arc<dyn PhysicalExpr> {
        lit(ScalarValue::TimestampNanosecond(Some(t), None))
    }

    fn bin(
        l: Arc<dyn PhysicalExpr>,
        op: Operator,
        r: Arc<dyn PhysicalExpr>,
    ) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(l, op, r))
    }

    fn ts_is_null() -> Arc<dyn PhysicalExpr> {
        is_null(col("ts", 0)).expect("is_null")
    }

    #[test]
    fn ts_ceiling_reads_the_topk_filter_shapes() {
        let ts = || col("ts", 0);
        assert_eq!(ts_ceiling(lit(true).as_ref()), None, "an unfilled heap");
        for op in [Operator::Lt, Operator::LtEq, Operator::Eq] {
            assert_eq!(ts_ceiling(bin(ts(), op, ts_lit(T)).as_ref()), Some(T));
        }
        // `ts < t OR (ts = t AND body < b)`: the two-key filter.
        let tie = bin(
            bin(ts(), Operator::Eq, ts_lit(T)),
            Operator::And,
            bin(col("body", 1), Operator::Lt, lit("m")),
        );
        let two_key = bin(bin(ts(), Operator::Lt, ts_lit(T)), Operator::Or, tie);
        assert_eq!(ts_ceiling(two_key.as_ref()), Some(T));
        let both = bin(
            bin(ts(), Operator::Lt, ts_lit(T + 5)),
            Operator::And,
            bin(ts(), Operator::Lt, ts_lit(T)),
        );
        assert_eq!(ts_ceiling(both.as_ref()), Some(T), "the tighter side");
        let either = bin(
            bin(ts(), Operator::Lt, ts_lit(T + 5)),
            Operator::Or,
            bin(ts(), Operator::Lt, ts_lit(T)),
        );
        assert_eq!(ts_ceiling(either.as_ref()), Some(T + 5), "the looser side");
    }

    #[test]
    fn ts_ceiling_refuses_what_does_not_bound_ts_from_above() {
        let open_or = bin(
            bin(col("ts", 0), Operator::Lt, ts_lit(T)),
            Operator::Or,
            bin(col("body", 1), Operator::Lt, lit("m")),
        );
        for expr in [
            bin(col("ts", 0), Operator::Gt, ts_lit(T)),
            bin(col("ts", 0), Operator::GtEq, ts_lit(T)),
            bin(col("observed_ts", 1), Operator::Lt, ts_lit(T)),
            bin(col("ts", 0), Operator::Lt, lit(5i64)),
            bin(
                lit(ScalarValue::TimestampNanosecond(None, None)),
                Operator::Gt,
                col("ts", 0),
            ),
            bin(
                col("ts", 0),
                Operator::Lt,
                lit(ScalarValue::TimestampNanosecond(None, None)),
            ),
            // The ascending nulls-first shape stays unread.
            bin(
                ts_is_null(),
                Operator::Or,
                bin(col("ts", 0), Operator::Lt, ts_lit(T)),
            ),
            open_or,
        ] {
            assert_eq!(ts_ceiling(expr.as_ref()), None, "{expr}");
        }
    }

    #[test]
    fn ts_floor_reads_the_descending_topk_filter_shapes() {
        let ts = || col("ts", 0);
        assert_eq!(ts_floor(lit(true).as_ref()), None, "an unfilled heap");
        for op in [Operator::Gt, Operator::GtEq, Operator::Eq] {
            assert_eq!(ts_floor(bin(ts(), op, ts_lit(T)).as_ref()), Some(T));
        }
        // `ts > t OR (ts = t AND body < b)`: the two-key filter.
        let tie = || {
            bin(
                bin(ts(), Operator::Eq, ts_lit(T)),
                Operator::And,
                bin(col("body", 1), Operator::Lt, lit("m")),
            )
        };
        let two_key = bin(bin(ts(), Operator::Gt, ts_lit(T)), Operator::Or, tie());
        assert_eq!(ts_floor(two_key.as_ref()), Some(T));
        // `DESC NULLS FIRST`: `ts IS NULL OR ts > t`, with the null branch on
        // either side, alone and under a second key.
        let nulls_first = bin(
            ts_is_null(),
            Operator::Or,
            bin(ts(), Operator::Gt, ts_lit(T)),
        );
        assert_eq!(ts_floor(nulls_first.as_ref()), Some(T));
        let flipped = bin(
            bin(ts(), Operator::Gt, ts_lit(T)),
            Operator::Or,
            ts_is_null(),
        );
        assert_eq!(ts_floor(flipped.as_ref()), Some(T));
        let nulls_first_two_key = bin(nulls_first, Operator::Or, tie());
        assert_eq!(ts_floor(nulls_first_two_key.as_ref()), Some(T));
        let both = bin(
            bin(ts(), Operator::Gt, ts_lit(T - 5)),
            Operator::And,
            bin(ts(), Operator::Gt, ts_lit(T)),
        );
        assert_eq!(ts_floor(both.as_ref()), Some(T), "the tighter side");
        let either = bin(
            bin(ts(), Operator::Gt, ts_lit(T - 5)),
            Operator::Or,
            bin(ts(), Operator::Gt, ts_lit(T)),
        );
        assert_eq!(ts_floor(either.as_ref()), Some(T - 5), "the looser side");
    }

    #[test]
    fn ts_floor_refuses_what_does_not_bound_ts_from_below() {
        let open_or = bin(
            bin(col("ts", 0), Operator::Gt, ts_lit(T)),
            Operator::Or,
            bin(col("body", 1), Operator::Lt, lit("m")),
        );
        for expr in [
            bin(col("ts", 0), Operator::Lt, ts_lit(T)),
            bin(col("ts", 0), Operator::LtEq, ts_lit(T)),
            bin(col("observed_ts", 1), Operator::Gt, ts_lit(T)),
            bin(col("ts", 0), Operator::Gt, lit(5i64)),
            bin(
                col("ts", 0),
                Operator::Gt,
                lit(ScalarValue::TimestampNanosecond(None, None)),
            ),
            // A null threshold under `NULLS LAST` publishes `ts IS NOT NULL`;
            // a lone `ts IS NULL` bounds nothing either.
            datafusion::physical_expr::expressions::is_not_null(col("ts", 0)).expect("is_not_null"),
            ts_is_null(),
            bin(
                is_null(col("body", 1)).expect("is_null"),
                Operator::Or,
                bin(col("ts", 0), Operator::Gt, ts_lit(T)),
            ),
            open_or,
        ] {
            assert_eq!(ts_floor(expr.as_ref()), None, "{expr}");
        }
    }

    #[test]
    fn excludes_is_strict_and_refuses_inverted_bounds() {
        let ceiling = TsBound::Ceiling(T);
        assert!(ceiling.excludes(T + 1, T + 9));
        assert!(!ceiling.excludes(T, T + 9), "a tie is read");
        assert!(!ceiling.excludes(T + 1, T), "inverted bounds prove nothing");
        assert!(!ceiling.excludes(0, 0), "an empty block reads min_ts 0");
        let floor = TsBound::Floor(T);
        assert!(floor.excludes(T - 9, T - 1));
        assert!(!floor.excludes(T - 9, T), "a tie is read");
        assert!(!floor.excludes(T + 1, T + 9));
        assert!(!floor.excludes(T, T - 1), "inverted bounds prove nothing");
        assert!(
            !floor.excludes(i64::MAX, i64::MIN),
            "inverted bounds at the extremes prove nothing"
        );
    }

    /// Which leading-key shapes confirm, and in which direction. A `DESC
    /// NULLS FIRST` key publishes `ts IS NULL OR ts > t`, which bounds the
    /// scan's rows only when `ts` cannot be null.
    #[test]
    fn confirmed_direction_bounds_only_the_shapes_the_filter_bounds() {
        let options = |descending, nulls_first| SortOptions {
            descending,
            nulls_first,
        };
        for nullable in [false, true] {
            assert_eq!(
                confirmed_direction(options(false, false), nullable),
                Some(TopKDirection::Ascending)
            );
            assert_eq!(confirmed_direction(options(false, true), nullable), None);
            assert_eq!(
                confirmed_direction(options(true, false), nullable),
                Some(TopKDirection::Descending)
            );
        }
        assert_eq!(
            confirmed_direction(options(true, true), false),
            Some(TopKDirection::Descending),
            "the null branch is dead over a non-nullable ts"
        );
        assert_eq!(
            confirmed_direction(options(true, true), true),
            None,
            "a nullable ts keeps `ts IS NULL` live, so the filter bounds nothing"
        );
        let ts = crate::logs_schema::logs_schema_with_declared(&[]);
        assert!(
            !ts.field_with_name(TS_COLUMN).expect("ts").is_nullable(),
            "the logs schema declares ts non-nullable"
        );
    }

    #[test]
    fn threshold_needs_a_leading_bare_ts_and_a_full_heap() {
        let keys = |lead: Arc<dyn PhysicalExpr>| vec![lead, col("body", 1)];
        for lead in [
            col("body", 1),
            col("observed_ts", 2),
            bin(col("ts", 0), Operator::Plus, ts_lit(1)),
        ] {
            let filter = Arc::new(DynamicFilterPhysicalExpr::new(keys(lead), lit(true)));
            assert!(TopKThreshold::from_filter(&filter).is_none());
        }
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            keys(col("ts", 0)),
            lit(true),
        ));
        let threshold = TopKThreshold::from_filter(&filter).expect("a leading ts key");
        assert_eq!(threshold.ceiling(), None, "no bound until the heap is full");
        filter
            .update(bin(col("ts", 0), Operator::Lt, ts_lit(T)))
            .expect("update");
        assert_eq!(threshold.ceiling(), Some(T));
        filter
            .update(bin(col("ts", 0), Operator::Lt, ts_lit(T - 3)))
            .expect("update");
        assert_eq!(threshold.ceiling(), Some(T - 3), "the latest bound is read");
    }

    /// The bound is read in the confirmed direction only: an unconfirmed
    /// threshold bounds nothing, and a descending one never reads a ceiling.
    #[test]
    fn bound_follows_the_confirmed_direction() {
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("ts", 0)],
            lit(true),
        ));
        let mut threshold = TopKThreshold::from_filter(&filter).expect("a leading ts key");
        filter
            .update(bin(col("ts", 0), Operator::Gt, ts_lit(T)))
            .expect("update");
        assert_eq!(topk_bound(Some(&threshold)), None, "unconfirmed");
        threshold.confirmed = Some(TopKDirection::Ascending);
        assert_eq!(topk_bound(Some(&threshold)), None, "`ts > t` is no ceiling");
        threshold.confirmed = Some(TopKDirection::Descending);
        assert_eq!(topk_bound(Some(&threshold)), Some(TsBound::Floor(T)));
        filter
            .update(bin(col("ts", 0), Operator::Lt, ts_lit(T)))
            .expect("update");
        assert_eq!(topk_bound(Some(&threshold)), None, "`ts < t` is no floor");
        threshold.confirmed = Some(TopKDirection::Ascending);
        assert_eq!(topk_bound(Some(&threshold)), Some(TsBound::Ceiling(T)));
    }

    fn seg(min: i64, max: i64) -> SegmentRef {
        SegmentRef {
            data_object_key: format!("k{min}-{max}"),
            object_size: 1,
            min_event_ts_ns: min,
            max_event_ts_ns: max,
            ingest_hour_bucket: 0,
            sample_count: 1,
            series_count: 1,
            shard: 0,
            content_hash: [0u8; 32],
            writer_id: uuid::Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 0,
            level: ravel_catalog::SegmentLevel::L0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            declared_column_stats: Default::default(),
        }
    }

    #[test]
    fn topk_visit_order_follows_the_direction() {
        // Minima and maxima disagree: index 1 starts first, index 2 ends last.
        let segments = [seg(5, 13), seg(0, 3), seg(13, 16), seg(4, 16)];
        assert_eq!(topk_visit_order(&segments, None), [0, 1, 2, 3]);
        assert_eq!(
            topk_visit_order(&segments, Some(TopKDirection::Ascending)),
            [1, 3, 0, 2]
        );
        assert_eq!(
            topk_visit_order(&segments, Some(TopKDirection::Descending)),
            [2, 3, 0, 1],
            "largest maximum first, ties by snapshot index"
        );
    }

    /// The most spans any one `ts` in `lo..=hi` lies in, counted one `ts` at
    /// a time over the segments relevant to `ts_min..=ts_max`.
    fn depth_by_instant(segments: &[SegmentRef], ts_min: i64, ts_max: i64) -> usize {
        let (lo, hi) = (-2i64, 40i64);
        (lo..=hi)
            .map(|t| {
                segments
                    .iter()
                    .filter(|s| s.min_event_ts_ns <= ts_max && ts_min <= s.max_event_ts_ns)
                    .filter(|s| s.min_event_ts_ns <= t && t <= s.max_event_ts_ns)
                    .count()
            })
            .max()
            .unwrap_or(0)
    }

    #[test]
    fn overlap_depth_counts_the_relevant_spans_that_share_an_instant() {
        let all = (i64::MIN, i64::MAX);
        let depth = |segments: &[SegmentRef], (lo, hi): (i64, i64)| overlap_depth(segments, lo, hi);
        assert_eq!(depth(&[], all), 0, "no segment");
        assert_eq!(depth(&[seg(3, 3)], all), 1, "one instant is a span");
        assert_eq!(
            depth(&[seg(0, 4), seg(5, 9), seg(10, 14)], all),
            1,
            "disjoint spans"
        );
        assert_eq!(
            depth(&[seg(0, 5), seg(5, 9)], all),
            2,
            "spans that touch share the instant they touch at"
        );
        // Three of the four hold 6; no instant is in all four.
        let nested = [seg(0, 10), seg(2, 6), seg(6, 8), seg(9, 12)];
        assert_eq!(depth(&nested, all), 3);
        // The chain overlaps pairwise and never three at once.
        let chain = [seg(0, 4), seg(3, 7), seg(6, 10), seg(9, 13)];
        assert_eq!(depth(&chain, all), 2);
        // An inverted span contains no instant, wherever it lies.
        assert_eq!(depth(&[seg(0, 9), seg(7, 2), seg(1, 3)], all), 2);
        assert_eq!(depth(&[seg(7, 2)], all), 0);

        // Only segments relevant to the window count: five spans share 22,
        // all of them outside a window that ends at 19.
        let mut windowed = vec![seg(0, 4), seg(5, 9), seg(10, 19)];
        windowed.extend((0..5).map(|i| seg(20 + i, 30)));
        assert_eq!(depth(&windowed, all), 5);
        assert_eq!(depth(&windowed, (0, 19)), 1);
        assert_eq!(
            depth(&windowed, (0, 20)),
            1,
            "the one span the window's end touches is relevant and overlaps none of the others \
             that are"
        );
        assert_eq!(depth(&windowed, (0, 22)), 3);
        // A span the window cuts is relevant; the third span is outside the
        // window.
        assert_eq!(depth(&[seg(0, 9), seg(3, 9), seg(8, 9)], (0, 3)), 2);

        for (segments, window) in [
            (&nested[..], all),
            (&chain[..], all),
            (&windowed[..], (0, 19)),
            (&windowed[..], (0, 22)),
            (&windowed[..], (21, 40)),
            (&windowed[..], (-2, 40)),
        ] {
            assert_eq!(
                depth(segments, window),
                depth_by_instant(segments, window.0, window.1),
                "{window:?}"
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    //! Issue #5067 (ADR-5060 decision 2): `ORDER BY ts DESC LIMIT k` over
    //! `logs` skips every block and segment whose stored maximum `ts` is
    //! strictly below the TopK's floor, visits segments and row groups newest
    //! first, and returns exactly the rows the unpruned scan returns.
    //!
    //! Every comparison runs one statement twice through a real
    //! [`crate::build_session`] over a `MemoryStore`, differing in one bit:
    //! DataFusion's `enable_topk_dynamic_filter_pushdown`. Off, the TopK never
    //! hands its filter down and the scan reads every block; that run is the
    //! oracle. Blocks hold four records and the session's `batch_size` is four,
    //! so the TopK sees each block as it is decoded.
    //!
    //! The logs `ts` column is non-nullable (`logs_schema.rs`, `Field::new("ts",
    //! ..., false)`) and a stored record's `ts_ns` is an `i64`, so no fixture
    //! can hold a NULL `ts`.

    use super::*;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::physical_plan::{collect, displayable};
    use datafusion::prelude::SessionContext;
    use ravel_catalog::SegmentLevel;
    use ravel_logseg::writer::ObjectIdentity;
    use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{ObjectStoreBackend, PutOptions};
    use ravel_query::{LogSegmentFetcher, PhaseAccounting};
    use ravel_types::TenantHash;
    use ravel_types::accounting::QueryAccounting;

    const TENANT: [u8; 16] = [7u8; 16];
    const TS_BASE: i64 = 1_700_000_000_000_000_000;
    const RECORDS_PER_BLOCK: usize = 4;

    fn record(stream: usize, offset: i64, body: &str) -> LogRecord {
        let resource = vec![(
            "service.name".to_string(),
            AttrValue::Str(format!("svc{stream}")),
        )];
        LogRecord {
            stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
            stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
            ts_ns: TS_BASE + offset,
            observed_ts_ns: TS_BASE + offset,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: body.to_string(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: vec![(
                "service.name".to_string(),
                AttrValue::Str(format!("svc{stream}")),
            )],
        }
    }

    async fn write_segment(
        store: &dyn ObjectStoreBackend,
        seq: usize,
        recs: &[LogRecord],
        group_blocks: Option<usize>,
    ) -> SegmentRef {
        let mut cfg = RlogConfig {
            block_target_records: RECORDS_PER_BLOCK,
            ..RlogConfig::default()
        };
        if let Some(blocks) = group_blocks {
            cfg.group_target_blocks = blocks;
        }
        let identity = ObjectIdentity {
            tenant_hash: TENANT,
            shard: 0,
            writer_id: [3u8; 16],
            writer_epoch: 1,
            writer_seq: seq as u64 + 1,
        };
        let mut w = RlogWriter::new(cfg, identity);
        for r in recs {
            w.push(r.clone()).expect("push");
        }
        let bytes = w.finish().expect("finish");
        let key = format!("logs/seg{seq}.rlog");
        let mut seg = SegmentRef {
            data_object_key: key.clone(),
            object_size: bytes.len() as u64,
            min_event_ts_ns: recs.iter().map(|r| r.ts_ns).min().unwrap(),
            max_event_ts_ns: recs.iter().map(|r| r.ts_ns).max().unwrap(),
            ingest_hour_bucket: 0,
            sample_count: recs.len() as u64,
            series_count: 1,
            shard: 0,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            writer_id: uuid::Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: seq as u64 + 1,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            declared_column_stats: Default::default(),
        };
        seg.series_count = recs
            .iter()
            .map(|r| r.stream_id)
            .collect::<std::collections::BTreeSet<_>>()
            .len() as u64;
        store
            .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put");
        seg
    }

    /// The route a run's scan takes.
    #[derive(Clone, Copy, Debug)]
    enum Route {
        /// The predicate-free whole-segment fast path: segments dealt in
        /// visit order and opened whole.
        Fast,
        /// The planned path with no read cache (a block predicate keeps the
        /// scan off the fast path): one unit per segment in visit order.
        Planned,
        /// The planned path with a read cache: row groups of one block each,
        /// published in the global row-group order, on one partition.
        Striped,
        /// [`Route::Striped`] over two partitions, which take units
        /// concurrently, so which blocks a threshold reaches in time varies
        /// from run to run: compared on rows only.
        StripedPair,
    }

    impl Route {
        /// The routes whose skip figures are deterministic.
        const EXACT: [Route; 3] = [Route::Fast, Route::Planned, Route::Striped];
        const ALL: [Route; 4] = [
            Route::Fast,
            Route::Planned,
            Route::Striped,
            Route::StripedPair,
        ];

        /// The `WHERE` clause the route needs: a content predicate every
        /// fixture record passes keeps the scan off the fast path.
        fn predicate(self) -> &'static str {
            match self {
                Route::Fast => "",
                Route::Planned | Route::Striped | Route::StripedPair => {
                    "WHERE has_word(severity_text, 'INFO') "
                }
            }
        }
        fn partitions(self) -> usize {
            match self {
                Route::StripedPair => 2,
                Route::Fast | Route::Planned | Route::Striped => 1,
            }
        }
        fn group_blocks(self) -> Option<usize> {
            match self {
                Route::Striped | Route::StripedPair => Some(1),
                Route::Fast | Route::Planned => None,
            }
        }
    }

    struct Run {
        rows: String,
        explain: String,
        blocks_scanned: usize,
        blocks_skipped: usize,
        segments_skipped: usize,
    }

    fn metric(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
        let mut out = 0;
        if plan.name() == "LogsScanExec"
            && let Some(set) = plan.metrics()
        {
            out += set
                .iter()
                .filter(|m| m.value().name() == name)
                .map(|m| m.value().as_usize())
                .sum::<usize>();
        }
        for child in plan.children() {
            out += metric(child, name);
        }
        out
    }

    fn session(
        provider: crate::LogsTableProvider,
        partitions: usize,
        skip: bool,
    ) -> SessionContext {
        let mut config = crate::SqlConfig::default();
        config.engine.fetch_concurrency = partitions;
        let tenant = crate::TenantMemoryAccountant::new(1 << 30);
        let pool = Arc::new(crate::TenantDelegatingPool::new(
            1 << 30,
            tenant,
            crate::CeilingBreach::new(),
            QueryAccounting::new(),
        ));
        let ctx = crate::build_session(
            &config,
            pool,
            crate::SessionTable::Logs(Arc::new(provider)),
            false,
            crate::SpillDecision::Disabled,
            &crate::SessionPrincipal::without_capabilities(TenantHash([0u8; 16])),
        )
        .expect("session builds");
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            let options = state.config_mut().options_mut();
            options.optimizer.enable_topk_dynamic_filter_pushdown = skip;
            options.execution.batch_size =
                datafusion::common::config::ConfigNonZeroUsize::try_new(RECORDS_PER_BLOCK)
                    .expect("nonzero");
        }
        ctx
    }

    /// Runs `sql` (with `{where}` replaced by the route's predicate) over
    /// `segments`, written in snapshot order.
    async fn run(segments: &[Vec<LogRecord>], sql: &str, route: Route, skip: bool) -> Run {
        let store = Arc::new(MemoryStore::new());
        let mut refs = Vec::new();
        for (seq, recs) in segments.iter().enumerate() {
            refs.push(write_segment(store.as_ref(), seq, recs, route.group_blocks()).await);
        }
        let snapshot = ravel_catalog::Snapshot {
            segments: refs,
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let mut fetcher = LogSegmentFetcher::new(Arc::clone(&store) as Arc<dyn ObjectStoreBackend>)
            .with_block_range_threshold(0);
        if matches!(route, Route::Striped | Route::StripedPair) {
            let bytes = 64 << 20;
            fetcher = fetcher.with_cache(Arc::new(ravel_cache::Cache::new(
                ravel_cache::CacheLimits::new(bytes, 16_384, bytes),
            )));
        }
        let accounting = QueryAccounting::new();
        let provider = crate::LogsTableProvider::new(
            snapshot,
            TenantHash(TENANT),
            fetcher,
            PhaseAccounting::pooled_over(&accounting),
        )
        .with_declared_columns(vec![crate::DeclaredColumn::new(
            "service.name",
            crate::DeclaredType::Str,
        )]);
        let ctx = session(provider, route.partitions(), skip);
        let sql = sql.replace("{where}", route.predicate());
        let plan = ctx
            .sql(&sql)
            .await
            .expect("statement plans")
            .create_physical_plan()
            .await
            .expect("physical plan");
        let batches = collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .expect("statement runs");
        Run {
            rows: pretty_format_batches(&batches).expect("render").to_string(),
            explain: displayable(plan.as_ref()).indent(false).to_string(),
            blocks_scanned: metric(&plan, "blocks_scanned"),
            blocks_skipped: metric(&plan, "blocks_skipped_by_threshold"),
            segments_skipped: metric(&plan, "segments_skipped_by_threshold"),
        }
    }

    /// Runs `sql` unpruned and pruned, asserts the rows are identical, and
    /// returns the pruned run.
    async fn same_rows(segments: &[Vec<LogRecord>], sql: &str, route: Route) -> Run {
        let oracle = run(segments, sql, route, false).await;
        assert_eq!(
            (oracle.blocks_skipped, oracle.segments_skipped),
            (0, 0),
            "{route:?}: the unpruned run skips nothing"
        );
        let pruned = run(segments, sql, route, true).await;
        assert_eq!(
            pruned.rows, oracle.rows,
            "{route:?}: the pruned scan must return exactly the unpruned rows for {sql}"
        );
        pruned
    }

    fn assert_bodies_in_order(rows: &str, expected: &[&str]) {
        let mut at = 0;
        for body in expected {
            let found = rows[at..]
                .find(&format!("| {body} "))
                .unwrap_or_else(|| panic!("{body} missing or out of order in\n{rows}"));
            at += found + body.len();
        }
    }

    /// Three single-stream segments, in snapshot order:
    ///
    /// - seg0: `ts` offsets 0, 1, 2, 3, one block, maximum 3.
    /// - seg1: 5, 6, 7, 8 | 10, 11, 12, 13 (`tie-a`), maximum 13.
    /// - seg2: 13 (`tie-z`), 14, 15, 16, one block, maximum 16.
    ///
    /// Snapshot order and ascending minimum both visit seg0 first.
    fn tied_segments() -> Vec<Vec<LogRecord>> {
        let seg0 = (0..4).map(|o| record(0, o, &format!("c{o}"))).collect();
        let mut seg1: Vec<LogRecord> = [5, 6, 7, 8, 10, 11, 12]
            .into_iter()
            .map(|o| record(0, o, &format!("a{o}")))
            .collect();
        seg1.push(record(0, 13, "tie-a"));
        let mut seg2 = vec![record(0, 13, "tie-z")];
        seg2.extend((14..17).map(|o| record(0, o, &format!("b{o}"))));
        vec![seg0, seg1, seg2]
    }

    /// The acceptance test of #5067. `ORDER BY ts DESC, body LIMIT 4` visits
    /// seg2 first (largest maximum): its one block fills the heap with 16, 15,
    /// 14 and 13 `tie-z`, so the floor is 13. seg1's first block (maximum 8)
    /// is below it and skipped; its second block's maximum equals the floor
    /// and is read, and its `tie-a` beats `tie-z` on `body`. seg0 (maximum 3)
    /// is never opened. So on the two segment-granular routes: one block
    /// skipped, one segment skipped, two blocks decoded, and the rows of the
    /// unpruned scan. On the striped route each block is its own row group
    /// and its own unit, so seg1's two units are ordered apart, by maximum,
    /// 13 before 8, and the unit of maximum 8 is excluded on its own pair
    /// when it is taken (ADR-5173 decision 2): no block is skipped after a
    /// fetch, and two units are not opened, that one and seg0's.
    ///
    /// A floor that also skipped a block whose maximum equals it would drop
    /// `tie-a`; visiting in snapshot or ascending-minimum order would fill the
    /// heap from seg0 and skip nothing.
    #[tokio::test]
    async fn descending_topk_skips_blocks_with_ties_equal_to_unpruned() {
        let segments = tied_segments();
        for route in Route::EXACT {
            let sql = "SELECT ts, body FROM logs {where}ORDER BY ts DESC, body LIMIT 4";
            let run = same_rows(&segments, sql, route).await;
            assert_bodies_in_order(&run.rows, &["b16", "b15", "b14", "tie-a"]);
            assert!(!run.rows.contains("tie-z"), "{route:?}: {}", run.rows);
            let expected = match route {
                Route::Striped => (0, 2, 2),
                _ => (1, 1, 2),
            };
            assert_eq!(
                (run.blocks_skipped, run.segments_skipped, run.blocks_scanned),
                expected,
                "{route:?}: blocks skipped, segments skipped, blocks decoded\n{}",
                run.explain
            );
            assert!(
                run.explain.contains("topk_threshold=ts DESC"),
                "{route:?}: the explain names the direction\n{}",
                run.explain
            );
        }
    }

    /// Under a descending TopK on the cached/striped route each row group is
    /// its own unit, published newest first, so the floor rises inside the
    /// newest segment. One segment of five one-block row groups with `ts`
    /// offsets 0..20 (block `b` holds `4b..4b+3`): `ORDER BY ts DESC LIMIT 4`
    /// decodes block 4, whose rows fill the heap with floor 16, and does not
    /// open the units of blocks 3, 2, 1 and 0 (maxima 15, 11, 7, 3): each is
    /// excluded on its own pair when it is taken (ADR-5173 decision 2), so
    /// no block is left to skip after a fetch.
    ///
    /// Fails against a run that merges the segment's groups and reads them
    /// in ascending block order, and against publishing the groups oldest
    /// first: either fills the heap from block 0 with floor 0, which every
    /// later block's maximum exceeds, so nothing is skipped.
    #[tokio::test]
    async fn descending_topk_floor_rises_inside_the_newest_segment() {
        let segments = vec![(0..20).map(|o| record(0, o, &format!("r{o}"))).collect()];
        let sql = "SELECT ts, body FROM logs {where}ORDER BY ts DESC LIMIT 4";
        let run = same_rows(&segments, sql, Route::Striped).await;
        assert_bodies_in_order(&run.rows, &["r19", "r18", "r17", "r16"]);
        assert_eq!(
            (run.blocks_skipped, run.segments_skipped, run.blocks_scanned),
            (0, 4, 1),
            "blocks skipped after a fetch, units never opened and blocks decoded \
             inside the newest segment\n{}",
            run.explain
        );
        assert!(
            run.explain.contains("topk_threshold=ts DESC"),
            "{}",
            run.explain
        );
    }

    /// `ORDER BY ts DESC` defaults to `NULLS FIRST`, whose filter is `ts IS
    /// NULL OR ts > t`; over the non-nullable logs `ts` the null branch is
    /// dead, so that shape and `NULLS LAST` confirm alike and skip the same
    /// blocks. `ASC NULLS FIRST` stays unconfirmed and skips nothing.
    #[tokio::test]
    async fn descending_nulls_first_is_confirmed_over_the_non_nullable_ts() {
        let segments = tied_segments();
        for nulls in ["", " NULLS FIRST", " NULLS LAST"] {
            let sql = format!("SELECT ts, body FROM logs ORDER BY ts DESC{nulls}, body LIMIT 4");
            let run = same_rows(&segments, &sql, Route::Fast).await;
            assert_bodies_in_order(&run.rows, &["b16", "b15", "b14", "tie-a"]);
            assert_eq!(
                (run.blocks_skipped, run.segments_skipped, run.blocks_scanned),
                (1, 1, 2),
                "{sql}"
            );
            assert!(run.explain.contains("topk_threshold=ts DESC"), "{sql}");
        }
        let sql = "SELECT ts, body FROM logs ORDER BY ts ASC NULLS FIRST, body LIMIT 4";
        let run = same_rows(&segments, sql, Route::Fast).await;
        assert_eq!(
            (run.blocks_skipped, run.segments_skipped, run.blocks_scanned),
            (0, 0, 4),
            "{sql}"
        );
        assert!(!run.explain.contains("topk_threshold"), "{}", run.explain);
    }

    /// The searchbench Q73 shape: a service equality, a `ts` window, four
    /// projected columns and `ORDER BY ts DESC LIMIT k`, with the TopK's
    /// default `NULLS FIRST`. The window holds every fixture row, so the skip
    /// is the acceptance fixture's; with `ts` the only key, the fourth row is
    /// either row at offset 13.
    #[tokio::test]
    async fn q73_shape_confirms_descending_and_skips() {
        let segments = tied_segments();
        let sql = "SELECT ts, \"service.name\", severity_text, body FROM logs \
                   WHERE \"service.name\" = 'svc0' \
                   AND ts BETWEEN TIMESTAMP '2023-11-14 22:13:20' AND TIMESTAMP '2023-11-14 22:13:21' \
                   ORDER BY ts DESC LIMIT 4";
        let run = same_rows(&segments, sql, Route::Fast).await;
        assert_bodies_in_order(&run.rows, &["b16", "b15", "b14"]);
        assert!(run.rows.contains("22:13:20.000000013 |"), "{}", run.rows);
        assert!(
            run.explain.contains("topk_threshold=ts DESC"),
            "{}",
            run.explain
        );
        assert_eq!(
            (run.blocks_skipped, run.segments_skipped, run.blocks_scanned),
            (1, 1, 2),
            "{}",
            run.explain
        );
    }

    /// Three segments of two streams, six records per stream, `ts` offset
    /// `3s + i / 2 + j` for segment `s`, stream `j`, record `i`: every offset
    /// is shared by at least two rows, often across blocks and segments, and
    /// every body is unique, so a `body` key orders every tie.
    fn differential_segments() -> Vec<Vec<LogRecord>> {
        (0..3i64)
            .map(|s| {
                (0..2usize)
                    .flat_map(|j| {
                        (0..6i64).map(move |i| {
                            record(j, 3 * s + i / 2 + j as i64, &format!("s{s}j{j}i{i}"))
                        })
                    })
                    .collect()
            })
            .collect()
    }

    /// Differential against the unpruned path, ascending and descending, on
    /// every route: `ts` alone (only `ts` is selected, since a tie cut at `k`
    /// may keep either row), `ts` then `body` in both directions, at `k` = 1,
    /// `k` = the size of the leading tie group, and `k` above the row count.
    /// NULL `ts` cannot be stored (see the module doc).
    #[tokio::test]
    async fn differential_against_the_unpruned_path() {
        let segments = differential_segments();
        let offsets: Vec<i64> = segments
            .iter()
            .flatten()
            .map(|r| r.ts_ns - TS_BASE)
            .collect();
        let total = offsets.len();
        let tie = |extreme: i64| offsets.iter().filter(|&&o| o == extreme).count();
        let (min, max) = (
            *offsets.iter().min().unwrap(),
            *offsets.iter().max().unwrap(),
        );
        let mut skipped = HashMap::new();
        for (dir, tie_size) in [("ASC", tie(min)), ("DESC", tie(max))] {
            assert!(tie_size >= 2, "{dir}: the leading group ties");
            for route in Route::ALL {
                for k in [1, tie_size, total + 1] {
                    for (select, keys) in [
                        ("ts", format!("ts {dir}")),
                        ("ts, body", format!("ts {dir}, body")),
                        ("ts, body", format!("ts {dir}, body DESC")),
                    ] {
                        let sql =
                            format!("SELECT {select} FROM logs {{where}}ORDER BY {keys} LIMIT {k}");
                        let run = same_rows(&segments, &sql, route).await;
                        let rows = run.rows.lines().filter(|l| l.contains("2023-")).count();
                        assert_eq!(rows, k.min(total), "{route:?}: {sql}");
                        if k > total {
                            assert_eq!(
                                (run.blocks_skipped, run.segments_skipped),
                                (0, 0),
                                "{route:?}: a heap never full skips nothing: {sql}"
                            );
                        }
                        *skipped.entry(dir).or_insert(0) +=
                            run.blocks_skipped + run.segments_skipped;
                    }
                }
            }
        }
        assert!(skipped["ASC"] > 0, "the ascending skip fired: {skipped:?}");
        assert!(
            skipped["DESC"] > 0,
            "the descending skip fired: {skipped:?}"
        );
    }
}
