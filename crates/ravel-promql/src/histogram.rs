//! Native (exponential) histogram value model and the Prometheus histogram
//! math the native-histogram function forms are built on (ADR-0017,
//! ADR-0021).
//!
//! [`FloatHistogram`] mirrors Prometheus' `histogram.FloatHistogram`: the
//! working value type every native-histogram PromQL operation reduces to.
//! Integer histograms are converted to this float form at the read boundary
//! (Prometheus does the same before evaluation), so the evaluator never sees
//! the `Int`/`Float` split that storage (`ravel_segment::HistogramCounts`)
//! keeps. Bucket counts are absolute (RW deltas are already resolved at
//! ingest), matching the segment model.
//!
//! ## Exactness status (read this before trusting the numbers)
//!
//! ADR-0021 requires mirroring Prometheus' float algorithms operation-for-
//! operation, verified by the differential gate. That gate now runs: native
//! histograms flow ingest -> storage -> query -> evaluator, and the
//! `histogram_native` corpus diffs 32 native-histogram cells against the
//! pinned Prometheus binary (its 33rd cell pins a deliberate divergence, a
//! refused matrix selector), with the `binop.txt` histogram cells covering
//! the binary operators on top. Algorithms without a corpus cell to cover them are
//! still structural ports of Prometheus' `model/histogram` and
//! `promql/quantile.go`/`functions.go` checked against hand-computed fixtures.
//! One known residue, to be resolved to an ADR-0025 allowlist entry or an
//! exact port:
//!
//! * `bucket_bound` computes `2^(idx * 2^-scale)` arithmetically. Prometheus
//!   uses hard-coded `exponentialBounds` tables for `scale > 0` for bit-exact
//!   bounds; the arithmetic form may differ by a ULP for fractional
//!   exponents. `scale <= 0` bounds are exact powers of two and match. No
//!   corpus cell renders a `scale > 0` histogram's bucket bounds: the only
//!   schema-1 samples (`diff_native_hist_schema`, samples 13 to 26) appear
//!   under `resets` and `histogram_count(rate(...))`, which reduce to floats.
//!
//! Differing zero-thresholds between two exponential operands of `add`/`sub`
//! ARE reconciled, matching Prometheus: [`FloatHistogram::combine`] widens the
//! narrower zero bucket to the larger threshold and folds the regular buckets
//! it swallows into the zero count (`reconcileZeroBuckets`), before merging the
//! remaining buckets. The corpus does not exercise it (the dataset's histogram
//! series carry a uniform zero bucket), so the port rests on hand-computed
//! fixtures.

use std::borrow::Cow;
use std::collections::BTreeMap;

/// Counter-reset provenance carried alongside a native histogram, mirroring
/// `ravel_segment::ResetHint` and Prometheus' `CounterResetHint`. Used by
/// [`FloatHistogram::detect_reset`] and set to [`ResetHint::Gauge`] on the
/// output of `rate`/`increase`/`delta` (Prometheus marks rate results as
/// gauge-typed).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResetHint {
    Unknown,
    Yes,
    No,
    Gauge,
}

/// A run of consecutive populated buckets on one side, mirroring
/// `ravel_segment::HistogramSpan` and Prometheus' `histogram.Span`. `offset`
/// is decoded exactly as Prometheus decodes it: a running bucket index starts
/// at 0, each span adds its `offset` to that index before emitting `length`
/// consecutive buckets, then advances one index per bucket. So the first
/// span's `offset` is the absolute index of its first bucket, and a later
/// span's `offset` is the gap since the previous span's end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub offset: i32,
    pub length: u32,
}

/// Prometheus' `histogram.FloatHistogram`, the working native-histogram value
/// for evaluation. Bucket vectors hold one absolute count per bucket declared
/// by the matching span list, in span order.
#[derive(Debug, Clone, PartialEq)]
pub struct FloatHistogram {
    pub counter_reset_hint: ResetHint,
    /// Prometheus `schema`. Base-2^(2^-scale) bucketing; `-53` selects custom
    /// boundaries carried in [`FloatHistogram::custom_values`].
    pub scale: i32,
    pub zero_threshold: f64,
    pub zero_count: f64,
    pub count: f64,
    pub sum: f64,
    pub positive_spans: Vec<Span>,
    pub negative_spans: Vec<Span>,
    pub positive_buckets: Vec<f64>,
    pub negative_buckets: Vec<f64>,
    /// Ascending custom boundaries, present iff `scale == -53` (NHCB).
    pub custom_values: Vec<f64>,
}

/// The `scale` sentinel Prometheus uses for custom-boundary (NHCB)
/// histograms.
pub const CUSTOM_BUCKETS_SCALE: i32 = -53;

/// [`FloatHistogram::copy_to_scale`] was asked to convert between an
/// exponential schema and custom buckets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "cannot convert a histogram from scale {scale} to {target_scale}: \
     custom buckets and exponential buckets share no bounds"
)]
pub struct IncompatibleSchemaError {
    pub scale: i32,
    pub target_scale: i32,
}

/// One native-histogram sample within a matrix window: its event timestamp
/// and value. The unit the histogram `rate`/`increase`/`delta` reducers
/// consume, named to keep those function-pointer signatures readable
/// (clippy `type_complexity`).
pub(crate) type TimedHistogram = (i64, FloatHistogram);

/// One cumulative-order bucket produced by [`FloatHistogram::all_buckets`]:
/// the half-open interval `(lower, upper]` and its absolute observation
/// count. Ordered ascending by `upper` across the whole value (negative side
/// most-negative-first, then the zero bucket, then the positive side).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bucket {
    pub lower: f64,
    pub upper: f64,
    pub count: f64,
}

impl FloatHistogram {
    /// Whether this value uses custom bucket boundaries (`scale == -53`).
    pub fn uses_custom_buckets(&self) -> bool {
        self.scale == CUSTOM_BUCKETS_SCALE
    }

    /// Whether two custom-bucket histograms carry the same boundaries,
    /// Prometheus' `FloatBucketsMatch` over `CustomValues`. Only meaningful
    /// when both sides use custom buckets; a caller combining two histograms
    /// checks the schema family first (an exponential/custom mix is
    /// Prometheus' `ErrHistogramsIncompatibleSchema`) and then uses this to
    /// take the fast, index-aligned merge path when the bounds match. Differing
    /// custom bounds are NOT an error in v3.13.1: they are reconciled onto the
    /// intersection of the two boundary sets (see
    /// [`FloatHistogram::combine_custom_reconciled`]).
    pub fn custom_bounds_match(&self, other: &FloatHistogram) -> bool {
        float_buckets_match(&self.custom_values, &other.custom_values)
    }

    /// Prometheus' `adjustCounterReset`, reduced to the one bit of its result
    /// this crate consumes: whether the two operands of a histogram `+`/`-`
    /// carry conflicting counter-reset hints (one `CounterReset`, the other
    /// `NotCounterReset`). Prometheus also rewrites the receiver's hint and
    /// re-labels a `Sub` result as a gauge; both are elided here because
    /// nothing downstream of a binary operator reads `counter_reset_hint` (it
    /// is not part of the query response, and Ravel's subquery grid is
    /// float-only), so only the collision flag has an observable effect (the
    /// caller raises one warning for it).
    fn counter_reset_collision(&self, other: &FloatHistogram) -> bool {
        matches!(
            (self.counter_reset_hint, other.counter_reset_hint),
            (ResetHint::Yes, ResetHint::No) | (ResetHint::No, ResetHint::Yes)
        )
    }

    /// Multiply every population (buckets, zero, count) and the sum by
    /// `factor`, in place: Prometheus' `FloatHistogram.Mul`, used to apply
    /// rate's per-second / extrapolation factor and `avg`'s `1/n`. Order of
    /// operations mirrors Prometheus (zero, count, sum, then each bucket).
    pub fn mul(&mut self, factor: f64) {
        self.zero_count *= factor;
        self.count *= factor;
        self.sum *= factor;
        for b in &mut self.positive_buckets {
            *b *= factor;
        }
        for b in &mut self.negative_buckets {
            *b *= factor;
        }
    }

    /// Divide by `scalar` (Prometheus' `FloatHistogram.Div`): each population
    /// (zero, count, sum, and every bucket) is divided by `scalar` directly,
    /// field for field, exactly as Prometheus' `Div` does. This is NOT
    /// `mul(1/scalar)`: for a non-power-of-two divisor the two round
    /// differently, and only the direct division matches the pinned binary.
    ///
    /// `histogram / float` takes its divisor from query text, so zero and
    /// negative divisors are both reachable:
    ///
    /// * `scalar == 0` (either sign of zero, as in Go): count, sum and the
    ///   zero bucket become an infinity and both bucket vectors are cleared,
    ///   spans included. Verified against the pinned v3.13.1 binary, which
    ///   answers `diff_native_hist / 0` with the zero bucket alone at `+Inf`
    ///   and no positive buckets at all.
    /// * `scalar < 0`: every population is negated as the plain division
    ///   gives, with no other special case. The pinned binary's answer for
    ///   `diff_native_hist / -2` is the negated buckets; its rendering drops
    ///   the zero bucket there because a non-positive zero count is not
    ///   emitted at all (see [`FloatHistogram::all_buckets`]), not because
    ///   `div` treats it specially. Prometheus also re-labels such a result as
    ///   a gauge internally; `counter_reset_hint` is left alone here because
    ///   nothing downstream of a binary operator reads it (the hint is not
    ///   part of the query response and Ravel's subquery grid is float-only),
    ///   so there is no oracle for it.
    pub fn div(&mut self, scalar: f64) {
        self.zero_count /= scalar;
        self.count /= scalar;
        self.sum /= scalar;
        if scalar == 0.0 {
            self.positive_spans.clear();
            self.positive_buckets.clear();
            self.negative_spans.clear();
            self.negative_buckets.clear();
            return;
        }
        for b in &mut self.positive_buckets {
            *b /= scalar;
        }
        for b in &mut self.negative_buckets {
            *b /= scalar;
        }
    }

    /// Prometheus' `FloatHistogram.Equals`: *data* equality, not mathematical
    /// equality, so `count`/`sum`/`zero_count` and every bucket compare by bit
    /// pattern (`NaN`/`-0.0` are data-distinct), `scale`/`zero_threshold` by
    /// value, and the span layouts exactly. `counter_reset_hint` is
    /// deliberately not compared. Used by `changes` over native histograms,
    /// which counts a change whenever two adjacent samples are not `Equals`.
    pub fn equals(&self, other: &FloatHistogram) -> bool {
        if self.scale != other.scale
            || self.zero_threshold != other.zero_threshold
            || self.zero_count.to_bits() != other.zero_count.to_bits()
            || self.count.to_bits() != other.count.to_bits()
            || self.sum.to_bits() != other.sum.to_bits()
        {
            return false;
        }
        if self.uses_custom_buckets() != other.uses_custom_buckets() {
            return false;
        }
        if self.uses_custom_buckets()
            && !float_buckets_match(&self.custom_values, &other.custom_values)
        {
            return false;
        }
        self.positive_spans == other.positive_spans
            && self.negative_spans == other.negative_spans
            && float_buckets_match(&self.positive_buckets, &other.positive_buckets)
            && float_buckets_match(&self.negative_buckets, &other.negative_buckets)
    }

    /// `histogram_count`: the stored observation count.
    pub fn observation_count(&self) -> f64 {
        self.count
    }

    /// `histogram_sum`: the stored observation sum.
    pub fn observation_sum(&self) -> f64 {
        self.sum
    }

    /// Absolute bucket index -> count map for one side, decoding `spans`
    /// against `buckets` the way Prometheus decodes a span list.
    fn side_index_map(spans: &[Span], buckets: &[f64]) -> BTreeMap<i32, f64> {
        let mut map = BTreeMap::new();
        let mut bucket_pos = 0usize;
        let mut index = 0i32;
        for span in spans {
            index = index.saturating_add(span.offset);
            for _ in 0..span.length {
                if let Some(&count) = buckets.get(bucket_pos) {
                    map.insert(index, count);
                }
                bucket_pos += 1;
                index = index.saturating_add(1);
            }
        }
        map
    }

    fn positive_index_map(&self) -> BTreeMap<i32, f64> {
        Self::side_index_map(&self.positive_spans, &self.positive_buckets)
    }

    fn negative_index_map(&self) -> BTreeMap<i32, f64> {
        Self::side_index_map(&self.negative_spans, &self.negative_buckets)
    }

    /// The upper bound of positive bucket index `idx` (its lower bound is the
    /// upper bound of `idx - 1`). Prometheus' `getBound` for the exponential
    /// schemas; see the module doc's exactness note. For custom buckets the
    /// bound is the `idx`-th boundary (1-based, Prometheus' NHCB layout).
    fn bucket_bound(&self, idx: i32) -> f64 {
        if self.uses_custom_buckets() {
            // NHCB: bucket i (1-based) has upper bound custom_values[i-1];
            // the last bucket runs to +Inf.
            let i = idx as usize;
            if i == 0 {
                return f64::NEG_INFINITY;
            }
            return self
                .custom_values
                .get(i - 1)
                .copied()
                .unwrap_or(f64::INFINITY);
        }
        two_pow_scaled(idx, self.scale)
    }

    /// Every populated (and, on the interior, empty) bucket in cumulative
    /// ascending order, exactly the order Prometheus' `AllFloatBucketIterator`
    /// yields: negative buckets most-negative first, the zero bucket, then
    /// positive buckets. Empty buckets are omitted (callers skip zero-count
    /// buckets anyway); the zero bucket is emitted only when its count is
    /// strictly positive.
    pub fn all_buckets(&self) -> Vec<Bucket> {
        let mut out = Vec::new();

        // Negative side, most negative first: bucket index i covers
        // (-bound(i), -bound(i-1)]. Ascending value order is descending index.
        let neg = self.negative_index_map();
        for (&idx, &count) in neg.iter().rev() {
            out.push(Bucket {
                lower: -self.bucket_bound(idx),
                upper: -self.bucket_bound(idx - 1),
                count,
            });
        }

        // Zero bucket, emitted only for a strictly positive count, as
        // Prometheus' `allFloatBucketIterator` does. A zero count of exactly
        // zero has nothing to report; a negative one (reachable since `h - h`
        // and `h / <negative>` became query-expressible) is omitted too, which
        // is what the pinned binary answers for `diff_native_hist / -2`.
        if self.zero_count > 0.0 {
            out.push(Bucket {
                lower: -self.zero_threshold,
                upper: self.zero_threshold,
                count: self.zero_count,
            });
        }

        // Positive side, ascending index: bucket index i covers
        // (bound(i-1), bound(i)].
        let pos = self.positive_index_map();
        for (&idx, &count) in pos.iter() {
            out.push(Bucket {
                lower: self.bucket_bound(idx - 1),
                upper: self.bucket_bound(idx),
                count,
            });
        }

        out
    }

    /// Detect whether `self` is a counter reset relative to `prev`,
    /// Prometheus' `FloatHistogram.DetectReset`: an explicit hint decides when
    /// present, otherwise a shrink in count or zero-count, a schema increase,
    /// or a shrink in any per-bucket population is a reset. Used by the
    /// counter-reset compensation loop in [`histogram_rate`] and by
    /// `irate`/`resets`.
    ///
    /// The schema term is DIRECTIONAL, exactly as Prometheus is
    /// (`h.Schema > previous.Schema`), not a symmetric "the schemas differ":
    ///
    /// | `self.scale` vs `prev.scale` | reset from the schema term |
    /// |---|---|
    /// | increase (`self` finer) | yes, unconditionally |
    /// | equal | no |
    /// | decrease (`self` coarser) | no; the buckets are compared at `self.scale` |
    ///
    /// An increase is a reset whatever the bucket populations say, because a
    /// decrease can hide at the newly-visible finer resolution where no
    /// comparison against the coarser earlier value can see it. A decrease
    /// hides nothing: `prev` down-converts to `self.scale` exactly (Prometheus
    /// iterates `prev`'s buckets at `self`'s schema), so the per-bucket
    /// comparison runs on aligned bounds and a still-growing counter is not a
    /// reset.
    ///
    /// Custom buckets have no scale to compare, so the same
    /// not-comparable-at-all rule the exponential/custom mix takes applies to
    /// two custom-bucket values whose boundaries differ: report a reset rather
    /// than compare bucket `i` of one boundary set against bucket `i` of
    /// another ([`Self::custom_bounds_match`], issue #1851). Only `resets`
    /// reaches this today: [`histogram_rate`] and
    /// `functions::rate::instant_value_hist` drop a differing-bounds window
    /// before any reset detection runs.
    pub fn detect_reset(&self, prev: &FloatHistogram) -> bool {
        match self.counter_reset_hint {
            ResetHint::Gauge => false,
            ResetHint::Yes => true,
            ResetHint::No => false,
            ResetHint::Unknown => {
                if self.count < prev.count || self.zero_count < prev.zero_count {
                    return true;
                }
                // An exponential-schema value and a custom-buckets one are not
                // comparable in either direction: the custom-buckets sentinel
                // scale sits far outside the exponential range, so neither
                // side can be rescaled onto the other's bounds (issue #678).
                // Report a reset rather than rescale across the sentinel.
                if self.uses_custom_buckets() != prev.uses_custom_buckets() {
                    return true;
                }
                // Two custom-bucket values with different boundaries are not
                // comparable either: both carry the sentinel scale, so the
                // per-bucket comparison below would read bucket `i` of one
                // boundary set against bucket `i` of another (issue #1851).
                // Report a reset for the same reason as the case above.
                if self.uses_custom_buckets() && !self.custom_bounds_match(prev) {
                    return true;
                }
                if self.scale > prev.scale {
                    return true;
                }
                // Align `prev` down to `self`'s (equal or coarser) scale so the
                // per-bucket comparison reads the same bounds on both sides;
                // equal scales borrow it untouched. Comparing by absolute
                // bucket index then handles differing span layouts.
                let prev = if self.scale < prev.scale {
                    let Ok(aligned) = prev.copy_to_scale(self.scale) else {
                        return true;
                    };
                    Cow::Owned(aligned)
                } else {
                    Cow::Borrowed(prev)
                };
                bucket_shrank(&prev.positive_index_map(), &self.positive_index_map())
                    || bucket_shrank(&prev.negative_index_map(), &self.negative_index_map())
            }
        }
    }

    /// `self - other`, in place, for two exponential histograms sharing a
    /// schema, or two custom-bucket histograms sharing their boundaries
    /// (Prometheus' `FloatHistogram.Sub` for the aligned case). Differing zero
    /// thresholds between two exponential operands are reconciled first (see
    /// [`Self::combine`]). Rebuilds spans from the merged index maps; the
    /// resulting per-bucket values are the exact float differences
    /// (`self_count - other_count` per index), which is what every downstream
    /// value comparison reads. Returns whether the two operands carried
    /// conflicting counter-reset hints.
    pub fn sub_assign(&mut self, other: &FloatHistogram) -> bool {
        self.combine(other, -1.0)
    }

    /// `self + other`, in place (Prometheus' `FloatHistogram.Add`). Returns
    /// whether the two operands carried conflicting counter-reset hints.
    pub fn add_assign(&mut self, other: &FloatHistogram) -> bool {
        self.combine(other, 1.0)
    }

    /// The aligned merge behind [`Self::add_assign`]/[`Self::sub_assign`]:
    /// `self + sign*other` in place, for a pair the caller has already brought
    /// to a common schema (exponential) or verified shares custom boundaries.
    /// Returns the counter-reset collision flag.
    ///
    /// For exponential operands this first runs [`Self::reconcile_zero_buckets`]
    /// so a differing zero threshold widens to the larger of the two and the
    /// buckets it swallows fold into the zero count, then drops any merged
    /// bucket that now lies WHOLLY inside that threshold (Prometheus'
    /// `addBuckets` passes the zero threshold and excludes such buckets). A
    /// bucket that straddles the threshold is kept: only a reconcile snaps the
    /// threshold onto a bucket boundary, and it does not run when the two
    /// thresholds already match. Custom-bucket operands carry no zero bucket,
    /// so that step is skipped.
    fn combine(&mut self, other: &FloatHistogram, sign: f64) -> bool {
        let collision = self.counter_reset_collision(other);

        if self.uses_custom_buckets() {
            // NHCB carry no zero threshold, so there is nothing to reconcile and
            // no threshold to filter the merged buckets against. Prometheus'
            // custom-bucket Add/Sub merges only the positive side because its
            // `Histogram.Validate` rejects an NHCB carrying a zero count or
            // negative buckets; Ravel's ingest admits both, and `count`/`sum`
            // below take the whole of `other`, so every side merges here or the
            // other operand's counts would vanish from the buckets while still
            // showing in the total.
            self.zero_count += sign * other.zero_count;
            self.count += sign * other.count;
            self.sum += sign * other.sum;
            let pos = combine_side(
                &self.positive_index_map(),
                &other.positive_index_map(),
                sign,
            );
            let neg = combine_side(
                &self.negative_index_map(),
                &other.negative_index_map(),
                sign,
            );
            let (ps, pb) = rebuild_side(&pos);
            let (ns, nb) = rebuild_side(&neg);
            self.positive_spans = ps;
            self.positive_buckets = pb;
            self.negative_spans = ns;
            self.negative_buckets = nb;
            return collision;
        }

        let other_zero = self.reconcile_zero_buckets(other);
        self.zero_count += sign * other_zero;
        self.count += sign * other.count;
        self.sum += sign * other.sum;

        let threshold = self.zero_threshold;
        let pos = combine_side(
            &self.positive_index_map(),
            &other.positive_index_map(),
            sign,
        );
        let neg = combine_side(
            &self.negative_index_map(),
            &other.negative_index_map(),
            sign,
        );
        // A bucket lying wholly inside the (reconciled) zero threshold has
        // already been folded into the zero count on both sides; drop it from
        // the regular merge, matching Prometheus' `addBuckets`. The test is on
        // the bucket's OUTER edge, `bucket_bound(idx)`: a reconcile snaps the
        // threshold onto a bucket boundary, so there the outer test and the
        // inner one agree, but `reconcile_zero_buckets` returns early when the
        // two thresholds are already equal, and that threshold need not sit on
        // a boundary. An inner-edge test would then delete a bucket that merely
        // straddles the threshold, along with a count nothing folded anywhere.
        // A NaN threshold folds nothing either, so it drops nothing.
        let keep = |idx: i32| threshold.is_nan() || self.bucket_bound(idx) > threshold;
        let pos: BTreeMap<i32, f64> = pos.into_iter().filter(|&(idx, _)| keep(idx)).collect();
        let neg: BTreeMap<i32, f64> = neg.into_iter().filter(|&(idx, _)| keep(idx)).collect();
        let (ps, pb) = rebuild_side(&pos);
        let (ns, nb) = rebuild_side(&neg);
        self.positive_spans = ps;
        self.positive_buckets = pb;
        self.negative_spans = ns;
        self.negative_buckets = nb;
        collision
    }

    /// `self + sign*other` for two custom-bucket histograms whose boundaries
    /// differ, Prometheus' `addCustomBucketsWithMismatches`: both operands are
    /// re-bucketed onto the intersection of their two boundary sets (every
    /// source bucket folds into the intersected bucket whose upper bound is the
    /// first at or above the source bucket's own), then merged. The receiver
    /// takes the intersected boundaries and the merged buckets. Returns the
    /// counter-reset collision flag.
    ///
    /// Prometheus tracks Kahan compensation buckets alongside the counts; Ravel
    /// carries none, so this is the same fold with the sign applied to
    /// `other`'s contributions.
    pub fn combine_custom_reconciled(&mut self, other: &FloatHistogram, sign: f64) -> bool {
        let collision = self.counter_reset_collision(other);
        // Every side merges, for the reason `combine`'s equal-bounds branch
        // gives: `count` and `sum` take the whole of `other`, so the zero
        // count and the negative side (both admitted by Ravel's ingest even
        // though Prometheus rejects them on an NHCB) must fold in too, or the
        // totals disagree with the buckets.
        self.zero_count += sign * other.zero_count;
        self.count += sign * other.count;
        self.sum += sign * other.sum;

        let intersected = intersect_custom_bucket_bounds(&self.custom_values, &other.custom_values);
        let merged = add_custom_buckets_with_mismatches(
            &self.positive_index_map(),
            &self.custom_values,
            &other.positive_index_map(),
            &other.custom_values,
            sign,
            &intersected,
        );
        let merged_neg = add_custom_buckets_with_mismatches(
            &self.negative_index_map(),
            &self.custom_values,
            &other.negative_index_map(),
            &other.custom_values,
            sign,
            &intersected,
        );
        let (ps, pb) = rebuild_side(&merged);
        let (ns, nb) = rebuild_side(&merged_neg);
        self.positive_spans = ps;
        self.positive_buckets = pb;
        self.negative_spans = ns;
        self.negative_buckets = nb;
        self.custom_values = intersected;
        collision
    }

    /// Prometheus' `reconcileZeroBuckets`, in place on the receiver: widen the
    /// narrower of the two zero thresholds to match the larger, folding the
    /// regular buckets it now covers into the zero count. Only the receiver is
    /// mutated (its zero count, zero threshold, and trimmed buckets); the
    /// return value is `other`'s zero count re-derived at the reconciled
    /// threshold, which the caller adds with the operation's sign. A no-op fast
    /// path when the thresholds already match, so equal-threshold operands
    /// (every one the corpus carries) keep their exact prior behavior.
    fn reconcile_zero_buckets(&mut self, other: &FloatHistogram) -> f64 {
        // A NaN threshold reaches here from ingest: neither the remote-write nor
        // the OTLP normalizer validates the field and the segment writer
        // round-trips the raw bits. It compares unequal to everything including
        // itself, so the loop below would spin forever (its two `>` tests are
        // both false, so neither side ever moves) and hang the query thread.
        // Neither side can be widened onto a threshold that orders against
        // nothing, so leave both operands as they are.
        if self.zero_threshold.is_nan() || other.zero_threshold.is_nan() {
            return other.zero_count;
        }
        let mut other_zero_count = other.zero_count;
        let mut other_zero_threshold = other.zero_threshold;
        while other_zero_threshold != self.zero_threshold {
            if self.zero_threshold > other_zero_threshold {
                let (count, threshold) = other.zero_count_for_larger_threshold(self.zero_threshold);
                other_zero_count = count;
                other_zero_threshold = threshold;
            }
            if other_zero_threshold > self.zero_threshold {
                let (count, threshold) = self.zero_count_for_larger_threshold(other_zero_threshold);
                self.zero_count = count;
                self.zero_threshold = threshold;
                self.trim_buckets_in_zero_bucket();
            }
        }
        other_zero_count
    }

    /// Prometheus' `zeroCountForLargerThreshold`: the zero count this histogram
    /// would carry if its zero threshold were widened to `larger`, together
    /// with the threshold snapped outward to a bucket boundary so no regular
    /// bucket straddles it. Walks the positive then negative buckets outward
    /// from zero, folding every bucket fully inside the threshold into the
    /// count; a bucket the threshold cuts through pushes the threshold out to
    /// that bucket's far edge and the walk restarts, so the returned threshold
    /// always lands on a boundary at or beyond `larger`. Pure: `self` is not
    /// modified.
    fn zero_count_for_larger_threshold(&self, larger: f64) -> (f64, f64) {
        if larger <= self.zero_threshold {
            return (self.zero_count, self.zero_threshold);
        }
        let positive = self.positive_index_map();
        let negative = self.negative_index_map();
        let mut threshold = larger;
        loop {
            let mut count = self.zero_count;
            let mut restarted = false;
            // Positive side, ascending index = ascending bound = outward from
            // zero. Bucket `idx` spans (bound(idx-1), bound(idx)].
            for (&idx, &c) in &positive {
                let lower = self.bucket_bound(idx - 1);
                if lower >= threshold {
                    break;
                }
                count += c;
                let upper = self.bucket_bound(idx);
                if upper > threshold {
                    threshold = upper;
                    restarted = true;
                    break;
                }
            }
            if restarted {
                continue;
            }
            // Negative side, ascending index = ascending |inner edge| = outward
            // from zero. Bucket `idx` spans (-bound(idx), -bound(idx-1)].
            for (&idx, &c) in &negative {
                let inner = self.bucket_bound(idx - 1);
                if inner >= threshold {
                    break;
                }
                count += c;
                let outer = self.bucket_bound(idx);
                if outer > threshold {
                    threshold = outer;
                    restarted = true;
                    break;
                }
            }
            if restarted {
                continue;
            }
            return (count, threshold);
        }
    }

    /// Prometheus' `trimBucketsInZeroBucket`: drop every regular bucket now
    /// inside the (already widened) zero threshold from both sides. A bucket is
    /// inside when its inner edge, `bucket_bound(idx - 1)`, is below the
    /// threshold; the threshold sits on a boundary after
    /// [`Self::zero_count_for_larger_threshold`], so such a bucket lies wholly
    /// inside and its count is already in the zero count.
    fn trim_buckets_in_zero_bucket(&mut self) {
        let threshold = self.zero_threshold;
        let pos: BTreeMap<i32, f64> = self
            .positive_index_map()
            .into_iter()
            .filter(|&(idx, _)| self.bucket_bound(idx - 1) >= threshold)
            .collect();
        let neg: BTreeMap<i32, f64> = self
            .negative_index_map()
            .into_iter()
            .filter(|&(idx, _)| self.bucket_bound(idx - 1) >= threshold)
            .collect();
        let (ps, pb) = rebuild_side(&pos);
        let (ns, nb) = rebuild_side(&neg);
        self.positive_spans = ps;
        self.positive_buckets = pb;
        self.negative_spans = ns;
        self.negative_buckets = nb;
    }

    /// Down-convert to `target_scale` (`target_scale <= self.scale`) by
    /// merging each group of `2^(scale - target_scale)` adjacent buckets into
    /// one, Prometheus' `FloatHistogram.CopyToSchema`. Bucket bounds stay a
    /// subset, so quantiles computed after are on coarser buckets exactly as
    /// Prometheus does when a rate window mixes schemas. A no-op when the
    /// scales already match.
    ///
    /// Custom buckets and exponential ones share no bounds, so a conversion
    /// between the two in either direction is an [`IncompatibleSchemaError`].
    pub fn copy_to_scale(
        &self,
        target_scale: i32,
    ) -> Result<FloatHistogram, IncompatibleSchemaError> {
        if self.uses_custom_buckets() != (target_scale == CUSTOM_BUCKETS_SCALE) {
            return Err(IncompatibleSchemaError {
                scale: self.scale,
                target_scale,
            });
        }
        if target_scale >= self.scale {
            return Ok(self.clone());
        }
        // Ingest admits any scale above the sentinel, so the gap can exceed the
        // index width. Any shift from 32 up gives the same 0 or -1.
        let shift = self.scale.saturating_sub(target_scale).min(63);
        let merge = |map: &BTreeMap<i32, f64>| -> BTreeMap<i32, f64> {
            let mut out: BTreeMap<i32, f64> = BTreeMap::new();
            for (&idx, &count) in map {
                // Prometheus maps bucket idx at schema s to
                // ((idx - 1) >> shift) + 1 at the coarser schema, so the
                // upper bounds of the merged buckets stay a subset.
                let merged = (((i64::from(idx) - 1) >> shift) + 1) as i32;
                *out.entry(merged).or_insert(0.0) += count;
            }
            out
        };
        let pos = merge(&self.positive_index_map());
        let neg = merge(&self.negative_index_map());
        let (ps, pb) = rebuild_side(&pos);
        let (ns, nb) = rebuild_side(&neg);
        Ok(FloatHistogram {
            counter_reset_hint: self.counter_reset_hint,
            scale: target_scale,
            zero_threshold: self.zero_threshold,
            zero_count: self.zero_count,
            count: self.count,
            sum: self.sum,
            positive_spans: ps,
            negative_spans: ns,
            positive_buckets: pb,
            negative_buckets: nb,
            custom_values: Vec::new(),
        })
    }
}

/// True if any bucket present in `prev` shrank (or vanished) in `curr`: the
/// per-bucket half of Prometheus' reset detection.
fn bucket_shrank(prev: &BTreeMap<i32, f64>, curr: &BTreeMap<i32, f64>) -> bool {
    for (idx, &prev_count) in prev {
        let curr_count = curr.get(idx).copied().unwrap_or(0.0);
        if curr_count < prev_count {
            return true;
        }
    }
    false
}

/// Per-element bit-pattern equality of two bucket (or custom-value) vectors,
/// Prometheus' `floatBucketsMatch`: same length and every element equal by
/// `f64::to_bits`, so `NaN`/`-0.0` are data-distinct, matching Prometheus'
/// data-equality contract for [`FloatHistogram::equals`].
fn float_buckets_match(a: &[f64], b: &[f64]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.to_bits() == y.to_bits())
}

/// Merge two side index maps with `self + sign*other` per bucket, keeping a
/// bucket whenever either side has it.
fn combine_side(a: &BTreeMap<i32, f64>, b: &BTreeMap<i32, f64>, sign: f64) -> BTreeMap<i32, f64> {
    let mut out = a.clone();
    for (&idx, &count) in b {
        *out.entry(idx).or_insert(0.0) += sign * count;
    }
    out
}

/// Rebuild a span list + bucket vector from an absolute index -> count map,
/// one span per maximal run of consecutive indices. Empty (absent) indices
/// become span gaps; a zero-valued but present index stays an explicit
/// bucket (it can arise from a subtraction that cancels exactly, and
/// Prometheus keeps such buckets until an explicit compaction).
fn rebuild_side(map: &BTreeMap<i32, f64>) -> (Vec<Span>, Vec<f64>) {
    let mut spans: Vec<Span> = Vec::new();
    let mut buckets: Vec<f64> = Vec::new();
    let mut prev_index: Option<i32> = None;
    let mut running_index = 0i32;
    for (&idx, &count) in map {
        match prev_index {
            None => {
                spans.push(Span {
                    offset: idx,
                    length: 1,
                });
                running_index = idx;
            }
            Some(prev) if idx == prev + 1 => {
                if let Some(last) = spans.last_mut() {
                    last.length += 1;
                }
                running_index = idx;
            }
            Some(_) => {
                spans.push(Span {
                    offset: idx - running_index - 1,
                    length: 1,
                });
                running_index = idx;
            }
        }
        buckets.push(count);
        prev_index = Some(idx);
    }
    (spans, buckets)
}

/// Prometheus' `intersectCustomBucketBounds`: the sorted intersection of two
/// custom-bucket boundary lists. A boundary survives only when both operands
/// carry it, so every source bucket of either operand maps onto some surviving
/// bucket (the last shared boundary is `+Inf`, present in every custom-bucket
/// histogram implicitly, so the map never falls off the end). Both inputs are
/// already ascending and deduplicated (canonical `custom_values`), so this is a
/// linear two-cursor merge.
fn intersect_custom_bucket_bounds(a: &[f64], b: &[f64]) -> Vec<f64> {
    let mut out = Vec::new();
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        let (x, y) = (a[i], b[j]);
        if x.to_bits() == y.to_bits() {
            out.push(x);
            i += 1;
            j += 1;
        } else if x < y {
            i += 1;
        } else {
            j += 1;
        }
    }
    out
}

/// Prometheus' `addCustomBucketsWithMismatches`: fold each operand's custom
/// buckets onto the intersected boundary set, then merge with `self + sign*b`.
///
/// A source bucket at Ravel absolute index `idx` has upper bound
/// `bounds[idx - 1]` (Ravel's 1-based NHCB convention; `bucket_bound(0)` is
/// `-Inf` and has no `custom_values` entry, so a positive custom bucket always
/// has `idx >= 1`). It folds into the intersected bucket whose upper bound is
/// the first entry of `intersected` at or above that source upper bound. The
/// implicit final `+Inf` boundary is not stored in `custom_values`; a source
/// bucket above every stored intersected bound lands in that overflow bucket,
/// at target position `intersected.len()` (Ravel index `intersected.len() + 1`).
fn add_custom_buckets_with_mismatches(
    a: &BTreeMap<i32, f64>,
    a_bounds: &[f64],
    b: &BTreeMap<i32, f64>,
    b_bounds: &[f64],
    sign: f64,
    intersected: &[f64],
) -> BTreeMap<i32, f64> {
    let mut out: BTreeMap<i32, f64> = BTreeMap::new();
    fold_custom_side(&mut out, a, a_bounds, 1.0, intersected);
    fold_custom_side(&mut out, b, b_bounds, sign, intersected);
    out
}

/// Accumulate one operand's custom buckets onto the intersected boundary set.
/// Each source count is added (scaled by `sign`) to the target bucket whose
/// upper bound first reaches the source bucket's own upper bound.
fn fold_custom_side(
    out: &mut BTreeMap<i32, f64>,
    side: &BTreeMap<i32, f64>,
    bounds: &[f64],
    sign: f64,
    intersected: &[f64],
) {
    for (&idx, &count) in side {
        let src0 = (idx - 1) as usize;
        // Source upper bound; a bucket beyond the stored bounds is the +Inf
        // overflow bucket, which maps to the intersected +Inf overflow.
        let upper = bounds.get(src0).copied();
        let target = match upper {
            Some(u) => intersected
                .iter()
                .position(|&bound| bound >= u)
                .unwrap_or(intersected.len()),
            None => intersected.len(),
        };
        // Target Ravel index is 1-based over the intersected bounds, with the
        // overflow bucket sitting one past the last stored bound.
        let target_idx = target as i32 + 1;
        *out.entry(target_idx).or_insert(0.0) += sign * count;
    }
}

/// `2^(idx * 2^-scale)`. Exact for `scale <= 0` (integer exponent, a power of
/// two); arithmetic (possible sub-ULP residue) for `scale > 0`. See the
/// module exactness note.
fn two_pow_scaled(idx: i32, scale: i32) -> f64 {
    if scale <= 0 {
        // Exponent is idx << (-scale), an exact integer; 2^e is exact where
        // representable. Compute in i64 to avoid shifting overflow for the
        // extreme indices the +Inf bucket boundary can reach.
        let exp = i64::from(idx) << (-scale);
        two_pow_int(exp)
    } else {
        // 2^-scale is taken in f64 because ingest does not bound scale from
        // above: an i32 shift changes sign at 31 and overflows at 32. Once
        // 2^-scale underflows to 0 the bound is 1, also the rounded true value.
        exp2(f64::from(idx) * exp2(-f64::from(scale)))
    }
}

/// `2^exp` for an integer `exp`, saturating to 0 / +Inf outside the f64
/// exponent range rather than producing a denormal-rounding surprise.
fn two_pow_int(exp: i64) -> f64 {
    if exp > 1023 {
        return f64::INFINITY;
    }
    if exp < -1074 {
        return 0.0;
    }
    // powi is exact for a power of two within the normal range.
    2.0f64.powi(exp as i32)
}

/// `2^x`. `f64::exp2` where available via the standard library's `powf`
/// surrogate; kept in one place so the rounding choice is explicit.
fn exp2(x: f64) -> f64 {
    2.0f64.powf(x)
}

/// Prometheus `histogramQuantile` over one native histogram (promql/
/// quantile.go). `phi` argument edges are handled by the caller; this assumes
/// `0 <= phi <= 1` and a non-NaN phi. Returns `NaN` for an empty histogram.
pub fn histogram_quantile(phi: f64, h: &FloatHistogram) -> f64 {
    if h.count == 0.0 {
        return f64::NAN;
    }
    let buckets = h.all_buckets();
    if buckets.is_empty() {
        return f64::NAN;
    }
    let rank = phi * h.count;
    let mut cumulative = 0.0f64;
    let mut chosen = buckets[buckets.len() - 1];
    let mut chosen_is_last = true;
    for b in &buckets {
        if b.count == 0.0 {
            continue;
        }
        cumulative += b.count;
        if cumulative >= rank {
            chosen = *b;
            chosen_is_last = false;
            break;
        }
    }
    if chosen_is_last {
        // rank fell past the last populated bucket (float slack): its upper
        // bound is the answer, matching Prometheus returning bucket.Upper.
        return chosen.upper;
    }

    // Rank position within the chosen bucket.
    let count_before = cumulative - chosen.count;
    let mut lower = chosen.lower;
    let mut upper = chosen.upper;
    // A bucket straddling zero interpolates from the nearer signed zero-
    // threshold edge, matching Prometheus' zero-bucket adjustment.
    if !h.uses_custom_buckets() && lower < 0.0 && upper > 0.0 {
        if h.negative_buckets.is_empty() && !h.positive_buckets.is_empty() {
            lower = 0.0;
        } else if h.positive_buckets.is_empty() && !h.negative_buckets.is_empty() {
            upper = 0.0;
        }
    }
    if upper.is_infinite() {
        return lower;
    }
    if lower.is_infinite() {
        return upper;
    }
    let within = (rank - count_before) / chosen.count;
    interpolate_value(lower, upper, within, h.uses_custom_buckets())
}

/// The value at fractional position `within` (in `0..=1`) inside a bucket
/// `(lower, upper]`, the inverse of [`bucket_fraction`]. Native-histogram
/// buckets have exponentially spaced boundaries, so Prometheus places the
/// interpolated point on a log scale within the bucket
/// (`promql/quantile.go`): `lower * (upper/lower)^within`. Custom-boundary
/// (NHCB) buckets and any bucket with a zero or sign-crossing edge (the zero
/// bucket after the caller's straddle adjustment) fall back to linear, exactly
/// as Prometheus does.
fn interpolate_value(lower: f64, upper: f64, within: f64, custom: bool) -> f64 {
    if is_exponential_bucket(lower, upper, custom) {
        lower * (upper / lower).powf(within)
    } else {
        lower + (upper - lower) * within
    }
}

/// The fraction (in `0..=1`) of a bucket `(lower, upper]` that lies at or below
/// `value`, the inverse of [`interpolate_value`]. Exponential (log-scale) share
/// on native buckets, linear on custom/zero-straddling ones, matching
/// Prometheus' `histogramFraction`.
fn bucket_fraction(lower: f64, upper: f64, value: f64, custom: bool) -> f64 {
    if is_exponential_bucket(lower, upper, custom) {
        (value / lower).ln() / (upper / lower).ln()
    } else {
        let span = upper - lower;
        if span > 0.0 {
            (value - lower) / span
        } else {
            0.0
        }
    }
}

/// Whether a bucket's interior is interpolated on an exponential (log) scale:
/// a native-histogram bucket (`!custom`) whose bounds are finite, nonzero, and
/// share a sign. The zero bucket (a sign-crossing edge, or a `0` edge after
/// the one-sided straddle adjustment) and custom NHCB buckets are linear.
fn is_exponential_bucket(lower: f64, upper: f64, custom: bool) -> bool {
    !custom
        && lower.is_finite()
        && upper.is_finite()
        && lower != 0.0
        && upper != 0.0
        && lower.signum() == upper.signum()
}

/// Prometheus `histogramFraction` over one native histogram: the estimated
/// fraction of observations in `(lower, upper)`, interpolating the partial
/// buckets exponentially (native buckets) or linearly (custom/zero buckets).
/// Argument edges (`NaN`, inverted range) are handled by the caller.
pub fn histogram_fraction(lower: f64, upper: f64, h: &FloatHistogram) -> f64 {
    if h.count == 0.0 || lower >= upper {
        return 0.0;
    }
    let rank_at = |value: f64| -> f64 { fraction_rank(value, h) };
    ((rank_at(upper) - rank_at(lower)) / h.count).clamp(0.0, 1.0)
}

/// Cumulative observation count at `value`, interpolating within the owning
/// bucket, the inverse of the quantile interpolation (Prometheus'
/// `histogramFraction` accumulation).
fn fraction_rank(value: f64, h: &FloatHistogram) -> f64 {
    if value == f64::INFINITY {
        return h.count;
    }
    if value == f64::NEG_INFINITY {
        return 0.0;
    }
    let custom = h.uses_custom_buckets();
    let mut cumulative = 0.0f64;
    for b in h.all_buckets() {
        let mut lower = b.lower;
        let mut upper = b.upper;
        // Same zero-straddle adjustment as `histogram_quantile`: a one-sided
        // histogram's zero bucket is bounded at 0 on the populated side, so a
        // query value of exactly 0 sits on the bucket edge and contributes
        // none of the zero-bucket count, matching Prometheus.
        if !custom && lower < 0.0 && upper > 0.0 {
            if h.negative_buckets.is_empty() && !h.positive_buckets.is_empty() {
                lower = 0.0;
            } else if h.positive_buckets.is_empty() && !h.negative_buckets.is_empty() {
                upper = 0.0;
            }
        }
        if value >= upper {
            cumulative += b.count;
            continue;
        }
        if value <= lower {
            break;
        }
        // Partial bucket: exponential share on native buckets, linear on
        // custom/zero-straddling ones (the inverse of the quantile
        // interpolation).
        cumulative += b.count * bucket_fraction(lower, upper, value, custom);
        break;
    }
    cumulative
}

/// Prometheus `histogramRate` (promql/functions.go): reduce a window of
/// native-histogram samples to one histogram. `is_counter` enables the
/// counter-reset compensation loop; a gauge (`delta`) skips it. The extrapo-
/// lation/per-second scaling factor is applied by the caller, exactly as
/// Prometheus applies it in `extrapolatedRate` after `histogramRate` returns.
/// Returns `None` for fewer than two samples (no defined rate), matching the
/// float path, and also for a window mixing an exponential-schema sample
/// with a custom-buckets one, which [`FloatHistogram::copy_to_scale`] cannot
/// convert between (issue #678). Prometheus does not consider the two
/// comparable at all, so refusing to combine them is conservative rather than
/// a guessed approximation of its exact annotation for this window shape (unverified:
/// the difftest generator cannot emit `custom_values`, so this case has no
/// oracle-checkable fixture).
///
/// A second guard covers a shape the first one cannot see: a window whose
/// samples all use custom buckets but do not all carry the same boundaries.
/// Both sides then hold [`CUSTOM_BUCKETS_SCALE`], so the schema-family check
/// above passes and `copy_to_scale` has nothing to convert, and
/// [`FloatHistogram::sub_assign`] would difference bucket `i` of one boundary
/// set against bucket `i` of another (issue #1851). The window is dropped
/// instead, on [`FloatHistogram::custom_bounds_match`] -- the same
/// bit-pattern comparison [`crate::binop`] aligns its `h - h` operands with,
/// so the two paths cannot drift apart on what "same bounds" means.
///
/// Dropping is not upstream parity; see
/// [`FloatHistogram::custom_bounds_match`] for what v3.13.1 does instead.
/// It is the conservative choice for a case with no oracle fixture.
/// Reconciling here would need an annotation: this function returns a bare
/// `Option`, so raising one means changing its callers in `aggregate` and
/// `functions::over_time`, both of which already hold an annotation context,
/// rather than changing this signature.
pub fn histogram_rate(samples: &[TimedHistogram], is_counter: bool) -> Option<FloatHistogram> {
    if samples.len() < 2 {
        return None;
    }
    let first = &samples[0].1;
    let uses_custom = first.uses_custom_buckets();
    if samples
        .iter()
        .any(|(_, h)| h.uses_custom_buckets() != uses_custom)
    {
        return None;
    }
    if uses_custom && samples.iter().any(|(_, h)| !first.custom_bounds_match(h)) {
        return None;
    }
    let last = &samples[samples.len() - 1].1;

    // Coarsest schema across the window: down-convert so bucket bounds are a
    // common subset (Prometheus' minSchema pass).
    let mut min_scale = first.scale.min(last.scale);
    for (_, h) in &samples[1..samples.len() - 1] {
        min_scale = min_scale.min(h.scale);
    }

    let mut result = last.copy_to_scale(min_scale).ok()?;
    result.sub_assign(&first.copy_to_scale(min_scale).ok()?);

    if is_counter {
        // Reset detection runs on the raw adjacent pair, not on the
        // min_scale-aligned copies, exactly as Prometheus' second
        // `histogramRate` pass does: `detect_reset` owns the schema direction
        // (an increase between the pair is a reset; a decrease aligns inside
        // it), and pre-aligning both operands to the window minimum would hide
        // an increase that happened between two samples the window later
        // down-converts to one common scale.
        let mut prev = first.clone();
        for (_, curr) in &samples[1..] {
            if curr.detect_reset(&prev) {
                result.add_assign(&prev.copy_to_scale(min_scale).ok()?);
            }
            prev = curr.clone();
        }
    }

    result.counter_reset_hint = ResetHint::Gauge;
    Some(result)
}

/// Sum a group of native histograms into one, Prometheus' aggregation `sum`
/// over histogram samples: fold with [`FloatHistogram::add_assign`] from the
/// first member (down-converting each addend to the running schema so the
/// bounds stay aligned). Returns `None` for an empty group, or for a group
/// mixing an exponential-schema member with a custom-buckets one -- the same
/// unconvertible pair [`histogram_rate`] drops (issue #678), unverified here
/// for the same reason (no generator support for `custom_values` fixtures).
///
/// That schema-family check is not a bounds check. A group whose members all
/// use custom buckets passes it whatever boundaries they carry, because they
/// all hold [`CUSTOM_BUCKETS_SCALE`], and [`FloatHistogram::add_assign`] would
/// then merge bucket `i` of one boundary set into bucket `i` of another
/// (issue #1851). A second guard rejects the group on
/// [`FloatHistogram::custom_bounds_match`], the bit-pattern comparison
/// [`crate::binop`] already aligns its `h + h` operands with. The accumulator
/// keeps the first member's boundaries throughout a custom-buckets fold, so
/// comparing each addend against it compares it against every member.
///
/// This drop carries the same caveat as [`histogram_rate`]'s, stated once on
/// [`FloatHistogram::custom_bounds_match`].
pub fn sum_histograms<'a>(
    mut group: impl Iterator<Item = &'a FloatHistogram>,
) -> Option<FloatHistogram> {
    let first = group.next()?;
    let uses_custom = first.uses_custom_buckets();
    let mut acc = first.clone();
    for h in group {
        if h.uses_custom_buckets() != uses_custom {
            return None;
        }
        if uses_custom && !acc.custom_bounds_match(h) {
            return None;
        }
        let scale = acc.scale.min(h.scale);
        if scale < acc.scale {
            acc = acc.copy_to_scale(scale).ok()?;
        }
        acc.add_assign(&h.copy_to_scale(scale).ok()?);
    }
    acc.counter_reset_hint = ResetHint::Gauge;
    Some(acc)
}

/// Average a group of native histograms: `sum / n` (Prometheus' `avg` over
/// histograms is `sum` then `Div(count)`). Returns `None` for an empty group.
pub fn avg_histograms<'a>(
    group: impl Iterator<Item = &'a FloatHistogram> + Clone,
) -> Option<FloatHistogram> {
    let n = group.clone().count();
    if n == 0 {
        return None;
    }
    let mut acc = sum_histograms(group)?;
    acc.div(n as f64);
    Some(acc)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    /// A simple positive-only histogram at scale 0: one span starting at
    /// index 1, `counts` consecutive buckets. Bucket i (1-based) upper bound
    /// is 2^i at scale 0.
    fn positive(scale: i32, first_index: i32, counts: &[f64], sum: f64) -> FloatHistogram {
        let total: f64 = counts.iter().sum();
        FloatHistogram {
            counter_reset_hint: ResetHint::Unknown,
            scale,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count: total,
            sum,
            positive_spans: vec![Span {
                offset: first_index,
                length: counts.len() as u32,
            }],
            negative_spans: Vec::new(),
            positive_buckets: counts.to_vec(),
            negative_buckets: Vec::new(),
            custom_values: Vec::new(),
        }
    }

    #[test]
    fn count_and_sum_are_field_reads() {
        let h = positive(0, 1, &[1.0, 2.0, 3.0], 42.0);
        assert_eq!(h.observation_count(), 6.0);
        assert_eq!(h.observation_sum(), 42.0);
    }

    #[test]
    fn bucket_bounds_at_scale_zero_are_powers_of_two() {
        let h = positive(0, 1, &[1.0], 0.0);
        // Index 1 upper bound 2^1 = 2, lower bound 2^0 = 1.
        assert_eq!(h.bucket_bound(0), 1.0);
        assert_eq!(h.bucket_bound(1), 2.0);
        assert_eq!(h.bucket_bound(3), 8.0);
    }

    #[test]
    fn negative_scale_bounds_are_exact() {
        // scale -1: base = 2^2 = 4. Index 1 upper bound = 4.
        let h = positive(-1, 1, &[1.0], 0.0);
        assert_eq!(h.bucket_bound(1), 4.0);
        assert_eq!(h.bucket_bound(2), 16.0);
    }

    #[test]
    fn positive_scale_bounds_do_not_wrap_past_the_i32_width() {
        // (scale, index, index / 2^scale). Ingest admits any scale above -53,
        // so 2^scale can exceed an i32, and an f64 at i32::MAX.
        let cases = [
            (30, 1 << 30, 1.0),
            (30, i32::MIN, -2.0),
            (31, 1 << 30, 0.5),
            (31, i32::MIN, -1.0),
            (32, 1 << 30, 0.25),
            (32, i32::MIN, -0.5),
            (64, 1 << 30, 2.0f64.powi(-34)),
            (i32::MAX, i32::MAX, 0.0),
        ];
        for (scale, idx, exponent) in cases {
            let h = positive(scale, idx, &[1.0], 0.0);
            assert_eq!(
                h.bucket_bound(idx),
                2.0f64.powf(exponent),
                "scale {scale}, index {idx}"
            );
        }
        for scale in [30, 31, 32] {
            let h = positive(scale, 0, &[1.0], 0.0);
            assert!(
                h.bucket_bound(-1) < h.bucket_bound(0) && h.bucket_bound(0) < h.bucket_bound(1),
                "bounds must ascend with the index at scale {scale}"
            );
        }
    }

    #[test]
    fn positive_scale_bounds_match_an_integer_divisor_bit_for_bit() {
        // Up to scale 30 the divisor 2^scale fits an i32 and dividing by it is
        // exact, so the bound must have the same bits either way.
        for scale in 1..=30 {
            for idx in [i32::MIN, -1_000_003, -1, 0, 1, 7, 1_000_003, i32::MAX] {
                let want = 2.0f64.powf(f64::from(idx) / f64::from(1i32 << scale));
                let got = positive(scale, idx, &[1.0], 0.0).bucket_bound(idx);
                assert_eq!(got.to_bits(), want.to_bits(), "scale {scale}, index {idx}");
            }
        }
    }

    #[test]
    fn all_buckets_ascending_with_zero_and_negative() {
        let mut h = positive(0, 1, &[4.0], 0.0); // (1,2] count 4
        h.zero_threshold = 0.5;
        h.zero_count = 2.0;
        h.count += 2.0;
        h.negative_spans = vec![Span {
            offset: 1,
            length: 1,
        }];
        h.negative_buckets = vec![3.0]; // (-2,-1] count 3
        h.count += 3.0;
        let buckets = h.all_buckets();
        // Ascending: (-2,-1] c3, (-0.5,0.5] c2, (1,2] c4.
        assert_eq!(buckets.len(), 3);
        assert_eq!(buckets[0].lower, -2.0);
        assert_eq!(buckets[0].upper, -1.0);
        assert_eq!(buckets[0].count, 3.0);
        assert_eq!(buckets[1].lower, -0.5);
        assert_eq!(buckets[1].upper, 0.5);
        assert_eq!(buckets[2].upper, 2.0);
    }

    /// Build the `diff_native_hist` value at +0s: schema 0,
    /// zero_threshold 1e-9, zero_count 1, positive buckets [2,3,1] from index
    /// 1. Cumulative buckets: zero 1, (1,2] 2, (2,4] 3, (4,8] 1; total 7.
    fn diff_native_hist() -> FloatHistogram {
        let mut h = positive(0, 1, &[2.0, 3.0, 1.0], 0.0);
        h.zero_threshold = 1e-9;
        h.zero_count = 1.0;
        h.count += 1.0;
        h
    }

    #[test]
    fn quantile_interpolates_within_the_owning_bucket() {
        // Buckets (1,2]:2, (2,4]:2, total 4. Median rank 2 lands at the end
        // of the first bucket -> upper bound 2.
        let h = positive(0, 1, &[2.0, 2.0], 0.0);
        assert_eq!(histogram_quantile(0.5, &h), 2.0);
        // phi 0.25 -> rank 1, the log-scale midpoint of (1,2]: native buckets
        // interpolate exponentially, so 1 * (2/1)^0.5 = sqrt(2), not 1.5.
        let got = histogram_quantile(0.25, &h);
        assert!((got - 2.0f64.sqrt()).abs() < 1e-12, "got {got}");
    }

    #[test]
    fn quantile_interpolates_exponentially_within_native_bucket() {
        // Median rank 3.5 lands in (2,4] at within
        // 1/6. Prometheus interpolates exponentially: 2*(4/2)^(1/6) =
        // 2*2^(1/6) = 2.244..., not the old linear 2 + 2/6 = 2.333....
        let h = diff_native_hist();
        let got = histogram_quantile(0.5, &h);
        let want = 2.0 * 2.0f64.powf(1.0 / 6.0);
        assert!(
            (got - want).abs() < 1e-12,
            "exponential median: got {got}, want {want}"
        );
        // The regressed linear formula would have returned 2 + 2/6.
        assert!(
            (got - (2.0 + 2.0 / 6.0)).abs() > 1e-6,
            "should not be the linear value: got {got}"
        );
    }

    #[test]
    fn fraction_matches_prometheus_zero_bucket_and_exponential() {
        // histogram_fraction(0, 4, diff_native_hist).
        // rank_at(4) = 6 (through (2,4]); rank_at(0) = 0 because the one-sided
        // zero bucket is bounded at 0 on the populated side. => 6/7, matching
        // Prometheus, not Ravel's old linear 5.5/7.
        let h = diff_native_hist();
        let got = histogram_fraction(0.0, 4.0, &h);
        assert!((got - 6.0 / 7.0).abs() < 1e-12, "got {got}");
    }

    #[test]
    fn quantile_of_empty_histogram_is_nan() {
        let h = positive(0, 1, &[0.0], 0.0);
        assert!(histogram_quantile(0.5, &h).is_nan());
    }

    #[test]
    fn fraction_is_consistent_with_quantile() {
        let h = positive(0, 1, &[2.0, 2.0], 0.0);
        // Half the mass is at or below 2.0 (the median).
        assert_eq!(histogram_fraction(f64::NEG_INFINITY, 2.0, &h), 0.5);
        assert_eq!(
            histogram_fraction(f64::NEG_INFINITY, f64::INFINITY, &h),
            1.0
        );
    }

    #[test]
    fn sub_of_identical_histograms_is_empty_populations() {
        let a = positive(0, 1, &[2.0, 3.0], 10.0);
        let mut r = a.clone();
        r.sub_assign(&a);
        assert_eq!(r.count, 0.0);
        assert_eq!(r.sum, 0.0);
        assert!(r.positive_buckets.iter().all(|&c| c == 0.0));
    }

    #[test]
    fn add_then_sub_round_trips_counts() {
        let a = positive(0, 1, &[2.0, 3.0], 10.0);
        let b = positive(0, 2, &[5.0], 7.0); // overlaps index 2, adds index 3
        let mut r = a.clone();
        r.add_assign(&b);
        r.sub_assign(&b);
        assert_eq!(r.count, a.count);
        // Index 3 was introduced by b then cancelled to 0; it survives as an
        // explicit zero bucket (pre-compaction), so the count map matches a's
        // populations plus a zero.
        let map = r.positive_index_map();
        assert_eq!(map.get(&1), Some(&2.0));
        assert_eq!(map.get(&2), Some(&3.0));
    }

    #[test]
    fn detect_reset_on_count_shrink() {
        let prev = positive(0, 1, &[5.0], 0.0);
        let curr = positive(0, 1, &[3.0], 0.0);
        assert!(curr.detect_reset(&prev));
        assert!(!prev.detect_reset(&curr));
    }

    #[test]
    fn detect_reset_respects_explicit_hint() {
        let mut curr = positive(0, 1, &[3.0], 0.0);
        let prev = positive(0, 1, &[5.0], 0.0);
        curr.counter_reset_hint = ResetHint::No;
        assert!(
            !curr.detect_reset(&prev),
            "explicit No overrides the shrink"
        );
        curr.counter_reset_hint = ResetHint::Yes;
        let same = positive(0, 1, &[10.0], 0.0);
        assert!(curr.detect_reset(&same), "explicit Yes forces a reset");
    }

    #[test]
    fn detect_reset_on_a_schema_increase_even_when_every_bucket_grew() {
        // prev at scale 0 (count 3), curr at scale 2 (count 10): nothing
        // shrank, but a finer schema can hide a decrease inside the newly
        // visible resolution, so Prometheus' `h.Schema > previous.Schema`
        // makes an increase a reset unconditionally.
        let prev = positive(0, 1, &[3.0], 6.0);
        let curr = positive(2, 1, &[10.0], 20.0);
        assert!(
            curr.detect_reset(&prev),
            "a schema increase is a reset on its own"
        );
    }

    #[test]
    fn no_reset_on_a_schema_decrease_whose_buckets_grew_once_aligned() {
        // prev at scale 1 holds indices {1:1, 2:2}; curr at the coarser scale 0
        // holds {1:10}. Down-converting prev to scale 0 merges both of its
        // buckets into index 1 (((1-1)>>1)+1 == ((2-1)>>1)+1 == 1) for 3, and
        // 10 >= 3, so no bucket shrank and this is NOT a reset.
        //
        // The flipped line is `detect_reset`'s schema term: the symmetric
        // `if self.scale != prev.scale { return true }` it replaced reported a
        // reset here, since the two scales merely differ.
        let prev = positive(1, 1, &[1.0, 2.0], 3.0);
        let curr = positive(0, 1, &[10.0], 20.0);
        assert!(
            !curr.detect_reset(&prev),
            "a schema decrease is only a reset if an aligned bucket shrank"
        );
    }

    #[test]
    fn reset_on_a_schema_decrease_whose_aligned_bucket_shrank() {
        // The other half of the decrease direction: prev at scale 1 aligns to
        // {1:11} at scale 0, curr holds {1:4, 2:20}. The total count GREW
        // (11 -> 24), so only the per-bucket comparison at the common scale
        // catches the drop in index 1 (11 -> 4).
        let prev = positive(1, 1, &[5.0, 6.0], 11.0);
        let curr = positive(0, 1, &[4.0, 20.0], 48.0);
        assert!(
            curr.count > prev.count,
            "the count check must not decide it"
        );
        assert!(
            curr.detect_reset(&prev),
            "an aligned bucket shrank, so the decrease is a reset"
        );
    }

    #[test]
    fn detect_reset_at_equal_scales_is_the_plain_bucket_comparison() {
        // Equal scales contribute nothing on their own: growth is not a reset,
        // a per-bucket shrink under a growing total count still is.
        let prev = positive(2, 1, &[5.0, 5.0], 10.0);
        let grown = positive(2, 1, &[6.0, 7.0], 13.0);
        assert!(!grown.detect_reset(&prev), "equal scales, nothing shrank");

        let shrunk_bucket = positive(2, 1, &[3.0, 20.0], 23.0);
        assert!(
            shrunk_bucket.count > prev.count,
            "the count check must not decide it"
        );
        assert!(
            shrunk_bucket.detect_reset(&prev),
            "equal scales, index 1 shrank 5 -> 3"
        );
    }

    #[test]
    fn rate_subtracts_across_a_schema_decrease_instead_of_compensating() {
        // The value the decrease direction is worth: prev at scale 1
        // ({1:1, 2:2}, count 3, sum 3), curr at scale 0 ({1:10}, count 10,
        // sum 20). Both align to scale 0, prev merging to {1:3}, so the window
        // reduction is the plain difference: bucket 10 - 3 = 7, count 7,
        // sum 20 - 3 = 17.
        //
        // The flipped assertions are `r.count == 7.0` and
        // `r.positive_buckets == [7.0]`: with `detect_reset`'s old symmetric
        // `self.scale != prev.scale`, the pair read as a reset, so the
        // compensation loop added prev back and produced count 10, sum 20,
        // bucket 10 -- the later sample alone, with the earlier one's growth
        // silently discarded.
        let prev = positive(1, 1, &[1.0, 2.0], 3.0);
        let curr = positive(0, 1, &[10.0], 20.0);
        let r = histogram_rate(&[(0, prev), (60_000_000_000, curr)], true).expect("2 samples");
        assert_eq!(r.scale, 0, "reduced at the coarser of the two scales");
        assert_eq!(r.count, 7.0, "10 - 3, not the compensated 10");
        assert_eq!(r.sum, 17.0, "20 - 3, not the compensated 20");
        assert_eq!(
            r.positive_buckets,
            vec![7.0],
            "index 1 is 10 - (1 + 2), not the compensated 10"
        );
        assert_eq!(
            r.positive_spans,
            vec![Span {
                offset: 1,
                length: 1
            }]
        );
    }

    #[test]
    fn rate_still_compensates_across_a_schema_increase() {
        // The unchanged direction, through the same reducer: prev at scale 0
        // (count 3), curr at scale 2 (count 10). The increase is a reset, so
        // the raw difference (10 - 3 = 7) gets prev added back for 10.
        let prev = positive(0, 1, &[3.0], 6.0);
        let curr = positive(2, 1, &[10.0], 20.0);
        let r = histogram_rate(&[(0, prev), (60_000_000_000, curr)], true).expect("2 samples");
        assert_eq!(r.count, 10.0, "reset compensation restores the later count");
        assert_eq!(r.sum, 20.0);
    }

    #[test]
    fn rate_of_monotonic_window_is_the_difference() {
        // Two samples, counts 2 then 6 in bucket (1,2]. No reset. rate window
        // reduction (before the caller's per-second factor) is the plain
        // difference: bucket count 4, total count 4.
        let a = positive(0, 1, &[2.0], 4.0);
        let b = positive(0, 1, &[6.0], 12.0);
        let r = histogram_rate(&[(0, a), (60_000_000_000, b)], true).expect("2 samples");
        assert_eq!(r.count, 4.0);
        assert_eq!(r.sum, 8.0);
        assert_eq!(r.counter_reset_hint, ResetHint::Gauge);
    }

    #[test]
    fn rate_compensates_a_counter_reset() {
        // counts 10 -> 2 (reset) -> 5. Raw last-first = 5-10 = -5; reset at
        // the middle sample adds back prev (10): net count 5.
        let a = positive(0, 1, &[10.0], 100.0);
        let b = positive(0, 1, &[2.0], 20.0);
        let c = positive(0, 1, &[5.0], 50.0);
        let r = histogram_rate(&[(0, a), (60_000_000_000, b), (120_000_000_000, c)], true)
            .expect("3 samples");
        // last(5) - first(10) = -5; + reset compensation prev(10) = 5.
        assert_eq!(r.count, 5.0);
    }

    #[test]
    fn sum_histograms_adds_populations() {
        let a = positive(0, 1, &[1.0, 2.0], 3.0);
        let b = positive(0, 1, &[4.0, 5.0], 9.0);
        let list = [a, b];
        let r = sum_histograms(list.iter()).expect("non-empty");
        assert_eq!(r.count, 12.0);
        assert_eq!(r.sum, 12.0);
        let map = r.positive_index_map();
        assert_eq!(map.get(&1), Some(&5.0));
        assert_eq!(map.get(&2), Some(&7.0));
    }

    #[test]
    fn avg_histograms_divides_by_count() {
        let a = positive(0, 1, &[2.0], 4.0);
        let b = positive(0, 1, &[4.0], 8.0);
        let list = [a, b];
        let r = avg_histograms(list.iter()).expect("non-empty");
        assert_eq!(r.count, 3.0);
        assert_eq!(r.sum, 6.0);
    }

    #[test]
    fn div_divides_each_field_directly_not_via_reciprocal() {
        // Dividing by a non-power-of-two (3) is where direct division and
        // `mul(1/3)` diverge in the last place. Prometheus' `Div` divides
        // each field directly; the result must match `x / 3.0`, bit for bit,
        // NOT `x * (1.0 / 3.0)`.
        let mut h = positive(0, 1, &[10.0, 20.0], 30.0);
        h.zero_count = 5.0;
        h.count += 5.0; // 35 total
        h.div(3.0);
        assert_eq!(h.count.to_bits(), (35.0_f64 / 3.0).to_bits());
        assert_eq!(h.sum.to_bits(), (30.0_f64 / 3.0).to_bits());
        assert_eq!(h.zero_count.to_bits(), (5.0_f64 / 3.0).to_bits());
        assert_eq!(h.positive_buckets[0].to_bits(), (10.0_f64 / 3.0).to_bits());
        assert_eq!(h.positive_buckets[1].to_bits(), (20.0_f64 / 3.0).to_bits());
    }

    /// Issue #1700 fix round: `histogram / float` takes its divisor from query
    /// text, so a zero divisor is reachable. The pinned v3.13.1 binary answers
    /// `diff_native_hist / 0` with the zero bucket alone at `+Inf` and no
    /// positive buckets, so `div` clears both bucket vectors and their spans
    /// rather than filling them with infinities.
    #[test]
    fn div_by_zero_clears_the_buckets_and_leaves_infinite_populations() {
        let mut h = positive(0, 1, &[10.0, 20.0], 30.0);
        h.zero_count = 5.0;
        h.count += 5.0;
        h.div(0.0);
        assert_eq!(h.count, f64::INFINITY);
        assert_eq!(h.sum, f64::INFINITY);
        assert_eq!(h.zero_count, f64::INFINITY);
        assert!(h.positive_buckets.is_empty(), "positive buckets cleared");
        assert!(h.positive_spans.is_empty(), "positive spans cleared too");
        assert!(h.negative_buckets.is_empty());
        assert!(h.negative_spans.is_empty());
        // Only the zero bucket survives into the rendered bucket list.
        let buckets = h.all_buckets();
        assert_eq!(buckets.len(), 1);
        assert_eq!(buckets[0].count, f64::INFINITY);
    }

    /// Issue #1700 fix round: a negative divisor negates every population with
    /// no special case, and the resulting non-positive zero bucket is not
    /// rendered at all, matching the pinned binary's answer for
    /// `diff_native_hist / -2`.
    #[test]
    fn div_by_a_negative_scalar_negates_and_hides_the_zero_bucket() {
        let mut h = positive(0, 1, &[10.0, 20.0], 30.0);
        h.zero_count = 5.0;
        h.count += 5.0;
        h.div(-2.0);
        assert_eq!(h.count, -17.5);
        assert_eq!(h.sum, -15.0);
        assert_eq!(h.zero_count, -2.5);
        assert_eq!(h.positive_buckets, vec![-5.0, -10.0]);
        let buckets = h.all_buckets();
        assert_eq!(
            buckets.len(),
            2,
            "the two negated positive buckets, and no zero bucket: {buckets:?}"
        );
        assert_eq!(buckets[0].count, -5.0);
        assert_eq!(buckets[1].count, -10.0);
    }

    #[test]
    fn equals_ignores_counter_reset_hint_but_compares_populations() {
        let a = positive(0, 1, &[1.0, 2.0], 3.0);
        let mut b = a.clone();
        b.counter_reset_hint = ResetHint::Gauge;
        assert!(
            a.equals(&b),
            "counter_reset_hint is not part of data equality"
        );

        let c = positive(0, 1, &[1.0, 3.0], 3.0);
        assert!(!a.equals(&c), "a differing bucket population is not equal");

        let d = positive(0, 1, &[1.0, 2.0], 4.0);
        assert!(!a.equals(&d), "a differing sum is not equal");
    }

    #[test]
    fn copy_to_scale_merges_adjacent_buckets() {
        // scale 1 -> scale 0 merges pairs. Buckets at scale 1 indices 1,2
        // both fall into scale 0 index 1.
        let h = positive(1, 1, &[3.0, 4.0], 0.0);
        let coarse = h.copy_to_scale(0).expect("both scales are exponential");
        assert_eq!(coarse.scale, 0);
        let map = coarse.positive_index_map();
        assert_eq!(map.get(&1), Some(&7.0));
    }

    #[test]
    fn copy_to_scale_refuses_to_cross_custom_and_exponential_schemas() {
        let exponential = positive(0, 1, &[3.0, 4.0], 10.0);
        let custom = custom_buckets(3.0, 6.0);
        for (h, target_scale) in [(&exponential, CUSTOM_BUCKETS_SCALE), (&custom, 0)] {
            assert_eq!(
                h.copy_to_scale(target_scale),
                Err(IncompatibleSchemaError {
                    scale: h.scale,
                    target_scale
                })
            );
        }
        assert_eq!(custom.copy_to_scale(CUSTOM_BUCKETS_SCALE), Ok(custom));
    }

    #[test]
    fn copy_to_scale_handles_extreme_scales_and_indices() {
        // (scale, first index, target scale, expected index -> count)
        let cases = [
            // The widest gap: i32::MAX - (-52) does not fit in an i32.
            (i32::MAX, 0, -52, vec![(0, 1.0), (1, 2.0)]),
            // ceil(i32::MIN / 2) and ceil((i32::MIN + 1) / 2).
            (
                1,
                i32::MIN,
                0,
                vec![(-(1 << 30), 1.0), (1 - (1 << 30), 2.0)],
            ),
        ];
        for (scale, first_index, target_scale, want) in cases {
            let coarse = positive(scale, first_index, &[1.0, 2.0], 3.0)
                .copy_to_scale(target_scale)
                .expect("both scales are exponential");
            assert_eq!(coarse.scale, target_scale);
            assert_eq!(coarse.positive_index_map(), BTreeMap::from_iter(want));
        }
    }

    /// A one-bucket custom-buckets (NHCB) histogram: `scale: -53` is
    /// Prometheus' sentinel for custom boundaries.
    fn custom_buckets(count: f64, sum: f64) -> FloatHistogram {
        FloatHistogram {
            counter_reset_hint: ResetHint::Unknown,
            scale: -53,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count,
            sum,
            positive_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            negative_spans: Vec::new(),
            positive_buckets: vec![count],
            negative_buckets: Vec::new(),
            custom_values: vec![1.0, 2.0],
        }
    }

    #[test]
    fn detect_reset_over_mismatched_exponential_and_custom_schemas_does_not_rescale() {
        // The custom-buckets sentinel (-53) reads as a schema DECREASE against
        // any exponential scale. The pair is not comparable in either
        // direction: report a reset.
        let prev = positive(0, 1, &[10.0], 20.0);
        let curr = custom_buckets(12.0, 24.0);
        assert!(
            curr.count > prev.count,
            "the count check must not decide it"
        );
        assert!(
            curr.detect_reset(&prev),
            "an exponential/custom-buckets pair is a reset, not a rescale"
        );
        // The other direction reads as an increase (any exponential scale is
        // above the sentinel) and is a reset too, again with a growing count
        // so the cheap count check is not what decides it.
        let custom_prev = custom_buckets(10.0, 20.0);
        let exponential_curr = positive(0, 1, &[12.0], 24.0);
        assert!(
            exponential_curr.detect_reset(&custom_prev),
            "and the same in the other direction"
        );
    }

    #[test]
    fn histogram_rate_over_mismatched_exponential_and_custom_schemas_does_not_panic() {
        // Before #678's fix, min_scale was computed unconditionally from the
        // custom-buckets sentinel scale, and copy_to_scale's bucket-index
        // shift overflowed. The flipped behavior: None instead of a panic.
        let a = custom_buckets(3.0, 6.0);
        let b = positive(0, 0, &[10.0], 20.0);
        assert_eq!(
            histogram_rate(&[(0, a), (30_000_000_000, b)], true),
            None,
            "a schema-type mismatch is not combinable, not a panic"
        );
    }

    #[test]
    fn sum_histograms_over_mismatched_exponential_and_custom_schemas_does_not_panic() {
        let a = positive(0, 0, &[10.0], 20.0);
        let b = custom_buckets(3.0, 6.0);
        assert_eq!(
            sum_histograms([&a, &b].into_iter()),
            None,
            "a schema-type mismatch is not combinable, not a panic"
        );
    }

    /// Issue #1700 third fix round: adding two exponential histograms with
    /// different zero thresholds reconciles them (Prometheus'
    /// `reconcileZeroBuckets`) before merging. The receiver's threshold widens
    /// to the larger of the two, the regular buckets it now covers fold into the
    /// zero count, and those buckets are dropped from the regular merge.
    ///
    /// `a` has zero threshold 0.001, zero count 5, and one bucket over
    /// `(0.5, 1.0]` holding 30 (scale 0 index 0). `b` has zero threshold 1.0,
    /// zero count 20, and no regular buckets. Widening `a` to 1.0 folds its
    /// `(0.5, 1.0]` bucket into the zero count: `5 + 30 = 35`. Adding `b`'s zero
    /// count gives `35 + 20 = 55`, the regular buckets are empty, and the count
    /// is `35 + 20 = 55`.
    ///
    /// This fails on pre-fix `combine`, which added the zero counts as if the
    /// thresholds matched (`5 + 20 = 25`), kept the 0.001 threshold, and left
    /// the 30-count bucket in the regular buckets.
    #[test]
    fn zero_threshold_reconciliation_widens_and_folds_on_addition() {
        let mut a = positive(0, 0, &[30.0], 60.0);
        a.zero_threshold = 0.001;
        a.zero_count = 5.0;
        a.count += 5.0;

        let b = FloatHistogram {
            counter_reset_hint: ResetHint::Unknown,
            scale: 0,
            zero_threshold: 1.0,
            zero_count: 20.0,
            count: 20.0,
            sum: 40.0,
            positive_spans: Vec::new(),
            positive_buckets: Vec::new(),
            negative_spans: Vec::new(),
            negative_buckets: Vec::new(),
            custom_values: Vec::new(),
        };

        let collision = a.add_assign(&b);
        assert!(
            !collision,
            "both hints are Unknown, no counter-reset collision"
        );
        assert_eq!(
            a.zero_threshold, 1.0,
            "the receiver widens to the larger threshold"
        );
        assert_eq!(
            a.zero_count, 55.0,
            "5 + 30 folded from the bucket, then + 20"
        );
        assert!(
            a.positive_buckets.is_empty() && a.positive_spans.is_empty(),
            "the folded bucket is removed from the regular buckets"
        );
        assert_eq!(a.count, 55.0, "35 + 20");
        assert_eq!(a.observation_sum(), 100.0, "60 + 40");
    }

    /// A custom-buckets (NHCB) histogram: `bounds` ascending, one populated
    /// positive bucket per bound starting at absolute index 1, nothing in the
    /// `+Inf` overflow bucket.
    fn custom(bounds: &[f64], counts: &[f64]) -> FloatHistogram {
        let total: f64 = counts.iter().sum();
        FloatHistogram {
            counter_reset_hint: ResetHint::Unknown,
            scale: CUSTOM_BUCKETS_SCALE,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count: total,
            sum: total,
            positive_spans: vec![Span {
                offset: 1,
                length: counts.len() as u32,
            }],
            negative_spans: Vec::new(),
            positive_buckets: counts.to_vec(),
            negative_buckets: Vec::new(),
            custom_values: bounds.to_vec(),
        }
    }

    /// Issue #1851: `sum` over custom-buckets members compares their BOUNDS,
    /// not just the custom-buckets schema sentinel. Three cases, each ruling
    /// out one wrong implementation:
    ///
    /// - identical bounds still merge, so a guard that rejected every
    ///   custom-buckets group would fail here;
    /// - bounds differing in an ordinary value drop, so a guard comparing only
    ///   `uses_custom_buckets`/`CUSTOM_BUCKETS_SCALE` would fail here: both
    ///   members carry `CUSTOM_BUCKETS_SCALE`, so such a guard passes them to
    ///   `add_assign`, which merges bucket 1 of `[1,2,4]` into bucket 1 of
    ///   `[1,3,5]` -- two different value ranges;
    /// - bounds differing only in the sign of zero drop, so a guard comparing
    ///   the boundary slices with float `==` would fail here, since
    ///   `-0.0 == 0.0`. `custom_bounds_match` compares by `f64::to_bits`.
    #[test]
    fn sum_drops_custom_buckets_series_with_different_bounds() {
        let a = custom(&[1.0, 2.0, 4.0], &[1.0, 2.0, 3.0]);

        let same_bounds = custom(&[1.0, 2.0, 4.0], &[4.0, 5.0, 6.0]);
        let merged =
            sum_histograms([&a, &same_bounds].into_iter()).expect("matching bounds must merge");
        assert_eq!(merged.custom_values, vec![1.0, 2.0, 4.0]);
        assert_eq!(merged.positive_buckets, vec![5.0, 7.0, 9.0]);

        let different_bounds = custom(&[1.0, 3.0, 5.0], &[1.0, 2.0, 3.0]);
        assert!(
            sum_histograms([&a, &different_bounds].into_iter()).is_none(),
            "custom-buckets members with different bounds must not merge by index"
        );

        let plus_zero = custom(&[0.0, 1.0], &[1.0, 2.0]);
        let minus_zero = custom(&[-0.0, 1.0], &[1.0, 2.0]);
        assert!(
            sum_histograms([&plus_zero, &minus_zero].into_iter()).is_none(),
            "bounds differing only in the sign of zero are different bounds"
        );
    }

    /// Issue #1851: the same bounds comparison on the `rate`/`increase`/`delta`
    /// window reducer, where the bounds can change mid-window. The signed-zero
    /// pair pins the bit-pattern comparison here too, and the matching-bounds
    /// case pins that an ordinary counter window still reduces.
    #[test]
    fn rate_drops_custom_buckets_window_with_different_bounds() {
        let first = custom(&[1.0, 2.0, 4.0], &[1.0, 2.0, 3.0]);
        let second = custom(&[1.0, 2.0, 4.0], &[2.0, 4.0, 6.0]);
        let reduced = histogram_rate(&[(0, first.clone()), (1_000_000_000, second)], true)
            .expect("matching bounds must reduce");
        assert_eq!(reduced.positive_buckets, vec![1.0, 2.0, 3.0]);

        let rebounded = custom(&[1.0, 3.0, 5.0], &[2.0, 4.0, 6.0]);
        assert!(
            histogram_rate(&[(0, first), (1_000_000_000, rebounded)], true).is_none(),
            "a window whose custom bounds change must not difference by index"
        );

        let plus_zero = custom(&[0.0, 1.0], &[1.0, 2.0]);
        let minus_zero = custom(&[-0.0, 1.0], &[2.0, 4.0]);
        assert!(
            histogram_rate(&[(0, plus_zero), (1_000_000_000, minus_zero)], true).is_none(),
            "bounds differing only in the sign of zero are different bounds"
        );
    }

    /// Issue #1851, the fourth site of the same class: `detect_reset` compares
    /// per-bucket populations by ABSOLUTE INDEX, so two custom-buckets values
    /// with different boundaries were compared bucket-for-bucket across two
    /// unrelated value ranges. `resets` is the only caller that still reaches
    /// this shape (`histogram_rate` and `instant_value_hist` drop a
    /// differing-bounds window before any reset detection), and it read the
    /// boundary change as "no reset" whenever the raw counts happened not to
    /// shrink at any index. Differing bounds are now a reset, the same answer
    /// the exponential/custom mix one line above gets. The flipped assertion
    /// is the `rebounded` case: without the bounds check it is `false`.
    #[test]
    fn detect_reset_treats_a_custom_bucket_boundary_change_as_a_reset() {
        let prev = custom(&[1.0, 2.0, 4.0], &[1.0, 2.0, 3.0]);
        let grown = custom(&[1.0, 2.0, 4.0], &[2.0, 4.0, 6.0]);
        assert!(
            !grown.detect_reset(&prev),
            "matching bounds with every bucket grown is not a reset"
        );

        let rebounded = custom(&[1.0, 3.0, 5.0], &[2.0, 4.0, 6.0]);
        assert!(
            rebounded.detect_reset(&prev),
            "a boundary change makes the per-index comparison meaningless, so \
             it is reported as a reset rather than compared"
        );

        let minus_zero = custom(&[-0.0, 1.0], &[2.0, 4.0]);
        let plus_zero = custom(&[0.0, 1.0], &[1.0, 2.0]);
        assert!(
            minus_zero.detect_reset(&plus_zero),
            "bounds differing only in the sign of zero are different bounds"
        );
    }

    #[test]
    fn intersect_custom_bucket_bounds_keeps_only_shared_boundaries() {
        assert_eq!(
            intersect_custom_bucket_bounds(&[1.0, 2.0, 4.0], &[1.0, 3.0, 5.0]),
            vec![1.0]
        );
        assert_eq!(
            intersect_custom_bucket_bounds(&[1.0, 2.0, 3.0], &[1.0, 2.0, 3.0]),
            vec![1.0, 2.0, 3.0]
        );
        assert!(intersect_custom_bucket_bounds(&[1.0], &[2.0]).is_empty());
    }

    /// Issue #1700 third fix round: two custom-buckets histograms with differing
    /// bounds re-bucket onto the intersection of their bounds and merge
    /// (Prometheus' `addCustomBucketsWithMismatches`). `[1,2,4] counts [1,2,3]`
    /// plus `[1,3,5] counts [1,2,3]` share only boundary `1`; every count above
    /// `1` lands in the `+Inf` overflow bucket. The result carries bounds `[1]`,
    /// bucket at bound 1 holding `1 + 1 = 2`, overflow holding
    /// `(2 + 3) + (2 + 3) = 10`.
    #[test]
    fn combine_custom_reconciled_merges_on_intersected_bounds() {
        let mut a = FloatHistogram {
            counter_reset_hint: ResetHint::Unknown,
            scale: CUSTOM_BUCKETS_SCALE,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count: 6.0,
            sum: 12.0,
            positive_spans: vec![Span {
                offset: 1,
                length: 3,
            }],
            positive_buckets: vec![1.0, 2.0, 3.0],
            negative_spans: Vec::new(),
            negative_buckets: Vec::new(),
            custom_values: vec![1.0, 2.0, 4.0],
        };
        let b = FloatHistogram {
            custom_values: vec![1.0, 3.0, 5.0],
            ..a.clone()
        };

        let collision = a.combine_custom_reconciled(&b, 1.0);
        assert!(!collision);
        assert_eq!(a.custom_values, vec![1.0]);
        assert_eq!(
            a.positive_spans,
            vec![Span {
                offset: 1,
                length: 2
            }]
        );
        assert_eq!(a.positive_buckets, vec![2.0, 10.0]);
        assert_eq!(a.count, 12.0);
        assert_eq!(a.observation_sum(), 24.0);
    }

    /// Issue #1700 third fix round: `combine` reports a counter-reset collision
    /// (Prometheus' `adjustCounterReset`) when one operand's hint is
    /// `CounterReset` and the other's is `NotCounterReset`, and nothing else.
    #[test]
    fn counter_reset_collision_flag_is_set_only_on_conflicting_hints() {
        let mk = |hint: ResetHint| {
            let mut h = positive(0, 1, &[1.0], 2.0);
            h.counter_reset_hint = hint;
            h
        };
        assert!(mk(ResetHint::Yes).add_assign(&mk(ResetHint::No)));
        assert!(mk(ResetHint::No).add_assign(&mk(ResetHint::Yes)));
        assert!(mk(ResetHint::No).sub_assign(&mk(ResetHint::Yes)));
        assert!(!mk(ResetHint::Unknown).add_assign(&mk(ResetHint::Yes)));
        assert!(!mk(ResetHint::Yes).add_assign(&mk(ResetHint::Yes)));
        assert!(!mk(ResetHint::Gauge).add_assign(&mk(ResetHint::No)));
    }

    /// Issue #1700 fourth fix round: two operands whose zero thresholds already
    /// match skip the reconcile entirely, so nothing was folded into the zero
    /// count and the merge must keep every bucket the threshold only cuts
    /// through. The threshold here is 0.001, the shape the ravel-otlp and
    /// ravel-bench fixtures carry, which is not a power of two and so lands
    /// strictly inside bucket -9, covering (2^-10, 2^-9].
    #[test]
    fn combine_keeps_a_bucket_straddling_an_unreconciled_zero_threshold() {
        let mut a = positive(0, -9, &[4.0], 0.006);
        a.zero_threshold = 0.001;
        let b = a.clone();

        assert_eq!(a.bucket_bound(-10), 0.0009765625, "2^-10");
        assert_eq!(a.bucket_bound(-9), 0.001953125, "2^-9");
        assert!(
            a.bucket_bound(-10) < a.zero_threshold && a.zero_threshold < a.bucket_bound(-9),
            "the threshold cuts through bucket -9 rather than sitting on a bound"
        );

        a.add_assign(&b);

        assert_eq!(a.count, 8.0, "4 + 4");
        assert_eq!(a.zero_count, 0.0, "nothing folded into the zero bucket");
        assert_eq!(a.zero_threshold, 0.001, "an equal threshold does not move");
        assert_eq!(
            a.positive_spans,
            vec![Span {
                offset: -9,
                length: 1
            }],
            "the straddling bucket keeps its index"
        );
        assert_eq!(a.positive_buckets, vec![8.0], "4 + 4, not dropped");
        let buckets = a.all_buckets();
        assert_eq!(buckets.len(), 1);
        assert_eq!(buckets[0].lower, 0.0009765625);
        assert_eq!(buckets[0].upper, 0.001953125);
        assert_eq!(buckets[0].count, 8.0);
    }

    /// Issue #1700 fourth fix round: a NaN zero threshold survives ingest (no
    /// normalizer validates the field), and `reconcile_zero_buckets` must stay
    /// total on it. Before the fix this hung: its loop condition
    /// `other_zero_threshold != self.zero_threshold` is always true for a NaN,
    /// and both `>` tests inside are always false, so nothing ever moved.
    #[test]
    fn combine_with_a_nan_zero_threshold_terminates() {
        let mut a = positive(0, 1, &[3.0], 6.0);
        a.zero_threshold = f64::NAN;
        a.zero_count = 2.0;
        let b = a.clone();

        a.add_assign(&b);

        assert!(a.zero_threshold.is_nan(), "the threshold is left as it was");
        assert_eq!(a.zero_count, 4.0, "2 + 2, folded from nothing");
        assert_eq!(a.count, 6.0, "3 + 3");
        assert_eq!(
            a.positive_buckets,
            vec![6.0],
            "a threshold that orders against nothing drops no bucket"
        );

        // One NaN side is enough to take the same path.
        let mut c = positive(0, 1, &[3.0], 6.0);
        c.zero_threshold = f64::NAN;
        let d = positive(0, 1, &[3.0], 6.0);
        c.add_assign(&d);
        assert!(c.zero_threshold.is_nan());
        assert_eq!(c.positive_buckets, vec![6.0]);
    }

    /// Issue #1700 fourth fix round: an NHCB pair carrying negative buckets and
    /// a zero count merges all of them. Prometheus' `Histogram.Validate` rejects
    /// such a value so its custom-bucket `Add` never sees one, but
    /// ravel-remote-write admits it; since `count` and `sum` take the whole of
    /// both operands, merging only the positive side would leave the totals
    /// disagreeing with the buckets.
    #[test]
    fn combine_custom_reconciled_merges_the_negative_side_and_the_zero_count() {
        // Differing bounds take the reconciled path. Every side must merge
        // there too, or count and sum would take both operands while the
        // negative buckets and the zero count kept only the receiver's.
        let mut a = FloatHistogram {
            counter_reset_hint: ResetHint::Unknown,
            scale: CUSTOM_BUCKETS_SCALE,
            zero_threshold: 0.0,
            zero_count: 3.0,
            count: 11.0,
            sum: 20.0,
            // NHCB indices are 1-based: index 1 is the bucket whose upper
            // bound is custom_values[0].
            positive_spans: vec![Span {
                offset: 1,
                length: 3,
            }],
            positive_buckets: vec![1.0, 1.0, 1.0],
            negative_spans: vec![Span {
                offset: 1,
                length: 1,
            }],
            negative_buckets: vec![5.0],
            custom_values: vec![1.0, 2.0, 4.0],
        };
        let b = FloatHistogram {
            zero_count: 1.0,
            count: 15.0,
            sum: 10.0,
            positive_buckets: vec![2.0, 2.0, 2.0],
            negative_buckets: vec![7.0],
            custom_values: vec![1.0, 3.0, 5.0],
            ..a.clone()
        };

        let collision = a.combine_custom_reconciled(&b, 1.0);

        assert!(!collision);
        assert_eq!(a.custom_values, vec![1.0], "the intersection of the bounds");
        assert_eq!(
            a.negative_buckets,
            vec![12.0],
            "5 + 7 on the intersected bound"
        );
        assert_eq!(
            a.negative_spans,
            vec![Span {
                offset: 1,
                length: 1
            }]
        );
        assert_eq!(a.zero_count, 4.0, "3 + 1");
        assert_eq!(a.count, 26.0, "11 + 15");
        assert_eq!(a.observation_sum(), 30.0, "20 + 10");
    }

    #[test]
    fn combine_custom_buckets_merges_the_negative_side_and_the_zero_count() {
        let mut a = FloatHistogram {
            counter_reset_hint: ResetHint::Unknown,
            scale: CUSTOM_BUCKETS_SCALE,
            zero_threshold: 0.0,
            zero_count: 3.0,
            count: 11.0,
            sum: 20.0,
            positive_spans: vec![Span {
                offset: 1,
                length: 2,
            }],
            positive_buckets: vec![1.0, 2.0],
            negative_spans: vec![Span {
                offset: 1,
                length: 1,
            }],
            negative_buckets: vec![5.0],
            custom_values: vec![1.0, 2.0],
        };
        let b = FloatHistogram {
            zero_count: 1.0,
            count: 15.0,
            sum: 10.0,
            positive_buckets: vec![3.0, 4.0],
            negative_buckets: vec![7.0],
            ..a.clone()
        };

        let collision = a.add_assign(&b);

        assert!(!collision);
        assert_eq!(a.positive_buckets, vec![4.0, 6.0], "1+3 and 2+4");
        assert_eq!(a.negative_buckets, vec![12.0], "5 + 7");
        assert_eq!(
            a.negative_spans,
            vec![Span {
                offset: 1,
                length: 1
            }]
        );
        assert_eq!(a.zero_count, 4.0, "3 + 1");
        assert_eq!(a.count, 26.0, "11 + 15");
        assert_eq!(a.observation_sum(), 30.0, "20 + 10");
        assert_eq!(a.custom_values, vec![1.0, 2.0], "the bounds are unchanged");
    }
}
