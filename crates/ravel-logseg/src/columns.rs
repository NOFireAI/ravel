//! The column set a scan needs decoded (ADR-0087 decision 3).
//!
//! The block decode (`decode_v4_block_with` in the reader, then
//! [`crate::block::read_block_pages_with_dicts`]) takes raw column ids, but a caller
//! outside this crate cannot know a dynamic attribute's column id: ids are
//! assigned per object by its FIELD_DIR. [`ColumnSelection`] is the caller-facing
//! form -- fixed columns by name, dynamic columns by *attribute* name -- which
//! [`RlogReader`](crate::RlogReader) resolves against the object it opened.
//!
//! Two columns are in every resolved selection, whatever the selection says:
//! `ts` and `stream_ref`. Every predicate evaluation path and every rebuilt
//! record needs them (`ts` for the exact ts-range re-check, `stream_ref` to
//! resolve a record back to its stream identity and its resource/scope
//! attributes), so naming them would be noise and forgetting them would be a
//! bug.
//!
//! One opt-in narrows `ts` per block: [`ColumnSelection::with_ts_on_demand`].
//! Under it a scan reads a block without its `ts` pages exactly when
//! [`ColumnSelection::block_reads_ts`] is false, which needs the block's
//! SKIP_IDX ts bounds (well-formed, `min <= max`) to lie inside the scan's ts
//! window, so no row of that block can fail the window; every other block
//! still reads `ts` and re-checks it per row. The opt-in has no effect on a
//! selection that decodes every column, that names `ts` itself
//! ([`ColumnSelection::with_ts`], for a caller whose output reads `ts`
//! values), or that names `observed_ts` (a tag 11 `observed_ts` page copies
//! the decoded `ts`, ADR-0087's ts on demand amendment).
//! [`ColumnSelection::resolve`] is unchanged by it: the resolved set stays the
//! widest a scan may read, `ts` included.
//!
//! A record's resource and scope attributes are *not* a block column at all:
//! they live in STREAM_DIR and are reached through `stream_ref`. They therefore
//! cost nothing to keep and are always present in a rebuilt record, however
//! narrow the selection.

use std::collections::{BTreeSet, HashSet};

use crate::field_dir::FieldDir;
use crate::record::{
    COL_ATTRS_RAW, COL_BODY, COL_FLAGS, COL_OBSERVED_TS, COL_SEVERITY_NUM, COL_SEVERITY_TEXT,
    COL_SPAN_ID, COL_STREAM_REF, COL_TRACE_ID, COL_TS,
};

/// Which columns a scan needs decoded from each block.
///
/// Build one with [`ColumnSelection::all`] (today's behavior: decode
/// everything) or [`ColumnSelection::fixed_only`] plus the `with_*` builders.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ColumnSelection {
    /// Decode every column in the block, ignoring every other field here.
    all: bool,
    /// Decode every dynamic attribute column plus the `attrs_raw` overflow.
    all_attrs: bool,
    /// Explicitly requested fixed column ids. `ts` and `stream_ref` are
    /// resolved whether named or not; `ts` is here only through
    /// [`Self::with_ts`], which turns ts on demand off.
    fixed: BTreeSet<u32>,
    /// Requested dynamic attribute names, resolved per object against FIELD_DIR.
    attrs: BTreeSet<String>,
    /// Read `ts` only in blocks whose bounds the scan window does not contain
    /// ([`Self::with_ts_on_demand`]).
    ts_on_demand: bool,
}

impl ColumnSelection {
    /// Decode every column, exactly as the reader did before column projection
    /// existed. This is what compaction's ranged reader and
    /// [`RlogReader::scan_pruned`](crate::RlogReader::scan_pruned) use.
    #[must_use]
    pub fn all() -> Self {
        ColumnSelection {
            all: true,
            all_attrs: false,
            fixed: BTreeSet::new(),
            attrs: BTreeSet::new(),
            ts_on_demand: false,
        }
    }

    /// The narrowest selection: `ts` and `stream_ref` only. Add what the query
    /// needs with the `with_*` builders.
    #[must_use]
    pub fn fixed_only() -> Self {
        ColumnSelection {
            all: false,
            all_attrs: false,
            fixed: BTreeSet::new(),
            attrs: BTreeSet::new(),
            ts_on_demand: false,
        }
    }

    /// True when this selection decodes every column.
    #[must_use]
    pub fn is_all(&self) -> bool {
        self.all
    }

    /// True when this selection decodes every dynamic attribute column (either
    /// because it decodes everything, or because a query referenced the merged
    /// `attrs` view).
    #[must_use]
    pub fn wants_all_attrs(&self) -> bool {
        self.all || self.all_attrs
    }

    /// Name `ts` as a column the caller's output or row filter reads, so a
    /// scan reads it in every block. Without [`Self::with_ts_on_demand`] this
    /// changes nothing, since `ts` is resolved either way; with it, it turns
    /// the opt-in off ([`Self::reads_ts_on_demand`]).
    #[must_use]
    pub fn with_ts(self) -> Self {
        self.with_fixed(COL_TS)
    }

    /// True when the caller named `ts` ([`Self::with_ts`]) or the selection
    /// decodes every column: a scan with it reads `ts` in every block.
    #[must_use]
    pub fn wants_ts(&self) -> bool {
        self.all || self.fixed.contains(&COL_TS)
    }

    /// Decode `observed_ts`.
    #[must_use]
    pub fn with_observed_ts(self) -> Self {
        self.with_fixed(COL_OBSERVED_TS)
    }

    /// Decode `severity_num`.
    #[must_use]
    pub fn with_severity_num(self) -> Self {
        self.with_fixed(COL_SEVERITY_NUM)
    }

    /// Decode `severity_text`.
    #[must_use]
    pub fn with_severity_text(self) -> Self {
        self.with_fixed(COL_SEVERITY_TEXT)
    }

    /// Decode `body`.
    #[must_use]
    pub fn with_body(self) -> Self {
        self.with_fixed(COL_BODY)
    }

    /// Decode `trace_id`.
    #[must_use]
    pub fn with_trace_id(self) -> Self {
        self.with_fixed(COL_TRACE_ID)
    }

    /// Decode `span_id`.
    #[must_use]
    pub fn with_span_id(self) -> Self {
        self.with_fixed(COL_SPAN_ID)
    }

    /// Decode `flags`.
    #[must_use]
    pub fn with_flags(self) -> Self {
        self.with_fixed(COL_FLAGS)
    }

    /// Decode the dynamic column(s) carrying attribute `name`, plus the
    /// `attrs_raw` overflow column (a record can carry the attribute there
    /// instead of in a column, and the two are indistinguishable to a caller
    /// naming a key).
    ///
    /// A name can map to more than one column id: FIELD_DIR keys a column by
    /// `(name, type)`, so the same key seen with a string value and an integer
    /// value in one object occupies two columns. All of them are decoded.
    #[must_use]
    pub fn with_attr(mut self, name: impl Into<String>) -> Self {
        self.attrs.insert(name.into());
        self
    }

    /// Decode every dynamic attribute column plus `attrs_raw`. This is what a
    /// query that needs the whole SQL `attrs` map resolves to, including
    /// `SELECT *`, because the merged map's contract is that every key is
    /// present.
    ///
    /// A query whose every `attrs` reference is a literal-key subscript
    /// resolves a narrower set instead, one column per key plus `attrs_raw`
    /// (ADR-0087 as amended 2026-09-14; the planner side is
    /// `ravel_sql::attrs_per_key`). Anything that cannot be proved to be only
    /// literal-key reads still lands here.
    #[must_use]
    pub fn with_all_attrs(mut self) -> Self {
        self.all_attrs = true;
        self
    }

    /// Read `ts` on demand: a scan with this selection reads a block without
    /// its `ts` pages when [`Self::block_reads_ts`] says the block's bounds
    /// make the per-row ts re-check redundant, and reads it in every other
    /// block. Ignored by a selection that decodes every column, names `ts`
    /// ([`Self::with_ts`]) or names `observed_ts` (see
    /// [`Self::reads_ts_on_demand`]).
    ///
    /// A block read without `ts` has no `ts` column: the columnar view returns
    /// `None` for every row's `ts`. A caller whose output or row filter reads
    /// `ts` values must therefore also name `ts` with [`Self::with_ts`]; the
    /// scan's own `TsRange` arms need no such naming.
    ///
    /// The record exit ([`BlockScan::next_block`](crate::BlockScan::next_block))
    /// refuses a scan under this flag, since a rebuilt record carries `ts`.
    #[must_use]
    pub fn with_ts_on_demand(mut self) -> Self {
        self.ts_on_demand = true;
        self
    }

    /// True when the scan may leave `ts` unread in some blocks: the flag is
    /// set, the selection is not [`Self::all`], and it names neither `ts`
    /// ([`Self::wants_ts`]) nor `observed_ts`.
    #[must_use]
    pub fn reads_ts_on_demand(&self) -> bool {
        self.ts_on_demand && !self.wants_ts() && !self.fixed.contains(&COL_OBSERVED_TS)
    }

    /// Whether a scan with this selection reads `ts` for a block whose stored
    /// SKIP_IDX bounds are `block` (`(min_ts, max_ts)`), under the scan's
    /// inclusive ts window `window` (`(min, max)`).
    ///
    /// False only when [`Self::reads_ts_on_demand`] holds, the bounds are
    /// well-formed (`block.0 <= block.1`), and the window contains them
    /// (`window.0 <= block.0` and `block.1 <= window.1`). True in every other
    /// case, so stored bounds with min above max always read `ts`.
    #[must_use]
    pub fn block_reads_ts(&self, window: (i64, i64), block: (i64, i64)) -> bool {
        !(self.reads_ts_on_demand() && Self::bounds_inside(window, block))
    }

    /// Whether well-formed block bounds lie inside an inclusive window: the
    /// bounds half of [`Self::block_reads_ts`], shared with the scan.
    pub(crate) fn bounds_inside(window: (i64, i64), block: (i64, i64)) -> bool {
        block.0 <= block.1 && window.0 <= block.0 && block.1 <= window.1
    }

    fn with_fixed(mut self, column_id: u32) -> Self {
        self.fixed.insert(column_id);
        self
    }

    /// The explicitly requested fixed column ids.
    pub(crate) fn fixed_ids(&self) -> &BTreeSet<u32> {
        &self.fixed
    }

    /// The requested dynamic attribute names.
    pub(crate) fn attr_names(&self) -> &BTreeSet<String> {
        &self.attrs
    }

    /// Resolve to the concrete block column ids for one object, or `None` when
    /// every column is wanted (which the block decode,
    /// [`crate::block::read_block_pages_with_dicts`], takes as "no filter").
    ///
    /// The set includes `ts` with or without [`Self::with_ts_on_demand`]: it
    /// is the widest set a scan may read, and the scan narrows it per block.
    ///
    /// Public because ADR-0699 decision 5 makes this selection a *fetch*
    /// selection as well as a decode one: `ravel-query`'s version-4 fetcher
    /// turns the resolved ids into the column chunks it reads by range, and it
    /// must resolve them the same way the decode does or it would fetch a
    /// different set of pages than the reader goes on to interpret.
    pub fn resolve(&self, field_dir: &FieldDir) -> Option<HashSet<u32>> {
        if self.all {
            return None;
        }
        let mut out: HashSet<u32> = HashSet::new();
        // Always needed: the exact ts re-check and the stream-identity lookup.
        // `ts` has a second reason: a tag-11 `observed_ts` page copies the
        // already-decoded `ts` column, so a projection without `ts` would turn
        // every read of such a page into `Corrupted`.
        out.insert(COL_TS);
        out.insert(COL_STREAM_REF);
        out.extend(self.fixed.iter().copied());
        if self.all_attrs {
            out.insert(COL_ATTRS_RAW);
            out.extend(field_dir.entries().iter().map(|e| e.column_id));
        } else if !self.attrs.is_empty() {
            // An attribute named here may live in a dynamic column or have
            // overflowed into `attrs_raw`; both must be readable.
            out.insert(COL_ATTRS_RAW);
            for e in field_dir.entries() {
                if self.attrs.contains(&e.name) {
                    out.insert(e.column_id);
                }
            }
        }
        Some(out)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::record::FieldType;
    use crate::writer::{ObjectIdentity, RlogConfig, RlogWriter};
    use crate::{LogRecord, RlogReader};
    use ravel_types::logstream::AttrValue;

    fn dir() -> FieldDir {
        // Build a real object so the FIELD_DIR is the writer's, not a fixture.
        let identity = ObjectIdentity {
            tenant_hash: [0u8; 16],
            shard: 0,
            writer_id: [0u8; 16],
            writer_epoch: 0,
            writer_seq: 0,
        };
        let cfg = RlogConfig::default();
        let mut w = RlogWriter::new(cfg, identity);
        let resource = [("service.name".to_string(), AttrValue::Str("api".into()))];
        let mut rec = LogRecord {
            stream_id: ravel_types::logstream::log_stream_id(&resource, "s", "1", &[]),
            stream_attrs: crate::record::stream_attrs_bytes(&resource, "s", "1", &[]),
            ts_ns: 1,
            observed_ts_ns: 1,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: "b".into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: vec![
                ("k".to_string(), AttrValue::Str("v".into())),
                ("n".to_string(), AttrValue::I64(1)),
            ],
        };
        w.push(rec.clone()).expect("push");
        // Same key with a different value type: two FIELD_DIR columns for "k".
        rec.ts_ns = 2;
        rec.attrs = vec![("k".to_string(), AttrValue::I64(7))];
        w.push(rec).expect("push");
        let bytes = w.finish().expect("finish");
        let reader = RlogReader::new(&bytes, &cfg).expect("open");
        reader.field_dir().clone()
    }

    #[test]
    fn all_resolves_to_no_filter() {
        assert!(ColumnSelection::all().resolve(&dir()).is_none());
        assert!(ColumnSelection::all().is_all());
    }

    #[test]
    fn fixed_only_still_keeps_ts_and_stream_ref() {
        let got = ColumnSelection::fixed_only()
            .resolve(&dir())
            .expect("a filter");
        assert_eq!(got, HashSet::from([COL_TS, COL_STREAM_REF]));
    }

    #[test]
    fn named_fixed_columns_are_added() {
        let got = ColumnSelection::fixed_only()
            .with_body()
            .with_flags()
            .resolve(&dir())
            .expect("a filter");
        assert_eq!(
            got,
            HashSet::from([COL_TS, COL_STREAM_REF, COL_BODY, COL_FLAGS])
        );
    }

    #[test]
    fn one_attr_name_resolves_to_every_column_id_for_that_name_plus_overflow() {
        let field_dir = dir();
        let want: HashSet<u32> = field_dir
            .entries()
            .iter()
            .filter(|e| e.name == "k")
            .map(|e| e.column_id)
            .collect();
        // The fixture writes `k` as both Str and I64, so this is the
        // multi-column case, not a single-column one.
        assert_eq!(
            want.len(),
            2,
            "fixture must exercise two columns for one key"
        );
        assert!(field_dir.column("k", FieldType::Str).is_some());
        assert!(field_dir.column("k", FieldType::I64).is_some());

        let got = ColumnSelection::fixed_only()
            .with_attr("k")
            .resolve(&field_dir)
            .expect("a filter");
        let mut expect = want;
        expect.extend([COL_TS, COL_STREAM_REF, COL_ATTRS_RAW]);
        assert_eq!(got, expect);
        // `n` is a different key and is not decoded.
        let n = field_dir.column("n", FieldType::I64).expect("n column");
        assert!(!got.contains(&n.column_id));
    }

    #[test]
    fn ts_on_demand_leaves_resolve_unchanged() {
        let field_dir = dir();
        for base in [
            ColumnSelection::fixed_only(),
            ColumnSelection::fixed_only().with_body().with_attr("k"),
            ColumnSelection::fixed_only().with_observed_ts(),
            ColumnSelection::fixed_only().with_all_attrs(),
        ] {
            let flagged = base.clone().with_ts_on_demand();
            let got = flagged.resolve(&field_dir).expect("a filter");
            assert_eq!(Some(got.clone()), base.resolve(&field_dir));
            assert!(got.contains(&COL_TS), "ts stays in the widest set");
        }
        assert!(
            ColumnSelection::all()
                .with_ts_on_demand()
                .resolve(&field_dir)
                .is_none()
        );
    }

    #[test]
    fn reads_ts_on_demand_only_for_a_flagged_narrow_selection_without_observed_ts() {
        assert!(!ColumnSelection::fixed_only().reads_ts_on_demand());
        assert!(
            ColumnSelection::fixed_only()
                .with_body()
                .with_ts_on_demand()
                .reads_ts_on_demand()
        );
        assert!(
            !ColumnSelection::all()
                .with_ts_on_demand()
                .reads_ts_on_demand()
        );
        assert!(
            !ColumnSelection::fixed_only()
                .with_observed_ts()
                .with_ts_on_demand()
                .reads_ts_on_demand()
        );
        assert!(
            !ColumnSelection::fixed_only()
                .with_ts_on_demand()
                .with_observed_ts()
                .reads_ts_on_demand()
        );
    }

    #[test]
    fn naming_ts_turns_ts_on_demand_off_and_leaves_resolve_unchanged() {
        let field_dir = dir();
        let named = ColumnSelection::fixed_only()
            .with_body()
            .with_ts()
            .with_ts_on_demand();
        assert!(named.wants_ts());
        assert!(!named.reads_ts_on_demand());
        assert!(named.block_reads_ts((0, 100), (10, 20)));
        // Builder order does not matter.
        assert!(
            !ColumnSelection::fixed_only()
                .with_ts_on_demand()
                .with_ts()
                .reads_ts_on_demand()
        );
        assert_eq!(
            named.resolve(&field_dir),
            ColumnSelection::fixed_only().with_body().resolve(&field_dir)
        );
        assert!(ColumnSelection::all().wants_ts());
        assert!(!ColumnSelection::fixed_only().wants_ts());
        assert!(
            !ColumnSelection::fixed_only()
                .with_ts_on_demand()
                .wants_ts()
        );
    }

    #[test]
    fn block_reads_ts_is_false_only_for_well_formed_bounds_inside_the_window() {
        let on = ColumnSelection::fixed_only().with_ts_on_demand();
        // Contained, including both inclusive edges.
        assert!(!on.block_reads_ts((0, 100), (10, 20)));
        assert!(!on.block_reads_ts((10, 20), (10, 20)));
        assert!(!on.block_reads_ts((i64::MIN, i64::MAX), (5, 5)));
        // One nanosecond short at either edge.
        assert!(on.block_reads_ts((11, 20), (10, 20)));
        assert!(on.block_reads_ts((10, 19), (10, 20)));
        // Disjoint and overlapping.
        assert!(on.block_reads_ts((30, 40), (10, 20)));
        assert!(on.block_reads_ts((15, 40), (10, 20)));
        // Stored bounds with min above max, even under the widest window.
        assert!(on.block_reads_ts((i64::MIN, i64::MAX), (21, 20)));
        assert!(on.block_reads_ts((0, 100), (1, 0)));
        // Every selection the flag does not apply to reads ts everywhere.
        for sel in [
            ColumnSelection::fixed_only(),
            ColumnSelection::all().with_ts_on_demand(),
            ColumnSelection::fixed_only()
                .with_observed_ts()
                .with_ts_on_demand(),
            ColumnSelection::fixed_only().with_ts().with_ts_on_demand(),
        ] {
            assert!(sel.block_reads_ts((0, 100), (10, 20)), "{sel:?}");
        }
    }

    #[test]
    fn all_attrs_resolves_to_every_dynamic_column_plus_overflow() {
        let field_dir = dir();
        let got = ColumnSelection::fixed_only()
            .with_all_attrs()
            .resolve(&field_dir)
            .expect("a filter");
        assert!(got.contains(&COL_ATTRS_RAW));
        for e in field_dir.entries() {
            assert!(got.contains(&e.column_id), "missing column {}", e.column_id);
        }
        assert!(
            ColumnSelection::fixed_only()
                .with_all_attrs()
                .wants_all_attrs()
        );
    }
}
