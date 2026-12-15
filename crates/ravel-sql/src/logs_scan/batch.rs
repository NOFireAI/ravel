use super::*;
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::ToByteSlice;
use ravel_logseg::Validity;
use ravel_logseg::decoded_cache::{MemoSource, ReservationCell, StrBuffers, ValuesMemo};

/// Decode a slice of records into one [`RecordBatch`] over `schema`, which is
/// `logs_schema_with_declared(&declared)` projected by `projection`.
///
/// Only the projected columns are built. A column the query did not ask for is
/// never materialized here, which is the second half of the projection story:
/// the reader does not decode its pages ([`resolve_columns`]) and this does not
/// allocate an Arrow array for it. `attrs` is the expensive one to skip -- at a
/// hundred attributes a row it dominated the batch's footprint even for
/// `COUNT(*)`, which projects nothing at all.
///
/// The merged attribute view ([`merged_attrs`]) is computed **once per record**
/// (ADR-0090 decision 5) into `merged`, shared by the `attrs` map arm and every
/// declared-column arm, rather than decoded again per declared column. A
/// declared column (schema index >= [`FIRST_DECLARED_COL`]) is built as a
/// native typed Arrow array from that precomputed view via [`find_attr`]:
/// NULL for an absent key or a variant that does not match the declared type,
/// never a cast (ADR-0090 decision 7), with the one `bytes` normalization of a
/// `List`/`Map` value through [`canonical_value_bytes`].
pub(super) fn build_batch(
    records: &[LogRecord],
    schema: SchemaRef,
    projection: &[usize],
    declared: &[DeclaredColumn],
    attr_keys: &[String],
    full_len: usize,
    row_refs: Option<RowRefRange>,
) -> DFResult<RecordBatch> {
    // Precompute the merged attribute view once per record when any projected
    // column needs it -- the `attrs` map or any declared typed column. Hoisted
    // out of the per-column loop so a query projecting `attrs` and several
    // declared columns decodes each record's stream_attrs blob exactly once.
    let needs_merged = projection
        .iter()
        .any(|&i| i == LOG_COL_ATTRS || i >= FIRST_DECLARED_COL);
    let merged: Vec<Vec<(String, AttrValue)>> = if needs_merged {
        let mut v = Vec::with_capacity(records.len());
        for r in records {
            v.push(merged_attrs(r)?);
        }
        v
    } else {
        Vec::new()
    };
    let keys = KeyCells::resolve(projection, declared, attr_keys, full_len, &merged);

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(projection.len());
    for &i in projection {
        let array: ArrayRef = match i {
            LOG_COL_TS => Arc::new(TimestampNanosecondArray::from(
                records.iter().map(|r| r.ts_ns).collect::<Vec<_>>(),
            )),
            LOG_COL_OBSERVED_TS => Arc::new(TimestampNanosecondArray::from(
                records.iter().map(|r| r.observed_ts_ns).collect::<Vec<_>>(),
            )),
            LOG_COL_SEVERITY_NUM => Arc::new(UInt8Array::from(
                records.iter().map(|r| r.severity_num).collect::<Vec<_>>(),
            )),
            LOG_COL_SEVERITY_TEXT => Arc::new(StringArray::from(
                records
                    .iter()
                    .map(|r| r.severity_text.as_str())
                    .collect::<Vec<_>>(),
            )),
            LOG_COL_BODY => Arc::new(StringArray::from(
                records.iter().map(|r| r.body.as_str()).collect::<Vec<_>>(),
            )),
            LOG_COL_TRACE_ID => {
                let mut trace =
                    FixedSizeBinaryBuilder::with_capacity(records.len(), TRACE_ID_WIDTH);
                for r in records {
                    match &r.trace_id {
                        Some(id) => trace.append_value(id).map_err(|e| {
                            SqlError::Internal(format!("trace_id array build: {e}"))
                        })?,
                        None => trace.append_null(),
                    }
                }
                Arc::new(trace.finish())
            }
            LOG_COL_SPAN_ID => {
                let mut span = FixedSizeBinaryBuilder::with_capacity(records.len(), SPAN_ID_WIDTH);
                for r in records {
                    match &r.span_id {
                        Some(id) => span
                            .append_value(id)
                            .map_err(|e| SqlError::Internal(format!("span_id array build: {e}")))?,
                        None => span.append_null(),
                    }
                }
                Arc::new(span.finish())
            }
            LOG_COL_FLAGS => Arc::new(UInt32Array::from(
                records.iter().map(|r| r.flags).collect::<Vec<_>>(),
            )),
            // `attrs` map: each record's stream-identity (resource + scope)
            // attributes merged with its dynamic per-record attributes, values
            // rendered to text. DataFusion's mandatory `Inexact` residual
            // re-applies `attrs['k'] = 'v'` against this column, and that
            // residual is the sole exactness mechanism, so the column must carry
            // the fully merged view. Populating it from `r.attrs` alone silently
            // dropped every record whose matched attribute was a genuine
            // resource attribute (ADR-0033 amendment). See `merged_attrs`.
            LOG_COL_ATTRS => {
                let mut attrs = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
                for row in &merged {
                    for (k, v) in row {
                        attrs.keys().append_value(k);
                        attrs.values().append_value(attr_value_to_string(v));
                    }
                    attrs
                        .append(true)
                        .map_err(|e| SqlError::Internal(format!("attrs map build: {e}")))?;
                }
                Arc::new(attrs.finish())
            }
            // A synthetic per-key attribute column (issue #1768): index
            // >= full_len selects `attr_keys[i - full_len]`, rendered as `Utf8`
            // straight from the merged view with the map's own rules. This is
            // the row-path (attrs_raw fallback) sibling of the columnar
            // [`build_attr_key_columnar_array`], and it renders each value with
            // the same [`attr_value_to_string`] the `attrs` map arm above uses,
            // so the divergence from a declared column (a non-`Str` value under
            // a `Str` declaration renders as text here, reads NULL there) is
            // reproduced exactly.
            other if other >= full_len => match attr_keys.get(other - full_len) {
                Some(key) => match keys.as_ref().and_then(|k| k.column(other)) {
                    Some(values) => attr_key_values_array(values.iter().copied()),
                    None => attr_key_column_array(key, &merged),
                },
                None => {
                    return Err(DataFusionError::Internal(format!(
                        "logs scan projection index {other} out of range"
                    )));
                }
            },
            // A declared typed attribute column (ADR-0090 decisions 5-7):
            // index >= FIRST_DECLARED_COL selects `declared[i - FIRST_DECLARED_COL]`.
            // The declared key is still present in the `attrs` map arm above
            // (decision 6, keys stay in the map); this arm additionally
            // materializes it as a native typed column from the same merged
            // view.
            other => match other
                .checked_sub(FIRST_DECLARED_COL)
                .and_then(|k| declared.get(k))
            {
                Some(dc) => match keys.as_ref().and_then(|k| k.column(other)) {
                    Some(values) => declared_values_array(dc, values.iter().copied()),
                    None => declared_column_array(dc, &merged),
                },
                None => {
                    return Err(DataFusionError::Internal(format!(
                        "logs scan projection index {other} out of range"
                    )));
                }
            },
        };
        columns.push(array);
    }
    if let Some(range) = row_refs {
        columns.push(row_ref_array(range, records.len())?);
    }
    debug_assert_eq!(schema.fields().len(), columns.len());
    // The row count is carried explicitly: an empty projection (what a bare
    // `COUNT(*)` asks for, and the cheapest case this change exists to make
    // work) has no column to infer it from, and inferring zero rows there would
    // silently lose every row.
    let options = RecordBatchOptions::new().with_row_count(Some(records.len()));
    RecordBatch::try_new_with_options(schema, columns, &options).map_err(DataFusionError::from)
}

/// Build one declared typed attribute column as a native Arrow array from the
/// per-record precomputed merged views (ADR-0090 decisions 5-7).
///
/// For each record, the key is looked up via [`find_attr`] against that record's
/// merged view. A value whose [`AttrValue`] variant matches the declared type is
/// appended natively; every other case -- an absent key, or a present value of a
/// different variant -- appends NULL, never a cast and never an error. The one
/// exception is a `Bytes`-declared column: a `List`/`Map` value is first
/// normalized to its canonical encoding via [`canonical_value_bytes`] (the same
/// function the write path uses in `ravel_logseg::record::resolve_value`), so a
/// value that fit the object's dynamic-column budget and was stored as a `Bytes`
/// column reads identically to the same logical value that overflowed into
/// `attrs_raw` and decoded back as `List`/`Map`.
fn declared_column_array(dc: &DeclaredColumn, merged: &[Vec<(String, AttrValue)>]) -> ArrayRef {
    declared_values_array(dc, merged.iter().map(|row| find_attr(row, &dc.key)))
}

/// [`declared_column_array`] over each row's already-resolved value for the
/// column's key, in row order.
fn declared_values_array<'v>(
    dc: &DeclaredColumn,
    values: impl Iterator<Item = Option<&'v AttrValue>>,
) -> ArrayRef {
    match dc.ty {
        // Dictionary-typed to match the fast path's schema (ADR-0099 decision
        // 5): every batch DataFusion validates carries one type per column, so
        // the row path must produce `Dictionary(Int32, Utf8)` too or every
        // fallback batch (erasure pending, `attrs` projected, an `attrs_raw`
        // page) would fail schema validation at runtime. The builder dedups; a
        // wrong variant or absent key is a NULL cell, never a cast (decision 7).
        DeclaredType::Str => {
            let mut b = StringDictionaryBuilder::<Int32Type>::new();
            for value in values {
                match value {
                    Some(AttrValue::Str(s)) => b.append_value(s),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        DeclaredType::I64 => {
            let mut b = Int64Builder::new();
            for value in values {
                match value {
                    Some(AttrValue::I64(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        DeclaredType::Bool => {
            let mut b = BooleanBuilder::new();
            for value in values {
                match value {
                    Some(AttrValue::Bool(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        DeclaredType::Bytes => {
            let mut b = BinaryBuilder::new();
            for value in values {
                match value {
                    Some(AttrValue::Bytes(bytes)) => b.append_value(bytes),
                    // A record-level `List`/`Map` value that fit the dynamic-
                    // column budget was canonicalized into a `Bytes` column at
                    // write time; one that overflowed decodes back as
                    // `List`/`Map`. Canonicalize the latter here so both storage
                    // locations produce the identical `bytes` value (decision 7).
                    Some(v @ (AttrValue::List(_) | AttrValue::Map(_))) => {
                        b.append_value(canonical_value_bytes(v))
                    }
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
    }
}

/// Build one synthetic per-key attribute column as a `Utf8` array from the
/// per-record precomputed merged views (issue #1768), the row-path sibling of
/// [`build_attr_key_columnar_array`].
///
/// For each record the key is looked up in that record's merged view via
/// [`find_attr`] and rendered to text with [`attr_value_to_string`], exactly as
/// the `attrs` map column renders it; an absent key is NULL. This is what makes
/// `attrs['k']` diverge from a declared `Str` column `"k"` by design: a record
/// holding a non-`Str` value under the key renders as text here (`7`) while the
/// declared column reads NULL. The row path runs only for the `attrs_raw`
/// overflow fallback of an otherwise-columnar query; the common case is
/// [`build_attr_key_columnar_array`].
fn attr_key_column_array(key: &str, merged: &[Vec<(String, AttrValue)>]) -> ArrayRef {
    attr_key_values_array(merged.iter().map(|row| find_attr(row, key)))
}

/// [`attr_key_column_array`] over each row's already-resolved value for the
/// key, in row order.
fn attr_key_values_array<'v>(values: impl Iterator<Item = Option<&'v AttrValue>>) -> ArrayRef {
    let mut b = StringBuilder::new();
    for value in values {
        match value {
            Some(v) => b.append_value(attr_value_to_string(v)),
            None => b.append_null(),
        }
    }
    Arc::new(b.finish())
}

/// The fewest projected key columns (declared typed columns plus synthetic
/// `attrs['k']` columns) for which a row-path batch resolves them with
/// [`KeyCells`] instead of one [`find_attr`] per column. The one-pass
/// resolution looks up every merged entry of a row in a map, which costs about
/// as much as a few linear searches of that row, so a projection naming one or
/// two keys keeps the per-column search.
const ONE_PASS_MIN_KEY_COLUMNS: usize = 4;

/// Each projected key column's value for every row of a row-path batch,
/// resolved in one pass over each row's merged view.
///
/// Per column, a key is a linear [`find_attr`] over the row's merged entries,
/// so a projection of a tenant's whole declared vocabulary (`SELECT *`) costs
/// columns x entries string comparisons per row. Here each merged entry is
/// looked up once. The first entry of a row holding a key wins, the value
/// [`find_attr`] returns; a resource and a scope attribute can share a key.
struct KeyCells<'a> {
    /// Projection index to its key's slot in `cells`. A declared column and an
    /// `attrs['k']` column of the same key share one slot.
    slot_of_column: HashMap<usize, usize>,
    /// `cells[slot][row]`.
    cells: Vec<Vec<Option<&'a AttrValue>>>,
}

impl<'a> KeyCells<'a> {
    /// `None` when the projection names fewer than
    /// [`ONE_PASS_MIN_KEY_COLUMNS`] key columns.
    fn resolve(
        projection: &[usize],
        declared: &[DeclaredColumn],
        attr_keys: &[String],
        full_len: usize,
        merged: &'a [Vec<(String, AttrValue)>],
    ) -> Option<Self> {
        let mut slot_of_key: HashMap<&str, usize> = HashMap::new();
        let mut slot_of_column = HashMap::new();
        for &index in projection {
            let Some(key) = projected_key(index, declared, attr_keys, full_len) else {
                continue;
            };
            let next = slot_of_key.len();
            let slot = *slot_of_key.entry(key).or_insert(next);
            slot_of_column.insert(index, slot);
        }
        if slot_of_column.len() < ONE_PASS_MIN_KEY_COLUMNS {
            return None;
        }
        let mut cells = vec![vec![None; merged.len()]; slot_of_key.len()];
        for (row, entries) in merged.iter().enumerate() {
            for (key, value) in entries {
                if let Some(&slot) = slot_of_key.get(key.as_str())
                    && let Some(cell) = cells.get_mut(slot).and_then(|c| c.get_mut(row))
                    && cell.is_none()
                {
                    *cell = Some(value);
                }
            }
        }
        Some(Self {
            slot_of_column,
            cells,
        })
    }

    /// The resolved values of the column at projection index `index`, in row
    /// order, or `None` for a column that is not a key column.
    fn column(&self, index: usize) -> Option<&[Option<&'a AttrValue>]> {
        let slot = *self.slot_of_column.get(&index)?;
        self.cells.get(slot).map(Vec::as_slice)
    }
}

/// The attribute key the column at projection index `index` reads, mirroring
/// [`build_batch`]'s dispatch: `attr_keys[index - full_len]` at or past
/// `full_len`, else the declared column at `index - FIRST_DECLARED_COL`, else
/// none (a fixed column).
fn projected_key<'k>(
    index: usize,
    declared: &'k [DeclaredColumn],
    attr_keys: &'k [String],
    full_len: usize,
) -> Option<&'k str> {
    if index >= full_len {
        return attr_keys.get(index - full_len).map(String::as_str);
    }
    index
        .checked_sub(FIRST_DECLARED_COL)
        .and_then(|k| declared.get(k))
        .map(|dc| dc.key.as_str())
}

// ---------------------------------------------------------------------------
// Row path from the decoded block (ADR-2773 decision D4)
// ---------------------------------------------------------------------------

/// Each stream's resource and scope attributes, by `stream_ref`, decoded once
/// for a row-path block ([`decode_stream_attrs`]), and the pool bytes charged
/// for them, which the block's holder releases with the block.
#[derive(Default)]
pub(super) struct StreamAttrsCache {
    attrs: HashMap<u32, Vec<(String, AttrValue)>>,
    charged: usize,
}

impl StreamAttrsCache {
    pub(super) fn new() -> Self {
        Self::default()
    }

    /// The pool bytes [`build_row_batch`] charged for the decoded streams.
    pub(super) fn charged(&self) -> usize {
        self.charged
    }
}

/// Heap bytes `attrs` holds: its spine plus each key's and value's payload,
/// the per-attribute terms of [`records_memory`].
fn attrs_memory(attrs: &[(String, AttrValue)], capacity: usize) -> usize {
    capacity * std::mem::size_of::<(String, AttrValue)>()
        + attrs
            .iter()
            .map(|(k, v)| k.len() + attr_value_memory(v))
            .sum::<usize>()
}

/// Bytes a hash table allocates for `capacity` entries of `entry` bytes: a
/// power-of-two bucket count at most 7/8 full, and one control byte per
/// bucket.
fn hash_table_bytes(capacity: usize, entry: usize) -> usize {
    let buckets = match capacity {
        0 => return 0,
        1..=3 => 4,
        4..=7 => 8,
        _ => (capacity.saturating_mul(8) / 7).next_power_of_two(),
    };
    buckets.saturating_mul(entry + 1)
}

/// A row-path chunk's working memory, charged to the scan's reservation and
/// released when the chunk's batch is built or its build fails.
struct ChunkCharge<'r> {
    reservation: &'r MemoryReservation,
    bytes: usize,
}

impl<'r> ChunkCharge<'r> {
    fn new(reservation: &'r MemoryReservation) -> Self {
        Self {
            reservation,
            bytes: 0,
        }
    }

    fn grow(&mut self, bytes: usize) -> DFResult<()> {
        self.reservation.try_grow(bytes)?;
        self.bytes += bytes;
        Ok(())
    }
}

impl Drop for ChunkCharge<'_> {
    fn drop(&mut self) {
        self.reservation.shrink(self.bytes);
    }
}

/// The output shape of a row-path batch and the pending erasure it applies.
#[derive(Clone, Copy)]
pub(super) struct RowBatchShape<'s> {
    pub(super) schema: &'s SchemaRef,
    pub(super) projection: &'s [usize],
    pub(super) declared: &'s [DeclaredColumn],
    pub(super) attr_keys: &'s [String],
    pub(super) full_len: usize,
    pub(super) erasure: &'s [ErasurePredicate],
    /// The object key, for attributing a corrupt `attrs_raw` cell.
    pub(super) key: &'s str,
    /// Counts the rows whose `attrs` map the build materialized
    /// ([`BlockMetrics::attrs_rows_built`]).
    pub(super) attrs_built: &'s Count,
}

#[cfg(test)]
thread_local! {
    /// Rows [`build_row_columns`] ran the attrs merge for on this thread, so a
    /// test can pin that a row filter's first pass merges no row.
    static ROW_MERGES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Rows whose `attrs_raw` cell a row-path build decoded on this thread.
    static ATTRS_RAW_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The view rows a row-path build reads: a chunk `start..end`, or a row
/// filter's survivors, ascending.
#[derive(Clone, Copy)]
enum RowSet<'r> {
    Range(usize, usize),
    List(&'r [usize]),
}

impl RowSet<'_> {
    fn len(&self) -> usize {
        match self {
            RowSet::Range(start, end) => end - start,
            RowSet::List(rows) => rows.len(),
        }
    }

    fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.len()).map(move |n| match self {
            RowSet::Range(start, _) => start + n,
            RowSet::List(rows) => rows.get(n).copied().unwrap_or(usize::MAX),
        })
    }
}

/// Build the batch for surviving rows `start..end` of a row-path block
/// straight from its decoded columns (ADR-2773 decision D4): the batch
/// [`build_batch`] builds over the same rows' records after
/// [`crate::rlog_attrs::retain_unerased`], with no [`LogRecord`] and no
/// per-row attribute `Vec`.
///
/// Each row's merged view is the one [`merged_attrs`] gives: its stream's
/// resource then scope entries (`streams`, decoded once per stream), then each
/// record attribute, in FIELD_DIR order and then `attrs_raw` order,
/// overwriting the first entry with its key or appended. A row erased by
/// `shape.erasure` against its record attributes or that view
/// ([`is_erased_log_row`]) is dropped before any column is built. The
/// `row_refs` positions count the rows kept.
///
/// What this materializes beyond the decoded block is charged to
/// `reservation`, a refusal failing the build with the pool's
/// `ResourcesExhausted`. A stream's decoded attributes are charged into
/// `streams` once each is decoded, and stay charged with the block. A row's
/// decoded `attrs_raw` entries are charged once each row is decoded, before
/// the next, and the merge's working vectors and maps before they are
/// allocated, at the capacity they are allocated with; both are released
/// when this returns.
pub(super) fn build_row_batch(
    block: &RowBlock,
    start: usize,
    end: usize,
    streams: &mut StreamAttrsCache,
    shape: &RowBatchShape<'_>,
    reservation: &MemoryReservation,
    row_refs: Option<RowRefRange>,
) -> DFResult<RecordBatch> {
    let end = end.min(block.view().surviving_count());
    let start = start.min(end);
    let (columns, kept) = build_row_columns(
        block,
        RowSet::Range(start, end),
        streams,
        shape,
        reservation,
        None,
    )?;
    let rows = kept.map_or(end - start, |kept| kept.len());
    let columns = with_row_refs(columns, row_refs, 0..rows)?;
    finish_row_batch(shape.schema, columns, rows)
}

/// What [`build_row_batch_filtered`] built for one chunk.
pub(super) struct FilteredRows {
    /// The chunk's surviving rows in the scan's output schema, or `None` when
    /// erasure and the row filter left none.
    pub(super) batch: Option<RecordBatch>,
    /// The chunk's rows erasure kept, which the row filter then saw; the
    /// chunk's row-ref positions count these.
    pub(super) unerased: usize,
}

/// [`build_row_batch`] followed by `filters`, building the columns the
/// filter does not read only for the rows it keeps (ADR-0093, I64 equality
/// amendment). The first pass ([`build_filter_columns`]) resolves the
/// columns `filters` reads ([`BoundRowFilters::reads`]) over the chunk's
/// unerased rows and runs no attrs merge; the filter runs on that batch,
/// every row it removes is added to `dropped`, and the second pass builds
/// the whole build projection over the survivors only, reusing the first
/// pass's decoded `attrs_raw` cells, so an `attrs` map, an `attrs['k']`
/// column or another declared column is never built for a dropped row and
/// no row is merged or decoded twice
/// (`the_row_filters_first_pass_runs_no_attrs_merge`). The emitted batch
/// holds the rows, values and row refs [`build_row_batch`] then
/// [`BoundRowFilters::apply`] would give
/// (`filter_first_equals_build_then_filter`). A filter that reads the
/// `attrs` map takes a full build as its first pass.
///
/// The first pass's batch and decoded cells stay charged to `reservation`
/// while the second runs; each pass charges its own working memory as
/// [`build_row_batch`] does.
#[allow(clippy::too_many_arguments)]
pub(super) fn build_row_batch_filtered(
    block: &RowBlock,
    start: usize,
    end: usize,
    streams: &mut StreamAttrsCache,
    shape: &RowBatchShape<'_>,
    reservation: &MemoryReservation,
    row_refs: Option<RowRefRange>,
    filters: &BoundRowFilters,
    dropped: &Count,
) -> DFResult<FilteredRows> {
    let end = end.min(block.view().surviving_count());
    let start = start.min(end);
    let reads = filters
        .reads()
        .iter()
        .map(|&i| {
            shape.projection.get(i).copied().ok_or_else(|| {
                DataFusionError::Internal(format!("logs scan row filter column {i} not built"))
            })
        })
        .collect::<DFResult<Vec<_>>>()?;
    let first = RowBatchShape {
        projection: &reads,
        ..*shape
    };
    let mut charge = ChunkCharge::new(reservation);
    let pass = if reads.contains(&LOG_COL_ATTRS) {
        let (columns, kept) = build_row_columns(
            block,
            RowSet::Range(start, end),
            streams,
            &first,
            reservation,
            None,
        )?;
        FilterPass {
            columns,
            kept: kept.unwrap_or_else(|| (start..end).collect()),
            raw: None,
        }
    } else {
        build_filter_columns(block, start, end, streams, &first, reservation, &mut charge)?
    };
    let FilterPass { columns, kept, raw } = pass;
    if kept.is_empty() {
        return Ok(FilteredRows {
            batch: None,
            unerased: 0,
        });
    }
    let narrow = finish_row_batch(filters.read_schema(), columns, kept.len())?;
    charge.grow(narrow.get_array_memory_size() + kept.capacity() * std::mem::size_of::<usize>())?;
    let passed = filters.survivors(narrow)?;
    dropped.add(kept.len() - passed.len());
    if passed.is_empty() {
        return Ok(FilteredRows {
            batch: None,
            unerased: kept.len(),
        });
    }
    charge.grow(passed.capacity() * std::mem::size_of::<usize>() * 2)?;
    let survivors: Vec<usize> = passed
        .iter()
        .filter_map(|&p| kept.get(p).copied())
        .collect();
    let survivor_spans: Option<Vec<(usize, usize)>> = match &raw {
        Some(RawAttrs { spans, .. }) => {
            charge.grow(survivors.len() * std::mem::size_of::<(usize, usize)>())?;
            Some(
                survivors
                    .iter()
                    .map(|&i| {
                        spans.get(i - start).copied().ok_or_else(|| {
                            DataFusionError::Internal(
                                "logs scan row filter survivor has no attrs_raw span".into(),
                            )
                        })
                    })
                    .collect::<DFResult<_>>()?,
            )
        }
        None => None,
    };
    let decoded = match (&raw, &survivor_spans) {
        (Some(RawAttrs { entries, .. }), Some(spans)) => Some(DecodedRaw { entries, spans }),
        _ => None,
    };
    // Erasure already kept every survivor.
    let second = RowBatchShape {
        erasure: &[],
        ..*shape
    };
    let (columns, rebuilt) = build_row_columns(
        block,
        RowSet::List(&survivors),
        streams,
        &second,
        reservation,
        decoded,
    )?;
    if rebuilt.is_some_and(|r| r.len() != survivors.len()) {
        return Err(DataFusionError::Internal(
            "logs scan row filter survivor dropped by its rebuild".into(),
        ));
    }
    let columns = with_row_refs(columns, row_refs, passed.iter().copied())?;
    let built = finish_row_batch(shape.schema, columns, survivors.len())?;
    Ok(FilteredRows {
        batch: Some(filters.narrow(built)?),
        unerased: kept.len(),
    })
}

/// Decoded `attrs_raw` entries and, per row of a build's [`RowSet`], the
/// span of `entries` that row holds.
#[derive(Clone, Copy)]
struct DecodedRaw<'o> {
    entries: &'o [(String, AttrValue)],
    spans: &'o [(usize, usize)],
}

/// Decoded `attrs_raw` entries and, per row of the decoded [`RowSet`], the
/// span of `entries` that row holds.
struct RawAttrs {
    entries: Vec<(String, AttrValue)>,
    spans: Vec<(usize, usize)>,
}

/// What [`build_filter_columns`] resolved: the filter's columns over the
/// unerased rows `kept` (view indices), and the `attrs_raw` entries it
/// decoded with each chunk row's span, `None` when it decoded none.
struct FilterPass {
    columns: Vec<ArrayRef>,
    kept: Vec<usize>,
    raw: Option<RawAttrs>,
}

/// The first pass of [`build_row_batch_filtered`]: the columns of
/// `shape.projection` (the filter's reads, no `attrs` map) over the unerased
/// rows of `start..end`, with no attrs merge. A key column's cell is the
/// value [`build_row_columns`]'s merge leaves under the key: the row's last
/// record cell with that name (FIELD_DIR columns in order, then `attrs_raw`
/// entries), else its stream's first entry with that name. Erasure reads
/// each predicate key's first string value in the record and in that merged
/// view, as [`build_row_columns`] does.
fn build_filter_columns(
    block: &RowBlock,
    start: usize,
    end: usize,
    streams: &mut StreamAttrsCache,
    shape: &RowBatchShape<'_>,
    reservation: &MemoryReservation,
    charge: &mut ChunkCharge<'_>,
) -> DFResult<FilterPass> {
    use std::mem::size_of;
    let view = block.view();
    let rows_len = end - start;
    let mut keys: Vec<&str> = Vec::new();
    let mut slot_of_index: HashMap<usize, usize> = HashMap::new();
    for &idx in shape.projection {
        let Some(key) = projected_key(idx, shape.declared, shape.attr_keys, shape.full_len) else {
            continue;
        };
        let slot = match keys.iter().position(|k| *k == key) {
            Some(slot) => slot,
            None => {
                keys.push(key);
                keys.len() - 1
            }
        };
        slot_of_index.insert(idx, slot);
    }
    let erasure = !shape.erasure.is_empty();
    if keys.is_empty() && !erasure {
        let mut columns = Vec::with_capacity(shape.projection.len());
        for &idx in shape.projection {
            columns.push(fixed_column_array(&view, idx, start, end)?.ok_or_else(|| {
                DataFusionError::Internal(format!("logs scan projection index {idx} out of range"))
            })?);
        }
        return Ok(FilterPass {
            columns,
            kept: (start..end).collect(),
            raw: None,
        });
    }

    let mut last_ref = None;
    for i in start..end {
        let stream_ref = row_stream_ref(&view, i)?;
        if last_ref == Some(stream_ref) || streams.attrs.contains_key(&stream_ref) {
            last_ref = Some(stream_ref);
            continue;
        }
        last_ref = Some(stream_ref);
        let blob = view.stream_attrs_of(stream_ref).ok_or_else(|| {
            DataFusionError::Internal(format!("stream_ref {stream_ref} not in STREAM_DIR"))
        })?;
        let decoded = decode_stream_attrs(blob)?;
        let bytes = attrs_memory(&decoded, decoded.capacity());
        reservation.try_grow(bytes)?;
        streams.charged += bytes;
        streams.attrs.insert(stream_ref, decoded);
    }
    let streams = &streams.attrs;

    let raw = if view.has_attrs_raw_page() {
        Some(decode_raw(
            &view,
            RowSet::Range(start, end),
            shape.key,
            charge,
        )?)
    } else {
        None
    };
    let (raw_entries, spans) = match &raw {
        Some(raw) => (raw.entries.as_slice(), raw.spans.as_slice()),
        None => (&[][..], &[][..]),
    };

    // Each key's FIELD_DIR columns, and every column when erasure needs the
    // whole record; each stream's first entry under each key.
    let mut key_cols: Vec<Vec<DeclaredCursor<'_>>> = keys.iter().map(|_| Vec::new()).collect();
    let mut all_cols: Vec<(&str, DeclaredCursor<'_>)> = Vec::new();
    for (name, col) in view.attr_columns() {
        if let Some(slot) = keys.iter().position(|k| *k == name)
            && let Some(cols) = key_cols.get_mut(slot)
        {
            cols.push(DeclaredCursor::resolve(&view, col));
        }
        if erasure {
            all_cols.push((name, DeclaredCursor::resolve(&view, col)));
        }
    }
    let stream_firsts: HashMap<u32, Vec<Option<Cell<'_>>>> = streams
        .iter()
        .map(|(&sref, attrs)| (sref, keys.iter().map(|k| first_cell(attrs, k)).collect()))
        .collect();
    let word = size_of::<usize>();
    charge.grow(
        (key_cols.iter().map(Vec::len).sum::<usize>() + all_cols.len())
            * size_of::<(&str, DeclaredCursor<'_>)>()
            + hash_table_bytes(streams.len(), size_of::<(u32, Vec<Option<Cell<'_>>>)>())
            + streams.len() * keys.len() * size_of::<Option<Cell<'_>>>()
            + rows_len * (word + keys.len() * size_of::<Option<Cell<'_>>>()),
    )?;

    let mut kept: Vec<usize> = Vec::with_capacity(rows_len);
    let mut key_cells: Vec<Vec<Option<Cell<'_>>>> = vec![Vec::with_capacity(rows_len); keys.len()];
    for (n, i) in (start..end).enumerate() {
        let stream_ref = row_stream_ref(&view, i)?;
        let (Some(stream), Some(firsts)) =
            (streams.get(&stream_ref), stream_firsts.get(&stream_ref))
        else {
            return Err(DataFusionError::Internal(format!(
                "stream_ref {stream_ref} attributes not decoded"
            )));
        };
        let row_raw = spans
            .get(n)
            .and_then(|&(from, to)| raw_entries.get(from..to))
            .unwrap_or_default();
        if erasure {
            let ts = view
                .ts(i)
                .ok_or_else(|| DataFusionError::Internal("row-path row has no ts".into()))?;
            let erased = is_erased_log_row(
                shape.erasure,
                ts,
                |k| {
                    all_cols
                        .iter()
                        .filter(|(name, _)| *name == k)
                        .find_map(|(_, cursor)| cursor.cell_at(i).and_then(Cell::as_str))
                        .or_else(|| {
                            row_raw.iter().find_map(|(name, value)| {
                                if name == k {
                                    Cell::of(value).as_str()
                                } else {
                                    None
                                }
                            })
                        })
                },
                |k| {
                    let named = all_cols
                        .iter()
                        .filter(|(name, _)| *name == k)
                        .map(|(_, cursor)| cursor);
                    let record = last_record_cell(named, row_raw, k, i);
                    let mut in_stream = stream.iter().filter(|(name, _)| name == k);
                    match in_stream.next() {
                        None => record.and_then(Cell::as_str),
                        Some((_, value)) => record
                            .unwrap_or(Cell::of(value))
                            .as_str()
                            .or_else(|| in_stream.find_map(|(_, value)| Cell::of(value).as_str())),
                    }
                },
            );
            if erased {
                continue;
            }
        }
        kept.push(i);
        for (slot, cells) in key_cells.iter_mut().enumerate() {
            let (Some(key), Some(cols)) = (keys.get(slot), key_cols.get(slot)) else {
                continue;
            };
            let record = last_record_cell(cols.iter(), row_raw, key, i);
            cells.push(record.or(firsts.get(slot).copied().flatten()));
        }
    }

    let kept_rows: Vec<usize>;
    let first = kept.first().copied().unwrap_or(0);
    let contiguous = kept.iter().enumerate().all(|(n, &i)| i == first + n);
    let (fixed_view, fixed_start, fixed_end) = if contiguous {
        (view, first, first + kept.len())
    } else {
        kept_rows = block_rows(block, &kept);
        (block.view_over(&kept_rows), 0, kept_rows.len())
    };
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(shape.projection.len());
    for &idx in shape.projection {
        if let Some(array) = fixed_column_array(&fixed_view, idx, fixed_start, fixed_end)? {
            columns.push(array);
            continue;
        }
        let cells = slot_of_index
            .get(&idx)
            .and_then(|&slot| key_cells.get(slot));
        columns.push(keyed_column_array(idx, cells, shape)?);
    }
    Ok(FilterPass { columns, kept, raw })
}

/// The first entry of `attrs` under `key`, the one the attrs merge keeps.
fn first_cell<'a>(attrs: &'a [(String, AttrValue)], key: &str) -> Option<Cell<'a>> {
    attrs
        .iter()
        .find(|(name, _)| name == key)
        .map(|(_, value)| Cell::of(value))
}

/// The record cell the attrs merge leaves under `key` at view row `i`: the
/// last of `cursors` (the key's FIELD_DIR columns, in order) holding a cell,
/// overridden by the last of the row's `attrs_raw` entries under `key`.
fn last_record_cell<'a, 'c>(
    cursors: impl Iterator<Item = &'c DeclaredCursor<'a>>,
    raw: &'a [(String, AttrValue)],
    key: &str,
    i: usize,
) -> Option<Cell<'a>>
where
    'a: 'c,
{
    raw.iter()
        .rev()
        .find(|(name, _)| name == key)
        .map(|(_, value)| Cell::of(value))
        .or_else(|| cursors.filter_map(|cursor| cursor.cell_at(i)).last())
}

/// Each row of `rows`'s `attrs_raw` entries, decoded into one vector, and
/// the span each row holds; every decoded row is charged to `charge` before
/// the next is decoded.
fn decode_raw(
    view: &ColumnarBlockView<'_>,
    rows: RowSet<'_>,
    key: &str,
    charge: &mut ChunkCharge<'_>,
) -> DFResult<RawAttrs> {
    let mut entries: Vec<(String, AttrValue)> = Vec::new();
    let mut spans: Vec<(usize, usize)> = Vec::new();
    charge.grow(rows.len() * std::mem::size_of::<(usize, usize)>())?;
    spans.reserve_exact(rows.len());
    for i in rows.iter() {
        #[cfg(test)]
        ATTRS_RAW_DECODES.with(|c| c.set(c.get() + 1));
        let (len, capacity) = (entries.len(), entries.capacity());
        view.decode_attrs_raw_into(i, &mut entries)
            .map_err(|source| {
                SqlError::from(LogFetchError::Corrupt {
                    key: key.to_string(),
                    source,
                })
            })?;
        let added = entries.get(len..).unwrap_or_default();
        charge.grow(attrs_memory(added, entries.capacity() - capacity))?;
        spans.push((len, entries.len()));
    }
    Ok(RawAttrs { entries, spans })
}

/// The column at projection index `idx` of a declared or `attrs['k']` key
/// over `cells`, one per built row.
fn keyed_column_array(
    idx: usize,
    cells: Option<&Vec<Option<Cell<'_>>>>,
    shape: &RowBatchShape<'_>,
) -> DFResult<ArrayRef> {
    let declared = idx
        .checked_sub(FIRST_DECLARED_COL)
        .and_then(|k| shape.declared.get(k));
    match (cells, declared) {
        (Some(cells), _) if idx >= shape.full_len => {
            let mut b = StringBuilder::new();
            for &cell in cells {
                append_rendered(&mut b, cell)?;
            }
            Ok(Arc::new(b.finish()))
        }
        (Some(cells), Some(dc)) => Ok(declared_cells_array(dc, cells)),
        _ => Err(DataFusionError::Internal(format!(
            "logs scan projection index {idx} out of range"
        ))),
    }
}

/// The columns of `shape.projection` over the unerased rows of `rows`, and
/// those rows' view indices, `None` when every row of `rows` was kept
/// without consulting erasure. The work [`build_row_batch`] documents.
/// `decoded`, when given, holds each row of `rows`'s `attrs_raw` entries,
/// which the build then does not decode again.
fn build_row_columns(
    block: &RowBlock,
    rows: RowSet<'_>,
    streams: &mut StreamAttrsCache,
    shape: &RowBatchShape<'_>,
    reservation: &MemoryReservation,
    decoded: Option<DecodedRaw<'_>>,
) -> DFResult<(Vec<ArrayRef>, Option<Vec<usize>>)> {
    use std::mem::size_of;
    let view = block.view();
    let attrs_projected = shape.projection.contains(&LOG_COL_ATTRS);
    let needs_attrs = !shape.erasure.is_empty()
        || attrs_projected
        || shape.projection.iter().any(|&i| i >= FIRST_DECLARED_COL);
    if !needs_attrs {
        let mapped: Vec<usize>;
        let (fixed_view, fixed_start, fixed_end) = match rows {
            RowSet::Range(start, end) => (view, start, end),
            RowSet::List(list) => {
                mapped = block_rows(block, list);
                (block.view_over(&mapped), 0, mapped.len())
            }
        };
        let mut columns = Vec::with_capacity(shape.projection.len());
        for &idx in shape.projection {
            columns.push(
                fixed_column_array(&fixed_view, idx, fixed_start, fixed_end)?.ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "logs scan projection index {idx} out of range"
                    ))
                })?,
            );
        }
        return Ok((columns, None));
    }

    let rows_len = rows.len();
    let mut charge = ChunkCharge::new(reservation);
    // Stream entries over the chunk's rows, and the most one row has.
    let mut stream_entries = 0;
    let mut max_stream = 0;
    for i in rows.iter() {
        let stream_ref = row_stream_ref(&view, i)?;
        let attrs = match streams.attrs.entry(stream_ref) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let blob = view.stream_attrs_of(stream_ref).ok_or_else(|| {
                    DataFusionError::Internal(format!("stream_ref {stream_ref} not in STREAM_DIR"))
                })?;
                let decoded = decode_stream_attrs(blob)?;
                let bytes = attrs_memory(&decoded, decoded.capacity());
                reservation.try_grow(bytes)?;
                streams.charged += bytes;
                e.insert(decoded)
            }
        };
        stream_entries += attrs.len();
        max_stream = max_stream.max(attrs.len());
    }
    let streams = &streams.attrs;

    // `spans[n]` is the `n`th row's `attrs_raw` entries in `overflow`.
    let owned: RawAttrs;
    let decoded = match decoded {
        Some(raw) => raw,
        None if view.has_attrs_raw_page() => {
            owned = decode_raw(&view, rows, shape.key, &mut charge)?;
            DecodedRaw {
                entries: &owned.entries,
                spans: &owned.spans,
            }
        }
        None => DecodedRaw {
            entries: &[],
            spans: &[],
        },
    };
    let (overflow, spans) = (decoded.entries, decoded.spans);
    let overflow_len: usize = spans.iter().map(|&(from, to)| to - from).sum();
    let max_overflow = spans.iter().map(|&(from, to)| to - from).max().unwrap_or(0);

    // Each projected key column's slot in `key_cells`; a declared column and
    // an `attrs['k']` column of one key share a slot.
    let mut slot_of_key: HashMap<&str, usize> = HashMap::new();
    let mut slot_of_index: HashMap<usize, usize> = HashMap::new();
    for &idx in shape.projection {
        let Some(key) = projected_key(idx, shape.declared, shape.attr_keys, shape.full_len) else {
            continue;
        };
        let next = slot_of_key.len();
        let slot = *slot_of_key.entry(key).or_insert(next);
        slot_of_index.insert(idx, slot);
    }

    // The merge's working memory, at the capacity each piece is allocated
    // with below. `entries` holds every kept row's merged view when the
    // `attrs` map is built, else one row's at a time.
    let field_count = view.attr_columns().count();
    let cached_entries: usize = streams.values().map(Vec::len).sum();
    let name_bound = field_count + cached_entries + overflow_len;
    let entry_bound = if attrs_projected {
        stream_entries + rows_len * field_count + overflow_len
    } else {
        max_stream + field_count + max_overflow
    };
    let record_bound = field_count + max_overflow;
    let word = size_of::<usize>();
    let chunk_bytes = field_count * size_of::<(&str, usize, DeclaredCursor<'_>)>()
        + hash_table_bytes(name_bound, size_of::<(&str, usize)>())
        + name_bound * 2 * word
        + hash_table_bytes(streams.len(), size_of::<(u32, Vec<usize>)>())
        + (cached_entries + overflow_len) * word
        + entry_bound * size_of::<(&str, Cell<'_>)>()
        + record_bound * size_of::<(usize, &str, Cell<'_>)>()
        + rows_len * (3 * word + slot_of_key.len() * size_of::<Option<Cell<'_>>>());
    charge.grow(chunk_bytes)?;

    // Every attribute name the rows can hold, numbered, so the merge finds a
    // key's first entry in a row by index instead of by search.
    let mut ids: HashMap<&str, usize> = HashMap::with_capacity(name_bound);
    let mut intern = |name| {
        let next = ids.len();
        *ids.entry(name).or_insert(next)
    };
    let mut field_cols: Vec<(&str, usize, DeclaredCursor<'_>)> = Vec::with_capacity(field_count);
    field_cols.extend(
        view.attr_columns()
            .map(|(name, col)| (name, intern(name), DeclaredCursor::resolve(&view, col))),
    );
    let stream_ids: HashMap<u32, Vec<usize>> = streams
        .iter()
        .map(|(&sref, attrs)| (sref, attrs.iter().map(|(k, _)| intern(k)).collect()))
        .collect();
    let overflow_ids: Vec<usize> = spans
        .iter()
        .flat_map(|&(from, to)| overflow.get(from..to).unwrap_or_default())
        .map(|(k, _)| intern(k))
        .collect();
    let mut slot_ids: Vec<Option<usize>> = vec![None; slot_of_key.len()];
    for (key, &slot) in &slot_of_key {
        if let Some(id) = slot_ids.get_mut(slot) {
            *id = ids.get(key).copied();
        }
    }

    // `stamp_of[id] == stamp` when the current row holds name `id`, its
    // first entry at `entries[slot_of[id]]`.
    let mut stamp_of = vec![0usize; ids.len()];
    let mut slot_of = vec![0usize; ids.len()];
    let mut entries: Vec<(&str, Cell<'_>)> = Vec::with_capacity(entry_bound);
    let mut row_ends: Vec<usize> = Vec::with_capacity(if attrs_projected { rows_len } else { 0 });
    let mut record: Vec<(usize, &str, Cell<'_>)> = Vec::with_capacity(record_bound);
    let mut kept: Vec<usize> = Vec::with_capacity(rows_len);
    let mut key_cells: Vec<Vec<Option<Cell<'_>>>> =
        vec![Vec::with_capacity(rows_len); slot_ids.len()];
    let mut ids_from = 0;
    for (n, i) in rows.iter().enumerate() {
        #[cfg(test)]
        ROW_MERGES.with(|c| c.set(c.get() + 1));
        let stamp = n + 1;
        let base = entries.len();
        let stream_ref = row_stream_ref(&view, i)?;
        let (Some(stream), Some(sids)) = (streams.get(&stream_ref), stream_ids.get(&stream_ref))
        else {
            return Err(DataFusionError::Internal(format!(
                "stream_ref {stream_ref} attributes not decoded"
            )));
        };
        for ((name, value), &id) in stream.iter().zip(sids) {
            if stamp_of[id] != stamp {
                stamp_of[id] = stamp;
                slot_of[id] = entries.len();
            }
            entries.push((name.as_str(), Cell::of(value)));
        }
        record.clear();
        for (name, id, cursor) in &field_cols {
            if let Some(cell) = cursor.cell_at(i) {
                record.push((*id, name, cell));
            }
        }
        if let Some(&(from, to)) = spans.get(n) {
            let attrs = overflow.get(from..to).unwrap_or_default();
            let attr_ids = overflow_ids
                .get(ids_from..ids_from + attrs.len())
                .unwrap_or_default();
            for ((name, value), &id) in attrs.iter().zip(attr_ids) {
                record.push((id, name.as_str(), Cell::of(value)));
            }
            ids_from += attrs.len();
        }
        for &(id, name, cell) in &record {
            if stamp_of[id] == stamp {
                entries[slot_of[id]].1 = cell;
            } else {
                stamp_of[id] = stamp;
                slot_of[id] = entries.len();
                entries.push((name, cell));
            }
        }
        if !shape.erasure.is_empty() {
            let ts = view
                .ts(i)
                .ok_or_else(|| DataFusionError::Internal("row-path row has no ts".into()))?;
            let merged = entries.get(base..).unwrap_or_default();
            let erased = is_erased_log_row(
                shape.erasure,
                ts,
                |k| {
                    record
                        .iter()
                        .find_map(|&(_, name, cell)| if name == k { cell.as_str() } else { None })
                },
                |k| {
                    merged
                        .iter()
                        .find_map(|&(name, cell)| if name == k { cell.as_str() } else { None })
                },
            );
            if erased {
                entries.truncate(base);
                continue;
            }
        }
        kept.push(i);
        for (cells, id) in key_cells.iter_mut().zip(&slot_ids) {
            cells.push(
                id.filter(|&id| stamp_of[id] == stamp)
                    .map(|id| entries[slot_of[id]].1),
            );
        }
        if attrs_projected {
            row_ends.push(entries.len());
        } else {
            entries.truncate(base);
        }
    }

    let kept_rows: Vec<usize>;
    let first = kept.first().copied().unwrap_or(0);
    let contiguous = kept.iter().enumerate().all(|(n, &i)| i == first + n);
    let (fixed_view, fixed_start, fixed_end) = if contiguous {
        (view, first, first + kept.len())
    } else {
        kept_rows = block_rows(block, &kept);
        (block.view_over(&kept_rows), 0, kept_rows.len())
    };
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(shape.projection.len());
    for &idx in shape.projection {
        if let Some(array) = fixed_column_array(&fixed_view, idx, fixed_start, fixed_end)? {
            columns.push(array);
            continue;
        }
        let array: ArrayRef = if idx == LOG_COL_ATTRS {
            let mut map = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
            let mut from = 0;
            for &to in &row_ends {
                for &(name, cell) in entries.get(from..to).unwrap_or_default() {
                    map.keys().append_value(name);
                    append_rendered(map.values(), Some(cell))?;
                }
                map.append(true)
                    .map_err(|e| SqlError::Internal(format!("attrs map build: {e}")))?;
                from = to;
            }
            shape.attrs_built.add(row_ends.len());
            Arc::new(map.finish())
        } else {
            let cells = slot_of_index
                .get(&idx)
                .and_then(|&slot| key_cells.get(slot));
            keyed_column_array(idx, cells, shape)?
        };
        columns.push(array);
    }
    Ok((columns, Some(kept)))
}

/// The block row positions of view rows `rows`, for [`RowBlock::view_over`].
fn block_rows(block: &RowBlock, rows: &[usize]) -> Vec<usize> {
    rows.iter()
        .map(|&i| block.rows().get(i).copied().unwrap_or(usize::MAX))
        .collect()
}

fn row_stream_ref(view: &ColumnarBlockView<'_>, i: usize) -> DFResult<u32> {
    view.stream_ref(i)
        .ok_or_else(|| DataFusionError::Internal("row-path row has no stream_ref".into()))
}

/// [`declared_values_array`] over each row's cell for the column's key.
fn declared_cells_array(dc: &DeclaredColumn, cells: &[Option<Cell<'_>>]) -> ArrayRef {
    match dc.ty {
        DeclaredType::Str => {
            let mut b = StringDictionaryBuilder::<Int32Type>::new();
            for cell in cells {
                match cell.and_then(Cell::as_str) {
                    Some(s) => b.append_value(s),
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        DeclaredType::I64 => {
            let mut b = Int64Builder::new();
            for cell in cells {
                match cell {
                    Some(Cell::I64(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        DeclaredType::Bool => {
            let mut b = BooleanBuilder::new();
            for cell in cells {
                match cell {
                    Some(Cell::Bool(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        DeclaredType::Bytes => {
            let mut b = BinaryBuilder::new();
            for cell in cells {
                match cell {
                    Some(Cell::Bytes(bytes)) => b.append_value(bytes),
                    Some(Cell::Nested(v)) => b.append_value(canonical_value_bytes(v)),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
    }
}

/// `columns` with the row-ref column appended when the scan carries one, at
/// row positions `positions` of `range`.
fn with_row_refs(
    mut columns: Vec<ArrayRef>,
    row_refs: Option<RowRefRange>,
    positions: impl ExactSizeIterator<Item = usize>,
) -> DFResult<Vec<ArrayRef>> {
    if let Some(range) = row_refs {
        columns.push(row_ref_array_at(range, positions)?);
    }
    Ok(columns)
}

fn finish_row_batch(
    schema: &SchemaRef,
    columns: Vec<ArrayRef>,
    rows: usize,
) -> DFResult<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)
        .map_err(DataFusionError::from)
}

// ---------------------------------------------------------------------------
// Columnar fast path (ADR-0099 decision 2)
// ---------------------------------------------------------------------------

/// A FIELD_DIR column of a declared key, resolved once for the whole block into
/// a per-column cursor (#875). The scan's row loop read one cell with one
/// `HashMap<u32, _>` lookup per cell; the cursor resolves the column's storage
/// once and then indexes the resolved slice per row with no lookup.
enum DeclaredCursor<'a> {
    Str(StrCursor<'a>),
    Bytes(BytesCursor<'a>),
    I64(I64Cursor<'a>),
    F64(F64BitsCursor<'a>),
    Bool(BoolCursor<'a>),
}

#[cfg(test)]
thread_local! {
    /// UTF-8 validations [`cell_text`] ran on this thread, so a test can pin how
    /// often a declared `Str` cell's bytes are validated.
    static CELL_TEXT_VALIDATIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Blocks [`build_str_block`] built through the plain memo fast path on
    /// this thread, so a test can show the path ran.
    static PLAIN_MEMO_FAST_PATHS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Blocks [`build_str_block`] built with a dictionary's keys shared with
    /// the cache entry on this thread, so a test can show the key path ran.
    static DICT_MEMO_KEY_PATHS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// A `Str` cell's bytes as text, or `None` when they are not UTF-8. The
/// columnar path validates a plain-page attribute `Str` cell through here only
/// when the reader's decode did not find the whole column UTF-8
/// ([`BytesCursor::validated_text_at`]); a dictionary page's entries were
/// validated when the reader decoded them.
fn cell_text(bytes: &[u8]) -> Option<&str> {
    #[cfg(test)]
    CELL_TEXT_VALIDATIONS.with(|n| n.set(n.get() + 1));
    std::str::from_utf8(bytes).ok()
}

/// A `Str` FIELD_DIR column resolved once per block, read so that a declared
/// `Str` build validates each cell's UTF-8 at most once per block (ADR-2121 D3).
///
/// On a dictionary page every entry's UTF-8 was decided once, when the reader
/// decoded the dictionary ([`DictValues`]), so a row's presence is its key plus
/// that entry's validity bit and costs no validation. A plain page the decode
/// validated (only one decoded for the decoded-column cache) and found all
/// UTF-8 is read the same way, as a slice of the
/// validated buffer ([`BytesCursor::validated_text_at`]), so a decoded-cache
/// hit validates nothing (ADR-3326 decision 5). Any other plain page validates
/// the cell on each [`text_at`](Self::text_at) call, so a caller that needs
/// both presence and text reads it once and keeps the result ([`winner_at`]).
struct StrCursor<'a> {
    cells: BytesCursor<'a>,
    /// The page's keys and shared dictionary, `Some` only for a dictionary
    /// page.
    dict: Option<StrDictColumn<'a>>,
    /// Plain-page cells [`cell_text`] validated through this cursor: none on
    /// a page the decode validated. A memo build adds the cells it validates
    /// ([`memo_array`]).
    validated: std::cell::Cell<u64>,
    /// The column's memo slot, `Some` only when a decoded-cache entry holds
    /// the column ([`ColumnarBlockView::str_values_memo`]).
    memo: Option<MemoSource<'a>>,
}

impl<'a> StrCursor<'a> {
    fn resolve(view: &ColumnarBlockView<'a>, column_id: u32) -> Self {
        StrCursor {
            cells: view.bytes_cursor(column_id),
            dict: view.str_dict(column_id),
            validated: std::cell::Cell::new(0),
            memo: view.str_values_memo(column_id),
        }
    }

    /// The plain column's memo array, when the decoded-cache entry holding
    /// the column can share it with a block of `surviving` rows out of
    /// `record_count` under the fast path's preconditions (ADR-3326,
    /// zero-copy values amendment, decision 2): a validated `Text` buffer
    /// (the only plain kind with a memo slot), identity rows, every row
    /// present by popcount, and a last offset at most `i32::MAX`. The caller
    /// checks `single_matching`.
    fn plain_memo(&self, surviving: usize, record_count: usize) -> Option<StringArray> {
        let memo = self.memo.as_ref()?;
        let fits = memo
            .last_offset()
            .is_some_and(|last| i32::try_from(last).is_ok());
        if !memo.is_plain() || surviving != record_count || !memo.all_present() || !fits {
            return None;
        }
        memo_array(memo, &self.validated, record_count as u64)
    }

    /// The dictionary's memo array, when a decoded-cache entry holds the
    /// dictionary in full (decision 1).
    fn dict_memo(&self) -> Option<StringArray> {
        let memo = self.memo.as_ref().filter(|m| !m.is_plain())?;
        let entries = self.dict.as_ref()?.values().len();
        memo_array(memo, &self.validated, entries as u64)
    }

    /// The dictionary's memo array and the block's keys shared with the
    /// cache entry, when a block of `surviving` rows out of `record_count`
    /// meets the key path's preconditions (ADR-3326, zero-copy values
    /// amendment, decision 2, second paragraph): identity rows, every row
    /// present ([`StrDictColumn::block_keys`]), and every entry UTF-8
    /// (`all_valid`), so no key points at a NULL entry. A row group
    /// dictionary has no memo ([`Self::dict_memo`]). The caller checks
    /// `single_matching`.
    fn dict_memo_keys(
        &self,
        surviving: usize,
        record_count: usize,
    ) -> Option<(StringArray, ScalarBuffer<i32>)> {
        let d = self.dict.as_ref()?;
        if surviving != record_count || !d.values().all_valid() {
            return None;
        }
        let keys = d.block_keys().filter(|k| k.len() == record_count)?;
        let values = self.dict_memo()?;
        let memo = self
            .memo
            .as_ref()?
            .get()?
            .as_any()
            .downcast_ref::<StrMemo>()?;
        let buffer = memo
            .keys
            .get_or_init(|| memo_buffer(Arc::clone(keys), &memo.cell));
        let shares = std::ptr::eq(buffer.as_ptr(), keys.as_ptr().cast::<u8>())
            && buffer.len() == std::mem::size_of_val::<[i32]>(keys);
        shares.then(|| (values, ScalarBuffer::new(buffer.clone(), 0, keys.len())))
    }

    /// The dictionary key of surviving row `i` when the row has a value and
    /// its entry is UTF-8; `None` on a plain page.
    fn dict_key(&self, i: usize) -> Option<i32> {
        let d = self.dict.as_ref()?;
        d.key_at(i)
            .filter(|&k| usize::try_from(k).is_ok_and(|k| d.values().is_valid(k)))
    }

    /// The cell at surviving row `i` as text, or `None` when absent or not
    /// UTF-8. Treating invalid UTF-8 as no value matches the row path
    /// (`String::from_utf8(..).ok()`), which lets a resource/scope fallback show
    /// through.
    fn text_at(&self, i: usize) -> Option<&'a str> {
        match &self.dict {
            Some(d) => d.values().text(usize::try_from(d.key_at(i)?).ok()?),
            None => {
                if let Some(text) = self.cells.validated_text_at(i) {
                    return text;
                }
                let cell = self.cells.at(i)?;
                self.validated.set(self.validated.get() + 1);
                cell_text(cell)
            }
        }
    }

    /// Whether the record sets the key in this column at surviving row `i`. A
    /// plain page's answer carries the text it validated; a dictionary page's
    /// is a key and validity-bit lookup.
    fn presence_at(&self, i: usize) -> Presence<'a> {
        if self.dict.is_some() {
            return if self.dict_key(i).is_some() {
                Presence::Present
            } else {
                Presence::Absent
            };
        }
        self.text_at(i).map_or(Presence::Absent, Presence::Text)
    }
}

/// The Arrow values array a cached string column keeps in its memo slot
/// (ADR-3326, zero-copy values amendment, decision 1), built once over the
/// column's own buffers. `None` when the buffers did not form a valid array;
/// a scan then takes the per-scan build, and the column never retries.
struct StrMemo {
    array: Option<StringArray>,
    /// The entry's reservation cell, for the keys buffer below.
    cell: Arc<ReservationCell>,
    /// A dictionary block's keys as an Arrow buffer sharing them, built on
    /// the first [`StrCursor::dict_memo_keys`] that takes the key path.
    keys: std::sync::OnceLock<Buffer>,
}

impl ValuesMemo for StrMemo {
    /// True while any of the array's buffers has a holder beyond the memo's
    /// own reference: a scan's clone of the array, a batch holding that, or a
    /// view array a cast built over the values buffer, or a batch holding the
    /// keys buffer. Each of those clones a `Buffer`, which moves
    /// `Buffer::strong_count`
    /// (`a_batch_holding_only_the_shared_keys_keeps_the_entry_held`).
    fn held_outside(&self) -> bool {
        let Some(array) = &self.array else {
            return false;
        };
        array.values().strong_count() > 1
            || array.offsets().inner().inner().strong_count() > 1
            || datafusion::arrow::array::Array::nulls(array)
                .is_some_and(|n| n.buffer().strong_count() > 1)
            || self.keys.get().is_some_and(|k| k.strong_count() > 1)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// One of a cached column's buffers as an Arrow buffer owner: the buffer's
/// own `Arc` and the entry's reservation cell, never the column (decision 3),
/// so the reservation lasts as long as any Arrow buffer over the bytes
/// (decision 5).
struct MemoOwner<T: ?Sized> {
    _cell: Arc<ReservationCell>,
    buf: Arc<T>,
}

impl AsRef<[u8]> for MemoOwner<String> {
    fn as_ref(&self) -> &[u8] {
        self.buf.as_bytes()
    }
}

impl AsRef<[u8]> for MemoOwner<Vec<u32>> {
    fn as_ref(&self) -> &[u8] {
        self.buf.as_slice().to_byte_slice()
    }
}

impl AsRef<[u8]> for MemoOwner<Vec<i32>> {
    fn as_ref(&self) -> &[u8] {
        self.buf.as_slice().to_byte_slice()
    }
}

impl AsRef<[u8]> for MemoOwner<[i32]> {
    fn as_ref(&self) -> &[u8] {
        self.buf.to_byte_slice()
    }
}

impl AsRef<[u8]> for MemoOwner<Validity> {
    fn as_ref(&self) -> &[u8] {
        self.buf.words().to_byte_slice()
    }
}

/// An Arrow buffer over `buf`'s bytes, sharing them.
fn memo_buffer<T>(buf: Arc<T>, cell: &Arc<ReservationCell>) -> Buffer
where
    MemoOwner<T>: AsRef<[u8]>,
    T: Send + Sync + ?Sized + 'static,
{
    Buffer::from(bytes::Bytes::from_owner(MemoOwner {
        buf,
        _cell: Arc::clone(cell),
    }))
}

/// `offsets` as Arrow `Utf8` offsets over `buffer`, its bytes, when they are
/// non-empty, start at 0, never decrease and end at most at `values_len` and
/// `i32::MAX`: the checks `OffsetBuffer::new` would otherwise panic on, plus
/// the bound the `u32` offsets of a plain column need to read as `i32`.
fn memo_offsets<T: Copy + Into<i64>>(
    offsets: &[T],
    values_len: usize,
    buffer: Buffer,
) -> Option<OffsetBuffer<i32>> {
    let first: i64 = (*offsets.first()?).into();
    let last: i64 = (*offsets.last()?).into();
    let ordered = offsets.windows(2).all(|w| w[0].into() <= w[1].into());
    if first != 0
        || !ordered
        || last > i64::from(i32::MAX)
        || usize::try_from(last).ok()? > values_len
    {
        return None;
    }
    Some(OffsetBuffer::new(ScalarBuffer::new(
        buffer,
        0,
        offsets.len(),
    )))
}

/// The memo array over a cached column's `buffers`, sharing every byte
/// (decision 4: safe constructors only; `StringArray::try_new` validates the
/// values as UTF-8 and checks every offset falls on a char boundary).
fn build_str_memo(buffers: StrBuffers, cell: Arc<ReservationCell>) -> Option<StringArray> {
    let (values, offsets, valid) = match buffers {
        StrBuffers::Plain { values, offsets } => {
            let len = values.len();
            let o = memo_offsets(&offsets, len, memo_buffer(Arc::clone(&offsets), &cell))?;
            (values, o, None)
        }
        StrBuffers::Dict {
            values,
            offsets,
            valid,
        } => {
            let len = values.len();
            let o = memo_offsets(&offsets, len, memo_buffer(Arc::clone(&offsets), &cell))?;
            (values, o, valid)
        }
    };
    let entries = offsets.len() - 1;
    let nulls = match valid {
        Some(valid) if valid.len() == entries => Some(NullBuffer::new(BooleanBuffer::new(
            memo_buffer(valid, &cell),
            0,
            entries,
        ))),
        Some(_) => return None,
        None => None,
    };
    StringArray::try_new(offsets, memo_buffer(values, &cell), nulls).ok()
}

/// The memo array of a cached column, built on first use. A build adds
/// `cells` to `validated`, once per column: the call whose closure runs is
/// the one that validated (ADR-3326, zero-copy values amendment, decision 6).
fn memo_array(
    source: &MemoSource<'_>,
    validated: &std::cell::Cell<u64>,
    cells: u64,
) -> Option<StringArray> {
    let memo = source.get_or_build(|buffers, cell| {
        let array = build_str_memo(buffers, Arc::clone(&cell));
        if array.is_some() {
            validated.set(validated.get() + cells);
        }
        Arc::new(StrMemo {
            array,
            cell,
            keys: std::sync::OnceLock::new(),
        })
    });
    memo.as_any().downcast_ref::<StrMemo>()?.array.clone()
}

/// A test hook that runs the memo build [`build_str_block`] runs, for a test
/// outside the crate to measure (`tests/memo_overhead_alloc_pin.rs`). No
/// production code calls it.
#[doc(hidden)]
pub mod values_memo_build {
    use super::{ColumnarBlockView, StrCursor};

    /// One `Str` column of a block, resolved as [`build_str_block`] resolves
    /// it, so that [`Self::build`] does nothing but the build.
    pub struct MemoBuild<'a> {
        cursor: StrCursor<'a>,
        surviving: usize,
        record_count: usize,
    }

    /// The shape of what a [`MemoBuild::build`] built.
    #[derive(Clone, Copy, Debug)]
    pub struct Built {
        /// The memo array's length: rows for a plain column, entries for a
        /// dictionary.
        pub len: usize,
        /// The memo array's NULL entries.
        pub null_count: usize,
        /// The keys buffer's length in keys, when the build shared the
        /// block's keys.
        pub keys: Option<usize>,
    }

    impl<'a> MemoBuild<'a> {
        /// The column `column_id` of `view`, when a decoded-cache entry holds
        /// it with a memo slot.
        pub fn resolve(view: &ColumnarBlockView<'a>, column_id: u32) -> Option<Self> {
            let cursor = StrCursor::resolve(view, column_id);
            cursor.memo.as_ref()?;
            Some(MemoBuild {
                cursor,
                surviving: view.surviving_count(),
                record_count: view.record_count(),
            })
        }

        /// Whether the column is a dictionary page.
        pub fn is_dict(&self) -> bool {
            self.cursor.dict.is_some()
        }

        /// Whether the memo slot is still empty.
        pub fn slot_empty(&self) -> bool {
            self.cursor.memo.as_ref().is_none_or(|m| m.get().is_none())
        }

        /// The memo build of [`build_str_block`]'s paths: a plain column's
        /// fast path; for a dictionary with `keys`, the key path and, when
        /// that refuses, the loop's values memo; for a dictionary without
        /// `keys`, the loop's values memo alone.
        pub fn build(&self, keys: bool) -> Option<Built> {
            let c = &self.cursor;
            if c.dict.is_none() {
                let a = c.plain_memo(self.surviving, self.record_count)?;
                return Some(built(&a, None));
            }
            if keys && let Some((a, k)) = c.dict_memo_keys(self.surviving, self.record_count) {
                return Some(built(&a, Some(k.len())));
            }
            c.dict_memo().map(|a| built(&a, None))
        }
    }

    fn built(array: &datafusion::arrow::array::StringArray, keys: Option<usize>) -> Built {
        use datafusion::arrow::array::Array;
        Built {
            len: array.len(),
            null_count: array.null_count(),
            keys,
        }
    }
}

/// The Arrow values of each shared string dictionary one partition's scan has
/// read (ADR-2773 decision D3), found by the dictionary's `Arc` identity, so a
/// row group dictionary becomes one `StringArray` however many of its blocks
/// and chunks read it, and every chunk's `DictionaryArray` shares that array;
/// and the values of each plain-page block ([`Self::block_values`]).
///
/// An array stays in the cache while anything outside the cache holds its
/// `Arc`: a batch the stream has not emitted yet, or an operator downstream
/// that kept it, such as the filter's batch coalescer. A dictionary's base
/// values also stay while the reader still holds the dictionary, so the next
/// block of its row group reads the same array. So after each
/// [`Self::retain_live`] the cache holds, per dictionary still being read or
/// still read downstream, its base values while the reader holds the
/// dictionary or something outside the cache holds them, plus one extended
/// array per distinct sorted fallback value list that something outside the
/// cache still holds, and every plain-page array something outside the cache
/// still holds.
///
/// The cache charges the pool for every array it holds, once, through its own
/// `reservation` (ADR-1170 decision 1): each array's [`ValuesLayout::bytes`]
/// is reserved before the array is built, and released when the array leaves
/// the cache. A batch reading a cached array is not charged for it again
/// ([`columnar_charges`]).
pub(super) struct StrValuesCache {
    pub(super) entries: Vec<SharedStrValues>,
    /// Plain-page blocks' values ([`Self::block_values`]).
    pub(super) plain: Vec<ChargedValues>,
    /// [`BlockMetrics::str_dict_values_built`].
    built: Count,
    /// The sum of the `charge` of every array the cache holds, the
    /// dictionaries' entries and the plain blocks' alike.
    reservation: MemoryReservation,
}

pub(super) struct SharedStrValues {
    /// Only a `Weak`: an entry kept for its arrays alone must not keep the
    /// decoded dictionary resident, and the `Weak` keeps the dictionary's
    /// address from being reused while the entry is found by it.
    dict: std::sync::Weak<DictValues>,
    /// The base values; `None` once the reader has dropped the dictionary and
    /// nothing outside the cache holds them, while the entry stays for an
    /// extended array still held.
    pub(super) values: Option<ChargedValues>,
    /// The values with a block's resource/scope fallback values appended past
    /// them, keyed by those values sorted and deduplicated
    /// ([`canonical_fallbacks`]).
    pub(super) extended: Vec<(Vec<String>, ChargedValues)>,
}

/// A cached values array and the bytes [`StrValuesCache`] reserved for it.
pub(super) struct ChargedValues {
    pub(super) array: ArrayRef,
    pub(super) charge: usize,
}

impl ChargedValues {
    /// Whether anything outside the cache holds the array.
    fn held(&self) -> bool {
        Arc::strong_count(&self.array) > 1
    }
}

impl SharedStrValues {
    /// The charge of the arrays the entry still holds: the base values, if
    /// not yet released, and every extended array.
    fn charge(&self) -> usize {
        self.values.as_ref().map_or(0, |v| v.charge)
            + self.extended.iter().map(|(_, v)| v.charge).sum::<usize>()
    }

    /// Whether the reader still holds the dictionary or anything outside the
    /// cache holds one of the arrays the entry still holds.
    fn live(&self) -> bool {
        self.dict.strong_count() > 0
            || self.values.as_ref().is_some_and(ChargedValues::held)
            || self.extended.iter().any(|(_, v)| v.held())
    }
}

impl StrValuesCache {
    /// An empty cache charging the arrays it builds to `reservation`, which
    /// it frees when dropped.
    pub(super) fn new(built: Count, reservation: MemoryReservation) -> Self {
        StrValuesCache {
            entries: Vec::new(),
            plain: Vec::new(),
            built,
            reservation,
        }
    }

    /// `dict`'s entries as an Arrow `StringArray`, a non-UTF-8 entry as NULL,
    /// with `extra` appended past them. Built on the first request for that
    /// dictionary and `extra`; every later request returns the same array.
    ///
    /// A build is reserved first: when the pool refuses the array's bytes this
    /// returns the pool's resources-exhausted error and builds nothing.
    ///
    /// `memo` is the dictionary's memo array when a decoded-cache entry holds
    /// the dictionary in full (ADR-3326, zero-copy values amendment): the
    /// base values are then a clone of it sharing its buffers, charged as a
    /// build is, and nothing is built. An extended array is built either way.
    fn values(
        &mut self,
        dict: &Arc<DictValues>,
        extra: Vec<String>,
        memo: Option<&StringArray>,
    ) -> DFResult<ArrayRef> {
        let at = match self
            .entries
            .iter()
            .position(|e| std::ptr::eq(e.dict.as_ptr(), Arc::as_ptr(dict)))
        {
            Some(at) => at,
            None => {
                self.retain_live();
                let values = match memo {
                    Some(memo) => Self::share(
                        &mut self.reservation,
                        memo,
                        ValuesLayout::of(dict, &[]).bytes(),
                    )?,
                    None => self.build(dict, &[])?,
                };
                self.entries.push(SharedStrValues {
                    dict: Arc::downgrade(dict),
                    values: Some(values),
                    extended: Vec::new(),
                });
                self.entries.len() - 1
            }
        };
        if extra.is_empty() {
            // `retain_live` releases the base only once the dictionary is
            // dropped, and `dict` is held here, so it is present; rebuild it
            // if not rather than assume so.
            return match &self.entries[at].values {
                Some(values) => Ok(Arc::clone(&values.array)),
                None => {
                    let values = match memo {
                        Some(memo) => Self::share(
                            &mut self.reservation,
                            memo,
                            ValuesLayout::of(dict, &[]).bytes(),
                        )?,
                        None => self.build(dict, &[])?,
                    };
                    let array = Arc::clone(&values.array);
                    self.entries[at].values = Some(values);
                    Ok(array)
                }
            };
        }
        if let Some((_, values)) = self.entries[at].extended.iter().find(|(e, _)| *e == extra) {
            return Ok(Arc::clone(&values.array));
        }
        let values = self.build(dict, &extra)?;
        let array = Arc::clone(&values.array);
        self.entries[at].extended.push((extra, values));
        Ok(array)
    }

    /// Reserve the bytes of `dict`'s values with `extra` appended, then build
    /// them.
    fn build(&mut self, dict: &DictValues, extra: &[String]) -> DFResult<ChargedValues> {
        let layout = ValuesLayout::of(dict, extra);
        let charge = layout.bytes();
        self.reservation.try_grow(charge)?;
        self.built.add(1);
        Ok(ChargedValues {
            array: dict_values_array(dict, extra, &layout),
            charge,
        })
    }

    /// A memo array for this scan: a new `Arc` around a clone sharing the
    /// memo's buffers, so [`ChargedValues::held`], [`Self::owns`] and the
    /// `ptr_eq` checks see this scan's handle alone and never the memo's
    /// (ADR-3326, zero-copy values amendment, decision 1). `charge`, the
    /// array's layout bytes, is reserved first, as a build's is (decision 5).
    /// Nothing is built, so [`BlockMetrics::str_dict_values_built`] does not
    /// move.
    fn share(
        reservation: &mut MemoryReservation,
        memo: &StringArray,
        charge: usize,
    ) -> DFResult<ChargedValues> {
        reservation.try_grow(charge)?;
        Ok(ChargedValues {
            array: Arc::new(memo.clone()),
            charge,
        })
    }

    /// One plain-page block's values as this scan's handle on the block's
    /// memo array ([`Self::share`]), held and charged as
    /// [`Self::block_values`] holds and charges a built array. The charge
    /// covers the whole values buffer, which the entry's own `heap_bytes`
    /// already counts on the process budget; that double count is intended
    /// (ADR-3326, zero-copy values amendment, decision 5, "The scan's own
    /// charge stays").
    fn memo_block_values(&mut self, memo: &StringArray) -> DFResult<ArrayRef> {
        self.retain_live();
        let layout = ValuesLayout {
            len: datafusion::arrow::array::Array::len(memo),
            data: memo.values().len(),
            nulls: false,
        };
        let values = Self::share(&mut self.reservation, memo, layout.bytes())?;
        let array = Arc::clone(&values.array);
        self.plain.push(values);
        Ok(array)
    }

    /// One plain-page block's values, `texts` then `extra`, as a `StringArray`
    /// the cache holds and charges until nothing outside it holds the array.
    /// Unlike a dictionary's, it is built on every call: no other block reads
    /// the same values.
    ///
    /// A build is reserved first, as in [`Self::values`].
    fn block_values(&mut self, texts: &[&str], extra: &[String]) -> DFResult<ArrayRef> {
        self.retain_live();
        let layout = ValuesLayout {
            len: texts.len() + extra.len(),
            data: texts.iter().map(|t| t.len()).sum::<usize>()
                + extra.iter().map(String::len).sum::<usize>(),
            nulls: false,
        };
        let charge = layout.bytes();
        self.reservation.try_grow(charge)?;
        self.built.add(1);
        let mut builder = StringBuilder::with_capacity(layout.len, layout.data);
        for text in texts {
            builder.append_value(text);
        }
        for value in extra {
            builder.append_value(value);
        }
        let array: ArrayRef = Arc::new(builder.finish());
        self.plain.push(ChargedValues {
            array: Arc::clone(&array),
            charge,
        });
        Ok(array)
    }

    /// Drop the arrays nothing outside the cache holds any more, and release
    /// their charge: every unheld extended and plain-page array, the base
    /// values of a dictionary the reader has moved past once nothing holds
    /// them, and the entry of such a dictionary once none of its arrays is
    /// held.
    ///
    /// An array's charge lasts while anything downstream of the scan holds
    /// the array's `Arc`. Two gaps remain: a holder that keeps only the
    /// array's buffers, through a new array built over them, is not seen; and
    /// at the end of the stream [`Self::clear`] releases the whole reservation
    /// while an operator downstream may still hold an array until its own
    /// flush.
    ///
    /// The charge is the scan's. An operator downstream that charges the
    /// batches it buffers (a sort, a join build side) counts a held values
    /// array a second time, for as long as both hold it. Before, that overlap
    /// lasted one block; now it lasts until the scan ends. The sum over-charges
    /// and never under-charges.
    pub(super) fn retain_live(&mut self) {
        let mut freed = 0;
        self.entries.retain(|e| {
            let live = e.live();
            if !live {
                freed += e.charge();
            }
            live
        });
        for entry in &mut self.entries {
            if entry.dict.strong_count() == 0
                && entry.values.as_ref().is_some_and(|v| !v.held())
                && let Some(values) = entry.values.take()
            {
                freed += values.charge;
            }
            entry.extended.retain(|(_, v)| {
                let live = v.held();
                if !live {
                    freed += v.charge;
                }
                live
            });
        }
        self.plain.retain(|v| {
            let live = v.held();
            if !live {
                freed += v.charge;
            }
            live
        });
        self.reservation.shrink(freed);
    }

    /// Drop every array and release the whole charge: the stream has nothing
    /// left to read them for.
    pub(super) fn clear(&mut self) {
        self.entries.clear();
        self.plain.clear();
        self.reservation.free();
    }

    /// The Arrow bytes of every array the cache holds after
    /// [`Self::retain_live`].
    #[cfg(test)]
    pub(super) fn live_bytes(&mut self) -> usize {
        self.retain_live();
        self.arrays().map(|a| a.get_array_memory_size()).sum()
    }

    /// The bytes the cache has reserved for the arrays it holds.
    #[cfg(test)]
    pub(super) fn reserved(&self) -> usize {
        self.reservation.size()
    }

    /// Whether `values` is one of the arrays this cache holds.
    fn owns(&self, values: &ArrayRef) -> bool {
        self.arrays().any(|a| Arc::ptr_eq(a, values))
    }

    fn arrays(&self) -> impl Iterator<Item = &ArrayRef> {
        self.entries
            .iter()
            .flat_map(|e| {
                e.values
                    .iter()
                    .map(|v| &v.array)
                    .chain(e.extended.iter().map(|(_, v)| &v.array))
            })
            .chain(self.plain.iter().map(|v| &v.array))
    }
}

/// Each of one block's columnar batches paired with its pool charge, and the
/// charge for the dictionary values its batches share.
///
/// A batch is charged its Arrow footprint less the values of each dictionary
/// column. Those values are shared by every chunk of the block, and a row group
/// dictionary's by every block of its group, so `get_array_memory_size` would
/// count them once per batch. A values array the scan's [`StrValuesCache`]
/// holds is charged by the cache, before it was built, and not here; any
/// other is charged once for the block, in the returned total.
pub(super) fn columnar_charges(
    batches: Vec<RecordBatch>,
    cache: &StrValuesCache,
) -> (VecDeque<(RecordBatch, usize)>, usize) {
    use datafusion::arrow::array::{Array, AsArray};
    let mut seen: Vec<ArrayRef> = Vec::new();
    let mut shared = 0;
    let charged = batches
        .into_iter()
        .map(|batch| {
            let mut charge = 0;
            for column in batch.columns() {
                let bytes = column.get_array_memory_size();
                let Some(dict) = column.as_any_dictionary_opt() else {
                    charge += bytes;
                    continue;
                };
                let values = dict.values();
                let values_bytes = values.get_array_memory_size();
                charge += bytes.saturating_sub(values_bytes);
                if !cache.owns(values) && !seen.iter().any(|v| Arc::ptr_eq(v, values)) {
                    shared += values_bytes;
                    seen.push(Arc::clone(values));
                }
            }
            (batch, charge)
        })
        .collect();
    (charged, shared)
}

/// What [`LogScanStream::hold_batches`] charges for one block's batches:
/// releases the cache entries no longer read, then grows `reservation` by the
/// batches' [`columnar_charges`] and their non-cached shared values. Returns
/// the charged batches and the bytes grown.
pub(super) fn charge_columnar_batches(
    batches: Vec<RecordBatch>,
    cache: &SharedStrValuesCache,
    reservation: &MemoryReservation,
) -> DFResult<(VecDeque<(RecordBatch, usize)>, usize)> {
    let (charged, shared) = {
        let mut cache = lock_str_values(cache);
        cache.retain_live();
        columnar_charges(batches, &cache)
    };
    let bytes = charged.iter().map(|(_, c)| c).sum::<usize>() + shared;
    reservation.try_grow(bytes)?;
    Ok((charged, bytes))
}

/// A partition scan's [`StrValuesCache`], shared by the block jobs it submits.
pub(super) type SharedStrValuesCache = Arc<std::sync::Mutex<StrValuesCache>>;

/// A pool with no limit, for a test that does not read the cache's charge.
#[cfg(test)]
pub(super) fn unbounded_pool() -> Arc<dyn datafusion::execution::memory_pool::MemoryPool> {
    Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default())
}

/// An empty cache whose reservation is a consumer of `pool`, so a test reads
/// the cache's charge from the pool.
#[cfg(test)]
pub(super) fn test_str_values(
    pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
) -> SharedStrValuesCache {
    Arc::new(std::sync::Mutex::new(StrValuesCache::new(
        Count::new(),
        MemoryConsumer::new("StrValuesCache").register(pool),
    )))
}

pub(super) fn lock_str_values(
    cache: &SharedStrValuesCache,
) -> std::sync::MutexGuard<'_, StrValuesCache> {
    cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The buffer sizes of the `StringArray` [`dict_values_array`] builds for a
/// dictionary's entries then `extra`, read from the dictionary without
/// building anything.
struct ValuesLayout {
    /// Entries plus appended values.
    len: usize,
    /// UTF-8 bytes of the valid entries and the appended values.
    data: usize,
    /// Whether any entry is not UTF-8 and so NULL.
    nulls: bool,
}

impl ValuesLayout {
    fn of(dict: &DictValues, extra: &[String]) -> Self {
        let mut data = extra.iter().map(String::len).sum::<usize>();
        let mut nulls = false;
        for text in dict.texts() {
            match text {
                Some(t) => data += t.len(),
                None => nulls = true,
            }
        }
        ValuesLayout {
            len: dict.len() + extra.len(),
            data,
            nulls,
        }
    }

    /// What `get_array_memory_size` reports for the built array: the
    /// `StringArray` struct, `len + 1` `i32` offsets, `data` value bytes, and,
    /// when an entry is NULL, a validity bitmap of `len` bits that Arrow
    /// allocates rounded up to a multiple of 64 bytes. [`dict_values_array`]
    /// sizes each buffer to exactly this before appending, so none grows.
    fn bytes(&self) -> usize {
        let offsets = (self.len + 1) * std::mem::size_of::<i32>();
        let validity = if self.nulls {
            self.len.div_ceil(8).next_multiple_of(64)
        } else {
            0
        };
        std::mem::size_of::<StringArray>() + offsets + self.data + validity
    }
}

/// `dict`'s entries then `extra` as one `StringArray`, a non-UTF-8 entry as
/// NULL, its buffers allocated to `layout`. The entries' text was validated
/// once when the dictionary decoded.
fn dict_values_array(dict: &DictValues, extra: &[String], layout: &ValuesLayout) -> ArrayRef {
    let mut builder = StringBuilder::with_capacity(layout.len, layout.data);
    for text in dict.texts() {
        builder.append_option(text);
    }
    for value in extra {
        builder.append_value(value);
    }
    Arc::new(builder.finish())
}

/// Whether a cursor sets the key at a row, and for a `Str` cursor the text its
/// presence test already validated.
enum Presence<'a> {
    Absent,
    Present,
    Text(&'a str),
}

impl<'a> DeclaredCursor<'a> {
    fn resolve(view: &ColumnarBlockView<'a>, col: AttrColumn) -> Self {
        match col.ty {
            FieldType::Str => DeclaredCursor::Str(StrCursor::resolve(view, col.column_id)),
            FieldType::Bytes => DeclaredCursor::Bytes(view.bytes_cursor(col.column_id)),
            FieldType::I64 => DeclaredCursor::I64(view.i64_cursor(col.column_id)),
            FieldType::F64 => DeclaredCursor::F64(view.f64_bits_cursor(col.column_id)),
            FieldType::Bool => DeclaredCursor::Bool(view.bool_cursor(col.column_id)),
        }
    }

    /// Plain-page `Str` cells validated through this cursor; zero for any
    /// other cursor.
    fn str_cells_validated(&self) -> u64 {
        match self {
            DeclaredCursor::Str(c) => c.validated.get(),
            _ => 0,
        }
    }

    /// Whether the record sets the key in this column at surviving row `i`, with
    /// the same "readable" rule the row path uses: an invalid-UTF-8 `Str` cell is
    /// not a value (matches [`read_str_cell`]), so it must not suppress the
    /// resource/scope fallback. A `Str` cell's validated text is returned with
    /// the answer so the caller does not validate it again.
    fn presence_at(&self, i: usize) -> Presence<'a> {
        let present = match self {
            DeclaredCursor::Str(c) => return c.presence_at(i),
            DeclaredCursor::Bytes(c) => c.at(i).is_some(),
            DeclaredCursor::I64(c) => c.at(i).is_some(),
            DeclaredCursor::F64(c) => c.at(i).is_some(),
            DeclaredCursor::Bool(c) => c.at(i).is_some(),
        };
        if present {
            Presence::Present
        } else {
            Presence::Absent
        }
    }

    /// The cell at surviving row `i` as an [`AttrValue`], or `None` when NULL (or,
    /// for `Str`, not UTF-8). Used for the multi-occurrence non-`Str` builders and
    /// the synthetic per-key columns; the `Str` builder reads `&str` directly so
    /// it never allocates a throwaway `String` (#875).
    fn value_at(&self, i: usize) -> Option<AttrValue> {
        match self {
            DeclaredCursor::Str(c) => c.text_at(i).map(|s| AttrValue::Str(s.to_string())),
            DeclaredCursor::Bytes(c) => c.at(i).map(|b| AttrValue::Bytes(b.to_vec())),
            DeclaredCursor::I64(c) => c.at(i).map(AttrValue::I64),
            DeclaredCursor::F64(c) => c.at(i).map(|bits| AttrValue::F64(f64::from_bits(bits))),
            DeclaredCursor::Bool(c) => c.at(i).map(AttrValue::Bool),
        }
    }

    /// [`Self::value_at`] read in place: the cell at surviving row `i`, or
    /// `None` when NULL (or, for `Str`, not UTF-8).
    fn cell_at(&self, i: usize) -> Option<Cell<'a>> {
        match self {
            DeclaredCursor::Str(c) => c.text_at(i).map(Cell::Str),
            DeclaredCursor::Bytes(c) => c.at(i).map(Cell::Bytes),
            DeclaredCursor::I64(c) => c.at(i).map(Cell::I64),
            DeclaredCursor::F64(c) => c.at(i).map(Cell::F64),
            DeclaredCursor::Bool(c) => c.at(i).map(Cell::Bool),
        }
    }
}

/// One attribute value as the row-path batch build reads it: a scalar read in
/// place from a decoded block column, or a decoded stream or `attrs_raw`
/// entry's value. A `List`/`Map` value is the only one kept as an
/// [`AttrValue`]; [`Cell::of`] maps every scalar variant to its own arm, so
/// two equal values read from either source are one `Cell`.
#[derive(Clone, Copy)]
enum Cell<'a> {
    Str(&'a str),
    Bytes(&'a [u8]),
    I64(i64),
    /// The value's bit pattern, as the F64 column stores it.
    F64(u64),
    Bool(bool),
    /// A `List` or `Map` value.
    Nested(&'a AttrValue),
}

impl<'a> Cell<'a> {
    fn of(v: &'a AttrValue) -> Self {
        match v {
            AttrValue::Str(s) => Cell::Str(s),
            AttrValue::Bytes(b) => Cell::Bytes(b),
            AttrValue::I64(n) => Cell::I64(*n),
            AttrValue::F64(f) => Cell::F64(f.to_bits()),
            AttrValue::Bool(b) => Cell::Bool(*b),
            AttrValue::List(_) | AttrValue::Map(_) => Cell::Nested(v),
        }
    }

    fn as_str(self) -> Option<&'a str> {
        match self {
            Cell::Str(s) => Some(s),
            _ => None,
        }
    }

    /// Write the value as [`attr_value_to_string`] renders it, with no
    /// `String` for a scalar.
    fn render(self, out: &mut impl std::fmt::Write) -> std::fmt::Result {
        match self {
            Cell::Str(s) => out.write_str(s),
            Cell::Bytes(b) => b.iter().try_for_each(|byte| write!(out, "{byte:02x}")),
            Cell::I64(n) => write!(out, "{n}"),
            Cell::F64(bits) => write!(out, "{}", f64::from_bits(bits)),
            Cell::Bool(b) => write!(out, "{b}"),
            Cell::Nested(v) => out.write_str(&attr_value_to_string(v)),
        }
    }
}

/// Append `cell` rendered to text ([`Cell::render`]) as the builder's next
/// value, or NULL for `None`.
fn append_rendered(out: &mut StringBuilder, cell: Option<Cell<'_>>) -> DFResult<()> {
    match cell {
        Some(cell) => {
            cell.render(out)
                .map_err(|e| DataFusionError::Internal(format!("attribute render: {e}")))?;
            out.append_value("");
        }
        None => out.append_null(),
    }
    Ok(())
}

/// The index into `cols`/`cursors` of the record's WINNING occurrence of a key
/// at surviving row `i`, or `None` when the record does not set the key, plus
/// the winner's text when it is a `Str` cursor (validated once, by the presence
/// test).
///
/// The highest FIELD_DIR type byte wins, and among equal type bytes the last
/// one, the tie-break `max_by_key` gives; see [`DeclaredPlan::winning_idx`] for
/// the rule this implements.
fn winner_at<'a>(
    cols: &[AttrColumn],
    cursors: &[DeclaredCursor<'a>],
    i: usize,
) -> Option<(usize, Option<&'a str>)> {
    let mut best: Option<(usize, u8, Option<&'a str>)> = None;
    for (k, (col, cursor)) in cols.iter().zip(cursors).enumerate() {
        let text = match cursor.presence_at(i) {
            Presence::Absent => continue,
            Presence::Present => None,
            Presence::Text(s) => Some(s),
        };
        let ty = col.ty.to_u8();
        if best.is_none_or(|(_, b, _)| ty >= b) {
            best = Some((k, ty, text));
        }
    }
    best.map(|(k, _, text)| (k, text))
}

/// One declared column's FIELD_DIR resolution for a block, done once rather than
/// per row (ADR-0099 decision 2). Every FIELD_DIR column of the key is resolved
/// to a cursor once when the plan is built; the row loop then reads through the
/// cursors with no per-cell column lookup (#875).
struct DeclaredPlan<'d, 'a> {
    dc: &'d DeclaredColumn,
    /// The raw FIELD_DIR columns of this key, across all stored types. Kept for
    /// their type bytes, which order the occurrences ([`winner_at`]).
    cols: Vec<AttrColumn>,
    /// Cursors parallel to [`Self::cols`], resolved once for the block.
    cursors: Vec<DeclaredCursor<'a>>,
    /// Index into [`Self::cols`]/[`Self::cursors`] of the declared-type column,
    /// if the key has one. A record row whose value lives here reads that value;
    /// a row whose value lives in a different-typed column of the same key reads
    /// NULL (record wins, wrong variant), matching the row path exactly.
    matching_idx: Option<usize>,
}

impl<'d, 'a> DeclaredPlan<'d, 'a> {
    fn build(view: &ColumnarBlockView<'a>, dc: &'d DeclaredColumn) -> DeclaredPlan<'d, 'a> {
        let cols: Vec<AttrColumn> = view.attr_columns_for(&dc.key).collect();
        let declared_ty = declared_field_type(dc.ty);
        let matching_idx = cols.iter().position(|c| c.ty == declared_ty);
        let cursors = cols
            .iter()
            .map(|&c| DeclaredCursor::resolve(view, c))
            .collect();
        DeclaredPlan {
            dc,
            cols,
            cursors,
            matching_idx,
        }
    }

    /// The cursor over the declared-type column, if any.
    fn matching_cursor(&self) -> Option<&DeclaredCursor<'a>> {
        self.matching_idx.map(|k| &self.cursors[k])
    }

    /// True when the key's only FIELD_DIR column is the declared-type one, so a
    /// single cursor read is both the presence answer and the value: the
    /// double read (`attr_present` then `read_typed_cell`) collapses to one
    /// (deliverable 2, #875).
    fn single_matching(&self) -> bool {
        self.cursors.len() == 1 && self.matching_idx == Some(0)
    }

    /// The index into [`Self::cols`]/[`Self::cursors`] of the record's WINNING
    /// occurrence of the key at surviving row `i`, or `None` when the record does
    /// not set the key at all.
    ///
    /// A record that carries one name in several FIELD_DIR columns (a name
    /// written as both a string and an integer splits into two columns) resolves
    /// to one value, and which one is fixed by docs/log-segment-format.md
    /// ("Within the record layer"): `rebuild_record` lays a record's columnar
    /// occurrences out ascending by FIELD_DIR type byte and `merged_attrs` folds
    /// that list last-wins, so the occurrence with the highest type byte wins.
    /// The `attrs_raw` overflow tier, which beats every columnar occurrence,
    /// cannot appear here: a block carrying an `attrs_raw` page falls the whole
    /// segment back to the row path before the fast path builds a column.
    ///
    /// `max_by_key` returns the LAST maximum, which is the tie-break the same
    /// paragraph pins; the type byte is read from [`Self::cols`] rather than
    /// from FIELD_DIR position, so the answer does not depend on the directory's
    /// sort order.
    ///
    /// The fused `single_matching` reads get the same answer from the single
    /// matching read.
    fn winning_idx(&self, i: usize) -> Option<usize> {
        self.winner(i).map(|(k, _)| k)
    }

    /// [`winning_idx`](Self::winning_idx) plus the winner's text when it is the
    /// `Str` cursor, as its presence test validated it ([`winner_at`]).
    fn winner(&self, i: usize) -> Option<(usize, Option<&'a str>)> {
        winner_at(&self.cols, &self.cursors, i)
    }
}

/// The [`FieldType`] a declared column resolves its FIELD_DIR column at. A
/// `match` (not a two-arm `if`) so a future declared `f64` (ADR-0090, deferred)
/// slots in as one more arm rather than silently falling through.
fn declared_field_type(ty: DeclaredType) -> FieldType {
    match ty {
        DeclaredType::Str => FieldType::Str,
        DeclaredType::I64 => FieldType::I64,
        DeclaredType::Bool => FieldType::Bool,
        DeclaredType::Bytes => FieldType::Bytes,
    }
}

/// The block's per-`stream_ref` decoded resource/scope scalar attributes, cached
/// so a block's streams are each decoded once even though the fallback is a
/// per-row lookup. This is the fast path's only stream-blob decode, reached only
/// for a declared key a record row does not set in a FIELD_DIR column; a query
/// whose declared keys are all record attributes never enters it.
fn resource_attrs<'c>(
    view: &ColumnarBlockView<'_>,
    cache: &'c mut HashMap<u32, Arc<Vec<(String, AttrValue)>>>,
    stream_ref: u32,
) -> DFResult<&'c Arc<Vec<(String, AttrValue)>>> {
    match cache.entry(stream_ref) {
        std::collections::hash_map::Entry::Occupied(e) => Ok(e.into_mut()),
        std::collections::hash_map::Entry::Vacant(e) => {
            let blob = view.stream_attrs_of(stream_ref).ok_or_else(|| {
                DataFusionError::from(SqlError::CorruptStreamAttrs(
                    "columnar fast path: stream_ref has no STREAM_DIR entry".to_string(),
                ))
            })?;
            let decoded = Arc::new(decode_stream_attrs(blob)?);
            Ok(e.insert(decoded))
        }
    }
}

/// Per-column, per-block resolver for a declared key's merged value under the
/// same record-wins-over-resource precedence the row path's [`merged_attrs`] +
/// [`find_attr`] produce.
///
/// Three parts of the merge that do not vary by row are resolved once here rather
/// than in the per-row read. [`DeclaredPlan::single_matching`] and the
/// declared-type cursor ([`DeclaredPlan::matching_cursor`]) are plan-invariant
/// and become fields. The resource/scope fallback ([`find_attr`] over the decoded
/// stream attributes) returns the same answer for every row sharing a
/// `stream_ref`, so it is memoized per `stream_ref`: its scan and the one clone
/// of its result run once per distinct stream in the block, not once per row.
///
/// The precedence is ADR-0090 decision 7: the record's own value wins if it sets
/// the key in any FIELD_DIR column; a record whose winning occurrence
/// ([`DeclaredPlan::winning_idx`]) is at a different type yields NULL and does
/// NOT consult the fallback; only a record that does not set the key at all
/// reads the resource/scope value. The `single_matching` fast path still treats
/// a `Str` cell that is not valid UTF-8 as absent, falling through to the
/// fallback.
struct DeclaredResolver<'p, 'd, 'a> {
    plan: &'p DeclaredPlan<'d, 'a>,
    /// [`DeclaredPlan::single_matching`], resolved once for the block.
    single_matching: bool,
    /// [`DeclaredPlan::matching_cursor`], resolved once for the block.
    matching_cursor: Option<&'p DeclaredCursor<'a>>,
    /// Memo of the resource/scope fallback value per `stream_ref`, so the
    /// [`find_attr`] scan runs once per distinct stream, not once per row.
    fallback: HashMap<u32, Option<AttrValue>>,
    /// How many times the fallback scan actually ran: exactly the number of
    /// distinct stream refs that reached the fallback. Pinned by the
    /// memoization test.
    resolve_count: usize,
    /// The scan's shared-dictionary values, read by a declared `Str` build.
    str_values: SharedStrValuesCache,
    /// A declared `Str` column's keys and values for every surviving row of
    /// the block, built by the block's first chunk and sliced by every chunk.
    str_block: Option<StrBlock>,
}

/// One block's declared `Str` column ([`build_declared_str_columnar`]).
struct StrBlock {
    keys: Int32Array,
    values: ArrayRef,
}

impl<'p, 'd, 'a> DeclaredResolver<'p, 'd, 'a> {
    /// A resolver with a values cache of its own, which lives for this block,
    /// charged to an unbounded pool.
    #[cfg(test)]
    fn new(plan: &'p DeclaredPlan<'d, 'a>) -> Self {
        Self::with_str_values(plan, test_str_values(&unbounded_pool()))
    }

    fn with_str_values(plan: &'p DeclaredPlan<'d, 'a>, str_values: SharedStrValuesCache) -> Self {
        DeclaredResolver {
            plan,
            single_matching: plan.single_matching(),
            matching_cursor: plan.matching_cursor(),
            fallback: HashMap::new(),
            resolve_count: 0,
            str_values,
            str_block: None,
        }
    }

    /// The resource/scope fallback value for `stream_ref`, memoized. The
    /// [`find_attr`] scan and the one clone of its result run once per distinct
    /// stream; every later row of the same stream reads the memo.
    fn fallback_value(
        &mut self,
        view: &ColumnarBlockView<'_>,
        cache: &mut HashMap<u32, Arc<Vec<(String, AttrValue)>>>,
        stream_ref: u32,
    ) -> DFResult<&Option<AttrValue>> {
        match self.fallback.entry(stream_ref) {
            std::collections::hash_map::Entry::Occupied(e) => Ok(e.into_mut()),
            std::collections::hash_map::Entry::Vacant(e) => {
                let resource = resource_attrs(view, cache, stream_ref)?;
                let value = find_attr(resource, &self.plan.dc.key).cloned();
                self.resolve_count += 1;
                Ok(e.insert(value))
            }
        }
    }

    /// The cursor over the key's one FIELD_DIR column when
    /// [`DeclaredPlan::single_matching`] holds for the block, else `None`.
    fn single_cursor(&self) -> Option<&'p DeclaredCursor<'a>> {
        self.matching_cursor.filter(|_| self.single_matching)
    }

    /// The resource/scope value for surviving row `i`'s stream, for a row the
    /// record does not set the key at; `None` when the stream has none.
    fn fallback_at(
        &mut self,
        view: &ColumnarBlockView<'_>,
        i: usize,
        cache: &mut HashMap<u32, Arc<Vec<(String, AttrValue)>>>,
    ) -> DFResult<Option<&AttrValue>> {
        let Some(stream_ref) = view.stream_ref(i) else {
            return Ok(None);
        };
        Ok(self.fallback_value(view, cache, stream_ref)?.as_ref())
    }

    /// The merged value of the declared key at surviving row `i`. Returns the
    /// record-column value when the record's WINNING occurrence of the key
    /// ([`DeclaredPlan::winning_idx`]) is at the declared type; `None` when that
    /// winner is at a different type (wrong variant, NULL by ADR-0090 decision
    /// 7), including the case where the record also has a declared-type cell at
    /// this row that the winner shadows. Only when the record does not set the
    /// key at all is the resource/scope fallback consulted, whose variant the
    /// caller checks against the declared type.
    fn merged_value(
        &mut self,
        view: &ColumnarBlockView<'_>,
        i: usize,
        cache: &mut HashMap<u32, Arc<Vec<(String, AttrValue)>>>,
    ) -> DFResult<Option<AttrValue>> {
        if self.single_matching {
            // Fused: the one matching-column read is both the presence test and
            // the value (deliverable 2, #875). `value_at` is `Some` exactly when
            // the record sets the key at the declared type; `None` (absent, or a
            // `Str` cell that is not UTF-8) falls through to the resource/scope
            // value, matching the row path.
            if let Some(v) = self.matching_cursor.and_then(|c| c.value_at(i)) {
                return Ok(Some(v));
            }
        } else if let Some(win) = self.plan.winning_idx(i) {
            // Record wins. Its value is the cell of the occurrence that wins the
            // record layer's last-occurrence-wins order
            // ([`DeclaredPlan::winning_idx`]), or NULL when that winner is of a
            // type other than the declared one (ADR-0090 decision 7); either way
            // the fallback is not consulted.
            return Ok(if Some(win) == self.plan.matching_idx {
                self.plan.cursors[win].value_at(i)
            } else {
                None
            });
        }
        Ok(self.fallback_at(view, i, cache)?.cloned())
    }
}

/// Append a merged `I64` value, or NULL for an absent value or another variant.
fn append_i64(b: &mut Int64Builder, v: Option<&AttrValue>) {
    match v {
        Some(AttrValue::I64(v)) => b.append_value(*v),
        _ => b.append_null(),
    }
}

/// Append a merged `Bool` value, or NULL for an absent value or another variant.
fn append_bool(b: &mut BooleanBuilder, v: Option<&AttrValue>) {
    match v {
        Some(AttrValue::Bool(v)) => b.append_value(*v),
        _ => b.append_null(),
    }
}

/// Append a merged `Bytes` value, or NULL for an absent value or another
/// variant.
fn append_bytes(b: &mut BinaryBuilder, v: Option<&AttrValue>) {
    match v {
        Some(AttrValue::Bytes(bytes)) => b.append_value(bytes),
        // Parity with the row path: a resource/scope `List`/`Map` value is
        // canonicalized. In the eligible (no `attrs_raw`) case a record's
        // `List`/`Map` is already stored as a canonicalized `Bytes` column, and
        // `decode_stream_attrs` omits nested resource values, so this arm is
        // effectively dead here; it is kept identical to `declared_column_array`.
        Some(v @ (AttrValue::List(_) | AttrValue::Map(_))) => {
            b.append_value(canonical_value_bytes(v))
        }
        _ => b.append_null(),
    }
}

/// Build one declared typed attribute column for surviving rows `start..end`
/// straight from the view (ADR-0099 decision 2). Byte-identical to
/// [`declared_column_array`] over the same input: a value whose variant matches
/// the declared type is appended natively, and every other case -- absent key,
/// or a value of a different variant -- appends NULL, never a cast (ADR-0090
/// decision 7). The `Bytes` arm applies the same `List`/`Map` canonicalization.
///
/// The `match` on the declared type mirrors [`declared_column_array`], so a
/// future declared `f64` slots in as one arm on both paths.
///
/// When [`DeclaredPlan::single_matching`] holds, the `I64`, `Bool` and `Bytes`
/// arms read each row's cell straight from the one cursor (ADR-2121 D2): a
/// present cell is appended with no [`AttrValue`], and only an absent cell
/// takes the resource/scope fallback, the order
/// [`DeclaredResolver::merged_value`] follows. Every other block goes through
/// `merged_value` per cell.
fn build_declared_columnar_array(
    view: &ColumnarBlockView<'_>,
    resolver: &mut DeclaredResolver<'_, '_, '_>,
    start: usize,
    end: usize,
    cache: &mut HashMap<u32, Arc<Vec<(String, AttrValue)>>>,
) -> DFResult<ArrayRef> {
    let plan = resolver.plan;
    let single = resolver.single_cursor();
    Ok(match plan.dc.ty {
        DeclaredType::Str => build_declared_str_columnar(view, resolver, start, end, cache)?,
        DeclaredType::I64 => {
            if let Some(DeclaredCursor::I64(cursor)) = single {
                return declared_i64_from_buffers(
                    view,
                    resolver,
                    &cursor.values(),
                    start,
                    end,
                    cache,
                );
            }
            let mut b = Int64Builder::with_capacity(end - start);
            for i in start..end {
                append_i64(&mut b, resolver.merged_value(view, i, cache)?.as_ref());
            }
            Arc::new(b.finish())
        }
        DeclaredType::Bool => {
            let mut b = BooleanBuilder::with_capacity(end - start);
            if let Some(DeclaredCursor::Bool(c)) = single {
                for i in start..end {
                    match c.at(i) {
                        Some(v) => b.append_value(v),
                        None => append_bool(&mut b, resolver.fallback_at(view, i, cache)?),
                    }
                }
            } else {
                for i in start..end {
                    append_bool(&mut b, resolver.merged_value(view, i, cache)?.as_ref());
                }
            }
            Arc::new(b.finish())
        }
        DeclaredType::Bytes => {
            let mut b = BinaryBuilder::new();
            if let Some(DeclaredCursor::Bytes(c)) = single {
                for i in start..end {
                    match c.at(i) {
                        Some(bytes) => b.append_value(bytes),
                        None => append_bytes(&mut b, resolver.fallback_at(view, i, cache)?),
                    }
                }
            } else {
                for i in start..end {
                    append_bytes(&mut b, resolver.merged_value(view, i, cache)?.as_ref());
                }
            }
            Arc::new(b.finish())
        }
    })
}

/// The declared `I64` arm of [`build_declared_columnar_array`] when the key's
/// only FIELD_DIR column is the `I64` one: the record's cells come from the
/// column's buffers through [`int_column_array`], and only a row the record
/// does not set reads the resource/scope fallback, the same order the
/// per-cell build follows. The array is rebuilt only when a fallback supplies
/// a value.
fn declared_i64_from_buffers(
    view: &ColumnarBlockView<'_>,
    resolver: &mut DeclaredResolver<'_, '_, '_>,
    values: &ravel_logseg::I64Values<'_>,
    start: usize,
    end: usize,
    cache: &mut HashMap<u32, Arc<Vec<(String, AttrValue)>>>,
) -> DFResult<ArrayRef> {
    use datafusion::arrow::array::{Array, Int64Array};
    let array: Int64Array = int_column_array(values, start, end, true)?;
    if array.null_count() == 0 {
        return Ok(Arc::new(array));
    }
    let mut filled: Vec<(usize, i64)> = Vec::new();
    for k in 0..array.len() {
        if array.is_null(k)
            && let Some(AttrValue::I64(v)) = resolver.fallback_at(view, start + k, cache)?
        {
            filled.push((k, *v));
        }
    }
    if filled.is_empty() {
        return Ok(Arc::new(array));
    }
    let mut b = Int64Builder::with_capacity(array.len());
    let mut fill = filled.into_iter().peekable();
    for k in 0..array.len() {
        match fill.next_if(|&(at, _)| at == k) {
            Some((_, v)) => b.append_value(v),
            None if array.is_null(k) => b.append_null(),
            None => b.append_value(array.value(k)),
        }
    }
    Ok(Arc::new(b.finish()))
}

/// Build a declared `Str` column as an Arrow `Dictionary(Int32, Utf8)` for
/// surviving rows `start..end` (ADR-0099 decision 5, ADR-2773 decision D3).
///
/// The block's first chunk builds the column's keys for every surviving row of
/// the block and its one values array ([`build_str_block`]); every chunk
/// copies its rows' keys ([`chunk_keys`]) over that values array, so no chunk
/// copies a string.
/// The logical values are the ones [`declared_column_array`]'s `Str` arm
/// produces on the row path, so a fast-path batch and a fallback batch
/// validate against the one schema DataFusion checks.
fn build_declared_str_columnar(
    view: &ColumnarBlockView<'_>,
    resolver: &mut DeclaredResolver<'_, '_, '_>,
    start: usize,
    end: usize,
    cache: &mut HashMap<u32, Arc<Vec<(String, AttrValue)>>>,
) -> DFResult<ArrayRef> {
    let block = match resolver.str_block.take() {
        Some(block) => block,
        None => build_str_block(view, resolver, cache)?,
    };
    let built = if start <= end && end <= block.keys.len() {
        DictionaryArray::<Int32Type>::try_new(
            chunk_keys(&block.keys, start, end),
            Arc::clone(&block.values),
        )
        .map(|dict| Arc::new(dict) as ArrayRef)
        .map_err(DataFusionError::from)
    } else {
        Err(DataFusionError::Internal(format!(
            "declared Str rows {start}..{end} outside the block's {} rows",
            block.keys.len()
        )))
    };
    resolver.str_block = Some(block);
    built
}

/// The keys of rows `start..end` (in bounds) in buffers of their own, so a
/// chunk's footprint counts its own keys and not the whole block's. A chunk
/// covering the block shares the block's buffers.
fn chunk_keys(keys: &Int32Array, start: usize, end: usize) -> Int32Array {
    use datafusion::arrow::array::Array;
    if start == 0 && end == keys.len() {
        return keys.clone();
    }
    let slice = keys.slice(start, end - start);
    let nulls = slice
        .nulls()
        .filter(|n| n.null_count() > 0)
        .map(|n| NullBuffer::new(n.iter().collect()));
    Int32Array::new(slice.values().iter().copied().collect(), nulls)
}

/// The declared `Str` column for every surviving row of the block.
///
/// - **Dictionary page** ([`ColumnarBlockView::str_dict`] returns `Some`): the
///   values are the page's shared dictionary, built into a `StringArray` once
///   per dictionary for the scan ([`StrValuesCache`]), a non-UTF-8 entry
///   NULL. A row the record sets in the `Str` column keeps its page key, and
///   no key points at a NULL entry: a non-UTF-8 entry is no value, so the row
///   reads the fallback below. A row whose winning occurrence
///   ([`DeclaredPlan::winning_idx`]) is of another type is NULL (ADR-0090
///   decision 7).
/// - **Plain page** (`str_dict` returns `None`, or the key has no `Str`
///   FIELD_DIR column at all): the values are the record's present cells in
///   row order, each validated once, so their keys are the identity.
///
/// A row the record does not set reads the resource/scope fallback, whose
/// value is appended past the record's values: on a plain page once per
/// distinct stream in the block, on a dictionary page once per distinct value,
/// sorted ([`canonical_fallbacks`]).
///
/// When a decoded-cache entry holds the column (ADR-3326, values-memo
/// amendment), a dictionary's base values are the entry's memo array, and a
/// plain column that meets the fast path's preconditions
/// ([`StrCursor::plain_memo`], plus a single-typed key) skips the loop: its
/// keys are the identity and its values the memo array, byte-identical to the
/// loop's (`memo_str_block_is_byte_identical_to_the_loop`). A dictionary
/// block that meets the key path's preconditions ([`StrCursor::dict_memo_keys`],
/// plus a single-typed key) skips it too: its keys are the entry's own,
/// shared, with the same bytes the loop would write (same test).
fn build_str_block(
    view: &ColumnarBlockView<'_>,
    resolver: &mut DeclaredResolver<'_, '_, '_>,
    cache: &mut HashMap<u32, Arc<Vec<(String, AttrValue)>>>,
) -> DFResult<StrBlock> {
    let n = view.surviving_count();
    let plan = resolver.plan;
    let single_matching = resolver.single_matching;
    // The declared-type (`Str`) column's cursor; `None` when the key has no
    // `Str` column at all (then only the resource/scope fallback yields a value).
    let matching_str = match plan.matching_cursor() {
        Some(DeclaredCursor::Str(c)) => Some(c),
        _ => None,
    };
    // A served or just-admitted plain column no filter narrowed, every row
    // present: every row's text is its record's, so the keys are the identity
    // and the values the column's memo array, the same bytes the loop below
    // would copy (ADR-3326, zero-copy values amendment, decision 2).
    if single_matching
        && let Some(cursor) = matching_str
        && cursor.dict.is_none()
        && let Some(memo) = cursor.plain_memo(n, view.record_count())
    {
        let keys: Vec<i32> = (0..str_key(n)?).collect();
        let values = lock_str_values(&resolver.str_values).memo_block_values(&memo)?;
        #[cfg(test)]
        PLAIN_MEMO_FAST_PATHS.with(|c| c.set(c.get() + 1));
        return Ok(StrBlock {
            keys: Int32Array::new(keys.into(), None),
            values,
        });
    }
    // A served or just-admitted block's own dictionary, every entry UTF-8,
    // no filter narrowing it, every row present: every row's key is its
    // page key, so the keys are the entry's own and the values the memo
    // array, the bytes the loop below would produce (decision 2, second
    // paragraph).
    if single_matching
        && let Some(cursor) = matching_str
        && let Some((memo, keys)) = cursor.dict_memo_keys(n, view.record_count())
        && let Some(dict) = cursor.dict.as_ref()
    {
        let values =
            lock_str_values(&resolver.str_values).values(dict.values(), Vec::new(), Some(&memo))?;
        #[cfg(test)]
        DICT_MEMO_KEY_PATHS.with(|c| c.set(c.get() + 1));
        return Ok(StrBlock {
            keys: Int32Array::new(keys, None),
            values,
        });
    }
    let mut keys: Vec<i32> = Vec::with_capacity(n);
    let mut nulls = NullBufferBuilder::new(n);
    let mut fallbacks = StrFallbacks::default();
    let values = match matching_str.and_then(|c| c.dict.as_ref().map(|d| (c, d))) {
        Some((cursor, dict)) => {
            let shared = dict.values();
            let base = i32::try_from(shared.len()).map_err(|_| {
                DataFusionError::Internal("declared Str dictionary exceeds i32 keys".into())
            })?;
            for i in 0..n {
                let record = if single_matching {
                    cursor.dict_key(i).map(Some)
                } else {
                    plan.winning_idx(i).map(|win| {
                        (Some(win) == plan.matching_idx)
                            .then(|| cursor.dict_key(i))
                            .flatten()
                    })
                };
                let key = match record {
                    Some(key) => key,
                    // A placeholder below zero until the fallback values are
                    // all known: fallback slot `s` is key `-1 - s`.
                    None => fallbacks.slot(view, resolver, cache, i)?.map(|s| -1 - s),
                };
                push_key(&mut keys, &mut nulls, key);
            }
            let (extra, slots) = canonical_fallbacks(fallbacks.values)?;
            for k in keys.iter_mut().filter(|k| **k < 0) {
                let slot = usize::try_from(-1 - *k)
                    .ok()
                    .and_then(|s| slots.get(s).copied())
                    .ok_or_else(|| {
                        DataFusionError::Internal("declared Str fallback slot out of range".into())
                    })?;
                *k = base + slot;
            }
            let memo = cursor.dict_memo();
            lock_str_values(&resolver.str_values).values(shared, extra, memo.as_ref())?
        }
        None => {
            let mut texts: Vec<&str> = Vec::with_capacity(n);
            for i in 0..n {
                let record = if single_matching {
                    // A `None` here (absent, or not UTF-8) falls through to
                    // the fallback, matching the row path.
                    matching_str.and_then(|c| c.text_at(i)).map(Some)
                } else {
                    // The winning occurrence's text, as its presence test
                    // validated it, or NULL when that winner sits in a
                    // different-typed column of the same key.
                    plan.winner(i).map(|(win, text)| {
                        (Some(win) == plan.matching_idx).then_some(text).flatten()
                    })
                };
                let key = match record {
                    Some(Some(text)) => {
                        texts.push(text);
                        Some(str_key(texts.len() - 1)?)
                    }
                    Some(None) => None,
                    // A placeholder below zero until the record's values are
                    // all known: fallback slot `s` is key `-1 - s`.
                    None => fallbacks.slot(view, resolver, cache, i)?.map(|s| -1 - s),
                };
                push_key(&mut keys, &mut nulls, key);
            }
            let base = str_key(texts.len())?;
            for k in keys.iter_mut().filter(|k| **k < 0) {
                *k = base - 1 - *k;
            }
            lock_str_values(&resolver.str_values).block_values(&texts, &fallbacks.values)?
        }
    };
    Ok(StrBlock {
        keys: Int32Array::new(keys.into(), nulls.finish()),
        values,
    })
}

fn push_key(keys: &mut Vec<i32>, nulls: &mut NullBufferBuilder, key: Option<i32>) {
    keys.push(key.unwrap_or(0));
    nulls.append(key.is_some());
}

fn str_key(at: usize) -> DFResult<i32> {
    i32::try_from(at)
        .map_err(|_| DataFusionError::Internal("declared Str values exceed i32 keys".into()))
}

/// `values` sorted and deduplicated, and each input slot's index in that
/// list. Blocks of one dictionary that show the same fallback values, from
/// whichever streams in whichever order, then key one [`StrValuesCache`]
/// extended array.
fn canonical_fallbacks(values: Vec<String>) -> DFResult<(Vec<String>, Vec<i32>)> {
    let mut sorted = values.clone();
    sorted.sort_unstable();
    sorted.dedup();
    let slots = values
        .iter()
        .map(|v| str_key(sorted.partition_point(|s| s < v)))
        .collect::<DFResult<_>>()?;
    Ok((sorted, slots))
}

/// The resource/scope `Str` fallback values one block's declared `Str` column
/// appends, each stream's once, in the order the streams are first read.
#[derive(Default)]
struct StrFallbacks {
    values: Vec<String>,
    /// Each stream's slot in [`Self::values`], `None` for a stream with no
    /// `Str` value for the key.
    slots: HashMap<u32, Option<i32>>,
}

impl StrFallbacks {
    /// The slot of surviving row `i`'s stream's fallback value, or `None` when
    /// the stream has no `Str` value for the key.
    fn slot(
        &mut self,
        view: &ColumnarBlockView<'_>,
        resolver: &mut DeclaredResolver<'_, '_, '_>,
        cache: &mut HashMap<u32, Arc<Vec<(String, AttrValue)>>>,
        i: usize,
    ) -> DFResult<Option<i32>> {
        let Some(stream_ref) = view.stream_ref(i) else {
            return Ok(None);
        };
        if let Some(slot) = self.slots.get(&stream_ref) {
            return Ok(*slot);
        }
        let slot = match resolver.fallback_value(view, cache, stream_ref)? {
            Some(AttrValue::Str(s)) => {
                let slot = str_key(self.values.len())?;
                self.values.push(s.clone());
                Some(slot)
            }
            _ => None,
        };
        self.slots.insert(stream_ref, slot);
        Ok(slot)
    }
}

/// One synthetic per-key attribute column's FIELD_DIR resolution for a block
/// (issue #1768), the map-rendering sibling of [`DeclaredPlan`]. It resolves
/// every FIELD_DIR column of the key to a cursor once, so the row loop reads a
/// value with no per-cell column lookup.
struct AttrKeyPlan<'a> {
    key: String,
    /// The raw FIELD_DIR columns of this key, across all stored types.
    cols: Vec<AttrColumn>,
    /// Cursors parallel to [`Self::cols`], resolved once for the block.
    cursors: Vec<DeclaredCursor<'a>>,
}

impl<'a> AttrKeyPlan<'a> {
    fn build(view: &ColumnarBlockView<'a>, key: &str) -> AttrKeyPlan<'a> {
        let cols: Vec<AttrColumn> = view.attr_columns_for(key).collect();
        let cursors = cols
            .iter()
            .map(|&c| DeclaredCursor::resolve(view, c))
            .collect();
        AttrKeyPlan {
            key: key.to_string(),
            cols,
            cursors,
        }
    }
}

/// Per-key, per-block resolver for a synthetic attribute column's merged value
/// rendered as text (issue #1768). Unlike [`DeclaredResolver`], which yields
/// NULL for a record value whose variant does not match the declared type, this
/// renders the WINNING value of any variant to text with
/// [`attr_value_to_string`], reproducing the `attrs` map's own rendering and its
/// divergence from a declared column. The resource/scope fallback is memoized
/// per `stream_ref` exactly as `DeclaredResolver` does.
struct AttrKeyResolver<'p, 'a> {
    plan: &'p AttrKeyPlan<'a>,
    fallback: HashMap<u32, Option<String>>,
}

impl<'p, 'a> AttrKeyResolver<'p, 'a> {
    fn new(plan: &'p AttrKeyPlan<'a>) -> Self {
        AttrKeyResolver {
            plan,
            fallback: HashMap::new(),
        }
    }

    /// Append the merged value of the key at surviving row `i` to `out`,
    /// rendered to text, or NULL when the key is absent. The record's own
    /// winning occurrence ([`winner_at`], the [`DeclaredPlan::winning_idx`]
    /// rule) wins over the resource/scope value; only a record that sets the
    /// key in no FIELD_DIR column consults the fallback. The `attrs_raw`
    /// overflow tier cannot appear here: a block carrying an `attrs_raw` page
    /// takes the row path instead. A record value is rendered straight from
    /// its cell ([`Cell::render`]), with no [`AttrValue`] and no `String` per
    /// cell (ADR-2773 decision 4).
    fn append_at(
        &mut self,
        view: &ColumnarBlockView<'_>,
        i: usize,
        cache: &mut HashMap<u32, Arc<Vec<(String, AttrValue)>>>,
        out: &mut StringBuilder,
    ) -> DFResult<()> {
        if let Some((win, text)) = winner_at(&self.plan.cols, &self.plan.cursors, i) {
            // A winning occurrence is present by construction; a `Str`
            // winner's text was validated by the presence test.
            let cell = match text {
                Some(s) => Some(Cell::Str(s)),
                None => self.plan.cursors.get(win).and_then(|c| c.cell_at(i)),
            };
            return append_rendered(out, cell);
        }
        let Some(stream_ref) = view.stream_ref(i) else {
            out.append_null();
            return Ok(());
        };
        let value = match self.fallback.entry(stream_ref) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let resource = resource_attrs(view, cache, stream_ref)?;
                e.insert(find_attr(resource, &self.plan.key).map(attr_value_to_string))
            }
        };
        out.append_option(value.as_deref());
        Ok(())
    }
}

/// Build one synthetic per-key attribute column as a `Utf8` array for surviving
/// rows `start..end` straight from the view (issue #1768). Byte-identical to
/// [`attr_key_column_array`] over the same input.
fn build_attr_key_columnar_array(
    view: &ColumnarBlockView<'_>,
    resolver: &mut AttrKeyResolver<'_, '_>,
    start: usize,
    end: usize,
    cache: &mut HashMap<u32, Arc<Vec<(String, AttrValue)>>>,
) -> DFResult<ArrayRef> {
    let mut b = StringBuilder::new();
    for i in start..end {
        resolver.append_at(view, i, cache, &mut b)?;
    }
    Ok(Arc::new(b.finish()))
}

/// A UTF-8 log field (`body`, `severity_text`) read from the view; a violation
/// is the same client-visible corruption class the row path's `string_from_bytes`
/// produces, never a panic or silently-wrong data.
fn view_str(bytes: &[u8]) -> DFResult<&str> {
    std::str::from_utf8(bytes)
        .map_err(|_| SqlError::CorruptStreamAttrs("log text field not utf-8".to_string()).into())
}

/// Build all of one block's output batches straight from its columnar view
/// (ADR-0099 decision 2), chunked at [`BATCH_ROWS`] exactly as the row path
/// chunks its records, so the two paths' batches are byte-identical. Returns an
/// empty vec for a block with no surviving row. The view borrows the scan, so
/// the whole block is built here and the batches handed back owned, letting the
/// caller drop the view before decoding the next block.
///
/// Every plain-page `Str` cell [`cell_text`] validated for the block is added
/// to `str_cells_validated`, the ravel-sql half of
/// [`BlockMetrics::str_cells_validated`]; a dictionary page validates nothing
/// here.
#[allow(clippy::too_many_arguments)]
pub(super) fn build_columnar_batches(
    view: &ColumnarBlockView<'_>,
    schema: &SchemaRef,
    projection: &[usize],
    declared: &[DeclaredColumn],
    attr_keys: &[String],
    full_len: usize,
    row_refs: Option<RowRefRange>,
    str_values: &SharedStrValuesCache,
    str_cells_validated: &Count,
) -> DFResult<Vec<RecordBatch>> {
    let n = view.surviving_count();
    // Resolve each projected declared column's FIELD_DIR columns to cursors once
    // for the whole block (ADR-0099 decision 2, #875), not per row and not per
    // chunk: the row loop then reads through the cursors with no column lookup.
    // A synthetic per-key column (index >= full_len) is out of `declared`'s
    // range, so this loop skips it; it gets its own plan below.
    let mut plans: HashMap<usize, DeclaredPlan<'_, '_>> = HashMap::new();
    for &idx in projection {
        if (FIRST_DECLARED_COL..full_len).contains(&idx)
            && let Some(dc) = declared.get(idx - FIRST_DECLARED_COL)
        {
            plans.insert(idx, DeclaredPlan::build(view, dc));
        }
    }
    // Synthetic per-key attribute columns (issue #1768): one plan per projected
    // per-key index, resolved once for the whole block like the declared plans.
    let mut attr_plans: HashMap<usize, AttrKeyPlan<'_>> = HashMap::new();
    for &idx in projection {
        if idx >= full_len
            && let Some(key) = attr_keys.get(idx - full_len)
        {
            attr_plans.insert(idx, AttrKeyPlan::build(view, key));
        }
    }
    // One resolver per declared column for the WHOLE block, not per chunk:
    // the fallback memo must survive across `BATCH_ROWS` chunk boundaries, or
    // a block larger than one chunk repeats the find_attr scan per chunk for
    // every stream that spans them.
    let mut resolvers: HashMap<usize, DeclaredResolver<'_, '_, '_>> = plans
        .iter()
        .map(|(idx, plan)| {
            (
                *idx,
                DeclaredResolver::with_str_values(plan, Arc::clone(str_values)),
            )
        })
        .collect();
    let mut attr_resolvers: HashMap<usize, AttrKeyResolver<'_, '_>> = attr_plans
        .iter()
        .map(|(idx, plan)| (*idx, AttrKeyResolver::new(plan)))
        .collect();
    let mut cache: HashMap<u32, Arc<Vec<(String, AttrValue)>>> = HashMap::new();
    let mut out = Vec::new();
    let mut start = 0;
    while start < n {
        let end = (start + BATCH_ROWS).min(n);
        out.push(build_columnar_batch(
            view,
            schema,
            projection,
            &mut resolvers,
            &mut attr_resolvers,
            &mut cache,
            start,
            end,
            row_refs.map(|r| RowRefRange {
                first_row: r.first_row + start,
                ..r
            }),
        )?);
        start = end;
    }
    let validated: u64 = plans
        .values()
        .flat_map(|p| &p.cursors)
        .chain(attr_plans.values().flat_map(|p| &p.cursors))
        .map(DeclaredCursor::str_cells_validated)
        .sum();
    str_cells_validated.add(usize::try_from(validated).unwrap_or(usize::MAX));
    Ok(out)
}

/// Surviving rows `start..end` of a block's integer column as an Arrow array,
/// built from the column's decoded value and validity buffers (ADR-2773
/// decision 1): one copy of the block-row span the rows cover, then a `take`
/// over their offsets in it unless every row of the span survives. With
/// `keep_nulls` an absent cell is NULL; without it, it reads 0, the slot value
/// the decoder writes there. A column the block does not carry reads all-NULL
/// or all-0 the same way.
fn int_column_array<T>(
    col: &ravel_logseg::I64Values<'_>,
    start: usize,
    end: usize,
    keep_nulls: bool,
) -> DFResult<datafusion::arrow::array::PrimitiveArray<T>>
where
    T: datafusion::arrow::datatypes::ArrowPrimitiveType<Native = i64>,
{
    use datafusion::arrow::array::{AsArray, PrimitiveArray};
    use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
    let out_of_range =
        || DataFusionError::Internal("columnar integer column: row out of range".into());
    let rows = col.rows().get(start..end).ok_or_else(out_of_range)?;
    let n = rows.len();
    let Some(values) = col.values() else {
        return Ok(if keep_nulls {
            PrimitiveArray::new_null(n)
        } else {
            PrimitiveArray::try_new(ScalarBuffer::from(vec![0i64; n]), None)?
        });
    };
    let (Some(&first), Some(&last)) = (rows.first(), rows.last()) else {
        return Ok(PrimitiveArray::try_new(
            ScalarBuffer::from(Vec::new()),
            None,
        )?);
    };
    let span = values.get(first..=last).ok_or_else(out_of_range)?;
    let nulls = match col.validity() {
        Some(bits) if keep_nulls => {
            if bits.len().saturating_mul(8) <= last {
                return Err(out_of_range());
            }
            Some(NullBuffer::new(BooleanBuffer::new(
                Buffer::from_slice_ref(bits),
                first,
                span.len(),
            )))
        }
        _ => None,
    };
    let span_array = PrimitiveArray::<T>::try_new(ScalarBuffer::from(span.to_vec()), nulls)?;
    // `rows` is strictly ascending, so a span as long as the row count is
    // exactly the surviving rows.
    if span.len() == n {
        return Ok(span_array);
    }
    let offsets = rows
        .iter()
        .map(|&r| u32::try_from(r - first).map_err(|_| out_of_range()))
        .collect::<DFResult<Vec<u32>>>()?;
    let taken = datafusion::arrow::compute::take(
        &span_array,
        &datafusion::arrow::array::UInt32Array::from(offsets),
        None,
    )?;
    Ok(taken.as_primitive::<T>().clone())
}

/// Surviving rows `start..end` of the view's fixed column `idx` as an Arrow
/// array, or `None` when `idx` is not a fixed column. Shared by the columnar
/// path and the row path ([`build_row_batch`]), which build every fixed column
/// the same way from a block's decoded columns.
///
/// A block read without `ts` (ts on demand) has no `ts` column, and building
/// `ts` from it is an internal error rather than a column of zeros: a scan
/// whose build projection holds `ts` never reads `ts` on demand
/// ([`resolve_columns`]).
fn fixed_column_array(
    view: &ColumnarBlockView<'_>,
    idx: usize,
    start: usize,
    end: usize,
) -> DFResult<Option<ArrayRef>> {
    let array: ArrayRef = match idx {
        LOG_COL_TS => {
            let ts = view.ts_values();
            if !ts.is_column_present() {
                return Err(DataFusionError::Internal(
                    "logs scan: ts projected from a block read without its ts column".into(),
                ));
            }
            Arc::new(int_column_array::<
                datafusion::arrow::datatypes::TimestampNanosecondType,
            >(&ts, start, end, false)?)
        }
        LOG_COL_OBSERVED_TS => Arc::new(int_column_array::<
            datafusion::arrow::datatypes::TimestampNanosecondType,
        >(&view.observed_ts_values(), start, end, false)?),
        LOG_COL_SEVERITY_NUM => {
            let raw = int_column_array::<datafusion::arrow::datatypes::Int64Type>(
                &view.severity_num_values(),
                start,
                end,
                false,
            )?;
            Arc::new(UInt8Array::from_iter_values(
                raw.values().iter().map(|&v| v as u8),
            ))
        }
        LOG_COL_SEVERITY_TEXT => {
            let cur = view.severity_text_cursor();
            let mut b = StringBuilder::new();
            for i in start..end {
                match cur.at(i) {
                    Some(bytes) => b.append_value(view_str(bytes)?),
                    None => b.append_value(""),
                }
            }
            Arc::new(b.finish())
        }
        LOG_COL_BODY => {
            let cur = view.body_cursor();
            let mut b = StringBuilder::new();
            for i in start..end {
                match cur.at(i) {
                    Some(bytes) => b.append_value(view_str(bytes)?),
                    None => b.append_value(""),
                }
            }
            Arc::new(b.finish())
        }
        LOG_COL_TRACE_ID => {
            let cur = view.trace_id_cursor();
            let mut b = FixedSizeBinaryBuilder::with_capacity(end - start, TRACE_ID_WIDTH);
            for i in start..end {
                match cur.at(i) {
                    Some(id) => b
                        .append_value(id)
                        .map_err(|e| SqlError::Internal(format!("trace_id array build: {e}")))?,
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        LOG_COL_SPAN_ID => {
            let cur = view.span_id_cursor();
            let mut b = FixedSizeBinaryBuilder::with_capacity(end - start, SPAN_ID_WIDTH);
            for i in start..end {
                match cur.at(i) {
                    Some(id) => b
                        .append_value(id)
                        .map_err(|e| SqlError::Internal(format!("span_id array build: {e}")))?,
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        LOG_COL_FLAGS => {
            let raw = int_column_array::<datafusion::arrow::datatypes::Int64Type>(
                &view.flags_values(),
                start,
                end,
                false,
            )?;
            Arc::new(UInt32Array::from_iter_values(
                raw.values().iter().map(|&v| v as u32),
            ))
        }
        _ => return Ok(None),
    };
    Ok(Some(array))
}

/// Build one output batch for surviving rows `start..end` from the view, one
/// array per projected column. The column set is the same eligible set
/// [`columnar_static_eligible`] admits: fixed columns and declared typed
/// columns, never the `attrs` map.
#[allow(clippy::too_many_arguments)]
fn build_columnar_batch(
    view: &ColumnarBlockView<'_>,
    schema: &SchemaRef,
    projection: &[usize],
    resolvers: &mut HashMap<usize, DeclaredResolver<'_, '_, '_>>,
    attr_resolvers: &mut HashMap<usize, AttrKeyResolver<'_, '_>>,
    cache: &mut HashMap<u32, Arc<Vec<(String, AttrValue)>>>,
    start: usize,
    end: usize,
    row_refs: Option<RowRefRange>,
) -> DFResult<RecordBatch> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(projection.len());
    for &idx in projection {
        if let Some(array) = fixed_column_array(view, idx, start, end)? {
            columns.push(array);
            continue;
        }
        let array: ArrayRef = match idx {
            // Ruled out by `columnar_static_eligible`; a projection reaching the
            // fast path never carries the `attrs` map.
            LOG_COL_ATTRS => {
                return Err(DataFusionError::Internal(
                    "columnar fast path reached with an attrs map projection".into(),
                ));
            }
            other => {
                if let Some(resolver) = resolvers.get_mut(&other) {
                    build_declared_columnar_array(view, resolver, start, end, cache)?
                } else if let Some(resolver) = attr_resolvers.get_mut(&other) {
                    build_attr_key_columnar_array(view, resolver, start, end, cache)?
                } else {
                    return Err(DataFusionError::Internal(format!(
                        "logs columnar scan projection index {other} out of range"
                    )));
                }
            }
        };
        columns.push(array);
    }
    if let Some(range) = row_refs {
        columns.push(row_ref_array(range, end - start)?);
    }
    debug_assert_eq!(schema.fields().len(), columns.len());
    // Carry the row count explicitly so an empty projection (a bare `COUNT(*)`)
    // still reports its rows, exactly as the row path does.
    let options = RecordBatchOptions::new().with_row_count(Some(end - start));
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)
        .map_err(DataFusionError::from)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod columnar_lookup_tests {
    use super::*;
    use datafusion::arrow::array::{Array, BinaryArray, BooleanArray, Int64Array};
    use ravel_logseg::record::stream_attrs_bytes;
    use ravel_logseg::{
        ColumnSelection, LogRecord, ObjectIdentity, Predicate, RlogConfig, RlogReader, RlogWriter,
    };
    use ravel_types::logstream::LogStreamId;

    pub(super) fn sid(n: u8) -> LogStreamId {
        let mut a = [0u8; 16];
        a[0] = n;
        LogStreamId(a)
    }

    fn rec_k(ts: i64, k: Option<i64>) -> LogRecord {
        LogRecord {
            stream_id: sid(0),
            stream_attrs: stream_attrs_bytes(
                &[("service.name".into(), AttrValue::Str("svc".into()))],
                "scope",
                "1",
                &[],
            ),
            ts_ns: ts,
            observed_ts_ns: ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: "keep".into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: k
                .map(|v| vec![("k".to_string(), AttrValue::I64(v))])
                .unwrap_or_default(),
        }
    }

    /// Deliverable 2 (#875): for a single-matching-column declared scan the
    /// presence test and the value read fuse to one cursor read, so the block's
    /// declared column is resolved exactly once. The pre-change path ran
    /// `attr_present` and then `read_typed_cell` -- two full cell reads, each
    /// resolving the column by id -- for `2 * rows` resolutions per block.
    /// Flipping the fused read back to that double read makes the count below
    /// `2 * rows` instead of `1`.
    #[test]
    fn single_matching_declared_scan_reads_each_cell_once() {
        let cfg = RlogConfig {
            block_target_records: 16,
            max_dynamic_columns: 8,
            ..RlogConfig::default()
        };
        let mut w = RlogWriter::new(
            cfg,
            ObjectIdentity {
                tenant_hash: [0; 16],
                shard: 0,
                writer_id: [0; 16],
                writer_epoch: 0,
                writer_seq: 0,
            },
        );
        // Every row sets `k`, so the record always wins and no resource/scope
        // fallback (which would resolve `stream_ref` per row) is consulted: the
        // count isolates the declared column's own resolution.
        for (ts, v) in [(100i64, 10i64), (101, 20), (102, 30), (103, 40)] {
            w.push(rec_k(ts, Some(v))).expect("push");
        }
        let obj = w.finish().expect("finish");
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let mut scan = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        let view = scan
            .next_block_columnar(&obj)
            .expect("columnar exit")
            .expect("one block");
        let rows = view.surviving_count();
        assert_eq!(rows, 4);

        let dc = DeclaredColumn::new("k", DeclaredType::I64);
        let base = view.column_lookups();
        let plan = DeclaredPlan::build(&view, &dc);
        assert!(
            plan.single_matching(),
            "the key has exactly one FIELD_DIR column, of the declared type"
        );
        let mut cache = HashMap::new();
        let arr = build_declared_columnar_array(
            &view,
            &mut DeclaredResolver::new(&plan),
            0,
            rows,
            &mut cache,
        )
        .expect("declared array");
        let lookups = view.column_lookups() - base;
        assert_eq!(
            lookups, 1,
            "the declared column is resolved once per block, not 2*rows (the pre-change double read)"
        );

        let ints = arr
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("declared I64 array");
        assert_eq!(ints.len(), 4);
        for (i, want) in [10i64, 20, 30, 40].into_iter().enumerate() {
            assert!(ints.is_valid(i), "row {i} is non-null");
            assert_eq!(ints.value(i), want, "row {i}");
        }
    }

    /// A record on stream `stream`, with the given resource scalars and dynamic
    /// per-record attributes.
    fn rec(
        stream: u8,
        ts: i64,
        resource: &[(&str, AttrValue)],
        attrs: &[(&str, AttrValue)],
    ) -> LogRecord {
        let res: Vec<(String, AttrValue)> = resource
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        LogRecord {
            stream_id: sid(stream),
            stream_attrs: stream_attrs_bytes(&res, "scope", "1", &[]),
            ts_ns: ts,
            observed_ts_ns: ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: "b".into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: attrs
                .iter()
                .map(|(k, v)| ((*k).to_string(), v.clone()))
                .collect(),
        }
    }

    /// Write `records` as one RLOG object and open a fresh scan over the whole
    /// object with no predicate.
    fn write_and_scan<'o>(
        records: &[LogRecord],
        cfg: &RlogConfig,
        obj: &'o mut Vec<u8>,
    ) -> RlogReader<'o> {
        let mut w = RlogWriter::new(
            *cfg,
            ObjectIdentity {
                tenant_hash: [0; 16],
                shard: 0,
                writer_id: [0; 16],
                writer_epoch: 0,
                writer_seq: 0,
            },
        );
        for r in records {
            w.push(r.clone()).expect("push");
        }
        *obj = w.finish().expect("finish");
        RlogReader::new(obj, cfg).expect("open")
    }

    /// Byte-identity oracle at block granularity: `build_declared_columnar_array`
    /// must produce the exact column `declared_column_array` builds from the row
    /// path's merged view over the SAME block, across every branch of the merge in
    /// one input.
    ///
    /// The input exercises, for declared I64 key `k`: a record that sets `k` at
    /// the declared type (record wins), a record that sets `k` at a DIFFERENT type
    /// while its stream carries `k` in resource (must be NULL and must NOT fall
    /// through to the resource value: ADR-0090 decision 7), two rows of one stream
    /// whose records do not set `k` and whose stream has `k` in resource (fallback
    /// value, memoized once), and a row whose record does not set `k` and whose
    /// stream has no `k` (NULL). Both paths read the block in the same surviving
    /// order (`next_block` and `next_block_columnar` are documented to), so the
    /// two arrays compare element by element.
    ///
    /// Failing-against-pre-change was demonstrated by flipping the
    /// `record_sets_key` arm of `DeclaredResolver::merged_value` to fall through
    /// to the fallback when the declared-type cell is `None`: the different-typed
    /// row then reads its stream's resource `k=777` instead of NULL, and both the
    /// element-wise and the sorted-multiset assertions below fail.
    #[test]
    fn columnar_declared_column_is_byte_identical_to_row_path() {
        let cfg = RlogConfig {
            block_target_records: 16,
            max_dynamic_columns: 8,
            ..RlogConfig::default()
        };
        // stream 3: resource has k=I64(777). Its two records set k -- once at the
        // declared type (wins), once at a different type (NULL, decision 7).
        // stream 1: resource has k=I64(999); two records set nothing (fallback).
        // stream 2: no resource k; one record sets nothing (NULL fallback).
        let records = vec![
            rec(
                3,
                100,
                &[
                    ("svc", AttrValue::Str("c".into())),
                    ("k", AttrValue::I64(777)),
                ],
                &[("k", AttrValue::I64(10))],
            ),
            rec(
                3,
                101,
                &[
                    ("svc", AttrValue::Str("c".into())),
                    ("k", AttrValue::I64(777)),
                ],
                &[("k", AttrValue::Str("x".into()))],
            ),
            rec(
                1,
                102,
                &[
                    ("svc", AttrValue::Str("a".into())),
                    ("k", AttrValue::I64(999)),
                ],
                &[],
            ),
            rec(
                1,
                103,
                &[
                    ("svc", AttrValue::Str("a".into())),
                    ("k", AttrValue::I64(999)),
                ],
                &[],
            ),
            rec(2, 104, &[("svc", AttrValue::Str("b".into()))], &[]),
        ];
        let dc = DeclaredColumn::new("k", DeclaredType::I64);

        // Row path: decode the block's records in surviving order, merge, build.
        let mut obj = Vec::new();
        let reader = write_and_scan(&records, &cfg, &mut obj);
        let mut scan = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        let block = scan.next_block(&obj).expect("row exit").expect("one block");
        assert!(
            scan.next_block(&obj).expect("row exit").is_none(),
            "the input fits one block"
        );
        let merged: Vec<Vec<(String, AttrValue)>> = block
            .iter()
            .map(|r| merged_attrs(r).expect("merge"))
            .collect();
        let row_arr = declared_column_array(&dc, &merged);
        let row = row_arr
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("row I64 array");

        // Columnar path over the same object.
        let mut obj2 = Vec::new();
        let reader2 = write_and_scan(&records, &cfg, &mut obj2);
        let mut scan2 = reader2
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        let view = scan2
            .next_block_columnar(&obj2)
            .expect("columnar exit")
            .expect("one block");
        let rows = view.surviving_count();
        let plan = DeclaredPlan::build(&view, &dc);
        assert!(
            !plan.single_matching(),
            "the key has an I64 and a Str FIELD_DIR column, so the multi-column \
             precedence path is what runs"
        );
        let mut cache = HashMap::new();
        let col_arr = build_declared_columnar_array(
            &view,
            &mut DeclaredResolver::new(&plan),
            0,
            rows,
            &mut cache,
        )
        .expect("columnar array");
        let col = col_arr
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("columnar I64 array");

        // Byte-identity: same length, same null bitmap, same values, in order.
        assert_eq!(col.len(), row.len(), "row counts match");
        assert_eq!(col.len(), 5, "all five records survive in one block");
        for i in 0..col.len() {
            assert_eq!(col.is_null(i), row.is_null(i), "null bit at row {i}");
            if !col.is_null(i) {
                assert_eq!(col.value(i), row.value(i), "value at row {i}");
            }
        }

        // Pin the semantic outcome independent of block ordering: the different-
        // typed record is NULL (not 777), both fallbacks are 999, the record-wins
        // row is 10, the no-resource row is NULL. If decision 7 were violated the
        // second NULL would become 777 and this multiset would not match.
        let mut got: Vec<Option<i64>> = (0..col.len())
            .map(|i| (!col.is_null(i)).then(|| col.value(i)))
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![None, None, Some(10), Some(999), Some(999)],
            "declared column merge outcome"
        );
    }

    /// The fallback resolve runs once per DISTINCT stream ref in the block, not
    /// once per row: `DeclaredResolver::resolve_count` equals the number of
    /// distinct streams, never the row count. Three streams (2 + 2 + 1 rows),
    /// none setting the key, so every row reaches the fallback; the memo makes the
    /// scan run exactly three times.
    ///
    /// Failing-against-pre-change was demonstrated by resolving per row (dropping
    /// the memo and incrementing on every call): the count then reads 5, the row
    /// count, and the `== 3` assertion fails.
    #[test]
    fn fallback_resolves_once_per_distinct_stream() {
        let cfg = RlogConfig {
            block_target_records: 16,
            max_dynamic_columns: 8,
            ..RlogConfig::default()
        };
        let records = vec![
            rec(
                1,
                100,
                &[
                    ("svc", AttrValue::Str("a".into())),
                    ("k", AttrValue::I64(1)),
                ],
                &[],
            ),
            rec(
                1,
                101,
                &[
                    ("svc", AttrValue::Str("a".into())),
                    ("k", AttrValue::I64(1)),
                ],
                &[],
            ),
            rec(
                2,
                102,
                &[
                    ("svc", AttrValue::Str("b".into())),
                    ("k", AttrValue::I64(2)),
                ],
                &[],
            ),
            rec(
                2,
                103,
                &[
                    ("svc", AttrValue::Str("b".into())),
                    ("k", AttrValue::I64(2)),
                ],
                &[],
            ),
            rec(
                3,
                104,
                &[
                    ("svc", AttrValue::Str("c".into())),
                    ("k", AttrValue::I64(3)),
                ],
                &[],
            ),
        ];
        let dc = DeclaredColumn::new("k", DeclaredType::I64);

        let mut obj = Vec::new();
        let reader = write_and_scan(&records, &cfg, &mut obj);
        let mut scan = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        let view = scan
            .next_block_columnar(&obj)
            .expect("columnar exit")
            .expect("one block");
        let rows = view.surviving_count();
        assert_eq!(rows, 5, "five surviving rows");

        let plan = DeclaredPlan::build(&view, &dc);
        // No record sets `k`, so the fallback is consulted for every row and the
        // resolve count is purely a function of the memoization.
        let mut streams = std::collections::HashSet::new();
        for i in 0..rows {
            streams.insert(view.stream_ref(i).expect("stream ref"));
        }
        assert_eq!(streams.len(), 3, "three distinct streams in the block");

        let mut resolver = DeclaredResolver::new(&plan);
        let mut cache = HashMap::new();
        for i in 0..rows {
            resolver
                .merged_value(&view, i, &mut cache)
                .expect("merged value");
        }
        assert_eq!(
            resolver.resolve_count, 3,
            "the fallback scan runs once per distinct stream ref, not once per row"
        );
    }

    /// The fallback memo survives across `BATCH_ROWS` chunk boundaries: the
    /// resolver set is built once per BLOCK in `build_columnar_batches`, so a
    /// block larger than one chunk does not repeat the `find_attr` scan for a
    /// stream that spans chunks. This drives `build_columnar_batch` twice over
    /// the same resolver map, exactly as the chunk loop does, and pins the
    /// TOTAL resolve count to the distinct-stream count, not
    /// distinct-streams-per-chunk summed.
    ///
    /// Failing-against-pre-change was demonstrated by rebuilding the resolver
    /// map between the two calls (the per-chunk construction this fixes): the
    /// count then reads 6 (3 streams x 2 chunks) and the `== 3` fails.
    #[test]
    fn fallback_memo_survives_chunk_boundaries() {
        let cfg = RlogConfig {
            block_target_records: 16,
            max_dynamic_columns: 8,
            ..RlogConfig::default()
        };
        // Six rows, three streams, every stream present in BOTH halves.
        let mut records = Vec::new();
        for half in 0..2u8 {
            for stream in 1..=3u8 {
                records.push(rec(
                    stream,
                    100 + i64::from(half) * 10 + i64::from(stream),
                    &[
                        ("svc", AttrValue::Str(format!("s{stream}"))),
                        ("k", AttrValue::I64(i64::from(stream))),
                    ],
                    &[],
                ));
            }
        }
        let dc = DeclaredColumn::new("k", DeclaredType::I64);

        let mut obj = Vec::new();
        let reader = write_and_scan(&records, &cfg, &mut obj);
        let mut scan = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        let view = scan
            .next_block_columnar(&obj)
            .expect("columnar exit")
            .expect("one block");
        let rows = view.surviving_count();
        assert_eq!(rows, 6, "six surviving rows");

        let plan = DeclaredPlan::build(&view, &dc);
        let mut resolver = DeclaredResolver::new(&plan);
        let mut cache = HashMap::new();
        // Two chunk-shaped passes over ONE resolver, as build_columnar_batches
        // now does; the memo carries from the first half into the second.
        for i in 0..3 {
            resolver
                .merged_value(&view, i, &mut cache)
                .expect("merged value");
        }
        for i in 3..rows {
            resolver
                .merged_value(&view, i, &mut cache)
                .expect("merged value");
        }
        assert_eq!(
            resolver.resolve_count, 3,
            "one scan per distinct stream across BOTH chunks; a per-chunk \
             resolver would read 6"
        );
    }

    /// One declared column's cells rendered to a form the two paths can be
    /// compared in: `None` for NULL, otherwise the value's text (lowercase hex
    /// for `bytes`). `Str` is a `Dictionary(Int32, Utf8)` on both paths, so its
    /// keys are resolved through the dictionary values here rather than
    /// compared as ids: the two paths build different dictionaries for the same
    /// logical column and only the logical values must match.
    pub(super) fn declared_cells(arr: &ArrayRef, ty: DeclaredType) -> Vec<Option<String>> {
        match ty {
            DeclaredType::Str => {
                let d = arr
                    .as_any()
                    .downcast_ref::<DictionaryArray<Int32Type>>()
                    .expect("declared Str dictionary array");
                let values = d
                    .values()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("Utf8 dictionary values");
                (0..d.len())
                    .map(|i| {
                        if d.is_null(i) {
                            return None;
                        }
                        let k = usize::try_from(d.keys().value(i)).expect("non-negative key");
                        (!values.is_null(k)).then(|| values.value(k).to_string())
                    })
                    .collect()
            }
            DeclaredType::I64 => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("declared I64 array");
                (0..a.len())
                    .map(|i| (!a.is_null(i)).then(|| a.value(i).to_string()))
                    .collect()
            }
            DeclaredType::Bool => {
                let a = arr
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .expect("declared Bool array");
                (0..a.len())
                    .map(|i| (!a.is_null(i)).then(|| a.value(i).to_string()))
                    .collect()
            }
            DeclaredType::Bytes => {
                let a = arr
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .expect("declared Bytes array");
                (0..a.len())
                    .map(|i| (!a.is_null(i)).then(|| hex::encode(a.value(i))))
                    .collect()
            }
        }
    }

    /// Issue #1182, the reader half: a record carrying one attribute name more
    /// than once resolves that name to ONE value, and both reader paths must
    /// pick the same one.
    ///
    /// The rule is docs/log-segment-format.md, "Within the record layer": the
    /// record's columnar occurrences ascending by FIELD_DIR type byte
    /// (str=1 i64=2 f64=3 bool=4 bytes=5), then its `attrs_raw` overflow
    /// occurrences ascending by canonical encoded value bytes, last entry wins.
    /// It is NOT the record's write order, which the on-disk format does not
    /// preserve. So among the columnar occurrences the HIGHEST type byte wins,
    /// and the two records below that carry the same pair in opposite write
    /// orders resolve identically.
    ///
    /// Every row is asserted against a literal expected value for each of the
    /// four declarable types, so a drift names both the consumer and the type.
    /// The two consumers this can reach in-crate are the row path
    /// (`declared_column_array` over `merged_attrs` + `find_attr`, already
    /// correct before #1182) and the columnar fast path
    /// (`DeclaredResolver::merged_value` + `build_declared_str_columnar`, which
    /// was first-occurrence-per-(name, type)-wins). The other two consumers of
    /// the same rule live in crates this one does not depend on and pin the
    /// SAME table of records and expectations:
    /// `ravel_ingest::log_declared_stats::tests::duplicate_key_stamp_follows_the_readers_rule`
    /// and `ravel_maintain::rlog::tests::duplicate_key_stamp_follows_the_readers_rule`.
    ///
    /// Prove-the-test: restoring `merged_value`'s `record_sets_key` arm
    /// (`return Ok(self.matching_cursor.and_then(|c| c.value_at(i)))`) makes the
    /// declared I64 column read 9 at ts 102 and 1 at ts 103 where the row path
    /// reads NULL; restoring either `record_sets_key` arm of
    /// `build_declared_str_columnar` makes the declared Str column read "x" at
    /// ts 100 and 101 where the row path reads NULL.
    #[test]
    fn a_duplicate_key_resolves_last_occurrence_wins_on_both_reader_paths() {
        let cfg = RlogConfig {
            block_target_records: 16,
            max_dynamic_columns: 16,
            ..RlogConfig::default()
        };
        let res = [("svc", AttrValue::Str("a".into()))];
        let records = vec![
            // I64 written first, Str second: i64 (2) > str (1), so `k` is 5 and
            // a declared Str column reads NULL, not "x".
            rec(
                1,
                100,
                &res,
                &[("k", AttrValue::I64(5)), ("k", AttrValue::Str("x".into()))],
            ),
            // The same pair in the opposite write order: same winner.
            rec(
                1,
                101,
                &res,
                &[("k", AttrValue::Str("x".into())), ("k", AttrValue::I64(5))],
            ),
            // bool (4) > i64 (2): a declared I64 column reads NULL, not 9.
            rec(
                1,
                102,
                &res,
                &[("k", AttrValue::Bool(true)), ("k", AttrValue::I64(9))],
            ),
            // bytes (5) beats every other type.
            rec(
                1,
                103,
                &res,
                &[
                    ("k", AttrValue::I64(1)),
                    ("k", AttrValue::Bytes(vec![0xab])),
                ],
            ),
            // A single occurrence resolves to itself: the Str column is not
            // simply always NULL, and the I64 column is not simply always set.
            rec(1, 104, &res, &[("k", AttrValue::Str("y".into()))]),
        ];
        // The merged view every consumer must agree on, per record, keyed by ts.
        let want_merged: Vec<(i64, AttrValue)> = vec![
            (100, AttrValue::I64(5)),
            (101, AttrValue::I64(5)),
            (102, AttrValue::Bool(true)),
            (103, AttrValue::Bytes(vec![0xab])),
            (104, AttrValue::Str("y".into())),
        ];
        // The same view projected onto each declarable type: a value of another
        // variant is NULL, never a cast (ADR-0090 decision 7).
        let want_str = [None, None, None, None, Some("y".to_string())];
        let want_i64 = [
            Some("5".to_string()),
            Some("5".to_string()),
            None,
            None,
            None,
        ];
        let want_bool = [None, None, Some("true".to_string()), None, None];
        let want_bytes = [None, None, None, Some("ab".to_string()), None];

        // Row path (consumer 1, correct before #1182): decode the block's
        // records, merge, build.
        let mut obj = Vec::new();
        let reader = write_and_scan(&records, &cfg, &mut obj);
        let mut scan = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        let block = scan.next_block(&obj).expect("row exit").expect("one block");
        assert!(
            scan.next_block(&obj).expect("row exit").is_none(),
            "the input fits one block"
        );
        let merged: Vec<Vec<(String, AttrValue)>> = block
            .iter()
            .map(|r| merged_attrs(r).expect("merge"))
            .collect();
        // Consumer 1, field by field: `merged_attrs` + `find_attr` resolve the
        // winner the format doc pins, for the record with that ts.
        assert_eq!(block.len(), want_merged.len(), "every record survives");
        for (r, row) in block.iter().zip(merged.iter()) {
            let (_, want) = want_merged
                .iter()
                .find(|(ts, _)| *ts == r.ts_ns)
                .expect("a record per expected ts");
            assert_eq!(
                find_attr(row, "k"),
                Some(want),
                "row path merged view at ts {}",
                r.ts_ns
            );
        }

        // Columnar fast path (consumer 2) over the same object.
        let mut obj2 = Vec::new();
        let reader2 = write_and_scan(&records, &cfg, &mut obj2);
        let mut scan2 = reader2
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        let view = scan2
            .next_block_columnar(&obj2)
            .expect("columnar exit")
            .expect("one block");
        assert!(
            !view.has_attrs_raw_page(),
            "no occurrence overflows, so the columnar path is what a scan takes \
             here rather than falling back to the row path"
        );
        let rows = view.surviving_count();
        assert_eq!(rows, records.len(), "all records survive in one block");

        for (ty, want) in [
            (DeclaredType::Str, &want_str),
            (DeclaredType::I64, &want_i64),
            (DeclaredType::Bool, &want_bool),
            (DeclaredType::Bytes, &want_bytes),
        ] {
            let dc = DeclaredColumn::new("k", ty);
            let plan = DeclaredPlan::build(&view, &dc);
            assert!(
                !plan.single_matching(),
                "{ty:?}: `k` has a Str, I64, Bool and Bytes FIELD_DIR column, so \
                 the multi-column precedence arm is what runs"
            );
            let mut cache = HashMap::new();
            let col = declared_cells(
                &build_declared_columnar_array(
                    &view,
                    &mut DeclaredResolver::new(&plan),
                    0,
                    rows,
                    &mut cache,
                )
                .expect("columnar array"),
                ty,
            );
            let row = declared_cells(&declared_column_array(&dc, &merged), ty);

            // Consumer 1 against its literal expectation, in block order.
            for (i, r) in block.iter().enumerate() {
                let k = want_merged
                    .iter()
                    .position(|(ts, _)| *ts == r.ts_ns)
                    .expect("a record per expected ts");
                assert_eq!(
                    row[i], want[k],
                    "{ty:?}: row path at ts {} (block position {i})",
                    r.ts_ns
                );
            }
            // Consumer 2 against consumer 1, cell by cell. Both paths read the
            // block's surviving rows in the same order, so this compares the
            // same record on both sides.
            assert_eq!(
                col.len(),
                row.len(),
                "{ty:?}: the two paths build the same row count"
            );
            for i in 0..row.len() {
                assert_eq!(
                    col[i], row[i],
                    "{ty:?}: columnar path disagrees with the row path at block \
                     position {i}"
                );
            }
        }
    }

    /// ADR-2773 D3: a row group dictionary's Arrow values are built once for
    /// the scan, however many blocks and `BATCH_ROWS` chunks read it, and every
    /// chunk of every block of the row group reads that one values array.
    ///
    /// Six blocks of `BATCH_ROWS + 1000` rows in row groups of three, so each
    /// block spans two chunks and each dictionary three blocks. The counter
    /// reads 2, one per dictionary; a values rebuild per chunk would read 12
    /// and a rebuild per block 6.
    ///
    /// Flipped: `StrValuesCache::values` looking up no cached entry fails the
    /// cross-block pointer check at the group's second block; together with
    /// `build_declared_str_columnar` not keeping `resolver.str_block`, the two
    /// chunks' values stop sharing.
    #[test]
    fn declared_str_dictionary_values_are_built_once_per_dictionary() {
        const POOL: [&str; 4] = ["alpha", "beta", "gamma", "delta"];
        let block_rows = BATCH_ROWS + 1000;
        let cfg = RlogConfig {
            block_target_records: block_rows,
            max_dynamic_columns: 8,
            group_target_blocks: 3,
            ..RlogConfig::default()
        };
        let records: Vec<LogRecord> = (0..6 * block_rows)
            .map(|n| {
                let ts = i64::try_from(n).expect("ts");
                rec(
                    1,
                    ts,
                    &[("svc", AttrValue::Str("s".into()))],
                    &[("k", AttrValue::Str(POOL[n % POOL.len()].into()))],
                )
            })
            .collect();
        let dc = DeclaredColumn::new("k", DeclaredType::Str);

        let mut obj = Vec::new();
        let reader = write_and_scan(&records, &cfg, &mut obj);
        let mut scan = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        let shared = test_str_values(&unbounded_pool());
        let mut dicts: Vec<(Arc<DictValues>, ArrayRef)> = Vec::new();
        let mut blocks = 0;
        while let Some(view) = scan.next_block_columnar(&obj).expect("columnar exit") {
            blocks += 1;
            let rows = view.surviving_count();
            assert_eq!(rows, block_rows, "every block holds {block_rows} rows");
            let plan = DeclaredPlan::build(&view, &dc);
            let Some(DeclaredCursor::Str(StrCursor {
                dict: Some(page), ..
            })) = plan.matching_cursor()
            else {
                panic!("block {blocks}: `k` reads a dictionary page");
            };
            let dict = Arc::clone(page.values());
            let mut resolver = DeclaredResolver::with_str_values(&plan, Arc::clone(&shared));
            let mut cache = HashMap::new();
            let mut chunks = Vec::new();
            for start in (0..rows).step_by(BATCH_ROWS) {
                let end = (start + BATCH_ROWS).min(rows);
                chunks.push(
                    build_declared_columnar_array(&view, &mut resolver, start, end, &mut cache)
                        .expect("declared Str chunk"),
                );
            }
            assert_eq!(chunks.len(), 2, "a block spans two chunks");
            let values: Vec<ArrayRef> = chunks
                .iter()
                .map(|c| {
                    Arc::clone(
                        c.as_any()
                            .downcast_ref::<DictionaryArray<Int32Type>>()
                            .expect("declared Str dictionary array")
                            .values(),
                    )
                })
                .collect();
            assert!(
                Arc::ptr_eq(&values[0], &values[1]),
                "block {blocks}: both chunks share one values array"
            );
            match dicts.iter().find(|(d, _)| Arc::ptr_eq(d, &dict)) {
                Some((_, first)) => assert!(
                    Arc::ptr_eq(first, &values[0]),
                    "block {blocks}: shares its row group's values array with the \
                     group's earlier blocks"
                ),
                None => {
                    assert!(
                        dicts.iter().all(|(_, v)| !Arc::ptr_eq(v, &values[0])),
                        "block {blocks}: a new dictionary gets its own values array"
                    );
                    dicts.push((dict, Arc::clone(&values[0])));
                }
            }
            let cells: Vec<Option<String>> = chunks
                .iter()
                .flat_map(|c| declared_cells(c, DeclaredType::Str))
                .collect();
            for (i, cell) in cells.iter().enumerate() {
                let n = (blocks - 1) * block_rows + i;
                assert_eq!(cell.as_deref(), Some(POOL[n % POOL.len()]), "row {n}");
            }
        }
        assert_eq!(blocks, 6, "six blocks");
        assert_eq!(dicts.len(), 2, "two row groups, one dictionary each");
        assert_eq!(
            lock_str_values(&shared).built.value(),
            2,
            "values built once per dictionary, not per block or chunk"
        );
    }

    /// The resource `k` of each fallback stream of [`fallback_order_records`]:
    /// blocks 0 to 2 show `ra` and `rb` in the orders ab, ba, ab, block 3 shows
    /// `rc` then `ra`.
    const FALLBACK_K: [&str; 8] = ["ra", "rb", "rb", "ra", "ra", "rb", "rc", "ra"];
    const FALLBACK_BLOCK_ROWS: usize = 64;

    /// One row group of four 64-row blocks, two streams per block (the writer
    /// orders rows by stream). Every fourth row of a stream sets no `k` and
    /// reads its stream's resource `k`; the rest read the group dictionary.
    fn fallback_order_records() -> Vec<LogRecord> {
        let per_stream = FALLBACK_BLOCK_ROWS / 2;
        (0..FALLBACK_K.len())
            .flat_map(|s| {
                (0..per_stream).map(move |j| {
                    let stream = u8::try_from(s + 1).expect("stream");
                    let ts = i64::try_from(s * 1000 + j).expect("ts");
                    let resource = [("k", AttrValue::Str(FALLBACK_K[s].into()))];
                    let own = AttrValue::Str(format!("v{:02}", j % 12));
                    if j % 4 == 3 {
                        rec(stream, ts, &resource, &[])
                    } else {
                        rec(stream, ts, &resource, &[("k", own)])
                    }
                })
            })
            .collect()
    }

    /// Per block of [`fallback_order_records`], the cache's live extended
    /// array count and live bytes (what `hold_batches` charges) while the
    /// block's chunks are alive and, when `retain` is false, after they drop
    /// (what `release_block` charges). Also returns the base values bytes,
    /// each block's extended values bytes, and the values-built count.
    #[allow(clippy::type_complexity)]
    fn fallback_order_charges(
        retain: bool,
    ) -> (
        Vec<(usize, usize)>,
        Vec<(usize, usize)>,
        usize,
        Vec<usize>,
        usize,
    ) {
        let cfg = RlogConfig {
            block_target_records: FALLBACK_BLOCK_ROWS,
            max_dynamic_columns: 8,
            group_target_blocks: 4,
            ..RlogConfig::default()
        };
        let records = fallback_order_records();
        let dc = DeclaredColumn::new("k", DeclaredType::Str);
        let mut obj = Vec::new();
        let reader = write_and_scan(&records, &cfg, &mut obj);
        let mut scan = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        let shared = test_str_values(&unbounded_pool());
        let live = |cache: &SharedStrValuesCache| {
            let mut cache = lock_str_values(cache);
            let bytes = cache.live_bytes();
            let extended = cache.entries.iter().map(|e| e.extended.len()).sum();
            (extended, bytes)
        };
        let mut group: Option<Arc<DictValues>> = None;
        let (mut held, mut released, mut extended_bytes) = (Vec::new(), Vec::new(), Vec::new());
        let mut retained: Vec<ArrayRef> = Vec::new();
        let mut row = 0;
        while let Some(view) = scan.next_block_columnar(&obj).expect("columnar exit") {
            let block = held.len();
            let rows = view.surviving_count();
            assert_eq!(rows, FALLBACK_BLOCK_ROWS, "block {block}: rows");
            let plan = DeclaredPlan::build(&view, &dc);
            let Some(DeclaredCursor::Str(StrCursor {
                dict: Some(page), ..
            })) = plan.matching_cursor()
            else {
                panic!("block {block}: `k` reads a dictionary page");
            };
            match &group {
                Some(d) => assert!(
                    Arc::ptr_eq(d, page.values()),
                    "block {block}: one row group dictionary"
                ),
                None => group = Some(Arc::clone(page.values())),
            }
            let mut resolver = DeclaredResolver::with_str_values(&plan, Arc::clone(&shared));
            let mut cache = HashMap::new();
            let chunks: Vec<ArrayRef> = [(0, rows / 2), (rows / 2, rows)]
                .into_iter()
                .map(|(start, end)| {
                    build_declared_columnar_array(&view, &mut resolver, start, end, &mut cache)
                        .expect("declared Str chunk")
                })
                .collect();
            // The block job ends here: its resolver, which keeps the block's
            // values for its chunks, drops before `hold_batches` charges them.
            drop(resolver);
            for chunk in &chunks {
                for cell in declared_cells(chunk, DeclaredType::Str) {
                    let r = &records[row];
                    let want = match r.attrs.first() {
                        Some((_, AttrValue::Str(s))) => s.clone(),
                        _ => FALLBACK_K[row / (FALLBACK_BLOCK_ROWS / 2)].to_string(),
                    };
                    assert_eq!(cell.as_deref(), Some(want.as_str()), "row {row}");
                    row += 1;
                }
            }
            let values = Arc::clone(
                datafusion::arrow::array::AsArray::as_any_dictionary(&chunks[0]).values(),
            );
            assert_eq!(
                values.len(),
                page.values().len() + 2,
                "block {block}: the group dictionary plus two distinct fallback values"
            );
            extended_bytes.push(values.get_array_memory_size());
            drop(values);
            held.push(live(&shared));
            if retain {
                retained.extend(chunks);
            } else {
                drop(chunks);
                released.push(live(&shared));
            }
        }
        assert_eq!(held.len(), 4, "four blocks");
        let base = {
            let cache = lock_str_values(&shared);
            assert_eq!(cache.entries.len(), 1, "one dictionary");
            cache.entries[0]
                .values
                .as_ref()
                .expect("the reader holds the dictionary, so its base stays")
                .array
                .get_array_memory_size()
        };
        let built = lock_str_values(&shared).built.value();
        (held, released, base, extended_bytes, built)
    }

    /// ADR-2773 D3's live bound for extended values: a dictionary's cache
    /// holds its base values plus one extended array per distinct sorted
    /// fallback value list that a live batch still reads.
    ///
    /// Blocks 0 to 2 show the same fallback values in the orders ab, ba, ab and
    /// block 3 a different pair. With every block's chunks retained (a
    /// consumer that buffers them), blocks 0 to 2 share one extended array and
    /// block 3 adds the second: 1, 1, 1, 2 live. With each block's chunks
    /// dropped before the next block, one is live while a block is held and
    /// none once it drops, and the charge falls back to the base values.
    ///
    /// Flipped: keying the extended arrays by first-appearance order holds 1,
    /// 2, 2, 3 in both runs; without dropping unreferenced extended arrays the
    /// dropped run releases nothing until the row group ends.
    #[test]
    fn extended_str_values_live_while_a_batch_reads_them() {
        let (held, released, base, ext, built) = fallback_order_charges(true);
        assert!(released.is_empty());
        assert_eq!(ext[0], ext[1], "the two value pairs are the same width");
        assert_eq!(ext[0], ext[3], "the two value pairs are the same width");
        assert_eq!(
            held,
            vec![
                (1, base + ext[0]),
                (1, base + ext[0]),
                (1, base + ext[0]),
                (2, base + ext[0] + ext[3]),
            ],
            "retained: (live extended arrays, live bytes) per block"
        );
        assert_eq!(built, 3, "the base and one extended array per value set");
        for (block, (live, bytes)) in held.iter().enumerate() {
            let distinct = if block < 3 { 1 } else { 2 };
            assert!(
                *live <= distinct && *bytes <= base + distinct * ext[0],
                "block {block}: within one base plus one extended array per \
                 distinct value set still read"
            );
        }

        let (held, released, base, ext, built) = fallback_order_charges(false);
        assert_eq!(
            held,
            ext.iter().map(|e| (1, base + e)).collect::<Vec<_>>(),
            "dropped: (live extended arrays, live bytes) while each block is held"
        );
        assert_eq!(
            released,
            vec![(0, base); 4],
            "dropped: (live extended arrays, live bytes) once each block drops"
        );
        assert_eq!(built, 5, "the base, and the extended array again per block");
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    //! ADR-2121 D2 and D3: the declared-column builds read a single-column
    //! block's cells with no per-cell `AttrValue` and validate a `Str` cell's
    //! UTF-8 at most once per block, and still build the arrays the per-cell
    //! path built.
    //!
    //! `RlogWriter` only writes valid UTF-8 `Str` cells, so every fixture here
    //! is a writer-produced object whose one block is rewritten with the cells
    //! a test names, through the writer's own `write_block` and block layout.

    use super::columnar_lookup_tests::{declared_cells, sid};
    use super::*;
    use datafusion::arrow::array::{Array, BinaryArray, BooleanArray, Int64Array};
    use proptest::prelude::*;
    use proptest::strategy::ValueTree;
    use proptest::test_runner::TestRunner;
    use ravel_logseg::block::{ColumnPlan, write_block};
    use ravel_logseg::decoded_cache::{
        DecodedCacheAttach, DecodedCacheCounters, DecodedCacheSnapshot, DecodedColumnCache,
    };
    use ravel_logseg::field_dir::FieldDir;
    use ravel_logseg::footer::{
        COMP_NONE, LogFooter, SectionDesc, kind, open as open_footer, write_footer_and_trailer,
    };
    use ravel_logseg::reader::read_section;
    use ravel_logseg::record::{ColumnValue, ResolvedRow, stream_attrs_bytes};
    use ravel_logseg::skip_index::SkipIndex;
    use ravel_logseg::writer::BlocksBuilder;
    use ravel_logseg::{ObjectIdentity, RlogConfig, RlogReader, RlogWriter};
    use ravel_types::accounting::AccessIntent;

    const KEY: &str = "k";
    const STREAMS: usize = 3;
    /// Every occurrence type a key can be stored under; a generated block's key
    /// has a FIELD_DIR column for a subset of them.
    const TYPES: [FieldType; 5] = [
        FieldType::Str,
        FieldType::I64,
        FieldType::F64,
        FieldType::Bool,
        FieldType::Bytes,
    ];
    const DECLARED: [DeclaredType; 4] = [
        DeclaredType::Str,
        DeclaredType::I64,
        DeclaredType::Bool,
        DeclaredType::Bytes,
    ];
    /// `Str` cells of a dictionary-heavy block: two valid values and two that
    /// are not UTF-8, so a page dictionary carries non-UTF-8 entries.
    const STR_POOL: [&[u8]; 4] = [b"a", b"bc", &[b'b', 0xff], &[0xc3]];

    fn cfg() -> RlogConfig {
        RlogConfig {
            block_target_records: 256,
            max_dynamic_columns: 16,
            ..RlogConfig::default()
        }
    }

    /// One block row: its stream and its record cell per entry of [`TYPES`]. A
    /// cell of a type the block's key has no column for is not written.
    #[derive(Clone, Debug)]
    struct Row {
        stream: usize,
        cells: Vec<Option<ColumnValue>>,
    }

    #[derive(Clone, Debug)]
    struct Block {
        /// The types the key has a FIELD_DIR column for.
        types: Vec<FieldType>,
        rows: Vec<Row>,
        /// Per stream: the key's resource value and its scope value.
        overlays: Vec<(Option<AttrValue>, Option<AttrValue>)>,
        /// Rows `lo..=hi` survive the scan's content predicate.
        lo: usize,
        hi: usize,
        /// Where the surviving rows split into two builds, in percent.
        split_pct: usize,
    }

    /// A valid seed value of each type, so the writer's FIELD_DIR carries a
    /// column for it.
    fn seed_value(ty: FieldType) -> AttrValue {
        match ty {
            FieldType::Str => AttrValue::Str("seed".into()),
            FieldType::I64 => AttrValue::I64(0),
            FieldType::F64 => AttrValue::F64(0.5),
            FieldType::Bool => AttrValue::Bool(false),
            FieldType::Bytes => AttrValue::Bytes(vec![9]),
        }
    }

    /// Write `block` as one RLOG object: the writer lays out STREAM_DIR,
    /// FIELD_DIR and the footer from seed records (row `r` on stream `r % 3`,
    /// setting the key at every type in `block.types`), then the block itself is
    /// replaced with `block.rows` verbatim, non-UTF-8 `Str` cells included.
    fn encode(block: &Block, cfg: &RlogConfig) -> Vec<u8> {
        assert!(
            block.rows.len() >= STREAMS,
            "every stream has a seed record"
        );
        let stream_attrs = |s: usize| {
            let (resource, scope) = &block.overlays[s];
            let mut res = vec![("svc".to_string(), AttrValue::Str("s".into()))];
            res.extend(resource.iter().map(|v| (KEY.to_string(), v.clone())));
            let scope: Vec<(String, AttrValue)> =
                scope.iter().map(|v| (KEY.to_string(), v.clone())).collect();
            stream_attrs_bytes(&res, "scope", "1", &scope)
        };
        let mut w = RlogWriter::new(
            *cfg,
            ObjectIdentity {
                tenant_hash: [0; 16],
                shard: 0,
                writer_id: [0; 16],
                writer_epoch: 0,
                writer_seq: 0,
            },
        );
        for r in 0..block.rows.len() {
            let s = r % STREAMS;
            w.push(LogRecord {
                stream_id: sid(s as u8),
                stream_attrs: stream_attrs(s),
                ts_ns: r as i64 * 10,
                observed_ts_ns: r as i64 * 10,
                severity_num: 9,
                severity_text: "INFO".into(),
                body: "b".into(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: block
                    .types
                    .iter()
                    .map(|&ty| (KEY.to_string(), seed_value(ty)))
                    .collect(),
            })
            .expect("push");
        }
        let obj = w.finish().expect("finish");

        let footer = open_footer(&obj).expect("open the writer's footer");
        let desc = *footer.section(kind::FIELD_DIR).expect("FIELD_DIR");
        let dir = FieldDir::decode(&read_section(&obj, &desc, cfg).expect("read"), u64::MAX)
            .expect("decode FIELD_DIR");
        let mut plans: Vec<(usize, ColumnPlan)> = block
            .types
            .iter()
            .map(|&ty| {
                let t = TYPES.iter().position(|&x| x == ty).expect("a known type");
                let column_id = dir.column(KEY, ty).expect("a column per type").column_id;
                (t, ColumnPlan { column_id, ty })
            })
            .collect();
        plans.sort_by_key(|(_, p)| p.column_id);
        let rows: Vec<ResolvedRow> = block
            .rows
            .iter()
            .enumerate()
            .map(|(r, row)| ResolvedRow {
                stream_ref: row.stream as u32,
                ts_ns: r as i64 * 10,
                observed_ts_ns: r as i64 * 10,
                severity_num: 9,
                severity_text: "INFO".into(),
                body: "b".into(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs_raw: None,
                columns: plans
                    .iter()
                    .filter_map(|(t, p)| row.cells[*t].clone().map(|v| (p.column_id, v)))
                    .collect(),
                indexed_terms: Vec::new(),
                stat_winners: Vec::new(),
            })
            .collect();
        let plans: Vec<ColumnPlan> = plans.into_iter().map(|(_, p)| p).collect();
        let written = write_block(&rows, &plans, cfg.zstd_level).expect("write one block");
        let mut layout = BlocksBuilder::version_4(cfg.group_target_blocks);
        layout.push(written);
        let (blocks_bytes, l0, page_dir) = layout.finish();
        let skip = SkipIndex::build(l0).encode();
        let page_dir_bytes = page_dir.encode();

        let mut out: Vec<u8> = Vec::new();
        let mut sections: Vec<SectionDesc> = Vec::new();
        for d in &footer.sections {
            let (bytes, comp, uncomp_len) = match d.kind {
                kind::BLOCKS => (blocks_bytes.clone(), COMP_NONE, blocks_bytes.len() as u64),
                kind::SKIP_IDX => (skip.clone(), COMP_NONE, skip.len() as u64),
                kind::PAGE_DIR => (
                    page_dir_bytes.clone(),
                    COMP_NONE,
                    page_dir_bytes.len() as u64,
                ),
                _ => {
                    let start = usize::try_from(d.offset).expect("offset fits");
                    let end = start + usize::try_from(d.len).expect("len fits");
                    (obj[start..end].to_vec(), d.comp, d.uncomp_len)
                }
            };
            sections.push(SectionDesc {
                kind: d.kind,
                offset: out.len() as u64,
                len: bytes.len() as u64,
                crc32c: crc32c::crc32c(&bytes),
                comp,
                uncomp_len,
                prefix_len: d.prefix_len,
            });
            out.extend_from_slice(&bytes);
        }
        let patched = LogFooter { sections, ..footer };
        write_footer_and_trailer(&mut out, &patched);
        out
    }

    /// The content predicate that keeps rows `lo..=hi`.
    fn window(block: &Block) -> Predicate {
        Predicate::TsRange {
            min_ns: block.lo as i64 * 10,
            max_ns: block.hi as i64 * 10,
        }
    }

    // --- the pre-change per-cell path, rebuilt from the view's own accessors --

    /// Whether the record sets the key in `col` at row `i`: a `Str` cell counts
    /// only when it is UTF-8.
    fn ref_present(view: &ColumnarBlockView<'_>, col: AttrColumn, i: usize) -> bool {
        match col.ty {
            FieldType::Str => view.bytes_cursor(col.column_id).str_at(i).is_some(),
            FieldType::Bytes => view.bytes_cursor(col.column_id).at(i).is_some(),
            FieldType::I64 => view.i64_cursor(col.column_id).at(i).is_some(),
            FieldType::F64 => view.f64_bits_cursor(col.column_id).at(i).is_some(),
            FieldType::Bool => view.bool_cursor(col.column_id).at(i).is_some(),
        }
    }

    /// The record's winning occurrence at row `i`: the highest type byte, the
    /// last one on a tie.
    fn ref_winner(view: &ColumnarBlockView<'_>, cols: &[AttrColumn], i: usize) -> Option<usize> {
        cols.iter()
            .enumerate()
            .filter(|(_, c)| ref_present(view, **c, i))
            .max_by_key(|(_, c)| c.ty.to_u8())
            .map(|(k, _)| k)
    }

    /// The row's stream's resource/scope value of the key.
    fn ref_fallback(view: &ColumnarBlockView<'_>, i: usize) -> Option<AttrValue> {
        let blob = view.stream_attrs(i)?;
        let attrs = decode_stream_attrs(blob).expect("stream attrs");
        find_attr(&attrs, KEY).cloned()
    }

    /// The merged value at row `i` with its variant not yet checked: the record's
    /// winning cell when it is of the declared type, NULL when the winner is of
    /// another type, and the fallback only when the record does not set the key.
    fn ref_merged(
        view: &ColumnarBlockView<'_>,
        dc: &DeclaredColumn,
        i: usize,
    ) -> Option<AttrValue> {
        let cols: Vec<AttrColumn> = view.attr_columns_for(&dc.key).collect();
        let Some(win) = ref_winner(view, &cols, i) else {
            return ref_fallback(view, i);
        };
        let col = cols[win];
        if col.ty != declared_field_type(dc.ty) {
            return None;
        }
        match col.ty {
            FieldType::Str => view
                .bytes_cursor(col.column_id)
                .str_at(i)
                .map(|s| AttrValue::Str(s.to_string())),
            FieldType::I64 => view.i64_cursor(col.column_id).at(i).map(AttrValue::I64),
            FieldType::Bool => view.bool_cursor(col.column_id).at(i).map(AttrValue::Bool),
            FieldType::Bytes => view
                .bytes_cursor(col.column_id)
                .at(i)
                .map(|b| AttrValue::Bytes(b.to_vec())),
            FieldType::F64 => None,
        }
    }

    /// The array the pre-change build produced for rows `start..end`, down to
    /// the `Str` dictionary's layout: a dictionary page's entries in page order
    /// (NULL for a non-UTF-8 entry) with fallback values appended past them, or
    /// an identity dictionary over a plain page.
    fn per_cell_reference(
        view: &ColumnarBlockView<'_>,
        dc: &DeclaredColumn,
        start: usize,
        end: usize,
    ) -> ArrayRef {
        match dc.ty {
            DeclaredType::I64 => Arc::new(Int64Array::from(
                (start..end)
                    .map(|i| match ref_merged(view, dc, i) {
                        Some(AttrValue::I64(v)) => Some(v),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
            )),
            DeclaredType::Bool => Arc::new(BooleanArray::from(
                (start..end)
                    .map(|i| match ref_merged(view, dc, i) {
                        Some(AttrValue::Bool(v)) => Some(v),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
            )),
            DeclaredType::Bytes => {
                let cells: Vec<Option<Vec<u8>>> = (start..end)
                    .map(|i| match ref_merged(view, dc, i) {
                        Some(AttrValue::Bytes(b)) => Some(b),
                        _ => None,
                    })
                    .collect();
                Arc::new(BinaryArray::from(
                    cells.iter().map(|c| c.as_deref()).collect::<Vec<_>>(),
                ))
            }
            DeclaredType::Str => {
                let cols: Vec<AttrColumn> = view.attr_columns_for(&dc.key).collect();
                let str_col = cols.iter().find(|c| c.ty == FieldType::Str);
                let mut values: Vec<Option<String>> = Vec::new();
                let mut keys: Vec<Option<i32>> = Vec::new();
                match str_col.and_then(|c| view.str_dict(c.column_id)) {
                    Some(page) => {
                        values.extend(
                            page.dict()
                                .iter()
                                .map(|v| std::str::from_utf8(v).ok().map(str::to_string)),
                        );
                        for i in start..end {
                            let key = match ref_winner(view, &cols, i) {
                                Some(win) if cols[win].ty == FieldType::Str => {
                                    page.id_at(i).map(|id| id as i32)
                                }
                                Some(_) => None,
                                None => match ref_fallback(view, i) {
                                    Some(AttrValue::Str(s)) => {
                                        values.push(Some(s));
                                        Some(values.len() as i32 - 1)
                                    }
                                    _ => None,
                                },
                            };
                            keys.push(key);
                        }
                    }
                    None => {
                        for i in start..end {
                            keys.push(match ref_merged(view, dc, i) {
                                Some(AttrValue::Str(s)) => {
                                    values.push(Some(s));
                                    Some(values.len() as i32 - 1)
                                }
                                _ => None,
                            });
                        }
                    }
                }
                Arc::new(
                    DictionaryArray::<Int32Type>::try_new(
                        Int32Array::from(keys),
                        Arc::new(StringArray::from(values)),
                    )
                    .expect("reference dictionary"),
                )
            }
        }
    }

    // --- generated blocks ---------------------------------------------------

    fn str_cell(pooled: bool) -> BoxedStrategy<Option<ColumnValue>> {
        if pooled {
            prop_oneof![
                Just(None),
                prop::sample::select(STR_POOL.to_vec())
                    .prop_map(|b| Some(ColumnValue::Str(b.to_vec()))),
            ]
            .boxed()
        } else {
            prop_oneof![
                Just(None),
                "[a-d]{0,3}".prop_map(|s| Some(ColumnValue::Str(s.into_bytes()))),
                prop::collection::vec(any::<u8>(), 1..4).prop_map(|b| Some(ColumnValue::Str(b))),
            ]
            .boxed()
        }
    }

    fn row(pooled: bool) -> impl Strategy<Value = Row> {
        (
            0..STREAMS,
            str_cell(pooled),
            prop::option::of((-3i64..3).prop_map(ColumnValue::I64)),
            prop::option::of(any::<u64>().prop_map(ColumnValue::F64)),
            prop::option::of(any::<bool>().prop_map(ColumnValue::Bool)),
            prop::option::of(prop::collection::vec(any::<u8>(), 0..3).prop_map(ColumnValue::Bytes)),
        )
            .prop_map(|(stream, s, i, f, b, y)| Row {
                stream,
                cells: vec![s, i, f, b, y],
            })
    }

    fn overlay_value(ty: FieldType) -> BoxedStrategy<AttrValue> {
        match ty {
            FieldType::Str => prop::sample::select(vec!["r", "a"])
                .prop_map(|s| AttrValue::Str(s.into()))
                .boxed(),
            FieldType::I64 => (-2i64..2).prop_map(AttrValue::I64).boxed(),
            FieldType::F64 => Just(AttrValue::F64(1.5)).boxed(),
            FieldType::Bool => any::<bool>().prop_map(AttrValue::Bool).boxed(),
            FieldType::Bytes => Just(AttrValue::Bytes(vec![7, 7])).boxed(),
        }
    }

    /// A resource or scope value of one of `types`, or none. The writer gives
    /// the key a FIELD_DIR column for each type a stream carries it at, so a
    /// block whose overlays stay inside the record's types keeps a
    /// single-column key single.
    fn overlay(types: Vec<FieldType>) -> BoxedStrategy<Option<AttrValue>> {
        if types.is_empty() {
            return Just(None).boxed();
        }
        prop_oneof![
            Just(None),
            prop::sample::select(types).prop_flat_map(|ty| overlay_value(ty).prop_map(Some)),
        ]
        .boxed()
    }

    fn block() -> impl Strategy<Value = Block> {
        (
            prop::collection::vec(any::<bool>(), TYPES.len()),
            any::<bool>(),
            any::<bool>(),
            STREAMS..40usize,
        )
            .prop_flat_map(|(mask, pooled, narrow, n)| {
                let types: Vec<FieldType> = TYPES
                    .iter()
                    .zip(&mask)
                    .filter(|(_, m)| **m)
                    .map(|(t, _)| *t)
                    .collect();
                let overlay_types = if narrow {
                    types.clone()
                } else {
                    TYPES.to_vec()
                };
                (
                    Just(types),
                    prop::collection::vec(row(pooled), n),
                    prop::collection::vec(
                        (overlay(overlay_types.clone()), overlay(overlay_types)),
                        STREAMS,
                    ),
                    0..n,
                    0..n,
                    0usize..=100,
                )
            })
            .prop_map(|(types, rows, overlays, a, b, split_pct)| Block {
                types,
                rows,
                overlays,
                lo: a.min(b),
                hi: a.max(b),
                split_pct,
            })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// ADR-2121 D2 and D3's contract: for every declarable type, the
        /// declared-column build over a generated block equals the pre-change
        /// per-cell build ([`per_cell_reference`]) array for array, chunk by
        /// chunk with one resolver across the chunks as the scan uses it, and
        /// equals the row path's `declared_column_array` cell for cell.
        ///
        /// The generated blocks carry resource and scope values of every type,
        /// NULL cells, one key under up to five types, a surviving-row window,
        /// non-UTF-8 `Str` cells on plain pages and non-UTF-8 entries in page
        /// dictionaries ([`the_block_generator_reaches_every_case_the_property_names`]).
        ///
        /// Flipped assertions: each mutation below fails the chunk comparison
        /// against the reference, first on an `I64` column:
        /// - the single-cursor gather taken without `single_matching`
        ///   (`single_cursor` returning `matching_cursor` alone): a row whose
        ///   winning occurrence is of another type reads the declared cell or
        ///   the fallback instead of NULL;
        /// - an absent cell appended as NULL instead of reading the
        ///   resource/scope value in the gather arms;
        /// - `Str` presence reduced to "bytes present" (a `Str` cell with bytes
        ///   is `Presence::Present` even when they are not UTF-8): a non-UTF-8
        ///   cell stops falling through to the resource/scope value.
        #[test]
        fn the_page_fast_path_builds_the_same_array_as_the_per_cell_path(block in block()) {
            let cfg = cfg();
            let obj = encode(&block, &cfg);
            let reader = RlogReader::new(&obj, &cfg).expect("open");
            let pred = window(&block);

            let mut rows = reader
                .scan_blocks(&pred, &[], &ColumnSelection::all())
                .expect("scan");
            let records = rows.next_block(&obj).expect("row exit").expect("one block");
            let merged: Vec<Vec<(String, AttrValue)>> = records
                .iter()
                .map(|r| merged_attrs(r).expect("merge"))
                .collect();

            let mut scan = reader
                .scan_blocks(&pred, &[], &ColumnSelection::all())
                .expect("scan");
            let view = scan
                .next_block_columnar(&obj)
                .expect("columnar exit")
                .expect("one block");
            let n = view.surviving_count();
            prop_assert_eq!(n, block.hi - block.lo + 1);
            prop_assert_eq!(records.len(), n);
            let split = n * block.split_pct / 100;

            for ty in DECLARED {
                let dc = DeclaredColumn::new(KEY, ty);
                let plan = DeclaredPlan::build(&view, &dc);
                let mut resolver = DeclaredResolver::new(&plan);
                let mut cache = HashMap::new();
                let mut cells = Vec::with_capacity(n);
                for (start, end) in [(0, split), (split, n)] {
                    let built =
                        build_declared_columnar_array(&view, &mut resolver, start, end, &mut cache)
                            .expect("declared array");
                    let reference = per_cell_reference(&view, &dc, start, end);
                    prop_assert_eq!(
                        built.to_data(),
                        reference.to_data(),
                        "{:?} rows {}..{}",
                        ty,
                        start,
                        end
                    );
                    cells.extend(declared_cells(&built, ty));
                }
                let row_path = declared_cells(&declared_column_array(&dc, &merged), ty);
                prop_assert_eq!(cells, row_path, "{:?} against the row path", ty);
            }
        }
    }

    // --- ADR-2773 D3: the shared-values Str build ---------------------------

    /// Records a writer lays out itself, in blocks of `block_records` and row
    /// groups of two, so the key reads a row group dictionary in some blocks
    /// and a plain page in others.
    #[derive(Clone, Debug)]
    struct Written {
        block_records: usize,
        /// Per record: its stream and its value of the key, if it sets one.
        records: Vec<(usize, Option<AttrValue>)>,
        /// Per stream: the key's resource value and its scope value.
        overlays: Vec<(Option<AttrValue>, Option<AttrValue>)>,
        /// Records `lo..=hi` survive the scan's content predicate.
        lo: usize,
        hi: usize,
    }

    #[derive(Clone, Debug)]
    enum StrSource {
        /// One block rewritten with arbitrary cells ([`encode`]): non-UTF-8
        /// cells, per-block dictionary or plain pages, several types per row.
        Rewritten(Block),
        Written(Written),
    }

    fn written_value() -> BoxedStrategy<Option<AttrValue>> {
        prop_oneof![
            3 => prop::sample::select(vec![
                "pooled value x, long enough to share",
                "pooled value y, long enough to share",
                "pooled value z, long enough to share",
            ])
            .prop_map(|s| Some(AttrValue::Str(s.into()))),
            1 => (0u32..1000).prop_map(|n| Some(AttrValue::Str(format!("u{n}")))),
            1 => (-1i64..2).prop_map(|v| Some(AttrValue::I64(v))),
            1 => Just(None),
        ]
        .boxed()
    }

    fn written() -> impl Strategy<Value = Written> {
        (4usize..24, 8usize..120)
            .prop_flat_map(|(block_records, n)| {
                let types = vec![FieldType::Str, FieldType::I64];
                (
                    Just(block_records),
                    prop::collection::vec((0..STREAMS, written_value()), n),
                    prop::collection::vec((overlay(types.clone()), overlay(types)), STREAMS),
                    0..n,
                    0..n,
                )
            })
            .prop_map(|(block_records, records, overlays, a, b)| Written {
                block_records,
                records,
                overlays,
                lo: a.min(b),
                hi: a.max(b),
            })
    }

    /// A source and the chunk size its blocks are built in.
    fn str_source() -> impl Strategy<Value = (StrSource, usize)> {
        (
            prop_oneof![
                block().prop_map(StrSource::Rewritten),
                written().prop_map(StrSource::Written),
            ],
            1usize..16,
        )
    }

    /// The object, its reader config, its content predicate and its record
    /// count.
    fn str_object(src: &StrSource) -> (Vec<u8>, RlogConfig, Predicate, usize) {
        match src {
            StrSource::Rewritten(block) => {
                let cfg = cfg();
                (encode(block, &cfg), cfg, window(block), block.rows.len())
            }
            StrSource::Written(w) => {
                let cfg = RlogConfig {
                    block_target_records: w.block_records,
                    max_dynamic_columns: 16,
                    group_target_blocks: 2,
                    ..RlogConfig::default()
                };
                let mut writer = RlogWriter::new(
                    cfg,
                    ObjectIdentity {
                        tenant_hash: [0; 16],
                        shard: 0,
                        writer_id: [0; 16],
                        writer_epoch: 0,
                        writer_seq: 0,
                    },
                );
                for (r, (s, value)) in w.records.iter().enumerate() {
                    let (resource, scope) = &w.overlays[*s];
                    let mut res = vec![("svc".to_string(), AttrValue::Str("s".into()))];
                    res.extend(resource.iter().map(|v| (KEY.to_string(), v.clone())));
                    let scope: Vec<(String, AttrValue)> =
                        scope.iter().map(|v| (KEY.to_string(), v.clone())).collect();
                    writer
                        .push(LogRecord {
                            stream_id: sid(*s as u8),
                            stream_attrs: stream_attrs_bytes(&res, "scope", "1", &scope),
                            ts_ns: r as i64 * 10,
                            observed_ts_ns: r as i64 * 10,
                            severity_num: 9,
                            severity_text: "INFO".into(),
                            body: "b".into(),
                            trace_id: None,
                            span_id: None,
                            flags: 0,
                            attrs: value.iter().map(|v| (KEY.to_string(), v.clone())).collect(),
                        })
                        .expect("push");
                }
                let pred = Predicate::TsRange {
                    min_ns: w.lo as i64 * 10,
                    max_ns: w.hi as i64 * 10,
                };
                (writer.finish().expect("finish"), cfg, pred, w.records.len())
            }
        }
    }

    /// Reads every block of `obj` under `pred`, builds the declared `Str`
    /// column in `chunk`-row chunks through one scan-wide values cache, and
    /// checks each chunk against the pre-change build ([`per_cell_reference`])
    /// and each block against the row path. Returns the cases the object
    /// exercised and its surviving row count.
    fn check_str_build(
        obj: &[u8],
        cfg: &RlogConfig,
        pred: &Predicate,
        chunk: usize,
    ) -> Result<(BTreeSet<&'static str>, usize), TestCaseError> {
        let mut seen = BTreeSet::new();
        let mut surviving = 0;
        let reader = RlogReader::new(obj, cfg).expect("open");
        let mut rows = reader
            .scan_blocks(pred, &[], &ColumnSelection::all())
            .expect("scan");
        let mut scan = reader
            .scan_blocks(pred, &[], &ColumnSelection::all())
            .expect("scan");
        let shared = test_str_values(&unbounded_pool());
        let dc = DeclaredColumn::new(KEY, DeclaredType::Str);
        let mut last_dict: Option<Arc<DictValues>> = None;
        while let Some(view) = scan.next_block_columnar(obj).expect("columnar exit") {
            let records = rows.next_block(obj).expect("row exit").expect("row block");
            let n = view.surviving_count();
            surviving += n;
            prop_assert_eq!(records.len(), n);
            if chunk < n {
                seen.insert("chunks smaller than the block");
            }
            let cols: Vec<AttrColumn> = view.attr_columns_for(KEY).collect();
            let str_col = cols.iter().find(|c| c.ty == FieldType::Str);
            let page = str_col.and_then(|c| view.str_dict(c.column_id));
            match (&page, str_col) {
                (Some(p), _) => {
                    seen.insert("a dictionary page");
                    if !p.values().all_valid() {
                        seen.insert("a non-UTF-8 dictionary entry");
                    }
                    if last_dict
                        .as_ref()
                        .is_some_and(|d| Arc::ptr_eq(d, p.values()))
                    {
                        seen.insert("a dictionary shared by two blocks");
                    }
                    last_dict = Some(Arc::clone(p.values()));
                }
                (None, Some(c)) => {
                    seen.insert("a plain page");
                    let cells = view.bytes_cursor(c.column_id);
                    if (0..n).any(|i| cells.at(i).is_some() && cells.str_at(i).is_none()) {
                        seen.insert("a non-UTF-8 plain-page cell");
                    }
                }
                (None, None) => {}
            }

            let plan = DeclaredPlan::build(&view, &dc);
            let mut resolver = DeclaredResolver::with_str_values(&plan, Arc::clone(&shared));
            let mut cache = HashMap::new();
            let mut cells = Vec::with_capacity(n);
            let mut values: Option<ArrayRef> = None;
            let mut next_plain_key = 0;
            let mut fallback_keys: HashMap<u32, Option<i32>> = HashMap::new();
            for start in (0..n).step_by(chunk) {
                let end = (start + chunk).min(n);
                let built =
                    build_declared_columnar_array(&view, &mut resolver, start, end, &mut cache)
                        .expect("declared Str chunk");
                let reference = per_cell_reference(&view, &dc, start, end);
                let got = built
                    .as_any()
                    .downcast_ref::<DictionaryArray<Int32Type>>()
                    .expect("declared Str dictionary array");
                let want = reference
                    .as_any()
                    .downcast_ref::<DictionaryArray<Int32Type>>()
                    .expect("reference dictionary array");
                let vals = got
                    .values()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("Utf8 dictionary values");
                let keys: Vec<Option<i32>> = (0..got.len())
                    .map(|j| got.keys().is_valid(j).then(|| got.keys().value(j)))
                    .collect();
                for (j, key) in keys.iter().enumerate() {
                    if let Some(k) = key {
                        let k = usize::try_from(*k).expect("non-negative key");
                        prop_assert!(
                            k < vals.len() && vals.is_valid(k),
                            "row {} keys a NULL or missing value",
                            start + j
                        );
                    }
                }
                let want_nulls: Vec<bool> =
                    (0..want.len()).map(|j| want.keys().is_null(j)).collect();
                let got_nulls: Vec<bool> = keys.iter().map(Option::is_none).collect();
                prop_assert_eq!(got_nulls, want_nulls, "key nulls, rows {}..{}", start, end);
                let chunk_cells = declared_cells(&built, DeclaredType::Str);
                prop_assert_eq!(
                    &chunk_cells,
                    &declared_cells(&reference, DeclaredType::Str),
                    "cells, rows {}..{}",
                    start,
                    end
                );
                match &values {
                    Some(v) => prop_assert!(
                        Arc::ptr_eq(v, got.values()),
                        "the chunks of a block share one values array"
                    ),
                    None => values = Some(Arc::clone(got.values())),
                }
                for (j, i) in (start..end).enumerate() {
                    let present = cols.iter().filter(|c| ref_present(&view, **c, i)).count();
                    if present > 1 {
                        seen.insert("one key under several types in one row");
                    }
                    match ref_winner(&view, &cols, i) {
                        Some(win) if cols[win].ty == FieldType::Str => match &page {
                            Some(p) => prop_assert_eq!(
                                keys[j],
                                p.key_at(i),
                                "row {} keeps its page key",
                                i
                            ),
                            None => {
                                prop_assert_eq!(
                                    keys[j],
                                    Some(next_plain_key),
                                    "row {}: plain-page keys are the identity",
                                    i
                                );
                                next_plain_key += 1;
                            }
                        },
                        Some(_) => {
                            prop_assert_eq!(keys[j], None, "row {} is won by another type", i)
                        }
                        None => {
                            if chunk_cells[j].is_some() {
                                seen.insert("a resource or scope value shown through");
                                let attrs = view.stream_attrs(i).map(|blob| {
                                    ravel_logseg::record::decode_stream_attrs(blob)
                                        .expect("stream attrs")
                                });
                                if attrs.is_some_and(|a| {
                                    a.resource.iter().all(|(k, _)| k != KEY)
                                        && a.scope_attrs.iter().any(|(k, _)| k == KEY)
                                }) {
                                    seen.insert("a scope-only fallback value");
                                }
                            } else {
                                seen.insert("a NULL row");
                            }
                            let s = view.stream_ref(i).expect("stream ref");
                            match fallback_keys.get(&s) {
                                Some(first) => {
                                    if first.is_some() {
                                        seen.insert("one stream's fallback on several rows");
                                    }
                                    prop_assert_eq!(
                                        keys[j],
                                        *first,
                                        "row {}: one fallback key per stream",
                                        i
                                    );
                                }
                                None => {
                                    fallback_keys.insert(s, keys[j]);
                                }
                            }
                        }
                    }
                }
                cells.extend(chunk_cells);
            }
            if let (Some(p), Some(v)) = (&page, &values) {
                let v = v
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("Utf8 dictionary values");
                let texts: Vec<Option<&str>> = p.values().texts().collect();
                prop_assert!(v.len() >= texts.len());
                if v.len() > texts.len() {
                    seen.insert("a dictionary page plus fallback in one block (extended cache)");
                }
                let prefix: Vec<Option<&str>> = (0..texts.len())
                    .map(|k| v.is_valid(k).then(|| v.value(k)))
                    .collect();
                prop_assert_eq!(prefix, texts, "the values open with the page's dictionary");
            }
            let merged: Vec<Vec<(String, AttrValue)>> = records
                .iter()
                .map(|r| merged_attrs(r).expect("merge"))
                .collect();
            let row_path = declared_cells(&declared_column_array(&dc, &merged), DeclaredType::Str);
            prop_assert_eq!(cells, row_path, "against the row path");
        }
        if seen.contains("a dictionary page") && seen.contains("a plain page") {
            seen.insert("an object mixing dictionary and plain pages");
        }
        Ok((seen, surviving))
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// ADR-2773 D3's contract: the declared `Str` column built as chunks of
        /// one block-wide key array over shared values equals the pre-change
        /// per-cell build ([`per_cell_reference`]) chunk by chunk: the same NULL
        /// keys and the same resolved values. On top of that, a record row on a
        /// dictionary page keeps its page key, a record row on a plain page
        /// keys the identity, one stream's fallback rows share one key, no key
        /// points at a NULL value, the values open with the page's dictionary,
        /// and every chunk of a block shares one values array. The resolved
        /// cells also equal the row path's.
        ///
        /// [`the_str_source_generator_reaches_every_case_the_property_names`]
        /// pins what the sources cover.
        ///
        /// Flipped: `DictValues::from_entries` marking a non-UTF-8 entry valid
        /// fails "keys a NULL or missing value"; the chunk slice in
        /// `chunk_keys` starting one row early fails the key NULL comparison.
        #[test]
        fn declared_str_column_equals_the_per_cell_build((src, chunk) in str_source()) {
            let (obj, cfg, pred, _) = str_object(&src);
            check_str_build(&obj, &cfg, &pred, chunk)?;
        }
    }

    /// The `Str` sources are not vacuous: over the deterministic runner's first
    /// 256 cases they produce every case
    /// [`declared_str_column_equals_the_per_cell_build`] names.
    #[test]
    fn the_str_source_generator_reaches_every_case_the_property_names() {
        let mut runner = TestRunner::deterministic();
        let strategy = str_source();
        let mut seen: BTreeSet<&'static str> = BTreeSet::new();
        for _ in 0..256 {
            let (src, chunk) = strategy.new_tree(&mut runner).expect("a source").current();
            seen.insert(match src {
                StrSource::Rewritten(_) => "a rewritten block",
                StrSource::Written(_) => "a writer-built object",
            });
            let (obj, cfg, pred, records) = str_object(&src);
            let (cases, surviving) = check_str_build(&obj, &cfg, &pred, chunk).expect("property");
            seen.extend(cases);
            if surviving < records {
                seen.insert("a surviving-row subset");
            }
        }
        let want: BTreeSet<&'static str> = [
            "a rewritten block",
            "a writer-built object",
            "chunks smaller than the block",
            "a dictionary page",
            "a dictionary shared by two blocks",
            "a non-UTF-8 dictionary entry",
            "a plain page",
            "a non-UTF-8 plain-page cell",
            "an object mixing dictionary and plain pages",
            "one key under several types in one row",
            "a resource or scope value shown through",
            "a scope-only fallback value",
            "a dictionary page plus fallback in one block (extended cache)",
            "a NULL row",
            "one stream's fallback on several rows",
            "a surviving-row subset",
        ]
        .into_iter()
        .collect();
        let missing: Vec<_> = want.difference(&seen).collect();
        assert!(missing.is_empty(), "never generated: {missing:?}");
    }

    /// The generator is not vacuous: over the deterministic runner's first 256
    /// blocks it produces every case the property names.
    #[test]
    fn the_block_generator_reaches_every_case_the_property_names() {
        let cfg = cfg();
        let mut runner = TestRunner::deterministic();
        let strategy = block();
        let mut seen: BTreeSet<&'static str> = BTreeSet::new();
        for _ in 0..256 {
            let block = strategy.new_tree(&mut runner).expect("a block").current();
            let obj = encode(&block, &cfg);
            let reader = RlogReader::new(&obj, &cfg).expect("open");
            let mut scan = reader
                .scan_blocks(&window(&block), &[], &ColumnSelection::all())
                .expect("scan");
            let view = scan
                .next_block_columnar(&obj)
                .expect("columnar exit")
                .expect("one block");
            if view.surviving_count() < block.rows.len() {
                seen.insert("a surviving-row subset");
            }
            let cols: Vec<AttrColumn> = view.attr_columns_for(KEY).collect();
            if cols.len() == 1 {
                seen.insert("a single-column key");
            }
            if let Some(c) = cols.iter().find(|c| c.ty == FieldType::Str) {
                match view.str_dict(c.column_id) {
                    Some(page) if page.dict().iter().any(|v| std::str::from_utf8(v).is_err()) => {
                        seen.insert("a non-UTF-8 dictionary entry");
                    }
                    Some(_) => {}
                    None => {
                        let cells = view.bytes_cursor(c.column_id);
                        if (0..view.surviving_count())
                            .any(|i| cells.at(i).is_some() && cells.str_at(i).is_none())
                        {
                            seen.insert("a non-UTF-8 plain-page cell");
                        }
                    }
                }
            }
            for i in 0..view.surviving_count() {
                let present = cols.iter().filter(|c| ref_present(&view, **c, i)).count();
                if present > 1 {
                    seen.insert("one key under several types in one row");
                }
                if present == 0 && ref_fallback(&view, i).is_some() {
                    seen.insert("a resource or scope value shown through");
                }
                if present == 0 && ref_fallback(&view, i).is_none() {
                    seen.insert("a NULL row");
                }
            }
            if block
                .overlays
                .iter()
                .any(|(res, scope)| res.is_none() && scope.is_some())
            {
                seen.insert("a scope-only value");
            }
        }
        let want: BTreeSet<&'static str> = [
            "a surviving-row subset",
            "a single-column key",
            "a non-UTF-8 dictionary entry",
            "a non-UTF-8 plain-page cell",
            "one key under several types in one row",
            "a resource or scope value shown through",
            "a NULL row",
            "a scope-only value",
        ]
        .into_iter()
        .collect();
        assert_eq!(seen, want);
    }

    // --- UTF-8 validation count -------------------------------------------

    fn validations() -> u64 {
        CELL_TEXT_VALIDATIONS.with(|n| n.get())
    }

    /// A block with the key under `types`, one stream with no overlay, `cells`
    /// per row parallel to `types`, and rows `lo..=hi` surviving.
    fn fixed_block(
        types: &[FieldType],
        cells: Vec<Vec<Option<ColumnValue>>>,
        lo: usize,
        hi: usize,
    ) -> Block {
        Block {
            types: types.to_vec(),
            rows: cells
                .into_iter()
                .map(|by_type| {
                    let mut all = vec![None; TYPES.len()];
                    for (ty, cell) in types.iter().zip(by_type) {
                        let t = TYPES.iter().position(|x| x == ty).expect("a known type");
                        all[t] = cell;
                    }
                    Row {
                        stream: 0,
                        cells: all,
                    }
                })
                .collect(),
            overlays: vec![(None, None); STREAMS],
            lo,
            hi,
            split_pct: 50,
        }
    }

    fn str_value(s: &[u8]) -> Option<ColumnValue> {
        Some(ColumnValue::Str(s.to_vec()))
    }

    /// Build the declared `Str` column over `block` in two chunks and return
    /// the UTF-8 validations the build ran, whether the page was a dictionary
    /// page, and the cells.
    fn count_str_build(block: &Block) -> (u64, bool, Vec<Option<String>>) {
        let cfg = cfg();
        let obj = encode(block, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let mut scan = reader
            .scan_blocks(&window(block), &[], &ColumnSelection::all())
            .expect("scan");
        let view = scan
            .next_block_columnar(&obj)
            .expect("columnar exit")
            .expect("one block");
        let dc = DeclaredColumn::new(KEY, DeclaredType::Str);
        let n = view.surviving_count();
        let before = validations();
        let plan = DeclaredPlan::build(&view, &dc);
        let dict_page = matches!(
            plan.matching_cursor(),
            Some(DeclaredCursor::Str(c)) if c.dict.is_some()
        );
        let mut resolver = DeclaredResolver::new(&plan);
        let mut cache = HashMap::new();
        let mut cells = Vec::new();
        for (start, end) in [(0, n / 2), (n / 2, n)] {
            let built = build_declared_columnar_array(&view, &mut resolver, start, end, &mut cache)
                .expect("declared array");
            cells.extend(declared_cells(&built, DeclaredType::Str));
        }
        (validations() - before, dict_page, cells)
    }

    /// The synthetic per-key column (issue #1768) over `block` in two chunks:
    /// the UTF-8 validations the build ran and the cells.
    fn count_attr_key_build(block: &Block) -> (u64, Vec<Option<String>>) {
        use datafusion::arrow::array::Array;
        let cfg = cfg();
        let obj = encode(block, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let mut scan = reader
            .scan_blocks(&window(block), &[], &ColumnSelection::all())
            .expect("scan");
        let view = scan
            .next_block_columnar(&obj)
            .expect("columnar exit")
            .expect("one block");
        let n = view.surviving_count();
        let before = validations();
        let plan = AttrKeyPlan::build(&view, KEY);
        let mut resolver = AttrKeyResolver::new(&plan);
        let mut cache = HashMap::new();
        let mut cells = Vec::new();
        for (start, end) in [(0, n / 2), (n / 2, n)] {
            let built = build_attr_key_columnar_array(&view, &mut resolver, start, end, &mut cache)
                .expect("per-key array");
            let strings = built
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("Utf8 per-key column");
            cells.extend(
                (0..strings.len()).map(|i| strings.is_valid(i).then(|| strings.value(i).into())),
            );
        }
        (validations() - before, cells)
    }

    /// ADR-2121 D3: a declared `Str` cell's UTF-8 is validated at most once per
    /// block. On a plain page each surviving cell is validated once, whether
    /// the key has one occurrence (the fused read) or also an `I64` one (the
    /// presence search's validation is the text appended). On a dictionary page
    /// each entry was validated once when the reader decoded the dictionary
    /// (counted in ravel-logseg's `a_mixed_dictionary_page_validates_each_entry_once_per_block`),
    /// so neither the declared column nor the per-key column validates
    /// anything, however many rows and chunks read the page, a non-UTF-8 entry
    /// among them.
    ///
    /// Flipped assertions, each seen failing:
    /// - the plain-page multi-occurrence build re-reading the winner's text
    ///   (`matching_str.and_then(|c| c.text_at(i))` in place of the presence
    ///   search's `text`) counts 9 where 6 is expected;
    /// - `dict_values_array` reading each entry through `cell_text` (its
    ///   former non-UTF-8 arm) counts 3 where 0 is expected;
    /// - `StrCursor::text_at`'s dictionary arm validating the entry bytes
    ///   (`d.values().entry(k).and_then(cell_text)`) counts 8 per-key reads
    ///   where 0 is expected.
    #[test]
    fn a_declared_str_cell_is_validated_at_most_once_per_block() {
        // Plain page, one occurrence: rows 1..=6 survive, and 1, 3, 4 and 6 of
        // them carry a cell (4 of them), one of which is not UTF-8.
        let plain = fixed_block(
            &[FieldType::Str],
            vec![
                vec![str_value(b"r0")],
                vec![str_value(b"r1")],
                vec![None],
                vec![str_value(&[b'r', 0xff])],
                vec![str_value(b"r4")],
                vec![None],
                vec![str_value(b"r6")],
                vec![str_value(b"r7")],
            ],
            1,
            6,
        );
        let (count, dict_page, cells) = count_str_build(&plain);
        assert!(!dict_page, "unique values encode as a plain page");
        assert_eq!(count, 4, "one validation per surviving present cell");
        assert_eq!(
            cells,
            vec![
                Some("r1".into()),
                None,
                None,
                Some("r4".into()),
                None,
                Some("r6".into())
            ]
        );

        // Plain page, `Str` and `I64` occurrences: every row has a `Str` cell,
        // rows 0..=3 an `I64` one that wins over it. Rows 1..=6 survive, and
        // row 7's cell, outside them, is not UTF-8. `count_str_build` attaches
        // no cache, so the decode leaves the page raw and the build validates
        // the surviving cells.
        let multi = fixed_block(
            &[FieldType::Str, FieldType::I64],
            (0..8)
                .map(|r| {
                    let cell = if r == 7 {
                        vec![b'm', 0xff]
                    } else {
                        format!("m{r}").into_bytes()
                    };
                    vec![str_value(&cell), (r < 4).then_some(ColumnValue::I64(r))]
                })
                .collect(),
            1,
            6,
        );
        let (count, dict_page, cells) = count_str_build(&multi);
        assert!(!dict_page, "unique values encode as a plain page");
        assert_eq!(count, 6, "one validation per surviving present cell");
        assert_eq!(
            cells,
            vec![
                None,
                None,
                None,
                Some("m4".into()),
                Some("m5".into()),
                Some("m6".into())
            ]
        );

        // Dictionary page: 12 rows over three entries, one not UTF-8, all rows
        // surviving, built in two chunks.
        let entries: [&[u8]; 3] = [b"a", b"bc", &[b'b', 0xff]];
        let dict = fixed_block(
            &[FieldType::Str],
            (0..12).map(|r| vec![str_value(entries[r % 3])]).collect(),
            0,
            11,
        );
        let (count, dict_page, cells) = count_str_build(&dict);
        assert!(
            dict_page,
            "three distinct of twelve encode as a dictionary page"
        );
        assert_eq!(count, 0, "entries validated at decode, none per row");
        let want: Vec<Option<String>> = (0..12)
            .map(|r| ["a", "bc"].get(r % 3).map(|s| s.to_string()))
            .collect();
        assert_eq!(cells, want);

        let (count, cells) = count_attr_key_build(&dict);
        assert_eq!(
            count, 0,
            "a per-key read of a dictionary page validates nothing"
        );
        assert_eq!(cells, want);
    }

    /// `build_columnar_batches` over `block`, projecting the declared `Str`
    /// column `KEY` or (with `per_key`) the synthetic per-key column for it:
    /// the value it added to its `str_cells_validated` counter and the
    /// [`cell_text`] validations it ran.
    fn count_batch_build(block: &Block, per_key: bool) -> (usize, u64) {
        let cfg = cfg();
        let obj = encode(block, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let mut scan = reader
            .scan_blocks(&window(block), &[], &ColumnSelection::all())
            .expect("scan");
        let view = scan
            .next_block_columnar(&obj)
            .expect("columnar exit")
            .expect("one block");
        let declared = [DeclaredColumn::new(KEY, DeclaredType::Str)];
        let full = crate::logs_schema::logs_schema_with_declared(&declared);
        let full_len = full.fields().len();
        let (schema, projection, attr_keys) = if per_key {
            let mut fields = full.fields().to_vec();
            fields.push(Arc::new(Field::new(
                attr_key_field_name(KEY),
                DataType::Utf8,
                true,
            )));
            (Schema::new(fields), vec![full_len], vec![KEY.to_string()])
        } else {
            (Schema::clone(&full), vec![FIRST_DECLARED_COL], Vec::new())
        };
        let schema: SchemaRef = Arc::new(schema.project(&projection).expect("project"));
        let counter = Count::new();
        let before = validations();
        build_columnar_batches(
            &view,
            &schema,
            &projection,
            &declared,
            &attr_keys,
            full_len,
            None,
            &test_str_values(&unbounded_pool()),
            &counter,
        )
        .expect("batches");
        (counter.value(), validations() - before)
    }

    /// The ravel-sql half of `str_cells_validated` (ADR-2773, contains-arm
    /// amendment): the scan's counter gains exactly the plain-page validations
    /// [`cell_text`] ran, for the declared column and the per-key column
    /// alike, and nothing for a dictionary page, whose entries
    /// the reader counts in its own `ScanStats::str_cells_validated`.
    ///
    /// Flipped assertion, seen failing: counting a dictionary-arm read in
    /// `StrCursor::text_at` as well makes the per-key dictionary build report
    /// `(8, 0)` where `(0, 0)` is expected.
    #[test]
    fn the_scan_counter_adds_each_plain_page_validation_once() {
        let plain = fixed_block(
            &[FieldType::Str],
            vec![
                vec![str_value(b"r0")],
                vec![str_value(b"r1")],
                vec![None],
                vec![str_value(&[b'r', 0xff])],
                vec![str_value(b"r4")],
                vec![None],
                vec![str_value(b"r6")],
                vec![str_value(b"r7")],
            ],
            1,
            6,
        );
        assert_eq!(
            count_batch_build(&plain, false),
            (4, 4),
            "one count per surviving present cell"
        );
        // The per-key column reads each present cell once, the non-UTF-8 one
        // included (ADR-2773 decision D4).
        assert_eq!(
            count_batch_build(&plain, true),
            (4, 4),
            "one count per validation the per-key build ran"
        );

        let entries: [&[u8]; 3] = [b"a", b"bc", &[b'b', 0xff]];
        let dict = fixed_block(
            &[FieldType::Str],
            (0..12).map(|r| vec![str_value(entries[r % 3])]).collect(),
            0,
            11,
        );
        for per_key in [false, true] {
            assert_eq!(
                count_batch_build(&dict, per_key),
                (0, 0),
                "a dictionary page adds nothing (per_key: {per_key})"
            );
        }
    }

    /// One build's counter value, [`cell_text`] validations and cells.
    type Build = (usize, u64, Vec<Option<String>>);

    /// [`build_columnar_batches`] run twice over one decoded `block` (the
    /// second build reads the retained decoded column, as a decoded-cache hit
    /// does), projecting the declared `Str` column `KEY`, with a decoded-column
    /// cache attached to the scan when `cached`: the cells the reader's decode
    /// validated, then per build the value it added to its
    /// `str_cells_validated` counter, the [`cell_text`] validations it ran,
    /// and the column's cells.
    fn count_two_builds(block: &Block, cached: bool) -> (u64, [Build; 2]) {
        let cache = cached.then(|| Arc::new(DecodedColumnCache::new(1 << 20, None)));
        let (decoded, builds, _) =
            count_two_builds_through(block, cache.as_ref(), AccessIntent::Interactive);
        (decoded, builds)
    }

    /// [`count_two_builds`] over one scan with `cache`, when given, attached
    /// under `intent`; also returns the scan's decoded-cache counters.
    fn count_two_builds_through(
        block: &Block,
        cache: Option<&Arc<DecodedColumnCache>>,
        intent: AccessIntent,
    ) -> (u64, [Build; 2], DecodedCacheSnapshot) {
        let cfg = cfg();
        let obj = encode(block, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let mut scan = reader
            .scan_blocks(&window(block), &[], &ColumnSelection::all())
            .expect("scan");
        let counters = Arc::new(DecodedCacheCounters::default());
        if let Some(cache) = cache {
            scan.attach_decoded_cache(DecodedCacheAttach {
                cache: Arc::clone(cache),
                tenant: [7; 16],
                object: [9; 32],
                intent,
                counters: Arc::clone(&counters),
                serve_deferred: false,
            });
        }
        let view = scan
            .next_block_columnar(&obj)
            .expect("columnar exit")
            .expect("one block");
        let declared = [DeclaredColumn::new(KEY, DeclaredType::Str)];
        let full = crate::logs_schema::logs_schema_with_declared(&declared);
        let projection = vec![FIRST_DECLARED_COL];
        let schema: SchemaRef = Arc::new(full.project(&projection).expect("project"));
        let pool = unbounded_pool();
        let build = || {
            let counter = Count::new();
            let before = validations();
            let batches = build_columnar_batches(
                &view,
                &schema,
                &projection,
                &declared,
                &[],
                full.fields().len(),
                None,
                &test_str_values(&pool),
                &counter,
            )
            .expect("batches");
            let cells = batches
                .iter()
                .flat_map(|b| declared_cells(b.column(0), DeclaredType::Str))
                .collect();
            (counter.value(), validations() - before, cells)
        };
        let builds = [build(), build()];
        (
            scan.stats().str_cells_validated,
            builds,
            counters.snapshot(),
        )
    }

    /// The block `a_plain_page_validated_at_decode_is_not_validated_again`
    /// and `a_plain_page_with_no_cache_is_validated_per_surviving_cell`
    /// read: eight rows of the plain `Str` column `KEY`, six present, with
    /// row 3 holding `bad`; the scan window keeps rows 1 to 6, whose four
    /// present cells are the survivors.
    fn plain_rows(bad: &[u8]) -> Block {
        fixed_block(
            &[FieldType::Str],
            vec![
                vec![str_value(b"r0")],
                vec![str_value(b"r1")],
                vec![None],
                vec![str_value(bad)],
                vec![str_value("r4é".as_bytes())],
                vec![None],
                vec![str_value(b"")],
                vec![str_value(b"r7")],
            ],
            1,
            6,
        )
    }

    /// ADR-3326 decision 5: with a decoded-column cache attached, a plain
    /// `Str` page whose cells are all UTF-8 is validated once, by the decode
    /// on the cache miss, which counts every present cell (6 of 8 rows)
    /// beside the block's two dictionary entries; the builds that read it,
    /// the first and the one reading the retained column, validate and count
    /// nothing. A page with one non-UTF-8 cell is left to per-cell
    /// validation as before: the decode counts none of its cells and each
    /// build counts its 4 surviving present cells.
    ///
    /// Flipped assertion, seen failing: `StrCursor::text_at` ignoring
    /// `validated_text_at` makes each build of the UTF-8 page report
    /// `(4, 4, ..)` where `(0, 0, ..)` is expected.
    #[test]
    fn a_plain_page_validated_at_decode_is_not_validated_again() {
        let s = |v: &str| Some(v.to_string());

        let (decoded, builds) = count_two_builds(&plain_rows(b"r3"), true);
        // The `body` and `severity_text` pages are one-entry dictionaries,
        // whose entries the reader counts too: 2 of the reader's count.
        assert_eq!(
            decoded,
            6 + 2,
            "the decode validates each present cell once"
        );
        let cells = vec![s("r1"), None, s("r3"), s("r4é"), None, s("")];
        for (counted, ran, got) in builds {
            assert_eq!((counted, ran), (0, 0), "a validated page is read as is");
            assert_eq!(got, cells);
        }

        let (decoded, builds) = count_two_builds(&plain_rows(&[b'r', 0xff]), true);
        assert_eq!(decoded, 2, "a page that is not all UTF-8 is not validated");
        let cells = vec![s("r1"), None, None, s("r4é"), None, s("")];
        for (counted, ran, got) in builds {
            assert_eq!((counted, ran), (4, 4), "one per surviving present cell");
            assert_eq!(got, cells);
        }
    }

    /// With no decoded-column cache attached, the decode keeps a plain `Str`
    /// page raw however its bytes read, since nothing would keep a whole-page
    /// validation for a later read: the decode counts only the two
    /// dictionary entries, and each build validates and counts the 4 present
    /// cells of the surviving rows 1 to 6, not the page's 6.
    ///
    /// Seen failing against validating every decoded plain `Str` attribute
    /// page whatever the scan does with it: the decode reports `6 + 2` where
    /// 2 is expected, and each build `(0, 0)` where `(4, 4)` is.
    #[test]
    fn a_plain_page_with_no_cache_is_validated_per_surviving_cell() {
        let s = |v: &str| Some(v.to_string());
        let (decoded, builds) = count_two_builds(&plain_rows(b"r3"), false);
        assert_eq!(decoded, 2, "the decode validates no plain cell");
        let cells = vec![s("r1"), None, s("r3"), s("r4é"), None, s("")];
        for (counted, ran, got) in builds {
            assert_eq!((counted, ran), (4, 4), "one per surviving present cell");
            assert_eq!(got, cells);
        }
    }

    /// A bulk scan's first miss is not admitted (the cache records a ghost
    /// key instead), so its decode keeps the plain `Str` page raw: the decode
    /// counts only the two dictionary entries and each build the 4 surviving
    /// present cells. The second scan of the same block finds the ghost
    /// record, so its decode validates the page's 6 present cells beside the
    /// 2 entries, the cache admits every missed column, and the builds count
    /// nothing. The third is served from the cache and counts nothing at all.
    ///
    /// Seen failing against validating every missed column at decode (the
    /// `validate` set being the reader's whole `missed` list in
    /// `BlockScan::decode_block`): the first scan's decode reports `6 + 2`
    /// where 2 is expected.
    #[test]
    fn a_bulk_scan_first_miss_is_validated_per_surviving_cell() {
        let s = |v: &str| Some(v.to_string());
        let block = plain_rows(b"r3");
        let cells = vec![s("r1"), None, s("r3"), s("r4é"), None, s("")];
        let cache = Arc::new(DecodedColumnCache::new(1 << 20, None));
        let bulk = AccessIntent::BulkScan;

        let (decoded, builds, first) = count_two_builds_through(&block, Some(&cache), bulk);
        assert_eq!(decoded, 2, "the first touch validates no plain cell");
        for (counted, ran, got) in builds {
            assert_eq!((counted, ran), (4, 4), "one per surviving present cell");
            assert_eq!(got, cells);
        }
        assert_eq!((first.hits, first.admissions, first.ghost_hits), (0, 0, 0));
        assert_eq!(first.misses, COLUMNS_DECODED);
        assert!(cache.is_empty(), "a first bulk touch admits nothing");

        let (decoded, builds, second) = count_two_builds_through(&block, Some(&cache), bulk);
        assert_eq!(decoded, 6 + 2, "the second touch validates at decode");
        for (counted, ran, got) in builds {
            assert_eq!((counted, ran), (0, 0), "a validated page is read as is");
            assert_eq!(got, cells);
        }
        assert_eq!(
            (
                second.hits,
                second.misses,
                second.ghost_hits,
                second.admissions
            ),
            (0, COLUMNS_DECODED, COLUMNS_DECODED, COLUMNS_DECODED)
        );

        let (decoded, builds, third) = count_two_builds_through(&block, Some(&cache), bulk);
        assert_eq!(decoded, 0, "a hit decodes nothing");
        for (counted, ran, got) in builds {
            assert_eq!((counted, ran), (0, 0), "the cached validation holds");
            assert_eq!(got, cells);
        }
        assert_eq!(
            (third.hits, third.misses, third.admissions),
            (COLUMNS_DECODED, 0, 0)
        );
    }

    /// Columns of [`plain_rows`]'s one block the scan looks up, decodes on a
    /// miss and offers to the cache: every column the block holds a page for.
    const COLUMNS_DECODED: u64 = 8;

    // --- StrValuesCache pool charge (issue #3181) ---------------------------

    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

    /// Three entries, every one UTF-8.
    const VALID_ENTRIES: [&[u8]; 3] = [
        b"checkout-service-request-id",
        b"payments-gateway-upstream",
        b"inventory",
    ];
    /// Three entries, the last not UTF-8, so the values array carries a
    /// validity bitmap.
    const MIXED_ENTRIES: [&[u8]; 3] = [
        b"checkout-service-request-id",
        b"payments-gateway-upstream",
        &[b'b', 0xff, b'c'],
    ];

    /// The shared dictionary of a one-block object whose `Str` column cycles
    /// through `entries` over 12 rows, which encodes as a dictionary page. The
    /// reader is dropped on return, so the caller holds the dictionary's only
    /// reference outside a cache.
    fn page_dict(entries: &[&[u8]]) -> Arc<DictValues> {
        let block = fixed_block(
            &[FieldType::Str],
            (0..12)
                .map(|r| vec![str_value(entries[r % entries.len()])])
                .collect(),
            0,
            11,
        );
        let cfg = cfg();
        let obj = encode(&block, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let mut scan = reader
            .scan_blocks(&window(&block), &[], &ColumnSelection::all())
            .expect("scan");
        let view = scan
            .next_block_columnar(&obj)
            .expect("columnar exit")
            .expect("one block");
        let dc = DeclaredColumn::new(KEY, DeclaredType::Str);
        let plan = DeclaredPlan::build(&view, &dc);
        let Some(DeclaredCursor::Str(StrCursor {
            dict: Some(page), ..
        })) = plan.matching_cursor()
        else {
            panic!("`k` reads a dictionary page");
        };
        let dict = Arc::clone(page.values());
        assert_eq!(dict.len(), entries.len(), "one entry per distinct cell");
        dict
    }

    fn extra(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| v.to_string()).collect()
    }

    /// ADR-1170 decision 1: the cache reserves a values array's bytes before
    /// it builds the array. A pool that cannot hold one dictionary's values
    /// refuses with `ResourcesExhausted`, and nothing is built or left
    /// reserved; the same holds for an extended array once the base fits.
    ///
    /// Flipped: building the array first and calling `try_grow` after it
    /// returns the same error with the built counter at 1.
    #[test]
    fn str_values_reserved_before_build() {
        let dict = page_dict(&VALID_ENTRIES);
        let base = ValuesLayout::of(&dict, &[]).bytes();
        const OTHER: usize = 1000;

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(OTHER + base - 1));
        let other = MemoryConsumer::new("other").register(&pool);
        other.try_grow(OTHER).expect("the other consumer fits");
        let shared = test_str_values(&pool);
        let err = lock_str_values(&shared)
            .values(&dict, Vec::new(), None)
            .expect_err("a pool below one dictionary's values refuses it");
        assert!(
            matches!(err, DataFusionError::ResourcesExhausted(_)),
            "resources exhausted, got {err}"
        );
        let cache = lock_str_values(&shared);
        assert_eq!(cache.built.value(), 0, "nothing built");
        assert!(cache.entries.is_empty(), "nothing cached");
        assert_eq!(cache.reserved(), 0, "the cache reserved nothing");
        assert_eq!(
            pool.reserved(),
            OTHER,
            "the pool's reserved total is unchanged"
        );
        drop(cache);

        let ext = extra(&["resource-fallback"]);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(base));
        let shared = test_str_values(&pool);
        lock_str_values(&shared)
            .values(&dict, Vec::new(), None)
            .expect("the base values fit");
        let err = lock_str_values(&shared)
            .values(&dict, ext, None)
            .expect_err("no room for the extended values");
        assert!(
            matches!(err, DataFusionError::ResourcesExhausted(_)),
            "resources exhausted, got {err}"
        );
        let cache = lock_str_values(&shared);
        assert_eq!(cache.built.value(), 1, "only the base built");
        assert!(cache.entries[0].extended.is_empty(), "no extended array");
        assert_eq!(pool.reserved(), base, "only the base reserved");
    }

    /// The charge the cache reserves for an array is what
    /// `get_array_memory_size` reports for it once built, for an all-UTF-8
    /// dictionary (no validity bitmap) and one with a non-UTF-8 entry (a
    /// bitmap Arrow rounds up to 64 bytes).
    ///
    /// The slack is 0: `dict_values_array` sizes the offsets and value
    /// buffers exactly from `ValuesLayout` before appending, so neither
    /// grows, and the validity bitmap's only rounding (to a multiple of 64
    /// bytes) is in the formula. A charge above the sum is over-counting this
    /// test would let through only if the slack were raised.
    #[test]
    fn str_values_charge_matches_built_arrays() {
        const SLACK: usize = 0;
        for (entries, nulls) in [(&VALID_ENTRIES, 0), (&MIXED_ENTRIES, 1)] {
            let dict = page_dict(entries);
            let pool = unbounded_pool();
            let shared = test_str_values(&pool);
            let mut cache = lock_str_values(&shared);
            let arrays = [
                cache.values(&dict, Vec::new(), None).expect("base"),
                cache
                    .values(&dict, extra(&["ra"]), None)
                    .expect("first extended"),
                cache
                    .values(&dict, extra(&["rb", "scope-fallback-value"]), None)
                    .expect("second extended"),
            ];
            assert_eq!(cache.built.value(), 3, "three arrays built");
            assert_eq!(arrays[0].null_count(), nulls, "NULL per non-UTF-8 entry");
            let sum: usize = arrays.iter().map(|a| a.get_array_memory_size()).sum();
            let reserved = cache.reserved();
            assert!(
                reserved >= sum,
                "{nulls} NULLs: charge {reserved} covers the built arrays' {sum}"
            );
            assert!(
                reserved <= sum + SLACK,
                "{nulls} NULLs: charge {reserved} within {SLACK} of the built arrays' {sum}"
            );
            assert_eq!(pool.reserved(), reserved, "charged to the pool");
        }
    }

    /// The charge leaves with the arrays: an extended array no batch reads is
    /// released on its own, and once the dictionary and every batch reading
    /// it are gone, `retain_live` returns the reservation to 0.
    #[test]
    fn str_values_charge_released_with_entries() {
        let dict = page_dict(&MIXED_ENTRIES);
        let pool = unbounded_pool();
        let shared = test_str_values(&pool);
        let (base, ext) = {
            let mut cache = lock_str_values(&shared);
            (
                cache.values(&dict, Vec::new(), None).expect("base"),
                cache.values(&dict, extra(&["ra"]), None).expect("extended"),
            )
        };
        let batch = |values: &ArrayRef| {
            let keys = Int32Array::from(vec![0, 1, 0]);
            let column = DictionaryArray::<Int32Type>::try_new(keys, Arc::clone(values))
                .expect("dictionary column");
            RecordBatch::try_from_iter([("k", Arc::new(column) as ArrayRef)]).expect("batch")
        };
        let (base_batch, ext_batch) = (batch(&base), batch(&ext));
        let base_bytes = base.get_array_memory_size();
        let ext_bytes = ext.get_array_memory_size();
        drop((base, ext));
        assert_eq!(
            pool.reserved(),
            base_bytes + ext_bytes,
            "both arrays charged"
        );

        drop(ext_batch);
        lock_str_values(&shared).retain_live();
        assert_eq!(
            pool.reserved(),
            base_bytes,
            "the extended array no batch reads is released"
        );

        drop((dict, base_batch));
        let mut cache = lock_str_values(&shared);
        cache.retain_live();
        assert!(cache.entries.is_empty(), "the entry is dropped");
        assert_eq!(cache.reserved(), 0, "the cache's charge is released");
        assert_eq!(pool.reserved(), 0, "nothing left on the pool");
    }

    /// Issue #3241: a dictionary's values stay cached and charged while a
    /// holder outside the cache keeps the array's `Arc`, after the reader has
    /// moved past the dictionary. The kept entry does not keep the decoded
    /// dictionary resident.
    #[test]
    fn str_values_charged_while_an_array_ref_is_held() {
        let dict = page_dict(&VALID_ENTRIES);
        let resident = Arc::downgrade(&dict);
        let pool = unbounded_pool();
        let shared = test_str_values(&pool);
        let base = lock_str_values(&shared)
            .values(&dict, Vec::new(), None)
            .expect("base");
        let bytes = base.get_array_memory_size();

        drop(dict);
        let mut cache = lock_str_values(&shared);
        cache.retain_live();
        assert_eq!(cache.entries.len(), 1, "the entry stays");
        assert_eq!(resident.strong_count(), 0, "the dictionary is freed");
        assert_eq!(pool.reserved(), bytes, "the held values stay charged");

        drop(base);
        cache.retain_live();
        assert!(cache.entries.is_empty(), "the entry is dropped");
        assert_eq!(pool.reserved(), 0, "the charge leaves with the values");
    }

    /// Once the reader has dropped a dictionary, its base values are released
    /// on their own when nothing holds them, while the entry stays for an
    /// extended array a holder outside the cache still keeps.
    ///
    /// Flipped: keeping the base for as long as the entry stays leaves the
    /// pool at the base's charge plus the extended array's.
    #[test]
    fn str_values_base_released_while_only_an_extended_array_is_held() {
        let dict = page_dict(&VALID_ENTRIES);
        let pool = unbounded_pool();
        let shared = test_str_values(&pool);
        let mut cache = lock_str_values(&shared);
        let base = cache.values(&dict, Vec::new(), None).expect("base");
        let ext = cache.values(&dict, extra(&["ra"]), None).expect("extended");
        let ext_bytes = ext.get_array_memory_size();
        assert_eq!(
            pool.reserved(),
            base.get_array_memory_size() + ext_bytes,
            "both arrays charged"
        );

        drop((base, dict));
        cache.retain_live();
        assert_eq!(
            cache.entries.len(),
            1,
            "the entry stays for the extended array"
        );
        assert_eq!(
            pool.reserved(),
            ext_bytes,
            "only the extended array charged"
        );
        assert!(cache.entries[0].values.is_none(), "the base is released");
        assert!(cache.owns(&ext), "the extended array stays cached");

        drop(ext);
        cache.retain_live();
        assert!(cache.entries.is_empty(), "the entry is dropped");
        assert_eq!(pool.reserved(), 0, "nothing left on the pool");
    }

    /// A dictionary's entry stays cached and charged while the reader holds
    /// the dictionary, before any batch reading it exists, so the next block
    /// of its row group reads the same array instead of building another.
    #[test]
    fn str_values_kept_while_the_reader_holds_the_dictionary() {
        let dict = page_dict(&VALID_ENTRIES);
        let pool = unbounded_pool();
        let shared = test_str_values(&pool);
        let mut cache = lock_str_values(&shared);
        let first = cache.values(&dict, Vec::new(), None).expect("base");
        let first_ptr = Arc::as_ptr(&first);
        let bytes = first.get_array_memory_size();
        drop(first);

        cache.retain_live();
        assert_eq!(cache.entries.len(), 1, "the entry stays");
        assert_eq!(pool.reserved(), bytes, "and stays charged");
        let again = cache.values(&dict, Vec::new(), None).expect("base again");
        assert!(
            std::ptr::addr_eq(Arc::as_ptr(&again), first_ptr),
            "the same array, not a rebuild"
        );
        assert_eq!(pool.reserved(), bytes, "charged once");
    }

    /// A plain-page block's values are charged before they are built, by
    /// exactly the bytes the built array holds, and stay charged while a batch
    /// holds them.
    #[test]
    fn plain_block_values_charged_while_held() {
        let pool = unbounded_pool();
        let shared = test_str_values(&pool);
        let mut cache = lock_str_values(&shared);
        let values = cache
            .block_values(&["a", "bc", ""], &extra(&["ra"]))
            .expect("plain values");
        assert_eq!(values.len(), 4);
        let bytes = values.get_array_memory_size();
        assert_eq!(pool.reserved(), bytes, "charged its built size");

        cache.retain_live();
        assert_eq!(pool.reserved(), bytes, "held, so still charged");
        assert!(cache.owns(&values), "the cache holds it");

        drop(values);
        cache.retain_live();
        assert!(cache.plain.is_empty(), "dropped once nothing holds it");
        assert_eq!(pool.reserved(), 0, "and released");
    }

    /// ADR-1170 decision 1 for a plain-page block: a pool that cannot hold
    /// the block's values refuses with `ResourcesExhausted`, and nothing is
    /// built or left reserved.
    ///
    /// Flipped: building the array first and calling `try_grow` after it
    /// returns the same error with the built counter at 1.
    #[test]
    fn plain_block_values_reserved_before_build() {
        let texts = ["a", "bc", ""];
        let ext = extra(&["ra"]);
        // One term per value, "a", "bc", "" then "ra".
        #[allow(clippy::identity_op)]
        let bytes = ValuesLayout {
            len: texts.len() + ext.len(),
            data: 1 + 2 + 0 + 2,
            nulls: false,
        }
        .bytes();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(bytes - 1));
        let shared = test_str_values(&pool);
        let err = lock_str_values(&shared)
            .block_values(&texts, &ext)
            .expect_err("a pool below the block's values refuses them");
        assert!(
            matches!(err, DataFusionError::ResourcesExhausted(_)),
            "resources exhausted, got {err}"
        );
        let cache = lock_str_values(&shared);
        assert_eq!(cache.built.value(), 0, "nothing built");
        assert!(cache.plain.is_empty(), "nothing cached");
        assert_eq!(cache.reserved(), 0, "the cache reserved nothing");
        assert_eq!(pool.reserved(), 0, "nothing left on the pool");
    }

    /// A values array the cache holds is charged once, by the cache, however
    /// many batches read it: what `LogScanStream::hold_batches` grows the
    /// stream's reservation by ([`charge_columnar_batches`]) plus the cache's
    /// reservation is each batch's own charge, the cached values once, and a
    /// non-cached values array the batches share once.
    ///
    /// Flipped: growing the stream's reservation by the cache's live bytes as
    /// well counts the cached values twice.
    #[test]
    fn cache_values_charged_once() {
        use datafusion::arrow::array::AsArray;
        let dict = page_dict(&VALID_ENTRIES);
        let pool = unbounded_pool();
        let shared = test_str_values(&pool);
        let stream = MemoryConsumer::new("stream").register(&pool);
        let cached = lock_str_values(&shared)
            .values(&dict, Vec::new(), None)
            .expect("base");
        let plain: ArrayRef = Arc::new(StringArray::from(vec!["p0", "p1", "p2"]));
        let batch = |keys: Vec<i32>| {
            let column = |values: &ArrayRef| {
                Arc::new(
                    DictionaryArray::<Int32Type>::try_new(
                        Int32Array::from(keys.clone()),
                        Arc::clone(values),
                    )
                    .expect("dictionary column"),
                ) as ArrayRef
            };
            let n = keys.len() as i64;
            RecordBatch::try_from_iter([
                ("k", column(&cached)),
                ("p", column(&plain)),
                (
                    "n",
                    Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef,
                ),
            ])
            .expect("batch")
        };
        let batches = vec![batch(vec![0, 1, 2, 1]), batch(vec![2, 2])];
        let own: usize = batches
            .iter()
            .flat_map(|b| b.columns())
            .map(|c| {
                let values = c
                    .as_any_dictionary_opt()
                    .map_or(0, |d| d.values().get_array_memory_size());
                c.get_array_memory_size() - values
            })
            .sum();
        let cached_bytes = cached.get_array_memory_size();
        let plain_bytes = plain.get_array_memory_size();

        let (charged, bytes) = charge_columnar_batches(batches, &shared, &stream).expect("charged");
        assert_eq!(charged.len(), 2);
        assert_eq!(
            charged.iter().map(|(_, c)| c).sum::<usize>(),
            own,
            "each batch carries its own charge"
        );
        assert_eq!(
            stream.size() + lock_str_values(&shared).reserved(),
            own + plain_bytes + cached_bytes,
            "the cached values counted once"
        );
        assert_eq!(bytes, own + plain_bytes, "the shared plain values once");
        assert_eq!(stream.size(), bytes, "the stream grew by what it holds");
        assert_eq!(pool.reserved(), own + plain_bytes + cached_bytes);
    }

    // --- zero-copy memo values (ADR-3326, zero-copy values amendment) -------

    mod memo {
        use super::*;
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::compute::cast;
        use ravel_cache::Clock;
        use ravel_memory::{ExhaustionCause, MemoryBudget};
        use std::sync::atomic::AtomicU64;

        /// The decoded-cache attachment every scan here uses: one object.
        fn attach(cache: &Arc<DecodedColumnCache>) -> DecodedCacheAttach {
            DecodedCacheAttach {
                cache: Arc::clone(cache),
                tenant: [7; 16],
                object: [9; 32],
                intent: AccessIntent::Interactive,
                counters: Arc::new(DecodedCacheCounters::default()),
                serve_deferred: false,
            }
        }

        /// The declared `Str` column `KEY` of `view` as one block's keys and
        /// values, through `shared`, and whether the key is single-typed.
        fn str_block_of(
            view: &ColumnarBlockView<'_>,
            shared: &SharedStrValuesCache,
        ) -> (StrBlock, bool) {
            let dc = DeclaredColumn::new(KEY, DeclaredType::Str);
            let plan = DeclaredPlan::build(view, &dc);
            let mut resolver = DeclaredResolver::with_str_values(&plan, Arc::clone(shared));
            let single = resolver.single_matching;
            let block =
                build_str_block(view, &mut resolver, &mut HashMap::new()).expect("Str block");
            (block, single)
        }

        /// `view`'s batches projecting the declared `Str` column `KEY`, with
        /// the cells a memo build or a cell validation added to `validated`.
        fn str_batches(
            view: &ColumnarBlockView<'_>,
            shared: &SharedStrValuesCache,
            validated: &Count,
        ) -> Vec<RecordBatch> {
            let declared = [DeclaredColumn::new(KEY, DeclaredType::Str)];
            let full = crate::logs_schema::logs_schema_with_declared(&declared);
            let projection = vec![FIRST_DECLARED_COL];
            let schema: SchemaRef = Arc::new(full.project(&projection).expect("project"));
            build_columnar_batches(
                view,
                &schema,
                &projection,
                &declared,
                &[],
                full.fields().len(),
                None,
                shared,
                validated,
            )
            .expect("batches")
        }

        fn str_column_id(view: &ColumnarBlockView<'_>) -> Option<u32> {
            view.attr_columns_for(KEY)
                .find(|c| c.ty == FieldType::Str)
                .map(|c| c.column_id)
        }

        fn fast_paths() -> u64 {
            PLAIN_MEMO_FAST_PATHS.with(std::cell::Cell::get)
        }

        fn key_paths() -> u64 {
            DICT_MEMO_KEY_PATHS.with(std::cell::Cell::get)
        }

        /// A one-block, single-typed `Str` column of `rows` rows, every row
        /// present and UTF-8, each surviving: a plain page when `plain`
        /// (distinct values), a per-block dictionary page otherwise.
        fn dense(plain: bool, rows: usize) -> Block {
            let cells = (0..rows)
                .map(|r| {
                    let v = if plain {
                        format!("value-{r}")
                    } else {
                        ["alpha", "beta", "gamma"][r % 3].to_string()
                    };
                    vec![str_value(v.as_bytes())]
                })
                .collect();
            fixed_block(&[FieldType::Str], cells, 0, rows - 1)
        }

        /// One memo-path scenario: a single-block object whose `Str` column is
        /// plain or dictionary, with each fallback cause optionally applied.
        #[derive(Clone, Debug)]
        struct MemoCase {
            rows: usize,
            plain: bool,
            /// Rows with no `Str` cell (none, or every `absent`-th).
            absent: Option<usize>,
            /// A row whose `Str` cell is not UTF-8.
            bad: Option<usize>,
            /// Rows of a second, `I64` occurrence of the key.
            second_type: Option<usize>,
            /// Whether every stream carries a resource `Str` value of the
            /// key, so a row with no record value reads a fallback value.
            fallback: bool,
            lo: usize,
            hi: usize,
        }

        fn memo_case() -> impl Strategy<Value = MemoCase> {
            (4usize..48)
                .prop_flat_map(|rows| {
                    (
                        Just(rows),
                        any::<bool>(),
                        prop::option::weighted(0.25, 2usize..6),
                        prop::option::weighted(0.25, 0..rows),
                        prop::option::weighted(0.25, 2usize..6),
                        prop::bool::weighted(0.3),
                        prop::option::weighted(0.3, (0..rows, 0..rows)),
                    )
                })
                .prop_map(
                    |(rows, plain, absent, bad, second_type, fallback, window)| {
                        let (lo, hi) = window.map_or((0, rows - 1), |(a, b)| (a.min(b), a.max(b)));
                        MemoCase {
                            rows,
                            plain,
                            absent,
                            bad,
                            second_type,
                            fallback,
                            lo,
                            hi,
                        }
                    },
                )
        }

        fn memo_block(case: &MemoCase) -> Block {
            let mut types = vec![FieldType::Str];
            if case.second_type.is_some() {
                types.push(FieldType::I64);
            }
            let cells = (0..case.rows)
                .map(|r| {
                    let str_cell = if case.absent.is_some_and(|k| r % k == 1) {
                        None
                    } else if case.bad == Some(r) {
                        Some(ColumnValue::Str(vec![b'x', 0xff]))
                    } else if case.plain {
                        str_value(format!("value-{r}").as_bytes())
                    } else {
                        str_value(["alpha", "beta", "gamma"][r % 3].as_bytes())
                    };
                    let mut row = vec![str_cell];
                    if let Some(k) = case.second_type {
                        row.push((r % k == 0).then_some(ColumnValue::I64(r as i64)));
                    }
                    row
                })
                .collect();
            let mut block = fixed_block(&types, cells, case.lo, case.hi);
            if case.fallback {
                block.overlays = vec![(Some(AttrValue::Str("res".into())), None); STREAMS];
            }
            block
        }

        /// The scan's [`StrBlock`] built with a decoded cache (on the call that
        /// admits each entry, then on a call it serves) is byte-identical to
        /// the one built with no cache, today's loop: the same keys, NULL key
        /// bits, values bytes, values offsets and values NULL bits, and the
        /// same pool charge. Returns the cases the object exercised.
        fn check_memo_identical(
            obj: &[u8],
            cfg: &RlogConfig,
            pred: &Predicate,
        ) -> Result<BTreeSet<&'static str>, TestCaseError> {
            let mut seen = BTreeSet::new();
            let cache = Arc::new(DecodedColumnCache::new(1 << 30, None));
            let reader = RlogReader::new(obj, cfg).expect("open");
            for pass in ["admitting", "served"] {
                let mut cached = reader
                    .scan_blocks(pred, &[], &ColumnSelection::all())
                    .expect("scan");
                cached.attach_decoded_cache(attach(&cache));
                let mut uncached = reader
                    .scan_blocks(pred, &[], &ColumnSelection::all())
                    .expect("scan");
                loop {
                    let a = cached.next_block_columnar(obj).expect("cached exit");
                    let b = uncached.next_block_columnar(obj).expect("uncached exit");
                    let (a, b) = match (a, b) {
                        (Some(a), Some(b)) => (a, b),
                        (None, None) => break,
                        _ => return Err(TestCaseError::fail("the two scans' blocks differ")),
                    };
                    let pool_a = unbounded_pool();
                    let pool_b = unbounded_pool();
                    let shared_a = test_str_values(&pool_a);
                    let shared_b = test_str_values(&pool_b);
                    let before = fast_paths();
                    let keys_before = key_paths();
                    let (got, single) = str_block_of(&a, &shared_a);
                    let fast = fast_paths() > before;
                    let key_fast = key_paths() > keys_before;
                    let keys_before = key_paths();
                    let (want, _) = str_block_of(&b, &shared_b);
                    prop_assert_eq!(key_paths(), keys_before, "no cache, no key path");

                    prop_assert_eq!(got.keys.values(), want.keys.values(), "keys, {}", pass);
                    prop_assert_eq!(got.keys.nulls(), want.keys.nulls(), "key nulls, {}", pass);
                    let gv = got.values.as_string::<i32>();
                    let wv = want.values.as_string::<i32>();
                    prop_assert_eq!(gv.value_offsets(), wv.value_offsets(), "offsets, {}", pass);
                    prop_assert_eq!(gv.values().as_slice(), wv.values().as_slice());
                    prop_assert_eq!(gv.nulls(), wv.nulls(), "value nulls, {}", pass);
                    prop_assert_eq!(got.values.to_data(), want.values.to_data());
                    prop_assert_eq!(
                        pool_a.reserved(),
                        pool_b.reserved(),
                        "the memo is charged its layout, as the copy is"
                    );

                    let cid = str_column_id(&a);
                    let memo = cid.and_then(|c| a.str_values_memo(c));
                    let dict_page = cid.and_then(|c| a.str_dict(c));
                    let memo_filled = memo.as_ref().is_some_and(|m| m.get().is_some());
                    if fast {
                        seen.insert("the plain fast path");
                        prop_assert!(memo_filled, "the fast path filled the memo");
                        let memo_values = memo
                            .as_ref()
                            .and_then(|m| m.get())
                            .and_then(|m| m.as_any().downcast_ref::<StrMemo>())
                            .and_then(|m| m.array.clone())
                            .expect("a memo array");
                        prop_assert_eq!(
                            gv.values().as_ptr(),
                            memo_values.values().as_ptr(),
                            "the values share the memo's buffer"
                        );
                    }
                    let key_eligible = single
                        && a.surviving_count() == a.record_count()
                        && memo.as_ref().is_some_and(|m| !m.is_plain())
                        && dict_page
                            .as_ref()
                            .is_some_and(|p| p.values().all_valid() && p.block_keys().is_some());
                    prop_assert_eq!(
                        key_fast,
                        key_eligible,
                        "the key path runs exactly on an eligible block, {}",
                        pass
                    );
                    if key_fast {
                        seen.insert("the dictionary key path");
                        let cached_keys = dict_page
                            .as_ref()
                            .and_then(|p| p.block_keys())
                            .expect("the block's keys");
                        prop_assert_eq!(
                            got.keys.values().inner().as_ptr(),
                            cached_keys.as_ptr().cast::<u8>(),
                            "the keys are the entry's own"
                        );
                    }
                    if let Some(p) = &dict_page
                        && !key_fast
                    {
                        if memo.is_none() {
                            seen.insert("a dictionary with no memo falling back");
                        }
                        if !p.values().all_valid() {
                            seen.insert("a dictionary with a NULL entry falling back");
                        }
                        if a.surviving_count() < a.record_count() {
                            seen.insert("a narrowed dictionary falling back");
                        } else if p.block_keys().is_none() {
                            seen.insert("a dictionary with absent rows falling back");
                        }
                        if !single {
                            seen.insert("a multi-typed dictionary key falling back");
                        }
                        if datafusion::arrow::array::Array::len(&want.values) > p.values().len() {
                            seen.insert("a dictionary with fallback values falling back");
                        }
                    }
                    match (&memo, &dict_page) {
                        (Some(m), Some(p)) if !m.is_plain() => {
                            seen.insert("a dictionary memo");
                            prop_assert!(memo_filled, "the dictionary build filled the memo");
                            if !p.values().all_valid() {
                                seen.insert("a dictionary memo with a non-UTF-8 entry");
                            }
                        }
                        (Some(m), None) if m.is_plain() && !fast => {
                            if a.surviving_count() < a.record_count() {
                                seen.insert("a narrowed block falling back");
                            }
                            if !m.all_present() {
                                seen.insert("absent rows falling back");
                            }
                            if !single {
                                seen.insert("a multi-typed key falling back");
                            }
                        }
                        (None, None) if cid.is_some() => {
                            seen.insert("a non-UTF-8 plain page with no memo");
                        }
                        _ => {}
                    }
                }
            }
            Ok(seen)
        }

        /// The case count: `PROPTEST_CASES` when set, 256 otherwise.
        fn cases() -> u32 {
            std::env::var("PROPTEST_CASES")
                .ok()
                .and_then(|cases| cases.parse().ok())
                .unwrap_or(256)
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(cases()))]

            /// ADR-3326, zero-copy values amendment, decisions 1 and 2: a
            /// declared `Str` block built over a decoded-cache entry's memo
            /// equals today's loop byte for byte, on plain and dictionary
            /// pages, and every block outside the fast path's preconditions
            /// (absent rows, a non-UTF-8 cell, a narrowed block, a key under
            /// two types) falls back to the loop with the same result.
            /// [`the_memo_case_generator_reaches_every_case_the_property_names`]
            /// pins what the cases cover.
            ///
            /// Decision 2's second paragraph: a dictionary block on the key
            /// path (unnarrowed, every row present, every entry UTF-8, a
            /// single-typed key) shares the entry's keys and still equals the
            /// loop, and a dictionary block with a NULL entry, absent rows,
            /// fallback values, a narrowing or a key under two types takes
            /// the loop ("the key path runs exactly on an eligible block").
            /// `a_row_group_dictionary_takes_the_loop` covers the row group
            /// dictionary.
            ///
            /// Flipped: dropping the `all_present` precondition from
            /// `StrCursor::plain_memo` fails "keys" on a block with absent
            /// rows. Dropping the `all_valid` check from
            /// `StrCursor::dict_memo_keys` fails "keys" on a block with a
            /// non-UTF-8 dictionary entry: the shared key of that row points
            /// at the NULL entry where the loop writes a NULL key (0).
            #[test]
            fn memo_str_block_is_byte_identical_to_the_loop(case in memo_case()) {
                let block = memo_block(&case);
                let cfg = cfg();
                let obj = encode(&block, &cfg);
                check_memo_identical(&obj, &cfg, &window(&block))?;
            }
        }

        /// The memo cases are not vacuous: over the deterministic runner's
        /// first 256 cases they reach every case the property names.
        #[test]
        fn the_memo_case_generator_reaches_every_case_the_property_names() {
            let mut runner = TestRunner::deterministic();
            let strategy = memo_case();
            let mut seen: BTreeSet<&'static str> = BTreeSet::new();
            let cfg = cfg();
            for _ in 0..256 {
                let case = strategy.new_tree(&mut runner).expect("a case").current();
                let block = memo_block(&case);
                let obj = encode(&block, &cfg);
                seen.extend(check_memo_identical(&obj, &cfg, &window(&block)).expect("identical"));
            }
            let want: BTreeSet<&'static str> = [
                "the plain fast path",
                "a dictionary memo",
                "a dictionary memo with a non-UTF-8 entry",
                "a narrowed block falling back",
                "absent rows falling back",
                "a multi-typed key falling back",
                "a non-UTF-8 plain page with no memo",
                "the dictionary key path",
                "a dictionary with a NULL entry falling back",
                "a dictionary with absent rows falling back",
                "a dictionary with fallback values falling back",
                "a narrowed dictionary falling back",
                "a multi-typed dictionary key falling back",
            ]
            .into_iter()
            .collect();
            let missing: Vec<_> = want.difference(&seen).collect();
            assert!(missing.is_empty(), "never generated: {missing:?}");
        }

        /// Decision 2's second paragraph: a row group dictionary, which no
        /// entry charges in full and so has no memo, takes the loop and
        /// equals it ([`check_memo_identical`] asserts the key path does not
        /// run on it).
        #[test]
        fn a_row_group_dictionary_takes_the_loop() {
            const POOL: [&str; 3] = [
                "pooled value x, long enough to share",
                "pooled value y, long enough to share",
                "pooled value z, long enough to share",
            ];
            let written = Written {
                block_records: 256,
                records: (0..1024)
                    .map(|r| (0, Some(AttrValue::Str(POOL[r % 3].into()))))
                    .collect(),
                overlays: vec![(None, None); STREAMS],
                lo: 0,
                hi: 1023,
            };
            let (obj, cfg, pred, _) = str_object(&StrSource::Written(written));
            let seen = check_memo_identical(&obj, &cfg, &pred).expect("identical");
            assert!(
                seen.contains("a dictionary with no memo falling back"),
                "a row group dictionary was read: {seen:?}"
            );
            assert!(!seen.contains("the dictionary key path"), "{seen:?}");
        }

        /// Decision 2's second paragraph: the key path runs, on the
        /// admitting call and on the served one, for a dictionary block that
        /// is unnarrowed, fully present and all UTF-8, and not for one with a
        /// non-UTF-8 (NULL) entry or with an absent row.
        #[test]
        fn the_dictionary_key_path_runs_only_on_an_all_valid_fully_present_block() {
            let rows = 12;
            let entry = |r: usize| str_value(["alpha", "beta", "gamma"][r % 3].as_bytes());
            let blocks = [
                ("all valid, fully present", dense(false, rows), 2),
                (
                    "a NULL entry",
                    fixed_block(
                        &[FieldType::Str],
                        (0..rows)
                            .map(|r| {
                                vec![if r == 4 {
                                    Some(ColumnValue::Str(vec![b'x', 0xff]))
                                } else {
                                    entry(r)
                                }]
                            })
                            .collect(),
                        0,
                        rows - 1,
                    ),
                    0,
                ),
                (
                    "an absent row",
                    fixed_block(
                        &[FieldType::Str],
                        (0..rows)
                            .map(|r| vec![if r == 4 { None } else { entry(r) }])
                            .collect(),
                        0,
                        rows - 1,
                    ),
                    0,
                ),
            ];
            for (name, block, want) in blocks {
                let cfg = cfg();
                let obj = encode(&block, &cfg);
                let cache = Arc::new(DecodedColumnCache::new(1 << 30, None));
                let reader = RlogReader::new(&obj, &cfg).expect("open");
                let before = key_paths();
                for _ in ["admitting", "served"] {
                    let mut scan = reader
                        .scan_blocks(&window(&block), &[], &ColumnSelection::all())
                        .expect("scan");
                    scan.attach_decoded_cache(attach(&cache));
                    let view = scan
                        .next_block_columnar(&obj)
                        .expect("columnar exit")
                        .expect("one block");
                    let cid = str_column_id(&view).expect("a Str column");
                    assert!(view.str_dict(cid).is_some(), "{name}: a dictionary page");
                    assert!(
                        view.str_values_memo(cid).is_some(),
                        "{name}: an entry holds it"
                    );
                    let (block, _) = str_block_of(&view, &test_str_values(&unbounded_pool()));
                    assert_eq!(block.keys.len(), rows, "{name}");
                }
                assert_eq!(key_paths() - before, want, "{name}: key path runs");
            }
        }

        /// ADR-0093, exact not-equal amendment, T8: the scan's row filter
        /// keeps a served plain block's memo values. The block is built on
        /// the plain memo fast path (`PLAIN_MEMO_FAST_PATHS` counts it), the
        /// filter drops the block's three `''` rows, and the filtered column's
        /// values are the very `ArrayRef` the scan's [`StrValuesCache`] holds
        /// for the block, over the memo's buffer. Charging the filtered batch
        /// grows the stream by the batch's own arrays only: the cache charged
        /// the shared values once.
        ///
        /// Flipped: narrowing in the reader leaves the fast-path count at 0
        /// and fails "the plain memo fast path ran"; filtering through `take`
        /// and a values compaction or cast gives a new values array and fails
        /// "the cache's own values array".
        #[test]
        fn a_row_filter_keeps_the_served_plain_blocks_memo_values() {
            use datafusion::common::DFSchema;
            use datafusion::physical_expr::create_physical_expr;
            use datafusion::physical_expr::execution_props::ExecutionProps;
            use datafusion::prelude::{col, lit};

            let rows = 12;
            let value = |r: usize| {
                if r % 4 == 1 {
                    String::new()
                } else {
                    format!("value-{r}")
                }
            };
            let block = fixed_block(
                &[FieldType::Str],
                (0..rows)
                    .map(|r| vec![str_value(value(r).as_bytes())])
                    .collect(),
                0,
                rows - 1,
            );
            let cfg = cfg();
            let obj = encode(&block, &cfg);
            let declared = [DeclaredColumn::new(KEY, DeclaredType::Str)];
            let full = crate::logs_schema::logs_schema_with_declared(&declared);
            let projection = vec![FIRST_DECLARED_COL];
            let schema: SchemaRef = Arc::new(full.project(&projection).expect("project"));
            let literal = ScalarValue::Dictionary(
                Box::new(DataType::Int32),
                Box::new(ScalarValue::Utf8(Some(String::new()))),
            );
            let expr = create_physical_expr(
                &col(KEY).not_eq(lit(literal)),
                &DFSchema::try_from(full.as_ref().clone()).expect("df schema"),
                &ExecutionProps::new(),
                &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default(),
            )
            .expect("physical expression");
            let filters = RowFilters::new(vec![expr])
                .bind(&schema, None, Arc::clone(&schema))
                .expect("bind")
                .expect("a filter");

            let cache = Arc::new(DecodedColumnCache::new(1 << 30, None));
            let reader = RlogReader::new(&obj, &cfg).expect("open");
            for pass in ["admitting", "served"] {
                let mut scan = reader
                    .scan_blocks(&window(&block), &[], &ColumnSelection::all())
                    .expect("scan");
                scan.attach_decoded_cache(attach(&cache));
                let view = scan
                    .next_block_columnar(&obj)
                    .expect("columnar exit")
                    .expect("one block");
                let cid = str_column_id(&view).expect("a Str column");
                assert!(view.str_dict(cid).is_none(), "{pass}: a plain page");
                let pool = unbounded_pool();
                let shared = test_str_values(&pool);
                let before = fast_paths();
                let built = build_columnar_batches(
                    &view,
                    &schema,
                    &projection,
                    &declared,
                    &[],
                    full.fields().len(),
                    None,
                    &shared,
                    &Count::new(),
                )
                .expect("batches");
                assert_eq!(
                    fast_paths() - before,
                    1,
                    "{pass}: the plain memo fast path ran"
                );
                let dropped = Count::new();
                let filtered = filter_batches(&filters, built, &dropped).expect("filter");
                assert_eq!(dropped.value(), 3, "{pass}: the '' rows");
                assert_eq!(filtered.len(), 1);
                let column = filtered[0].column(0).as_dictionary::<Int32Type>();
                let kept: Vec<&str> = (0..column.len())
                    .map(|i| {
                        column
                            .values()
                            .as_string::<i32>()
                            .value(column.keys().value(i) as usize)
                    })
                    .collect();
                let want: Vec<String> = (0..rows).map(value).filter(|v| !v.is_empty()).collect();
                assert_eq!(kept, want, "{pass}");

                let memo = view
                    .str_values_memo(cid)
                    .and_then(|m| m.get())
                    .and_then(|m| m.as_any().downcast_ref::<StrMemo>())
                    .and_then(|m| m.array.clone())
                    .expect("a memo array");
                let held = lock_str_values(&shared)
                    .plain
                    .first()
                    .map(|v| Arc::clone(&v.array))
                    .expect("the cache holds the block's values");
                assert!(
                    Arc::ptr_eq(column.values(), &held),
                    "{pass}: the cache's own values array"
                );
                assert_eq!(
                    column.values().as_string::<i32>().values().as_ptr(),
                    memo.values().as_ptr(),
                    "{pass}: over the memo's buffer"
                );

                let own: usize = filtered
                    .iter()
                    .flat_map(|b| b.columns())
                    .map(|c| {
                        let values = c
                            .as_any_dictionary_opt()
                            .map_or(0, |d| d.values().get_array_memory_size());
                        c.get_array_memory_size() - values
                    })
                    .sum();
                let cached = lock_str_values(&shared).reserved();
                let stream = MemoryConsumer::new("stream").register(&pool);
                let (_, bytes) =
                    charge_columnar_batches(filtered, &shared, &stream).expect("charged");
                assert_eq!(
                    bytes, own,
                    "{pass}: the stream charges the batch's own arrays"
                );
                assert_eq!(
                    lock_str_values(&shared).reserved(),
                    cached,
                    "{pass}: the shared values stay charged once, by the cache"
                );
            }
        }

        /// A clock a test advances by hand.
        #[derive(Default)]
        struct TestClock(AtomicU64);

        impl Clock for TestClock {
            fn now_ns(&self) -> u64 {
                self.0.load(std::sync::atomic::Ordering::Relaxed)
            }
        }

        /// What a batch keeps after the scan is gone.
        #[derive(Clone, Copy, Debug)]
        enum Holder {
            /// The batches themselves, each holding a clone of the memo array.
            Batch,
            /// Only a `Utf8View` array cast from the batch's dictionary column,
            /// the cast `group_keys.rs` sends GROUP BY keys through.
            ViewCast,
        }

        /// ADR-3326, zero-copy values amendment, decision 5, the no-leak
        /// case and the moved
        /// `the_reservation_is_released_by_the_last_handle_not_by_eviction`'s
        /// Arrow case: on a plain and a dictionary page, a scan builds its
        /// batches over the memo and goes away, leaving `Holder`. A pressure
        /// pass then frees every other entry and counts nothing for the
        /// `Str` entry, twice; the entry, evicted by age, keeps its bytes
        /// reserved while the holder lives; and dropping the holder, the
        /// last one, releases them.
        ///
        /// Flipped: keeping the reservation in `DecodedEntry` (today's) fails
        /// "the holder keeps the evicted entry's bytes reserved", with the
        /// batch and with the view cast alike; dropping the memo's
        /// `held_outside` term from the pressure pass evicts the entry and
        /// fails "the Str entry stays".
        #[test]
        fn an_arrow_array_is_the_last_holder_of_an_evicted_entrys_reservation() {
            for plain in [true, false] {
                for holder in [Holder::Batch, Holder::ViewCast] {
                    let block = dense(plain, 12);
                    let cfg = cfg();
                    let obj = encode(&block, &cfg);
                    let clock = Arc::new(TestClock::default());
                    let budget = Arc::new(MemoryBudget::new(4 << 30));
                    let cache = Arc::new(DecodedColumnCache::with_clock(
                        1 << 30,
                        Some(Arc::clone(&budget)),
                        clock.clone(),
                    ));
                    let held: Vec<ArrayRef> = {
                        let reader = RlogReader::new(&obj, &cfg).expect("open");
                        let mut scan = reader
                            .scan_blocks(&window(&block), &[], &ColumnSelection::all())
                            .expect("scan");
                        scan.attach_decoded_cache(attach(&cache));
                        let view = scan
                            .next_block_columnar(&obj)
                            .expect("columnar exit")
                            .expect("one block");
                        let cid = str_column_id(&view).expect("a Str column");
                        assert_eq!(view.str_dict(cid).is_none(), plain, "page kind");
                        let pool = unbounded_pool();
                        let batches = str_batches(&view, &test_str_values(&pool), &Count::new());
                        let memo = view.str_values_memo(cid).expect("an entry holds it");
                        assert!(memo.get().is_some(), "the build filled the memo");
                        let columns = batches.iter().map(|b| Arc::clone(b.column(0)));
                        match holder {
                            Holder::Batch => columns.collect(),
                            Holder::ViewCast => columns
                                .map(|c| cast(&c, &DataType::Utf8View).expect("view cast"))
                                .collect(),
                        }
                    };
                    let case = format!("plain {plain}, {holder:?}");
                    let others = cache.resident_bytes();
                    let freed = cache.evict_for_pressure(u64::MAX, 0, ExhaustionCause::Accounted);
                    assert_eq!(cache.len(), 1, "{case}: the Str entry stays");
                    let str_bytes = cache.resident_bytes();
                    assert_eq!(freed, others - str_bytes, "{case}: every other entry frees");
                    assert_eq!(
                        cache.evict_for_pressure(u64::MAX, 0, ExhaustionCause::Accounted),
                        0,
                        "{case}: the pressure pass counts nothing the holder holds"
                    );
                    assert_eq!(budget.reserved(), str_bytes, "{case}");

                    clock
                        .0
                        .store(u64::MAX, std::sync::atomic::Ordering::Relaxed);
                    assert_eq!(cache.sweep_expired(), 1, "{case}: evicted by age");
                    assert!(cache.is_empty());
                    assert_eq!(
                        budget.reserved(),
                        str_bytes,
                        "{case}: the holder keeps the evicted entry's bytes reserved"
                    );
                    drop(held);
                    assert_eq!(budget.reserved(), 0, "{case}: the last holder released it");
                }
            }
        }

        /// ADR-3326, zero-copy values amendment, decisions 3 and 5, for the
        /// keys a dictionary block shares with its entry: a scan builds its
        /// batches on the key path and goes away, and what is left holds only
        /// the batches' keys arrays, not the values. A pressure pass frees
        /// every other entry and counts nothing for the `Str` entry; the
        /// entry, evicted by age, keeps its bytes reserved while the keys
        /// live; dropping them releases the bytes.
        ///
        /// Flipped: dropping the keys term from `StrMemo::held_outside`
        /// evicts the entry under pressure and fails "the Str entry stays";
        /// a keys buffer owner that does not hold the reservation cell fails
        /// "the keys keep the evicted entry's bytes reserved".
        #[test]
        fn a_batch_holding_only_the_shared_keys_keeps_the_entry_held() {
            let block = dense(false, 12);
            let cfg = cfg();
            let obj = encode(&block, &cfg);
            let clock = Arc::new(TestClock::default());
            let budget = Arc::new(MemoryBudget::new(4 << 30));
            let cache = Arc::new(DecodedColumnCache::with_clock(
                1 << 30,
                Some(Arc::clone(&budget)),
                clock.clone(),
            ));
            let held: Vec<Int32Array> = {
                let reader = RlogReader::new(&obj, &cfg).expect("open");
                let mut scan = reader
                    .scan_blocks(&window(&block), &[], &ColumnSelection::all())
                    .expect("scan");
                scan.attach_decoded_cache(attach(&cache));
                let view = scan
                    .next_block_columnar(&obj)
                    .expect("columnar exit")
                    .expect("one block");
                let cid = str_column_id(&view).expect("a Str column");
                let page = view.str_dict(cid).expect("a dictionary page");
                let cached_keys = page.block_keys().expect("every row present").as_ptr();
                let before = key_paths();
                let pool = unbounded_pool();
                let batches = str_batches(&view, &test_str_values(&pool), &Count::new());
                assert_eq!(key_paths() - before, 1, "the key path ran");
                batches
                    .iter()
                    .map(|b| {
                        let keys = b
                            .column(0)
                            .as_any()
                            .downcast_ref::<DictionaryArray<Int32Type>>()
                            .expect("a dictionary column")
                            .keys()
                            .clone();
                        assert_eq!(
                            keys.values().inner().as_ptr(),
                            cached_keys.cast::<u8>(),
                            "the batch's keys are the entry's own"
                        );
                        keys
                    })
                    .collect()
            };
            let others = cache.resident_bytes();
            let freed = cache.evict_for_pressure(u64::MAX, 0, ExhaustionCause::Accounted);
            assert_eq!(cache.len(), 1, "the Str entry stays");
            let str_bytes = cache.resident_bytes();
            assert_eq!(freed, others - str_bytes, "every other entry frees");
            assert_eq!(
                cache.evict_for_pressure(u64::MAX, 0, ExhaustionCause::Accounted),
                0,
                "the pressure pass counts nothing the keys hold"
            );
            assert_eq!(budget.reserved(), str_bytes);

            clock
                .0
                .store(u64::MAX, std::sync::atomic::Ordering::Relaxed);
            assert_eq!(cache.sweep_expired(), 1, "evicted by age");
            assert!(cache.is_empty());
            assert_eq!(
                budget.reserved(),
                str_bytes,
                "the keys keep the evicted entry's bytes reserved"
            );
            drop(held);
            assert_eq!(budget.reserved(), 0, "the last holder released it");
        }

        /// ADR-3326, zero-copy values amendment, decision 1: two scans read
        /// one block at once, the first admitting its entry and the second
        /// served from it, each through its own `StrValuesCache`. Both share
        /// the memo's buffers and neither builds anything; each charges the
        /// array's layout bytes. On a plain page each releases its charge
        /// once no batch of its own holds the array, whatever the other scan
        /// holds. A dictionary's base values also stay while the dictionary
        /// lives (`SharedStrValues::live`, unchanged), and the entry holds it,
        /// so on a dictionary page each releases its charge once neither a
        /// batch nor the dictionary is held.
        ///
        /// Flipped: storing the memo's own `ArrayRef` and handing every scan a
        /// clone of that `Arc` fails "one Arc per scan"; with that assertion
        /// set aside, `held` stays true for as long as the memo lives and
        /// "released once no batch of its own holds it" fails.
        #[test]
        fn str_values_releases_a_memo_arrays_charge_once_no_batch_holds_it() {
            for plain in [true, false] {
                let block = dense(plain, 12);
                let cfg = cfg();
                let obj = encode(&block, &cfg);
                let cache = Arc::new(DecodedColumnCache::new(1 << 30, None));
                let reader = RlogReader::new(&obj, &cfg).expect("open");
                let scan = || {
                    let mut scan = reader
                        .scan_blocks(&window(&block), &[], &ColumnSelection::all())
                        .expect("scan");
                    scan.attach_decoded_cache(attach(&cache));
                    scan
                };
                let (mut first, mut second) = (scan(), scan());
                let view_a = first
                    .next_block_columnar(&obj)
                    .expect("exit")
                    .expect("block");
                let view_b = second
                    .next_block_columnar(&obj)
                    .expect("exit")
                    .expect("block");
                assert!(view_a.served_columns().is_empty(), "the first admits");
                assert!(!view_b.served_columns().is_empty(), "the second is served");

                let pool_a = unbounded_pool();
                let pool_b = unbounded_pool();
                let shared_a = test_str_values(&pool_a);
                let shared_b = test_str_values(&pool_b);
                let batches_a = str_batches(&view_a, &shared_a, &Count::new());
                let batches_b = str_batches(&view_b, &shared_b, &Count::new());
                let values =
                    |b: &[RecordBatch]| Arc::clone(b[0].column(0).as_any_dictionary().values());
                let (va, vb) = (values(&batches_a), values(&batches_b));
                assert!(!Arc::ptr_eq(&va, &vb), "one Arc per scan");
                assert_eq!(
                    va.as_string::<i32>().values().as_ptr(),
                    vb.as_string::<i32>().values().as_ptr(),
                    "both share the memo's values buffer"
                );
                let layout = va.get_array_memory_size();
                drop((va, vb));
                for (shared, pool) in [(&shared_a, &pool_a), (&shared_b, &pool_b)] {
                    let cache = lock_str_values(shared);
                    assert_eq!(cache.built.value(), 0, "plain {plain}: nothing built");
                    assert_eq!(pool.reserved(), layout, "plain {plain}: charged its layout");
                }

                drop(batches_a);
                lock_str_values(&shared_a).retain_live();
                lock_str_values(&shared_b).retain_live();
                if plain {
                    assert_eq!(
                        pool_a.reserved(),
                        0,
                        "plain {plain}: released once no batch of its own holds it"
                    );
                } else {
                    assert_eq!(
                        pool_a.reserved(),
                        layout,
                        "the entry holds the dictionary, so its base values stay"
                    );
                }
                assert_eq!(
                    pool_b.reserved(),
                    layout,
                    "plain {plain}: the other still holds"
                );

                drop(batches_b);
                drop((first, second));
                drop(cache);
                lock_str_values(&shared_a).retain_live();
                lock_str_values(&shared_b).retain_live();
                assert_eq!(pool_a.reserved(), 0, "plain {plain}: released");
                assert_eq!(pool_b.reserved(), 0, "plain {plain}: and released");
            }
        }

        /// ADR-3326, zero-copy values amendment, decision 6: a memo build
        /// counts in `str_cells_validated` once per entry, on the call that
        /// builds it: the block's rows for a plain column, the dictionary's
        /// entries for a dictionary, on the admitting scan's first build, and
        /// 0 on its second build and on a scan the entry serves. When the
        /// admitting scan's block is narrowed, a plain column takes the loop
        /// and counts nothing for the memo, and the entry's first unnarrowed
        /// hit builds and counts it; a dictionary's memo does not depend on
        /// the rows, so the narrowed admitting call builds and counts it.
        ///
        /// Flipped: counting on every `memo_array` call instead of in the
        /// build closure fails "0 on a second build".
        #[test]
        fn str_cells_validated_counts_the_memo_build_once_per_entry() {
            const ROWS: usize = 12;
            for plain in [true, false] {
                let cells = if plain { ROWS as u64 } else { 3 };
                for narrowed_first in [false, true] {
                    let block = dense(plain, ROWS);
                    let narrowed = Predicate::TsRange {
                        min_ns: 10,
                        max_ns: (ROWS as i64 - 1) * 10,
                    };
                    let cfg = cfg();
                    let obj = encode(&block, &cfg);
                    let cache = Arc::new(DecodedColumnCache::new(1 << 30, None));
                    let reader = RlogReader::new(&obj, &cfg).expect("open");
                    let run = |pred: &Predicate| {
                        let mut scan = reader
                            .scan_blocks(pred, &[], &ColumnSelection::all())
                            .expect("scan");
                        scan.attach_decoded_cache(attach(&cache));
                        let view = scan
                            .next_block_columnar(&obj)
                            .expect("exit")
                            .expect("block");
                        let pool = unbounded_pool();
                        let shared = test_str_values(&pool);
                        [(); 2].map(|_| {
                            let counter = Count::new();
                            str_batches(&view, &shared, &counter);
                            counter.value() as u64
                        })
                    };
                    let case = format!("plain {plain}, narrowed first {narrowed_first}");
                    let mut built = false;
                    if narrowed_first {
                        let want = if plain { [0, 0] } else { [cells, 0] };
                        assert_eq!(run(&narrowed), want, "{case}: the narrowed admitting call");
                        built = !plain;
                    }
                    let want = if built { [0, 0] } else { [cells, 0] };
                    assert_eq!(
                        run(&window(&block)),
                        want,
                        "{case}: the building call counts, 0 on a second build"
                    );
                    assert_eq!(run(&window(&block)), [0, 0], "{case}: a later hit");
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod key_cells_tests {
    use super::*;
    use crate::logs_schema::logs_schema_with_declared;
    use datafusion::arrow::array::{Array, Int64Array};
    use datafusion::arrow::datatypes::{Field, Schema};
    use ravel_logseg::record::stream_attrs_bytes;
    use ravel_types::logstream::LogStreamId;

    fn kv(pairs: &[(&str, AttrValue)]) -> Vec<(String, AttrValue)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect()
    }

    fn rec(
        resource: &[(&str, AttrValue)],
        scope: &[(&str, AttrValue)],
        attrs: &[(&str, AttrValue)],
    ) -> LogRecord {
        LogRecord {
            stream_id: LogStreamId([7; 16]),
            stream_attrs: stream_attrs_bytes(&kv(resource), "scope", "1", &kv(scope)),
            ts_ns: 1,
            observed_ts_ns: 1,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: "b".into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: kv(attrs),
        }
    }

    /// A row-path batch projecting enough key columns to take the one-pass
    /// resolution builds every key column identical to the per-column
    /// `find_attr` build over the same merged views.
    ///
    /// The input covers: a key carried by both the resource and the scope
    /// (`dup`, resource first, so the first occurrence is the resource's 1), a
    /// record value overriding a resource value (`svc`), an absent key, a value
    /// of a different variant than declared (NULL), a `List` under a `Bytes`
    /// declaration (canonical bytes), and an `attrs['svc']` column sharing its
    /// key, and so its slot, with the declared `svc` column. Letting the last
    /// occurrence win instead makes the `dup` column read 2 on the first row and
    /// fails the comparison.
    #[test]
    fn one_pass_key_columns_match_per_column_find_attr() {
        let declared = vec![
            DeclaredColumn::new("dup", DeclaredType::I64),
            DeclaredColumn::new("svc", DeclaredType::Str),
            DeclaredColumn::new("n", DeclaredType::I64),
            DeclaredColumn::new("ok", DeclaredType::Bool),
            DeclaredColumn::new("blob", DeclaredType::Bytes),
        ];
        let records = vec![
            rec(
                &[
                    ("dup", AttrValue::I64(1)),
                    ("svc", AttrValue::Str("res".into())),
                ],
                &[("dup", AttrValue::I64(2))],
                &[
                    ("svc", AttrValue::Str("rec".into())),
                    ("n", AttrValue::I64(5)),
                    ("ok", AttrValue::Bool(true)),
                    (
                        "blob",
                        AttrValue::List(vec![AttrValue::I64(1), AttrValue::Str("x".into())]),
                    ),
                ],
            ),
            rec(
                &[("svc", AttrValue::Str("res".into()))],
                &[],
                &[
                    ("n", AttrValue::Str("not an int".into())),
                    ("blob", AttrValue::Bytes(vec![1, 2])),
                ],
            ),
            rec(&[], &[("dup", AttrValue::I64(3))], &[]),
        ];
        let full = logs_schema_with_declared(&declared);
        let full_len = full.fields().len();
        let attr_keys = vec!["svc".to_string()];
        let mut projection: Vec<usize> =
            (FIRST_DECLARED_COL..FIRST_DECLARED_COL + declared.len()).collect();
        projection.push(full_len);
        let mut fields: Vec<Field> = (FIRST_DECLARED_COL..full_len)
            .map(|i| full.field(i).clone())
            .collect();
        fields.push(Field::new("svc", DataType::Utf8, true));
        let schema = Arc::new(Schema::new(fields));

        let merged: Vec<Vec<(String, AttrValue)>> = records
            .iter()
            .map(|r| merged_attrs(r).expect("merge"))
            .collect();
        assert!(
            KeyCells::resolve(&projection, &declared, &attr_keys, full_len, &merged).is_some(),
            "six key columns take the one-pass resolution"
        );
        let batch = build_batch(
            &records,
            schema,
            &projection,
            &declared,
            &attr_keys,
            full_len,
            None,
        )
        .expect("build");

        for (pos, dc) in declared.iter().enumerate() {
            let want = declared_column_array(dc, &merged);
            assert_eq!(
                batch.column(pos).to_data(),
                want.to_data(),
                "declared column {}",
                dc.key
            );
        }
        let want = attr_key_column_array("svc", &merged);
        assert_eq!(
            batch.column(declared.len()).to_data(),
            want.to_data(),
            "attrs['svc'] column"
        );
        let dup = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("dup is I64");
        assert_eq!(dup.value(0), 1, "the resource's dup precedes the scope's");
        assert_eq!(
            dup.value(2),
            3,
            "the scope's dup when the resource has none"
        );
    }

    /// Below the threshold the batch keeps the per-column search, and the
    /// count is of key columns, not of fixed ones.
    #[test]
    fn one_pass_resolution_starts_at_the_threshold() {
        let declared: Vec<DeclaredColumn> = (0..ONE_PASS_MIN_KEY_COLUMNS)
            .map(|i| DeclaredColumn::new(format!("k{i}"), DeclaredType::I64))
            .collect();
        let full_len = FIRST_DECLARED_COL + declared.len();
        let merged = vec![kv(&[("k0", AttrValue::I64(1))])];
        let mut below: Vec<usize> = (0..FIRST_DECLARED_COL).collect();
        below.extend(FIRST_DECLARED_COL..full_len - 1);
        assert!(KeyCells::resolve(&below, &declared, &[], full_len, &merged).is_none());
        let at: Vec<usize> = (FIRST_DECLARED_COL..full_len).collect();
        let keys = KeyCells::resolve(&at, &declared, &[], full_len, &merged).expect("at threshold");
        assert_eq!(
            keys.column(FIRST_DECLARED_COL),
            Some(&[Some(&AttrValue::I64(1))][..])
        );
        assert_eq!(keys.column(LOG_COL_TS), None, "a fixed column has no slot");
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod row_path_tests {
    use super::*;
    use crate::late_materialization::RowRef;
    use crate::logs_schema::logs_schema_with_declared;
    use crate::rlog_attrs::retain_unerased;
    use datafusion::arrow::array::{
        Array, BinaryArray, Int64Array, MapArray, StringArray, UInt64Array,
    };
    use datafusion::arrow::compute::cast;
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};
    use proptest::prelude::*;
    use ravel_logseg::record::stream_attrs_bytes;
    use ravel_logseg::{
        ColumnSelection, ObjectIdentity, Predicate, RlogConfig, RlogReader, RlogWriter,
        records_rebuilt_on_this_thread,
    };
    use ravel_query::erasure::retain_log_records;
    use ravel_types::logstream::LogStreamId;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const KEYS: [&str; 6] = ["k0", "k1", "k2", "k3", "shared", "user"];

    fn declared() -> Vec<DeclaredColumn> {
        vec![
            DeclaredColumn::new("k0", DeclaredType::Str),
            DeclaredColumn::new("k1", DeclaredType::I64),
            DeclaredColumn::new("k2", DeclaredType::Bool),
            DeclaredColumn::new("k3", DeclaredType::Bytes),
            DeclaredColumn::new("shared", DeclaredType::Str),
            DeclaredColumn::new("user", DeclaredType::Str),
        ]
    }

    fn attr_keys() -> Vec<String> {
        KEYS.iter()
            .map(|k| (*k).to_string())
            .chain(std::iter::once("absent".to_string()))
            .collect()
    }

    /// The scan's extended schema: the full schema with `declared`, then one
    /// `Utf8` field per `attr_keys` entry.
    fn extended_schema(declared: &[DeclaredColumn], attr_keys: &[String]) -> (Schema, usize) {
        let full = logs_schema_with_declared(declared);
        let full_len = full.fields().len();
        let mut fields: Vec<Field> = full.fields().iter().map(|f| f.as_ref().clone()).collect();
        for key in attr_keys {
            fields.push(Field::new(attr_key_field_name(key), DataType::Utf8, true));
        }
        (Schema::new(fields), full_len)
    }

    struct Stream {
        resource: Vec<(String, AttrValue)>,
        scope: Vec<(String, AttrValue)>,
    }

    fn record(n: usize, stream: &Stream, ts: i64, attrs: Vec<(String, AttrValue)>) -> LogRecord {
        let mut id = [0u8; 16];
        id[0] = n as u8;
        LogRecord {
            stream_id: LogStreamId(id),
            stream_attrs: stream_attrs_bytes(&stream.resource, "scope", "1", &stream.scope),
            ts_ns: ts,
            observed_ts_ns: ts + 1,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: format!("b{ts}"),
            trace_id: Some([ts as u8; 16]),
            span_id: None,
            flags: 1,
            attrs,
        }
    }

    fn write(records: &[LogRecord], cfg: &RlogConfig) -> Vec<u8> {
        let mut w = RlogWriter::new(
            *cfg,
            ObjectIdentity {
                tenant_hash: [0; 16],
                shard: 0,
                writer_id: [0; 16],
                writer_epoch: 0,
                writer_seq: 0,
            },
        );
        for r in records {
            w.push(r.clone()).expect("push");
        }
        w.finish().expect("finish")
    }

    fn scan<'o>(reader: &RlogReader<'o>) -> ravel_logseg::BlockScan {
        reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan")
    }

    fn shape<'s>(
        schema: &'s SchemaRef,
        projection: &'s [usize],
        declared: &'s [DeclaredColumn],
        attr_keys: &'s [String],
        full_len: usize,
        erasure: &'s [ErasurePredicate],
    ) -> RowBatchShape<'s> {
        RowBatchShape {
            schema,
            projection,
            declared,
            attr_keys,
            full_len,
            erasure,
            key: "test.rlog",
            attrs_built: Box::leak(Box::new(Count::new())),
        }
    }

    fn unbounded() -> MemoryReservation {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        MemoryConsumer::new("row path").register(&pool)
    }

    fn str_attrs(pairs: &[(&str, &str)]) -> Vec<(String, AttrValue)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), AttrValue::Str((*v).to_string())))
            .collect()
    }

    /// One block over `records`: the row path's batch over all of it, read
    /// through `selection`, and the record-based build over the same rows'
    /// records read through the same selection.
    fn both_builds(
        records: &[LogRecord],
        max_dynamic_columns: usize,
        selection: &ColumnSelection,
        shape: &RowBatchShape<'_>,
        row_refs: Option<RowRefRange>,
    ) -> (RecordBatch, RecordBatch, bool) {
        let cfg = RlogConfig {
            block_target_records: 64,
            max_dynamic_columns,
            ..RlogConfig::default()
        };
        let obj = write(records, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let open = || {
            reader
                .scan_blocks(&Predicate::And(Vec::new()), &[], selection)
                .expect("scan")
        };
        let block = open()
            .next_row_block(&obj)
            .expect("row exit")
            .expect("block");
        assert_eq!(block.len(), records.len(), "one block");
        let got = build_row_batch(
            &block,
            0,
            block.len(),
            &mut StreamAttrsCache::new(),
            shape,
            &unbounded(),
            row_refs,
        )
        .expect("row batch");
        let mut recs = open()
            .next_block(&obj)
            .expect("record exit")
            .expect("block");
        retain_log_records(&mut recs, shape.erasure);
        retain_unerased(&mut recs, shape.erasure).expect("erasure");
        let want = build_batch(
            &recs,
            Arc::clone(shape.schema),
            shape.projection,
            shape.declared,
            shape.attr_keys,
            shape.full_len,
            row_refs,
        )
        .expect("record batch");
        (got, want, block.view().has_attrs_raw_page())
    }

    /// Column `col` of `batch` as text, a dictionary or plain string column.
    fn texts(batch: &RecordBatch, col: usize) -> Vec<Option<String>> {
        let array = cast(batch.column(col), &DataType::Utf8).expect("cast");
        let strings = array.as_any().downcast_ref::<StringArray>().expect("utf8");
        (0..strings.len())
            .map(|i| strings.is_valid(i).then(|| strings.value(i).to_string()))
            .collect()
    }

    /// Each row's `attrs` map entries, in order.
    fn map_rows(batch: &RecordBatch, col: usize) -> Vec<Vec<(String, String)>> {
        let map = batch
            .column(col)
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("attrs map");
        (0..map.len())
            .map(|r| {
                let entries = map.value(r);
                let keys = entries
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("keys");
                let values = entries
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("values");
                (0..keys.len())
                    .map(|i| (keys.value(i).to_string(), values.value(i).to_string()))
                    .collect()
            })
            .collect()
    }

    /// The projection of the explicit row-path cases: `attrs`, the declared
    /// `k0`, `k1`, `k3` and `shared` columns, and `attrs['shared']`.
    struct Explicit {
        declared: Vec<DeclaredColumn>,
        attr_keys: Vec<String>,
        schema: SchemaRef,
        projection: Vec<usize>,
        full_len: usize,
    }

    /// Output column positions in [`Explicit`]'s projection.
    const X_ATTRS: usize = 0;
    const X_K0: usize = 1;
    const X_K1: usize = 2;
    const X_K3: usize = 3;
    const X_SHARED: usize = 4;
    const X_ATTR_SHARED: usize = 5;

    fn explicit() -> Explicit {
        let declared = declared();
        let attr_keys = vec!["shared".to_string()];
        let (extended, full_len) = extended_schema(&declared, &attr_keys);
        let projection = vec![
            LOG_COL_ATTRS,
            FIRST_DECLARED_COL,
            FIRST_DECLARED_COL + 1,
            FIRST_DECLARED_COL + 3,
            FIRST_DECLARED_COL + 4,
            full_len,
        ];
        let schema = Arc::new(extended.project(&projection).expect("project"));
        Explicit {
            declared,
            attr_keys,
            schema,
            projection,
            full_len,
        }
    }

    impl Explicit {
        fn shape<'s>(&'s self, erasure: &'s [ErasurePredicate]) -> RowBatchShape<'s> {
            shape(
                &self.schema,
                &self.projection,
                &self.declared,
                &self.attr_keys,
                self.full_len,
                erasure,
            )
        }
    }

    /// A row-path batch over a block of N rows, projecting the `attrs` map,
    /// every declared column and every `attrs['k']` column under a pending
    /// erasure, rebuilds no `LogRecord`; the record exit over the same block
    /// rebuilds exactly N, so the counter is live on this thread.
    #[test]
    fn row_path_builds_the_attrs_map_without_a_log_record_per_row() {
        const N: usize = 12;
        let cfg = RlogConfig {
            block_target_records: 64,
            max_dynamic_columns: 2,
            ..RlogConfig::default()
        };
        let stream = Stream {
            resource: vec![("shared".into(), AttrValue::Str("res".into()))],
            scope: vec![("user".into(), AttrValue::Str("u0".into()))],
        };
        let records: Vec<LogRecord> = (0..N)
            .map(|i| {
                let attrs = KEYS
                    .iter()
                    .map(|k| ((*k).to_string(), AttrValue::Str(format!("{k}-{i}"))))
                    .collect();
                record(0, &stream, i as i64 + 1, attrs)
            })
            .collect();
        let obj = write(&records, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let declared = declared();
        let attr_keys = attr_keys();
        let (schema, full_len) = extended_schema(&declared, &attr_keys);
        let projection: Vec<usize> = (0..schema.fields().len()).collect();
        let schema = Arc::new(schema);
        let erasure = vec![ErasurePredicate::new(
            vec![("k0".into(), "k0-3".into())],
            0,
            0,
        )];
        let shape = shape(
            &schema,
            &projection,
            &declared,
            &attr_keys,
            full_len,
            &erasure,
        );

        let mut rows = scan(&reader);
        let before = records_rebuilt_on_this_thread();
        let block = rows.next_row_block(&obj).expect("row exit").expect("block");
        assert!(block.view().has_attrs_raw_page(), "the block overflows");
        let batch = build_row_batch(
            &block,
            0,
            block.len(),
            &mut StreamAttrsCache::new(),
            &shape,
            &unbounded(),
            None,
        )
        .expect("row batch");
        assert_eq!(
            records_rebuilt_on_this_thread() - before,
            0,
            "the row path rebuilds no record"
        );
        assert_eq!(batch.num_rows(), N - 1, "one row erased");
        let attrs = batch
            .column(LOG_COL_ATTRS)
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("attrs map");
        assert_eq!(
            attrs.value(0).len(),
            KEYS.len(),
            "resource shared and scope user, each overwritten in place by the record, plus its four other keys"
        );

        let mut records_exit = scan(&reader);
        let before = records_rebuilt_on_this_thread();
        let rebuilt = records_exit
            .next_block(&obj)
            .expect("record exit")
            .expect("block");
        assert_eq!(rebuilt.len(), N);
        assert_eq!(records_rebuilt_on_this_thread() - before, N as u64);
    }

    fn assert_same_columns(got: &RecordBatch, want: &RecordBatch) {
        assert_eq!(got.num_rows(), want.num_rows());
        for (n, field) in got.schema().fields().iter().enumerate() {
            assert_eq!(
                got.column(n).to_data(),
                want.column(n).to_data(),
                "column {}",
                field.name()
            );
        }
    }

    fn some(values: &[&str]) -> Vec<Option<String>> {
        values.iter().map(|v| Some((*v).to_string())).collect()
    }

    fn pairs(values: &[(&str, &str)]) -> Vec<(String, String)> {
        values
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    /// A row carrying `k0` twice, the first occurrence in its FIELD_DIR
    /// column and the second spilled into `attrs_raw`, reads the `attrs_raw`
    /// value: record entries merge in FIELD_DIR order and then `attrs_raw`
    /// order, the later overwriting the earlier in place.
    #[test]
    fn a_key_in_a_field_dir_column_and_in_attrs_raw_reads_the_attrs_raw_value() {
        let stream = Stream {
            resource: Vec::new(),
            scope: Vec::new(),
        };
        let records = vec![
            record(0, &stream, 1, str_attrs(&[("k0", "col"), ("k0", "raw")])),
            record(0, &stream, 2, str_attrs(&[("k0", "only")])),
        ];
        let x = explicit();
        let (got, want, attrs_raw) =
            both_builds(&records, 8, &ColumnSelection::all(), &x.shape(&[]), None);
        assert!(attrs_raw, "the duplicate spilled into attrs_raw");
        assert_eq!(texts(&got, X_K0), some(&["raw", "only"]));
        assert_eq!(
            map_rows(&got, X_ATTRS),
            vec![pairs(&[("k0", "raw")]), pairs(&[("k0", "only")])]
        );
        assert_same_columns(&got, &want);
    }

    /// A record attribute overwrites its resource's value in place, ahead of
    /// the scope's value for the same key, from a FIELD_DIR column or from
    /// `attrs_raw`; a row without one reads the resource's value.
    #[test]
    fn a_record_value_overrides_the_resource_value() {
        // The stream's resource entries are stored in key order.
        let stream = Stream {
            resource: str_attrs(&[("k0", "r0"), ("shared", "res")]),
            scope: str_attrs(&[("shared", "scope")]),
        };
        let records = vec![
            record(0, &stream, 1, str_attrs(&[("shared", "rec")])),
            record(0, &stream, 2, Vec::new()),
            record(
                0,
                &stream,
                3,
                str_attrs(&[("shared", "rec-col"), ("shared", "rec-raw")]),
            ),
        ];
        let x = explicit();
        let (got, want, attrs_raw) =
            both_builds(&records, 8, &ColumnSelection::all(), &x.shape(&[]), None);
        assert!(attrs_raw, "row 2's second value spilled into attrs_raw");
        assert_eq!(texts(&got, X_SHARED), some(&["rec", "res", "rec-raw"]));
        assert_eq!(texts(&got, X_ATTR_SHARED), some(&["rec", "res", "rec-raw"]));
        assert_eq!(texts(&got, X_K0), some(&["r0", "r0", "r0"]));
        assert_eq!(
            map_rows(&got, X_ATTRS),
            vec![
                pairs(&[("k0", "r0"), ("shared", "rec"), ("shared", "scope")]),
                pairs(&[("k0", "r0"), ("shared", "res"), ("shared", "scope")]),
                pairs(&[("k0", "r0"), ("shared", "rec-raw"), ("shared", "scope")]),
            ]
        );
        assert_same_columns(&got, &want);
    }

    /// A value of another variant under a declared column reads null, except
    /// a `List` or `Map` under a `Bytes` declaration, which reads as its
    /// canonical bytes, whether a FIELD_DIR `Bytes` column stores it (row 0)
    /// or `attrs_raw` carries it as a nested value (row 2, whose second `k3`
    /// the writer spills there and the merge lets win); the `attrs` map still
    /// carries every value.
    #[test]
    fn a_wrong_variant_under_a_declared_column() {
        let list = AttrValue::List(vec![AttrValue::I64(1), AttrValue::Str("x".into())]);
        let plain = Stream {
            resource: Vec::new(),
            scope: Vec::new(),
        };
        let records = vec![
            record(
                0,
                &plain,
                1,
                vec![
                    ("k0".into(), AttrValue::I64(5)),
                    ("k1".into(), AttrValue::Str("not an int".into())),
                    ("k3".into(), list.clone()),
                ],
            ),
            record(
                0,
                &plain,
                2,
                vec![
                    ("k0".into(), AttrValue::Str("s".into())),
                    ("k1".into(), AttrValue::I64(7)),
                    ("k3".into(), AttrValue::Bytes(vec![1, 2])),
                ],
            ),
            record(
                0,
                &plain,
                3,
                vec![
                    ("k3".into(), AttrValue::List(vec![AttrValue::I64(9)])),
                    ("k3".into(), list.clone()),
                ],
            ),
        ];
        let x = explicit();
        let (got, want, has_attrs_raw) =
            both_builds(&records, 8, &ColumnSelection::all(), &x.shape(&[]), None);
        assert!(has_attrs_raw);
        assert_eq!(texts(&got, X_K0), vec![None, Some("s".to_string()), None]);
        let k1 = got
            .column(X_K1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("k1 is I64");
        assert_eq!(k1.iter().collect::<Vec<_>>(), vec![None, Some(7), None]);
        let k3 = got
            .column(X_K3)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("k3 is Bytes");
        let canonical = canonical_value_bytes(&list);
        assert_eq!(
            k3.iter().collect::<Vec<_>>(),
            vec![
                Some(canonical.as_slice()),
                Some(&[1u8, 2][..]),
                Some(canonical.as_slice()),
            ]
        );
        assert_eq!(
            map_rows(&got, X_ATTRS)
                .iter()
                .map(Vec::len)
                .collect::<Vec<_>>(),
            vec![3, 3, 1]
        );
        assert_same_columns(&got, &want);
    }

    /// Under a selection that decodes `k0` alone, the record's undecoded
    /// `shared` and `k1` columns read as absent: `shared` reads its
    /// resource's value and `k1` null, as the record-based build over the
    /// same selection reads them.
    #[test]
    fn undecoded_attribute_columns_read_as_absent_under_a_projected_selection() {
        let stream = Stream {
            resource: str_attrs(&[("shared", "res")]),
            scope: Vec::new(),
        };
        let records = vec![
            record(
                0,
                &stream,
                1,
                vec![
                    ("k0".into(), AttrValue::Str("a".into())),
                    ("shared".into(), AttrValue::Str("rec0".into())),
                    ("k1".into(), AttrValue::I64(3)),
                ],
            ),
            record(0, &stream, 2, str_attrs(&[("k0", "b"), ("shared", "rec1")])),
        ];
        let x = explicit();
        let projection = x.projection[X_K0..].to_vec();
        let (extended, _) = extended_schema(&x.declared, &x.attr_keys);
        let schema = Arc::new(extended.project(&projection).expect("project"));
        let shape = shape(
            &schema,
            &projection,
            &x.declared,
            &x.attr_keys,
            x.full_len,
            &[],
        );
        let selection = ColumnSelection::fixed_only().with_attr("k0");
        assert!(!selection.is_all(), "a projected selection");
        let (got, want, attrs_raw) = both_builds(&records, 8, &selection, &shape, None);
        assert!(!attrs_raw, "every attribute has its own column");
        let col = |x_col: usize| x_col - X_K0;
        assert_eq!(texts(&got, col(X_K0)), some(&["a", "b"]));
        assert_eq!(texts(&got, col(X_K1)), vec![None, None]);
        assert_eq!(texts(&got, col(X_SHARED)), some(&["res", "res"]));
        assert_eq!(texts(&got, col(X_ATTR_SHARED)), some(&["res", "res"]));
        assert_same_columns(&got, &want);
    }

    /// The row-ref column of a row-path batch numbers the rows kept after
    /// erasure from the range's first row; a chunk whose every row is
    /// erased builds an empty batch.
    #[test]
    fn row_refs_number_the_rows_kept_after_erasure() {
        let stream = Stream {
            resource: Vec::new(),
            scope: Vec::new(),
        };
        let records: Vec<LogRecord> = ["u1", "u2", "u1", "u2", "u3"]
            .iter()
            .enumerate()
            .map(|(i, u)| record(0, &stream, i as i64 + 1, str_attrs(&[("user", u)])))
            .collect();
        let declared = declared();
        let full = logs_schema_with_declared(&declared);
        let schema = Arc::new(Schema::new(vec![
            full.field(LOG_COL_TS).clone(),
            Field::new("__ravel_row_ref", DataType::UInt64, false),
        ]));
        let projection = vec![LOG_COL_TS];
        let erasure = vec![ErasurePredicate::windowless(vec![(
            "user".into(),
            "u1".into(),
        )])];
        let attr_keys: Vec<String> = Vec::new();
        let shape = shape(
            &schema,
            &projection,
            &declared,
            &attr_keys,
            full.fields().len(),
            &erasure,
        );
        let range = RowRefRange {
            segment: 3,
            block: 2,
            first_row: 10,
        };
        let refs = |batch: &RecordBatch| -> Vec<(usize, usize, usize)> {
            let packed = batch
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("row refs");
            packed
                .values()
                .iter()
                .map(|&p| {
                    let r = RowRef::unpack(p);
                    (r.segment, r.block, r.row)
                })
                .collect()
        };
        let (got, want, _) = both_builds(&records, 8, &ColumnSelection::all(), &shape, Some(range));
        assert_eq!(refs(&got), vec![(3, 2, 10), (3, 2, 11), (3, 2, 12)]);
        assert_same_columns(&got, &want);

        let cfg = RlogConfig {
            block_target_records: 64,
            max_dynamic_columns: 8,
            ..RlogConfig::default()
        };
        let obj = write(&records, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let block = scan(&reader)
            .next_row_block(&obj)
            .expect("row exit")
            .expect("block");
        let erased = build_row_batch(
            &block,
            2,
            3,
            &mut StreamAttrsCache::new(),
            &shape,
            &unbounded(),
            Some(range),
        )
        .expect("row batch");
        assert_eq!(erased.num_rows(), 0, "the chunk's one row is erased");
        assert!(refs(&erased).is_empty());
    }

    /// A pool that admits every request and records the most it held at once.
    #[derive(Debug, Default)]
    struct PeakPool {
        now: AtomicUsize,
        peak: AtomicUsize,
    }

    impl std::fmt::Display for PeakPool {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PeakPool")
        }
    }

    impl MemoryPool for PeakPool {
        fn name(&self) -> &str {
            "PeakPool"
        }

        fn grow(&self, _: &MemoryReservation, additional: usize) {
            let now = self.now.fetch_add(additional, Ordering::SeqCst) + additional;
            self.peak.fetch_max(now, Ordering::SeqCst);
        }

        fn shrink(&self, _: &MemoryReservation, shrink: usize) {
            self.now.fetch_sub(shrink, Ordering::SeqCst);
        }

        fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DFResult<()> {
            self.grow(reservation, additional);
            Ok(())
        }

        fn reserved(&self) -> usize {
            self.now.load(Ordering::SeqCst)
        }
    }

    /// The most `build_row_batch` held over `N` rows whose one attribute, a
    /// `len`-byte string, overflows into `attrs_raw`, and what it still held
    /// once the batch was built, with the stream cache's charge.
    fn overflow_charge(len: usize) -> (usize, usize, usize) {
        const N: usize = 32;
        let stream = Stream {
            resource: str_attrs(&[("shared", "res")]),
            scope: Vec::new(),
        };
        let records: Vec<LogRecord> = (0..N)
            .map(|i| {
                let value = format!("{i:0len$}");
                record(
                    0,
                    &stream,
                    i as i64 + 1,
                    vec![("k0".into(), AttrValue::Str(value))],
                )
            })
            .collect();
        let cfg = RlogConfig {
            block_target_records: 64,
            max_dynamic_columns: 0,
            ..RlogConfig::default()
        };
        let obj = write(&records, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let block = scan(&reader)
            .next_row_block(&obj)
            .expect("row exit")
            .expect("block");
        assert_eq!(block.len(), N);
        assert!(block.view().has_attrs_raw_page());
        let x = explicit();
        let pool = Arc::new(PeakPool::default());
        let reservation =
            MemoryConsumer::new("row path").register(&(Arc::clone(&pool) as Arc<dyn MemoryPool>));
        let mut streams = StreamAttrsCache::new();
        let batch = build_row_batch(
            &block,
            0,
            N,
            &mut streams,
            &x.shape(&[]),
            &reservation,
            None,
        )
        .expect("row batch");
        assert_eq!(batch.num_rows(), N);
        assert_eq!(
            reservation.size(),
            streams.charged(),
            "the chunk's charge is released once the batch is built"
        );
        (pool.peak.load(Ordering::SeqCst), reservation.size(), N)
    }

    /// The row path charges each decoded `attrs_raw` value's bytes: two
    /// builds that differ only in their overflow values' lengths peak apart
    /// by exactly the extra bytes, and the peak covers the overflow payload.
    #[test]
    fn the_row_path_charges_its_decoded_attrs_raw_bytes() {
        const SHORT: usize = 8;
        const LONG: usize = 8 + 4096;
        let (short_peak, short_held, rows) = overflow_charge(SHORT);
        let (long_peak, long_held, _) = overflow_charge(LONG);
        assert!(short_held > 0, "the stream's attributes stay charged");
        assert_eq!(short_held, long_held, "the same stream attributes");
        assert_eq!(long_peak - short_peak, rows * (LONG - SHORT));
        assert!(long_peak >= short_held + rows * LONG);
    }

    fn value() -> BoxedStrategy<AttrValue> {
        prop_oneof![
            3 => prop::sample::select(vec!["a", "b", "res", "scope"])
                .prop_map(|s| AttrValue::Str(s.into())),
            1 => (-2i64..3).prop_map(AttrValue::I64),
            1 => prop::sample::select(vec![0.5f64, -0.0, f64::NAN]).prop_map(AttrValue::F64),
            1 => any::<bool>().prop_map(AttrValue::Bool),
            1 => prop::collection::vec(any::<u8>(), 0..3).prop_map(AttrValue::Bytes),
            1 => Just(AttrValue::List(vec![AttrValue::I64(1), AttrValue::Str("x".into())])),
            1 => Just(AttrValue::Map(vec![("m".into(), AttrValue::Bool(true))])),
        ]
        .boxed()
    }

    type Attrs = Vec<(String, AttrValue)>;
    type Matchers = Vec<(String, String)>;

    fn entries(max: usize) -> BoxedStrategy<Attrs> {
        prop::collection::vec((prop::sample::select(KEYS.to_vec()), value()), 0..max)
            .prop_map(|v| v.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
            .boxed()
    }

    #[derive(Debug, Clone)]
    struct Case {
        max_dynamic_columns: usize,
        block_target_records: usize,
        /// Per stream: resource and scope entries. Stream 0 always carries
        /// `shared` in both, resource first.
        streams: Vec<(Attrs, Attrs)>,
        records: Vec<(usize, i64, Attrs)>,
        /// Per predicate: its matchers and its window as `(start, length)`.
        erasure: Vec<(Matchers, Option<(i64, i64)>)>,
        mask: Vec<bool>,
        chunk: usize,
    }

    fn case() -> impl Strategy<Value = Case> {
        let (schema, _) = extended_schema(&declared(), &attr_keys());
        let width = schema.fields().len();
        let matcher = (
            prop::sample::select(KEYS.to_vec()),
            prop::sample::select(vec!["a", "b", "res", "scope"]),
        )
            .prop_map(|(k, v)| (k.to_string(), v.to_string()));
        (
            0usize..5,
            1usize..8,
            prop::collection::vec((entries(4), entries(3)), 1..4),
            prop::collection::vec((0usize..3, 1i64..40, entries(6)), 1..24),
            prop::collection::vec(
                (
                    prop::collection::vec(matcher, 1..3),
                    prop::option::of((1i64..40, 1i64..40)),
                ),
                0..3,
            ),
            prop::collection::vec(any::<bool>(), width),
            1usize..6,
        )
            .prop_map(
                |(
                    max_dynamic_columns,
                    block_target_records,
                    mut streams,
                    records,
                    erasure,
                    mask,
                    chunk,
                )| {
                    if let Some((resource, scope)) = streams.first_mut() {
                        resource.push(("shared".into(), AttrValue::Str("res".into())));
                        scope.push(("shared".into(), AttrValue::Str("scope".into())));
                    }
                    Case {
                        max_dynamic_columns,
                        block_target_records,
                        streams,
                        records,
                        erasure,
                        mask,
                        chunk,
                    }
                },
            )
    }

    /// What one [`check_case`] run exercised, for the generator-reach test.
    #[derive(Default)]
    struct Reached {
        attrs_raw: bool,
        erased: bool,
        kept: bool,
    }

    /// Every batch [`build_row_batch`] builds over `case`'s blocks equals the
    /// batch [`build_batch`] builds over the same rows' records after the
    /// fetcher's record-level erasure filter and [`retain_unerased`].
    fn check_case(case: &Case) -> Result<Reached, TestCaseError> {
        let cfg = RlogConfig {
            block_target_records: case.block_target_records,
            max_dynamic_columns: case.max_dynamic_columns,
            ..RlogConfig::default()
        };
        let streams: Vec<Stream> = case
            .streams
            .iter()
            .map(|(resource, scope)| Stream {
                resource: resource.clone(),
                scope: scope.clone(),
            })
            .collect();
        let records: Vec<LogRecord> = case
            .records
            .iter()
            .map(|(s, ts, attrs)| {
                let n = s % streams.len();
                record(n, &streams[n], *ts, attrs.clone())
            })
            .collect();
        let erasure: Vec<ErasurePredicate> = case
            .erasure
            .iter()
            .map(|(m, w)| {
                let (lo, hi) = w.map_or((0, 0), |(lo, len)| (lo, lo + len));
                ErasurePredicate::new(m.clone(), lo, hi)
            })
            .collect();
        let declared = declared();
        let attr_keys = attr_keys();
        let (extended, full_len) = extended_schema(&declared, &attr_keys);
        let projection: Vec<usize> = (0..extended.fields().len())
            .filter(|&i| case.mask.get(i).copied().unwrap_or(false))
            .collect();
        let schema = Arc::new(extended.project(&projection).expect("project"));
        let shape = shape(
            &schema,
            &projection,
            &declared,
            &attr_keys,
            full_len,
            &erasure,
        );

        let obj = write(&records, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let mut rows = scan(&reader);
        let mut records_exit = scan(&reader);
        let mut reached = Reached::default();
        loop {
            let block = rows.next_row_block(&obj).expect("row exit");
            let recs = records_exit.next_block(&obj).expect("record exit");
            let (Some(block), Some(recs)) = (block, recs) else {
                break;
            };
            prop_assert_eq!(block.len(), recs.len());
            reached.attrs_raw |= block.view().has_attrs_raw_page();
            let mut streams = StreamAttrsCache::new();
            let reservation = unbounded();
            let mut start = 0;
            while start < block.len() {
                let end = (start + case.chunk).min(block.len());
                let got =
                    build_row_batch(&block, start, end, &mut streams, &shape, &reservation, None)
                        .expect("row batch");
                prop_assert_eq!(
                    reservation.size(),
                    streams.charged(),
                    "a chunk's charge is released when its batch is built"
                );
                let mut want_recs = recs[start..end].to_vec();
                retain_log_records(&mut want_recs, &erasure);
                retain_unerased(&mut want_recs, &erasure).expect("erasure");
                reached.erased |= want_recs.len() < end - start;
                reached.kept |= !want_recs.is_empty();
                let want = build_batch(
                    &want_recs,
                    Arc::clone(&schema),
                    &projection,
                    &declared,
                    &attr_keys,
                    full_len,
                    None,
                )
                .expect("record batch");
                prop_assert_eq!(got.num_rows(), want.num_rows());
                for (n, field) in schema.fields().iter().enumerate() {
                    prop_assert_eq!(
                        got.column(n).to_data(),
                        want.column(n).to_data(),
                        "column {}",
                        field.name()
                    );
                }
                start = end;
            }
        }
        Ok(reached)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// ADR-2773 decision 4: the row path's columns, built from the decoded
        /// block, equal the record-based build over generated blocks with
        /// `attrs_raw` overflow, resource and scope overlays sharing a key,
        /// record overrides, wrong-variant values under declared columns,
        /// `List`/`Map` values under a `Bytes` declaration, and erased rows.
        #[test]
        fn row_path_attrs_map_equals_the_record_based_build(case in case()) {
            check_case(&case)?;
        }
    }

    /// The generator reaches the cases the property names: a block with an
    /// `attrs_raw` page, a chunk with an erased row, and a chunk with a kept
    /// row.
    #[test]
    fn the_row_path_case_generator_reaches_every_case_the_property_names() {
        use proptest::strategy::ValueTree;
        use proptest::test_runner::TestRunner;
        let mut runner = TestRunner::deterministic();
        let mut all = Reached::default();
        for _ in 0..64 {
            let case = case().new_tree(&mut runner).expect("case").current();
            let r = check_case(&case).expect("property holds");
            all.attrs_raw |= r.attrs_raw;
            all.erased |= r.erased;
            all.kept |= r.kept;
        }
        assert!(all.attrs_raw, "an attrs_raw page");
        assert!(all.erased, "an erased row");
        assert!(all.kept, "a kept row");
    }

    // --- ADR-0093, I64 equality amendment: filter first on the row path ---

    /// The scan's build for the row filter `k1 = v` over `projection` of
    /// `extended` with a row-ref column, as `LogsScanExec::build` lays it
    /// out: `k1` appended when the projection leaves it out, the row-ref
    /// column last. Returns the build projection, the build schema and the
    /// bound filter.
    fn k1_filter(
        extended: &Schema,
        projection: &[usize],
        v: i64,
    ) -> (Vec<usize>, SchemaRef, Arc<BoundRowFilters>) {
        use crate::late_materialization::row_ref_field;
        let k1 = extended.index_of("k1").expect("k1");
        let mut build_projection = projection.to_vec();
        if !build_projection.contains(&k1) {
            build_projection.push(k1);
        }
        let with_ref = |s: Schema| -> SchemaRef {
            let mut fields = s.fields().to_vec();
            fields.push(Arc::new(row_ref_field()));
            Arc::new(Schema::new(fields))
        };
        let output = with_ref(extended.project(projection).expect("project"));
        let build = with_ref(extended.project(&build_projection).expect("project"));
        let keep = (build_projection.len() != projection.len()).then(|| {
            (0..projection.len())
                .chain(std::iter::once(build_projection.len()))
                .collect()
        });
        let expr = datafusion::physical_expr::expressions::binary(
            datafusion::physical_expr::expressions::col("k1", extended).expect("k1"),
            Operator::Eq,
            datafusion::physical_expr::expressions::lit(ScalarValue::Int64(Some(v))),
            extended,
        )
        .expect("k1 = v");
        let bound = RowFilters::new(vec![expr])
            .bind(&build, keep, output)
            .expect("bind")
            .expect("one conjunct");
        (build_projection, build, bound)
    }

    /// The rows the filter-first build emits for `start..end`, and the same
    /// chunk built whole and then filtered, as [`build_row_batch`] then
    /// [`BoundRowFilters::apply`]; each with the rows its `attrs` counter
    /// counted and the rows the filter dropped.
    #[allow(clippy::too_many_arguments)]
    fn both_orders(
        block: &RowBlock,
        start: usize,
        end: usize,
        streams: &mut StreamAttrsCache,
        shape: &RowBatchShape<'_>,
        reservation: &MemoryReservation,
        row_refs: Option<RowRefRange>,
        filters: &BoundRowFilters,
    ) -> ((FilteredRows, usize, usize), (RecordBatch, usize, usize)) {
        let (first_built, first_dropped) = (Count::new(), Count::new());
        let first = build_row_batch_filtered(
            block,
            start,
            end,
            streams,
            &RowBatchShape {
                attrs_built: &first_built,
                ..*shape
            },
            reservation,
            row_refs,
            filters,
            &first_dropped,
        )
        .expect("filter first");
        let (then_built, then_dropped) = (Count::new(), Count::new());
        let whole = build_row_batch(
            block,
            start,
            end,
            streams,
            &RowBatchShape {
                attrs_built: &then_built,
                ..*shape
            },
            reservation,
            row_refs,
        )
        .expect("build whole");
        let then = filters.apply(whole, &then_dropped).expect("apply");
        (
            (first, first_built.value(), first_dropped.value()),
            (then, then_built.value(), then_dropped.value()),
        )
    }

    /// ADR-0093, I64 equality amendment, deliverable 3: a 10-row block on a
    /// stream whose resource says `k1 = 7`, filtered by `k1 = 7`. Rows 0, 4
    /// and 8 have no `k1` cell and read the resource's 7, rows 1, 5 and 9
    /// hold 7, row 2 holds the string `"7"` (NULL under the I64
    /// declaration), the rest hold another integer. The filter keeps the 6
    /// rows 0, 1, 4, 5, 8 and 9. The `attrs` map is built for exactly those
    /// 6 rows, against 10 for build-then-filter, and the batch, row refs
    /// included, equals the build-then-filter batch.
    ///
    /// Flipped: building every column before filtering counts 10 and fails
    /// "the attrs map is built for the kept rows only".
    #[test]
    fn row_path_builds_attrs_only_for_rows_the_row_filter_keeps() {
        const N: usize = 10;
        const KEPT: [i64; 6] = [1, 2, 5, 6, 9, 10];
        let stream = Stream {
            resource: vec![("k1".into(), AttrValue::I64(7))],
            scope: Vec::new(),
        };
        let records: Vec<LogRecord> = (0..N)
            .map(|i| {
                let mut attrs = vec![("k0".to_string(), AttrValue::Str(format!("v{i}")))];
                match i % 4 {
                    0 => {}
                    1 => attrs.push(("k1".into(), AttrValue::I64(7))),
                    2 => attrs.push(("k1".into(), AttrValue::Str("7".into()))),
                    _ => attrs.push(("k1".into(), AttrValue::I64(i as i64 + 100))),
                }
                record(0, &stream, i as i64 + 1, attrs)
            })
            .collect();
        let cfg = RlogConfig {
            block_target_records: 64,
            ..RlogConfig::default()
        };
        let obj = write(&records, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let block = scan(&reader)
            .next_row_block(&obj)
            .expect("row exit")
            .expect("block");
        assert_eq!(block.len(), N, "one block");

        let declared = declared();
        let attr_keys = attr_keys();
        let (extended, full_len) = extended_schema(&declared, &attr_keys);
        let projection: Vec<usize> = (0..extended.fields().len()).collect();
        let (build_projection, build_schema, filters) = k1_filter(&extended, &projection, 7);
        let shape = shape(
            &build_schema,
            &build_projection,
            &declared,
            &attr_keys,
            full_len,
            &[],
        );
        let reservation = unbounded();
        let mut streams = StreamAttrsCache::new();
        let row_refs = Some(RowRefRange {
            segment: 3,
            block: 2,
            first_row: 100,
        });
        let ((first, first_attrs, first_dropped), (then, then_attrs, then_dropped)) = both_orders(
            &block,
            0,
            N,
            &mut streams,
            &shape,
            &reservation,
            row_refs,
            &filters,
        );
        assert_eq!(
            first_attrs,
            KEPT.len(),
            "the attrs map is built for the kept rows only"
        );
        assert_eq!(then_attrs, N, "build-then-filter builds every row's map");
        assert_eq!(
            (first_dropped, then_dropped),
            (N - KEPT.len(), N - KEPT.len())
        );
        assert_eq!(first.unerased, N);
        let got = first.batch.expect("kept rows");
        assert_same_columns(&got, &then);
        let ts = got
            .column(LOG_COL_TS)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("ts");
        assert_eq!(ts.values().to_vec(), KEPT.to_vec(), "the kept rows");
        let refs = got
            .column(got.num_columns() - 1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("row refs");
        let rows: Vec<usize> = refs
            .values()
            .iter()
            .map(|&r| RowRef::unpack(r).row)
            .collect();
        assert_eq!(
            rows,
            vec![100, 101, 104, 105, 108, 109],
            "row refs by block position"
        );
        assert_eq!(
            reservation.size(),
            streams.charged(),
            "both builds release their charge"
        );
    }

    /// A chunk the row filter empties builds nothing past the filter column:
    /// no `attrs` map row and no batch.
    #[test]
    fn a_chunk_the_row_filter_empties_builds_no_attrs_map() {
        let stream = Stream {
            resource: Vec::new(),
            scope: Vec::new(),
        };
        let records: Vec<LogRecord> = (0..4)
            .map(|i| record(0, &stream, i + 1, vec![("k1".into(), AttrValue::I64(i))]))
            .collect();
        let cfg = RlogConfig::default();
        let obj = write(&records, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let block = scan(&reader)
            .next_row_block(&obj)
            .expect("row exit")
            .expect("block");
        let declared = declared();
        let attr_keys = attr_keys();
        let (extended, full_len) = extended_schema(&declared, &attr_keys);
        let projection = vec![LOG_COL_TS, LOG_COL_ATTRS];
        let (build_projection, build_schema, filters) = k1_filter(&extended, &projection, 9);
        let shape = shape(
            &build_schema,
            &build_projection,
            &declared,
            &attr_keys,
            full_len,
            &[],
        );
        let ((first, first_attrs, dropped), (then, _, _)) = both_orders(
            &block,
            0,
            block.len(),
            &mut StreamAttrsCache::new(),
            &shape,
            &unbounded(),
            Some(RowRefRange {
                segment: 0,
                block: 0,
                first_row: 0,
            }),
            &filters,
        );
        assert!(first.batch.is_none(), "no survivor, no batch");
        assert_eq!((first_attrs, dropped, first.unerased), (0, 4, 4));
        assert_eq!(then.num_rows(), 0);
    }

    /// ADR-0093, I64 equality amendment: the filter-first build's first pass
    /// resolves only the cells of the column the filter reads, so a chunk of
    /// `N` rows the filter cuts to `S` runs the attrs merge for the `S`
    /// survivors only, and decodes each row's `attrs_raw` cell once, `N` in
    /// all, as build-then-filter does. Run with `k1` in a FIELD_DIR column
    /// (64 dynamic columns) and in `attrs_raw` (none), each against
    /// build-then-filter, over every column and over `ts` alone.
    ///
    /// Flipped: a first pass that runs the merge over the chunk counts
    /// `N + S` merges and fails "the first pass merges no row".
    #[test]
    fn the_row_filters_first_pass_runs_no_attrs_merge() {
        const N: usize = 10;
        const KEPT: [i64; 6] = [1, 2, 5, 6, 9, 10];
        let stream = Stream {
            resource: vec![("k1".into(), AttrValue::I64(7))],
            scope: Vec::new(),
        };
        let records: Vec<LogRecord> = (0..N)
            .map(|i| {
                let mut attrs = vec![("k0".to_string(), AttrValue::Str(format!("v{i}")))];
                match i % 4 {
                    0 => {}
                    1 => attrs.push(("k1".into(), AttrValue::I64(7))),
                    2 => attrs.push(("k1".into(), AttrValue::Str("7".into()))),
                    _ => attrs.push(("k1".into(), AttrValue::I64(i as i64 + 100))),
                }
                record(0, &stream, i as i64 + 1, attrs)
            })
            .collect();
        let declared = declared();
        let attr_keys = attr_keys();
        let (extended, full_len) = extended_schema(&declared, &attr_keys);
        for max_dynamic_columns in [64, 0] {
            let cfg = RlogConfig {
                block_target_records: 64,
                max_dynamic_columns,
                ..RlogConfig::default()
            };
            let obj = write(&records, &cfg);
            let reader = RlogReader::new(&obj, &cfg).expect("open");
            let block = scan(&reader)
                .next_row_block(&obj)
                .expect("row exit")
                .expect("block");
            assert_eq!(block.len(), N, "one block");
            assert_eq!(
                block.view().has_attrs_raw_page(),
                max_dynamic_columns == 0,
                "k1 sits in attrs_raw only without dynamic columns"
            );
            let all: Vec<usize> = (0..extended.fields().len()).collect();
            for projection in [all, vec![LOG_COL_TS]] {
                let (build_projection, build_schema, filters) =
                    k1_filter(&extended, &projection, 7);
                let shape = shape(
                    &build_schema,
                    &build_projection,
                    &declared,
                    &attr_keys,
                    full_len,
                    &[],
                );
                let reservation = unbounded();
                let mut streams = StreamAttrsCache::new();
                let row_refs = Some(RowRefRange {
                    segment: 0,
                    block: 0,
                    first_row: 0,
                });
                ROW_MERGES.with(|c| c.set(0));
                ATTRS_RAW_DECODES.with(|c| c.set(0));
                let first = build_row_batch_filtered(
                    &block,
                    0,
                    N,
                    &mut streams,
                    &shape,
                    &reservation,
                    row_refs,
                    &filters,
                    &Count::new(),
                )
                .expect("filter first");
                assert_eq!(
                    ROW_MERGES.with(std::cell::Cell::get),
                    KEPT.len(),
                    "the first pass merges no row"
                );
                assert_eq!(
                    ATTRS_RAW_DECODES.with(std::cell::Cell::get),
                    if max_dynamic_columns == 0 { N } else { 0 },
                    "each row's attrs_raw cell is decoded once"
                );
                let whole =
                    build_row_batch(&block, 0, N, &mut streams, &shape, &reservation, row_refs)
                        .expect("build whole");
                let then = filters.apply(whole, &Count::new()).expect("apply");
                let got = first.batch.expect("kept rows");
                assert_same_columns(&got, &then);
                let ts_at = projection
                    .iter()
                    .position(|&i| i == LOG_COL_TS)
                    .expect("ts projected");
                let ts = got
                    .column(ts_at)
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .expect("ts");
                assert_eq!(ts.values().to_vec(), KEPT.to_vec(), "the kept rows");
                assert_eq!(reservation.size(), streams.charged());
            }
        }
    }

    /// [`check_case`]'s blocks with the row filter `k1 = v`: per chunk, the
    /// filter-first build equals build-then-filter (rows, values, row refs),
    /// both drop the same rows, the filter-first `attrs` counter counts only
    /// the emitted rows, and every chunk's charge is released.
    fn check_filter_first(case: &Case, v: i64) -> Result<(), TestCaseError> {
        let cfg = RlogConfig {
            block_target_records: case.block_target_records,
            max_dynamic_columns: case.max_dynamic_columns,
            ..RlogConfig::default()
        };
        let streams: Vec<Stream> = case
            .streams
            .iter()
            .map(|(resource, scope)| Stream {
                resource: resource.clone(),
                scope: scope.clone(),
            })
            .collect();
        let records: Vec<LogRecord> = case
            .records
            .iter()
            .map(|(s, ts, attrs)| {
                let n = s % streams.len();
                record(n, &streams[n], *ts, attrs.clone())
            })
            .collect();
        let erasure: Vec<ErasurePredicate> = case
            .erasure
            .iter()
            .map(|(m, w)| {
                let (lo, hi) = w.map_or((0, 0), |(lo, len)| (lo, lo + len));
                ErasurePredicate::new(m.clone(), lo, hi)
            })
            .collect();
        let declared = declared();
        let attr_keys = attr_keys();
        let (extended, full_len) = extended_schema(&declared, &attr_keys);
        let projection: Vec<usize> = (0..extended.fields().len())
            .filter(|&i| case.mask.get(i).copied().unwrap_or(false))
            .collect();
        let attrs_projected = projection.contains(&LOG_COL_ATTRS);
        let (build_projection, build_schema, filters) = k1_filter(&extended, &projection, v);
        let shape = shape(
            &build_schema,
            &build_projection,
            &declared,
            &attr_keys,
            full_len,
            &erasure,
        );
        let obj = write(&records, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let mut rows = scan(&reader);
        let mut block_no = 0;
        while let Some(block) = rows.next_row_block(&obj).expect("row exit") {
            let mut streams = StreamAttrsCache::new();
            let reservation = unbounded();
            let mut start = 0;
            while start < block.len() {
                let end = (start + case.chunk).min(block.len());
                let row_refs = Some(RowRefRange {
                    segment: 1,
                    block: block_no,
                    first_row: start,
                });
                let ((first, first_attrs, first_dropped), (then, _, then_dropped)) = both_orders(
                    &block,
                    start,
                    end,
                    &mut streams,
                    &shape,
                    &reservation,
                    row_refs,
                    &filters,
                );
                prop_assert_eq!(first_dropped, then_dropped);
                let emitted = first.batch.as_ref().map_or(0, RecordBatch::num_rows);
                prop_assert_eq!(emitted, then.num_rows());
                prop_assert_eq!(first.unerased, emitted + first_dropped);
                prop_assert_eq!(first_attrs, if attrs_projected { emitted } else { 0 });
                if let Some(got) = &first.batch {
                    prop_assert_eq!(got.schema(), then.schema());
                    for (n, field) in got.schema().fields().iter().enumerate() {
                        prop_assert_eq!(
                            got.column(n).to_data(),
                            then.column(n).to_data(),
                            "column {}",
                            field.name()
                        );
                    }
                }
                prop_assert_eq!(reservation.size(), streams.charged());
                start = end;
            }
            block_no += 1;
        }
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// ADR-0093, I64 equality amendment, deliverable 3: the filter-first
        /// row path emits the batch build-then-filter emits, over blocks with
        /// `k1` from the record (as I64 or another variant), the resource,
        /// the scope or nowhere, erased rows, `attrs_raw` overflow and random
        /// projections.
        #[test]
        fn filter_first_equals_build_then_filter(case in case(), v in -2i64..3) {
            check_filter_first(&case, v)?;
        }
    }

    /// A block read without `ts` (ts on demand, its bounds inside the scan's
    /// window) has no `ts` column, and a projection naming `ts` over it is an
    /// internal error on the columnar build and on the row build, never a
    /// column of zeros. The same block read with `ts` builds its four values.
    #[test]
    fn ts_from_a_block_read_without_ts_is_an_internal_error() {
        let cfg = RlogConfig {
            block_target_records: 64,
            ..RlogConfig::default()
        };
        let stream = Stream {
            resource: Vec::new(),
            scope: Vec::new(),
        };
        let records: Vec<LogRecord> = (100..104)
            .map(|ts| record(0, &stream, ts, Vec::new()))
            .collect();
        let obj = write(&records, &cfg);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let window = Predicate::TsRange {
            min_ns: i64::MIN,
            max_ns: i64::MAX,
        };
        let open = |selection: &ColumnSelection| {
            reader.scan_blocks(&window, &[], selection).expect("scan")
        };
        let declared: Vec<DeclaredColumn> = Vec::new();
        let full = logs_schema_with_declared(&declared);
        let full_len = full.fields().len();
        let projection = vec![LOG_COL_TS];
        let schema: SchemaRef = Arc::new(full.project(&projection).expect("project"));
        let omitted = ColumnSelection::fixed_only().with_ts_on_demand();
        let is_internal = |e: &DataFusionError| matches!(e, DataFusionError::Internal(m) if m.contains("without its ts column"));

        let mut columnar = open(&omitted);
        let view = columnar
            .next_block_columnar(&obj)
            .expect("columnar exit")
            .expect("one block");
        assert!(!view.ts_values().is_column_present(), "ts was not read");
        let built = build_columnar_batches(
            &view,
            &schema,
            &projection,
            &declared,
            &[],
            full_len,
            None,
            &test_str_values(&unbounded_pool()),
            &Count::new(),
        );
        assert!(
            built.as_ref().is_err_and(is_internal),
            "columnar: {built:?}"
        );

        let block = open(&omitted)
            .next_row_block(&obj)
            .expect("row exit")
            .expect("one block");
        assert!(!block.view().ts_values().is_column_present());
        let shape = shape(&schema, &projection, &declared, &[], full_len, &[]);
        let built = build_row_batch(
            &block,
            0,
            block.len(),
            &mut StreamAttrsCache::new(),
            &shape,
            &unbounded(),
            None,
        );
        assert!(built.as_ref().is_err_and(is_internal), "row: {built:?}");

        let block = open(&ColumnSelection::fixed_only())
            .next_row_block(&obj)
            .expect("row exit")
            .expect("one block");
        let batch = build_row_batch(
            &block,
            0,
            block.len(),
            &mut StreamAttrsCache::new(),
            &shape,
            &unbounded(),
            None,
        )
        .expect("ts read");
        let ts = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::TimestampNanosecondArray>()
            .expect("ts");
        assert_eq!(ts.values().to_vec(), vec![100, 101, 102, 103]);
    }
}
