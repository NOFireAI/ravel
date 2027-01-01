//! Declared body columns (ADR-5699): the one function every batch builder
//! reads them with, and the figures of the rows it read from body text.

use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};

use ravel_logseg::BodyPathSource;
use ravel_logseg::body_path::{BodyPathScratch, BodyPathSet, BodyPathType, BodyPathValue};

use super::*;

/// Objects a scan read a body column of from body text, at the partition that
/// did so first.
pub(crate) const METRIC_BODY_PATH_FALLBACK_OBJECTS: &str = "body_path_fallback_objects";
/// Rows whose body text was scanned for a body column.
pub(crate) const METRIC_BODY_PATH_FALLBACK_ROWS: &str = "body_path_fallback_rows";
/// Decompressed body text bytes of those rows, each body once whatever the
/// number of columns read from it.
pub(crate) const METRIC_BODY_PATH_FALLBACK_BODY_BYTES: &str = "body_path_fallback_body_bytes";

/// How many objects a plan line names before it counts the rest.
const NAMED_OBJECTS: usize = 10;

/// The objects a scan read a body column of from body text, by key. Shared by
/// every partition of the scan and every scan sharing its metric set, so an
/// object two partitions split is one object. It holds at most the keys of the
/// scan's own segment list.
#[derive(Debug, Default)]
pub(super) struct FallbackObjects(Mutex<BTreeSet<String>>);

impl FallbackObjects {
    /// Whether `key` was not noted before.
    fn note(&self, key: &str) -> bool {
        let mut keys = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        !keys.contains(key) && keys.insert(key.to_string())
    }

    /// The noted objects for the scan's plan line: the first
    /// [`NAMED_OBJECTS`] in key order and the count of the others, `None` when
    /// there are none, as in a plan that has not run.
    pub(super) fn describe(&self) -> Option<String> {
        let keys = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if keys.is_empty() {
            return None;
        }
        let named: Vec<&str> = keys
            .iter()
            .take(NAMED_OBJECTS)
            .map(String::as_str)
            .collect();
        let mut out = format!("[{}]", named.join(", "));
        if keys.len() > named.len() {
            out.push_str(&format!(" and {} more", keys.len() - named.len()));
        }
        Some(out)
    }
}

/// The figures of one partition's body columns read from body text.
#[derive(Clone, Debug)]
pub(super) struct BodyFallback {
    objects: Arc<FallbackObjects>,
    object_count: Count,
    rows: Count,
    body_bytes: Count,
}

impl BodyFallback {
    pub(super) fn new(
        metrics: &ExecutionPlanMetricsSet,
        partition: usize,
        objects: &Arc<FallbackObjects>,
    ) -> Self {
        let counter = |name: &'static str| MetricBuilder::new(metrics).counter(name, partition);
        BodyFallback {
            objects: Arc::clone(objects),
            object_count: counter(METRIC_BODY_PATH_FALLBACK_OBJECTS),
            rows: counter(METRIC_BODY_PATH_FALLBACK_ROWS),
            body_bytes: counter(METRIC_BODY_PATH_FALLBACK_BODY_BYTES),
        }
    }

    #[cfg(test)]
    pub(super) fn for_test() -> Self {
        Self::new(&ExecutionPlanMetricsSet::new(), 0, &Arc::default())
    }

    /// `rows` rows of object `key` had `body_bytes` bytes of body text scanned.
    fn note(&self, key: &str, rows: usize, body_bytes: usize) {
        if rows == 0 {
            return;
        }
        if self.objects.note(key) {
            self.object_count.add(1);
        }
        self.rows.add(rows);
        self.body_bytes.add(body_bytes);
    }
}

/// The declared body column at schema index `index`, `None` for any other
/// column.
pub(super) fn body_column_at(
    index: usize,
    declared: &[DeclaredColumn],
) -> Option<(&DeclaredColumn, &[String])> {
    let dc = declared.get(index.checked_sub(FIRST_DECLARED_COL)?)?;
    Some((dc, dc.body_path()?))
}

/// The Arrow array of one body column under construction, of the type
/// `logs_schema` gives the column.
enum BodyBuilder {
    Str(StringDictionaryBuilder<Int32Type>),
    I64(Int64Builder),
    Bool(BooleanBuilder),
}

impl BodyBuilder {
    fn new(ty: BodyPathType) -> Self {
        match ty {
            BodyPathType::Str => BodyBuilder::Str(StringDictionaryBuilder::new()),
            BodyPathType::I64 => BodyBuilder::I64(Int64Builder::new()),
            BodyPathType::Bool => BodyBuilder::Bool(BooleanBuilder::new()),
        }
    }

    fn append(&mut self, value: Option<BodyPathValue<'_>>) -> DFResult<()> {
        match (self, value) {
            (BodyBuilder::Str(b), Some(BodyPathValue::Str(s))) => {
                b.append(s)?;
            }
            (BodyBuilder::Str(b), _) => b.append_null(),
            (BodyBuilder::I64(b), Some(BodyPathValue::I64(v))) => b.append_value(v),
            (BodyBuilder::I64(b), _) => b.append_null(),
            (BodyBuilder::Bool(b), Some(BodyPathValue::Bool(v))) => b.append_value(v),
            (BodyBuilder::Bool(b), _) => b.append_null(),
        }
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        match self {
            BodyBuilder::Str(mut b) => Arc::new(b.finish()),
            BodyBuilder::I64(mut b) => Arc::new(b.finish()),
            BodyBuilder::Bool(mut b) => Arc::new(b.finish()),
        }
    }
}

/// View rows `start..end` of the extracted column `col`. A row without a cell
/// is null, whether its block has a page for the column or not.
fn stored_array(
    view: &ColumnarBlockView<'_>,
    col: AttrColumn,
    ty: BodyPathType,
    start: usize,
    end: usize,
) -> DFResult<ArrayRef> {
    let mut out = BodyBuilder::new(ty);
    match ty {
        BodyPathType::Str => {
            let cells = view.bytes_cursor(col.column_id);
            for i in start..end {
                let text = cells.at(i).map(view_str).transpose()?;
                out.append(text.map(|s| BodyPathValue::Str(s.into())))?;
            }
        }
        BodyPathType::I64 => {
            let cells = view.i64_cursor(col.column_id);
            for i in start..end {
                out.append(cells.at(i).map(BodyPathValue::I64))?;
            }
        }
        BodyPathType::Bool => {
            let cells = view.bool_cursor(col.column_id);
            for i in start..end {
                out.append(cells.at(i).map(BodyPathValue::Bool))?;
            }
        }
    }
    Ok(out.finish())
}

/// The declared body columns of `projection` over view rows `start..end`, by
/// projection index. Shared by the columnar path and the row path, as
/// `fixed_column_array` is.
///
/// The object of the view decides each column's route by the column's full
/// `(path, type)` pair ([`ColumnarBlockView::body_path_source`]): one that
/// extracted the pair is read from its column, and any other from its body
/// text, every such column in one scan of each body. The rows and bytes of
/// those scans are added to `fallback` under `object`. A block whose scan
/// selected neither the column nor `body` is an error, since it cannot tell a
/// null from a value it did not read.
pub(super) fn body_columns(
    view: &ColumnarBlockView<'_>,
    projection: &[usize],
    declared: &[DeclaredColumn],
    start: usize,
    end: usize,
    object: &str,
    fallback: &BodyFallback,
) -> DFResult<HashMap<usize, ArrayRef>> {
    let mut out = HashMap::new();
    // The pairs to extract, each once, and the columns reading each: a pair
    // given to a `BodyPathSet` twice has a value at its first place only.
    let mut pairs: Vec<(&[String], BodyPathType)> = Vec::new();
    let mut readers: Vec<(usize, usize)> = Vec::new();
    for &idx in projection {
        let Some((dc, path)) = body_column_at(idx, declared) else {
            continue;
        };
        let ty = body_path_type(dc.ty).ok_or_else(|| {
            SqlError::Internal(format!(
                "body column {:?} has a type no body path has",
                dc.name()
            ))
        })?;
        match view.body_path_source(path, ty) {
            BodyPathSource::Column(col) => {
                out.insert(idx, stored_array(view, col, ty, start, end)?);
            }
            BodyPathSource::Body => {
                let slot = match pairs.iter().position(|p| *p == (path, ty)) {
                    Some(slot) => slot,
                    None => {
                        pairs.push((path, ty));
                        pairs.len() - 1
                    }
                };
                readers.push((idx, slot));
            }
            BodyPathSource::NotSelected => {
                return Err(SqlError::Internal(format!(
                    "body column {:?}: the scan of {object} selected neither the column of its \
                     path nor the body",
                    dc.name()
                ))
                .into());
            }
        }
    }
    if pairs.is_empty() {
        return Ok(out);
    }

    let set = BodyPathSet::new(pairs.iter().copied());
    let mut scratch = BodyPathScratch::default();
    let mut builders: Vec<BodyBuilder> =
        pairs.iter().map(|&(_, ty)| BodyBuilder::new(ty)).collect();
    let bodies = view.body_cursor();
    let mut bytes = 0;
    for i in start..end {
        let body = bodies.at(i).unwrap_or_default();
        bytes += body.len();
        let values = set.extract_bytes(body, &mut scratch);
        for (slot, builder) in builders.iter_mut().enumerate() {
            builder.append(values.value(slot))?;
        }
    }
    fallback.note(object, end.saturating_sub(start), bytes);
    let arrays: Vec<ArrayRef> = builders.into_iter().map(BodyBuilder::finish).collect();
    for (idx, slot) in readers {
        if let Some(array) = arrays.get(slot) {
            out.insert(idx, Arc::clone(array));
        }
    }
    Ok(out)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use ravel_logseg::{
        ColumnSelection, LogRecord, ObjectIdentity, Predicate, RlogConfig, RlogReader, RlogWriter,
        stream_attrs_bytes,
    };
    use ravel_types::logstream::log_stream_id;

    use super::*;

    fn records() -> Vec<LogRecord> {
        [r#"{"n":1}"#, r#"{"n":2}"#, "text"]
            .iter()
            .zip(1..)
            .map(|(body, ts)| LogRecord {
                stream_id: log_stream_id(&[], "s", "1", &[]),
                stream_attrs: stream_attrs_bytes(&[], "s", "1", &[]),
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: 9,
                severity_text: "INFO".to_string(),
                body: body.to_string(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: vec![("num".to_string(), AttrValue::I64(99))],
            })
            .collect()
    }

    fn num() -> Vec<DeclaredColumn> {
        vec![DeclaredColumn::from_body_path(
            "num",
            vec!["n".to_string()],
            BodyPathType::I64,
        )]
    }

    /// The `num` column of an object without the path, read under `columns`.
    fn read(columns: &ColumnSelection) -> DFResult<HashMap<usize, ArrayRef>> {
        let cfg = RlogConfig::default();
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
        for r in records() {
            w.push(r).expect("push");
        }
        let object = w.finish().expect("finish");
        let reader = RlogReader::new(&object, &cfg).expect("open");
        let mut scan = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], columns)
            .expect("scan");
        let view = scan
            .next_block_columnar(&object)
            .expect("columnar exit")
            .expect("one block");
        body_columns(
            &view,
            &[FIRST_DECLARED_COL],
            &num(),
            0,
            view.surviving_count(),
            "logs/o.rlog",
            &BodyFallback::for_test(),
        )
    }

    fn internal(err: &DataFusionError) -> Option<&str> {
        match err {
            DataFusionError::External(e) => match e.downcast_ref::<SqlError>()? {
                SqlError::Internal(message) => Some(message),
                _ => None,
            },
            _ => None,
        }
    }

    /// A block whose scan selected neither the column nor the body has no
    /// answer: it is an error and not a column of nulls.
    #[test]
    fn a_block_with_neither_column_nor_body_is_an_error() {
        let read_from = |columns| read(&columns).expect("array");
        let values = read_from(ColumnSelection::fixed_only().with_body());
        let values = values[&FIRST_DECLARED_COL]
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64")
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(values, [Some(1), Some(2), None]);

        let err = read(&ColumnSelection::fixed_only()).expect_err("no source");
        let message = internal(&err).expect("a typed internal error");
        assert!(
            message.contains("\"num\"") && message.contains("logs/o.rlog"),
            "{message}"
        );
    }

    /// A row fetched as a record does not say whether its object extracted
    /// the path, so that builder refuses a body column.
    #[test]
    fn a_batch_of_fetched_records_refuses_a_body_column() {
        let declared = num();
        let full = crate::logs_schema::logs_schema_with_declared(&declared);
        let build = |index: usize| {
            let schema = Arc::new(full.project(&[index]).expect("project"));
            build_batch(
                &records(),
                schema,
                &[index],
                &declared,
                &[],
                full.fields().len(),
                None,
            )
        };
        assert_eq!(build(LOG_COL_TS).expect("a fixed column").num_rows(), 3);
        let err = build(FIRST_DECLARED_COL).expect_err("a body column");
        assert!(internal(&err).expect("typed").contains("\"num\""), "{err}");
    }
}
