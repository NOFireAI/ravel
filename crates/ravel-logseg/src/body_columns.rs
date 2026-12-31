//! The columns one object holds for its declared body paths (ADR-5699
//! decisions 3 and 5): which paths get one, and each record's values. The row
//! and the columnar build both read bodies through [`BodyColumns`], so the two
//! cannot store different values for one record.

use std::collections::HashSet;

use ravel_codec::key_idx::KeyType;

use crate::body_path::{
    BODY_COLUMN_PREFIX, BodyJson, BodyPathScratch, BodyPathSet, BodyPathType, BodyPathValue,
    ExtractedBody, encode_body_path,
};
use crate::columnar_batch::{Bitmap, DynCells, DynColumn, VarBytes};
use crate::error::LogSegError;
use crate::footer::BodyPath;
use crate::key_index::key8_of;
use crate::key_index::{Key8, KeyIndexPlan};
use crate::record::{ColumnValue, FIRST_DYNAMIC_COL, FieldType};

/// One declared body path a writer extracts, in
/// [`RlogWriter::with_body_paths`](crate::RlogWriter::with_body_paths).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BodyPathColumn {
    /// Object keys, outermost first.
    pub path: Vec<String>,
    pub ty: BodyPathType,
    /// Index the column's values in POSTINGS.
    pub postings: bool,
    /// Index the column's values in KEY_IDX. A `Bool` column cannot be.
    pub key_index: bool,
}

/// One body path that got a column.
struct BodySlot {
    /// [`encode_body_path`], the FIELD_DIR name.
    name: String,
    path: Vec<String>,
    ty: BodyPathType,
    column_id: u32,
    postings: bool,
    key_index: bool,
    /// The field index the KEY_IDX plan gave it.
    key_field: Option<u32>,
}

/// What one record's body adds to its row, per kind of output. Every column id
/// is a body path's.
#[derive(Default)]
pub(crate) struct BodyRow {
    pub(crate) columns: Vec<(u32, ColumnValue)>,
    pub(crate) indexed: Vec<(u32, ColumnValue)>,
    pub(crate) stat: Vec<(u32, ColumnValue)>,
    pub(crate) keys: Vec<(u32, Key8)>,
}

/// The body paths one build gives columns to, in column id order.
pub(crate) struct BodyColumns {
    slots: Vec<BodySlot>,
    set: BodyPathSet,
    scratch: BodyPathScratch,
    over_cap: u32,
    unparsed: u64,
}

impl BodyColumns {
    /// Gives the first `cap` of `declared` the ids from [`FIRST_DYNAMIC_COL`],
    /// in the declared order. Refuses a path that is empty or has an empty key,
    /// a `(path, type)` declared twice, and a `Bool` path with a key index.
    pub(crate) fn new(declared: &[BodyPathColumn], cap: usize) -> Result<Self, LogSegError> {
        let mut seen = HashSet::with_capacity(declared.len());
        let mut slots = Vec::with_capacity(declared.len().min(cap));
        for (index, d) in declared.iter().enumerate() {
            if d.path.is_empty() || d.path.iter().any(String::is_empty) {
                return Err(LogSegError::LimitExceeded(format!(
                    "body path {:?} is empty or has an empty key",
                    d.path
                )));
            }
            let name = encode_body_path(&d.path);
            if !seen.insert((name.clone(), d.ty)) {
                return Err(LogSegError::LimitExceeded(format!(
                    "body path {:?} declared twice as {:?}",
                    d.path, d.ty
                )));
            }
            if d.key_index && d.ty == BodyPathType::Bool {
                return Err(LogSegError::LimitExceeded(format!(
                    "body path {:?} of type Bool cannot have a key index",
                    d.path
                )));
            }
            if index < cap {
                slots.push(BodySlot {
                    name,
                    path: d.path.clone(),
                    ty: d.ty,
                    column_id: FIRST_DYNAMIC_COL + index as u32,
                    postings: d.postings,
                    key_index: d.key_index,
                    key_field: None,
                });
            }
        }
        let set = BodyPathSet::new(slots.iter().map(|s| (s.path.as_slice(), s.ty)));
        Ok(BodyColumns {
            over_cap: declared.len().saturating_sub(slots.len()) as u32,
            slots,
            set,
            scratch: BodyPathScratch::default(),
            unparsed: 0,
        })
    }

    /// How many body paths got a column. Their ids are the first dynamic ones.
    pub(crate) fn len(&self) -> usize {
        self.slots.len()
    }

    /// Declared paths the column cap left without a column.
    pub(crate) fn over_cap(&self) -> u32 {
        self.over_cap
    }

    /// Records read so far whose body starts like an object and does not parse.
    pub(crate) fn unparsed(&self) -> u64 {
        self.unparsed
    }

    /// `(FIELD_DIR name, type, column id)` per column, ascending by id.
    pub(crate) fn columns(&self) -> impl Iterator<Item = (String, FieldType, u32)> + '_ {
        self.slots
            .iter()
            .map(|s| (s.name.clone(), s.ty.field_type(), s.column_id))
    }

    /// The column ids POSTINGS indexes.
    pub(crate) fn posting_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.slots
            .iter()
            .filter(|s| s.postings)
            .map(|s| s.column_id)
    }

    /// The BODY_PATHS list: the paths that got a column, no other declared one.
    pub(crate) fn body_paths(&self) -> Vec<BodyPath> {
        self.slots
            .iter()
            .map(|s| BodyPath {
                path: s.path.clone(),
                ty: s.ty,
            })
            .collect()
    }

    /// The KEY_IDX fields of the key-indexed columns, under their reserved
    /// names.
    pub(crate) fn key_fields(&self) -> Vec<(String, KeyType)> {
        self.slots
            .iter()
            .filter(|s| s.key_index)
            .filter_map(|s| {
                let ty = match s.ty {
                    BodyPathType::Str => KeyType::Str,
                    BodyPathType::I64 => KeyType::I64,
                    BodyPathType::Bool => return None,
                };
                Some((key_index_name(&s.name), ty))
            })
            .collect()
    }

    /// Takes each key-indexed column's field index from `plan`.
    pub(crate) fn bind_key_fields(&mut self, plan: &KeyIndexPlan) {
        for s in self.slots.iter_mut().filter(|s| s.key_index) {
            s.key_field = plan.body_field(&key_index_name(&s.name));
        }
    }

    /// Reads `body` and appends what its values add to a row to `out`.
    pub(crate) fn read_row(&mut self, body: &str, out: &mut BodyRow) {
        if self.slots.is_empty() {
            return;
        }
        let read = self.set.extract(body, &mut self.scratch);
        self.unparsed += u64::from(read.json() == BodyJson::Malformed);
        for (i, s) in self.slots.iter().enumerate() {
            let Some(value) = read.value(i) else {
                continue;
            };
            let value = match value {
                BodyPathValue::Str(v) => ColumnValue::Str(v.into_owned().into_bytes()),
                BodyPathValue::I64(v) => ColumnValue::I64(v),
                BodyPathValue::Bool(v) => ColumnValue::Bool(v),
            };
            s.project(&value, &mut out.indexed, &mut out.stat, &mut out.keys);
            out.columns.push((s.column_id, value));
        }
    }

    /// Reads every body of `bodies` into one column per path, in id order.
    pub(crate) fn read_batch(&mut self, bodies: &VarBytes) -> Result<Vec<DynColumn>, LogSegError> {
        if self.slots.is_empty() {
            return Ok(Vec::new());
        }
        let rows = bodies.len();
        let mut out: Vec<DynColumn> = self
            .slots
            .iter()
            .map(|s| DynColumn {
                name: s.name.clone(),
                field_type: s.ty.field_type(),
                cells: match s.ty {
                    BodyPathType::Str => DynCells::Str(VarBytes::new()),
                    BodyPathType::I64 => DynCells::I64(Vec::new()),
                    BodyPathType::Bool => DynCells::Bool(Vec::new()),
                },
                validity: Bitmap::with_capacity(rows),
            })
            .collect();
        for row in 0..rows {
            let read: ExtractedBody<'_, '_> =
                self.set.extract_bytes(bodies.get(row), &mut self.scratch);
            self.unparsed += u64::from(read.json() == BodyJson::Malformed);
            for (i, column) in out.iter_mut().enumerate() {
                let value = read.value(i);
                column.validity.push(value.is_some());
                match (&mut column.cells, value) {
                    (_, None) => {}
                    (DynCells::Str(cells), Some(BodyPathValue::Str(v))) => {
                        cells.try_push(v.as_bytes())?;
                    }
                    (DynCells::I64(cells), Some(BodyPathValue::I64(v))) => cells.push(v),
                    (DynCells::Bool(cells), Some(BodyPathValue::Bool(v))) => cells.push(v),
                    (cells, Some(v)) => {
                        return Err(LogSegError::MalformedColumnarBatch(format!(
                            "body path value {v:?} in a {:?} column",
                            cells.field_type()
                        )));
                    }
                }
            }
        }
        Ok(out)
    }

    /// Appends what `value`, a cell of body column `index`, adds to its block's
    /// POSTINGS terms, NumStats and keys.
    pub(crate) fn project(
        &self,
        index: usize,
        cells: &DynCells,
        slot: usize,
        indexed: &mut Vec<(u32, ColumnValue)>,
        stat: &mut Vec<(u32, ColumnValue)>,
        keys: &mut Vec<(u32, Key8)>,
    ) {
        if let Some(s) = self.slots.get(index)
            && s.projects()
        {
            s.project(&cells.column_value(slot), indexed, stat, keys);
        }
    }
}

impl BodySlot {
    /// Whether a value of this column reaches any index besides its page.
    fn projects(&self) -> bool {
        self.postings || self.key_field.is_some() || self.ty != BodyPathType::Str
    }

    fn project(
        &self,
        value: &ColumnValue,
        indexed: &mut Vec<(u32, ColumnValue)>,
        stat: &mut Vec<(u32, ColumnValue)>,
        keys: &mut Vec<(u32, Key8)>,
    ) {
        if self.postings {
            indexed.push((self.column_id, value.clone()));
        }
        if let Some(field) = self.key_field
            && let Some(key8) = key8_of(value)
        {
            keys.push((field, key8));
        }
        if self.ty != BodyPathType::Str {
            stat.push((self.column_id, value.clone()));
        }
    }
}

/// The KEY_IDX field name of the column whose FIELD_DIR name is `encoded`.
/// KEY_IDX names a field by its name alone, so the prefix is what keeps it apart
/// from an attribute's: a writer of a version that has body paths indexes no
/// attribute under it ([`is_reserved_key_name`]).
fn key_index_name(encoded: &str) -> String {
    format!("{BODY_COLUMN_PREFIX}{encoded}")
}

/// Whether a KEY_IDX field name is one only a body path's column may have.
pub(crate) fn is_reserved_key_name(name: &str) -> bool {
    name.starts_with(BODY_COLUMN_PREFIX)
}
