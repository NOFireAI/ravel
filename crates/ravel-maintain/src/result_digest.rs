//! The canonical result digest of an investigation receipt (ADR-5060
//! decision 8): one keyed digest of a query's rows that does not depend on
//! row order, batch boundaries or the physical layout the rows arrived in.
//!
//! This module holds the encoding and the accumulator and knows no Arrow: a
//! surface feeds it typed cells. `docs/guides/audit.md`, "The result digest",
//! is the reader-facing copy of the encoding below; the two change together.
//!
//! # Encoding `v1`
//!
//! Every integer is little-endian and every length or count is a `u32`.
//!
//! - **Header**: the column count, then per column its name behind its byte
//!   length and its [`ColumnType`] tag ([`ColumnType::encode`]). Hashed once,
//!   with the key.
//! - **Row**: each column's cell in order. A cell is one presence byte (0 for
//!   NULL, 1 for a value) and, for a value, its bytes: a fixed-width value at
//!   its logical width, a boolean as one byte, a float as its bit pattern, a
//!   string or a byte string behind its length, a list behind its element
//!   count with each element a cell, a map behind its entry count with each
//!   entry a key cell and a value cell in stored order, and a struct as its
//!   fields' cells.
//! - **Accumulator**: each row's encoding is hashed with the key to 256 bits,
//!   and the hashes are summed modulo 2^256. Addition commutes, so row order
//!   and batch boundaries drop out, and a repeated row adds its hash again,
//!   so multiplicity stays in.
//! - **Digest**: the keyed hash of `"v1"`, the header hash, the row count as a
//!   `u64` and the sum.

/// The digest's version, the prefix of `query.result.digest`.
pub const RESULT_DIGEST_VERSION: &str = "v1";

/// A result the encoding cannot carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ResultEncodeError {
    /// A string, byte string, list, map, column name or column count longer
    /// than a `u32` counts.
    #[error("a result value of {len} bytes or elements does not fit a u32 length")]
    TooLong {
        /// The length that did not fit.
        len: usize,
    },
}

/// The unit of a timestamp, time or duration column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DigestTimeUnit {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl DigestTimeUnit {
    fn tag(self) -> u8 {
        match self {
            DigestTimeUnit::Second => 0,
            DigestTimeUnit::Millisecond => 1,
            DigestTimeUnit::Microsecond => 2,
            DigestTimeUnit::Nanosecond => 3,
        }
    }
}

/// The logical type of a column. The list is closed: a surface whose column
/// has a type not named here records no digest.
///
/// Physical layout is not part of it. A dictionary column has its value type,
/// a view or a large-offset column the type of the plain one, and a
/// fixed-size list the type of a list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnType {
    Null,
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float16,
    Float32,
    Float64,
    /// A decimal of `bytes` bytes.
    Decimal {
        bytes: u8,
        precision: u8,
        scale: i8,
    },
    /// Days since the epoch.
    Date32,
    /// Milliseconds since the epoch.
    Date64,
    Time32(DigestTimeUnit),
    Time64(DigestTimeUnit),
    Timestamp {
        unit: DigestTimeUnit,
        zone: Option<String>,
    },
    Duration(DigestTimeUnit),
    /// Months.
    IntervalYearMonth,
    /// Days, then milliseconds.
    IntervalDayTime,
    /// Months, then days, then nanoseconds.
    IntervalMonthDayNano,
    String,
    Bytes,
    List(Box<ColumnType>),
    Map {
        key: Box<ColumnType>,
        value: Box<ColumnType>,
    },
    Struct(Vec<(String, ColumnType)>),
}

impl ColumnType {
    /// Appends this type's tag: one byte naming the type, then its parameters.
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), ResultEncodeError> {
        match self {
            ColumnType::Null => out.push(0),
            ColumnType::Bool => out.push(1),
            ColumnType::Int8 => out.push(2),
            ColumnType::Int16 => out.push(3),
            ColumnType::Int32 => out.push(4),
            ColumnType::Int64 => out.push(5),
            ColumnType::UInt8 => out.push(6),
            ColumnType::UInt16 => out.push(7),
            ColumnType::UInt32 => out.push(8),
            ColumnType::UInt64 => out.push(9),
            ColumnType::Float16 => out.push(10),
            ColumnType::Float32 => out.push(11),
            ColumnType::Float64 => out.push(12),
            ColumnType::Decimal {
                bytes,
                precision,
                scale,
            } => out.extend_from_slice(&[13, *bytes, *precision, scale.to_le_bytes()[0]]),
            ColumnType::Date32 => out.push(14),
            ColumnType::Date64 => out.push(15),
            ColumnType::Time32(unit) => out.extend_from_slice(&[16, unit.tag()]),
            ColumnType::Time64(unit) => out.extend_from_slice(&[17, unit.tag()]),
            ColumnType::Timestamp { unit, zone } => {
                out.extend_from_slice(&[18, unit.tag(), u8::from(zone.is_some())]);
                if let Some(zone) = zone {
                    push_bytes(out, zone.as_bytes())?;
                }
            }
            ColumnType::Duration(unit) => out.extend_from_slice(&[19, unit.tag()]),
            ColumnType::IntervalYearMonth => out.push(20),
            ColumnType::IntervalDayTime => out.push(21),
            ColumnType::IntervalMonthDayNano => out.push(22),
            ColumnType::String => out.push(23),
            ColumnType::Bytes => out.push(24),
            ColumnType::List(element) => {
                out.push(25);
                element.encode(out)?;
            }
            ColumnType::Map { key, value } => {
                out.push(26);
                key.encode(out)?;
                value.encode(out)?;
            }
            ColumnType::Struct(fields) => {
                out.push(27);
                push_len(out, fields.len())?;
                for (name, ty) in fields {
                    push_bytes(out, name.as_bytes())?;
                    ty.encode(out)?;
                }
            }
        }
        Ok(())
    }
}

fn push_len(out: &mut Vec<u8>, len: usize) -> Result<(), ResultEncodeError> {
    let len = u32::try_from(len).map_err(|_| ResultEncodeError::TooLong { len })?;
    out.extend_from_slice(&len.to_le_bytes());
    Ok(())
}

fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), ResultEncodeError> {
    push_len(out, bytes.len())?;
    out.extend_from_slice(bytes);
    Ok(())
}

/// Appends one row's cells, in column order. Every method but the container
/// openers writes one whole cell; [`Self::list`], [`Self::map`] and
/// [`Self::structure`] open one whose nested cells the caller writes next.
#[derive(Debug)]
pub struct RowEncoder<'a> {
    out: &'a mut Vec<u8>,
}

impl RowEncoder<'_> {
    /// A NULL of any type.
    pub fn null(&mut self) {
        self.out.push(0);
    }

    pub fn bool(&mut self, value: bool) {
        self.out.extend_from_slice(&[1, u8::from(value)]);
    }

    /// A value whose encoding is its little-endian bytes at its logical width:
    /// every integer, decimal, date, time, timestamp, duration and interval,
    /// and a float's `to_bits()`.
    pub fn fixed<const N: usize>(&mut self, le_bytes: [u8; N]) {
        self.out.push(1);
        self.out.extend_from_slice(&le_bytes);
    }

    pub fn f64(&mut self, value: f64) {
        self.fixed(value.to_bits().to_le_bytes());
    }

    pub fn f32(&mut self, value: f32) {
        self.fixed(value.to_bits().to_le_bytes());
    }

    pub fn str(&mut self, value: &str) -> Result<(), ResultEncodeError> {
        self.bytes(value.as_bytes())
    }

    pub fn bytes(&mut self, value: &[u8]) -> Result<(), ResultEncodeError> {
        self.out.push(1);
        push_bytes(self.out, value)
    }

    /// Opens a list of `len` elements; one cell per element follows.
    pub fn list(&mut self, len: usize) -> Result<(), ResultEncodeError> {
        self.out.push(1);
        push_len(self.out, len)
    }

    /// Opens a map of `len` entries; a key cell and a value cell per entry
    /// follow.
    pub fn map(&mut self, len: usize) -> Result<(), ResultEncodeError> {
        self.list(len)
    }

    /// Opens a struct; one cell per field follows.
    pub fn structure(&mut self) {
        self.out.push(1);
    }
}

/// Accumulates a result's rows into its digest. Its memory is the header
/// hash, the sum, a row count and the one encoding buffer it reuses, so it
/// does not grow with the number of rows.
pub struct ResultDigester {
    key: [u8; 32],
    header_hash: [u8; 32],
    /// The sum modulo 2^256, least significant limb first.
    sum: [u64; 4],
    rows: u64,
    row: Vec<u8>,
}

impl std::fmt::Debug for ResultDigester {
    /// Leaves out the key and the sum, which is made of keyed row hashes.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResultDigester")
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

impl ResultDigester {
    /// A digest of a result with `columns`, in output order, under `key`
    /// ([`crate::receipt::TenantReceiptKeys::result`]).
    pub fn new(key: [u8; 32], columns: &[(&str, ColumnType)]) -> Result<Self, ResultEncodeError> {
        let mut header = Vec::new();
        push_len(&mut header, columns.len())?;
        for (name, ty) in columns {
            push_bytes(&mut header, name.as_bytes())?;
            ty.encode(&mut header)?;
        }
        Ok(ResultDigester {
            header_hash: *blake3::keyed_hash(&key, &header).as_bytes(),
            key,
            sum: [0; 4],
            rows: 0,
            row: Vec::new(),
        })
    }

    /// Adds one row, whose cells `cells` writes. A row that fails to encode is
    /// not added.
    pub fn row<E>(
        &mut self,
        cells: impl FnOnce(&mut RowEncoder<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        self.row.clear();
        cells(&mut RowEncoder { out: &mut self.row })?;
        let hash = blake3::keyed_hash(&self.key, &self.row);
        add_mod_2_256(&mut self.sum, hash.as_bytes());
        self.rows += 1;
        Ok(())
    }

    /// Rows added so far.
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// The digest of every row added.
    pub fn finish(self) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new_keyed(&self.key);
        hasher.update(RESULT_DIGEST_VERSION.as_bytes());
        hasher.update(&self.header_hash);
        hasher.update(&self.rows.to_le_bytes());
        for limb in self.sum {
            hasher.update(&limb.to_le_bytes());
        }
        *hasher.finalize().as_bytes()
    }
}

/// `sum += value`, both 256-bit little-endian, dropping the final carry.
fn add_mod_2_256(sum: &mut [u64; 4], value: &[u8; 32]) {
    let mut carry = false;
    for (limb, word) in sum.iter_mut().zip(value.as_chunks::<8>().0) {
        let (partial, over_value) = limb.overflowing_add(u64::from_le_bytes(*word));
        let (total, over_carry) = partial.overflowing_add(u64::from(carry));
        *limb = total;
        carry = over_value || over_carry;
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const KEY: [u8; 32] = [7; 32];

    #[derive(Debug, Clone, PartialEq)]
    enum Cell {
        Null,
        Int(i64),
        Float(u64),
        Str(String),
        List(Vec<Option<i64>>),
    }

    fn encode(cell: &Cell, row: &mut RowEncoder<'_>) -> Result<(), ResultEncodeError> {
        match cell {
            Cell::Null => row.null(),
            Cell::Int(v) => row.fixed(v.to_le_bytes()),
            Cell::Float(bits) => row.f64(f64::from_bits(*bits)),
            Cell::Str(v) => row.str(v)?,
            Cell::List(items) => {
                row.list(items.len())?;
                for item in items {
                    match item {
                        Some(v) => row.fixed(v.to_le_bytes()),
                        None => row.null(),
                    }
                }
            }
        }
        Ok(())
    }

    fn digest_with(key: [u8; 32], columns: &[(&str, ColumnType)], rows: &[Vec<Cell>]) -> [u8; 32] {
        let mut digester = ResultDigester::new(key, columns).expect("header");
        for row in rows {
            digester
                .row(|out| row.iter().try_for_each(|cell| encode(cell, out)))
                .expect("row");
        }
        assert_eq!(digester.rows(), rows.len() as u64);
        digester.finish()
    }

    fn digest(columns: &[(&str, ColumnType)], rows: &[Vec<Cell>]) -> [u8; 32] {
        digest_with(KEY, columns, rows)
    }

    fn one_string() -> Vec<(&'static str, ColumnType)> {
        vec![("c", ColumnType::String)]
    }

    fn str(value: &str) -> Cell {
        Cell::Str(value.to_string())
    }

    #[test]
    fn a_repeated_row_counts_every_time() {
        let columns = one_string();
        let r = vec![str("r")];
        let none = digest(&columns, &[]);
        let one = digest(&columns, std::slice::from_ref(&r));
        let two = digest(&columns, &[r.clone(), r.clone()]);
        assert_ne!(two, none, "two equal rows must not cancel");
        assert_ne!(two, one, "a duplicate row must not collapse");
        assert_ne!(one, none);
    }

    /// The row count alone tells `[r, r]` from `[]`, so this reads the sum
    /// itself: XOR leaves it zero.
    #[test]
    fn equal_rows_do_not_cancel_in_the_accumulator() {
        let hash = blake3::keyed_hash(&KEY, b"row");
        let mut sum = [0; 4];
        add_mod_2_256(&mut sum, hash.as_bytes());
        add_mod_2_256(&mut sum, hash.as_bytes());
        assert_ne!(sum, [0; 4]);

        let pairs = |a: &str, b: &str| {
            digest(
                &one_string(),
                &[vec![str(a)], vec![str(a)], vec![str(b)], vec![str(b)]],
            )
        };
        assert_ne!(
            pairs("a", "b"),
            pairs("c", "d"),
            "two results of the same count made of cancelling pairs differ"
        );
    }

    #[test]
    fn the_sum_carries_across_limbs_and_wraps_at_2_256() {
        let mut one = [0u8; 32];
        one[0] = 1;
        let mut sum = [u64::MAX, 0, 0, 0];
        add_mod_2_256(&mut sum, &one);
        assert_eq!(sum, [0, 1, 0, 0]);
        let mut sum = [u64::MAX; 4];
        add_mod_2_256(&mut sum, &one);
        assert_eq!(sum, [0; 4]);
        let mut sum = [u64::MAX; 4];
        add_mod_2_256(&mut sum, &[0xff; 32]);
        assert_eq!(sum, [u64::MAX - 1, u64::MAX, u64::MAX, u64::MAX]);
    }

    #[test]
    fn null_empty_and_zero_are_three_results() {
        let strings = one_string();
        let ints = vec![("c", ColumnType::Int64)];
        let digests = [
            digest(&strings, &[vec![Cell::Null]]),
            digest(&strings, &[vec![str("")]]),
            digest(&ints, &[vec![Cell::Int(0)]]),
            digest(&ints, &[vec![Cell::Null]]),
        ];
        for (i, a) in digests.iter().enumerate() {
            for b in &digests[i + 1..] {
                assert_ne!(a, b);
            }
        }

        // One column type for the three cells, so only the cell encoding can
        // tell them apart.
        let cells = [Cell::Null, str(""), Cell::Int(0), Cell::List(vec![])]
            .map(|cell| digest(&strings, &[vec![cell]]));
        assert_ne!(cells[0], cells[1]);
        assert_ne!(cells[0], cells[2]);
        assert_ne!(cells[1], cells[2]);
        assert_ne!(cells[0], cells[3], "NULL is not an empty list");
    }

    #[test]
    fn an_empty_string_and_an_empty_list_differ_by_the_column_type() {
        let list = [("c", ColumnType::List(Box::new(ColumnType::Int64)))];
        assert_ne!(
            digest(&one_string(), &[vec![str("")]]),
            digest(&list, &[vec![Cell::List(Vec::new())]])
        );
    }

    #[test]
    fn a_null_inside_a_list_holds_its_position() {
        let columns = vec![("c", ColumnType::List(Box::new(ColumnType::Int64)))];
        let list = |items: Vec<Option<i64>>| digest(&columns, &[vec![Cell::List(items)]]);
        assert_ne!(list(vec![None, Some(1)]), list(vec![Some(1), None]));
        assert_ne!(list(vec![None, Some(1)]), list(vec![Some(1)]));
        assert_ne!(list(vec![None]), list(vec![]));
        assert_ne!(list(vec![None]), list(vec![Some(0)]));
    }

    #[test]
    fn cells_do_not_run_together() {
        let columns = vec![("a", ColumnType::String), ("b", ColumnType::String)];
        let whole = |a: &str, b: &str| digest(&columns, &[vec![str(a), str(b)]]);
        assert_ne!(whole("ab", "c"), whole("a", "bc"));
        // A string holding the presence byte: without lengths both rows are
        // the bytes 1 a 1 b 1.
        assert_ne!(whole("a\u{1}b", ""), whole("a", "b\u{1}"));
    }

    #[test]
    fn floats_are_told_apart_by_their_bits() {
        let columns = vec![("c", ColumnType::Float64)];
        let of = |bits: u64| digest(&columns, &[vec![Cell::Float(bits)]]);
        assert_ne!(of(0.0f64.to_bits()), of((-0.0f64).to_bits()));
        assert_ne!(of(0x7ff8_0000_0000_0000), of(0x7ff8_0000_0000_0001));
    }

    #[test]
    fn names_types_and_column_order_are_part_of_the_result() {
        let row = [vec![Cell::Int(1), Cell::Int(1)]];
        let base = digest(&[("a", ColumnType::Int64), ("b", ColumnType::Int64)], &row);
        for other in [
            vec![("b", ColumnType::Int64), ("a", ColumnType::Int64)],
            vec![("a", ColumnType::Int64), ("c", ColumnType::Int64)],
            vec![("a", ColumnType::Int64), ("b", ColumnType::UInt64)],
        ] {
            assert_ne!(base, digest(&other, &row), "{other:?}");
        }
        let at = |unit, zone: Option<&str>| {
            digest(
                &[(
                    "a",
                    ColumnType::Timestamp {
                        unit,
                        zone: zone.map(str::to_string),
                    },
                )],
                &[vec![Cell::Int(1)]],
            )
        };
        let nanos = at(DigestTimeUnit::Nanosecond, None);
        assert_ne!(nanos, at(DigestTimeUnit::Second, None));
        assert_ne!(nanos, at(DigestTimeUnit::Nanosecond, Some("UTC")));
    }

    #[test]
    fn the_key_changes_the_digest() {
        let row = [vec![str("r")]];
        assert_ne!(
            digest_with([1; 32], &one_string(), &row),
            digest_with([2; 32], &one_string(), &row)
        );
    }

    /// The bytes `v1` is defined as, built by hand: a change to the encoding
    /// that leaves every property above intact still fails here, and has to
    /// take a new version.
    #[test]
    fn the_v1_encoding_is_pinned() {
        let columns = vec![("n", ColumnType::Int64), ("s", ColumnType::String)];
        let rows = [vec![Cell::Int(-2), str("hi")], vec![Cell::Null, Cell::Null]];

        let mut header = vec![2, 0, 0, 0];
        header.extend_from_slice(&[1, 0, 0, 0, b'n', 5]);
        header.extend_from_slice(&[1, 0, 0, 0, b's', 23]);
        let mut first = vec![1];
        first.extend_from_slice(&(-2i64).to_le_bytes());
        first.extend_from_slice(&[1, 2, 0, 0, 0, b'h', b'i']);
        let mut sum = [0; 4];
        for row in [first.as_slice(), &[0, 0]] {
            add_mod_2_256(&mut sum, blake3::keyed_hash(&KEY, row).as_bytes());
        }
        let mut whole = b"v1".to_vec();
        whole.extend_from_slice(blake3::keyed_hash(&KEY, &header).as_bytes());
        whole.extend_from_slice(&2u64.to_le_bytes());
        for limb in sum {
            whole.extend_from_slice(&limb.to_le_bytes());
        }
        assert_eq!(
            digest(&columns, &rows),
            *blake3::keyed_hash(&KEY, &whole).as_bytes()
        );
    }

    /// Every type tag, as `docs/guides/audit.md` lists them.
    #[test]
    fn the_v1_type_tags_are_pinned() {
        use DigestTimeUnit::{Microsecond, Millisecond, Nanosecond, Second};
        let boxed = |ty| Box::new(ty);
        let tags: Vec<(ColumnType, Vec<u8>)> = vec![
            (ColumnType::Null, vec![0]),
            (ColumnType::Bool, vec![1]),
            (ColumnType::Int8, vec![2]),
            (ColumnType::Int16, vec![3]),
            (ColumnType::Int32, vec![4]),
            (ColumnType::Int64, vec![5]),
            (ColumnType::UInt8, vec![6]),
            (ColumnType::UInt16, vec![7]),
            (ColumnType::UInt32, vec![8]),
            (ColumnType::UInt64, vec![9]),
            (ColumnType::Float16, vec![10]),
            (ColumnType::Float32, vec![11]),
            (ColumnType::Float64, vec![12]),
            (
                ColumnType::Decimal {
                    bytes: 16,
                    precision: 38,
                    scale: -2,
                },
                vec![13, 16, 38, 0xFE],
            ),
            (ColumnType::Date32, vec![14]),
            (ColumnType::Date64, vec![15]),
            (ColumnType::Time32(Second), vec![16, 0]),
            (ColumnType::Time64(Microsecond), vec![17, 2]),
            (
                ColumnType::Timestamp {
                    unit: Nanosecond,
                    zone: None,
                },
                vec![18, 3, 0],
            ),
            (
                ColumnType::Timestamp {
                    unit: Nanosecond,
                    zone: Some("Z".to_string()),
                },
                vec![18, 3, 1, 1, 0, 0, 0, b'Z'],
            ),
            (ColumnType::Duration(Millisecond), vec![19, 1]),
            (ColumnType::IntervalYearMonth, vec![20]),
            (ColumnType::IntervalDayTime, vec![21]),
            (ColumnType::IntervalMonthDayNano, vec![22]),
            (ColumnType::String, vec![23]),
            (ColumnType::Bytes, vec![24]),
            (ColumnType::List(boxed(ColumnType::Bool)), vec![25, 1]),
            (
                ColumnType::Map {
                    key: boxed(ColumnType::String),
                    value: boxed(ColumnType::Int64),
                },
                vec![26, 23, 5],
            ),
            (
                ColumnType::Struct(vec![("f".to_string(), ColumnType::Bool)]),
                vec![27, 1, 0, 0, 0, 1, 0, 0, 0, b'f', 1],
            ),
        ];
        for (ty, want) in tags {
            let mut got = Vec::new();
            ty.encode(&mut got).expect("encodes");
            assert_eq!(got, want, "{ty:?}");
        }
    }

    #[test]
    fn a_row_that_fails_to_encode_is_not_added() {
        let mut digester = ResultDigester::new(KEY, &one_string()).expect("header");
        digester
            .row(|out| {
                out.null();
                Err(ResultEncodeError::TooLong { len: 9 })
            })
            .expect_err("the cell's error comes back");
        assert_eq!(digester.rows(), 0);
        assert_eq!(digester.finish(), digest(&one_string(), &[]));
    }

    /// One column's type and `rows` cells of it. A cell of another type would
    /// be no result: an empty string and an empty list have the same bytes,
    /// and only the header's type tag tells them apart.
    fn column(rows: usize) -> impl Strategy<Value = (ColumnType, Vec<Cell>)> {
        let of = move |ty: ColumnType, value: BoxedStrategy<Cell>| {
            let cell = prop_oneof![1 => Just(Cell::Null), 4 => value];
            (Just(ty), proptest::collection::vec(cell, rows)).boxed()
        };
        prop_oneof![
            of(ColumnType::Int64, any::<i64>().prop_map(Cell::Int).boxed()),
            of(
                ColumnType::Float64,
                any::<u64>().prop_map(Cell::Float).boxed()
            ),
            of(ColumnType::String, "[a-c]{0,3}".prop_map(Cell::Str).boxed()),
            of(
                ColumnType::List(Box::new(ColumnType::Int64)),
                proptest::collection::vec(proptest::option::of(any::<i64>()), 0..3)
                    .prop_map(Cell::List)
                    .boxed(),
            ),
        ]
    }

    proptest! {
        #[test]
        fn a_permutation_keeps_the_digest_and_a_changed_row_does_not(
            (types, extra, rows, shuffled) in (2usize..13)
                .prop_flat_map(|rows| (column(rows), column(rows)))
                .prop_flat_map(|((a, left), (b, right))| {
                    let mut rows: Vec<Vec<Cell>> =
                        left.into_iter().zip(right).map(|(l, r)| vec![l, r]).collect();
                    let extra = rows.pop();
                    (Just((a, b)), Just(extra), Just(rows.clone()), Just(rows).prop_shuffle())
                }),
        ) {
            let columns = vec![("a", types.0), ("b", types.1)];
            let extra = extra.expect("at least two rows");
            let base = digest(&columns, &rows);
            prop_assert_eq!(base, digest(&columns, &shuffled));

            let mut changed = rows.clone();
            if changed[0] != extra {
                changed[0] = extra;
                prop_assert_ne!(base, digest(&columns, &changed));
            }
        }
    }
}
