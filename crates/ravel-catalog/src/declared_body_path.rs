//! Declared log body paths (ADR-5699 decisions 2 and 5): the declaration, the
//! rules a new one is held to, and the reserved name a body column has outside
//! the RLOG FIELD_DIR.
//!
//! The log flush of `ravel-ingest` reads the declaration, and looks for the
//! reserved name in the tenant's indexed-field list. The query path of
//! `ravel-server` reads the declaration for the columns of `logs`. No fold reads
//! either.

use std::collections::{HashMap, HashSet};

use crate::tenant_config::{
    DeclaredColumnType, DeclaredTypedColumn, FIXED_LOGS_SQL_COLUMNS, RESERVED_COLUMN_PREFIX,
    StorageLayoutWrite, TENANT_CONFIG_BODY_PATH_WRITER_VERSION, TENANT_CONFIG_FORMAT_VERSION,
};

/// The most body paths a tenant may declare (ADR-5699 decision 2).
pub const MAX_BODY_PATHS: usize = 64;

/// The most keys a declared body path may have. Each key opens one JSON
/// object, so a longer limit than the body scanner's nesting depth would admit
/// paths that are null in every body.
pub const MAX_BODY_PATH_KEYS: usize = 32;

const _: () = assert!(MAX_BODY_PATH_KEYS <= ravel_logseg::body_path::MAX_BODY_JSON_DEPTH as usize);

/// The prefix of every [`body_column_name`], inside [`RESERVED_COLUMN_PREFIX`],
/// which a new attribute declaration may not start with.
pub const BODY_COLUMN_PREFIX: &str = ravel_logseg::body_path::BODY_COLUMN_PREFIX;

/// The longest [`body_column_name`], in bytes: the longest field name a KEY_IDX
/// section holds.
pub const MAX_BODY_COLUMN_NAME_LEN: usize = ravel_codec::key_idx::KEY_IDX_MAX_NAME_LEN;

/// One declared log body path: a field inside a JSON log body that gets a typed
/// logs SQL column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredBodyPath {
    /// The object keys from the outermost to the value. A key may contain any
    /// character, a dot included.
    pub path: Vec<String>,
    /// The declared type. [`DeclaredColumnType::Bytes`] is refused: JSON has no
    /// bytes token.
    pub ty: DeclaredColumnType,
    /// The SQL column name, verbatim.
    pub name: String,
}

/// A refused body path declaration, or a stored one that names no usable
/// column.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum BodyPathError {
    /// More than [`MAX_BODY_PATHS`] paths.
    #[error("{count} declared body paths exceed the limit of {max} per tenant")]
    TooManyBodyPaths { count: usize, max: usize },
    /// A path with no keys.
    #[error("a declared body path has no keys: it needs at least one object key")]
    EmptyPath,
    /// A path with an empty key.
    #[error("declared body path {path:?} has an empty key")]
    EmptyPathKey { path: Vec<String> },
    /// A path with more than [`MAX_BODY_PATH_KEYS`] keys.
    #[error("a declared body path of {count} keys exceeds the limit of {max}")]
    TooManyPathKeys { count: usize, max: usize },
    /// A path whose [`body_column_name`] is over [`MAX_BODY_COLUMN_NAME_LEN`].
    #[error(
        "declared body path {path:?} is too long: its reserved column name would be {len} bytes, \
         over the limit of {max}"
    )]
    PathTooLong {
        path: Vec<String>,
        len: usize,
        max: usize,
    },
    /// A declared type JSON has no token for.
    #[error(
        "declared body path {path:?} is declared {ty:?}: a body path is str, i64 or bool, \
         because JSON has no token for another declarable type"
    )]
    UnsupportedType {
        path: Vec<String>,
        ty: DeclaredColumnType,
    },
    /// A stored declaration with the `UNSPECIFIED` type or one this build does
    /// not know.
    #[error("stored body path {path:?} has an invalid type {got}: it must name str, i64 or bool")]
    InvalidStoredType { path: Vec<String>, got: i32 },
    /// The same path twice with the same type.
    #[error("body path {path:?} is declared more than once")]
    DuplicatePath { path: Vec<String> },
    /// The same path twice with two types.
    #[error(
        "body path {path:?} is declared with two types ({existing:?}, then {conflicting:?}): a \
         path has one declared type, because its reserved column name does not carry the type"
    )]
    ConflictingType {
        path: Vec<String>,
        existing: DeclaredColumnType,
        conflicting: DeclaredColumnType,
    },
    /// An empty SQL column name.
    #[error("declared body path {path:?} has an empty SQL column name")]
    EmptyName { path: Vec<String> },
    /// One SQL column name used by two body paths.
    #[error("SQL column name {name:?} is used by more than one declared body path")]
    DuplicateName { name: String },
    /// A SQL column name that is one of the fixed logs columns.
    #[error("body path SQL column name {name:?} collides with a fixed logs SQL column name")]
    FixedColumnCollision { name: String },
    /// A SQL column name that is also a declared attribute column's key.
    #[error(
        "SQL column name {name:?} names both a declared body path and a declared typed attribute \
         column in this tenant's config record: remove one or give the body path another name"
    )]
    AttributeColumnCollision { name: String },
    /// A SQL column name starting with [`RESERVED_COLUMN_PREFIX`].
    #[error(
        "body path SQL column name {name:?} starts with the reserved prefix \
         {RESERVED_COLUMN_PREFIX:?}, which names Ravel's own synthetic columns"
    )]
    ReservedPrefix { name: String },
    /// A body path was declared, or reached a config write, without
    /// [`StorageLayoutWrite::ReadersRolledOut`].
    #[error(
        "cannot declare a body path without the readers-rolled-out opt-in: this build's config \
         record writer stamps format_version {TENANT_CONFIG_FORMAT_VERSION} by default, and a \
         body path needs a version-{TENANT_CONFIG_BODY_PATH_WRITER_VERSION} record, which a \
         reader from a release that predates version {TENANT_CONFIG_BODY_PATH_WRITER_VERSION} \
         refuses. Declare it with TenantConfig::set_body_paths given \
         StorageLayoutWrite::ReadersRolledOut, and only once every process reading this bucket \
         runs a release whose reader accepts version {TENANT_CONFIG_BODY_PATH_WRITER_VERSION} \
         (ADR-0066 R1)"
    )]
    WriterCannotEmit,
}

/// The name a body path's column has where a column is known by name and type
/// only: declared-column stamps in commit records, `.cstat` entries and KEY_IDX
/// fields (ADR-5699 decision 5). It is [`BODY_COLUMN_PREFIX`], then the name the
/// column has in the RLOG FIELD_DIR
/// ([`encode_body_path`](ravel_logseg::body_path::encode_body_path)): for each
/// key its length in bytes in decimal, a colon and the key. `["user", "id"]` is
/// `__ravel_body:4:user2:id` and `["user.id"]` is `__ravel_body:7:user.id`.
/// FIELD_DIR needs no prefix, because its origin byte says what an entry is.
///
/// The length says where a key ends whatever it contains, so two paths never
/// share a name. An empty path or key is refused, and a path whose name would be
/// over [`MAX_BODY_COLUMN_NAME_LEN`] is refused with
/// [`BodyPathError::PathTooLong`], never shortened or hashed.
pub fn body_column_name<K: AsRef<str>>(path: &[K]) -> Result<String, BodyPathError> {
    let owned = || path.iter().map(|k| k.as_ref().to_string()).collect();
    if path.is_empty() {
        return Err(BodyPathError::EmptyPath);
    }
    if path.iter().any(|key| key.as_ref().is_empty()) {
        return Err(BodyPathError::EmptyPathKey { path: owned() });
    }
    let name = format!(
        "{BODY_COLUMN_PREFIX}{}",
        ravel_logseg::body_path::encode_body_path(path)
    );
    if name.len() > MAX_BODY_COLUMN_NAME_LEN {
        return Err(BodyPathError::PathTooLong {
            path: owned(),
            len: name.len(),
            max: MAX_BODY_COLUMN_NAME_LEN,
        });
    }
    Ok(name)
}

/// Whether `name` is under the prefix reserved for [`body_column_name`]. An
/// attribute key stored before the prefix was reserved can be too.
pub fn is_body_column_name(name: &str) -> bool {
    name.starts_with(BODY_COLUMN_PREFIX)
}

/// The rules a new declaration list is held to, `attributes` being the record's
/// own declared attribute columns. Attribute columns a server declares by flag
/// are not in the record, so a collision with one is not seen here.
pub fn validate_body_paths(
    paths: &[DeclaredBodyPath],
    attributes: &[DeclaredTypedColumn],
) -> Result<(), BodyPathError> {
    if paths.len() > MAX_BODY_PATHS {
        return Err(BodyPathError::TooManyBodyPaths {
            count: paths.len(),
            max: MAX_BODY_PATHS,
        });
    }
    for declared in paths {
        if declared.path.len() > MAX_BODY_PATH_KEYS {
            return Err(BodyPathError::TooManyPathKeys {
                count: declared.path.len(),
                max: MAX_BODY_PATH_KEYS,
            });
        }
        body_column_name(&declared.path)?;
    }
    validate_stored_body_paths(paths, attributes)
}

/// The rules a stored list is held to when it is read: every rule of
/// [`validate_body_paths`] except the three size limits, so a record a build
/// with higher limits wrote still resolves.
pub(crate) fn validate_stored_body_paths(
    paths: &[DeclaredBodyPath],
    attributes: &[DeclaredTypedColumn],
) -> Result<(), BodyPathError> {
    let attributes: HashSet<&str> = attributes.iter().map(|c| c.key.as_str()).collect();
    let mut types: HashMap<&[String], DeclaredColumnType> = HashMap::new();
    let mut names: HashSet<&str> = HashSet::new();
    for DeclaredBodyPath { path, ty, name } in paths {
        if path.is_empty() {
            return Err(BodyPathError::EmptyPath);
        }
        if path.iter().any(String::is_empty) {
            return Err(BodyPathError::EmptyPathKey { path: path.clone() });
        }
        match ty {
            DeclaredColumnType::Str | DeclaredColumnType::I64 | DeclaredColumnType::Bool => {}
            DeclaredColumnType::Bytes => {
                return Err(BodyPathError::UnsupportedType {
                    path: path.clone(),
                    ty: *ty,
                });
            }
        }
        match types.insert(path, *ty) {
            Some(existing) if existing == *ty => {
                return Err(BodyPathError::DuplicatePath { path: path.clone() });
            }
            Some(existing) => {
                return Err(BodyPathError::ConflictingType {
                    path: path.clone(),
                    existing,
                    conflicting: *ty,
                });
            }
            None => {}
        }
        if name.is_empty() {
            return Err(BodyPathError::EmptyName { path: path.clone() });
        }
        if FIXED_LOGS_SQL_COLUMNS.contains(&name.as_str()) {
            return Err(BodyPathError::FixedColumnCollision { name: name.clone() });
        }
        if name.starts_with(RESERVED_COLUMN_PREFIX) {
            return Err(BodyPathError::ReservedPrefix { name: name.clone() });
        }
        if attributes.contains(name.as_str()) {
            return Err(BodyPathError::AttributeColumnCollision { name: name.clone() });
        }
        if !names.insert(name) {
            return Err(BodyPathError::DuplicateName { name: name.clone() });
        }
    }
    Ok(())
}

/// One body path exactly as the record stores it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredBodyPath {
    pub(crate) path: Vec<String>,
    /// The proto type value, unvalidated.
    pub(crate) ty: i32,
    pub(crate) name: String,
}

/// A tenant's declared body paths exactly as the record stores them,
/// unvalidated. Opaque: read them through
/// [`TenantConfig::body_paths`](crate::TenantConfig::body_paths), change them
/// only through
/// [`TenantConfig::set_body_paths`](crate::TenantConfig::set_body_paths) and
/// [`TenantConfig::remove_body_path`](crate::TenantConfig::remove_body_path).
#[derive(Debug, Clone, Eq, Default)]
pub struct StoredBodyPaths {
    pub(crate) entries: Vec<StoredBodyPath>,
    /// The opt-in the entries were produced under; `Disabled` when there are
    /// none.
    pub(crate) write: StorageLayoutWrite,
    /// Whether a setter produced this list. Without it a write keeps the list of
    /// the record it replaces. Not in the record, so not part of equality.
    pub(crate) from_setter: bool,
}

impl PartialEq for StoredBodyPaths {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries && self.write == other.write
    }
}

impl StoredBodyPaths {
    pub(crate) fn new(entries: Vec<StoredBodyPath>, write: StorageLayoutWrite) -> Self {
        let write = if entries.is_empty() {
            StorageLayoutWrite::Disabled
        } else {
            write
        };
        StoredBodyPaths {
            entries,
            write,
            from_setter: false,
        }
    }

    /// Whether the record carries field 16, which stamps it
    /// [`TENANT_CONFIG_BODY_PATH_WRITER_VERSION`].
    pub(crate) fn is_set(&self) -> bool {
        !self.entries.is_empty()
    }

    /// Refuse a list that was not produced under the opt-in.
    pub(crate) fn check_opted_in(&self) -> Result<(), BodyPathError> {
        if self.is_set() && self.write == StorageLayoutWrite::Disabled {
            return Err(BodyPathError::WriterCannotEmit);
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    use crate::tenant_config::validate_typed_attr_columns;

    fn declared(path: &[&str], ty: DeclaredColumnType, name: &str) -> DeclaredBodyPath {
        DeclaredBodyPath {
            path: path.iter().map(|k| k.to_string()).collect(),
            ty,
            name: name.into(),
        }
    }

    fn str_path(path: &[&str], name: &str) -> DeclaredBodyPath {
        declared(path, DeclaredColumnType::Str, name)
    }

    fn owned(path: &[&str]) -> Vec<String> {
        path.iter().map(|k| k.to_string()).collect()
    }

    fn check(paths: &[DeclaredBodyPath]) -> Result<(), BodyPathError> {
        validate_body_paths(paths, &[])
    }

    #[test]
    fn str_i64_and_bool_body_paths_are_accepted() {
        let paths = [
            declared(&["a"], DeclaredColumnType::Str, "a"),
            declared(&["b.c", "d"], DeclaredColumnType::I64, "b.c"),
            declared(&["b", "c.d"], DeclaredColumnType::Bool, "B"),
        ];
        assert_eq!(check(&paths), Ok(()));
    }

    #[test]
    fn a_bytes_body_path_is_refused() {
        assert_eq!(
            check(&[declared(&["a"], DeclaredColumnType::Bytes, "a")]),
            Err(BodyPathError::UnsupportedType {
                path: owned(&["a"]),
                ty: DeclaredColumnType::Bytes,
            })
        );
    }

    #[test]
    fn an_empty_body_path_is_refused() {
        assert_eq!(check(&[str_path(&[], "a")]), Err(BodyPathError::EmptyPath));
    }

    #[test]
    fn an_empty_body_path_key_is_refused_at_any_position() {
        for path in [&[""][..], &["", "a"], &["a", ""], &["a", "", "b"]] {
            assert_eq!(
                check(&[str_path(path, "a")]),
                Err(BodyPathError::EmptyPathKey { path: owned(path) })
            );
        }
    }

    /// 32 keys is the limit, and a path that long fits the reserved name.
    #[test]
    fn a_body_path_of_32_keys_is_accepted_and_33_refused() {
        assert_eq!(MAX_BODY_PATH_KEYS, 32);
        assert_eq!(check(&[str_path(&["k"; 32], "a")]), Ok(()));
        assert_eq!(
            check(&[str_path(&["k"; 33], "a")]),
            Err(BodyPathError::TooManyPathKeys { count: 33, max: 32 })
        );
    }

    /// The reserved name is `__ravel_body:` (13 bytes), `111:` (4) and the key,
    /// so a single key of 111 bytes gives a name of exactly 128. Bytes are
    /// counted, not characters.
    #[test]
    fn a_body_path_whose_reserved_name_is_128_bytes_is_accepted_and_129_refused() {
        assert_eq!(MAX_BODY_COLUMN_NAME_LEN, 128);
        let at_limit = "k".repeat(111);
        assert_eq!(check(&[str_path(&[&at_limit], "a")]), Ok(()));
        assert_eq!(
            body_column_name(&[&at_limit]).map(|name| name.len()),
            Ok(128)
        );
        for over in ["k".repeat(112), format!("{}\u{e9}", "k".repeat(110))] {
            assert_eq!(
                check(&[str_path(&[&over], "a")]),
                Err(BodyPathError::PathTooLong {
                    path: vec![over.clone()],
                    len: 129,
                    max: 128,
                })
            );
        }
    }

    #[test]
    fn a_duplicate_body_path_is_refused() {
        assert_eq!(
            check(&[str_path(&["a", "b"], "x"), str_path(&["a", "b"], "y")]),
            Err(BodyPathError::DuplicatePath {
                path: owned(&["a", "b"])
            })
        );
    }

    #[test]
    fn one_body_path_with_two_types_is_refused() {
        assert_eq!(
            check(&[
                str_path(&["a", "b"], "x"),
                declared(&["a", "b"], DeclaredColumnType::I64, "y"),
            ]),
            Err(BodyPathError::ConflictingType {
                path: owned(&["a", "b"]),
                existing: DeclaredColumnType::Str,
                conflicting: DeclaredColumnType::I64,
            })
        );
    }

    #[test]
    fn one_sql_name_for_two_body_paths_is_refused() {
        assert_eq!(
            check(&[str_path(&["a"], "x"), str_path(&["b"], "x")]),
            Err(BodyPathError::DuplicateName { name: "x".into() })
        );
    }

    #[test]
    fn an_empty_sql_name_is_refused() {
        assert_eq!(
            check(&[str_path(&["a"], "")]),
            Err(BodyPathError::EmptyName {
                path: owned(&["a"])
            })
        );
    }

    #[test]
    fn a_sql_name_equal_to_a_fixed_logs_column_is_refused() {
        for name in FIXED_LOGS_SQL_COLUMNS {
            assert_eq!(
                check(&[str_path(&["a"], name)]),
                Err(BodyPathError::FixedColumnCollision { name: name.into() })
            );
        }
    }

    #[test]
    fn a_sql_name_equal_to_a_declared_attribute_column_is_refused() {
        let attributes = [DeclaredTypedColumn {
            key: "user.id".into(),
            ty: DeclaredColumnType::I64,
        }];
        assert_eq!(
            validate_body_paths(&[str_path(&["user", "id"], "user.id")], &attributes),
            Err(BodyPathError::AttributeColumnCollision {
                name: "user.id".into()
            })
        );
        assert_eq!(
            validate_body_paths(&[str_path(&["user", "id"], "user_id")], &attributes),
            Ok(())
        );
    }

    #[test]
    fn a_sql_name_with_the_reserved_prefix_is_refused() {
        for name in ["__ravel_", "__ravel_x", "__ravel_body:1:a"] {
            assert_eq!(
                check(&[str_path(&["a"], name)]),
                Err(BodyPathError::ReservedPrefix { name: name.into() })
            );
        }
    }

    #[test]
    fn body_column_names_are_length_prefixed_keys_under_the_sub_prefix() {
        for (path, name) in [
            (&["user", "id"][..], "__ravel_body:4:user2:id"),
            (&["user.id"], "__ravel_body:7:user.id"),
            (&["2:id"], "__ravel_body:4:2:id"),
            (&["\u{e9}"], "__ravel_body:2:\u{e9}"),
        ] {
            assert_eq!(body_column_name(path).as_deref(), Ok(name));
            assert!(is_body_column_name(name));
        }
        for name in ["user.id", "__ravel_x", "__ravel_body", "__Ravel_body:1:a"] {
            assert!(!is_body_column_name(name), "{name}");
        }
    }

    /// Keys that would run together under a naive encoding: separators, digits,
    /// colons, the prefix itself, multi-byte characters and arbitrary text.
    fn arb_key() -> impl Strategy<Value = String> {
        prop_oneof![
            4 => "[a.:12]{1,4}",
            1 => Just(BODY_COLUMN_PREFIX.to_string()),
            1 => Just(format!("{BODY_COLUMN_PREFIX}1:a")),
            1 => Just(" ".to_string()),
            1 => Just("\0".to_string()),
            2 => "\\PC{1,6}",
        ]
    }

    /// Two paths that are often the same characters cut into keys at different
    /// places.
    fn arb_path_pair() -> impl Strategy<Value = (Vec<String>, Vec<String>)> {
        let path = || proptest::collection::vec(arb_key(), 1..6);
        let recut = |(path, separator, cut): (Vec<String>, &str, usize)| {
            let joined: Vec<char> = path.join(separator).chars().collect();
            let cut = cut % joined.len();
            let mut other: Vec<String> = [&joined[..cut], &joined[cut..]]
                .iter()
                .map(|part| part.iter().collect::<String>())
                .collect();
            other.retain(|key| !key.is_empty());
            (path, other)
        };
        prop_oneof![
            (path(), path()),
            (
                path(),
                prop_oneof![Just(""), Just("."), Just(":")],
                any::<usize>()
            )
                .prop_map(recut),
        ]
    }

    proptest! {
        /// Two paths have the same reserved name exactly when they are the same
        /// path; a path with an empty key has none; and an attribute key equal
        /// to a reserved name is refused.
        #[test]
        fn body_column_name_is_injective((a, b) in arb_path_pair(), at in 0usize..6) {
            let (name_a, name_b) = (body_column_name(&a), body_column_name(&b));
            if let (Ok(name_a), Ok(name_b)) = (&name_a, &name_b) {
                prop_assert_eq!(name_a == name_b, a == b, "{:?} {:?}", a, b);
            }
            if let Ok(name) = name_a {
                prop_assert!(is_body_column_name(&name));
                prop_assert!(name.len() <= MAX_BODY_COLUMN_NAME_LEN);
                let attribute = DeclaredTypedColumn { key: name, ty: DeclaredColumnType::Str };
                prop_assert!(validate_typed_attr_columns(&[attribute]).is_err());
            }
            let mut with_empty = a;
            with_empty.insert(at.min(with_empty.len()), String::new());
            prop_assert_eq!(
                body_column_name(&with_empty),
                Err(BodyPathError::EmptyPathKey { path: with_empty.clone() })
            );
        }
    }
}
