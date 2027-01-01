//! Per-tenant typed columns for the `logs` table: attributes (ADR-0090) and log
//! body paths (ADR-5699).
//!
//! The `logs` SQL table exposes every attribute through one merged
//! `attrs: Map(Utf8, Utf8)` column ([`crate::logs_schema`]), so every numeric
//! or boolean predicate over an attribute is a `CAST(attrs['k'] AS ...)` over a
//! stringified value and no typed comparison is possible at all. ADR-0090 lets
//! an operator *declare* a per-tenant set of attribute keys as native typed
//! columns, appended after `attrs`, so the same value reads back as a real
//! `Int64`/`Boolean`/`Binary` Arrow column, or, for a `Str` column,
//! `Dictionary(Int32, Utf8)` (ADR-0099 decision 5).
//!
//! This module owns the query-side contract only: the [`DeclaredColumnSource`]
//! trait a plan resolves its declared columns from (ADR-0090 decision 2), the
//! [`DeclaredColumn`]/[`DeclaredType`] value types, and a
//! [`StaticDeclaredColumns`] test implementation so this crate's own tests do
//! not depend on `ravel-server`. The real cache-aside, `TenantConfig`-backed
//! implementation lives in `services/ravel-server` (a following wave, #302);
//! this crate is built and tested entirely against [`StaticDeclaredColumns`].
//!
//! # Four declarable types, not five (ADR-0090 decision 1)
//!
//! [`DeclaredType`] has exactly the four non-float, non-nested variants of
//! [`ravel_logseg::record::FieldType`]: `Str`, `I64`, `Bool`, `Bytes`. `f64` is
//! deferred: a declared float aggregate is order-sensitive
//! (ADR-0013/ADR-0022), which this ADR does not solve ahead of #277. Date and
//! timestamp declared columns are likewise deferred (they need a lifting rule
//! from `i64` storage plus a declared unit). The four types here all aggregate
//! exactly under any partitioning, so `SUM`/`COUNT`/`MIN`/`MAX`/`AVG` over a
//! declared `i64` column need none of that machinery.

use std::sync::Arc;

use async_trait::async_trait;
use ravel_logseg::body_path::BodyPathType;
use ravel_types::TenantHash;

/// One of the four logical types a declared attribute column can take
/// (ADR-0090 decision 1), matching [`ravel_logseg::record::FieldType`]'s four
/// non-float, non-nested variants. `f64`, date, and timestamp are deferred; see
/// the module docs.
///
/// The Arrow type each variant maps to is `declared_arrow_type` in
/// `crate::logs_schema`. That mapping is a wire contract, not a free choice of
/// in-memory representation: `Str` reaching a client as
/// `Dictionary(Int32, Utf8)` is what ADR-0099 decision 5 fixes. Grouping is
/// separate. `Dictionary` is in none of DataFusion's specialized `GroupValues`
/// arms, so a `GROUP BY` over a `Str` column would fall to the `RowConverter`
/// path, whose decode is bounded by `i32::MAX` bytes per emitted array (issue
/// #737); [`crate::DictionaryGroupKeysAsViews`] keeps it off that path without
/// changing this mapping.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeclaredType {
    /// A `Str`-typed attribute, projected as Arrow `Dictionary(Int32, Utf8)`
    /// (ADR-0099 decision 5): a dict-encoded page becomes the Arrow dictionary
    /// and its ids with no per-row allocation, and a plain page a degenerate
    /// identity dictionary, so both paths build the one schema DataFusion checks.
    Str,
    /// An `I64`-typed attribute, projected as Arrow `Int64`.
    I64,
    /// A `Bool`-typed attribute, projected as Arrow `Boolean`.
    Bool,
    /// A `Bytes`-typed attribute (including a canonicalized `List`/`Map` value),
    /// projected as Arrow `Binary`.
    Bytes,
}

/// Where a declared column's values come from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeclaredSource {
    /// The attribute whose key is the column's SQL name.
    Attribute,
    /// The value at this path of object keys, outermost first, in the JSON log
    /// body (ADR-5699).
    BodyPath(Vec<String>),
}

/// One declared typed column: its SQL name, its logical type, and where its
/// values come from. The SQL name is never mangled: a name containing `.` or
/// uppercase characters requires double-quoting in SQL per DataFusion's
/// identifier rules (ADR-0090 decision 1).
///
/// An attribute column's SQL name *is* its attribute key. A body column's name,
/// path and type are three separate facts, and none of them names an attribute:
/// an attribute of the same name is another column, and its stamps, `.cstat`
/// entries, KEY_IDX field and POSTINGS say nothing about the body column. Look
/// an attribute up with [`attribute_key`](Self::attribute_key), never with
/// `key`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeclaredColumn {
    /// The SQL column name, which for an attribute column is also the
    /// attribute key.
    pub key: String,
    /// The logical type the column carries.
    pub ty: DeclaredType,
    source: DeclaredSource,
}

impl DeclaredColumn {
    /// Build a declared column for the attribute `key` with type `ty`.
    pub fn new(key: impl Into<String>, ty: DeclaredType) -> Self {
        DeclaredColumn {
            key: key.into(),
            ty,
            source: DeclaredSource::Attribute,
        }
    }

    /// Build a column named `name` of the values of type `ty` at body path
    /// `path`.
    pub fn from_body_path(name: impl Into<String>, path: Vec<String>, ty: BodyPathType) -> Self {
        DeclaredColumn {
            key: name.into(),
            ty: match ty {
                BodyPathType::Str => DeclaredType::Str,
                BodyPathType::I64 => DeclaredType::I64,
                BodyPathType::Bool => DeclaredType::Bool,
            },
            source: DeclaredSource::BodyPath(path),
        }
    }

    /// The column's SQL name.
    pub fn name(&self) -> &str {
        &self.key
    }

    pub fn source(&self) -> &DeclaredSource {
        &self.source
    }

    /// The attribute this column reads, `None` for a body column.
    pub fn attribute_key(&self) -> Option<&str> {
        match self.source {
            DeclaredSource::Attribute => Some(&self.key),
            DeclaredSource::BodyPath(_) => None,
        }
    }

    /// The body path this column reads, `None` for an attribute column.
    pub fn body_path(&self) -> Option<&[String]> {
        match &self.source {
            DeclaredSource::Attribute => None,
            DeclaredSource::BodyPath(path) => Some(path),
        }
    }
}

/// The type a body column of type `ty` is extracted at, `None` for `Bytes`,
/// which no body path has.
pub(crate) fn body_path_type(ty: DeclaredType) -> Option<BodyPathType> {
    match ty {
        DeclaredType::Str => Some(BodyPathType::Str),
        DeclaredType::I64 => Some(BodyPathType::I64),
        DeclaredType::Bool => Some(BodyPathType::Bool),
        DeclaredType::Bytes => None,
    }
}

/// The attribute column of `declared` whose key is `key`. A body column of that
/// SQL name is not one.
pub(crate) fn attribute_named<'a>(
    declared: &'a [DeclaredColumn],
    key: &str,
) -> Option<&'a DeclaredColumn> {
    declared.iter().find(|d| d.attribute_key() == Some(key))
}

/// Which `logs` fields a tenant's writers index in KEY_IDX: the declared
/// columns named in its `key_index` declaration, plus `trace_id` when
/// `index_trace_id` is on. An exact-key equality is offered to the KEY_IDX probe
/// only for a field named here, so a column the tenant never asked to index
/// costs no KEY_IDX read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyIndexDeclaration {
    /// Declared attribute keys named in the tenant's `key_index` declaration.
    pub columns: Vec<String>,
    /// Whether the tenant's writers index `trace_id`.
    pub trace_id: bool,
}

/// Query-time source of a tenant's declared typed columns (ADR-0090
/// decision 2).
///
/// Resolved **once per plan**, at the entry point that carries both the tenant
/// and the query's injected `now_ns` (`SqlExecutor::run` for HTTP, Flight's
/// `get_flight_info`), and the resolved `Vec<DeclaredColumn>` is threaded down
/// as a plain parameter; the lower planning functions never call this
/// themselves. The order of the returned list is preserved verbatim as the
/// schema-append order, so it MUST be stable for a given tenant (never
/// re-sorted between a cache refresh and the next plan).
///
/// The real implementation (`ravel-server`, #302) is cache-aside over
/// `TenantConfig`; its result is not a pure function of `(tenant, now_ns)`, so
/// a plan-then-stream transport (Flight SQL) pins the resolved list into its
/// ticket rather than re-resolving at `DoGet`.
#[async_trait]
pub trait DeclaredColumnSource: Send + Sync {
    /// The declared typed columns for `tenant`, resolved as of
    /// `now_ns`. An empty vec means the `logs` table has its zero-declaration
    /// base schema for this tenant.
    async fn declared_columns(&self, tenant: TenantHash, now_ns: i64) -> Vec<DeclaredColumn>;

    /// The fields `tenant`'s writers index in KEY_IDX, resolved as of `now_ns`.
    /// The default indexes nothing, so a source that does not know the
    /// declaration offers no key to the probe.
    async fn key_index(&self, _tenant: TenantHash, _now_ns: i64) -> KeyIndexDeclaration {
        KeyIndexDeclaration::default()
    }
}

/// A fixed declared-column set, ignoring `tenant` and `now_ns` (ADR-0090
/// decision 2's test implementation).
///
/// This is a pure constant source: `declared_columns` returns the same list on
/// every call, so re-resolving it (e.g. at a Flight `DoGet`) is byte-identical
/// to the first resolution. `ravel-sql`'s own tests use it so they never depend
/// on `ravel-server`'s real cache-aside overlay.
#[derive(Clone, Debug, Default)]
pub struct StaticDeclaredColumns {
    columns: Vec<DeclaredColumn>,
    key_index: KeyIndexDeclaration,
}

impl StaticDeclaredColumns {
    /// A source declaring exactly `columns`.
    pub fn new(columns: Vec<DeclaredColumn>) -> Self {
        StaticDeclaredColumns {
            columns,
            key_index: KeyIndexDeclaration::default(),
        }
    }

    /// The same source, also reporting `key_index` as the tenant's KEY_IDX
    /// declaration.
    pub fn with_key_index(mut self, key_index: KeyIndexDeclaration) -> Self {
        self.key_index = key_index;
        self
    }

    /// A source declaring no columns: the `logs` table's zero-declaration base
    /// schema for every tenant. This is the default `SqlExecutor` carries until
    /// a caller installs a real source.
    pub fn empty() -> Self {
        StaticDeclaredColumns::new(Vec::new())
    }
}

#[async_trait]
impl DeclaredColumnSource for StaticDeclaredColumns {
    async fn declared_columns(&self, _tenant: TenantHash, _now_ns: i64) -> Vec<DeclaredColumn> {
        self.columns.clone()
    }

    async fn key_index(&self, _tenant: TenantHash, _now_ns: i64) -> KeyIndexDeclaration {
        self.key_index.clone()
    }
}

/// The default declared-column source a freshly built `SqlExecutor` carries: an
/// empty [`StaticDeclaredColumns`], so `SqlExecutor::new` stays
/// source-compatible and the `logs` table keeps its zero-declaration base
/// schema until a caller installs a real source with
/// [`crate::SqlExecutor::with_declared_column_source`].
pub(crate) fn default_declared_source() -> Arc<dyn DeclaredColumnSource> {
    Arc::new(StaticDeclaredColumns::empty())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn static_source_ignores_tenant_and_now() {
        let src = StaticDeclaredColumns::new(vec![
            DeclaredColumn::new("duration_ms", DeclaredType::I64),
            DeclaredColumn::new("ok", DeclaredType::Bool),
        ]);
        let a = src.declared_columns(TenantHash([1u8; 16]), 10).await;
        let b = src.declared_columns(TenantHash([2u8; 16]), 999).await;
        assert_eq!(a, b, "a static source is a pure constant");
        assert_eq!(a.len(), 2);
        assert_eq!(a[0].key, "duration_ms");
        assert_eq!(a[0].ty, DeclaredType::I64);
    }

    #[tokio::test]
    async fn empty_source_declares_nothing() {
        let src = StaticDeclaredColumns::empty();
        assert!(
            src.declared_columns(TenantHash([0u8; 16]), 0)
                .await
                .is_empty()
        );
        assert_eq!(
            src.key_index(TenantHash([0u8; 16]), 0).await,
            KeyIndexDeclaration::default()
        );
    }

    #[tokio::test]
    async fn static_source_reports_its_key_index_declaration() {
        let decl = KeyIndexDeclaration {
            columns: vec!["status_code".to_owned()],
            trace_id: true,
        };
        let src = StaticDeclaredColumns::empty().with_key_index(decl.clone());
        assert_eq!(src.key_index(TenantHash([3u8; 16]), 7).await, decl);
    }
}
