//! `ravel-cli body-path declare|list|remove` (ADR-5699, issue #5759): a
//! tenant's declared log body paths, field 16 of its config record at
//! `t/<tenant_hash>/config`.
//!
//! The rules and the record belong to `ravel-catalog`: `declare` goes through
//! [`TenantConfig::set_body_paths`], `remove` through
//! [`TenantConfig::remove_body_path`], and both write with
//! [`TenantConfig::write_if_unchanged`] against the version they read, so a
//! refused declaration or a record another writer changed in between writes
//! nothing.
//!
//! A path is a list of keys, given as repeated `--key` flags or as one JSON
//! array, never as a dotted string: a key may contain a dot.
//!
//! The ingest log flush extracts a declared path only while `rlog` is active at
//! version 6, and `maintain migrate --body-paths` adds the column to stored
//! objects. A `logs` query reads the column where an object has it and the body
//! text where it does not.

use std::io::Write;
use std::sync::Arc;

use ravel_catalog::{
    BodyPathError, DeclaredBodyPath, DeclaredColumnType, StorageLayoutWrite,
    TENANT_CONFIG_BODY_PATH_WRITER_VERSION, TenantConfig, TenantConfigSetOutcome,
    TenantLifecycleState, read_config,
};
use ravel_object_store::ObjectStoreBackend;
use ravel_types::TenantId;

use crate::typed_attr_column::spelling;

/// The path of a `declare`: exactly one of the two forms.
#[derive(Debug, Clone, clap::Args)]
#[group(required = true, multiple = false)]
pub struct PathArg {
    /// One object key of the path, taken as is; repeat it from the outermost
    /// key to the value. `--key user --key id` is the field `id` of the object
    /// `user`, and `--key user.id` is one key with a dot in it. The command
    /// takes exactly one of `--key` and `--path-json`.
    #[arg(long = "key", value_name = "KEY", allow_hyphen_values = true)]
    pub keys: Vec<String>,
    /// The whole path as a JSON array of strings, e.g. `["user","id"]`, in place
    /// of `--key`.
    #[arg(long, value_name = "JSON")]
    pub path_json: Option<String>,
}

impl PathArg {
    /// The object keys, outermost first.
    pub fn keys(&self) -> anyhow::Result<Vec<String>> {
        match &self.path_json {
            None => Ok(self.keys.clone()),
            Some(json) => serde_json::from_str(json).map_err(|e| {
                anyhow::anyhow!(
                    "invalid --path-json {json:?}: {e}; expected a JSON array of strings such as \
                     [\"user\",\"id\"]"
                )
            }),
        }
    }
}

/// Parse `--type`. A type a body path cannot have is refused by name.
pub fn parse_type(spelled: &str) -> anyhow::Result<DeclaredColumnType> {
    match spelled.trim().to_ascii_lowercase().as_str() {
        "str" => Ok(DeclaredColumnType::Str),
        "i64" => Ok(DeclaredColumnType::I64),
        "bool" => Ok(DeclaredColumnType::Bool),
        // The catalog refuses it with the reason.
        "bytes" => Ok(DeclaredColumnType::Bytes),
        other => anyhow::bail!("unknown body path type '{other}', expected one of str, i64, bool"),
    }
}

/// `body-path declare`: add one body path to the tenant's declaration.
pub async fn declare_to(
    store: Arc<dyn ObjectStoreBackend>,
    tenant: &str,
    declared: DeclaredBodyPath,
    write: StorageLayoutWrite,
    now_ns: i64,
    out: &mut dyn Write,
) -> anyhow::Result<()> {
    let tenant_hash = TenantId::new(tenant).hash();
    let (mut config, version) = match read_config(store.as_ref(), &tenant_hash).await? {
        Some((config, version)) => (config, Some(version)),
        None => (TenantConfig::new(TenantLifecycleState::Active), None),
    };
    let mut paths = config.body_paths()?;
    let line = path_line(&declared.name, spelling(declared.ty), &declared.path)?;
    paths.push(declared);
    config.set_body_paths(paths, write).map_err(|err| match err {
        BodyPathError::WriterCannotEmit => anyhow::anyhow!(
            "{err}; from this command, pass --readers-rolled-out once every process reading this \
             bucket's tenant config runs such a release"
        ),
        other => other.into(),
    })?;
    let outcome = config
        .write_if_unchanged(store.as_ref(), &tenant_hash, version.as_ref(), now_ns)
        .await?;
    match outcome {
        TenantConfigSetOutcome::Created => writeln!(
            out,
            "created the config record for tenant {tenant} (it had none), with \
             lifecycle_state=active and no override but this command's"
        )?,
        TenantConfigSetOutcome::Updated => {
            writeln!(out, "updated tenant {tenant}'s config record")?
        }
    }
    writeln!(out, "declared body path:\n{line}")?;
    writeln!(
        out,
        "note: the record is now format version {TENANT_CONFIG_BODY_PATH_WRITER_VERSION}. A \
         process on a release that does not read that version refuses it, and this tenant's \
         ingest and lifecycle fail closed there, so roll every reader out first"
    )?;
    writeln!(
        out,
        "note: a declared body path makes a second copy of its values, beside the body text. \
         Over personal data that is a second copy of the personal data, and attribute \
         pseudonymization and attribute erasure predicates do not cover it (ADR-5699 decision 8)"
    )?;
    when_it_applies(out)
}

/// `body-path list`: print the tenant's declared body paths. A stored list that
/// is not usable is printed too, then reported as an error, so the operator sees
/// the name `remove` takes.
pub async fn list_to(
    store: Arc<dyn ObjectStoreBackend>,
    tenant: &str,
    out: &mut dyn Write,
) -> anyhow::Result<()> {
    let tenant_hash = TenantId::new(tenant).hash();
    let config = match read_config(store.as_ref(), &tenant_hash).await? {
        Some((config, _version)) => config,
        None => TenantConfig::new(TenantLifecycleState::Active),
    };
    let count = config.unvalidated_body_paths().count();
    if count == 0 {
        writeln!(out, "tenant {tenant} declares no body paths")?;
        return Ok(());
    }
    writeln!(out, "tenant {tenant} declares {count} body path(s):")?;
    for (name, ty, path) in config.unvalidated_body_paths() {
        let ty = match ty {
            Ok(ty) => spelling(ty).to_string(),
            Err(got) => format!("<invalid type {got}>"),
        };
        writeln!(out, "{}", path_line(name, &ty, path)?)?;
    }
    if let Err(err) = config.body_paths() {
        anyhow::bail!(
            "tenant {tenant}'s stored body paths are not usable: {err}; remove the entry with \
             `body-path remove --tenant {tenant} --name <name>`"
        );
    }
    when_it_applies(out)
}

/// `body-path remove`: remove the declared body path with this SQL column name.
/// Needs no opt-in: the record's version only stays or falls.
pub async fn remove_to(
    store: Arc<dyn ObjectStoreBackend>,
    tenant: &str,
    name: &str,
    now_ns: i64,
    out: &mut dyn Write,
) -> anyhow::Result<()> {
    let tenant_hash = TenantId::new(tenant).hash();
    let undeclared = || {
        anyhow::anyhow!(
            "tenant {tenant} declares no body path with the SQL column name {name:?}; nothing \
             written"
        )
    };
    let (mut config, version) = read_config(store.as_ref(), &tenant_hash)
        .await?
        .ok_or_else(undeclared)?;
    if !config.remove_body_path(name) {
        return Err(undeclared());
    }
    config
        .write_if_unchanged(store.as_ref(), &tenant_hash, Some(&version), now_ns)
        .await?;
    writeln!(
        out,
        "removed body path column {name} from tenant {tenant}'s config record"
    )?;
    Ok(())
}

/// One declaration as `list` and `declare` print it: the SQL name, the type and
/// the path in the form `--path-json` takes.
fn path_line(name: &str, ty: &str, path: &[String]) -> anyhow::Result<String> {
    Ok(format!("  {name}:{ty} {}", serde_json::to_string(path)?))
}

fn when_it_applies(out: &mut dyn Write) -> anyhow::Result<()> {
    writeln!(
        out,
        "note: ingest copies declared body paths into the log objects it writes only while \
         `rlog` is active at version 6 (see `ravel-cli compat status`), and about 60 seconds \
         after a change. `ravel-cli maintain migrate --body-paths` adds the columns to objects \
         already stored. A server serves the new list of columns within about 60 seconds. For an \
         object without a column, a query reads the values from the body text: the same answer, \
         at a higher cost"
    )?;
    Ok(())
}
