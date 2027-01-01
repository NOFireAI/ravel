//! `ravel-cli body-path declare|list|remove` (ADR-5699 decision 9, issue #5759):
//! what the real binary writes to a store, what the server's own loader reads
//! back, and what each refusal leaves behind.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::{Command, Output};
use std::sync::Arc;

use prost::Message;
use ravel_catalog::{
    DeclaredBodyPath, DeclaredColumnType, DeclaredTypedColumn, StorageLayoutWrite, TenantConfig,
    TenantLifecycleState, config_key, read_config_values, set_tenant_config,
};
use ravel_cli::body_path::{declare_to, list_to, remove_to};
use ravel_cli::typed_attr_column::{self, KeyIndexSpec};
use ravel_logseg::body_path::BodyPathType;
use ravel_object_store::gcs::fake::FakeGcs;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions};
use ravel_proto::sys::v1::TenantConfigRecord;
use ravel_server::declared_columns::TenantConfigDeclaredColumns;
use ravel_server::typed_attr_config::TypedAttrColumnConfig;
use ravel_sql::{DeclaredColumn, DeclaredColumnSource, DeclaredType};
use ravel_types::TenantId;

const TENANT: &str = "acme";
const BUCKET: &str = "b";
const ROLLED: StorageLayoutWrite = StorageLayoutWrite::ReadersRolledOut;

fn key() -> String {
    config_key(&TenantId::new(TENANT).hash())
}

fn body_path(path: &[&str], ty: DeclaredColumnType, name: &str) -> DeclaredBodyPath {
    DeclaredBodyPath {
        path: path.iter().map(|k| k.to_string()).collect(),
        ty,
        name: name.to_string(),
    }
}

fn mem() -> Arc<dyn ObjectStoreBackend> {
    Arc::new(MemoryStore::new())
}

async fn config(store: &Arc<dyn ObjectStoreBackend>) -> TenantConfig {
    read_config_values(store.as_ref(), &TenantId::new(TENANT).hash())
        .await
        .expect("read")
        .expect("present")
}

async fn bytes(store: &Arc<dyn ObjectStoreBackend>) -> Vec<u8> {
    let got = store.get(&key(), GetRange::Full).await.expect("get");
    got.data.to_vec()
}

/// Run the built binary against the fake GCS bucket.
async fn run(fake: &FakeGcs, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ravel-cli"));
    command
        .args(["--store", "gcs", "--gcs-bucket", BUCKET, "--gcs-endpoint"])
        .arg(fake.endpoint())
        .arg("--tenant-hash-unkeyed")
        .args(args)
        .env("RAVEL_GCS_TEST_SKIP_SIGNATURE", "1");
    for (var, _) in std::env::vars() {
        if var.starts_with("RAVEL_S3_") || var.starts_with("RAVEL_GCS_BUCKET") {
            command.env_remove(var);
        }
    }
    tokio::task::spawn_blocking(move || command.output().expect("ravel-cli runs"))
        .await
        .expect("join")
}

/// The binary's stdout; the command must have succeeded.
async fn run_ok(fake: &FakeGcs, args: &[&str]) -> String {
    let output = run(fake, args).await;
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("utf-8")
}

/// The binary declares two paths over a record that already declares an
/// attribute column, one path as separate keys and one as a JSON array. The
/// stored record is version 5; the server's declared-column source reads it and
/// serves the attribute column alone; the config loader returns both paths.
/// `list` prints them, and removing both returns the record to version 2.
#[tokio::test(flavor = "multi_thread")]
async fn body_path_declaration_round_trips_through_the_cli() {
    let fake = FakeGcs::start(BUCKET).await.expect("fake GCS");
    run_ok(&fake, &["typed-attr-column", "set", TENANT, "svc:str"]).await;
    let version = |fake: &FakeGcs| {
        let data = fake.data_of(&key()).expect("the record exists");
        TenantConfigRecord::decode(data.as_ref())
            .expect("decode")
            .format_version
    };
    assert_eq!(version(&fake), 2);

    let declare = ["body-path", "declare", "--tenant", TENANT];
    let user_id = ["--key", "user", "--key", "id", "--type", "i64"];
    let out = run_ok(
        &fake,
        &[
            &declare[..],
            &user_id,
            &["--name", "user_id", "--readers-rolled-out"],
        ]
        .concat(),
    )
    .await;
    assert!(
        out.contains("declared body path:\n  user_id:i64 [\"user\",\"id\"]\n"),
        "{out}"
    );
    assert!(out.contains("format version 5"), "{out}");
    assert!(out.contains("roll every reader out first"), "{out}");
    assert!(out.contains("second copy of the personal data"), "{out}");
    let applies = "only while `rlog` is active at version 6";
    assert!(out.contains(applies), "{out}");
    run_ok(
        &fake,
        &[
            &declare[..],
            &["--path-json", r#"["user.id"]"#, "--type", "str"],
            &["--name", "dotted", "--readers-rolled-out"],
        ]
        .concat(),
    )
    .await;
    assert_eq!(version(&fake), 5);

    let store = mem();
    let stored = fake.data_of(&key()).expect("the record exists");
    store
        .put(&key(), stored.to_vec().into(), PutOptions::default())
        .await
        .expect("copy the stored bytes");
    assert_eq!(
        config(&store).await.body_paths(),
        Ok(vec![
            body_path(&["user", "id"], DeclaredColumnType::I64, "user_id"),
            body_path(&["user.id"], DeclaredColumnType::Str, "dotted"),
        ])
    );
    let server =
        TenantConfigDeclaredColumns::new(TypedAttrColumnConfig::default(), Arc::clone(&store));
    let served = server
        .declared_columns(TenantId::new(TENANT).hash(), 1)
        .await;
    let path = |keys: &[&str]| keys.iter().map(|k| k.to_string()).collect::<Vec<_>>();
    assert_eq!(
        served,
        [
            DeclaredColumn::new("svc", DeclaredType::Str),
            DeclaredColumn::from_body_path("user_id", path(&["user", "id"]), BodyPathType::I64),
            DeclaredColumn::from_body_path("dotted", path(&["user.id"]), BodyPathType::Str),
        ]
    );

    let listed = run_ok(&fake, &["body-path", "list", "--tenant", TENANT]).await;
    assert!(
        listed.starts_with(
            "tenant acme declares 2 body path(s):\n  user_id:i64 [\"user\",\"id\"]\n  \
             dotted:str [\"user.id\"]\n"
        ),
        "{listed}"
    );
    assert!(listed.contains(applies), "{listed}");

    for (name, left) in [("user_id", 5), ("dotted", 2)] {
        run_ok(
            &fake,
            &["body-path", "remove", "--tenant", TENANT, "--name", name],
        )
        .await;
        assert_eq!(version(&fake), left, "after removing {name}");
    }
    assert_eq!(
        run_ok(&fake, &["body-path", "list", "--tenant", TENANT]).await,
        "tenant acme declares no body paths\n"
    );
}

/// Without `--readers-rolled-out` the binary exits non-zero, names version 5 and
/// the flag, and writes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn declare_without_the_rollout_flag_writes_nothing() {
    let fake = FakeGcs::start(BUCKET).await.expect("fake GCS");
    let output = run(
        &fake,
        &[
            "body-path",
            "declare",
            "--tenant",
            TENANT,
            "--key",
            "a",
            "--type",
            "str",
            "--name",
            "a",
        ],
    )
    .await;
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).expect("utf-8");
    assert!(stderr.contains("version-5 record"), "{stderr}");
    assert!(stderr.contains("pass --readers-rolled-out"), "{stderr}");
    assert!(fake.data_of(&key()).is_none(), "nothing written");
}

/// A declaration the rules refuse, a name nobody declared and an attribute
/// column that takes a body path's name each fail with the reason and leave the
/// record's bytes as they were.
#[tokio::test]
async fn refused_changes_leave_the_record_as_it_was() {
    let store = mem();
    let mut out = Vec::new();
    let user_id = body_path(&["user", "id"], DeclaredColumnType::I64, "user_id");
    declare_to(Arc::clone(&store), TENANT, user_id, ROLLED, 1, &mut out)
        .await
        .expect("declare");
    let before = bytes(&store).await;

    for (declared, reason) in [
        (
            body_path(&["user", "id"], DeclaredColumnType::I64, "again"),
            "declared more than once",
        ),
        (
            body_path(&["user", "id"], DeclaredColumnType::Str, "again"),
            "two types",
        ),
        (
            body_path(&["raw"], DeclaredColumnType::Bytes, "raw"),
            "a body path is str, i64 or bool",
        ),
        (
            body_path(&["b"], DeclaredColumnType::Str, "body"),
            "fixed logs SQL column",
        ),
        (
            body_path(&["", "b"], DeclaredColumnType::Str, "b"),
            "empty key",
        ),
    ] {
        let err = declare_to(Arc::clone(&store), TENANT, declared, ROLLED, 2, &mut out)
            .await
            .expect_err(reason);
        assert!(err.to_string().contains(reason), "{err}");
    }

    let err = remove_to(Arc::clone(&store), TENANT, "nope", 2, &mut out)
        .await
        .expect_err("not declared");
    assert!(err.to_string().contains("\"nope\""), "{err}");

    let specs = ["user_id:str".to_string()];
    let err = typed_attr_column::set(
        Arc::clone(&store),
        TENANT,
        &specs,
        &KeyIndexSpec::default(),
        2,
    )
    .await
    .expect_err("the name is a body path's");
    assert!(
        err.to_string().contains("declared body path"),
        "the error names the other column: {err}"
    );
    assert_eq!(bytes(&store).await, before);
}

/// `list` prints every entry of a stored list that is not usable, the unusable
/// ones with the name `remove` takes, and then fails. Removing both by that name
/// repairs the list.
#[tokio::test]
async fn list_names_unusable_entries_and_remove_repairs_them() {
    let store = mem();
    let mut out = Vec::new();
    let ok = body_path(&["ok"], DeclaredColumnType::Bool, "ok");
    declare_to(Arc::clone(&store), TENANT, ok, ROLLED, 1, &mut out)
        .await
        .expect("declare");
    let mut record = TenantConfigRecord::decode(bytes(&store).await.as_slice()).expect("decode");
    for (path, name) in [("a", "col_a"), ("b", "col_b")] {
        record
            .body_path_columns
            .push(ravel_proto::sys::v1::BodyPathColumn {
                path: vec![path.into()],
                r#type: 99,
                name: name.into(),
            });
    }
    store
        .put(&key(), record.encode_to_vec().into(), PutOptions::default())
        .await
        .expect("seed two unusable entries");

    let mut out = Vec::new();
    let err = list_to(Arc::clone(&store), TENANT, &mut out)
        .await
        .expect_err("the list is not usable");
    assert!(err.to_string().contains("invalid type 99"), "{err}");
    assert_eq!(
        String::from_utf8(out).expect("utf-8"),
        "tenant acme declares 3 body path(s):\n  ok:bool [\"ok\"]\n  \
         col_a:<invalid type 99> [\"a\"]\n  col_b:<invalid type 99> [\"b\"]\n"
    );

    for name in ["col_a", "col_b"] {
        remove_to(Arc::clone(&store), TENANT, name, 2, &mut Vec::new())
            .await
            .expect(name);
    }
    let mut out = Vec::new();
    list_to(store, TENANT, &mut out).await.expect("repaired");
    let out = String::from_utf8(out).expect("utf-8");
    assert!(
        out.starts_with("tenant acme declares 1 body path(s):\n  ok:bool [\"ok\"]\n"),
        "{out}"
    );
}

/// `typed-attr-column set` on a tenant with body paths replaces the attribute
/// columns, keeps the body paths, and drops a stored attribute key under the
/// body sub-prefix, which `set` could not declare.
#[tokio::test]
async fn typed_attr_column_set_keeps_body_paths_and_drops_an_ignored_key() {
    let store = mem();
    let tenant_hash = TenantId::new(TENANT).hash();
    let mut seeded = TenantConfig::new(TenantLifecycleState::Active);
    seeded
        .set_body_paths(
            vec![body_path(&["ok"], DeclaredColumnType::Bool, "ok")],
            ROLLED,
        )
        .expect("declare");
    set_tenant_config(store.as_ref(), &tenant_hash, &seeded, 1)
        .await
        .expect("seed");
    let mut record = TenantConfigRecord::decode(bytes(&store).await.as_slice()).expect("decode");
    record.typed_attr_columns = Some(ravel_proto::sys::v1::TypedAttrColumnConfig {
        columns: vec![ravel_proto::sys::v1::TypedAttrColumn {
            key: "__ravel_body:1:a".into(),
            r#type: ravel_proto::sys::v1::TypedAttrColumnType::Str as i32,
            key_index: false,
        }],
    });
    store
        .put(&key(), record.encode_to_vec().into(), PutOptions::default())
        .await
        .expect("seed the ignored key");
    assert_eq!(config(&store).await.ignored_attr_columns.keys().count(), 1);

    typed_attr_column::set(
        Arc::clone(&store),
        TENANT,
        &["svc:str".to_string()],
        &KeyIndexSpec::default(),
        2,
    )
    .await
    .expect("set");
    let after = config(&store).await;
    assert_eq!(
        after.typed_attr_columns,
        Some(vec![DeclaredTypedColumn {
            key: "svc".into(),
            ty: DeclaredColumnType::Str,
        }])
    );
    assert_eq!(after.ignored_attr_columns.keys().count(), 0);
    let mut out = Vec::new();
    list_to(store, TENANT, &mut out).await.expect("list");
    let out = String::from_utf8(out).expect("utf-8");
    assert!(out.contains("  ok:bool [\"ok\"]\n"), "{out}");
}
