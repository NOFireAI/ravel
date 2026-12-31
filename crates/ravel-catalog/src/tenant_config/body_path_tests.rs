//! Declared log body paths in the tenant config record (ADR-5699 decision 9):
//! the version stamp, the write gate, the accessors and the codec.

use super::*;
use proptest::prelude::*;
use ravel_object_store::memory::MemoryStore;

use crate::{BODY_COLUMN_PREFIX, MAX_BODY_PATHS};

const ROLLED: StorageLayoutWrite = StorageLayoutWrite::ReadersRolledOut;

/// The bytes the writer before ADR-5699 produced for [`golden_configs`] at
/// created 1,000 and updated 2,000, one per version it could stamp.
const GOLDEN: [(u32, &str); 3] = [
    (
        2,
        "0802121011111111111111111111111111111111180220c0843d28d00f30c096b1023864410000edb3bdeb00004a1a0a0c736572766963652e6e616d650a0a687474702e726f75746551e80300000000000059d00700000000000062390a140a10687474702e7374617475735f636f646510020a160a126b38732e6e616d6573706163652e6e616d6510010a090a056572726f721003",
    ),
    (
        3,
        "0803121011111111111111111111111111111111180220c0843d28d00f30c096b1023864410000edb3bdeb00004a1a0a0c736572766963652e6e616d650a0a687474702e726f75746551e80300000000000059d00700000000000062390a140a10687474702e7374617475735f636f646510020a160a126b38732e6e616d6573706163652e6e616d6510010a090a056572726f7210036a160a10687474702e7374617475735f636f6465100118027001",
    ),
    (
        4,
        "0804121011111111111111111111111111111111180220c0843d28d00f30c096b1023864410000edb3bdeb00004a1a0a0c736572766963652e6e616d650a0a687474702e726f75746551e80300000000000059d007000000000000623b0a140a10687474702e7374617475735f636f646510020a180a126b38732e6e616d6573706163652e6e616d65100118010a090a056572726f7210036a160a10687474702e7374617475735f636f64651001180270017801",
    ),
];

fn tenant() -> TenantHash {
    TenantHash([0x11u8; 16])
}

fn column(key: &str, ty: DeclaredColumnType) -> DeclaredTypedColumn {
    DeclaredTypedColumn {
        key: key.into(),
        ty,
    }
}

fn body_path(path: &[&str], ty: DeclaredColumnType, name: &str) -> DeclaredBodyPath {
    DeclaredBodyPath {
        path: path.iter().map(|k| k.to_string()).collect(),
        ty,
        name: name.into(),
    }
}

fn user_id() -> DeclaredBodyPath {
    body_path(&["user", "id"], DeclaredColumnType::I64, "user_id")
}

fn ok_path() -> DeclaredBodyPath {
    body_path(&["ok"], DeclaredColumnType::Bool, "ok")
}

/// The configs behind [`GOLDEN`]: every field of version 2, then the clustering
/// key and bloom scope of version 3, then the key index of version 4.
fn golden_configs() -> [TenantConfig; 3] {
    let v2 = TenantConfig {
        max_active_series: Some(1_000_000),
        max_active_streams: Some(2_000),
        max_ingest_byte_rate: Some(5_000_000),
        max_series_creation_rate: Some(100),
        retention_ns: Some(72 * 3_600_000_000_000),
        indexed_fields: Some(vec!["service.name".into(), "http.route".into()]),
        typed_attr_columns: Some(vec![
            column("http.status_code", DeclaredColumnType::I64),
            column("k8s.namespace.name", DeclaredColumnType::Str),
            column("error", DeclaredColumnType::Bool),
        ]),
        ..TenantConfig::new(TenantLifecycleState::Suspended)
    };
    let mut v3 = v2.clone();
    v3.set_clustering_key(
        vec!["http.status_code".into()],
        ClusteringBucketWidth::OneHour,
        ROLLED,
    )
    .expect("clustering key");
    v3.set_bloom_scope(BloomScope::Undeclared, ROLLED)
        .expect("bloom scope");
    let mut v4 = v3.clone();
    v4.set_key_index_columns(vec!["k8s.namespace.name".into()], ROLLED)
        .expect("key index");
    v4.set_index_trace_id(true, ROLLED).expect("trace_id index");
    [v2, v3, v4]
}

async fn stored_bytes(store: &dyn ObjectStoreBackend) -> Vec<u8> {
    store
        .get(&config_key(&tenant()), GetRange::Full)
        .await
        .expect("get")
        .data
        .to_vec()
}

async fn stored_record(store: &dyn ObjectStoreBackend) -> sysproto::TenantConfigRecord {
    sysproto::TenantConfigRecord::decode(stored_bytes(store).await.as_slice()).expect("decode")
}

async fn seed(store: &dyn ObjectStoreBackend, bytes: Vec<u8>) {
    store
        .put(&config_key(&tenant()), bytes.into(), PutOptions::default())
        .await
        .expect("seed");
}

async fn read(store: &dyn ObjectStoreBackend) -> TenantConfig {
    read_config_values(store, &tenant())
        .await
        .expect("read")
        .expect("present")
}

/// A record without a body path is stamped 2, 3 or 4 by its other content, with
/// the exact bytes the writer before ADR-5699 produced. The same record with a
/// body path is stamped 5, whatever its other content, and is those bytes with
/// the version byte changed and field 16 appended. Removing the last body path
/// restores the version and the bytes.
#[tokio::test]
async fn tenant_config_with_body_path_stamps_the_higher_version_and_without_one_does_not() {
    for (config, (version, golden)) in golden_configs().into_iter().zip(GOLDEN) {
        let golden = hex::decode(golden).expect("hex");
        let store = MemoryStore::new();
        set_tenant_config(&store, &tenant(), &config, 1_000)
            .await
            .expect("create");
        set_tenant_config(&store, &tenant(), &config, 2_000)
            .await
            .expect("update");
        assert_eq!(stored_record(&store).await.format_version, version);
        assert_eq!(stored_bytes(&store).await, golden, "version {version}");

        let mut declared = read(&store).await;
        declared
            .set_body_paths(vec![user_id(), ok_path()], ROLLED)
            .expect("declare");
        set_tenant_config(&store, &tenant(), &declared, 2_000)
            .await
            .expect("write with body paths");
        let with_paths = stored_bytes(&store).await;
        assert_eq!(stored_record(&store).await.format_version, 5);
        assert_eq!(with_paths[..2], [0x08, 5], "field 1 comes first");
        assert_eq!(with_paths[2..golden.len()], golden[2..]);
        assert_eq!(
            with_paths[golden.len()..],
            [
                &[0x82, 0x01, 21, 0x0a, 4][..],
                b"user",
                &[0x0a, 2],
                b"id",
                &[0x10, 2, 0x1a, 7],
                b"user_id",
                &[0x82, 0x01, 10, 0x0a, 2],
                b"ok",
                &[0x10, 3, 0x1a, 2],
                b"ok",
            ]
            .concat()
        );

        let mut removed = read(&store).await;
        assert!(removed.remove_body_path("user_id"));
        set_tenant_config(&store, &tenant(), &removed, 2_000)
            .await
            .expect("remove one");
        assert_eq!(stored_record(&store).await.format_version, 5);
        assert!(removed.remove_body_path("ok"));
        assert!(!removed.remove_body_path("ok"), "already gone");
        set_tenant_config(&store, &tenant(), &removed, 2_000)
            .await
            .expect("removing the last one needs no opt-in");
        assert_eq!(stored_bytes(&store).await, golden, "version {version}");
    }
}

/// The reader gate at the ceiling of the release before ADR-5699 refuses the
/// version a stored record with a body path carries, and accepts the version
/// the same record carries without one.
#[tokio::test]
async fn older_reader_refuses_a_record_carrying_a_body_path() {
    const OLDER_CEILING: u32 = 4;
    let store = MemoryStore::new();
    let [_, _, mut config] = golden_configs();
    set_tenant_config(&store, &tenant(), &config, 1)
        .await
        .expect("write without");
    let without = stored_record(&store).await.format_version;
    check_read_version(without, 1, OLDER_CEILING, "k").expect("the older build reads version 4");

    config
        .set_body_paths(vec![user_id()], ROLLED)
        .expect("declare");
    set_tenant_config(&store, &tenant(), &config, 2)
        .await
        .expect("write with");
    let with = stored_record(&store).await.format_version;
    let err = check_read_version(with, 1, OLDER_CEILING, "k").expect_err("5 is above 4");
    assert!(
        matches!(
            err,
            TenantConfigError::UnsupportedVersion {
                got: 5,
                ceiling: 4,
                ..
            }
        ),
        "got: {err}"
    );
}

/// Without the opt-in the setter refuses and changes nothing, and the write
/// gate refuses a body path that reached it without the opt-in, including one
/// decoded from a record stamped below 5. Nothing is written.
#[tokio::test]
async fn body_path_write_without_the_rollout_opt_in_is_refused() {
    let mut config = TenantConfig::new(TenantLifecycleState::Active);
    let before = config.clone();
    assert_eq!(
        config.set_body_paths(vec![user_id()], StorageLayoutWrite::Disabled),
        Err(BodyPathError::WriterCannotEmit)
    );
    assert_eq!(config, before);
    let message = BodyPathError::WriterCannotEmit.to_string();
    assert!(message.contains("format_version 2"), "{message}");
    assert!(message.contains("version-5 record"), "{message}");
    config
        .set_body_paths(Vec::new(), StorageLayoutWrite::Disabled)
        .expect("removing every path needs no opt-in");

    config
        .set_body_paths(vec![user_id()], ROLLED)
        .expect("opted in");
    let mut below = build_record(&tenant(), &config, 1, 1);
    below.format_version = 4;
    let store = MemoryStore::new();
    seed(&store, below.encode_to_vec()).await;
    let decoded = read(&store).await;
    let target = MemoryStore::new();
    let err = set_tenant_config(&target, &tenant(), &decoded, 2)
        .await
        .expect_err("a below-5 record carries no opt-in");
    assert!(
        matches!(
            err,
            TenantConfigError::InvalidBodyPaths {
                source: BodyPathError::WriterCannotEmit,
                ..
            }
        ),
        "got: {err}"
    );
    assert!(
        read_config(&target, &tenant())
            .await
            .expect("read")
            .is_none(),
        "nothing persists"
    );
}

/// The attribute accessors return the attribute declarations and nothing of the
/// body paths, on a config from the setter and on one read back; the body paths
/// have their own accessor.
#[tokio::test]
async fn typed_attribute_accessor_never_returns_a_body_path() {
    let attributes = vec![
        column("http.status_code", DeclaredColumnType::I64),
        column("user.id", DeclaredColumnType::Str),
    ];
    let mut config = TenantConfig {
        typed_attr_columns: Some(attributes.clone()),
        ..TenantConfig::new(TenantLifecycleState::Active)
    };
    config
        .set_key_index_columns(vec!["user.id".into()], ROLLED)
        .expect("key index");
    let paths = vec![user_id(), ok_path()];
    config
        .set_body_paths(paths.clone(), ROLLED)
        .expect("declare");
    let store = MemoryStore::new();
    set_tenant_config(&store, &tenant(), &config, 1)
        .await
        .expect("write");
    for config in [config, read(&store).await] {
        assert_eq!(config.typed_attr_columns, Some(attributes.clone()));
        assert_eq!(resolve_declared_columns(Some(&config), &[]), attributes);
        assert_eq!(config.key_index_columns(), Ok(vec![attributes[1].clone()]));
        assert_eq!(config.body_paths(), Ok(paths.clone()));
    }

    // Body paths alone declare no attribute override: the base columns apply.
    let mut only_paths = TenantConfig::new(TenantLifecycleState::Active);
    only_paths.set_body_paths(paths, ROLLED).expect("declare");
    set_tenant_config(&store, &TenantHash([0x22; 16]), &only_paths, 1)
        .await
        .expect("write");
    let only_paths = read_config_values(&store, &TenantHash([0x22; 16]))
        .await
        .expect("read")
        .expect("present");
    assert_eq!(only_paths.typed_attr_columns, None);
    let base = [column("base", DeclaredColumnType::Str)];
    assert_eq!(resolve_declared_columns(Some(&only_paths), &base), base);
}

/// The write gate refuses one name for an attribute column and a body path
/// whichever of the two a write adds, and nothing is written.
#[tokio::test]
async fn an_attribute_column_named_like_a_stored_body_path_is_refused() {
    let store = MemoryStore::new();
    let mut config = TenantConfig::new(TenantLifecycleState::Active);
    config
        .set_body_paths(vec![user_id()], ROLLED)
        .expect("declare");
    set_tenant_config(&store, &tenant(), &config, 1)
        .await
        .expect("write");
    let before = stored_bytes(&store).await;

    config.typed_attr_columns = Some(vec![column("user_id", DeclaredColumnType::Str)]);
    let err = set_tenant_config(&store, &tenant(), &config, 2)
        .await
        .expect_err("one name for two columns");
    assert!(
        matches!(
            err,
            TenantConfigError::InvalidBodyPaths {
                source: BodyPathError::AttributeColumnCollision { ref name },
                ..
            } if name == "user_id"
        ),
        "got: {err}"
    );
    assert_eq!(stored_bytes(&store).await, before);
}

/// A writer of another field that read the record before a body path was
/// declared keeps the declaration, and one that read it before the path was
/// removed does not restore it. Both go through the CAS replace.
#[tokio::test]
async fn a_concurrent_replace_that_does_not_touch_body_paths_keeps_them() {
    let store = MemoryStore::new();
    let initial = TenantConfig::new(TenantLifecycleState::Active);
    set_tenant_config(&store, &tenant(), &initial, 1)
        .await
        .expect("create");

    let mut stale = read(&store).await;
    let mut declared = read(&store).await;
    declared
        .set_body_paths(vec![user_id()], ROLLED)
        .expect("declare");
    set_tenant_config(&store, &tenant(), &declared, 2)
        .await
        .expect("declare lands first");
    stale.lifecycle_state = TenantLifecycleState::Suspended;
    let outcome = set_tenant_config(&store, &tenant(), &stale, 3)
        .await
        .expect("the lifecycle write succeeds");
    assert_eq!(outcome, SetOutcome::Updated);
    let now = read(&store).await;
    assert_eq!(now.lifecycle_state, TenantLifecycleState::Suspended);
    assert_eq!(now.body_paths(), Ok(vec![user_id()]));
    assert_eq!(stored_record(&store).await.format_version, 5);

    let mut stale = read(&store).await;
    let mut removed = read(&store).await;
    assert!(removed.remove_body_path("user_id"));
    set_tenant_config(&store, &tenant(), &removed, 4)
        .await
        .expect("remove lands first");
    stale.lifecycle_state = TenantLifecycleState::Active;
    set_tenant_config(&store, &tenant(), &stale, 5)
        .await
        .expect("the lifecycle write succeeds");
    let now = read(&store).await;
    assert_eq!(now.lifecycle_state, TenantLifecycleState::Active);
    assert_eq!(now.body_paths(), Ok(Vec::new()));
    assert_eq!(stored_record(&store).await.format_version, 2);

    // Pinned to the version it read, the stale writer is a conflict instead.
    let (stale, version) = read_config(&store, &tenant())
        .await
        .expect("read")
        .expect("present");
    set_tenant_config(&store, &tenant(), &declared, 6)
        .await
        .expect("declare again");
    let err = stale
        .write_if_unchanged(&store, &tenant(), Some(&version), 7)
        .await
        .expect_err("the record moved");
    assert!(matches!(err, TenantConfigError::CasConflict { .. }));
    assert_eq!(read(&store).await.body_paths(), Ok(vec![user_id()]));
}

/// A stored list the accessor refuses fails only the accessor: the rest of the
/// record reads, a write of another field carries the list through unchanged,
/// and removing the bad entry by name repairs it. A new declaration over it is
/// validated.
#[tokio::test]
async fn an_unusable_stored_body_path_fails_only_its_accessor() {
    for (ty, expected) in [
        (
            sysproto::TypedAttrColumnType::Unspecified as i32,
            BodyPathError::InvalidStoredType {
                path: vec!["bad".into()],
                got: 0,
            },
        ),
        (
            99,
            BodyPathError::InvalidStoredType {
                path: vec!["bad".into()],
                got: 99,
            },
        ),
        (
            sysproto::TypedAttrColumnType::Bytes as i32,
            BodyPathError::UnsupportedType {
                path: vec!["bad".into()],
                ty: DeclaredColumnType::Bytes,
            },
        ),
    ] {
        let mut config = TenantConfig::new(TenantLifecycleState::Active);
        config
            .set_body_paths(vec![user_id()], ROLLED)
            .expect("declare");
        let mut record = build_record(&tenant(), &config, 1, 1);
        record.body_path_columns.push(sysproto::BodyPathColumn {
            path: vec!["bad".into()],
            r#type: ty,
            name: "bad".into(),
        });
        let store = MemoryStore::new();
        seed(&store, record.encode_to_vec()).await;

        let mut read_back = read(&store).await;
        assert_eq!(read_back.body_paths(), Err(expected.clone()));
        read_back.lifecycle_state = TenantLifecycleState::Suspended;
        set_tenant_config(&store, &tenant(), &read_back, 2)
            .await
            .expect("a lifecycle write is not blocked");
        let stored = stored_record(&store).await;
        assert_eq!(stored.body_path_columns, record.body_path_columns);
        assert_eq!(
            stored.lifecycle_state,
            sysproto::TenantLifecycleState::Suspended as i32
        );

        read_back.typed_attr_columns = Some(vec![column("a", DeclaredColumnType::Str)]);
        let err = set_tenant_config(&store, &tenant(), &read_back, 3)
            .await
            .expect_err("a new declaration is validated against the stored list");
        assert!(
            matches!(&err, TenantConfigError::InvalidBodyPaths { source, .. } if *source == expected),
            "got: {err}"
        );

        assert!(read_back.remove_body_path("bad"));
        set_tenant_config(&store, &tenant(), &read_back, 4)
            .await
            .expect("repaired");
        assert_eq!(read(&store).await.body_paths(), Ok(vec![user_id()]));
    }
}

#[derive(Clone, Default)]
struct Warnings(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

impl std::io::Write for Warnings {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .expect("lock")
            .push(String::from_utf8_lossy(buf).into_owned());
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A stored attribute declaration under the body sub-prefix loads with the rest
/// of the record, is in no accessor, and is warned about by key; an ordinary
/// reserved key beside it keeps resolving. A write of another field keeps the
/// declaration in the record at its place, also when the clustering key names
/// it, and a new declaration of the same key is refused.
#[tokio::test]
async fn a_stored_attribute_key_under_the_body_sub_prefix_loads_and_resolves_to_no_column() {
    let ignored_key = crate::body_column_name(&["user", "id"]).expect("name");
    let stored = vec![
        column("svc", DeclaredColumnType::Str),
        column(&ignored_key, DeclaredColumnType::I64),
        column("__ravel_x", DeclaredColumnType::Str),
    ];
    let mut config = TenantConfig {
        typed_attr_columns: Some(stored.clone()),
        retention_ns: Some(7),
        ..TenantConfig::new(TenantLifecycleState::Active)
    };
    config
        .set_clustering_key(
            vec![ignored_key.clone()],
            ClusteringBucketWidth::OneDay,
            ROLLED,
        )
        .expect("clustering key");
    config
        .set_key_index_columns(vec!["svc".into(), ignored_key.clone()], ROLLED)
        .expect("key index");
    let mut record = build_record(&tenant(), &config, 1, 1);
    let store = MemoryStore::new();
    seed(&store, record.encode_to_vec()).await;

    let warnings = Warnings::default();
    let sink = warnings.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    let mut read_back = {
        let _guard = tracing::subscriber::set_default(subscriber);
        read(&store).await
    };
    let warned = warnings.0.lock().expect("lock").concat();
    assert_eq!(warned.matches("WARN").count(), 1, "{warned}");
    assert!(warned.contains(&ignored_key), "{warned}");
    assert!(warned.contains("resolves to no column"), "{warned}");

    let kept = vec![stored[0].clone(), stored[2].clone()];
    assert_eq!(read_back.typed_attr_columns, Some(kept.clone()));
    assert_eq!(resolve_declared_columns(Some(&read_back), &[]), kept);
    assert_eq!(
        read_back.key_index_columns(),
        Ok(vec![stored[0].clone()]),
        "the ignored column does not fail the key-index accessor"
    );
    assert_eq!(
        read_back.clustering_key(),
        Err(StorageLayoutConfigError::UndeclaredClusteringKeyColumn {
            column: ignored_key.clone()
        })
    );
    assert_eq!(read_back.body_paths(), Ok(Vec::new()));
    assert_eq!(
        read_back.ignored_attr_columns.keys().collect::<Vec<_>>(),
        [ignored_key.as_str()]
    );
    assert_eq!(read_back.retention_ns, Some(7));

    read_back.retention_ns = Some(8);
    set_tenant_config(&store, &tenant(), &read_back, 2)
        .await
        .expect("a retention write is not blocked");
    record.retention_ns = Some(8);
    record.updated_unix_ns = 2;
    record
        .typed_attr_columns
        .as_mut()
        .expect("declared")
        .columns[1]
        .key_index = false;
    assert_eq!(stored_record(&store).await, record);

    read_back.typed_attr_columns = Some(stored);
    let err = set_tenant_config(&store, &tenant(), &read_back, 3)
        .await
        .expect_err("a new declaration of the key");
    assert!(
        matches!(
            err,
            TenantConfigError::InvalidTypedAttrColumns {
                source: TypedAttrColumnError::ReservedPrefix { ref key },
                ..
            } if *key == ignored_key
        ),
        "got: {err}"
    );
}

fn arb_type() -> impl Strategy<Value = DeclaredColumnType> {
    prop_oneof![
        Just(DeclaredColumnType::Str),
        Just(DeclaredColumnType::I64),
        Just(DeclaredColumnType::Bool),
    ]
}

/// A config with any mix of attribute columns, key index and body paths. The
/// position in each name keeps names and paths distinct.
fn arb_config() -> impl Strategy<Value = TenantConfig> {
    let attributes = proptest::option::of(proptest::collection::vec(arb_type(), 0..4));
    let paths = proptest::collection::vec(
        (proptest::collection::vec("\\PC{1,4}", 0..4), arb_type()),
        0..=6,
    );
    (attributes, paths, any::<bool>(), any::<Option<i64>>()).prop_map(
        |(attributes, paths, index_trace_id, retention_ns)| {
            let mut config = TenantConfig {
                retention_ns,
                typed_attr_columns: attributes.map(|types| {
                    types
                        .into_iter()
                        .enumerate()
                        .map(|(i, ty)| column(&format!("attr.{i}"), ty))
                        .collect()
                }),
                ..TenantConfig::new(TenantLifecycleState::Active)
            };
            config
                .set_index_trace_id(index_trace_id, ROLLED)
                .expect("opted in");
            let paths = paths
                .into_iter()
                .enumerate()
                .map(|(i, (mut path, ty))| {
                    path.push(i.to_string());
                    DeclaredBodyPath {
                        path,
                        ty,
                        name: format!("body_{i}"),
                    }
                })
                .collect();
            config.set_body_paths(paths, ROLLED).expect("valid");
            config
        },
    )
}

fn read_bytes(bytes: Vec<u8>) -> Result<Option<TenantConfig>, TenantConfigError> {
    futures::executor::block_on(async {
        let store = MemoryStore::new();
        seed(&store, bytes).await;
        read_config_values(&store, &tenant()).await
    })
}

proptest! {
    /// Every config reads back equal, at the version its content needs. A record
    /// cut inside its last body path is a typed decode error; cut or changed
    /// anywhere, it reads or gives a typed error, and so do its accessors.
    #[test]
    fn tenant_config_codec_round_trips_and_refuses_damage(
        config in arb_config(),
        cut in any::<prop::sample::Index>(),
        at in any::<prop::sample::Index>(),
        damage in any::<prop::sample::Index>(),
        flip in 1u8..,
    ) {
        let record = build_record(&tenant(), &config, 1, 2);
        let bytes = record.encode_to_vec();
        let paths = config.body_paths().expect("valid");
        let expected_version = if !paths.is_empty() {
            5
        } else if config.index_trace_id() {
            4
        } else {
            2
        };
        prop_assert_eq!(record.format_version, expected_version);
        let read_back = read_bytes(bytes.clone()).expect("reads").expect("present");
        prop_assert_eq!(&read_back, &config);
        prop_assert_eq!(read_back.body_paths(), Ok(paths));

        if let Some((_, rest)) = record.body_path_columns.split_last() {
            let shorter = sysproto::TenantConfigRecord {
                body_path_columns: rest.to_vec(),
                ..record.clone()
            };
            let start = shorter.encoded_len();
            let cut = start + 1 + damage.index(bytes.len() - start - 1);
            let result = read_bytes(bytes[..cut].to_vec());
            prop_assert!(
                matches!(result, Err(TenantConfigError::Decode { .. })),
                "cut at {} of {}: {:?}", cut, bytes.len(), result
            );
        }

        let mut truncated = bytes.clone();
        truncated.truncate(cut.index(bytes.len()));
        let mut changed = bytes;
        let at = at.index(changed.len());
        changed[at] ^= flip;
        for damaged in [truncated, changed] {
            if let Ok(Some(config)) = read_bytes(damaged) {
                let _ = config.body_paths();
                let _ = config.key_index_columns();
            }
        }
    }
}

/// The setter's list limit, through the record: 64 paths are written and read
/// back, a 65th is refused and leaves the config as it was.
#[tokio::test]
async fn sixty_four_body_paths_are_accepted_and_sixty_five_refused() {
    let paths = |n: usize| -> Vec<DeclaredBodyPath> {
        (0..n)
            .map(|i| {
                body_path(
                    &["k", &i.to_string()],
                    DeclaredColumnType::Str,
                    &format!("c{i}"),
                )
            })
            .collect()
    };
    assert_eq!(MAX_BODY_PATHS, 64);
    let mut config = TenantConfig::new(TenantLifecycleState::Active);
    config.set_body_paths(paths(64), ROLLED).expect("64");
    let before = config.clone();
    assert_eq!(
        config.set_body_paths(paths(65), ROLLED),
        Err(BodyPathError::TooManyBodyPaths { count: 65, max: 64 })
    );
    assert_eq!(config, before);
    let store = MemoryStore::new();
    set_tenant_config(&store, &tenant(), &config, 1)
        .await
        .expect("write 64");
    assert_eq!(read(&store).await.body_paths(), Ok(paths(64)));
    assert!(BODY_COLUMN_PREFIX.starts_with(RESERVED_COLUMN_PREFIX));
}

/// The size limits bind new declarations only: a version-5 record over all
/// three of them, as a build with higher limits could write, reads back whole,
/// and a write of another field carries it through.
#[tokio::test]
async fn a_stored_list_over_the_size_limits_still_reads() {
    let mut paths: Vec<DeclaredBodyPath> = (0..65)
        .map(|i| {
            body_path(
                &[&i.to_string()],
                DeclaredColumnType::Bool,
                &format!("c{i}"),
            )
        })
        .collect();
    paths.push(body_path(&["k"; 33], DeclaredColumnType::Str, "deep"));
    let long = "k".repeat(200);
    paths.push(body_path(&[&long], DeclaredColumnType::I64, "long"));
    let mut record = build_record(
        &tenant(),
        &TenantConfig::new(TenantLifecycleState::Active),
        1,
        1,
    );
    record.format_version = 5;
    record.body_path_columns = paths
        .iter()
        .map(|declared| sysproto::BodyPathColumn {
            path: declared.path.clone(),
            r#type: declared.ty.to_proto() as i32,
            name: declared.name.clone(),
        })
        .collect();
    let store = MemoryStore::new();
    seed(&store, record.encode_to_vec()).await;
    let mut config = read(&store).await;
    assert_eq!(config.body_paths(), Ok(paths.clone()));
    config.retention_ns = Some(1);
    set_tenant_config(&store, &tenant(), &config, 2)
        .await
        .expect("a retention write is not blocked");
    assert_eq!(read(&store).await.body_paths(), Ok(paths.clone()));

    // Removing one entry leaves the list over all three limits, and is written.
    let mut config = read(&store).await;
    assert!(config.remove_body_path("c0"));
    set_tenant_config(&store, &tenant(), &config, 3)
        .await
        .expect("a removal is not held to the size limits");
    paths.remove(0);
    assert_eq!(paths.len(), 66);
    assert_eq!(read(&store).await.body_paths(), Ok(paths.clone()));

    // A new path is held to them, by the setter and by the write gate. The flag
    // keeps the write from putting the stored list back in place of this one.
    let before = stored_bytes(&store).await;
    let mut config = read(&store).await;
    paths.push(user_id());
    assert_eq!(
        config.set_body_paths(paths, ROLLED),
        Err(BodyPathError::TooManyBodyPaths { count: 67, max: 64 })
    );
    config.stored_body_paths.entries.push(StoredBodyPath {
        path: user_id().path,
        ty: user_id().ty.to_proto() as i32,
        name: user_id().name,
    });
    config.stored_body_paths.from_setter = true;
    let err = set_tenant_config(&store, &tenant(), &config, 4)
        .await
        .expect_err("the write gate checks an added path too");
    assert!(
        matches!(
            err,
            TenantConfigError::InvalidBodyPaths {
                source: BodyPathError::TooManyBodyPaths { count: 67, max: 64 },
                ..
            }
        ),
        "got: {err}"
    );
    assert_eq!(stored_bytes(&store).await, before);
}

/// A stored list with two unusable entries is repaired by removing them one at
/// a time: the write that removes the first is accepted while the second is
/// still there. Dropping an attribute column over such a list is accepted too.
#[tokio::test]
async fn a_list_with_two_unusable_entries_is_repaired_one_removal_at_a_time() {
    let mut config = TenantConfig::new(TenantLifecycleState::Active);
    config.typed_attr_columns = Some(vec![
        column("svc", DeclaredColumnType::Str),
        column("env", DeclaredColumnType::Str),
    ]);
    config
        .set_body_paths(vec![user_id()], ROLLED)
        .expect("declare");
    let mut record = build_record(&tenant(), &config, 1, 1);
    for name in ["bad_a", "bad_b"] {
        record.body_path_columns.push(sysproto::BodyPathColumn {
            path: vec![name.into()],
            r#type: 99,
            name: name.into(),
        });
    }
    let store = MemoryStore::new();
    seed(&store, record.encode_to_vec()).await;
    let unusable = |name: &str| -> Result<Vec<DeclaredBodyPath>, BodyPathError> {
        Err(BodyPathError::InvalidStoredType {
            path: vec![name.into()],
            got: 99,
        })
    };

    let mut config = read(&store).await;
    assert_eq!(config.body_paths(), unusable("bad_a"));
    assert_eq!(
        config
            .unvalidated_body_paths()
            .map(|(name, ty, _)| (name, ty))
            .collect::<Vec<_>>(),
        [
            ("user_id", Ok(DeclaredColumnType::I64)),
            ("bad_a", Err(99)),
            ("bad_b", Err(99)),
        ]
    );
    config.typed_attr_columns = Some(vec![column("svc", DeclaredColumnType::Str)]);
    set_tenant_config(&store, &tenant(), &config, 2)
        .await
        .expect("dropping an attribute column adds no name");

    let mut config = read(&store).await;
    assert!(config.remove_body_path("bad_a"));
    set_tenant_config(&store, &tenant(), &config, 3)
        .await
        .expect("bad_b does not block removing bad_a");
    let mut config = read(&store).await;
    assert_eq!(config.body_paths(), unusable("bad_b"));
    assert!(config.remove_body_path("bad_b"));
    set_tenant_config(&store, &tenant(), &config, 4)
        .await
        .expect("remove bad_b");
    assert_eq!(read(&store).await.body_paths(), Ok(vec![user_id()]));
}

/// The name check runs against the body paths the write carries over from the
/// record it replaces, not only those the caller read: a config read before a
/// path was declared cannot add an attribute column with that path's name.
#[tokio::test]
async fn a_stale_config_cannot_add_an_attribute_named_like_a_new_body_path() {
    let store = MemoryStore::new();
    set_tenant_config(
        &store,
        &tenant(),
        &TenantConfig::new(TenantLifecycleState::Active),
        1,
    )
    .await
    .expect("create");
    let mut stale = read(&store).await;
    let mut declared = read(&store).await;
    declared
        .set_body_paths(vec![user_id()], ROLLED)
        .expect("declare");
    set_tenant_config(&store, &tenant(), &declared, 2)
        .await
        .expect("declare lands first");
    let before = stored_bytes(&store).await;

    stale.typed_attr_columns = Some(vec![column("user_id", DeclaredColumnType::Str)]);
    let err = set_tenant_config(&store, &tenant(), &stale, 3)
        .await
        .expect_err("one name for two columns");
    assert!(
        matches!(
            err,
            TenantConfigError::InvalidBodyPaths {
                source: BodyPathError::AttributeColumnCollision { ref name },
                ..
            } if name == "user_id"
        ),
        "got: {err}"
    );
    assert_eq!(stored_bytes(&store).await, before);
}
