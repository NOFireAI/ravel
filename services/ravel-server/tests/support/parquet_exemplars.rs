//! A tenant's Parquet table called `exemplars`, written as a server that had no
//! `exemplars` signal table would have written it, and the counted stores a
//! test tells the two tables' reads apart with.
#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use ravel_object_store::instrument::{InstrumentedStore, StoreOp};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_pqtable::clock::FixedClock;
use ravel_pqtable::manifest::ParquetFile;
use ravel_pqtable::writer::{Intent, apply};
use ravel_types::TenantHash;

/// What a statement naming the taken table is refused with, on both surfaces.
pub const NAME_TAKEN: &str = "exemplars names both a signal table and a Parquet table of this \
     tenant, so the statement reads neither; DROP TABLE exemplars removes the Parquet table and \
     frees the name";

/// A key substring of every manifest of a Parquet table called `exemplars`.
pub const MANIFESTS: &str = "/pq/t/exemplars/";

/// The statements that name the taken table: an aggregate, every column, and a
/// join with another signal table on each side.
pub const NAMING_STATEMENTS: [&str; 4] = [
    "SELECT count(*) FROM exemplars",
    "SELECT * FROM exemplars",
    "SELECT e.value FROM exemplars e JOIN samples s ON e.series_id = s.series_id",
    "SELECT s.name FROM spans s JOIN exemplars e ON s.trace_id = e.trace_id",
];

pub type CountedStore = Arc<InstrumentedStore<MemoryStore>>;

pub fn counted_store() -> CountedStore {
    Arc::new(InstrumentedStore::new(MemoryStore::new()))
}

/// Every LIST and GET `store` has served, then its HEADs.
pub fn reads(store: &CountedStore) -> (u64, u64, u64) {
    let snapshot = store.metrics().snapshot();
    (
        snapshot.op(StoreOp::List).calls,
        snapshot.op(StoreOp::Get).calls,
        snapshot.op(StoreOp::Head).calls,
    )
}

/// Parquet sources over `store` whose credential profile `lake` reads `lake`,
/// or that have no profile, as on a server started without a profile file.
pub fn sources(
    store: &Arc<dyn ObjectStoreBackend>,
    lake: Option<&CountedStore>,
) -> ravel_sql::ParquetSources {
    let external = lake.map(|lake| {
        Arc::new(ravel_sql::ExternalStoreMap::new(HashMap::from([(
            "lake".to_string(),
            Arc::clone(lake) as Arc<dyn ObjectStoreBackend>,
        )]))) as Arc<dyn ravel_sql::ExternalStores>
    });
    ravel_sql::ParquetSources::new(
        Arc::clone(store),
        external,
        Arc::new(ravel_query::GetLimiter::new(8).expect("limiter")),
        None,
        ravel_sql::DEFAULT_PARQUET_METADATA_CACHE_BYTES,
    )
}

/// What `DROP TABLE exemplars` commits for `tenant`.
pub async fn drop_table(store: &dyn ObjectStoreBackend, tenant: &TenantHash, now_ns: i64) {
    apply(
        store,
        tenant,
        "exemplars",
        Intent::Drop {
            if_exists: false,
            created_by: "test".to_string(),
            statement: "DROP TABLE exemplars".to_string(),
        },
        &FixedClock::new(now_ns),
        60_000,
    )
    .await
    .expect("drop the table");
}

/// Creates the Parquet table `exemplars` of `tenant`: one readable file of
/// three rows in `lake`, granted to the tenant.
pub async fn create_table(
    store: &dyn ObjectStoreBackend,
    lake: &CountedStore,
    tenant: &TenantHash,
    now_ns: i64,
) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef],
    )
    .expect("batch");
    let mut bytes = Vec::new();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(&mut bytes, schema, None).expect("writer");
    writer.write(&batch).expect("write");
    writer.close().expect("close");
    let size = bytes.len() as u64;
    let mut word = [0u8; 4];
    word.copy_from_slice(&bytes[bytes.len() - 8..bytes.len() - 4]);
    let key = format!("{}/exemplars/part-0.parquet", hex::encode(tenant.0));
    let put = lake
        .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put the Parquet file");
    let clock = FixedClock::new(now_ns);
    let grant = format!("s3://lake/{}", hex::encode(tenant.0));
    ravel_pqtable::grants::add(store, tenant, "lake", &grant, "test", &clock)
        .await
        .expect("grant");
    apply(
        store,
        tenant,
        "exemplars",
        Intent::Create {
            if_not_exists: false,
            location: format!("{grant}/exemplars/"),
            grant,
            files: vec![ParquetFile {
                profile: "lake".to_string(),
                bucket: "lake".to_string(),
                key: key.into_bytes(),
                size,
                etag: put.etag.0,
                version: String::new(),
                row_count: 3,
                footer_len: u32::from_le_bytes(word),
            }],
            options: BTreeMap::new(),
            created_by: "test".to_string(),
            statement: "CREATE EXTERNAL TABLE exemplars ...".to_string(),
        },
        &clock,
        60_000,
    )
    .await
    .expect("create the table");
}
