//! A reader reaches one series' rollup rows from a manifest entry alone, with
//! ranged GETs and through the crate's public API.

#![allow(clippy::expect_used)]

use std::ops::Range;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use ravel_catalog::{
    ROLLUP_HOURS_PER_DAY, RollupDay, RollupFloatRow, RollupFloatSample, RollupHourRow,
    RollupHourRows, RollupManifest, RollupPart, RollupSeries, RollupSeriesRows,
    decode_rollup_manifest, decode_rollup_series_rows, encode_rollup_manifest, encode_rollup_part,
    rollup_coverage_digest, rollup_manifest_object_key,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_types::{Label, LabelSet, SeriesId, TenantHash};

const DAY: u32 = 20_000;
const HOUR_NS: i64 = 3_600_000_000_000;

/// Records the key and range of every GET, and refuses every other read.
#[derive(Default)]
struct RangeLog {
    inner: MemoryStore,
    gets: Mutex<Vec<(String, GetRange)>>,
}

#[async_trait]
impl ObjectStoreBackend for RangeLog {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let get = (key.to_string(), range.clone());
        self.gets.lock().expect("lock").push(get);
        self.inner.get(key, range).await
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        panic!("HEAD {key}")
    }
    async fn list(&self, prefix: &str, _: Option<PageToken>) -> Result<ListPage, StoreError> {
        panic!("LIST {prefix}")
    }
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        panic!("LIST {prefix}")
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        panic!("DELETE {key}")
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

/// One float row in every hour, its values distinct per series.
fn hours(id: u8) -> RollupHourRows {
    std::array::from_fn(|hour| {
        let start = (i64::from(DAY) * 24 + hour as i64) * HOUR_NS;
        let sample = |offset, value| RollupFloatSample {
            ts_ns: start + offset,
            value,
        };
        let value = f64::from(id) * 100.0 + hour as f64;
        Some(RollupHourRow::Float(RollupFloatRow {
            sample_count: 2,
            resets: 0,
            changes: 1,
            min: value,
            max: value + 0.5,
            first: sample(1, value),
            last: sample(HOUR_NS, value + 0.5),
            second_last: Some(sample(1, value)),
            reset_correction: 0.0,
        }))
    })
}

fn series(id: u8) -> RollupSeriesRows {
    let label = Label {
        name: "pod".to_string(),
        value: format!("pod-{id}"),
    };
    RollupSeriesRows {
        series: RollupSeries {
            series_id: SeriesId([id; 16]),
            labels: LabelSet::new(vec![label]).expect("labels"),
        },
        hours: hours(id),
    }
}

#[tokio::test]
async fn a_ranged_read_of_one_series_needs_only_manifest_offsets() {
    let tenant = TenantHash([0xc7; 16]);
    let store = RangeLog::default();
    let mut parts = Vec::new();
    for ids in [1..5u8, 5..12] {
        let part = RollupPart {
            tenant_hash: tenant.0,
            day: DAY,
            min_ingest_hour: DAY * 24,
            max_ingest_hour: DAY * 24 + 24,
            hour_sources: vec![vec![[9; 32]]; ROLLUP_HOURS_PER_DAY],
            series: ids.map(series).collect(),
        };
        let encoded = encode_rollup_part(&part).expect("part");
        let key = encoded.part_ref.key.clone();
        store
            .put(&key, encoded.bytes.into(), PutOptions::default())
            .await
            .expect("put part");
        parts.push(encoded.part_ref);
    }
    let manifest = RollupManifest {
        tenant_hash: tenant.0,
        days: vec![RollupDay {
            day: DAY,
            coverage_digests: [rollup_coverage_digest(&[[9; 32]]).expect("digest"); 24],
            min_ingest_hour: DAY * 24,
            max_ingest_hour: DAY * 24 + 24,
            parts,
        }],
    };
    let encoded = encode_rollup_manifest(&manifest).expect("manifest");
    let manifest_key = rollup_manifest_object_key(&tenant, DAY * 24 + 24, &encoded.blake3);
    store
        .put(&manifest_key, encoded.bytes.into(), PutOptions::default())
        .await
        .expect("put manifest");

    // From here on, what a reader does: only the manifest's bytes are known.
    let wanted = SeriesId([8; 16]);
    let bytes = store
        .get(&manifest_key, GetRange::Full)
        .await
        .expect("GET manifest")
        .data;
    let manifest = decode_rollup_manifest(&bytes).expect("manifest decodes");
    let day = &manifest.days[0];
    let part = day
        .parts
        .iter()
        .find(|part| (part.first_series_id..=part.last_series_id).contains(&wanted))
        .expect("a part covers the series");
    let ranged = async |range: Range<u64>| {
        store
            .get(&part.key, GetRange::Range(range.start, range.end))
            .await
            .expect("ranged GET")
            .data
    };
    let catalog_range = part.catalog_range();
    let catalog = part
        .decode_catalog(&ranged(catalog_range.clone()).await)
        .expect("dictionary and row index decode");
    let at = catalog
        .series
        .iter()
        .position(|s| s.series_id == wanted)
        .expect("in the dictionary");
    assert_eq!(catalog.series[at], series(8).series);
    let entry = &catalog.row_index[at];
    let rows = decode_rollup_series_rows(day.day, entry, &ranged(entry.rows_range()).await)
        .expect("rows decode");
    assert_eq!(rows, hours(8));

    // The dictionary and the row index are adjacent, so they are one GET.
    assert_eq!(
        catalog_range,
        part.dictionary_offset..part.row_index_offset + part.row_index_len
    );
    let block = entry.rows_range();
    assert_eq!(block.end - block.start, 4 + 24 * (1 + 84));
    assert_eq!(
        *store.gets.lock().expect("lock"),
        vec![
            (manifest_key, GetRange::Full),
            (
                part.key.clone(),
                GetRange::Range(catalog_range.start, catalog_range.end)
            ),
            (part.key.clone(), GetRange::Range(block.start, block.end)),
        ],
        "one GET of the manifest and two ranged GETs of the part"
    );
}
