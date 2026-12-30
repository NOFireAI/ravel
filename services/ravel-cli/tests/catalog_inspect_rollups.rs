//! `catalog inspect` over a HEAD that names a metrics rollup manifest (field
//! 14, ADR-0118): the reference, the manifest's days and parts, each part's
//! header, and what the command prints when one of those objects is damaged.
//! Every object is written by the ravel-catalog encoders into a `MemoryStore`.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use ravel_catalog::{
    EncodedRollupPart, ROLLUP_HOURS_PER_DAY, RollupDay, RollupFloatRow, RollupFloatSample,
    RollupHourRow, RollupHourRows, RollupManifest, RollupPart, RollupPartRef, RollupSeries,
    RollupSeriesRows, encode_rollup_manifest, encode_rollup_part, rollup_coverage_digest,
    rollup_manifest_object_key, rollup_part_object_key,
};
use ravel_cli::catalog;
use ravel_cli::maintain::SignalArg;
use ravel_cli::store::{StoreKind, StoreSelection};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_proto::catalog::v1::{SnapshotHead, SnapshotPartRef, SnapshotRollupRef};
use ravel_types::{Label, LabelSet, SeriesId, Signal, TenantHash, TenantId};

const MEMORY: StoreSelection = StoreSelection::explicit(StoreKind::Memory);
const TENANT: &str = "acme";
const HOUR_NS: i64 = 3_600_000_000_000;
/// 2024-10-04 and the day after, unix days.
const DAY_0: u32 = 20_000;
const DAY_1: u32 = 20_001;

const LABEL_VALUE: &str = "zebra-quartz-label";
/// First, second-last, last and maximum sample, and the reset correction.
const VALUES: [f64; 5] = [7341.0625, 8452.125, 9563.1875, 9674.25, 4785.3125];

fn tenant_hash() -> TenantHash {
    TenantId::new(TENANT).hash()
}

fn foreign_hash() -> TenantHash {
    TenantId::new("other-tenant").hash()
}

fn head_key() -> String {
    format!("t/{}/catalog/m/HEAD", tenant_hash().to_hex())
}

fn snapshot_part_key() -> String {
    format!("t/{}/catalog/m/snap/part.csnap", tenant_hash().to_hex())
}

/// A series with one float row in event hour 0 of `day`.
fn series(id: u8, day: u32) -> RollupSeriesRows {
    let [first, second_last, last, max, reset_correction] = VALUES;
    let sample = |offset_ns: i64, value: f64| RollupFloatSample {
        ts_ns: i64::from(day) * 24 * HOUR_NS + offset_ns,
        value,
    };
    let mut hours = RollupHourRows::default();
    hours[0] = Some(RollupHourRow::Float(RollupFloatRow {
        sample_count: 5,
        resets: 1,
        changes: 4,
        min: first,
        max,
        first: sample(10, first),
        last: sample(50, last),
        second_last: Some(sample(40, second_last)),
        reset_correction,
    }));
    let labels = vec![
        Label {
            name: "__name__".to_string(),
            value: "requests".to_string(),
        },
        Label {
            name: "pod".to_string(),
            value: LABEL_VALUE.to_string(),
        },
    ];
    RollupSeriesRows {
        series: RollupSeries {
            series_id: SeriesId([id; 16]),
            labels: LabelSet::new(labels).expect("labels"),
        },
        hours,
    }
}

/// The sources of a day's event hours: two for hour 0, one for hour 5.
fn hour_sources() -> Vec<Vec<[u8; 32]>> {
    let mut sources = vec![Vec::new(); ROLLUP_HOURS_PER_DAY];
    sources[0] = vec![[1; 32], [2; 32]];
    sources[5] = vec![[3; 32]];
    sources
}

fn rollup_part(tenant: &TenantHash, day: u32, ids: &[u8]) -> EncodedRollupPart {
    encode_rollup_part(&RollupPart {
        tenant_hash: tenant.0,
        day,
        min_ingest_hour: day * 24,
        max_ingest_hour: day * 24 + 25,
        hour_sources: hour_sources(),
        series: ids.iter().map(|id| series(*id, day)).collect(),
    })
    .expect("a valid rollup part")
}

fn rollup_day(day: u32, parts: Vec<RollupPartRef>) -> RollupDay {
    let mut coverage_digests = [[0; 32]; ROLLUP_HOURS_PER_DAY];
    for (digest, sources) in coverage_digests.iter_mut().zip(hour_sources()) {
        *digest = rollup_coverage_digest(&sources).expect("ascending");
    }
    RollupDay {
        day,
        coverage_digests,
        min_ingest_hour: day * 24,
        max_ingest_hour: day * 24 + 25,
        parts,
    }
}

/// Series 1 and 2, then 3, of day 0, and series 4 of day 1.
fn parts(tenant: &TenantHash) -> [EncodedRollupPart; 3] {
    [
        rollup_part(tenant, DAY_0, &[1, 2]),
        rollup_part(tenant, DAY_0, &[3]),
        rollup_part(tenant, DAY_1, &[4]),
    ]
}

/// The bytes of a manifest of two days over three parts, two on the first day.
fn manifest(tenant: &TenantHash, [a, b, c]: [RollupPartRef; 3]) -> Bytes {
    let manifest = RollupManifest {
        tenant_hash: tenant.0,
        days: vec![rollup_day(DAY_0, vec![a, b]), rollup_day(DAY_1, vec![c])],
    };
    Bytes::from(
        encode_rollup_manifest(&manifest)
            .expect("a valid manifest")
            .bytes,
    )
}

/// The reference a HEAD carries to a manifest of `bytes`.
fn reference(bytes: &Bytes) -> SnapshotRollupRef {
    let blake3 = *blake3::hash(bytes).as_bytes();
    SnapshotRollupRef {
        key: rollup_manifest_object_key(&tenant_hash(), DAY_1 * 24, &blake3),
        blake3: blake3.to_vec(),
        size: bytes.len() as u64,
    }
}

async fn put(store: &MemoryStore, key: &str, bytes: impl Into<Bytes>) {
    store
        .put(key, bytes.into(), PutOptions::default())
        .await
        .expect("seed put");
}

/// A HEAD with one empty snapshot part, naming `rollups`, and that part.
async fn put_head(store: &MemoryStore, rollups: Option<SnapshotRollupRef>) {
    let signal = ravel_commit::signal::to_proto(Signal::Metrics) as u32;
    let watermark_hour = DAY_1 * 24;
    let part = ravel_catalog::encode_part(tenant_hash().0, signal, 1, watermark_hour, &[])
        .expect("encode snapshot part");
    let mut head = SnapshotHead {
        tenant_hash: tenant_hash().0.to_vec(),
        signal,
        shard_count: 1,
        watermark_hour,
        parts: vec![SnapshotPartRef {
            key: snapshot_part_key(),
            blake3: blake3::hash(&part).as_bytes().to_vec(),
            size: part.len() as u64,
            watermark_hour,
            ..Default::default()
        }],
        folder_id: vec![1; 16],
        created_unix_ns: 7,
        shard_generation_count: 1,
        rollups,
        ..Default::default()
    };
    head.format_version = ravel_catalog::head_format_version_for(&head);
    put(store, &snapshot_part_key(), part).await;
    put(
        store,
        &head_key(),
        ravel_catalog::encode_head(&head).expect("encode HEAD"),
    )
    .await;
}

struct Seeded {
    store: Arc<MemoryStore>,
    reference: SnapshotRollupRef,
    parts: [EncodedRollupPart; 3],
}

/// HEAD, its snapshot part, the manifest and the three rollup parts.
async fn seeded() -> Seeded {
    let store = Arc::new(MemoryStore::new());
    let parts = parts(&tenant_hash());
    for part in &parts {
        put(&store, &part.part_ref.key, part.bytes.clone()).await;
    }
    let bytes = manifest(&tenant_hash(), parts.clone().map(|part| part.part_ref));
    let reference = reference(&bytes);
    put(&store, &reference.key, bytes).await;
    put_head(&store, Some(reference.clone())).await;
    Seeded {
        store,
        reference,
        parts,
    }
}

async fn inspect(store: Arc<dyn ObjectStoreBackend>) -> (String, anyhow::Result<()>) {
    let mut out = String::new();
    let result = catalog::render_inspect(store, MEMORY, TENANT, SignalArg::Metrics, &mut out).await;
    (out, result)
}

/// Records the key and range of every GET and the number of other calls.
struct Recording {
    inner: Arc<MemoryStore>,
    gets: Mutex<Vec<(String, GetRange)>>,
    others: Mutex<Vec<String>>,
}

impl Recording {
    fn new(inner: Arc<MemoryStore>) -> Arc<Self> {
        Arc::new(Recording {
            inner,
            gets: Mutex::default(),
            others: Mutex::default(),
        })
    }

    fn other(&self, call: &str, key: &str) {
        self.others.lock().unwrap().push(format!("{call} {key}"));
    }

    fn gets(&self) -> Vec<(String, GetRange)> {
        self.gets.lock().unwrap().clone()
    }

    fn others(&self) -> Vec<String> {
        self.others.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for Recording {
    async fn put(&self, key: &str, data: Bytes, o: PutOptions) -> Result<PutOutcome, StoreError> {
        self.other("put", key);
        self.inner.put(key, data, o).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.gets.lock().unwrap().push((key.to_string(), range));
        self.inner.get(key, range).await
    }

    async fn put_multipart<'a>(
        &'a self,
        key: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        self.other("put_multipart", key);
        self.inner.put_multipart(key).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.other("head", key);
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.other("list", prefix);
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.other("list_delimited", prefix);
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.other("delete", key);
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}

/// The line naming part `index` of its day.
fn part_line(index: usize, part: &EncodedRollupPart) -> String {
    let r = &part.part_ref;
    format!(
        "    rollup_part[{index}] key={} blake3={} size={} series_ids={}..={} \
         dictionary_offset={} dictionary_len={} row_index_offset={} row_index_len={}\n",
        r.key,
        hex::encode(r.blake3),
        part.bytes.len(),
        hex::encode(r.first_series_id.0),
        hex::encode(r.last_series_id.0),
        r.dictionary_offset,
        r.dictionary_len,
        r.row_index_offset,
        r.row_index_len,
    )
}

/// The header line of `part`, which holds `series_count` series of `day`.
fn header_line(part: &EncodedRollupPart, day: &str, series_count: usize) -> String {
    let r = &part.part_ref;
    let hours = if day.ends_with("(20000)") {
        "480000..=480025"
    } else {
        "480024..=480049"
    };
    format!(
        "      header: format_version=1 signal=metrics day={day} resolution_seconds=3600 \
         series_count={series_count} series_ids={}..={} dictionary_len={} row_index_len={} \
         rows_len={} ingest_hours={hours} \
         sources_per_hour=2,0,0,0,0,1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0\n",
        hex::encode(r.first_series_id.0),
        hex::encode(r.last_series_id.0),
        r.dictionary_len,
        r.row_index_len,
        part.bytes.len() as u64 - r.row_index_offset - r.row_index_len,
    )
}

fn day_lines(index: usize, day: &str, hours: &str, parts: usize) -> String {
    let digest = |sources: &[[u8; 32]]| {
        blake3::hash(sources.as_flattened()).to_hex().as_str()[..16].to_string()
    };
    let mut digests = format!("00={}", digest(&[[1; 32], [2; 32]]));
    for hour in 1..24 {
        let text = if hour == 5 {
            digest(&[[3; 32]])
        } else {
            "EMPTY".to_string()
        };
        digests.push_str(&format!(" {hour:02}={text}"));
    }
    format!(
        "  rollup_day[{index}] day={day} ingest_hours={hours} hours_with_sources=2/24 \
         parts={parts}\n    coverage_digests: {digests}\n"
    )
}

const DAY_0_TEXT: &str = "2024-10-04 (20000)";
const DAY_1_TEXT: &str = "2024-10-05 (20001)";

/// What follows the snapshot part in the report over [`seeded`], with
/// `header_b` the line under the first day's second part.
fn expected_rollups([a, b, c]: &[EncodedRollupPart; 3], header_b: &str) -> String {
    [
        "rollup manifest: days=2\n".to_string(),
        day_lines(0, DAY_0_TEXT, "480000..=480025", 2),
        part_line(0, a),
        header_line(a, DAY_0_TEXT, 2),
        part_line(1, b),
        header_b.to_string(),
        day_lines(1, DAY_1_TEXT, "480024..=480049", 1),
        part_line(0, c),
        header_line(c, DAY_1_TEXT, 1),
    ]
    .concat()
}

fn rollups_of(report: &str) -> &str {
    let at = report
        .find("rollup manifest:")
        .unwrap_or_else(|| panic!("no manifest line in:\n{report}"));
    &report[at..]
}

/// The reference line, then the manifest's two days and three parts, byte for
/// byte, for one GET of the manifest and one ranged GET per part that ends
/// where its dictionary starts.
///
/// FLIP: print only `day.parts.first()` and the second part of the first day is
/// missing from the compared text.
#[tokio::test]
async fn catalog_inspect_prints_the_rollup_manifest_and_parts() {
    let Seeded {
        store,
        reference,
        parts,
    } = seeded().await;
    let recording = Recording::new(store);
    let (out, result) = inspect(recording.clone()).await;
    result.expect("inspect succeeds");

    assert!(out.contains("format_version: 3\n"), "{out}");
    let line = format!(
        "created_unix_ns: 7\nrollups (field 14): key={} blake3={} size={}\nparts: 1\n  part[0] ",
        reference.key,
        hex::encode(&reference.blake3),
        reference.size
    );
    assert!(out.contains(&line), "want {line:?} in:\n{out}");
    let header_b = header_line(&parts[1], DAY_0_TEXT, 1);
    assert_eq!(rollups_of(&out), expected_rollups(&parts, &header_b));

    let mut expected = vec![
        (head_key(), GetRange::Full),
        (snapshot_part_key(), GetRange::Full),
        (reference.key.clone(), GetRange::Full),
    ];
    expected.extend(parts.iter().map(|part| {
        let r = &part.part_ref;
        (r.key.clone(), GetRange::Range(0, r.dictionary_offset))
    }));
    assert_eq!(recording.gets(), expected);
    assert_eq!(recording.others(), Vec::<String>::new());
}

/// FLIP: omit the line when field 14 is unset and the `ABSENT` line is gone.
#[tokio::test]
async fn catalog_inspect_prints_absent_for_a_head_that_names_no_manifest() {
    let store = Arc::new(MemoryStore::new());
    put_head(&store, None).await;
    let recording = Recording::new(store);
    let (out, result) = inspect(recording.clone()).await;
    result.expect("inspect succeeds");
    assert!(
        out.contains("created_unix_ns: 7\nrollups (field 14): ABSENT\nparts: 1\n"),
        "{out}"
    );
    assert!(!out.contains("rollup manifest"), "{out}");
    assert_eq!(
        recording.gets(),
        vec![
            (head_key(), GetRange::Full),
            (snapshot_part_key(), GetRange::Full)
        ]
    );
    assert_eq!(recording.others(), Vec::<String>::new());
}

/// Neither a label value nor a sample value, in decimal or as bits, is in the
/// report, while every one of them is in each stored part.
#[tokio::test]
async fn catalog_inspect_prints_no_sample_or_label_value() {
    let Seeded { store, parts, .. } = seeded().await;
    for part in &parts {
        let holds = |needle: &[u8]| part.bytes.windows(needle.len()).any(|w| w == needle);
        assert!(holds(LABEL_VALUE.as_bytes()));
        for value in VALUES {
            assert!(holds(&value.to_le_bytes()), "{value} is not in the part");
        }
    }

    let (out, result) = inspect(store).await;
    result.expect("inspect succeeds");
    assert_eq!(out.matches("      header: format_version=1").count(), 3);
    let mut forbidden = vec![
        LABEL_VALUE.to_string(),
        hex::encode(LABEL_VALUE),
        "requests".to_string(),
    ];
    for value in VALUES {
        forbidden.extend([
            value.to_string(),
            format!("{value:e}"),
            value.to_bits().to_string(),
            format!("{:x}", value.to_bits()),
            hex::encode(value.to_le_bytes()),
        ]);
    }
    for text in forbidden {
        assert!(!out.contains(&text), "{text:?} is printed:\n{out}");
    }
}

/// The report still holds the HEAD fields and the snapshot part, one line with
/// `cause`, and nothing of the manifest's content.
fn assert_unusable(name: &str, out: &str, result: anyhow::Result<()>, cause: &str) {
    for kept in [
        "format_version: 3\n",
        "created_unix_ns: 7\n",
        "rollups (field 14): key=t/",
        "    entries (decoded): 0\n",
    ] {
        assert!(out.contains(kept), "{name}: {kept:?} missing in:\n{out}");
    }
    let line = format!("rollup manifest: UNUSABLE cause={cause}: ");
    assert!(rollups_of(out).starts_with(&line), "{name}:\n{out}");
    assert_eq!(rollups_of(out).lines().count(), 1, "{name}:\n{out}");
    let err = result.expect_err("the command errors").to_string();
    assert!(err.starts_with("rollup manifest t/"), "{name}: {err}");
}

#[tokio::test]
async fn catalog_inspect_reports_an_unusable_manifest() {
    let good = manifest(
        &tenant_hash(),
        parts(&tenant_hash()).map(|part| part.part_ref),
    );
    let edited = |at: usize, byte: u8| {
        let mut bytes = good.to_vec();
        bytes[at] = byte;
        Bytes::from(bytes)
    };
    let last = good.len() - 1;
    let newer = edited(4, 2);
    let bad_magic = edited(0, b'X');
    let bad_body = edited(last, !good[last]);
    // The bytes the store holds, and the bytes HEAD's reference is taken from.
    let cases = [
        ("not found", None, &good, "not_found"),
        (
            "another blake3",
            Some(edited(last, !good[last])),
            &good,
            "hash_mismatch",
        ),
        (
            "another size",
            Some(good.slice(..last)),
            &good,
            "size_mismatch",
        ),
        (
            "undecodable",
            Some(bad_magic.clone()),
            &bad_magic,
            "undecodable",
        ),
        (
            "bad crc",
            Some(bad_body.clone()),
            &bad_body,
            "checksum_mismatch",
        ),
        (
            "newer version",
            Some(newer.clone()),
            &newer,
            "newer_version",
        ),
    ];
    for (name, stored, named, cause) in cases {
        let store = Arc::new(MemoryStore::new());
        let reference = reference(named);
        if let Some(stored) = stored {
            put(&store, &reference.key, stored).await;
        }
        put_head(&store, Some(reference)).await;
        let (out, result) = inspect(store).await;
        assert_unusable(name, &out, result, cause);
    }
}

/// The second of three parts is missing: its reference and one line say so, the
/// part of the next day still prints its header, and the command errors.
#[tokio::test]
async fn catalog_inspect_continues_past_a_missing_part() {
    let Seeded {
        store,
        reference,
        parts,
    } = seeded().await;
    store
        .delete(&parts[1].part_ref.key)
        .await
        .expect("delete part");
    let (out, result) = inspect(store).await;
    assert_eq!(
        rollups_of(&out),
        expected_rollups(
            &parts,
            "      header: UNUSABLE: not found: the store does not hold it\n"
        )
    );
    assert_eq!(
        result.expect_err("the command errors").to_string(),
        format!(
            "1 of the 3 parts that rollup manifest {} lists cannot be used; each has an \
             UNUSABLE line in the report",
            reference.key
        )
    );
}

/// A part that is stored and cannot be used prints its cause and none of its
/// header, and the last part still prints.
#[tokio::test]
async fn catalog_inspect_reports_each_unusable_part() {
    let own = parts(&tenant_hash());
    let foreign = rollup_part(&foreign_hash(), DAY_0, &[3]);
    let edited = |at: usize, byte: u8| {
        let mut bytes = own[1].bytes.clone();
        bytes[at] = byte;
        bytes
    };
    let longer = [own[1].bytes.as_slice(), &[0]].concat();
    let cases = [
        (
            edited(4, 2),
            "a newer build wrote it: unsupported rollup part format version 2".to_string(),
        ),
        (
            edited(0, b'X'),
            "its header does not decode: bad magic bytes".to_string(),
        ),
        (
            edited(12, !own[1].bytes[12]),
            "its header does not decode: header crc32c mismatch".to_string(),
        ),
        (
            edited(8, own[1].bytes[8].wrapping_add(1)),
            "its header does not decode: header does not lie where the layout puts it".to_string(),
        ),
        (
            longer,
            format!(
                "it is {} bytes long and the manifest names {}",
                own[1].bytes.len() + 1,
                own[1].bytes.len()
            ),
        ),
        (
            foreign.bytes.clone(),
            format!(
                "its header names tenant {}, expected {}: refusing to print a foreign part",
                foreign_hash().to_hex(),
                tenant_hash().to_hex()
            ),
        ),
    ];
    for (stored, reason) in cases {
        let store = Arc::new(MemoryStore::new());
        // The foreign part under the key this tenant's manifest can name.
        let named = if stored == foreign.bytes {
            RollupPartRef {
                key: rollup_part_object_key(&tenant_hash(), DAY_0, &foreign.part_ref.blake3),
                ..foreign.part_ref.clone()
            }
        } else {
            own[1].part_ref.clone()
        };
        for part in [&own[0], &own[2]] {
            put(&store, &part.part_ref.key, part.bytes.clone()).await;
        }
        put(&store, &named.key, stored).await;
        let bytes = manifest(
            &tenant_hash(),
            [own[0].part_ref.clone(), named, own[2].part_ref.clone()],
        );
        let reference = reference(&bytes);
        put(&store, &reference.key, bytes).await;
        put_head(&store, Some(reference)).await;

        let (out, result) = inspect(store).await;
        let line = format!("      header: UNUSABLE: {reason}\n");
        assert!(out.contains(&line), "want {line:?} in:\n{out}");
        assert!(
            out.ends_with(&header_line(&own[2], DAY_1_TEXT, 1)),
            "{reason}:\n{out}"
        );
        assert_eq!(out.matches("      header: format_version=").count(), 2);
        let err = result.expect_err("the command errors").to_string();
        assert!(err.starts_with("1 of the 3 parts "), "{err}");
    }
}

/// `--json` reads what it read before field 14 existed: one GET, of HEAD.
#[tokio::test]
async fn catalog_inspect_json_names_the_manifest_and_reads_head_only() {
    let Seeded {
        store, reference, ..
    } = seeded().await;
    let bare = Arc::new(MemoryStore::new());
    put_head(&bare, None).await;
    let cases = [
        (
            store,
            serde_json::json!({
                "key": reference.key,
                "blake3": hex::encode(&reference.blake3),
                "size": reference.size,
            }),
        ),
        (bare, serde_json::Value::Null),
    ];
    for (store, expected) in cases {
        let recording = Recording::new(store);
        let json =
            catalog::render_inspect_json(recording.clone(), MEMORY, TENANT, SignalArg::Metrics)
                .await
                .expect("inspect --json succeeds");
        // `get` tells an explicit null from a missing field.
        assert_eq!(json["head"].get("rollups"), Some(&expected));
        assert_eq!(recording.gets(), vec![(head_key(), GetRange::Full)]);
        assert_eq!(recording.others(), Vec::<String>::new());
    }
}

/// A manifest of another tenant, under the hash and size HEAD names, prints
/// neither its days nor its parts, and no part is fetched.
#[tokio::test]
async fn a_foreign_tenant_manifest_is_refused() {
    let store = Arc::new(MemoryStore::new());
    let bytes = manifest(
        &foreign_hash(),
        parts(&foreign_hash()).map(|part| part.part_ref),
    );
    let reference = reference(&bytes);
    put(&store, &reference.key, bytes).await;
    put_head(&store, Some(reference.clone())).await;
    let recording = Recording::new(store);
    let (out, result) = inspect(recording.clone()).await;
    let err = result.as_ref().expect_err("refused").to_string();
    assert_eq!(
        err,
        format!(
            "rollup manifest {} names tenant {}, expected {}: refusing to print a foreign \
             manifest",
            reference.key,
            foreign_hash().to_hex(),
            tenant_hash().to_hex()
        )
    );
    assert_unusable("foreign", &out, result, "foreign_tenant");
    assert_eq!(recording.gets().len(), 3, "HEAD, its part, the manifest");
}
