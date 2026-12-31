//! How a fold carries the rollup manifest its HEAD names (ADR-0118 decision
//! (d) rules 4, 6, 7 and 8, decision (f) rule 1), and what it costs.

use ravel_proto::catalog::v1::SnapshotRollupRef;
use ravel_types::SeriesId;

use super::*;
use crate::fold::rollup_carry::RollupPut;
use crate::snapshot_format::{
    HEAD_FORMAT_VERSION_3, ROLLUP_HOURS_PER_DAY, RollupDay, RollupFloatRow, RollupFloatSample,
    RollupHourRow, RollupHourRows, RollupManifest, RollupPart, RollupPartRef, RollupSeries,
    RollupSeriesRows, decode_rollup_manifest, encode_rollup_manifest, encode_rollup_part,
    rollup_coverage_digest,
};

/// Unix days. The fixture's manifest lists days A and B; day C is in none.
const DAY_A: u32 = 100;
const DAY_B: u32 = 101;
const DAY_C: u32 = 102;
/// The ingest and event hour of day A's only source.
const HOUR_A: u32 = DAY_A * 24 + 5;
/// The ingest and event hour of day B's only source, and the first HEAD's
/// watermark. The first fold seals it by assertion, one hour past the margin,
/// so later folds at the same clock still list it for late commits.
const HOUR_B: u32 = DAY_B * 24 + 3;

/// A write the store applies on its own just before a PUT of HEAD reaches it:
/// the key and its new bytes, or `None` to delete it.
type Interference = Vec<(String, Option<Bytes>)>;

/// Logs every request by kind and key, and can change the store under a fold.
struct Rig {
    inner: Arc<MemoryStore>,
    faults: FaultStore<Arc<MemoryStore>>,
    log: parking_lot::Mutex<Vec<(Op, String)>>,
    before_head_put: parking_lot::Mutex<Option<Interference>>,
    /// A key added to every last page of a listing under `/idx/`.
    listed_beside_idx: parking_lot::Mutex<Option<String>>,
}

impl Rig {
    fn new(inner: Arc<MemoryStore>, plan: FaultPlan) -> Arc<Self> {
        Arc::new(Rig {
            faults: FaultStore::new(inner.clone(), plan),
            inner,
            log: parking_lot::Mutex::new(Vec::new()),
            before_head_put: parking_lot::Mutex::new(None),
            listed_beside_idx: parking_lot::Mutex::new(None),
        })
    }

    fn count(&self, op: Op, matches: impl Fn(&str) -> bool) -> u64 {
        let log = self.log.lock();
        log.iter()
            .filter(|(logged, key)| *logged == op && matches(key))
            .count() as u64
    }

    fn puts(&self) -> u64 {
        self.count(Op::Put, |_| true)
    }

    fn head_puts(&self) -> u64 {
        self.count(Op::Put, |key| key == metrics_head_key())
    }

    /// The rollup requests since the log was last cleared. A verify GET is one
    /// of a manifest other than `named`, the one HEAD names.
    fn rollup_requests(&self, named: &str) -> RollupRequests {
        RollupRequests {
            manifest_gets: self.count(Op::Get, |key| key == named),
            verify_gets: self.count(Op::Get, |key| key.ends_with(".rroot") && key != named),
            list_pages: self.count(Op::List, |key| key.ends_with("/idx/")),
            manifest_puts: self.count(Op::Put, |key| key.ends_with(".rroot")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct RollupRequests {
    manifest_gets: u64,
    verify_gets: u64,
    list_pages: u64,
    manifest_puts: u64,
}

impl RollupRequests {
    fn reported(report: &FoldReport) -> Self {
        RollupRequests {
            manifest_gets: report.rollup_manifest_gets,
            verify_gets: report.rollup_verify_gets,
            list_pages: report.rollup_list_requests,
            manifest_puts: report.rollup_manifest_puts,
        }
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for Rig {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<ravel_object_store::PutOutcome, StoreError> {
        self.log.lock().push((Op::Put, key.to_string()));
        if key == metrics_head_key() {
            let interference = self.before_head_put.lock().take();
            for (key, bytes) in interference.into_iter().flatten() {
                match bytes {
                    Some(bytes) => {
                        self.inner.put(&key, bytes, PutOptions::default()).await?;
                    }
                    None => self.inner.delete(&key).await?,
                }
            }
        }
        self.faults.put(key, data, opts).await
    }

    async fn get(
        &self,
        key: &str,
        range: GetRange,
    ) -> Result<ravel_object_store::GetOutcome, StoreError> {
        self.log.lock().push((Op::Get, key.to_string()));
        self.faults.get(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.faults.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        page: Option<ravel_object_store::PageToken>,
    ) -> Result<ravel_object_store::ListPage, StoreError> {
        self.log.lock().push((Op::List, prefix.to_string()));
        let mut listed = self.faults.list(prefix, page).await?;
        let extra = self.listed_beside_idx.lock().clone();
        if let Some(key) = extra
            && listed.next.is_none()
            && prefix.ends_with("/idx/")
        {
            listed.objects.push(ObjectMeta {
                key,
                size: 0,
                etag: ravel_object_store::Etag(String::new()),
                version: ravel_object_store::Version(String::new()),
                last_modified_unix_ms: 0,
            });
        }
        Ok(listed)
    }

    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, StoreError> {
        self.faults.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.faults.delete(key).await
    }

    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.faults.capabilities()
    }
}

fn metrics_head_key() -> String {
    head_object_key(&tenant(), Signal::Metrics)
}

fn hash_of(record: &CommitRecord) -> [u8; 32] {
    record
        .content_hash
        .as_slice()
        .try_into()
        .expect("a 32-byte hash")
}

/// Publishes one commit of ingest hour `ingest_hour` whose samples sit in event
/// hour `event_hour`, and returns its content hash.
async fn commit(store: &MemoryStore, seq: u64, ingest_hour: u32, event_hour: u32) -> [u8; 32] {
    let event_ns = i64::from(event_hour) * NS_PER_HOUR + NS_PER_HOUR / 2;
    let writer = Uuid::from_u128(u128::from(seq));
    hash_of(&publish_segment(store, 0, writer, seq, ingest_hour, event_ns).await)
}

/// The digests of a day whose sources, by event hour of the day, are `sources`
/// and nothing in every other hour. Written out by hand, so the expectation
/// does not come from the coverage helper under test.
fn digests(sources: &[(u32, &[[u8; 32]])]) -> [[u8; 32]; ROLLUP_HOURS_PER_DAY] {
    let mut digests = [rollup_coverage_digest(&[]).expect("ascending"); ROLLUP_HOURS_PER_DAY];
    for (hour, hashes) in sources {
        digests[*hour as usize] = rollup_coverage_digest(hashes).expect("ascending");
    }
    digests
}

/// PUTs a rollup part of `day` holding one sample, and returns its reference.
async fn put_part(store: &MemoryStore, day: u32) -> RollupPartRef {
    let sample = RollupFloatSample {
        ts_ns: i64::from(day) * 24 * NS_PER_HOUR + 1,
        value: 1.0,
    };
    let mut hours: RollupHourRows = Default::default();
    hours[0] = Some(RollupHourRow::Float(RollupFloatRow {
        sample_count: 1,
        resets: 0,
        changes: 0,
        min: sample.value,
        max: sample.value,
        first: sample,
        last: sample,
        second_last: None,
        reset_correction: 0.0,
    }));
    let mut hour_sources = vec![Vec::new(); ROLLUP_HOURS_PER_DAY];
    hour_sources[0] = vec![[1; 32]];
    let part = encode_rollup_part(&RollupPart {
        tenant_hash: tenant().0,
        day,
        min_ingest_hour: day * 24,
        max_ingest_hour: day * 24,
        hour_sources,
        series: vec![RollupSeriesRows {
            series: RollupSeries {
                series_id: SeriesId([1; 16]),
                labels: LabelSet::new(vec![Label {
                    name: METRIC_NAME_LABEL.to_string(),
                    value: "m".to_string(),
                }])
                .expect("labels"),
            },
            hours,
        }],
    })
    .expect("a valid rollup part");
    store
        .put(
            &part.part_ref.key,
            Bytes::from(part.bytes),
            PutOptions::default(),
        )
        .await
        .expect("put a rollup part");
    part.part_ref
}

/// A manifest of `days` and the reference and key a fold gives it at
/// `watermark_hour`. Not stored.
fn encode_manifest(watermark_hour: u32, days: &[RollupDay]) -> (SnapshotRollupRef, Bytes) {
    let encoded = encode_rollup_manifest(&RollupManifest {
        tenant_hash: tenant().0,
        days: days.to_vec(),
    })
    .expect("a valid manifest");
    let bytes = Bytes::from(encoded.bytes);
    let key = rollup_manifest_object_key(&tenant(), watermark_hour, &encoded.blake3);
    (reference_to(key, &bytes), bytes)
}

fn reference_to(key: String, bytes: &Bytes) -> SnapshotRollupRef {
    SnapshotRollupRef {
        key,
        blake3: blake3::hash(bytes).as_bytes().to_vec(),
        size: bytes.len() as u64,
    }
}

/// The stored `signal` HEAD with `rollups` as its field 14, encoded.
async fn head_naming(
    store: &MemoryStore,
    signal: Signal,
    rollups: Option<&SnapshotRollupRef>,
) -> Bytes {
    let mut head = read_signal_head(store, signal).await;
    head.rollups = rollups.cloned();
    head.format_version = head_format_version_for(&head);
    Bytes::from(snapshot_format::encode_head(&head).expect("a valid HEAD"))
}

async fn put_bytes(store: &MemoryStore, key: &str, bytes: Bytes) {
    store
        .put(key, bytes, PutOptions::default())
        .await
        .expect("put");
}

/// A metrics HEAD at watermark [`HOUR_B`] over one source commit in each of
/// days A and B, naming a manifest that lists both days with the coverage that
/// HEAD gives them.
struct Fixture {
    store: Arc<MemoryStore>,
    day_a: RollupDay,
    day_b: RollupDay,
    reference: SnapshotRollupRef,
    manifest: Bytes,
}

impl Fixture {
    async fn new() -> Self {
        Self::over(MemoryStore::new()).await
    }

    async fn over(store: MemoryStore) -> Self {
        let store = Arc::new(store);
        let source_a = commit(&store, 1, HOUR_A, HOUR_A).await;
        let source_b = commit(&store, 2, HOUR_B, HOUR_B).await;
        Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .fold_with_seal_through(
                &tenant(),
                Signal::Metrics,
                Uuid::new_v4(),
                now_at_seal(HOUR_B - 1),
                &[],
                None,
                &RefoldRequest::new(),
                Some(HOUR_B),
            )
            .await
            .expect("the first fold");
        let mut days = Vec::new();
        for (day, hour, source) in [(DAY_A, HOUR_A, source_a), (DAY_B, HOUR_B, source_b)] {
            days.push(RollupDay {
                day,
                coverage_digests: digests(&[(hour % 24, &[source])]),
                min_ingest_hour: hour,
                max_ingest_hour: hour,
                parts: vec![put_part(&store, day).await],
            });
        }
        let (reference, manifest) = encode_manifest(HOUR_B, &days);
        let day_b = days.pop().expect("day B");
        let day_a = days.pop().expect("day A");
        let fixture = Fixture {
            store,
            day_a,
            day_b,
            reference,
            manifest,
        };
        fixture
            .name(&fixture.reference, fixture.manifest.clone())
            .await;
        fixture
    }

    /// Stores `manifest` and a HEAD that names it as `reference`.
    async fn name(&self, reference: &SnapshotRollupRef, manifest: Bytes) {
        put_bytes(&self.store, &reference.key, manifest).await;
        let head = head_naming(&self.store, Signal::Metrics, Some(reference)).await;
        put_bytes(&self.store, &metrics_head_key(), head).await;
    }

    fn rig(&self) -> Arc<Rig> {
        self.faulty(FaultPlan::empty())
    }

    fn faulty(&self, plan: FaultPlan) -> Arc<Rig> {
        Rig::new(self.store.clone(), plan)
    }

    async fn head(&self) -> SnapshotHead {
        read_signal_head(self.store.as_ref(), Signal::Metrics).await
    }

    async fn head_bytes(&self) -> Bytes {
        let got = self.store.get(&metrics_head_key(), GetRange::Full).await;
        got.expect("HEAD").data
    }

    async fn stored(&self, key: &str) -> bool {
        self.store.head(key).await.is_ok()
    }

    /// The days of the manifest the stored HEAD names, after checking the
    /// reference against the object, or `None` when it names none.
    async fn named_days(&self) -> Option<Vec<RollupDay>> {
        let reference = self.head().await.rollups?;
        let got = self.store.get(&reference.key, GetRange::Full).await;
        let bytes = got.expect("the named manifest is stored").data;
        assert_eq!(reference_to(reference.key.clone(), &bytes), reference);
        Some(decode_rollup_manifest(&bytes).expect("decodes").days)
    }

    /// A commit in the next ingest hour whose samples touch neither day.
    async fn commit_outside_the_days(&self) {
        commit(&self.store, 10, HOUR_B + 1, DAY_C * 24).await;
    }
}

/// One fold through the entry point the server's fold loop calls.
async fn server_fold(
    rig: &Arc<Rig>,
    now_ns: i64,
    refold: &[u32],
) -> Result<FoldReport, CatalogError> {
    policed_fold(rig, now_ns, refold, None).await
}

async fn policed_fold(
    rig: &Arc<Rig>,
    now_ns: i64,
    refold: &[u32],
    policy: Option<compat::CompatView>,
) -> Result<FoldReport, CatalogError> {
    Catalog::new(rig.clone(), config(1))
        .expect("catalog")
        .with_compat_policy(policy)
        .fold_with_refold_request(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
            &RefoldRequest::from_hours(refold.iter().copied()),
        )
        .await
}

/// The fold that seals the hour [`Fixture::commit_outside_the_days`] fills.
async fn advance(rig: &Arc<Rig>) -> Result<FoldReport, CatalogError> {
    server_fold(rig, now_at_seal(HOUR_B + 1), &[]).await
}

/// A fold at the clock of the fixture's first one: it holds [`HOUR_B`] open and
/// writes a HEAD only when it finds a late commit there.
async fn hold_open(rig: &Arc<Rig>) -> Result<FoldReport, CatalogError> {
    server_fold(rig, now_at_seal(HOUR_B - 1), &[]).await
}

#[tokio::test]
async fn a_fold_carries_an_unchanged_manifest_forward() {
    let fixture = Fixture::new().await;
    fixture.commit_outside_the_days().await;
    let rig = fixture.rig();
    let report = advance(&rig).await.expect("fold");
    assert!(!report.no_op);
    let head = fixture.head().await;
    assert_eq!(head.watermark_hour, HOUR_B + 1);
    assert_eq!(head.rollups.as_ref(), Some(&fixture.reference));
    assert_eq!(head.format_version, HEAD_FORMAT_VERSION_3);
    assert_eq!(
        rig.count(Op::Put, |key| key.ends_with(".rroot")
            || key.ends_with(".rday")),
        0
    );
}

/// The late commit lands in day B's source hour and in an event hour of day B.
#[tokio::test]
async fn a_changed_hour_drops_its_day_in_the_same_cas() {
    let fixture = Fixture::new().await;
    commit(&fixture.store, 3, HOUR_B, HOUR_B).await;
    let rig = fixture.rig();
    let report = hold_open(&rig).await.expect("fold");
    assert!(!report.no_op);
    assert_eq!(report.entry_count, 3, "the late commit is in the new HEAD");
    assert_eq!(rig.head_puts(), 1);
    assert_eq!(
        fixture.named_days().await,
        Some(vec![fixture.day_a.clone()])
    );
    let head = fixture.head().await;
    assert_eq!(head.format_version, HEAD_FORMAT_VERSION_3);
    assert_ne!(head.rollups.as_ref(), Some(&fixture.reference));
    assert!(fixture.stored(&fixture.day_b.parts[0].key).await);
    assert!(fixture.stored(&fixture.reference.key).await);
}

/// Decision (f) rule 1, both ways a fold retires an hour: the metrics fold
/// re-encodes the part without the hour's entries, and the logs fold keeps the
/// part and lists the hour in `retired_hours`. The second needs a sealed part
/// with leaves, which the logs fixture has.
#[tokio::test]
async fn a_retired_source_bucket_drops_the_day() {
    let fixture = Fixture::new().await;
    publish_tombstone(&fixture.store, 0, HOUR_A).await;
    let rig = fixture.rig();
    let report = server_fold(&rig, now_at_seal(HOUR_B), &[HOUR_A])
        .await
        .expect("fold");
    assert_eq!(report.entry_count, 1);
    assert_eq!(
        fixture.named_days().await,
        Some(vec![fixture.day_b.clone()])
    );

    let store = OpLogStore::empty();
    declare_user_id_key_index(store.as_ref()).await;
    let records = publish_retire_fixture(store.as_ref()).await;
    let catalog = Catalog::new(store.clone(), kidx_config()).expect("catalog");
    fold_through(&catalog, Signal::Logs, DAY_D + 25).await;
    let day = DAY_D / 24;
    let mut of_hour_21 = [hash_of(&records[1]), hash_of(&records[2])];
    of_hour_21.sort_unstable();
    // Day `day` sits on the hour retired below, the day after it does not.
    let first = RollupDay {
        day,
        coverage_digests: digests(&[(20, &[hash_of(&records[0])]), (21, &of_hour_21)]),
        min_ingest_hour: DAY_D + 20,
        max_ingest_hour: DAY_D + 21,
        parts: vec![put_part(&store.inner, day).await],
    };
    let second = RollupDay {
        day: day + 1,
        coverage_digests: digests(&[(1, &[hash_of(&records[3])])]),
        min_ingest_hour: DAY_D + 25,
        max_ingest_hour: DAY_D + 25,
        parts: vec![put_part(&store.inner, day + 1).await],
    };
    let (reference, manifest) = encode_manifest(DAY_D + 25, &[first, second.clone()]);
    put_bytes(&store.inner, &reference.key, manifest).await;
    let head = head_naming(&store.inner, Signal::Logs, Some(&reference)).await;
    let head_key = head_object_key(&tenant(), Signal::Logs);
    put_bytes(&store.inner, &head_key, head).await;

    publish_logs_tombstone(store.as_ref(), DAY_D + 20).await;
    publish_user_id_logs(store.as_ref(), 5, DAY_D + 50, &[60], 2, 0, true).await;
    fold_through(&catalog, Signal::Logs, DAY_D + 50).await;
    let head = read_signal_head(store.as_ref(), Signal::Logs).await;
    assert_eq!(head.parts[0].retired_hours, vec![DAY_D + 20]);
    assert_eq!(head.format_version, HEAD_FORMAT_VERSION_3);
    let named = head.rollups.expect("the other day is still named");
    let got = store.inner.get(&named.key, GetRange::Full).await;
    let days = decode_rollup_manifest(&got.expect("stored").data)
        .expect("decodes")
        .days;
    assert_eq!(days, vec![second]);
}

/// A retired hour inside the source range drops the day when no digest
/// changed: the hour's entries touch no event hour of the day.
#[tokio::test]
async fn a_retired_hour_in_the_source_range_drops_a_day_whose_digests_match() {
    use crate::fold::rollup_carry::{DayDrop, day_drop};
    let fixture = Fixture::new().await;
    let entries = head_entries(fixture.store.as_ref(), &fixture.head().await).await;
    let mut day = fixture.day_b.clone();
    day.min_ingest_hour = HOUR_B - 2;
    for (retired, expected) in [
        (HOUR_B - 3, None),
        (HOUR_B - 2, Some(DayDrop::RetiredHour(HOUR_B - 2))),
        (HOUR_B - 1, Some(DayDrop::RetiredHour(HOUR_B - 1))),
        (HOUR_B + 1, None),
    ] {
        let part_ref = SnapshotPartRef {
            retired_hours: vec![retired],
            ..Default::default()
        };
        let drop = day_drop(&day, None, &[(&part_ref, entries.as_slice())]);
        assert_eq!(drop, Ok(expected), "retired hour {retired}");
    }
}

#[tokio::test]
async fn dropping_the_last_day_leaves_head_naming_no_manifest() {
    let fixture = Fixture::new().await;
    let (reference, manifest) = encode_manifest(HOUR_B, std::slice::from_ref(&fixture.day_b));
    fixture.name(&reference, manifest).await;
    commit(&fixture.store, 3, HOUR_B, HOUR_B).await;
    let rig = fixture.rig();
    hold_open(&rig).await.expect("fold");
    let head = fixture.head().await;
    assert_eq!(head.rollups, None);
    assert_eq!(head.format_version, HEAD_FORMAT_VERSION_1);
    assert_eq!(rig.count(Op::Put, |key| key.ends_with(".rroot")), 0);
}

#[tokio::test]
async fn the_fold_drops_a_manifest_the_store_lost() {
    let fixture = Fixture::new().await;
    let lost = fixture.store.delete(&fixture.reference.key).await;
    lost.expect("delete the manifest");
    fixture.commit_outside_the_days().await;
    let rig = fixture.rig();
    advance(&rig).await.expect("fold");
    let head = fixture.head().await;
    assert_eq!(head.watermark_hour, HOUR_B + 1);
    assert_eq!(head.rollups, None);
    assert_eq!(head.format_version, HEAD_FORMAT_VERSION_1);
}

#[tokio::test]
async fn the_fold_drops_a_day_with_a_missing_part() {
    let fixture = Fixture::new().await;
    let lost = fixture.store.delete(&fixture.day_a.parts[0].key).await;
    lost.expect("delete a part");
    fixture.commit_outside_the_days().await;
    let rig = fixture.rig();
    advance(&rig).await.expect("fold");
    assert_eq!(
        fixture.named_days().await,
        Some(vec![fixture.day_b.clone()])
    );
}

/// The first attempt's listing holds day A's part. The part is deleted and HEAD
/// replaced by an equal one before that attempt's HEAD PUT, so the retry reads
/// the same manifest and has to list again to see the part is gone.
#[tokio::test]
async fn a_lost_cas_does_not_reuse_the_listing() {
    let fixture = Fixture::new().await;
    fixture.commit_outside_the_days().await;
    let rig = fixture.rig();
    *rig.before_head_put.lock() = Some(vec![
        (fixture.day_a.parts[0].key.clone(), None),
        (metrics_head_key(), Some(fixture.head_bytes().await)),
    ]);
    let report = advance(&rig).await.expect("fold");
    assert_eq!(rig.head_puts(), 2, "the first CAS is lost");
    assert_eq!(
        fixture.named_days().await,
        Some(vec![fixture.day_b.clone()])
    );
    let expected = RollupRequests {
        manifest_gets: 2,
        verify_gets: 0,
        list_pages: 2,
        manifest_puts: 1,
    };
    assert_eq!(rig.rollup_requests(&fixture.reference.key), expected);
    assert_eq!(RollupRequests::reported(&report), expected);
}

/// The fold starts on a HEAD without a manifest; one that names a manifest
/// replaces it just before the fold's HEAD PUT.
#[tokio::test]
async fn a_fold_that_loses_its_cas_to_a_head_that_names_a_manifest_carries_it() {
    for part_lost in [false, true] {
        let fixture = Fixture::new().await;
        fixture.commit_outside_the_days().await;
        let naming = fixture.head_bytes().await;
        let bare = head_naming(&fixture.store, Signal::Metrics, None).await;
        put_bytes(&fixture.store, &metrics_head_key(), bare).await;
        if part_lost {
            let lost = fixture.store.delete(&fixture.day_a.parts[0].key).await;
            lost.expect("delete a part");
        }
        let rig = fixture.rig();
        *rig.before_head_put.lock() = Some(vec![(metrics_head_key(), Some(naming))]);
        advance(&rig).await.expect("fold");
        assert_eq!(rig.head_puts(), 2, "the first CAS is lost");
        let head = fixture.head().await;
        assert_eq!(head.watermark_hour, HOUR_B + 1);
        assert_eq!(head.format_version, HEAD_FORMAT_VERSION_3);
        let requests = rig.rollup_requests(&fixture.reference.key);
        assert_eq!((requests.manifest_gets, requests.list_pages), (1, 1));
        if part_lost {
            // Every rule applies to the manifest met on the retry.
            assert_eq!(
                fixture.named_days().await,
                Some(vec![fixture.day_b.clone()])
            );
        } else {
            assert_eq!(head.rollups.as_ref(), Some(&fixture.reference));
        }
    }
}

#[tokio::test]
async fn an_unusable_manifest_is_unnamed_after_a_second_read() {
    let flipped = |bytes: &Bytes| {
        let mut bytes = bytes.to_vec();
        *bytes.last_mut().expect("not empty") ^= 1;
        Bytes::from(bytes)
    };
    for case in ["other bytes", "another length", "a failed checksum"] {
        let fixture = Fixture::new().await;
        let mut reference = fixture.reference.clone();
        let stored = match case {
            "other bytes" => flipped(&fixture.manifest),
            "another length" => fixture.manifest.slice(..fixture.manifest.len() - 1),
            // The bytes are the ones HEAD names and the body crc is wrong.
            _ => {
                let bytes = flipped(&fixture.manifest);
                reference = reference_to(reference.key, &bytes);
                bytes
            }
        };
        fixture.name(&reference, stored).await;
        fixture.commit_outside_the_days().await;
        let rig = fixture.rig();
        advance(&rig).await.expect("fold");
        let requests = rig.rollup_requests(&reference.key);
        assert_eq!(requests.manifest_gets, 2, "{case}");
        assert_eq!(requests.list_pages, 0, "{case}");
        let head = fixture.head().await;
        assert_eq!(head.watermark_hour, HOUR_B + 1, "{case}");
        assert_eq!(head.rollups, None, "{case}");
        assert_eq!(head.format_version, HEAD_FORMAT_VERSION_1, "{case}");
    }
}

/// The second read decides: damage in transit on the first one alone leaves
/// the manifest named.
#[tokio::test]
async fn a_manifest_damaged_in_one_read_is_carried() {
    let fixture = Fixture::new().await;
    fixture.commit_outside_the_days().await;
    let rule = Rule::new(Op::Get, ScriptedFault::CorruptRange)
        .with_key_contains(".rroot")
        .with_occurrence(Occurrence::Nth(1));
    let rig = fixture.faulty(FaultPlan::empty().with_rule(rule));
    advance(&rig).await.expect("fold");
    assert_eq!(rig.faults.fault_count(Op::Get, FaultKind::CorruptRange), 1);
    let requests = rig.rollup_requests(&fixture.reference.key);
    assert_eq!(requests.manifest_gets, 2);
    assert_eq!(fixture.head().await.rollups, Some(fixture.reference));
}

#[tokio::test]
async fn a_manifest_of_a_newer_build_fails_the_fold() {
    let fixture = Fixture::new().await;
    // The envelope version is the byte after the four magic bytes.
    let mut newer = fixture.manifest.to_vec();
    newer[4] = 2;
    let newer = Bytes::from(newer);
    let reference = reference_to(fixture.reference.key.clone(), &newer);
    fixture.name(&reference, newer).await;
    fixture.commit_outside_the_days().await;
    let before = fixture.head_bytes().await;
    let rig = fixture.rig();
    let refused = advance(&rig).await;
    assert!(
        matches!(
            &refused,
            Err(CatalogError::SnapshotFormat(SnapshotFormatError::NewerPart {
                key,
                kind: CatalogPartKind::RollupManifest,
                version: 2,
                ..
            })) if *key == reference.key
        ),
        "{refused:?}"
    );
    assert_eq!(rig.puts(), 0);
    assert_eq!(fixture.head_bytes().await, before);
}

/// A manifest whose header names another tenant is an isolation breach
/// (ADR-0050 section 2), reported like a snapshot part's.
#[tokio::test]
async fn a_manifest_of_another_tenant_fails_the_fold() {
    let fixture = Fixture::new().await;
    let foreign = TenantHash([0x11; 16]);
    let mut day = fixture.day_a.clone();
    day.parts[0].key = rollup_part_object_key(&foreign, DAY_A, &day.parts[0].blake3);
    let encoded = encode_rollup_manifest(&RollupManifest {
        tenant_hash: foreign.0,
        days: vec![day],
    })
    .expect("a valid manifest");
    let bytes = Bytes::from(encoded.bytes);
    let reference = reference_to(fixture.reference.key.clone(), &bytes);
    fixture.name(&reference, bytes).await;
    fixture.commit_outside_the_days().await;
    let before = fixture.head_bytes().await;
    let rig = fixture.rig();
    let refused = advance(&rig).await;
    assert!(
        matches!(
            &refused,
            Err(CatalogError::FieldMismatch { key, field: "tenant_hash", .. }) if *key == reference.key
        ),
        "{refused:?}"
    );
    assert_eq!(rig.puts(), 0);
    assert_eq!(fixture.head_bytes().await, before);
}

#[tokio::test]
async fn a_manifest_get_failure_fails_the_fold() {
    let fixture = Fixture::new().await;
    fixture.commit_outside_the_days().await;
    let before = fixture.head_bytes().await;
    let rule = Rule::new(Op::Get, ScriptedFault::Transient("503".to_string()))
        .with_key_contains(".rroot")
        .with_occurrence(Occurrence::Nth(1));
    let rig = fixture.faulty(FaultPlan::empty().with_rule(rule));
    let failed = advance(&rig).await;
    assert!(
        matches!(&failed, Err(CatalogError::Store(StoreError::Transient(_)))),
        "{failed:?}"
    );
    assert_eq!(rig.faults.fault_count(Op::Get, FaultKind::Transient), 1);
    assert_eq!(rig.puts(), 0);
    assert_eq!(fixture.head_bytes().await, before);

    advance(&rig).await.expect("the fault is gone");
    let head = fixture.head().await;
    assert_eq!(head.watermark_hour, HOUR_B + 1);
    assert_eq!(head.rollups, Some(fixture.reference));
}

/// Day A's part is gone and the listing that would show it fails, on its only
/// page or on the second of two.
#[tokio::test]
async fn a_failed_list_drops_nothing() {
    for (page_size, failing_page) in [(1000, 1), (2, 2)] {
        let fixture = Fixture::over(MemoryStore::with_page_size(page_size)).await;
        let lost = fixture.store.delete(&fixture.day_a.parts[0].key).await;
        lost.expect("delete a part");
        // Keeps the listing at two pages of two objects.
        put_part(&fixture.store, DAY_C).await;
        fixture.commit_outside_the_days().await;
        let rule = Rule::new(Op::List, ScriptedFault::Transient("503".to_string()))
            .with_key_contains("/idx/")
            .with_occurrence(Occurrence::Nth(failing_page));
        let rig = fixture.faulty(FaultPlan::empty().with_rule(rule));
        let report = advance(&rig).await.expect("fold");
        assert_eq!(rig.faults.fault_count(Op::List, FaultKind::Transient), 1);
        assert_eq!(report.rollup_list_requests, failing_page);
        let head = fixture.head().await;
        assert_eq!(head.watermark_hour, HOUR_B + 1);
        assert_eq!(head.rollups, Some(fixture.reference));
    }
}

/// A listing that returns another tenant's key is an isolation breach
/// (ADR-0050 section 2) and not a failed listing: the fold fails and writes
/// nothing.
#[tokio::test]
async fn a_listed_part_of_another_tenant_fails_the_fold() {
    let fixture = Fixture::new().await;
    fixture.commit_outside_the_days().await;
    let before = fixture.head_bytes().await;
    let foreign = TenantHash([0xff; 16]);
    let rig = fixture.rig();
    *rig.listed_beside_idx.lock() = Some(rollup_part_object_key(&foreign, DAY_A, &[7; 32]));
    let refused = advance(&rig).await;
    assert!(
        matches!(
            &refused,
            Err(CatalogError::FieldMismatch {
                field: "list_prefix",
                ..
            })
        ),
        "{refused:?}"
    );
    assert_eq!(rig.puts(), 0);
    assert_eq!(fixture.head_bytes().await, before);
}

/// The manifest without day B is already stored under its key: adopted when its
/// bytes are the ones the key names, and otherwise not named, and neither is
/// the old one, which still lists day B.
#[tokio::test]
async fn a_damaged_manifest_under_the_key_is_not_adopted() {
    for damaged in [false, true] {
        let fixture = Fixture::new().await;
        let (expected, mut bytes) = encode_manifest(HOUR_B, std::slice::from_ref(&fixture.day_a));
        if damaged {
            bytes = Bytes::from_static(b"damaged");
        }
        put_bytes(&fixture.store, &expected.key, bytes.clone()).await;
        commit(&fixture.store, 3, HOUR_B, HOUR_B).await;
        let rig = fixture.rig();
        hold_open(&rig).await.expect("fold");
        let head = fixture.head().await;
        assert_eq!(head.rollups, (!damaged).then(|| expected.clone()));
        assert_eq!(head.format_version, if damaged { 1 } else { 3 });
        let requests = rig.rollup_requests(&fixture.reference.key);
        assert_eq!((requests.manifest_puts, requests.verify_gets), (1, 1));
        let stored = fixture.store.get(&expected.key, GetRange::Full).await;
        assert_eq!(stored.expect("stored").data, bytes, "nothing overwrote it");
    }
}

/// A store error on the PUT of the shorter manifest, or on the GET that
/// verifies one already stored, fails the fold before its HEAD PUT.
#[tokio::test]
async fn a_failed_manifest_put_or_verify_fails_the_fold() {
    for failing in [Op::Put, Op::Get] {
        let fixture = Fixture::new().await;
        let (shorter, bytes) = encode_manifest(HOUR_B, std::slice::from_ref(&fixture.day_a));
        if failing == Op::Get {
            put_bytes(&fixture.store, &shorter.key, bytes).await;
        }
        commit(&fixture.store, 3, HOUR_B, HOUR_B).await;
        let before = fixture.head_bytes().await;
        let rule = Rule::new(failing, ScriptedFault::Transient("503".to_string()))
            .with_key_contains(&shorter.key);
        let rig = fixture.faulty(FaultPlan::empty().with_rule(rule));
        let folded = hold_open(&rig).await;
        assert!(
            matches!(&folded, Err(CatalogError::Store(StoreError::Transient(_)))),
            "{failing:?}: {folded:?}"
        );
        assert_eq!(rig.faults.fault_count(failing, FaultKind::Transient), 1);
        assert_eq!(rig.head_puts(), 0, "{failing:?}");
        assert_eq!(fixture.head_bytes().await, before, "{failing:?}");
    }
}

/// The PUT is told the key is taken and the read finds nothing under it, as
/// when the sweep deletes the object in between.
#[tokio::test]
async fn a_verify_read_that_finds_nothing_puts_again() {
    let bytes = Bytes::from_static(b"a rollup object");
    let hash = *blake3::hash(&bytes).as_bytes();
    let key = rollup_manifest_object_key(&tenant(), HOUR_B, &hash);
    let taken = |occurrence| {
        FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite).with_occurrence(occurrence),
        )
    };

    let store = Arc::new(MemoryStore::new());
    let rig = Rig::new(store.clone(), taken(Occurrence::Nth(1)));
    let catalog = Catalog::new(rig.clone(), config(1)).expect("catalog");
    let mut counters = RequestCounters::default();
    let put = catalog
        .put_rollup_object(&key, &hash, bytes.clone(), &mut counters)
        .await;
    assert_eq!(put.expect("put"), RollupPut::Stored);
    let conflicts = |rig: &Rig| {
        rig.faults
            .fault_count(Op::Put, FaultKind::FailedConditionalWrite)
    };
    assert_eq!(conflicts(&rig), 1);
    assert_eq!(
        (counters.rollup_manifest_puts, counters.rollup_verify_gets),
        (2, 1)
    );
    let stored = store.get(&key, GetRange::Full).await.expect("stored").data;
    assert_eq!(stored, bytes);

    // The second outcome is taken as a first one: `AlreadyExists` is verified
    // again. The object is there this time.
    let blip = Rule::new(Op::Get, ScriptedFault::NotFoundBlip).with_occurrence(Occurrence::Nth(1));
    let rig = Rig::new(store, FaultPlan::empty().with_rule(blip));
    let catalog = Catalog::new(rig.clone(), config(1)).expect("catalog");
    let mut counters = RequestCounters::default();
    let put = catalog
        .put_rollup_object(&key, &hash, bytes.clone(), &mut counters)
        .await;
    assert_eq!(put.expect("put"), RollupPut::Stored);
    assert_eq!(rig.faults.fault_count(Op::Get, FaultKind::NotFoundBlip), 1);
    assert_eq!(
        (counters.rollup_manifest_puts, counters.rollup_verify_gets),
        (2, 2)
    );

    // A store that keeps answering both ways fails the write after four rounds.
    let rig = Rig::new(Arc::new(MemoryStore::new()), taken(Occurrence::Always));
    let catalog = Catalog::new(rig.clone(), config(1)).expect("catalog");
    let put = catalog
        .put_rollup_object(&key, &hash, bytes, &mut RequestCounters::default())
        .await;
    assert!(
        matches!(&put, Err(CatalogError::Store(StoreError::NotFound))),
        "{put:?}"
    );
    assert_eq!(conflicts(&rig), 4);
}

/// Neither return that writes no HEAD reads the manifest: the one before the
/// snapshot load, and the one after a refold request changed nothing.
#[tokio::test]
async fn a_fold_with_nothing_to_do_reads_no_manifest() {
    let fixture = Fixture::new().await;
    let before = fixture.head_bytes().await;
    for (now_ns, refold) in [
        (now_at_seal(HOUR_B), &[][..]),
        (now_at_seal(HOUR_B - 1), &[]),
        (now_at_seal(HOUR_B), &[HOUR_A]),
    ] {
        let rig = fixture.rig();
        let report = server_fold(&rig, now_ns, refold).await.expect("fold");
        assert!(report.no_op, "{report:?}");
        assert_eq!(report.refold_hours_reconciled, refold.len());
        assert_eq!(
            rig.rollup_requests(&fixture.reference.key),
            RollupRequests::default()
        );
        assert_eq!(rig.puts(), 0);
    }
    assert_eq!(fixture.head_bytes().await, before);
}

/// The rollup requests of one fold that writes a HEAD at its first CAS, over a
/// store that pages two keys at a time. `idx/` holds the two parts and the
/// manifest, so the walk is two pages.
#[tokio::test]
async fn the_rollup_requests_of_a_fold_are_pinned_by_case() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Case {
        NoneNamed,
        Unchanged,
        OneDayDropped,
        NotFound,
    }
    let pages = 2;
    let mut uncounted_gets = None;
    for (case, expected) in [
        (Case::NoneNamed, RollupRequests::default()),
        (
            Case::Unchanged,
            RollupRequests {
                manifest_gets: 1,
                list_pages: pages,
                ..Default::default()
            },
        ),
        (
            Case::OneDayDropped,
            RollupRequests {
                manifest_gets: 1,
                list_pages: pages,
                manifest_puts: 1,
                verify_gets: 0,
            },
        ),
        (
            Case::NotFound,
            RollupRequests {
                manifest_gets: 1,
                ..Default::default()
            },
        ),
    ] {
        let fixture = Fixture::over(MemoryStore::with_page_size(2)).await;
        fixture.commit_outside_the_days().await;
        match case {
            Case::NoneNamed => {
                let bare = head_naming(&fixture.store, Signal::Metrics, None).await;
                put_bytes(&fixture.store, &metrics_head_key(), bare).await;
            }
            Case::Unchanged => {}
            // In an event hour of day B that had no source.
            Case::OneDayDropped => {
                commit(&fixture.store, 11, HOUR_B + 1, HOUR_B + 1).await;
            }
            Case::NotFound => {
                let lost = fixture.store.delete(&fixture.reference.key).await;
                lost.expect("delete the manifest");
            }
        }
        let rig = fixture.rig();
        let report = advance(&rig).await.expect("fold");
        assert_eq!(rig.head_puts(), 1, "{case:?}");
        let named = &fixture.reference.key;
        assert_eq!(rig.rollup_requests(named), expected, "{case:?}");
        assert_eq!(RollupRequests::reported(&report), expected, "{case:?}");
        // Each kind is in its total too. The GET of the fixture's segment, which
        // is no RSEG object, is left out of `get_requests` in every case.
        assert_eq!(report.put_requests, rig.puts(), "{case:?}");
        let gets = rig.count(Op::Get, |_| true) - report.get_requests;
        let first = *uncounted_gets.get_or_insert(gets);
        assert_eq!(gets, first, "{case:?}");
        let days = fixture.named_days().await.map(|days| days.len());
        let expected_days = match case {
            Case::NoneNamed | Case::NotFound => None,
            Case::Unchanged => Some(2),
            Case::OneDayDropped => Some(1),
        };
        assert_eq!(days, expected_days, "{case:?}");
    }
}

/// `catalog-head` at 2 admits every fold but one that would carry a manifest,
/// which needs 3 and otherwise writes nothing. A HEAD without a manifest stays
/// at the version its content needs whichever of the two is active.
#[tokio::test]
async fn carrying_a_manifest_needs_catalog_head_three_and_other_folds_do_not() {
    for (active, named) in [(2, false), (3, false), (2, true), (3, true)] {
        let fixture = Fixture::new().await;
        if !named {
            let bare = head_naming(&fixture.store, Signal::Metrics, None).await;
            put_bytes(&fixture.store, &metrics_head_key(), bare).await;
        }
        fixture.commit_outside_the_days().await;
        let before = fixture.head_bytes().await;
        let now = now_at_seal(HOUR_B + 1);
        let mut versions = BASELINE_CATALOG_VERSIONS;
        versions[0] = (compat::FAMILY_CATALOG_HEAD, active);
        let view = refreshed_compat_view(Arc::new(MemoryStore::new()), now, Some(&versions)).await;
        let rig = fixture.rig();
        let folded = policed_fold(&rig, now, &[], Some(view)).await;
        let case = format!("catalog-head {active}, manifest named: {named}");
        if named && active == 2 {
            assert!(
                matches!(&folded, Err(CatalogError::InvalidConfig(_))),
                "{case}: {folded:?}"
            );
            assert_eq!(rig.puts(), 0, "{case}");
            assert_eq!(fixture.head_bytes().await, before, "{case}");
            continue;
        }
        folded.unwrap_or_else(|err| panic!("{case}: {err}"));
        let head = fixture.head().await;
        assert_eq!(head.watermark_hour, HOUR_B + 1, "{case}");
        assert_eq!(head.format_version, if named { 3 } else { 1 }, "{case}");
        assert_eq!(head.rollups.is_some(), named, "{case}");
    }
}

/// Every way a fold replaces a HEAD that decodes: a new hour to seal, a refold
/// request at the same watermark, a commit found in an hour an operator seal
/// holds open, and a rebuild because a previous part is gone. With HEAD itself
/// deleted the next fold names no manifest.
#[tokio::test]
async fn every_fold_that_replaces_head_carries_its_manifest() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Path {
        Advance,
        RefoldOnly,
        HeldOpen,
        Rebuild,
    }
    for path in [
        Path::Advance,
        Path::RefoldOnly,
        Path::HeldOpen,
        Path::Rebuild,
    ] {
        let fixture = Fixture::new().await;
        // Day B alone, so a change anywhere else keeps the reference.
        let (reference, manifest) = encode_manifest(HOUR_B, std::slice::from_ref(&fixture.day_b));
        fixture.name(&reference, manifest).await;
        match path {
            Path::Advance => fixture.commit_outside_the_days().await,
            Path::RefoldOnly => publish_tombstone(&fixture.store, 0, HOUR_A).await,
            Path::HeldOpen => {
                commit(&fixture.store, 3, HOUR_B, DAY_C * 24).await;
            }
            Path::Rebuild => {
                fixture.commit_outside_the_days().await;
                let part = fixture.head().await.parts[0].key.clone();
                fixture.store.delete(&part).await.expect("delete a part");
            }
        }
        let rig = fixture.rig();
        let report = match path {
            Path::Advance | Path::Rebuild => advance(&rig).await,
            Path::RefoldOnly => server_fold(&rig, now_at_seal(HOUR_B), &[HOUR_A]).await,
            Path::HeldOpen => hold_open(&rig).await,
        }
        .unwrap_or_else(|err| panic!("{path:?}: {err}"));
        assert!(!report.no_op, "{path:?}");
        assert_eq!(report.rebuilt, path == Path::Rebuild, "{path:?}");
        let head = fixture.head().await;
        assert_eq!(head.rollups.as_ref(), Some(&reference), "{path:?}");
        assert_eq!(head.format_version, HEAD_FORMAT_VERSION_3, "{path:?}");

        let deleted = fixture.store.delete(&metrics_head_key()).await;
        deleted.expect("delete HEAD");
        let rebuilt = advance(&rig).await.expect("a fold with no HEAD");
        assert!(rebuilt.rebuilt, "{path:?}");
        let head = fixture.head().await;
        assert_eq!(head.rollups, None, "{path:?}");
        assert_eq!(head.format_version, HEAD_FORMAT_VERSION_1, "{path:?}");
    }
}
