//! The tenant side of the token census (issue #5062): which objects a census
//! reads, how they group into compaction outputs (the census unit), and the
//! built-in fixture tenant it can read instead of a real one.
//!
//! The objects come from one logs resolve through ravel-catalog with
//! provisioning enforcement on, so the tenant's own shard-generation history
//! decides the shards scanned for each hour, as it does for the server and
//! the CLI fold. Without it a resolve scans one implicit generation at a
//! configured count and drops every shard past it.

use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::Bytes;
use ravel_catalog::{
    AbsentPolicy, Catalog, CatalogConfig, SegmentLevel, SegmentRef, ShardGeneration,
    append_generation, provisioning_key, read_generations_from_store, validate_or_adopt,
};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{erasure, keys, publish, record, signal};
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_proto::commit::v1::{
    CommitRecord, CompactionInputIdentity, CompactionPart, CompactionRecord,
    ErasurePredicateMatcher, ErasureRequest,
};
use ravel_types::accounting::QueryAccounting;
use ravel_types::{Signal, TenantHash, TimeRange};
use serde::Serialize;
use uuid::Uuid;

use crate::token_census::selection::{OutputRefusal, OutputSelection};
use crate::token_census::{OutputKey, fixture_objects, group_by_output, rlog_object};

const NS_PER_HOUR: i64 = 3_600_000_000_000;

/// The event-time range a census resolves: every event time the catalog
/// accepts, so no segment is out of scope for its event times. Ingest hours
/// are still bounded by the resolve's `now_ns` plus the clock skew allowance.
pub const ALL_EVENT_TIMES: TimeRange = TimeRange {
    start_ns: i64::MIN,
    end_ns: i64::MAX,
};

/// Where the shard count a census scanned under came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ShardSource {
    /// The tenant's provisioning record and its generation history.
    Record,
    /// `--shard-count`, for a tenant with no provisioning record.
    Flag,
}

impl ShardSource {
    pub fn name(self) -> &'static str {
        match self {
            ShardSource::Record => "record",
            ShardSource::Flag => "flag",
        }
    }
}

/// The served objects of one logs resolve and the state it was taken in.
/// [`Served::select`] narrows the objects, and with them every count taken
/// from them; the shard, watermark and erasure fields stay the tenant's.
pub struct Served {
    pub segments: Vec<SegmentRef>,
    /// The largest shard count of any generation the resolve scanned under.
    pub shard_count: u32,
    /// How many generations the resolve's history holds.
    pub shard_generations: usize,
    pub shard_source: ShardSource,
    /// HEAD's watermark hour, read after the resolve; `None` when the
    /// tenant's logs were never folded.
    pub watermark_hour: Option<u32>,
    /// Pending erasure requests the snapshot carries. The census does not
    /// apply them: its counts include rows they would filter.
    pub pending_erasure: usize,
    pub objects_l0: usize,
    pub objects_l1: usize,
    /// The outputs `segments` holds.
    pub selection: OutputSelection,
}

impl Served {
    pub fn live_bytes(&self) -> u64 {
        self.segments.iter().map(|s| s.object_size).sum()
    }

    /// The served objects by compaction output, the census unit: by shard,
    /// then ingest hour, and snapshot order inside an output.
    pub fn outputs(&self) -> Vec<(OutputKey, Vec<&SegmentRef>)> {
        group_by_output(&self.segments, output_key)
    }

    /// Only `selection`'s outputs, refused when one of them is not served.
    pub fn select(mut self, selection: OutputSelection) -> Result<Served, OutputRefusal> {
        if let OutputSelection::Only(keys) = &selection {
            let served: BTreeSet<OutputKey> = self.segments.iter().map(output_key).collect();
            let missing: Vec<OutputKey> = keys
                .iter()
                .filter(|k| !served.contains(k))
                .copied()
                .collect();
            if !missing.is_empty() {
                return Err(OutputRefusal::NotServed {
                    missing,
                    served: served.len(),
                });
            }
            self.segments.retain(|s| keys.contains(&output_key(s)));
            self.objects_l1 = count_l1(&self.segments);
            self.objects_l0 = self.segments.len() - self.objects_l1;
        }
        self.selection = selection;
        Ok(self)
    }
}

fn count_l1(segments: &[SegmentRef]) -> usize {
    segments
        .iter()
        .filter(|s| matches!(s.level, SegmentLevel::L1 { .. }))
        .count()
}

/// The compaction output `seg` belongs to.
pub fn output_key(seg: &SegmentRef) -> OutputKey {
    OutputKey {
        shard: seg.shard,
        ingest_hour_bucket: seg.ingest_hour_bucket,
    }
}

/// A logs catalog with provisioning enforcement, configured at
/// `shard_count`: the generation-0 count when a record exists, the only
/// count when it does not.
pub fn census_catalog(
    store: Arc<dyn ObjectStoreBackend>,
    shard_count: u32,
) -> Result<Catalog, String> {
    Ok(Catalog::new(
        store,
        CatalogConfig {
            shard_count,
            ..CatalogConfig::default()
        },
    )
    .map_err(|e| format!("catalog: {e}"))?
    .with_provisioning_enforcement())
}

/// Resolves `tenant`'s logs over [`ALL_EVENT_TIMES`] at `now_ns`.
///
/// With a provisioning record, its history decides the shards, and a
/// `shard_count_flag` other than the current generation's count is refused.
/// Without one, `shard_count_flag` is required and is the one generation.
pub async fn resolve_served(
    store: Arc<dyn ObjectStoreBackend>,
    tenant: TenantHash,
    now_ns: i64,
    shard_count_flag: Option<u32>,
) -> Result<Served, String> {
    let recorded = read_generations_from_store(store.as_ref(), &tenant, Signal::Logs)
        .await
        .map_err(|e| format!("provisioning record: {e}"))?;
    let (config_count, shard_source) = match (recorded.as_deref(), shard_count_flag) {
        (Some(gens), flag) => {
            let (Some(first), Some(last)) = (gens.first(), gens.last()) else {
                return Err("provisioning record holds no generation".into());
            };
            if let Some(f) = flag
                && f != last.shard_count
            {
                return Err(format!(
                    "--shard-count {f} disagrees with the provisioning record, whose current \
                     generation {} has {} shards; drop --shard-count, the record decides",
                    last.generation, last.shard_count
                ));
            }
            (first.shard_count, ShardSource::Record)
        }
        (None, Some(f)) => (f, ShardSource::Flag),
        (None, None) => {
            return Err(format!(
                "no provisioning record at {}: pass --shard-count with the tenant's logs \
                 shard count",
                provisioning_key(&tenant, Signal::Logs)
            ));
        }
    };
    let catalog = census_catalog(store, config_count)?;
    let accounting = QueryAccounting::new();
    let (snapshot, _origins, generations): (_, _, Vec<ShardGeneration>) = catalog
        .resolve_pruned_with_generations(
            &tenant,
            Signal::Logs,
            ALL_EVENT_TIMES,
            &[],
            now_ns,
            None,
            &accounting,
        )
        .await
        .map_err(|e| format!("resolve: {e}"))?;
    let watermark_hour = catalog
        .head_watermark_hour(&tenant, Signal::Logs)
        .await
        .map_err(|e| format!("HEAD: {e}"))?;
    let objects_l1 = count_l1(&snapshot.segments);
    Ok(Served {
        shard_count: generations.iter().map(|g| g.shard_count).max().unwrap_or(0),
        shard_generations: generations.len(),
        shard_source,
        watermark_hour,
        pending_erasure: snapshot.pending_erasure.len(),
        objects_l0: snapshot.segments.len() - objects_l1,
        objects_l1,
        segments: snapshot.segments,
        selection: OutputSelection::All,
    })
}

/// The fixture's time: hour 0 is past its seal margin and folded, hour 1 is
/// not and is listed.
pub const FIXTURE_NOW_NS: i64 = 3 * NS_PER_HOUR;

/// One data object the fixture wrote: its key and size.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FixtureObject {
    pub key: String,
    pub size: u64,
}

/// What [`publish_fixture`] wrote.
#[derive(Clone, Debug)]
pub struct FixtureLayout {
    /// The objects a correct resolve serves: two L0 in hour 0 on shard 0,
    /// one L0 in hour 1 on shard 1, and the L1 part in hour 1 on shard 0.
    pub served: Vec<FixtureObject>,
    /// The two L0 in hour 1 on shard 0 the compaction supersedes, still
    /// present in the store.
    pub superseded: Vec<FixtureObject>,
}

/// Publishes the fixture tenant's logs to `store`:
///
/// - a provisioning record at 1 shard, resharded to 2 from hour 1;
/// - hour 0, shard 0: the two objects of [`fixture_objects`] as L0;
/// - hour 1, shard 0: two L0 objects and a compaction record over both whose
///   one L1 part holds their rows, all with event times before the epoch;
/// - hour 1, shard 1: one L0 object with event times in 2191;
/// - one pending erasure request;
///
/// then folds at [`FIXTURE_NOW_NS`], which seals hour 0 only.
pub async fn publish_fixture(
    store: Arc<dyn ObjectStoreBackend>,
    tenant: TenantHash,
) -> Result<FixtureLayout, String> {
    let s = store.as_ref();
    validate_or_adopt(
        s,
        &tenant,
        Signal::Logs,
        1,
        0,
        AbsentPolicy::CreateFromConfig,
    )
    .await
    .map_err(|e| format!("provisioning record: {e}"))?;
    append_generation(s, &tenant, Signal::Logs, 2, 1, 0)
        .await
        .map_err(|e| format!("reshard: {e}"))?;

    let mut served = Vec::new();
    let mut superseded = Vec::new();
    let hour0 = fixture_objects()?;
    let mut ts = 1_000;
    for (i, bytes) in hour0.into_iter().enumerate() {
        let rows = if i == 0 { 6 } else { 2 };
        let (_, obj) = put_l0(s, tenant, 0, 0, i as u64 + 1, ts, rows, bytes).await?;
        ts += rows as i64 * 1_000;
        served.push(obj);
    }

    // Hour 1's event times lie outside [0, now]: the compacted rows before
    // the epoch, the shard-1 rows in 2191.
    let before_epoch = -NS_PER_HOUR;
    let far_future = 7_000_000_000 * 1_000_000_000;
    let inputs: [&[&str]; 2] = [&["warn cache miss", "cache hit"], &["warn cache evict"]];
    let mut records = Vec::new();
    let mut ts = before_epoch;
    for (i, bodies) in inputs.iter().enumerate() {
        let seq = i as u64 + 3;
        let bytes = rlog_object(bodies, ts, seq)?;
        let (rec, obj) = put_l0(s, tenant, 0, 1, seq, ts, bodies.len() as u64, bytes).await?;
        ts += bodies.len() as i64 * 1_000;
        records.push(rec);
        superseded.push(obj);
    }
    let merged: Vec<&str> = inputs.iter().flat_map(|b| b.iter().copied()).collect();
    let part_bytes = rlog_object(&merged, before_epoch, 100)?;
    let rows = merged.len() as u64;
    served.push(put_compaction(s, tenant, &records, before_epoch, rows, part_bytes).await?);

    let shard1: &[&str] = &["shard one error", "timeout"];
    let bytes = rlog_object(shard1, far_future, 5)?;
    let (_, obj) = put_l0(s, tenant, 1, 1, 5, far_future, 2, bytes).await?;
    served.push(obj);

    put_erasure_request(s, tenant).await?;

    let report = census_catalog(Arc::clone(&store), 1)?
        .fold(
            &tenant,
            Signal::Logs,
            Uuid::from_u128(0x5062_f01d),
            FIXTURE_NOW_NS,
            &[],
            None,
        )
        .await
        .map_err(|e| format!("fold: {e}"))?;
    if report.watermark_hour != Some(0) {
        return Err(format!(
            "fixture fold sealed through {:?}, not hour 0",
            report.watermark_hour
        ));
    }
    Ok(FixtureLayout { served, superseded })
}

/// Writes `bytes` as an L0 object of `rows` rows and publishes its commit.
#[allow(clippy::too_many_arguments)]
async fn put_l0(
    store: &dyn ObjectStoreBackend,
    tenant: TenantHash,
    shard: u32,
    hour: u32,
    seq: u64,
    first_ts_ns: i64,
    rows: u64,
    bytes: Vec<u8>,
) -> Result<(CommitRecord, FixtureObject), String> {
    let version = u32::from(
        ravel_logseg::footer::trailer_version(&bytes).map_err(|e| format!("trailer: {e}"))?,
    );
    let hour_start = i64::from(hour) * NS_PER_HOUR;
    let rec = record::build(NewCommitRecord {
        tenant_hash: tenant,
        signal: Signal::Logs,
        shard,
        writer_id: Uuid::from_u128(0x5062_0000 + u128::from(seq)),
        writer_epoch: 1,
        writer_seq: seq,
        object_size: bytes.len() as u64,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        sample_count: rows,
        series_count: 1,
        min_event_ts_ns: first_ts_ns,
        max_event_ts_ns: first_ts_ns + (rows as i64 - 1) * 1_000,
        min_ingest_ts_ns: hour_start + 1_000,
        max_ingest_ts_ns: hour_start + 10_000,
        segment_format_version: version,
        created_unix_ns: hour_start + 10_000,
        ingest_hour_bucket: hour,
    })
    .map_err(|e| format!("commit record: {e}"))?;
    let key = keys::reconstruct_data_key(&rec).map_err(|e| format!("data key: {e}"))?;
    let size = bytes.len() as u64;
    store
        .put(&key, Bytes::from(bytes), PutOptions::create_if_absent())
        .await
        .map_err(|e| format!("put {key}: {e}"))?;
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .map_err(|e| format!("publish: {e}"))?;
    Ok((rec, FixtureObject { key, size }))
}

/// Writes `part` as the one L1 part of a compaction over `inputs` (all in
/// hour 1 on shard 0) and publishes the compaction record.
async fn put_compaction(
    store: &dyn ObjectStoreBackend,
    tenant: TenantHash,
    inputs: &[CommitRecord],
    first_ts_ns: i64,
    rows: u64,
    part: Vec<u8>,
) -> Result<FixtureObject, String> {
    let version = u32::from(
        ravel_logseg::footer::trailer_version(&part).map_err(|e| format!("trailer: {e}"))?,
    );
    let identities: Vec<CompactionInputIdentity> = inputs
        .iter()
        .map(|r| CompactionInputIdentity {
            writer_id: r.writer_id.clone(),
            writer_epoch: r.writer_epoch,
            writer_seq: r.writer_seq,
        })
        .collect();
    let rec = CompactionRecord {
        format_version: 1,
        tenant_hash: tenant.0.to_vec(),
        signal: signal::to_proto(Signal::Logs) as i32,
        shard: 0,
        ingest_hour_bucket: 1,
        level: 1,
        input_set_hash: erasure::compute_compaction_input_set_hash(&identities).to_vec(),
        inputs: identities,
        parts: vec![CompactionPart {
            part_index: 0,
            first_series_id: vec![0u8; 16],
            last_series_id: vec![0xff; 16],
            content_hash: blake3::hash(&part).as_bytes().to_vec(),
            object_size: part.len() as u64,
            sample_count: rows,
            series_count: 1,
            run_count: 1,
            min_event_ts_ns: first_ts_ns,
            max_event_ts_ns: first_ts_ns + (rows as i64 - 1) * 1_000,
            segment_format_version: version,
            declared_column_stats: Vec::new(),
        }],
        created_unix_ns: NS_PER_HOUR + 20_000,
        superseded_record_key: String::new(),
        count_index: None,
    };
    let part_key =
        keys::reconstruct_l1_part_key(&rec, &rec.parts[0]).map_err(|e| format!("part key: {e}"))?;
    let size = part.len() as u64;
    store
        .put(&part_key, Bytes::from(part), PutOptions::create_if_absent())
        .await
        .map_err(|e| format!("put {part_key}: {e}"))?;
    let rec_key =
        keys::compaction_record_key_for(&rec).map_err(|e| format!("compaction key: {e}"))?;
    store
        .put(
            &rec_key,
            record::encode_compaction(&rec),
            PutOptions::create_if_absent(),
        )
        .await
        .map_err(|e| format!("put {rec_key}: {e}"))?;
    Ok(FixtureObject {
        key: part_key,
        size,
    })
}

/// One pending erasure request; nothing in the fixture matches it.
async fn put_erasure_request(
    store: &dyn ObjectStoreBackend,
    tenant: TenantHash,
) -> Result<(), String> {
    let request_id = Uuid::from_u128(0x5062_dee1);
    let request = ErasureRequest {
        format_version: 1,
        tenant_hash: tenant.0.to_vec(),
        signal: signal::to_proto(Signal::Logs) as i32,
        request_id: request_id.to_string(),
        created_unix_ns: NS_PER_HOUR + 30_000,
        predicate: vec![ErasurePredicateMatcher {
            key: "user".to_string(),
            value: "token-census-fixture".to_string(),
        }],
        window_start_ns: 0,
        window_end_ns: 0,
        reason: String::new(),
    };
    let key = keys::erasure_request_key(&tenant, Signal::Logs, request_id)
        .map_err(|e| format!("erasure key: {e}"))?;
    store
        .put(
            &key,
            erasure::encode_request(&request),
            PutOptions::create_if_absent(),
        )
        .await
        .map_err(|e| format!("put {key}: {e}"))?;
    Ok(())
}
