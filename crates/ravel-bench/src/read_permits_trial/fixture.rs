//! The compacted parts a trial queries, built once and kept as files.
//! [`super::logs_fixture`] holds what only the logs fixture needs.
//!
//! Part `p` of [`FixtureConfig::parts`] is one shard bucket in an ingest hour
//! of its own: `series` series of `l1_listing_charge`'s mix on a
//! `scrape_secs` grid, `scrapes_per_flush` scrapes to an L0 flush, compacted
//! by `ravel_maintain::compact_bucket` with no part size cap. The parts are
//! adjacent in event time, so one series spans them all. The newest ingest
//! hour ended at least three hours before the build, past the sealing horizon
//! of the fold that follows.

use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, bail, ensure};
use bytes::Bytes;
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_segment::{ReaderLimits, decode_catalog_matching_v4, open_from_full};
use ravel_types::{LabelSet, METRIC_NAME_LABEL, Signal, TenantId, TimeRange};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::TrialSignal;
use super::logs_fixture::LogsFixtureConfig;
use super::server::{QUERY_TENANT, server_cli};
use crate::l1_listing_charge::{
    BucketGrid, BucketPlace, L0Bucket, NS_PER_HOUR, SECTION_LABEL_DICT, SECTION_SERIES_IDS,
    SECTION_SERIES_META, build_bucket_at, compact_window_at, series_labels,
};
use crate::saturation_run::{catalog_decode_bytes, tenant, wall_now_ns};

const INDEX_FILE: &str = "index.json";
const INSTANCE_LABEL: &str = "instance";
/// Parts built at once; each holds its flushes and its merge in memory.
const BUILDERS: usize = 4;

/// The shape of a metrics fixture.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FixtureConfig {
    pub parts: usize,
    pub series: usize,
    pub scrape_secs: i64,
    pub scrapes_per_flush: i64,
    pub flushes_per_part: i64,
}

impl FixtureConfig {
    /// Eight parts of 360 series and 3,636 flushes of 11 scrapes, 14,398,560
    /// samples each.
    pub const PRODUCTION: FixtureConfig = FixtureConfig {
        parts: 8,
        series: 360,
        scrape_secs: 15,
        scrapes_per_flush: 11,
        flushes_per_part: 3_636,
    };

    fn steps(&self) -> i64 {
        self.flushes_per_part * self.scrapes_per_flush
    }

    pub fn samples_per_part(&self) -> u64 {
        self.series as u64 * self.steps().unsigned_abs()
    }

    fn grid(&self) -> BucketGrid {
        BucketGrid {
            series: self.series,
            scrape_secs: self.scrape_secs,
            steps: self.steps(),
            steps_per_flush: self.scrapes_per_flush,
            created_step_ns: NS_PER_HOUR / (self.flushes_per_part + 1),
        }
    }

    fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            self.parts > 0
                && self.series > 0
                && self.scrape_secs > 0
                && self.scrapes_per_flush > 0
                && self.flushes_per_part > 1,
            "a fixture needs parts, series and scrapes, and two flushes to merge in each part"
        );
        ensure!(
            self.steps() * self.grid().interval_ns() >= NS_PER_HOUR,
            "a part must span at least its ingest hour, or a later part's samples would lie \
             after the hour they were ingested in"
        );
        Ok(())
    }

    /// Where part `part` goes when the newest part's ingest hour is `last`.
    fn place(&self, tenant: &TenantId, part: usize, last: i64) -> anyhow::Result<BucketPlace> {
        let back = (self.parts - 1 - part) as i64;
        let span = self.steps() * self.grid().interval_ns();
        Ok(BucketPlace {
            tenant: tenant.clone(),
            hour: u32::try_from(last - back).context("ingest hour")?,
            end_ns: last * NS_PER_HOUR - back * span,
        })
    }
}

/// The shape of a fixture of either signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FixtureShape {
    Metrics(FixtureConfig),
    Logs(LogsFixtureConfig),
}

impl From<&FixtureConfig> for FixtureShape {
    fn from(config: &FixtureConfig) -> Self {
        FixtureShape::Metrics(*config)
    }
}

impl FixtureShape {
    pub fn signal(&self) -> TrialSignal {
        match self {
            FixtureShape::Metrics(_) => TrialSignal::Metrics,
            FixtureShape::Logs(_) => TrialSignal::Logs,
        }
    }

    /// Jobs one query runs at the signal's decode site on the read gate: one
    /// to a part for metrics, one to a block for logs.
    pub fn decodes_per_query(&self) -> usize {
        match self {
            FixtureShape::Metrics(config) => config.parts,
            FixtureShape::Logs(config) => config.blocks(),
        }
    }
}

/// What every client asks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum FixtureQuery {
    /// An instant query and its evaluation time.
    Promql { query: String, time_s: i64 },
    /// A SQL statement and its time window.
    Sql {
        query: String,
        start_s: i64,
        end_s: i64,
    },
}

/// What a saved fixture holds, beside its objects.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FixtureIndex {
    pub shape: FixtureShape,
    pub query: FixtureQuery,
    /// Samples or lines the query counts.
    pub expected_count: u64,
    /// What the report states of the fixture.
    pub stamp: Value,
    /// Every object's key; object `i` is the file `i`.
    pub(super) keys: Vec<String>,
}

fn object_file(dir: &Path, i: usize) -> PathBuf {
    dir.join(format!("{i}.object"))
}

impl FixtureIndex {
    fn read(dir: &Path) -> anyhow::Result<FixtureIndex> {
        let text = std::fs::read_to_string(dir.join(INDEX_FILE))
            .with_context(|| format!("no fixture in {}", dir.display()))?;
        Ok(serde_json::from_str(&text)?)
    }

    /// Puts every object of the fixture in `dir` into `store`.
    pub async fn load(dir: &Path, store: &dyn ObjectStoreBackend) -> anyhow::Result<FixtureIndex> {
        let index = FixtureIndex::read(dir)?;
        for (i, key) in index.keys.iter().enumerate() {
            let bytes = Bytes::from(std::fs::read(object_file(dir, i))?);
            store
                .put(key, bytes, PutOptions::create_if_absent())
                .await?;
        }
        Ok(index)
    }
}

/// Uses the fixture in `dir` when it has `shape`, else builds one there on
/// `runtime`.
pub fn ensure_fixture(
    dir: &Path,
    shape: impl Into<FixtureShape>,
    runtime: &tokio::runtime::Runtime,
) -> anyhow::Result<FixtureIndex> {
    let shape = shape.into();
    match &shape {
        FixtureShape::Metrics(config) => config.validate()?,
        FixtureShape::Logs(config) => config.validate()?,
    }
    if let Ok(index) = FixtureIndex::read(dir)
        && index.shape == shape
    {
        return Ok(index);
    }
    std::fs::create_dir_all(dir)?;
    // The objects of another shape are about to be overwritten.
    match std::fs::remove_file(dir.join(INDEX_FILE)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    let index = runtime.block_on(async {
        match &shape {
            FixtureShape::Metrics(config) => build(dir, config).await,
            FixtureShape::Logs(config) => super::logs_fixture::build(dir, config).await,
        }
    })?;
    // Written last, so an index names only objects that are there.
    std::fs::write(dir.join(INDEX_FILE), serde_json::to_string(&index)?)?;
    Ok(index)
}

/// The newest ingest hour of a fixture built now.
pub(super) fn last_ingest_hour() -> i64 {
    wall_now_ns() / NS_PER_HOUR - 4
}

/// The smallest and the largest of `values`.
pub(super) fn extremes(values: impl Iterator<Item = u64> + Clone) -> anyhow::Result<(u64, u64)> {
    Ok((
        values.clone().min().context("no part")?,
        values.max().context("no part")?,
    ))
}

/// One compacted part: the bytes of its data object, and what is left of its
/// bucket's store once the flushes it replaces are gone.
pub(super) struct CompactedPart {
    pub(super) data: Bytes,
    objects: Vec<(String, Bytes)>,
}

/// Compacts `bucket` into the one part it must give, holding `rows` samples or
/// lines.
pub(super) async fn compact_one_part(
    bucket: &L0Bucket,
    place: &BucketPlace,
    window: TimeRange,
    rows: u64,
) -> anyhow::Result<CompactedPart> {
    let compacted = compact_window_at(bucket, place, window, u64::MAX >> 1).await?;
    let [part] = compacted.parts.as_slice() else {
        bail!(
            "compacted into {} parts, expected one",
            compacted.parts.len()
        );
    };
    ensure!(
        part.sample_count == rows,
        "the part holds {} samples or lines, expected {rows}",
        part.sample_count,
    );
    let data = compacted
        .store
        .get(&part.data_object_key, GetRange::Full)
        .await?
        .data;
    let superseded: HashSet<&str> = bucket.keys().collect();
    let mut objects = Vec::new();
    for object in list_all(compacted.store.as_ref(), "").await? {
        if !superseded.contains(object.key.as_str()) {
            let bytes = compacted.store.get(&object.key, GetRange::Full).await?.data;
            objects.push((object.key, bytes));
        }
    }
    Ok(CompactedPart { data, objects })
}

/// Builds `parts` parts of `tenant`, [`BUILDERS`] at once, folds the catalog
/// over them, and writes every object to `dir`. `build` gives part `p` and its
/// figures. Returns the objects' keys and the figures by part.
pub(super) async fn save_parts<T, F>(
    dir: &Path,
    tenant: &TenantId,
    signal: Signal,
    parts: usize,
    build: impl Fn(usize) -> F,
) -> anyhow::Result<(Vec<String>, Vec<T>)>
where
    T: Send + 'static,
    F: Future<Output = anyhow::Result<(CompactedPart, T)>> + Send + 'static,
{
    let builders = Arc::new(tokio::sync::Semaphore::new(BUILDERS));
    let mut tasks = Vec::with_capacity(parts);
    for part in 0..parts {
        let built = build(part);
        let builders = Arc::clone(&builders);
        tasks.push(tokio::spawn(async move {
            let _builder = builders.acquire_owned().await?;
            built.await.with_context(|| format!("part {part}"))
        }));
    }
    let store = Arc::new(MemoryStore::new());
    let mut figures = Vec::with_capacity(parts);
    for task in tasks {
        let (built, of_part) = task.await??;
        figures.push(of_part);
        for (key, bytes) in built.objects {
            store
                .put(&key, bytes, PutOptions::create_if_absent())
                .await?;
        }
    }
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    // A server refuses a catalog folded for another shard count than its own.
    let catalog_config = CatalogConfig {
        shard_count: server_cli(1)?.shards,
        ..CatalogConfig::default()
    };
    let folded = Catalog::new(backend, catalog_config)?
        .fold(
            &tenant.hash(),
            signal,
            Uuid::new_v4(),
            wall_now_ns(),
            &[],
            None,
        )
        .await?;
    ensure!(
        folded.entry_count == parts as u64,
        "the fold holds {} entries for {parts} parts",
        folded.entry_count,
    );

    let mut keys = Vec::new();
    for object in list_all(store.as_ref(), "").await? {
        let bytes = store.get(&object.key, GetRange::Full).await?.data;
        std::fs::write(object_file(dir, keys.len()), &bytes)?;
        keys.push(object.key);
    }
    Ok((keys, figures))
}

/// Bytes of a metrics part, and the decoded length of its catalog sections, the
/// read gate's job size.
struct PartBytes {
    wire: u64,
    catalog: u64,
}

async fn build(dir: &Path, config: &FixtureConfig) -> anyhow::Result<FixtureIndex> {
    let tenant = tenant(QUERY_TENANT);
    let last_hour = last_ingest_hour();
    let labels = series_labels(config.series)?;
    let chosen = labels.first().context("the fixture holds no series")?;
    let (keys, parts) = save_parts(dir, &tenant, Signal::Metrics, config.parts, |part| {
        let place = config.place(&tenant, part, last_hour);
        let (config, chosen) = (*config, chosen.clone());
        async move { build_part(&config, &place?, &chosen).await }
    })
    .await?;
    let of = |name: &str| {
        chosen
            .iter()
            .find(|l| l.name == name)
            .map(|l| l.value.clone())
            .with_context(|| format!("the chosen series has no {name}"))
    };
    let span_s = config.parts as i64 * config.steps() * config.scrape_secs;
    let query = format!(
        "count_over_time({}{{{INSTANCE_LABEL}=\"{}\"}}[{span_s}s])",
        of(METRIC_NAME_LABEL)?,
        of(INSTANCE_LABEL)?
    );
    let expected_count = (config.parts as i64 * config.steps()).unsigned_abs();
    Ok(FixtureIndex {
        shape: config.into(),
        stamp: json!({
            "shape": config,
            "samples_per_part": config.samples_per_part(),
            "part_bytes_min_max": extremes(parts.iter().map(|p| p.wire))?,
            "catalog_decoded_bytes_min_max": extremes(parts.iter().map(|p| p.catalog))?,
            "query": query,
            "expected_count": expected_count,
        }),
        query: FixtureQuery::Promql {
            query,
            // The last scrape. The range reaches back to one interval before
            // the first, and its start is open, so it holds every sample.
            time_s: last_hour * 3_600 - config.scrape_secs,
        },
        expected_count,
        keys,
    })
}

async fn build_part(
    config: &FixtureConfig,
    place: &BucketPlace,
    chosen: &LabelSet,
) -> anyhow::Result<(CompactedPart, PartBytes)> {
    let grid = config.grid();
    let bucket = build_bucket_at(&grid, place, None)?;
    let part = compact_one_part(
        &bucket,
        place,
        place.window(&grid),
        config.samples_per_part(),
    )
    .await?;
    check_provenance(&part.data, chosen, config)?;
    let catalog = catalog_decode_bytes(&part.data)?;
    ensure!(
        catalog >= ravel_cpu_gate::DEFAULT_INLINE_FLOOR_BYTES,
        "a catalog of {catalog} bytes decodes inline, below the read gate's floor"
    );
    let wire = part.data.len() as u64;
    Ok((part, PartBytes { wire, catalog }))
}

/// Refuses a part in which a sample of the `chosen` series carries no
/// provenance, read through the decoder the query's catalog decode runs.
fn check_provenance(data: &[u8], chosen: &LabelSet, config: &FixtureConfig) -> anyhow::Result<()> {
    let limits = ReaderLimits::default();
    let located = open_from_full(data, limits)?;
    let section = |kind: u32| {
        located
            .footer
            .sections
            .iter()
            .find(|s| s.kind == kind)
            .and_then(|s| data.get(s.offset as usize..(s.offset + s.len) as usize))
            .with_context(|| format!("the part has no catalog section of kind {kind}"))
    };
    let equals: Vec<(&str, &str)> = chosen
        .iter()
        .map(|l| (l.name.as_str(), l.value.as_str()))
        .collect();
    let entries = decode_catalog_matching_v4(
        &located.footer,
        located.version,
        section(SECTION_LABEL_DICT)?,
        section(SECTION_SERIES_IDS)?,
        section(SECTION_SERIES_META)?,
        &equals,
        limits,
    )?;
    let with_provenance: usize = entries
        .iter()
        .flat_map(|e| e.per_sample_provenance.iter().flatten())
        .map(Vec::len)
        .sum();
    ensure!(
        entries.len() == 1 && with_provenance as i64 == config.steps(),
        "{} series match, {with_provenance} of {} samples carry provenance",
        entries.len(),
        config.steps()
    );
    Ok(())
}
