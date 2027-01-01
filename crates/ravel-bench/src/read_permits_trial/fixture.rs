//! The compacted parts a trial queries, built once and kept as files.
//!
//! Part `p` of [`FixtureConfig::parts`] is one shard bucket in an ingest hour
//! of its own: `series` series of `l1_listing_charge`'s mix on a
//! `scrape_secs` grid, `scrapes_per_flush` scrapes to an L0 flush, compacted
//! by `ravel_maintain::compact_bucket` with no part size cap. The parts are
//! adjacent in event time, so one series spans them all. The newest ingest
//! hour ended at least three hours before the build, past the sealing horizon
//! of the fold that follows.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, bail, ensure};
use bytes::Bytes;
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_segment::{ReaderLimits, decode_catalog_matching_v4, open_from_full};
use ravel_types::{LabelSet, METRIC_NAME_LABEL, Signal, TenantId};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::server::{QUERY_TENANT, server_cli};
use crate::l1_listing_charge::{
    BucketGrid, BucketPlace, NS_PER_HOUR, SECTION_LABEL_DICT, SECTION_SERIES_IDS,
    SECTION_SERIES_META, build_bucket_at, compact_window_at, series_labels,
};
use crate::saturation_run::{catalog_decode_bytes, tenant, wall_now_ns};

const INDEX_FILE: &str = "index.json";
const INSTANCE_LABEL: &str = "instance";
/// Parts built at once; each holds its flushes and its merge in memory.
const BUILDERS: usize = 4;

/// The shape of a fixture.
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

/// What a saved fixture holds, beside its objects.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FixtureIndex {
    pub config: FixtureConfig,
    /// The instant query every client runs, and its evaluation time.
    pub query: String,
    pub time_s: i64,
    /// Samples the query counts.
    pub expected_count: u64,
    pub samples: u64,
    /// Bytes of the smallest and of the largest part.
    pub part_bytes: (u64, u64),
    /// Decoded length of the catalog sections of the smallest and of the
    /// largest part, the read gate's job size.
    pub catalog_bytes: (u64, u64),
    /// Every object's key; object `i` is the file `i`.
    keys: Vec<String>,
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

/// Uses the fixture in `dir` when it has `config`'s shape, else builds one
/// there on `runtime`.
pub fn ensure_fixture(
    dir: &Path,
    config: &FixtureConfig,
    runtime: &tokio::runtime::Runtime,
) -> anyhow::Result<FixtureIndex> {
    config.validate()?;
    if let Ok(index) = FixtureIndex::read(dir)
        && index.config == *config
    {
        return Ok(index);
    }
    std::fs::create_dir_all(dir)?;
    // The objects of another shape are about to be overwritten.
    match std::fs::remove_file(dir.join(INDEX_FILE)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    runtime.block_on(build(dir, config))
}

struct BuiltPart {
    objects: Vec<(String, Bytes)>,
    wire_bytes: u64,
    catalog_bytes: u64,
}

async fn build(dir: &Path, config: &FixtureConfig) -> anyhow::Result<FixtureIndex> {
    let tenant = tenant(QUERY_TENANT);
    let last_hour = wall_now_ns() / NS_PER_HOUR - 4;
    let labels = series_labels(config.series)?;
    let chosen = labels.first().context("the fixture holds no series")?;
    let builders = Arc::new(tokio::sync::Semaphore::new(BUILDERS));
    let mut tasks = Vec::with_capacity(config.parts);
    for part in 0..config.parts {
        let place = config.place(&tenant, part, last_hour)?;
        let (config, chosen) = (*config, chosen.clone());
        let builders = Arc::clone(&builders);
        tasks.push(tokio::spawn(async move {
            let _builder = builders.acquire_owned().await?;
            build_part(&config, &place, &chosen)
                .await
                .with_context(|| format!("part {part}"))
        }));
    }
    let store = Arc::new(MemoryStore::new());
    let (mut part_bytes, mut catalog_bytes) = (Vec::new(), Vec::new());
    for task in tasks {
        let built = task.await??;
        part_bytes.push(built.wire_bytes);
        catalog_bytes.push(built.catalog_bytes);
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
            Signal::Metrics,
            Uuid::new_v4(),
            wall_now_ns(),
            &[],
            None,
        )
        .await?;
    ensure!(
        folded.entry_count == config.parts as u64,
        "the fold holds {} entries for {} parts",
        folded.entry_count,
        config.parts
    );

    let mut keys = Vec::new();
    for object in list_all(store.as_ref(), "").await? {
        let bytes = store.get(&object.key, GetRange::Full).await?.data;
        std::fs::write(object_file(dir, keys.len()), &bytes)?;
        keys.push(object.key);
    }
    let of = |name: &str| {
        chosen
            .iter()
            .find(|l| l.name == name)
            .map(|l| l.value.clone())
            .with_context(|| format!("the chosen series has no {name}"))
    };
    let span_s = config.parts as i64 * config.steps() * config.scrape_secs;
    let extremes = |values: &[u64]| -> anyhow::Result<(u64, u64)> {
        let min = values.iter().min().context("no part")?;
        Ok((*min, *values.iter().max().unwrap_or(min)))
    };
    let index = FixtureIndex {
        config: *config,
        query: format!(
            "count_over_time({}{{{INSTANCE_LABEL}=\"{}\"}}[{span_s}s])",
            of(METRIC_NAME_LABEL)?,
            of(INSTANCE_LABEL)?
        ),
        // The last scrape. The range reaches back to one interval before the
        // first, and its start is open, so it holds every sample.
        time_s: last_hour * 3_600 - config.scrape_secs,
        expected_count: (config.parts as i64 * config.steps()).unsigned_abs(),
        samples: config.parts as u64 * config.samples_per_part(),
        part_bytes: extremes(&part_bytes)?,
        catalog_bytes: extremes(&catalog_bytes)?,
        keys,
    };
    // Written last, so an index names only objects that are there.
    std::fs::write(dir.join(INDEX_FILE), serde_json::to_string(&index)?)?;
    Ok(index)
}

async fn build_part(
    config: &FixtureConfig,
    place: &BucketPlace,
    chosen: &LabelSet,
) -> anyhow::Result<BuiltPart> {
    let grid = config.grid();
    let bucket = build_bucket_at(&grid, place, None)?;
    let compacted = compact_window_at(&bucket, place, place.window(&grid), u64::MAX >> 1).await?;
    let [part] = compacted.parts.as_slice() else {
        bail!(
            "compacted into {} parts, expected one",
            compacted.parts.len()
        );
    };
    ensure!(
        part.sample_count == config.samples_per_part(),
        "the part holds {} samples, expected {}",
        part.sample_count,
        config.samples_per_part()
    );
    let data = compacted
        .store
        .get(&part.data_object_key, GetRange::Full)
        .await?
        .data;
    check_provenance(&data, chosen, config)?;

    let superseded: HashSet<&str> = bucket.keys().collect();
    let mut objects = Vec::new();
    for object in list_all(compacted.store.as_ref(), "").await? {
        if !superseded.contains(object.key.as_str()) {
            let bytes = compacted.store.get(&object.key, GetRange::Full).await?.data;
            objects.push((object.key, bytes));
        }
    }
    let catalog_bytes = catalog_decode_bytes(&data)?;
    ensure!(
        catalog_bytes >= ravel_cpu_gate::DEFAULT_INLINE_FLOOR_BYTES,
        "a catalog of {catalog_bytes} bytes decodes inline, below the read gate's floor"
    );
    Ok(BuiltPart {
        objects,
        wire_bytes: data.len() as u64,
        catalog_bytes,
    })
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
