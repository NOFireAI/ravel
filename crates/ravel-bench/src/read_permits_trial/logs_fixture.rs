//! The logs fixture: L1 parts of log lines, and the statement that reads them.
//!
//! Part `p` of [`LogsFixtureConfig::parts`] is one shard bucket: an ingest hour
//! of its own, over which its lines are spread evenly in event time. Its
//! flushes are written with `RlogWriter` and merged into one part by
//! `ravel_maintain::compact_bucket`. The lines are [`super::log_lines`]'s.
//!
//! The statement counts the lines whose body holds [`WORD`], written as a
//! `LIKE` with a wildcard on both sides, which prunes no block
//! (docs/query-engine.md, the `BodyMatch` arms). [`scanned_every_block`] holds
//! each answer to having decoded every block.

use std::path::Path;

use anyhow::{Context, ensure};
use bytes::Bytes;
use ravel_commit::record::{self, NewCommitRecord};
use ravel_logseg::{
    AttrValue, LogRecord, ObjectIdentity, RlogConfig, RlogReader, RlogWriter, footer,
    stream_attrs_bytes,
};
use ravel_types::logstream::log_stream_id;
use ravel_types::{Signal, TenantId, TimeRange};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::fixture::{
    CompactedPart, FixtureIndex, FixtureQuery, FixtureShape, compact_one_part, extremes,
    last_ingest_hour, save_parts,
};
use super::log_lines::{WORD, line};
use super::server::QUERY_TENANT;
use crate::l1_listing_charge::{BucketPlace, L0Bucket, L0Object, NS_PER_HOUR};
use crate::saturation_run::tenant;

/// Lines in one block of a compacted part, the writer's block target
/// (`RlogConfig::default`). [`build`] refuses parts cut into other blocks.
pub const LINES_PER_BLOCK: usize = 8_192;

/// The shape of a logs fixture.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogsFixtureConfig {
    pub parts: usize,
    pub flushes_per_part: usize,
    pub lines_per_flush: usize,
}

impl LogsFixtureConfig {
    /// Eight parts of 32 flushes of 4,096 lines: 131,072 lines and 16 blocks
    /// each.
    pub const PRODUCTION: LogsFixtureConfig = LogsFixtureConfig {
        parts: 8,
        flushes_per_part: 32,
        lines_per_flush: 4_096,
    };

    pub fn lines_per_part(&self) -> usize {
        self.flushes_per_part * self.lines_per_flush
    }

    pub fn blocks_per_part(&self) -> usize {
        self.lines_per_part().div_ceil(LINES_PER_BLOCK)
    }

    pub fn blocks(&self) -> usize {
        self.parts * self.blocks_per_part()
    }

    pub(super) fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            self.parts > 0 && self.lines_per_flush > 0 && self.flushes_per_part > 1,
            "a logs fixture needs parts, lines, and two flushes to merge in each part"
        );
        Ok(())
    }
}

/// What one part holds. All but the last two are read back from the object.
struct PartFigures {
    stored_bytes: u64,
    /// Uncompressed bytes of all the part's pages.
    page_bytes: u64,
    /// The same by block, without the dictionary pages a row group shares.
    block_bytes: Vec<u64>,
    /// Bytes of the generated lines' bodies, and the lines that hold [`WORD`].
    body_bytes: u64,
    with_word: u64,
}

pub(super) async fn build(dir: &Path, config: &LogsFixtureConfig) -> anyhow::Result<FixtureIndex> {
    let tenant = tenant(QUERY_TENANT);
    let last_hour = last_ingest_hour();
    let first_hour = last_hour + 1 - config.parts as i64;
    let (keys, parts) = save_parts(dir, &tenant, Signal::Logs, config.parts, |part| {
        let (config, tenant) = (*config, tenant.clone());
        let hour = first_hour + part as i64;
        async move { build_part(&config, tenant, part, hour).await }
    })
    .await?;

    let blocks = || parts.iter().flat_map(|p| p.block_bytes.iter().copied());
    let floor = ravel_cpu_gate::DEFAULT_INLINE_FLOOR_BYTES;
    let gated = blocks().filter(|b| *b >= floor).count();
    ensure!(
        gated == config.blocks() && blocks().count() == config.blocks(),
        "{gated} of {} blocks are at or above the read gate's floor, expected {}",
        blocks().count(),
        config.blocks()
    );
    let total = |f: fn(&PartFigures) -> u64| parts.iter().map(f).sum::<u64>();
    let query = format!("SELECT count(*) AS n FROM logs WHERE body LIKE '%{WORD}%'");
    let expected_count = total(|p| p.with_word);
    Ok(FixtureIndex {
        shape: FixtureShape::Logs(*config),
        stamp: json!({
            "shape": config,
            "rows": config.parts * config.lines_per_part(),
            "blocks": config.blocks(),
            "blocks_at_or_above_the_inline_floor": gated,
            "block_uncompressed_bytes_min_max": extremes(blocks())?,
            "body_bytes": total(|p| p.body_bytes),
            "uncompressed_bytes": total(|p| p.page_bytes),
            "stored_bytes": total(|p| p.stored_bytes),
            "part_bytes_min_max": extremes(parts.iter().map(|p| p.stored_bytes))?,
            "query": query,
            "expected_count": expected_count,
        }),
        query: FixtureQuery::Sql {
            query,
            start_s: first_hour * 3_600,
            end_s: (last_hour + 1) * 3_600,
        },
        expected_count,
        keys,
    })
}

async fn build_part(
    config: &LogsFixtureConfig,
    tenant: TenantId,
    part: usize,
    hour: i64,
) -> anyhow::Result<(CompactedPart, PartFigures)> {
    let lines = config.lines_per_part();
    let window = TimeRange {
        start_ns: hour * NS_PER_HOUR,
        end_ns: (hour + 1) * NS_PER_HOUR,
    };
    let place = BucketPlace {
        tenant,
        hour: u32::try_from(hour).context("ingest hour")?,
        end_ns: window.end_ns,
    };
    let step_ns = NS_PER_HOUR / lines as i64;
    let mut bucket = L0Bucket {
        signal: Signal::Logs,
        objects: Vec::with_capacity(config.flushes_per_part),
        l0_bytes: 0,
        samples: 0,
        series: 0,
    };
    let (mut body_bytes, mut with_word) = (0, 0);
    for flush in 0..config.flushes_per_part {
        let first = flush * config.lines_per_flush;
        let records: Vec<LogRecord> = (first..first + config.lines_per_flush)
            .map(|i| {
                let ts_ns = window.start_ns + i as i64 * step_ns;
                record_of((part * lines + i) as u64, ts_ns)
            })
            .collect();
        body_bytes += records.iter().map(|r| r.body.len() as u64).sum::<u64>();
        with_word += records.iter().filter(|r| r.body.contains(WORD)).count() as u64;
        let (object, size, streams) = flush_object(&place, flush, records)?;
        bucket.objects.push(object);
        bucket.l0_bytes += size;
        bucket.samples += config.lines_per_flush as u64;
        bucket.series = bucket.series.max(streams);
    }
    let compacted = compact_one_part(&bucket, &place, window, lines as u64).await?;
    let (page_bytes, block_bytes) = uncompressed_bytes(&compacted.data)?;
    let figures = PartFigures {
        stored_bytes: compacted.data.len() as u64,
        page_bytes,
        block_bytes,
        body_bytes,
        with_word,
    };
    Ok((compacted, figures))
}

fn record_of(i: u64, ts_ns: i64) -> LogRecord {
    let line = line(i);
    let resource = [
        (
            "service.name".to_owned(),
            AttrValue::Str(line.service.to_owned()),
        ),
        (
            "host.name".to_owned(),
            AttrValue::Str(format!("node-{}", line.host)),
        ),
    ];
    LogRecord {
        stream_id: log_stream_id(&resource, "", "", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "", "", &[]),
        ts_ns,
        observed_ts_ns: ts_ns,
        severity_num: line.severity.0,
        severity_text: line.severity.1.to_owned(),
        body: line.body,
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: Vec::new(),
    }
}

/// Flush `flush` of the bucket at `place`, its size and its streams.
fn flush_object(
    place: &BucketPlace,
    flush: usize,
    records: Vec<LogRecord>,
) -> anyhow::Result<(L0Object, u64, usize)> {
    let tenant_hash = place.tenant.hash();
    let writer_seq = flush as u64 + 1;
    let writer_id = Uuid::from_u128(u128::from(writer_seq));
    let times = || records.iter().map(|r| r.ts_ns);
    let (min_ts_ns, max_ts_ns) = (
        times().min().context("an empty flush")?,
        times().max().context("an empty flush")?,
    );
    let rows = records.len() as u64;
    let streams: std::collections::HashSet<_> = records.iter().map(|r| r.stream_id).collect();
    let mut writer = RlogWriter::new(
        RlogConfig::default(),
        ObjectIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: *writer_id.as_bytes(),
            writer_epoch: 1,
            writer_seq,
        },
    );
    for record in records {
        writer.push(record)?;
    }
    let data = Bytes::from(writer.finish()?);
    let size = data.len() as u64;
    let record = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Logs,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq,
        object_size: size,
        content_hash: *blake3::hash(&data).as_bytes(),
        sample_count: rows,
        series_count: streams.len() as u64,
        min_event_ts_ns: min_ts_ns,
        max_event_ts_ns: max_ts_ns,
        min_ingest_ts_ns: min_ts_ns,
        max_ingest_ts_ns: max_ts_ns,
        segment_format_version: u32::from(footer::VERSION),
        created_unix_ns: max_ts_ns,
        ingest_hour_bucket: place.hour,
    })?;
    Ok((L0Object::of(&record, data)?, size, streams.len()))
}

/// The uncompressed bytes of a part's pages, all of them and by block. The read
/// gate's job size for every block of a part is at least its largest block's
/// figure here (`max_block_uncompressed_len` in `ravel_query`'s
/// `log_fetcher.rs`, which adds the dictionary pages).
fn uncompressed_bytes(part: &[u8]) -> anyhow::Result<(u64, Vec<u64>)> {
    let footer = footer::open(part)?;
    ensure!(
        footer.level == 1,
        "the part is at level {}, not 1",
        footer.level
    );
    let directories = RlogReader::<[u8]>::decode_directories(part, &RlogConfig::default())?;
    let mut blocks = vec![0u64; usize::try_from(footer.block_count)?];
    let mut dictionaries = 0;
    for group in &directories.page_dir().groups {
        for chunk in &group.chunks {
            let dictionary = chunk.dict_page();
            dictionaries += dictionary.map_or(0, |d| d.uncomp_len);
            for page in chunk.pages.iter().skip(usize::from(dictionary.is_some())) {
                let block = (group.first_block + page.block) as usize;
                *blocks.get_mut(block).context("a page of no block")? += page.uncomp_len;
            }
        }
    }
    Ok((dictionaries + blocks.iter().sum::<u64>(), blocks))
}

/// Refuses an answer that a count index or an object's statistics gave, or for
/// which the scan decoded another number of blocks than the fixture holds.
/// `stats` is the response's `stats` object.
pub(super) fn scanned_every_block(stats: &Value, blocks: usize) -> Result<(), String> {
    let pruning = &stats["pruning"];
    let figure = |name: &str| pruning[name].as_u64();
    let expected = [
        ("blocksTotal", blocks as u64),
        ("blocksScanned", blocks as u64),
        ("segmentsAnsweredFromStamp", 0),
        ("segmentsAnsweredFromCstat", 0),
    ];
    if stats.get("countIndex").is_some()
        || stats.get("decodedCache").is_some()
        || expected.iter().any(|(name, n)| figure(name) != Some(*n))
    {
        return Err(format!(
            "not {blocks} scanned blocks: countIndex {}, decodedCache {}, pruning {pruning}",
            stats["countIndex"], stats["decodedCache"]
        ));
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_without_a_full_scan_is_refused() {
        let scanned = || {
            json!({"pruning": {
                "blocksTotal": 4,
                "blocksScanned": 4,
                "segmentsAnsweredFromStamp": 0,
                "segmentsAnsweredFromCstat": 0,
            }})
        };
        scanned_every_block(&scanned(), 4).unwrap();
        for (pointer, value) in [
            ("blocksScanned", 3),
            ("blocksTotal", 5),
            ("segmentsAnsweredFromStamp", 1),
            ("segmentsAnsweredFromCstat", 1),
        ] {
            let mut stats = scanned();
            stats["pruning"][pointer] = json!(value);
            scanned_every_block(&stats, 4).expect_err(pointer);
        }
        for section in ["countIndex", "decodedCache"] {
            let mut stats = scanned();
            stats[section] = json!({});
            scanned_every_block(&stats, 4).expect_err(section);
        }
        scanned_every_block(&json!({}), 4).expect_err("no stats");
    }
}
