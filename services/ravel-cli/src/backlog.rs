//! `maintain backlog`: row-level L0 compaction backlog per (shard, hour),
//! read from the commit and compaction records under a tenant signal's `c/`
//! prefix. Read-only: it issues LIST and GET requests and nothing else.
//!
//! An hour counts as sealed once its late-commit cutoff plus the settle
//! allowance has passed ([`Bucket::is_plannable`] under the late-commit fence,
//! ADR-4561). Sealed is necessary for a compactor to take an hour, not
//! sufficient: the compactor's listing gate also refuses an hour whose listing
//! holds a retention tombstone, any compaction record or any rewrite record,
//! so the unnamed on-time rows of such an hour are stranded, not eligible. The
//! compaction
//! records that supersede inputs are the ones
//! [`select_authoritative_compaction_records`] keeps, the rule the resolver,
//! the sweep and the migrate census use.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, anyhow, bail};
use ravel_catalog::select_authoritative_compaction_records;
use ravel_commit::keys::{self, BucketEntry};
use ravel_commit::record;
use ravel_maintain::Bucket;
use ravel_maintain::config::{CompactorConfig, LATE_COMMIT_SETTLE_NS};
use ravel_maintain::read::is_late_stamp;
use ravel_object_store::{DrainStep, GetRange, MAX_LIST_PAGES, ObjectStoreBackend, drain_pages};
use ravel_proto::commit::v1::{CompactionInputIdentity, CompactionRecord, CountIndexRef};
use ravel_types::{Signal, TenantHash, TenantId};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::maintain::SignalArg;
use crate::store::{TaskCallMeter, TaskCalls};

/// GETs kept in flight at once while reading records not in the cache.
pub const DEFAULT_GET_CONCURRENCY: usize = 32;

/// The signal reported when `--signal` is omitted.
pub const DEFAULT_SIGNAL: SignalArg = SignalArg::Logs;

/// The first ingest hour reported when `--from-hour` is omitted.
pub const DEFAULT_FROM_HOUR: u32 = 0;

/// The last ingest hour reported when `--to-hour` is omitted.
pub const DEFAULT_TO_HOUR: u32 = u32::MAX;

const NS_PER_SECOND: i64 = 1_000_000_000;
const CACHE_FORMAT: u32 = 1;

/// One `maintain backlog` invocation.
#[derive(Debug, Clone)]
pub struct BacklogOptions {
    pub tenant: String,
    pub signal: SignalArg,
    /// Whether `signal` is the default rather than a `--signal` the operator
    /// passed, so an empty report can say which signal it looked at.
    pub signal_defaulted: bool,
    pub from_hour: Option<u32>,
    pub to_hour: Option<u32>,
    pub now_ns: i64,
    pub cache_file: Option<PathBuf>,
    pub get_concurrency: usize,
}

/// This command's own store requests, so a caller can subtract them from the
/// store's operation totals. `bytes_read` is the body bytes of every GET as
/// returned to this command; retries inside the store client are not visible
/// here and are not counted.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct BacklogRequests {
    pub list_pages: u64,
    pub get: u64,
    pub bytes_read: u64,
    /// Records whose counts came from `--cache-file` instead of a GET.
    pub cache_hits: u64,
}

/// One (shard, hour) bucket.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct BucketBacklog {
    pub shard: u32,
    pub hour: u32,
    /// Listed L0 commit records, on time and late.
    pub commit_records: u64,
    /// Rows of the on-time commit records.
    pub committed_rows: u64,
    /// Commit records stamped at or after the hour's late-commit cutoff.
    pub late_commit_records: u64,
    /// Rows of those late commit records.
    pub late_rows: u64,
    /// Listed compaction records, winning or not.
    pub compaction_records: u64,
    /// Compaction records the winner rule keeps.
    pub winning_compaction_records: u64,
    /// Rows of the listed commit records a winning compaction record names,
    /// each record counted once.
    pub superseded_rows: u64,
    /// Inputs a winning compaction record names whose commit record is no
    /// longer listed (the superseded-input sweep removed it).
    pub superseded_inputs_unlisted: u64,
    /// On-time rows no winning record names, in a sealed hour whose listing
    /// holds no tombstone, compaction record or rewrite record: the rows a
    /// compactor takes on its next pass over the hour.
    pub eligible_outstanding_rows: u64,
    /// On-time rows no winning record names, in an hour not yet sealed whose
    /// listing holds no tombstone, compaction record or rewrite record.
    pub unsealed_rows: u64,
    /// On-time rows no winning record names, in an untombstoned hour whose
    /// listing holds a compaction record (winning or not) or a rewrite record.
    /// No compactor takes them, sealed or not.
    pub stranded_rows: u64,
    pub sealed: bool,
    /// When the hour became plannable, in unix nanoseconds; `None` before.
    pub plannable_since_ns: Option<i64>,
    /// `now - plannable_since_ns` in whole seconds, for an hour with
    /// eligible outstanding rows; `None` otherwise.
    pub oldest_eligible_age_s: Option<i64>,
    /// Selective-erasure rewrite records listed in the hour. Their inputs are
    /// not counted as superseded.
    pub rewrite_records: u64,
    /// The hour carries a retention tombstone; its rows are not counted as
    /// eligible.
    pub tombstoned: bool,
}

/// Per-shard summary.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ShardBacklog {
    pub shard: u32,
    pub eligible_outstanding_rows: u64,
    pub stranded_rows: u64,
    /// The earliest hour of the shard with eligible outstanding rows.
    pub oldest_eligible_hour: Option<u32>,
    pub oldest_eligible_age_s: Option<i64>,
}

/// Every count field is a sum over the reported buckets (`buckets` counts
/// them); `oldest_eligible_age_s` is a maximum over the shards.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct BacklogTotals {
    pub buckets: u64,
    pub commit_records: u64,
    pub committed_rows: u64,
    pub late_commit_records: u64,
    pub late_rows: u64,
    pub compaction_records: u64,
    pub superseded_rows: u64,
    pub eligible_outstanding_rows: u64,
    pub unsealed_rows: u64,
    pub stranded_rows: u64,
    /// The largest per-shard `oldest_eligible_age_s`.
    pub oldest_eligible_age_s: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct BacklogReport {
    pub tenant: String,
    pub signal: &'static str,
    /// `default` or `flag`.
    pub signal_source: &'static str,
    pub now_ns: i64,
    pub from_hour: Option<u32>,
    pub to_hour: Option<u32>,
    pub buckets: Vec<BucketBacklog>,
    pub shards: Vec<ShardBacklog>,
    pub totals: BacklogTotals,
    pub requests: BacklogRequests,
    /// The calls of `requests`, by the task they count under.
    pub store_calls_by_task: TaskCalls,
    /// Set when no bucket was found: which signal was looked at and that it
    /// held nothing in range.
    pub notice: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CachedInput {
    writer_id: String,
    writer_epoch: u64,
    writer_seq: u64,
}

/// A compaction record's `count_index` (field 12), kept so the record rebuilt
/// from the cache matches the version it carries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CachedCountIndex {
    kind: u32,
    container_version: u32,
    blake3: String,
    size: u64,
}

/// What the report reads from one immutable record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum CacheEntry {
    Commit {
        rows: u64,
    },
    Compaction {
        format_version: u32,
        inputs: Vec<CachedInput>,
        input_set_hash: String,
        superseded_record_key: String,
        /// Absent from an entry an older build cached, which could not read a
        /// record that sets the field.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        count_index: Option<CachedCountIndex>,
    },
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct CacheFile {
    format: u32,
    entries: BTreeMap<String, CacheEntry>,
}

#[derive(Debug, Default)]
struct BucketKeys {
    /// Commit record key and its store `last_modified` in unix ms.
    commits: Vec<(String, i64)>,
    compactions: Vec<String>,
    rewrites: u64,
    tombstoned: bool,
}

fn signal_name(signal: Signal) -> &'static str {
    match signal {
        Signal::Metrics => "metrics",
        Signal::Logs => "logs",
        Signal::Spans => "spans",
        Signal::Profiles => "profiles",
        Signal::Alerts => "alerts",
        Signal::Audit => "audit",
    }
}

fn load_cache(path: &Path) -> anyhow::Result<CacheFile> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(CacheFile {
                format: CACHE_FORMAT,
                entries: BTreeMap::new(),
            });
        }
        Err(err) => return Err(err).with_context(|| format!("reading {}", path.display())),
    };
    let cache: CacheFile = serde_json::from_slice(&bytes)
        .with_context(|| format!("{} is not a backlog cache file", path.display()))?;
    if cache.format != CACHE_FORMAT {
        bail!(
            "{} has cache format {}, this build reads {CACHE_FORMAT}; delete it to rebuild",
            path.display(),
            cache.format
        );
    }
    Ok(cache)
}

fn save_cache(path: &Path, cache: &CacheFile) -> anyhow::Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    let bytes = serde_json::to_vec(cache)?;
    std::fs::write(&tmp, bytes).with_context(|| format!("writing {}", tmp.display()))?;
    std::fs::rename(&tmp, path)
        .with_context(|| format!("renaming {} to {}", tmp.display(), path.display()))?;
    Ok(())
}

fn entry_of(key: &str, data: &[u8], is_commit: bool) -> anyhow::Result<CacheEntry> {
    if is_commit {
        let rec = record::decode(data).map_err(|err| anyhow!("commit record {key}: {err}"))?;
        let addressed = keys::commit_key_for_record(&rec)
            .map_err(|err| anyhow!("commit record {key}: {err}"))?;
        if addressed != key {
            bail!("commit record {key} names identity {addressed}");
        }
        return Ok(CacheEntry::Commit {
            rows: rec.sample_count,
        });
    }
    let rec =
        record::decode_compaction(data).map_err(|err| anyhow!("compaction record {key}: {err}"))?;
    Ok(CacheEntry::Compaction {
        format_version: rec.format_version,
        inputs: rec
            .inputs
            .iter()
            .map(|input| CachedInput {
                writer_id: input.writer_id.clone(),
                writer_epoch: input.writer_epoch,
                writer_seq: input.writer_seq,
            })
            .collect(),
        input_set_hash: hex::encode(&rec.input_set_hash),
        superseded_record_key: rec.superseded_record_key,
        count_index: rec.count_index.map(|index| CachedCountIndex {
            kind: index.kind,
            container_version: index.container_version,
            blake3: hex::encode(index.blake3),
            size: index.size,
        }),
    })
}

/// The fields of a compaction record the winner rule reads.
fn compaction_from_entry(
    key: &str,
    entry: &CacheEntry,
    tenant_hash: &TenantHash,
    signal: Signal,
    shard: u32,
    hour: u32,
) -> anyhow::Result<CompactionRecord> {
    let CacheEntry::Compaction {
        format_version,
        inputs,
        input_set_hash,
        superseded_record_key,
        count_index,
    } = entry
    else {
        bail!("cache entry for {key} is not a compaction record");
    };
    let count_index = match count_index {
        Some(index) => Some(CountIndexRef {
            kind: index.kind,
            container_version: index.container_version,
            blake3: hex::decode(&index.blake3).with_context(|| {
                format!("cache entry for {key} has a malformed count_index blake3")
            })?,
            size: index.size,
        }),
        None => None,
    };
    Ok(CompactionRecord {
        format_version: *format_version,
        tenant_hash: tenant_hash.0.to_vec(),
        signal: ravel_commit::signal::to_proto(signal) as i32,
        shard,
        ingest_hour_bucket: hour,
        level: 1,
        inputs: inputs
            .iter()
            .map(|input| CompactionInputIdentity {
                writer_id: input.writer_id.clone(),
                writer_epoch: input.writer_epoch,
                writer_seq: input.writer_seq,
            })
            .collect(),
        input_set_hash: hex::decode(input_set_hash)
            .with_context(|| format!("cache entry for {key} has a malformed input_set_hash"))?,
        parts: Vec::new(),
        created_unix_ns: 0,
        superseded_record_key: superseded_record_key.clone(),
        count_index,
    })
}

/// Read every key in `wanted` with a full GET, `concurrency` at a time.
async fn fetch_entries(
    store: &Arc<dyn ObjectStoreBackend>,
    wanted: Vec<(String, bool)>,
    concurrency: usize,
    requests: &mut BacklogRequests,
) -> anyhow::Result<Vec<(String, CacheEntry)>> {
    let mut out = Vec::with_capacity(wanted.len());
    let mut pending = wanted.into_iter();
    let mut set = tokio::task::JoinSet::new();
    loop {
        while set.len() < concurrency.max(1) {
            let Some((key, is_commit)) = pending.next() else {
                break;
            };
            let store = Arc::clone(store);
            set.spawn(async move {
                let got = store
                    .get(&key, GetRange::Full)
                    .await
                    .map_err(|err| anyhow!("GET {key}: {err}"));
                (key, is_commit, got)
            });
        }
        let Some(joined) = set.join_next().await else {
            break;
        };
        let (key, is_commit, got) = joined.context("record GET task failed")?;
        requests.get += 1;
        let got = got?;
        requests.bytes_read += got.data.len() as u64;
        let entry = entry_of(&key, got.data.as_ref(), is_commit)?;
        out.push((key, entry));
    }
    Ok(out)
}

/// Build the backlog report for one tenant signal.
pub async fn backlog(
    store: Arc<dyn ObjectStoreBackend>,
    opts: &BacklogOptions,
) -> anyhow::Result<BacklogReport> {
    let tenant_hash = TenantId::new(&opts.tenant).hash();
    let signal = opts.signal.to_signal();
    let config = CompactorConfig::default();
    let ranged = opts.from_hour.is_some() || opts.to_hour.is_some();
    let from = opts.from_hour.unwrap_or(DEFAULT_FROM_HOUR);
    let to = opts.to_hour.unwrap_or(DEFAULT_TO_HOUR);
    if from > to {
        bail!("--from-hour {from} is after --to-hour {to}");
    }
    let (store, meter) = TaskCallMeter::wrap(store);
    let mut requests = BacklogRequests::default();

    let prefix = format!("t/{}/{}/c/", tenant_hash.to_hex(), signal.key_prefix());
    let mut metas = Vec::new();
    let mut list_pages = 0u64;
    let unaddressable = drain_pages(
        &prefix,
        None,
        MAX_LIST_PAGES,
        |_start_after, token| {
            list_pages += 1;
            store.list(&prefix, token)
        },
        |meta| {
            metas.push(meta);
            Ok::<_, ravel_object_store::StoreError>(DrainStep::Continue)
        },
    )
    .await
    .map_err(|err| anyhow!("listing {prefix}: {err}"))?;
    requests.list_pages = list_pages;
    if let Some(first) = unaddressable.sample.first() {
        bail!(
            "listing {prefix} found {} key(s) no request can address, first {:?}",
            unaddressable.count,
            first.key
        );
    }

    let mut buckets: BTreeMap<(u32, u32), BucketKeys> = BTreeMap::new();
    for meta in metas {
        let entry = keys::partition_bucket_entry(&meta.key)
            .map_err(|err| anyhow!("unrecognized key under {prefix}: {err}"))?;
        let (shard, hour) = match &entry {
            BucketEntry::CommitRecord(p) => (p.shard, p.ingest_hour_bucket),
            BucketEntry::CompactionRecord(p) => (p.shard, p.ingest_hour_bucket),
            BucketEntry::RewriteRecord(p) => (p.shard, p.ingest_hour_bucket),
            BucketEntry::Tombstone(p) => (p.shard, p.ingest_hour_bucket),
        };
        if hour < from || hour > to {
            continue;
        }
        let keys_of = buckets.entry((shard, hour)).or_default();
        match entry {
            BucketEntry::CommitRecord(_) => {
                keys_of.commits.push((meta.key, meta.last_modified_unix_ms))
            }
            BucketEntry::CompactionRecord(_) => keys_of.compactions.push(meta.key),
            BucketEntry::RewriteRecord(_) => keys_of.rewrites += 1,
            BucketEntry::Tombstone(_) => keys_of.tombstoned = true,
        }
    }
    if !ranged {
        buckets.retain(|_, keys_of| !keys_of.commits.is_empty());
    }

    let mut cache = match &opts.cache_file {
        Some(path) => load_cache(path)?,
        None => CacheFile {
            format: CACHE_FORMAT,
            entries: BTreeMap::new(),
        },
    };
    let mut entries: BTreeMap<String, CacheEntry> = BTreeMap::new();
    let mut wanted = Vec::new();
    for keys_of in buckets.values() {
        let listed = keys_of
            .commits
            .iter()
            .map(|(key, _)| (key, true))
            .chain(keys_of.compactions.iter().map(|key| (key, false)));
        for (key, is_commit) in listed {
            match cache.entries.remove(key) {
                Some(entry) => {
                    requests.cache_hits += 1;
                    entries.insert(key.clone(), entry);
                }
                None => wanted.push((key.clone(), is_commit)),
            }
        }
    }
    for (key, entry) in fetch_entries(&store, wanted, opts.get_concurrency, &mut requests).await? {
        entries.insert(key, entry);
    }

    let mut report = BacklogReport {
        tenant: opts.tenant.clone(),
        signal: signal_name(signal),
        signal_source: if opts.signal_defaulted {
            "default"
        } else {
            "flag"
        },
        now_ns: opts.now_ns,
        from_hour: opts.from_hour,
        to_hour: opts.to_hour,
        ..BacklogReport::default()
    };

    for (&(shard, hour), keys_of) in &buckets {
        let bucket = Bucket::new(tenant_hash, signal, shard, hour);
        let cutoff_ns = bucket.late_commit_cutoff_ns(&config);
        let sealed = bucket.is_plannable(opts.now_ns, None, &config);
        let plannable_since_ns = sealed.then(|| cutoff_ns.saturating_add(LATE_COMMIT_SETTLE_NS));

        let mut records = Vec::with_capacity(keys_of.compactions.len());
        for key in &keys_of.compactions {
            let entry = entries
                .get(key)
                .ok_or_else(|| anyhow!("compaction record {key} was not read"))?;
            records.push((
                key.as_str(),
                compaction_from_entry(key, entry, &tenant_hash, signal, shard, hour)?,
            ));
        }
        let selection = select_authoritative_compaction_records(&records).map_err(|err| {
            anyhow!("resolving compaction records of shard {shard} hour {hour}: {err}")
        })?;
        let mut named: BTreeSet<String> = BTreeSet::new();
        let mut winners = 0u64;
        for (key, rec) in &records {
            if selection.is_excluded(key) {
                continue;
            }
            winners += 1;
            for input in &rec.inputs {
                let writer_id = Uuid::parse_str(&input.writer_id).map_err(|_| {
                    anyhow!(
                        "compaction record {key} names writer id {:?}",
                        input.writer_id
                    )
                })?;
                named.insert(keys::commit_key(
                    &tenant_hash,
                    signal,
                    shard,
                    hour,
                    writer_id,
                    input.writer_epoch,
                    input.writer_seq,
                )?);
            }
        }

        let mut row = BucketBacklog {
            shard,
            hour,
            compaction_records: keys_of.compactions.len() as u64,
            winning_compaction_records: winners,
            sealed,
            plannable_since_ns,
            rewrite_records: keys_of.rewrites,
            tombstoned: keys_of.tombstoned,
            ..BucketBacklog::default()
        };
        // The two listing conditions of ravel_maintain's private
        // `compact::listing_gate` after its tombstone check: any compaction
        // record (AlreadyCompacted) or any rewrite record (RewritePresent)
        // ends the bucket before planning.
        let gated = !keys_of.compactions.is_empty() || keys_of.rewrites > 0;
        let mut listed: HashSet<&str> = HashSet::with_capacity(keys_of.commits.len());
        for (key, last_modified_ms) in &keys_of.commits {
            listed.insert(key.as_str());
            let Some(CacheEntry::Commit { rows }) = entries.get(key) else {
                bail!("commit record {key} was not read");
            };
            let rows = *rows;
            let is_named = named.contains(key);
            row.commit_records += 1;
            if is_named {
                row.superseded_rows += rows;
            }
            if is_late_stamp(*last_modified_ms, cutoff_ns) {
                row.late_commit_records += 1;
                row.late_rows += rows;
                continue;
            }
            row.committed_rows += rows;
            if is_named || keys_of.tombstoned {
                continue;
            }
            if gated {
                row.stranded_rows += rows;
            } else if sealed {
                row.eligible_outstanding_rows += rows;
            } else {
                row.unsealed_rows += rows;
            }
        }
        row.superseded_inputs_unlisted = named
            .iter()
            .filter(|key| !listed.contains(key.as_str()))
            .count() as u64;
        if let Some(since) = plannable_since_ns
            && row.eligible_outstanding_rows > 0
        {
            row.oldest_eligible_age_s = Some(opts.now_ns.saturating_sub(since) / NS_PER_SECOND);
        }
        report.buckets.push(row);
    }

    let mut shards: BTreeMap<u32, ShardBacklog> = BTreeMap::new();
    for row in &report.buckets {
        let shard = shards.entry(row.shard).or_insert_with(|| ShardBacklog {
            shard: row.shard,
            ..ShardBacklog::default()
        });
        shard.eligible_outstanding_rows += row.eligible_outstanding_rows;
        shard.stranded_rows += row.stranded_rows;
        // Buckets are in (shard, hour) order, so the first eligible hour seen
        // is the shard's oldest.
        if row.eligible_outstanding_rows > 0 && shard.oldest_eligible_hour.is_none() {
            shard.oldest_eligible_hour = Some(row.hour);
            shard.oldest_eligible_age_s = row.oldest_eligible_age_s;
        }
        let totals = &mut report.totals;
        totals.buckets += 1;
        totals.commit_records += row.commit_records;
        totals.committed_rows += row.committed_rows;
        totals.late_commit_records += row.late_commit_records;
        totals.late_rows += row.late_rows;
        totals.compaction_records += row.compaction_records;
        totals.superseded_rows += row.superseded_rows;
        totals.eligible_outstanding_rows += row.eligible_outstanding_rows;
        totals.unsealed_rows += row.unsealed_rows;
        totals.stranded_rows += row.stranded_rows;
    }
    report.totals.oldest_eligible_age_s = shards
        .values()
        .filter_map(|shard| shard.oldest_eligible_age_s)
        .max();
    report.shards = shards.into_values().collect();
    if report.buckets.is_empty() {
        let range = if ranged {
            format!("in hours {from}..={to}")
        } else {
            "with an L0 commit record".to_string()
        };
        report.notice = Some(format!(
            "signal {} ({}) chosen: no {} buckets {range} for tenant {:?}",
            report.signal,
            if opts.signal_defaulted {
                "the default; pass --signal for another"
            } else {
                "from --signal"
            },
            report.signal,
            opts.tenant
        ));
    }

    if let Some(path) = &opts.cache_file {
        // Keys read this run, cached or fetched; a key no longer listed is
        // left out and so drops from the file.
        save_cache(
            path,
            &CacheFile {
                format: CACHE_FORMAT,
                entries,
            },
        )?;
    }
    drop(cache);
    report.requests = requests;
    report.store_calls_by_task = meter.calls();
    Ok(report)
}

/// Print `report` as one JSON object, or as text lines.
pub fn print_report(report: &BacklogReport, json: bool) -> anyhow::Result<()> {
    if let Some(notice) = &report.notice {
        eprintln!("{notice}");
    }
    if json {
        println!("{}", serde_json::to_string_pretty(report)?);
        return Ok(());
    }
    for b in &report.buckets {
        println!(
            "shard={} hour={} sealed={} committed_rows={} late_rows={} superseded_rows={} \
             eligible_outstanding_rows={} unsealed_rows={} stranded_rows={} \
             oldest_eligible_age_s={}",
            b.shard,
            b.hour,
            b.sealed,
            b.committed_rows,
            b.late_rows,
            b.superseded_rows,
            b.eligible_outstanding_rows,
            b.unsealed_rows,
            b.stranded_rows,
            b.oldest_eligible_age_s
                .map_or_else(|| "-".to_string(), |age| age.to_string()),
        );
    }
    for s in &report.shards {
        println!(
            "shard={} eligible_outstanding_rows={} stranded_rows={} oldest_eligible_hour={} \
             oldest_eligible_age_s={}",
            s.shard,
            s.eligible_outstanding_rows,
            s.stranded_rows,
            s.oldest_eligible_hour
                .map_or_else(|| "-".to_string(), |hour| hour.to_string()),
            s.oldest_eligible_age_s
                .map_or_else(|| "-".to_string(), |age| age.to_string()),
        );
    }
    let t = &report.totals;
    println!(
        "total buckets={} committed_rows={} late_rows={} superseded_rows={} \
         eligible_outstanding_rows={} unsealed_rows={} stranded_rows={}",
        t.buckets,
        t.committed_rows,
        t.late_rows,
        t.superseded_rows,
        t.eligible_outstanding_rows,
        t.unsealed_rows,
        t.stranded_rows
    );
    let r = &report.requests;
    println!(
        "requests list_pages={} get={} bytes_read={} cache_hits={}",
        r.list_pages, r.get, r.bytes_read, r.cache_hits
    );
    print!("{}", report.store_calls_by_task.text());
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn record_with(count_index: Option<CountIndexRef>) -> (String, CompactionRecord) {
        let inputs = vec![CompactionInputIdentity {
            writer_id: Uuid::from_u128(7).to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        }];
        let mut rec = CompactionRecord {
            tenant_hash: vec![0x3c; 16],
            signal: ravel_commit::signal::to_proto(Signal::Logs) as i32,
            shard: 2,
            ingest_hour_bucket: 9,
            level: 1,
            input_set_hash: ravel_commit::erasure::compute_compaction_input_set_hash(&inputs)
                .to_vec(),
            inputs,
            count_index,
            ..Default::default()
        };
        record::stamp_compaction_format_version(&mut rec);
        let key = keys::compaction_record_key_for(&rec).expect("key");
        (key, rec)
    }

    /// A version 3 record read into the cache, written out and read back,
    /// rebuilds with its `count_index`, so the rebuilt record is the version
    /// its content says and passes this build's validation.
    #[test]
    fn cached_record_keeps_count_index() {
        let (key, rec) = record_with(Some(CountIndexRef {
            kind: record::COUNT_INDEX_KIND,
            container_version: 1,
            blake3: vec![0xc1; 32],
            size: 4096,
        }));
        assert_eq!(
            rec.format_version,
            record::COMPACTION_COUNT_INDEX_FORMAT_VERSION
        );
        let entry = entry_of(&key, &record::encode_compaction(&rec), false).expect("entry");
        let json = serde_json::to_vec(&entry).expect("serialize");
        let entry: CacheEntry = serde_json::from_slice(&json).expect("deserialize");
        let rebuilt =
            compaction_from_entry(&key, &entry, &TenantHash([0x3c; 16]), Signal::Logs, 2, 9)
                .expect("rebuild");
        assert_eq!(rebuilt.format_version, rec.format_version);
        assert_eq!(rebuilt.count_index, rec.count_index);
        record::validate_compaction(&rebuilt).expect("the rebuilt record is consistent");
    }

    /// An index-less record caches exactly as before the field existed, and
    /// an entry an older build wrote reads back with no `count_index`.
    #[test]
    fn index_less_entry_has_no_count_index_key() {
        let (key, rec) = record_with(None);
        let entry = entry_of(&key, &record::encode_compaction(&rec), false).expect("entry");
        let json = serde_json::to_string(&entry).expect("serialize");
        assert!(!json.contains("count_index"), "{json}");
        let older: CacheEntry = serde_json::from_str(&json).expect("deserialize");
        let rebuilt =
            compaction_from_entry(&key, &older, &TenantHash([0x3c; 16]), Signal::Logs, 2, 9)
                .expect("rebuild");
        assert_eq!(rebuilt.count_index, None);
        assert_eq!(rebuilt.format_version, record::COMPACTION_FORMAT_VERSION);
    }
}
