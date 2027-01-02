# MetricsBench comparator deployments

Checked-in, digest-pinned deployments of the cross-engine comparators for the
MetricsBench metrics benchmark (ADR-0927). These are the systems the
MetricsBench harness (`crates/ravel-bench`) measures Ravel against in the
**portable lane**: Prometheus Remote Write 1.0 for ingest, the Prometheus HTTP
query API for reads. Every system here receives the same logical samples and the
same queries; no Ravel-only instrumentation is ever folded into a cross-engine
score (ADR-0927 decision 1).

Ravel, the system under test, is not in `docker-compose.yml`. It runs from the
overlay `ravel.yml` in this directory, on the same s3s-fs and at the same
envelope as the comparators (see "Ravel in the portable lane" below).
`deploy/docker-compose/ravel.yml` is the product quickstart, not a benchmark
deployment, and MetricsBench does not use it.

## The comparators

| Service | What it is | Durability / storage | Remote Write 1.0 endpoint | PromQL query endpoint |
|---|---|---|---|---|
| `prometheus` | Reference PromQL engine, pinned to v3.13.1 (the same version ADR-0927 uses as the correctness oracle) | **Local-disk TSDB.** Ack = in-memory head + on-disk WAL. Not object storage. | `http://127.0.0.1:9090/api/v1/write` | `http://127.0.0.1:9090/api/v1/query` |
| `victoriametrics` | Single-node VictoriaMetrics, accepts Prometheus remote write natively | **Local-disk storage.** Ack = local storage write. Not object storage. | `http://127.0.0.1:8428/api/v1/write` | `http://127.0.0.1:8428/prometheus/api/v1/query` |
| `mimir` | Grafana Mimir 3.2.3 monolithic (`-target=all`); the ADR-0927 object-storage-native PromQL system | **Object storage (S3).** Ack = local WAL; blocks ship to S3 (s3s-fs here) later. See caveat below. | `http://127.0.0.1:9009/api/v1/push` | `http://127.0.0.1:9009/prometheus/api/v1/query` |

Supporting services: `s3s` (s3s-fs, the S3 backend for Mimir and Ravel, see
"The object store" below) and `createbuckets` (a one-shot AWS CLI container
that creates Mimir's buckets and Ravel's `ravel-metricsbench` bucket, then
exits).

### The object store

The stack's S3 endpoint is s3s-fs, the file-system backend of the s3s project,
at the `s3s-fs-0.17.0-ravel.3` release of the `NOFireAI/s3s` fork (ADR-0927
amendments 2026-10-29, 2026-11-01 and 2026-11-02). It replaced RustFS, which
sat at its one-CPU cap while ravel-server idled, so the store bounded the
Ravel row. Figures measured on RustFS are not compared with figures measured
on s3s-fs. `ravel.2` is `ravel.1` plus `TCP_NODELAY` on every accepted
connection: `ravel.1` held each response's body until the client acknowledged
its head, which added a 40 ms delayed-ACK stall to every query that touched
storage. `ravel.3` is `ravel.2` plus atomic conditional writes: `ravel.2`
checked `If-None-Match` and `If-Match` before streaming the body and published
the body and its two sidecars separately, so concurrent conditional
writers could each succeed and a body could be left beside another write's
stored checksum. Figures measured on one release are not compared with
figures measured on another. The ClickBench entry still runs `ravel.1`.

No image carries the binary. `run.sh`'s `fetch-s3s-fs` step downloads the
release asset for the Docker engine's arch (`s3s-fs-linux-x86_64` or
`s3s-fs-linux-aarch64`) into a cache outside the output directory, refuses it
with exit 65 unless its sha256 equals the constant `run.sh` carries, and
exports its path as `S3S_FS_BIN`; `docker-compose.yml` bind-mounts that path
read-only into the `s3s` service and refuses to start without it. The binary
runs inside the engine's Linux containers, so the asset follows the engine's
arch, `docker version --format '{{.Server.Arch}}'`: `amd64` or `x86_64` picks
`x86_64`, `arm64` or `aarch64` picks `aarch64` (cases n7 and n8), so a macOS
host whose `uname -m` says `arm64` fetches the `aarch64` asset. Only when the
engine does not answer does `uname -m` stand in (case n5); `object_store` in
`stamps.json` records the engine arch and which of the two it came from. The
sha256 is computed with `sha256sum`, else `shasum -a 256` (macOS; cases n9
and n10), and a host with neither is refused with exit 65 (case n11). The
pinned values:

| Asset arch | sha256 |
|---|---|
| `x86_64` | `99592a8a64cbb773c34aee9966537eb4d1091d9a91b70699220f1f34dd4b384e` |
| `aarch64` | `92d7bbbb29bd4c5aee00b5f1c280c1402e799ed8a28f497e5ba813f1ebc3eecc` |

The binary is linked against glibc and runs on the same
`gcr.io/distroless/cc-debian12:nonroot` digest the root `Dockerfile` builds
on, as root (`user: "0:0"`) so it can write the root-owned named volume
`s3s-data`. Its envelope is the one RustFS had, `cpus: "1.0"` and
`memory: 2g` (`docker-compose.yml`, the `s3s` block). It logs to stdout, so
its log lands in `compose.log` with every other service's.

## Ravel in the portable lane

Ravel runs as one more comparator, from the overlay `ravel.yml` (ADR-0927
amendment 2026-10-26 A). The image under test is a required parameter with no
default; compose refuses to start the set without it (`required variable
RAVEL_IMAGE is missing a value`):

```sh
RAVEL_IMAGE=ghcr.io/nofireai/ravel-server:<tag>@sha256:<digest> \
  docker compose -f deploy/metricsbench/docker-compose.yml \
    -f deploy/metricsbench/ravel.yml up -d
```

The image must carry `--max-series` and `--max-samples` (#3306), which no
release up to 0.27.0 does: ravel-server refuses an unknown flag at startup.
Use a release after 0.27.0, or a `publish-images` manual build of a main
commit that contains #3306 (tagged `manual-<short sha>`).

The overlay adds two services. `ravel-qualify` runs `ravel-cli --store s3
store qualify` once, after `createbuckets`, because `ravel-server` refuses to
start on an S3 store that has not been qualified. `ravel-server` then starts
in `--mode all` (gateway, query and maintenance in one process, the
counterpart of Mimir's `-target=all`).

| Service | What it is | Durability / storage | Remote Write 1.0 endpoint | PromQL query endpoint |
|---|---|---|---|---|
| `ravel-server` | Ravel, `--mode all`, 4 ingest shards, one tenant `metricsbench` | **Object storage (S3), strict Remote Write.** A 2xx means the data object and the commit record are durable in object storage before the ack (ADR-0927 decision 3). No volume: no state lives on local disk. s3s-fs here, so the ADR-0927 decision 10 caveat above applies. | `http://127.0.0.1:4318/api/v1/write` | `http://127.0.0.1:4318/api/v1/query` |

Every write and query carries `Authorization: Bearer metricsbench-token`
(`--tenant-token metricsbench-token=metricsbench`). `/api/v1/status/buildinfo`
answers without it.

**Envelope.** The same `cpus: "2.0"` and `memory: 8g` limits as `prometheus`,
`victoriametrics` and `mimir`. The envelope was 4g until Mimir was
OOM-killed at 4g ingesting the `cardinality` profile; every engine's memory
was raised together, so figures taken at 4g are not compared with figures
taken at 8g. Ravel's memory split is written as flags, not left to the
server's derivation from the container, and the server logs each value with
`source="flag"` at startup:

| Quantity | Bytes | How |
|---|---|---|
| Envelope | 8,589,934,592 | `memory: 8g` |
| Reserve outside the budget | 2,147,483,648 | max(min(2 GiB, envelope / 4), 256 MiB baseline + 512 MiB ingest buffer) |
| `--memory-budget-bytes` | 6,442,450,944 | envelope minus reserve |
| `--cache-max-bytes` (fetcher cache) | 1,610,612,736 | 25% of the budget, the derived share for a non-loopback S3 endpoint |
| `--catalog-cache-max-bytes` | 322,122,547 | 5% of the budget, the derived share |
| `--column-stats-cache-max-bytes` | 128,849,018 | 2% of the budget, the derived share (ADR-1413 decision 5) |
| Budget left for query working set | 4,380,866,643 | budget minus the three caches (2,061,584,301) |
| `--max-ingest-buffer-bytes` | 536,870,912 | the 512 MiB default, stated; held in the reserve |

The three Go comparators are told their envelope through `GOMEMLIMIT=7GiB`
(ADR-0927 amendment 2026-11-05), set in `docker-compose.yml` on
`prometheus`, `victoriametrics` and `mimir`; its row is under "Frozen limits"
below.

**Disclosed settings** (each commented next to its flag in `ravel.yml`):

- `--max-ingest-lag 45d` replaces the 2h default, so the 30 d history profile
  is admitted when replayed. The one flag sets both the admission bound and the
  catalog listing window. A sample older than the window is dropped per sample
  while the request still answers 2xx (Remote Write 1.0 has no partial-success
  field); the local probe below shows the drop as an empty query result.
- `--max-flush-delay 500ms`, `--max-flush-delay-idle 40s`,
  `--min-flush-bytes 262144` replace the shipped 2 s active-tenant flush age
  (ADR-0927 flush-setting amendment, 2026-10-29). A Remote Write 2xx waits
  for the flush that stores its points, so at 2 s the replay measures the
  flush clock: on `cardinality` the default ingested 42,142 points per second
  and this setting 114,356 (#2821, E2). The three flags move as a set; the
  idle delay and the byte threshold keep their shipped values. Figures
  measured under the 2 s default are not compared with figures measured
  under this setting.
- `--fetch-concurrency 32` replaces the derived default, `max(8, 2 x cores)`,
  which is 8 in the 2-CPU envelope (ADR-0927 fetch-concurrency amendment,
  2026-11-03). On real S3 the cardinality read-back is bound by GETs in
  flight: on the folded 1,000,000-series tenant the `/api/v1/series` listing
  took 264 to 277 s at 8, past the 120 s deadline, and 71 to 74 s at 32, with
  the same GETs and bytes and no memory refusal (#2821, comment 6601589888).
  The flag also sets the SQL partition count, which the corpus never uses.
  Figures measured at the derived 8 are not compared with figures measured
  at 32.
- `--audit-mode off`, the default, stated: no query-audit record is written,
  so no audit write sits on the query path.
- `--tenant-hash-unkeyed`: a fresh bucket refuses to start without a
  tenant-hash choice. It changes object key names only.
- The query and admission limits listed under "Frozen limits" below. The
  admission limits and the scanned-byte budget live in
  `config/ravel-limits.toml`, passed with `--limits-file`.

**The in-process lane is diagnostic, not portable.** The `metricsbench_ingest`
binary in `crates/ravel-bench` replays through an in-process `IngestRouter`
and queries an in-process `QueryEngine`, without HTTP, so it skips the
event-time admission `ravel-server` applies on `/api/v1/write`. It is the
diagnostic lane, and its report row says `endpoint: in-process` so it is not
read as the portable row (ADR-0927 amendment 2026-10-26 A). Ravel's portable
row is this service, driven through the same Remote Write and query endpoints
as every other system here.

**Compose stack (2026-10-26, ravel-server 0.27.0, darwin/arm64 Docker).**
`RAVEL_IMAGE=ghcr.io/nofireai/ravel-server:0.27.0 docker compose -f
docker-compose.yml -f ravel.yml up -d rustfs createbuckets ravel-qualify
ravel-server` brought the overlay up on the stack's object store, which was
RustFS at the time (the service was named `rustfs`). Results:

| Step or request | Result |
|---|---|
| `createbuckets`, `ravel-qualify` | both exited 0 |
| `ravel-server` limits (`docker inspect`) | 4,294,967,296 bytes memory, 2.0 CPUs |
| `GET /api/v1/status/buildinfo` | 200, `"version":"0.27.0","revision":""` |
| Remote Write 1.0, one sample at now-60 s, bearer token | 204 with `x-ravel-commit-token`; queried back with that token as `min_commit_token`: `42` |
| Remote Write 1.0, one sample at now-30 d, bearer token | 204 with `x-ravel-commit-token`; queried back: `7` |
| Remote Write 1.0 without the bearer token | 401 |

That run predates the column-statistics cache pin; the cache's derived value
is the one now pinned.

**Local probe (2026-10-26, ravel-server 0.26.0, linux/arm64).** The source of
the Ravel budget-refusal signatures below. The 0.26.0 binary, extracted from
the image, was run with the flags `ravel.yml` then carried, which did not yet
include `--column-stats-cache-max-bytes` (0.26.0 has no such flag), and
`--store memory` in place of `--store s3`, on a host with no docker daemon.
Both observed refusals are compiled-in query caps, which no cache flag
changes. Results:

| Request | HTTP | Result |
|---|---|---|
| `GET /api/v1/status/buildinfo`, no bearer | 200 | `"version":"0.26.0","revision":""` |
| Remote Write, one sample at now-60 s | 204 | queried back: `42` |
| Remote Write, one sample at now-30 d | 204 | queried back: `7` |
| Remote Write, one sample at now-50 d (outside 45d) | 204 | queried back: empty result (dropped per sample) |
| `count()` over 1,000 series | 200 | `1000` |
| `count()` over 10,001 series | 422 | max-series refusal (see "Budget-refusal signatures") |
| `query_range`, 12,001 points | 422 | range-points refusal (see "Budget-refusal signatures") |

`docker compose -f docker-compose.yml -f ravel.yml config` exits 0 with
`RAVEL_IMAGE` set and 1 with it unset or empty.

### Storage architecture is not interchangeable

Prometheus and VictoriaMetrics persist to **local disk**. Mimir is
**object-storage-native** and writes its durable blocks to S3 — but in this stack
S3 is provided by **s3s-fs**, which is local-disk-backed and charges no
per-request fees. Per ADR-0927 decision 10 (ADR-0075 decision 3), an s3s-fs result
is valid for correctness and CI only and is **never a publishable performance or
cost result**; a real-S3 substrate is required for that, exactly as Ravel's own
publishable numbers require real S3. Each service block in
`docker-compose.yml` states its own durability next to its configuration so this
distinction is readable without this README or the ADR open.

Every backend-specific behaviour that transforms, delays, or ages the stored data
— Prometheus' 2h head-block compaction and 45d retention, VictoriaMetrics'
background merges and disabled deduplication, Mimir's delayed block upload to S3
and its compactor — is disclosed in a comment next to the setting that causes it,
in `docker-compose.yml`, `config/prometheus.yml` or `config/mimir.yaml`. No
behaviour-changing tuning lives outside these files.

## Frozen limits

ADR-0927's 2026-10-26 amendment (decisions B and F) requires every ingest
window and query limit the MetricsBench corpus can reach to be set explicitly
and disclosed, so the comparators store the same logical samples and a limit
that fires is a disclosed refusal with a known signature, not an undefault
nobody chose. Each value below is written in the comparator's configuration,
with a comment naming the default it replaces, even where it equals that
default, so `capture-effective-config.sh` records it (the Prometheus
out-of-order window has no flag, so the capture reads it from
`/api/v1/status/config` into `config_settings`). Defaults are quoted from
each pinned version's own help (`prometheus --help`, `victoria-metrics -help`,
`mimir -help-all`) unless the source column says otherwise.

The sizing figures come from `benchmarks/metrics/workload.json` and
`benchmarks/metrics/metrics.corpus.json`: the history profile is 10,000 series
at a 15 s scrape over 30 d, the cardinality profile 1,000,000 series, the
longest range window in the corpus is `[7d]` (`mb_long_range_7d_avg`, history
only), and the largest declared range grid is history's 24 h at a 5 m step.
ADR-0927's 2026-10-26 amendment B specifies the generator's out-of-order
anomaly as a shift of one and a half scrape intervals, 22.5 s at 15 s, off the
scrape grid.

| Comparator | Setting | Value | Default replaced | Sized by | Source |
|---|---|---|---|---|---|
| Prometheus | `storage.tsdb.out_of_order_time_window` (config/prometheus.yml) | `1h` | `0` | Above the 22.5 s shift; covers a bulk replay arriving slightly out of order | No flag in `--help`; default read from the 3.13.1 binary's `/api/v1/status/config` (`outofordertimewindow: 0`) |
| Prometheus | `--query.max-samples` | `500000000` | `50000000` | Peak samples held at once, not samples read; a range function runs one series at a time. Largest peak: `mb_full_range_avg_over_time`'s intermediate matrix on cardinality, the `avg_over_time` argument over 400,000 series x 121 points = 48,400,000 before `avg()` collapses it (predicted), 3.2% under the default. `mb_long_range_7d_avg` selects 1,000 series x 40,320 samples and peaks near one series' window (predicted; falsification run pre-registered on #2821). Raised because if that run shows the flag counts samples read, the largest statement reads 400,000 x 240 = 96,000,000, above the default | `--query.max-samples=50000000  Maximum number of samples a single query can load into memory` |
| Prometheus | `--query.timeout` | `120s` | `2m` (unchanged) | Written so the capture shows it | `--query.timeout=2m  Maximum time a query may take before being aborted` |
| Prometheus | `--query.lookback-delta` | `5m` | `5m` (unchanged) | Stated, not changed | `--query.lookback-delta=5m  The maximum lookback duration for retrieving metrics during expression evaluations` |
| VictoriaMetrics | out-of-order window | none to set | not applicable | Accepts any order inside `-retentionPeriod` | v1.115.0 docs, `docs/victoriametrics/README.md`, "Backfilling": "VictoriaMetrics accepts historical data in arbitrary order of time via any supported ingestion method" |
| VictoriaMetrics | `-search.latencyOffset` | `0` | `30s` | An instant query at the newest sample sees that sample | `-search.latencyOffset duration  The time when data points become visible in query results after the collection ... (default 30s)` |
| VictoriaMetrics | `-search.maxPointsPerTimeseries` | `20000` | `30000` | History grid 24 h / 5 m + 1 = 289 points | `-search.maxPointsPerTimeseries int  The maximum points per a single timeseries returned from /api/v1/query_range ... (default 30000)` |
| VictoriaMetrics | `-search.maxSamplesPerQuery` | `1000000000` | `1000000000` (unchanged) | Raw samples read across all series, unlike Prometheus' peak count. Largest: `mb_full_range_avg_over_time` on cardinality, 400,000 series x 240 samples (the 30 m grid plus the 30 m window, 1 h at 15 s) = 96,000,000 | `-search.maxSamplesPerQuery int  The maximum number of raw samples a single query can process across all time series ... (default 1000000000)` |
| VictoriaMetrics | `-search.maxQueryDuration` | `120s` | `30s` | Equal to Prometheus' `--query.timeout` | `-search.maxQueryDuration duration  The maximum duration for query execution ... (default 30s)` |
| VictoriaMetrics | `-search.maxUniqueTimeseries` | `1000000` | derived from CPU and memory | Cardinality profile, 1,000,000 series | `When set to zero, the limit is automatically calculated based on -search.maxConcurrentRequests (inversely proportional) and memory available to the process (proportional).` |
| VictoriaMetrics | `-search.maxSeries` | `1000000` | `30000` | The harness's cardinality read-back lists all 1,000,000 series through `/api/v1/series`; the default refuses it with a 422 | `-search.maxSeries int  The maximum number of time series, which may be returned from /api/v1/series ... (default 30000)` |
| VictoriaMetrics | `-search.disableCache` | `true` | `false` | Historical replay; a production_cache regime re-enables it per run | `-search.disableCache  Whether to disable response caching. This may be useful when ingesting historical data.` |
| Mimir | `limits.out_of_order_time_window` | `1h` | `0s` | Same as Prometheus | `-ingester.out-of-order-time-window duration  Non-zero value enables out-of-order support`; `0s` read from the 3.2.3 binary's `/config` |
| Mimir | `limits.past_grace_period` | `0s` | `0s` (unchanged) | A 30 d replay is not refused for its age | `-validation.past-grace-period duration ... 0 to disable.` |
| Mimir | `querier.query_store_after` | `0s` | `12h` | Replayed timestamps follow the anchor, not the wall clock; every query reaches the store-gateway | `-querier.query-store-after duration ... 0 means all queries are sent to store. ... (default 12h0m0s)` |
| Mimir | `limits.query_ingesters_within` | `0s` | `13h` | Every query reaches the ingester, so unshipped samples stay visible | `-querier.query-ingesters-within duration ... 0 means all queries are sent to ingester. (default 13h)` |
| Mimir | `blocks_storage.bucket_store.sync_interval` | `15m` | `15m` (unchanged) | Readiness wait, not a query budget | `-blocks-storage.bucket-store.sync-interval duration  How frequently to scan the bucket, or to refresh the bucket index ... (default 15m0s)` |
| Mimir | `compactor.cleanup_interval` | `15m` | `15m` (unchanged) | Readiness wait, not a query budget | `-compactor.cleanup-interval duration  How frequently the compactor should run blocks cleanup and maintenance, as well as update the bucket index. (default 15m0s)` |
| Mimir | `limits.max_fetched_chunks_per_query` | `5000000` | `2000000` | Per statement, counting a shipped block twice (the querier reads the overlap from the ingester and the store-gateway). Largest read: `mb_full_range_avg_over_time` on cardinality, 96,000,000 samples / 120 = 800,000 chunks, up to 1,200,000 with one 2 h block cut per series, 2,400,000 counted twice. Largest history read: `mb_long_range_7d_avg`, 1,000 x 40,320 / 120 = 336,000. Out-of-order chunks add at most 450,000 (one in 800 of cardinality's 360,000,000 samples) | `-querier.max-fetched-chunks-per-query int  Maximum number of chunks that can be fetched in a single query ... (default 2000000)`; 120 per chunk observed (9,600 samples in 80 chunks per 2 h block of 20 series) |
| Mimir | `querier.max_samples` | `500000000` | `50000000` | As for Prometheus (peak samples held); does not fire under the default query engine (see below) | `-querier.max-samples int  Maximum number of samples a single query can load into memory. ... (default 50000000)` |
| Mimir | `limits.max_estimated_memory_consumption_per_query` | `4294967296` (4 GiB) | `0` (disabled) | Half the 8g envelope, which this one process shares with the ingester and the store-gateway; sized to the envelope, not the corpus (see the note below) | `-querier.max-estimated-memory-consumption-per-query uint  [experimental] ... only enforced when Mimir's query engine is in use. ... 0 to disable.` |
| Mimir | `querier.timeout` | `2m` | `2m` (unchanged) | Equal to Prometheus' `--query.timeout` | `-querier.timeout duration  The timeout for a query. ... (default 2m0s)` |
| Mimir | `limits.max_total_query_length` | `31d` | `0s` (no limit) | History's 30 d span plus 1 d; `max_query_length` does not exist in 3.2.3 | `-query-frontend.max-total-query-length duration  Limit the total query time range (end - start time).` |
| Mimir | `limits.max_partial_query_length` | `0s` | `0s` (unchanged) | No separate bound on split sub-queries | `-querier.max-partial-query-length duration  Limit the time range for partial queries at the querier level.` |
| Mimir | `limits.max_query_lookback` | `45d` | `0s` (disabled) | The 45 d retention; a silent clamp, not a refusal | `-querier.max-query-lookback duration ... the request will not fail but will be manipulated to only query data within the allowed time range. 0 to disable.` |
| Mimir | `frontend.query_result_response_format` | `protobuf` | `protobuf` (unchanged) | Native histograms under the default query sharding | `-ingester.native-histograms-ingestion-enabled ... To query native histograms with query-sharding enabled make sure to set -query-frontend.query-result-response-format to 'protobuf'.` |
| Mimir | `frontend.cache_results` | `false` | `false` (unchanged) | Parity with `-search.disableCache=true` | `-query-frontend.cache-results  Cache query results.` |
| Mimir | gRPC message ceilings: `server.grpc_server_max_{recv,send}_msg_size` and `max_{recv,send}_msg_size` under `ingester_client.grpc_client_config`, `querier.store_gateway_client`, `frontend.grpc_client_config`, `frontend_worker.grpc_client_config`, `frontend_worker.query_scheduler_grpc_client_config` and `query_scheduler.grpc_client_config` | `536870912` (512 MiB) | `104857600` (100 MiB) | The harness's cardinality read-back lists all 1,000,000 series through `/api/v1/series`, a 133,231,002-byte gRPC message on both runs of 2026-11-03 (#2821); at the default that answers 500 `grpc: trying to send message larger than max`. 512 MiB is about four times that. In `-target=all` the response crosses a server ceiling and client ceilings, and a scaled check (30,000 series, ceilings at 1 MiB) failed with either side left small, so every pair is raised | `-server.grpc-max-send-msg-size-bytes int  Limit on the size of a gRPC message this server can send (bytes). (default 104857600)`; each client pair: `gRPC client max receive message size (bytes). (default 104857600)` |
| Ravel | `--max-ingest-lag` | `45d` | `2h` | Raised: history's 30 d span plus replay time, equal to the 45 d retention on Prometheus and VictoriaMetrics | `--max-ingest-lag <DURATION> ... One flag drives BOTH the OTLP admission bound ... AND the catalog listing window ... (default: 2h)` |
| Ravel | future-skew bound | `10m` | `10m` (unchanged, no flag) | Kept: a replay of past event time does not reach it | `crates/ravel-otlp/src/limits.rs`, `max_future_skew_ns: 10 * MINUTE_NANOS` |
| Ravel | `max_active_series` (config/ravel-limits.toml) | `"unlimited"` | `200000` | Raised: the cardinality profile writes 1,000,000 series; parity with Mimir's `max_global_series_per_user: 0` | `docs/guides/admission-limits.md`: `Active-series cap (metrics) \| 200,000 \| max_active_series` |
| Ravel | `ingest_bytes_per_sec` (config/ravel-limits.toml) | `"unlimited"` | `33554432` (32 MiB/s, 64 MiB burst) | Raised: the replay sends as fast as the receiver acks, so a byte-rate cap measures the cap | `docs/guides/admission-limits.md`: `Ingest byte rate / burst \| 32 MiB/s / 64 MiB` |
| Ravel | `series_creation_rate_per_sec` (config/ravel-limits.toml) | `"unlimited"` | `10000` (100,000 burst) | Raised: the cardinality profile's first timestamp creates 1,000,000 series, ten times the burst | `docs/guides/admission-limits.md`: `Series-creation rate / burst \| 10,000/s / 100,000` |
| Ravel | `max_active_streams` (config/ravel-limits.toml) | `200000` | `200000` (unchanged) | Kept: the lane writes no logs | `docs/guides/admission-limits.md`: `Active-stream cap (logs) \| 200,000` |
| Ravel | `max_bytes_scanned` (config/ravel-limits.toml) | `"unlimited"` | `"unlimited"` (unchanged) | Kept: no comparator has a scanned-byte budget | `docs/guides/admission-limits.md`: `Query bytes-scanned budget \| unlimited` |
| Ravel | `--gc-max-query-duration` (query deadline) | `120s` | `11m` (derived) | Lowered to Prometheus' `--query.timeout`. A server deadline hit answers 504 `timeout` (`services/ravel-server/src/service/error.rs`), which `crates/ravel-bench/src/metrics_correctness.rs` grades refused(budget). At equal 120 s deadlines the harness's own client timer encloses the request and fires first, so every recorded hit on the rate query is graded `timeout`, with no server answer (#4615, #4806) | `--gc-max-query-duration <DURATION>  This process's query-engine deadline ... Default when unset: derived (host-independent): 11m` |
| Ravel | `--max-segments` | `1000000` | `1000000` (derived, unchanged) | Kept: 4 shards at this row's 500 ms flush age write at most 8 objects per second of ingest, so 1,000,000 needs 125,000 s (34.7 h) of replay before compaction; a hit is refused(budget) | `--max-segments <N> ... Default when unset: derived (host-independent): 1,000,000` |
| Ravel | `--max-s3-requests` | `1527800` | `1527800` (derived at this row's 500 ms flush delay, unchanged; `385700` at the shipped 2 s) | Kept: at one GET per object and 8 objects per second, a read over the whole uncompacted replay needs 190,975 s (53.0 h) of ingest to reach it, and `--max-segments` refuses first, at 125,000 s. Above about 1.53 requests per object (1,527,800 / 1,000,000), as range reads give, this cap refuses first instead; a hit is refused(budget). `services/ravel-server/tests/metricsbench_request_budget.rs` fails if this value, `ravel.yml`'s and the server's derivation from `ravel.yml`'s command disagree | `--max-s3-requests <COUNT> ... Omitted (the default): the cap is DERIVED from` the shard count, `the ingest flush cadence, and the seal margin`; 1,527,800 at 4 shards and 500 ms is pinned in `crates/ravel-query/src/segment_admission.rs`, `derived_budget_covers_healthy_tail_plus_stall_alert_window` |
| Ravel | `--max-series` | `1000000` | `10000` | Raised (#3306): the cardinality profile's 1,000,000 active series, equal to VictoriaMetrics' `-search.maxUniqueTimeseries`; the widest corpus union is 700,000 series. At the default, 15 of the 21 cardinality entries and 12 of the 22 churn entries would be refused | `--max-series <N>  Cap on the distinct series a single PromQL query may materialize ... Default when unset: ravel_query::DEFAULT_MAX_SERIES (10,000)` |
| Ravel | `--max-samples` | `500000000` | `10000000` | Raised (#3306) to Prometheus' and Mimir's value. Ravel counts total materialized samples after dedup, where Prometheus counts peak resident samples, so the equal numbers are not equal semantics; the comparator counting the same quantity is VictoriaMetrics' `-search.maxSamplesPerQuery`, at twice this value. No corpus entry comes near either: the largest read is 96,000,000. The bytes behind them are bounded by `--memory-budget-bytes`, which refuses an oversized materialization `memory exhausted` first. The flag also sizes the range selector-cache cap (2 x max_samples x 16 bytes): 16,000,000,000 bytes here, against 320,000,000 at the default, so that cap is inert and the memory budget alone bounds a range query's cached selector copies. At the default, 5 history entries would be refused, the largest `mb_long_range_7d_avg` at about 40.3M | `--max-samples <N>  Cap on the total samples (summed across series, after cross-segment dedup) a single PromQL query may materialize ... Default when unset: ravel_query::DEFAULT_MAX_SAMPLES (10,000,000)` |
| Ravel | points per range series | `11000` | `11000` (unchanged, no flag) | Kept, same as Prometheus and Mimir: history's grid is 289 points | `crates/ravel-promql/src/eval.rs`, `DEFAULT_MAX_RANGE_POINTS: usize = 11_000` |
| Ravel | total evaluation points per query | `1000000` | `1000000` (unchanged, no flag) | Kept: `mb_long_range_subquery_max` (`[1d:5m]`, 289 points) over the 289-point grid is 83,521 | `crates/ravel-promql/src/eval.rs`, `DEFAULT_MAX_TOTAL_EVAL_POINTS: u64 = 1_000_000` |
| Prometheus, VictoriaMetrics, Mimir | `GOMEMLIMIT` (docker-compose.yml `environment`) | `7GiB` (7,516,192,768 bytes, 87.5% of the 8g envelope) | unset | The Go runtime's soft memory limit (ADR-0927 amendment 2026-11-05). Unset, the runtime collects only when the heap has grown GOGC percent (default 100, left unset here) over the last live heap, with no knowledge of the cgroup limit; with it, the runtime collects before the cgroup limit instead of overshooting it. It bounds heap overshoot, not the live set. The limit counts all memory the Go runtime maps and has not released, goroutine stacks and other non-heap runtime memory included; the 1 GiB left covers what the cgroup charges outside the runtime: page cache charged to the container, files mapped with `mmap`, kernel memory held for the process, and the binary itself. The envelope (8g, 2 CPUs) is unchanged. `capture-effective-config.sh` records it per run as `go_runtime`, and `tests/run.test.sh` case o2 pins each service's value in `docker-compose.yml` (and that none sets `GOGC`) | Go `runtime/debug.SetMemoryLimit` documentation: "The initial setting is math.MaxInt64 unless the GOMEMLIMIT environment variable is set"; the limit "includes all memory mapped, managed, and not released by the Go runtime" and excludes "OS kernel memory held on behalf of the process, memory allocated by C code, and memory mapped by syscall.Mmap" |
| All five: Prometheus, VictoriaMetrics, Mimir, Ravel, s3s-fs | `ulimits.nofile` (docker-compose.yml, ravel.yml) | `524288` soft and hard | Docker's container default: soft `1024`, hard `524288` | Equal descriptors for every long-running service, at Docker's hard default. The Go engines (Prometheus, VictoriaMetrics, Mimir) and ravel-server (#4074, logged at startup as `setting="nofile_soft"` and `setting="nofile_hard"`) raise their soft limit to the hard limit themselves, so for them this changes nothing; the s3s-fs release binary imports neither `setrlimit` nor `prlimit` (`nm -D`), so without it s3s-fs runs at 1,024 descriptors | Default as recorded on #2821; each service's block is pinned by `tests/run.test.sh` case o |

Limits the corpus does not reach, left at their defaults: VictoriaMetrics
`-search.maxSamplesPerSeries` (default 30000000; history holds 172,800 samples
per series) and `-search.maxPointsSubqueryPerTimeseries` (default 100000;
`mb_long_range_subquery_max`'s `[1d:5m]` is 289 points), and the 11,000 points
per series Prometheus and Mimir allow on `/api/v1/query_range`, which is not a
flag.

Ravel's flagged values are written in `ravel.yml` and its admission values in
`config/ravel-limits.toml`, each with a comment naming the default it
replaces. The series and samples caps are flags since #3306 (`--max-series`,
`--max-samples`), raised in `ravel.yml` like any other flagged value, and the
capture records them with the rest of the container's argv. Two query caps
(points per range series, total evaluation points) and the future-skew bound
are still compiled into the image with no flag or limits-file key; the source
column cites the constant, and the capture cannot record them. Neither of
those two caps refuses a corpus entry. The refusal counts the series and
samples rows give at the old defaults are predicted from `workload.json`
series counts and sample spacing, not observed: no corpus pass has run
against this deployment.

Under Mimir 3.2.3's default query engine, `querier.max_samples` did not fire:
with it set to 100, a query over 28,801 samples returned 200. That engine's
per-query bound is `max_estimated_memory_consumption_per_query`, frozen at
4 GiB so an oversized query is refused with
`err-mimir-max-estimated-memory-consumption-per-query` (a `refused(budget)`
outcome, matched by the signature table below) instead of exhausting the 8g
envelope. Unlike the other Mimir limits it is sized to the envelope, not to
the corpus, so a large history-profile statement may be refused on Mimir
where Prometheus answers it. The flag is marked experimental in 3.2.3. The
`max_samples` value is still frozen for the Prometheus engine.

Mimir readiness: a historical replay is not queried until the bucket index
lists a block covering the replay's oldest sample and the store-gateway has
loaded every indexed block. `config/mimir.yaml` names the file, page and
metrics to read, beside the `frontend` block.

### Budget-refusal signatures

What each comparator returns when a limit fires. Observed on 2026-10-26 by
running each limit at a deliberately tiny value against the pinned versions'
upstream release binaries for linux/arm64 (Prometheus 3.13.1, VictoriaMetrics
v1.115.0, Mimir 3.2.3 with this directory's `config/mimir.yaml` and a
filesystem bucket in place of the stack's S3 store), then restoring the pinned value. The
error text is the `error` field of the JSON body; numbers inside it vary with
the query.

| Comparator | Limit | HTTP | `errorType` | Error text |
|---|---|---|---|---|
| Prometheus | `--query.max-samples` | 422 | `execution` | `query processing would load too many samples into memory in query execution` |
| Prometheus | `--query.timeout` | 503 | `timeout` | `query timed out in expression evaluation` |
| Prometheus | 11,000 points per series (`query_range`) | 400 | `bad_data` | `exceeded maximum resolution of 11,000 points per timeseries. Try decreasing the query resolution (?step=XX)` |
| Prometheus | out-of-order window (Remote Write) | 400 | none (plain text) | `out of order sample`; the whole request is rejected, in-order samples beside it included |
| VictoriaMetrics | `-search.maxPointsPerTimeseries` | 422 | `422` | `... too many points for the given start=..., end=... and step=...: 241; the maximum number of points is 10; (see -search.maxPointsPerTimeseries command-line flag)` |
| VictoriaMetrics | `-search.maxSamplesPerQuery` | 422 | `422` | `cannot select more than -search.maxSamplesPerQuery=100 samples; possible solutions: ...` |
| VictoriaMetrics | `-search.maxUniqueTimeseries` | 422 | `422` | `... the number of matching timeseries exceeds 5; either narrow down the search or increase -search.max* command-line flag values (the most likely limit is -search.maxUniqueTimeseries); ...` |
| VictoriaMetrics | `-search.maxQueryDuration` | 422 | `422` | `timeout exceeded during query execution: 0.001 seconds (elapsed 1.143 seconds); the timeout can be adjusted with ` followed by the flag name; checked between evaluation phases, so a query can overrun before it fires |
| VictoriaMetrics | `-search.maxPointsSubqueryPerTimeseries` | 422 | `422` | `too many points for the given start=..., end=... and step=...: ...; the maximum number of points is 100000; (see -search.maxPointsSubqueryPerTimeseries command-line flag)` |
| Mimir | `limits.max_fetched_chunks_per_query` | 422 | `execution` | `the query exceeded the maximum number of chunks (limit: 1 chunks) (err-mimir-max-chunks-per-query). ...` |
| Mimir | `limits.max_estimated_memory_consumption_per_query` | 422 | `execution` | `the query exceeded the maximum allowed estimated amount of memory consumed by a single query (limit: 1000 bytes) (err-mimir-max-estimated-memory-consumption-per-query). ...` |
| Mimir | `limits.max_total_query_length` | 400 | `bad_data` | `the total query time range exceeds the limit (query length: 5h59m45s, limit: 1h0m0s) (err-mimir-max-total-query-length). ...` |
| Mimir | `querier.timeout` | 503 | `timeout` | `context deadline exceeded: query timed out` |
| Mimir | 11,000 points per series (`query_range`) | 400 | `bad_data` | `exceeded maximum resolution of 11,000 points per timeseries. Try decreasing the query resolution (?step=XX)` |
| Mimir | `querier.max_samples` | not observed | | Did not fire under the default query engine (see above) |
| Mimir | out-of-order window (Remote Write) | 400 | none (plain text) | `... this sample is beyond the out-of-order time window of 1h (err-mimir-sample-timestamp-too-old) ...`; only that sample is rejected, the rest of the request is stored |
| Ravel | `--max-series` (observed at the then-fixed 10,000) | 422 | `execution` | `query matched 10001 series, exceeding the limit of 10000` |
| Ravel | points per range series (11,000, `query_range`) | 422 | `execution` | `range query resolution of 12001 evaluation points exceeds the maximum of 11000; widen step_ms or narrow the range` |
| Ravel | `--max-ingest-lag` (Remote Write) | 204 | none | Not a refusal: the too-old sample is dropped per sample and the request answers 2xx; it shows only as a missing sample |

The Ravel rows were observed on 2026-10-26 against ravel-server 0.26.0
(linux/arm64), run with the `ravel.yml` flags of that date (before the
column-statistics cache pin, a flag 0.26.0 lacks) and `--store memory`, at the
pinned values rather than tiny ones: 10,001 series and a 12,001-point range
were written and queried. Not observed on the pinned image: max samples per
query, total evaluation points, `--max-s3-requests`, `--max-segments`, the
`--gc-max-query-duration` deadline, and `max_bytes_scanned` (unlimited here).
Their signatures are not listed until observed.

The match key for a status mapper is the stable token: Mimir's `err-mimir-*`
identifier, VictoriaMetrics' flag name in the message, and Prometheus'
`errorType` with its fixed message. Ravel's `errorType` is `execution` for
both observed limits, so its key is the fixed message prefix: `query matched`
for max series, `range query resolution of` for range points.

## Launch the set

```sh
docker compose -f deploy/metricsbench/docker-compose.yml up -d
```

This starts the comparators alone; add `-f deploy/metricsbench/ravel.yml`
with `RAVEL_IMAGE` set to include Ravel (see "Ravel in the portable lane").
For a comparators-only launch, run `capture-effective-config.sh --no-ravel` so
the capture does not query a Ravel that is not running.

Every image in `docker-compose.yml` is pinned to an immutable `@sha256:`
digest (see below); Ravel's image is the `RAVEL_IMAGE` the run passes. Each
comparator, Ravel included, is given identical CPU (2.0) and memory (8g)
limits so no engine wins on hardware.

**The digest pins the manifest, not the platform.** These are multi-architecture
manifest-list digests, so the same digest resolves to different image bytes on
`linux/amd64` than on `linux/arm64`. A pinned digest therefore makes a run
reproducible *per platform*, not across platforms. Any run whose numbers are
reported must record the platform it resolved on, and a cross-host comparison
is only valid between hosts of the same architecture. Two hosts with the same
digest and different architectures are running different binaries, which is
exactly the kind of difference that reads as an engine result.

Tear down (and drop the local volumes):

```sh
docker compose -f deploy/metricsbench/docker-compose.yml down -v
```

With Ravel up, name both files and keep `RAVEL_IMAGE` set, since compose
interpolates the overlay on `down` too.

## Record what actually ran

The compose file pins what should run; this captures what did. With the set
up, run:

```sh
deploy/metricsbench/capture-effective-config.sh --out effective-config.json
```

`--prometheus URL`, `--victoriametrics URL`, `--mimir URL` and `--ravel URL`
override the loopback compose ports (9090, 8428, 9009, 4318); without `--out`
the document goes to stdout. Per comparator it records the version and revision the engine itself
reports, its runtime flags, and, when docker is reachable, the running
container's image ID, `.Config.Image`, `RepoDigests`, `Architecture` and `Os`.
The sources are:

- Prometheus: `/api/v1/status/buildinfo`, `/api/v1/status/flags`, and
  `/api/v1/status/config` for settings that live in `prometheus.yml` with no
  flag (recorded under `config_settings`, today the TSDB out-of-order window).
- VictoriaMetrics: the `vm_app_version` series on `/metrics` (`short_version`
  is the version, the full `version` label the revision) and `/flags`. Its
  `/api/v1/status/buildinfo` returns a fixed Prometheus-compatibility version
  rather than its own, so the script does not read it.
- Mimir: `/prometheus/api/v1/status/buildinfo`, and `/config`, the effective
  YAML including defaults (its `/api/v1/status/flags` is an empty
  compatibility stub). `querier_query_engine` is `querier.query_engine` read
  out of `/config`; `query_engine_default_for_version` is the documented
  default for the reported version: `prometheus` for 2.14 to 2.16, `mimir`
  (the Mimir Query Engine) from 2.17.
- Prometheus, VictoriaMetrics and Mimir, the Go comparators: `go_runtime` is
  `GOMEMLIMIT` read from the container's `.Config.Env` through `docker
  inspect`, as `{"source": "docker inspect .Config.Env", "GOMEMLIMIT":
  "7GiB"}`. The value is `"unset"` when the container's environment has no
  `GOMEMLIMIT`, and the field is `{"unavailable": "<reason>"}` when docker is
  not reachable or the inspect fails. Neither counts toward exit 1.
- Ravel: `/api/v1/status/buildinfo` (no bearer needed) for version and
  revision. Ravel serves no flags endpoint, so `runtime_flags` is the
  `ravel-server` container's command line, `.Config.Cmd` from `docker
  inspect`; it is unavailable when docker is not reachable. The limits file
  and the compiled-in query caps are not read. Every published ravel-server
  image reports an empty `revision`: the server reads it from `RAVEL_GIT_SHA`
  at compile time, and no image build sets it (issue #3312). The capture
  records it as unavailable and does not count it toward exit 1, since no
  image can supply it; Ravel's version still counts. `--no-ravel` skips Ravel
  for a comparators-only launch. The image ID and
  `RepoDigests` still identify the build. `compose ps` reads both `docker-compose.yml` and `ravel.yml`; when
  `RAVEL_IMAGE` is unset the script passes a placeholder so compose can
  interpolate the overlay, which affects only the listing.

A field that could not be fetched is `{"unavailable": "<reason>"}`; none is
omitted or left empty. The exception is a comparator skipped with
`--no-ravel`, recorded as `{"skipped": "--no-ravel"}` with no other fields and
no URL in `urls_queried`. When docker is not reachable, `image` is the string
`"unavailable: docker not reachable"`.

| Exit | Meaning |
|---|---|
| 0 | Every comparator answered its version call. |
| 1 | At least one comparator's version or revision is unavailable. The document is still written, since a partial capture is evidence, but it is not a successful capture. |
| 64 | Usage error. |
| 70 | The capture crashed or could not write the document. Nothing at `--out` belongs to this run; a file there is from an earlier one. |

The document's shape, abbreviated:

```json
{
  "captured_at": "2026-10-26T02:56:15Z",
  "script_revision": "<git HEAD of the checkout, or \"unavailable\">",
  "urls_queried": {
    "mimir": {
      "buildinfo": "http://127.0.0.1:9009/prometheus/api/v1/status/buildinfo",
      "runtime_flags": "http://127.0.0.1:9009/config"
    }
  },
  "comparators": {
    "prometheus": {"version": "3.13.1", "revision": "...", "runtime_flags": {"...": "..."}, "config_settings": {"storage.tsdb.out_of_order_time_window": "1h"}, "go_runtime": {"source": "docker inspect .Config.Env", "GOMEMLIMIT": "7GiB"}, "image": {"...": "..."}},
    "victoriametrics": {"version": "v1.115.0", "revision": "victoria-metrics-...-tags-v1.115.0-0-g...", "runtime_flags": {"...": "..."}, "go_runtime": {"...": "..."}, "image": {"...": "..."}},
    "mimir": {
      "version": "3.2.3",
      "revision": "...",
      "runtime_flags": {"format": "yaml", "effective_config": "..."},
      "querier_query_engine": "mimir",
      "query_engine_default_for_version": "mimir",
      "go_runtime": {"source": "docker inspect .Config.Env", "GOMEMLIMIT": "7GiB"},
      "image": {
        "container": "...",
        "image_id": "sha256:...",
        "config_image": "grafana/mimir:3.2.3@sha256:...",
        "repo_digests": ["grafana/mimir@sha256:..."],
        "architecture": "amd64",
        "os": "linux"
      }
    },
    "ravel": {
      "version": "0.26.0",
      "revision": {"unavailable": "..."},
      "runtime_flags": {"source": "docker inspect .Config.Cmd of compose service ravel-server", "cmd": ["--mode", "all", "..."]},
      "image": {"...": "..."}
    }
  }
}
```

A run report cites this file by path and by its sha256 digest. `run.sh`
(below) calls it after ingest and before the query passes. Its cases run in CI's `doc-scripts` job:
`deploy/metricsbench/tests/capture-effective-config.test.sh`.

## Running a profile end to end

`run.sh` drives one profile through the whole set and stamps what ran. From
the repository root, with the three bins built
(`cargo build --release --locked -p ravel-bench --bin metricsbench_ingest
--bin metricsbench_query --bin metricsbench_report`):

```sh
deploy/metricsbench/run.sh \
  --profile ci \
  --ravel-image ghcr.io/nofireai/ravel-server:manual-0bf5fed@sha256:42116db1a8b2b0da52b5bc71219678d9b32d42aefb61ba46152ba9f9968d5ca7 \
  --ravel-source-commit 0bf5fedb2834df7dc87f8086701dd289b049efb0 \
  --bin-dir target/release \
  --out-dir metricsbench-out
```

That is the published form, the only one a comparable run may use. The
nightly (`metricsbench-nightly.yml`) runs the local-build form instead: it
builds Ravel from the commit it checked out with `docker build --target
server -t ravel-server:nightly-<sha> .`, reads the image's Id, and passes

```sh
deploy/metricsbench/run.sh \
  --profile ci \
  --ravel-image ravel-server:nightly-<sha> \
  --ravel-image-id sha256:<the image's Id> \
  --ravel-source-commit <sha> \
  --bin-dir target/release \
  --out-dir metricsbench-out
```

so every nightly measures the Ravel at the commit it checked out (`main`'s
head on the schedule), not a frozen image. The image is never pushed
(ADR-0037 decision 4 keeps publishing off plain `main` commits). A
local-build run is non-comparable and never publishable: `run.sh` accepts
`--ravel-image-id` with `--profile ci` only, and stamps
`ravel_image.kind: "local-build"` in `stamps.json` and `ravel_image_kind`
in the provenance it hands the report, so the run cannot be read as a
published image's (case p).

Every claim below names the case in `deploy/metricsbench/tests/run.test.sh`
that proves it; the cases stub docker, curl, the three bins and the capture
script, and run in CI's `doc-scripts` job.

| Flag | Meaning |
|---|---|
| `--profile NAME` | A profile in `benchmarks/metrics/workload.json`. |
| `--ravel-image REF@sha256:DIGEST` | The published form: a registry image pinned by its digest, set as `RAVEL_IMAGE`. A reference without a digest, and no `--ravel-image-id`, is refused with exit 65 (case c). Stamped `ravel_image.kind: "published"` (case a). |
| `--ravel-image REF --ravel-image-id sha256:ID` | The local-build form: an image built on this host, which has no registry digest, named by the local tag `REF` and identified by its content. Refused with exit 65 before anything starts unless `docker image inspect REF` reports `Id` equal to `ID`, and with any profile other than `ci`, since a local build is for the nightly only. Stamped `ravel_image.kind: "local-build"` with `image_id` and `reference`, and passed to provenance as `ravel_image_kind` and `ravel_image_id` (case p). Exactly one form is required: an id with a digest-pinned `--ravel-image`, an id with no `--ravel-image`, or no image at all exits 64 (case p). |
| `--ravel-source-commit SHA` | The full commit the image was built from, stamped as given (case a). |
| `--bin-dir DIR` | Holds `metricsbench_ingest`, `metricsbench_query` and `metricsbench_report`, and `metricsbench_holders` with `MB_STAGE1=1`. A missing one is refused with exit 65 (case h). |
| `--out-dir DIR` | Created if absent. One that already holds `stamps.json`, `report.json`, `ingest.json` or `falsification.json` is refused with exit 65 (case h). |
| `--anchor-ms N` | The replay anchor, which must be on the profile's scrape grid (exit 65 otherwise, case h). Default: the profile's window ending at least 10 minutes before the run, on the grid, stamped `anchor_source` as from the clock. Ravel drops samples older than its 45-day `--max-ingest-lag`, so a fixed old anchor fails Ravel's read-back. |
| `--passes N`, `--reps N` | Passed to `metricsbench_query` as `--passes` and `--reps-per-pass` and stamped (case g); its own defaults (5 and 3) otherwise. A timed pass stops repeating a statement for an engine once that engine's repetition times out, and lists the repetitions left out in the diagnostics sidecar's `skipped_reps` (ADR-0927, 2026-11-06 amendment). |
| `--keep` | Leave the stack up; stamps say `kept (--keep)` and no `down -v` runs (case g). |
| `--ravel-only` | The Ravel-only shape, below: Ravel alone, its series listing read back on the L0 catalog and again on the L1 one, no query step. Needs `MB_STAGE1=1 MB_STAGE1_ARMS=l1` (exit 64, case ro2); refused with exit 65 on any profile but `history` and `ci`, and with a flag that needs a comparator or a step it does not run (case ro2). Runs on the real-S3 lane with the two flags below, on `<PREFIX>-ravel` alone (case ro7). |
| `--rss-band CONTAINER:MIN:MAX` | Repeatable. The peak sampled memory of the container (matched by container name or compose service) must lie in `[MIN, MAX]` bytes; outside it, or with no samples, the `memory` step fails: a full run still runs steps 15 to 18 and then exits 75 (case d; step 14 lists the other exits), and the diagnostic mode exits 75 at once (case e3). |
| `--ravel-objects-band MIN:MAX` | The band the `objects` step checks the count of Ravel's data objects (`t/<tenant>/m/l0/*.rseg` keys) against, inclusive (cases v1, v2). It counts data objects only, not commit records, probes or the whole bucket, so the same figure is comparable between s3s-fs and real S3. A value not of the form `MIN:MAX`, a minimum above the maximum (case v3), or the flag with the falsification run (case v4) exits 64. |
| `--diagnostic-prometheus-max-samples N` | The falsification run, below. |
| `--folded-catalog-get-max-fraction F` | The most catalog GETs the folded read-back (step 18) may spend per data object the `objects` step listed, on top of the floor below, a decimal from 0 to 1; default 0.05 (case u), stamped (case u16). A malformed or out-of-range value exits 64 (cases u17 to u19). |
| `--folded-catalog-get-floor N` | The fixed part of the folded read-back's catalog GET limit (step 18), a whole number; default 64, stamped (cases u, u20, u23). A value that is not a whole number exits 64 (cases u24 to u27). |
| `--real-s3-bucket-prefix PREFIX`, `--real-s3-region REGION` | The real-S3 lane, below. One without the other, a prefix S3 cannot name or longer than 44 characters, a malformed region, or either with the falsification run exits 64 (cases s2 to s7). A local build is refused with exit 65 (case t). |

A compose project `metricsbench` that already has containers or volumes is
refused with exit 65 before anything starts (case h), since an earlier run's
data would be measured.

**Leaf-off fold flag.** Before `up`, a full run reads the main image's
`ravel-cli catalog fold --help` with `docker run --rm --network none
--entrypoint /usr/local/bin/ravel-cli IMAGE catalog fold --help` into
`fold-flags.help.txt`; no stack is needed. A ravel-cli built after issue
#4200 builds key-index leaves in every fold unless given
`--no-key-index-leaves`, and its help lists that flag as an option (beside
`--key-index-leaves`, which it still accepts). When the help lists it, the
leaf-off flag is `--no-key-index-leaves`; otherwise it is empty, since a
ravel-cli built before #4200 builds no leaf unless asked and refuses the
unknown flag (cases kl1 to kl3). The three folds meant to build no leaf
pass it: `fold` (step 16), Stage 1's `stage1-fold` and its
`stage1-extra-hour-fold-off`. A fold that passes `--key-index-leaves` or
`--rebuild-key-index` is unchanged (cases kl1, kl2). `key_index_leaves_flag`
in `stamps.json` records the flag, the spelling (`opt-out` or `opt-in`),
which of the two leaf flags the help lists, the image, the command, the help
file and the folds that pass it (cases kl1 to kl3). A probe that exits
non-zero ends the run with exit 70 at `fold-flags` before anything is
brought up (case kl4). Each of the three folds is then refused with exit 70
if its report says it wrote a key-index leaf anyway, as a ravel-cli that
renamed or moved its opt-out would (cases kl5 to kl7; step 16, Stage 1 steps
2 and 12). The falsification run starts no Ravel, probes
nothing and stamps `key_index_leaves_flag` not applicable (case u9).

Steps, in order, stopping at the first failure, except a failed ingest
verification (step 6), after which the run goes on as a diagnostic.
`--ravel-only` runs its own list instead (see the Ravel-only shape below):

1. `up`: `docker compose -f docker-compose.yml -f ravel.yml up -d` (case a).
2. `qualify`: `createbuckets` and `ravel-qualify` exited 0; otherwise exit
   70 naming the step (case i).
3. `image`: `docker image inspect` of the Ravel image, which must list the
   digest the reference names (case a), or, for a local build, still report
   the Id `--ravel-image-id` names (case p); the result is stamped.
4. `ready`: Prometheus `/-/ready`, VictoriaMetrics `/health`, Mimir
   `/ready` and Ravel `/api/v1/status/buildinfo` each answer 200 (case a).
5. `sampler`: every 5 s after the previous sample, the memory use of every
   running compose container from `docker stats --no-stream` is appended to
   `memory.jsonl` (case a).
6. `ingest`: `metricsbench_ingest` into all four portable endpoints with
   their read-back query URLs, output `ingest.json`. A read-back whose
   figures do not match what was sent is repeated every 500 ms for up to
   `--readback-settle-secs` (default 60, the same for every engine), since
   VictoriaMetrics acknowledges a write before it is queryable; each row's
   `readback` records `attempts` and `settled_after_ms`. Ravel's token reaches it
   only through `--ravel-bearer-token-env METRICSBENCH_RAVEL_TOKEN`, never on
   a command line (case a). A row whose read-back fails (an error, a
   refusal or a mismatch) or that stalls does not stop the bin: it is
   recorded and every later row is still replayed, and the bin exits 1 after
   the last row with `ingest.json` holding every row, the failed one with its
   mismatching `readback` or its `readback_error`
   (`metricsbench_ingest_smoke::a_failed_readback_does_not_stop_the_later_rows`),
   a stalled one under `stalled` with its projected seconds and ceiling (the
   `LaneError::IngestStalled` arm of `metricsbench_ingest`'s row loop; no
   test drives a stall through the bin, since its grace period is 60 s).
   On such a failed ingest verification run.sh records `ingest` as
   `failed_step` in `stamps.json` and goes on through every later step:
   `mimir-readiness` is stamped without being checked, `query` passes
   `--diagnostic-after-failed-ingest`, `validate` must refuse the report as
   a diagnostic of a failed run, and the run then exits 70 naming step
   ingest (cases q, q2). A later step's failure is listed in `stamps.json`
   as `failed_after_ingest` and the exit stays 70 naming ingest (cases q3,
   u6). A failed step ends the run there, so the steps after it do not run,
   except a failed `memory` step: steps 15 to 18 still run after it, and
   `memory` is then listed in `failed_after_ingest` (case q3). When the
   failed row is the Prometheus
   oracle's (a failed read-back, a `row_failure`, a stall or a failed
   replay), `query` refuses the diagnostic and writes no `report.json`, so
   the `validate` and `memory` steps do not run and `failed_after_ingest` is
   `["query"]`. `memory-summary.json` is still written on the way out, with
   every `--rss-band` checked, so a breach is recorded there, but it is not
   listed in `stamps.json` and does not change the exit (case q4). Any other failing ingest (no
   report on stdout, or a report with no failed row, such as a band 4
   accounting failure) exits 70 naming the step at once, before capture or
   query, and the stack is still torn down (cases b, r).
   The `ci` profile keeps the ingest's
   in-process diagnostic row on a memory store (case a); every other profile
   passes `--no-in-process-row` (case l), since cardinality's and history's
   streams do not fit in memory beside four engine containers and the
   stack's s3s-fs is the engines' own store. Those runs lose one check: the
   portable rows' expected scalar digests are not compared with an
   in-process reference, only with each other (band 6 across rows).
   Each HTTP row is sent on the bin's defaults, 50 series shards of up to
   2000 points per request with one request in flight per shard; run.sh
   passes neither `--http-shards` nor `--http-batch-size` (case m). It passes
   `--max-ingest-secs` per profile: ci 600, cardinality 14400, history 72000,
   churn 18000, the diagnostic mode's ingest included (case m), and
   `--readback-timeout-secs`, the per-request timeout of each read-back
   query with its body read, per profile: ci 30, cardinality 900, history
   300, churn 900 (case m). A read-back that hangs on every query can hold
   a row for the 60 s settle window plus one read at that timeout per
   query. A read is 3 + 3W queries, W being the profile's day windows
   (the series read, the histogram series read and the stale-marker read,
   plus one query per window for each of up to three count probes): ci
   W = 1, 6 queries, about 4 minutes; cardinality W = 1, 6 queries, about
   91 minutes; churn W = 2, 9 queries, about 136 minutes; history W = 30,
   93 queries, about 7.8 hours. Each engine's own 120 s query deadline
   normally ends a query first, which caps history at about 3.1 hours.
   `--http-timeout-secs` bounds writes only. Each
   row's `readback.query_ms` records every read-back query's wall time in
   milliseconds, and a failed query names its elapsed time. A row whose
   projected wall time passes its ceiling stops that row only and makes the
   bin exit 1 after the last row, so the run goes on as a diagnostic and
   exits 70 naming step ingest (case q2); a profile with no
   ceiling in run.sh is refused with exit 65 before anything starts.
7. `mimir-readiness`: the ingest row for Mimir read back exactly what it
   accepted; the line is stamped (case a). After a failed ingest
   verification the line is stamped and the step is not checked (case q).
8. `objects`: Ravel's bucket is listed with `aws s3api list-objects-v2`,
   run as `docker compose run --rm --no-deps -T --entrypoint aws
   createbuckets`, so each lane lists with its own endpoint and credentials:
   `ravel-metricsbench` through `--endpoint-url http://s3s:9000` on the
   portable stack (case v), `<PREFIX>-ravel` with no endpoint override in
   the real-S3 lane (case v8), where `real-s3.yml` leaves `createbuckets`
   the instance role's credentials. No `--no-paginate` or `--max-items` is
   passed, so the aws CLI follows every continuation token itself (its own
   default, which the stubbed cases cannot show); a listing that still
   carries a token fails the step with exit 70, as does a listing that
   exits non-zero (cases v7, v6).
   The listing is kept as `ravel-objects-listing.json`, and its keys are
   counted, and their sizes summed, by kind into `ravel-objects.json`, the
   same figures stamped as `ravel_objects`:
   `data` (`t/<tenant>/m/l0/*.rseg`), `l1` (`t/<tenant>/m/l1/*.rseg`, the
   parts a compaction wrote), `commit` (`t/<tenant>/m/c/`),
   `qualify` (`sys/qualify/`, the store-qualify probes), `other` (the
   catalog and bookkeeping keys) and `total`, every key once (case v). The
   step fails when the kinds do not sum to the total; no listing can make
   that happen, so no case drives it. With `--ravel-objects-band` the data
   count must lie in the band; outside it the step fails with exit 70
   naming `objects` (cases v1, v2). Without the flag the counts are stamped
   only and the band is recorded as not set (case v). After a failed ingest
   verification the step still runs (case q), and a band breach is listed
   in `failed_after_ingest` (case v5).
9. `capture`: `capture-effective-config.sh` into `effective-config.json`,
   which must exit 0; a partial capture (exit 1) fails the step with exit
   70 before any query runs (case k).
10. `provenance`: `metricsbench_report provenance` into `provenance.json`,
    pinning Prometheus, VictoriaMetrics and Mimir at the version and digest
    the capture recorded (case a). Its `ravel_git_commit` is
    `--ravel-source-commit`, not this checkout.
11. `fold-state`: `ravel_catalog_fold_last_success_timestamp_seconds` from
    Ravel's `/metrics` (case a), or `absent` (case j). That scrape is kept
    as `ravel-metrics-at-query.txt`, and Mimir's `/metrics` is scraped
    beside it into `mimir-metrics-at-query.txt` (case w).
12. `query`: `metricsbench_query` against all four engines into
    `report.json`, with `--diagnostics diagnostics.json` for the per-entry
    ULP gaps against the oracle and every oracle retry (case a; the
    sidecar's fields are in benchmarks/metrics/README.md, "Portable query
    run"). After a failed ingest verification the run passes
    `--diagnostic-after-failed-ingest`, and `report.json` carries
    `run_verdict: "failed"` and `failed_bands` (case q). When the failed row
    is the Prometheus oracle's, `metricsbench_query` refuses instead, writes
    no report, and the run ends here (case q4).
    Every `ravel_cost` record in the sidecar carries `pass_label`
    `background-folded` and `fold_state`
    `ravel_catalog_fold_last_success_timestamp_seconds=<value>` when step 11
    read the gauge (case a), and `unfolded` with `absent: no
    ravel_catalog_fold_last_success_timestamp_seconds` when it did not (case
    j), and `unknown` with the scrape error when step 11's scrape failed
    (case z19). The record's fields are under "Stage 1" below.
    Once `metricsbench_query` has written the report, and before `validate`,
    `memory` or `stop`, Ravel's and Mimir's `/metrics` are scraped again
    into `ravel-metrics-after-query.txt` and `mimir-metrics-after-query.txt`
    (case w). These four scrapes are ADR-0927's 2026-11-04 cache-state
    disclosure: each engine's cache and object-store figures over the query
    phase are its after scrape less its before scrape. The outcomes are
    stamped as `query_scrapes`, below. A failed scrape (connection refused,
    a status other than 200, an empty body) is stamped and never fails the
    run, and leaves no `mimir-metrics-at-query.txt`,
    `ravel-metrics-after-query.txt` or `mimir-metrics-after-query.txt`
    (cases w1 to w3); a run with an `--rss-band` breach and a failed Mimir
    scrape exits 75 as without the failed scrape (case w4). `ravel-metrics-at-query.txt` keeps whatever Ravel answered,
    since step 11 and `readback-folded` read it. A run that ends at `query`
    takes no after pair, and both are stamped `not taken: the query step did
    not complete` (case q4).
13. `validate`: `metricsbench_report validate report.json` exits 0 (case a).
    After a failed ingest verification it must refuse the report, naming it
    a diagnostic of a failed run; a validate that accepts it fails the run
    (case q).
14. `memory`: the sampler stops, `memory-summary.json` records peak and
    final bytes per container and `OOMKilled` from `docker inspect` (case a),
    and every `--rss-band` is checked (case d). A breach (case d) or an
    OOM-killed container (case e) fails the step, but no longer prevents
    steps 15 to 18: the failure is listed in `stamps.json` as
    `deferred_failures`, the run says the memory step failed and goes on,
    and once step 18 is done it exits 75 with `failed_step` memory
    (cases d, e). After a failed ingest verification it exits 70 naming
    ingest instead, with `memory` in `failed_after_ingest`, whether steps
    15 to 18 ran (case q3) or were skipped (case e4). A step among 15 to 18
    that fails after it ends the run as it would without the memory
    failure, so in a run whose ingest passed that exit, 70 naming the
    step, wins over 75; `memory` stays in `deferred_failures` and the
    message names both failures (case e2). The diagnostic mode has no
    folded steps and exits 75 at once (case e3).

    After `memory`, once the sampler has stopped and `memory-summary.json`
    and the verdict are written, and before `stop`, a Ravel-only diagnostic
    cold pass runs, recorded under the regime `cold-ravel-diagnostic` (case
    y pins the order validate, memory, cold pass, stop, and that no memory
    sample is taken after the pass's first restart). Its restarts and
    queries therefore never enter an `--rss-band` peak, `final_bytes` or the
    `OOMKilled` flags. The entries are read from the corpus file
    (`$METRICSBENCH_CORPUS`, else `benchmarks/metrics/metrics.corpus.json`;
    the path used is stamped as `corpus`, cases x and y): every entry of
    class `long_range`, plus `mb_full_range_avg_over_time`, that is declared
    for the profile (no `profiles` list means every profile). A profile that
    selects none, `ci` with the shipped corpus, stamps
    `cold_ravel_diagnostic` `not applicable` with the corpus path and
    restarts nothing (cases x, y3); a corpus the pass cannot load is stamped
    `failed: ...` instead (case y7). For each entry, five times,
    `docker compose restart --no-deps ravel-server` runs (`--no-deps` keeps
    the restart to ravel-server alone; without it compose also restarts
    ravel-qualify, createbuckets and s3s, and the cold figure would include an
    object-store restart), Ravel answers 200 on
    `/api/v1/status/buildinfo` again, and `metricsbench_query` runs once
    (`--warmup-passes 0 --passes 1 --reps-per-pass 1`) against a corpus file
    holding that entry alone, with Prometheus as the oracle it requires and
    Ravel as the other engine; every cold query follows its own restart
    (case y). Each run writes its report and diagnostics under
    `cold-ravel-diagnostic/`, never to `report.json`, so no cold row joins
    the timed denominators (case y). `cold-ravel-diagnostic.json` holds
    `regime`, `comparable: false`, the corpus path and a note saying it is
    not comparable and that each repetition also queries the Prometheus
    oracle, and exactly one record per entry and repetition with its
    `status`, `latency_ms` and `ravel_cost` record (`accounting` and
    `phases`, the shape `diagnostics.json` carries) (case y). Each record
    also carries `catalog_state`, the catalog state that run measured:
    `resolve_s3_get_requests` (the resolve phase's `s3GetRequests` in its
    `ravel_cost`), `unfolded_segments_resolved` (its
    `io.unfoldedSegmentsResolved`) and `fold_cycles_since_restart` (the
    `ravel_catalog_fold_cycles_total{signal="metrics"}` sample of Ravel's
    `/metrics`, scraped once after the run's query into
    `cold-ravel-diagnostic/<entry>.<repetition>.ravel-metrics.txt`). A
    figure that was not measured is null, and `why_null` maps it to the
    reason: no `ravel_cost` (case y1), no query run or no record (cases
    y4, y6), or a scrape that failed or does not hold exactly one metrics
    sample (case y8); `why_null` is `{}` when every figure was measured.
    The file's `fold_cycles` holds the same counter scraped once before
    the pass's first restart (`before_pass`) and once after its last query
    (`after_pass`), each null with `before_pass_why_null` or
    `after_pass_why_null` when not measured, the metric name, and a note:
    the counter is process-local and every repetition restarts
    ravel-server, so each figure counts the folds since the last restart,
    not since the run began (case y). A runs file that cold-final cannot
    read stamps `failed: cold-ravel-diagnostic.json not written: runs.json
    is not readable (...)` (case y10), and a duplicate or unexpected record
    stamps `failed: ... runs.json holds a duplicate or unexpected record:
    ...` (case y9); neither writes the file or fails the run. A failed
    restart (case y4), readiness wait (case y5) or query run (case y1) is
    recorded in that run's `status`, counted in the `cold_ravel_diagnostic`
    stamp's `failed_runs`, and does not fail the run. After the first
    readiness wait that times out, the remaining repetitions of every entry
    are recorded as `failed: skipped after ravel did not answer 200
    following <entry> repetition <n>` without another restart or wait, so a
    server that does not come back costs one wait, not one per repetition
    (case y5). A run whose record was
    never written gets a record with status `failed: no record was written
    for this run`, is counted in `failed_runs`, and is named by entry and
    repetition in the stamp's `missing_runs` (case y6). After a failed
    ingest verification the pass does not run and is stamped `not
    applicable` (case y2); a run that ends before the pass leaves it stamped
    `not taken: the run ended before the cold pass` (case b). This pass does
    not decide the cross-engine cold and warm procedure, which issue #3794
    (M9) owns. The provenance each cold run's `metricsbench_query` writes
    still says `regime: steady-state`, because the bin sets that key itself;
    the regime and `comparable: false` are in `cold-ravel-diagnostic.json`,
    in the stamp, and as `diagnostic_regime` and `comparable` config entries
    of the per-entry provenance the pass hands `metricsbench_query`.
15. `stop`: `docker compose stop ravel-server` only (case u). The fold below
    runs with `--writers-stopped`, which ADR-2677 decision 1 gives to "an
    operator whose writer has exited" and marks "UNSAFE under a live
    writer" (docs/adrs/2677-clickbench-floor-fetch-and-pruning.md:90-100):
    a commit record landing in an hour the fold has sealed lands in a
    bucket reconcile skips, invisible to non-token queries until a HEAD
    rebuild. The server is Ravel's only writer here, so it stays down
    from this step until `start`; the fold runs while it is stopped (cases
    u, u1). A failed stop exits 70 naming stop, and no fold runs (case
    u2a). `ravel_restart` says it stopped.
16. `fold`: `ravel-cli --store s3 --tenant-hash-unkeyed catalog fold
    --tenant metricsbench --shards 4 --signal metrics --writers-stopped`
    and the leaf-off flag (above; case kl3), run as `docker compose run
    --rm --no-deps -T ravel-qualify ...`, so it
    reads the store `ravel-qualify` carries in either lane: s3s-fs here,
    the real-S3 bucket under `real-s3.yml` (cases u, u10). Every writer has
    stopped by then: the ingest bin has exited and `ravel-server` is
    stopped. Its report goes to `fold.out` (case u). The step fails
    with exit 70 naming fold unless `seal_through_hour` is `Some(N)` (case
    u1) and `watermark_hour` is at or after the ingest hour (Unix seconds
    divided by 3600) the clock read when the ingest step returned (case u2);
    what those two clauses can and cannot catch is under step 18. A failed
    fold ends the run with `ravel-server` still stopped, and `start` does not
    run (cases u1, u2); the teardown removes the stack either way. It also
    fails, before those two clauses, when the report's
    `key_index_leaves_written` is present and not 0: the fold ran with the
    leaf-off flag and built leaves anyway (case kl6). A report with no
    `key_index_leaves_written` line comes from a ravel-cli that predates
    key-index leaves and builds none; the step passes and the stamp says so
    (case kl8).
    `ravel_catalog_fold_writers_stopped` stamps `seal_through_hour`,
    `watermark_hour`, `entry_count`, `buckets_folded`, `no_op`,
    `key_index_leaves_written` (the figure, or `absent: ...`), that
    `ingest_end_hour` and `precondition` (`met`, or why not) (cases u, u1,
    u2, kl6, kl8).
17. `start`: `docker compose up -d --no-deps --no-recreate ravel-server`,
    which starts the stopped `ravel-server` container alone, then Ravel's
    `/api/v1/status/buildinfo` answers 200 as in `ready`, before the
    read-back's first scrape (case u). `docker compose start ravel-server`
    would also start its dependencies, rerunning the one-shot
    `createbuckets` and `ravel-qualify`; on the real-S3 lane
    `createbuckets` refuses a bucket that holds objects and exits 1, so the
    step failed there. `--no-recreate` keeps it the same container the run
    measured before the fold. Case u asserts that this is the only compose
    start or up after the fold and that no one-shot service starts again. A failed start exits 70 naming start
    (case u2b). `ravel_restart` says it stopped before the fold and started
    after it (cases u, u1, u2a, u2b).
18. `readback-folded`: Ravel's `/metrics` into
    `ravel-metrics-before-folded-readback.txt`, then `metricsbench_ingest
    --readback-only --ingest-report ingest.json --readback-system ravel`
    with the ingest step's workload, profile, anchor, query URL, token
    variable and `--readback-timeout-secs`, and `--readback-settle-secs 60`,
    the bin's default the ingest step runs with, into `readback-folded.json`,
    then `/metrics` again into `ravel-metrics-after-folded-readback.txt`
    (case u). `readback_folded`
    stamps the bin's `exit_code`, `matches_expected`, `error`, the series
    query's `series_query_ms` (`readback.query_ms.series`), and between the
    two scrapes `store_get_calls_delta` (`ravel_store_calls_total` with
    `op="get"`) and `commit_record_cache_entries_delta`
    (`ravel_catalog_record_cache_entries` with `cache="commit"`) (case u).
    A non-zero exit fails the step with exit 70 naming readback-folded (case
    u3), and so does a scrape that did not answer 200, whose delta is then
    null (case u4).

    The step then checks that the read used the fold. `catalog_get_delta`
    is `store_get_calls_delta` less `fetch_cache_misses_delta`
    (`ravel_cache_misses_total` with `cache="fetch"`) between the same two
    scrapes (cases u, u11), the store GETs that did not fetch data, which a
    read on an unfolded catalog spends resolving one commit record per data
    object. `data_objects_listed` is `data.count` in `ravel-objects.json`,
    the `.rseg` data objects the `objects` step (step 8) listed in Ravel's
    bucket, the count the fraction was calibrated on (cases u, u20, u21).
    The limit is
    `--folded-catalog-get-floor` (default 64) plus
    `--folded-catalog-get-max-fraction` (default 0.05) times
    `data_objects_listed`. Beside it the step stamps a cross-check the
    limit does not use: `data_objects_flushed`, the sum of
    `ravel_ingest_flushes_by_size_total`, `_by_age_total`,
    `_by_age_adaptive_total`, `_by_age_floor_total` and `_by_arrival_total`
    with `signal="metrics"` in `ravel-metrics-at-query.txt`, the fold-state
    scrape taken before the stop. Those five are disjoint: each flush
    open bumps exactly one of them by its trigger
    (`record_flush`, crates/ravel-ingest/src/metrics.rs:956-964, called once
    per flush open at crates/ravel-ingest/src/shard.rs:2662), so sub-counts
    such as `ravel_ingest_rerouted_flushes_total` and other signals'
    samples are not added (case u). They count flush attempts, so an
    abandoned flush counts too; a scrape without them stamps null and does
    not fail the step (case u15). The floor is the part of a folded read's catalog
    cost that does not grow with the object count: the HEAD, the snapshot
    parts, the commit-token keys, and any GET the `--mode all` server's own
    maintenance or fold loop issues between the two scrapes, since
    `ravel_store_calls_total` counts the whole process. The step fails with
    exit 70 naming readback-folded when `catalog_get_delta` exceeds the
    limit (cases u12, u22; a failure after a failed ingest is listed in
    `failed_after_ingest`, case u13), and when either figure cannot be
    read: a scrape without the fetch-miss counter (case u14), or a
    `ravel-objects.json` that is gone (case u15a) or has no `data.count`
    (case u15b).

    A limit at or above `data_objects_listed` cannot tell a folded read
    from an unfolded one, which costs about one catalog GET per data
    object. Then the step neither fails nor reports `within`: the verdict
    is `not discriminating: limit L is at or above the N data objects
    listed, so a folded and an unfolded read cannot be told apart at this
    profile`, and the step passes (cases u16, u20). The ci profile the
    nightly workflow runs lands here: its 2026-11-02 real-S3 smoke flushed
    8 metrics data objects (`out-ci/ravel-metrics-at-query.txt` of run
    `mb2821-r1-20261102T063901Z-aa061edd1`), and its bucket listed the
    same 8 `.rseg` data objects. The cardinality profile does
    not: at its measured 15,248 listed
    data objects the limit is 64 + 0.05 x 15,248 = 826.4, far below the
    about 15,249 an unfolded read spends (cases u21, u22).

    `readback_folded` stamps `data_objects_listed`, `data_objects_flushed`,
    `catalog_get_delta`, `folded_catalog_get_max_fraction`,
    `folded_catalog_get_floor`, the computed `folded_catalog_get_limit` and
    `catalog_get_verdict` (`within`, `not discriminating: ...`, `breach:
    ...` or `could not measure: ...`) before the step fails, so a breach
    keeps its numbers (cases u, u12, u14, u15a, u20).

    The measured basis, from issue #2821 comment 6583379446 and the E8
    run: on a real-S3 run's unfolded read-back the GET delta was 29,029
    and the fetch-cache misses 13,780, leaving 15,249 against 15,248
    listed data objects, one commit record each; on an s3s-fs run after a
    restart, 38,698 less 29,652 is 9,046 against a commit-record cache
    growth of 9,042. An unfolded
    read sits near one catalog GET per data object, twenty times the
    default fraction, and at that object count the floor is under half a
    percent of it.

    After `readback-folded`, `ravel-object-spans.json` records the event-time
    spread of Ravel's data objects, read from the catalog snapshot the fold
    wrote: `ravel-cli catalog list --json` (one JSON document per line, one
    line per resolved metrics segment, L0 and L1, with its level as `L0` or
    `L1`, ingest hour, size and event bounds; the `store:` header goes to
    stderr) and `ravel-cli catalog inspect` (the number of snapshot parts
    the HEAD covers), both run on the `ravel-qualify` service (case x; case
    x5 reads a listing with L1 lines). The file holds
    the object count and bytes, the number of distinct ingest hours, the
    snapshot part count, and a histogram of each object's span (event
    maximum minus event minimum) with the object count and bytes of each
    bucket: under 1 h, 1 to 2 h, 2 to 6 h, 6 to 24 h (24 h included) and over
    24 h. The buckets sum to the listed object count, and the file records
    `ravel_objects_data_count` and `matches_ravel_objects` beside it, since
    `ravel-objects.json` counts only L0 keys; a difference is visible there
    rather than failing the run (case x0 pins the sum for a second count).
    Both are `null` when `ravel-objects.json` cannot be read (case x7).
    The stamp `object_spans` names both commands. A failed `catalog list`
    (case x2) or `catalog inspect` (case x4), a listing line that is not a
    JSON document (case x6), a missing snapshot HEAD (case x1), or a run
    with no fold (the fold's skip, case x3) is stamped `failed: <reason>`
    with no file, and the run still exits 0 where it would have. A run that
    ends before the step (a failed ingest, fold, start or folded read-back)
    leaves it stamped `not taken: the run ended before the object spans
    step` (cases b, u1, u2b, u3).

    `commit_record_cache_entries_delta` is a residency figure, the change
    in an eviction-bounded gauge, and after the stop and start its before
    value is near zero. It is stamped as context and the check does not use
    it.

    Neither of the fold step's two conditions can fail for a
    writers-stopped fold that succeeded. `fold_with_writers_stopped` sets
    `seal_through_hour` to the hour the clock reads
    (services/ravel-cli/src/catalog.rs:136-140), the fold applies that
    ceiling whenever the margin watermark is below it
    (crates/ravel-catalog/src/fold.rs:422-435, 1789-1792), and it moves the
    watermark only forward (fold.rs:1911-1912). The fold runs after the
    ingest step, so `watermark_hour` is at or after the ingest end hour by
    construction. The two clauses (cases u1, u2) guard against a malformed,
    truncated or stale `fold.out`, and against a CLI whose output format
    changed, not against an under-sealed fold. The check with teeth on
    whether the read used the fold is the catalog-GET check above. A no-op
    fold is not a failure, since on a long profile the server's own fold
    loop may already have sealed every hour; `no_op` and `entry_count` are
    stamped in `ravel_catalog_fold_writers_stopped` as context (case u).

Steps 15 to 18 also run after a failed ingest verification when the Ravel
row itself replayed and only its read-back failed or mismatched, which is the
case they measure: the run still exits 70 naming ingest (case u5), and a
failure among them is listed in `failed_after_ingest` (case u6). When the
Ravel row has a `row_failure` or stalled, the four are skipped and each of
their three stamps says `skipped:` and why (cases u7, u8). A failed `memory`
step no longer prevents them: they run after it in the order stop, fold,
start, readback-folded, and the run then exits 75 naming memory (cases d,
e), or 70 naming ingest after a failed ingest verification (case q3); in a
run whose ingest passed, a failure among the four exits 70 naming that step
instead (case e2). A run
that ends earlier, at `query` for a failed oracle row (case q4), does not
reach them. The diagnostic mode runs none of them and stamps each `not
applicable` (case u9).

Whatever the outcome, the compose logs go to `compose.log` and the stack is
torn down with `docker compose ... down -v` unless `--keep` is given (cases
a, b, d, f, i, k). On a failed step the memory summary is still written (case
b). s3s-fs logs to stdout, so its log is in `compose.log`; nothing is copied
out of its container. The `s3s` service is in the service list `compose.log`
is taken over (case o).

Before the stack starts, the `fetch-s3s-fs` step resolves the s3s-fs binary
(see "The object store"). A binary already in the cache whose sha256 equals
the pin is reused without a download (case n1); a cached binary with another
sha256 is refused with exit 65 and nothing is downloaded (case n3); a download
whose sha256 differs is refused with exit 65, nothing is cached and nothing
starts (case n2); a failed download exits 70 naming the step (case n6). An
engine arch other than `amd64`/`x86_64` or `arm64`/`aarch64` is refused with
exit 65 before anything starts (case n4), and `aarch64` fetches its own asset
against its own pin (cases n5 and n7). The cache is `$METRICSBENCH_S3S_FS_CACHE`, else
`$XDG_CACHE_HOME/ravel-metricsbench`, else `~/.cache/ravel-metricsbench`, so
the run's output directory does not carry the binary. The diagnostic mode
starts no object store and fetches nothing (case f).

`stamps.json` is written before the first step and completed at the end
(case a). It holds `ravel_image.kind` (`published` or `local-build`, cases a
and p), `ravel_image.reference`, `ravel_image.image_id` (local builds only,
case p), `ravel_image.resolved` (the `docker image inspect` result),
`ravel_source_commit`, `harness_commit`
(`git rev-parse HEAD` of the checkout holding `--bin-dir`, or
`unavailable: ...` outside one), `run_script_commit`, `profile`, `anchor_ms`
and `anchor_source`, `started_at` and `ended_at`, `store_kind: s3s-fs`, `host.arch`,
`instance_type` (EC2 IMDSv2, else `unknown`), `comparator_images` (each
comparator's image block as the capture recorded it), `ravel_catalog_fold`,
`ravel_catalog_fold_writers_stopped`, `ravel_restart` and `readback_folded`
(steps 15 to 18; cases u, u7 and u9), `object_spans` (the object
event-time spread capture, after step 18; `not taken: ...` until it runs;
`not applicable` in the diagnostic mode; cases x to x7, b, u1, u2b, u3 and
f), `cold_ravel_diagnostic` (the cold pass after step 14; `not taken: ...`
until it runs; cases y to y7, b and f), `corpus` (the corpus file the run
used, `$METRICSBENCH_CORPUS` or the shipped one; cases x and y),
`query_scrapes` (an object with
`ravel_before`, `mimir_before`, `ravel_after` and `mimir_after`, each `ok`,
`failed: curl exit N`, `failed: HTTP N`, `failed: empty body` or `not taken:
...`, step 12; cases w, w1 to w3 and q4; `not applicable` in the diagnostic
mode, case f; `null` when the run ended before step 11), `mimir_readiness`, `ravel_objects`
(the contents of `ravel-objects.json`, case v; `not applicable` in the
diagnostic mode, case f), `in_process_row` (`present` or `skipped`, cases a, l and
f), `object_store` (release, asset arch, engine arch and its source, sha256,
URL, cached path and whether it came from the cache or a download; `not applicable` in the diagnostic mode;
cases a, f, n1, n5 and n7), `steps_completed`, `failed_step`,
`failed_after_ingest` (cases a, q and q3), `exit_code`, `status` and
`teardown`, and `stage1` (below; `{"enabled": false}` without `MB_STAGE1`,
case a).

### Stage 1 (`MB_STAGE1=1`)

ADR-3694's Stage 1 run (issue #3968) measures what the metrics label index
buys a folded catalog: the same corpus read once with key-index leaves and
no `label_value` leaf, and once with them, on one tenant, one binary and one
box. `MB_STAGE1=1` in the environment adds those steps to a run; `0` or unset
leaves the run as above, any other value exits 64 (cases z4, z6). It is
accepted with `--profile cardinality` and `--profile ci`, and with
`--profile history` when `MB_STAGE1_ARMS` is exactly `l1` and the control
arm is off (case hl1): history carries the L1 lane alone, for the #3941
series-listing measurement. History with no arms, another arm or the control
arm exits 65 before anything starts (cases z3, hl2), as does any other
profile (case z3b). It is not accepted with
`--diagnostic-prometheus-max-samples` (exit 64, case z5).

**Server flags.** `ravel.yml` sets the server's entrypoint to
`/usr/local/bin/ravel-server ${RAVEL_SERVER_EXTRA_FLAGS:-}`, the image's own
`ENTRYPOINT` plus one variable, so the command line is the one above when the
variable is empty, which it is without `MB_STAGE1` (cases a and z0; z0
renders the file with `docker compose config` where the host has compose).
With `MB_STAGE1=1`, `up` runs with `--fold-key-index-leaves` and the metrics
label index off, so ingest and every step before Stage 1 run with key-index
leaves and no `label_value` leaf (case z). The main `report.json`'s
provenance then carries `comparable=false` and a `comparability_reason`
naming those flags (case z; case a pins that a run without `MB_STAGE1`
carries neither).

**Label index flags.** Which flag puts the label index on or off depends on
the image (issue #4145). An image built before it builds no `label_value`
leaf unless asked, with `ravel-server --fold-metrics-label-index` and
`ravel-cli catalog fold --metrics-label-index`; one built after builds it
by default wherever leaves are built, and takes the opt-outs
`--no-fold-metrics-label-index` and `--no-metrics-label-index`. Before `up`,
step `stage1-flags` runs `docker run --rm --network none --entrypoint
BINARY IMAGE ... --help` for the main image's `ravel-server` and `ravel-cli
catalog fold`, and for the control image's `ravel-server` when the control
arm is on, into `stage1-flags.{server,cli,control_server}.help.txt`, and
reads which spelling each lists as an option. "On" is then the opt-in on an
old binary and no flag on a new one; "off" is no flag on an old binary and
the opt-out on a new one. A help text listing neither spelling, or both,
ends the run with exit 70 at `stage1-flags` before anything is brought up,
as does a probe that exits non-zero (cases zs3 to zs5).
`stage1.label_index_flags` stamps each binary's image, command, spelling,
help file and its on and off flags, and `stage1.server_flags_up`,
`_unrouted`, `_routed` and `_control` the resolved server flag sets (cases
zs1 and zs2). On a new image, for example, up runs with
`--fold-key-index-leaves --no-fold-metrics-label-index`, the unrouted pass
with `--disable-fold` before those, and the routed pass with
`--disable-fold --fold-key-index-leaves`; on an old one, up runs with
`--fold-key-index-leaves` and the routed pass adds
`--fold-metrics-label-index`.

**Steps.** After `readback-folded` (step 18), and only when it ran, these
run in this order (case z pins the order and each command's flags); a
failure ends the run with exit 70 naming the step. Every ravel-server
recreate below is `docker compose up -d --no-deps --force-recreate
ravel-server` with `RAVEL_SERVER_EXTRA_FLAGS` set as named, then
`/api/v1/status/buildinfo` answering 200 as in `ready` (exit 70 naming the
step when it does not: cases z8a, z8b and z8). Each recreate passes
`--disable-fold`, so from `stage1-fold` onward no background fold runs and
only `stage1-fold` and `stage1-leaves` change the snapshot;
`stage1.background_fold` stamps that.

1. `stage1-fold`: ravel-server recreated with `--disable-fold
   --fold-key-index-leaves` and the label index off (the unrouted flags,
   stamped as `stage1.fold_restart`), then
   `ravel-cli catalog fold --signal metrics --json` on `ravel-qualify` with
   the leaf-off flag and no `--writers-stopped`, into `stage1-fold.json`
   (case kl1).
   `stage1.fold` stamps its `wall_ms`, `watermark_hour`,
   `previous_watermark_hour`, `no_op`, `entry_count`, `buckets_folded`, the
   LIST, GET and PUT request counts and the key-index leaves and leaf bytes
   it wrote.
2. `stage1-unrouted`: refused first (exit 70 naming the step,
   `stage1.unrouted` stamped `refused:` with the figure and the leaf-off
   flag) unless `stage1.fold`'s `key_index_leaves_written` is 0 (case kl7):
   the inspect guard below counts `label_value` leaves only, so a leaf of
   another field, or a ravel-cli whose opt-out the `fold-flags` probe
   missed, would pass it. Then ravel-server recreated with the same flags
   (stamped as `stage1.unrouted_restart`). Then `ravel-cli catalog inspect --signal
   metrics` into `stage1-unrouted.inspect.txt`, stamped as
   `stage1.unrouted_catalog`: the snapshot HEAD's `watermark_hour`, its
   `parts`, and `label_value_leaf_parts` and `label_value_leaf_refs` (the
   parts carrying a `label_value` key-index leaf ref, and those refs), all
   read from the HEAD object's own fields, with that source named. The pass
   is refused (exit 70 naming the step) when the text does not read as one
   HEAD whose part list matches its `parts` line (case z14), when the stamp
   is not written or its `label_value_leaf_parts` does not read back as a
   whole number (cases z28a, z28c and z28e; the routed pass the same way,
   cases z28b, z28d and z28f), when its `watermark_hour` or `parts` cannot
   be read back or is not a whole number (cases z29a to z29d, both passes),
   or when any part carries a `label_value` leaf (case z12). Then `metricsbench_query`
   against Prometheus and Ravel with the full corpus and
   `--passes`/`--reps`, `--pass-label folded-unrouted` and `--fold-state
   "folded: watermark_hour=W; parts=P; label_value leaf parts=L;
   ravel-server FLAGS"` with those figures and the server's flags, into
   `stage1-unrouted/` (`report.json`, `diagnostics.json`, and a
   `provenance.json` with `diagnostic_regime=stage1-folded-unrouted` and
   `comparable=false`). When `metricsbench_query` exits non-zero, or its
   `diagnostics.json` holds no answered (`ok` or `incorrect`) record, the
   run writes `docker inspect` of the ravel-server container to
   `ravel-server.inspect.json` and its last 20,000 log lines to
   `ravel-server.log` beside `query.log`, before the exit 70 in the first
   case and with a line naming them in the second (cases zf and zf2; every
   Stage 1 pass does the same into its own directory, and `aws/box-run.sh`
   uploads the whole `out-run/` tree whatever the exit code). Then the cold
   pass's selection (as
   `cold_ravel_diagnostic` picks it; none on `ci`, so
   `stage1.unrouted_cold` says `not applicable`, case z1) cold, into
   `stage1-unrouted/cold.json`; a cold failure is stamped, not fatal.
   `stage1.unrouted_cold_records` then stamps the cold pass's record count:
   `records` (the runs with a `ravel_cost`, its `runs` less `failed_runs`),
   `expected_records` (its entries times `repetitions_per_entry`) and
   `records_short` (the difference), all 0 with `applicable` false when the
   cold stamp says `not applicable`; a cold stamp that failed leaves this
   stamp a `failed:` string instead, so its band reads it as missing.
3. `stage1-leaves`: `ravel-cli catalog fold --rebuild-key-index --signal
   metrics --json` with the label index on, into `stage1-leaves.json`.
   `stage1.leaves` stamps `wall_ms` and the report's `leaves_written`,
   `leaf_bytes_written`, `leaf_prefix_bytes_read`, `section_bytes_read`,
   `attempt_count`, its part counts (`parts_unindexed`, `parts_rebuilt`,
   `parts_deferred`, `parts_over_cap`, `parts_erasure_gated`) and
   `uncovered_entries`, and under `requests` every request count the report
   gives, each by its own name: `data_object_ranged_gets`,
   `leaf_prefix_gets`, `erasure_list_requests`, `erasure_get_requests`, and
   `part_object_gets`, `leaf_puts` and `head_cas_puts` summed over the
   report's attempts. The report counts no GET of the snapshot HEAD, and
   `requests.not_reported` says so. Exit 70 on a failed rebuild (case z7).
4. `stage1-restart`: ravel-server recreated with `--disable-fold
   --fold-key-index-leaves` and the label index on (the routed flags,
   stamped as `stage1.restart`).
5. `stage1-routed`: the inspect again, into `stage1-routed.inspect.txt` and
   `stage1.routed_catalog`, refused when fewer parts carry a `label_value`
   leaf than `stage1-leaves` rebuilt (`parts_rebuilt`, case z13), and
   refused naming the figure when `parts_rebuilt` is not a whole number
   (case z24); then the passes as in step 2 with `--pass-label
   folded-routed`, into `stage1-routed/`, and `stage1.routed_cold_records`.
6. The two steady passes are compared into `stage1-compare.json`, stamped as
   `stage1.compare`: per corpus entry the set of `result_hash` values each
   pass's records carry, `entries_compared`, `entries_equal` (both passes
   carry the same single hash), `entries_multi_hash_count` with the entries
   whose two passes carry the same set of two or more hashes and those
   hashes (the passes agree, but a pass did not repeat its own answer;
   counted apart from a routing difference, case z2b),
   `entries_differing_count` with the entries whose two hash sets differ
   and both sets (case z2), and `entries_without_hash_count` with those
   entries. ADR-3694 row 9 is
   checked by status (`status_check` states the rule): per entry the set of
   `status` values each pass's records carry is compared, and
   `statements_status_differing` lists each entry whose two sets differ,
   with both sets, beside its count (an entry `incorrect` in both passes
   is not listed, case z21; one `ok` unrouted and `incorrect` routed is, case
   z22). Under `passes`, for `unrouted` and `routed` each: `records`,
   `records_answered` (status `ok` or `incorrect`, the two the oracle
   answers), `records_answered_null_hash` (an answered record with no
   `result_hash`), `records_status_unexpected` (any other status: `partial`,
   `timeout`, `error`, `unsupported_construct`, `refused` or a failure
   string), `records_label_index_null` (an answered record with no
   whole-number `segmentsPrunedByLabelIndex`, counted apart and never as 0;
   a record that timed out or failed carries no figure to read and is
   counted under `records_status_unexpected` only, cases z15 and zt),
   `records_pruned_by_label_index` (one above 0) and
   `segments_pruned_by_label_index` (their sum over the records that carry
   one). A difference is recorded and the run still exits 0 (cases z2, z15,
   z16 and z22); the band file below is the verdict. Per routed record
   that carries `labelIndexValues` (one element per value pass of the
   label-value route, ADR-3694's per-value amendment), `routed_values` holds
   `entry`, `rep`, `n` (the passes), `leaf_gets` (their `leafGetRequests`
   summed), `leaf_cache_hits` (their `leafCacheHits` summed),
   `covering_parts` (the largest `partsCovered`, since every pass routes the
   same snapshot), `leaf_gets_bound` ((1 + n) x `covering_parts`),
   `parts_beyond_ceiling` (their `partsBeyondCeiling` summed) and
   `name_pruned_alone` (whether a pass whose `labels` include `__name__`
   pruned a segment alone, `null` with no such pass). `route_values_check`
   states the rule; `routed_records_with_values`,
   `routed_records_without_values` (`labelIndexValues` null: the route did
   not run), `routed_records_values_unreadable` (an element without a
   `labels` list or a whole-number figure above, counted apart and never
   read as 0), `statements_leaf_gets_over_bound` (entries with a record
   whose `leaf_gets` exceeds its bound) and `parts_beyond_ceiling_total`
   carry the totals (cases z1 and z30). The stamp leaves `routed_values`
   out and lists the unreadable records by entry.
7. `stage1-holders`: `ravel-cli catalog list --json` lists the L0 and L1
   data objects the folded snapshot resolves into `stage1-objects.jsonl`;
   the bucket's L0 and L1 data objects (`t/*/m/l0/*.rseg`,
   `t/*/m/l1/*.rseg`) are downloaded with `aws s3 sync` on the
   `createbuckets` service into `stage1-objects/`; `metricsbench_holders`
   counts the listed ones into `holders.json`; and the download is deleted.
   On the real-S3 lane the bucket is `<PREFIX>-ravel` (case z11). Exit 70 on
   a failed listing, download or count, or a stamp that cannot read the
   count; on a failed download no count runs (case z10). `stage1.holders` stamps
   the bucket, the method, `listing_state` (the listing is taken after
   `stage1-routed`, so it is the routed snapshot's objects) and
   `listing_watermark_hour` (`stage1.routed_catalog.watermark_hour`, read
   back as a whole number or the step is refused), `objects_listed`,
   `objects_above_watermark` (listed objects whose ingest hour is after
   `listing_watermark_hour`), `objects_l0`, `objects_l1`, `series_total`,
   `min_commit_tokens`, `token_objects` (how many listed objects those
   tokens name), `tokens_unmatched`, per statement `segments_in_window`,
   `named_in_window`, `name_pruned`, `token_only_fetched`,
   `unrouted_fetched_expected`, `holders`, `value_holders`,
   `expected_routed_prunes`, `route_bound`, `route_bound_reason`,
   `routed_pruned_by_label_index` (the distinct whole-number
   `segmentsPrunedByLabelIndex` values of its `stage1-routed` records) and
   ADR-3694 row 3's three figures under `routed_open_check`:
   `value_holders_beyond_resolved` (`value_holders` minus the resolved
   set), `routed_opened_minus_expected` (over the statement's answered
   `stage1-routed` records, `segmentsFetched`, the objects opened, minus
   `value_holders` plus `token_only_fetched`, the difference of largest
   magnitude) and `routed_probe_wire_bytes_per_opened_object` (the median
   over those records of the probe phase's `s3GetWireBytes` over the
   record's `segmentsFetched`), each null when an input is missing or not
   a whole number, a record has no probe phase or opened no object, or no
   routed record answered (the row 3 `stage1-check` cases), the
   skipped count, each check below with the sentence stating it, and the
   route-bound list. The window check compares the `segmentsFetched` of
   every one of a statement's `stage1-unrouted` records with its
   `unrouted_fetched_expected` (see holders.json below): one that differs is
   listed under `window_mismatches` with both figures, `named_in_window`,
   `segments_in_window`, `token_only_fetched` and the fetched values (case
   z17); an object in the window that holds none of the statement's metric,
   and a metric no object holds, match (cases z20 and z27, the second with
   the 4 token objects run 42495422937 fetched for its absent metric). A
   statement with no such record, a record with no whole-number
   `segmentsFetched`, or no whole-number expected figure is listed under
   `window_unchecked` (case z18), each with its count. A statement whose
   `stage1-unrouted` records all timed out (status `timeout`) is listed
   under `window_unchecked_timed_out` instead, with its count, so a
   statement the engine never answered is told apart from one that answered
   without a figure (cases zt and zt2); only answered records are compared.
   For each route-bound
   statement, the routed prune check compares the
   `segmentsPrunedByLabelIndex` of every one of its `stage1-routed` records
   with its `expected_routed_prunes`: one that differs is listed under
   `routed_prune_mismatches` with both figures and `value_holders` (case
   z25); no routed record, a record with no whole-number figure, or no
   whole-number expectation is listed under `routed_prune_unchecked` (cases
   z15 and the `stage1-check` failed-record case), and one whose routed
   records all timed out under `routed_prune_unchecked_timed_out`, each with
   its count (cases zt and zt2). The leaf check counts,
   for each route-bound statement whose resolved set holds an object, its
   `stage1-routed` records whose `keyIndex` phase shows neither an
   `s3GetRequests` nor a `cacheHits` above 0, or that have no `keyIndex`
   phase, under `routed_leaf_unread` (case z26); a statement whose resolved
   set is empty is not counted, since its snapshot holds only token
   objects, which carry no leaf (case z27). Statements that are not
   route-bound are in neither routed check (case z26u). `route_unbound` lists
   each statement whose `route_bound` is false with its reason (case z23).

**Arms.** Four more measurements of ADR-3694's Stage 1 table (issue #3969)
run only when switched on, so a run without the switches is the one above
(case za1). `stage1.arms` stamps `control`, `extra_hour`, `l1` and `erasure`
as booleans, and an arm that is off stamps each of its keys `skipped: arm off
(MB_CONTROL_IMAGE is not set)` or `skipped: arm off (MB_STAGE1_ARMS does not
name ARM)`. The switches:

- `MB_CONTROL_IMAGE` and `MB_CONTROL_SOURCE_COMMIT`, given together or not at
  all (exit 64, case zf2), turn on the control arm (ADR-3694 row 12). The
  image must carry an `@sha256:` digest and the commit must be 40 hex digits
  (exit 65 before anything starts, case zf1).
- `MB_STAGE1_ARMS`, a comma list of `extra-hour`, `l1` and `erasure` (any
  other name exits 64, case zf4), turns on the arms that change the tenant.
- `MB_L1_MAX_PART_BYTES=N`, a positive whole number, is passed to the l1
  arm's compaction as `--max-l1-part-bytes N` and stamped as
  `stage1.l1_max_part_bytes` (case mp1). Unset, the flag is omitted and the
  stamp says `default` (case ro1). Zero or a value that is not a whole
  number, or the variable without the l1 arm, exits 64 (case mp1).
- Every switch needs `MB_STAGE1=1` (exit 64, case zf3).

`METRICSBENCH_SLEEP` (default `sleep`) is the command that waits for an hour
to pass or seal, the erasure's seal wait included (step 20), and
`METRICSBENCH_ERASURE_TRIES` and
`METRICSBENCH_ERASURE_INTERVAL` (default 120 tries 15 s apart) bound the wait
for the erasure rewrite. Case za runs all four arms and pins the step order,
every recreate's flags and image, the fold flags and the order of the store
and container calls. The control arm runs between `stage1-unrouted` and
`stage1-leaves`, on the snapshot the unrouted pass read; the other three run
after `stage1-holders`, in the order below, since each changes what the
routed pass read. Each arm's cost in requests and bytes is listed under its
own step, as the run records it; a request the run does not count says so.

8. `stage1-control` (row 12): ravel-server recreated from `MB_CONTROL_IMAGE`
   with the unrouted flags in the control image's spelling
   (`stage1.server_flags_control`, stamped as `stage1.control_restart`);
   `docker image inspect` must report the digest (exit 70 naming the step
   when it does not). Both
   images' digests and source commits are stamped as `stage1.control_image`
   (`main` and `control`). Then the passes as in step 2 with `--pass-label
   folded-control` and the image appended to `--fold-state`, into
   `stage1-control/`, steady and cold.
   Cost: every record carries its `phases` (per phase `s3GetRequests` and
   `s3GetWireBytes` as the server counts them); the recreate and the image
   inspect touch no object store.
9. `stage1-control-restore`: ravel-server recreated from the main image with
   the unrouted flags (`stage1.control_restore`). Then
   `stage1-control-compare.json` (schema
   `metricsbench-stage1-control-compare/1`, stamped as
   `stage1.control_compare`): per entry, over its answered records in each
   pass, the median `latency_ms` and `latency_ms_spread` (the largest minus
   the smallest), the median GETs and wire bytes summed over phases and each
   phase's medians, and `latency_ratio` (unrouted over control);
   `statements_more_gets` and `statements_more_bytes` (entries whose
   unrouted median exceeds the control's), `statements_slower` (entries
   whose unrouted median latency exceeds the control's by more than 5% of
   the control's and by more than the larger spread of the two passes, row
   12's "outside the lane's noise"), `statements_unchecked` (no readable
   record in either pass, or a control median of 0 ms), each with its
   count, and `latency_ratio_median` and `latency_ratio_max` (cases zb,
   zb2).
   Cost: the compare file is the arm's request and byte figure, per
   statement and per phase, for both builds on one snapshot.
10. `stage1-extra-hour-ingest` (row 7): once the wall clock is past the hour
    after the routed snapshot's `watermark_hour` and the profile's next
    scrape-grid hour (`anchor_ms + duration_secs`) ends no more than 5
    minutes ahead, `metricsbench_ingest --no-in-process-row` writes that hour
    to Ravel alone, into `stage1-extra-hour/` (`stage1.extra_hour_ingest`:
    the anchor, steps, the time waited until and the ingest end hour).
    Cost: `stage1-extra-hour/ingest.json`, the ingest report's write and
    read-back figures for one hour.
11. `stage1-extra-hour-fold-on`: ravel-server stopped; the routed HEAD put
    back with `aws s3 cp` on `createbuckets` and read back; a read-back whose
    sha256 differs from the saved one ends the run with exit 70 (case zg).
    With the arm on, the run saves two HEADs with `aws s3 cp --recursive
    ... --exclude '*' --include '*/catalog/m/HEAD'`: the leafless one before
    `stage1-leaves` (`head-leafless`, the HEAD `stage1-fold` published, which
    no leaf build has touched) and the routed one after it
    (`head-routed`). Then `catalog fold --signal metrics --writers-stopped
    --key-index-leaves` with the label index on, from the routed HEAD, timed
    (`stage1.extra_hour_fold_on`), and the HEAD it published saved
    (`head-fold-on`).
    Cost: the fold report's LIST, GET and PUT counts and the key-index
    leaves and leaf bytes it wrote, stamped; each HEAD save is one listing of
    the `t/` prefix and one GET per HEAD, each restore one PUT and its
    read-back one listing and one GET per HEAD, none counted.
12. `stage1-extra-hour-fold-off`: the leafless HEAD put back and read back
    the same way, then `catalog fold --signal metrics --writers-stopped` with
    the leaf-off flag (case kl1), timed (`stage1.extra_hour_fold_off`). A
    fold-off report
    whose `key_index_switch_off_over_leaves` is not `false` ends the run with
    exit 70 and `stage1.extra_hour` stamped `refused:` (case zg2): that flag
    says the fold read a HEAD carrying leaf refs, so it re-encoded parts the
    leaf-on fold did not and the two wall times would not time the same
    work. A fold-off report whose `key_index_leaves_written` is not 0 ends
    the run the same way, `stage1.extra_hour` stamped `refused:` with the
    figure and the leaf-off flag (case kl5): the flag was passed and the
    fold built leaves anyway, so `wall_ratio_on_off` would compare leaf-on
    against leaf-on. Each fold's `put_requests` and `key_index_switch_off_over_leaves`
    are stamped with the rest of its report. The leaf-off fold runs second,
    on whatever the leaf-on fold left warm, so `wall_ratio_on_off` errs
    high, never low.
    Cost: the fold report's `list_requests`, `get_requests` and
    `put_requests`, stamped.
13. `stage1-extra-hour`: the leaf-on fold's HEAD put back and read back the
    same way, so the later steps read the snapshot the leaf-on fold
    published; the inspect and the listing into
    `stage1-extra-hour.inspect.txt` and `stage1-extra-hour.objects.jsonl`,
    then `stage1.extra_hour`: `head_sha256` (each fold's start HEAD and the
    one put back after both), `start_mismatches` (1 when the two folds'
    `previous_watermark_hour` differ; they start from different HEADs, the
    leafless one and the routed one, so only that figure is compared),
    `fold_off` and `fold_on` (each fold's
    `wall_ms`, `watermark_hour` and `put_requests`), `wall_ratio_on_off`,
    `tail_objects` and `tail_data_bytes` (the listed data objects above the
    routed `watermark_hour`), `leaf_bytes` (the leaf-on fold's
    `key_index_leaf_bytes_written`), `leaf_bytes_ratio` over
    `leaf_bytes_denominator` (the bytes of every listed data object whose
    ingest hour lies in some tail part's `range=lo..=hi`, each object
    once, since a tail part's leaves index every object in its range, not
    only the new hour's; `leaf_bytes_denominator_objects` counts them),
    `tail_parts` (the parts the leaf-on fold's HEAD carries that the routed
    HEAD it started from, `stage1-routed.inspect.txt`, does not, by key and
    blake3, so a part the fold re-encoded over older hours counts too;
    `repartitioned_parts` counts those whose range ends at or below
    `previous_watermark_hour`) and `uncovered_tail_parts` (tail parts with
    no `label_value` leaf or an uncovered entry), each with its basis
    (cases zc, zc2, zc3). Then
    ravel-server recreated with the routed flags
    (`stage1.extra_hour_restart`).
    Cost: the leaf bytes over the tail parts' data bytes is the arm's write
    figure; the listing is one `catalog list`.
14. `stage1-l1-compact` (row 6, issue #3818): once the last ingest hour is
    sealed (its end plus 6 minutes), ravel-server stopped and `ravel-cli
    maintain compact-tenant --tenant metricsbench --signal metrics --shards
    4 --max-flush-lifetime 0s --late-commit-fence off` (the bench's writers
    are stopped and it runs no erasure, so the late-commit fence, which
    refuses a flush lifetime override, is off), with `--max-l1-part-bytes N` appended when
    `MB_L1_MAX_PART_BYTES=N` is set (case mp1), into
    `stage1-l1-compact.txt`; `stage1.l1_compact` stamps the command, `wall_ms`, the bucket
    counters it prints (`compacted`, `already`, `not_sealed`, `held_reader_bound`,
    `failed` and the rest), and `parts_written` and `wall_time_ms`, each
    required exactly once. compact-tenant exits 0 on a bucket held for one
    series over a part's reader bound and counts it in
    `held_reader_bound`; a `held_reader_bound` above 0 fails the step with
    exit 70 after the stamp records it (case zd2), because the run then
    compacted fewer buckets than planned. An image whose compact-tenant
    prints no `held_reader_bound:` line fails the step too: the parser
    exits 3 naming the line and the run exits 70 (case zd3).
    Cost: compact-tenant reports hours and parts, not requests or bytes; the
    L1 bytes it wrote are `stage1.l1_objects.l1_bytes` (step 16).
15. `stage1-l1-fold`: `catalog fold --signal metrics --writers-stopped
    --key-index-leaves` with the label index on (`stage1.l1_fold`).
    Cost: the fold report's LIST, GET and PUT counts and leaf bytes,
    stamped.
16. `stage1-l1`: ravel-server recreated with the routed flags
    (`stage1.l1_restart`); the listing into `stage1-l1.objects.jsonl`,
    stamped as `stage1.l1_objects` (`l0_objects`, `l1_objects`,
    `l1_bytes`); the steady passes with `--pass-label folded-l1`, into
    `stage1-l1/`; and `stage1-l1-compare.json` (`stage1.l1_compare`): the
    routed and L1 hash sets per entry as in step 6, `entries_compared`,
    `entries_differing_count`, and for the L1 records
    `other_records_status_unexpected` (any status but `ok` or `incorrect`,
    so a refusal of any kind, #3818's included, fails its band at 0) and
    the label-index counts over the answered L1 records (case zd). `stage1.l1_not_measured` says row 6's memory, GET and
    byte figures against the unbatched call are not measured by this arm.
    Cost: every L1 record's `phases`, against the routed pass's.
17. `stage1-erasure-reference` (row 8): the corpus with
    `instance!="metricsbench-instance-0"` added to every selector, into
    `stage1-erasure-reference.corpus.json` (`stage1.erasure_corpus`), run
    with the routed flags into `stage1-erasure-reference/`. An entry every
    selector of which pins `instance="metricsbench-instance-0"` with `=` has
    no series the reference can return, so the rewritten corpus marks it
    `expected: {"intended_empty": true, "reason": ...}`, and the step's
    line and `stage1.erasure_corpus` list it under `intended_empty_ids` (on
    the cardinality corpus `mb_single_gauge_instant`,
    `mb_single_counter_rate` and `mb_single_gauge_delta`; cases zn and
    `erasure corpus pinned`, which also pin that `job="metricsbench-instance-0"`
    and `instance="metricsbench-instance-01"` are not marked). A selector
    that matches the subject label with `!=`, `=~` or `!~`, or an entry that
    pins it on some selectors only, cannot be rewritten to a defined answer:
    the op exits 3 naming each such entry, and with the erasure arm on the
    run checks this before anything starts and exits 65 with the same line
    (cases `erasure corpus refused` and zq);
    `stage1-erasure-subject.json` (`stage1.erasure_subject`) compares it with
    the routed pass, so the entries the subject changes are named; its bands
    want, on every entry both passes answered, the reference's records to
    prune as many segments by label index as the routed pass's
    (`label_index_prune_mismatch_count` 0; case ze fails it), and at least
    one entry the subject changes, so the comparison in step 19 reads a
    pending pass against a reference that routes as the routed pass does
    and can tell a leaked subject from a corpus the subject does not touch.
    The prune band holds only when `stage1.erasure_reference_snapshot` is
    `routed`: the step stamps `routed` when neither the extra-hour nor the
    l1 arm ran, and otherwise `changed:` and the arms that ran between the
    routed pass and this one, since they re-encode or compact the snapshot
    the reference reads (cases za, zn). The reference's own records pruned
    by label index are `other_records_pruned_by_label_index` in
    `stage1-erasure-subject.json`.
    Cost: every reference record's `phases`.
18. `stage1-erasure-submit`: `ravel-cli erase submit --signal metrics
    --matcher instance=metricsbench-instance-0` with a fresh request id
    (`stage1.erasure_submit`, with `submitted_unix_s`, the clock read once
    the submit returned).
    Cost: the erasure record's write, not counted.
19. `stage1-erasure-pending`: the corpus as written, routed, into
    `stage1-erasure-pending/`; `stage1-erasure-compare.json`
    (`stage1.erasure_compare`) compares it with the reference and counts
    the pending records with `segmentsPrunedByLabelIndex` above 0 and those
    with no whole figure for it (case ze); its bands also want no pending
    record with a status other than `ok` or `incorrect`, no entry without a
    result hash, since either would compare as equal while answering
    nothing, and no record without the prune figure, which the prune count
    would otherwise pass.
    Cost: every pending record's `phases`, against the reference's.
20. `stage1-erasure-rewrite`: right after the pending pass a one-off
    `ravel-server --mode maintain` container starts, as the invoking user
    (`--user` uid:gid, as the `stage1-holders` download does), with the
    flags `stage1.erasure_maintain` stamps under `command`
    (`--maintain-tenant metricsbench --maintain-interval-secs 10
    --disable-fold`, and `--maintain-key-file` a throwaway record key
    written with `mktemp`, so mode 0600, under `TMPDIR`, outside the output
    directory, mounted read-only and removed on every exit path), with
    `user` and `started_unix_s` (case za). The rewrite cannot complete
    before every ingest hour in the request's scope seals, at its end plus
    `max_flush_lifetime` (1 h, `DEFAULT_MAX_FLUSH_LIFETIME_NS` in
    crates/ravel-maintain/src/config.rs) plus the clock-skew allowance
    (5 min, `DEFAULT_CLOCK_SKEW_ALLOWANCE_NS`). An hour that starts within
    the allowance of the acknowledgement is in scope too
    (`bucket_in_scope_at_ack`, crates/ravel-maintain/src/erasure_rewrite.rs),
    so the run waits with `METRICSBENCH_SLEEP` until `((submit_s + 300) /
    3600 + 1) * 3600 + 3600 + 300`, up to 2 h 10 min after the submit, and
    stamps `stage1.erasure_seal_wait` (`submitted_unix_s`,
    `deadline_unix_s`, `sleep_s`, `waited_s`; cases zi, zi2). Then `erase
    status` is polled `METRICSBENCH_ERASURE_TRIES` times
    `METRICSBENCH_ERASURE_INTERVAL` seconds apart until it says
    `COMPLETED`, and the container is removed. The container is also
    checked once with `METRICSBENCH_SLEEP` 60 and `docker inspect` right
    after it starts, before the seal wait. A check, there or at a poll,
    that finds it no longer running before `COMPLETED` copies its log to
    `stage1-erasure-maintain.log` and ends the run with exit 70 at once, so
    a container dead at start does not cost the seal wait (case zm); not
    completed in time ends it with exit 70 too (case zh). No
    ravel-server flag turns compaction off: each maintain tick
    (services/ravel-server/src/maintain.rs, `run_tick`) runs retention,
    compaction, the GC sweep and the catalog-object sweeps over the tenant
    as well as the erasure rewrite. `stage1.erasure_rewrite` stamps the
    request id, state, deferral cause, `requested_unix_ns`,
    `completed_unix_ns` and the path. `erase status` prints no per-bucket
    dropped count for a completed request (the completion record's bucket
    drops are empty), so the rewrite is read from the catalog in step 22.
    Cost: the rewrite's requests are not counted; its log is
    `stage1-erasure-maintain.log`.
21. `stage1-erasure-fold`: ravel-server stopped, `catalog fold --signal
    metrics --writers-stopped --key-index-leaves` with the label index on
    (`stage1.erasure_fold`).
    Cost: the fold report's LIST, GET and PUT counts and leaf bytes,
    stamped.
22. `stage1-erasure`: the inspect into `stage1-erasure.inspect.txt` and the
    listing into `stage1-erasure.objects.jsonl`, then
    `stage1.erasure_leaves`, a diff of both against the inspect and the
    listing taken before the submit (`stage1-erasure-reference.inspect.txt`,
    `stage1-erasure-reference.objects.jsonl`). An erased hour is an
    `ingest_hour_bucket` holding a data-object key before that is not
    listed after: the rewrite writes each output under a new content-keyed
    L1 key in the same hour (`build_rewrite_part`, `keys::l1_part_key`)
    whose rewrite record supersedes its inputs (`erased_hours`, with each
    hour's keys before, gone and new; band at least 1). A completed
    windowless erasure rewrites every listed (shard, hour) bucket
    (services/ravel-server/src/maintain.rs:3614-3626),
    so a key listed both before and after is a bucket the rewrite missed:
    `keys_surviving_count` (band 0; case zo fails it, zj too) names up to
    20 of them in `keys_surviving`, beside `hours_before_count` and
    `objects_before`. A compaction the
    maintain container ran in the same window replaces keys the same way
    and also reads as an erased hour. An overlapping part is a part before
    whose `range=lo..=hi` holds an erased hour; a carried-over part is an
    overlapping part whose key and blake3 a part after still carries
    (`carried_over_parts`, band 0), and a stale leaf is a leaf key an
    overlapping part referenced that a part after still references
    (`stale_leaves`, band 0). Cases ze, zj, zk (two carried parts), zl (a
    part re-encoded over an hour outside the erased ones does not count),
    zo (a rewrite that left hour 490001's keys listed).
    `stage1.erasure_sweep` says the physical sweep was not checked: it waits
    out the protection horizon, which is longer than a run.
    Cost: one inspect and one listing, not counted.

ADR-3694 row 8 says a pending erasure's results equal the unrouted pass's.
The run checks three things: (a) no pending statement is pruned by the
label index (`erasure_pending_pruned_by_label_index` at 0); (b) the pending
results equal a routed reference that excludes the subject; routing is
skipped while an erasure is pending, so the pending pass is in effect
unrouted, and the pending erasure hides the subject's series at query time,
so the reference answers the same without them, and the reference's
prunes are held to the routed pass's only when it reads the routed pass's
snapshot; (c) after the rewrite and
the fold, at least one ingest hour's objects were replaced, no listed key
survived it, no part over a replaced hour is still in the catalog
unchanged, and none of those parts
left a leaf the new snapshot still references. The physical sweep of the erased objects is
not checked.

A run whose ingest verification failed, or whose steps 15 to 18 were
skipped, runs none of them and stamps each `skipped:` and why, arm keys
included when their arm is on (case z9).

**Record fields.** Every `ravel_cost` record (`diagnostics.json` of the query
step and of both Stage 1 passes) carries `entry`, `pass` (the timed pass
number, from 1), `rep`, `status`, `latency_ms`, and these copied from the
answer's `data.stats`, each `null` (never 0) when the answer has no such
member: `accounting`, `phases`, `segmentsFetched`, `segmentsPruned`,
`segmentsPrunedByDictionary`, `segmentsPrunedByLabelIndex`,
`labelIndexValues` (the label-value route's per-value passes, absent from
the answer when the route did not run), `estimate` and `io`. Then `pass_label` and `fold_state` as the run passed them, and
`result_hash`, `blake3:` and the hash of the answer's `resultType` and
`result` with the series sorted, so two answers with the same series hash
equal whatever order the engine listed them in, and every value hashed by
its bits (`null` for an answer that is not a successful envelope; the
encoding is in benchmarks/metrics/README.md, "Diagnostics sidecar"). For
example (values illustrative):

```json
{"entry": "mb_selective_job_rate_sum", "pass": 1, "rep": 2, "status": "ok",
 "latency_ms": 41.7, "accounting": {...}, "phases": {...},
 "segmentsFetched": 4, "segmentsPruned": 6, "segmentsPrunedByDictionary": 3,
 "segmentsPrunedByLabelIndex": 3, "estimate": null, "io": null,
 "pass_label": "folded-routed",
 "fold_state": "folded: watermark_hour=490001; parts=4; label_value leaf parts=4; ravel-server --disable-fold --fold-key-index-leaves",
 "result_hash": "blake3:..."}
```

Outside Stage 1, the query step's records carry `pass_label` `unfolded`
while ravel-server has published no fold gauge, else `background-folded`,
and `fold_state` names the gauge stamped as `ravel_catalog_fold`. When the
`/metrics` scrape before the query step fails, they carry `pass_label`
`unknown`, and `fold_state`, like the `ravel_catalog_fold` stamp, says
`unknown` with the scrape error (case z19).

`readback-folded.json` also records, per read-back query (`series` and each
`samples.N`), `readback.query_cost`: `stats`, the answers' `data.stats`,
one per window (empty for `series`, whose answer has none); `phases`, per
phase (`resolve`, `plan`, `probe`, `scan`, `keyIndex`) the sum over those
answers of `s3_get_requests`, `s3_get_wire_bytes` and `s3_list_requests`
as the server counts them (`resolve` is the catalog's share; `null` for
`series`, and when any answer lacks a phase list or a figure, never a
partial sum); and the receiver's process-wide counters across the query,
which count every request the process served in that interval:
`process_store_get_delta` (`ravel_store_calls_total{op="get"}`),
`process_fetch_miss_delta` (`ravel_cache_misses_total{cache="fetch"}`) and
`process_catalog_get_delta` (their difference), each `null` with
`process_error` saying why when a scrape failed, lacked the family, or a
counter went down across the query. `run.sh` passes Ravel's `/metrics` URL
to the folded read-back for this with or without `MB_STAGE1`.

`ingest.json` (each HTTP row's unfolded read-back) and
`readback-folded.json` also record `readback.query_stats`, the statements'
own cost (ADR-3694 decision 5), with or without a metrics URL, keyed like
`query_ms`. Each `samples.N` and `histogram_samples` read is
`{"stats": "per_call", "calls": [...]}`: one entry per `/api/v1/query`
call of its windowed count, in query order, never summed. Each entry
carries `window` (`end_ms` and `range_ms`, the `count_over_time` window
the call evaluated), `query_ms` (that call's wall time), then, copied from
the answer's `data.stats` as a `ravel_cost` record copies them, each `null`
(never 0) when the answer has no such member: `accounting`, `phases`
(Ravel's PromQL phases `resolve`, `plan`, `probe`, `scan` and `keyIndex`),
`segmentsFetched`, `segmentsPruned`, `segmentsPrunedByDictionary`,
`segmentsPrunedByLabelIndex`, `labelIndexValues`, `estimate`, `io`, and
`unfoldedSegmentsResolved`, copied out of `io`. The `series` and
`histogram_series` listings record `{"stats": "none", "reason":
"/api/v1/series answers carry no data.stats"}`. The `stale_marker`
instant query records none. For example (values illustrative):

```json
"samples.0": {"stats": "per_call", "calls": [
  {"window": {"end_ms": 1760086400000, "range_ms": 86400000}, "query_ms": 41,
   "accounting": {...}, "phases": [{"phase": "resolve", ...}, ...],
   "segmentsFetched": 4, "segmentsPruned": 6, "segmentsPrunedByDictionary": 3,
   "segmentsPrunedByLabelIndex": 0, "labelIndexValues": null,
   "estimate": null, "io": {...}, "unfoldedSegmentsResolved": 2}, ...]}
```

**holders.json.** How many data objects in each selective statement's fetch
window hold a series it asks for, counted without the router or the key
index. `segments_in_window` is every object whose event time range overlaps
the statement's fetch window, whatever metrics it holds; `named_in_window`
the ones among them holding a series of one of the statement's metric
names; `holders` the ones among those with a series matching a qualifying
selector in full. `holders` is the bound a series-level index would reach,
not the label-value router's: the router reads one key8 leaf per value
string of an object's LABEL_DICT, so it can only prune an object that lacks
the metric name or one of the selector's value strings, and an object
holding each value on a different series is kept. When every selector
names the same metric (`name_pruned`), Ravel's unrouted resolve prunes by
that name's postings and its resolved set is the `named_in_window` objects;
when the selectors name different metrics it does not prune by name and
the resolved set is the `segments_in_window` objects. The resolve then adds
the L0 object each `min_commit_token` names (the query lane passes one per
shard, the ingest report's ravel row's commit tokens) when it is not
already in the set, whatever its metrics and event time;
`token_only_fetched` counts those. `unrouted_fetched_expected` is the
resolved set plus `token_only_fetched` (null when a token names no listed
object), and the run checks it against the `segmentsFetched` the unrouted
pass reported (step 7). ADR-3694 row 3's holders-to-fetched ratio takes
that unrouted `segmentsFetched` as its denominator, not
`segments_in_window`. `value_holders`, the label-value router's bound, is
the resolved set's objects whose LABEL_DICT holds, for at least one
selector, its metric name and every value of its `label="value"` matchers;
`expected_routed_prunes` is the resolved set less `value_holders`
(`named_in_window - value_holders` for one selector), and the run checks it
against every routed record's `segmentsPrunedByLabelIndex` (step 7). The
token objects carry no part, so the router never prunes them. On `ci` every
object's LABEL_DICT holds every probed value, so `value_holders` equals the
resolved set and 0 prunes are expected. A statement with a selector that
has no `label="value"` matcher with a non-empty value is `route_bound`
false: the router probes only that selector's metric name and keeps every
object holding it, so the statement carries no `value_holders` and is left
out of every comparison with the routed pass. The method,
as `metricsbench_holders` writes it into the file and `stage1.holders.method`
stamps it:

> the data objects the folded snapshot names (L0 and L1, from the catalog's
> resolve) were downloaded and each one's full series catalog decoded with
> ravel-segment's public reader (open_from_full + decode_catalog_v5),
> without the router or key index; a statement qualifies when a selector has
> a label="value" matcher with a non-empty value; its fetch window is the
> union over its metric selectors of the evaluation instant (instant) or the
> grid from start to the last grid point (range), moved back by the
> selector's offset or pinned by its @, padded back by the selector's range
> (5m lookback for a vector selector, the matrix range, plus enclosing
> subquery ranges), as Ravel's engine resolves it; segments_in_window counts
> the objects whose event time range overlaps that window (inclusive)
> whatever metrics they hold, named_in_window the ones among them with a
> series of one of the statement's metric names, and holders the ones among
> them with a series matching a qualifying selector in full (metric name and
> every matcher), the bound of a series-level index, not of the label-value
> router; the resolved set is named_in_window's objects when every selector
> names the same metric (Ravel's resolve then prunes by that name's
> postings) and segments_in_window's otherwise; token_only_fetched counts
> the L0 objects the query lane's min_commit_token values name (matched to
> listed keys by shard, writer, epoch and seq) outside the resolved set,
> which the resolve adds whatever their metrics and event time;
> unrouted_fetched_expected is the resolved set plus token_only_fetched,
> null when a token names no listed object; value_holders, the label-value
> router's bound, counts the resolved set's objects whose LABEL_DICT strings
> (read with label_dict_strings, compared as text) hold, for at least one
> selector, its metric name and every value of its label="value" matchers,
> and expected_routed_prunes is the resolved set's size minus value_holders
> (named_in_window - value_holders for one selector), both null unless
> route_bound; series_holders, the series route's bound (ADR-4146), counts
> the resolved set's objects holding a series whose stored labels carry, for
> at least one selector, its metric name and every label="value" pair, and
> expected_series_prunes is the resolved set's size minus series_holders,
> both null unless route_bound; route_bound is false when a selector has no
> qualifying matcher, since the router then probes only that selector's
> metric name

The file holds `method`, `profile`, `objects_l0`, `objects_l1`,
`series_total`, `min_commit_tokens` (how many tokens the ingest report's
ravel row carries), `token_objects` (the listed keys they name),
`tokens_unmatched` (the tokens naming no listed object), `statements` (per
qualifying entry: `id`, `promql`, `eval`, `selectors`,
`positive_equalities`, `metrics`, `name_pruned`, `fetch_window` with
`start_ns` and `end_ns`, `segments_in_window`, `named_in_window`,
`token_only_fetched`, `unrouted_fetched_expected`, `holders`,
`value_holders`, `expected_routed_prunes`, `series_holders`,
`expected_series_prunes`, `route_bound` and `route_bound_reason`) and
`skipped` (`id` and `reason` for each entry that
does not qualify).

**Checking a run.** `stage1-check.sh BANDS OUT-DIR` checks a run's figures
against a band file and is the pass/fail for a Stage 1 run.
`stage1-bands.ci.json` is the `ci` profile's, and
`stage1-bands.cardinality.json` is the `cardinality` profile's, the bands
pre-registered for issue #3868's measured run (ADR-3694's Stage 1 rows; the
rows it cannot check are read by hand at the readout):

```json
{"schema": "metricsbench-stage1-bands/1", "profile": "ci",
 "figures": [{"name": "leaves_parts_rebuilt", "file": "stamps.json",
              "path": "stage1.leaves.parts_rebuilt", "min": 1, "max": null,
              "basis": "predicted: ..."}, ...]}
```

`file` is relative to OUT-DIR; `path` is dot-separated keys, and a segment
`key[field=value]` selects the one element of the list under `key` whose
`field` equals `value` (`statements[id=mb_selective_job_rate_sum].holders`).
`min` and `max` are finite numbers or `null` for no bound, at least one set;
`basis` is required. The band file's `profile` must be the run's. A figure
may carry `"when": {"file": F, "path": P, "equals": V}` with V a JSON
scalar: it is checked only when the value at P in F is V (a Stage 1 arm's
switch), else printed as `n/a NAME: P is VALUE, not V (FILE PATH)` and not
counted as a failure; the condition's own value must be present exactly
once, and a `when` that is not exactly those three keys, or whose `equals`
is not a scalar, is refused with 65 (the `when` cases). Each
figure must be present exactly once and inside its band: a missing file,
key or element is `missing`; a key twice in its object, a selector matching
two elements, or a figure the band file names twice is `duplicated`; a value
that is not a finite number (a bool, a string, `null`, NaN or an infinity)
or lies outside the band is `out of band`. Exit 0 prints `ok NAME = VALUE
in [MIN, MAX] (FILE PATH)` per figure; exit 1 prints each failing figure on
stderr and the count; 64 is bad usage; 65 a band file that cannot be used
(a bound that is not a finite number among them) or is for another profile
(run.test.sh, the `stage1-check` cases). The `ci` bands require at least
one part rebuilt with a `label_value` leaf and no deferred, over-cap or
erasure-gated part and no uncovered entry; no `label_value` leaf part in
the unrouted snapshot and at least one in the routed one; at least one
compared entry, every compared entry's hashes equal and none missing; per
ADR-3694 row 9, no entry whose status set differs between the passes and,
in each pass, no record with a status other than `ok` or `incorrect` and no
`ok` or `incorrect` record without a hash (an entry `incorrect` in both
passes, a 1-ULP oracle miss, passes these); in each pass no record without
a `segmentsPrunedByLabelIndex` figure; no unrouted record with
`segmentsPrunedByLabelIndex` above 0; in each pass a cold record count
present, with 0 records and none short on `ci`, where no cold entry
applies; no listed object above the watermark, no statement whose unrouted
`segmentsFetched` differs from its `unrouted_fetched_expected` and no
unchecked statement; no route-bound statement whose routed
`segmentsPrunedByLabelIndex` differs from its `expected_routed_prunes` and
none unchecked; no routed record of a route-bound statement with a
non-empty resolved set whose `keyIndex` phase read no leaf; at least one
routed record with `labelIndexValues`, none unreadable, no statement whose
summed leaf GETs exceed (1 + n) x its covering parts and no pass leaving a
part beyond the router's ceiling (case z30 fails the last three); and at
least one holder for `mb_selective_job_rate_sum`, which is route-bound. The
26 arm figures carry a `when` and read `n/a` with their arm off (all on
`stage1.arms.ARM` but one, below): for the control arm no statement with more unrouted GETs or wire
bytes than the control, none unchecked, and none slower (`statements_slower`,
ADR-3694 row 12); for the extra hour at least one new data object and one
tail part, no start mismatch, leaf bytes within 1% of the tail parts' data
bytes, no uncovered part and a leaf-on over leaf-off wall ratio at most 10
(a `ci` sanity bound, not row 7's 1.10 target); for L1 at least one L1
object and one compared entry, no differing entry and no unexpected status;
for the erasure no entry whose reference records prune a different number
of segments by label index than the routed pass's (only when
`stage1.erasure_reference_snapshot` is `routed`), at least one entry the
subject changes, no pending label-index prune and no pending record without
the prune figure, no pending record with an unexpected status, no pending
entry without a hash or differing from the reference, at least one compared
entry, at least one erased hour, no key listed both before the erasure and
after it (`erasure_keys_surviving`), no part carried over an erased hour and
no stale leaf (the `stage1-check` arm cases fail figures
of each arm). The L1 band assumes the extra hour lies after every query
window, so compaction cannot change an answer. The `ci`
bands ask for no routed prune: on `ci` every object's LABEL_DICT holds every
probed value, so the router can prune none (run 42495422937 pruned none and
read the leaf, 10 and 4 cache hits on two statements). The erasure arm's
`erasure_reference_prune_mismatch` band asks the reference pass to prune as
the routed pass does, so on `ci` it compares their zeros; it fails only
where the two passes route differently. Its `when` is
`stage1.erasure_reference_snapshot` equal to `routed`: with the extra-hour
or l1 arm on, the reference pass reads a snapshot those arms re-encoded or
compacted after the routed pass, so its prunes may differ on a correct
engine and the band reads `n/a` (case za's check; zn checks it, ze fails
it). The reference pass's own label-index prunes are in
`stage1-erasure-subject.json` as `other_records_pruned_by_label_index`, and
the `ci` band file sets no floor on them, since on `ci` the router can prune
nothing; a profile band file whose corpus prunes can require one. Every basis is a
prediction until a `stage1=true` dispatch measures it.

The `cardinality` file carries ADR-3694's restated row 3 (the amendment's
"Row 3, restated to value holders" and "The leaf GET bound per value";
measured 2026-11-10, comment 6790288400; owner decision comment
6790537615). Value holders are stamped per run, not held to a count; the
row's target is read against each run's own stamp. Bytes are decimal,
KB = 1,000 bytes, and wire bytes are as transferred, with retries and range
reads as the server counts them in `s3GetWireBytes`. Each row has a
`stage1-check` case (run.test.sh, the row 3 cases):

| figure | file and path | band | basis |
|---|---|---|---|
| `holders_single_counter_rate_value_holders` | holders.json `statements[id=mb_single_counter_rate].value_holders` | [1, null] | stamped per run; T8 stamped 1,597 and its rerun 1,596; fails only when absent or below 1 |
| `holders_single_counter_rate_value_holders_beyond_resolved` | stamps.json `stage1.holders.statements[id=mb_single_counter_rate].value_holders_beyond_resolved` | [null, 0] | the upper bound on the value holders: a value holder is an object of the resolved set; a band's bounds are fixed numbers, so it is checked as this difference |
| `holders_single_counter_rate_opened_minus_expected` | stamps.json `stage1.holders.statements[id=mb_single_counter_rate].routed_opened_minus_expected` | [0, 0] | objects opened = value holders plus `token_only_fetched`; T8 opened 1,601 = 1,597 + 4 |
| `holders_single_counter_rate_probe_wire_bytes_per_opened_object` | stamps.json `stage1.holders.statements[id=mb_single_counter_rate].routed_probe_wire_bytes_per_opened_object` | [0, 434000] | target 394 KB, the T8 figure (631.5 MB probe wire over 1,601 objects opened); the 434 KB miss line, 10 % above, is predicted |
| `route_values_leaf_gets_over_bound` | stage1-compare.json `statements_leaf_gets_over_bound_count` | [0, 0] | leaf GETs at most (1 + n) x covering parts, which assumes the query read cache and one slice per part; T8 read 3 against bounds of 6 and 10 |

The prune count itself (`segmentsPrunedByLabelIndex` = the resolved set
minus value holders) is `holders_routed_prune_mismatches`, [0, 0].

**Series route (`MB_SERIES_INDEX=1`).** ADR-4146 step M1 measures the
metrics series index on the same lane. `MB_SERIES_INDEX=1` puts it on
wherever Stage 1 puts the label index on; `0` or unset leaves the run as
above: no series flag, step or stamp, and the holders stamp and
`stage1-compare.json` equal to a run without the variable (case si8). Any
other value exits 64 (case si6), as does `MB_SERIES_INDEX=1` without
`MB_STAGE1=1` (case si5). Step `stage1-flags` reads the help texts it saves:
`ravel-server --help` must list `--fold-metrics-series-index` and `ravel-cli
catalog fold --help` must list `--metrics-series-index` as options, and the
routed server flags and the leaf-on fold flags must put the label index on.
The series index is built and read only alongside the label index, and
ravel-server accepts its switch without it and does nothing with it, so the
run refuses that case rather than measure a no-op (a guard: Stage 1's routed
and leaf-on flag sets put the label index on as built). Each refusal ends
the run with exit 70 at `stage1-flags` before anything is up, with
`stage1.series_index` stamped `refused:`; a missing flag's refusal names the
help file (the `si-help` cases). Then the routed server flags carry
`--fold-metrics-series-index` (and so do the Ravel-only shape's up flags,
taken from them: case si7), and every `catalog fold` run with the label
index on carries `--metrics-series-index`: `stage1-leaves` and the
extra-hour, l1 and erasure arms' leaf-on folds. The unrouted passes and the
leaf-off folds carry neither (cases si1 and si2), and the control arm's
server flags are left as they are.
`stage1.series_index` stamps the switch, both flags and their help files.

After `stage1-leaves`, step `stage1-leaves-series` stamps the rebuild
report's `series_index_parts_over_cap` (metrics parts given none of the
series fields) and the `field_pairs` of `series_label`, `series_class` and
`class_objects` (null for a field no part built) as
`stage1.leaves.series_index`; a report lacking them fails the step with
exit 70 before the routed pass (case si10). The series fields' leaf bytes are not reported apart from
`leaf_bytes_written`, so ADR-4146 row A6's byte figure is read by hand.

`stage1-holders` then sorts each answered routed record of a route-bound
statement by its `seriesIndex`: `answered` when the series route answered
every (plan, part) pair (`planPartsAnswered` above 0, no decline),
`declined` when it answered none and declined some, `none` when it routed no
plan, `mixed` when both, `absent` when the record has no `seriesIndex`. An
answered record carries its prunes under `segmentsPrunedBySeriesIndex`
alone, and the run checks that figure against the statement's
`expected_series_prunes` (the resolved set less `series_holders`) exactly.
The routed prune check above reads the statement's other records and skips
the statement when it has none. `stage1.holders` gains `series_index`,
`series_prune_check` (the rule as a sentence),
`series_prune_mismatches` (each naming the statement, its
`expected_series_prunes`, `series_holders` and the routed figures: case
si3), `series_prune_unchecked` (a mixed or malformed record, or no whole
figure to compare: case si4), the two counts, `series_prune_records_checked`
and `series_route_records` (route-bound statements' answered routed records
per route). Each
statement's row gains `series_holders`, `expected_series_prunes`,
`routed_pruned_by_series_index`, `series_opened_minus_expected` (over its
series-answered records, `segmentsFetched` minus `series_holders` plus
`token_only_fetched` of largest magnitude) and `series_index_records`, per
routed record its pass, rep, route, `segmentsFetched`, both prune counters,
`seriesIndex` and `seriesIndexPasses`.

`stage1-bands.series.cardinality.json`, predicted, carries ADR-4146 rows A1
and A6 as figures the run stamps: no series prune mismatch and none
unchecked, at least one record checked, `series_holders` for
`mb_single_counter_rate` in [139, 143] (141 measured), its
`series_opened_minus_expected` 0 (145 opened = 141 + 4), no part over the
series cap and each series field built (the `stage1-check` series cases:
every figure in band on A1's figures, the mismatch out of band on si3's run,
missing on si8's). Check it as a second `stage1-check.sh` run beside
`stage1-bands.cardinality.json`. On a series run that file's
`holders_single_counter_rate_opened_minus_expected`, which reads the
label-value route's bound, is predicted to miss, since the series route
opens fewer objects. `aws/launch.sh` does not pass `MB_SERIES_INDEX` to the
box yet.

The nightly workflow's manual dispatch takes a `stage1` input (default
false) that sets `MB_STAGE1=1` and then runs `stage1-check.sh` with the `ci`
bands. On an AWS box, `aws/launch.sh` passes `MB_STAGE1` to both of the
box's `run.sh` invocations and `MB_STAGE1_BANDS` as the measured run's band
file (required for any profile but `ci`, which defaults to the `ci` bands;
launch refuses a missing one with 64, and `box-run.sh` refuses it with exit
21 before anything is built). The box checks the ci smoke against the `ci`
bands and the measured run against its band file, uploads each check's
output as `stage1-check.txt` beside its run, and ends with exit 22 when the
smoke's check fails and 23 when the measured run exited 0 and its check
failed (run.test.sh, the `box-run` cases). `MB_STAGE1_ARMS`,
`MB_CONTROL_IMAGE` and `MB_CONTROL_SOURCE_COMMIT` at launch reach the
measured run alone (the arms wait for hours to pass or seal, which the ci
smoke has no use for), launch refuses them without `MB_STAGE1=1` and an
undigested control image with 64, and the box pulls the control image
beside the main one. The nightly workflow sets none of them: the arms run
on an AWS box only.

Two more launch variables reach the measured run alone, and the ci smoke
stays a full four-engine run (run.test.sh, the `box-run` and `launch`
cases):

- `MB_L1_MAX_PART_BYTES=N` is passed as `MB_L1_MAX_PART_BYTES`. Launch
  refuses with 64 a value that is not a positive integer, and the variable
  without `l1` in `MB_STAGE1_ARMS`.
- `MB_RAVEL_ONLY=1` runs the measured profile with `--ravel-only` (below)
  in place of `--rss-band`. Launch refuses it with 64 without
  `MB_STAGE1=1 MB_STAGE1_ARMS=l1`, on a profile other than `history` and
  `ci`, with `MB_CONTROL_IMAGE`, with `MB_RSS_BAND`, and without
  `MB_OBJECTS_BAND` or `MB_STAGE1_BANDS`, which it needs even on `ci`: the
  shipped ci band file is for a four-engine run. With a real-s3-prefix it
  launches (launch case `ro-real-s3`), and the measured run uses
  `<prefix>-ravel` alone (the box's bucket summary lists that bucket alone,
  case `box-run ro`). `MB_STAGE1=1` on `history` needs it. `0` or unset
  changes nothing.

The #3941 series-listing measurement launches on the real-S3 lane, so the
listing pays real S3 GET latency, with `MB_STAGE1_BANDS` naming
`deploy/metricsbench/stage1-bands.ravel-only.history.json`, the band file
pre-registered for it (issue #3941): the L0 data object count, both
listing times, the L1 part count and the L1 read-back's GET delta, each
with its basis. Create the measured run's
Ravel bucket and the ci smoke's four buckets first (`make-buckets.sh
--ravel-only` makes `<prefix>-ravel` alone):

```sh
deploy/metricsbench/aws/make-buckets.sh --ravel-only <prefix>
deploy/metricsbench/aws/make-buckets.sh <prefix>-ci
MB_PROFILE=history MB_STAGE1=1 MB_STAGE1_ARMS=l1 MB_RAVEL_ONLY=1 \
  MB_STAGE1_BANDS=deploy/metricsbench/stage1-bands.ravel-only.history.json \
  MB_OBJECTS_BAND=<MIN:MAX> \
  deploy/metricsbench/aws/launch.sh <harness-commit> <ravel-image@sha256:...> <ravel-source-commit> <anchor-ms> <label> <prefix>
```

Timings on `cardinality`: one warm
Stage 1 pass over the corpus takes about 3.4 h; a full Stage 1 with every
arm on takes about 32 h, most of it the erasure arm's seal wait and rewrite;
a rerun with `MB_STAGE1_ARMS=erasure` alone takes 22 to 24 h. Size
`MB_CAP_MIN` from these (docs/internal/metricsbench-aws-runbook.md).

### The Ravel-only shape

`--ravel-only` times Ravel's read-back series listing on the L0 catalog and
again on the L1 catalog in one run, for the #3941 series-listing
measurement (issue #4392). It starts Ravel alone, so it measures no
comparator and produces no comparable figure. It needs
`MB_STAGE1=1 MB_STAGE1_ARMS=l1`; without them it exits 64 (case ro2). It
exits 65 before anything starts in these cases (case ro2):

- with any profile but `history` and `ci`;
- with a flag for a step it does not run:
  `--diagnostic-prometheus-max-samples`, `--passes`, `--reps`,
  `--rss-band`, `--folded-catalog-get-max-fraction` or
  `--folded-catalog-get-floor`. A folded-catalog flag is refused even when
  its value is the default;
- with `MB_CONTROL_IMAGE`.

`--bin-dir` needs only `metricsbench_ingest`. `MB_L1_MAX_PART_BYTES` applies
as in the l1 arm.

It runs on either lane. With `--real-s3-bucket-prefix PREFIX
--real-s3-region REGION` (issue #4481) Ravel's store moves onto
`<PREFIX>-ravel` as on the real-S3 lane below, so the read-backs pay real S3
GET latency (case ro7):

- `real-s3.yml` is layered as for a full real-S3 run, and `fetch-s3s-fs`
  does not run. `run.sh` exports `METRICSBENCH_S3_BUCKET_SUFFIXES=ravel`,
  so `createbuckets` checks `<PREFIX>-ravel` alone. No Mimir container
  starts and no Mimir bucket is checked or touched, so only
  `<PREFIX>-ravel` needs to exist.
- `objects-l0` and `objects-l1` list `<PREFIX>-ravel` on the regional AWS
  endpoint, and the catalog list and inspect go through `ravel-qualify`
  under `real-s3.yml`.
- `store_kind` is `s3`, and `object_store` lists `<PREFIX>-ravel` alone.
- `comparability` stays `non-comparable` with `Ravel-only diagnostic`.

`ravel_only.store` records the lane on both lanes: `lane` (`real-s3` or
`portable`), `bucket` (`<PREFIX>-ravel` or `ravel-metricsbench`), `region`
(the `--real-s3-region`, or null on s3s-fs) and `endpoint`. Each
`ravel_only.STATE.readback` also names the `bucket` the server read, so
each GET delta names the store it counts (cases ro1, ro7).

Steps, in order, stopping at the first failure (case ro1):

1. `fetch-s3s-fs`, `fold-flags` and `stage1-flags`, as in a Stage 1 run.
   `fold-flags` records no step of its own in `steps_completed`.
   `fetch-s3s-fs` does not run on the real-S3 lane (case ro7).
2. `up`: `docker compose ... up -d ravel-server`. This starts ravel-server
   and what it depends on (s3s, `createbuckets` and `ravel-qualify`; on the
   real-S3 lane no s3s). It
   starts no comparator. Unlike a Stage 1 run, ravel-server starts with the
   metrics label index on (`--fold-key-index-leaves` plus the label index's
   on flag, stamped as `stage1.server_flags_up`), so the background fold
   builds the same index as every later fold (case ro1).
3. `qualify`, `image` and `ready`, as in a full run. `ready` checks Ravel's
   `/api/v1/status/buildinfo` alone.
4. `ingest`: `metricsbench_ingest` with the Ravel row alone, passing
   `--ravel-endpoint` and `--no-in-process-row` and no other row's
   endpoint, into `ingest.json`. A Ravel read-back whose series listing
   answered 422 is stamped `refused (budget)` in `ravel_only.ingest_readback` and the run
   goes on (case ro4). One whose series listing answered 504 with the
   server's query-deadline message is stamped `deadline` there and the run
   goes on too (case ro4b); on `history` this read-back reads the unfolded
   catalog under the same 120 s deadline. Either stamp carries `error` and
   `series_query_ms`, graded as for the read-back verdict below. Any other
   failed or extra row fails the step, a 504 without that message included
   (case ro4c), and so does a 422 from any query other than the series
   listing (case ro11).
5. `stage1-l0-fold`: ravel-server stopped (the writers), then a wait
   through `METRICSBENCH_SLEEP` until the last ingest hour seals (its end
   plus the 5 minute clock-skew allowance and a minute, the same wait
   `stage1-l1-compact` takes), then the fold `stage1-l1-fold` runs:
   `ravel-cli catalog fold --signal metrics --writers-stopped
   --key-index-leaves` with the label index on, into `stage1-l0-fold.json`,
   stamped as `stage1.l0_fold` (case ro1).
6. `stage1-l0`: ravel-server recreated with the flags `stage1-l1` uses
   (`--disable-fold`, the label index on; `stage1.l0_restart`), then
   `ravel-cli catalog inspect` into `stage1-l0.inspect.txt`
   (`stage1.l0_catalog`) and the catalog state stamped as
   `ravel_only.l0.catalog`. A snapshot whose watermark hour is before the
   hour the ingest ended, or that holds no part or entry, refuses the
   read-back with exit 70: `ravel_only.l0.catalog.uncovered` and
   `ravel_only.l0.readback` name what is missing (case ro6).
7. `objects-l0`: `ravel-cli catalog list` into
   `ravel-only-l0.objects.jsonl`, and its L0 and L1 data object counts are
   stamped as `ravel_only.l0.catalog_objects`. The bucket is then counted
   by kind, as in the `objects` step, into `ravel-objects-l0.json`
   (`ravel_only.l0.objects`). `--ravel-objects-band` applies here only, and
   bounds the `data` (L0) count.
8. `readback-l0`: Ravel's `/metrics` scraped into
   `ravel-metrics-before-readback-l0.txt`, then `metricsbench_ingest
   --readback-only --readback-system ravel` into `readback-l0.json`, then
   `/metrics` scraped again into `ravel-metrics-after-readback-l0.txt`. This
   reads the L0 catalog `stage1-l0-fold` published, with no fold running.
9. `stage1-l1-compact`, `stage1-l1-fold` and `stage1-l1`: Stage 1 steps 14
   to 16, with these differences in `stage1-l1`:
   - it reads the snapshot state into `stage1.l1_catalog` and stamps
     `ravel_only.l1.catalog`, refusing the read-back as `stage1-l0` does;
   - it runs no pass;
   - `stage1.l1` and `stage1.l1_compare` say why they were skipped.
   `ravel_only.differences` is then stamped (see below).
10. `objects-l1`: as `objects-l0`, after the compaction. The L1 parts
    compaction wrote (`t/<tenant>/m/l1/*.rseg`) are counted under `l1`, so
    `data` still counts the L0 objects left in the bucket (case ro1).
11. `readback-l1`: as `readback-l0`, on the L1 catalog, with `-l1` in each
    file name.

For each catalog state (`l0` and `l1`), `stamps.json` holds these keys under
`ravel_only.STATE` (case ro1):

- `catalog`: the snapshot the read-back reads, stamped once before it:
  `watermark_hour`, `parts`, `entry_count` (summed over the parts),
  `key_index_leaf_refs`, `label_value_leaf_parts` and `label_value_leaf_refs`
  from the inspect; `fold_watermark_hour` and `fold_key_index_leaves_written`
  from the fold that built it (`fold` names its stamp); `server`, the
  recreate before the read-back; `ingest_end_hour`, `covers_ingest` and
  `uncovered` (null when it covers).
- `objects`: the object counts by kind: `data` (L0), `l1`, `commit`,
  `qualify`, `other` and `total`.
- `catalog_objects`: the catalog's L0 and L1 data object counts.
- `postings_built`: the `postings_built` of the fold report that built the
  snapshot (`stage1-STATE-fold.json`), or null when that report is missing
  or unreadable or its `postings_built` is absent or not a boolean.
- `readback`: what the read-back produced:
  - `verdict`;
  - `series_query_ms`;
  - `series_store_get_calls` and `series_store_get_bytes`: the read-back's
    `query_cost.series` (`process_store_get_delta` and
    `process_store_get_bytes_delta`), the change in ravel-server's
    process-wide `ravel_store_calls_total` and `ravel_store_bytes_total`
    with `op="get"` between the scrapes taken right before and right after
    the series listing. Process-wide, so a background GET in that window
    counts too. The bytes are object bytes returned by successful GETs, a
    ranged read counted as its range: not HTTP wire bytes, not decompressed
    bytes. Null when the read-back carries none, which is a miss when
    `series_figures_from` is `readback` or `readback_partial` (case ro11);
  - `series_figures_from`: where the listing's figures came from:
    `readback`, `readback_partial` (a later query failed after the listing
    answered, case ro9), `readback_error` (the time the error names) or
    null;
  - `store_get_calls` and `store_get_bytes`, from
    `ravel_store_calls_total` and `ravel_store_bytes_total` with
    `op="get"`, each with `before`, `after` and `delta`, over the whole
    read-back;
  - `error`;
  - `missing`.
- `verdict` and `series_query_ms`, repeated from `readback`.

The verdict is one of these:

- `matched`;
- `mismatch`, which fails the step (case ro5);
- `error`, which fails the step. When the series listing answered and a
  later query failed, the verdict is `error` whatever status that query
  answered, a 422 included, and the listing's time and GETs are still
  stamped from `readback_partial` (cases ro9 and ro9b).
- `refused (budget)`, when the error names the series query
  (`query series failed`) and it answered 422. A 422 from any other query
  is `error` (case ro11). The run goes on,
  and `series_query_ms` is the elapsed time that the error names (case
  ro4).
- `deadline`, when the series listing answered 504 with the server's
  query-deadline message (`query exceeded its deadline of 120s`). The run
  goes on, `error` records the message, and `series_query_ms` is the
  elapsed time that the error names, or the deadline it names when it
  names no elapsed time (cases ro8 and ro8b). A 504 without that message,
  or that message under another status, is `error` (cases ro8c and ro8d).
  On `history` the client's read-back timeout is 300 s and the server's
  query deadline 120 s (`--gc-max-query-duration` in `ravel.yml`), so a
  listing that runs long ends here rather than at the client.

A figure that was expected and not produced is a miss. A miss fails its
step with exit 70 and the message names the missing key, for example no
listing time on the L1 catalog (case ro3) or no GET byte counter in the
scrape (case ro3b).

#### What the L1-minus-L0 figures measure

The two read-backs are meant to differ in catalog level alone: the same
tenant, binary and box, each snapshot built by the same writers-stopped fold
with the label index on, each read with ravel-server freshly recreated with
the same flags and no fold running. `ravel_only.differences` checks the
conditions that could still differ, each with the `l0` and `l1` value and a
`verdict` of `same` or `differs` (case ro1):

- `label_index`: how many snapshot parts carry a `label_value` leaf. `same`
  only when every part does in both states. The series route prunes objects
  by that index, so a part without it changes the listing's cost apart from
  the object count.
- `server`: the recreate before each read-back (`stage1.l0_restart`,
  `stage1.l1_restart`), whose flags carry `--disable-fold`.
- `covers_ingest`: both snapshots reach the hour the ingest ended.
- `postings_built`: each state's `postings_built`. `same` only when both are
  true or both false; a fold report that is missing or unreadable (null)
  differs (case ro10).

`fold` restates that both folds are the same command, and `catalog_level`
names the variable measured. `differs` lists the conditions marked
`differs`, and `attributable_to_compaction` is true only when it is empty.
When it is true, the L1-minus-L0 deltas of `series_query_ms`,
`readback.series_store_get_calls`, `readback.series_store_get_bytes`,
`readback.store_get_calls.delta` and `readback.store_get_bytes.delta` are
attributable to the compaction: the GET counters are process-wide, and no
background fold runs in either read-back to add its own GETs. When it is
false, the run says which condition differs on stderr and the deltas are not
attributable to compaction alone. The object counts (`catalog_objects`,
`objects`) describe each state and are not timed figures.

These steps do not run: the sampler, `mimir-readiness`, `objects`, `query`,
`capture`, `provenance`, `validate`, `memory`, the object-spans step and the
folded steps. So the shape writes no `report.json`, `memory.jsonl` or
`memory-summary.json`, and runs no capture (case ro1). These stamps say
skipped or not applicable, with the reason (case ro1): `query`,
`query_scrapes`, `mimir_readiness`, `ravel_objects`, `object_spans` and
`readback_folded`.

`ravel_only.enabled` is true. `comparability` is `non-comparable`, and
`comparability_reason` is `Ravel-only diagnostic` (case ro1).

### Resuming the Ravel-only shape from a kept bucket

`--resume-l1-from DIR --resume-source-run RUN_ID` (issue #4748) starts the
Ravel-only shape at `stage1-l1-compact` on the real-S3 bucket an earlier
Ravel-only run left behind, for a source run that ingested and folded the L0
catalog and then stopped, failed or was killed before `stage1-l1-fold`. It
skips the ingest and the L0 fold, which on `history` cost most of a run, and
reads the inherited L0 state instead of rebuilding it. `DIR` holds four files
from the source run's out-dir: `stamps.json`, `ingest.json`,
`stage1-l0-fold.json` and `stage1-l0.inspect.txt`. `RUN_ID` is the source
run's id.

The two flags go together and need `--ravel-only`, and `RUN_ID` is `mb-`
followed by letters, digits, dots and hyphens; otherwise the run exits 64
(cases re-u1 to re-u4). It exits 65 before anything starts, naming the check
that failed (`check NAME failed: ...`; the checks on `DIR`'s files print
`refused: --resume-l1-from DIR: check NAME failed: ...`), in these cases:

- `real-s3`: without `--real-s3-bucket-prefix` and `--real-s3-region` (case
  re-r1);
- `objects-band`: without `--ravel-objects-band` (case re-r2);
- `source-files`: `DIR` lacks one of the four files (cases re-r-stamps.json,
  re-r-ingest.json, re-r-stage1-l0-fold.json, re-r-stage1-l0.inspect.txt);
- `source-profile`: the source's `profile` is not this `--profile` (case
  re-r3);
- `source-ravel-only`: the source's `ravel_only.enabled` is not true (case
  re-r4);
- `source-store`: the source's `ravel_only.store` is not lane `real-s3` on
  bucket `<PREFIX>-ravel` (cases re-r5, re-r6);
- `source-steps`: the source's `steps_completed` lacks `stage1-l0` or holds
  `stage1-l1-fold` (cases re-r7, re-r8);
- `source-ingest-end-hour`: the source's
  `ravel_only.l0.catalog.ingest_end_hour` is not a whole number (case re-r9);
- `ingest-rows`: `ingest.json` is not the `ravel` row alone (case re-r10);
- `ingest-commit-tokens`: that row's `commit_tokens_by_shard` is empty or
  holds an empty token (case re-r11);
- `ingest-anchor`: `ingest.json`'s `profile.run.anchor_ms` is not the source
  stamps' `anchor_ms` (case re-r12);
- `anchor`: `--anchor-ms` is given and differs from the source's anchor (case
  re-r13). The same anchor runs (case re-r14). Without `--anchor-ms` the
  anchor is the source's, and `anchor_source` says
  `resumed: the anchor of RUN_ID's stamps.json`.

The steps, in order (case re1): `stage1-flags`, `qualify`, `objects-resume`,
`resume-verify`, `up`, `image`, `ready`, `stage1-l1-compact`,
`stage1-l1-fold`, `stage1-l1`, `objects-l1` and `readback-l1`. `qualify`
runs `ravel-qualify`'s default command; `createbuckets` never runs, since it
refuses a bucket that holds an object. `up` starts `ravel-server` alone with
`--no-deps`, the routed flags and `--disable-fold`, so the HEAD
`stage1-l1-compact` reads is the one `resume-verify` checked, and
`stage1.background_fold` says so. `readback-l1` replays `DIR/ingest.json` at
the anchor; the run writes no `ingest.json` of its own and runs no ingest.
The steps from `stage1-l1-compact` on are the Ravel-only shape's.

`objects-resume` and `resume-verify` check what the run inherited. A failed
check exits 70 with `step STEP failed: check ravel_only.resume.verify.CHECK
failed: ...`, stamps `ravel_only.resume.verify.failed_check` as `CHECK`, and
stamps `ravel_only.resume.verify.CHECK` as `failed: ...`. Each check that
passes stamps `passed: ...`. The checks:

- `objects`: the bucket's data objects, counted into `ravel_only.l0.objects`,
  are inside `--ravel-objects-band` (case re-v1). The same listing also stamps
  `ravel_only.resume.verify.inherited_l1_objects`, the `m/l1` keys the bucket
  held before `stage1-l1-compact`;
- `head_identity`: a catalog inspect of the inherited HEAD, written to
  `<out>/resume-l0.inspect.txt`, carries the `watermark_hour`, `folder_id`,
  `created_unix_ns` and `parts` of `DIR/stage1-l0.inspect.txt`, and every
  part's range, key, blake3 and size (cases re-v2, re-v3);
- `fold_postings_built`: `DIR/stage1-l0-fold.json` says `postings_built`
  true (case re-v4);
- `fold_watermark`: that fold's `watermark_hour` is the inherited HEAD's
  (case re-v5);
- `head_covers_ingest`: the HEAD's watermark covers the source's
  `ingest_end_hour` (case re-v6). The inspect fills `ravel_only.l0.catalog`
  and `stage1.l0_catalog`.

The stamps (case re1). `ravel_only.resume` carries `source_run`,
`source_dir`, `bucket`, `source_stamps_sha256`, `source_ingest_sha256`,
`source_ravel_image`, `source_ravel_source_commit`, `ravel_image`,
`same_image`, `anchor_ms`, `anchor_source`, `ingest_end_hour`, `source_l0`
(the source's `readback`, `series_query_ms` and `verdict` under
`ravel_only.l0`) and `verify`. `ravel_only.l0.readback`,
`ravel_only.l0.series_query_ms`, `ravel_only.l0.verdict` and
`ravel_only.ingest_readback` say `inherited: not measured in this run`.
`stage1.l0_fold` and `stage1.l0_restart` are the source's. When
`same_image` is false the run says both images on stderr (case re-i1).
`comparability_reason` is `Ravel-only diagnostic, L0 state inherited from
RUN_ID on <PREFIX>-ravel`.

`objects-l1` also stamps `ravel_only.l1.l1_parts`: `published` (the L1 rows
the folded catalog lists), `bucket_objects` (the bucket's `m/l1` keys),
`unpublished` (their difference), `inherited_bucket_objects` (the `m/l1`
keys before `stage1-l1-compact`) and `basis`. The source run's compaction
may have written `m/l1` keys no HEAD references, so `bucket_objects` counts
more than the catalog publishes; `objects-l1` fails with exit 70 when
`unpublished` is negative or above `inherited_bucket_objects`, which would
mean this run's compaction left unreferenced keys of its own (cases re-p1,
re-p2).
`published`, not the `m/l1` count, is the L1 part figure.

`ravel_only.differences` adds `run` (always `differs`: `readback-l0` ran in
the source run, on its host and at its time) and `image` (`same` when
`same_image` is true), so `attributable_to_compaction` is false in a resumed
run (cases re1, re-i1). A run without the flags stamps neither (case re-d).

[stage1-bands.ravel-only.history.resume.json](stage1-bands.ravel-only.history.resume.json)
is the band file for a resumed `history` run. It drops
`ravel_only_l0_series_query_ms`, which a resumed run stamps as inherited and
the shipped history file would fail as not a number; it bands
`stage1.l1_compact.already` and `ravel_only.l1.l1_parts.published` instead
(cases check resumed). Its bands are predicted and need pre-registering on
#3941 before a box run.

By hand, on an EC2 host, for a source box run whose bucket was kept and whose
`out-run/` was uploaded (a box that died before the upload left only
`live/stamps.json` and `live/ingest.json`, which a resume refuses as
`source-files`):

```sh
mkdir -p /mb/resume-src
for f in stamps.json ingest.json stage1-l0-fold.json stage1-l0.inspect.txt; do
  aws s3 cp "s3://$MB_RESULTS_BUCKET/metricsbench/<source run id>/out-run/$f" /mb/resume-src/
done
MB_STAGE1=1 MB_STAGE1_ARMS=l1 deploy/metricsbench/run.sh --profile history --ravel-only \
  --ravel-image <REF@sha256:DIGEST> --ravel-source-commit <SHA> \
  --real-s3-bucket-prefix <source prefix> --real-s3-region <region> \
  --ravel-objects-band <MIN:MAX> \
  --resume-l1-from /mb/resume-src --resume-source-run <source run id> \
  --bin-dir target/release --out-dir /mb/out-resume
deploy/metricsbench/stage1-check.sh \
  deploy/metricsbench/stage1-bands.ravel-only.history.resume.json /mb/out-resume
```

The real-S3 lane takes a published image only. Passing the source run's
`ravel_image.reference` and `ravel_source_commit` keeps `same_image` true.

`aws/launch.sh` and `aws/box-run.sh` do not pass the two flags yet; wiring
them is a follow-up. Note that `box-run.sh`'s ci smoke runs on
`<PREFIX>-ci` buckets, which a resume does not need.

### The real-S3 lane

ADR-0927 decision 10 says only real S3 produces publishable Ravel performance
and cost figures, because s3s-fs charges nothing per request. The two flags
above layer `real-s3.yml` after `ravel.yml`, which moves Ravel and Mimir onto
real S3 and changes no other setting. Prometheus and VictoriaMetrics stay on
local disk.

[docs/internal/metricsbench-aws-runbook.md](../../docs/internal/metricsbench-aws-runbook.md)
runs this lane end to end with the scripts under [aws/](aws/), from the
instance role to a published reference run.

Before the run, on an EC2 host:

1. Create four empty buckets in the region: `<PREFIX>-ravel`,
   `<PREFIX>-mimir-blocks`, `<PREFIX>-mimir-ruler` and
   `<PREFIX>-mimir-alertmanager`. `run.sh` does not create them, since bucket
   names are global and a bucket outlives the run. A `--ravel-only` run needs
   `<PREFIX>-ravel` alone (case ro7).
2. Give the instance role read and write access to them.
3. Set the instance's metadata hop limit to 2. Both engines get credentials
   from the instance metadata service through the Docker bridge, one hop past
   the default limit.

`createbuckets` then checks the buckets instead of creating them, and fails the
`qualify` step when one is missing, unreadable or holds an object: a bucket
keeps its data after `down -v`, so each run needs fresh ones. A resumed
Ravel-only run is the exception: it reads the bucket a source run left and
never runs `createbuckets` (see "Resuming the Ravel-only shape from a kept
bucket"). `s3s` does not
start and `fetch-s3s-fs` does not run (case s).

`stamps.json` says `store_kind: "s3"` and lists the buckets under
`object_store` (case s; for `--ravel-only`, `<PREFIX>-ravel` alone, case
ro7). The provenance says `--store-backend s3`, endpoint `n/a` and
`backend_bills_requests: true` (case s). Without the flags none of this happens
(case s1). The lane has no credentials to record: neither engine is given a
key.

### Read-only kept-bucket runs

`--readback-kept` (#4802) replays statement lists against a real-S3 bucket an
earlier run kept, without writing to it. It starts only query processes:
`ravel-server` runs `ravel.yml`'s command item for item with `--mode all`
replaced by `--mode query`, and `--gc-max-query-duration` replaced only when a
list sets `server_deadline_s` (cases readback_kept_changes_no_object,
readback_kept_deadline). No ingest, fold, compaction or erasure runs, and
`createbuckets` and `ravel-qualify` never run their own commands.

```sh
deploy/metricsbench/run.sh --readback-kept \
  --ravel-image <REF@sha256:DIGEST> --ravel-source-commit <SHA> \
  --real-s3-bucket-prefix <kept prefix> --real-s3-region <region> \
  --readback-source /mb/source-out \
  --statements deploy/metricsbench/statements/run-a-history.json \
  --collector --out-dir /mb/out-run-a
```

`--readback-source` is the kept run's out-dir: `stamps.json` gives the anchor,
profile and buckets, and `readback-l1.json` the read-back's per-call windows
and its `sample_count` and `histogram_sample_count`. `<PREFIX>-ravel` has to
be one of the source's buckets and the `bucket` every `--statements` file
names, or the run exits 65 (cases readback_kept_bucket_source_mismatch,
readback_kept_bucket_file_mismatch).

It exits 65 before anything starts on any writer or Stage 1 input:
`MB_STAGE1`, `MB_STAGE1_ARMS`, `MB_SERIES_INDEX`, `MB_CONTROL_IMAGE`,
`MB_CONTROL_SOURCE_COMMIT`, `MB_L1_MAX_PART_BYTES`, `--ravel-only`,
`--resume-l1-from`, `--diagnostic-prometheus-max-samples`, `--passes`,
`--reps`, `--rss-band`, the folded-catalog and objects bands, `--anchor-ms`
and `--profile` (cases readback_kept_writer_*). A statement file that does
not parse exits 64 (case readback_kept_list_unparsable).

`RAVEL_SERVER_EXTRA_FLAGS` (server a and the fanout workers) and
`RAVEL_SERVER_B_EXTRA_FLAGS` (server b) are an allow-list here: they take
only `--otlp-trace-endpoint URL` and `--gc-max-query-duration DURATION`, as
`flag value` or `flag=value`. Each variable reaches its processes in every
list of the invocation, so `--cpu-gate-read-permits` is refused in both
with exit 65, naming the variable and the two flags (cases
readback_kept_read_permits_variable_a, readback_kept_read_permits_variable_b):
the read-gate pair (`diagnostic-gate.json`, below) sets its server b's
permits per list, with the list field `server_b_read_permits` (below,
"Statement lists"). Any other word is refused with exit 65 before
anything starts, naming the word, whether or not it would write: a flag
nobody listed is refused like `--max-concurrent-queries`, which writes
`admission/query/<process_id>.snapshot`, and a listener flag such as
`--listen-grpc` (cases readback_kept_writer_extra_max_concurrent_queries,
readback_kept_extra_unknown, readback_kept_extra_no_value,
readback_kept_listen_grpc_refused, readback_kept_flight_sql_listen_grpc).
The overlay adds `--listen-grpc` itself, on a list that holds a
`flight-sql` statement (below, "The Flight SQL step"). No allowed flag
writes to the store. The overlay
writes them into each query process's command, replacing the value
`ravel.yml` already carries for `--gc-max-query-duration`, so no flag
reaches the server twice; a list's `server_deadline_s` and `--collector`'s
endpoint win over them (case readback_kept_extra_allowed).

#### What read-only means here

`readonly-before` and `readonly-after` list the whole bucket, with no prefix
and every page, recording each key's size and ETag, and read the metrics
catalog HEAD with `ravel-cli catalog inspect`, all through
`compose run --rm --no-deps` with the entrypoint replaced (case
readback_kept_changes_no_object). Each listing's pages, keys and bytes are
stamped under `readback_kept.readonly.listing.before` and `.after`; the AWS
CLI asks for 1,000 keys a page, so the pages are the keys over 1,000,
rounded up. That is about 16 LIST pages per listing on the kept history
bucket (about 15,249 objects) and about 6 on the kept cardinality bucket
(about 6,000, a derived figure not yet listed). A run makes two listings,
both outside every timed region: before the first list's servers start and
after the last list's servers stop.

The one tolerated difference is a key added under `sys/query/workers/`,
with whatever happened to it after it appeared. Every `--distributed-query`
process writes a heartbeat there under a new key each time it starts
(`crates/ravel-fleet/src/query_workers.rs`), and only the maintain role
deletes them, so each fanout list that starts its processes (one recreated,
not a later pass or a `recreate: false` list) leaves three keys in the kept
bucket for good: this mode never deletes. The added keys and their count are stamped
under `readback_kept.readonly.exceptions.sys_query_workers` (cases
readback_kept_fanout, readback_kept_worker_added,
readback_kept_worker_added_changed). Any other difference fails
`readonly-after` with exit 70, naming the first keys: a key added, removed
or changed anywhere else, a worker key that was there before and changed or
went, and a HEAD field or part that differs (cases readback_kept_key_added,
readback_kept_etag_changed, readback_kept_head_changed,
readback_kept_sys_key_added, readback_kept_admission_key_added,
readback_kept_tenancy_changed, readback_kept_worker_changed,
readback_kept_worker_removed). The harness issues no put, copy, sync, rm or
delete toward the bucket in this mode, and `ravel.yml`'s `--audit-mode off`
is kept, so no query audit record is written. A plan that holds a
`flight-sql` statement checks it before anything starts, and refuses with
exit 65 unless the ravel-server command carries `--audit-mode off` exactly
once: the audit record is the one store write the Flight SQL path can make.
Cases readback_kept_flight_sql_audit_mode_on, `_audit_mode_absent` and
`_audit_mode_twice` run a copy of `run.sh` whose `ravel.yml` carries
`--audit-mode on`, no `--audit-mode`, or the pair twice. The overlay checks
the same flag again as it writes each list's command, a second line that the
plan check makes unreachable through `run.sh`.

A check that could not run is a failure, never a pass:

- A listing that exits non-zero, does not parse, or carries a continuation
  token fails. At `readonly-before` that is exit 70 before any server
  starts; at `readonly-after` it is exit 71 with the verdict stamped
  `not checked: REASON`, as is a HEAD read that fails (cases
  readback_kept_list_*_before, readback_kept_list_*_after,
  readback_kept_inspect_fail_after).
- `ravel-cli catalog inspect` prints `HEAD at KEY is absent or unreadable`
  and exits 0 when its HEAD GET fails for any reason. When the listing
  taken just before holds that key, the HEAD counts as unreadable: exit 70
  at `readonly-before`, 71 at `readonly-after`. When the listing does not
  hold it, the HEAD is absent, an unfolded catalog, and both sides record
  it (cases readback_kept_head_unreadable_before,
  readback_kept_head_unreadable_after, readback_kept_head_absent).
- `readonly-before` fails with exit 70 when no key is under `t/`, since an
  empty listing would compare equal to an empty one (case
  readback_kept_empty_bucket).
- Once `readonly-before` completed, `readonly-after` always runs once: at the
  end of a passing run, after a failed list, statement, probe or results
  check, a failed step `diagnostics` or a stamp that could not be written,
  and on INT or TERM, from the exit handler before teardown, with
  both signals ignored while it runs. A difference then replaces the
  earlier failure as `failed_step` with exit 70, and both failures are
  stamped in `readback_kept.readonly.failures`; a check that could not
  complete exits 71 (cases readback_kept_failed_list_key_added,
  readback_kept_failed_list_not_checked, readback_kept_int_key_added,
  readback_kept_term_during_check, and for step `diagnostics` and a failed
  stamp readback_kept_sidecar_dup, readback_kept_stamp_fails). An
  interrupted run whose bucket is as found keeps its own exit code, 130 or
  143 (case readback_kept_term).

A query process creates `sys/tenancy` and `sys/gc` at start-up when they are
absent. If either is missing from the before-listing the run exits 67
before any server starts, naming the key and saying a query server would
create it (cases readback_kept_absent_tenancy, readback_kept_absent_gc).

`ravel-qualify`'s store qualify would write `sys/qualification`, so the mode
never runs it. A server whose log carries the exact line
`store backend is not qualified (sys/qualification); refusing to start`
fails step `ready` and says so; any other start-up failure, a warning that
mentions qualification among them, fails `ready` as not ready (cases
readback_kept_not_ready, readback_kept_not_ready_other). Qualifying the
bucket is an operator's explicit step.

#### Shapes

A list's `shape` picks the query processes:

- `single`: `ravel-server`.
- `pair`: adds `ravel-server-b`, with the same command and environment, on
  host port 4319 (case readback_kept_pair). The list's `image_b` picks its
  image: `b`, the default, runs it on `RAVEL_IMAGE_B` (itself defaulting to
  the `--ravel-image`), and `same` on the `--ravel-image` whatever
  `RAVEL_IMAGE_B` says (case readback_kept_image_b); `image_b` on another
  shape exits 64 (case readback_kept_image_b_single). A statement's `target`
  `b` sends it there. Server b runs the image under comparison, so an OOM
  kill or a restart of its container that any list's inspect shows fails
  nothing: `run.sh` says it in one line and `memory-summary.json` records it
  apart in `server_b_apart` (`id`, `container`, `lists`, `oom_killed`,
  `restart_count`; `[]` when none), out of `oom_killed`. A kill of server a
  still exits 75 (cases readback_kept_pair_b_oom, readback_kept_pair_a_oom).
  On a
  collector list server a alone carries `--otlp-trace-endpoint` and
  `RUST_LOG=info,ravel_query=debug,ravel_catalog=debug`, and the two differ
  by exactly those (case readback_kept_collector_ok).
- `fanout`: `ravel-server`, `ravel-worker-1` and `ravel-worker-2`, each with
  `--distributed-query`, the fragment and SQL ticket key files and fragment
  TLS material under `/etc/ravel/fragment`, and the workers under the same
  limits as `ravel-server` (case readback_kept_fanout). `openssl` makes the
  key files, a CA and one fragment certificate (SAN `DNS:ravel-fragment`,
  the server name the fragment client checks) in a `mktemp` directory
  outside the out-dir. That directory is removed on exit, and
  `readback_kept.tls` stamps how it was made, never its content.

Each list's services are recreated with `--no-deps` and waited for, unless
the list says `recreate: false`, which keeps the previous list's processes and
needs the same shape, deadline, collector setting, `image_b` and
`server_b_read_permits`. The first list, one that differs in any of the five
(case readback_kept_read_permits_recreate for the last), one after a retry
list, and one
that is not droppable after a droppable one (which may not have run) exit 64
before anything starts (cases readback_kept_recreate_*). So does one that
holds a `flight-sql` statement when the head of its chain, the last list
before it whose `recreate` is true, holds none, since the ravel-server it
keeps has no Flight SQL listener; later passes of a list that holds one keep
its listener (cases readback_kept_flight_sql_recreate_false,
readback_kept_flight_sql_recreate_head_plain,
readback_kept_flight_sql_recreate_passes; "The Flight SQL step" below).

At each list's end, after its results and probe checks and before
`list-LABEL`, the list's containers (`compose ps -a -q SERVICE` for each of
its services) are inspected. The output is kept whole at
`<out>/containers/LABEL.inspect.json`, and
`readback_kept.lists.LABEL.containers` stamps each service's `id`, `status`,
`exit_code`, `oom_killed` and `restart_count` (cases readback_kept_pair,
readback_kept_pair_b_oom). A recreate removes the previous list's containers,
so the inspect step `memory` runs after the last list never sees them; it
reads every list's inspect beside its own and tells containers apart by `Id`,
and an OOM kill in a list a later list recreated over still exits 75 (case
readback_kept_oom_before_recreate). In this mode a container's `oom_killed`
under `containers` in `memory-summary.json` is true when any of those
inspects shows the kill, not only the final one (the same case). A service
with no container, an inspect that exits non-zero or does not parse, or a
row with no `State` fails step
`containers-LABEL` with exit 70, naming the service; `readonly-after` still
runs (case readback_kept_containers_unread).

#### Statement lists

A `--statements` file is an object with `bucket`, an optional `description`,
an optional `probes` file name (default `history-probes.json` beside it),
`lists`, and the optional `time_limit_s` and `retry_timeout_s` below. A list
has `label`, `description`, `shape`, `server_deadline_s` (null for
`ravel.yml`'s 120 s), `collector`, `recreate`, `time_base` (`anchor`, the
source's first sample, or `newest`, its newest), `probe_check`, `passes`,
`image_b`, `server_b_read_permits`, `droppable`, `uninstrumented` and
`statements`. `server_b_read_permits` (pair shape only, default absent) is a
positive integer that the overlay writes as `--cpu-gate-read-permits N` into
that list's `ravel-server-b` command alone, after the variable's flags;
ravel-server, the workers and the server b of a list without the field get
no `--cpu-gate-read-permits` (case readback_kept_shipped_leg_c too). The
flag only sizes the server's in-process read gate
(`services/ravel-server/src/config.rs`) and writes nothing. The field on
another shape, or a value that is not an integer of at least 1 (`0`,
`true`, `"2"`), exits 64 naming the list before anything starts, and
`readback_kept.lists.LABEL.server_b_read_permits` stamps it, null when
absent (cases readback_kept_b_read_permits,
readback_kept_read_permits_other_pair, readback_kept_read_permits_bad_single,
readback_kept_read_permits_bad_zero, readback_kept_read_permits_bad_true,
readback_kept_read_permits_bad_string). `uninstrumented`
(default `[]`) lists the distinct targets, `a` and, on the pair shape only,
`b`, whose image predates the query id and timing block, so nothing is
expected back from them (below, "Query ids, timing blocks and diagnostic
records"); any other value exits 64 (cases readback_kept_uninstrumented_single,
readback_kept_uninstrumented_c). A statement has a stable `id`,
`kind` (`promql-instant`, `promql-range`, `promql-series`, `sql-http` or
`flight-sql`), `target`, `query`, `end_offset_ms` from the time base,
`range_ms`, `step_ms`, `client_timeout_s` (default 120) and
`scrape_metrics`. An `expand` entry writes statements from the source's
read-back: `readback-windows` (every recorded window per probe),
`readback-series-listing`, `readback-multistep` (one range query of 30 daily
steps on the newest 30 window ends), `readback-utc-days` and `readback-30d`
(`aligned` true or false, and `targets`). `targets`, on `readback-windows`
and `readback-30d`, is a list of distinct `a` and `b`, default `["a"]`: each
window, or each probe for `readback-30d`, gives one statement per target in
the list's order (`readback-windows`' `alternate` reverses it on every other
window), its id ending `-a` or `-b` when the list holds both, and target `b`
on a shape other than pair exits 64 (cases readback_kept_30d_targets,
readback_kept_30d_targets_single). Its `scrape_metrics` may be `"first"`,
which scrapes around the first statement it writes alone, and its
`expected_count` refuses, with exit 65 before anything starts, a source
that expands to another number of statements (case
readback_kept_utc_days_not_90). `flight-sql` statements run through
`metricsbench_flight_sql` (below, "The Flight SQL step"); one with target
`b`, or with a `client_timeout_s` outside 1 to 86,400, exits 64 (cases
readback_kept_flight_sql_target_b, readback_kept_flight_sql_timeout_range).

- `passes` (1 to 5, default 1): a list with `passes` N above 1 becomes the
  lists `LABEL-p1` to `LABEL-pN`. The later passes keep the first's
  processes, and only the first is probe-checked (cases
  readback_kept_passes, readback_kept_passes_six).
- `droppable`, with the file's `time_limit_s`: a droppable list that would
  start more than `time_limit_s` seconds after `readonly-before` started is
  recorded with one record per statement, class `not-run`, reason
  `not run, time limit`, and nothing is started or sent for it, so every id
  is present exactly once (cases readback_kept_droppable_late,
  readback_kept_droppable_in_time, readback_kept_droppable_no_limit).
- `retry_timeout_s` (the Run B files: 600): after the file's lists, each
  list group (a list, or the passes of one) whose server deadline is below
  it gets a list `GROUP-<retry_timeout_s>s` (`GROUP-600s` in the shipped
  files) at that server deadline and client timeout. It sends the statements that timed out in any of the group's
  passes, each once, and is stamped not needed and sends nothing when none
  did. A statement the file already sends at 600 s on the same shape, as leg
  C's `diagnostic-deadline` does the local rate query, is not retried; the
  retry list's `retry_covered` names the list that covers it (cases
  readback_kept_retry, readback_kept_retry_none,
  readback_kept_retry_covered). The selection is stamped at
  `readback_kept.lists.GROUP-600s.retry`.

Each answer is one record in `<out>/LABEL.results.jsonl`, summarised at
`readback_kept.lists.LABEL.results.records.ID` in `stamps.json` with its class
(`ok`, `timeout` by client or server, `refused`, `error` or `not-run`). A list whose records miss a statement, repeat one or name one it
does not hold fails `results-LABEL` (case readback_kept_dropped_record). Each
query service's log is in `<out>/logs/SERVICE.log`.

The shipped lists, under [statements/](statements/):

The shipped lists are the pre-registered runs of ADR-4802 Decision 2, in its
order and with its passes. Their labels are fixed: each figure is read at
`readback_kept.lists.LABEL.results.records.ID`. The record counts below are
for the real history read-back's 90 windows, 30 one-day windows on each of
3 probes; the cases pin every label and every record id in order.

- `run-a-history.json`, Run A on the kept history bucket
  `mbr-3941d-7a92b7-ravel`, every list with the collector, 203 records:
  `probe-deadline` (1: the first window under a 2 s server deadline),
  `probe-disconnect` (1: the same window, the client giving up after 2 s),
  `aa-pair` (20: 10 windows on servers a and b, alternating which answers
  first, both on the `--ravel-image`), `windows-fresh` (90, with the probe
  check), `prime` (1: the read-back's series listing) and `windows-primed`
  (90 on the same processes, with two `/metrics` scrapes around the first).
  Run A's image has no instrument, so every list is `uninstrumented` on `a`,
  and `aa-pair` on `a` and `b` (case readback_kept_shipped_run_a).
- `run-b-leg-h.json`, Run B's leg H on the same bucket, 640 records plus one
  per timed-out statement: `prime` (1: the series listing on fresh
  processes, as the baseline ran), `windows-primed-p1` to `-p5` (90 each, on
  the processes `prime` primed, the probe check on `-p1`), `30d-unaligned`
  (3), then the droppable `windows-fresh` (90, recreated), `utc-days` (90,
  `expected_count` 90), `30d-aligned` (3) and `multistep` (3), with
  `time_limit_s` 8,580 and `retry_timeout_s` 600. The limit counts from
  `readonly-before`: with the box's run cap at 310 min after boot and
  run.sh starting at worst 57 min after boot, the last droppable list has
  to start by 143 min to leave its own worst 42 min, 60 min of 600 s
  retries and 5 min of after-check. `/metrics` is scraped on server a around
  `prime`'s `series` and around `w-samples-0-00` of each of
  `windows-primed-p1` to `-p5` (`scrape_metrics` `"first"`): prime's
  before-scrape gives a new process's gate jobs by site and store GETs
  between readiness and its first statement, and each primed pair gives the
  allocator's figures beside that pass's peak reserved memory (case
  readback_kept_shipped_leg_h).
- `run-b-leg-c.json`, Run B's leg C on the kept cardinality bucket
  `mbr-4146-876e36-ravel`, on the newest-sample time base over the 1,800 s
  before the newest sample, 66 records plus retries, 10 of them `flight-sql`
  run through the Flight SQL step: `local-p1` to `-p5` (3 each: `rate`, `pairs-sql`,
  `pairs-flight`), `fanout-p1` to `-p5` (6 each: `rate`, `count-15s`,
  `count-60s`, `count-instant`, `presence`, `pairs-flight`; the tracks read
  the counts and presence on the fan-out arm), `diagnostic-deadline` (1: the
  local rate query's fixed 600 s pass, so `local-600s` never retries it),
  `overhead-p1` to `-p5` (2 each: `mb_single_gauge_instant` at the newest
  sample on server a, then server b, `image_b` `b`) and `overhead-aa-p1` to
  `-p5` (the same, `image_b` `same`), with `retry_timeout_s` 600 (case
  readback_kept_shipped_leg_c). The Run B image is the `--ravel-image` and
  the Run A image is `RAVEL_IMAGE_B`, so `overhead` sets the instrument's
  image against Run A's and `overhead-aa` gives the A/A band on the Run B
  image. `overhead` (and its retry list) is `uninstrumented` on `b`, the
  Run A server; every other leg C list, `overhead-aa` included, expects the
  instrument on both servers. `run-b-leg-h.json` marks no list.
- `diagnostic-gate.json`, Run B's leg H read-gate pair on the history
  bucket, 106 records plus one per timed-out statement, diagnostic and never
  a benchmark figure (ADR-4802's amendment of 2026-12-04, "The read-gate
  pair on leg H", and its "Label"). Both lists are pairs with server b on
  the `--ravel-image`, no collector, so the two servers differ only in
  server b's `--cpu-gate-read-permits 2`, which each list sets itself with
  `server_b_read_permits` 2, so the file needs no variable and runs beside
  any other file without reaching its lists (above, "Statement lists"):
  `diagnostic-gate-p1` to `-p5` (20 each: the 10 windows of `aa-pair` on
  servers a and b, alternating which answers first, two `/metrics` scrapes
  of server a around each pass's first statement) and `diagnostic-gate-30d`
  (6: the three unaligned 30-day windows, server a then server b per
  probe, on the processes of `-p5`), all droppable after `time_limit_s`
  1,500 (25 minutes after `readonly-before` started), with
  `retry_timeout_s` 600 (case readback_kept_shipped_gate). `run.sh` checks
  each droppable list against its own file's `time_limit_s`, timed from the
  invocation's `readonly-before`, so the ADR's ordering, the pair dropped
  before any of leg H's four droppable lists, is held by where the Run B
  kit runs this file, not by `run.sh`. Since issue #5985 a server with 2
  usable cores runs two read permits without the flag, so at the compose
  file's 2 CPUs both servers of this pair run two and it compares nothing.
  The comparison needs a `--ravel-image` from before that change, or an
  explicit `--cpu-gate-read-permits 1` on server a, which `run.sh` cannot set
  in this mode: the field reaches server b alone, and the flag is refused in
  `RAVEL_SERVER_EXTRA_FLAGS`.

A source with another window count is refused before anything starts where
a list names an `expected_count` (case readback_kept_utc_days_not_90).

#### Query ids, timing blocks and diagnostic records

ADR-4802 decision 1 has the harness send its own query id, because a client
that gave up has no response to read the server's id from. Only
`/api/v1/query` and `/api/v1/query_range` read `X-Ravel-Query-Id`, echo it
and render `data.stats.timings`, so over HTTP the mode mints, sends and
checks an id for `promql-instant` and `promql-range` statements alone
(`QUERY_ID_KINDS` in `run.sh`). A `flight-sql` statement is minted an id the
same way and sends it as `x-ravel-query-id` metadata through the Flight SQL
step (`ID_KINDS`); every other record carries `query_id` null and diagnostic
source `not-instrumented` (case readback_kept_query_id_timings).

**The id.** The first 32 hex digits of the sha256 of the UTF-8 of
`ravel-metricsbench-query-id/1`, the seed, the plan list's label (`LABEL-p2`,
`GROUP-600s`) and the statement id, joined by newlines. The seed is
`METRICSBENCH_QUERY_ID_SEED`, which must be 32 lowercase hex digits or the run
exits 65 before anything starts, and otherwise 16 random bytes. The same seed
and statement files give the same ids. A measurement kit that wants its ids
known before the run sets `METRICSBENCH_QUERY_ID_SEED`; the seed is stamped
either way. Each sent list's own label goes into its ids, so the passes of
one list and its 600 s retry send each statement a different id (case
readback_kept_retry_ids). Ids are distinct because plan labels are unique and
statement ids are unique within a list; `plan` in `run.sh` still checks that
and exits 3, which the run reports as a 65 refusal, if two were ever equal.
Only a change to the derivation could make them equal, so no input reaches
that check. A derivation that left out the list's label would repeat each
pass's ids in its retry list, and readback_kept_retry_ids would then fail on
that refusal (exit 65) before any statement is sent.
The seed, its source (`METRICSBENCH_QUERY_ID_SEED` or `random`), the
derivation and the kinds are stamped at `readback_kept.query_id` (cases
readback_kept_query_id_timings, readback_kept_query_id_same_seed,
readback_kept_query_id_bad_seed, readback_kept_query_id_random). Each such
statement is sent with `-H "X-Ravel-Query-Id: ID"` and its response headers
kept in `bodies/LABEL/STATEMENT.headers`.

**The record fields.** Every record in `<out>/LABEL.results.jsonl` gains:

- `query_id`: the id sent, or null.
- `query_id_header`: the `x-ravel-query-id` of the last header block, or null.
- `query_id_check`: `equal` (the header names the id, and the block's
  `queryId` is absent or names it too), `mismatch` (the header, the block's
  `queryId`, a fetched record's `queryId` or that record's `timings.queryId`
  names another id), `not-echoed` (a response without the header),
  `no-response` (no HTTP response), or null with no id (cases
  readback_kept_query_id_mismatch, readback_kept_query_id_block_mismatch,
  a_timeout_records_the_server_diagnostic_record_other_id,
  a_timeout_records_the_server_diagnostic_record_timings_other_id,
  readback_kept_no_response).
- `diagnostic`: `source`, `fetch`, `record_status`, `ungraded` and
  `ungraded_reason`. The source is `response` (an answer on an instrumented
  target that carries a block), `absent` (one that carries none),
  `error-response` (a refusal or an error with an HTTP status: no block there
  and no fetch; case readback_kept_error_response), `no-response` (curl
  failed with no HTTP response, other than a client timeout, so
  `http_status` is null: no block and no fetch; case
  readback_kept_no_response), `server-record` (a timeout whose record was
  found), `missing` (a timeout whose record was not found after the tries)
  or `not-instrumented` (another kind, an uninstrumented target,
  `not-run`). A `flight-sql` record's sources are its own (below, "The
  Flight SQL step"). Neither `error-response` nor `no-response` fails step
  `diagnostics`.
- `timings`: the projection below, or null; `timings_absent`: the projection
  paths the block lacks, as dotted paths such as
  `fanout.slices[1].reduceMs`, or null with no block.

**The projection.** `TIMING_FIELDS`: `queryId`, `route`, `wallMs`, `otherMs`,
`seriesFolded`, `samplesFolded`, `stages.foldMs`, `stages.evaluateMs`,
`phases.probe.busyMs`, `unionMs`, `waitMs` and `computeMs`,
`fanout.wireUnionMs`, `fanout.slicesOmitted`, and `fanout.slices`, each entry
projected to `index`, `worker`, `status`, `reported`, `wallMs`,
`firstFrameMs`, `reduceMs` and `workerPeakReservedBytes`: the fields ADR-4802
decision 2's track rules read. The nesting is the block's, so a band file
names `readback_kept.lists.LABEL.results.records.ID.timings.phases.probe.unionMs`
and `stage1-check.sh`'s `key[field=value]` selector reaches a slice. A value
is copied as returned, so null stays null, and every slice entry is kept in
the block's order with its `status` as the server wrote it, `abandoned` and
values no build emits yet included (case readback_kept_fanout_copied). A path
the block lacks, or whose parent or slice entry is not an object, is left out
and named in `timings_absent`; unknown keys are ignored. Null and absent
therefore stay apart, and neither becomes 0 (case
readback_kept_timings_nulls). Nothing is defaulted, summed or divided: the
readout derives every track figure.

**The record of a timed-out statement.** A statement of those kinds on an
instrumented target that times out, by the client (curl exit 28) or by the
server (504 or `errorType` `timeout`), has its record fetched after its
receive time is stamped and before the next statement's one-second wait,
outside the timed region: up to 10 tries of `GET
/api/v1/query_diagnostics/ID` against the server that was sent the
statement, with the same Authorization header, `--max-time` 5 each and 1 s
apart, stopping at 200, 400 or 401. At most 10 tries and 9 waits, so at most
59 s per timed-out statement. Each try is recorded as `try`, `http_status`,
`curl_exit` and `error_type` (read from the body the last try left; earlier
tries' bodies are overwritten, so theirs is null). The last try decides the
outcome: `found` (a 200 whose body is `{"status":"success","data":{...}}`
with `data.queryId` the id), `malformed` (any other 200), `not_found` (404),
`unauthorized` (401), `bad_request` (400), `transport_error` (curl failed
with no status) or `other`. Only `found` makes the source `server-record`;
every other outcome is `missing`, with its own row (cases
a_timeout_records_the_server_diagnostic and its `_third_try`, `_not_found`,
`_unauthorized`, `_bad_request`, `_record_other_id`, `_record_not_envelope`,
`_server_error`, `_transport` and `_server_504` legs). A found-looking 200
whose `data.queryId` names another id is `malformed` and also makes
`query_id_check` `mismatch`. By the route as #4845
lands it, a 404 means the record was never written, was evicted (512 a
process by default), belongs to another tenant or process, or the ring is
off. The ring is on by default there, and `--query-diagnostics-max-bytes`
is refused like any flag outside the allow-list, in either server's
variable (cases readback_kept_diagnostics_flag_refused,
readback_kept_diagnostics_flag_refused_b).

**#4843.** A record whose status is not `ok` has no gradable `seriesFolded`
or `samplesFolded`: builds before the #4843 fix read 0 for them on such a
record, and builds after it read null unless the fold completed. On
`server-record` with a status other than `ok` the harness leaves the two out
of the projection either way, `ungraded` is
`["samplesFolded", "seriesFolded"]` and `ungraded_reason` says why. The
record itself is kept whole and unchanged in the sidecar (case
a_timeout_records_the_server_diagnostic).

**Uninstrumented targets.** A list's `uninstrumented` names the targets whose
image has no instrument: Run A's lists and leg C's `overhead` server b (the
Run A image). A statement there is still sent its id, but its echo and block
are not expected and no record is fetched: source `not-instrumented`. Retry
lists inherit the field. Without it, the same answers read `absent` and a
timeout `missing` (cases readback_kept_uninstrumented,
readback_kept_uninstrumented_undeclared).

**The sidecar.** `<out>/LABEL.diagnostics.jsonl` holds one line per record of
those kinds: `id`, `query_id`, `source`, `timings` (the block whole as
returned, or the found record's `timings`, else null), `record` (the found
record whole, else null) and `query_id_header`. The stamped record summary
carries `query_id`, `query_id_check`, `timings` and a short `diagnostic`
(`source`, `fetch_outcome`, `fetch_tries` as a count, `record_status`,
`ungraded`), and each list's `results` stamp a `diagnostics` count by source
and by `query_id_check`. The fetch's tries and `ungraded_reason` stay in
`results.jsonl` and the sidecar. The summary reaches the stamp through
standard input, never as a command-line argument, so a fan-out list's
summary is stamped whole past Linux's 131,072-byte cap on one argument (case
readback_kept_stamp_over_the_cap), and a stamp that cannot be written fails
step `results-LABEL` with exit 70 (case readback_kept_stamp_fails). The retry
selection, the probe check, the void lists and the diagnostics check are
stamped the same way.

**Step diagnostics.** After the last list and before step `stop`, every
list's records are checked against its sidecar and the result stamped at
`readback_kept.diagnostics` (`verdict`, `instrumented_records`,
`sidecar_lines`, `by_source`, and `missing`, `absent` and `mismatch` as
`LABEL/ID` lists). The step records its result there alone and adds no
`steps_completed` entry (case readback_kept_query_id_timings). A record of those kinds with no sidecar line or more than
one, a sidecar line that names no record, a source `missing` or `absent`, or
a `query_id_check` of `mismatch` fails step `diagnostics` with exit 70,
naming the first five `LABEL/ID`; `readonly-after` still runs (cases
a_timeout_records_the_server_diagnostic_not_found,
readback_kept_sidecar_dup, readback_kept_sidecar_drop,
readback_kept_sidecar_ghost). A diagnostics stamp that cannot be written
fails it the same way (case readback_kept_stamp_fails_diagnostics). A
statement is never failed mid-list for these, so the remaining lists and the
600 s retries still run.

**What the mode asks a server.** `GET` of `/api/v1/status/buildinfo`,
`/metrics`, `/api/v1/query`, `/api/v1/query_range`, `/api/v1/series` and
`/api/v1/query_diagnostics/ID`, and `POST` of `/api/v1/sql`, with no `-X`
override (case a_timeout_records_the_server_diagnostic checks every request
against that list). The ring is process memory, so by #4845 reading it
writes nothing to the store; `readonly-after` checks the bucket either way.
A `flight-sql` statement adds one Flight SQL `GetFlightInfo` and, when that
answers, one `DoGet` per endpoint, on `127.0.0.1:4317`, from
`metricsbench_flight_sql` rather than curl.

#### The Flight SQL step

A `flight-sql` statement runs through `metricsbench_flight_sql`, the
one-statement Flight SQL client in `crates/ravel-bench`, and its
coordinator figures are read back from ravel-server's log by query id
(ADR-4802 task B1, #4820).

**Before anything starts.** A plan that holds a `flight-sql` statement
refuses with exit 65 when `--bin-dir` (default this directory) has no
executable `metricsbench_flight_sql` (case readback_kept_flight_sql_no_bin),
or when `ravel.yml`'s ravel-server command does not carry `--audit-mode off`
exactly once (cases readback_kept_flight_sql_audit_mode_on,
`_audit_mode_absent` and `_audit_mode_twice`). The overlay checks the same
flag again as it writes each list's command, a second line that the plan
check makes unreachable through `run.sh`. A plan that holds a `flight-sql`
statement stamps `readback_kept.flight_sql` with the bin's path, its sha256,
the endpoint and the audit mode. A plan with no `flight-sql`
statement needs no bin (case readback_kept_flight_sql_none_no_bin).

**The listener.** ravel-server's default `--listen-grpc` is
`127.0.0.1:4317` inside its container, which the host cannot reach. A list
that holds a `flight-sql` statement has its overlay add `--listen-grpc
0.0.0.0:4317` to ravel-server's command and publish `127.0.0.1:4317:4317`;
workers, server b and every other list are unchanged (cases
readback_kept_flight_sql_step, readback_kept_changes_no_object). The overlay
is applied only when a list's processes are created, so a list with
`recreate: false` that holds a `flight-sql` statement when the head of its
chain holds none exits 64 before anything starts, naming the list and that
head: the ravel-server it keeps has no Flight SQL listener (case
readback_kept_flight_sql_recreate_false). The kept processes are those of
the head of the chain, the last list before it whose `recreate` is true, so
the check is against that list and not the one just before: a flight list
kept after a plain list that itself kept a flight head runs on that head's
listener (case readback_kept_flight_sql_recreate_two_back), and one kept
after a plain head is refused even with a flight list earlier in the file
(case readback_kept_flight_sql_recreate_head_plain). Passes 2 onwards of a list that
holds one keep pass 1's processes and listener (case
readback_kept_flight_sql_recreate_passes), and a recreate-false list that
holds none after one that holds some is accepted, the listener it keeps
unused (case readback_kept_flight_sql_recreate_after_flight).

**The call.** Each statement runs, in list order and a second after the one
before it, as:

```sh
metricsbench_flight_sql --endpoint http://127.0.0.1:4317 \
  --bearer-token-env METRICSBENCH_RAVEL_TOKEN \
  --query-file <tmp>/requests-LABEL/IDX.sql --query-id ID \
  --timeout-secs CLIENT_TIMEOUT_S [--start SECS --end SECS] \
  --out <out>/bodies/LABEL/ID.json 2><out>/bodies/LABEL/ID.flight.log
```

`<tmp>/requests-LABEL/IDX.sql` is a file in `run.sh`'s temporary directory,
removed on exit; the statement's SQL is kept as `request.sql` in the
out-dir's `readback-kept.plan.json` (case readback_kept_flight_sql_step).
`ID` is the statement's query id (above, "Query ids, timing blocks and
diagnostic records"), sent as `x-ravel-query-id` metadata. `--start` and
`--end` are the window in seconds with millisecond fractions, given only
when the statement names a `range_ms`. `run.sh` exports
`METRICSBENCH_RAVEL_TOKEN`, holding the bearer token `ravel.yml` configures,
before the first list; the bin reads it from there, so the token is on no
process's argv. A non-zero exit fails step
`statements-LABEL` with exit 70 (case readback_kept_flight_sql_exit2); an
exit 0 says only that the out file was written. An exit 0 that leaves
`<out>/bodies/LABEL/ID.json` not a regular file fails the same step at once,
naming the exit, the out file and the log, and the list's later statements
are not sent (case readback_kept_flight_sql_noout).

**The record.** The out file (schema `metricsbench-flight-sql/1`) is kept
whole as the record's `flight`, with `rows`, `error_type` (its
`grpc_code`) and `error` (its `message`). The class: outcome `ok` is `ok`,
outcome `timeout` is `timeout` by the client, `DeadlineExceeded` is
`timeout` by the server, `InvalidArgument`, `FailedPrecondition`,
`ResourceExhausted`, `Unauthenticated` and `PermissionDenied` are
`refused`, and anything else is `error` (cases
readback_kept_flight_sql_outcome_*).

**The figures line.** After the bin exits, `run.sh` saves `compose logs
--timestamps --no-color --since <list start> ravel-server` to
`<out>/bodies/LABEL/ID.figures.log` and keeps the lines that carry the
message `flight sql statement figures` and `query_id=ID`, ANSI escapes
stripped first: `--no-color` drops compose's own colours, not the ones the
server's log formatter writes between a field name and its `=`. When the out file says a `DoGet` was sent, it reads up to
10 times 1 s apart until a line appears; otherwise it reads once. A read
whose `compose logs` exits non-zero counts as no line and is not searched;
the last read's exit is kept in `<out>/bodies/LABEL/ID.figures.exit`. The
source is:

- `figures-line`: exactly one line that parses, names `ID` and does not
  follow a `GetFlightInfo` failure. The record's `flight_figures` holds its
  `query_id`, `outcome`, `wall_ms`, `slices` and `operators`, and
  `query_id_check` is `equal`.
- `duplicated`: more than one line.
- `malformed`: one line that does not parse or names another id.
- `unexpected`: one line after the bin failed in `get_flight_info`, which
  never planned the statement (case
  readback_kept_flight_sql_outcome_gfi_error_line).
- `not-applicable`: no line, and a failure in `do_get` or
  `get_flight_info`, where the server may not have run the statement.
- `missing`: no line after a `DoGet` that drained or broke off in decode.
- `unread`: the last read's `compose logs` exited non-zero, whatever the
  out file says; `flight_figures` and `query_id_check` are null (cases
  readback_kept_flight_sql_figures_unread_gfi, one read after a
  `GetFlightInfo` failure, and `_figures_unread_ok`, ten reads after a
  `DoGet`). A read that failed and was followed by one that succeeded is not
  unread (case readback_kept_flight_sql_figures_read_retried).

`missing`, `duplicated`, `malformed`, `unexpected` and `unread` fail step
`diagnostics` with exit 70 once the lists ran, each listed in
`readback_kept.diagnostics.flight` as `LABEL/ID: SOURCE` (cases
readback_kept_flight_sql_figures_missing_none, `_twice`, `_garbled` and
`_decode_error`, readback_kept_flight_sql_figures_unread_gfi and
`_figures_unread_ok`). A list whose `flight-sql` statements that ran (any
class but `not-run`) all ended before a `DoGet` was sent fails step
`diagnostics` too, naming the list and its counts (cases
readback_kept_flight_sql_outcome_gfi_error,
readback_kept_flight_sql_list_no_doget): each such statement's source is
`not-applicable`, which passes, so the list measured nothing and no
per-statement check says so. One such statement beside one that sent a
`DoGet` passes (case readback_kept_flight_sql_list_one_early), and a list
recorded not-run counts nothing (case readback_kept_flight_sql_list_not_run).
The rule reads each list's own records. A retry list is a list of its own,
so a list whose `flight-sql` statements all timed out before a `DoGet` still
fails, even when its retry list sent one for them later. The rule reads the
out file's `do_get_sent`, not the figures line: the server logs the line
only for a `DoGet` it ran, so a `DoGet` it refused at admission has none and
still shows the listener and the call reached it
(case readback_kept_flight_sql_outcome_admission).
`readback_kept.diagnostics.flight_lists` stamps, for each list with at least
one such statement, `{"statements": K, "do_get_sent": N}`. A statement is
never failed mid-list for its line. Each
`flight-sql` record adds one sidecar line with exactly `id`, `query_id`,
`source`, `flight`, `figures_line` (the line as read, ANSI stripped, or
null) and `figures`. The harness computes no track figure from the line.

#### The probe check

A list with `probe_check: true` sums each `readback-windows` answer per probe
and compares the sums with the source's `sample_count` (the `samples.*`
probes) and `histogram_sample_count` (`histogram_samples`). A difference fails
step `probe-check` with `probe-mismatch`, and every list of that statements
file is listed in `readback_kept.void_lists` (cases readback_kept_probe_check,
readback_kept_probe_mismatch). The check is necessary, not proof: another
series with the same counts would pass it.

#### Operator steps before a box run

1. The collector digest. `run.sh`'s `COLLECTOR_IMAGE_DIGEST` ships empty, and
   `--collector` refuses an empty or malformed one with exit 65 (cases
   readback_kept_collector_empty, readback_kept_collector_malformed). Fill it
   with the sha256 manifest digest of `COLLECTOR_IMAGE_TAG`, read and checked
   with:

   ```sh
   docker buildx imagetools inspect otel/opentelemetry-collector-contrib:0.130.0
   ```

   `METRICSBENCH_COLLECTOR_DIGEST` replaces it for one run, and `stamps.json`
   says which was used. The collector ([collector.yml](collector.yml),
   [config/otel-collector.yaml](config/otel-collector.yaml)) writes spans to
   `<out>/collector/spans.jsonl`; only `ravel-server` exports them (case
   readback_kept_collector_ok).
2. The probe selectors.
   [statements/history-probes.json](statements/history-probes.json) holds the
   three count probes' selectors and the series listing's metric names for
   profile `history`, each with its basis in the read-back's code. A selector
   holding `FILL`, or a statement query holding it, is refused with exit 65
   before anything starts (cases readback_kept_fill_selector,
   readback_kept_fill_query). Check
   them against `ReadbackPlan::observe` in
   `crates/ravel-bench/src/metrics_ingest.rs` when the workload, seed or
   read-back changes.

#### Before a box run: what only the box shows

`run.test.sh` replaces docker, curl, openssl and the AWS CLI with stubs, so
it proves the harness's logic and none of the following. The Run A operator
checks each on the box, in this order, and records the answer on #4802:

1. Compose merges the generated overlay: `docker compose -f
   docker-compose.yml -f ravel.yml -f real-s3.yml -f <out>/LABEL.overlay.yml
   config` names the overlay's command, environment and volumes for each
   query service.
2. The collector. Its tag, `otel/opentelemetry-collector-contrib:0.130.0`,
   is not verified; fill `COLLECTOR_IMAGE_DIGEST` from `docker buildx
   imagetools inspect` first, then check that `collector.yml` and
   `config/otel-collector.yaml` start it and that it writes
   `<out>/collector/spans.jsonl`.
3. `ravel-server --mode query` accepts every flag of `ravel.yml`'s command.
4. The fan-out servers accept the TLS material and the key files the mode
   makes. `openssl req -x509 -CA` needs OpenSSL 3; an older `openssl` fails
   step `tls`.
5. The instance role's credentials reach the listing container, and the
   role may list the whole bucket, not only `t/`.
6. What the AWS CLI prints for a listing that finds no key: the listing
   parser assumes empty output or a document with no `Contents`, and reads
   either as no keys.
7. The kept bucket holds `sys/tenancy` and `sys/gc`; without them the run
   exits 67.
8. Run A's two probes: whether a client disconnect drops the handler, and
   whether spans survive a cut.
9. The real answers, the probe counts against the real bucket, and a
   `readonly-after` verdict that says the bucket is unchanged.
10. The real query id and timing block on a Run B image: an instant and a
    range answer echo the id sent in `x-ravel-query-id` and carry
    `data.stats.timings` with that `queryId`; the diagnostics route (#4845)
    answers a timed-out statement's id with its record; and after a client
    disconnect the record is found within the 10 tries, which the stubs
    cannot show.
11. The Flight SQL listener: on a list holding a `flight-sql` statement,
    ravel-server binds `0.0.0.0:4317` from the overlay's `--listen-grpc`,
    and the host reaches it on `127.0.0.1:4317`, published beside `4318`.
12. The figures line as compose renders it: `docker compose logs
    --timestamps --no-color ravel-server` carries one `flight sql statement
    figures` line per drained statement, with `query_id=ID`, `slices=` and
    `operators=` that parse once ANSI escapes are stripped.
13. `metricsbench_flight_sql` in `--bin-dir` is built at the run's pin with
    `cargo build --release --locked -p ravel-bench --features flight-lane
    --bin metricsbench_flight_sql`; the sha256 stamped at
    `readback_kept.flight_sql` is that build's.

### The falsification run

With `--diagnostic-prometheus-max-samples N`, `run.sh` instead writes a
compose override setting Prometheus' `--query.max-samples=N` into
`<out>/prometheus-max-samples.override.yml`, starts Prometheus alone with it,
ingests the profile into Prometheus only, and sends `mb_long_range_7d_avg`'s
query once as an instant query at the newest sample. `falsification.json`
records the HTTP status, `status`, `errorType`, `error` and the result's
series count; no `report.json` is written and stamps say `diagnostic: true`
(case f). `--ravel-image` and `--ravel-source-commit` are optional here,
since no Ravel starts; for the same reason the `objects` step does not run there (case f). It starts no Ravel or Mimir and runs no query step, so it takes none of the scrapes around the query step and stamps `query_scrapes` `not applicable` (case f). A `--profile` the corpus does not declare
`mb_long_range_7d_avg` for (today only `history`) is refused with exit 65
before anything starts: elsewhere the query loads too few samples to reach
the limit, and its success would falsify nothing (case f2). A failed ingest
stops this run at once, whatever the failure: it has no query step to go on
to.

```sh
deploy/metricsbench/run.sh --profile history --bin-dir target/release \
  --out-dir falsify-out --diagnostic-prometheus-max-samples 50000000
```

| Exit | Meaning |
|---|---|
| 0 | Every step passed (cases a, f, g). |
| 64 | Usage error (cases h, p, s2 to s7, u17 to u19, u24 to u27, v3, v4). |
| 65 | A refused input, or an s3s-fs binary whose sha256 is not the pin; nothing was started (cases c, h, p, n2, n3, n4). With `--readback-kept`, a `METRICSBENCH_QUERY_ID_SEED` that is not 32 lowercase hex digits is one (case readback_kept_query_id_bad_seed). |
| 67 | `--readback-kept` only: `sys/tenancy` or `sys/gc` is absent from the kept bucket, and a query server would create it; nothing was started (cases readback_kept_absent_tenancy, readback_kept_absent_gc). |
| 70 | A step failed; its name is in the message and in `stamps.json` as `failed_step` (cases b, e2, i, k, n6, r, u1, u2, u2a, u2b, u3, u4, u12, u14, u15a, u15b, u22, v2, v6, v7). A step among 15 to 18 that fails after a failed `memory` step exits 70 naming that step rather than 75, with `memory` in `deferred_failures` (case e2). After a failed ingest verification (a row's read-back failed or a row stalled) the run queries as a diagnostic, records the failure, and exits 70 naming step ingest, even when a later step failed too; the first later step to fail ends the run, except `memory`, after which steps 15 to 18 still run, so an `--rss-band` breach reaches `failed_after_ingest` only when every step before `memory` passed and no step after it failed, while `memory-summary.json` records it either way (cases q, q2, q3, q4); such a run whose Ravel row has a `row_failure` lists `memory` in `failed_after_ingest` after the four are skipped (case e4); steps 15 to 18 still run when the Ravel row replayed, and a failure there is listed in `failed_after_ingest` (cases u5, u6, u13), and are skipped when it did not (cases u7, u8); a failed `objects` band check after a failed ingest is listed the same way (case v5). With `--readback-kept`, step `diagnostics` fails after the last list for a timed-out statement with no record, an instrumented answer with no block, a query id that differs, or a sidecar that disagrees with the records (cases a_timeout_records_the_server_diagnostic_not_found, readback_kept_uninstrumented_undeclared, readback_kept_query_id_mismatch, readback_kept_sidecar_dup, readback_kept_sidecar_drop, readback_kept_sidecar_ghost), and for a list whose `flight-sql` statements all ended before a `DoGet` (cases readback_kept_flight_sql_outcome_gfi_error, readback_kept_flight_sql_list_no_doget); a list's containers that could not be named, inspected or read fail `containers-LABEL` (case readback_kept_containers_unread); and a list's results, retry or probe-check stamp, or the diagnostics stamp, that could not be written fails `results-LABEL`, `retry-LABEL`, `probe-check` or `diagnostics` (cases readback_kept_stamp_fails, readback_kept_stamp_fails_diagnostics). |
| 71 | `--readback-kept` only: `readonly-after` could not run or complete, so the bucket was not checked; the verdict is stamped `not checked: REASON` (cases readback_kept_list_*_after, readback_kept_inspect_fail_after, readback_kept_failed_list_not_checked). A bucket that differs is 70 naming `readonly-after`, replacing an earlier failure (case readback_kept_failed_list_key_added). |
| 75 | An `--rss-band` was violated or a container was OOM-killed, and no later step failed. In a full run steps 15 to 18 run first and `stamps.json` lists `memory` in `deferred_failures` (cases d, e); the diagnostic mode exits at once (case e3). With `--readback-kept`, a kill that any list's inspect or the final one shows counts, except one of a pair list's `ravel-server-b`, which `memory-summary.json` records in `server_b_apart` (cases readback_kept_pair_a_oom, readback_kept_oom_before_recreate, readback_kept_pair_b_oom). |
| 130, 143 | `--readback-kept` only: interrupted by INT or TERM, and `readonly-after` then found the bucket as it was (case readback_kept_term). |

## Verify the pins

```sh
deploy/metricsbench/tests/every_comparator_pins_an_image_digest.sh
```

Besides this directory's compose file, the script checks image and action
pins across the repository. All seven categories run in one invocation and each
is checked against its own expected count:

- **Compose images** (this directory, `docker-compose.yml` and the
  `ravel.yml` overlay): every image reference except the two
  `${RAVEL_IMAGE:?...}` references in `ravel.yml` (the image under test, a
  required run parameter, excluded by exact match) carries an `@sha256:`
  digest, every ADR-0927-required comparator and `ravel-server` are present,
  and both the total image-reference count (7, across both files) and the
  pin-required count (5) equal their expected totals.
- **Dockerfile base images**: every `FROM`/`ARG` base image reference in the
  root `Dockerfile` and `Dockerfile.prebuilt` carries an `@sha256:` digest
  (`FROM scratch` is exempt: no registry manifest exists for it), and the
  number of references equals the expected count.
- **Workflow actions**: every `uses:` reference in every workflow and
  composite action carries a 40-hex commit SHA pin, and the number of
  references equals the expected count.
- **Quickstart compose images** (`deploy/docker-compose/ravel.yml` and
  `deploy/docker-compose/rustfs.yml`): every `image:` reference except the two
  `${RAVEL_IMAGE:-...}` references in `ravel.yml` (Ravel's own released
  image, excluded by exact match) carries an `@sha256:` digest, and both the
  total image-line count (8, across both files) and the pin-required count
  (6) equal their expected totals. The `deploy/k8s` manifests are covered by
  their own category below.

- **Workflow docker invocations**: every image argument of a `docker run`,
  `docker pull` or `docker create` inside a `run:` block, across every
  workflow under `.github/workflows`, carries an `@sha256:` digest. Image
  references that come from a shell variable are excluded by exact match,
  since the variable holds either a locally built tag or a reference the
  workflow already resolved to a digest. Both the total (12) and the
  pin-required count (6) equal their expected totals. Backslash
  continuations are joined before matching, here-doc bodies are skipped, and
  every invocation on a line is scanned, not just the first.

- **Kubernetes manifest images**: every `image:` reference under
  `deploy/k8s` carries an `@sha256:` digest, with the two locally built
  placeholders that kind loads by tag (`ravel-server`, `ravel-operator`)
  excluded by exact match. The total and the pin-required count each equal
  their expected number, so an image added there without a digest fails the
  check rather than going unnoticed.

- **s3s-fs binary sha256** (`run.sh` and `docker-compose.yml`): `run.sh`
  carries both pinned sha256 constants exactly once each and maps each arch
  to its own; `fetch_s3s_fs` downloads exactly once and compares the cached
  binary and the download against the pin, each mismatch exiting 65, before
  it moves the download into the cache and exports `S3S_FS_BIN`; and
  `docker-compose.yml` takes the binary only from `${S3S_FS_BIN:?...}`, with
  no default. Each of these is shown failing by a case in
  `tests/every_comparator_pins_an_image_digest.test.sh` (`s3s_*`).

Exit 0 means all seven categories passed. Any unpinned reference, any missing
required comparator, or a reference count that drifts from any category's
expected number fails the check with a non-zero exit. The script prints what
it checked and how many references it found in each category.

This check runs in CI, wired into the `doc-scripts` job in
`.github/workflows/ci.yml`.

## Pinned image digests

Every digest below is the multi-arch manifest-list digest reported by the
named tag's own registry. The recipe differs by registry, so the two below
are not interchangeable: substituting a ghcr.io repo path into the Docker
Hub URL (or vice versa) resolves nothing.

**`prom/prometheus`, `victoriametrics/victoria-metrics`, `grafana/mimir`, and
`amazon/aws-cli`** are on Docker Hub and resolve with the Docker Hub registry
v2 API. The AWS CLI moved here from ECR Public because ECR Public refused the
nightly's anonymous pull with `Data limit exceeded` (run 40793034340, both
attempts); `amazon/aws-cli:2.37.2` resolves to the same digest ECR Public
served:

```sh
curl -sI -H "Authorization: Bearer $TOKEN" \
  -H "Accept: application/vnd.docker.distribution.manifest.list.v2+json" \
  https://registry-1.docker.io/v2/<repo>/manifests/<tag> \
  | grep -i docker-content-digest
```

An image on another registry, such as the quickstart's `ghcr.io/rustfs/rustfs`
that the example below resolves (see deploy/README.md for why the quickstart's
object store lives off Docker Hub), issues a bearer token from its own auth
endpoint rather than accepting one minted for Docker Hub, so the recipe is the
same shape with a different token URL per registry.

This is written as two curl steps rather than a one-liner so the token is
carried over by hand instead of captured into a shell variable.

```sh
# 1. Get a bearer token scoped to the repo, and read the token field out
#    of the JSON it prints.
curl -s "https://ghcr.io/token?service=ghcr.io&scope=repository:rustfs/rustfs:pull" \
  | jq -r .token

# 2. HEAD the manifest list, pasting that token in place of <TOKEN> below.
#    RustFS publishes an OCI image index, so the Accept header names that
#    media type.
curl -sI -H "Authorization: Bearer <TOKEN>" \
  -H "Accept: application/vnd.oci.image.index.v1+json" \
  https://ghcr.io/v2/rustfs/rustfs/manifests/1.0.0 \
  | grep -i docker-content-digest

# 3. The docker-content-digest response header is the pinned digest.
```

**`gcr.io/distroless/cc-debian12:nonroot`**, the `s3s` service's base, is not
resolved separately: it is the digest the root `Dockerfile` and
`Dockerfile.prebuilt` already pin, copied unchanged.

| Image | Tag | Digest |
|---|---|---|
| `prom/prometheus` | `v3.13.1` | `sha256:3c42b892cf723fa54d2f262c37a0e1f80aa8c8ddb1da7b9b0df9455a35a7f893` |
| `victoriametrics/victoria-metrics` | `v1.115.0` | `sha256:d8ac3a1776c8a9beead8bbd42a489c82249b1bfe9071dfd4813f34ebe36354bb` |
| `grafana/mimir` | `3.2.3` | `sha256:0ed56db7d7713707eff00224ddd4c3096afa6cf1cbe43a6f9391c537f1416099` |
| `gcr.io/distroless/cc-debian12` | `nonroot` | `sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f` |
| `amazon/aws-cli` | `2.37.2` | `sha256:e38214027df83cb6631adcf980a092a98d1d29788789bff2a0f424e87e3da8ed` |

The tag is kept in each `image:` reference alongside the digest for human
readability; the digest is what pins the run.

### Pins shared with deploy/docker-compose/ravel.yml and rustfs.yml

The two quickstart compose files are scanned by the same script as its fourth
category (see above). Their AWS CLI pin is the same tag and digest as the one
above. Their RustFS pin, `ghcr.io/rustfs/rustfs:1.0.0` at
`sha256:8cc9801755448b71a786705ce76692c77e14936cccd87cf2fc31842e58f4d1ff`, is
no longer used by this stack. `deploy/README.md` lists all four of their pins and why
these registries were chosen.
