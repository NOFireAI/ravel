# ravel-cli command-line flags

Every flag `ravel-cli` accepts, organised by subcommand. The global flags come
first, then one table per subcommand, each with its environment variable,
default, and the first line of its help. The tables are generated from the
binary's clap definition by walking its command tree.

The Default column is never blank:

| Cell | Meaning |
| --- | --- |
| a value | The default the command line itself declares. `""` is the empty string. |
| a value (resolved at startup) | The value the command uses when the argument is omitted, taken from the constant in the code. Sizes and durations are written with a unit here, whatever form the argument takes. |
| off | A switch: it takes no value and is off unless given. For a `--no-...` switch, off means the switch does not turn that behavior off. |
| required | The command does not run without it. |
| derived | Computed when the command runs, from the host, from other flags or from a record it reads. The help states the rule. |
| none | The argument has no default value: omitted, the setting stays unset. |

The same defaults, in one base unit per kind, are in
[ravel-cli-defaults.tsv](ravel-cli-defaults.tsv), a tab-separated file generated
with this page. It has a row for each argument whose cell states a value, keyed
`cli:<subcommand>:--flag` (`cli::--flag` for a global flag), and a `const:` row
for each named constant the guides state that is not a flag.

This page is generated. Do not edit the tables by hand: regenerate them with

```sh
RAVEL_UPDATE_CLI_REFERENCE=1 cargo test -p ravel-cli
```

<!-- BEGIN GENERATED FLAGS -->
## Global flags

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--azure-account` | `RAVEL_AZURE_ACCOUNT` | none | The storage account `--store azure` runs against (ADR-4158), required under it. No flag carries a credential: it comes from the environment, as AKS workload identity (`AZURE_FEDERATED_TOKEN_FILE`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`), a shared key (`AZURE_STORAGE_ACCOUNT_KEY`) or a managed identity. Under `--store azure`, a command that builds the store refuses every `--s3-*` and `--gcs-*` flag given on the command line or through its environment variable rather than ignoring it; a defaulted one is not refused. Under any other `--store`, a command that builds the store refuses a given `--azure-*` flag |
| `--azure-container` | `RAVEL_AZURE_CONTAINER` | none | The container `--store azure` runs against, required under it. Part of the backend identity `store qualify` records |
| `--azure-endpoint` |  | derived | Replaces `https://<account>.blob.core.windows.net` under `--store azure`, for an emulator; the account URL, path included. Unset, it is that URL for `--azure-account`. Plain `http://` is accepted only for a loopback host. Part of the backend identity `store qualify` records |
| `--gcs-bucket` | `RAVEL_GCS_BUCKET` | none | The bucket `--store gcs` runs against (ADR-3456), required under it. Credentials are Application Default Credentials only: the key file `GOOGLE_APPLICATION_CREDENTIALS` names, else the gcloud well-known file, else the metadata server. Under `--store gcs` every `--s3-*` flag given on the command line or through its environment variable is refused rather than ignored; a defaulted one is not |
| `--gcs-endpoint` |  | `https://storage.googleapis.com` (resolved at startup) | Replaces `https://storage.googleapis.com` under `--store gcs`, for an emulator. Plain `http://` is accepted only for a loopback host. Part of the backend identity `store qualify` records |
| `--parquet-profiles` | `RAVEL_PARQUET_PROFILES` | none | Path to the external credential profile file (ADR-2040 decision D1), the JSON list of named profiles `tenant parquet-grant add` resolves `--profile` against. ravel-server reads the same file, from its own `--parquet-profiles` flag, to read Parquet tables' files. A top-level flag, given before the subcommand, like the tenant-hash flags |
| `--s3-access-key` | `RAVEL_S3_ACCESS_KEY` | none |  |
| `--s3-allow-http` | `RAVEL_S3_ALLOW_HTTP` | off | Accept a plaintext `http://` `--s3-endpoint` whose host is not loopback. The S3 client's `allow_http` follows the endpoint's scheme, and a plaintext endpoint on the network carries every object this command writes and reads, plus the credentials signing those requests, in the clear; the command refuses that combination unless this flag says the operator meant it. A loopback `http://` endpoint (the local RustFS every development launcher here points at) needs no flag, and an `https://` endpoint is unaffected. Same flag, env var, and rule as ravel-server's |
| `--s3-auth` | `RAVEL_S3_AUTH` | `static` | Where `--store s3` gets its credentials (ADR-0106). `static` (the default) is unchanged behavior: `--s3-access-key` and `--s3-secret-key` are both required. `instance-role` drops that requirement and fetches short-lived credentials from the EC2 instance metadata service instead; combining it with any inline credential flag is refused rather than resolved by precedence |
| `--s3-bucket` | `RAVEL_S3_BUCKET` | none |  |
| `--s3-credentials-file` | `RAVEL_S3_CREDENTIALS_FILE` | none | Path to a JSON file of `{access_key_id, secret_access_key, session_token}` that an external process rotates on disk (ADR-0072 decision 1). Read once at construction (an unreadable or malformed file is an error) and re-read lazily on the request path when its mtime changes. Wins over the inline key flags. Only meaningful under `--s3-auth static` |
| `--s3-endpoint` | `RAVEL_S3_ENDPOINT` | derived | Base URL `--store s3` sends requests to. Unset, it is AWS's regional endpoint for `--s3-region`, `https://s3.<region>.amazonaws.com` |
| `--s3-instance-metadata-endpoint` | `RAVEL_S3_INSTANCE_METADATA_ENDPOINT` | `http://169.254.169.254` (resolved at startup) | Base URL of the EC2 instance metadata service, used only under `--s3-auth instance-role` (ADR-0106). Unset uses the AWS link-local address; a value redirects IMDS for tests and unusual deployments |
| `--s3-region` | `RAVEL_S3_REGION` | `us-east-1` (resolved at startup) |  |
| `--s3-request-stored-checksum` | `RAVEL_S3_REQUEST_STORED_CHECKSUM` | `true` | Ask the endpoint to return the checksum it stored at upload (`x-amz-checksum-mode: ENABLED`), so a whole-object read is verified against it before the bytes are used. On by default; pass `--s3-request-stored-checksum=false` for an endpoint that rejects the header, and every whole-object read is then served unverified. Same flag, default, and env var as ravel-server's |
| `--s3-secret-key` | `RAVEL_S3_SECRET_KEY` | none |  |
| `--s3-session-token` | `RAVEL_S3_SESSION_TOKEN` | none | Temporary AWS session token paired with `--s3-access-key` / `--s3-secret-key` for STS-issued credentials (ADR-0072 decision 1). Ignored when `--s3-credentials-file` is set: the file wins. Only meaningful under `--s3-auth static` |
| `--s3-upload-integrity` | `RAVEL_S3_UPLOAD_INTEGRITY` | `crc64nvme` | Server-verified checksum every `--store s3` PUT carries. `crc64nvme` (the default) attaches `x-amz-checksum-crc64nvme` and `sha256` attaches `x-amz-checksum-sha256`: the endpoint verifies the body against it, rejects a PUT whose bytes do not match, and stores the checksum with the object. `off` attaches none. An endpoint that does not support the header fails the first write; `off` is the remedy there, at the cost of unverified commit records. Same flag, values, default, and env var as ravel-server's |
| `--store` |  | `memory` (resolved at startup) | Which object store to run against. Unset means `memory`, the empty in-process store: a walk-shaped command over tenant data then reports `store: memory (default)` in its header, and refuses a walk that reaches no data at all rather than reporting zero counters at exit 0. An explicit `--store memory` keeps that zero-count report |
| `--tenant-hash-key-file` |  | none | Path to the bucket's 32-byte deployment key (64 hex characters or 32 raw bytes), needed to address a v2-keyed bucket's tenant prefixes. `cluster status` also verifies gateway process records with it |
| `--tenant-hash-unkeyed` |  | off | Assert the bucket is v1-unkeyed. An unkeyed or absent marker resolves to v1 without this, but it makes the expectation explicit; mutually exclusive with --tenant-hash-key-file |

## segment

Inspect an RSEG segment (trailer, footer, sections, series count)

_No flags._

### segment inspect

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `<PATH>` |  | required | Local file path or object store key |

## rlog

Inspect an RLOG log segment (footer, sections, skip index, directories)

_No flags._

### rlog inspect

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `<PATH>` |  | required | Local file path or object store key |

### rlog footprint

Attribute every stored byte of RLOG objects to section, column and encoding. Reads each object's trailer, footer, FIELD_DIR and PAGE_DIR by range, never its page bodies

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--json` |  | off | Print the report as one JSON document |
| `--shards` |  | `4` | Shard count for the `--tenant` catalog resolve |
| `--tenant` |  | none | Measure every logs data object the catalog resolves for this tenant over all time (live L0 flush and L1 compacted segments) |
| `<OBJECTS>` |  | none | Local file paths or object store keys to measure |

## rspan

Inspect an RSPAN span segment (footer, sections, skip index)

_No flags._

### rspan inspect

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `<PATH>` |  | required | Local file path or object store key |

## commit

Fetch and decode a commit record

_No flags._

### commit decode

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `<KEY>` |  | required | Local file path or object store key |

### commit decode-compaction

Decode and print a CompactionRecord (proto)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `<KEY>` |  | required | Local file path or object store key |

### commit decode-tombstone

Decode and print a RetentionTombstone (proto)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `<KEY>` |  | required | Local file path or object store key |

### commit reconstruct

Reconstruct lost L0 commit records for one shard from the record-less data objects' own footers (ADR-0058 decision 2). Scoped to a single (tenant, signal, shard) to bound blast radius. Writes CreateIfAbsent only, never overwrites or deletes an existing record; exits nonzero if any candidate failed

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--shard` |  | required |  |
| `--signal` |  | required |  |
| `--tenant` |  | required |  |

## catalog

List commit records via the catalog

_No flags._

### catalog list

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--hours` |  | `1` | How many hours back from now to list commit records for |
| `--json` |  | off | Print the resolved metrics segments as JSON lines, one JSON document per line and per segment (key, level as "L0" or "L1", shard, ingest hour bucket, object size and event bounds), instead of the text lines; the store header goes to stderr |
| `--shards` |  | `4` |  |
| `--tenant` |  | required |  |

### catalog fold

One-shot catalog fold for one (tenant, signal)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--batch-entries` |  | `250000` | With `--rebuild-key-index`, the entry total one HEAD publish covers: a batch is the longest run of the remaining unindexed parts whose entries stay at or below this, and at least one part, so a part larger than it is a batch of its own. At least 1 |
| `--field` |  | derived | With `--rebuild-key-index`, rebuild only this field. Refused unless the tenant declares it (`trace_id` for spans; a logs tenant's key-index columns, and `trace_id` when trace-id indexing is on). Unset, every declared field is rebuilt |
| `--json` |  | off | Print the full `FoldReport` (with `--rebuild-key-index`, the `KeyIndexRebuildReport`) as JSON instead of the human-readable text report. Either form carries every counter on the report |
| `--key-index-build-max-pairs` |  | `8000000` | The most (entry, key8) pairs, read and carried from previous parts' leaves, one pass of a part's leaf build holds (ADR-3692 decision 5). On `--signal metrics`, unless `--no-metrics-label-index` is passed, the fold also holds up to N more: the LABEL_DICT pairs of objects its name postings fetched whole, only for parts it builds a leaf for, each part's released once its leaf is built; an object over that allowance is read by range instead. Each field the build indexes gets a share, max(1, N / fields). A field over its share is built in passes over disjoint key8 ranges, each pass holding the whole key8s that fit, re-reading the sections it needs and closing its leaf slices before the next; one key8 is never split, so one over the share is held whole. A pass holds at most max(share, largest key8 run) + 1 pairs per field, pinned by the catalog test every_pass_holds_at_most_its_share_open_slice_included; about 88 B a one-block pair is an upper-bound estimate. The leaves equal a build from scratch at the same budget. At least 1. Refused with `--no-key-index-leaves`, which turns off the build it bounds. With `--rebuild-key-index` it is the repair's budget, which builds in the same passes |
| `--key-index-leaves` |  | off | Build per-part key-index leaves (ADR-2707 decision 4) in this fold. This is the default (issue #3927), so the flag changes nothing and is kept so existing command lines still run; it cannot be combined with `--no-key-index-leaves`. With the build on, the fold seals a part at every UTC day boundary (ADR-3939 decision 1), and the spans `trace_id` lookup reads the leaves where they exist (tier 2); every part the fold re-encodes has each new entry's KEY_IDX section read by ranged GET, up to three GETs per entry, and a re-encoded part, such as the tail on every fold that advances the watermark, carries instead the entries covered by the leaves of the previous parts it overlaps, by one GET per leaf slice its build fetches, and reads again each entry those leaves left uncovered. Applies to `--signal spans`, to a logs tenant that declares a key-index column or turns on trace-id indexing, and to `--signal metrics` unless `--no-metrics-label-index` is passed; metrics with it ignores it |
| `--key-index-repair-hold-bytes` |  | derived | With `--rebuild-key-index`, the most KEY_IDX section bytes the repair keeps for one part across that part's passes, so a kept entry costs its footer and section GETs once instead of once per pass. Entries are kept in part order until the next one would pass this; the rest are read in every pass. (Each kept section is also charged to the catalog's memory budget, which this command leaves unlimited, so the cap alone bounds what is kept.) A part's sections are released when its build ends. 0 keeps none. Unset, it is 2,000,000,000 less 88 B for each pair of `--key-index-build-max-pairs` (1,296,000,000 at the default 8,000,000; 0 from 22,727,273), so the kept sections and the pairs at the 88 B upper-bound estimate fit 2 GB together. Metrics LABEL_DICT sections are never kept. The report gives the cap, the entries kept and the peak bytes kept |
| `--max-flush-lifetime` |  | `1h` (resolved at startup) | Override the fold's `max_flush_lifetime` (humantime duration, e.g. `30m`, `0s`; the same grammar and unit as the `maintain compact-bucket` / `compact-tenant` flag and ravel-server's `--gc-max-flush-lifetime`). An hour seals only at its end plus this plus the clock-skew allowance plus the fold safety margin, so a freshly finished load waits over an hour before its last hours can be folded; lowering this seals them sooner. The flag asserts that no writer is still flushing, not that this host's clock is exact: the clock-skew allowance and the fold safety margin keep their defaults. UNSAFE under a live writer: later folds keep an hour this fold sealed early open to late commits only until their own seal margin passes it, so a commit record published into it after that, or with no such fold running before then, is not picked up by a later fold, whose reconcile window re-lists hours below the watermark but skips a bucket holding only level-0 commit records. The default is the safe 1h; use this only for a tenant known quiescent, such as one whose bulk load has finished and whose writer process has exited |
| `--metrics-series-index` |  | off | Turn on the metrics series index (ADR-4146 decision 2). With `--signal metrics`, a fold with the key-index leaf build and the `label_value` leaf on also builds three fields for every part it re-encodes: `series_label`, `series_class` and `class_objects`, from each object's SERIES_IDS and stored label sets, at leaf format version 3. An object the fold's name postings fetched whole is read from those bytes, an entry a previous part's series leaves cover is carried from them, and any other entry costs a footer suffix GET (a second footer GET when the footer is larger than the 8 KiB suffix) and one GET of its catalog sections. A part whose three fields would pass `--metrics-series-index-max-ratio-ppm` of its objects' bytes (10,000 ppm, 1%, by default) gets none of them (`metrics_series_index_parts_over_cap`). While any metrics erasure request is pending, no series leaf is built. With `--rebuild-key-index` it attaches the three fields to every part that lacks them (`series_index_parts_over_cap`). Off by default. Refused with `--no-metrics-label-index`. Refused before the fold or rebuild starts on a store that holds `sys/compat`, since no active version there admits leaf format version 3 (issue #4545) |
| `--metrics-series-index-max-ratio-ppm` |  | `10000` | The byte cap on the three series fields of one part together, in parts per million of the summed bytes of the part's objects: a part whose three fields would pass it gets none of them. Default 10,000 (1%); from 1 to 1,000,000 (a cap equal to the part's objects' bytes). Applies to the fold and to `--rebuild-key-index`. Refused without `--metrics-series-index`, whose build it caps. A later fold or rebuild at a lower cap leaves a part's series fields as they are until a fold re-encodes that part, which applies its own cap |
| `--no-key-index-leaves` |  | off | Turn off the key-index leaf build in this fold. The resolved switch: on unless this flag is passed. A switch-off fold over a HEAD whose parts already carry leaf refs re-partitions the tenant's history by entry count, drops the refs of every part it re-encodes, reports `key_index_switch_off_over_leaves` and logs a warning; the next switch-on fold rebuilds every day's leaves (ADR-3939 decision 4). Every process that folds a tenant (the ravel-server maintain tier, any on-demand fold, this command) must therefore agree on the switch |
| `--no-metrics-label-index` |  | off | Turn off the metrics `label_value` leaf. By default, with `--signal metrics`, a fold (unless `--no-key-index-leaves` is passed) or `--rebuild-key-index` builds that leaf (ADR-3694 decision 2 and its Stage 1 acceptance amendment): every label name and value in each object's LABEL_DICT, keyed by key8_str at block 0, so a probe names the objects holding a string. Each entry read by range costs a footer suffix GET (a second footer GET when the footer is larger than the 8 KiB suffix) and one LABEL_DICT range GET, in every pass of a fold's or a rebuild's build. A fold reads none for an entry whose object its name postings fetched whole and it holds within the `--key-index-build-max-pairs` allowance, and none for an entry a re-encoded part carries from the leaves of an overlapping previous part, which costs one GET per previous leaf slice a build fetches, each held until the build's passes move past it; an entry those leaves left uncovered is read by range. A part whose leaves would pass 1% of its objects' bytes gets no leaf (`metrics_label_index_parts_over_cap`). While any metrics erasure request is pending, no metrics leaf is built (`metrics_label_index_parts_erasure_gated`). A fold with `--no-key-index-leaves` builds no leaf, and this flag changes nothing there. With it a metrics rebuild is refused |
| `--rebuild-key-index` |  | off | Instead of folding, attach key-index leaves to the parts already in HEAD that lack a ref for a declared field (ADR-2707 decision 4, "Lifecycle"; docs/catalog-and-mvcc.md "Rollout"). Each such part is read once and each of its entries costs the fold's ranged KEY_IDX reads (two GETs, three when the footer is larger than the 8 KiB suffix) in every pass of the part's build: one pass unless a field's pairs pass its share of `--key-index-build-max-pairs`, as in a fold's build. An entry whose section the repair keeps (`--key-index-repair-hold-bytes`) is read in the first pass only. No part is re-encoded and no part, `.csnap` or `.cstat` is written. Publishes HEAD once per batch (`--batch-entries`), so an interrupted run keeps every earlier batch and a rerun skips the parts they indexed; a part with an entry whose ranged GET failed gains no ref and is read again by a rerun (`parts_deferred`). Refuses `--key-index-leaves` and `--no-key-index-leaves`: the rebuild builds leaves whatever the fold switch, holds no claim and seals no hour, so `--writers-stopped` changes nothing here. Applies to `--signal spans`, to a logs tenant that declares a key-index field (a logs tenant that declares none is refused), and to `--signal metrics` (refused with `--no-metrics-label-index`), where the ranged reads are of LABEL_DICT instead of KEY_IDX |
| `--refold-from-hour` |  | none | With `--refold-to-hour`, the first of the ingest hours this fold re-lists: an inclusive range of ingest-hour buckets (hours since the Unix epoch, as `maintain compact-tenant --from-hour` takes). Use it after a compaction or rewrite in an hour outside the fold's reconcile window when no process runs the scheduled fold: until a fold re-lists that hour, HEAD keeps naming the superseded inputs and the superseded-input sweep keeps them. A range of more than 168 hours, the per-fold cap of the re-fold pass, is refused before the store is read: split it into runs of at most 168 hours. A reversed range, or one ending after the current hour, is refused the same way. The report adds five lines after `refold_hours_reconciled`, and `--json` the same five keys. `refold_hours_asked`: the hours in the range. `refold_hours_relisted`: the requested hours this fold re-listed; on a first fold or a rebuild, every one at or below `watermark_hour`; on a fold that advances the watermark, those its re-fold pass re-listed plus every one from 26 hours below the previous watermark through the new one, which that fold lists anyway, even an hour no snapshot entry names; on any other fold, those its re-fold pass re-listed. `refold_hours_not_named`: on a fold that advances the watermark, the requested hours below that window its re-fold pass did not re-list because no snapshot entry names them, so there is nothing to re-list; when `frontier_hours_reconciled` is above 0 it also counts requested hours the retention frontier pass listed, which are re-listed already. `refold_hours_unsealed`: the requested hours above `watermark_hour`, which the seal margin has not passed. `refold_hours_not_advanced`: on a fold that does not advance the watermark, every requested hour at or below `watermark_hour` its re-fold pass did not re-list: the hours an earlier `--writers-stopped` fold holds open, which that pass leaves out, and the hours no snapshot entry names, which such a fold cannot tell apart from held ones. Such a fold runs that pass over every other requested hour, loading the whole snapshot to do so, and writes a HEAD at the same watermark only when that changes the snapshot. A requested sealed hour no entry names therefore exits 3 on such a fold. A later run whose fold advances the watermark counts that hour in `refold_hours_relisted` when it is at most 26 hours below the previous watermark and in `refold_hours_not_named` otherwise, and neither exits 3. When `refold_hours_unsealed` or `refold_hours_not_advanced` is above 0 the command prints the report and exits 3: the fold itself succeeded and HEAD is published, and the same command run again later re-lists those hours (unsealed ones once the seal margin passes them; not-advanced ones once its fold can advance the watermark, normally within the hour, and after a `--writers-stopped` fold once the seal margin passes the watermark that fold raised). When every requested hour is re-listed or not named it exits 0 |
| `--refold-to-hour` |  | none | With `--refold-from-hour`, the last ingest hour this fold re-lists, inclusive; a range of more than 168 hours is refused. See `--refold-from-hour` for the five report lines, exit 3 and exit 0 |
| `--retention-default` |  | none | The deployment-default retention window for this fold (humantime duration, e.g. `30d`, `720h`; the same grammar as ravel-server's `--retention-default`), used when the tenant's durable config record carries no `retention_ns` of its own, which wins when set. With a window, the fold's frontier reconcile also lists the snapshot-named hours at or approaching the retention frontier (now minus the window, plus the protection horizon), so it observes retention tombstones in hours outside its fixed reconcile window and drops their entries from HEAD. Unset, a tenant with no `retention_ns` gets no frontier reconcile. Must be greater than zero |
| `--shards` |  | `4` |  |
| `--signal` |  | `metrics` | Which signal's snapshot to fold. Defaults to metrics, so an existing invocation keeps its meaning |
| `--snapshot-part-max-entries` |  | `250000` (resolved at startup) | Override the most entries one snapshot part this fold writes may hold (default 250,000, `ravel_catalog::DEFAULT_SNAPSHOT_PART_MAX_ENTRIES`), for this invocation only. Parts still split at hour boundaries, so a small cap gives hour-ranged parts. At least 1. The report names the value used |
| `--tenant` |  | required |  |
| `--tenant-kms-config` | `RAVEL_TENANT_KMS_CONFIG` | none | Path to the per-tenant SSE-KMS file ravel-server reads from its own `--tenant-kms-config` (ADR-0062 decision 1): a TOML `[tenants]` table mapping tenant name to KMS key ARN. When the file names the command's `--tenant`, every data object this command writes under that tenant's `t/<tenant_hash>/` prefix is encrypted under that key. The tenant's key-epoch record `t/<tenant_hash>/enc` is a control record that only ravel-server's startup records a key in: when it is absent, or records a different current key, the command refuses before any write; start ravel-server with the file first. A tenant the file does not name is written under the bucket's default encryption, as ravel-server writes it. Requires `--store s3`. A dry run validates the file, reads the key-epoch record and refuses as the real run would, and writes nothing. Absent (the default): every write uses the bucket's default encryption |
| `--writers-stopped` |  | off | Seal through the hour this fold runs in, as well as every hour the seal margin seals. Asserts that no writer will publish into the current hour or any earlier one, so a load that has finished can be folded completely now instead of once the margin has passed its last hour. The fold's clock is not moved; the report's `seal_through_hour` names the hour applied. Combines with `--max-flush-lifetime`. UNSAFE under a live writer: later folds keep each sealed hour open to late commits only until the seal margin passes it, so a commit record published into a sealed bucket after that, or with no fold running before then, is not picked up by a later fold, whose reconcile window re-lists hours below the watermark but skips a bucket holding only level-0 commit records, and stays invisible to queries that carry no commit token until the HEAD is rebuilt. Use this only for a tenant known quiescent, such as one whose bulk load has finished and whose writer process has exited |

### catalog inspect

Decode and print HEAD and every referenced snapshot part for one (tenant, signal)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--entries` |  | off | Under each part's `stamps:` census line, print every decoded entry's identity (level, shard, ingest hour, writer id, epoch and sequence) and the data object key derived from it (`key=`, or `key=UNDERIVABLE(<reason>)` when the identity cannot form one), followed by its declared-column stamp lines: each wire entry with its min, max, null count, sum, wide sum and zero count, then `stamp: entries=<n> kept=<k>`, where kept counts the entries a reader keeps after validation. Not with `--json`, which reads HEAD alone |
| `--json` |  | off | Print HEAD and every part ref as one JSON document, from HEAD alone: no part object is fetched |
| `--signal` |  | `metrics` | Which signal's HEAD to decode. Defaults to metrics |
| `--tenant` |  | required |  |

### catalog verify

Re-list sealed commit records for one (tenant, signal) and diff against that signal's snapshot; exits nonzero if the snapshot mismatches sealed history. A missing snapshot is reported (nothing folded yet) and exits zero

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--signal` |  | `metrics` | Which signal's snapshot to verify. Defaults to metrics |
| `--tenant` |  | required |  |

## inspect

Inspect a standalone object by key or local path, outside the segment/rlog/rspan/commit/catalog families above

_No flags._

### inspect cstat

Decode a column-statistics (`.cstat`) object's envelope and header (ADR-0850/ADR-0942/ADR-1413), and report whether its declared `body_uncompressed_len` exceeds the decode ceiling, without ever decompressing the body

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `<KEY>` |  | required | Local file path or object store key |

### inspect kidx

Verify per-part key-index leaves (`.kidx`, ADR-2707 decision 4): decode every bucket frame and print every header field (the entry kind among them), the bucket-size distribution and, with `--entries`, every entry or, for a posting leaf, every posting. Several keys must be the slices of one (part, field): same identity, same uncovered entries, tiling the key space. A leaf or set that fails any check exits non-zero with the typed error and prints no report

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--entries` |  | off | Also print every entry: its bucket, key8, entry ordinal and block list; for a posting leaf, its bucket, key8 and values |
| `<KEYS>` |  | required | Local file paths or object store keys |

### inspect cidx

Read a count-index object (`.cidx`, ADR-5255) through the ranged reader path: one tail read, then the range the parse asks for. Prints the container version, kind and grammar version, the binding header, the OBJECTS list, META, the term count and every ranged read issued. For a store key, the key is rebuilt from the header's tenant, signal, shard, hour and input_set_hash and compared with the key given, segment by segment; with `--verify` the blake3 segment too, against the blake3 of the bytes read. A mismatch exits 3 naming the segment. A local file has no key: its binding is not checked against one, and the report says so. Exit codes: 0 done; 1 an I/O, store or other error; 2 a usage error; 3 corrupt (a crc32c or grammar check failed, or the header's binding differs from the key; typed reason printed); 4 incompatible (a container version, kind, grammar version, binding kind, column, token class or tokenizer this build does not read); 5 the whole object's blake3 differs from `--expect-blake3`. With `--json`, a failure with no report prints `{"error", "exit_code"}` instead

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--expect-blake3` |  | none | With `--verify`, the whole object's expected blake3 (64 hex digits), as a reference carries it |
| `--json` |  | off | Print the report as one JSON object |
| `--term` |  | none | Fold this word with the tokenizer, as `has_word` folds its argument (lowercased, cut to 64 bytes), look the folded term up, and print its df, rows_total and per-block row counts, or "no entry for" the folded term. A word that folds to no token or to more than one is a usage error |
| `--top` |  | none | Print the N terms with the highest df, ties by term bytes, with df and rows_total. Reads the whole DICT section |
| `--verify` |  | off | Read the rest of the object, report every section crc32c and run every whole-object check (each DICT block and payload) |
| `<KEY>` |  | required | Local file path or object store key |

## maintain

Run and inspect maintenance: compaction, sweep, retention, version audit

_No flags._

### maintain compact-bucket

Run one compaction pass over a single sealed bucket. A bucket with at least 64 MiB of input is first claimed (ADR-1029); if another process holds its claim, it is reported as ClaimSkipped with the holder and not merged

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--compaction-zstd-level` |  | `3` (resolved at startup) | The zstd level an RLOG compaction writes its L1 segments at. Higher levels store smaller segments for more compaction CPU; reads decode any level the same way. Refused outside 1..=22. Default 3 (the compactor default) |
| `--dry-run` |  | off | Compute the plan and report it, but write no L1 segments or record. Takes no compaction claim |
| `--hour` |  | required |  |
| `--l1-part-memory-target-bytes` |  | derived | The decoded record-heap size at which a merge closes an in-progress L1 segment (a split target, not a peak-memory bound: a span merge can overshoot it by a whole trace). Applies to log and span merges. Refused at 0. Unset, the log target is derived from the host's memory (MemTotal capped by a cgroup memory limit) less an overhead reserve (2 GiB from 8 GiB of memory up, below it a quarter of that memory but at least 256 MiB) and the 20 GiB merge cursor budget, divided by 8, capped at the part size the claim lease supports (1500 MiB at the default 300 s lease) and at 8 GiB, with a 256 MiB floor applied last; 256 MiB when the host memory cannot be read. A derived value also becomes the log stored-size cap unless --max-l1-part-bytes is given, so log parts close on this target. The span target, unset, is 256 MiB. Part boundaries depend on it, so two runs over one bucket cut the same parts only at the same value |
| `--late-commit-fence` |  | `on` | Whether a plan leaves out the commit records the store stamped at or after the bucket's late-commit cutoff (its hour's end plus the seal margin, ADR-4561), and waits for the store's clock to pass that cutoff plus 60 s. `on`, the default, makes every plan of a bucket name the same inputs. `off` plans from every listed commit record once the bucket seals: for a bucket whose commit records were all written after it sealed, such as one `commit reconstruct` rebuilt, which `on` leaves uncompacted. `on` refuses a `--max-flush-lifetime` other than the default: the cutoff is derived from it, and every maintainer of a store must use the same one |
| `--level1-workers` |  | derived | The level-1 worker count of a two-level RLOG merge (ADR-3853 D4): how many level-1 groups of one bucket merge at once, each under its share of the unit's memory ceiling. Omitted, it is derived per bucket, jointly with --level2-workers, from the bucket's share of the usable cores (ADR-3853 D5 amendment). compact-bucket's share is all usable cores; compact-tenant's is the usable cores divided by --bucket-concurrency, at least 1. Zero, or a value without --scratch-dir, is refused before any store call |
| `--level2-workers` |  | derived | The level-2 worker count of a two-level RLOG merge (ADR-3853 D5): how many of one bucket's level-2 ranges merge at once, each under its share of the unit's memory ceiling. Omitted, it is derived jointly with the level-1 count from the same core share. Never more workers run than the bucket has ranges, and a count whose level-2 read side does not fit the ceiling is refused. Zero, or a value without --scratch-dir, is refused before any store call |
| `--max-flush-lifetime` |  | `1h` (resolved at startup) | Override the compactor's `max_flush_lifetime` (humantime duration, e.g. `30m`, `0s`; the same grammar and unit as ravel-server's `--gc-max-flush-lifetime`). A bucket seals only at its hour's end plus this plus the clock-skew allowance, so lowering it seals buckets sooner. UNSAFE below the ingest path's real flush lifetime: a bucket a writer is still flushing into can then be sealed and compacted, and that writer's later-published object is missed by the compaction. The default is the safe 1h; use this only for a tenant known quiescent, such as one whose bulk load has finished. A value other than 1h needs `--late-commit-fence off` |
| `--max-l1-part-bytes` |  | derived | Bound the encoded/on-object bytes a log or metrics merge writes before it closes an L1 segment (the stored-size target). A log segment closes on whichever of this and the log memory target is reached first; a metrics segment closes on this, and also before a series would take it over the flagged provenance samples or runs the reader decodes in one part, and never reads the memory target; span merges do not read this. Refused at 0. Setting it sets the log and metrics caps together. Unset, the metrics cap is 256 MiB and the log cap follows the derived log memory target; an explicit --l1-part-memory-target-bytes above 256 MiB leaves the log cap at 256 MiB, so the log merge then runs exact-encode probes and can close a part on stored size |
| `--no-claim` |  | off | Take no compaction claim, for repair work when a claim is in the way. Safe between two compactions, because the compaction record's create-if-absent still decides which output is published, though the merge may duplicate one another maintainer is running. Against an erasure rewrite of the same bucket only the pre-publish re-list then fences the publish, which leaves a short window between the re-list and the record PUT |
| `--no-declared-stat-aggregates` |  | off | Withhold the declared-column stamp's sum and zero count (fields 6 to 8, ADR-4628 decision 8) from the logs compaction parts this run writes. The min, max and null count are still written. On an unfolded catalog, SUM, AVG and a `<> 0` count where 0 lies inside a part's min and max then scan those parts; on a folded one the `.cstat` statistics can still answer them. A setting of this run, not persisted: a later compaction of the same rows by a process that does not withhold writes the fields again, so every process that writes stamps must set it. Fields already written stay, and a record under an Object Lock keeps them until its retain-until (ADR-4628 question 6b). A logs run's report has a `declared_stat_aggregates:` line saying which it wrote; a metrics or spans run writes no stamp and warns on stderr that it ignores the flag |
| `--range-records` |  | `2500000` (resolved at startup) | Part-split setting for tests and benchmarks: the record quantum the published RLOG parts are cut into ranges at (ADR-3853 D5), 2,500,000 by default. It changes where parts are cut and which part indexes they take, on the single-level and two-level routes alike. Zero is refused before any store call |
| `--run-block-records` |  | `1024` (resolved at startup) | The records per block a level-1 run is written at (ADR-3853 D2), 1,024 by default. It changes the runs' blocks, and so what level 2 reads and holds per run. Zero, or a value without --scratch-dir, is refused before any store call |
| `--scratch-dir` |  | none | The local directory the two-level RLOG merge (ADR-3853) writes its level-1 runs under. It is a cache: each unit's runs go in their own subdirectory, wiped when the unit ends, and nothing durable is read from it. The first two-level merge locks `ravel-scratch.lock` in it for the life of the process and removes the unit subdirectories a dead process left; other files there are kept and count against --scratch-max-bytes. Each process needs its own directory: one another process holds is refused as ScratchLocked. Size it at about 1.3 times the input bytes of the largest bucket it merges: a unit is admitted only when that much is free, and is otherwise refused as ScratchHeadroom. compact-tenant merges --bucket-concurrency buckets through the one directory at once, so size it there at about 1.3 times the summed input bytes of that many of the largest buckets. Omitted, a bucket whose cursor merge would decode more than 16 rows per input record is refused as GeometryUnsupported |
| `--scratch-max-bytes` |  | none | A cap on the bytes --scratch-dir may hold, for a directory on a volume larger than its share. A two-level unit is admitted against the smaller of the volume's free bytes and this cap less the bytes already under the directory. A running unit whose next run write would take the directory past the cap stops before that write and is refused as ScratchHeadroom. Omitted, the volume's free bytes alone decide. Zero, or a value without --scratch-dir, is refused before any store call |
| `--shard` |  | required |  |
| `--signal` |  | required |  |
| `--tenant` |  | required |  |
| `--tenant-kms-config` | `RAVEL_TENANT_KMS_CONFIG` | none | Path to the per-tenant SSE-KMS file ravel-server reads from its own `--tenant-kms-config` (ADR-0062 decision 1): a TOML `[tenants]` table mapping tenant name to KMS key ARN. When the file names the command's `--tenant`, every data object this command writes under that tenant's `t/<tenant_hash>/` prefix is encrypted under that key. The tenant's key-epoch record `t/<tenant_hash>/enc` is a control record that only ravel-server's startup records a key in: when it is absent, or records a different current key, the command refuses before any write; start ravel-server with the file first. A tenant the file does not name is written under the bucket's default encryption, as ravel-server writes it. Requires `--store s3`. A dry run validates the file, reads the key-epoch record and refuses as the real run would, and writes nothing. Absent (the default): every write uses the bucket's default encryption |

### maintain compact-tenant

Compact every sealed bucket of a whole tenant signal: walk each shard's ingest hours and run the same per-bucket compaction `compact-bucket` runs, so an operator no longer has to guess the hour numbers or write a per-(shard, hour) shell loop. Each bucket with at least 64 MiB of input is claimed before its merge (ADR-1029); a bucket another process holds the claim on is reported as ClaimSkipped with the holder, counted in claim_skipped, and not merged

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--bucket-concurrency` |  | `1` | Number of buckets to compact CONCURRENTLY. Buckets are independent by construction (disjoint per-(shard, hour) input sets, separate content-addressed segments, separate CAS-published records), so the walk is embarrassingly parallel: N > 1 runs up to N buckets' compactions at once. Default 1, which is today's fully sequential behavior byte-for-byte (report line order included). Refused at 0 |
| `--compaction-zstd-level` |  | `3` (resolved at startup) | The zstd level an RLOG compaction writes its L1 segments at. Higher levels store smaller segments for more compaction CPU; reads decode any level the same way. Refused outside 1..=22. Default 3 (the compactor default) |
| `--dry-run` |  | off | Compute each bucket's plan and report it, but write no L1 segments or records. Takes no compaction claims |
| `--from-hour` |  | `0` (resolved at startup) | First ingest-hour bucket to consider, inclusive. Omitted, it is 0, so each shard's walk starts at its oldest present hour |
| `--input-read-concurrency` |  | `32` (resolved at startup) | Number of per-input reads a compaction keeps in flight at once (the commit-record GET and catalog load per input). Raise it to hide store round-trip latency on a many-input bucket; it never changes output bytes. Default 32 (the compactor default); values below 1 act as 1 |
| `--l1-part-memory-target-bytes` |  | derived | The decoded record-heap size at which a merge closes an in-progress L1 segment (a split target, not a peak-memory bound: a merge can overshoot it, e.g. by a whole trace on the RSPAN path, so size the host for path-specific overshoot). Lower it for smaller segments on a small host; raise it for fewer, larger segments. Applies to log and span merges. Refused at 0. Unset, the log target is derived from the host's memory (MemTotal capped by a cgroup memory limit) less an overhead reserve (2 GiB from 8 GiB of memory up, below it a quarter of that memory but at least 256 MiB) and the 20 GiB merge cursor budget (shared by the concurrent buckets), divided by 8 and by --bucket-concurrency, capped at the part size the claim lease supports (1500 MiB at the default 300 s lease) and at 8 GiB, with a 256 MiB floor applied last; 256 MiB when the host memory cannot be read. A derived value also becomes the log stored-size cap unless --max-l1-part-bytes is given. The span target, unset, is 256 MiB. The report prints each value, where it came from and which term bound it |
| `--late-commit-fence` |  | `on` | Whether a plan leaves out the commit records the store stamped at or after the bucket's late-commit cutoff (its hour's end plus the seal margin, ADR-4561), and waits for the store's clock to pass that cutoff plus 60 s. `on`, the default, makes every plan of a bucket name the same inputs. `off` plans from every listed commit record once the bucket seals: for a bucket whose commit records were all written after it sealed, such as one `commit reconstruct` rebuilt, which `on` leaves uncompacted. `on` refuses a `--max-flush-lifetime` other than the default: the cutoff is derived from it, and every maintainer of a store must use the same one |
| `--level1-workers` |  | derived | The level-1 worker count of a two-level RLOG merge (ADR-3853 D4): how many level-1 groups of one bucket merge at once, each under its share of the unit's memory ceiling. Omitted, it is derived per bucket, jointly with --level2-workers, from the bucket's share of the usable cores (ADR-3853 D5 amendment). compact-bucket's share is all usable cores; compact-tenant's is the usable cores divided by --bucket-concurrency, at least 1. Zero, or a value without --scratch-dir, is refused before any store call |
| `--level2-workers` |  | derived | The level-2 worker count of a two-level RLOG merge (ADR-3853 D5): how many of one bucket's level-2 ranges merge at once, each under its share of the unit's memory ceiling. Omitted, it is derived jointly with the level-1 count from the same core share. Never more workers run than the bucket has ranges, and a count whose level-2 read side does not fit the ceiling is refused. Zero, or a value without --scratch-dir, is refused before any store call |
| `--max-flush-lifetime` |  | `1h` (resolved at startup) | Override the compactor's `max_flush_lifetime` (humantime duration, e.g. `30m`, `0s`; the same grammar and unit as ravel-server's `--gc-max-flush-lifetime`). A bucket seals only at its hour's end plus this plus the clock-skew allowance, so lowering it seals buckets sooner. UNSAFE below the ingest path's real flush lifetime: a bucket a writer is still flushing into can then be sealed and compacted, and that writer's later-published object is missed by the compaction. The default is the safe 1h; use this only for a tenant known quiescent, such as one whose bulk load has finished. A value other than 1h needs `--late-commit-fence off` |
| `--max-l1-part-bytes` |  | derived | Bound the encoded/on-object bytes a log or metrics merge writes before it closes an L1 segment (the stored-size target). A log segment closes on whichever of this and the log memory target is reached first; a metrics segment closes on this, and also before a series would take it over the flagged provenance samples or runs the reader decodes in one part, and never reads the memory target; span merges do not read this. Refused at 0. Setting it sets the log and metrics caps together. Unset, the metrics cap is 256 MiB and the log cap follows the derived log memory target; an explicit --l1-part-memory-target-bytes above 256 MiB leaves the log cap at 256 MiB, so the log merge then runs exact-encode probes and can close a part on stored size |
| `--merge-cursor-budget-bytes` |  | derived | The merge cursor budget of EACH bucket, in bytes. It is never divided by --bucket-concurrency, and it is also the bucket's RLOG resident ceiling, so N concurrent buckets may hold N times it. The log part target derivation deducts N times it from the host's memory, so a large value makes log parts smaller. Unset, each bucket gets the 20 GiB default divided by N (7158278826 bytes at N=3; on one measured run, five of eight buckets of a one billion row tenant needed more). Refused at 0, and, when the host memory can be read, when N times it exceeds the host's memory less the overhead reserve. The report's merge_cursor_budget_bytes line prints the value each bucket runs with |
| `--no-claim` |  | off | Take no compaction claims, for repair work when a claim is in the way. Safe between two compactions, because each compaction record's create-if-absent still decides which output is published, though a merge may duplicate one another maintainer is running. Against an erasure rewrite of the same bucket only the pre-publish re-list then fences each publish, which leaves a short window between the re-list and the record PUT |
| `--no-declared-stat-aggregates` |  | off | Withhold the declared-column stamp's sum and zero count (fields 6 to 8, ADR-4628 decision 8) from the logs compaction parts this run writes. The min, max and null count are still written. On an unfolded catalog, SUM, AVG and a `<> 0` count where 0 lies inside a part's min and max then scan those parts; on a folded one the `.cstat` statistics can still answer them. A setting of this run, not persisted: a later compaction of the same rows by a process that does not withhold writes the fields again, so every process that writes stamps must set it. Fields already written stay, and a record under an Object Lock keeps them until its retain-until (ADR-4628 question 6b). A logs run's report has a `declared_stat_aggregates:` line saying which it wrote; a metrics or spans run writes no stamp and warns on stderr that it ignores the flag |
| `--range-records` |  | `2500000` (resolved at startup) | Part-split setting for tests and benchmarks: the record quantum the published RLOG parts are cut into ranges at (ADR-3853 D5), 2,500,000 by default. It changes where parts are cut and which part indexes they take, on the single-level and two-level routes alike. Zero is refused before any store call |
| `--run-block-records` |  | `1024` (resolved at startup) | The records per block a level-1 run is written at (ADR-3853 D2), 1,024 by default. It changes the runs' blocks, and so what level 2 reads and holds per run. Zero, or a value without --scratch-dir, is refused before any store call |
| `--scratch-dir` |  | none | The local directory the two-level RLOG merge (ADR-3853) writes its level-1 runs under. It is a cache: each unit's runs go in their own subdirectory, wiped when the unit ends, and nothing durable is read from it. The first two-level merge locks `ravel-scratch.lock` in it for the life of the process and removes the unit subdirectories a dead process left; other files there are kept and count against --scratch-max-bytes. Each process needs its own directory: one another process holds is refused as ScratchLocked. Size it at about 1.3 times the input bytes of the largest bucket it merges: a unit is admitted only when that much is free, and is otherwise refused as ScratchHeadroom. compact-tenant merges --bucket-concurrency buckets through the one directory at once, so size it there at about 1.3 times the summed input bytes of that many of the largest buckets. Omitted, a bucket whose cursor merge would decode more than 16 rows per input record is refused as GeometryUnsupported |
| `--scratch-max-bytes` |  | none | A cap on the bytes --scratch-dir may hold, for a directory on a volume larger than its share. A two-level unit is admitted against the smaller of the volume's free bytes and this cap less the bytes already under the directory. A running unit whose next run write would take the directory past the cap stops before that write and is refused as ScratchHeadroom. Omitted, the volume's free bytes alone decide. Zero, or a value without --scratch-dir, is refused before any store call |
| `--shards` |  | derived | Shard count to walk (shards `0..N`). Omitted, it is read from the tenant's durable shard-count provisioning record; given together with a record, the two must agree. With neither flag nor record the command errors, naming the tenant |
| `--signal` |  | required |  |
| `--tenant` |  | required |  |
| `--tenant-kms-config` | `RAVEL_TENANT_KMS_CONFIG` | none | Path to the per-tenant SSE-KMS file ravel-server reads from its own `--tenant-kms-config` (ADR-0062 decision 1): a TOML `[tenants]` table mapping tenant name to KMS key ARN. When the file names the command's `--tenant`, every data object this command writes under that tenant's `t/<tenant_hash>/` prefix is encrypted under that key. The tenant's key-epoch record `t/<tenant_hash>/enc` is a control record that only ravel-server's startup records a key in: when it is absent, or records a different current key, the command refuses before any write; start ravel-server with the file first. A tenant the file does not name is written under the bucket's default encryption, as ravel-server writes it. Requires `--store s3`. A dry run validates the file, reads the key-epoch record and refuses as the real run would, and writes nothing. Absent (the default): every write uses the bucket's default encryption |
| `--to-hour` |  | derived | Last ingest-hour bucket to consider, inclusive. Omitted, it is the current hour |

### maintain sweep

Run one sweep pass (orphan GC, superseded, unreferenced segments) over a shard

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--dry-run` |  | off | Compute the eligible set and report it, but delete nothing |
| `--override-orphan-breaker` |  | off | Force exactly one overridden pass through a tripped mass-orphan circuit breaker (ADR-0048 decision 4). The breaker never auto-resumes; this is the only way to clear it, and only for this one invocation |
| `--shard` |  | required |  |
| `--signal` |  | required |  |
| `--tenant` |  | required |  |

### maintain status

Report a bucket's maintenance state (read-only; no --dry-run needed)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--hour` |  | required |  |
| `--shard` |  | required |  |
| `--signal` |  | required |  |
| `--tenant` |  | required |  |

### maintain backlog

Report row-level L0 compaction backlog per (shard, hour) from the commit and compaction records (read-only: LIST and GET only). An hour is sealed once a compactor may plan it: past its late-commit cutoff plus the 60 s settle allowance (ADR-4561)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--cache-file` |  | none | A local JSON file mapping each record key to the counts read from it. Records are immutable, so a repeat run GETs only records not in the file; keys no longer listed are dropped from it |
| `--from-hour` |  | `0` (resolved at startup) | First ingest hour to report, inclusive. With neither hour flag, every hour that has an L0 commit record is reported |
| `--get-concurrency` |  | `32` | Record GETs kept in flight at once |
| `--json` |  | off | Emit the report as JSON |
| `--now-ns` |  | derived | The clock the report is evaluated at, in unix nanoseconds. Unset, it is the host's wall clock |
| `--signal` |  | `logs` (resolved at startup) | The signal to report. Defaults to logs; an empty report names the signal it looked at |
| `--tenant` |  | required |  |
| `--to-hour` |  | `4294967295` (resolved at startup) | Last ingest hour to report, inclusive |

### maintain copy-census

Run the RLOG copy census over one sealed, not yet compacted logs bucket (read-only: LIST and GET only). The inputs are the on-time commit records' data objects, in the compactor's canonical order. Refuses an unsealed hour, one with no on-time commit record, and one whose listing holds a tombstone, a compaction record or a rewrite record

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--hour` |  | required | The bucket's ingest hour, in hours since the unix epoch |
| `--json` |  | off | Emit the report as JSON |
| `--min-block-rows` |  | `1024` | A block with fewer rows is not copyable (rule f) |
| `--now-ns` |  | derived | The clock the seal check uses, in unix nanoseconds. Unset, it is the host's wall clock |
| `--shard` |  | required | The bucket's shard |
| `--signal` |  | required | Only `logs` has RLOG buckets; any other signal is refused |
| `--tenant` |  | required |  |
| `--what-if` |  | off | Also read every input's BLOCKS section and report the what-if tables and `stream_order`; without it both are null |

### maintain audit-versions

Audit live on-object format versions for a tenant (metrics, logs and spans), and classify each recorded format floor; exits nonzero on a contradicted one

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--shards` |  | `4` |  |
| `--tenant` |  | required |  |

### maintain migrate

Migrate a (tenant, signal, format family) up to a target format version, then raise its recorded format floor once a fresh re-audit confirms nothing below the target survives. Resumable and bounded: re-run to resume from the durable cursor after a budget stop. The re-audit already excludes a bucket's pre-rewrite commit records once that bucket has been rewritten (they are dead, sweepable leftovers, not stragglers), so a clean run converges and raises the floor in one invocation with no interleaved `sweep` needed. A refused raise ("FOUND STRAGGLERS") therefore means genuine below-target live data (e.g. still-unsealed or newly landed); re-run migrate once it has settled

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--body-paths` |  | off | Give stored log objects a typed column for each body path the tenant declares (`body-path declare`, ADR-5699 decision 7), instead of raising a format version. The run reads the declaration once, walks every logs bucket, reads the footer of each object the bucket serves, and rewrites a bucket when one of them lacks a declared path under its declared type. Logs only. Needs the global `--tenant-hash-key-file`, and is refused with exit 5, before it lists anything, unless `sys/compat` has `rlog` active at 6. Not with `--target-version`, `--family` or `--count-index-build`. A tenant that declares no path exits 0 with nothing done. A bucket whose objects are already compacted is rewritten only with `--reencode-compaction-parts`, which this flag does not turn on. A bucket it leaves is a `skipped:` line with its reason; the run exits 1 when one was left for an object this build cannot read or rewrite. `--budget-records` counts the L0 records of the buckets it rewrote. It keeps no cursor and raises no floor: after a budget stop the next run starts from the first bucket and passes the finished ones at the price of their footer reads. `--dry-run` reports each bucket the run would rewrite and writes nothing |
| `--budget-records` |  | `0` | Maximum L0 records to migrate this invocation before persisting the cursor and returning (0 = unlimited; drain the whole walk) |
| `--count-index-build` |  | `false` | Build and publish the logs count index of each output `--reencode-compaction-parts` re-encodes (ADR-5255 decision 8). Off by default: a re-encoded output then has no index and counts over it are scanned. Needs `--reencode-compaction-parts` and the global `--tenant-hash-key-file`, and is refused without either. The run reads `sys/compat` and builds only when `didx` is active at 1 and `compaction-record` is active at 3; otherwise it prints `count index build off: <reason>` and re-encodes without an index. A `sys/compat` it cannot read refuses the run before it migrates anything: a transient error is retried, with no attempt started more than 15 s after the first; any other is not. Where it builds, the re-encodes run under the store's compat policy, so the run is refused, with exit 5, unless the target version is the family's active write version, `--dry-run` included. A refusal at a bucket of the walk prints the report so far, then a `compat_refused:` line, and exits 5. A bucket the walk migrates from L0 gets no index from this switch. The report has one `reencoded_logs_output:` line per re-encoded output, saying whether its index was published or why not. The builder takes up to 160 MiB on top of the merge's memory. A metrics or spans run warns on stderr that it ignores the switch |
| `--dry-run` |  | off | Report what is below the target now, from a read-only re-audit, and write nothing: no migration, no re-encode, no claim, no cursor and no floor |
| `--family` |  | derived | Lowercase format-family identifier the floor is keyed by. Unset, it is the signal's canonical family (metrics=rseg, logs=rlog, spans=rspan) |
| `--late-commit-fence` |  | `on` | Whether a plan leaves out the commit records the store stamped at or after the bucket's late-commit cutoff (its hour's end plus the seal margin, ADR-4561), and waits for the store's clock to pass that cutoff plus 60 s. `on`, the default, makes every plan of a bucket name the same inputs. `off` plans from every listed commit record once the bucket seals: for a bucket whose commit records were all written after it sealed, such as one `commit reconstruct` rebuilt, which `on` leaves uncompacted |
| `--no-claim` |  | off | Take no bucket claims, for repair work when a claim is in the way. Each migration publishes a compaction record; against an erasure rewrite of the same bucket only the pre-publish re-list then fences that publish, which leaves a short window between the re-list and the record PUT |
| `--no-declared-stat-aggregates` |  | off | Withhold the declared-column stamp's sum and zero count (fields 6 to 8, ADR-4628 decision 8) from the logs parts this run writes, a migration's or a re-encode's. The min, max and null count are still written. On an unfolded catalog, SUM, AVG and a `<> 0` count where 0 lies inside a part's min and max then scan those parts; on a folded one the `.cstat` statistics can still answer them. A setting of this run, not persisted: a later compaction of the same rows by a process that does not withhold writes the fields again, so every process that writes stamps must set it. Fields already written stay, and a record under an Object Lock keeps them until its retain-until (ADR-4628 question 6b). A logs run's report has a `declared_stat_aggregates:` line saying which it writes; a metrics or spans run writes no stamp and warns on stderr that it ignores the flag |
| `--reencode-compaction-parts` |  | off | Re-encode a bucket whose one compaction record holds parts below the target: write the parts again at the current version and a version 2 compaction record that supersedes the old one. Every reader and maintainer in the fleet must already run a build that reads version 2 compaction records, and the release before the running one must read them too, so a one-release rollback stays safe: once one is written there is no rollback past a build that reads them. Sweep does nothing to the superseded record until the version 2 record is older than the protection horizon and no HEAD still names the superseded record's parts; the first sweep pass after that writes its unnamed-since marker, a pass at least the pinned-query window later deletes the record and its parts, and the format floor rises on the first migrate run after that. Off by default: such a bucket is then reported as reencode_blocked |
| `--shards` |  | `4` |  |
| `--signal` |  | required |  |
| `--target-version` |  | derived | Target format version to raise the floor to. Unset, it is the version this command writes for the signal |
| `--tenant` |  | required |  |
| `--tenant-kms-config` | `RAVEL_TENANT_KMS_CONFIG` | none | Path to the per-tenant SSE-KMS file ravel-server reads from its own `--tenant-kms-config` (ADR-0062 decision 1): a TOML `[tenants]` table mapping tenant name to KMS key ARN. When the file names the command's `--tenant`, every data object this command writes under that tenant's `t/<tenant_hash>/` prefix is encrypted under that key. The tenant's key-epoch record `t/<tenant_hash>/enc` is a control record that only ravel-server's startup records a key in: when it is absent, or records a different current key, the command refuses before any write; start ravel-server with the file first. A tenant the file does not name is written under the bucket's default encryption, as ravel-server writes it. Requires `--store s3`. A dry run validates the file, reads the key-epoch record and refuses as the real run would, and writes nothing. Absent (the default): every write uses the bucket's default encryption |

### maintain verify-custody

Re-verify the content-addressed chain for a tenant at rest (both signals): every live data object's content still hashes to the hash16 its key embeds, and every compaction record's referenced inputs still match. Read-only; no --dry-run (it never writes or deletes)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--shards` |  | `4` |  |
| `--tenant` |  | required |  |
| `--versioning-aware` |  | off | Also list noncurrent (prior) versions under the tenant's keys and report "deleted but recoverable as prior version" as a distinct anomaly class (ADR-0064 §7, S4-12). The ObjectStoreBackend contract exposes no versioned listing, so against a real backend this reports an honest gap rather than an anomaly |

## compat

Operate the retained-data compatibility contract `sys/compat` (ADR-4233): adopt a store at the baseline, activate a version, certify a reader retirement, and report the contract state. Every subcommand signs and verifies `sys/compat` under the global `--tenant-hash-key-file` deployment key. Exit codes: 0 done, 1 an error (a store fault, an exhausted CAS retry, a malformed value), 2 a usage error from argument parsing, 3 contradicted, 4 resumable but unfinished, 5 refused by a precondition

_No flags._

### compat init

Adopt the store at the baseline (ADR-4233 decision 1): run the census over every tenant and signal and, only on a clean result, create `sys/compat`. Refuses an unkeyed store, any object outside the baseline read set, and a store whose `sys/compat` already differs

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--baseline-major` |  | `0` | The baseline release the store is adopted at; v0.34.0, the baseline release, by default |
| `--baseline-minor` |  | `34` |  |
| `--json` |  | off | Emit the report as JSON |
| `--max-publish-lifetime` |  | `1h` | `P`, the longest a publish may run, recorded in `sys/compat` and only ever raised later (ADR-4233 decision 7). A humantime duration |

### compat activate

Activate a family's next write version (ADR-4233 decision 3), CASing the active version and the store-wide epoch up and fencing every provisioned bucket. The irreversible step is the first activation of a version some deployed binary cannot read, not the binary install

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--activated-by` |  | `operator` | The operator identity recorded in `activated_by` |
| `--alert-rule-tenant` |  | none | A tenant hash named by the alert rules file whose lease is parked on an rlog activation even before it holds an alert key. Repeatable |
| `--clock-skew-allowance` |  | `1m` | The deployment's clock skew allowance. A humantime duration |
| `--family` |  | required | The family to activate: rseg, rlog, rspan, a catalog family, a record family, didx, or rollup. Do not activate catalog-head at 3 or rollup at 1 on this build: nothing in it uses them, and neither can be undone |
| `--json` |  | off | Emit the report as JSON |
| `--pre-baseline-processes-terminated` |  | off | Attest that every pre-baseline (v0.33.x) process is terminated (ADR-4233 decision 4). Required; recorded in `activated_by` |
| `--version` |  | required | The version to activate, exactly one above the current active one |
| `--writer-roles-can-read-compat` |  | off | Attest that every writer role can read `sys/compat`, an IAM grant that must hold at every activation. Required; recorded in `activated_by`. Residual: a role not granted it keeps writing the baseline version to unprovisioned paths and to buckets it first touches after the activation |

### compat certify

Certify a class-A family's reader retirement (ADR-4233 decision 7): after the time gate and a strict census with trailer checks, write the certificate a reader-retiring release accepts. Refuses before the time precondition, reports a contradiction or a held member, and resumes a budget-stopped run from its cursor

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--budget-records` |  | none | Cap the (tenant, signal, shard) units one run covers; the run resumes from its cursor. Unset is no cap |
| `--clock-skew-allowance` |  | `1m` | The deployment's clock skew allowance, a humantime duration |
| `--family` |  | required | A class-A family: rseg, rlog or rspan |
| `--json` |  | off | Emit the report as JSON |
| `--max-flush-lifetime` |  | `1h` | `max_flush_lifetime` for the G_pre bound, a humantime duration |
| `--t-req` |  | `30s` | The store request timeout `T_req`, a humantime duration |
| `--version` |  | required | The version to certify; every member must be at or above it |

### compat verify

Run the late-write pass and report the contract state (ADR-4233 decision 7): for each class-A family with a certificate, GET the records landed since the watermark and set `contradicted` on a late write, then print every family's active version, epoch, fence-complete time, certificate, contradicted flag and watermark

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--clock-skew-allowance` |  | `1m` | The deployment's clock skew allowance, a humantime duration |
| `--family` |  | derived | Limit the late-write pass to one class-A family; any other family is refused. Unset, it runs for every class-A family that carries a certificate |
| `--json` |  | off | Emit the report as JSON |

### compat status

Print the contract state from `sys/compat` without running a pass: every family's active version, epoch, fence-complete time, certificate, contradicted flag and watermark

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--json` |  | off | Emit the report as JSON |

## cluster

See which servers form a deployment, from the bucket alone

_No flags._

### cluster status

Report the maintain and query workers, the gateway processes, who owns which unit, and the compaction claims, read from the bucket with no server running

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--claim-hours` |  | `72` | Name `--tenant`'s claims on this many ingest hours, counting back from the current one. A claim on an older hour is shown as `unidentified` |
| `--fragment-key-file` |  | none | The servers' `--fragment-key-file`, to verify query worker records with. Without it those records are shown as unverified |
| `--json` |  | off | Emit the report as JSON, in the shape of the server's `GET /api/v1/admin/cluster` |
| `--maintain-key-file` |  | none | The servers' `--maintain-key-file`, to verify maintain worker records with. Without it those records are shown as unverified |
| `--max-claim-gets` |  | `1000` | The most claims to read, one GET each. The report counts the recent claims it left unread |
| `--max-claim-pages` |  | `100` | The most LIST pages of the claims prefix to read. The report says so when it stopped there |
| `--tenant` |  | none | Also report which worker owns each metrics, logs and spans shard of this tenant, and name the tenant's claims. Without it `ownership` is `unavailable` with `needs_tenant` |

## store

Object store backend qualification (ADR-0050 section 6)

_No flags._

### store qualify

Run the conformance suite against the configured backend and, on a pass, record the outcome at `sys/qualification`

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--list-page-size` |  | `1000` | List page size to build the store with and declare to the conformance suite's listing probes. Defaults to the production S3 page size, so a default run proves a real continuation-token boundary is crossed; must match the store this command builds, so the cross-page probe judges a real pagination boundary rather than a mismatched, meaningless one. The upper bound is the number of objects a run would write: each listing probe puts the page size plus two scratch objects into the bucket, so a page size beyond a million is a typo that would fill a bucket, not a page size any backend serves |

### store verify-protection

Read the bucket's protection configuration and check it against the deployment's expectations: one line per condition, then a summary. Exits 0 only when every expected condition passes, 1 when any fails, and 2 when any could not be verified or the bucket's control plane could not be reached. A usage error (a missing or malformed flag) also exits 2, before anything is read, and so does a report that could not be written to stdout (a closed pipe excepted). `object-retention` is not checked by this command: it is printed as not checked and does not affect the exit code. Read-only. Under `--store gcs` or `--store azure` it refuses and exits 2 without a request: GCS bucket protection and Azure container protection are not checked

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--expect-replication` |  | off | Expect replication: `delete-marker-replication` must pass. Without it the condition is printed and does not affect the exit code |
| `--expected-noncurrent-days` |  | required | The noncurrent-version expiration, in days, the lifecycle rule covering `t/` must carry (`E_v`) |

### store inventory

Report the bytes and object counts at rest by state, key class, age and storage class. Read-only: the report is made from listing requests, and with `--with-deletion-state` from GETs of records too; on a large bucket those cost money. Building the store sends no request on S3 and GCS; on Azure it sends Get Account Information, as for any command that uses the store. States: `current`, `noncurrent`, `held`, `delayed` and `incomplete_upload`; one the command did not find out is printed as not available with the reason, and is `null` in JSON. `held` and `delayed` need `--with-deletion-state`, and `current` then leaves their objects out. `total` is the bytes and objects of every state row that has a figure, and of the objects whose state the flag left not known; `total.complete` in JSON, and `total complete` in the text form, say whether `noncurrent` or `incomplete_upload` is left out of it. Age is the time since the last-modified time, or since the start of an upload, in the bands [0, 1), [1, 7), [7, 30), [30, 90) and 90 or more days; a time in the future counts in the first band, and an entry with no time in a row of its own. Exits non-zero when the rows of a breakdown do not add up to the total, or when `--with-deletion-state` could not read a record that decides the state of an object, after printing the report

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--json` |  | off | Print the report as one JSON object instead of tables |
| `--prefix` |  | `""` | Inventory only the keys that start with this prefix, for example `t/<tenant_hash>/`. The default is the whole bucket |
| `--store-cost-profile` |  | none | TOML store cost profile, the file `ravel-server --store-cost-profile` reads. Its `storage_nanodollars_per_gib_month` table prices the bytes of each storage class. Without it the report has bytes and no dollars |
| `--with-deletion-state` |  | off | Also read, with GET, the records that hold an object or name it for deletion, and fill the held and delayed rows. The current row then leaves those objects out. The GETs are counted in the report. Needs a --prefix that covers whole tenants, or none. Exits non-zero when a record cannot be read, after printing which objects that leaves undecided |

### store probe-create

Measure how a second create of an object name fares while the first is open. Writes to the bucket and costs money: give it an empty bucket of its own. It refuses to start when the bucket holds a key under `t/` or `sys/`. Before the first upload it prints, to stderr, the bucket, the prefix, the arm, the rate and the most it may send. It deletes the single uploads that were stored as it goes, unless `--keep-objects` is given, and leaves the objects of the pairs, counted or not, and of the creates that were dropped or got no 2xx. Ctrl-C ends the run with the report of what there is. S3 and GCS only. Exit codes: 0, the counts decide; 1, they do not, which includes shares of the pairs that select no row, also when a 409 on GCS selects one, shares that are still open when the run ends, a 412 whose name could not be read, every run of the forced arm, a run with fewer pairs than were asked for or fewer than 100, and one that was interrupted; 3, the store broke the contract (two 2xx for one name, or a 412 with no object), which ends the run at once. In the late arm 0 means that `--late-count` dropped creates were followed for the whole 70 minutes, with no failed read that leaves a landing after 60 s open. An error ends the command with 1 too, with `Error:` on stderr and no report, and a usage error with 2

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--arm` |  | `natural` | Which of the three measurements to make |
| `--json` |  | off | Print the report as one JSON object instead of text |
| `--keep-objects` |  | off | Do not delete the single uploads that were stored |
| `--late-after` |  | `5s` | How long the request of an upload is open in the late arm before it is dropped. A wait for an access token before the request does not count |
| `--late-count` |  | `5` | Dropped creates the late arm follows |
| `--max-pairs` |  | `300` | Pairs the natural arm goes on to when the first 100 leave it open: the second request was over 1 s in fewer than 10 of them, and it was over 1 s in 6 or more, or ended within 0.3 s of the first create in at least 6 more than the control did. They are read over 300 |
| `--max-puts` |  | `1000000` | PUTs after which no more are sent, whatever the run has found |
| `--object-bytes` |  | `780000` | Bytes of each object. They do not compress. The forced arm needs more than 65536, which is what it holds back |
| `--overlap-after` |  | `1s` | How long the request of the first create of a pair is open before the second is sent, in the natural and the forced arm. A wait for an access token before the request does not count |
| `--pairs` |  | derived | Pairs to make. Omitted, 100 in the natural arm and 20 in the forced arm. Fewer than 100 do not decide. A pair whose second request or control was sent after the first create ended is not counted. The late arm makes none |
| `--prefix` |  | derived | Write under this prefix. Omitted, `probe/` and a run id. A missing trailing slash is added. Refused under `t/` and `sys/` |
| `--rate` |  | `50` | Uploads sent each second in the natural and the late arm, at least 25. An upload that hangs does not lower the rate |

## cost

What the object store costs, from files saved earlier (ADR-5559)

_No flags._

### cost ledger

Price the store requests between two scrapes of one ravel-server process, by task and operation, and give dollars per billion rows, per 1,000 queries and per retained GiB-month. Reads files only: it opens no store and sends no request. Exits non-zero, with no report, when a family it needs is missing, a series repeats, a counter is lower in the second scrape, a figure does not fit 64 bits, or a scrape file is larger than 64 MiB. The request cost is an upper bound: a request that the provider did not bill is priced too. With `--bill` the report also joins a billing export of the bucket. A bill that cannot be joined ends the command with no report, and an unexplained residual outside its band ends it with a non-zero exit code after the report

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--after` |  | required | The second scrape, of the same process, in a file of at most 64 MiB |
| `--before` |  | required | The first scrape: the body of `GET /metrics`, saved to a file of at most 64 MiB |
| `--bill` |  | none | A file of a billing export that holds the bucket: an AWS Data Export (CUR 2.0, hourly, resource ids included) as CSV, plain or gzip, of at most 256 MiB after decompression. Repeat it for each file of one delivery. The report then gives, per request tier, what was billed minus what the scrapes counted |
| `--bill-band-tier1` |  | none | The band of the unexplained residual of tier 1 (PUT, COPY, POST and LIST requests), in requests: two signed whole numbers, both inclusive. Needs `--bill`. Outside it the command exits non-zero, after printing the report |
| `--bill-band-tier2` |  | none | The same band for tier 2 (GET and HEAD requests). Needs `--bill` |
| `--bill-bucket` |  | none | The bucket to join, as `line_item_resource_id` spells it. Needs `--bill` |
| `--bill-contributor` |  | none | A part of a residual that you can explain: `tier1` or `tier2`, a signed whole number of requests and a text that says what they are. It is subtracted from the residual and printed. Repeatable. Needs `--bill` |
| `--bill-from` |  | none | The first hour of the bill to join, a whole UTC hour in RFC 3339 form. Needs `--bill` |
| `--bill-to` |  | none | The end of the window: the first hour that is not joined, a whole UTC hour in RFC 3339 form. Needs `--bill`. When both scrapes carry a time, both must lie in the window |
| `--inventory` |  | none | The output of `store inventory --json`. Without it the report has no storage figure |
| `--json` |  | off | Print the report as one JSON object instead of Markdown |
| `--mode` |  | derived | The process mode to report, as the `mode` label of the scrape spells it. Omitted, it is the one mode the scrapes hold; a scrape that holds more than one is refused |
| `--store-cost-profile` |  | required | TOML store cost profile, the file `ravel-server --store-cost-profile` reads. It prices the requests and, with a `storage_nanodollars_per_gib_month` table, the stored bytes |

## hold

Place, clear, and list legal holds (ADR-0048 decision 2): the only production mechanism to set a hold

_No flags._

### hold set

Place a legal hold, writing an immutable ADR-0040 audit record. Either `--scope` alone, or `--signal` together with `--shard` (the sugar, which writes all three `shard_hold_scopes` prefixes)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--reason` |  | `""` |  |
| `--scope` |  | none |  |
| `--shard` |  | none |  |
| `--signal` |  | none |  |
| `--tenant` |  | required |  |

### hold clear

Release a legal hold, writing an immutable ADR-0040 audit record. Same `--scope` or `--signal`/`--shard` sugar as `hold set`

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--scope` |  | none |  |
| `--shard` |  | none |  |
| `--signal` |  | none |  |
| `--tenant` |  | required |  |

### hold list

List a tenant's currently active legal holds

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--tenant` |  | required |  |

## erase

Submit and inspect selective (GDPR/CCPA subject) erasure requests (ADR-0064 decision 1). Runs under the Admin credential, the same operator-only posture as `hold`

_No flags._

### erase submit

Submit an immutable erasure request: a conjunction of exact-match label/attribute matchers plus an optional event-time window, and an optional free-text reason. Written `.dreq` with CreateIfAbsent; prints the assigned request_id. A request id is generated unless `--request-id` is given (supply it to retry a prior submit idempotently)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--ipcrypt-config` |  | none | IPCrypt policy TOML (ADR-2993), the file ingest ran with. A matcher whose key has a rule for `--signal` (metric keys matched by their sanitized form) carries the ciphertext instead of the address, one request per rule epoch (the current one and each retired one); several encrypted matchers submit one request per combination of epochs, at most 16. The matcher key is submitted as written. Every submit, with or without this flag, first compares the policy's fingerprint with the bucket's `sys/ipcrypt/policy` marker and refuses on a mismatch or when the marker cannot be read |
| `--matcher` |  | none | Exact-match predicate matcher `key=value`, repeatable; the request matches a record only when every matcher holds (logical AND). At least one `--matcher` or `--plaintext-matcher` is required |
| `--plaintext-matcher` |  | none | Matcher `key=value` for data written before the key's IPCrypt rule, repeatable: the value is submitted exactly as written, with no encryption and no epoch fan-out, and the erasure log stores it in the clear (a warning naming the keys goes to stderr). The key must have a rule in `--ipcrypt-config` for `--signal` (metric keys by their sanitized form), and the command is refused when an ordinary `--matcher` would be encrypted, since no record holds both a raw value and a ciphertext |
| `--reason` |  | `""` | Optional free-text operator reason |
| `--request-id` |  | derived | Reuse an explicit request id (UUID), to retry a prior submit idempotently under CreateIfAbsent. Omitted, a random one is generated. When the IPCrypt policy fans the submit out to several requests, this is the base id each request's id is derived from |
| `--signal` |  | required |  |
| `--tenant` |  | required |  |
| `--window-end-ns` |  | `0` | Optional exclusive event-time window end (unix ns) |
| `--window-start-ns` |  | `0` | Optional inclusive event-time window start (unix ns). Both bounds zero (the default) means no event-time restriction |

### erase status

Report an erasure request's state: pending (a `.dreq`, no `.done`), completed (a `.done`, with per-bucket dropped counts and any deferral cause), or unknown. Omit `--request-id` to list every request for the (tenant, signal)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--request-id` |  | none |  |
| `--signal` |  | required |  |
| `--tenant` |  | required |  |

### erase verify

Report what the catalog HEAD and the served set establish today for one erasure request, reading object storage only (ADR-5060 decision 5.4). Three checks, each with its own verdict: the request (its `.dreq` and `.done`); the served set (no served object is one the request's rewrites superseded, and every served object is a rewrite output that applied the request, ingested after the request, or outside its event window); and HEAD (no snapshot entry names an object the request's rewrites superseded). Anything with no evidence either way is unknown, with the reason; it is never reported verified

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--json` |  | off | Print the report as one JSON document with the same fields |
| `--request-id` |  | required |  |
| `--shards` |  | derived | The tenant's shard count for the served-set resolve. Omitted, it is the provisioning record's current ceiling; when both are present they must agree. A count below a shard HEAD or the completion names makes the served-set check unknown |
| `--signal` |  | required |  |
| `--tenant` |  | required |  |

## ipcrypt

IPCrypt pseudonymization (ADR-2993): encrypt or decrypt addresses under a tenant's key, and set the bucket's `sys/ipcrypt/policy` marker. Every subcommand reads the deployment key from the global `--tenant-hash-key-file`

_No flags._

### ipcrypt encrypt

Encrypt addresses under a tenant's key for one variant and epoch, printing one result per line. A value that is not an address prints unchanged, with a note on stderr

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--epoch` |  | `1` |  |
| `--tenant` |  | required |  |
| `--variant` |  | required |  |
| `<VALUES>` |  | required | The addresses, bare or in their `ip:port` forms |

### ipcrypt decrypt

Decrypt ciphertext renderings back to addresses under a tenant's key for one variant and epoch, printing one result per line. A value that is not an address rendering prints unchanged, with a note on stderr

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--epoch` |  | `1` |  |
| `--tenant` |  | required |  |
| `--variant` |  | required |  |
| `<VALUES>` |  | required |  |

### ipcrypt set-policy

Make the bucket's `sys/ipcrypt/policy` marker carry this policy's fingerprint: replace it with a CAS on the version just read, or create it when absent. A marker replaced between the read and the write fails the CAS and nothing is written. Restart every ingesting process with the new file afterwards

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--ipcrypt-config` |  | required |  |

## idem

Inspect an idempotency marker object (ADR-0051 section 5)

_No flags._

### idem inspect

Fetch and decode an idempotency marker by its exact object key (`t/<tenant_hash>/<signal>/idem/<keyhash32>.<ingest_hour>.idm`)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `<KEY>` |  | required | Object store key of the marker |

## agents

Ravel Agents (ADR-3331 decision 11): read agent state straight from the bucket, settle an effect through the server, start a development server, and scaffold a TypeScript starter project. Timer commands are not in this release

_No flags._

### agents dev

Start a development server on the compose RustFS store: bring RustFS up when the bucket does not answer, wait for the `createbucket` service, run `store qualify`, then start `ravel-server --agents` on loopback with a fresh token holding the agents, agents_worker and agents_admin capabilities for tenant `dev`, and print it. Refuses the memory store, an omitted `--store` included, before starting anything

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--compose-file` |  | `deploy/docker-compose/rustfs.yml` | The compose file that defines the `rustfs` and `createbucket` services |
| `--json` |  | off | Print the ready line as JSON |
| `--listen` |  | `127.0.0.1:4318` | HTTP listener for the server; refused unless loopback |
| `--listen-grpc` |  | `127.0.0.1:4317` | OTLP gRPC listener for the server; refused unless loopback |
| `--server-bin` | `RAVEL_SERVER_BIN` | `ravel-server` | The `ravel-server` binary to start; it must be built with the `agents` feature |

### agents scaffold

Write a TypeScript starter project into DIR by running the SDK's generator with node: one agent, a local tool fixture, generated client types and tests that need no API key. Refuses a DIR that exists and is not empty before running anything

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--json` |  | off | Print the directory and the generator's output as JSON |
| `--node` | `RAVEL_NODE` | `node` | The node binary that runs the generator (node 22) |
| `--scaffold-bin` | `RAVEL_SCAFFOLD_BIN` | `sdk/typescript/packages/agents/bin/ravel-agents-scaffold.js` | The generator script to run |
| `<DIR>` |  | required | Directory to create or fill; passed to the generator as given |

### agents list

List the tenant's agents from the bucket's agent directory, one bounded page at a time

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--cursor` |  | none | The `next_cursor` a previous page printed |
| `--json` |  | off | Print the page as JSON |
| `--limit` |  | `100` | Most agents to print; above 1000 is refused |
| `--tenant` |  | required | Tenant id (hashed under the bucket's pinned scheme) |

### agents inspect

Print an agent's HEAD from the bucket: state version, state, active turn, mailbox depth and timers. Needs no server

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--json` |  | off | Print the `state` route's body plus the HEAD fields as JSON |
| `--key` |  | none | The agent's key; with `--kind`, instead of the id |
| `--kind` |  | none | The agent's kind; with `--key`, instead of the id |
| `--tenant` |  | required | Tenant id (hashed under the bucket's pinned scheme) |
| `<AGENT>` |  | none | The agent id (32 hex characters), as `agents list` prints it |

### agents operation

Print an operation's status from its agent's HEAD in the bucket

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--json` |  | off | Print the `operation` route's body as JSON |
| `--tenant` |  | required | Tenant id (hashed under the bucket's pinned scheme) |
| `<HANDLE>` |  | required | The operation handle `send` or `call` returned |

### agents events

Print one page of an agent's events from the bucket, after a cursor

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--cursor` |  | `0` (resolved at startup) | The `next_cursor` a previous page printed; omitted reads from the first event |
| `--json` |  | off | Print the `events` route's body as JSON |
| `--key` |  | none | The agent's key; with `--kind`, instead of the id |
| `--kind` |  | none | The agent's kind; with `--key`, instead of the id |
| `--limit` |  | `100` | Most events to print; above 1000 is refused |
| `--tenant` |  | required | Tenant id (hashed under the bucket's pinned scheme) |
| `<AGENT>` |  | none | The agent id (32 hex characters), as `agents list` prints it |

### agents effects

Print every effect an agent's HEAD journals, from the bucket

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--json` |  | off | Print the `effects` route's body as JSON |
| `--key` |  | none | The agent's key; with `--kind`, instead of the id |
| `--kind` |  | none | The agent's kind; with `--key`, instead of the id |
| `--tenant` |  | required | Tenant id (hashed under the bucket's pinned scheme) |
| `<AGENT>` |  | none | The agent id (32 hex characters), as `agents list` prints it |

### agents reconcile

Settle an effect in doubt through the server: attach the result the operator confirmed, or authorize one more attempt. Needs a token with the agents_admin capability

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--attach-result` |  | none | The confirmed result, as JSON |
| `--attempt` |  | required | The attempt the decision is about |
| `--authorize-attempt` |  | off | Authorize the next attempt instead |
| `--json` |  | off | Print the `reconcile` route's body as JSON |
| `--token` | `RAVEL_AGENTS_TOKEN` | required | Bearer token with agents_admin |
| `--url` |  | `http://127.0.0.1:4318` | The server's HTTP root |
| `<EFFECT>` |  | required | The effect handle, as `agents effects` or `agents operation` prints it |

### agents destroy

Destroy an agent through the server: tombstone its current incarnation and print what the tombstone abandoned. Needs a token with the agents_admin capability

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--incarnation` |  | none | Destroy only if this is the current incarnation; otherwise the server answers agent_gone and nothing is destroyed. Omitted, the current incarnation is destroyed |
| `--json` |  | off | Print the `destroy` route's body as JSON |
| `--key` |  | required | The agent's key |
| `--kind` |  | required | The agent's kind |
| `--token` | `RAVEL_AGENTS_TOKEN` | required | Bearer token with agents_admin |
| `--url` |  | `http://127.0.0.1:4318` | The server's HTTP root |

## tenancy

Inspect the bucket's tenant-hash scheme marker (ADR-0050 section 3)

_No flags._

### tenancy show

Print the bucket's `sys/tenancy` marker: its scheme and, for a keyed bucket, the key fingerprint. With `--tenant-hash-key-file`, also derives that key's fingerprint and reports whether it matches the marker (the same wrong-key check the server makes at startup, offline)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--tenant-hash-key-file` |  | none | Optional 32-byte deployment key file (64 hex chars or 32 raw bytes) to verify against the marker's fingerprint |

### tenancy resolve

Hash a tenant id under the bucket's resolved scheme and print its object-store prefix (`t/<hash>/`) on stdout and nothing else (issue #1180): the one entry point for turning a tenant id into the prefix a bytes-summed total, a lifecycle rule, or an erasure check needs, instead of scraping it off a failure message. Exits nonzero when the bucket's marker is `v2-keyed` and the global `--tenant-hash-key-file` was not given: that flag supplies the key the derivation needs. The global `--tenant-hash-unkeyed` is not an alternative way to satisfy a keyed marker: it selects the `v1-unkeyed` derivation, and is itself rejected against a keyed bucket

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `<TENANT>` |  | required | Tenant id to resolve (hashed under the bucket's pinned scheme) |

## provision

Manage the durable shard_count provisioning record (ADR-0050 section 5)

_No flags._

### provision adopt

Adopt pre-ADR data into a `shard_count` provisioning record, ahead of a server touching the tenant (ADR-0050 section 5). Runs the same adoption path the server runs at ingest/maintenance: writes the record only when every observed shard index is below `--shards`, and refuses (writing nothing) when a higher shard index proves the value would hide data

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--shards` |  | required | The configured shard_count to adopt at (the server's `--shards`) |
| `--signal` |  | `metrics, logs, spans` (resolved at startup) | Restrict to one signal; omit to adopt metrics, logs, and spans |
| `--tenant` |  | required | Tenant id (hashed under the bucket's pinned scheme) |

### provision reshard

Reshard a (tenant, signal) online (ADR-0052): append a new shard generation to its provisioning record under CasVersion and write a control-plane audit record. Existing data is never moved or re-keyed; only future data (from the activation hour onward) routes with the new count. The activation is placed `--lead-hours` in the future, which must be at least ceil(C) + 1 = 2 hours so every live writer observes the new generation before it activates or fail-stops on record staleness

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--lead-hours` |  | `2` | Hours ahead of now to activate the new generation. Must be >= 2 (ceil(C) + 1 with the default 60s refresh interval C). Defaults to 2 |
| `--shard-count` |  | required | The new shard_count for the appended generation (1..=10000) |
| `--signal` |  | required | The signal to reshard |
| `--tenant` |  | required | Tenant id (hashed under the bucket's pinned scheme) |

## gc-config

Show or set the durable deployment-wide GC configuration `sys/gc` (ADR-0050 section 4)

_No flags._

### gc-config show

Print the durable `sys/gc` values (format version, protection horizon, grace, max query duration, max flush lifetime, HEAD cache TTL), or report that the bucket is not yet bootstrapped

_No flags._

### gc-config set

Write a full new `sys/gc`, enforcing `protection_horizon >= max_query_duration + grace + clock_skew_allowance` and `protection_horizon >= max_compaction_lifetime + 4 * clock_skew_allowance` (this build's compiled 1h compaction lifetime) at write time and swapping the durable object with `CasVersion`. All durations are humantime strings (e.g. `25h5m`)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--clock-skew-allowance` |  | `5m` (resolved at startup) | Cross-host clock-skew allowance the horizon must cover (e.g. `5m`). The constraint input that closes S1-02; must match the sweepers' `clock_skew_allowance`. Not stored in `sys/gc`. Defaults to 5m when omitted |
| `--grace` |  | required | Shared grace period for the GC age gates (e.g. `24h`) |
| `--head-cache-ttl` |  | derived | HEAD cache TTL every query-mode server process is held to (e.g. `30s`). Writes `sys/gc` format version 2 recording it (ADR-1133): run it only once every `ravel-server` process in every mode (gateway, query, maintain, all) and every `ravel-cli` binary that reads `sys/gc` runs a build that reads version 2, since an older build then refuses the object. The flip is one-way. Omitted, the stored format version is kept, and a stored version 2 keeps its recorded TTL |
| `--max-flush-lifetime` |  | required | Longest a flush may stay open (e.g. `1h`). Refused below the ingest pipeline's own default `max_flush_lifetime` (currently `1h`): a lower value here lets GC seal a bucket before an in-flight flush's writer interlock expires |
| `--max-query-duration` |  | required | Longest a single query may run (e.g. `1h`) |
| `--protection-horizon` |  | required | Horizon between a deletion anchor and physical deletion (e.g. `25h5m`) |

## typed-attr-column

Show or set a tenant's durable typed attribute columns for the `logs` SQL table (ADR-0090 decision 1), in `TenantConfig.typed_attr_columns` at `t/<tenant_hash>/config`. A query-serving process picks a change up within its typed-attribute-column staleness horizon; no restart is needed

_No flags._

### typed-attr-column show

Print the tenant's durable declaration, or report that it is unset (in which case the deployment default, from ravel-server's `--typed-attr-column` flags, applies)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `<TENANT>` |  | required | The tenant whose declaration to print |

### typed-attr-column set

Replace the tenant's declaration wholesale, validating it first and swapping the record with `CasVersion` so a concurrent write is a reported conflict rather than a silent overwrite. Not additive and with no per-key remove: pass the full intended list. Passing no declaration writes an explicit empty one, which means "this tenant declares nothing" and is distinct from having no override at all

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--from-mapping` |  | none | Derive the declaration from a `load --mapping` TOML instead of positional `KEY:TYPE` specs: every `[[attribute]]` and `[[resource_attribute]]` entry becomes a typed attribute column of the same-named type. `f64`-typed entries are skipped with a per-key warning on stderr (no typed attribute column can be `f64`); the rest are written through the same CAS whole-list replace. Mutually exclusive with positional `KEY:TYPE` specs |
| `--index-trace-id` |  | derived | Whether the logs flush also indexes `trace_id` by exact key. Omitted, the stored setting is kept |
| `--key-index` |  | derived | Declared columns the logs flush indexes by exact key into each RLOG's KEY_IDX section, replacing the stored list: repeat the flag or separate keys with commas. Each must be declared str, i64 or bytes; bool is refused. Omitted, the stored list is kept |
| `--no-key-index` |  | off | Turn the column key index off. Needs no opt-in |
| `--readers-rolled-out` |  | off | Assert that every process reading this bucket's tenant config runs a release that reads record version 4. Required to turn `--key-index` or `--index-trace-id` on; a process that does not read version 4 refuses the record, and that tenant's ingest and lifecycle fail closed. Turning both off needs no opt-in |
| `<KEY:TYPE>` |  | none | The declaration, as `KEY:TYPE` specs in schema-append order, where TYPE is one of str/i64/bool/bytes (case-insensitive). A key may contain `:`; the type is split off the right. Mutually exclusive with `--from-mapping` |
| `<TENANT>` |  | required | The tenant whose declaration to replace |

## clustering-key

Show, set or clear a tenant's clustering key (ADR-2135 decision 1), field 13 of its config record at `t/<tenant_hash>/config`

_No flags._

### clustering-key show

Print the tenant's clustering key: never set, absent at a generation, or set, with its columns and their declared types, bucket width and generation. A stored key the record's validation refuses is an error

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--tenant` |  | required | The tenant whose clustering key to print |

### clustering-key set

Set the tenant's clustering key at the stored clustering generation plus one, writing a version-3 config record. Every column must be a typed attribute column the tenant's config record itself declares, at most four, each named once; a refused key writes nothing. Log objects flushed after an ingest process reads the new record sort by (stream, time bucket, key columns, timestamp). Objects already written keep their order and their filters until compaction rewrites them: L1 compaction and the erasure rewrite take the sort descriptor and bloom coverage of the input with the highest generation, re-sort every part by that descriptor, and compress at the compaction zstd level (3 by default)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--bucket-width` |  | required | The time bucket width that leads the key |
| `--column` |  | required | A key column, in key order; repeat or list several |
| `--readers-rolled-out` |  | off | Assert that every process reading this bucket's tenant config runs a release that reads record version 3; a process that does not refuses the record, and that tenant's ingest and lifecycle fail closed |
| `--tenant` |  | required | The tenant whose clustering key to set |

### clustering-key clear

Clear the tenant's clustering key at the stored clustering generation plus one, keeping the generation in a version-3 config record. Refused, writing nothing, when the tenant has no key to clear

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--readers-rolled-out` |  | off | Assert that every process reading this bucket's tenant config runs a release that reads record version 3; a process that does not refuses the record, and that tenant's ingest and lifecycle fail closed |
| `--tenant` |  | required | The tenant whose clustering key to clear |

## bloom-scope

Show or set a tenant's bloom scope (ADR-2135), field 14 of its config record at `t/<tenant_hash>/config`

_No flags._

### bloom-scope show

Print the tenant's bloom scope: all (the default, and what a record without the field reads as), undeclared, or text

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--tenant` |  | required | The tenant whose bloom scope to print |

### bloom-scope set

Set the tenant's bloom scope, writing a version-3 config record. A change increments the clustering generation and leaves the clustering key as it is; the scope already stored writes nothing

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--readers-rolled-out` |  | off | Assert that every process reading this bucket's tenant config runs a release that reads record version 3; a process that does not refuses the record, and that tenant's ingest and lifecycle fail closed |
| `--scope` |  | required | Which string columns get bloom filters |
| `--tenant` |  | required | The tenant whose bloom scope to set |

## body-path

Suggest, declare, list or remove a tenant's log body paths (ADR-5699): fields inside a JSON log body, each with a type and a SQL column name, in field 16 of the tenant's config record at `t/<tenant_hash>/config`. The ingest log flush copies them into typed columns of the objects it writes once `rlog` is active at version 6. Objects already stored get the columns from `maintain migrate --body-paths`. Each path is a column of the `logs` table under its SQL name; for an object without the column a query reads the body text

_No flags._

### body-path declare

Add one body path to the tenant's declaration, writing a version-5 config record. A declaration the rules refuse writes nothing. A tenant declares at most 64 paths, each of at most 32 keys and with one type

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--key` |  | none | One object key of the path, taken as is; repeat it from the outermost key to the value. `--key user --key id` is the field `id` of the object `user`, and `--key user.id` is one key with a dot in it. The command takes exactly one of `--key` and `--path-json` |
| `--name` |  | required | The SQL column name. It may not be a fixed logs column, a typed attribute column the tenant's record declares, or start with `__ravel_` |
| `--path-json` |  | none | The whole path as a JSON array of strings, e.g. `["user","id"]`, in place of `--key` |
| `--readers-rolled-out` |  | off | Assert that every process reading this bucket's tenant config runs a release that reads record version 5. Without it the command refuses and writes nothing; a process that does not read version 5 refuses the record, and that tenant's ingest and lifecycle fail closed |
| `--tenant` |  | required | The tenant to declare the body path for |
| `--type` |  | required | The declared type: str, i64 or bool |

### body-path list

Print the tenant's declared body paths: SQL name, type and path

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--tenant` |  | required | The tenant whose body paths to print |

### body-path remove

Remove one body path by its SQL column name. Needs no opt-in: without its last body path the record returns to the version its other fields need

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--name` |  | required | The SQL column name of the body path |
| `--tenant` |  | required | The tenant to remove the body path from |

### body-path suggest

Read a bounded sample of the tenant's stored logs and print the JSON body paths in the most records: for each path the records that have it, their share of the sample and the types seen, then a `declare` command for the first path that can be declared. Writes nothing to the bucket

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--end` |  | derived | Exclusive end of the event-time window, RFC 3339. Unset, it is now |
| `--json` |  | off | Print the report as one JSON document |
| `--max-ingest-lag` |  | `2h` (resolved at startup) | The deployment's `ravel-server --max-ingest-lag`, as for `export` |
| `--max-objects` |  | `20` | The most log objects to read: the nearest ones to evenly spaced instants of the time that the objects of the window cover. It does not bound their size |
| `--max-records` |  | `10000` | The most records to sample, split evenly over the objects read. It bounds the bodies that are scanned, not the bytes that are read |
| `--shards` |  | `4` | Configured shard count, used to resolve the catalog, as for `export`. Defaults to the server's default of 4 |
| `--start` |  | derived | Inclusive start of the event-time window, RFC 3339. Unset, it is 24 hours before `--end` |
| `--tenant` |  | required | The tenant whose logs to sample |
| `--top` |  | `20` | The most paths to print |

## tenant

Per-tenant operator records: the deployment-wide bearer-token map `sys/auth` (ADR-0072 decision 4) and the Parquet location grants record (ADR-2040 decision D1)

_No flags._

### tenant token

Manage bearer tokens in `sys/auth`

_No flags._

#### tenant token upsert

Map a bearer token to a tenant, hashing it under the deployment key. The plaintext is hashed and dropped, never persisted

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--deployment-key-file` |  | required | Path to the bucket's 32-byte deployment key (64 hex characters or 32 raw bytes); the same key used for `--tenant-hash-key-file` |
| `--managed-by` |  | `cli` | Which writer owns this entry's lifecycle, stamped onto it (ADR-0072 decision 4 amendment). The operator's reconcile loop only ever removes or replaces entries tagged "operator"; anything else (the "cli" default, or a caller's own tag) is never touched by an operator reconcile |
| `--tenant` |  | required | The tenant this token authenticates as |
| `--token` |  | required | The bearer token, in the clear. Prefer a shell mechanism that avoids process-list/history exposure (e.g. `--token "$(cat f)"`) |

#### tenant token revoke

Remove every token mapped to a tenant. Needs no plaintext token: entries carry the tenant id in the clear, so this is correct even when the caller has never seen the tenant's tokens

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--deployment-key-file` |  | required | Path to the bucket's 32-byte deployment key (64 hex characters or 32 raw bytes); the same key used for `--tenant-hash-key-file` |
| `--tenant` |  | required | The tenant to revoke every token for |

#### tenant token list

List every entry's tenant id and a short token fingerprint. Never prints a raw token hash or plaintext

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--deployment-key-file` |  | required | Path to the bucket's 32-byte deployment key (64 hex characters or 32 raw bytes); the same key used for `--tenant-hash-key-file` |

### tenant parquet-grant

Manage the tenant's Parquet location grants (ADR-2040 decision D1): the external locations this tenant may define Parquet tables over

_No flags._

#### tenant parquet-grant add

Grant one location to one credential profile, after qualifying the store behind it

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--location` |  | required | The location URL: `s3://bucket/prefix`, `gs://...` or `az://...`. A trailing `/` names a set of objects |
| `--profile` |  | required | The credential profile name, resolved in the file named by the top-level `--parquet-profiles` |
| `--tenant` |  | required | The tenant to grant the location to |

#### tenant parquet-grant remove

Revoke the grant that is exactly this location. A location merely admitted by a wider grant is not removed: name the grant itself

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--location` |  | required | The granted location URL, exactly as it was granted |
| `--tenant` |  | required | The tenant to revoke the grant from |

#### tenant parquet-grant ls

Print every field of every grant this tenant holds

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--tenant` |  | required | The tenant whose grants to print |

## parquet

Inspect, sweep and repair a tenant's Parquet table manifests (ADR-2040)

_No flags._

### parquet ls

Print every manifest field of each table's newest version. With `--table`, print every retained version of that one table at or below the version bound instead

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--table` |  | none | Restrict the output to one table, and print every version of it at or below the version bound that has not been swept |
| `--tenant` |  | required | The tenant whose Parquet tables to print |

### parquet sweep

Delete manifest versions superseded for longer than `--grace`

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--grace` |  | required | How long a superseded version is kept, as a humantime duration (`1h`, `90m`). Must be at least the deployment's stored `max_query_duration` |
| `--tenant` |  | required | The tenant whose superseded manifest versions to delete |

### parquet repair

The repair for a forged manifest version: list one table's manifest version keys and flag those above the version bound and those naming no version; with `--delete`, delete the flagged ones, skipping and naming any Ravel cannot delete; with `--delete-version N`, delete exactly version N

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--delete` |  | off | Delete every flagged key, or with `--stray` every listed key not marked as skipped. Without it or `--delete-version` the command only lists |
| `--delete-version` |  | none | Delete exactly this version's key, from 1 to the version bound, and nothing else. For a version judged forged from the DDL audit log; zero and versions above the bound are refused |
| `--include-reserved-names` |  | off | With `--stray --delete`, also delete keys under a name reserved after tables could be created, which may be manifests of a table created before the reservation |
| `--stray` |  | off | List the tenant's keys under no valid table name instead of one table's versions |
| `--table` |  | none | The table whose manifest versions to list |
| `--tenant` |  | required | The tenant that owns the table |

## cache

Operate on a node's local read-cache directory (ADR-0046). A local filesystem tool: it takes no `--store` and never touches object storage

_No flags._

### cache reclaim-legacy

Reclaim pre-namespacing local disk-cache files (issue #826)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--apply` |  | off | Delete the legacy files. Without this, the command only lists them |
| `--cache-dir` |  | required | The node's configured read-cache directory (the server's `--read-cache-dir`) |

## load

Bulk-import a Parquet file into the signal named by `--signal` (ADR-0089, widened to every signal by ADR-1751)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--ack-margin` |  | derived | Seconds a Strict write's ack may take past `--max-flush-delay` before the load fails with `timed out waiting for shard ack` (issue #3273). The ack deadline is the larger of 60 s and `--max-flush-delay` plus this margin. Unset, the margin is 60 s plus the flush target divided by 100,000,000 bytes per second (`ENCODE_BYTES_PER_SECOND`), the time a flush released by the age trigger may spend encoding a target-sized object before its PUT starts. At the 60 s default delay a 1,850,000,000 target adds 18.5 s, a 138.5 s deadline; only `--target-bytes 1` adds nothing. Given, it replaces that whole margin. The stderr geometry line prints the deadline the load runs with. `0` is rejected |
| `--batch-rows` |  | `10000` | Rows the loader decodes and builds into one batch, and writes as one Strict write. It is the unit of decode, build and write. What the loader holds in built batches is bounded by `--load-memory-bytes`, but memory outside that budget still scales with this value: the read cursors' decode holds about one batch of rows in total, and each flush's working set scales with the per-shard slice. The budget's estimated floor for those was measured at 500,000-row batches (issue #2613). With `--target-bytes` unset it does not set the object size, which is `DEFAULT_OBJECT_ROWS` (250,000) rows per shard object, but it does set the derived `--pipeline-depth` (`ceil(250,000 x --shards / --batch-rows)` plus a quarter). With `--target-bytes 1` each batch flushes as its own object per involved shard, so there this sets the object size. Must be at least 1; 0 is rejected. Defaults to `DEFAULT_BATCH_ROWS` (10000) |
| `--chunk-order` |  | none | Attribute columns, comma-separated, whose chunks each RLOG object a logs load writes places first and adjacent in every row group, in this order, so a query projecting them together reads one chunk run; default none. The other columns follow in name order |
| `--decode-queue-batches` |  | `2` | Number of decoded batches allowed to sit queued between the Parquet decode/build stage and the shard writers (issue #680). A bounded channel decouples the two: the reader decodes batch N+1 (with `--read-cursors > 1`, drawing its rows from each cursor's row-group region in turn) while the encoders write batch N, so decode and encode overlap instead of running in lockstep. The reader blocks when the channel is full, so the queue holds at most this many built batches; the extra memory is roughly this count times one batch's built size, on top of `--pipeline-depth`'s in-flight-write working set, and both are charged to `--load-memory-bytes`. Defaults to 2. Must be at least 1; 0 is rejected |
| `--decode-workers` |  | derived | Number of threads that build decoded batches on a logs load (issue #4210). One decode thread still reads the `--read-cursors` cursors and deals every batch's rows in the same order as before; the batches' builds (mapping the rows into columnar batches) run on this many workers, and the built batches are handed to the shard writers in the order they were dealt, so the batch sequence is the same at any value. The objects written are the same at any value only when no flush depends on timing: with a per-batch `--target-bytes`, or with an explicit `--pipeline-depth`, a `--load-memory-bytes` the load never fills, and no shard buffer older than `--max-flush-delay`. Otherwise object boundaries depend on timing, whatever this value: a decoder waiting on a full budget lets the stall flusher, which samples the budget on wall-clock time, flush the shard buffers early, so two runs at the same value can write different objects; and a budget derived from host memory shrinks as workers raise the memory floor, which can change the memory-derived pipeline depth. `1` builds on the decode thread itself, the pipeline before this flag. Unset, it is one worker per four available cores (`available_parallelism / 4`), at least 1, a starting point derived from the measured CPU share of a load (batch build 17.7%, flush encode 70.5%); with the budget derived from host memory, the default is then lowered until the floor leaves the budget room for one batch, estimated from the Parquet footer's uncompressed bytes per row. An explicit value is not lowered. At most this many batches are dealt and not yet handed on at once, each charged to `--load-memory-bytes` before its build starts, and fewer when that budget holds fewer estimated batches; the first batch builds alone. Each such batch keeps its cursors' decoded Arrow alive until it is handed on, so the memory floor counts `--read-cursors` buffers per worker. Metrics and spans loads ignore it and warn. `0` is rejected on every signal |
| `--fold-after-load` |  | off | Fold the loaded tenant's logs catalog once the load succeeds (ADR-2677 decision 1), so the next query resolves the loaded hours from the snapshot instead of listing them. UNSAFE under a live writer: the loader asserts that it is the tenant's only writer and seals through the latest ingest hour it wrote. Later folds keep those hours open to late commits only until the seal margin passes each one, so a commit another writer publishes into a sealed hour after that, or with no fold running before then, stays invisible to queries without a commit token until the HEAD is rebuilt. Logs only: a metrics or spans load with this flag is refused before any row is read or written |
| `--group-target-blocks` |  | `32` | Blocks per row group in each RLOG object a logs load writes, a row group being that many consecutive blocks of up to 8,192 records each; default 32. Raise it with a large `--target-bytes` to write each object as one row group, so a narrow projection reads one chunk per column instead of one per row group and column |
| `--ingest-hour-start` |  | none | The unix hour (unix seconds / 3600) batch 0 of an `--ingest-hour-stride` load is written into. Must be strictly before the current hour and at least 438288 (2020-01-01, the write path's plausible-clock floor). Needs `--ingest-hour-stride` |
| `--ingest-hour-stride` |  | none | Hour-ranged measurement lane (ADR-3692 decision 8): write batch i (counting batches that carry a row) into ingest hour `--ingest-hour-start` + i x HOURS instead of the current hour. The hours are synthetic: the router's and shard actors' clock readings during batch i (the flush-open stamp that sets each object's `ingest_hour_bucket` and `created_unix_ns`, the age trigger) come from a clock shifted into that hour, while the decode admission (future-skew) check and tenant provisioning read the real time. Retention, fold sealing and readers treat the hours as real ingest hours; the load report marks them synthetic. Needs `--ingest-hour-start`; logs and spans only. Forces `--pipeline-depth 1`, `--read-cursors 1` and `--target-bytes 1` (refusing another value), so each batch flushes once per shard (pinned at the tested batch sizes), fully acked before the clock moves on, and the hours are non-decreasing. Before anything is written, refused (exit 2) when the start is below unix hour 438288 (2020-01-01) or not strictly before the current hour, when start + batches x HOURS is not below the current hour (batches counted from the Parquet footer), when the signal's catalog HEAD exists, or when its commit prefix holds any record: use a fresh tenant. Before each batch the load fails (exit 1), writing nothing of that batch, when the catalog HEAD has appeared (no fold or maintain may run against the tenant during the load), or when the batch's latest event time is not before its hour's end plus the catalog's default max_ingest_lag (2h). A failed strided load cannot be resumed: drop and recreate the tenant. Not combinable with `--fold-after-load`; fold with `catalog fold --writers-stopped` |
| `--ipcrypt-config` |  | none | IPCrypt policy TOML (ADR-2993), the same file the server takes as `--ipcrypt-config`. Each ruled address is encrypted before series identity, the length caps and encoding: metric labels are matched by their sanitized name, log and span attributes by their raw key. A policy with rules needs `--tenant-hash-key-file`. Every load, with or without this flag, first compares the policy's fingerprint with the bucket's `sys/ipcrypt/policy` marker and refuses on a mismatch or when the marker cannot be read; with no marker, a policy with rules creates it |
| `--load-memory-bytes` |  | derived | The bytes of built batches a logs load may hold at once (issue #2626). Unset, it is derived from host (or cgroup) memory less an estimated memory floor. Every batch is charged before it is built, at an estimate from the previous batch's bytes per row (zero for the first batch), and corrected to its measured in-memory size once built, so the first batch and any batch wider than its estimate are built partly uncharged. A batch stays charged through the decode queue, the write window, the shard buffers and its flush; when the budget is full the decoder waits for room. With this flag set, a batch larger than the whole budget fails the load: the first one is refused at start, before anything is written, naming the budget and the batch; a later one once the writes in flight have resolved |
| `--mapping` |  | required | Path to the `--mapping` TOML (source columns to record fields) |
| `--max-flush-delay` |  | `1m` (resolved at startup) | How long a shard buffer may age before the router flushes it, regardless of `--target-bytes` (issue #801). A humantime duration (`2s`, `10m`, `1h5m`). Unset, it is `DEFAULT_MAX_FLUSH_DELAY` (60s) on every signal (issue #2753), long enough that the size trigger and the depth flush, not the age trigger, close a bulk load's objects |
| `--max-inflight-flushes` |  | `4` | Number of flushes one shard may have in flight at once (issue #807). This bounds the shard actor's own flush pipeline, PER SHARD: at `1` a shard actor must wait for the previous object's PUT and commit-record publish before it starts the next one, so a second flush on the same shard queues behind the first even when `--pipeline-depth` has already handed both batches to the router. The resulting ceiling on genuinely concurrent flushes is roughly `--shards` x this value, capped additionally by `--pipeline-depth` (the loader never keeps more than that many writes outstanding, so a value above `--pipeline-depth` cannot be reached). Defaults to `DEFAULT_MAX_INFLIGHT_FLUSHES` (4, `MEASURED_PIPELINE_DEPTH`), the depth ADR-0807 measured at one object per batch. Setting it below the pipeline depth makes each shard's excess flushes queue on this semaphore, and they still have to clear it inside the Strict ack deadline (`--max-flush-delay` plus its margin, `--ack-margin` when given). On this bulk path it costs no extra memory: the resident flush working set is whatever the outstanding batches carry and `--pipeline-depth` already caps that, so this knob only decides whether those objects are encoded and PUT concurrently or one at a time. A Strict write's acknowledgement is unchanged by the setting: each flush answers its own waiters only after its own data object and its own commit record have landed. `1` restores one-flush-per-shard behavior. `0` is rejected: it is a semaphore no flush can ever acquire, which would deadlock the shard |
| `--no-declared-stat-aggregates` |  | off | Withhold the declared-column stamp's sum and zero count (fields 6 to 8, ADR-4628) from the commit records this logs load writes. The min, max and null count are still written. On an unfolded catalog, SUM, AVG and a `<> 0` count where 0 lies inside a segment's min and max then scan those segments; on a folded one the `.cstat` statistics can still answer them |
| `--page-choice` |  | `exhaustive` | How the RLOG writer of every flush a logs load runs picks each page's encoding. `exhaustive`, the default, seals every candidate encoding and keeps the one with the fewest stored bytes. `estimated` seals one candidate, picked from the page's statistics: the load is faster and stores slightly more bytes, about 2 to 3% on the ClickBench corpus, and queries over long URL-like string columns may read slower (issue #4388). Both write encodings the format defines, and readers decode either the same way |
| `--parquet` |  | required | Path to the source Parquet file |
| `--pipeline-depth` |  | derived | Number of Strict writes allowed in flight at once. Each batch's write is one S3 PUT round trip per involved shard; at depth `1` the loader submits one write and waits for its ack before building or submitting the next, so that round-trip latency is serial. Raising the depth lets up to this many writes overlap. Unset, the depth is derived once the first batch is decoded (issue #2753): the rows bound `ceil(250,000 x --shards / --batch-rows)`, plus a quarter of it, rounded up, while the depth flush below runs (issue #3119), lowered to the memory bound `--load-memory-bytes` divided by the estimated object bytes of one batch when that is smaller, never below 1, and capped at 1,024. With a target above 1, derived or given, the loader also flushes every shard once the oldest batch pending on any shard is this many submitted batches old (a size flush restarts only its own shard's window); `--target-bytes 1` turns that depth flush off, and with it the quarter, so the derived depth is the plain rows bound. The durable-token list a failed load reports is exactly what landed at any depth. `0` is rejected |
| `--read-cursors` |  | derived | Number of stride read cursors over the Parquet file's row groups (issue #560). One decode thread reads the cursors in turn, not in parallel; what they buy is spread, not read concurrency. A file sorted by a resource-attribute column (e.g. ClickBench's `hits.parquet`, sorted by `CounterID`) puts one value's rows in one contiguous run, so a single sequential reader fills each `--batch-rows` batch with just that one value: one `shard_for_log` hash, one shard, no spread across `--shards`. K cursors each read a disjoint, near-even, far-apart partition of the file's row groups, and each batch is assembled from a contiguous run out of every live cursor, so one batch's rows span K different regions of the file instead of one. Omitted, K is `min(--shards, row-group count)`, at least 1; an explicit value is clamped to `[1, row-group count]`. `1` is exactly today's sequential read. `0` is rejected. Each cursor decodes Arrow batches of `ceil(--batch-rows / K)` rows, so the decoded Arrow rows held by cursors no longer scale with K (issue #2613); each cursor still keeps its own reader and page-decode state |
| `--shards` |  | `4` | Configured shard count. Validated against (or, for a fresh signal, written to) the durable provisioning record, exactly as the server does at first touch; the router resolves the active generation from that record. Defaults to the server's default of 4 |
| `--signal` |  | `logs` | Which signal to load into (ADR-1751 decision 1). The loader provisions or validates that signal, constructs its router, and writes in `WriteMode::Strict`; every ADR-0089 admission decision (past lag relaxed, future skew kept, length caps at that signal's OTLP limits, the loader attribute cap, the admission controller bypassed by construction) applies per signal. The `--mapping` file must carry exactly one signal section and it must match this flag; a mapping written before ADR-1751, whose logs keys sit at the top level, is still read as the `[logs]` section. A `[spans]` mapping names the span's ids, name, start and end timestamps with their units, optional status code and message, its resource and span attribute columns, and an optional `attrs_map_column` whose entries join the span's attributes; span events and span links are not mappable in this version and a mapping naming them is refused. Defaults to `logs` |
| `--skip-rows` |  | `0` | Number of leading rows, by file-absolute position, to drop before mapping (issue #1713). Exact at any cursor count, and reported as `rows_skipped`. Resuming a FAILED load with `rows_skipped + rows_written` is sound only when that run used `--read-cursors 1 --pipeline-depth 1`; at any other settings the rows that landed are not a prefix of the file and the offset both duplicates and drops rows. There is no idempotency marker, so nothing checks the value. See docs/guides/ingest.md. Defaults to 0 (no skip) |
| `--target-bytes` |  | derived | The object-size setting: the estimated UNCOMPRESSED content a shard's buffer accumulates before it flushes as one object (issue #801). Unset, the target is derived once the first batch is decoded (issue #2753): `DEFAULT_OBJECT_ROWS` (250,000) times that batch's estimated bytes per row, so the size trigger fires at about 250,000 rows on every signal, and the depth flush closes every shard once the oldest batch pending on any shard is `--pipeline-depth` batches old, which closes a shard whose rows came out narrower than the first batch's. An explicit value is used as given; above 1 the depth flush runs for it too. Stored objects come out much smaller than the target. `0` is rejected |
| `--tenant` |  | required | Target tenant id (hashed under the bucket's pinned scheme) |
| `--zstd-level` |  | `3` | The zstd level of every page and section the loader's RLOG objects compress with zstd. Compaction re-encodes the objects it merges at compaction's own level, so this sets only the load's own objects |

## export

Bulk-export a tenant's stored logs, metrics or spans to a Parquet file (ADR-1751)

| Flag | Environment variable | Default | Help |
| --- | --- | --- | --- |
| `--end` |  | required | Exclusive end of the event-time window, RFC 3339 with `Z` or a numeric offset, which is converted to UTC. Must be after `--start` |
| `--mapping` |  | required | Path to the `--mapping` TOML naming the output columns. The same file a `load` of this data used produces a file that load reads back, or, for metrics, refuses by name a series no file under it re-loads as the same one. For spans, every mapped field round-trips, a span whose mapped fields would not is refused by name, `attrs_map_column` carries the unreserved attributes the mapping does not name up to the load's per-span attribute cap, and a span losing what the file cannot carry is counted as `spans_with_unwritten_data`. A logs mapping with a `map_key` entry is refused |
| `--max-ingest-lag` |  | `2h` (resolved at startup) | The deployment's `ravel-server --max-ingest-lag` (humantime duration, e.g. `6h`). The catalog lists ingest-hour buckets from `--start` minus this value forward, which is what reaches the bucket of a record whose event time falls in a later ingest hour than the bucket it was written into. Defaults to the server's own 2h default; pass the server's value when the deployment differs, or the export resolves a different window than a query over the same range. Zero is refused, as the server refuses it |
| `--parquet` |  | required | Path of the Parquet file to write. Replaced only once the export finishes: the rows go to a temporary file beside it which is renamed over it at the end, so a failed export leaves an existing file untouched. The rename replaces a symlink itself rather than the file it points to, and does not keep the old file's mode, owner or ACLs. A directory, any other non-regular file, and any path under `/dev` are refused before the export reads anything |
| `--parquet-bloom-columns` |  | derived | Comma-separated output columns to write a Parquet bloom filter on (1% false-positive target), replacing the default list. Omitted, the list is, for spans, the mapping's trace id, span id and (when set) parent span id columns; for logs, its trace id and span id columns when the mapping sets them; for metrics, none. The single value `none` writes no filter. A name that is not an output column of this export is refused before the export reads anything |
| `--shards` |  | `4` | Configured shard count, used to resolve the catalog. The tenant's durable provisioning record supplies the real per-hour shard generations on top of it. Defaults to the server's default of 4 |
| `--signal` |  | required | Signal to export: `logs`, `metrics` or `spans`. No default: a command that chooses for you which data it touches is a silent wrong answer on a tenant that holds more than one signal |
| `--start` |  | required | Inclusive start of the event-time window, RFC 3339 with `Z` or a numeric offset, which is converted to UTC (`2024-01-01T00:00:00Z`, `2024-01-01T02:00:00+02:00`) |
| `--tenant` |  | required | Source tenant id (hashed under the bucket's pinned scheme) |

<!-- END GENERATED FLAGS -->
