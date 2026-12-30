# ADR-5008: the Parquet loader reads resource attributes out of a map column

Status: Accepted (2026-12-10). Epic #5008, from finding #5004. The number is
the epic issue number. This ADR changes no persistent format: stream
identity, its hash and `shard_for_log` stay as they are. It adds one optional
key to the `ravel-cli load --mapping` TOML and uses it in the searchbench
adapter's mapping.

Amends: none

## Context

The searchbench 1B run (#4994, run `searchbench-20261209T040223Z-87510-16629`)
put 75% of the corpus in 2 of 8 shards. Compaction merges one shard's bucket on
one thread, so the load waited on those two merges. Compaction was
10,685.7 s of a 13,603.8 s load (#5007 measures the merge itself). Rows per
shard in the one ingest-hour bucket:

| shard | rows | share |
|---|---|---|
| 1 | 428,637,901 | 42.9% |
| 5 | 318,767,262 | 31.9% |
| 6 and 7 | about 178,000,000 together | 17.8% |
| 0, 2, 3, 4 | 74,325,909 together | 7.4% |

The skew is the corpus's service mix, flattened by the loader's mapping.

- **Service mix.** `ServiceName` over all 1,624 row groups of
  `s3://public-pme/text_bench/part_000.parquet` (pyarrow, 2026-12-10): cart
  is 428,637,901 rows (42.86%), exactly shard 1. Frontend is 292,303,194
  rows (29.23%), and shard 5 is frontend plus quote plus ad. Email is 8.87%.
  Fourteen more services are each under 6%.
- **Stream identity.** A log stream id is
  `blake3("ravel-logstream-v1" || canonical(resource attrs) || scope ...)`
  (crates/ravel-types/src/logstream.rs:185-199).
- **Routing.** `shard_for_log` routes a stream to one shard by its first 8
  bytes modulo the shard count (crates/ravel-types/src/lib.rs:512-517).
- **The loader.** It builds the identity from the mapping's
  `[[resource_attribute]]` columns alone, with an empty scope
  (services/ravel-cli/src/load/columns.rs:185-225).
- **The mapping.** The searchbench mapping
  (benchmarks/searchbench/ravel/otel_logs.mapping.toml) maps one resource
  attribute, `service.name`, so one service is one stream and one shard.

The corpus carries more resource identity than that. Its `ResourceAttributes`
column is a `map<string, string>` holding `k8s.pod.name`, `host.name`,
`k8s.pod.uid` and others. The logs loader cannot read it: a mapped logs
attribute is a scalar column, and "lists and maps have no Parquet-column
source" (services/ravel-cli/src/load/mapping.rs:38-40).

The spans loader already reads a map column. Its `attrs_map_column`
resolution (services/ravel-cli/src/load/spans.rs:164-167, :597-620, :742-810)
refuses a null key, a duplicate key and a reserved key, drops an over-cap
key or value (counted, keeping the span), refuses a row over the per-record
attribute cap, and resolves dictionary-encoded children. The logs section also has a key named
`attrs_map_column`, but there it is export-only: `ravel-cli export` writes
unmapped record attributes into it, and `load` never reads it back
(docs/guides/ingest.md, the export mapping section).

Ravel's own guidance already names the cause and the fix.
docs/guides/ingest.md, "Per-pod resource attributes and shard spread", says
a distinct per-pod resource attribute is the precondition for `--shards` to
spread log ingest. It also says a higher `--shards` only moves a
single-identity tenant to a different single shard. OTLP ingest gets the
per-pod identity from the collector. The Parquet loader has no way to express
it when the identity sits inside a map column.

What a per-pod identity would buy on this corpus: a sample of 51 row groups
(31,408,128 rows, every 32nd group) with identity `(service.name,
k8s.pod.name)`:
- 948 distinct identities. The largest is frontend rows with no pod name, at
  2.73%; the largest cart pod is 1.51%.
- Assigning each identity to one of 8 shards at random, 2,000 times, gives
  the busiest shard a median of 16.5% and a p95 of 19.9% of the rows, against
  42.9% today and 12.5% for a perfect split.

The sampling script and its output are in the epic body (#5008).

## Decision

1. **A `map_key` on a mapped attribute.** An `[[logs.resource_attribute]]` or
   `[[logs.attribute]]` entry may name `map_key`. The entry's `column` is then
   a `Map<Utf8, Utf8>` Parquet column, and the attribute's value for a row is
   that row's entry under `map_key`, typed as `type` (which must be `str`).
   - A row whose map lacks the key, or whose map is null, or whose entry
     under the key has a null value, gets no attribute of that name. This is
     the rule a null scalar cell follows today.
   - A row whose map holds `map_key` more than once, or holds a null key, is
     refused with a typed error naming the column, the key and the row. That
     is the spans reader's rule, so the two readers cannot diverge. Stream
     identity never rests on which of two entries was kept.
   - Dictionary-encoded and large-string children are read, as the spans
     reader reads them.
   - The logs `attrs_map_column` key keeps its export-only meaning. `map_key`
     selects one entry of a map column as one mapped attribute; it does not
     make the logs loader read `attrs_map_column`. `ravel-cli export` refuses
     a mapping with a `map_key` entry, because export cannot write the map
     back.
   - `map_key` on a column that is not a string-keyed, string-valued map is
     refused at mapping resolution, naming the column and its Arrow type.
   - Without `map_key`, an entry behaves exactly as now.
2. **Identity follows the mapped attributes, unchanged.** A `map_key`
   resource attribute takes part in `log_stream_id` like any other mapped
   resource attribute. The hash, its domain string and `shard_for_log` do
   not change. A mapping that does not use `map_key` produces byte-identical
   stream ids to today's.
3. **Both loader paths.** The row path (`columns.rs`) and the columnar path
   (`columnar.rs`) read map-key attributes. The columnar path's
   once-per-stream resolution keys on the full resource tuple, map keys
   included.
4. **The searchbench mapping adds the pod.** It adds `k8s.pod.name` from
   `ResourceAttributes` as a resource attribute. Compaction concurrency is
   left at its default here.
   - Raising `--bucket-concurrency` divides the 20 GiB merge budget. The merge
     planner charges more than a bucket's raw bytes against that budget: the
     1B shard 1 bucket compared 15.3 GB for 5.6 GB raw.
   - So a split budget can move a bucket out of resident mode, or into a
     geometry the adapter's compaction refuses.
   - Setting it is a separate, measured change once the per-shard sizes from
     T3 are known.

```mermaid
flowchart LR
  P[Parquet row] --> S[ServiceName column]
  P --> M["ResourceAttributes map&lt;string,string&gt;"]
  S --> R["resource attrs: service.name"]
  M -- "map_key = k8s.pod.name" --> R2["resource attrs: k8s.pod.name"]
  R --> I["log_stream_id (unchanged, ravel-logstream-v1)"]
  R2 --> I
  I --> H["shard_for_log (unchanged)"]
  H --> SH["one of 8 shards: about 948 identities spread, not 17"]
```

## Rejected alternatives

1. **Split hot streams across shards in routing (a routing v2).**
   - It would salt `shard_for_log` for streams above a size, by batch or by
     time.
   - It changes a persistent contract: `shard_for_log` is documented as
     "Routing v1 for logs". That means a format-change ADR and a version
     story across writers.
   - It also takes away the property that one stream sits in one shard per
     generation. The operator's per-shard skew metrics (ADR-1692) are read
     with that property in mind.
   - Lost on evidence: the identity the data already carries gets the busiest
     shard from 42.9% to a predicted 16.5%. A hot stream that is truly one
     pod stays a case for ADR-1692's metrics and a collector fix.
2. **Map the whole `ResourceAttributes` map as resource attributes.**
   - It is more faithful to OTel.
   - It makes every resource key part of identity. Keys that move during a
     pod's life, or that this corpus fills per pod anyway (`k8s.pod.uid`,
     `host.name`), add stream-directory bytes and no spread beyond what the
     pod name gives.
   - A per-key `map_key` keeps the mapping explicit about what identity is,
     and the whole-map form can be added later as its own key.
3. **Raise `--shards`.** The ingest guide already records that a higher shard
   count moves a single-identity tenant to a different single shard and does
   not divide it.
4. **Have the loader invent a spreading attribute** (a load-part or row-range
   salt as a resource attribute). It fabricates identity that is not in the
   data. Queries would see an attribute no source sent, and two loads of one
   file would disagree on stream ids.
5. **Only raise `--bucket-concurrency` in the adapter.** Buckets are already
   independent (services/ravel-cli/src/maintain.rs `run_bucket_walk`). With
   cart in one shard, the 428.6M-row bucket stays one single-threaded merge,
   and the wall time stays its 5,470 s.

## Consequences

- **A declared typed column on the benchmark tenant.** The searchbench load
  runs `typed-attr-column set --from-mapping` on its mapping
  (benchmarks/searchbench/ravel/load), and `derive_columns_from_mapping`
  declares every non-f64 mapped attribute (services/ravel-cli/src/typed_attr_column.rs).
  So the `k8s.pod.name` entry also declares `k8s.pod.name` as a typed string
  column. Later searchbench objects then carry declared-field statistics for
  it, and it is eligible for the key index (docs/log-segment-format.md,
  declared fields).
  - This is accepted. A resource attribute that is part of stream identity is
    a sensible declared column.
  - It moves the per-object bytes, so T3 reports the 100M data size beside
    the shard balance, and the 1B data-size band is re-checked after T3.
  - T2's test pins that the declaration includes `k8s.pod.name`.

- **Mappings.** A mapping can carry identity out of a map column. Existing
  mappings and their stream ids are unchanged.
- **The searchbench tenant has more streams.** About 948 identities instead
  of 17, so a larger STREAM_DIR per object. Queries filtering on
  `service.name` still prune by stream attributes.
- **Prediction for the next 1B load** (pre-registered here and on #5008):
  - the busiest shard holds 14% to 22% of rows;
  - the largest bucket shrinks from 428.6M rows to a predicted 140M to 220M
    rows. Compaction still runs one bucket at a time, so its wall time is the
    sum over buckets.
  - That sum falls because a smaller bucket has fewer inputs. Input count
    follows flushes, at about one 250,000-row object per shard flush, and the
    merge's cost per row grows with inputs (#5007): 4 to 7 µs per row at 401
    inputs against 12.8 µs at 1,601.
  - The compaction band is set from the 100M check below, and it moves again
    when #5007 lands.
- **Verification before the 1B rerun:** a 100M load with the new mapping,
  checked by rows per shard from `compact-tenant`'s read-mode lines. That
  check is task T3.
- **What stays open.** #5007's per-record merge cost growth is unaffected by
  the spread, which only shrinks each bucket's input count.

## Task decomposition

| ID | Title | Paths | Acceptance test | Risk |
|---|---|---|---|---|
| T1 | `map_key` in the Parquet loader, and export's refusal of it | services/ravel-cli/src/load/mapping.rs, columns.rs, columnar.rs, services/ravel-cli/src/export.rs, services/ravel-cli/tests/, docs/guides/ingest.md (loader mapping section), CHANGELOG fragment | `ravel-cli` test `load_map_key_resource_attribute_splits_streams`: a Parquet file with a `Map<Utf8,Utf8>` column and two pods of one service loads as two stream ids, and both paths give the same ids. A row without the key gets no attribute, and a null value gives none either. A duplicate `map_key` entry and a null key are each refused, naming column, key and row. Dictionary-encoded and large-string children are read. A non-map column with `map_key` is refused, naming it. Plus `a_map_key_entry_is_refused_by_export`: export refuses a mapping with a `map_key` entry before any store read | medium |
| T2 | searchbench mapping | benchmarks/searchbench/ravel/otel_logs.mapping.toml, searchbench.test.sh, a ravel-cli test over that mapping file | `searchbench.test.sh` case: the mapping names `k8s.pod.name` from `ResourceAttributes` with `map_key`. A `ravel-cli` test runs `derive_columns_from_mapping` over benchmarks/searchbench/ravel/otel_logs.mapping.toml and asserts the declared columns include `k8s.pod.name` as a string | low |
| T3 | 100M check | operator machine, kit | the 100M run's per-shard rows: busiest shard within the predicted band | low |

T2 depends on T1. T3 depends on T1 and T2 landing on main.
