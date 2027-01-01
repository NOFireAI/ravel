# OTAP Ingest: OpenTelemetry Arrow over gRPC

Implementer contract for receiving metrics as Arrow record batches.
ADR-0011 records the decisions.

Enabling OTAP takes two things, not one: `ravel-server` must be built with
the `otap` cargo feature, which links the arrow decode stack, and the
process must be started with `--otap`, which registers the service. Either
alone serves nothing, and the flag does not exist in a build without the
feature. The published `ravel-server` image is built with the feature, so
there `--otap` is the only step; a source build passes `--features otap`
to cargo (the workspace declares no default features).

OTAP here is metrics only. The vendored protos declare `ArrowLogsService`
and `ArrowTracesService`, but the tree implements neither: `ravel-server`
registers `ArrowMetricsService` and nothing else, and logs and traces reach
Ravel over OTLP.

## What the protocol is

The OpenTelemetry Arrow Protocol (OTAP) from open-telemetry/otel-arrow:
bidirectional gRPC streams carrying `BatchArrowRecords` messages. Each message
has a `batch_id`, and one `ArrowPayload` per payload type (metrics table,
resource attrs, scope attrs, data-point attrs, exemplars), each payload an
Arrow IPC stream fragment. Ravel accepts a payload in either of two forms,
told apart by its first four bytes: a zstd frame (the zstd magic
`28 B5 2F FD`) around the IPC bytes, or the IPC bytes with no outer frame,
with or without Arrow IPC body compression (zstd-compressed buffers inside
the stream, which arrow's reader decompresses). The only IPC body compression
codec accepted is ZSTD; a payload using another codec (LZ4_FRAME) is refused
before decode, since arrow's LZ4_FRAME reader does not hold a buffer to its
declared length. The collector's `otelarrow` exporter sends the second form:
its `payload_compression` setting is IPC body compression. Both forms are
held to the same per-payload cap on decoded bytes, and the per-stream
dictionary budget counts decoded dictionary bytes. OTAP also bounds the
decoded bytes one batch may hold across all of its payloads
(`StreamConfig::max_decoded_batch_bytes`, set by the ravel-server flag
`--otap-max-decoded-batch-bytes`, env `RAVEL_OTAP_MAX_DECODED_BATCH_BYTES`,
64 MiB by default; `0` is refused): the payload that would cross it is
refused before it is decoded, and the batch is nacked with
`INVALID_ARGUMENT` and the status message "decoded batch exceeds cap of N
bytes", N being the configured cap. The stream stays open when the refused
payload is the batch's first and was refused before it reached its decoder,
as this cap refuses it. When an earlier payload of the same batch was
already decoded, the decoders hold that payload's schema and dictionary
messages but not the refused one's, so the stream is ended after the nack and
the exporter reconnects with fresh decoder state; this holds for every
per-batch refusal, not only this cap. A payload whose IPC messages fail to
decode once they reach their decoder ends the stream too, even as the
batch's first: that decoder is removed with whatever messages it took, so
the stream's decode state no longer follows what the exporter sent on it.
Each
payload may decode to the 16 MiB per-payload cap, so a batch carrying
several payload types can need more than the default. The remedies are to
raise `--otap-max-decoded-batch-bytes`, or to lower the exporter's batch
size. Schemas and dictionaries arrive incrementally per stream; payloads
reference them by `schema_id`.
The receiver replies per batch with `BatchStatus` (ack/nack + retry hint).

This is NOT generic Arrow Flight. Flight's `DoPut` could carry the same
batches, but the OTel collector ecosystem speaks OTAP (`otelarrow`
exporter), so OTAP is the interoperable surface. Flight SQL is a query
surface and it ships, behind the `flight-sql` cargo feature, which the
published image builds (ADR-0006, docs/query-engine.md). No Flight ingest
path exists; if one is ever wanted, it reuses everything below except the
stream state machine.

## Why it fits Ravel

- OTAP acks are per `batch_id` on the stream. On a strict stream that is
  exactly our strict ack: reply `BatchStatus` only after the batch's flushes have data + commit
  objects durable. Commit tokens ride in the status details so
  read-your-write works over OTAP too.
- OTAP's value is dictionary-encoded repeated attributes. Our normalizer's
  hottest cost is canonical series identity; with Arrow dictionaries the
  BLAKE3 canonicalization runs once per distinct (resource, scope, attrs)
  combination per batch instead of once per point.
- Backpressure: `BatchStatus` carries retry hints; shard-actor channel
  fullness maps to it directly.

## Architecture

```
tonic OTAP stream
  -> per-stream state machine (schema store, dictionary deltas, zstd)
     bounded: max schemas, max dict bytes, max decompressed payload
  -> arrow-ipc StreamReader per payload -> RecordBatch set
  -> columnar normalizer (join attrs tables to points by parent_id,
     group by distinct label-set key, one SeriesId per group)
  -> Vec<NormalizedPoint> + Rejections (same admission limits as OTLP)
  -> IngestRouter::write (unchanged)
  -> BatchStatus ack with commit tokens after strict commit
```

`ravel-otap` holds the protocol decode and the normalizer. The gateway
wiring sits in `ravel-server` behind the `otap` cargo feature (default off):
with the feature on and `--otap` given, `ravel-server` links `ravel-otap`
and registers `ArrowMetricsService` on the same gRPC listener as the OTLP
services (`services/ravel-server/src/otap_grpc.rs`), driving the per-stream
`StreamState` and replying `BatchStatus` with commit tokens (see "Strict
ack" below). The default build links neither `ravel-otap` nor its arrow
dependency tree.

Dependency decisions:
- Vendored OTAP `.proto` files (Apache-2.0) compiled with protox, same as
  our own protos. No git dependencies (deny.toml forbids them, and no
  otel-arrow Rust crate is published on crates.io).
- `arrow` / `arrow-ipc` 59.x for IPC decode only; kept out of
  ingest-critical crates other than ravel-otap. The DataFusion query path
  also uses arrow-rs.

Safety (spec §19 applies in full):
- Decompressed-size caps per payload and per stream before allocation
  (zstd bombs), max schemas and max dictionary memory per stream, bounded
  stream count per connection, hard row-count caps cross-checked against
  IPC metadata before materialization.
- Arrow IPC parsing treats all offsets/lengths as untrusted. A byte-level
  mutation suite over `BatchArrowRecords` bytes
  (`crates/ravel-otap/tests/fuzz_mutation.rs`) runs in the ordinary test
  gate, alongside a decode-panic guard.
- A malformed batch nacks that `batch_id`; it never tears down the whole
  stream unless the stream state itself is corrupt.

## Id column transport encodings

otap-spec.md section 6.4 lets `id`/`parent_id` columns ride the wire DELTA-
or QUASI-DELTA-encoded instead of as literal values, declared via an
`encoding` Arrow field-metadata key (absent metadata means DELTA, the
spec's default). The normalizer (`ravel-otap::normalize`) decodes:

- `UNIVARIATE_METRICS.id` (section 5.3.1) and `id`/`parent_id` on
  `NUMBER_DATA_POINTS`, `HISTOGRAM_DATA_POINTS`, and `SUMMARY_DATA_POINTS`
  (sections 5.3.2-5.3.4): DELTA, applied whenever declared or when the
  `encoding` metadata is absent; PLAIN only when explicitly declared. A
  declared encoding that is neither `plain` nor `delta` is a typed
  rejection, not a guess. `quasidelta` is one such rejection on this core
  chain: it is a valid encoding only on the `*Attrs`/`*DpExemplars` columns
  below, never here.
- `parent_id` on the `*Attrs` tables (`RESOURCE_ATTRS`, `SCOPE_ATTRS`,
  `NUMBER_DP_ATTRS`, `HISTOGRAM_DP_ATTRS`, `SUMMARY_DP_ATTRS`,
  `NUMBER_DP_EXEMPLAR_ATTRS`, `HISTOGRAM_DP_EXEMPLAR_ATTRS`) and on
  `NUMBER_DP_EXEMPLARS`/`HISTOGRAM_DP_EXEMPLARS`: QUASI-DELTA (section
  6.4.3), applied whenever
  declared or when the `encoding` metadata is absent, since QUASI-DELTA is
  the spec default for these columns; PLAIN or DELTA only when explicitly
  declared. The equality columns that gate each run's delta-vs-absolute
  choice are the spec's: `type`, `key`, and the type's Active Field value
  for the `*Attrs` tables (Map/Slice types and null values are never delta,
  per section 6.4.3), and `int_value`/`double_value` for
  `*DpExemplars`. An unrecognized declaration is the same typed rejection
  as on the core chain, not a guess.

Not decoded:

- `EXP_HISTOGRAM_DATA_POINTS` is unaffected by any of the above: the
  normalizer already rejects that table outright as unsupported.

## Resource labels

A point's resource comes from the root table's nullable `resource` struct:
its `id` child (DELTA by default, accumulated over the non-null rows) names
the `RESOURCE_ATTRS` rows whose `parent_id` matches, within the same batch.
Those rows go through the builder the OTLP path uses
(`ravel_otlp::build_resource_labels_from`, ADR-2708 D4), so the same
resource gives the same labels on both transports: `job` from
`service.name`, prefixed `<service.namespace>/` when that is set;
`instance` from `service.instance.id`; each key on the resource attribute
allowlist under its sanitized name. When a resource repeats a key, the
first row in table order wins, and the two transports agree whenever a
resource's keys are unique. The same limits apply: more attributes than
`max_resource_attributes` rejects every point under that resource, and so
does a map/slice/bytes value or an overlong value on a key the builder reads
(the three service keys and the allowlist); keys outside the allowlist are
dropped and counted
on `ravel_ingest_resource_attrs_dropped_total`. A null `resource` row or one
with no matching attribute rows has no resource labels, and attribute rows
whose `parent_id` names no resource are ignored.

A resource that cannot be read is rejected, never read as no resource. A
METRICS `resource` column of the wrong type, or a `resource` column whose
`id` child has the wrong type, rejects every point in the batch. A `RESOURCE_ATTRS` table rejects every point under a resource when
its `parent_id`, `key`, `type`, `str`, `int`, `bool` or `double` column is
present and cannot be read, when its `parent_id` has a null slot (plain or
dictionary), or when its `parent_id` encoding is unrecognized; so does an
unrecognized encoding on the METRICS `resource.id` child. Points under no
resource are kept, and each rejected point is counted once. All of these
count as `reason="structural"` on `ravel_admission_rejected_total`.

A resource's point count, which its rejections carry, covers number,
histogram and summary points. Exponential-histogram points are rejected on
their own as an unsupported type and are not part of it, where OTLP counts
them under their resource. A resource whose only points are exponential
histograms is therefore never admitted on OTAP, and its dropped attributes
are not counted.

The attribute tables (`RESOURCE_ATTRS` and the data-point and exemplar
`*Attrs` tables) are read whether their columns are plain or
dictionary-encoded: `key` and `str` as `Utf8` or `Dictionary(UInt8|UInt16,
Utf8)`, `int` as `Int64` or `Dictionary(UInt8|UInt16, Int64)`, and `parent_id` as
`UInt16`, `UInt32` or `Dictionary(UInt8|UInt16, UInt32)`. The `type`
discriminants are otap-spec.md section 5.5.1's: 0=Empty, 1=Str, 2=Int,
3=Double, 4=Bool, 5=Map, 6=Slice, 7=Bytes, matching pdata's `ValueType`.

Before building any label, the normalizer projects the batch's resolved
label bytes and rejects the whole batch over
`max_resolved_label_bytes_per_request`, the bound the OTLP path applies
(ADR-2708 D2); the gateway charges that projection to the ingest byte
budget for the length of normalization. A summary point with more than
`max_summary_quantiles` quantiles is rejected on its own, as on OTLP.

Temporality follows the OTLP path (ADR-5698). A Sum or Histogram whose
`aggregation_temporality` is delta becomes delta points under the same names as a
cumulative one while `rseg` 8 is active, and is rejected as
`UnsupportedTemporality` while it is not. The server decides that once for each
batch, as for an OTLP request (docs/ingest.md, "Delta-temporality points"). When it
does not know the active version, it refuses a batch that holds a delta Sum or
Histogram whole, with the retryable status `UNAVAILABLE`. An unspecified, null or unknown temporality is rejected with the
gate open or closed. The gate, the causes and their texts are the ones in
`ravel-otlp`, so both paths refuse a Sum or Histogram for the same cause. An OTAP
sender does not get the text: the batch is acknowledged, and the rejection counts
as `reason="structural"`. The other metrics of the batch are kept. Exponential
histograms are rejected at any temporality.

Series stored before this release keep their data, but not every producer
keeps writing to them. A point whose resource carries labelled attributes
now lands in a new series that carries them. A producer that
dictionary-encodes its attribute columns moves to new series too, with or
without a resource: earlier releases read a dictionary-encoded `str` value
as empty, so that label was missing, and skipped the whole attribute table
when its `key` column was dictionary-encoded, so its points carried no
attribute labels at all. Those values now become labels. A point under no
resource whose attribute columns are plain keeps its series.

## Exemplars

`NUMBER_DP_EXEMPLARS` and `HISTOGRAM_DP_EXEMPLARS` rows are carried, not
just counted (ADR-0047). The two tables have identical columns, so one
decoder and one admission path serve both. Each row's own columns
(`time_unix_nano`, `int_value`/`double_value`, `span_id`, `trace_id`) become
a `ravel_types::Exemplar`, its attributes are joined from the matching
`*_DP_EXEMPLAR_ATTRS` table by the exemplar's `id`, and it attaches to:

- for a histogram, the bucket series whose `le` bound is the smallest at or
  above its value;
- for a gauge or sum, the data point's own series. A number point has no
  buckets, so there is no `le` bound to resolve.

Both are the rule the OTLP path applies to the same input. Admission goes
through the caller's `ravel_types::ExemplarCap` (one exemplar per series per
window, a security control per ADR-0047 decision 2), so
`normalize_decoded_with_exemplars` takes that cap by `&mut` from whoever
owns the long-lived per-shard state; `normalize_decoded` wraps it with a
batch-scoped cap. One cap and one output
vector serve every exemplar source in a batch, so a gauge point and a
histogram bucket compete for the same per-series window.

A row too malformed to carry (no value column set, which OTLP itself calls
an invalid exemplar; or no timestamp, which leaves nothing to place it in a
window), a row the cap turns away, and a row whose `parent_id` matches no
data point in its table all increment the `HistogramExemplarsDropped`
counter, which means "dropped by the cap, malformed, or orphaned". Despite
its name it covers every metric type, not only
histograms; it is not renamed, because the name reaches no operator-facing
surface (rejections surface through `Display` and `rejected_count()`, and
its `Display` string names no metric type) while a rename would break every
crate that matches on the variant. A `trace_id` or `span_id` cell that is
null, absent, or in a column of the wrong fixed width reads back all-zero,
the layout's convention for "absent"; it never rejects the exemplar
carrying it.

Exemplars attached to a data point that was itself rejected are dropped
with that point and are not counted separately, which is what `ravel-otlp`
does: counting them would give the same logical input a rejection class the
OTLP path does not produce, and ADR-0011 requires the two to agree.

A whole-request rejection is the other case, and there the count is
reported. When a request trips the wire-count bound or the exploded-point
bound, every exemplar it carried is lost with it, so both early returns
count them and report a `HistogramExemplarsDropped`. The count comes from
the three exemplar payloads' row counts rather than from a decode, so it
costs nothing and the rejection still happens before any exemplar is
grouped to a parent. `ravel-otlp` counts at both of its own early returns
for the same reason (ADR-0047 decision 2: the dropped-data counter must not
read zero while data is lost), and an OTAP-fronted deployment that left
them out would diverge from an OTLP-fronted one on the same overload input.

`EXP_HISTOGRAM_DP_EXEMPLARS` rows are counted as dropped, never carried.
The reason is structural, not a missing decode: `EXP_HISTOGRAM_DATA_POINTS`
is rejected as an unsupported metric type on this path (ADR-0017), so the
series an exemplar would attach to is never built.
When that changes, the attachment rule is the data point's own series, the
same as a gauge or sum: Ravel stores a native histogram as one series with
one native-histogram sample per timestamp rather than a set of exploded
`le`-bucket series, so resolving the exemplar's value to a bucket index
through the exponential schema's scale would name a series that does not
exist. This needs no ADR amendment: ADR-0047 decision 1 attaches an exemplar
to a `(series, ts_ns)`, and the explicit-bucket rule is a consequence of the
classic histogram exploding into several series, not a separate rule.

## What holds the contract

- **Differential gate** (`crates/ravel-otap/tests/differential.rs`). The
  same logical batch ingested via OTLP and via OTAP produces identical
  SeriesIds, samples, and rejection classes. A property-test regression seed
  file sits beside it. Rejection-class parity has its own suite
  (`otap_otlp_rejection_class_parity.rs`), because a class the OTAP path
  produces and the OTLP path does not is the failure ADR-0011 forbids.
- **Effective mode.** The stream's response metadata carries
  `x-ravel-effective-ingest-mode`, `buffered` or `strict`, once, when the
  stream opens. It names the mode of every batch the stream later
  acknowledges. `BatchStatus` is unchanged.
- **Acknowledgement mode.** The stream's mode is resolved once, from the
  stream-open metadata, by the same rule as an OTLP request
  (docs/consistency-model.md, "Acknowledgement semantics"): an
  `x-ravel-ingest-mode` value, else strict when the metadata carries an
  `x-ravel-idempotency-key` (OTAP writes no idempotency marker, so the key
  only selects strict), else the server's `--default-ingest-mode`, which is
  `buffered` unless the operator sets it. Under
  `--required-ingest-mode strict` every stream is strict, whatever its
  metadata says. On a buffered stream a crash can
  lose acknowledged batches, at the default flush settings about 2 s plus the
  flush for a buffer with at least 256 KiB of estimated object bytes, and
  about 40 s plus the flush for a smaller one. With `--idle-flush-byte-floor`
  set, a buffer below that floor can wait up to 1 h before its flush opens. Acknowledged rows can also be lost without a crash, when a
  flush cannot complete within its time budget (docs/consistency-model.md,
  buffered mode). Open the stream with `x-ravel-ingest-mode: strict`, or run
  the server with `--default-ingest-mode strict` or
  `--required-ingest-mode strict`, for no acknowledged loss in a crash or a
  storage outage.
- **Strict ack.** On a strict stream the gateway replies `BatchStatus` for a
  `batch_id` only after that batch's flushes have data and commit objects
  durable, with the commit tokens in the status details, so read-your-write
  holds over OTAP.
  `services/ravel-server/tests/otap_grpc.rs` drives that path in process
  using `ravel-otap`'s own encoder as the client.
- **Interop.** `services/ravel-server/tests/otap_collector_e2e.rs` runs a
  pinned OTel Collector Contrib in docker whose `otelarrow` exporter encodes
  with the upstream Go otel-arrow library, streams into an in-process
  `ravel-server` started with `--otap`, and reads the sample back through
  `/api/v1/query`. That substitutes an independent producer for the
  synthetic one, which is the interop bar ADR-0011 sets.
- **Bench panel.** `crates/ravel-otap/benches/ingest_panel.rs` measures OTLP
  against OTAP on the same workloads, where high attribute cardinality is
  OTAP's favourable case.

## Standing constraints

- The otel-arrow protocol still evolves and no Rust reference
  implementation is published to crates.io. The protos and golden captures
  are pinned to a release tag, and the differential and collector tests
  against the Go exporter are what catch drift.
- Arrow decode pulls a large dependency tree into one ingest crate. It is
  isolated in ravel-otap behind the feature flag and audited through
  cargo-deny; the gateway builds without it by default, and moving it to
  default-on needs a bench result that justifies the build cost.
- Arrow Flight `DoPut` ingest would need its own decision record. Flight SQL
  is the query-side surface and already ships behind `flight-sql`.
- The OTAP service accepts no gRPC message compression. The collector's
  `otelarrow` exporter compresses with zstd by default (gRPC encoding
  `zstdarrow<level>` on the Arrow stream, `zstd` when it falls back to plain
  OTLP), and Ravel refuses both, so the exporter drops the data. Set
  `compression: none` on the `otelarrow` exporter.
