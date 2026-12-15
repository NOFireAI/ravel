# ADR-5189: A bulk logs load can publish L1 parts directly

Status: Proposed. Issue #5189. The number is the issue number. This ADR
changes no code, no stored object and no normative document. If an owner
accepts it, the documents named under "Documents that change on acceptance"
change in the same commits as the code, not before.

Every figure below is marked measured, derived or predicted, with its
source.

## Context

### Where a bulk load's time goes

Issue #5189 measured one searchbench load of the 1B logs tenant end to end
(run `searchbench-20261214T165301Z-25049-9034`, main `4a7fb7c74`; the timed
load is ADR-4991 decision 4, docs/adrs/4991-searchbench-on-s3.md:128):

| Phase | Wall seconds | Kind and source |
|---|---|---|
| Ingest (`ravel-cli load`) | 879 | measured, issue #5189 phase table |
| Seal wait | 2,340 | measured, issue #5189 phase table |
| Compaction to settled | 2,735 | measured, issue #5189 phase table |
| Fold | 345 | measured, issue #5189 phase table |
| Whole load | 6,306 | measured, issue #5189 phase table; the four rows sum to 6,299, and the 7 s left are the load's other steps |
| Compaction CPU | 2,531 of 5,724 core-seconds (44%) | measured, issue #5189 phase table; the share is derived |

### What a row pays today

Each row is decoded from Parquet, routed to its shard, sorted into an L0
block, encoded at zstd level 3, hashed and PUT as an L0 object with a
commit record (crates/ravel-ingest/src/log_shard.rs:1127, the L0
`RlogWriter`; the level is the ingest default,
crates/ravel-ingest/src/config.rs:1782). After the hour seals, compaction
GETs every L0 object, decodes it, restores the merge order, encodes again
at zstd level 3, hashes and PUTs the L1 parts and the compaction record
(crates/ravel-maintain/src/rlog.rs:1372, the merge entry; the level is the
maintain default, crates/ravel-maintain/src/config.rs:1759). Every row is
encoded twice and decoded from the store once between the two encodes.

### What the contracts say

Two sentences stand in the way of skipping the first encode:

- docs/catalog-and-mvcc.md:4310-4313: a compaction run writes its L1
  segments, then publishes one `CompactionRecord` that "names its exact
  input set", the sorted `(writer_id, writer_epoch, writer_seq)` list.
- docs/guides/ingest.md:754-757: the loader is an in-process caller of the
  log ingest router and "is not a parallel write path".

### What is left after issues #5187 and #3243

The plan for issue #5189 takes those two issues as landing first. In its
derivation they remove the seal wait from the load's wall time and divide
compaction's wall time by 8 (derived, issue #5189 plan):

    879 + 2,735 / 8 + 345 = 1,566 s

This ADR removes compaction from the load. Its floor is ingest plus fold,
879 + 345 = 1,224 s, plus the spill this ADR adds (derived). So on top of
those two issues it can win at most 1,566 - 1,224 = 342 s, 22% of the
1,566 s wall, and up to the 2,531 compaction core-seconds (derived, from
the measured table above). Whether that is worth a second write path is
what decision 12 decides.

### The building block

The ADR-3853 scatter route already decodes each L0 row once into scratch
extents, orders them and encodes once through the shared `RlogWriter`
(docs/adrs/3853-two-level-rlog-merge.md:1511-1552, S1; scratch extents
S4 at :1617; scratch factor at :3783). A loader already holds decoded rows,
so the scatter build can take its rows from the loader instead of from L0
objects, and the L0 encode, PUT, GET and decode drop out.

## Decision

```mermaid
flowchart LR
    subgraph today [Today]
        A1[Parquet file] --> A2[decode and route per shard]
        A2 --> A3[L0 objects and commit records]
        A3 --> A4[wait for the seal]
        A4 --> A5[compaction: GET, decode, order, encode]
        A5 --> A6[L1 parts and compaction record]
    end
    subgraph direct [load --direct-l1]
        B1[Parquet file] --> B2[decode and route per shard]
        B2 --> B3[scratch extents<br/>local, not durable]
        B3 --> B4[order and encode once<br/>shared RlogWriter]
        B4 --> B5[PUT L1 parts]
        B5 --> B6[conservation check]
        B6 --> B7[PUT compaction record<br/>naming elided inputs]
        B7 --> B8[acknowledge rows]
    end
    A6 --> R[reader: LIST the bucket, include the record's parts;<br/>a token for an elided input gets NotFound on its commit key<br/>and is satisfied by the record that names it]
    B7 --> R
```

### D1. Scope

An opt-in flag, `ravel-cli load --direct-l1`. Logs only. The loader refuses
it for a tenant with a clustering key, because the scatter build needs a
merge width of 1 ns, which only a bucket with no sort descriptor has
(ADR-3853 S2, docs/adrs/3853-two-level-rlog-merge.md:1553-1567). Without
the flag the load path is unchanged.

### D2. The record

One version 1 `CompactionRecord` per shard and ingest hour, level 1,
published with `CreateIfAbsent`. No proto change. Its inputs are elided
inputs: commit identities the loader reserves and never publishes as L0.
One identity per record: a fresh writer uuid per load, the epoch drawn as
`draw_writer_identity` draws it (crates/ravel-ingest/src/router.rs:274-277:
`rng.new_uuid()` and the clock's whole seconds), and seq 0. The record key
is the existing `l1.<input_set_hash16>.cmt` shape
(crates/ravel-commit/src/keys.rs:553), so the hash differs per load.

On acceptance the catalog document's sentence becomes: the record names its
exact input set, and an input may be elided, meaning its rows are carried by
the parts and no L0 object was ever published under it.

### D3. Equivalence

A direct-loaded bucket is in the state a compacted bucket reaches after the
superseded-input sweep (ADR-0018 decision 6,
docs/adrs/0018-l0-l1-compaction.md:195-211): a compaction record and its
parts, and no L0 commit record or data object for any input it names.
Readers and sweeps already handle that state, because every compacted bucket
whose superseded-input sweep has run is in it. Token resolution is ADR-0018 decision 5
(docs/adrs/0018-l0-l1-compaction.md:183-194): a token whose commit record
GET returns NotFound is satisfied by the compaction record whose input list
names it.

The proof is test S0-3 of the plan for issue #5189. Its outcome table was
not in this executor's dispatch; the owner copies it here, with its source,
before acceptance. Until then this decision is a claim, not a result.

### D4. The hour

The ingest hour is pinned when a shard's first part PUT starts. The record
must be published within `max_flush_lifetime` of the pin, or the load
aborts and publishes nothing for that shard. That keeps the ADR-0010 writer
interlock (docs/adrs/0010-spec-amendments-review-1.md:83-85): a write older
than `max_flush_lifetime` is never published, so the fold seals the hour
as it does for any flush (ADR-0018 decision 1,
docs/adrs/0018-l0-l1-compaction.md:120-126).

### D5. An exclusive bucket

At the pin, and again before the record PUT, the loader lists the bucket's
commit prefix and refuses if it holds any key. A commit that lands after the
second listing is served as a late L0 is today: the resolver includes an L0
record no input list names (ADR-0018 decision 5). A second compaction record
in the bucket would be served too, but raises
`compaction_input_set_conflicts`
(crates/ravel-catalog/src/catalog.rs:4211-4224), and the compactor never
touches a bucket that holds a compaction record again
(crates/ravel-maintain/src/compact.rs:2719-2721, `AlreadyCompacted`).

### D6. Order and bytes

Rows are ordered by `(stream, ts, chunk ordinal, row ordinal)` and encoded
once by the shared `RlogWriter` through the scatter build. The chunk ordinal
stands where the scatter route has the canonical input ordinal (ADR-3853 S1,
docs/adrs/3853-two-level-rlog-merge.md:1525-1533). For fixed input
identities the parts equal what compaction publishes from the same rows in
arrival order. The evidence is result S0-2 of the plan for issue #5189. It
was not in this executor's dispatch; the owner copies it here, with its
source, before acceptance.

Byte equality with a past load is not promised: writer ids are random
(crates/ravel-ingest/src/router.rs:275), so the input set hash, the record
key and the part keys differ per load.

### D7. Conservation

The rows routed to a shard, counted before the spill, must equal the rows
the extents hold and the sum of the parts' record counts. A mismatch is a
typed error and nothing is published for that shard. This is the ADR-0048
compaction conservation gate (docs/consistency-model.md:724-727) with the
loader's routed count in place of the inputs' `sample_count`.

### D8. Acknowledgement and crash

Rows are acknowledged, and the commit token printed, only after the record
PUT. A crash before it leaves unreferenced parts that no reader serves,
because a reader serves parts only through a record. A rerun draws a new
identity (D2). Scratch is never read on recovery: the scratch directory
follows ADR-3853 D2's lock and wipe rules
(docs/adrs/3853-two-level-rlog-merge.md:1617-1648, S4).

### D9. Stream order

Extents need every stream's ordinal before the first spill. The loader
first takes one pass over the mapped resource attribute columns to assign
them.

### D10. Memory and scratch

The spill charges the loader's byte budget of ADR-2614 decision 5
(docs/adrs/2614-loader-memory-typed-columnar-batch-and-byte-budget.md:161).
The build runs under the merge memory tracker (ADR-3853 S5,
docs/adrs/3853-two-level-rlog-merge.md:1650). Scratch is admitted at 3
times the predicted stored bytes before the first write, under the lock and
wipe rules of ADR-3853 D2. A real shard-hour spilled 1.985 to 2.015 times
its stored bytes on the scatter route (measured, the real shard-hour scratch
amendment, docs/adrs/3853-two-level-rlog-merge.md:3793-3797), and the
compactor's route admits a unit only when 3 times its stored input bytes
are free (:3808-3812). The loader takes the same factor.

### D11. Cost report

The load report gains: direct parts, records, scratch bytes, spill seconds,
build seconds, and the PUT requests and wire bytes of the direct path under
a phase of their own.

### D12. Go or no-go

Stage 0 of the plan for issue #5189 sets the bands below. The result column
is empty until stage 0 runs.

| Band | Source | Result |
|---|---|---|
| Decision ratio at most 0.8 | predicted, issue #5189 plan section 4 | |
| Tenant load after issues #5187 and #3243 above 1,400 s | predicted, issue #5189 plan section 4; the 1,566 s it is set against is derived in Context | |

The other stage 0 rows of section 4 were not in this executor's dispatch;
the owner copies them into the table, each with its source, before
acceptance.

The ADR is not accepted while the decision ratio is above 0.8, or while the
tenant run after issues #5187 and #3243 is at or under 1,400 s.

### Tests that fail on a wrong implementation

| Decision | Test | What it catches |
|---|---|---|
| D2 | S0-3 | a record whose inputs a reader or token resolve cannot handle |
| D3 | S0-3 | a reader or sweep that treats an elided input differently from a swept one |
| D4 | T-row acceptance test for the pin | a record PUT after pin plus `max_flush_lifetime` that is not aborted, under an injected clock |
| D5 | T-row acceptance test for the listing | a commit key seeded before the pin or between the pin and the record PUT that is not refused |
| D6 | S0-2 | parts that differ from compaction's over the same rows and identities |
| D7 | T-row acceptance test for conservation | a dropped or duplicated row that publishes, asserted with `FaultStore` counters showing zero record PUTs |
| D8 | T-row acceptance test for the crash | a token printed before the record PUT, a rerun that reuses an identity, or a recovery that reads scratch |

## Rejected alternatives

- **A record with empty inputs.** The input set hash would be constant, so
  every such record in a bucket has one key
  (crates/ravel-commit/src/keys.rs:553), and no commit token can resolve
  through a record that names nothing.
- **A version 3 record or a new key shape.** An older reader refuses a
  record version above its ceiling (crates/ravel-commit/src/record.rs:58)
  and an unknown key shape in the bucket listing
  (crates/ravel-commit/src/keys.rs:1500), and either fails the whole
  bucket. The supported-version sites change with it
  (crates/ravel-commit/src/record.rs:16-20,
  crates/ravel-maintain/src/compat_policy.rs:84-87,
  crates/ravel-maintain/src/compat_init.rs:753,
  crates/ravel-catalog/src/seal_divergence.rs:534). It buys an explicit
  marker and no behaviour.
- **Large sorted L0 objects and no compaction.** A bucket with two or more
  of them is compacted anyway (`min_compaction_inputs` default 2,
  crates/ravel-maintain/src/config.rs:1622), and compaction decodes and
  re-encodes every row (ADR-3853 scatter amendment,
  docs/adrs/3853-two-level-rlog-merge.md:1481-1487). A bucket left at L0
  keeps the 4-range GET cap per L0 segment
  (crates/ravel-query/src/fetcher.rs:411).
- **L0 on local scratch, then compaction in the loader.** Identical bytes
  by construction, but two encodes remain, so no CPU gain over issues
  #5187 and #3243.
- **A sort and encoder owned by the loader.** Forks the one writer, the
  objection ADR-0979 raised and ADR-3853 S3 answered
  (docs/adrs/3853-two-level-rlog-merge.md:1586-1615).
- **Loading into a past, sealed hour.** Publishes rows into an hour the
  fold already sealed.

## Consequences

- Logs gain a second write path. The documents listed below change in the
  same commits as the code.
- A reader sees a direct-loaded bucket appear whole at the record PUT, not
  object by object.
- A direct-loaded bucket is never compacted again (D5).
- A compaction record no longer proves that its inputs once existed in the
  store.
- A crashed direct load into an empty bucket leaves its parts until
  retention removes them: the unreferenced-part rule acts only in a bucket
  that holds a record or a tombstone
  (crates/ravel-maintain/src/sweep.rs:3911-3913).
- The loader needs local scratch of about 3 times the stored bytes of the
  shards it holds at once (D10).
- Metrics and spans are unchanged.

### Documents that change on acceptance

A grep of docs/ and README.md for "exact input set" and "parallel write
path" found these. None is edited by this ADR.

- docs/catalog-and-mvcc.md:4310-4313, the compaction protocol: an input may
  be elided (D2).
- docs/consistency-model.md:709-711, the compaction protocol summary: same.
- docs/concepts.md:317, compaction step 3: same.
- docs/guides/ingest.md:754-757, bulk import: `--direct-l1` is a second
  write path for logs.
- docs/deletion-and-gc.md:598, superseded input and unreferenced part: a
  record whose inputs never existed, and the crashed-load parts of the
  Consequences above.

Checked and not affected: docs/adrs/0064-selective-subject-erasure.md:224
(a `RewriteRecord`, not a compaction record), and the "parallel write path"
hits in docs/adrs/0042-compliance-custody.md:112,
docs/adrs/0055-storage-credential-scoping.md:30 and
docs/adrs/2637-raw-key-s3-listing.md:378 (a write path that bypasses
`ObjectStoreBackend`; the direct load does not).

## Task decomposition

The T rows of the plan's task table (issue #5189, plan section 5) were not
in this executor's dispatch. The owner copies them here before acceptance.

## Open questions for the owner

The plan's open decisions were not in this executor's dispatch; the owner
copies them here. Two came up while writing this ADR:

- The decision ratio of D12 is named but not defined here; its definition
  is in section 4 of the plan.
- The derivation in Context reads issues #5187 and #3243 as removing the
  seal wait and dividing compaction wall time by 8. If either lands with a
  different effect, the 1,566 s and the 22% ceiling are recomputed.
