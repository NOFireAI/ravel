# ADR-0013: Targeted Arrow zero-copy, DataFusion for SQL and relational operators only

Status: Accepted

Amends: none
Amended-by: ADR-0022, ADR-0954, ADR-2040

## Context

ADR-0006 deferred the Arrow/DataFusion question to Phase 3. That
evaluation is now due: a SQL analytics surface and Flight SQL interop are
wanted, RavelQL will need relational operators (where/project/join/stats),
and reimplementing a relational optimizer and executor by hand is wasted
effort. Separately, allocation churn is a measured bottleneck, inviting
zero-copy claims that must be checked against the
frozen RSEG v1 layout: TS pages are lz4-compressed, Gorilla and varint
encodings are transforms, page crcs force a full read of every payload
byte, and VAL_RAW_F64 payloads sit at unaligned offsets inside fetched
`Bytes`, while arrow `Float64Array` requires 8-byte alignment.

## Alternatives

1. Keep the custom engine only, add SQL by hand. Full control, no
   dependency weight, but we reinvent parsing, planning, optimization,
   and relational execution that DataFusion already does well, and Flight
   SQL interop never gets a standard implementation.
2. DataFusion everywhere, including PromQL evaluation lowered onto
   relational plans. Rejected: lookback, staleness, counter resets, and
   native histogram arithmetic do not map onto relational operators
   without semantic loss; ADR-0006/0007 already decided this and nothing
   has changed the facts.
3. DataFusion for SQL, RavelQL relational lowering, and Flight SQL only;
   custom evaluator and ingest untouched; zero-copy applied only where
   the format physically permits, with format-dependent alignment work
   deferred to an RSEG v2 decision.

## Decision

Option 3. Concretely:

- A new `ravel-sql` crate owns all datafusion usage: a `TableProvider`
  and `ExecutionPlan` pipeline over catalog snapshots and RSEG segments,
  reusing the existing fetcher and pruning (time bounds to
  `Catalog::resolve` under a widen-only soundness invariant, matchers to
  SERIES_TABLE), with cross-segment dedup as a dedicated streaming
  operator above a sort-preserving merge, never a per-partition scan
  property. Exposed as `POST /api/v1/sql` and later Flight SQL, both
  behind cargo features. ravel-query stays free of arrow and datafusion;
  ingest-critical crates keep the ADR-0011 isolation (arrow in
  ravel-otap only).
- Two security invariants with the same standing as ADR-0011's
  structural isolation: the SQL surface accepts exactly one read-only
  SELECT statement (DDL, DML, COPY, SET, multi-statement rejected at
  parse time, no object store registered in the SQL runtime; for Parquet
  tables and their DDL see the ADR-2040 amendment below), and every
  query runs in a fresh single-tenant `SessionContext` with no shared or
  cached runtime state. Relaxing either requires an ADR.
- Query budgets bridge to DataFusion through a budget-sized per-query
  memory pool and a tenant-delegating `MemoryPool` implementation;
  budget exhaustion is an error, never a partial result; spilling stays
  disabled. This hard-cap guarantee holds for scan, sort, and aggregate
  operators, which reserve through the enforced `try_grow` path; it is
  best-effort for join operators, which reach the pool through
  DataFusion's infallible `grow`/`resize` path. See the 2026-07-28
  amendment below.
- Exactness is enforced by a two-layer differential gate: the scan plus
  dedup output is compared against the PromQL merge path on the same
  snapshot (an independent implementation of the same dedup total order,
  including the value-bit-pattern tiebreak), and every
  DataFusion-executed operator is compared bit-exactly (f64::to_bits)
  against a reference executor fed from that independent path, on
  property-tested datasets. Aggregations run single-partitioned with
  deterministic input order, and avg stays out of the v1 SQL subset,
  until an ADR defines anything looser.
- Zero-copy work is limited to what RSEG v1 permits: refcounted
  `Bytes::slice` on the fetch path (today `FetchedRegions::slice` copies
  every sliced region via `Bytes::copy_from_slice`; the fix is Phase A
  work), prost Bytes fields and `arrow_ipc::reader::StreamDecoder` IPC
  decode in ravel-otap (zero-copy only when the external producer's IPC
  buffer alignment permits, measured by a copy-fallback counter), and
  SoA sample hand-off with lazy merge in ravel-segment/ravel-query,
  including a public SoA fetch surface the SQL scan consumes.
  Typed zero-copy views over raw-f64 pages are recorded as physically
  impossible in v1 (unaligned payloads, unaligned GET buffers); pursuing
  them is an RSEG v2 alignment decision through the format-change
  procedure, opened only after a measurement of raw-f64 page share.

Phasing: A: in-crate zero-copy with measurements, B: TableProvider and SQL
endpoint, C: Flight SQL, D: RavelQL lowering.

## Consequences

- SQL lands on a maintained optimizer and executor instead of a homegrown
  one, and Flight SQL becomes implementable from a standard trait.
- PromQL results remain byte-identical to today; the evaluator and its
  differential-vs-Prometheus gate are untouched.
- The workspace gains its heaviest dependency, contained behind a crate
  boundary and off-by-default features; arrow and datafusion versions are
  pinned in lockstep and upgraded deliberately, gated on the differential
  suite.
- Two query surfaces share one visibility semantics: one normative dedup
  total order (docs/catalog-and-mvcc.md) with two independent
  implementations (the PromQL merge and the SQL dedup operator) held
  equal by a scan-level differential gate, plus cross-surface tests at
  the same commit token.
- ADR-0006 is completed rather than superseded: the Phase 3 evaluation it
  promised has happened, and its core holding (custom evaluator for
  PromQL) stands.

## Amendment: memory ceilings are best-effort for joins

<!-- amendment-applies: sections="Decision" pointer="amendment below" -->

An independent ravel-sql audit found that the Decision's "budget exhaustion
is an error" clause and the pool implementation disagree on the `grow` path.
The code is correct; this amendment makes the ADR match it.

- The per-query and per-tenant memory ceilings are a hard cap for scan,
  sort, and aggregate operators. These reserve through
  `TenantDelegatingPool::try_grow` (crates/ravel-sql/src/memory.rs),
  which compares each request against both the per-query and the
  per-tenant limit and returns `ResourcesExhausted` when either would be
  exceeded. A large scan, sort, or aggregate errors, it never OOMs.
- The ceilings are best-effort once join operators reach the pool through
  DataFusion's infallible `grow`/`resize` path, the `MemoryPool` trait
  implementation's `grow` method on `TenantDelegatingPool`
  (`crates/ravel-sql/src/memory.rs`). That path grows both
  budgets unconditionally and is not checked against either limit;
  clamping it is not a valid fix, because `MemoryReservation` increments
  its own local size unconditionally after calling `grow`, so a pool that
  grows a different amount than requested desyncs the reservation's
  accounting and over-releases on drop. At least the nested-loop and
  sort-merge join operators use this path.
- Joins remain enabled in the v1 SQL subset. A non-equi self-join over
  `samples` is a legal single read-only SELECT and executes;
  `with_repartition_joins(false)` in the session config confirms joins
  are expected to run.
- Residual risk: a large join can allocate memory counted against neither
  ceiling, so a query's true footprint can exceed its configured budget
  with no error. Because the SQL process is shared and multi-tenant, a
  large enough overshoot can OOM the process in the worst case, dropping
  every tenant's in-flight query. There is no data corruption and no
  cross-tenant disclosure.
- Blast-radius mitigation, a per-tenant concurrent-query or query-memory
  limit that bounds how much a single tenant can commit at once, is
  tracked as a separate follow-up. It is not a precondition
  for keeping joins enabled.
- The gap is recorded, not demonstrated, by
  `crates/ravel-sql/tests/memory_ceiling_and_budget_errors.rs::grow_must_not_bypass_the_query_and_tenant_ceiling`.
  It asserts the invariant this path fails to hold: that after an infallible
  `grow(4096)` neither the query nor the tenant reserved count exceeds the
  1024 ceiling. That is exactly what the unconditional grow path violates
  today, so the test would fail if run. It is kept `#[ignore]`d
  (`"grow-path memory-ceiling probe; not wired as a gate"`) precisely for
  that reason: it is a recorded violated invariant and a known gap, not a
  demonstration of accepted behavior and not a failing gate.

## Amendment (2026-09-27): Parquet tables and table DDL (ADR-2040)

<!-- amendment-applies: sections="Decision" pointer="ADR-2040 amendment" -->

ADR-2040 replaces the first security invariant with "a SQL caller reads
only what an operator granted it, and never names a credential". Each of
the two parts below takes effect when its
task in epic #2040 lands: the store registry with the read task (issue
#2053), DDL with the DDL task (issue #2054). Until then the code enforces
the invariant exactly as the Decision above states it: `validate` refuses
all DDL and every session installs the empty registry.

- **DDL.** `CREATE EXTERNAL TABLE ... STORED AS PARQUET`,
  `CREATE OR REPLACE EXTERNAL TABLE` and `DROP TABLE` are admitted through a
  separate executor entry point. They require a `ddl` capability on the
  caller's token, and each is audited. `LOCATION` is an `s3://`, `gs://` or
  `az://` URL that must lie inside a location an operator granted the
  caller's tenant, and never inside Ravel's own data bucket. It never
  carries a credential. Every other statement kind stays refused, and the
  read path still admits exactly one read-only `SELECT`.
- **The store registry.** A query over a Parquet table runs in a session
  whose registry answers exactly one URL, `ravel-pq://<tenant_hash>/`, for
  the querying tenant. It refuses every other URL and every
  `register_store`. The store behind it serves only the files listed in
  the manifests that query resolved, each read pinned to the ETag and
  version the manifest recorded. Every other session keeps the empty
  registry.

The second invariant (a fresh single-tenant `SessionContext` per query) is
unchanged.
