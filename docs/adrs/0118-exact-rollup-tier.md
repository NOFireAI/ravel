# ADR-0118: an exact rollup tier for long-range metrics, bound to the acceleration matrix

Status: Proposed (2026-12-01). Ticket #118, epic #4749.

Builds on ADR-3694 (decision 8: exact acceleration is a matrix and an
oracle, no lossy tier; decision 6: the L2 trigger), the exact acceleration
matrix in `docs/query-engine.md` and its test
`crates/ravel-promql/tests/exact_hour_statistics.rs`, ADR-0593 (L2, the
cross-hour exact run-merge, which owns the name L2), ADR-0913 (the `.magg`
pattern: immutable, snapshot-bound, HEAD-protected derived objects),
ADR-0849 (the snapshot-bound index plane and its lifecycle rule), ADR-0103
(the staleness-after-merge rule), ADR-0019 (retention per ingest hour),
ADR-4561 (the late-commit fence), ADR-4747 (the erasure boundary for
statistics-bearing objects) and ADR-4233 (the retained-data compatibility
contract).

Migration classes touched (ADR-0066 decision 4), per placement option of
decision (a):

- Option A1, the chosen one (catalog-side rollup parts named through a
  manifest from HEAD): class B only, two new derived catalog objects and a
  HEAD that carries a new field.
- Option A2 (catalog-side, referenced from `SnapshotPartRef`): class B.
- Option A3 (data-side objects under a new key prefix): class A for the
  objects and class C for any record that publishes them.
- Option A4 (a record reusing `CompactionRecord`): class C, and class A for
  its objects.

This draft changes no code and no format. It is written for the owner to
answer its questions; no task below starts before approval.

## Context

## The baseline

## Decision

### (a) The rollup object

### (b) Eligibility

### (c) No silent approximation

### (d) Build, supersession and sweep

### (e) Erasure and legal hold

### (f) Retention and late data

### (g) Cost, as predictions

## Options considered

## Consequences

## Residuals

## Open owner questions

## Contradictions found, reported and not fixed

## Format rule answers

## Test plan

## Task decomposition

## What this draft did not read
