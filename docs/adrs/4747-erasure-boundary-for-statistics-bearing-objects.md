# ADR-4747: the erasure boundary for statistics-bearing objects

Status: Proposed (2026-12-01). Ticket #4747, epic #4749. One design for the
five objects that carry exact statistics of erased rows: the commit record
stamp, the compaction record part stamp, the snapshot entry stamp in a
`.csnap` part, the `.cstat` column statistics and the `.kidx` key-index
leaf. It answers #1848, #4716 item 4 and #4729 together, because each of
their decisions depends on the others.

Builds on ADR-0064 (selective subject erasure), ADR-0873 (the
declared-column stamp), ADR-0850, ADR-0942 and ADR-1413 (the fold-built
`.cstat`), ADR-2707 and ADR-4146 (`.kidx` leaves), ADR-0063 (the fold
reconcile pass), ADR-0042 and ADR-0055 (legal hold, credential scoping),
ADR-4561 (the late-commit fence) and ADR-4628 (write-time column
statistics). It does not reopen ADR-4628 question 6a (the guarantee covers
numeric values) or question 5 (the fold keeps tallying `.cstat` sums).

Migration classes touched (ADR-0066 decision 4): none in this draft, which
changes no code and no format. Per option: withholding `.cstat` fields
touches class B (`cstat`); changing `.kidx` slice cut points touches class
B (`kidx`, and the `catalog-head` copy of the slice bounds); a change to
`.csnap` entries touches class B (`csnap`); stopping the `BOOL` zero count
on stamps, or any new field on a completion record, touches class C
(`commit-record`, `compaction-record`, `rewrite-record`).

## Context

## Value inventory

## Decision

### (a) Completion rule

### (b) Object Lock posture

### (c) Legal hold over catalog objects

### (d) Opt-out scope

### (e) Stale objects after an erasure

## Options considered

## Consequences

## Residuals

## Open owner questions

## Changes to ADR-0064 and ADR-4628 on approval

## Format rule answers

## Test plan

## Task decomposition
