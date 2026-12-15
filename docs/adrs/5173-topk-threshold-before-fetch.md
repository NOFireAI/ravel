# ADR-5173: A TopK on `ts` applies its threshold before the fetch

Status: Proposed (2026-12-15), revised the same day after an independent
review returned "accept with changes". Issue #5173, epic #5164. The number
is the issue number. This ADR changes no persistent format and no query
answer. It changes which bytes an `ORDER BY ts [DESC] LIMIT k` over `logs`
fetches. Code references are to the tree at `ec16c82`; the issue's trace
was written at `67dfcf6f2`, which is not an object in the checkout this ADR
was written from, so every line below was re-read at `ec16c82`.

The design is staged. **Stage A** is what this ADR decides and decomposes
into tasks: the TopK bound is tested against each existing planned unit
before that unit is fetched, and a statement the fast path takes today is
moved onto the planned route only where the catalog cannot already separate
its objects. **Stage B**, a queue of single blocks with a block-exact read,
is kept below as a later stage and is not decided here.

## Context

PENDING: context

## Decision

PENDING: decision

## Rejected alternatives

PENDING: rejected

## Consequences

PENDING: consequences

## Expected figures for the re-measure

PENDING: figures

## Changes to other ADRs

PENDING: other-adrs

## Task decomposition

PENDING: tasks

## What the review could not determine

PENDING: undetermined

## Open questions

PENDING: open-questions
