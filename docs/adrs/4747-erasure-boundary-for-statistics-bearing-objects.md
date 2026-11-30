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

Line numbers below are approximate, at the dispatch ref (`d14905d`), and
every one was read for this draft.

### What `.done` claims, and what the pass checks

The guarantee's `.done` row says every record that existed at the
acknowledgement is gone from every live segment a snapshot resolves, and
names `.cstat` as the exception the pass does not cover
(`docs/consistency-model.md` near 899 to 905). ADR-4628 question 6a reads
the guarantee as covering every value of an erased record, numeric
included, and any figure one can be recovered from
(`docs/adrs/4628-write-time-column-statistics.md` near 866 to 890).

The completion pass reads no statistics. `bucket_erasure_completion`
(`crates/ravel-maintain/src/erasure_rewrite.rs` near 3185) lists the
bucket, reads its compaction and rewrite records, rebuilds the served set
the resolver would build, and blocks a request only through
`bucket_serves_subject` (near 3374), which looks at the event-time bounds
of live L0 records, live compaction parts and sibling rewrite parts. A grep
of that file for `cstat`, `column_stat`, `kidx` and `csnap` finds nothing;
`declared` finds only the empty stamp on rewrite parts (near 1595 and 1746)
and an unrelated footer comment (near 7277). `run_erasure_pass`
(`services/ravel-server/src/maintain.rs` near 4082) writes `.done` for every
request no bucket blocked (near 4150 to 4230) and reads no HEAD.

### What keeps a stale statistic referenced

The rewrite publishes new data objects and a rewrite record and drives no
tenant-catalog fold (`docs/object-store-contract.md` near 1836 to 1850;
#1848 comments 5693650348 and 5693789012). So the live HEAD keeps naming
the pre-rewrite `.csnap` part, with its `.cstat` and its `.kidx` leaves,
until a fold re-lists that hour. Three things make a fold re-list an hour
already folded:

- the fixed reconcile window, `DEFAULT_FOLD_RECONCILE_WINDOW_HOURS = 26`
  (`crates/ravel-catalog/src/config.rs` near 441), counted back from the
  previous fold's watermark (`docs/catalog-and-mvcc.md` near 3047 to 3053);
- the retention-frontier band, and a HEAD rebuild
  (`docs/catalog-and-mvcc.md` near 3019 to 3030);
- a targeted refold request (ADR-0064, targeted refold amendment). Its one
  production feed is the superseded-input sweep: `blocked_named_hours`, the
  hours it held because HEAD still names their inputs, go to the
  in-process `RefoldQueue` (`services/ravel-server/src/maintain.rs` near
  2995 to 3011; the queue near 273 to 301 of
  `services/ravel-server/src/fold.rs`, "a hint, never a durability
  dependency"). The deleting pass walks no rewrite still inside its
  protection horizon (`crates/ravel-maintain/src/sweep.rs` near 4437 to
  4439), so for an hour outside the window the hint is sent only after the
  rewrite is 25 h 5 min old (`DEFAULT_PROTECTION_HORIZON_NS`,
  `crates/ravel-maintain/src/config.rs` near 1854), on a full sweep.
  `refold_queue_for_maintain` (`services/ravel-server/src/fold.rs` near 599
  to 605) returns a queue only when `mode.runs_scheduled_fold()` and the
  fold is enabled; `runs_scheduled_fold` is `Mode::All` or `Mode::Maintain`
  (`services/ravel-server/src/config.rs` near 73). The only production
  caller of `Catalog::fold_with_refold_request` is the scheduled fold loop
  (`services/ravel-server/src/fold.rs` near 1017). `ravel-cli catalog fold`
  prints `refold_hours_reconciled` (`services/ravel-cli/src/catalog.rs` near
  678) and takes no hours.

So an hour outside the window, in a deployment whose maintain process runs
no scheduled fold, is re-listed only by the frontier band or a rebuild.
That case is issue #1920, open; its text was not available for this draft.

### What closes the query side today, and what it costs

No query answers from a stale statistic while a request is pending. The
`.cstat` load is refused when `snapshot.pending_erasure` is non-empty
(`logs_column_stats_eligible`, `crates/ravel-sql/src/executor.rs` near 5603
to 5616), and every stamp and dictionary reader first calls
`metadata_rewrite_stats_are_exact`, which needs `self.erasure` empty
(`crates/ravel-sql/src/logs_scan/mod.rs` near 2805 to 2816; callers
`declared_group_counts` near 3044, `declared_not_equal_count` near 2983,
`declared_column_sum` near 3098). `pending_erasure` holds every listed
`.dreq`, whether or not its `.done` exists (`list_erasure_state`,
`crates/ravel-catalog/src/catalog.rs` near 4669 to 4710), and the `.dreq`
sweep keeps a `.dreq` while the superseded-input sweep holds anything its
request's rewrites superseded, which includes an input the live HEAD still
names (`crates/ravel-maintain/src/sweep.rs` near 4421 to 4430).

That closes the exposure by a chain of lifetimes, which #1848 comment
5694272990 asks a fix not to rely on, and it has three costs. The stale
objects stay in storage, readable by any principal with read on
`catalog/<signal>/` keys, for as long as HEAD names them. Every
metadata-only answer of the tenant and signal scans for that time, not
only those over the erased hour. And the `.dreq`, which carries the
subject identifier, is kept for that time too.

### What the statistics give back

ADR-4628 decision 6 ("On #1848", near 519 to 531) derives that a sum
recovers a value: a retained pre-rewrite sum less the sum over the rows
the rewrite kept is the sum of the erased rows, which for one erased row is
its exact value. #4716 comment 7240584069 adds that every `ColumnStat`
carries a value dictionary with a count per value, for `I64` and `BOOL`
too; a pre-rewrite dictionary less a scan of the kept rows names the erased
value directly, with no arithmetic. #4729 adds that the `BOOL` zero count,
written since v0.37.0, says whether an erased value was `false`, and that
no statement reads it. The v0.37.0 notes list the `.cstat` part as a known
issue (`CHANGELOG.md` near 71 to 79).

### How an erased value travels

```mermaid
flowchart LR
  W["ingest flush, loader<br/>(log_declared_stats.rs)"] -->|stamp f20| CR["commit record<br/>c/shard/hour"]
  C["compactor, migrate, force 2<br/>(rlog.rs)"] -->|stamp f12| CP["compaction part<br/>c/shard/hour"]
  CR --> F["catalog fold"]
  CP --> F
  F -->|stamp f15| CS[".csnap part<br/>catalog/sig/snap"]
  F -->|ColumnStat f5-f9| CT[".cstat<br/>catalog/sig/idx"]
  F -->|key8 entries| KX[".kidx leaf<br/>catalog/sig/idx"]
  F -->|slice bounds f8| H["HEAD<br/>catalog/sig/HEAD"]
  H -.names.-> CS
  H -.names.-> CT
  H -.names.-> KX
  RW["erasure rewrite<br/>(stamps nothing)"] -->|rw record| CR2["rewrite record"]
  CR2 -->|only on reconcile,<br/>refold or rebuild| F
  CR -->|superseded-input sweep| D1["delete marker"]
  CP -->|superseded-input sweep| D1
  CS -->|catalog sweep, once<br/>unnamed and aged| D2["delete marker"]
  CT --> D2
  KX --> D2
  D1 -->|E_v, or R if locked| G["gone"]
  D2 -->|E_v, or R if locked| G
```

The dashed edges are what keeps a catalog object alive: the catalog sweep
deletes only what the current HEAD does not name
(`sweep_unreferenced_catalog_objects`, `crates/ravel-maintain/src/sweep.rs`
near 4134 to 4190). The rewrite record reaches the catalog only through the
fold, and only when a fold re-lists the hour.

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
