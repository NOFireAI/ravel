# ADR-4747: the erasure boundary for statistics-bearing objects

Status: Accepted (2026-12-01). Ticket #4747, epic #4749. One design for the
five objects that carry exact statistics of erased rows: the commit record
stamp, the compaction record part stamp, the snapshot entry stamp in a
`.csnap` part, the `.cstat` column statistics and the `.kidx` key-index
leaf. It answers #1848, #4716 item 4 and #4729 together, because each of
their decisions depends on the others.

Amends: ADR-0063 (a re-fold request on a fold that does not advance), ADR-0064 (sections 4, 6 and 7, completion waits for the catalog HEAD), ADR-4628 (the `BOOL` zero count, a stamp's erasure bound)
Amended-by: ADR-0118, ADR-5255

Builds on ADR-0064 (selective subject erasure), ADR-0873 (the
declared-column stamp), ADR-0850, ADR-0942 and ADR-1413 (the fold-built
`.cstat`), ADR-2707 and ADR-4146 (`.kidx` leaves), ADR-0063 (the fold
reconcile pass), ADR-0042 and ADR-0055 (legal hold, credential scoping),
ADR-4561 (the late-commit fence) and ADR-4628 (write-time column
statistics). It does not reopen ADR-4628 question 6a (the guarantee covers
numeric values) or question 5 (the fold keeps tallying `.cstat` sums).

This revision carries the conclusions of the delegated review on #4747
(comment 7297723050). Where the delegated review settled a question from the code
and the accepted ADRs, the text below states the decision and
says "Settled by the delegated review on #4747 (comment 7297723050)". Every
code and document line it cites was read again in this tree before a
sentence rests on it; where a cite did not hold, the claim is qualified or
left out. The owner approved this ADR on 2026-12-01 (#4747, comments
7303013492 and 7303121381) and decided two of the three owner questions;
the third, a fact to collect, stays open ("Open owner questions").

Migration classes touched (ADR-0066 decision 4): none by this ADR itself,
which changes no code and no format. Of the decided items, stopping the
`BOOL` zero count on stamps touches class C (`commit-record`,
`compaction-record`), and `.csnap` entries in class B (`csnap`) only by
copying what those records hold; cutting `.kidx` slices between keys
touches class B (`kidx`, and the `catalog-head` copy of the slice bounds).
Neither moves a version (Format rule answers). The completion check, the
no-route counter and the erase status notice touch no class. No
completion-record field and no fold-side `.cstat` switch is proposed.

## Context

Line numbers below are approximate, at `d14905d`, the basis of this ADR,
and every one was read in that tree. Several documents changed after that
basis (#4751, below); a document cite here names this tree's line and
quotes its text.

### What `.done` claims, and what the pass checks

The guarantee's `.done` row says every record that existed at the
acknowledgement is gone from every live segment a snapshot resolves, and
names `.cstat` as the exception the pass does not cover
(`docs/consistency-model.md` near 902: "Every record that existed when the
request was acknowledged is gone from every live commit-record segment a
snapshot resolves"). In this tree that row names the `.cstat` exposure for
a tenant "with a `STR` or `BYTES` typed attribute column". The #4716
documentation wording, which the draft of this ADR said a separate task was
writing, has since landed in #4751, after this ADR's basis; it widens that
scope to `I64` and `BOOL` columns. The same row publishes the
`erasure_rewrite_deadline` as "default 72 h; a pending request older than
this raises an alarm metric". ADR-4628 question 6a reads
the guarantee as covering every value of an erased record, numeric
included, and any figure one can be recovered from
(`docs/adrs/4628-write-time-column-statistics.md` near 866 to 890).

The completion pass reads no statistics. `bucket_erasure_completion`
(`crates/ravel-maintain/src/erasure_rewrite.rs` near 3185) lists the
bucket, reads its compaction and rewrite records, rebuilds the served set
the resolver would build, and blocks a request through
`bucket_serves_subject` (near 3374), which looks at the event-time bounds
of live L0 records, live compaction parts and sibling rewrite parts. It
also holds every request of a bucket it may not judge yet or that a legal
hold covers (near 3208 to 3227); none of these paths reads a statistic. A
grep of that file for `cstat`, `kidx` and `csnap` finds nothing;
`column_stat` and `declared` find only the empty stamp on rewrite parts
(near 1595 to 1601 and 1746), test fixtures, and an unrelated footer
comment (near 7277). `run_erasure_pass`
(`services/ravel-server/src/maintain.rs` near 4082) writes `.done` for every
request no bucket blocked (near 4150 to 4230), and its completion step
reads no HEAD; the `.dreq` sweep it runs afterwards does, to find what
the superseded-input sweep still holds (`crates/ravel-maintain/src/sweep.rs`
near 4569).

### What keeps a stale statistic referenced

The rewrite publishes new data objects and a rewrite record and drives no
tenant-catalog fold (`docs/object-store-contract.md` near 1836 to 1850;
#1848 comments 5693650348 and 5693789012). So the live HEAD keeps naming
the pre-rewrite `.csnap` part, with its `.cstat` and its `.kidx` leaves,
until a fold re-lists that hour. Four things make a fold re-list an hour
already folded:

- an hour an operator-asserted seal holds open, which every fold re-lists
  until the margin passes it, a fold that does not advance the watermark
  included (ADR-0064, held-open refold amendment, near 912 to 928); it
  covers only hours sealed early, not an old hour a rewrite lands in;
- the fixed reconcile window, `DEFAULT_FOLD_RECONCILE_WINDOW_HOURS = 26`
  (`crates/ravel-catalog/src/config.rs` near 441), counted back from the
  previous fold's watermark (`docs/catalog-and-mvcc.md` near 3047 to 3053);
- the retention-frontier band (`docs/catalog-and-mvcc.md` near 3126 to
  3140), and a HEAD rebuild (near 3027);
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
  caller that passes hours to `Catalog::fold_with_refold_request` is the
  scheduled fold loop (`services/ravel-server/src/fold.rs` near 1017);
  `Catalog::fold` calls it with an empty request
  (`crates/ravel-catalog/src/fold.rs` near 4722). `ravel-cli catalog fold`
  passes an empty request (`services/ravel-cli/src/catalog.rs` near 528)
  and takes no hours.

So an hour outside the window, in a deployment whose maintain process runs
no scheduled fold, is re-listed only by the frontier band or a rebuild.
That case is issue #1920, open; its text was not available for this revision.

### Three facts the draft stated wrongly

- **The deadline alarm does not exist in code.** The `.done` row promises
  an alarm for a request pending past 72 h (above). The constant's own
  comment says "no knob or metric implements it yet"
  (`ERASURE_REWRITE_DEADLINE_NS`, `crates/ravel-maintain/src/erasure_rewrite.rs`
  near 3129 to 3135), and its only use in this tree is a test
  (`crates/ravel-maintain/tests/erasure_sweep.rs` near 1537 to 1592). A
  search of `deploy/prometheus/ravel.rules.yaml` finds no rule that names an
  erasure deadline. The doc comment of `run_erasure_pass` says a blocked
  request "alarms on `erasure_rewrite_deadline`"
  (`services/ravel-server/src/maintain.rs` near 4064), which no code backs
  ("Contradictions found, reported and not fixed", item 2). Issues #1375
  and #1129 track the alarm; their texts were not read for this revision.
  A request held past the deadline today raises nothing. (Task S6 landed
  the alarm: see the implementation correction below.)
- **The refold rate has a cap the draft did not count.** One fold
  re-lists at most `frontier_reconcile_max_hours` requested hours, default
  168 (`DEFAULT_FRONTIER_RECONCILE_MAX_HOURS`,
  `crates/ravel-catalog/src/config.rs` near 467; the cap applied to a
  refold request in `crates/ravel-catalog/src/fold.rs` near 7826, oldest
  first, the remainder "carried to whichever later fold the requester asks
  for it again"). A fold that does not advance its watermark runs no
  targeted pass unless an hour is held open (`fold.rs` near 5101 to 5102,
  the held-open path near 5125 to 5130, the no-op return near 5142 to
  5151), and the watermark follows the clock, so the effective rate is one
  targeted pass an hour (see the implementation correction below). One
  `RefoldQueue` entry keeps at most 1,024 hours,
  and "a merge past it keeps the smallest hours"
  (`REFOLD_ENTRY_HOURS_MAX`, `services/ravel-server/src/fold.rs` near 255
  to 257). Decision (a) states what that means for a wide request.
- **`--disable-fold` says it changes no result.** Its help text reads
  "Folding is a pure optimization for query resolve cost; disabling it
  never changes query results, only their cost (ADR-0020)"
  (`services/ravel-server/src/config.rs` near 1101 to 1108). That holds
  for answers. Under decision (a) the flag also keeps erasure requests from
  completing for a tenant that has a HEAD, so the text changes with the
  code (decision (a), task W2).

### What closes the query side today, and what it costs

No query answers from a stale statistic while a request is pending. The
`.cstat` load is refused when `snapshot.pending_erasure` is non-empty
(`logs_column_stats_eligible`, `crates/ravel-sql/src/executor.rs` near 5603
to 5616), and every stamp and dictionary reader that answers a statement
first calls `metadata_rewrite_stats_are_exact`, which needs `self.erasure`
empty
(`crates/ravel-sql/src/logs_scan/mod.rs` near 2805 to 2816; callers
`declared_group_counts` near 3044, `declared_not_equal_count` near 2983,
`declared_column_sum` near 3098). Plan-time stats pruning reads stamps
without that check (`crates/ravel-sql/src/logs_stats_prune.rs` near 97);
it only skips segments, and an erasure only removes rows, so no stamp value
reaches an answer through it. `pending_erasure` holds every listed
`.dreq`, whether or not its `.done` exists (`list_erasure_state`,
`crates/ravel-catalog/src/catalog.rs` near 4669 to 4710), and the `.dreq`
sweep keeps a `.dreq` while the superseded-input sweep holds anything its
request's rewrites superseded, which includes an input the live HEAD still
names (`crates/ravel-maintain/src/sweep.rs` near 4421 to 4430).

That closes the exposure by a chain of lifetimes, which #1848 comment
5694272990 asks a fix not to rely on, and it has three costs. The stale
objects stay in storage, readable by any principal with read on
`catalog/<signal>/` keys, for as long as HEAD names them. Every
metadata-only SQL answer over the tenant's logs scans for that time, not
only those over the erased hour, because the scan takes every pending
predicate of the snapshot (`snapshot_pending_erasure_predicates`,
`crates/ravel-sql/src/logs_provider.rs` near 149). And the `.dreq`, which carries the
subject identifier, is kept for that time too.

### What the statistics give back

ADR-4628 decision 6 ("On #1848", near 519 to 531) derives that a sum
recovers a value: a retained pre-rewrite sum less the sum over the rows
the rewrite kept is the sum of the erased rows, which for one erased row is
its exact value. #4716 comment 7240584069 adds that every `ColumnStat`
carries a value dictionary with a count per value, for `I64` and `BOOL`
too; a pre-rewrite dictionary less a scan of the kept rows names the erased
value directly, with no arithmetic. #4729 adds that the `BOOL` zero count,
which only records written by v0.37.0 carry (no producer writes it since
pull requests #4762 and #4775), says whether an erased value was `false`,
and that no statement reads it. The v0.37.0 notes list the `.cstat` part as a known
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
  F -->|key_index f8, key8_lo/hi| H["HEAD<br/>catalog/sig/HEAD"]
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

One row per carrier. "Recovers" means: given the retained object and the
rows the rewrite kept (which any reader can scan after the rewrite), the
figure states an erased value or narrows it. The lifetime columns assume
defaults; `T_f` is when a fold re-lists the hour or HEAD is rebuilt, `T_w`
the object's `last_modified`, `S` one sweep interval, `E_v` the
noncurrent-version expiry and `R` a locked version's retain-until, as in
`docs/object-store-contract.md` near 1855 to 1866.

| Carrier | Proto message and field numbers | Value-bearing figures | Which figure recovers an erased value, and how | Producer | Lifetime, no lock | Lifetime under a lock |
|---|---|---|---|---|---|---|
| Commit record stamp | `CommitRecord.declared_column_stats = 20` (`proto/ravel/commit.proto` near 47), each a `DeclaredColumnMinMax` (near 71): `min = 3`, `max = 4` as `DeclaredColumnStatValue` (`i64 = 1`, `b = 2`, near 56), `null_count = 5`, `sum = 6`, `sum_wide = 7`, `zero_count = 8` (near 84 to 93) | min, max (values), sum or sum_wide (`I64`), zero_count (`I64`, and `BOOL` on a record written by v0.37.0) | The pre-rewrite sum less the kept rows' sum is the erased rows' sum, one erased row's exact value (ADR-4628 decision 6, near 519 to 531). An extremum is a value. The zero count less the kept zeros is the count of erased zeros or `false` values | Logs flush and `ravel-cli load`: `build_one` (`crates/ravel-ingest/src/log_declared_stats.rs` near 907), which returns before the sum and zero count when the opt-out is set (near 926); `IngestConfig::emit_declared_stat_aggregates` (`crates/ravel-ingest/src/config.rs` near 868, default `true` near 970) | Swept first in its supersession chain (`docs/object-store-contract.md` near 1760), by `.done` + 25 h 5 min + up to two full sweeps (`docs/consistency-model.md` near 903), plus `E_v` on a versioned bucket | Locked on `t/*/*/c/*`: until `max(bound + E_v, R)` (`docs/deletion-and-gc.md` near 1204 to 1213). A HEAD-only catalog lock does not reach it |
| Compaction record part stamp | `CompactionPart.declared_column_stats = 12` (`proto/ravel/commit.proto` near 125), same message and fields. `RewriteRecord.parts = 8` (near 325) carries `CompactionPart` too, built with an empty stamp at every construction site read (metrics in `crates/ravel-maintain/src/erasure_rewrite.rs` near 1583 to 1601; spans in `crates/ravel-maintain/src/rspan_codec.rs` near 1038 to 1044; logs through an empty declared set, `erasure_rewrite.rs` near 1746 and `crates/ravel-maintain/src/rlog.rs` near 8345 to 8374) and forced empty by the fold and the resolver (ADR-0873, as `docs/adrs/4628-write-time-column-statistics.md` near 113 to 117 states), so a rewrite record is not a carrier | As the commit record | As the commit record, over the part's rows | Compactor, migrate and force 2: `build_stamps` (`crates/ravel-maintain/src/rlog.rs` near 6694), which calls `with_aggregates` (near 6743) only when the schema emits them (near 6727); `CompactorConfig::emit_declared_stat_aggregates` (`crates/ravel-maintain/src/config.rs` near 2663) | Swept last in its chain, after its inputs (`docs/object-store-contract.md` near 1760 to 1764); same bound as the commit record | As the commit record |
| Snapshot entry stamp in a `.csnap` part | `SnapshotEntry.declared_column_stats = 15` (`proto/ravel/catalog.proto` near 61), each the mirror `DeclaredColumnMinMax` (near 89) with the same fields 1 to 8 (near 95 to 109) | As the commit record | As the commit record; the fold copies each stamp entry that passes the validity check against the source record's row count, unchanged (`proto/ravel/catalog.proto` near 43 to 50 and 85) | The catalog fold, from field 20 or field 12 | Named by HEAD until `T_f`, then deleted by the catalog sweep at `max(T_f, T_w + 25 h 5 min) + S` (`sweep_unreferenced_catalog_objects`, `crates/ravel-maintain/src/sweep.rs` near 4134 to 4190), plus `E_v` | Locked on `t/*/catalog/*/*`: `max(max(T_f, T_w + protection_horizon) + S + E_v, R)` (`docs/object-store-contract.md` near 1861). A HEAD-only lock does not reach it |
| `.cstat` `ColumnStat` | `.cstat` at `t/<h>/catalog/<signal>/idx/<watermark>.<hash16>.cstat` (`crates/ravel-catalog/src/fold.rs` near 682 to 695), named by `SnapshotPartRef.column_stats = 7` (`proto/ravel/catalog.proto` near 165). Body: `ColumnStatsSegment.columns = 6` (near 293), each a `ColumnStat` (near 260): `non_null_count = 3`, `null_count = 4`, `min = 5`, `max = 6` as `ColumnValue` (near 239: `i64 = 1`, `b = 2`, `str_utf8 = 3`, `bytes_val = 4`), `dictionary_present = 7`, `dictionary = 8` of `DictEntry` (near 248: `value = 1`, `count = 2`), `sum = 9` | min, max, every dictionary value with its count, sum (`I64`) | A dictionary less a scan of the kept rows names each erased value and how many rows held it, with no arithmetic (#4716 comment 7240584069). A `BOOL` dictionary holds at most two entries, so it states the `false` count. min, max and sum as for the stamp. For `STR` and `BYTES` the value is verbatim | The fold only. `fold_value` (`crates/ravel-catalog/src/column_stats_build.rs` near 117) keeps min, max and a dictionary for all four types (`TallyState`, near 141); `I64` also keeps an `i128` sum, emitted when it fits `i64` (near 280 to 295). The dictionary is dropped past `DEFAULT_MAX_COLUMN_DICTIONARY_ENTRIES = 10_000` (`crates/ravel-catalog/src/snapshot_format/mod.rs` near 178) or by the ADR-1413 byte-ceiling degradation, largest first (`fold.rs` near 6088 to 6110); min, max, counts and sum are never dropped. No setting reaches it: a grep of `crates/ravel-catalog` for `emit_declared_stat_aggregates` finds nothing | As the `.csnap` part | As the `.csnap` part |
| `.kidx` leaf | `.kidx` at `t/<h>/catalog/<signal>/idx/<watermark>.<hash16>.kidx` (`crates/ravel-catalog/src/fold.rs` near 1836 to 1849), named by `SnapshotPartRef.key_index = 8` (`proto/ravel/catalog.proto` near 173). `KeyIndexLeafHeader` (near 321) `key8_lo = 7`, `key8_hi = 8`, and the body's `key8` entries. HEAD copies the bounds into `SnapshotKeyIndexLeafRef` `key8_lo = 6`, `key8_hi = 7` (near 309 to 310; `crates/ravel-catalog/src/snapshot_format/kidx.rs` near 749 to 757) | Every indexed `key8`: an `I64` value as its sign-flipped big-endian bytes (`key8_i64`, `crates/ravel-codec/src/key_idx.rs` near 105), a `STR` or `BYTES` value as the first 8 bytes of its blake3 (`key8_str` near 110, `key8_bytes`), an `Id16` trace id as its own first 8 bytes, unhashed (`key8_id16` near 98). Each inner slice bound | A `key8` present before the rewrite and absent from the kept rows is an erased row's key: reversible for `I64`, the trace id's first half for `Id16`, a check of a guessed value for `STR`. An inner lower bound is an indexed `key8` and an inner upper bound that key less one: `split_sorted` cuts at the next slice's first key (`kidx.rs` near 842 to 849), and a pass ends at the key it gave up, which "becomes the exclusive end of the pass's range" (`FieldBuild::cut`, `fold.rs` near 3596 to 3612), so the next slice's `key8_lo` is that key and the previous `key8_hi` is the key less one | The fold, for logs (declared key-index columns, and `trace_id` when `index_trace_id` is set, `fold.rs` near 1855 to 1915), spans (`trace_id`, always) and metrics (`label_value`, a hash, and the ADR-4146 series fields below); `ravel-cli catalog fold --rebuild-key-index` writes the same leaves through the fold's build (`crates/ravel-catalog/src/key_index_rebuild.rs`) | As the `.csnap` part. Inner bounds also sit in every HEAD version, which a versioned bucket keeps `E_v` after the next fold replaces it | As the `.csnap` part for the leaf. A HEAD-only lock keeps every HEAD version, and its inner bounds, until `R` |

Class closure. A grep of `proto/` for a field of type `ColumnValue` or
`DeclaredColumnStatValue` finds `DictEntry.value` and `ColumnStat.min` and
`max` (`.cstat`), the commit-side `DeclaredColumnMinMax.min` and `max`
(carried by `CommitRecord` field 20 and `CompactionPart` field 12, and so
by `CompactionRecord.parts` and `RewriteRecord.parts`, whose rewrite stamps
are empty), and the catalog-side mirror (carried by `SnapshotEntry` field
15). Nothing else under `proto/` holds either type; `queryfrag.proto` has no
stamp field. In `crates/ravel-catalog/src`, the `key8` functions are called
by `fold/series_index.rs` (`key8_id16` of a series id near 54, `key8_i64`
of a class ordinal near 371 and 830, not of a value), by `kidx.rs`
(`key8_bytes` of a metrics label name and value pair, near 196 to 201), by
`fold.rs` (`key8_str` of each label dictionary string for the metrics
`label_value` leaf, near 1958), and by `key_index_rebuild.rs` only inside
its test module (from near 1053). The ADR-4146 metrics series leaf
therefore holds hashes and ordinals, and the `label_value` leaf hashes,
never a label value verbatim. A logs leaf's keys are read from the data
object's KEY_IDX section, which `crates/ravel-logseg/src/key_index.rs`
computes with `key8_i64` and `key8_bytes` (near 74 to 75) and, for
`trace_id`, `key8_id16` (near 170); a spans leaf's keys are `key8_id16` of
the trace id (`crates/ravel-rspan/src/key_index.rs` near 41 and 65). Other catalog kinds hold no
value: name postings (`.npost`) hold metric names under ADR-0064 decision
7, and `SnapshotPartHeader` holds counts and hours. HEAD is the exception
the table states, through its copy of the `.kidx` slice bounds; see
Residuals (and, for the bounds since #4779, the implementation correction
below).

(ADR-5255's count index is one more carrier; see the ADR-5255 count index
amendment below.)

(ADR-0118's metrics rollup is one more carrier; see the metrics rollup
amendment below.)

## Decision

Accepted (2026-12-01). Each subsection gives the rule and its basis. A
rule the delegated review on #4747 (comment 7297723050) settled says so; a
rule that touches one of the three owner questions names it ("Open owner
questions" below).

### (a) Completion rule

**Rule.** Settled by the delegated review on #4747 (comment 7297723050),
as four rules:

1. A request is complete, and its `.done` is written, only when the
   served-set check of today blocks nothing for it
   (`bucket_erasure_completion`, `crates/ravel-maintain/src/erasure_rewrite.rs`
   near 3185) and the current HEAD of the tenant and signal names no
   snapshot entry for an object that the request's rewrites superseded. The
   pass asks for the refold itself. Rule 1 has a second condition: the HEAD
   read must be newer than the request's rewrites (see the fold race
   amendment below). (For a tombstoned bucket, see the fold race
   amendment's residual 18 and the implementation correction below.) Rule 1
   has a third condition, on the rollup days HEAD's manifest lists (see the
   metrics rollup amendment below, the rollup hold correction for a
   request with no gated chain, and the rollup scope correction for which
   requests and days it is judged for).
2. Completion does not wait for the stale catalog objects to be swept.
   Their deletion stays in the physical stage, with a bound counted from
   `.done` (decision (e)).
3. An hour outside the 26 h reconcile window
   (`DEFAULT_FOLD_RECONCILE_WINDOW_HOURS = 26`,
   `crates/ravel-catalog/src/config.rs` near 441) needs no special case.
4. With no refold route, `.done` is withheld.

**Why rule 1 is a defect fix, not a new guarantee.** The `.done` row
already claims the records are gone "from every live commit-record segment
a snapshot resolves" (`docs/consistency-model.md` near 902). A HEAD that
still names the pre-rewrite part makes that false. ADR-0064 decision 4
already says the pass "must not write `.done`" while "a stale folded
snapshot, outside the reconcile window, keeps resolving the pre-rewrite
input" (`docs/adrs/0064-selective-subject-erasure.md` near 398 to 410),
and states the out-of-window case as open (near 381 to 396); #1920 is that
residual, open. The completion pass reads no HEAD today
(`erasure_rewrite.rs` near 3185 to 3229).

**Why a refold removes the values.** `.cstat`: the fold builds one segment
per entry of the new part and reuses an old segment only by that entry's
content hash (`crates/ravel-catalog/src/fold.rs` near 6055 to 6058; the
baseline near 5837 to 5849 leaves out any part covering a changed hour), so
a superseded entry, which is not in the new part, has no segment. `.kidx`:
the carry maps each previous entry onto the new part by data object key
(near 3414 to 3421) and drops every pair whose entry has no new ordinal
(near 3729 to 3746), so a superseded entry's pairs are not carried. Stamps:
a rewrite part carries none (ADR-0064, declared-column stamp amendment,
near 1034 to 1038). The stamp code sites were not reopened for this
revision.

**Mechanism: one HEAD read per pass.** `bucket_erasure_completion` gains a
`_with_reach` form, as retention already has
(`retention_sweep_bucket_with_reach` and `maintain_bucket_with_reach`,
`crates/ravel-maintain/src/retention.rs` near 301 and 516), that takes the
pass's `SnapshotReachability` (its contract, and the server's use of the
per-call form, are in the implementation correction below; the order of
its HEAD read is in the fold race amendment). That cache reads HEAD at most once for a
pass and each part it names at most once, and its own comment calls a HEAD
GET per candidate "an S3-request-cost regression"
(`crates/ravel-maintain/src/reachability.rs` near 175 to 199).
`run_erasure_pass` builds one per tenant and signal and passes it down; the
cache type lives in ravel-maintain, so the server only builds and passes
it, and no part of task W1 moves into W2's files. The `_with_reach` form
calls `object_gate` alone (`reachability.rs` near 772), which returns
`Clear` without reading anything when it is given no object. It does not
call `marker_gate` (near 353): that step lists `maint/unn/` and can write an
unnamed-since marker, and completion deletes nothing, so it needs no
marker.

**Mechanism: the narrow test, per chain and per request id.** The objects
passed to `object_gate` are the inputs that the request's rewrites
superseded, chain by chain, as the superseded-input sweep already asks: a
chain HEAD still names is `Blocked(SnapshotBlock::Named)` and its hour is a
blocked hour (`crates/ravel-maintain/src/sweep.rs` near 1852 to 1856), and
the request ids applied on a held chain are its `held_request_ids` (near
1185 to 1189). A request is blocked only by a chain that one of its own
rewrites applied, so a late compaction that touched no row of the subject
does not block it. A chain the check cannot walk to its end, because a
generation's record is missing or unreadable, names no request id, so the
check also blocks every pending request of the tenant and signal while it
finds such a chain, as the `.dreq` release does: it holds every request
while any truncated bucket exists (`sweep.rs` near 1190 to 1194 and
4621). With that fallback `.done` and the `.dreq` release ask the same
question (of the supersession chains only: see the implementation
correction below). The gate has the three answers this rule needs: `Clear`;
`Blocked(Named)`, which blocks the request and queues the hour; and
`Blocked(Unreadable)`, which blocks it fail-closed (`SnapshotBlock` near
82 to 99, `SnapshotGate` near 108 to 114). An hour above HEAD's watermark
has no covering part, so no HEAD entry names its inputs; the gate still
reads every part HEAD names to prove the skip, and an unreadable part
blocks the request fail-closed (`reachability.rs` near 848 to 860). A HEAD
read that fails is an error for the bucket, which defers every request
that tick as a failed served-set check does today
(`services/ravel-server/src/maintain.rs` near 3899 to 3916); it is not read
as an empty HEAD. An absent HEAD passes (no longer for a request that has a
rewrite: see the fold race amendment below): with no HEAD no snapshot names
a catalog object, and the catalog sweep keeps every catalog object while
HEAD is absent (`sweep.rs` near 4156 to 4176).

**Request budget, predicted, not measured.** At most one HEAD GET per
tenant and signal per tick (see the fold race amendment and the
implementation correction below), and at most one GET of each `.csnap` part
HEAD names, no LIST of `maint/unn/` and no write, and zero requests when
no bucket reaches the check. The part figure is HEAD's part count, not the
covering parts: before it answers `Clear`, `object_gate` reads every part
the hour filter skipped (`clear_or_block_on_skipped`, `reachability.rs`
near 848 to 860), and the cache keeps each part to one GET per pass. A
build with the invariant evidence on calls the completion function a second time per bucket (`maintain.rs` near 4181 and
4353); that call shares the pass's cache, or the figure for such a build
is two HEAD GETs.

**The refold request reaches the process that folds.** When the check
blocks, the pass sends the blocked hours to the process's `RefoldQueue`,
the hand-off the superseded-input sweep uses (`maintain.rs` near 2685 and
3008 to 3011). The erasure pass runs in the process that owns shard 0 of
the pair (`owns_unit(..., 0)`, near 3114), and the fold of a pair is owned
by the owner of shard 0 (`FOLD_UNIT_SHARD = 0`,
`services/ravel-server/src/fold.rs` near 240 to 250), so the hand-off stays
in one process. The pass re-derives its blocked set on every tick, so a
lost or evicted entry is sent again and the queue stays a hint (near 273
to 301).

**The refold rate.** Derived from the code, not run. One fold re-lists at
most 168 requested hours (`DEFAULT_FRONTIER_RECONCILE_MAX_HOURS`,
`crates/ravel-catalog/src/config.rs` near 467; the cap in
`crates/ravel-catalog/src/fold.rs` near 7826). Only a fold that advances
the watermark runs the targeted pass, unless an hour is held open
(`fold.rs` near 5101 to 5102 and 5142 to 5151), and the watermark follows
the clock, so that is one effective pass an hour (task W6 changed this:
see the implementation correction below). N out-of-window hours
therefore take about the ceiling of N / 168 hours after the first pass,
which itself comes up to one hour plus one fold interval (default 300 s,
`services/ravel-server/src/config.rs` near 1113) after the hours are
queued:

- 30 days of hours is 720 hours; 720 / 168 = 4.29, so 5 h.
- 365 days of hours is 8,760 hours; 8,760 / 168 = 52.1, so 53 h.
- The refold alone passes the published 72 h at 72 x 168 = 12,096 hours,
  504 days of hours, and sooner once the rewrite's own time is added.

So the draft's "within about one hour" holds only up to 168 hours. One
queue entry keeps at most 1,024 hours, and "a merge past it keeps the
smallest hours" (`REFOLD_ENTRY_HOURS_MAX`, `services/ravel-server/src/fold.rs`
near 255 to 257). A request over more than 1,024 hours keeps its oldest
1,024 in the entry; the hours cut past that are not counted, and the pass
sends them again on a later tick once the lower hours are refolded and
leave its blocked set. The rate is unchanged and no hour is lost while the
pass keeps re-sending. Decided by the owner on #4747 (comments 7303013492
and 7303121381), 2026-12-01, owner question 1: the documents state the
refold term beside the 72 h figure (one fold re-lists at most 168
requested hours, so N out-of-window hours take about N / 168 passes), and
the fold runs the targeted pass on a fold that does not advance the
watermark whenever hours are queued (task W6). The figures above are the
rate without task W6.

**No refold route.** `refold_queue_for_maintain` returns `None` in a
process that runs no scheduled fold (`services/ravel-server/src/fold.rs`
near 599 to 605), and the on-demand fold and `ravel-cli catalog fold` pass
no hours (`services/ravel-server/src/fold_on_demand.rs` near 544;
`services/ravel-cli/src/catalog.rs` near 520 to 530), so a deployment
running `--disable-fold` has no route at all. There the pass withholds
`.done`, counts the request on a new counter of requests blocked with no
refold route, and logs the hours. No code raises the 72 h
`erasure_rewrite_deadline` alarm today (Context, "Three facts the draft
stated wrongly"), so without it a withheld `.done` is silent apart from
that counter: the alarm (task S6, #1375) lands before or with task W2
(S6 landed: see the implementation correction below). W2
also changes the `--disable-fold` help text
(`services/ravel-server/src/config.rs` near 1101 to 1108), which today says
disabling the fold "never changes query results"; it would then also keep
erasure requests from completing. The operator's levers are a maintain
process that runs the scheduled fold, or a refold-hours flag on `ravel-cli
catalog fold` (task S9). The pass does not run a fold of its own (Options
considered, option 3).

This is no regression for a deployment with no route. Today the `.dreq` is
kept anyway while HEAD names a superseded input (`sweep.rs` near 4421 to
4430), and the stale objects stay. The rule changes one thing there:
`.done` stops claiming completion.

(Rule 1 is unchanged for the count index: the entry check covers its
reference; see the ADR-5255 count index amendment below.)

### (b) Object Lock posture

**Rule.** Settled by the delegated review on #4747 (comment 7297723050).
For a tenant with erasure obligations, a lock scoped to
`catalog/<signal>/HEAD` is the recommended catalog scope. It is not the
only supported one, and it is not enough alone: the operator keeps `R` on
HEAD inside the erasure deadline, as for commit records. The contract
already names HEAD as "the object the immutability argument above actually
rests on" (`docs/object-store-contract.md` near 1880 to 1885). Retention on
commit records (`t/*/*/c/*`) stays supported, with its stamps inside
`max(bound + E_v, R)`, and the operator keeps `R` inside the erasure SLA
(`docs/deletion-and-gc.md` near 1204 to 1213). The same rule now covers
HEAD: a HEAD-only lock with `R` past the deadline keeps slice-bound keys
past the deadline. A whole-family catalog lock stays supported, with the
bound the contract states, which decision (a) shortens by making `T_f` no
later than `.done`.

A lock is a modifier the operator budgets, not a refusal. The documents
already say so: "An operator with erasure obligations must budget them
deliberately" (`docs/deletion-and-gc.md` near 1180 to 1183), and keep `D`
"inside their erasure SLA" (near 1200 to 1202; ADR-0064 decision 6, the
Object Lock bullet near 648 to 656); ADR-4628 question 6b states `R` on
commit records inside the erasure SLA
(`docs/adrs/4628-write-time-column-statistics.md` near 884 to 894). Among
lock and versioning settings, the one configuration the documents call
unsupported is versioning with no noncurrent-version expiry
(`docs/deletion-and-gc.md` near 1290 to 1295); the other they name is a
replica without delete-marker replication (near 1328 to 1334), which is
outside this ADR.
Decided by the owner on #4747 (comments 7303013492 and 7303121381),
2026-12-01, owner question 2: a lock past the deadline is not called
unsupported for such a tenant. A lock stays a modifier the operator
budgets: the documents state each posture's bound and the rule that `R` on
HEAD and on commit records stays inside the erasure deadline.

The three postures on one axis, with defaults:

| Posture | What stays after an erasure | Until |
|---|---|---|
| No retention on catalog keys | replaced HEAD versions, stale `.csnap`, `.cstat`, `.kidx` | the catalog sweep plus `E_v`; `E_v` after replacement for a HEAD version |
| Retention on HEAD only | each HEAD version's inner slice bounds; the rest as above | `R` for the bounds, or `E_v` after replacement if later |
| Retention on the whole family | every catalog carrier in the inventory | `R`, or the unlocked bound if later |

Who is affected: only a part whose key-index field has more than one
slice. That is every spans tenant with a large part (`trace_id` is always
indexed), a logs tenant with a declared key-index column or
`index_trace_id`, and metrics through a hash (Value inventory, `.kidx` row
and class closure).

Two levers exist today. `R` on HEAD inside the deadline is the general
one. `--no-fold-key-index-leaves` removes the bounds from new HEADs, but it
"re-partitions the tenant's history by entry count, drops the refs of every
part it re-encodes", every process that folds the tenant "must therefore
agree on the switch", and it takes the leaves away from the spans
`trace_id` lookup, which "reads the leaves where they exist (tier 2)"
(`services/ravel-server/src/config.rs` near 1116 to 1145). It is not
general advice.

A HEAD-only lock is not value-free (for the bounds since #4779, see the
implementation correction below). HEAD holds a copy of every `.kidx`
slice bound (`SnapshotPartRef.key_index = 8`, `proto/ravel/catalog.proto`
near 173), and every inner lower bound is an indexed `key8` and every
inner upper bound is one less than the next slice's first key (Value
inventory, `.kidx` row). So every locked HEAD version keeps, until `R`,
the `key8` at each inner slice boundary of every part's every key-index
field: a value verbatim for an `I64` field, the first 8 bytes of a trace id for `trace_id`
(every spans tenant, and a logs tenant with `index_trace_id`), a hash
prefix for a `STR` or `BYTES` field or a metrics label. Those keys are
covered: ADR-4628 question 6a covers "every label and attribute value of
an erased record, numeric included, and any figure one can be recovered
from" (near 866 to 883), and ADR-0064 already counts a `key8` as a subject
value (kidx subject-values amendment, near 937 to 945). A fold writes a new
HEAD version each time HEAD changes, and under a HEAD lock each one is
locked. Decision (f) states this in the documents now; decision (g) narrows
it for new HEADs; Residuals item 1 carries what stays.

**Open with the owner.** Owner question 3 (the retention facts per
deployment) bears on how urgent this is. It does not change the rule.

### (c) Legal hold over catalog objects

**What the code does.** Established, with these citations:

- A hold whose prefix covers a catalog key stops the catalog sweep from
  deleting it. `sweep_unreferenced_catalog_objects` checks
  `lease.is_protected(&meta.key)` for every candidate
  (`crates/ravel-maintain/src/sweep.rs` near 4195) and admits every delete
  through the batch's hold re-read (near 4240). `LegalHoldCheck::is_protected`
  is a prefix match (`crates/ravel-maintain/src/legal_hold.rs` near 365 to
  369), and a hold scope is one key prefix (near 39). The production driver
  passes the tick's `LegalHoldCheck` (`services/ravel-server/src/maintain.rs`
  near 2550 to 2560, and the call near 3068). So a hold on
  `t/<tenant_hex>/`, or on `t/<tenant_hex>/catalog/`, keeps every unnamed
  `.csnap`, `.cstat` and `.kidx` of the tenant. A shard hold does not:
  `shard_hold_scopes` returns the shard's `l0/`, `c/` and `l1/` prefixes
  only (near 41 to 48, and near 135).
- The erasure pass does not consult a hold on catalog keys.
  `bucket_is_held` (`crates/ravel-maintain/src/erasure_rewrite.rs` near
  673 to 683) checks the bucket's commit, compaction and rewrite record
  keys only, and `bucket_erasure_completion` calls it (near 3222). So a
  hold scoped to `t/<tenant_hex>/catalog/` pauses neither the rewrite nor
  the completion.

**Rule.** A hold wins over the physical stage for catalog objects, as for
data (ADR-0064 decision 6): a held stale `.csnap`, `.cstat` or `.kidx`
stays until the hold clears, and its erasure clock is paused. A hold on
catalog keys does not pause the rewrite, the refold or `.done`, because
under decision (a) none of them deletes a catalog object, and a stale
object that HEAD no longer names is not resolved by any new snapshot. (A
hold whose scope also covers the bucket's commit records pauses the rewrite
and `.done`: see the whole-tenant hold correction below.) The
catalog sweep counts the unnamed objects it kept because of a hold, per
tenant and signal, as an operator metric (task W1); `CatalogSweepOutcome`
has no such count today, only `deleted`, `kept` and the per-kind deletes
(`crates/ravel-maintain/src/sweep.rs` near 4014 to 4036), and the count is
a per-run figure that is not stored anywhere (task W1 did not add it: see
the implementation correction below; how it landed, and why its series is by
signal: see the W2 closing correction below). This agrees with ADR-0064
decision 6: a hold wins over destruction, and a refold destroys nothing.
The rule describes what the code does today: the catalog sweep honours a
hold (`sweep.rs` near 4195 to 4198), and the completion pass checks holds
on bucket records only (`erasure_rewrite.rs` near 3222).

**The `erase status` notice.** Settled by the delegated review on #4747
(comment 7297723050). `ravel-cli erase status` builds its answer today from
a LIST of `del/` and each request's state only
(`services/ravel-cli/src/erase.rs` near 673 to 700). It gains one notice
for the tenant and signal, not per request, in this wording: "A legal hold
keeps N unnamed catalog objects of this tenant and signal. They may hold
statistics of erased rows." With a count of zero the notice is absent. The
command derives N itself: it lists the tenant's `catalog/<signal>/snap/`
and `idx/` keys, reads HEAD, and tests each unnamed key against the active
holds with the CLI's own `LegalHoldCheck` (`services/ravel-cli/src/hold.rs`)
(whose `LegalHoldCheck` it is, and what the command does with no HEAD,
are in the implementation correction below). The notice makes no claim about any one request.

Neither narrowing to the request works:

- **By hours.** A catalog key holds the part's watermark hour and a hash,
  nothing else (`crates/ravel-catalog/src/fold.rs` near 682 to 695). The
  hours a part covers are in its header, so matching by hours costs one GET
  per held object. A request's window is event time and parts are keyed by
  ingest hour, so the match also needs the entries.
- **By time.** "Written after `.done`, so clean" holds only for a `.done`
  written under the catalog check of decision (a). Every `.done` that
  exists today was written without it, and so is one an older maintain
  process writes during a rolling upgrade. For those, a later fold can
  re-encode a part without re-listing the stale hour; the new `.cstat` then
  reuses the old segment by content hash (`fold.rs` near 6055 to 6058) and
  the new leaf carries the old pairs (near 3729 to 3746), in objects
  written after `.done`. A time filter would hide them.

A line per request would need the completion record to say that the
catalog check ran. That is the new field Format rule answers lists as not
proposed. The format rule allows it, but a field number is permanent, and a
status line does not earn one. Safety does not need it either: the `.dreq`
release still waits while HEAD names a superseded input (`sweep.rs` near
4421 to 4430). No completion-record field is proposed.

ADR-0064 decision 6 promises a cause for a held request that no producer
writes; that is reported under "Contradictions found, reported and not
fixed", item 1, and this ADR does not repeat the promise.

### (d) Opt-out scope

**What the code does.** The ingest and compactor settings withhold stamp
fields 6 to 8 and nothing else (`build_one`,
`crates/ravel-ingest/src/log_declared_stats.rs` near 926; `build_stamps`,
`crates/ravel-maintain/src/rlog.rs` near 6727). ravel-catalog never reads
either setting (a grep of `crates/ravel-catalog` for
`emit_declared_stat_aggregates` finds nothing), so every `.cstat` keeps its
sum, its dictionaries, and the min and max of every declared column,
`I64` and `BOOL` included, with the switch set. No producer writes the
`BOOL` zero count, switch or not: the flush and `ravel-cli load` stopped in
pull request #4762, and compaction, migrate and force 2 in pull request
#4775 (`log_declared_stats.rs` near 90 to 94; `build_stamps`, `rlog.rs`
near 6709 to 6719). Only a record written by v0.37.0 carries one. The `.cstat`
dictionary of a `BOOL` column has at most two entries, so the 10,000 cap
does not drop it, and the ADR-1413 byte-ceiling degradation drops the
largest dictionaries first (`crates/ravel-catalog/src/fold.rs` near 6088 to
6110), so a `BOOL` one is among the last to go. A folded hour's `.cstat`
therefore states, switch or not, the `false` count of each declared `BOOL`
column whose dictionary the ceiling kept. Its basis is the record-level
cells, where the stamp's is the merged view
(`docs/adrs/4628-write-time-column-statistics.md` near 93), so the two
counts agree when the column's values sit on the records.

**Rule.** Settled by the delegated review on #4747 (comment 7297723050),
for #4729 (the draft's question 1) and #4716 item 4 (the draft's question
5):

- The switch stays a stamp switch. It withholds no `.cstat` field and no
  `.kidx` entry, and the documents say so in one sentence beside the
  switch. The supported answer to the `.cstat` exposure under a lock is the
  lock scope of decision (b), with its `R` rule.
- For `BOOL`, every producer stops writing the stamp zero count (field 8)
  whatever the switch says. It narrows what a locked record holds, it can
  be undone (turning the write back on is one line per producer), and it
  needs no format version. It is its own ADR-4628 amendment
  (decisions 2 and 3, "Changes to ADR-0064 and ADR-4628"), not
  part of this ADR's approval, in two halves: the ingest half (task S7)
  landed in pull request #4762 and the compactor half (task S8) in pull
  request #4775, in the same release. The `I64` zero
  count is unchanged: `COUNT(*) WHERE col <> 0` reads it
  (`stamp_equal_count`, `crates/ravel-sql/src/logs_scan/mod.rs` near 1224
  to 1263).
- It is not retroactive. A record written by v0.37.0 keeps field 8, a
  locked one until its retain-until, and a `.csnap` entry until its part is
  re-encoded. A folded hour's `.cstat` still states the `false` count
  through the `BOOL` dictionary (above). So the change narrows commit
  records, compaction records and `.csnap` entries, which are what a
  commit-record lock holds; it does not narrow `.cstat`. The release note
  states these limits.
- The `BOOL` arm of `stamp_equal_count`, the decode clauses and the
  carriage stay: they serve the records v0.37.0 wrote.
- No switch withholds `.cstat` sums, dictionaries or whole `I64` and `BOOL`
  entries in this ADR. ADR-4628 question 5 already decided the fold keeps
  tallying: "Stopping the tally needs its own issue with the fold cost
  measured" (`docs/adrs/4628-write-time-column-statistics.md` near
  850 to 854); no such measurement exists. No switch exists to reuse: the
  catalog's settings hold a `.cstat` cache size and nothing that stops the
  build (`crates/ravel-catalog/src/config.rs` near 631 to 653), and the
  fold builds a `.cstat` whenever the tenant has typed attribute columns
  (`fold.rs` near 6051 to 6053).

**Why stopping the `BOOL` zero count costs no answer.** A `BOOL` stamp with
no zero count is already a written, valid state: every stamp before
v0.37.0 has none, and every stamp written under the opt-out has none,
because `build_one` returns before the zero count when the switch is set
(`crates/ravel-ingest/src/log_declared_stats.rs` near 907 to 932) and the
compactor calls `with_aggregates` only when the schema emits them
(`crates/ravel-maintain/src/rlog.rs` near 6727 to 6753). The stamp check
tests a zero count only when one is present
(`crates/ravel-commit/src/declared_stats.rs` near 536 to 562), and the
fold's coverage figure counts carriers whose stamp list is non-empty, not
fields (`crates/ravel-catalog/src/declared_stats.rs` near 186 to 205), so
an absent field 8 raises no false alarm. "Absent means scan" is ADR-4628's
own rule (near 327 to 334). The one reader, the `BOOL` arm of
`stamp_equal_count`, is reached only from a physical not-equal of a column
and a literal (`crates/ravel-sql/src/metadata_agg.rs` near 405 to 428),
and the planner turns `f <> false` into `f` and `f <> true` into `NOT f`
first (`crates/ravel-sql/tests/logs_stamp_guards.rs` near 361 to 366).
Whether another statement route, such as a bound parameter, reaches the
arm is not established; it does not change the rule, because with the
count absent the arm falls to its min and max path (`logs_scan/mod.rs`
near 1244 to 1263), so the answer is the same, from min and max or from a
scan. ES|QL has no stamp reader of its own: `crates/ravel-esql/Cargo.toml`
depends on ravel-promql and thiserror only. The ClickBench entry tenant has
no `BOOL` column (ADR-4628 near 602 to 603).

**When the `.cstat` question reopens.** A fold-side switch would help one
deployment shape only: erasure obligations, a lock on the whole catalog
family that must outlast the deadline, and no `STR` or `BYTES` typed
column. It is reopened only by a fact from owner question 3 showing such a
deployment exists, and then through its own issue with the fold cost
measured, as ADR-4628 question 5 requires.

### (e) Stale objects after an erasure

**Rule.** After a rewrite applying request Q, these objects are stale, and
each has one deletion path and one stated bound:

| Stale object | Deleted by | Bound once decision (a) holds |
|---|---|---|
| Superseded commit records and compaction records, with their stamps | the superseded-input sweep, chain by chain (`docs/object-store-contract.md` near 1760) | `.done` + `protection_horizon` + up to two full sweeps (`docs/consistency-model.md` near 903), plus `E_v`; `max(bound + E_v, R)` if locked |
| The pre-rewrite `.csnap` part, its `.cstat` and its `.kidx` leaves | the catalog sweep, once HEAD no longer names them and they are older than `protection_horizon` (`crates/ravel-maintain/src/sweep.rs` near 4180 to 4193) | `max(T_done, T_w + protection_horizon) + S`, plus `E_v`; with `R` as the outer `max` if locked, because decision (a) makes `T_f` no later than `T_done` |
| Earlier HEAD versions, with their `.kidx` slice bounds | nothing: no erasure step and no sweep deletes HEAD. The catalog sweep lists only `snap/` and `idx/` (`sweep.rs` near 4148 to 4154), and the shipped Maintain policy denies delete on `catalog/<signal>/HEAD` only (`docs/object-store-contract.md` near 1872 to 1873). Each fold replaces HEAD, and a versioned bucket keeps the replaced version as noncurrent | `E_v` after the fold that replaced it. Every version naming the pre-rewrite part is replaced no later than the refold decision (a) waits for, so `.done` + `E_v`; under a HEAD lock `max(.done + E_v, R)`, with the operator keeping `R` inside the erasure deadline (decision (b)) |
| Any copy the query-node disk cache holds (ADR-0046; which catalog objects it caches is not established) | entry max-age | 24 h after the sweep (`docs/consistency-model.md` near 904) |

`T_f` no later than `T_done` holds under the condition the fold race
amendment below adds to decision (a).

Settled by the delegated review on #4747 (comment 7297723050), through
decisions (a) and (b). The physical-stage row of the guarantee then states
one bound for every carrier as a function of `.done`, instead of one
function of `T_f` for catalog objects that no record observes, and HEAD
has its own row with the `R` rule. The current HEAD loses a part's bounds
when a fold re-encodes that part; after the refold the re-encoded part's
bounds are computed from the keys of its kept rows alone (an inner
`key8_lo` is a kept key, and the `key8_hi` below it is that key less
one), so no bound in the new HEAD is derived from an erased row's key
(derived from the cut sites in decision (g), not run) (false: see the
implementation correction below). No new sweep is
needed:
the existing catalog sweep already lists `snap/` and `idx/` and deletes
what HEAD does not name (near 4134 to 4200).

(Two rows for the count index join this table; see the ADR-5255 count
index amendment below.)

(One row for the metrics rollup joins this table, and the `.csnap`, `.cstat`
and `.kidx` row gains an exception while HEAD names a rollup manifest that
cannot be read; see the metrics rollup amendment and the rollup hold
correction below.)

### (f) HEAD exposure stated in the documents now

**Rule.** Settled by the delegated review on #4747 (comment 7297723050).
The documents state HEAD's exposure now, as a fact, in task S2. No open
owner question bears on it, and a stale document is a defect. ADR-0064
gets change A ("Changes to ADR-0064 and ADR-4628", below); the lever text
of ADR-4628 question 6b is an accepted decision and waits for its own
amendment.

The sentences to correct, at this tree's lines:

- `docs/object-store-contract.md` near 1790 to 1794 lists "The HEAD
  pointer" among the objects that carry "identities, hashes, counts,
  timestamps, and metric names only".
- `docs/object-store-contract.md` near 1880 to 1885: an operator who wants
  the immutability guarantee "without the retention half" scopes the lock
  to `catalog/<signal>/HEAD` alone. HEAD has a retention half: its `.kidx`
  slice bounds.
- `docs/deletion-and-gc.md` near 1258 to 1288, the bullet on retention over
  the catalog keyspace, which points to the contract's HEAD-scoping advice
  (near 1286 to 1288).
- `docs/consistency-model.md` near 902, the `.done` row.
- The operator guides that repeat the HEAD-scoping advice:
  `docs/guides/operations/deployment.md` near 249 to 256,
  `docs/guides/disaster-recovery.md` near 140 to 148 and the "Every level"
  row near 931, and `docs/guides/kubernetes.md` near 1476 to 1481.
- The next release notes correct the v0.37.0 known issue (`CHANGELOG.md`
  near 71 to 79: "A catalog lock scoped to `catalog/<signal>/HEAD`, the
  second option above, keeps `.cstat` out of the lock"). The old entry
  stays.

What the new text states:

- What a bound holds, per key type (`crates/ravel-codec/src/key_idx.rs`
  near 69 to 115). An inner lower bound is the `key8` of a stored value,
  and the upper bound of the slice before it is that `key8` less one, so
  both disclose the same stored key (for the bounds since #4779, see the
  implementation correction below). For an `I64` field that key is the
  value itself in order. For an `Id16` field (`trace_id`) it is the first
  8 bytes of a stored id. For a `Str` or
  `Bytes` field it is the first 8 bytes of the unkeyed blake3 of a stored
  value, which does not hold the value but lets anyone who can guess it
  confirm the guess.
- That only a field with more than one slice is affected. A field with one
  slice has the bounds 0 and `u64::MAX`, which name no key (`kidx.rs` near
  778 and 800).
- The bound: `E_v` after the fold that replaces that HEAD version on a
  versioned bucket, or `R` if locked.
- The `R` rule of decision (b): a deployment with erasure obligations keeps
  `R` on HEAD inside its erasure deadline.

### (g) Slice cut between keys

**Rule.** Settled by the delegated review on #4747 (comment 7297723050)
as safe for the format, with the corrected design below. The cut waited
for the owner's approval of this corrected rule, because it changes
normative text in `docs/catalog-and-mvcc.md`; the approval of this ADR on
2026-12-01 gives it. It did not wait on an owner question.
It replaces the draft's design (the draft's Residuals item 1, its Format
rule answer and its test plan row).

Why no format version moves:

- The reader contract is tiling and containment. The normative text says
  "the reader needs only that the slices tile the key space"
  (`docs/catalog-and-mvcc.md` near 1528 to 1530) and defines the bounds as
  "the inclusive key slice this leaf covers" (near 1204 to 1205); the proto
  comment says the same (`proto/ravel/catalog.proto` near 296 to 311).
- Every reader in this tree that the delegated review names compares a bound by
  range only: tiling (`check_slice_tiling`,
  `crates/ravel-catalog/src/snapshot_format/kidx.rs` near 2701 to 2720),
  slice choice (`select_key_index_slice`, near 2728 to 2756), the ref copy
  against the header (near 1379 to 1380), an entry inside its slice (near
  1659 to 1663 and 1796 to 1800), and the series route (`in_slice`,
  `crates/ravel-query/src/key_index_route/series.rs` near 927 to 929). The
  delegated review reports the same for every bound comparison at the tags v0.33.0,
  v0.35.0 and v0.37.0 from a search of comparisons, not a full read; that
  was not re-checked for this revision and is not established.
- Readers already meet bounds that are not keys: 0 and `u64::MAX`
  (`kidx.rs` near 778 and 800).
- The carry compares ranges only (`crates/ravel-catalog/src/fold.rs` near
  3691 to 3697) and maps entries by object key (near 3414 to 3421). It does
  not need a bound to be a key.
- No layout changes and HEAD gains no field, so neither the leaf version
  nor the HEAD version moves.

The corrected rule:

1. **It cannot always be done.** Bounds are inclusive on both sides: for a
   cut `c`, the lower slice ends at `c - 1` and the upper starts at `c`
   (`split_sorted`, `kidx.rs` near 843 to 849). For neighbouring keys
   `k_lo < k_hi`, neither bound is a key only when `k_hi - k_lo` is 3 or
   more. The allowed range for a cut is `k_lo + 2` through `k_hi - 1`. An
   `I64` key is the value in order (`key_idx.rs` near 104 to 107), and a
   dense column has neighbours that differ by 1, where every cut is a key.
   So "no HEAD bound is an indexed key" cannot be promised for `I64`
   fields.
2. **The cut function matters.** Inside the allowed range, take the value
   with the most trailing zero bits. It depends on the keys only through
   their common prefix; for hashed keys and trace ids it shows about
   log2(N) leading bits of two neighbours among N keys, not a key (the
   delegated review's figure, derived, not measured). A midpoint is wrong: twice the
   cut less the kept key is the erased neighbour.
3. **By key type.** For `Id16` and hashed fields a clean cut almost always
   exists; two neighbours closer than 3 are possible but rare, and fall
   back to a cut at the key. For `I64`, move the cut to the nearest gap of
   3 or more inside the pair budget, and otherwise cut at the key and keep
   the residual stated. The documents keep the `I64` residual either way
   (Residuals item 1). (The `I64` move was not built: see the
   implementation correction below.)
4. **Four cut sites.** (There are two: see the implementation correction
   below.) `split_sorted` (`kidx.rs` near 842), `FieldBuild::cut`
   (`fold.rs` near 3611), the postings split (`split_key_index_postings`,
   `kidx.rs` near 804 to 811) and the series leaves
   (`crates/ravel-catalog/src/fold/series_index.rs` near 878 to 897). At
   the pass site the end is known only when the pass closes: `cut` moves
   the end down while pairs are still being fed (`fold.rs` near 3586 to
   3612), so the cut value is chosen at pass close, from the highest held
   key and the last key given up.

What must be checked first:

- The cut must be a pure function of the pair set. The documents promise
  leaves that are the same carried, from scratch and after a restart
  (`docs/catalog-and-mvcc.md` near 1950 to 1955), and describe the pass
  end as the key given up (near 1935 to 1937). Those tests and that text
  change with the cut.
- A full read of each released reader from v0.33.0 on, the inspector and
  the tier-2 lookups included.
- Folders on different builds write different leaves for one part. Confirm
  nothing compares leaf bytes across builds.
- It is not retroactive. A sealed part keeps its leaves until it is
  re-encoded or rebuilt, and a locked HEAD version keeps its old bounds
  until `R`.

Taking the bounds out of HEAD removes the `I64` residual fully, but it is a
HEAD version change; it is the owner's, and not recommended now (Options
considered, option 9).

## Options considered

1. **Keep today's chain of lifetimes.** The statistics gate and the `.dreq`
   hold keep stale statistics out of answers (Context). Lost because
   `.done` then asserts completion while HEAD still names the stale
   objects, and because for an hour outside the window, in a process with
   no refold route, the stale objects, the `.dreq` and the tenant-wide scan
   penalty last until a frontier reconcile or a rebuild (#1920). #1848
   comment 5694272990 asks for a fix that does not rest on lifetimes lining
   up.
2. **A targeted `.cstat` rewrite.** Write a new `.cstat` for the part
   without the erased rows' statistics. Lost because a `.cstat` is bound to
   the exact part set it covers (`ColumnStatsHeader.part_blake3`,
   `proto/ravel/catalog.proto` near 229, and the copy in
   `SnapshotColumnStatsPartRef`, near 217 to 223) and is named only from
   HEAD, so replacing it needs a new HEAD, which is a fold's CAS. The same
   part's `.csnap` stamps and `.kidx` leaves need the same, and a new
   `.cstat` entry needs the rewritten object decoded. That is a fold with
   fewer checks, so decision (a) asks for the fold itself.
3. **The erasure pass runs `fold_with_refold_request` itself.** It would
   remove the no-refold-route case. Lost because ADR-1693 partitions the
   tenant and signal pairs of the scheduled fold across the maintenance
   live set (`services/ravel-server/src/config.rs` near 64 to 68), and the
   pass would
   be a second folder of the same pair; whether two concurrent folds of one
   pair always converge through the HEAD CAS without a failed or wasted
   cycle was not established for this revision. Worth revisiting if the
   no-fold maintain deployment proves common.
4. **`.done` waits for the stale objects to be swept.** Under this answer
   `.done` also waits for the catalog sweep, which deletes an unnamed
   object only once it is older than `protection_horizon`
   (`crates/ravel-maintain/src/sweep.rs` near 4185 to 4193). The catalog
   sweep runs before the erasure pass in the same tick
   (`services/ravel-server/src/maintain.rs` near 3068 and 3115), so `.done`
   would move later by nothing when the stale object is already old
   enough, and by up to `protection_horizon` (25 h 5 min) plus one sweep
   interval when it is young. Lost, settled by the delegated review on
   #4747 (comment 7297723050). The stage table separates the logical stage
   from the physical one and states the physical bound as a function of
   `.done` (`docs/consistency-model.md` near 902 to 903). The superseded
   data inputs hold the erased rows themselves and are swept after `.done`;
   holding a statistic to a stricter rule than the rows it summarises has
   no basis. It also costs more than it looks: a held catalog object would
   keep every pending request of that tenant and signal from completing,
   because a held bucket makes the bucket unresolved
   (`crates/ravel-maintain/src/erasure_rewrite.rs` near 3222 to 3227) and
   the pass then writes no `.done` for any pending request of the pair
   (`maintain.rs` near 4140 to 4148); and the `.dreq`, which holds the
   subject identifier, would live longer, because its release counts from
   `completed_unix_ns` (`sweep.rs` near 4412). The pass would also have to
   remember the stale keys across ticks, with no durable state to hold
   them.
5. **A fold-side opt-out that withholds `.cstat` sums and dictionaries.**
   Lost, settled by the delegated review on #4747 (comment 7297723050).
   ADR-4628 question 5 already decided the fold keeps tallying, and that
   "Stopping the tally needs its own issue with the fold cost measured."
   (`docs/adrs/4628-write-time-column-statistics.md` near 850 to 854); no
   such measurement exists. It is not retroactive (content-hash baseline
   and by-reference parts, decision (d)), it leaves the min and max and the
   `STR` and `BYTES` values the same object holds verbatim, and it makes
   `GROUP BY` counts scan. It is reopened only by a fact from owner question
   3, through its own issue (decision (d)).
6. **Drop `.cstat` entries for `I64` and `BOOL` under the opt-out.** Lost
   for the same retroactivity reason, and because it would not remove the
   value from the catalog: the stamp still carries the extrema, and a
   `.kidx` leaf over an `I64` key-index column holds every value verbatim.
7. **Encrypt catalog statistics under a deletable per-tenant key.** Lost
   because one object holds the values of many subjects: shredding the key
   erases the tenant's statistics, not one subject's, and no per-subject
   key exists.
8. **Refuse commit-record retention for a deployment with erasure
   obligations.** Lost because commit-record retention is a documented
   posture (contract point 4, `docs/object-store-contract.md` near 1680),
   and a locked stamp sits inside `max(bound + E_v, R)`, a bound the
   guarantee already states.
9. **Move the `.kidx` slice bounds out of HEAD.** It removes the `I64`
   residual that the cut of decision (g) cannot remove for a dense column.
   Not recommended now, and the choice is the owner's: it changes HEAD's
   content, which is a HEAD version change (ADR-4233, H2), and a reader
   compares HEAD's copies with the leaf header and rejects the leaf on any
   disagreement (`proto/ravel/catalog.proto` near 297 to 302). The
   writer-only cut of decision (g) narrows the same figure with no version
   change, and the documents state what stays (decision (f)).
10. **A reader for the `BOOL` zero count (the draft's question 1, option
    1).** Add a reader for `COUNT(*) WHERE f`, `WHERE NOT f` and the
    rewritten not-equal shapes. Lost, settled by the delegated review on
    #4747 (comment 7297723050): it keeps the exposure on commit records,
    compaction records and `.csnap` entries to earn one answer shape. It
    can come later under its own decision, and turning the write back on
    is one line per producer (decision (d)).
11. **For a very wide request, state the refold term alone, or run the
    targeted pass on a fold that does not advance alone (owner question
    1).** Lost, decided by the owner on #4747 (comments 7303013492 and
    7303121381), 2026-12-01, who took both. The term alone keeps one
    effective targeted pass an hour, where the targeted pass on every fold
    with hours queued is twelve times the rate at the 300 s default fold
    interval and cuts the wait for the first pass from up to one hour to
    one fold interval (derived, not measured). The pass alone leaves the
    published 72 h silent on a term that still grows with N.
12. **Call a catalog or commit-record lock past the erasure deadline
    unsupported for a tenant with erasure obligations (owner question 2).**
    Lost, decided by the owner on #4747 (comments 7303013492 and
    7303121381), 2026-12-01. It would redefine what a customer may
    configure and still rely on the guarantee, and the documents already
    treat a lock as a modifier the operator budgets (decision (b)).

## Consequences

- An erasure over an hour HEAD still serves pre-rewrite completes after the
  refold, not before. With a refold route and at most 168 out-of-window
  hours, that is up to one hour plus one fold interval after the pass
  queues them (decision (a), derived, not run). Wider requests take about
  the ceiling of N / 168 further hours: 5 h for 30 days of hours, 53 h for
  365 days, and past the published 72 h from 12,096 hours on (decision
  (a)). These are the figures without task W6. The published bound states
  that term beside the 72 h figure, and task W6 runs the targeted pass on
  a fold that does not advance the watermark whenever hours are queued
  (owner question 1, decided). (Task W6 landed: see the implementation
  correction below.)
- With no refold route, `.done` waits for the operator. No code raises the
  72 h deadline alarm today (Context, "Three facts the draft stated
  wrongly"), so task S6 lands it before or with task W2; until then the
  new no-route counter is the only signal. (Task S6 landed: see the
  implementation correction below.)
- The stale catalog objects stop being named when the pass's refold lands,
  instead of when the superseded-input sweep's hint lands 25 h 5 min or
  more after the rewrite (Context), so for a request of up to 168 hours
  they become sweepable about a day sooner (derived). The `.dreq`, and with
  it the statistics gate, is released at `.done` + 25 h 5 min, which for an
  hour with a refold route is about when today's code releases it; for an
  hour with no route, neither rule releases it until the hour is refolded.
- The completion pass reads HEAD once per tenant and signal per tick
  through the pass's reachability cache, and each `.csnap` part HEAD names
  at most once, with no LIST of `maint/unn/` and no write; zero requests when
  no bucket reaches the check (decision (a), predicted, not measured). Any
  HEAD GET count above one per tenant and signal per tick is a defect (see
  the fold race amendment and the implementation correction below). A
  build with the invariant evidence on shares the pass's cache, or its
  figure is two. (A HEAD that names a rollup manifest adds one GET; see the
  metrics rollup amendment below.)
- `.done` also waits for one HEAD published after the rewrite was first
  seen, and a tick that first lists a live record may read HEAD twice; the
  waits and the no-fold case are in the fold race amendment below.
- The physical-stage bound covers every carrier and is a function of
  `.done`, with HEAD's own row and the `R` rule (decisions (b) and (e)).
- The only producer change is the `BOOL` zero count (decision (d)), and it
  adds no field and bumps no version (Format rule answers). It landed as
  its own ADR-4628 change, not as part of this ADR's approval (pull
  requests #4762 and #4775).
- The documents state HEAD's exposure now (decision (f)); the slice cut of
  decision (g) narrows it after approval and leaves the `I64` residual.
- New surface: a counter of requests blocked with no refold route, a held
  count in the catalog sweep's outcome, the tenant-and-signal hold notice
  in `erase status`, the deadline alarm, and a refold-hours flag on
  `ravel-cli catalog fold` (for the held count and what has landed, see the
  implementation correction below).
- A rolling upgrade has a window: an older maintain process writes `.done`
  with the served-set check alone. The rule holds for a store once every
  maintainer runs it, as ADR-4561's fence does.

## Residuals

1. **HEAD carries `.kidx` slice bounds.** Every inner lower bound is an
   indexed `key8` and every inner upper bound that key less one (Value
   inventory), and HEAD copies the bounds (for the bounds since #4779, see
   the implementation correction below). A part's field gets
   more than one slice when it holds more pairs than its share of
   `DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS = 8_000_000`
   (`crates/ravel-catalog/src/config.rs` near 404), split evenly over the
   fields the build indexes (`key_index_field_share`,
   `crates/ravel-catalog/src/fold.rs` near 3633), or more body bytes than
   the leaf ceiling. A HEAD-only lock keeps those keys until `R`, and a
   versioned bucket keeps them `E_v` after each HEAD replacement. This is
   the one value carrier HEAD has. The documents state it now (decision
   (f)). After approval the slice cut of decision (g) makes Id16 and hashed
   bounds almost always fall between keys; for an `I64` field whose
   neighbouring keys differ by less than 3 inside the pair budget the cut
   stays at a key, and that residual stays stated (what a cut between keys
   still gives back is in the implementation correction below). Taking the
   bounds out of
   HEAD is the only way to remove it fully (Options considered, option 9).
2. **Locked commit and compaction records** keep their stamps until `R`;
   nothing in this ADR shortens that.
3. **The `.kidx` carry path.** Closed by reading. The carry maps each
   previous entry onto the new part by data object key (`fold.rs` near 3414
   to 3421) and skips every pair whose entry has no new ordinal (near 3729
   to 3746), so a fold that reconciles an hour carries no superseded
   entry's pairs into the new leaf. Test plan item (e) still pins it.
4. **No refold route.** Decision (a) withholds `.done` but does not refold;
   until the operator acts, the stale objects stay as today (#1920). The
   no-route counter signals it, and the deadline alarm once task S6 lands
   (S6 landed: see the implementation correction below).
5. **A hold on catalog keys** pauses their physical stage with no bound, by
   design (decision (c)).
6. **Readers outside ravel-sql.** A grep of `crates` and `services` finds
   the readers that answer from stamps and dictionaries in
   `crates/ravel-sql` only. The ADR-0071 slice worker decodes stamps from
   commit records and compaction parts to build its segment references
   (`crates/ravel-query/src/distrib/service.rs` near 403 and 462), and
   `ravel-cli catalog inspect` prints stamp and `.cstat` figures
   (`services/ravel-cli/src/catalog.rs` near 1264 to 1374), so an operator
   with read access can print a stale object's values. ES|QL has no stamp
   reader of its own: `crates/ravel-esql/Cargo.toml` depends on
   `ravel-promql` and `thiserror` only. A Flight `SegmentPin` carries no
   stamp (ADR-4628 decision 4).
7. **In-memory copies.** Record and token caches can hold a stamp after
   the sweep; ADR-4628 test 6 covers what a statement may answer from them.
   They are not durable and are outside this inventory.
8. **Late commit records.** A late L0 in an in-scope bucket keeps blocking
   completion, as under ADR-4561.
9. **Read access.** A principal with read on `catalog/<signal>/` keys can
   read a stale object until it is deleted. Credential scoping (ADR-0055) is
   unchanged here.
10. **Replicas.** A DR replica keeps its copies on its own lifecycle
    (ADR-0077); unchanged.
11. **Whether any deployment with erasure obligations locks commit records
    or the catalog family past its erasure deadline** is not established
    (owner question 3).
12. **The query-node disk cache.** Which catalog objects it holds (ADR-0046)
    was not verified for this revision, so its row in decision (e) is not
    established.

Items 13 to 18 are in the fold race amendment below.

## Open owner questions

The delegated review on #4747 (comment 7297723050) settled the draft's
questions on the `BOOL` zero count, the completion rule, the HEAD-only
lock, the ADR-0064 change and the `.cstat` opt-out (decisions (a), (b) and
(d), and "Changes to ADR-0064 and ADR-4628"). The owner approved this ADR
on 2026-12-01 (#4747, comments 7303013492 and 7303121381) and decided
questions 1 and 2 below. Question 3 is a fact to collect, not a choice,
and stays open.

1. **The `.done` bound for a very wide request. Decided by the owner on
   #4747 (comments 7303013492 and 7303121381), 2026-12-01: both parts of
   the recommendation.** The stage table
   publishes 72 h as the worst-case default for `.done`
   (`docs/consistency-model.md` near 902). With the refold rate of decision
   (a), the refold alone passes 72 h at 12,096 out-of-window hours (504
   days of hours), and sooner once the rewrite's own time is added; that
   changes a published figure for one class of request. The choice was
   between (i) stating the refold term beside the 72 h figure, and (ii)
   asking the fold to run the targeted pass on a fold that does not advance
   the watermark whenever hours are queued, as the held-open path already
   does (`crates/ravel-catalog/src/fold.rs` near 5123 to 5130). At the
   300 s default fold interval, (ii) is twelve times the rate, and the wait
   for the first pass drops from up to one hour to one fold interval; its
   cost is a full snapshot load on a fold that would have been a no-op
   (derived, not measured). The answer takes both. The documents state the
   refold term beside the 72 h figure: one fold re-lists at most 168
   requested hours, so N out-of-window hours take about N / 168 passes.
   The fold runs the targeted pass on a fold that does not advance the
   watermark whenever hours are queued; that is task W6, and it is no
   longer optional. Today's behaviour is
   not better for such a request: the refold starts 25 h 5 min later and
   runs at the same rate, so the physical bound is already missed with no
   signal.
2. **Is a catalog or commit-record lock past the erasure deadline called
   unsupported for a tenant with erasure obligations? Decided by the owner
   on #4747 (comments 7303013492 and 7303121381), 2026-12-01: no.** Calling
   it unsupported would redefine what a customer may configure and still
   rely on the guarantee. A lock stays a modifier the operator budgets: the
   documents state each posture's bound and the rule that `R` on HEAD and
   on commit records stays inside the erasure deadline (decision (b)). The
   documents also state the HEAD exposure now (decision (f)).
3. **The retention facts, per deployment with erasure obligations.** The
   shipped manifests enable Object Lock and versioning and set no
   retention (`deploy/k8s/rustfs.yaml` near 125 to 128; a search of
   `deploy/` finds only reads of the lock configuration), and no Ravel
   process sets retention (`docs/object-store-contract.md` near 1907).
   Whether any deployment added retention past its deadline is not
   recorded in the repository. The four facts needed:
   1. Is there retention on `t/*/*/c/*`, and for how long?
   2. Is there retention on catalog keys, on HEAD only or on the whole
      family, and for how long?
   3. What is the deployment's erasure deadline?
   4. Does every maintain process run the scheduled fold (no
      `--disable-fold`)?

   What depends on them: whether the stamp opt-out can be dropped (ADR-4628
   question 6b); whether a fold-side `.cstat` switch earns an issue
   (decision (d)); whether any posture is called unsupported (owner
   question 2); how urgent the slice cut and the HEAD `R` advice are
   (decisions (f) and (g)); whether versions are already locked that
   nothing can remove before `R`; and, from fact 4, whether the no-route
   case of decision (a) is live anywhere. Nothing else in this ADR depends
   on them. Still open after the owner's answer on #4747 of 2026-12-01: it
   is a fact to collect, not a choice, recorded on #4747 once collected.
   Until it is known the stamp opt-out stays and the documents keep
   stating the locked bounds.

## Changes to ADR-0064 and ADR-4628

Settled by the delegated review on #4747 (comment 7297723050). Not applied
here. An accepted decision is never edited in place, and the repository's
form is one amendment section per decision: one section at the end of the
amended ADR, whose single marker names every section it changes by its
exact heading text, and an inline pointer sentence in each named section
(`docs/adrs/README.md` near 238 to 300). ADR-0064's kidx and stamp
amendments each name three sections that way. The draft's plan of one
change per section was seven changes where that form gives one amendment
per decision. Every ADR-0064 and ADR-4628 change below lands one at a
time, because the marker guard reads one state of a file at a time and
other pending work also changes ADR-4628.

Where a named heading contains an em-dash or code marks, it is given here
by section number and leading words; the marker copies the heading
verbatim from the file.

**ADR-0064 change A, now (task S3, under #4754).** (Landed: see the
implementation correction below.) A fact, tied to no open owner question. One amendment naming three sections:

- "Constraints already landed that this ADR must compose with", the
  catalog-contents bullet (near 105 to 115).
- The completion resolver amendment, the section whose heading begins
  "Amendment: completion routes through the catalog resolver", at the F3
  determination (near 501 to 512).
- Decision 6, the section whose heading begins "6. Interaction with
  ADR-0055", at the deny-delete bullet (near 622 to 632).

Its text: HEAD holds a copy of each `.kidx` slice bound; each inner lower
bound is an indexed `key8`, and each inner upper bound is that key less
one (for the bounds since #4779, see the implementation correction below).
HEAD is delete-denied. No erasure step and no
sweep deletes it. The current HEAD loses a part's bounds when a fold
re-encodes that part. A replaced HEAD version stays `E_v` on a versioned
bucket, or until `R` if locked.

**ADR-0064 change B, on approval of this ADR (task W4).** One amendment
naming:

- "4. Completion, verification, and the stated worst-case bound", the
  `.done` row and the out-of-window paragraph (near 381 to 410):
  completion also needs HEAD to name no entry the request's rewrites
  superseded, and the pass requests the refold.
- "Amendment: a targeted refold closes the out-of-window gap on demand":
  the completion pass is a second caller.
- The completion resolver amendment named in change A: the pass now
  verifies that HEAD names no stale catalog object; deletion is the
  physical stage.
- Decision 6: at the deny-delete bullet, "disjoint by construction" is
  replaced. Erasure deletes no catalog object itself. A catalog object
  that holds a value is replaced by the refold that completion waits for,
  and deleted by the catalog sweep. HEAD is the exception, with its own
  bound (change A); the catalog sweep lists `snap/` and `idx/` only
  (`crates/ravel-maintain/src/sweep.rs` near 4148 to 4154) and the
  completion rule deletes nothing, so the draft's "the completion rule and
  the catalog sweep bound the values it holds" is false for HEAD and is
  not used. At the legal-hold bullet (near 633 to 647): a hold over a
  catalog key pauses that object's physical stage only. Change B does not
  repeat the "deferred: legal hold" promise as if it were kept
  (Contradictions found, item 1).
- "7. Required bucket configuration", point 4: HEAD alone among catalog
  keys, with `R` inside the erasure deadline on HEAD and on commit
  records.

**ADR-4628, the same form.**

- Now (task S7) (landed: see the implementation correction below): the
  `BOOL` zero count amendment, naming "2. What is
  stored, and when absence means scan" (the "For an I64 or BOOL column"
  line near 301) and "3. Producers": field 8 is written for `I64` columns
  only, a `BOOL` stamp written from then on carries no zero count, and the
  `BOOL` arm of `stamp_equal_count`, the decode clauses and the carriage
  stay for the records v0.37.0 wrote.
- On approval (task W4, after change B): one amendment naming "6.
  Exactness: what forces the scan, and where" at "On #1848" (a replaced
  `.csnap` part's stamp is bounded as decision (e) states); "8. Rollout
  and compatibility" at the opt-out bullet (the setting withholds stamp
  fields 6 to 8 only, `.cstat` and `.kidx` are not affected, and the lock
  scope is the answer for them); "Questions decided" at item 6b (the
  levers are `R` inside the deadline on commit records and a HEAD-only
  catalog lock, with the HEAD bound of decision (f)); and "Contradictions
  found, reported and not fixed" at item 7 (answered by this ADR).

## Contradictions found, reported and not fixed

1. **The legal-hold deferral cause.** ADR-0064 decision 6, the legal-hold
   bullet (near 633 to 647), says a held request's status and its eventual
   `.done` record read "deferred: legal hold". No producer writes that
   cause: every `.done` carries `ErasureDeferralCause::Unspecified`
   (`services/ravel-server/src/maintain.rs` near 4005). The other uses are
   codec tests (`crates/ravel-commit/src/erasure.rs` near 1606 and 1624)
   and the display in `ravel-cli erase` (`services/ravel-cli/src/erase.rs`
   near 730). A held bucket instead defers every request of the tenant and
   signal (`maintain.rs` near 4140 to 4148). Issue #1129 is open for it.
   ADR-0064 change B must not repeat the promise as if it were kept.
2. **The deadline alarm.** The doc comment of the pass's completion gate
   (`services/ravel-server/src/maintain.rs` near 4062 to 4064) and ADR-0064's
   completion resolver amendment (near 498) both say a blocked request
   "alarms on `erasure_rewrite_deadline`", and `docs/consistency-model.md`
   near 902 promises an alarm metric. No code raises it: the constant
   (`crates/ravel-maintain/src/erasure_rewrite.rs` near 3129 to 3135) is
   used by one test only (`crates/ravel-maintain/tests/erasure_sweep.rs`
   near 1537 to 1592). Task S6 (#1375) builds the alarm. (S6 landed and
   raises it: see the implementation correction below.)

## Format rule answers

Decisions (a), (b), (c), (e) and (f) change no persistent format: the
completion pass reads HEAD and `.csnap` parts in their current formats,
and the counter, the held count, the hold notice, the alarm and the CLI
flag are process surfaces. The answers below are for every change to what
a producer writes, decided or not.

**Stopping the `BOOL` zero count (decision (d), decided).**

- Bullet: the stamp is a proto record. On a commit record (`commit-record`,
  immutable, version 1) and a compaction part (`compaction-record`, content
  versioned) it falls under "Any other proto record may add a field ...";
  inside a `.csnap` part it is "A proto record carried inside such an
  object", which points to the same bullet. Nothing is added: field 8 is
  `optional` (`proto/ravel/commit.proto` near 93, `proto/ravel/catalog.proto`
  near 109) and absent on every stamp written before v0.37.0.
- Older reader ignoring it: the `BOOL` arm of `stamp_equal_count` is
  reached only through a not-equal shape the planner rewrites away on the
  routes checked (#4729; `bool_not_equal_shapes_match_the_scan`); a bound
  parameter route is not established. Either way, with the count absent
  the arm falls to its min and max path
  (`crates/ravel-sql/src/logs_scan/mod.rs` near 1244 to 1263), so query
  answers, durability, retention and fencing are unchanged.
- Older writer rewriting without it: during a rolling upgrade an older
  compactor writes field 8 on the parts it outputs, which changes no answer
  and puts the figure back on those parts until they are recompacted.
  A fold copies each valid stamp entry unchanged and carries sealed parts
  by reference (`existing_by_blake3`, `crates/ravel-catalog/src/fold.rs` near 5712), so a
  stamp already written keeps field 8 in `.csnap` until the part is
  re-encoded or rebuilt; the change is not retroactive, as ADR-4628 decision
  8 says for an older fold. Upgrade order: maintain processes before ingest.
- Dual-reader question: no family version changes; nothing is activated
  through `sys/compat`. docs/compatibility.md: no inventory row changes
  (no new constant; `commit-record` stays at 1 and `compaction-record` at
  {1, 2} near 76 to 77); its regimes table is unaffected (near 113 to 119).
  No changelog format-bump fragment is due; the release note states the
  producer change.

**Withholding `.cstat` sums and dictionaries (not planned, decision (d);
kept for the issue that would reopen it).**

- Bullet: `.cstat` is a class B catalog object with a versioned envelope
  (`cstat` at 3, docs/compatibility.md near 83); `ColumnStat` is a proto
  record inside it, so the proto-record bullet applies. Nothing is added:
  an absent `sum` means no exact sum (`proto/ravel/catalog.proto` near 273
  to 280), and `dictionary_present = false` means no per-value counts (near
  253 to 259). Both states are written today, for an overflowed sum and a
  capped dictionary.
- Older reader ignoring it: it reads the absent sum and the missing
  dictionary as "scan", so answers do not change.
- Older writer rewriting without it: an older fold re-tallies the segments
  it builds and writes both back, and a newer fold with the switch reuses a
  baseline segment an older fold wrote, keeping both (`v3_content_baseline`,
  `fold.rs` near 5837 and 6056). Answers, durability, retention and fencing
  are unchanged, so the rule needs no bump; but the erasure property the
  switch exists for holds only after every fold is upgraded and the parts
  are rebuilt, which the two conditions do not test and the rollout would
  have to state.
- Dual-reader question: no `cstat` version change, no activation, no class
  B rebuild from a version drop; no docs/compatibility.md row changes.

**A new field on the completion record (not proposed, decision (c)).** A
field number is permanent, and neither the hold notice nor safety needs
one. For the record, if `.done` were ever to say that the catalog check
ran:

- Bullet: `ErasureCompletion` (`proto/ravel/commit.proto` near 269) is in
  the `rewrite-record` family, immutable, single version
  (docs/compatibility.md near 78 and 119); a new field takes number 10
  under the proto-record bullet.
- Older reader ignoring it: the `.dreq` sweep reads `completed_unix_ns`
  (`crates/ravel-maintain/src/sweep.rs` near 4412) and nothing reads the
  new field, so nothing changes.
- Older writer rewriting without it: a `.done` is written once with
  CreateIfAbsent and never rewritten (`proto/ravel/commit.proto` near 260
  to 262), so no older writer strips it; an older maintain process writes
  new `.done` records without it, and a reader has to read absence as "not
  checked", which is true of those records. No version bump.
- Dual-reader question: none; no constant, no inventory row.

**Cutting `.kidx` slices between keys (decision (g), decided).**

- Bullet: the `.kidx` leaf is a versioned binary layout and HEAD a
  content-versioned family. The layout and every field are unchanged, only
  the chosen bound values differ, so neither the leaf version nor the HEAD
  version moves (`head_format_version_for` depends on retired hours only,
  docs/compatibility.md near 80).
- Older reader: the reader contract is tiling and containment, and the
  readers of this tree compare bounds by range only (decision (g)), which a
  between-keys cut satisfies. The released readers from v0.33.0 on are not
  established until the full read decision (g) asks for.
- Older writer: an older fold cuts at keys again, with the same answers;
  folders on different builds write different leaves for one part, and
  decision (g) asks to confirm nothing compares leaf bytes across builds.
  The carry compares ranges only (`fold.rs` near 3691 to 3697).

## Test plan

Written by the implementing tasks, over `MemoryStore` objects written by
the real writers and folded by the real fold, with `FaultStore` where a
failure path is named and its counters asserted. Each test asserts the
exact figure the decision states, and is shown failing against both wrong
implementations before it lands.

| Decision | Test | File | Wrong implementation 1 it rules out | Wrong implementation 2 it rules out |
|---|---|---|---|---|
| (a) | `an_out_of_window_rewrite_completes_only_after_head_is_reissued`: fold an hour, rewrite it with the watermark 30 h past it, run completion: the request is blocked and the hour is returned for refold; after `fold_with_refold_request` on that hour the next run completes it; with a `FaultStore` failing the HEAD GET the call returns `Err` and the fault counter reads exactly 1 | `crates/ravel-maintain/tests/erasure_catalog_completion.rs` (new) | Completion from the served set alone, today's code: `.done` while HEAD names the pre-rewrite part | A check that HEAD was replaced after the rewrite record was created, which a fold of a newer hour satisfies while the old part is still named for the rewritten hour |
| (a) | `the_catalog_check_reads_entries_not_part_keys`: a part covering two hours, one rewritten; a fold re-encodes the part because the other hour changed, without re-listing the rewritten one, so the new part key still holds the superseded entry; completion stays blocked | same file | A check that the part key changed, which passes when a re-encoded part still holds the superseded entry | A check limited to hours inside `fold_reconcile_window_hours`, which never looks at a 30 h-old hour |
| (a) | `erasure_pass_queues_blocked_hours_and_withholds_done_without_a_route`: with a `RefoldQueue` the blocked hour is queued and no `.done` is written that tick; with `None` no `.done` is written and the no-route counter reads exactly 1; with a `FaultStore` failing the HEAD GET no `.done` is written that tick | test module of `services/ravel-server/src/maintain.rs` | With no queue, "nothing to send" read as "nothing to wait for", so `.done` is written | Sending an hour once and remembering it, so a queue entry lost to eviction or a restart is never sent again (the test evicts it and asserts the next tick re-sends) |
| (a) | `the_completion_pass_reads_head_once_per_tenant_and_signal`: one request over 3 hours and 2 shards, over a counting store: exactly one HEAD GET for the tenant and signal in the tick, one GET of each `.csnap` part HEAD names and no more (the covering parts and, on a clear answer, the parts the hour filter skipped), no LIST of `maint/unn/` and no write by the check; a second tick on which no bucket reaches the check issues zero catalog requests; a capture build with the invariant evidence on also reads HEAD exactly once. More than one HEAD GET fails the test | `crates/ravel-maintain/tests/erasure_catalog_completion.rs` (new) | The check placed inside `bucket_erasure_completion` with its own HEAD read, so the pass reads HEAD once per in-scope bucket (6 GETs here) | The check built on `marker_gate`, which LISTs `maint/unn/` |
| (a) | `a_late_compaction_that_touched_no_subject_row_does_not_block`: an hour with two chains; the request's rewrite supersedes an input on one chain, and a late compaction on the other chain, which touched no subject row, supersedes an input HEAD still names; completion is not blocked by the second chain and is blocked by the first until the refold | same file | A bucket-wide test that blocks on any superseded input HEAD still names, so routine compaction holds `.done` | A test that ignores the request id, so another request's rewrite in the same hour blocks this one |
| (f) | `head_key_index_bounds_hold_indexed_keys_at_the_pass_end` and `head_key_index_bounds_hold_indexed_keys_at_the_leaf_ceiling` (task S4, the characterization, landed): fold an `I64` and an `Id16` key-index field under a pair budget small enough for two slices; the second slice's `key8_lo` in HEAD equals the `key8` of a stored value for each | `crates/ravel-catalog/src/fold/tests/kidx_head_bounds.rs` | A document sentence saying HEAD holds no value, which this pin contradicts | A pin on `split_sorted` alone, which misses the pass end `FieldBuild::cut` writes (`fold.rs` near 3611) |
| (g) | `head_key_index_bounds_fall_between_keys` (task W5, replaces the (f) pin's `Id16` case): with neighbouring keys 3 or more apart, every cut in HEAD (each inner `key8_lo`, with the `key8_hi` below it one less) is the value with the most trailing zero bits in `k_lo + 2` through `k_hi - 1`, asserted exactly; for a dense `I64` column with no gap of 3 or more inside the budget, the cut is at the key, as the residual states; the leaves are the same carried, from scratch and after a restart | same file | A cut fixed in `split_sorted` only, while the pass end of `FieldBuild::cut` still puts an indexed key in a bound | A midpoint cut, from which twice the cut less the kept key gives the erased neighbour back |
| (c) | `a_catalog_hold_keeps_stale_objects_and_does_not_defer_done`: a hold on `t/<tenant>/catalog/`, a rewrite and its refold, then two more folds of routine ingest; `.done` is written; the catalog sweep past the horizon deletes nothing under the hold and reports a held count equal to the number of unnamed `snap/` and `idx/` objects the test LISTs, including those routine folding left; `erase status` shows the tenant-and-signal notice with that count; after the hold clears the next sweep deletes all of them and the notice is absent | `crates/ravel-maintain/tests/legal_hold_catalog.rs` (new) | A count of the erased part's three objects only, which misses what routine folding left under the hold | `bucket_is_held` widened to catalog keys, so a catalog-only hold pauses the rewrite and keeps the `.dreq` and the scan penalty |
| (d) | `flush_stamps_sum_and_zero_count_on_both_write_paths` in ravel-ingest and `bool_entry_carries_no_aggregate_on_every_path` in ravel-maintain (tasks S7 and S8, landed, one test per crate): the row path, the columnar path and the compactor write no field 8 for a `BOOL` column with the switch unset, and still write it for `I64` | `crates/ravel-ingest/tests/declared_column_stamps.rs` and `crates/ravel-maintain/tests/declared_stat_aggregates.rs` | Clearing field 8 in `build_one` of ravel-ingest while `with_aggregates` in `rlog.rs` still writes it | Clearing the zero count for both types, which turns `COUNT(*) WHERE col <> 0` on `I64` into a scan (the test asserts the `I64` figure) |
| (d) | `the_opt_out_does_not_reach_cstat` (task S4, landed): with the switch set on ingest and the compactor, a folded `.cstat` still holds the `I64` sum and the `I64` and `BOOL` dictionaries, so the documents' sentence is pinned | `crates/ravel-catalog/src/fold/tests/cstat_opt_out.rs` | A fold that reads the opt-out from an absent stamp sum and drops the `.cstat` sum too (the test asserts the sum) | A fold that takes the `BOOL` false count from the stamp's field 8 instead of tallying it (the test asserts the dictionary's false count with field 8 absent) |
| (e) | `stale_catalog_objects_go_within_one_sweep_of_done`: after `.done`, with every stale object older than the horizon, the next catalog sweep deletes the pre-rewrite `.csnap`, `.cstat` and `.kidx` (exactly 3), and the new leaf holds no `key8` of the erased row | `crates/ravel-maintain/tests/erasure_sweep.rs` | A sweep that lists `snap/` only and leaves the stale `.cstat` and `.kidx` | A refold whose leaf carry (`derive_carry_keys_before_change`, `fold.rs` near 1656) carries the superseded entry's pairs into the new leaf |

Eleven more rows for decision (a) are in the fold race amendment below.

The rows `the_completion_pass_reads_head_once_per_tenant_and_signal` (with
the fold race amendment), `a_late_compaction_that_touched_no_subject_row_does_not_block`,
and the (c), (f) and (g) rows: see the implementation correction below.
Where the (c) and (e) rows stand after task W2: see the W2 closing
correction below.

## Task decomposition

Settled by the delegated review on #4747 (comment 7297723050), given the
decisions above; the order inside each crate follows the epic ledger on
#4749. Each task is one crate or a small file set. Gate tiers and disk
floors follow `.claude/skills/fleet-task-spec/SKILL.md` (near 778, "Every
spec also declares its gate tier and disk floor"): script-only is 10 GB;
executor is 40 GB with no lane run and 60 GB with one or more, read from
`scripts/gates.sh --tier executor -p <crate> --dry-run` in this tree.
Every crate named below runs at least one lane in that dry run, so every
executor task is 60 GB. The dry runs, all exit 0:

| Crate | Cargo commands | Lane runs |
|---|---|---|
| ravel-ingest | 8 | 4: `stage-timing` clippy, two invariants clippy runs, one nextest run with `stage-timing` and invariants |
| ravel-catalog | 7 | 3: two invariants clippy runs, the invariants nextest run |
| ravel-maintain | 7 | 3: two invariants clippy runs, the invariants nextest run |
| ravel-server | 12 | 8: clippy with `sql`, `agents`, `mcp`, `mcp,agents`, `flight-sql`, `esql` and the invariants features, and one nextest run with all of them |
| ravel-cli | 6 | 3: invariants clippy, `sql-explain` clippy, one nextest run with both |

Could start before approval. None of these prejudges an owner question.

| Task | Files | Work | Notes | `gate_tier` | `disk_floor_gb` |
|---|---|---|---|---|---|
| S1 | `docs/guides/operations/configuration.md`, `docs/guides/ingest.md`, `docs/deletion-and-gc.md`, next release notes | the four #4716 leftovers | before S2; they share files | script-only | 10 |
| S2 | `docs/object-store-contract.md`, `docs/deletion-and-gc.md`, `docs/consistency-model.md`, the three operator guides, next release notes | #4754 item 1: the HEAD exposure and the `R` rule for HEAD (decision (f)) | after S1 | script-only | 10 |
| S3 | `docs/adrs/0064-selective-subject-erasure.md` | ADR-0064 change A | after S2 | script-only | 10 |
| S4 | `crates/ravel-catalog` tests only | the (f) pin that an inner HEAD bound is an indexed key (`I64` and `Id16`); a pin that a refold of a rewritten hour leaves no pair, no `.cstat` segment and no stamp of the superseded entry; the pin that the opt-out does not reach `.cstat` | Landed: `kidx_head_bounds.rs`, `erasure_refold_carriers.rs` and `cstat_opt_out.rs` under `crates/ravel-catalog/src/fold/tests/`. Check it against the in-flight #4146 task first. ravel-catalog cannot depend on ravel-maintain, so the refold pin builds its rewrite record by hand. The metrics case is already pinned end to end (`services/ravel-server/src/erasure_e2e.rs` near 1921 to 1935) | executor (`-p ravel-catalog`) | 60 |
| S5 | `crates/ravel-maintain` tests only | the logs held-input sweep test (E3 on the epic ledger) | after #3829, same crate. Landed: the logs cases of `crates/ravel-maintain/tests/superseded_head_gate.rs` | executor (`-p ravel-maintain`) | 60 |
| S6 | `services/ravel-server` (`maintain.rs`, `metrics.rs`), `docs/consistency-model.md` | #1375: the pending-request deadline alarm the documents already promise | queue behind the ravel-server tasks on the ledger; lands before or with W2 | executor (`-p ravel-server`) | 60 |
| S7 | `docs/adrs/4628-write-time-column-statistics.md`, `crates/ravel-ingest` (`log_declared_stats.rs`, tests), `docs/ingest.md`, a changelog fragment | decision (d): the ADR-4628 `BOOL` amendment and the ingest half | repeat the text search of the tests in ravel-catalog, ravel-sql, ravel-cli and ravel-server for a `BOOL` zero count; a test that reads one from the real writers makes the task cross-crate. Landed in pull request #4762 | executor (`-p ravel-ingest`) | 60 |
| S8 | `crates/ravel-maintain` (`rlog.rs`, tests), the stamp passage of `docs/catalog-and-mvcc.md` | decision (d): the compactor half | after #3829 and S5; same release as S7. Landed in pull request #4775 | executor (`-p ravel-maintain`) | 60 |
| S9 | `services/ravel-cli` (`catalog.rs`) | a refold-hours flag on `catalog fold`, under #1920; it refuses or says so when it re-listed fewer hours than asked, and a fold that does not advance re-lists none | useful today for an out-of-window erasure with no route | executor (`-p ravel-cli`) | 60 |

Waited for the owner's approval of this ADR, given on 2026-12-01.

| Task | Files | Work | After | `gate_tier` | `disk_floor_gb` |
|---|---|---|---|---|---|
| W1 | `crates/ravel-maintain` (`erasure_rewrite.rs`, `sweep.rs`, tests) | the completion check with the shared HEAD cache (decision (a)); the held count in the catalog sweep's outcome (decision (c)) | approval, S5, S8 | executor (`-p ravel-maintain`) | 60 |
| W2 | `services/ravel-server` (`maintain.rs`, `metrics.rs`, the `config.rs` help text), the three normative documents | pass the cache down, send blocked hours to the refold queue, the no-route counter, the wording of decisions (a), (c) and (e), the `--disable-fold` text | W1, S6 | executor (`-p ravel-server`) | 60 |
| W3 | `services/ravel-cli` (`erase.rs`) | the tenant-and-signal hold notice in `erase status` (decision (c)) | W1 | executor (`-p ravel-cli`) | 60 |
| W4 | `docs/adrs/0064-selective-subject-erasure.md`, then `docs/adrs/4628-write-time-column-statistics.md` | ADR-0064 change B, then the ADR-4628 amendment on approval | approval; one at a time | script-only | 10 |
| W5 | `crates/ravel-catalog` (`fold.rs`, `snapshot_format/kidx.rs`, `fold/series_index.rs`), the leaf passage of `docs/catalog-and-mvcc.md` | the slice cut of decision (g) | approval of the corrected rule, S4 | executor (`-p ravel-catalog`) | 60 |
| W6 | `crates/ravel-catalog` (`fold.rs`) | the targeted pass on a fold that does not advance, when hours are queued (owner question 1) | approval, W5 (same crate) | executor (`-p ravel-catalog`) | 60 |

Task W1b and the change to task W2 are in the fold race amendment below.

What landed, the W1 row's held count, W3's dependency on W1 and W6's
crates: see the implementation correction below. Task W2 as landed: see the
W2 closing correction below.

Not planned: the fold-side `.cstat` switch (the draft's T6). It needs the
fact of owner question 3 and its own issue with the fold cost measured.

Refs: #4747, #4749, #1848, #4716, #4729, #1920, #4561, #4628

## Amendment (2026-12-01, #4747): a clear answer counts only from a HEAD newer than the rewrite

<!-- amendment-applies: sections="(a) Completion rule|(e) Stale objects after an erasure|Consequences|Residuals|Test plan|Task decomposition" pointer="fold race amendment" -->
<!-- amendment-supersedes: phrase="An absent HEAD passes" pointer="fold race amendment" -->

Review of the completion check (task W1) found that rule 1 of decision (a)
holds for the HEAD the check read and not for the HEAD a fold already in
flight publishes afterwards. A test now reproduces it. This amendment adds
one condition to rule 1, retires "An absent HEAD passes" for a request that
has a rewrite, adds one task and changes one. It changes no persistent
format. Approved by the owner on 2026-12-01 with both decisions as
recommended (issue #4747, comments 7307336244 and 7313262770): the wait is
accepted and "An absent HEAD passes" is retired for a request that has a
rewrite; the first-sight state is in memory and compares no clocks.

The argument was made in the tree at `9f7b4ec`, the completion-check change
on `3ee37ab`, and every cited site was read in that tree. Line numbers are
approximate and were re-checked at `76c2672af` on `main`. A statement marked
derived was reasoned from those sites and not run.

**The finding.** For an hour `h`:

1. A fold reads HEAD at version v1 (or finds none) and lists the commit
   prefix of `h`. It sees only the original commit records.
2. The erasure rewrite publishes its parts, then its rewrite record.
3. The completion check reads HEAD: still v1, or still absent. No entry
   names a superseded input, so the answer is clear and `.done` is written.
4. The fold publishes HEAD, conditional on v1 or on absence. The write
   succeeds. HEAD now names the superseded inputs, with their stamps, and
   the fold builds their `.cstat` segments and `.kidx` pairs.

The reproduction is `crates/ravel-maintain/tests/erasure_done_before_fold_publish.rs`
on the branch `task/6f7c1430-d1e1-40f4-9b12-94dc4c2398d2/result` (commit
`82478c1`): a `MemoryStore`, an injected clock, and a wrapper that holds the
fold's HEAD PUT until the rewrite and the completion have run. Position of
each request in the one ordered log, each seen exactly once:

| Start | Fold LIST of the hour | Rewrite record PUT | Completion's HEAD GET | `.done` PUT | Fold HEAD PUT | Log length |
|---|---|---|---|---|---|---|
| HEAD present, hour above its watermark | 10 | 246 | 255, found | 257 | 258 | 259 |
| HEAD absent | 11 | 32 | 41, not found | 42 | 43 | 44 |

After the fold's PUT, HEAD names exactly the two inputs the rewrite
superseded, the check called again is blocked by HEAD and asks for a refold
of the hour, and the `.done` stays. A fold one hour later replaces the
entries. The control (the fold finished before the rewrite) blocks and
writes no `.done`. The test was shown failing with the hold removed and with
the fold started after the rewrite. It writes `.done` the way the crate's
test helper mirrors the server's writer; the server path was not run.

**Why nothing stops it.**

- Each fold attempt reads HEAD once (`crates/ravel-catalog/src/fold.rs` near
  5121), lists (near 5379 to 5693), and writes HEAD conditional on the
  version it read (near 6674 to 6701). It does not list again before the
  write. Only a refused write sends it back to a fresh read and listing
  (near 6711 to 6729).
- A fold whose listing shows the rewrite record leaves the superseded
  objects out (`classify_bucket`, near 8058 to 8179). So a listing taken
  before the record was listable is the only way in.
- Nothing orders the fold and the erasure pass. The finding on #4747 states
  that the scheduled fold, the on-demand fold and `ravel-cli catalog fold`
  take no bucket claim; that was not read again here, and no claim was seen
  on the fold path that was read.
- The check answers clear for an absent HEAD and for an hour no part
  covers (`crates/ravel-maintain/src/reachability.rs` near 875 and 848 to
  860).

The sentence the check's cache rests on, "a fold never starts naming an
input a published compaction or rewrite record already superseded"
(`reachability.rs` near 190 to 192), is true of a fold that lists after the
record and false of one that listed before it.

**What a wrong `.done` leaves.** Rows stay filtered: the `.dreq` sweep keeps
a `.dreq` while HEAD names anything its request's rewrites superseded
(`crates/ravel-maintain/src/sweep.rs` near 4501 to 4524), and the statistics
gate stays on while the `.dreq` is listed (Context). What exists while
`.done` says complete is the HEAD-named entry with its stamps, `.cstat` and
`.kidx` content, and a `completed_unix_ns` earlier than the refold, which
the bounds of decision (e) count from. For an hour inside the reconcile
window the next fold that advances the watermark replaces the entries. A
first fold or a rebuild lists every hour, so the same race can leave an old
hour named; that hour is refolded only when the superseded-input sweep's
hint arrives, 25 h 5 min or more after the rewrite, and never without a
refold route.

**Decision.** Rule 1 of decision (a) gains a second condition. Rules 2 to 4
stand.

1. The erasure pass keeps, in memory, a **first-sight version** for the
   live record at the head of each chain the check gates (the record that
   superseded the chain): the store version of the tenant and signal's
   HEAD, or the fact that HEAD was absent, that this process read with a
   GET after it first listed that record. It is taken once per record and
   never replaced by a later read.
2. A pass writes `.done` for a request only when rule 1 holds on the HEAD
   that pass read, that HEAD is present and readable, and its version
   differs from the first-sight version of every such record whose chain
   was gated for the request. A record with no first sight yet gets one on
   this pass and cannot complete on it.
3. An absent HEAD is a first sight and never a completing read. An
   unreadable HEAD blocks, as today, and gives no first sight.
4. First sights are lost with the process and with ownership of the pair.
   The next owner takes its own. Nothing is written for them, on local disk
   or on the store.
5. A request with no gated chain is not touched by this amendment: no
   object of its rewrites is left to name, the check reads no HEAD for it,
   and it completes as before. (The third condition of rule 1 reads HEAD for
   such a request when it is for metrics: see the rollup hold correction and
   the rollup scope correction below.)
6. A request held only by this condition is counted on a gauge by signal
   and logged with its hours on every pass. It also counts on the no-route
   counter of decision (a) when this process does not fold the pair: the
   scheduled fold is off, or the fold's tenant restriction leaves the
   tenant out. The test is per tenant and signal, not per process. (See
   the 2026-12-02 correction below.) (The series and the counter's unit:
   see the W2 closing correction below.)

The entry check of rule 1 stays. A changed version alone proves nothing
about the entries (the first row of the test plan already rules that out).

**Why it is sound.** Let K be the live record of a gated chain, w its first
sight, and V the HEAD a later pass reads, with V different from w and V
naming no object of the chain.

1. HEAD has one line of versions. Every writer of HEAD reads it and writes
   conditional on the version it read: the fold (`fold.rs` near 6674 to
   6678) and the key-index rebuild (`publish_batch`,
   `crates/ravel-catalog/src/key_index_rebuild.rs` near 966 to 1000). (The
   rollup builder is a third: see the HEAD writer correction below.) Store
   guarantee: the version CAS and create-if-absent rows of
   `docs/object-store-contract.md` (near 610 to 618).
2. Any attempt that listed K's bucket without K did so before this process
   listed K, so it read its base HEAD before w was read, and its base is w
   or an older version. Store guarantees: list-after-write (K stays listed
   once listed) and read-after-write on HEAD (two reads in time order
   return versions in line order).
3. V differs from w and was read later, so V is after w in the line. An
   attempt whose base is older than V has lost its conditional write or
   will lose it, and then reads and lists again. Store guarantee: the
   conditional write. Assumption: a replaced HEAD version does not come
   back (below).
4. An attempt whose base is V or later read that base after w was read, so
   its listing of the bucket shows K, and `classify_bucket` contributes no
   object K's chain superseded. An attempt carries the entries of its base
   and adds only what its listings contribute (`fold.rs` near 5225 to 5419
   and 7835 to 7871); the key-index rebuild adds no entry.
5. V names no object of the chain, so by induction over the line no later
   version does. The records below K in the chain became listable before
   K, because each record names its predecessor (derived, not read at the
   planner).

No clock is compared. The first sight needs only to follow the listing, so
any later read by any process serves, which is why losing it costs time and
not safety.

**What the argument rests on.**

- A replaced version of a valid HEAD does not recur. On GCS the version is
  the generation and on Azure every write gets a new ETag
  (`docs/object-store-contract.md` near 1052 to 1056 and 1160 to 1164). On
  a store whose version is a content ETag, a valid HEAD's bytes carry
  `folder_id` and `created_unix_ns`, "so its version does not recur"
  (`fold.rs` near 6740 to 6749). The same comment names the exception: a
  corrupt body written twice with the same bytes. An absent HEAD recurs
  only if HEAD is deleted, which no Ravel code does. (What each writer does
  to make its bytes new is in the HEAD writer correction below.)
- The first-sight read is issued after the listing that showed the record.
  The pass's one HEAD GET serves when it follows the listing; otherwise the
  pass issues a second GET of HEAD after its listings.
- The first sight and the completing read are both taken with a GET, so
  one version has one spelling. A token spelled two ways (a quoted and an
  unquoted ETag, say) would read as a difference, which is the unsafe
  direction. The contract states the version is the same string on every
  path for GCS and Azure only (near 1052 to 1054 and 1160 to 1162); a
  metadata request is not used for the first sight for that reason.
- The pass takes its first sights before it sends blocked hours to the
  refold queue, so the refold it asks for is the change it then sees.

**The cases.**

| Case | Outcome under the rule |
|---|---|
| HEAD absent, a first fold in flight | First sight is "absent", which never completes. The fold's create lands and the next pass reads its HEAD (blocked by its entries, or clear if it listed after the record), or it loses to another create and lists again |
| The hour above HEAD's watermark | The reproduction. First sight is v1. The held fold's write on v1 lands and is read, or is refused |
| An hour HEAD covers, an input HEAD does not name, a re-listing fold in flight | Same argument: the rule does not ask whether HEAD covers the hour. Reachable through a held-open hour, where a fold adds a commit HEAD does not hold (`fold.rs` near 7784 to 7794), and through any re-listed bucket that holds a compaction or rewrite record, whose whole contribution is taken again (near 7819 to 7871) |
| Two folders, one loses its write | One write per base version lands. The loser reads HEAD and lists again (near 6711 to 6729) |
| A rebuild after a corrupt HEAD | The corrupt HEAD blocks and gives no first sight. The first readable HEAD is the first sight, and the next version can complete |
| Folds disabled or not advancing, or a tenant the fold's restriction leaves out | `.done` is withheld. The gauge, the no-route counter (counted per pair) and the 72 h gauges (`ravel_maintain_erasure_requests_past_deadline`, `ravel_maintain_erasure_oldest_pending_request_age_seconds`) show it (see the 2026-12-02 correction below) |
| A restart between rewrite and completion | The first sight is gone. The new process takes one on its first pass and completes on a later version |
| Rewrite and completion by different replicas | As a restart |
| A second rewrite of the hour for another request | The chain has a new live record with its own first sight. Chains in other buckets keep theirs |

**Options considered.**

1. **Accept only a HEAD whose fold started after the rewrite record was
   created.** No new field is needed for the fold's side: HEAD's
   `created_unix_ns` is the caller's clock, read before the fold's first
   request and kept across its retries (`fold.rs` near 6667;
   `services/ravel-server/src/fold.rs` near 1009). Lost because it compares
   clocks of different processes. A folder whose clock runs ahead by more
   than the allowance publishes v1 before the rewrite with a later
   `created_unix_ns`; a fold that read v1 and listed before the rewrite is
   then held; the check accepts v1 and the held fold publishes after
   `.done`. The record's own time is also read before its PUT
   (`crates/ravel-maintain/src/erasure_rewrite.rs` near 2029 and 2134), so
   it is earlier than the moment the record is listable by the length of
   that PUT, which nothing bounds. Every completion would also wait the
   skew allowance and a settle term (5 min and 60 s at the defaults).
2. **The fold lists each hour again before its write.** Lost: a record that
   lands between the second listing and the write is the same race, and the
   eraser never writes HEAD, so the conditional write cannot carry the
   conflict. It would add one LIST per bucket the attempt listed: 28 hours
   times the shard fan-out on a fold that advances one hour (the new hour
   and the 27 hours of the reconcile window; 224 at the 8 shards of the
   reproduction), and up to 364 hours times the fan-out (2,912) with the
   frontier band and a refold request both at their 168 hour caps.
   With the rule above it adds nothing to safety. A fold that refuses to
   publish over a newer record, or a marker like the sweep's, fails the
   same way: the sweep's marker and horizon are time bounds, and a fold
   cannot see a record that lands after its last look.
3. **Withhold until a HEAD covers the hour.** Lost: a HEAD can cover the
   hour and predate the record. HEAD is sealed through `h` by an operator
   seal and holds nothing for one shard of `h`; a commit lands there on
   time; a fold's held-open pass lists it; the rewrite supersedes it; the
   check reads a HEAD that covers `h` and names nothing, writes `.done`,
   and the fold publishes the commit's entry.
4. **Accept only a HEAD version different from the one current when the
   rewrite record was published.** Adopted, in a weaker form that needs no
   durable memory. The version at the moment of publication is not needed:
   any version read after the record is listed serves, so a process that
   lost it reads another.
5. **Positive evidence: accept a HEAD that names a part of the chain's live
   record.** Sound, and it needs no memory, no clock and no extra request:
   such an entry can only come from a listing that showed the record. Lost
   as the rule because it cannot complete two cases. A rewrite that erases
   every row of its bucket publishes a record with no part
   (`erasure_rewrite.rs`, the test near 4527), so no entry can ever show
   it. And a covered hour that HEAD names nothing in is dropped by the
   targeted pass (`fold.rs` near 7910 to 7917). It would need the rule
   above as its fallback. It stays available as a later fast path that
   skips the wait after a restart.
6. **The erasure pass rewrites HEAD to fence folds.** Lost: it makes the
   pass a writer of HEAD, which option 3 of "Options considered" declined,
   and on a store whose version is a content ETag the bytes would have to
   change for the version to move.
7. **A bound on how long a fold attempt may run.** Lost: a PUT already sent
   is not bounded by the sender, and the bound would be a tuned constant.

**Cost.** Predicted from the code, not measured.

- Requests per erasure pass: none added on a pass that lists no new live
  record. On the pass that first lists one, at most one more GET of HEAD
  per tenant and signal, and none when the pass's HEAD GET already follows
  its listings. So the figure of "Consequences" becomes: one HEAD GET per
  tenant and signal per tick, two on a tick that first lists a live record.
  No LIST and no write.
- Requests per fold: none. The fold is not changed.
- Memory: one version per live record of a gated chain of a pending
  request, or one digest per request that restarts when its record set
  changes.
- Added wait for `.done`: none where the check is blocked by HEAD's entries
  anyway, because the refold decision (a) asks for is the new version. For
  an hour above the watermark, until the first fold that covers it: at the
  defaults at most about 25 min after the earliest possible rewrite (the
  fold seals an hour 14 to 15 min after the erasure may plan it, plus one
  fold interval with jitter, 5.5 min, plus one maintain interval, 5 min).
  For a
  covered hour HEAD names nothing of, until the next fold that advances the
  watermark: at most about 1 h 11 min. After a restart or a move of the
  pair, the same wait again. A fold that changes nothing publishes no HEAD
  (`fold.rs` near 5192 to 5216 and 5717 to 5730), a targeted pass that
  finds nothing dirty included, so task W6 does not shorten these waits.
  Task W6 (#4786) runs a queued refold on a fold that does not advance,
  and the maintain loop queues an hour only when its sweep finds HEAD
  naming an object superseded there (`services/ravel-server/src/maintain.rs`
  near 3083), so W6 shortens only the wait where HEAD names an object of
  the request's chain, which rule 1 already blocks on; these maxima, and
  the row of "The cases" for folds that do not advance, apply to a request
  whose chain HEAD names nothing of.
- With no fold of the pair, a request that has a rewrite never completes.
  Before this amendment such a request completed when the tenant had no
  HEAD. That covers a deployment running `--disable-fold`, whose text task
  W2 changes to say so, and a tenant the fold's restriction leaves out
  while the maintain loop still runs its erasure pass. Both loops narrow
  tenants through `services/ravel-server/src/tenant_discovery.rs`
  (`fold.rs` of the server near 905, `maintain.rs` near 2222); that they
  are always given the same allow-list was not read. (See the 2026-12-02
  correction below.)

**A `.done` already written.** The record is immutable and is not
re-certified. The completion pass does not look at a completed request, and
making it do so would repeat the whole judging pass for every `.dreq` not
yet swept. The `.dreq` sweep already finds the case when it decides the
`.dreq`: it keeps the `.dreq`, and so the filter and the statistics gate,
while HEAD names anything the request's rewrites superseded, counts it on
`ravel_maintain_dreq_held_by_superseded_inputs_total` and warns with the
reason. It does not ask for the refold: its result (`SupersededHolds`,
`sweep.rs` near 1270) carries request ids and buckets, no hours, so today
the hours reach the refold queue only from the deleting sweep. Task W1b
adds the held hours to that result and task W2 sends them to the refold
queue. (Both halves landed in one pull request: see the W2 closing
correction below.) No release has run the completion check, so no
released `.done` was written by this race in the narrow sense; every
release to date writes `.done` with no HEAD condition at all, so any
existing `.done` may predate the refold of its hours.

**Format rule answer.** None. The first sight is process memory. Nothing is
added to HEAD, to the completion record or to a key. A durable form was not
needed: it would be a HEAD field under the HEAD version rule (ADR-4233,
H2), or field 10 of `ErasureCompletion` as "Format rule answers" describes.

**Tests.** Added to "Test plan", under the same terms. Rows 1 to 7 and 9 to
11 are in `crates/ravel-maintain/tests/erasure_done_before_fold_publish.rs`,
which lands inverted; row 8 is in the test module of
`services/ravel-server/src/maintain.rs`. "Pass" is one erasure pass. (See
the 2026-12-02 correction below.) (Row 8's file and figures: see the W2
closing correction below.)

| Decision | Test | Wrong implementation 1 it rules out | Wrong implementation 2 it rules out |
|---|---|---|---|
| (a) | `done_waits_for_a_head_newer_than_the_rewrite`, for both starts of the reproduction: the fold lists the hour and is held at its HEAD PUT; rewrite; passes 1 and 2 with the fold held write 0 `.done`, and the first-sight read sits after the erasure side's LIST that shows the rewrite record, exactly once; release: HEAD names exactly the two inputs; pass 3 is blocked by HEAD with `refold_hours` equal to the hour and writes 0 `.done`; a fold one hour later; pass 4 writes exactly one `.done`, after the HEAD PUT that names exactly the rewrite's part; one more fold leaves HEAD naming neither input | The completion check alone: `.done` at pass 1, before the fold's HEAD PUT (the reproduction as it stands) | "An absent HEAD passes" kept, or a missing first sight read as nothing to compare: the absent start writes `.done` at pass 1 or 2 |
| (a) | `a_head_that_covers_the_hour_is_not_newer_than_the_rewrite`: HEAD sealed through the hour by `fold_with_seal_through` holds no entry for one shard of it; an on-time commit lands there; a fold's held-open pass lists it and is held; the clock moves to where the erasure may plan; the rewrite supersedes the commit; passes 1 and 2 (HEAD's watermark at or above the hour, nothing named in the bucket) write 0 `.done`; release: HEAD names exactly that commit's object; then as row 1 | Withholding only until a HEAD covers the hour: `.done` at pass 1 | A condition applied only to an hour above the watermark or to an absent HEAD |
| (a) | `a_later_created_time_from_another_clock_is_not_newer`, times as offsets from the hour's late-commit cutoff: pass 0 at -3 min reads HEAD v0; fold G lists the hour at -2 min with a `now_ns` of +18 min (a clock 20 min ahead), so its HEAD v1 covers the hour, holds nothing for one shard of it and carries `created_unix_ns` +18 min; a commit stamped at -1 min lands in that shard; fold S at +2 min reads v1, lists the hour as held open, sees the commit and is held; the rewrite at +3 min supersedes the commit; passes 1 and 2 write 0 `.done`; release: HEAD names exactly that commit's object | Accepting a HEAD whose `created_unix_ns` is later than the rewrite record's plus the skew allowance (+18 min against +3 min plus 5 min) | One remembered version per tenant and signal, taken before the record was listed (v0): v1 differs, so `.done` at pass 1 |
| (a) | `a_first_sight_follows_the_listing_within_one_pass`: two hours, H1 and H2, H2 above HEAD's watermark. Pass 1 cannot rewrite H2 because a second erasure actor holds its claim, so the pass defers; judging H1 issues the pass's HEAD GET, which returns v1; a fold publishes v2; fold S reads v2, lists H2 and is held; the second actor publishes H2's rewrite record; the pass lists H2 and sees it. The first sight of that record is taken on pass 1, by a GET that sits after the pass's LIST of H2 in the log, and is v2. Pass 2, S still held and nothing deferred, reads v2 and writes 0 `.done`; release: HEAD names H2's inputs | The pass's earlier GET (v1) used as the first sight: pass 2 reads v2, it differs, `.done` | First sights taken only on a pass that deferred nothing: none is taken on pass 1 |
| (a) | `two_folders_the_loser_lists_again`, two variants. Both: folds A and B read v1 and list the hour before the rewrite, both held; rewrite; pass 1 writes 0 `.done`. Variant 1: release A, HEAD names both inputs; pass 2 is blocked by HEAD; release B: exactly one refused HEAD PUT, B returns a no-op and HEAD's bytes are unchanged. Variant 2: A seals only the hour before, so its HEAD names nothing in the hour; pass 2 writes exactly one `.done`; release B: exactly one refused HEAD PUT, then a HEAD GET and a second LIST of the hour by B after the rewrite record PUT, and B's HEAD names exactly the rewrite's part; no HEAD version after the `.done` names an input | A changed version taken as clear without reading entries: `.done` at pass 2 of variant 1 | A rule that also waits for a HEAD covering the hour: 0 `.done` at pass 2 of variant 2 |
| (a) | `first_sight_is_lost_with_the_process_and_taken_again`: as row 1 through pass 1, then the first-sight state is dropped as a new process would start; its passes 1 and 2, the fold still held, write 0 `.done`; release, refold, and its pass 4 writes exactly one. Second half: HEAD already names only the rewrite's part and no fold is in flight; a new process writes 0 `.done` on two passes and exactly one on the pass after the next HEAD PUT | A missing first sight read as "differs": the new process completes on its first pass | A first sight kept in a place another replica or a later process reads back |
| (a) | `a_first_sight_is_never_refreshed`: pass 1 takes the first sight v1 and is blocked by HEAD's entries; the refold publishes v2; pass 2 is deferred by a `FaultStore` LIST failure, counter exactly 1; pass 3 writes exactly one `.done` | A first sight replaced on every pass: pass 3 compares v2 with v2 and waits for another fold | A first sight dropped when a pass defers |
| (a) | `a_request_waiting_for_a_newer_head_is_counted`: HEAD covers the hour and names nothing the rewrite superseded; three passes with no fold write 0 `.done`, the waiting gauge reads exactly 1 after each, and with no refold queue the no-route counter rises by exactly 1 a pass, and with a queue but the tenant left out of the fold's restriction it rises the same way; pass 1 issues at most two HEAD GETs and passes 2 and 3 exactly one each, with no LIST of `maint/unn/` and no write; one advancing fold and one pass: exactly one `.done`, gauge 0 | A wait that counts nothing | An escape that completes after a number of unchanged passes |
| (a) | `a_second_rewrite_restarts_its_own_chain_only`: request R1 over hour H1 and request R3 over hour H2; pass 1 rewrites both and takes first sights at v1; a fold publishes v2; request R2 over H1 is acknowledged; pass 2 publishes a rewrite of H1 that supersedes the first one's part, writes exactly one `.done`, for R3, and none for R1 or R2; the refold of H1 publishes v3; pass 3 writes one `.done` each for R1 and R2. A second variant keeps H1 above the watermark through pass 2 and holds a fold that listed H1 between the two rewrites: 0 `.done` for R1 at pass 2 | One remembered version per tenant and signal, reset by any new rewrite record: no `.done` for R3 at pass 2 | A first sight keyed by request id and kept when a new record heads its chain: `.done` for R1 at pass 2 of the second variant |
| (a) | `an_unreadable_head_gives_no_first_sight`: HEAD is corrupt; a rebuilding fold lists every hour before the rewrite and is held; rewrite; pass 1 is blocked by HEAD with `refold_hours` empty and takes no first sight; release: HEAD names the inputs; pass 2 takes the first sight and is blocked by entries; refold; pass 3 writes exactly one `.done`. Second half: the rebuild lists after the rewrite; the pass that first reads its HEAD writes 0 `.done`, and the pass after the next HEAD PUT writes one | A readable HEAD after an unreadable one counted as newer | An unreadable HEAD read as absent |
| (a) | `head_versions_do_not_repeat_on_a_content_versioned_store`: rows 1, 2 and 5 again over a wrapper that derives the version from the object's bytes, each fold given its own `now_ns`; every HEAD PUT returns a version not seen before in the run (distinct versions equal HEAD PUTs) | A HEAD encoding that leaves `created_unix_ns` or `folder_id` out of the bytes | A fixture that gives two folds one `now_ns` and one `folder_id`, under which a held write could land on a later identical HEAD |

**Task changes.**

| Task | Files | Work | After | `gate_tier` | `disk_floor_gb` |
|---|---|---|---|---|---|
| W1 | unchanged | landed as it was (#4783). Its documents claim only the HEAD the check read | | | |
| W1b (new) | `crates/ravel-maintain` (`erasure_rewrite.rs`, `reachability.rs`, tests) | the first-sight state with its two operations (record a first sight, permit a completion); the completion outcome names the live record of each gated chain and the request ids it was gated for; the cache reports what it read (absent, unreadable or a version); a GET of HEAD's version for the first sight when the pass's GET came before the listing; the `.dreq` sweep's observation returns the hours of the chains it held because HEAD names them; test rows 1 to 7 and 9 to 11; the reproduction lands inverted | W1 | executor (`-p ravel-maintain`) | 60 |
| W2 | as before | as before, and: keep the state per tenant and signal in the maintain memo; take first sights after the listings and before sending blocked hours; gate `.done` on it; the waiting gauge, the no-route count per pair and the log line; the `.dreq` sweep's held hours go to the refold queue; test row 8; the wording of decisions (a) and (e) with this condition, and the `--disable-fold` text | W1b, S6 | executor (`-p ravel-server`) | 60 |

The catalog crate is not changed, and task W6, landed in #4786, is not
changed. The rule makes the ordering the completion check's cache asks for
(HEAD read after the pass's rewrites) no longer the safety argument: a
record first listed on a pass cannot complete on that pass. W1, W1b and W2
ship in one release.
If W1 ships first, no document or release note states rule 1 of decision
(a), or decision (e)'s "`T_f` no later than `T_done`", as holding after
`.done` until W1b and W2 are in the same release. The reproduction branch
is kept until W1b lands.

**Residuals added.**

13. **No fold of the pair.** A request that has a rewrite never completes:
    under `--disable-fold`, and for a tenant the fold's restriction leaves
    out. The gauge, the no-route counter and the 72 h gauges show it; a
    fold run by an operator ends it. (See the 2026-12-02 correction
    below.)
14. **A HEAD version that comes back.** The argument assumes it does not. A
    corrupt body written twice with the same bytes on a store whose version
    is a content ETag, or a deleted and re-created HEAD, would let a held
    write land late. No Ravel code does either. (A write that puts a valid
    HEAD's earlier bytes back has the same effect; the HEAD writer correction
    below states the rule that rules it out.)
15. **Completion records written before this rule.** Every release to date,
    and an older maintain process during a rolling upgrade, writes `.done`
    on the served set alone. Such a record's `completed_unix_ns` can
    precede the refold, so for it decision (e)'s catalog bound counts from
    `T_f`, as before this ADR. Nothing on the record says which rule wrote
    it.
16. **The first sight is not on the store.** A `.done` cannot be checked
    afterwards against the versions the pass saw. Option 5 above is the
    check that could be made from the store alone.
17. **The superseded-input sweep rests on the same sentence** in
    `reachability.rs` and is covered by its protection horizon, a time
    bound on how long a fold may be in flight, not by this rule. Not
    changed here.
18. **A tombstoned bucket** returns clear before the HEAD check
    (`erasure_rewrite.rs` near 3304). Unchanged.

**Not established.**

- The rule was not run. Its argument is by reading; rows 1 to 11 are what
  would show it.
- What can head a chain other than a rewrite record, and whether the live
  record of every gated chain names the request it was gated for.
- `fold.rs` between 5748 and 6590 was not read line by line. That an
  advancing fold always publishes a HEAD, an idle tenant's included, rests
  on the early returns read near 5192 to 5216 and 5717 to 5730.
- HEAD's writers were found by a search for the two HEAD key helpers in
  `crates` and `services`; a writer that builds the key another way would
  not be found. The key-index rebuild was read at `publish_batch` only.
- Read-after-write on an overwrite of HEAD: the contract's capability row
  says "Create + read-after-write consistency"; the probe behind it was not
  read for the overwrite case.
- That a record's planner read its predecessor before publishing.
- The waits are sums of defaults, not measurements.

Refs: #4747, #4749, #1920, #1375

## Correction (2026-12-01, #4747): what the implementation tasks found

<!-- amendment-applies: sections="Three facts the draft stated wrongly|Value inventory|(a) Completion rule|(b) Object Lock posture|(c) Legal hold over catalog objects|(e) Stale objects after an erasure|(f) HEAD exposure stated in the documents now|(g) Slice cut between keys|Consequences|Residuals|Changes to ADR-0064 and ADR-4628|Contradictions found, reported and not fixed|Test plan|Task decomposition" pointer="implementation correction" -->

The implementation tasks of epic #4749 showed parts of the text above out
of date. This section states what this tree shows. It changes no decision
and no persistent format. What the fold race amendment above already
records (tasks W1 and W6 landed, the tombstoned bucket, the order of the
check cache's HEAD read, and the HEAD GET figure on a tick that first lists
a live record) is not repeated here. Line numbers are approximate and were
read in this tree.

**The HEAD GET count and its test (decision (a), Consequences, Test
plan).** The figure of one HEAD GET per tenant and signal per tick changes
on a tick that first lists a live record; the fold race amendment states
how. The landed test is
`the_completion_check_reads_head_once_per_tenant_and_signal`
(`crates/ravel-maintain/tests/erasure_catalog_completion.rs` near 807):
over six buckets of one tenant and signal,
`bucket_erasure_completion_with_reach` through one cache reads HEAD exactly
once, and the per-call `bucket_erasure_completion` reads it six times. The
server calls the per-call form, in its erasure pass
(`services/ravel-server/src/maintain.rs` near 3971) and in the invariant
evidence (near 4475), so each bucket call that reaches the check reads HEAD
once, until the server half passes a cache down. (See the 2026-12-02
correction below.)

**The cache's contract (decision (a)).** `bucket_erasure_completion_with_reach`
(`crates/ravel-maintain/src/erasure_rewrite.rs` near 3261 to 3266) states
it: one cache per tenant and signal per pass, never shared across tenants
or signals, and its HEAD read after every rewrite record of the buckets it
judges was published. The fresh cache the per-call form builds for each
call meets it. Why that order is no longer the safety argument is in the
fold race amendment.

**A late compaction cannot follow a rewrite in its bucket (Test plan).**
The row `a_late_compaction_that_touched_no_subject_row_does_not_block`
cannot be built as written, one hour with two chains: compaction refuses a
bucket that holds a rewrite record (`CompactionOutcome::RewritePresent`,
`crates/ravel-maintain/src/compact.rs` near 52 and 1074). The landed test
(`erasure_catalog_completion.rs` near 1086 to 1099) uses three hours on one
shard: hour A rewritten for windowed request P, hour B compacted, hour C
rewritten for windowed request Q. P blocks only in A, Q only in C, and B
blocks neither.

**The hold notice's test (Test plan).** The (c) row's file,
`crates/ravel-maintain/tests/legal_hold_catalog.rs`, is not in this tree,
and ravel-maintain cannot depend on ravel-cli, which depends on it. The
`erase status` half landed in
`services/ravel-cli/tests/erase_status_hold_notice.rs` (task W3, #4784),
for example `the_count_agrees_with_the_catalog_sweep`. The catalog sweep's
held count and its test go with that count to the server half (below).

**The `.dreq` release asks more than completion does (decision (a)).**
"With that fallback `.done` and the `.dreq` release ask the same question"
holds for the supersession chains only. The `.dreq` release also keeps a
request for a chain group held by the pinned-query window or by a legal
hold over the shard's data prefixes, for a compaction record that conflicts
with a live rewrite applying the request, for a late commit record the
request's window may overlap, and under a hold over `del/` (the rule list
of `sweep_erasure_requests`, `crates/ravel-maintain/src/sweep.rs` near 4490
to 4545; a pinned-window group adds its request ids through `note_hold`
near 1617 to 1620). Completion consults a hold only over the bucket's own
records (`bucket_is_held`, called in `erasure_rewrite.rs` near 3309), and
waits under the late-commit fence only until the bucket may be judged
(`may_judge_completion`, near 3294). Finding: #4747 comment 7303743316,
item 5.

**The catalog sweep's held count (decision (c), Consequences, Task
decomposition).** Task W1 (#4783) did not add the count of unnamed catalog
objects the sweep keeps because of a hold. `CatalogSweepOutcome`
(`sweep.rs` near 4096 to 4115) holds `deleted`, `kept` and the per-kind
delete counts, and no held count. The count moves to the server half
(#4747 comment 7303743316, item 6). This covers the held count among the
new surface Consequences lists too. (It landed later: see the W2 closing
correction below.)

**Slice bounds since task W5 (Value inventory, decisions (b), (e) and (f),
Residuals, Changes to ADR-0064 and ADR-4628).** The text above states the
slice bounds as they were before #4779: each inner lower bound an indexed
`key8`, and each inner upper bound that key less one. The shipped rule: at
a cut `c` between neighbouring keys `k_lo < k_hi`, the later slice's
`key8_lo` is `c` and the earlier slice's `key8_hi` is `c - 1`. Where the
keys are 3 or more apart, `c` is the value with the most trailing zero bits
in `k_lo + 2` through `k_hi - 1`, and neither bound is a key; otherwise `c`
is `k_hi` (`choose_slice_cut`,
`crates/ravel-catalog/src/snapshot_format/kidx.rs` near 818 to 840). Bounds
written by v0.37.0 or earlier stay until their part is re-encoded or
rebuilt.

**What a cut between keys still gives back (Residuals, decision (g)).** It
confines each neighbouring key to an interval of `2^t` values, `t` the
cut's trailing zero bits: `k_hi` lies in `c + 1` through `c + 2^t`, and
`k_lo` in `c - 2^t - 1` through `c - 2` (`choose_slice_cut`). Keys 1 or 2
apart still cut at the key. For an `I64` field with small gaps the interval
is a few values and can be one. Rule item 3's move of an `I64` cut to the
nearest gap of 3 or more inside the pair budget was not built in #4779; it
stays open as #4754 item 2. A cut at the leaf body ceiling sees the covered
entries' keys only, so a bound can equal the key of an entry uncovered for
the field (`docs/object-store-contract.md`, "HEAD holds key-index slice
bounds").

**A refold can leave a bound at an erased key (decision (e)).** "So no
bound in the new HEAD is derived from an erased row's key" is false. A
re-encode cuts again over the surviving entries, and the new cut can put a
bound at the erased `key8` or beside it: for an `I64` field whose erased
value `e` sits between surviving values `e - 1` and `e + 1`, the cut falls
at `e + 1` and the slice below it ends at `e` (ADR-0064, HEAD slice-bound
amendment, the bullet beginning "The current HEAD keeps a part's bounds").
The current HEAD can keep such a bound after the refold. This correction
decides nothing about it.

**Two cut sites (decision (g), Test plan).** Rule item 4 names four; there
are two. One is `split_sorted` (`kidx.rs` near 846), which
`split_key_index_entries` and `split_key_index_postings` call, so the
postings split and the series leaves
(`crates/ravel-catalog/src/fold/series_index.rs` near 869 and 887) go
through it. The other is the pass end: `end_key_index_pass`
(`crates/ravel-catalog/src/fold.rs` near 4569) applies `key_index_pass_cut`
(near 4698) to the key `FieldBuild::cut` (near 3616) gave up.
`FieldBuild::cut` records that key and chooses no bound; the (f) and (g)
test rows name it as the site that writes the pass end in the same way.

**The deadline alarm (Three facts, decision (a), Consequences, Residuals,
Contradictions).** Task S6 landed as #4780, so the sentences saying no code
raises the 72 h deadline alarm, Residuals item 4's "once task S6 lands" and
Contradictions item 2 are out of date. The gauges
`ravel_maintain_erasure_requests_past_deadline` and
`ravel_maintain_erasure_oldest_pending_request_age_seconds`
(`services/ravel-server/src/metrics.rs` near 7024 to 7070), a WARN line for
each request past the deadline (`record_erasure_deadline`, `maintain.rs`
near 4421 to 4430) and the alert `RavelMaintainErasureRequestPastDeadline`
(`deploy/prometheus/ravel.rules.yaml` near 537) raise it. The deadline
stays the fixed 72 h of `ERASURE_REWRITE_DEADLINE_NS`, with no flag, and
a test is no longer its only use: `record_erasure_deadline` compares each
pending request's age with it (`maintain.rs` near 4421). That constant's
doc comment (`erasure_rewrite.rs` near 3152 to 3157) still says
"no knob or metric implements it yet"; reported here, not fixed. (See the
2026-12-02 correction below.)

**A fold that does not advance the watermark (Three facts, decision (a),
Consequences).** Task W6 landed as #4786. A fold over a valid HEAD that
does not advance the watermark and holds no hour open runs the targeted
pass whenever its request names hours: over every requested hour a
snapshot entry names, oldest first, capped at
`frontier_reconcile_max_hours`. It writes one HEAD at the same watermark
only when an entry changed or an hour retired (the doc of
`Catalog::fold_with_refold_request`, `fold.rs` near 4803 to 4815; the
`refold_only` branch near 5157 to 5215). The rate and wait figures above
are not recomputed here.

**A tombstoned bucket (decision (a), rule 1).** See the fold race
amendment, residual 18.

**The `erase status` notice with no HEAD (decision (c)).** With no catalog
HEAD the command prints no notice: the catalog sweep keeps every catalog
object while HEAD is absent, so no hold is what keeps them
(`held_unnamed_catalog_objects`, `services/ravel-cli/src/erase.rs` near 773
to 836).

**Which `LegalHoldCheck` (decision (c)).** `LegalHoldCheck` is
ravel-maintain's (`crates/ravel-maintain/src/legal_hold.rs` near 294).
`services/ravel-cli/src/hold.rs` holds the `ravel-cli hold` subcommands and
imports it, and `erase.rs` calls `LegalHoldCheck::refresh` (near 793).

**The ADR-0064 and ADR-4628 changes.** Change A ("now (task S3, under
#4754)") landed as #4776, ADR-0064's HEAD slice-bound amendment. ADR-4628's
"Now (task S7)" landed as #4762, with the compactor half's amendment in
#4775. Change B and the ADR-4628 amendment on approval are still task W4:
ADR-0064 has no amendment that adds the HEAD condition to completion, and
ADR-4628 none after its two `BOOL` zero count amendments. (See the
2026-12-02 correction below.)

**Task status (Task decomposition, Test plan).** Landed: S1 #4758, S2
#4771, S3 #4776, S4 #4769, S5 #4767, S6 #4780, S7 #4762, S8 #4775, S9
#4773, W3 #4784 and W5 #4779; W1 and W6 as the fold race amendment
records. Not landed in this tree: W1b, W2 and W4. (See the 2026-12-02
correction below.) Task W3 needed nothing
from W1, because the CLI counts the held objects itself. Task W6 changed
ravel-catalog, ravel-cli and ravel-server (#4786), not `fold.rs` alone.
#4779 renamed the S4 tests the (f) row names to
`head_key_index_bounds_fall_between_keys_at_the_pass_end` and
`head_key_index_bounds_fall_between_keys_at_the_leaf_ceiling`, over an
`I64` and an `Id16` field
(`crates/ravel-catalog/src/fold/tests/kidx_head_bounds.rs`); with
`every_key8_selects_one_slice_and_the_leaf_answers_it_exactly`
(`crates/ravel-catalog/src/fold/tests/kidx_slice_sweep.rs`) they are the
(g) row's pin. The (g) row's "the leaves are the same carried, from scratch
and after a restart" is pinned by
`the_leaves_are_the_same_carried_from_scratch_and_after_a_restart`
(`crates/ravel-catalog/src/fold.rs` near 20286), which runs once more with
every value times 100 so that every pass end falls strictly between keys.

Refs: #4747, #4749, #4754

## Correction (2026-12-02, #4747): what landed after the implementation correction, and a tenant the restriction leaves out

<!-- amendment-applies: sections="Amendment (2026-12-01, #4747): a clear answer counts only from a HEAD newer than the rewrite|Correction (2026-12-01, #4747): what the implementation tasks found" pointer="2026-12-02 correction" -->

This section records what `main` shows after the implementation correction
above, read at 68e822822. It changes no decision and no persistent format.
Line numbers are approximate.

**Task status.** W1b landed in #4792 (the first-sight state,
`crates/ravel-maintain/src/erasure_rewrite.rs`). W4 landed as ADR-0064's
amendment "completion waits for the catalog HEAD" (#4797) and ADR-4628's
amendment "the erasure bound and the levers for a stamp" (#4800). The first
part of W2 landed in #4801: first sights kept per tenant and signal in the
maintain memo, the `.done` gate on them, and the held log line. Not landed
at 68e822822: the rest of W2 (the blocked hours sent to the refold queue,
the waiting gauge, the no-route counter, the catalog sweep's held count, the
`.dreq` sweep's held hours, test row 8). (What has landed since: see the W2
closing correction below.)

**The pass's HEAD cache.** The erasure pass now builds one
`SnapshotReachability` per pass, after its gathers, and judges every
gathered bucket through it (`judge_erasure_completion`,
`services/ravel-server/src/maintain.rs` near 4099 to 4103). The invariant
evidence (`served_after_completion`, near 4645 to 4680) builds one per call.

**The deadline constant's doc.** `ERASURE_REWRITE_DEADLINE_NS`'s doc
(`erasure_rewrite.rs` near 3171 to 3178) now names the gauge and the alert.

**Test names.** Row `a_first_sight_follows_the_listing_within_one_pass`
landed as `a_misordered_judge_takes_a_fresh_first_sight`
(`crates/ravel-maintain/tests/erasure_done_before_fold_publish.rs` near
1206), where one cache serves all of pass 1 instead of pass 1 deferring on
another actor's claim. `a_pass_reads_head_once_for_every_bucket` (near 1160)
pins one HEAD GET for a pass over six buckets and has no row. The
deferred-pass case is pinned in the server instead:
`a_deferred_pass_takes_the_first_sights_it_gathered`
(`services/ravel-server/src/erasure_e2e.rs` near 4401) fails the scan-hour
LIST of shard 1 once, and the pass that defers still takes the first sight
of each shard 0 rewrite record it gathered.

**A tenant the restriction leaves out (fold race amendment: decision point
6, "The cases", Cost, residual 13, test row 8).** Both loops are given
`config.fold_tenants` (`services/ravel-server/src/lib.rs` near 4512 and
4547) and narrow through `restrict_by_lifecycle`, and `run_discovery_cycle`
ticks only the maintained set (`maintain.rs` near 2259). So such a tenant
gets no erasure pass: no rewrite, no first sight, and no count on the
waiting gauge, the no-route counter or the 72 h gauges, and a fold run by an
operator does not end it. `ravel_maintain_tenants_maintained` below
`ravel_maintain_tenants_discovered` (alert
`RavelMaintainTenantsUnmaintained`) shows it; naming the tenant with
`--maintain-tenant`, or a config record, puts it back under the pass and the
fold. The second leg of test row 8 cannot be built through `start`'s wiring.
Decision point 6 is unchanged where a pass runs.

Refs: #4747, #4749

## Correction (2026-12-02, #4747): task W2 as landed, and what its row does not get

<!-- amendment-applies: sections="(c) Legal hold over catalog objects|Test plan|Task decomposition|Amendment (2026-12-01, #4747): a clear answer counts only from a HEAD newer than the rewrite|Correction (2026-12-01, #4747): what the implementation tasks found|Correction (2026-12-02, #4747): what landed after the implementation correction, and a tenant the restriction leaves out" pointer="W2 closing correction" -->

This section records how task W2 landed, read on `main` at e00d04a79. It changes
no decision and no persistent format. It names functions and tests, not
lines. It supersedes the "Not landed" list of the 2026-12-02 correction
above: every item on that list has landed, test row 8 without its second
leg.

**What landed, by pull request.**

| Part of the W2 row | Pull request | On `main` |
|---|---|---|
| The pass's one cache; first sights per tenant and signal in the maintain memo; the `.done` gate; the held log line | #4801 | as the 2026-12-02 correction above records |
| Blocked hours sent to the refold queue | #4807 | `run_erasure_pass` returns the union of every judged bucket's refold hours, and `run_tick_with_refold` sends them once per pair after the pass, so after the first sights of the buckets the pass judged. With no queue, a pass that has such hours logs one WARN line for the pair whose message contains `no refold route`. The hours of a request held only for a newer HEAD are not sent: a refold of an hour in which HEAD names nothing writes no HEAD. Tests: `erasure_pass_queues_blocked_hours_and_withholds_done_without_a_route` and `erasure_pass_queues_the_hours_of_every_judged_bucket` (test module of `services/ravel-server/src/maintain.rs`), `a_blocked_request_completes_after_the_refold_without_the_horizon` (`services/ravel-server/src/erasure_e2e.rs`) |
| The waiting gauge, the no-route counter, test row 8 | #4810 | "The series" and "Test row 8" below |
| The `--disable-fold` text | #4811 | the flag's help in `services/ravel-server/src/config.rs`, with the `--maintain-tenant` help, the flags reference and the operator's CRD description |
| The `.dreq` sweep's held hours | #4812 | "The `.dreq` sweep's held hours" below |
| The wording of decision (e) | #4813 | `docs/object-store-contract.md` ("A lock on the catalog family"), `docs/deletion-and-gc.md` and the stage table of `docs/consistency-model.md` state the stale catalog objects' bound from `.done`, for a `.done` written under both HEAD conditions. Residuals 15 and 18 are its exceptions, where the bound still counts from `T_f`, and under a hold over catalog keys there is no bound (residual 5) |
| The catalog sweep's held count and test row (c) | #4823 | "The held count" below |

The wording of decision (a), with both HEAD conditions, is in the `.done`
row of `docs/consistency-model.md` and in `docs/deletion-and-gc.md`.

**The series (fold race amendment: decision point 6, "The cases", Task
changes).** Decision point 6 asks for one gauge and the no-route counter.
Four series landed in #4810, each by `mode` and `signal`, none with an
alert:

- `ravel_maintain_erasure_requests_waiting_for_newer_head`, the gauge of
  decision point 6: the requests of the held log line;
- `ravel_maintain_erasure_requests_blocked_by_head`, a gauge of the requests
  the HEAD check held in a bucket the pass judged;
- `ravel_maintain_erasure_first_sights`, a gauge of the size of the
  first-sight state;
- `ravel_maintain_erasure_requests_without_refold_route_total`.

The three gauges are per cycle, summed over the pairs a process ran, and
carry nothing from an earlier cycle. The pass records all three on every
exit: the two request gauges from the buckets it judged, deferred or not,
and empty when nothing is pending or the pending listing failed; the
first-sight gauge as the size of the pair's first-sight state after the
pass. The counter adds one per request per pass, for each request on either
request gauge, in a tick with no refold queue. "Counted per pair" in "The
cases" and "the no-route count per pair" in the W2 row give the scope of
the route test, which is per tenant and signal; the unit counted is the
request, as decision (a) says ("counts the request").
`a_request_blocked_by_head_is_counted` pins it: two requests in one pair
add 2 a tick. A request held for a newer HEAD in one bucket and blocked by
HEAD in another is on the blocked gauge only and is counted once
(`a_request_held_in_one_bucket_and_blocked_by_head_in_another_is_counted_once`).

**Test row 8 (fold race amendment, Tests).** The Tests paragraph puts row 8
in the test module of `maintain.rs`. It landed in #4810 as
`a_request_waiting_for_a_newer_head_is_counted` in the `fold_race` module of
`services/ravel-server/src/erasure_e2e.rs`, with the row's figures: three
passes write 0 `.done` and leave waiting 1 and blocked 0; pass 1 issues at
most two HEAD GETs and passes 2 and 3 one each, and the erasure side neither
writes nor lists `maint/unn/`; one fold that moves HEAD and one pass write
exactly one `.done` and leave waiting 0; through the maintain tick the
no-route counter reads 1, 2, 3 over three ticks with no refold queue. In
place of the row's second leg, the same three ticks with a refold queue
leave the counter at 0. The tenant the restriction leaves out is pinned by
`a_tenant_outside_the_restriction_is_counted_by_no_erasure_series` (test
module of `maintain.rs`): discovered 2, maintained 1, no rewrite record, and
the counter and the five erasure gauges read 0, where the same store with
no restriction counts the request (waiting 1, first sights 1, counter 1).

**The `.dreq` sweep's held hours (fold race amendment, "A `.done` already
written" and Task changes).** That paragraph says the sweep "does not ask
for the refold" and gives the result's hours to task W1b and the send to
task W2. W1b (#4792) did not add the hours; #4812 did both halves. The
observing pass reports, for each erasure request id, the hours of the chain
groups it held because the live HEAD names an object in them
(`SupersededHolds::named_hours_by_request`). `sweep_erasure_requests`
returns those hours for each request whose `.dreq` has its `.done`, is past
the horizon and is not lease-protected
(`ErasureRequestSweepOutcome::refold_hours`). `run_tick_with_refold` sends
them with the pass's own hours in its one send, and with no queue logs a
second WARN line whose message contains `no refold route`. Such a request is
completed, so it is on neither request gauge and is not counted on the
no-route counter (`dreq_hours_join_the_erasure_pass_send`). Only a group
held because HEAD names an object in it adds an hour: a group held for any
other reason and a refused chain walk add none, and a `.dreq` kept only
because a chain could not be walked to its end adds none of its own
(`a_dreq_kept_for_another_reason_reports_no_hours`,
`a_cut_chain_hour_is_reported_only_for_a_surviving_candidate` and
`a_lease_protected_dreq_reports_no_hours`, in
`crates/ravel-maintain/tests/superseded_head_gate.rs`). The refold ends only
the reason "HEAD names it": the `.dreq` then stays at least until a deleting
sweep has written the chain's unnamed-since marker and that marker is older
than the pinned-query window
(`a_kept_dreq_is_swept_after_the_refold_it_queued`).

**The held count (decision (c), Consequences, Task decomposition, Test
plan).** Task W1 did not add it (the implementation correction above);
#4823 did. `CatalogSweepOutcome::held_by_legal_hold` counts, of `kept`, the
objects HEAD does not name, older than the protection horizon, that the
tick's legal holds protect or that the delete batch's hold re-read finds
held. The catalog sweep now answers a refused admit in two arms:
`Admit::Held` keeps the object and counts it, and `Admit::ReadFailed` keeps
it and does not, since a failed re-read is not a hold. Neither absent-HEAD
return counts any. The gauge `ravel_maintain_catalog_objects_held_by_legal_hold`
renders it by `mode` and `signal`, summed over the pairs a process swept in
its last completed cycle, with no alert. Decision (c) asks for the count
"per tenant and signal". No maintenance series carries a tenant label
(`docs/guides/observability.md`, "Maintenance safety"), so the per-tenant
figure is the `held_by_legal_hold` field of the sweep's INFO line
(`unreferenced catalog object sweep pass complete`) and the series sums it
by signal. The gauge applies the sweep's age gate, where the `erase status`
notice applies none, so it can read below the notice's figure for the same
tenant and signal. Unit tests: `catalog_sweep_counts_what_a_legal_hold_keeps`
(`crates/ravel-maintain/src/sweep.rs`),
`catalog_hold_gauge_sums_tenants_per_cycle` (`maintain.rs`) and
`catalog_objects_held_by_legal_hold_renders_per_signal`
(`services/ravel-server/src/metrics.rs`).

Test row (c) landed under its name in
`services/ravel-server/src/erasure_e2e.rs`, not in the
`crates/ravel-maintain/tests/legal_hold_catalog.rs` the row names; its
`erase status` half is `services/ravel-cli/tests/erase_status_hold_notice.rs`
(the implementation correction above). With a hold on the tenant's
`catalog/` prefix written before the rewrite, the rewrite record is
published, the refold writes a HEAD that names neither input, and exactly
one `.done` is written, as with no hold; past the horizon of two routine
folds the sweep deletes no catalog object and the gauge equals the number
of unnamed `snap/` and `idx/` keys the test lists (7); after the hold is
cleared the next sweep deletes all of them and the gauge reads 0. So a hold
over catalog keys pauses neither the rewrite, the refold nor `.done`, as
decision (c) states, and `docs/deletion-and-gc.md` ("paused, overlapping
legal hold") now states it too. (That holds for a hold scoped to catalog
keys only: see the whole-tenant hold correction below.)

**What the row does not get.**

- The second leg of test row 8, and a no-route count for a tenant the
  restriction leaves out. Such a tenant gets no maintain tick, so no pass
  runs for it and the leg cannot be built through the server's wiring (the
  2026-12-02 correction above).
- A prune of the first sights of a tenant that leaves the maintained set.
  The drop of decision point 4 runs in a tick of the tenant, for a pair
  whose shard 0 this process does not own (`run_tick_with_refold`;
  `a_move_of_shard_zero_drops_only_that_pairs_first_sights`). A tenant that
  gets no tick keeps its pairs' entries in the memo until it is ticked again
  or the process restarts: at most one for each rewrite record its passes
  gathered heading a chain on or since its last complete pass.
  `ravel_maintain_erasure_first_sights` does not count them. A kept first
  sight is still valid when the tenant returns: it was read after this
  process listed the record, which is all the argument above needs ("any
  later read by any process serves"), so it lets no `.done` through early.
  That rests on the record staying listed. A tenant whose objects are
  deleted and written back at the same keys under a running maintain
  process is outside it, as residual 14 is for HEAD.

**Not done, and not established.** None of these is part of the W2 row and
no task holds them; each is tracked in #4747 comment 7338012236.

- Test row (e) under its name: no test is named
  `stale_catalog_objects_go_within_one_sweep_of_done`.
  `metrics_erasure_rewrites_refolds_a_new_leaf_and_sweeps_the_stale_one`
  (`erasure_e2e.rs`) pins that the stale `.kidx` leaf is swept after `.done`
  and that the new leaf answers without the erased keys, and
  `crates/ravel-catalog/src/fold/tests/erasure_refold_carriers.rs` (task S4)
  that a refold leaves no pair, `.cstat` segment or stamp of the superseded
  entry; the row's figure of exactly 3 deletes in one sweep is not pinned.
- Decision (g)'s full read of each released reader from v0.33.0 on was not
  done: task W5 (#4779) shipped the cut on a read of this tree's readers, so
  the released readers stay not established, as "Format rule answers" says.
- Of the fold race amendment's "Not established" bullets, the first no
  longer stands, since rows 1 to 11 run the rule; the other six stand as
  written.
- Residuals item 12: which catalog objects the query-node disk cache holds
  is still not verified, so its row in decision (e) is still not
  established.
- The reproduction branch `task/6f7c1430-d1e1-40f4-9b12-94dc4c2398d2/result`
  was kept until W1b landed. W1b landed in #4792 and the reproduction is on
  `main`, inverted, in
  `crates/ravel-maintain/tests/erasure_done_before_fold_publish.rs`, so the
  branch may be deleted.

Refs: #4747, #4749

## Correction (2026-12-04, #4747): a whole-tenant hold pauses the rewrite and .done

<!-- amendment-applies: sections="(c) Legal hold over catalog objects|Correction (2026-12-02, #4747): task W2 as landed, and what its row does not get" pointer="whole-tenant hold correction" -->

This section corrects two sentences, read on `main` at 2954fbef1. It changes
no decision, no code and no persistent format. Decision (c)'s Rule says "A
hold on catalog keys does not pause the rewrite, the refold or `.done`",
and the W2 closing correction ends its account of test row (c) with "So a
hold over catalog keys pauses neither the rewrite, the refold nor
`.done`". Both are true of a hold scoped to catalog keys only
(`t/<tenant_hex>/catalog/`), which is the hold test row (c) writes. Neither
is true of a hold whose scope also covers the bucket's commit records, as
a whole-tenant scope (`t/<tenant_hex>/`) does. `bucket_is_held`
(`crates/ravel-maintain/src/erasure_rewrite.rs`) tests the bucket's
commit, compaction and rewrite record keys against the holds, and
`LegalHoldCheck::is_protected` (`crates/ravel-maintain/src/legal_hold.rs`)
matches each hold scope as a key prefix. When a hold covers one of those
keys, `erasure_rewrite_bucket` returns `ErasureRewriteOutcome::Held`, and
the completion check marks the bucket unresolved, so the maintain pass
defers and writes no `.done` until the hold clears. This is the rule of
ADR-0064 decision 6, that a hold wins over erasure; the two sentences
stated its catalog half too widely.

Corrected, the two sentences read: a hold scoped to catalog keys only
pauses neither the erasure rewrite nor the request's `.done`; a hold that
also covers the bucket's commit records, as a whole-tenant scope does,
pauses both. This section states nothing about the refold under such a
hold. Under either hold the catalog sweep keeps the unnamed catalog
objects the hold covers, so decision (c)'s held count and its gauge are
unchanged.

The same words replace the wide wording in the gauge's row in
`docs/guides/observability.md` and in the unreleased changelog fragment
`changelog.d/4747-6.added.md`, in the change that adds this section. When
this section was written, the HELP text of
`ravel_maintain_catalog_objects_held_by_legal_hold` in
`services/ravel-server/src/metrics.rs` still carried the wide wording; a
separate change corrects it to the same words (#4747 comment 7395818825).
(That change used other words: see the gauge wording correction below.)
`docs/deletion-and-gc.md` ("paused, overlapping legal hold") and the
maintenance guide's "Catalog objects under a hold" state the narrow form.

Refs: #4747, #4749

## Correction (2026-12-04, #4747): gauge wording, signal and shard holds, the refold

<!-- amendment-applies: sections="Correction (2026-12-04, #4747): a whole-tenant hold pauses the rewrite and .done" pointer="gauge wording correction" -->

This section follows the earlier correction of the same date, the one
headed "a whole-tenant hold pauses the rewrite and .done". It changes no
decision, no code and no persistent format. It records three points.

1. The gauge's HELP text and its guide row landed with other words. The
   earlier section says a separate change corrects the HELP text of
   `ravel_maintain_catalog_objects_held_by_legal_hold` to the same words
   as the guide row. That change put a longer sentence into both the HELP
   text (`services/ravel-server/src/metrics.rs`) and the row in
   `docs/guides/observability.md`: "A hold scoped to catalog keys only
   pauses neither the erasure rewrite, the refold nor the request's
   `.done`; a hold that also covers the bucket's commit records, as a
   whole-tenant scope does, pauses the rewrite and the `.done`." (The
   HELP text has the same words without code marks.) The unreleased
   changelog fragment `changelog.d/4747-6.added.md` keeps the wording of
   the earlier section. In that sentence the whole-tenant example is the
   right one: it speaks of a hold that covers catalog keys and commit
   records both, and only a whole-tenant scope does both.

2. The general rule names three scopes, not one. A legal hold scope is a
   key prefix (`LegalHoldCheck::is_protected`,
   `crates/ravel-maintain/src/legal_hold.rs`). A bucket's commit records
   sit under `t/<tenant_hex>/<signal>/c/<shard>/`
   (`keys::commit_shard_prefix`, `crates/ravel-commit/src/keys.rs`). A
   whole-tenant scope (`t/<tenant_hex>/`), a signal scope
   (`t/<tenant_hex>/<signal>/`) and a shard hold (`shard_hold_scopes`,
   which returns the shard's `l0/`, commit-record and `l1/` prefixes) all
   cover them. Catalog keys sit under `t/<tenant_hex>/catalog/<signal>/`
   (`docs/catalog-and-mvcc.md`), a sibling of every signal directory, so a
   signal or shard scope covers no catalog key. Stated without "also", the
   rule reads: a hold that covers a bucket's commit records, as a
   whole-tenant, signal or shard scope does, pauses the erasure rewrite of
   that bucket and the request's `.done`; a hold scoped to catalog keys
   only pauses neither of them, nor the refold.

3. For a bucket held that way, the completion check asks for no refold
   hour. `served_set_answer` (`crates/ravel-maintain/src/erasure_rewrite.rs`)
   marks the held bucket unresolved and returns `ServedSetEnd::NotJudged`.
   `gather_erasure_completion` turns that into empty head chains,
   `judge_erasure_completion` returns before `gate_head_chains` when no
   chain is gated, and `gate_head_chains` is the only place a completion
   adds a refold hour (`refold_hours.insert`, for a chain the HEAD still
   names). The other completion path,
   `bucket_erasure_completion_with_reach`, gates chains only when
   `served_set_answer` ends with `ServedSetEnd::ListsRewrite`, and a held
   bucket ends with `NotJudged`. So the completion check adds no refold
   hour for a pending request in that bucket until the hold clears. The
   earlier section said nothing about the refold under such a hold; this
   is what the code does.

Refs: #4747, #4749

## Amendment (2026-12-16, ADR-5255): the count index as a carrier

<!-- amendment-applies: sections="Value inventory|(a) Completion rule|(e) Stale objects after an erasure" pointer="ADR-5255 count index amendment" -->

ADR-5255 (Accepted 2026-12-16) adds a count index of frequent body tokens,
one per compaction output, under `t/<tenant_hash>/<signal>/cidx/`. It holds
per-block row counts, so an index built before a rewrite, minus the one the
rewrite builds, gives per token the number of erased rows that held it.

- **Value inventory.** The count index is a carrier of erased data. Its
  dictionary holds body tokens in plain bytes. It is written through the
  same KMS routing as the parts.
- **(a) Completion rule.** Rule 1 gains no clause. The fold writes a part
  header's count-index references from the same live records as the
  part's entries. A HEAD that names no entry of an object a request's
  rewrites superseded therefore names no reference to the superseded
  record's index. The existing entry check covers it, and ADR-5255's test
  `refold_drops_superseded_index_ref` pins that coupling. Rule 2 stands:
  `.done` does not wait for the old index's deletion. ADR-5255's test
  `done_needs_refold_not_index_delete` asserts both.
- **(e) Two rows join the table.**

| Stale object | Deleted by | Bound once decision (a) holds |
|---|---|---|
| A count index named by a superseded compaction or rewrite record | the superseded-input sweep, with that record's parts | row 1's bound: `.done` + `protection_horizon` + up to two full sweeps |
| An unreferenced count index (a crash before its record, or the loser of a builder race) | the unreferenced-part rule, extended to `cidx/`, which needs a record or a tombstone in the bucket | `max(T_write + grace + max_compaction_lifetime, T_first_record) + S_full`, where `S_full` is the full-pass interval (6 h by default); about 31 h after the write at the defaults (derived in ADR-5255 decision 8) |

- **Pending erasure at query time.** A count shortcut is refused for an
  output when a listed `.dreq` satisfies `bucket_may_overlap` for the
  output's live event-time bounds. Such outputs take the verify path. This
  is narrower than the tenant-wide refusal `.cstat` uses, and it is exact
  for the same reason the rewrite's bucket selection is (ADR-5255 decision
  9).

Refs: #5255

## Amendment (2026-12-30, ADR-0118): the metrics rollup as a carrier

<!-- amendment-applies: sections="Value inventory|(a) Completion rule|(e) Stale objects after an erasure|Consequences" pointer="metrics rollup amendment" -->

ADR-0118 (Accepted 2026-12-04; its amendment of 2026-12-30 schedules the
build) defines a rollup tier for metrics: one set of parts (`.rday`) per
tenant and UTC event day, listed by a manifest (`.rroot`) that the catalog
HEAD names. Its decision (e) needs the rules below added to this ADR. The
owner approved them on 2026-12-30 (#5723), with the recommended rule for a
tombstoned bucket. No code implements any of this yet: at the date of this
amendment no `.rday` or `.rroot` object is written or read, and the
completion check has no rollup condition. Task #5730 implements the sweep
and the completion check, and task #5731 the fold's builder. (What ends each
hold the third condition adds, and which signal shows it: see the rollup hold
correction below.)

- **Value inventory.** The rollup part is a carrier of erased data. For
  each series and event hour that holds only float samples it holds the
  hour's minimum and maximum and its first, last and second-last sample
  values with their timestamps. For an hour that holds only native
  histograms it holds the first, last and second-last histograms whole, with
  their timestamps. These are raw values, readable with no arithmetic. Its
  reset correction is a sum of raw values, and with one reset in the hour it
  is one raw value. A row also holds figures derived from the erased
  samples: the sample count, the in-hour reset count and changes count, and
  which sample kinds the hour held. A histogram row holds in addition the
  schema family, with custom bounds stored by value, and the hour's minimum
  scale. An hour in which one series holds both kinds is stored as mixed,
  with the kind marker and no statistics. The part also holds the label
  dictionary and series metadata of the series it covers. The manifest holds
  days, ingest-hour ranges, digests, keys, sizes, series-id ranges and
  offsets, and no sample value (ADR-0118 decision (a)).
- **(a) Completion rule.** Rule 1 gains a third condition, beside the entry
  check and the first-sight condition of the fold race amendment. All three
  are judged on the HEAD the check read, which must be present, readable and
  at a version different from the first-sight version of the live record at
  the head of every chain gated for the request. `.done` is withheld while
  the manifest that HEAD names lists a day such that:
  1. the day's source ingest-hour range holds a bucket the request rewrote;
     and
  2. at least one of the day's hours has a coverage digest that differs from
     the one recomputed from that same HEAD's own snapshot entries.

  `.done` is also withheld when the manifest GET fails, or returns a
  manifest that does not decode or fails its checksum or version check, as
  when HEAD cannot be read. A HEAD that names no manifest lists no day, so
  the condition holds for it.

  The digest covers the content hashes of the entries an hour was built
  from. Once the entry check passes, HEAD's entries hold no object the
  request's rewrites superseded, so a day whose digests all match was not
  built from one. By ADR-0118 decision (d) rule 4, the fold that replaces
  the superseded entries drops the day in the same CAS, so the condition
  should hold whenever the entry check does. It is there so that, for a
  request with a gated chain, a defect in the fold cannot let `.done` stand
  while a named rollup holds an erased value (ADR-0118 decision (e) rule 4).

  A request with no gated chain is unchanged: the check reads no HEAD for
  it (fold race amendment, decision point 5), so it reads no manifest.
  Neither that request nor a tombstoned bucket (below) gets the second
  check. On both, a fold defect is caught only by the reader, which serves
  no rollup hour whose digest differs from the entries it resolved. Rules 2
  to 4 stand. (Overtaken: the third condition is judged for a request with no
  gated chain too, see point 7 of the rollup hold correction below, and for one
  that no rewrite names, on every day its scope covers and not only over "a
  bucket the request rewrote", see the rollup scope correction below. A
  tombstoned bucket is as stated here.)
- **Cost (decision (a), Consequences), predicted.** One manifest GET per HEAD
  read that names a manifest. The recomputation needs the `.csnap` parts
  over the day's ingest hours. The entry check already reads every part HEAD
  names before it answers clear, once per pass through the cache (decision
  (a), "Request budget"). The condition adds no LIST and no write.
- **A tombstoned bucket.** No clause is added. Residual 18 stands as
  written: a tombstoned bucket returns clear before the HEAD check, and so
  before any manifest read. A rollup hour is served only while its coverage
  digest matches the entries a statement resolved, so it is servable exactly
  as long as the raw entries of that bucket are. The fold that records the
  retired hour drops the day in the same CAS (ADR-0118, "Task A1: the
  erasure text for ADR-4747 and the tombstoned bucket", and decision (f)
  rule 1).
- **(e) One row joins the table.** It follows the physical stage of the
  `.csnap` row. Rule 2 stands: `.done` does not wait for the delete.

| Stale object | Deleted by | Bound once decision (a) holds |
|---|---|---|
| The `.rday` parts of a dropped day, the `.rroot` manifest that listed it, and a `.rday` part built but never named | the catalog sweep, once HEAD's manifest does not list the part, HEAD does not name the manifest, and each is older than `protection_horizon` (ADR-0118 decision (e) rule 5) | the `.csnap` row's bound, with `T_w` the object's own `last_modified`: `max(T_done, T_w + protection_horizon) + S`, plus `E_v`; with `R` as the outer `max` if locked. Its exceptions are the `.csnap` row's: residuals 15 and 18, where it counts from `T_f`, and a hold over catalog keys, under which there is no bound (residual 5). One more comes with the rollup and covers every row the catalog sweep deletes, this one and the `.csnap`, `.cstat` and `.kidx` row alike: while HEAD names a manifest that cannot be read, that sweep deletes nothing, so none of them has a bound until the manifest is readable or replaced (ADR-0118 decision (d) rule 5) |

Refs: #5727, #5723, #118

## Correction (2026-12-30, #5730): what ends a rollup hold, and the exception on the `.csnap` row

<!-- amendment-applies: sections="(a) Completion rule|(e) Stale objects after an erasure|Amendment (2026-12-01, #4747): a clear answer counts only from a HEAD newer than the rewrite|Amendment (2026-12-30, ADR-0118): the metrics rollup as a carrier" pointer="rollup hold correction" -->

Task #5730 implements the third condition of the metrics rollup amendment and
the sweep of ADR-0118 decision (d) rule 5. This section adds what that
amendment left out and corrects the pointer under decision (e)'s table. Point
7 corrects one rule of that amendment: a request with no gated chain is not
exempt from the third condition. No persistent format changes.

1. **What ends each hold.** The third condition can withhold `.done` in three
   ways, and the amendment does not say what ends any of them. The deletion of
   the request's superseded inputs ends none of them (point 7).
   - *A stale day.* The hold ends at the first pass that reads a HEAD whose
     manifest lists no day that is stale over the bucket, or that names no
     manifest. The fold that drops or rebuilds the day publishes it (ADR-0118
     decision (d) rule 4, task #5731). A refold of the bucket's hour is not
     what the hold waits for: HEAD's entries are the rewritten ones by then,
     so the check queues no hour. Until #5731 lands nothing ends it, and
     nothing starts it either: no fold writes a HEAD that names a manifest,
     and the fold refuses to replace one. (#5731 has landed: a fold that
     writes a HEAD now carries the manifest and drops the stale day, which
     ends the hold. Still no code path creates a first manifest.)
   - *A manifest that cannot be read.* The hold ends when the manifest is
     readable, or when HEAD names another one that is, or none. For a manifest
     that a newer build wrote, that takes a build that reads its version.
   - *A HEAD that cannot be read,* or a snapshot part it names that cannot be
     read when a day has to be compared, for a request with no gated chain. The
     entry check withholds the others. The hold ends at the first pass that
     reads a HEAD, and the parts it needs, and finds neither hold above.
2. **Which signal shows it.** Each hold counts on
   `ravel_maintain_erasure_requests_blocked_by_head`, and in a process with no
   scheduled fold on
   `ravel_maintain_erasure_requests_without_refold_route_total`, because the
   check puts the request in `BucketErasureCompletion::blocked_by_head`. The
   gauge does not tell the causes apart. A WARN line does, one for each
   request and cause a pass finds: `erasure completion withheld by the rollup
   manifest the catalog HEAD names`, with `cause` `stale_rollup_day` or
   `rollup_manifest_unreadable`. For the third hold the line is `erasure
   completion withheld by a catalog HEAD that cannot be read`, with `cause`
   `catalog_head_unreadable` (`a_rollup_hold_logs_its_cause_once_a_pass`).
3. **What counts as a manifest that cannot be read.** The amendment names a
   failed GET, a manifest that does not decode and a failed checksum or
   version check. The code adds three: bytes whose size or blake3 is not the
   one HEAD's reference states, and a header that names another tenant. The
   sweep and the completion check use the same list
   (`RollupManifestUnusable`, `crates/ravel-maintain/src/rollup_reference.rs`).
4. **The exception on the older row.** The pointer under decision (e)'s table
   said that one row joins it. The amendment's row also states an exception to
   the row for the `.csnap` part, its `.cstat` and its `.kidx` leaves: while
   HEAD names a manifest that cannot be read, the catalog sweep deletes
   nothing for that tenant and signal, so that row has no bound either until
   the manifest is readable or replaced. The pointer now says so.
5. **How the check recomputes a digest.** Neither ADR states it in full. The
   sources of an event hour are the entries of every part HEAD names whose
   event-time bounds overlap `(start, start + 1 h]`, less the entries of an
   ingest hour the part's reference lists in `retired_hours`, with equal
   content hashes counted once, since a coverage digest takes a strictly
   ascending list. The builder of #5731 has to pick its sources the same way:
   a difference makes a day stale and withholds `.done`.
6. **The predicted cost holds for a request with a gated chain.** One manifest
   GET per HEAD read, no GET of a `.csnap` part beyond the entry check's own,
   and no LIST, PUT or DELETE
   (`completion_reads_the_rollup_manifest_once_per_head_read`). Point 7 gives
   the cost with no gated chain.
7. **A request with no gated chain is judged too.** The amendment exempted it
   because "no object of its rewrites is left to name". That holds for a
   snapshot entry and not for a rollup part. The interleaving:
   1. A bucket is rewritten and refolded, and HEAD's manifest lists the day
      built before the rewrite, or cannot be read: `.done` is withheld.
   2. The superseded-input sweep, which does not read the manifest, deletes the
      rewrite's inputs once its own gates clear.
   3. The next erasure pass finds no input, so it gates no chain, and under the
      exemption it read neither HEAD nor the manifest.
   4. `.done` was written while HEAD named a part with the erased value, or a
      manifest nobody could read.

   So the third condition is judged for every pending request that a live
   rewrite record names in a bucket without a retention tombstone, whether or
   not a chain is gated for it. (It no longer depends on a rewrite record: see
   the rollup scope correction below.) The rewrite records say which buckets,
   not the superseded inputs. The condition itself is unchanged
   (`the_rollup_hold_outlives_the_superseded_inputs_stale_day`,
   `the_rollup_hold_outlives_the_superseded_inputs_unreadable_manifest`).
   - *HEAD.* An absent HEAD, and one that names no manifest, meet the
     condition. One that does not decode, is of a newer version or names another
     tenant or signal withholds `.done`, because the check cannot tell whether
     it names a manifest
     (`an_undecodable_head_withholds_done_for_an_ungated_request`).
   - *First sight.* The first-sight condition of the fold race amendment is
     about gated chains and is not applied here. With no superseded input left,
     no entry of HEAD can name one, and the digests are compared with the
     entries of that same HEAD.
   - *Cost.* A pass adds at most one HEAD GET and one manifest GET, shared by
     every request of the tenant and signal. When the manifest lists a day over
     such a bucket, the comparison also needs one GET of each `.csnap` part HEAD
     names, which the entry check would have read with a chain to gate
     (`a_request_with_no_gated_chain_costs_one_head_read_and_one_manifest_get`).
     A pass adds nothing for a request with no rewrite, or whose rewritten
     buckets all hold a tombstone. (The first half is overtaken: see the rollup
     scope correction below.)
   - *Scope.* Three requests that no live rewrite record names slipped past this
     rule. The rollup scope correction below replaces its first sentence and
     its cost, and closes them.

Refs: #5730, #5723

## Correction (2026-12-31, #5798): the rollup condition does not ask which rewrite names a request

<!-- amendment-applies: sections="(a) Completion rule|Amendment (2026-12-01, #4747): a clear answer counts only from a HEAD newer than the rewrite|Amendment (2026-12-30, ADR-0118): the metrics rollup as a carrier|Correction (2026-12-30, #5730): what ends a rollup hold, and the exception on the `.csnap` row" pointer="rollup scope correction" -->

The metrics rollup amendment judges the third condition over "a bucket the
request rewrote", and point 7 of the rollup hold correction finds that bucket
from the live rewrite record that names the request. A pending request can
lose that record, or never have one, while HEAD still names a rollup part
that holds the erased value. This section replaces the scope of the condition.
Decided by the session that runs the epic, not by the owner. What makes a day stale, what makes a manifest unreadable, what ends each hold
and which signal shows it stand. No persistent format changes.

1. **The rule.** It is judged for the metrics signal, in every bucket the
   completion check judges, for every pending request that the served set and the
   entry check left open there. `.done` is withheld:
   - while the manifest HEAD names cannot be used, or HEAD cannot be read; and
   - while the manifest lists a stale day that the request's scope covers and
     whose source ingest-hour range holds the bucket. The scope is the request's
     window, or every day without one. An event day is left-open and
     right-closed, so the sample at midnight belongs to the day it ends
     (`a_request_whose_window_misses_every_stale_day_completes`).

   No rewrite record is asked which requests it applied
   (`rollup_scopes`, `crates/ravel-maintain/src/erasure_rewrite.rs`). The rule
   withholds more than the old one: a stale day over a bucket the request never
   touched now holds it. It withholds nothing for a stale day under a correct
   fold, which names none.
2. **The three cases it closes.** Each needs a stale day, or an unreadable
   manifest, to still be named.
   - *A second rewrite omits the request.* The request has a window, the rows
     its rewrite left do not reach it, and another request rewrites the bucket
     again. The second record's `drops` do not name the first request, and the
     sweep deletes the first record past the horizon
     (`a_second_rewrite_that_does_not_name_the_request_keeps_the_rollup_hold`).
   - *An emptied bucket is rewritten again.* The first rewrite left no part and
     its inputs are swept. The hold lapsed in the pass that published the second
     rewrite, with the first record still stored: its chain names the request and
     holds no object (`an_emptied_bucket_rewritten_again_keeps_the_rollup_hold`).
   - *A later request for an erased subject.* No surviving row reaches its
     window, so no record ever names it
     (`a_later_request_for_an_erased_subject_is_held_by_the_rollup`).
3. **A retired bucket.** Residual 18 stands: a tombstoned bucket is passed
   before HEAD is read, and asks about no day. For a day that means:
   - a day all of whose source buckets are tombstoned holds no request, unless
     another bucket the check judges has an ingest hour in the day's range;
   - a day with a tombstoned and a live source bucket holds it. A coverage
     digest covers every source of an event hour, so a digest that differs does
     not say over which bucket.

   The manifest gives a range of ingest hours and no shard, so a live bucket in
   the range counts as a source whether or not the day was built from it
   (`a_stale_day_holds_until_every_bucket_in_its_range_is_retired`). A bucket
   retention has deleted is no longer listed and is exempt as it was under its
   tombstone, which is the last object of a bucket retention deletes. The
   ingest hour open at the request's acknowledgement is the exception: the
   pass judges it whether or not it is listed, so it can hold the request
   until a fold drops the day.
4. **Metrics only.** A logs or spans HEAD names no rollup manifest: the fold
   carries a manifest and builds none, and the rollup keys exist for metrics
   alone. So a logs or spans request with no gated chain reads no HEAD again, as
   before #5730, and a HEAD that cannot be read does not hold it
   (`a_logs_request_with_no_gated_chain_reads_no_head`).
5. **Cost, per pass of one tenant and signal.**

   | Pass | Before | Now |
   |---|---|---|
   | nothing pending | 0 | 0 |
   | metrics, a request open in a judged bucket and named by no live record | 0 | one HEAD GET; one manifest GET when HEAD names one |
   | metrics, a request open and named by a live record | one HEAD GET; one manifest GET when HEAD names one | the same |
   | logs or spans, a request named by a live record, no gated chain | one HEAD GET | 0 |

   The digest comparison needs one GET of each `.csnap` part HEAD names, only
   when the manifest lists a day in an open request's scope over a judged bucket.
   All three are shared by every request and bucket of the pass, and there is no
   LIST and no write
   (`the_rollup_condition_costs_one_head_read_a_pass_while_a_request_is_pending`).
   A HEAD GET that fails defers the pass, as it does with a gated chain.
6. **What this does not judge.** A day that is current under the HEAD read holds
   nothing. Until a fold re-lists the hour of an earlier request's rewrite, HEAD
   names the objects from before it, and a day built from them is current. The
   earlier request waits on the entry check. A later request that no record names
   does not: the entry check gates a chain for the requests its records name, so
   it holds nothing for the later one, and its `.done` is written while the
   earlier request, still pending, keeps the subject out of queries
   (`a_current_day_does_not_hold_a_later_request_before_the_refold`). That is the
   entry check's scope, for a snapshot entry as for a rollup part, and is not
   changed here.
7. **Reachability.** The check runs in the shipping maintain loop. It judges a
   manifest only under a HEAD that names one, and no code path creates a first
   manifest yet. The builder (#5790) lands after this change for that reason.
   (It has landed: see the HEAD writer correction below.)

Refs: #5798, #5723

## Correction (2026-12-31, #5790): every writer of HEAD must make its bytes new

<!-- amendment-applies: sections="Amendment (2026-12-01, #4747): a clear answer counts only from a HEAD newer than the rewrite|Correction (2026-12-31, #5798): the rollup condition does not ask which rewrite names a request" pointer="HEAD writer correction" -->

The fold race amendment counts two writers of HEAD, the fold and the key-index
rebuild, and rests on the sentence that a replaced version of a valid HEAD does
not recur. ADR-0118's builder correction adds a third: `Catalog::build_rollups`
names rollup days with a HEAD write of its own. Decided by the session that runs
the epic, not by the owner. The completion rule does not change.

**The rule.** Every writer of HEAD must write bytes that no earlier HEAD of the
tenant and signal had. The conditional write alone does not give that: a store
that derives a version from the content gives equal bytes an equal version. When
a write puts earlier bytes back after a completion pass took its first sight, a
fold that read those bytes and listed before the rewrite wins its CAS and names a
superseded object after `.done`
(`a_head_put_back_byte_for_byte_admits_a_stale_fold_after_done`,
`crates/ravel-sim/tests/head_version_recurrence.rs`).

**Why each writer keeps it.**

| Writer | What makes its bytes new |
|---|---|
| The fold (`fold_inner`, `fold.rs`) | `folder_id`, one UUIDv4 per folder process start, with `created_unix_ns`, the fold's clock reading. The pair comes back only if one process reads the same nanosecond for two folds |
| The key-index rebuild (`publish_batch`) | It keeps both fields and changes only leaf references (`attach`): a part gains the refs of a field it has none for, or refs whose leaf version the signal's reader refuses are replaced by ones it reads. It writes nothing when no part gains one. Over one pair of `folder_id` and `created_unix_ns`, and among builds that read the same leaf versions, a part's refs only go from absent or refused to readable, so no earlier HEAD has the same bytes |
| The rollup builder (`put_named_head`, `rollup_builder.rs`) | A fresh `folder_id` for each CAS attempt. It keeps `created_unix_ns`, which the fold scheduler reads (`no_naming_write_restores_an_earlier_head`) |

A new writer of HEAD states here how it keeps the rule.

**The argument with a third writer.** Points 1 to 5 of "Why it is sound" hold as
they stand. The builder reads HEAD and writes conditional on the version it read
(point 1), and carries the entries of the HEAD it replaces and adds none (points
4 and 5). A naming write does move HEAD's version, so a pass can write `.done`
on it when HEAD names no superseded object. That is what the rule asks for: a
fold in flight from an older version then loses its CAS and lists again
(`a_naming_write_makes_a_held_fold_list_again`).

**The exception.** A tombstoned bucket is still not judged (residual 18). When
retention tombstones a source bucket after a build pass listed it, a request
acknowledged after that pass's last erasure listing can get its `.done` while
HEAD names a rollup day built from the bucket. ADR-0118 decision (e) rule 4
accepts the same gap.

Residual 14 gains one case. A caller of `build_rollups` whose source of ids gives
an id again in a later call can bring a version back. The function refuses a
repeat within a call and one that equals the id HEAD carries, and detects no
other (`an_id_handed_out_twice_is_refused`).

Refs: #5790, #5723
