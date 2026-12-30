# ADR-0095: NumStat cross-type resolution fix and RLOG v3

Status: Accepted

Amends: none

Migration class: A (bulk data objects), ADR-0066 decision 4. Convergence is
by retention and re-ingest only. The pre-release regime of ADR-0027 applies:
exactly one supported RLOG trailer version, and v2 read and write support is
deleted in the same change that introduces v3. This matches the sibling
precedent ADR-0092 just set for RSEG v6 to v7 (decision 7): no N/N-1 window,
no `maintain migrate` rewrite path, because a single-version reader cannot
open its own inputs to rewrite them.

**Every existing RLOG object becomes unreadable the moment this ships.**
There is no dual-reader window and no migration job that can touch a v2
object once v3 readers are the only readers. Convergence is retention aging
the old objects out, or re-ingestion. This is the same consequence the team
already accepted for RSEG today; here it applies to logs.

## Context

Issue #331: declared-column range pruning was scoped as a planner change in
ADR-0093, then found to need a write-path fix first. Research into why:

### NumStat is blind to cross-type and overflow duplicates

`NumStat` (`crates/ravel-logseg/src/block.rs:41-54`) is a per-block min/max
stat for I64/F64/Bool dynamic columns, computed by `i64_stat`/`f64_stat`/
`bool_stat` (`block.rs:109-205`) from `row_column`
(`block.rs:380-385`):

```rust
row.columns.iter().find(|(cid, _)| *cid == column_id).map(|(_, v)| v)
```

This reads `ResolvedRow.columns` only. It has no access to `overflow` or
`attrs_raw`, and no notion that the same attribute name can appear more than
once in a record across different columnar type slots or in overflow.

This is structurally the same gap #333 found and fixed in POSTINGS: two
occurrences of the same key with different types (or a same-type occurrence
that spilled to overflow) produce a merged-view winner that the old
write-path logic never consulted. #333's fix
(`writer.rs:753-791`, `record_level_winners`) computes, per record and per
*indexed* name, the record-level cross-type winner: columnar entries sorted
by type byte, then overflow entries sorted by `canonical_value_bytes`, take
the last entry of the combined list. NumStat has no equivalent. (That name
and that line range are both stale today; the function-name amendment below
maps every write-side name this ADR uses onto the shipped one.)

That record-level winner is only half of what a reader actually sees,
though. `merged_attrs` (`ravel-sql/src/rlog_attrs.rs`) seeds its result from
`decode_stream_attrs` (resource, then scope) *before* folding in the
record's own attributes, record-wins on a key collision
(`rlog_attrs.rs:40-50`). `merged_indexed_terms`
(`writer.rs`, this section renumbers with the fix below) already reproduces
that full precedence for POSTINGS: it seeds its own merge from
`stream_attr_pairs(&r.stream_attrs)` first, then overlays each indexed
name's record-level winner on top — a name that appears only at resource or
scope level, with no record-level occurrence at all, still gets a posting
from its stream-level value. A write-path fix for NumStat that reduces
"the merged-view winner" to "the record-level winner" reproduces the exact
hazard the epic's own issue (#331) already found once, in a different
design: a stream carrying a key as a resource attribute, sharing a block
with another stream's unrelated per-record occurrence of the same key, can
have that block's stat reflect only the per-record values and miss the
resource-level one entirely. The fix below has to seed from the stream
layer the same way `merged_indexed_terms` does, not skip straight to the
record layer.

### What a declared column actually resolves to

`declared_column_array` (`crates/ravel-sql/src/logs_scan.rs:942-993`) reads
a row's value via `find_attr` (`rlog_attrs.rs:93`), which does first-match
over `merged_attrs`'s output. `merged_attrs` has already deduplicated to one
entry per key via its own last-wins fold, so "first match" is really "the
one merged-view winner for this key" — there is normally only one entry to
find by the time `find_attr` looks.

The consequence that matters for NumStat: `declared_column_array` only
accepts a value when the merged-view winner's `AttrValue` variant *matches
the declared type exactly*. If the winner for `dur` in a given record is a
`Str`, a declared `dur: i64` column materializes NULL for that record, even
if the record also has an I64 occurrence of `dur` somewhere that lost the
merge. There is no coercion attempt.

So a row's true contribution to the `(name, I64)` NumStat is not "does this
row have an I64 occurrence of `name`" — it is "is the cross-type merged
winner for `name` in this row of type I64, and if so, what is it." A
columnar I64 value that lost to a same-record `Str` duplicate must
contribute nothing to the I64 stat, not its own value; encoding it anyway
means the min/max range does not bound the value `declared_column_array`
actually produces, and pruning against it can silently discard the one
block that holds the record a range query is looking for.

### Where this leaves the reader side

`SkipIndex::candidate_blocks` (`skip_index.rs:140-177`) does not consume
`stats: Vec<NumStat>` at all today — it prunes on ts/stream_ref bounds
only. Declared-column range pruning has no reader-side wiring yet,
independent of the write-path bug above.

## Decision

### 1. Generalize the cross-type winner computation, seeded from the same layer merged_attrs uses

Widen the name set that `resolve_row`'s winner-tracking
(`idx_cols`/`idx_overflow`, currently gated on `indexed_names`) covers, from
indexed names only to `indexed_names ∪ numstat_names`, where
`numstat_names` is the set of attribute names with an I64, F64, or Bool
dynamic column eligible for a NumStat. Reuse `record_level_winners`'s
two-tier ordering (columnar by type byte, then overflow by
`canonical_value_bytes`, last wins) as the single source of *record-level*
winner resolution for both POSTINGS and NumStat. Do not write a second
implementation of that order — a second copy is the exact kind of
divergence that produced #333. The shipped code reaches this same winner
under different names; see the function-name amendment below.

That record-level winner is not the whole answer by itself (see Context).
Both POSTINGS and NumStat must resolve a name the same way
`merged_indexed_terms` already resolves an indexed name today: seed from
`stream_attr_pairs(&r.stream_attrs)` restricted to the tracked name set,
then overlay each name's record-level winner on top, record wins a
collision. A name with no record-level occurrence in this record keeps its
stream-level value rather than being treated as absent. This is not a new
rule invented for NumStat — it is the existing indexed-name behavior,
widened to also cover `numstat_names` so both consumers read one shared
resolution, not two.

Where a purely stream-level occurrence needs a dynamic column to key a
stat by (the same situation `merged_indexed_terms`'s doc already describes
for indexed names: "the writer gives an indexed field a column even when
it appears only at stream level"), extend that same proactive
column-allocation behavior to `numstat_names`. Verify this at the dynamic
column planning step, not only in the merge step — a merged stream-level
value with nowhere to land is silently dropped exactly like an absent one,
which reproduces the bug instead of closing it.

Scope the widened tracking to `numstat_names` specifically, not every
attribute in the record: growing `idx_cols`/`idx_overflow`-equivalent maps
for every attribute on every row in the hot `resolve_row` loop is an
unbounded cost increase; scoping to the (typically small) set of names that
actually get a NumStat keeps it bounded to today's indexed-name cost shape.
The stream-attrs seed pass is already paid once per record for indexed
names; widening its restriction set to include `numstat_names` does not add
a second pass.

### 2. Block-encode step consults the resolved value, not the raw column value

`i64_stat`/`f64_stat`/`bool_stat` take the per-record resolved value for a
given name (decision 1: record-level winner if the record carries one,
else the stream-level value) and include the row's value in the stat if
and only if the resolved value's type matches the stat's type. A row whose
resolved value for that name is a different type, or has no resolved value
at all, contributes to `null_count` the same way an absent attribute does
today — it does not contribute its raw columnar value.

### 3. Fix all three types uniformly

I64, F64, and Bool all move to winner-based resolution in the same change.
ADR-0090 declares no `f64` column today, so nothing currently reads F64
NumStat through a declared column, but NumStat is written for it
regardless. Leaving F64 on the old semantics while fixing I64/Bool would
put two different resolution rules under one section version byte, and
would cost a second version bump the day a declared f64 column is added.
Fix it now while the trailer is already moving.

### 4. RLOG trailer version bump, v2 to v3

SKIP_IDX is one of RLOG's mandatory sections
(`docs/log-segment-format.md:596-633`: "Only a change to an existing
section's grammar shape, or to a mandatory/optional kind's legality, needs a
trailer version bump and an ADR"). This is a
change to an existing field's meaning, not a new optional section, so the
POSTINGS carve-out (ADR-0029, exercised when ADR-0049 added POSTINGS as a
new section — the amendment's later POSTINGS_VERSION 1-to-2 bump is a
separate, section-local event needing no trailer bump for its own,
different reason) does not apply here. `footer::VERSION` moves 2 to 3
(`crates/ravel-logseg/src/footer.rs:15-22`),
`SUPPORTED_VERSIONS = SupportedVersions::single(VERSION_V3)`
(`footer.rs:81`), and v2 read and write support is deleted in the same
change — writer, reader gate, `audit-versions`, `migrate`, and the
compactor's `OUTPUT_FORMAT_VERSION` all read the single constant, per the
format-change skill's single-sourcing requirement.

### 5. Dual-reader question

None. Pre-release single-version regime: no N-1 reader, no window, no
fleet rollout ordering. This is the direct answer the format-change skill
requires stated explicitly.

### 6. Reader-side wiring, epic #331's second wave

Landed as a separate, dependent fleet task after the write-path fix and
version bump merge to main — not folded into the same task, so the write
path lands and gates on its own first. Still owned by this epic, not a
follow-up epic: #278's planner-side pushdown depends on this wiring, not on
the write-path fix alone.


`SkipIndex::candidate_blocks` gains an optional numeric-range predicate
input (per NumStat-eligible column) and prunes a block when the range
cannot overlap the block's recorded min/max for that column, using the
existing `min_bits`/`max_bits`/type-aware comparison already present in
`merge_stats` (`skip_index.rs:52-69`). This closes the loop: a write-path
fix with no reader consumer delivers no observable capability, which fails
deliver-epic's reachability requirement. The acceptance test drives this
through `ravel-logseg`'s own reader test harness — the existing
`Predicate`-driven scan tests that already exercise ts/stream_ref pruning
are the pattern to follow — proving blocks are actually skipped for a
numeric range that the merged winner falsifies. This does **not** include
wiring a SQL-planner-side predicate extraction from a declared-column
comparison; that is #278's job, unblocked once this mechanism is sound.

The same prune channel also takes an integer not-equal arm, which prunes a
block on its recorded min/max by a different rule; see the prune-only
not-equal amendment at the end of this ADR.

### 7. Checksum coverage

SKIP_IDX bytes are already inside RLOG's existing trailer-covered span;
this change alters field semantics, not the section's byte layout or its
position relative to the checksum. Implementation must verify the NumStat
byte range stays under the same checksum coverage it has today — no
coverage change is expected, but this is a verification item for the task,
not an assumption to skip.

### 8. Tests and tooling

Extend `ravel-logseg`'s fuzz and property tests to cover v3 NumStat
encoding, plus corrupt and truncated SKIP_IDX inputs at v3. Add a
cross-type-duplicate property test asserting `declared_column_array`'s
resolution and NumStat's min/max bound agree for generated records with
colliding keys across types. Update `ravel-cli`'s RLOG inspector to print
v3 and the corrected NumStat semantics. `ravel-maintain/tests/
rlog_determinism.rs:35` hardcodes `= 2` rather than reading
`footer::VERSION`; update it in this change or the bump breaks that test
on a stale literal instead of the constant.

## Rejected alternatives

**Recheck at query time instead of fixing NumStat.** Keep NumStat as-is;
after `candidate_blocks` returns a candidate set, re-verify each block by
loading it and checking `declared_column_array`'s actual value. Rejected:
this doesn't just make pruning imprecise, it makes it unsound in the wrong
direction — a block that should have been pruned still gets loaded (a perf
loss, tolerable), but the current wrong-semantics stats can also cause a
block containing the true winner to be excluded from the candidate set to
begin with, and a query-time recheck can never recover a block that was
never loaded. The write path has to be correct; the read path cannot
compensate for it.

**N/N-1 dual-reader window instead of single-version delete-in-place.**
Rejected: RLOG is still pre-release (ADR-0027 governs, not ADR-0066
decision 1's post-release rule), the sibling RSEG v6/v7 precedent just
landed with the single-version approach, and a dual-reader window adds real
complexity to a regime the user has already said is fine to break until
v1.0.

**Section-local grammar version bump only, no trailer bump (POSTINGS-style
carve-out).** Rejected: the carve-out in ADR-0029 is specifically for a
*new, optional* section kind, exercised when ADR-0049 added POSTINGS as a
new section; the amendment's later section-local 1-to-2 bump is a separate
no-trailer-bump event for a different reason. SKIP_IDX is mandatory and
already exists; this changes what an existing field means, which ADR-0029
itself classifies as requiring a trailer bump.

**Leave F64 NumStat unfixed since no declared f64 column exists.**
Rejected: produces one section with two different resolution semantics
under one version byte, and defers a second, avoidable version bump to
whenever a future ADR-0090 amendment adds declared f64 columns.

## Consequences

- NumStat's I64/F64/Bool min/max now matches what `declared_column_array`
  actually materializes per row, including the cross-type-loser-nulls-out
  case and the stream-level-only case. Range pruning built on it is sound,
  not merely present.
- POSTINGS (#333) and NumStat now share one resolution path end to end
  (stream-attrs seed, then `record_level_winners` overlay, widened to
  `numstat_names`), reducing the chance of a third divergent
  reimplementation the next time a section needs merged-view resolution.
  The function-name amendment below gives the shipped name for that
  overlay.
- Every existing RLOG object (trailer version 2) becomes unreadable once
  v3-only readers ship. No `maintain migrate` path exists for this
  transition. Convergence is retention expiry or re-ingestion, full stop.
- `resolve_row`'s per-row cost grows modestly: winner-tracking now covers
  `numstat_names` in addition to `indexed_names`, for records that carry
  those attributes.
- Unblocks #278 (declared-column planner-side range pushdown) and lets
  ADR-0093 (currently `Status: claimed`, drafted but not pushed pending this
  fix) be revisited to add the numeric range decision it originally deferred.

## Diagram

```mermaid
flowchart TD
    STREAM["stream_attr_pairs: resource then scope, restricted to indexed_names union numstat_names"] --> SEED["seeded per-name value for this record"]
    ROW["record's own attrs: duplicate key across types/overflow"] --> WIN["record_level_winners: two-tier order, columnar by type byte then overflow by canonical_value_bytes, last wins"]
    WIN -->|"record-level occurrence exists, overrides seed"| SEED
    SEED --> TYPECHECK{"resolved value's type equals stat type (I64/F64/Bool)?"}
    TYPECHECK -->|no| NULLCONTRIB["row contributes to null_count only"]
    TYPECHECK -->|yes| STATCONTRIB["row's winner value folds into block NumStat min/max"]
    NULLCONTRIB --> BLOCK["block-level NumStat, RLOG trailer v3"]
    STATCONTRIB --> BLOCK
    BLOCK --> SKIP["SkipIndex::candidate_blocks consumes NumStat for a numeric-range predicate"]
    SKIP -->|range cannot overlap min/max| PRUNE["block skipped"]
    SKIP -->|range may overlap| LOAD["block loaded, declared_column_array resolves via same winner rule"]
```

The `record_level_winners` node above is named `StampScratch::finish` in the
shipped writer; the function-name amendment below carries the full map.

## Amendment 2026-09-06: the write-side function names in this ADR (#1135)

<!-- amendment-applies: sections="NumStat is blind to cross-type and overflow duplicates|1. Generalize the cross-type winner computation, seeded from the same layer merged_attrs uses|Consequences|Diagram" pointer="function-name amendment" -->

This ADR names `record_level_winners` (Context, Decision 1, Consequences,
and the diagram above) and cites `writer.rs:753-791`; it also names
`merged_indexed_terms` (Context). Issue #1135 replaced the name-keyed,
per-record path all three described with a slot-keyed one-pass stamp, so
this amendment names the current implementation shape rather than editing
the original text above. The winner rule and the stamped output are
unchanged; this decision stands exactly as written.

Old name, or cite | Current implementation
--- | ---
`record_level_winners` / `record_level_winners_slot` | `StampScratch::finish` (`crates/ravel-logseg/src/writer.rs`) computes the same two-tier winner order (columnar occurrences ascending by type byte, then overflow occurrences ascending by `canonical_value_bytes`, last wins), fed by `StampScratch::push_columnar` / `push_overflow`.
`resolved_tracked_values` | the stream-seed overlay inside `StampScratch::finish`, seeded once per stream by `StreamSeed`.
`stat_winner_columns` and `indexed_term_columns` | `emit_merged`, which projects the one merged view onto both consumers under each one's own eligibility. An entry becomes a POSTINGS term when its slot is indexed and a dynamic column exists for that slot's type byte. It becomes the SKIP_IDX NumStat winner when its slot is a NumStat slot, no entry for that slot has been taken yet, the type is `I64`, `F64` or `Bool`, and a dynamic column exists for that pair; a first entry of any other type consumes the slot's one chance and emits nothing.
`merged_indexed_terms` | `resolve_row` plus `StampScratch::finish`.
`writer.rs:753-791` | stale. That range today spans the BLOOM/POSTINGS `push_section` calls (through roughly line 770) and the `LogFooter` construction that follows; no part of it computes a winner. The winner now lives in `StampScratch::finish` (`writer.rs:2049`).

`intern_tracked_names` interns the tracked name set (`indexed_names` union
`numstat_names`, decision 1 above) into ascending slots once per object, and
`StampIndex` resolves each `(slot, type byte)` pair to a dynamic column id,
also once per object. Both are new plumbing `resolve_row` and
`StampScratch::finish` use to reach the same winner this ADR already
decided on, not a change to the winner rule itself.

Decision 1's requirement -- one shared resolution for POSTINGS and NumStat,
not two implementations -- is what the single `StampScratch::finish` plus
`emit_merged` pair now enforces structurally: both consumers read the one
merged view `emit_merged` projects, so a second divergent implementation is
no longer even reachable as a separate code path. The RLOG v3 trailer
decision (decision 4) is untouched by any of this.

## Amendment 2026-10-25: prune-only integer not-equal arm (#3240)

<!-- amendment-applies: sections="6. Reader-side wiring, epic #331's second wave" pointer="prune-only not-equal amendment" -->

Decision 6 wires numeric-range arms into `SkipIndex::candidate_blocks`. This
amendment adds a second numeric arm on the same channel,
`Predicate::NumNotEq { field, value }`, for `field <> value` on an
attribute's dynamic `I64` column. The SQL planner pushes it for `col <> lit`
or `lit <> col` on a declared `I64` column with an integer literal; the arm
resolves to a column id exactly as a `NumRange` arm does, and an arm whose
`(name, I64)` pair resolves to no column prunes nothing.

The prune rule: a block, or a whole level-1 group of blocks, is pruned when
its NumStat for the column has `min == max == value`. Every non-null cell in
it then equals `value`, and a null cell never satisfies `<>`, so no row in it
can match. An all-null block's stat is written as `[0, 0]`, which this rule
correctly prunes for `<> 0` and keeps for any other value. A block with no
stat for the column is kept. A range that merely contains `value` is kept:
any other value inside it may match.

The arm is prune-only, like `NumRange`. It never decides a row: the reader's
residual evaluation treats it as true, and the SQL filter stays `Inexact`,
so the `<>` is still evaluated above the scan. Making it exact would need
the reader to evaluate the merged value (record, scope or resource) per row
with SQL's three-valued semantics, which the prune path does not do.

The arm is not carried in Flight SQL tickets. `prune_is_carried` excludes
it, so a pushdown holding it encodes to the same ticket bytes as the
pushdown without it and the ticket wire format and version are unchanged; a
ticket-driven scan reads more blocks, never different rows. Plan-time
segment skipping by declared-column statistics (ADR-2121 D1) ignores it.
No persisted format, proto, or commit record changes.

The ADR-0850 metadata-only aggregate rewrite, and the executor's decision
whether to load the `.cstat` object that feeds it, treat a prune list
holding only `NumNotEq` arms as empty. The rewrite replaces the whole scan,
so what the arm would prune cannot change its answer, and q02 (`COUNT(*)
WHERE col <> lit`) keeps answering from statistics. Any other prune arm
beside it keeps both refusing. The whole-plan statistics the scan reports
to DataFusion stay strict: a `NumNotEq` arm makes them inexact, because the
scan really does emit fewer rows when the arm prunes.

A prune list holding only `NumNotEq` arms does not change the route a scan
takes. The whole-segment fast path, which declines any other prune arm,
reads such a list as empty and still opens each segment without a plan
pass; the open carries the arm, so the reader applies it at decode from the
skip index it already reads, and a block whose stat has `min == max ==
value` is skipped there. A plan pass would cost more wall time than the arm
saves on that route. Beside any other arm, the list routes as it would
without the `NumNotEq` arm.
