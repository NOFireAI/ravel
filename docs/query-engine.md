# Query Engine Design

Implementer contract for `ravel-query` and the query side of `ravel-server`.
ADR-0006/0007 give the reasoning; docs/consistency-model.md the semantics.

## Flow

```
HTTP /api/v1/query, /query_range, /labels, /label/{name}/values, /series
  -> auth + tenant resolve
  -> ravel_promql::plan_selectors(query, eval_start, eval_end): a static AST
     walk, independent of evaluation, reporting every selector's matchers,
     range, offset, and @-anchor (ADR-0021 SS1)
  -> Catalog::resolve(tenant, Metrics, padded_range, min_commit_token), one
     shared snapshot resolved against the union of every selector's own
     fetch window
  -> per selector (concurrency-bounded, default 8), against that one
     snapshot:
       for each snapshot segment, one of three first GETs:
         - object size known and <= 512 KiB: one whole-object GET
           (`GetRange::Full`) -- footer, sections and pages all resolve from
           that single buffer, so there is no second probe
         - object size known and above the threshold: absolute 64 KiB footer
           tail range, cache-eligible
         - object size absent: suffix GET, which cannot be cached because the
           cache key is content hash plus absolute range. Counted by
           `SegmentFetcher::suffix_fallbacks`; no production RSEG ref
           reaches it
         -> Reader::parse
         -> prune series by that selector's own matchers (SERIES_META +
            LABEL_DICT)
         -> plan page ranges, coalesce adjacent (gap <= 64 KiB), then on an
            L0 segment bridge the smallest remaining gaps down to at most
            MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT (4) runs
         -> ranged GETs -> decode pages -> per-series samples
       -> selective-erasure exclusion: every series or sample matching a
          predicate the snapshot carries in `pending_erasure` is dropped
          from the decoded per-segment results (ADR-0064 decision 2)
       -> as each segment's fetch completes, its scalar SoA runs are
          folded into one query-wide per-series accumulator (native-histogram
          runs into one per selector), so the fold unions across selectors
          AND cross-cluster federation runs (ADR-0071) under one total order
          without holding every segment's runs until the last arrives; what
          the fold holds is reserved against the memory budget ("Samples
          held by a PromQL read" below)
  -> all selectors' scalar runs (plus every remote cluster's federated
     runs) folded by series id, with the result one lazy k-way merge over
     the pooled runs gives (`merge_soa_runs`: each run already ascending by
     ts; one sample per ts and temporality, ascending; the per-series merge
     is `ravel_segment::merge::merge_series_runs`). Duplicate timestamps
     (across segments, within one run, and across clusters) resolve under
     the total order in docs/catalog-and-mvcc.md, not by arrival order, and
     only within one temporality ("Delta series in a PromQL read" below).
     max_series/max_samples are enforced over this one fold -- a
     query-wide bound, not a per-selector budget: max_series as each
     series is added, max_samples once the fold is finished, so a
     multi-selector (or federated) query cannot hold N times the cap. Evaluating a compound range query then
     keeps one owned copy of the matched pool per distinct selector key
     (matchers, channel, `offset`, `@`) for the whole query. Each copy is
     charged to the query's memory budget and to a per-query cap on the
     copies' total of two float pool copies
     (`2 * max_samples * size_of::<Sample>()` bytes), both released when the
     query ends; the cap follows `max_samples` (`--max-samples`) and has
     no flag of its own. It counts float points, so a histogram selector reaches it with
     fewer points. A selector whose copy does not fit is read at every grid
     step instead, with the same result, and the response carries one info
     annotation naming how many selectors fell back and whether the budget
     or the cap refused them (#3105). The budget charge is a best-effort
     reservation (`MemoryBudget::reserve_best_effort`): the same gate and
     ledger checks as any reservation, but its refusals do not move
     `ravel_memory_budget_refusals_total` or
     `ravel_memory_gate_refusals_total`, since the query still succeeds and
     the info annotation is the signal. Pooling is loss-free: two
     selectors sharing a series id decode byte-identical raw runs (the
     decode is a pure function of
     segment bytes + series id, with no per-selector window trim), so
     merging them once yields exactly what merging each alone would, and
     per-selector window clipping still happens downstream in
     `SeriesSource::query`. max_segments stays a per-query cap on the shared
     snapshot.
  -> every merged series combined into one flat SeriesSource (later
     selectors sharing a series id keep the first merge seen; a later
     per-selector SeriesSource::query call still clips
     to that selector's own window, so which selector "wins" a shared
     series id in the combine step does not affect any single selector's
     result -- and since every selector in one query fetches against the
     same shared snapshot with no per-selector sample-level window trim,
     two selectors sharing a series id always resolve identical merged
     data, so "wins" only ever breaks a tie between equal values, never
     drops one. The combined series/histogram-series lists are then sorted
     by label set, so their order is deterministic across runs regardless
     of `HashMap` iteration order or fetch completion order)
  -> ravel-promql Evaluator -> Value (scalar / string / instant vector /
     range matrix)
  -> Prometheus JSON envelope {status, data:{resultType, result},
     warnings, infos}
     (warnings/infos are the evaluator's Annotations: two distinct
     Prometheus fields, both omitted when empty. A quantile argument outside
     [0,1] and a malformed classic histogram are warnings; a forced
     histogram monotonicity fixup is an info.)
```

### Log selectors

A log selector -- exact `__name__` equality on `ravel_log_lines` or
`ravel_log_bytes` (ADR-1103) -- is planned by the same `plan_selectors` walk
above and shares the query's total budgets with every metrics selector in
the same query, but resolves against the tenant's log catalog instead of the
metrics one, and only against this coordinator's own local view: log
selectors are never federated (ADR-1103 decision 5), so a
`--distributed-query` deployment still answers one from local segments only,
never a cluster-wide merge. Its decoded per-record samples (one
`ravel_log_lines`/`ravel_log_bytes` sample per log line, labels derived per
[query.md](guides/query.md#promql-over-logs)) join the same query-wide
pooled merge a metrics selector's runs join, so a query mixing a metrics and
a log selector still evaluates over one merged, sorted series set.

Log selectors run one after another. Each reads up to `promql_fetch_fanout`
log segments at once (`fetch_log_series`), and so does a `match[]` log
selector on the series and label endpoints. Segments can finish in any order;
their results are merged in snapshot order, so the samples, the counters and
which failing segment's error is reported do not depend on the fan-out. The
deadline, the byte and request budgets and what is already reserved of the
memory budget below are the exceptions: they can refuse a query at a different
segment. A finished segment keeps its place in the fan-out until it is merged.
A decoded segment keeps only its matching samples while it waits.

The matches of all segments of the call are counted together against
`max_samples`, merged or not. A segment that is not next to merge is stopped at
the first match that would take that count past the limit, and drops its object
bytes and its matches. The segment that is next to merge goes on, and stops at
its first match past what the merged segments leave of the limit. So at most
`2 * max_samples + 1` samples are held at once, at any fan-out: at most
`max_samples` unmerged ones that were read before their segment's turn, and at
most `max_samples + 1` that are merged or were read in turn. At a fan-out of 1
it is `max_samples + 1`
(`samples_held_at_once_do_not_grow_with_the_fan_out` in
`crates/ravel-query/src/log_series.rs`). Series have no such shared bound: each
segment in flight holds up to `max_series + 1` label sets of its own beside the
merged ones, and two segments that hold the same series hold one series of the
count that `max_series` limits.

Each object being read reserves its bytes against the process memory budget,
which refuses a read that does not fit instead of waiting. At the turn of the
first segment of a fan-out above 1 that was refused or stopped, the selector
starts no further segment, lets the reads in flight finish, and reads that
segment again with no other read of this query in flight. A segment that waits
for an earlier one to merge, because it holds a stream attribute blob that does
not decode, keeps waiting and has no object bytes reserved
(`a_refused_segment_does_not_wait_for_one_that_waits_for_its_merge`). The
selector then reads its remaining segments one at a time, and a second time
only those that were refused or stopped
(`one_segment_is_in_flight_after_a_memory_refusal`,
`a_memory_refusal_repeats_only_the_refused_segments` and
`a_memory_refusal_and_a_stopped_segment_end_as_at_a_fan_out_of_one` in
`crates/ravel-query/tests/log_series.rs`). The query fails with
`FetchMemoryExhausted` when one object read alone does not fit beside what is
reserved already.

A second read starts over, so without a read cache it repeats the GETs the
segment had issued before it was refused or stopped, none if the first one was
refused. Those requests and bytes count against `max_s3_requests` and
`max_bytes_scanned`, so under memory pressure a query close to one of these
limits can exceed it at a fan-out above 1. A segment is stopped only when the
query has more than `max_samples` matches, so such a query is refused with or
without the second read, but one of these two limits can be the one it is
refused by.

The log lane's `serviceBatches` is `ceil(segment_count / promql_fetch_fanout)`
per query, added to the metrics lane's
(`log_service_batches_follow_the_promql_fan_out`). It does not model the shared
GET permits or second reads.

`padded_range`: the union, over every selector `plan_selectors` reports, of
that selector's own fetch window (its lookback or matrix range, plus its
own offset, anchored per `PlanAnchor::Window`/`Pinned`), so lookback never
misses samples stored in an earlier-only segment for any selector, however
widely the selectors' own windows differ.

Selective erasure (ADR-0064 decision 2): `Catalog::resolve` lists the
tenant's `del/` prefix once per resolve and attaches every pending erasure
request to the snapshot. The engine maps each request into one scan-time
predicate (a conjunction of exact `key = value` matchers plus an optional
half-open `[window_start_ns, window_end_ns)` event-time window, zero on a
bound meaning unset) and applies them in `fetch_all_samples_and_histograms`
and `fetch_all_series`, on decoded results, after the fetch and after any
cache tier. Filtering there rather than at fetch time is what makes stale
cached bytes of a since-erased subject unreachable: a cache hit is filtered
exactly like a fresh GET. A series matching a windowless predicate is
dropped whole, including from `/labels`, `/label/{name}/values`, and
`/series`; a windowed predicate drops only that series' in-window samples
and leaves it enumerable. The SQL surfaces in `ravel-sql` take the same hop:
each table provider derives the pending predicates from the pinned snapshot
when it is built, and its scan applies the exclusion after decode and after
any cache tier: the logs, alerts and audit scans through the authoritative
merged resource, scope and record view (`retain_unerased_log_records`), the
spans scan per decoded span (`is_erased_span`), and the metrics `samples`
scan over the decoded series it fetched (`retain_series_soa`).

## Logs `COUNT(*)` from catalog row counts

A predicate-free `SELECT COUNT(*) FROM logs` is answered from the catalog's
committed row counts, not by reading any log object. `LogsScanExec` reports
`num_rows = Precision::Exact(sum of SegmentRef::sample_count)` over the
resolved snapshot, so DataFusion's `AggregateStatistics` physical-optimizer
rule rewrites the aggregate into a literal and the scan is never executed:
the plan contains no `LogsScanExec` and the query issues zero object-store
GETs. Every `sample_count` is written by the commit record, so the sum is
known the moment `Catalog::resolve` returns. The leaf
also reports an `Exact` `num_rows`/`ts` span when a `ts` bound is
present but fully CONTAINS every resolved segment -- the bound removes no
row, so the sum is still exact -- not only in the no-bound case. The leaf
falls back to `Absent` (the rule does not fire on it, `LogsScanExec` stays in
the plan) whenever the count of committed rows is not the query's answer: a
`ts` bound that clips at least one segment, any `has_word` content predicate
or attribute-equality prune, or any pending selective erasure in the snapshot
(ADR-0064), which removes rows the committed counts still include.

This exact leaf statistic only reaches DataFusion's `AggregateStatistics`
rule end to end when no `FilterExec` survives above the scan to intercept
it, because a `FilterExec` reports its own (non-exact) statistics rather
than passing the leaf's `Exact` count through. So
`LogsTableProvider::supports_filters_pushdown` reports `Exact` for a filter
that resolves purely to `ts` bounds, `has_word` content predicates (a
single call, an `OR` of calls on one column, pushed as `AnyHasWord`, or any
other `AND`/`OR`/`NOT` tree of calls on one column, pushed as `HasWordTree`),
body regex and `LIKE`/`ILIKE` matches against literals (pushed as
`BodyMatch`, below), declared `str` `<>` comparisons and declared `i64` `=` comparisons against a
non-NULL integer literal (below), which deletes it from the plan. A
`ts` bound and a `has_word` call land in the channel the RLOG reader
re-verifies exactly against each decoded block (`ravel_logseg`'s
`block_survivors`, over its `Predicate::TsRange`, `Predicate::HasWord`,
`Predicate::AnyHasWord`, `Predicate::HasWordTree` and `Predicate::BodyMatch`
arms), so no residual is needed. The reader evaluates that channel a block at a time (ADR-2773
decision D2): a `ts` window or stream set whose skip-index
bounds hold for the whole block is dropped for that block, and the remaining
arms run over the decoded column buffers, with only an attribute arm that has
no FIELD_DIR column of its type falling back to a per-row `attrs_raw` lookup. A `COUNT(*)` over a contained `ts` bound therefore takes the same
zero-GET path the genuinely predicate-free query does.

A declared `str` column compared with `<>` against a non-NULL string literal
(`"SearchPhrase" <> ''`, either operand order) is evaluated inside the scan
instead (ADR-0093, exact not-equal amendment), and so is a declared `i64`
column compared with `=` against a non-NULL integer literal of any width whose
value fits an `i64` (`"UserID" = 435090932899640449`, either operand order;
ADR-0093, I64 equality amendment), carried as `c = Int64(v)`. The scan builds
DataFusion's own expression for the comparison and applies it on both of its
emission paths and on every scan the optimizer rebuilds from it, so it reads
the same merged value a filter above the scan would read, resource or scope
fallback included, and a NULL value drops the row. The columnar path applies
it after the column build. The row path builds the columns the comparison
reads first, for the chunk's unerased rows and with no per-row `attrs` merge,
applies the comparison, and builds every other projected column, the `attrs`
map included, for the surviving rows only, decoding each row's `attrs_raw`
cell once across both builds; a comparison that reads the `attrs` map takes
the whole build first. The comparison is reported `Exact` and no `FilterExec`
is left for it. The scan builds the compared column even when the statement
does not select it, counts the rows it drops in `rows_dropped_by_row_filter`,
and shows the comparisons on its EXPLAIN line as `row_filters=[...]`, by
column name. A scan carrying such a comparison claims no exact row count or
extrema, and the column-statistics rewrite below refuses it, so `COUNT(*)`,
`MIN`, `MAX` and `SUM` under it are computed from the rows the scan emits.
The same comparison AND-ed with a shape the scan does not evaluate, in one
unsplit expression, stays `Inexact`.

A comparison of a string or binary expression with the empty literal by `=`
or `<>`, either operand order, is evaluated in a filter from value lengths
instead of value bytes. The `empty_string_compare` physical optimizer rule
(`crates/ravel-sql/src/empty_compare.rs`) replaces each such comparison in a
`FilterExec` predicate and in the scan's row filter with `EmptyCompareExpr`,
shown in EXPLAIN as `empty_eq(x)` or `empty_ne(x)`: `"SearchPhrase" <> ''`
reads `row_filters=[empty_ne(SearchPhrase)]` on the scan line and
`"SearchPhrase" = ''` reads `FilterExec: empty_eq(SearchPhrase@..)`. A value
in an offsets layout (`Utf8`, `LargeUtf8`, `Binary`, `LargeBinary`) is empty
when its two offsets are equal, and one in a view layout when the view's
length is zero; over a dictionary the test runs once per dictionary value and
is taken through the keys, so a declared `str` column, which reaches a filter
as `Dictionary(Int32, Utf8)`, is tested once per dictionary entry. A NULL
operand gives NULL, as arrow's comparison kernel does. That kernel compares
bytes, and for an empty value it makes a zero-length `memcmp` against the
literal's empty buffer, whose pointer is unmapped; on a c7a.metal host whose
libc `memcmp` reads under an AVX-512 mask whatever the length, those calls
were measured at about 51 ns each instead of 2 ns and 57 percent of
the cycles of ClickBench's `WHERE "SearchPhrase" <> '' ORDER BY
"SearchPhrase" LIMIT 10` on v0.34.0. The rule is appended after every rule
that matches a comparison's shape or rebuilds the scan from its row filters
(`MetadataOnlyAggregate`, `TopKLateMaterialization` and the `logs` TopK
rules), so each of them sees the comparison as planned, and which
comparisons the scan evaluates is decided on the logical plan before any
physical rule runs. A comparison against a non-empty literal, and one in a
projection, an aggregate argument or a join filter, is left as it is.

A scan carrying such a comparison under an `ORDER BY ... LIMIT k` whose
global sort reads it through a partition concatenation
(`CoalescePartitionsExec`), projections and cooperative wrappers only gets a
per-partition top-`k` sort below the global one, so the global sort reads
`k` rows per partition instead of every batch the scan emits. It applies
when `k` is at most `partition_topk_max_limit` (default 1024<!-- pin: const:sql.partition_topk_max_limit -->; `None` turns
it off), since each partition holds its own `k`-row heap.

Every other filter stays `Inexact`. An `attrs['k'] = 'v'` equality and
every other declared typed column predicate (ADR-0093) go to the prune-only
channel, which the reader uses for block pruning ONLY and never evaluates
per row, so DataFusion's residual remains the sole exact evaluator. The
declared `i64` `=` above also emits its prune arm and KEY_IDX key, which only
narrow the blocks read; the scan's comparison decides the rows. A
filter recognized only in part (a `ts` bound AND-ed with an unrecognized
sub-expression in one unsplit expression) is `Inexact` too, never
partially credited. A distributed coordinator (ADR-0071) also reports
every filter `Inexact`, since its fan-out pushes no filter to the workers
and needs each one back as a residual.

## Logs `has_word` counts from the count index (ADR-5255)

`ravel_query::count_index_read::plan_count_index_read` is the reader of
ADR-5255's persistent count index (decisions 4, 9 and 10). The SQL
shortcut below is its one caller. It takes the logs
`Snapshot` and the `SnapshotParts` the same resolve returned, one query
token (`QueryToken::from_word` accepts a word only when `tokens(w)` yields
exactly one token, so the empty word and phrases are refused), and a
`TsWindow` whose two bounds keep the statement's open or closed form.

The window is a contract with the caller: it must be exactly the event-time
row filter the scan of the same statement applies, with the same open and
closed ends. That is the statement's `ts` bounds, intersected
(`TsWindow::intersect`, which keeps the tighter bound at each end and the
open one on a tie) with the request's own window when that window filters
rows. The reader counts whole the blocks and objects this window contains,
while the scan and verify lists are read under the scan's own filter, so a
different window can give a count that matches neither filter
(`window_must_be_the_scans_row_filter`: given no window where the scan
filters `(13 s, 150 s]`, the plan answers 15 against the scan's 8; given
`[16 s, 150 s]` where the scan filters `(16 s, 150 s]`, 6 against 5). The
reader never sees the scan's filter, so it cannot check the contract.

One output is one (shard, ingest hour) group of served level-1 entries,
from `SnapshotParts::count_index_groups`. An output is part of the
statement only when the snapshot serves one of its level-1 segments whose
event-time bounds the window does not exclude (`TsWindow::disjoint_span`;
a segment whose `min_ts` is greater than its `max_ts` is never excluded).
The resolve collects whole ingest hours, so it names outputs whose served
segments all lie outside the window, or that it pruned to none. Such an
output is never read: no `.cidx` GET, no SKIP_IDX GET and no reservation.
It adds nothing to the count, the scan list or the verify list, and it has
no `OutputReport` and no reason count, because it is not part of the
statement. A segment of the same shard and hour that is not one of its
level-1 segments, such as a late L0, still reaches the scan list unless
the window excludes it (`outputs_outside_the_window_are_not_read`: of six
indexed outputs, the one inside the window costs the plan's only two GETs;
`inverted_bounds_keep_the_output`). For an output of the statement with a single
reference the reader GETs the `.cidx` tail (the last 64 KiB, or the whole
object when smaller), one more range only when `parse_tail` answers
`NeedMore`, the DICT block that can hold the token, and the term's payload
only when per-block counts are needed. Every range is checked by
`ravel_codec::didx`. Then it decides the output once:

| Outcome | When | Path |
|---|---|---|
| `missing` | no reference, or the object is absent | scan |
| `corrupt` | a crc, the grammar, the binding (tenant, signal, shard, hour, `input_set_hash`), the OBJECTS digest, the object size, a GET that fails other than as absent, the snapshot's level-1 `input_set_hash` of a served part differing from the header's, or a SKIP_IDX block count the reader read disagreeing with OBJECTS | scan |
| `stale` | OBJECTS is not the group's unpruned served set (`served_set_equals_objects`) | scan |
| `overlapping` | two different references claim the group; nothing is read | scan |
| `incompatible` | container version, kind, grammar, binding kind, column, token class or `TOKENIZER_ID` not read by this build, or the process-start tokenizer digest check failed | scan |
| `unindexed` | the token is not in the vocabulary | scan |
| `erasure_pending` | a listed `.dreq` satisfies `ravel_maintain::erasure_rewrite::bucket_may_overlap` on the output's event-time bounds over its served segments (a windowless request overlaps every output) | verify the blocks with a non-zero count |
| `covered` | none of the above | counts from the index |
| `not_collected` | the resolve did not collect references for the hour | scan |
| `reservation_refused` | the caller's memory budget refused a reservation for one of the reads below | scan |

A covered output whose listed objects are all served and wholly inside the
window answers with the DICT entry's `rows_total`: two GETs, no payload.
Otherwise each object wholly inside sums its ordinal range of the payload,
and an object wholly outside adds nothing. An object straddling an edge
reads its SKIP_IDX level 0 whatever its size
(`LogSegmentFetcher::fetch_skip_index_any_size`, which settles a
trailer-version refusal against the content hash as every other open path
does): blocks wholly inside are counted, blocks wholly outside add
nothing, and edge blocks go to the scan list. The fetcher's block-range
threshold decides only how SKIP_IDX is read, never whether: above it, a
ranged read of the footer and SKIP_IDX; at or below it, a whole-object
read (one GET under the default thresholds), with SKIP_IDX decoded from
those bytes. Both charge the plan phase. A span whose
stored `min_ts` is greater than its `max_ts`, a block's or a segment's, has
no usable bounds: it is neither inside nor outside any window, so such a
block is an edge block and such a segment straddles. A listed object the
resolve pruned from the snapshot adds nothing, as the scan of that
snapshot would not read it. A level-1 segment a group holds outside its
folded set (a listed or token-resolved part) is scanned whole and not
counted even when OBJECTS lists it, unless its bounds lie wholly outside
the window, when it adds nothing. Under `erasure_pending`, a straddling
object whose SKIP_IDX the reader read puts on the verify list only the
blocks whose bounds are not wholly outside the window.

Ordinals follow OBJECTS' order and block counts. The reader compares every
SKIP_IDX it reads with OBJECTS before either path uses that object's
ordinals, so a block count that differs from OBJECTS makes the output
`corrupt` on the verify path as on the counted one. For an object it
does not read SKIP_IDX of, a verify item carries `listed_blocks`, the
count OBJECTS states, and `output`, its output's index. The caller opens
that object to read the blocks and must compare its real SKIP_IDX block
count with `listed_blocks`: on a difference the index is corrupt, and the
caller reads none of that output's verify items and scans every segment of
`outputs[output].segments` not already on the scan list, whole, instead.
Both checks compare an object's own count. They do not see a miscount on
an object nobody opens (one wholly outside the window, or one counted
inside it), which shifts the ordinals of the objects after it.

The returned `CountIndexPlan` holds `covered_rows`, the `scan` list (whole
segments, and edge blocks by SKIP_IDX index, each segment at most once),
the `verify` list (blocks by SKIP_IDX index, never a segment also on
`scan`), one `OutputReport` per output (outcome, the output's served
level-1 segments, covered rows, whether `rows_total` answered, and its
`.cidx` and SKIP_IDX GETs and bytes) and the outputs per reason. Late L0
segments, level-1 segments of no group, and every segment of an output
that is not covered or verified are on the scan list unless wholly outside
the window. The answer is `covered_rows` plus the scan list and the verify
list each read with the statement's `has_word` and window and the
snapshot's pending erasure predicates, applied as the scan applies them:
the fetcher's per-record pre-filter, then the authoritative exclusion over
the merged resource, scope and record view (ADR-0064 decision 2). The
per-record filter alone keeps a row whose erasure subject is named only in
a resource or scope attribute.

The `.cidx` reads charge the `probe` phase and the SKIP_IDX reads the
`plan` phase of the caller's `PhaseAccounting`. A failed `.cidx` read
decides its output; a failed SKIP_IDX read of a data object fails the call,
as the scan of that object would. With a `read_check` on the request
(`CountIndexRequest::read_check`), the reader runs it after every `.cidx`
and SKIP_IDX read completes. Its first refusal fails the call with
`CountIndexReadError::Refused`: no read starts after it, and the reads
already in flight, at most one for each of the `READ_CONCURRENCY` (16)
outputs being read, are cancelled when the call returns and drops them; a
cancelled GET may already have reached the store
(`read_check_stops_the_plan`).

With a `budget` on the request (`CountIndexRequest::budget`, a
`LeafDecodeBudget`), every `.cidx` read reserves its bytes before its GET
and holds them while the output is decided: the tail read (64 KiB, or the
object size when smaller), a `NeedMore` range (at most the codec's
`MAX_NEED_MORE_BYTES`) plus the tail it is joined to, the DICT block's
range, and the payload, whose length is first checked against
`payload_cap(total_blocks)` (`corrupt` above it) and reserved with 16 bytes
per decoded (ordinal, count) pair on top. A refusal makes that output
`reservation_refused`, and it is scanned.

### The SQL shortcut (`--count-index-reads`)

With `SqlConfig::count_index_reads` on (ravel-server's
`--count-index-reads`, `RAVEL_COUNT_INDEX_READS`, on by default;
`--count-index-reads=false` turns it off), the
physical optimizer rule `count_index_aggregate` replaces `SELECT count(*)
FROM logs WHERE has_word(body, '<word>')`, alone or ANDed with `ts`
bounds, with a `CountIndexExec` over the logs scan. The rule fires only
when the final aggregate reaches a raw ungrouped `count(*)` and the scan
through partition shuffles alone, and the scan applies exactly one content
arm, `has_word` on `body` with a one-token word, and no prune arm, key arm,
row filter, fetch, TopK threshold, row refs or per-key column. Any other
filter, aggregate or clause, an empty word, a phrase, or a resolve that
returned no parts plans today's scan. With the switch off no rule is
installed and every plan is today's.

At run time the node calls the reader with the snapshot and the
`SnapshotParts` the statement's own resolve returned (never a value rebuilt
with `SnapshotParts::new`, which carries no index and answers
`not_collected`) and the window built from the scan's own inclusive
`[ts_min, ts_max]`, into which the provider pushed every statement `ts`
bound and, with `row_window`, the request window's row filter; an open
bound `ts < x` reaches the scan as `x - 1`. The window is therefore the
scan's row filter by construction. Before the reader runs, a snapshot
segment whose catalog span overlaps that window and whose recorded
`segment_format_version` this build cannot read fails the statement with
the scan's `UnsupportedVersion` error, whether or not the index could
count it, so the statement fails with no `.cidx` read
(`unreadable_version_in_a_covered_output_fails_like_the_scan`); one whose
span lies outside the window is not refused, as the scan does not refuse
it (`unreadable_version_outside_the_window_is_not_refused`). The node then reads the scan list with
the scan itself, restricted to those segments, and the edge and verify
blocks with the scan's fetch, opening each object with only those blocks
(`LogSegmentFetcher::scan_accounted_with_tenant_blocks`): above the
block-range threshold the ranged read fetches only their pages
(`edge_read_fetches_only_edge_blocks`); at or below it the object is read
whole, as every open of it is. Every block read drops the rows the pending
erasure predicates erase over the merged view, as the scan does
(`resource_and_scope_erasures_apply_to_verify_reads`,
`edge_blocks_apply_the_merged_view`). Each verify item's open compares the
object's real SKIP_IDX block count, which the block subset does not
change, with `listed_blocks`; on a difference that output's verified rows
are dropped and every one of its segments is scanned whole
(`verify_subset_open_keeps_the_real_block_count`). The answer is
`covered_rows` plus those three reads.

The `.cidx` reads reserve through the statement's DataFusion memory pool,
so a refusal there makes the output `reservation_refused` and it is scanned
(`reservation_refusal_falls_back_to_the_scan`). A refusal while a verify
or edge block's decoded rows are reserved in the same pool does not fall
back: it fails the statement attempt with the pool's error
(`verify_block_reservation_refusal_fails_the_statement`). The statement's `max_s3_requests` and
`max_bytes_scanned` are checked after every completed read, the reader's
`.cidx` and SKIP_IDX reads included, and the first refusal fails the
statement with the scan's typed error; no read starts after it, and the
reads already in flight, at most 16 `.cidx` or SKIP_IDX reads, or one
verify or edge read per scan partition, are cancelled when the run returns
the error and drops them (`request_limit_stops_index_reads`,
`request_limit_stops_verify_reads`, `request_limit_stops_edge_reads`).
`EXPLAIN` shows the node as `CountIndexExec: has_word(body, "<word>"),
token="<token>", ts_window=[<lower>, <upper>]` over the `LogsScanExec`.

The shortcut runs on statements the executor resolves itself, such as
`POST /api/v1/sql`. A Flight SQL `DoGet` plans from its ticket's pinned
snapshots, which carry no resolve parts, so it plans today's scan with the
switch on too (`flight_sql_count_with_the_switch_on_plans_the_scan`).

A statement that ran the node reports `stats.countIndex` on `POST
/api/v1/sql`: `outputs` (every reason, zeros included), `coveredRows`,
`rowsTotalOutputs`, `reads.probe` and `reads.plan` (`getRequests` and
`wireBytes` of the `.cidx` and SKIP_IDX GETs), `verifyBlocksDecoded`,
`edgeBlocksDecoded`, `voidedOutputs` and `scanSegments`. The server folds
the outputs into `ravel_logs_count_index_outputs_total{reason}`.
`crates/ravel-sql/tests/count_index_reads.rs` runs the shortcut through the
executor against the same statement with the switch off, and
`services/ravel-server/tests/count_index_reads_e2e.rs`
(`q01_zero_body_pages_through_sql_handler`) asserts the stats and the
metric on the HTTP response and on `/metrics`.

The indexes this reader reads are written by compaction when its writer
switch is on. ravel-server's `--count-index-build`
(`RAVEL_COUNT_INDEX_BUILD`, on by default) acts in the server's
maintenance loop. `ravel-cli maintain migrate --reencode-compaction-parts`
has its own `--count-index-build`, off by default, for the outputs it
re-encodes; no other `ravel-cli` command builds an index of the outputs it
writes to a store. Both build only where `sys/compat`, read once at
startup, has `didx` active at 1 and `compaction-record` at 3; elsewhere they
run with the build off. An output published without an index, a re-encode
without that switch included, reads `missing` here, so its rows are scanned.
An output the scatter route writes builds and publishes its index the same
way, its range workers sharing one builder budget. With the build on, the builders'
budget, 160 MiB per concurrent merge, is deducted from the merge memory
budget before the part memory target is derived (ADR-5255 decision 7;
[Count index switches](guides/operations/configuration.md#count-index-switches)).
`services/ravel-server/tests/count_index_build_e2e.rs` runs a server with
no count-index flag through its maintenance loop, with `didx` active and
not, and answers a count over SQL from the index it published.

The tests in `crates/ravel-query/tests/count_index_read.rs` build real RLOG
parts and `.cidx` objects in a `MemoryStore`, fold them with the catalog
and plan over the real resolve. They pin every row of decision 10's table
with its GETs and bytes, one fixture per outcome, the straddling and edge
block cases, the three `.dreq` placements, the stale index after a reaped
`.dreq`, the `NeedMore` read, a SKIP_IDX block count that differs from
OBJECTS on both the straddling and the wholly-inside verify path (the
straddling ones at the default threshold and at 0<!-- pin-allow: example value: the second threshold the test runs at -->), an OBJECTS order that
differs from the snapshot's, a skip entry with `min_ts > max_ts`, a
snapshot `input_set_hash` that differs from the header's, the SKIP_IDX
GETs and bytes of a straddling object read whole and read ranged, the
version-refusal SKIP_IDX case, a GET failure at each read step, the
tokenizer check failing at process start, and a token-resolved part. A
property test over several groups, every outcome, pruned resolves, ties at
block and window edges and pending erasure checks each output's reason
against its fixture and the plan's answer against an oracle computed from
the rows the test wrote, with the window check written out in the test.
Its groups include OBJECTS block counts that move one block between two
adjacent objects: when either of them straddles the window the output must
be `corrupt`, and otherwise the answer must equal the oracle, except where
one of the pair is counted wholly inside and the other is not counted,
the unopened shape the paragraph above describes.

## Logs aggregates from exact per-object column statistics

Further aggregate shapes are answered entirely from ADR-0850's exact
per-object column statistics, with zero data-block GETs and no `LogsScanExec`
in the plan. The statistics are built at fold time (one exact decode pass per
L0 object over each configured typed attribute column, stored in an RCST1
object bound to the covered part set) and loaded once per query by
`Catalog::load_column_stats`; the query-side rewrite is `MetadataOnlyAggregate`
(crates/ravel-sql/src/metadata_agg.rs), which replaces the aggregate subtree
with a `MetadataOnlyExec` leaf whose line in a `ravel-cli sql explain` plan
reads `MetadataOnlyExec: metadata_only=true, rows=<n>, stamp_segments=<s>,
cstat_segments=<c>` (the two counts are described below). The shapes are:

- **q02**: `SELECT COUNT(*) FROM logs WHERE <typed attribute column> <>
  <literal>`, one residual filter over the scan and no `GROUP BY`. Answered as
  `sum over segments of (non_null_count - count(value = literal))`, read from
  each segment's exact dictionary. NULL rows are excluded, matching SQL
  three-valued logic for `<>`.
- **q08**: `SELECT <typed attribute column>, COUNT(*) FROM logs GROUP BY
  <typed attribute column>`, a plain group key directly over the scan and no
  filter. Answered by merging every touched segment's exact dictionary by
  value, plus the summed `null_count` as a synthetic NULL group when nonzero.
- **Sums and averages** (q03, q04, q30): an ungrouped, filter-free statement
  whose every aggregate is `SUM(<col>)`, `SUM(<col> + <integer>)`,
  `AVG(<col>)` or `COUNT(*)`, in any mix and over any number of `I64` typed
  attribute columns, with at least one aggregate naming a column. ClickBench
  line 3 (`SUM(a), COUNT(*), AVG(w)`) and line 30 (ninety `SUM(w + k)`) are
  both this shape. Each column's exact sum and non-null count are summed over
  every touched segment's stored figures, and read once per statement however
  many aggregates name the column. `SUM(<col> + k)` is `sum + k *
  non_null_count`, `AVG(<col>)` is `sum / non_null_count` in `f64`, and both
  are NULL when the column has no non-null row. `COUNT(*)` beside them is the
  exact row count, the summed `sample_count` of every touched segment, never a
  column's non-null count. A `SUM(<col> + k)` that passes the 64-bit range
  fails with the same overflow error the scan raises.

### Carrier order for sums and not-equal counts (ADR-4628)

The q02 shape and the sums and averages read one figure per touched segment
and column, from exactly one carrier (ADR-4628 decision 5; the resolver is
`resolve_segment_figure` in `crates/ravel-sql/src/logs_scan/mod.rs`):

1. The segment's declared-column stamp, when it carries the figure. The
   stamp rides the commit record the resolve already reads, so it answers on
   an unfolded catalog, for the live tail and for token-resolved segments. Its
   sum is field 6, or field 7 when the object's sum leaves `i64`; its non-null
   count is `sample_count - null_count`. For `<> lit`, the rows equal to `lit`
   are the zero count (field 8) when `lit` is the type's zero (`0`, or
   `false`) and the stamp carries one; 0 when `lit` lies outside the stamp's
   `[min, max]` or the column has no non-null row; and every non-null row when
   `min == max == lit`. These last two cases need only the extrema, so they
   answer from stamps written before ADR-4628 too. Any other literal has no
   stamp answer for that segment.
2. Otherwise the segment's `.cstat` entry, when one is loaded and the stamp
   grants it (the rule in the bullets below).
3. Otherwise nothing, and the whole statement scans.

Figures from the two carriers are never added or mixed for one segment;
the grant in step 2 still compares the stamp's `min`, `max` and NULL count
with the entry's. A stamp
without the field (written before ADR-4628, by an older fold or compactor,
or a rewrite part, which carries an empty stamp) is no answer, never 0.
`GROUP BY` counts keep the `.cstat` dictionary path. `f <> false` and
`f <> true` on a `BOOL` column reach the rule as the filters `f` and
`NOT f`, which it does not answer, so both scan.

A stamp answer needs no `.cstat`, so the executor's statistics load guards
nothing for it: every refusal below is a check in the rule or in
`LogsScanExec::metadata_rewrite_stats_are_exact`. The load is skipped when
the stamps answer the whole statement (ADR-4628 decision 5).
`SqlExecutor::logs_column_stats_eligible` checks this last, after every
refusal it already makes (a pending erasure, no admitted aggregate, a
content predicate or a prune arm other than `NumNotEq` and `TraceIdPresent`,
a ts bound that clips a touched segment). It skips the load only when all of these hold:

- the statement names one table and its analyzed plan holds one table scan;
- every admitted aggregate states the figures its answer reads
  (`AdmittedAggregate::stamp_figures` in `metadata_agg.rs`): one sum per
  distinct column for the sum shapes (`COUNT(*)` beside them reads none),
  or the one `<>` count of q02, whose literal must already be a constant of
  the column's own type (`Int64` for `I64`, `Boolean` for `BOOL`). A q08
  count, an aggregate with a residual conjunct the gate cannot read, and a
  literal that is still an expression (`a <> 100 + 100`) or of another type
  state none, and keep the load;
- every segment the analyzed plan's ts bound touches answers every figure
  through `resolve_segment_figure` with no column statistics, that is, from
  its stamp. A stamp carrying field 8 can still give no figure (the
  zero-count guard), and a stamp without fields 6 to 8 still answers a
  literal its extrema decide.

The analyzed plan reads no bound written as `TIMESTAMP '...'` (it is still a
cast there), so such a bound makes the walk cover every segment. The walk does
no I/O. The skip decides only whether the load is paid: with nothing loaded, a
segment whose stamp gives no figure declines the rewrite and the statement
scans, so a wrong skip costs a scan, never a wrong answer. On an unfolded
catalog a kept load is one plan-phase GET of the absent catalog HEAD, and on a
folded one the HEAD and the `.cstat` object.

Each `MetadataOnlyExec` reports which carrier answered each touched segment,
counting each segment once: as `cstat` when any figure read for it came from
`.cstat`, otherwise as `stamp`, so the two add up to the touched segments. A
q08 count reads only `.cstat`, so all its segments count as `cstat`. The
counts appear on the `EXPLAIN` line as `stamp_segments` and `cstat_segments`,
as the node's metrics `segments_answered_from_stamp` and
`segments_answered_from_cstat`, and in `stats.pruning` as
`segmentsAnsweredFromStamp` and `segmentsAnsweredFromCstat`. A statement the
rule does not answer (a scan, or one DataFusion's `AggregateStatistics`
answers, such as a bare `COUNT(*)` or `MIN`) reports 0 and 0. A falling stamp
count on a tenant whose writers emit the fields is how a fold or compactor
that drops them shows up (ADR-4628 decision 8, "Order").

All are additive to DataFusion's built-in `AggregateStatistics` rule (which
handles the predicate-free `COUNT(*)` above and never fires for any shape
here: it answers only `COUNT`, `MIN` and `MAX`, replaces all of a
statement's aggregates or none, and needs no `GROUP BY` and no residual
filter). The
column index a filter or group key carries is in the scan's output space by
the time the rule runs (projection pushdown has already run), so the rule
resolves it through the scan's projection before reading statistics.

The rule declines -- leaving the plan's `LogsScanExec` in place to answer by
scanning, exactly as it would have without ADR-0850 -- whenever exactness
cannot be proven. The full set of decline conditions:

- ANY selective erasure is pending in the snapshot (ADR-0064): the committed
  dictionary counts still include rows the erasure removes, so no metadata-only
  answer can be exact until the erasure is applied.
- A `ts` bound CLIPS any touched segment. Segments resolve on OVERLAP, and a
  pure `ts` bound is reported `Exact` by
  `LogsTableProvider::supports_filters_pushdown`, so its `FilterExec` is
  deleted and the bound survives only as the scan's `ts_min`/`ts_max`. A
  per-segment dictionary carries no intra-segment time distribution, so a
  clipped segment's contribution cannot be derived from it; summing its
  whole-segment counts would answer a different query. Conversely, a `ts` bound
  that FULLY CONTAINS every touched segment removes no row and REMAINS
  eligible: the optimisation still fires for a windowed query whose window
  brackets the data, so a time filter does not by itself retire it.
- A non-empty `content` predicate (e.g. `has_word`) or a non-empty `prune`
  channel is present: both also survive pushdown as `Exact` (deleted
  `FilterExec`, evaluated exactly inside the scan), and neither is reflected in
  the whole-segment dictionary counts. A pushed `LIKE '%literal%'` contains arm
  stays `Inexact` (its `FilterExec` remains) and declines all the same.
- A `Str`-typed typed attribute column, a predicate or group key over a
  column that is not declared, or a segment with no figure from either
  carrier above.
- A segment with no `SegmentRef` stamp for the column (see the next section),
  or, for a segment answered from its `.cstat` entry, one whose stamp does not
  state the same `min`, `max` and NULL count as that entry. The fold builds the entry from the record-level cells only,
  while SQL returns the merged value: the record's own attribute, or the
  resource or scope attribute of the same name when the record does not set
  it. A row whose value comes from the resource or scope reads NULL to the
  entry, so the entry's dictionary and sum miss it. The stamp is folded from
  the merged value, and every row the entry counts as non-null sets the key on
  the record, which is the value SQL reads for that row; equal NULL counts
  therefore mean no row took its value from the resource or scope. A `Bytes`
  column has no stamp, so these shapes always scan it.
- For a segment answered from its `.cstat` entry, a per-value dictionary the
  fold omitted for exceeding the cardinality ceiling (ADR-0850 decision 3) -- an omitted dictionary carries no
  exact per-value counts, so a derived count could be wrong outright, not
  merely unavailable.
- For the sums and averages: a segment with no sum from either carrier for
  any one column the statement reads (a `.cstat` sum that passed 64 bits at
  fold time is not stored), any one aggregate outside the list above (`DISTINCT`, a
  per-aggregate `FILTER`, a cast column, `MIN`/`MAX`, a non-`I64` column), a
  group key, or a residual filter. The statement is answered as a whole or
  not at all: no part of it is answered from statistics beside a scan of the
  rest. The executor skips the statistics load for a statement the rule would
  decline.
- A pushed fetch on the scan or on any node between it and the aggregate,
  for every shape above. A `LIMIT` in a subquery under the aggregate, as in
  `SELECT SUM(a), COUNT(*) FROM (SELECT a FROM logs LIMIT 3)`, ends up as the
  scan's own fetch when the scan has one partition, and the aggregate then
  sees only the rows the fetch lets through, while the statistics count every
  row.
- For a segment answered from its `.cstat` entry (every segment, for the
  `GROUP BY` counts), an internally-inconsistent `ColumnStat` (its dictionary
  counts do not sum to `non_null_count`). Such a record is rejected at load by
  `decode_column_stats`, but `declared_not_equal_count`/`declared_group_counts`
  decline on it too, failing closed rather than computing from it.

The ts/content/prune declines are gated by `LogsScanExec::stats_are_exact`,
which requires no pending erasure, an empty `content`, an empty `prune`, and a
`ts` bound that contains every touched segment. When a `trace_id IS NOT NULL`
arm is the only thing that keeps the gate from holding, the scan reports the
same figures as `Inexact`, so a join above it keeps a size estimate and no
aggregate is answered from them
(`a_scan_under_the_prune_reports_its_committed_rows_as_inexact`).

## Declared-column MIN/MAX from the segment stamps

`SELECT MIN(<typed attribute column>), MAX(<typed attribute column>) FROM logs`
(ClickBench
q07's shape) is answered at plan time, with no `LogsScanExec` in the plan and
zero data GETs, through DataFusion's stock `AggregateStatistics` rule rather
than through `MetadataOnlyAggregate`: `LogsScanExec::partition_statistics`
reports the column's `min_value`/`max_value` as `Precision::Exact`, and its
`null_count` too unless the per-segment sum overflows `u64`, so
`COUNT(<typed attribute column>)` takes the same path. A statement answered
this way records zero
`data_objects_touched`, since no segment is opened on either read route.

The figures come from the `SegmentRef` stamp
(`SegmentRef::declared_column_stats`, ADR-0873), an exact whole-object min/max
and NULL count per eligible typed attribute column, read off the commit record
(field 20), the compaction part (field 12), or the snapshot entry (field 15)
that resolution already reads. Because it rides those records, it covers the
live tail above the fold watermark and token-resolved segments, which no
fold-built sibling object can. The stamp is folded from the merged value SQL
returns: the record's own attribute when the record sets the key, otherwise
the resource or scope attribute of the same name.

The ADR-0850/0942/1413 `.cstat` entry does not answer here. The fold builds it
from the record-level cells only, so a row whose value comes from the resource
or scope reads NULL to it, and its extrema and NULL count can differ from what
SQL returns (a declared key set to 100 on the resource of some rows and 1 to 5
on the records of others has the entry claim `[1, 5]`). A segment covered by a
`.cstat` entry and no stamp is read, and where both exist the stamp answers
and the entry is not compared with it. This replaces the union of the two
carriers ADR-0873 decision 4 first specified; see that ADR's merged-value
read amendment. A declared `Str` column is declined
before any carrier is read, since it is projected as a dictionary-encoded
string with no scalar form on this path, and a `Bytes` column has no stamp,
so `MIN`/`MAX` over either is always answered by the scan.

**Which records carry a stamp.** The logs flush stamps each commit record
with the extrema it accumulated for the tenant's typed attribute columns
(`run_flush` in `ravel_ingest::log_shard`, stamps built by
`DeclaredStatAccum::build_stamps`). RLOG compaction re-stamps each part it
writes over the columns its input records already carry stamps for
(`finalize_part` in `ravel_maintain::rlog`). These records carry no stamp: a
flush for a tenant with no typed attribute columns, or whose stream
attributes could not be decoded; a compaction part whose inputs carry no
stamps, or where a stream's attribute blob does not decode; every part an
erasure rewrite writes, which stamps an empty list by design; and records
written before the stamp writer shipped. Those segments are read. The metrics
and span paths write no stamps, which does not affect this rule, since it
reads only logs segments.

Stamp eligibility is an allowlist, `I64` and `BOOL`
(`ravel_types::declared_stats`). `Str`/`Bytes` are excluded because a stamped
extremum is an unbounded byte string on the hot resolve path, and `F64`
(ADR-0101) is excluded pending a decided comparator, NaN rule, and `-0.0` rule
that provably agree with the scan-path aggregate's.

The column reports `Absent` -- the rule silently does not fire and the query
scans, ADR-0849's safety lemma -- whenever any of the following holds, on top
of the `stats_are_exact` gate above:

- a touched segment with no stamp for the column, whether or not a `.cstat`
  entry covers it, which is the permanent state of every pre-ADR-0873 record
  and of every metrics/spans segment;
- a stamp the reader refuses: a stamp of an ineligible type, a stamp whose
  type disagrees with the tenant's declaration, or a duplicated entry name
  (ADR-0873 clause 6 drops every occurrence, so a duplicate never reaches a
  reader as coverage).

The stamp's `null_count` passed the carrier read's row-count clauses, so it is
reported `Exact` beside the extrema and `COUNT(col)` is answered at plan time
as well.

One statistics shape is exact and still does not shortcut the query. A declared
column that reads NULL in every touched row has an exactly-NULL extremum, and
this scan reports it as `Precision::Exact(<typed null>)`, but DataFusion's
`FromColumnStatistics` implementations for `Min`/`Max` refuse an exact extremum
that is null, so `MIN`/`MAX` over such a column keeps its `LogsScanExec` and
scans to the same NULL. `COUNT(<typed attribute column>)` on that same column
is still a plan-time literal (`num_rows - null_count`, exactly 0).

### Defect metric for dropped statistics entries

A process-wide tally makes the defect classes visible, since a coverage
regression otherwise reads as a slow query. It counts OBSERVATIONS, which is
what its name and these paragraphs say, because the distinction decides how
the numbers may be read.

`ravel_commit::declared_stats::declared_stat_drops_observed(carrier)` counts
statistics entries a reader dropped, one per dropped entry, labelled by the
carrier that was read: `commit-record`, `compaction-part`, `snapshot-entry`, and
`cstat`. The first three are the stamp reads in `ravel-commit`; the `cstat`
label is reported by `ravel-sql`'s `.cstat` reader, which counts exactly three
refusals as defects (a duplicated column name, extrema presence that
contradicts the row accounting, and row accounting that does not reconcile
against the joined `SegmentRef::sample_count`) and treats a missing object,
segment, or column
entry as the ordinary uncovered state. Each READ of a defective carrier
increments the label again: there is no per-entry deduplication, because it
would need unbounded state keyed by (object, column) on a path walked once per
segment per query. So the magnitude scales with query rate and is not a count of
distinct defects. `ravel_catalog::read_snapshot_entry` still reads its entries
through `read_commit_record`, so snapshot-entry drops are observed under the
`commit-record` label until that call site moves to
`read_snapshot_entry_twin`.

A stamp and a `.cstat` entry for the same segment and column are not compared
as a defect check. The entry describes record-level cells and the stamp the
merged value, so they differ wherever a row takes its value from the resource
or scope, and no figure they carry tells that difference apart from a defect.

A statement whose `.cstat` load is skipped because the stamps answer it reads
no `.cstat` entry, so its stamp-covered segments add nothing to the `cstat`
label; with the load kept, a stamp-answered segment's entry is still read
once for the tally.

The per-query coverage figure is the carrier split above: each statement the
rule answers reports `segmentsAnsweredFromStamp` and
`segmentsAnsweredFromCstat` in `stats.pruning`. It is a segment count, not a
phase-accounted cost; the load's GETs are under the plan phase.

## Predicate-free full-window logs scan: request count

Every OTHER predicate-free, full-window logs statement (`SUM`, `AVG`,
`GROUP BY`, `ORDER BY ... LIMIT` over the whole table) still executes
`LogsScanExec`, but issues exactly one whole-object GET per relevant segment and
ZERO suffix probes. When the query carries no block-level
predicate and no pending erasure, its window fully contains every relevant
segment, and there are at least `target_partitions` of them, `LogsScanExec`
skips its plan phase entirely: no block can be pruned,
so it assigns whole segments (one owner per segment) and reads each
in a single `GetRange::Full`. A scan with no pushed fetch, no limit hint and
no confirmed TopK takes its segments from one shared queue, largest object
first, each partition taking the next when it finishes one; any other scan on
this path deals relevant segment `j` to partition `j % n` (ADR-0102, full
drain amendment). A confirmed TopK deals its visit order, and every other
such scan the snapshot order. A scan that a `LIMIT` can end early, one whose
pushed fetch or limit hint is below the summed catalog row counts of its
relevant segments and which has no confirmed TopK, opens one wave of small
objects ahead of that deal. With `k` the smaller of the partition count and
the GET permits, the `k` smallest relevant segments by `object_size`, ties by
snapshot index, are the wave when each is at most 4 MiB: the segment of size
rank `j` is the first unit of partition `j`. Each partition then takes its
share of the snapshot order without the wave's segments. If one of the `k` is
over 4 MiB there is no wave (ADR-5480, first wave amendment;
`a_limited_scan_opens_one_wave_of_its_smallest_objects`,
`the_wave_is_no_wider_than_the_get_permits`,
`a_scan_with_no_wave_is_dealt_in_snapshot_order`). A scan whose limit is at
least those rows has no wave
(`a_scan_no_limit_can_end_early_keeps_its_order`).
`stats.pruning.firstWaveSegments` reports the wave's width, 0 for none
(`sql_response_carries_the_width_of_the_first_wave`). A unit names its segment
by the snapshot index in every case
(`a_partition_opens_its_wave_segment_then_its_snapshot_share`). Assigning
whole segments removes both probe classes the plan-then-stripe
path pays above the block-range threshold (the plan-phase footer probe and the
per-open scan-side re-probe), which on the 8424-object ClickBench tenant
were a combined ~24,700 probes on top of the 8,424 whole-object reads for one
`SELECT`. When any of those conditions fails the unchanged plan-then-stripe path
runs (its plan phase probes each segment once), and the scan publishes a
`fast_path_rejected_*` counter naming the conjunct that sent it there; a footer
read there is carried to the per-partition subset opens so they skip re-probing
(ADR-0107 amendment 2026-08-26). Object size is not one of the conditions: a
segment at or below the block-range threshold is read whole by the whole-segment
entry and by the striped path alike, on the same `(0, object_size)` cache key,
so it joins the assignment rather than vetoing it (ADR-0102 amendment).

One more test sends a statement that meets every condition above to the
plan-then-stripe path (ADR-5173 decision 2). On the fast path a segment is
opened with no plan, so a `ts` TopK's bound can skip it only on its catalog
span; on the planned route the plan reads a planned segment's tail, and the
bound is then tested against each run of its row groups before any GET for
the run (the "Ordered block skip" section below).
The scan records `fast_path_rejected_topk_threshold` and runs the planned
route when all three of these hold:

1. the scan has a confirmed `ts` TopK and a read cache;
2. at least one relevant segment is one the plan phase plans
   (`LogSegmentFetcher::plans_segment`: its object is above
   `plan_whole_object_bound()`);
3. the scan's overlap depth is greater than `target_partitions`. The
   overlap depth is the largest number of relevant segments whose catalog
   spans, both ends included, hold one `ts` value in common. A segment
   outside the statement's `ts` window is not counted, and neither is one
   whose span is inverted.

The test runs after the four conditions above, so a statement one of them
sends to the planned route reports that condition's counter and not this
one. A TopK statement keeps the fast path, its visit order and its
segment-span skip when its overlap depth is at most `target_partitions`,
when no relevant segment is planned (under the `request-minimal` fetch
policy none is), and without a read cache. A scan with a confirmed `ts`
TopK and a read cache shows its depth as `overlap_depth=N`, after
`topk_threshold=ts ASC` or `topk_threshold=ts DESC`, in a `ravel-cli sql
explain` plan, on either route.

A statement moved this way gets the planned route's serve-if-fits verdict
(ADR-3326) in place of the fast path's. The fast path's verdict covers
every relevant segment. The planned route's covers the segments the plan
phase plans, and it is not to serve the decoded set when the scan holds a
relevant segment the plan leaves unplanned, as for any planned scan with
such a segment. For a statement moved this way the plan leaves every
relevant segment at or under `plan_whole_object_bound()` unplanned.

### The speculative budget of a limited scan

A logs scan that a `LIMIT` can end early opens a few objects first, not one
for each partition (ADR-5480 decisions 4 and 5, as its interface correction
states them; `crates/ravel-sql/src/logs_scan/speculative.rs`). Until the budget
is lifted, its partitions together hold at most 8 objects open (`--logs-speculative-open-requests`), of at
most 64 MiB by their catalog sizes (`--logs-speculative-open-bytes`). An object
larger than the byte figure is opened when the scan holds no other. At 0
requests there is no budget and every partition opens an object at the start.
The budget belongs to one execution of one scan: two limited scans of one
statement have one each, and a scan that is executed again starts a new one.

- **Which scans.** One that carries a pushed fetch or a limit hint below the
  summed catalog row counts of all its segments relevant to the query window. A larger
  limit needs every read. A full scan, an aggregate over one, and an
  `ORDER BY ts LIMIT` whose TopK is confirmed are not bound
  (`a_limit_at_or_above_the_scans_rows_is_not_bound`,
  `a_full_scan_an_aggregate_and_a_topk_issue_the_same_reads`).
- **Which opens.** A segment on the whole-segment fast path and a segment the
  plan phase left unplanned, with the read-ahead opens of the fast path. A
  segment takes one admission before its first open and keeps it, through any
  reopen, until it is read to its end, its partition reaches the fetch, or its
  stream fails or is dropped. A planned unit takes none.
- **The lift.** The budget is lifted once and wholly, in the poll that finds
  the first unit read to its end, a planned one included. With a pushed fetch
  that needs the rows all partitions have emitted to be fewer than the fetch.
  With a limit hint only, the scan cannot know how many of its rows the filter
  above keeps, so the budget is lifted without a check. Every waiting
  partition then starts, and no later open of the scan is bound
  (`low_yield_expands_and_matches_oracle`).
- **Which objects come first.** On the whole-segment fast path, one wave of
  the smallest. The scans the budget may bind are the ones that can open a
  first wave: they open one when each of their `k` smallest objects is at
  most 4 MiB, at 0 requests too
  (`a_limited_scan_opens_one_wave_of_its_smallest_objects`,
  `a_scan_with_no_wave_is_dealt_in_snapshot_order`). With the budget
  on, the objects admitted first are those of the partitions that ask first,
  which need not be the 8 smallest. Which rows a `LIMIT` without an
  `ORDER BY` returns depends on the wave. A scan that the wave does not fill
  has one object of at most 4 MiB ahead of the snapshot share in each of
  `k` partitions. At 0 requests that is one open more in each of those
  partitions before it reaches the object the snapshot order gave it first
  (`a_scan_whose_every_row_matches_opens_at_most_one_wave_more`). With a
  budget, a wave object read to its end before the limit fills lifts the
  budget as any unit does. A scan that the snapshot order ended inside its
  first 8 opens then opens the rest of the wave and goes on through each
  partition's snapshot share until an object fills the limit. On the test's
  fixture, where each partition's first snapshot object fills it, that is at
  most `n + k` objects, with `n` the partition count
  (`a_wave_object_that_leaves_the_fetch_unfilled_lifts_the_budget`). On
  other data it can be fewer, and it can be more when a partition's snapshot
  object ends with the limit unfilled. The object that fills the limit is
  then read while every other partition reads its own. So such a scan loses
  the time the budget saved it as well as the opens and the bytes, and can
  take as long as it does at 0 requests, or longer. At 0 requests, with GET
  permits not fewer than the partitions and no other scan holding them, a
  partition first waits for the reads of one object of at most 4 MiB. That is
  one GET when the object is read whole. A ranged read takes a footer probe
  and then its ranges, and an object with an `attrs_raw` page can be read
  again. With a budget, or with fewer permits free than partitions, its
  added time has no such bound. A
  scan with a limit hint whose wave object is read in ranges opens the next
  objects of that partition with it when they are read in ranges too, up to
  its prefetch share, as read-ahead does behind any ranged open. A scan on
  the planned route keeps that route's order.
- **Order of waits.** A partition takes its segment, then the admission, then its turn
  in the fetch-memory fan-out, so one that waits for an admission holds no
  turn and no reserved bytes. When a segment is refused fetch memory a second
  time, no sibling holds a turn and partitions are waiting for an admission,
  the refusal lifts the budget and the refused partition queues behind them
  (`a_unit_refused_twice_while_others_wait_lifts_the_budget`). The lift also
  restores a fan-out that an earlier refusal had narrowed
  (`a_narrowed_scan_reaches_full_width_after_the_lift`). After the lift, a
  segment refused a second time goes behind every partition the lift released
  that has not taken a turn yet, also when a sibling holds one, and the fan-out
  narrows to those partitions plus the siblings holding a turn. A released
  partition whose wait has passed 30 seconds (`NARROWED_ADMISSION_WAIT`) no
  longer counts
  (`a_refused_partition_leaves_room_for_holding_and_starting_siblings`,
  `a_refusal_does_not_wait_for_starting_partitions_past_their_deadline`).

The shared row count decides admissions and the lift only. Each partition
still stops at its own count, so the budget drops no row. A scan whose limit
its first segment does not fill reads that one segment before the waiting
partitions start.

### Which read shape each assigned segment takes

The conjuncts above decide the ASSIGNMENT: no plan phase, one owner per
segment. They say nothing about the read, because every one of them is about
which BLOCKS survive and none is about which COLUMNS the projection wants.
The two are independent: a block's pages sit one per column
chunk inside its row group, so a statement projecting one column of 105 can
read every block and still leave most of the object untouched.

So the read shape is a per-segment decision taken at open time, arbitrated by
`LogSegmentFetcher::ranged_projection_pays`:

- **Wide projection** (`SELECT *`, any reference to the merged `attrs` map, or
  enough columns on their own): one whole-object `GetRange::Full`, unchanged. The
  ranged path would fetch the same bytes and pay a probe and a section GET per
  object on top.
- **Narrow projection**: the probe-and-range entry
  (`scan_accounted_with_tenant`), which brings one coalesced range per surviving
  `(row group, projected column)` from the same `ColumnSelection` the decode
  uses (ADR-0699 decision 5).

The arbiter is the fetch layer's existing request-cost model, not a second
threshold. A saved request is worth `request_cost_bytes` saved bytes, a
latency-bandwidth product of the store and instance. Its value depends on the
resolved `--logs-fetch-policy` (the three values that get called the default
are told apart in [What a read costs](guides/cost-read-path.md#read-side-request-cost)).
Under `cost-based`, which is the server's unset policy against a remote store,
it is the store cost profile's rate, 6,300,000 bytes on the reference profile,
as the next paragraph describes. Under `byte-minimal` and `latency-first` it is
the fallback constant `DEFAULT_LOG_REQUEST_COST_BYTES`, 1,887,437 bytes, about
1.8 MiB. `request-minimal` saturates it, so every object is read whole. An
explicit `--logs-request-cost-bytes` replaces the derived or fallback value
under every policy, `request-minimal` included, where the routing threshold
still saturates. The ranged protocol adds `WHOLE_OBJECT_REQUEST_MULTIPLE` round
trips over one whole-object GET; so it pays exactly when it saves more than
their product. That product is the size crossover the fetch layer already
compares whole object sizes against, and this is the same comparison with the
projection moved into the saving: at a projected fraction of 0 the two are the
same test. Note that `--logs-block-range-threshold` pins BOTH the funnel's
routing threshold and that crossover, so under `byte-minimal` and
`latency-first` at its default of 512 KiB <!-- pin: server:--logs-block-range-threshold --> the effective break-even is 512 KiB of
saving, not the request-cost-derived 9.0 MiB (five times 1,887,437 bytes). The
server's unset `--logs-fetch-policy` is `cost-based`, except against a loopback
S3 endpoint, where it is `latency-first` (ADR-2677 decision 7).

Under `cost-based`, and only there, a finite rate derived from the store cost
profile (not one an explicit `--logs-request-cost-bytes` set) also resolves a
projection break-even (ADR-2414 decision A3, as its three-request-cost amendment
sets it): the larger of the routing threshold and three request costs
(`COST_BASED_RANGED_REQUESTS - 1`; a ranged read of a narrow projection was
measured at about four GETs per object, and it pays when the bytes it skips
exceed the cost of the three requests it adds over one whole-object GET),
carried as
`EngineConfig::logs_projection_break_even_bytes` and handed to the fetcher with
`LogSegmentFetcher::with_projection_break_even_bytes`. When it is set,
`ranged_projection_pays` weighs the saving against it and the ranged fetch's
size crossover reads it too, so an object the route sent ranged is not read
whole one layer down and an object at or below the break-even is read whole on
either entry. The reference profile's rate is its time term, 6,300,000 bytes,
so the break-even is 18,900,000 bytes: a one-column statement over 35 MB
objects reads ranged, a 3 MB object reads whole whatever its projection. The
other policies resolve no break-even and keep the routing threshold as it.

The projected fraction is estimated from column counts (the selection's width
over the object's column population), because the exact projected byte volume
is not known until PAGE_DIR is read. It only decides whether reading the
directory is worth it; the byte-exact call is still the 75% coverage crossover
one layer down, which falls back to a single whole-object GET when the projected
pages turn out to cover the object after all.

A count ratio misjudges a statement narrow by columns and wide by bytes, such
as one reading `body`: every object routes ranged, pays its probe and is then
read whole. So a full drain (no pushed fetch, no limit hint, no confirmed
TopK) whose fetcher has a projection break-even decides its route once, from
its own crossovers (ADR-2414's coverage-verdict amendment). Its sample is the
first ranged-routed segments partitions take from the shared queue, as many as
the statement has partitions. Each sample open reports its coverage
crossover's decision when it is made, before any data read; an open that ends
without one counts as ranged. When every sample open has reported or ended,
the route is decided for the rest of the statement: if more than half were
covered, every segment taken from then on is opened whole, with no probe;
otherwise each keeps the route the estimate gives it. A segment taken past the
sample before the decision opens ranged and does not wait. Without a
projection break-even (`byte-minimal`, `latency-first`, `request-minimal`, an
explicit `--logs-request-cost-bytes`) and on the static deal, every segment
keeps the estimate's route. A top-level `trace_id IS NOT NULL` overrides the
estimate but not the decision. Every object above `plan_whole_object_bound`
counts as routed ranged, so it can be in the sample, and opens ranged until the
drain decides for whole objects. From then on it is opened whole, with no
probe, and its blocks without a `trace_id` page are dropped before the decode,
from the PAGE_DIR in the bytes already read. A sample open that pruned blocks
weighs only the pages of the blocks it kept, and one that kept no block reports
no crossover and so counts as ranged. A scan that takes no such decision (no
projection break-even, or the static deal) opens every object above the bound
ranged under this conjunct.

`LogsScanExec` publishes
`fast_path_ranged_segments` and `fast_path_whole_object_segments` so
`ravel-cli sql explain --analyze` shows the split without counting store
requests. That command, built with the ravel-cli feature `sql-explain`, is
the only way to see a plan's per-operator metrics: the SQL endpoint and
Flight SQL refuse every `EXPLAIN` statement.

### The ranged fast path's per-partition pipeline

A partition drains its owned segments in owned order. Opened one at a time, a
partition's ranged reads cost its round trips times the request latency, not
its bytes over its throughput: a ranged open is a probe, a directory read and
its column ranges in sequence. So while the segment a partition is opening or
draining was opened ranged, the partition issues the ranged opens of its next
owned segments ahead of their turn (ADR-2414 decision A2), each time after the
current open has been polled, so the current open makes its first reservation
first (a ranged open reserves in stages, and its later stages can still follow
a prefetch's) and the next segments' round trips still overlap it, up to

```text
share = max(2, store_get_concurrency / partitions)
```

opens held at once, counting the current segment, where `partitions` is the
count the statement planned at. A pushed `fetch` turns the pipeline off
(share 1), since the partition may stop before the segments it would have
prefetched.

A full drain that samples its route (above) issues none of these opens until
the route is decided. A partition that would have issued one registers its
waker, the decision wakes every registered partition, and the next poll issues
them, whether the partition's current ranged open is still pending or its
segment is already draining
(`the_decision_wakes_a_partition_to_claim_read_ahead`). After a decision for
whole-object opens none are issued, since only a ranged open is ever
prefetched.

The prefetched opens are the same opens the sequential walk builds, polled by
the partition stream until they resolve and consumed in owned order, so the
rows, the per-segment counters (`segments_opened`, the route split, the
opens-by-shape and data-objects-touched accounting, the per-segment timeline
points) and the per-query request and byte accounting are those of the
sequential walk whenever the fetch memory budget refuses no open (below). A
resolved open, error included, waits for its segment's
turn, so an error is reported for its own segment after the segments before
it have been emitted.

Each prefetched open holds the fetched column-chunk bytes of its segment,
reserved against the fetcher's memory budget like any open's, so a partition
holds at most `share` times one segment's projected bytes for opened
segments, and a statement at most its partition count times that. The budget
is one process-wide budget shared by every partition of every statement, so it
can refuse an open the sequential walk would not have held at the same time.
A statement keeps every partition's unconsumed prefetches in one pool, a slot
per partition. When the budget refuses a partition's current open (a first
open, a consumed prefetch, or the `attrs_raw` reopen), the partition turns the
statement's pipeline off, drops every partition's unconsumed prefetches, whose
segments return to the front of their owners' work in owned order and open
again at their turns, and retries the refused open once, at once. It waits for
no other partition to be polled: dropping a prefetch releases its bytes.
The retry then meets one current open per partition, the sequential walk's own
peak, and that peak can itself exceed the budget. A refused retry narrows the
statement's fan-out when sibling partitions still hold current opens: at most
as many partitions as held one at that moment then hold a current open at a
time, until the lift of a speculative budget ends the limit, and the refused
partition waits at the front of a queue for the next turn, which comes when a
sibling finishes its segment, then issues the open again. A sibling that
finishes a segment while a partition waits queues behind it rather than opening
its next segment first. Only the order and concurrency of the opens change; the
rows are the unlimited run's
(`an_open_refused_by_its_own_fan_out_waits_for_a_turn`). The wait is bounded
at 30 seconds (`NARROWED_ADMISSION_WAIT`), since a turn needs the sibling's
consumer to keep polling it: a refused partition still waiting then returns
its refusal (`a_narrowed_wait_is_bounded`), and a sibling still waiting opens
anyway. A waiting partition whose own wait has passed the bound keeps its place
in the queue but no longer holds up the partitions behind it, so a sibling
whose consumer keeps polling pays the bound once, not at each of its segments
(`a_stale_narrowed_head_delays_a_sibling_once`).
A refused retry that finds no sibling holding a current open is issued once
more at once if a sibling finished a segment since the retry was issued.
Failing that, under a speculative budget it releases the partitions waiting for
an admission. A refused partition goes behind released partitions that have yet
to take a turn, not to the front ("The speculative budget of a limited scan").
With none of these, the query fails with the typed fetch memory error
(`a_budget_below_one_open_still_returns_the_typed_refusal`). So within one
statement a current open is reported refused only when the budget refused it
while no other partition of the statement held a current open or a prefetch and
none was waiting for an admission or, within the bound, for its first turn after
the lift, or when its own turn did not come within the bound. One case is not
covered: a sibling that held the bytes, was refused too and stopped holding
before this refusal was handled is not seen as having released them. Across
statements the budget
stays fail-fast: another statement's opens can hold the bytes, and that
refusal is typed and reported like any contended reservation
(`another_statements_prefetches_fail_an_open_fast_and_typed`). The scan counts
each retry in `prefetch_memory_reopens`, each dropped prefetch in
`prefetch_revocations`, and each narrowing in `fan_out_narrowings`, and
`SqlStats::scan_timing` sums each of the three over partitions. The rows,
`segments_opened`, the route split and the
data objects touched are those of the sequential walk
(`a_refused_open_drops_every_partitions_prefetches_and_retries_once`,
`released_prefetches_go_back_to_work_in_owned_order`); the request, byte and
decode figures also carry whatever the dropped opens had already read, and a
dropped segment's open start is marked twice on the timeline. Three opens are
never prefetched: a whole-object fast-path open, which stops the pipeline at
its turn because an in-flight whole-object open holds a full object per slot;
every open on the striped route; and the `attrs_raw` fallback reopen, which
leaves the prefetches behind it in flight and consumes them after the reopened
scan ends. A refused `attrs_raw` reopen drops the prefetches behind it like any
refused open and retries on the row path with the same skip
(`a_refused_attrs_raw_reopen_drops_the_prefetches_behind_it`).

## The striped route: directories once per segment, row groups whole

The plan-then-stripe route opens a segment once per unit of work a partition
takes from it. It runs for every logs statement the whole-segment fast path
declines, and that fast path refuses on a pending erasure, on any block-level
predicate, on a segment the window only partly contains, and on fewer relevant
segments than partitions (`FastPathRejection`). So the plan route, the row-group
units and the unit-scoped ranged plans below apply to every predicated statement,
and to every partially-windowed one, not only to statements whose partition
count exceeds the segment count; the whole-segment fast path itself is
unchanged. ADR-2414 decision A1 makes the directory decode independent of how
many partitions open the same segment, and gives each row group to one
partition:

- **Directories decode once per (query, segment).** `plan_segment` decodes
  STREAM_DIR, FIELD_DIR, SKIP_IDX and PAGE_DIR for each relevant segment
  (`SegmentDirectories`) and carries them to every per-unit subset open
  that follows. On the two footer-carrying branches (the predicate-free fast
  branch and the skip-decidable branch, which a `Contains`-only content
  list on an object above the bound also takes) it also carries the
  footer; the
  whole-object fallback branch carries no footer and carries the directories its
  own open decoded. The subset open builds its reader from the carried
  directories (`RlogReader::from_decoded`), resolves stream-attribute filters and
  the read gate's job size from them, and its ranged fetch neither decodes any of
  the four sections nor requests the two front ones (STREAM_DIR and FIELD_DIR).
  The four sections are shared by `Arc` between the plan, each reader and each
  block scan, never copied per open.
  The plan phase charges the decode to `decompressed_bytes` once, where it
  happens; a reader built from carried directories does not seed its scans with
  it again. On the footer-carrying branches, which a predicate-free statement
  takes when its window fully contains the segment, the plan phase's
  `decompressed_bytes` is the four sections' `uncomp_len` and the scan phase's
  is the projected block pages alone, on the ranged route and on the route that
  reads whole objects
  (`striped_projection_decompresses_once_per_segment`,
  `whole_object_route_decompresses_once_per_segment`). The writer places
  STREAM_DIR and FIELD_DIR right after PAGE_DIR, ahead of the footer, so the
  suffix probe that covers SKIP_IDX and PAGE_DIR covers the directory pair too,
  and the plan-phase wire bytes of the predicate-free fast branch are the probe
  alone (`fast_path_reads_only_the_probe`), with the scan phase requesting none
  of the four sections. Only an object written before the ADR-0699 amendment of
  2026-10-24 holds the pair at its front, outside every probe; there the plan
  phase reads the pair itself in one extra GET.
- **The carried directories are reserved.** A segment with at least one
  surviving block keeps its directories resident and reserves their decoded
  length (`SegmentDirectories::decoded_bytes`, the four sections' `uncomp_len`)
  against the fetch memory budget a carried whole object is reserved against; a
  refusal fails the statement with the same typed error. A relevant segment
  with no surviving block keeps nothing and reserves nothing
  (`carried_directories_reserve_decoded_bytes_for_segments_with_survivors`).
  The plan phase counts the units each segment publishes, and every unit
  carries a handle its owner drops when it finishes the unit (its scan is
  exhausted, its open finds nothing to read, or the stream fails); the
  directories and their reservation are released when the last unit's handle
  drops, not when the statement ends. An `attrs_raw` reopen of a unit uses
  that unit's handle
  (`carried_directories_are_released_when_every_owner_finishes_the_segment`).
  A whole object the plan phase read and kept is carried to every unit of its
  segment and released the same way, when the last unit's handle drops
  (`carried_whole_objects_are_released_when_every_owner_finishes_the_segment`).
  The plan phase decodes and reserves every such segment's directories before
  any partition drains one, so the peak reservation still covers every segment
  with a surviving block; release only shortens how long each is held.
- **An open must reproduce the plan's survivor list.** A unit's blocks are a
  subset of the survivor list the plan phase produced, and a row-ref position is
  taken from that list. The open prunes again over the same immutable object; if
  its survivor list differs from the plan's, the open fails with a typed
  `Corrupted` error naming a survivor mismatch instead of reading the
  intersection (`an_open_that_prunes_differently_from_the_plan_fails_closed`),
  and a unit naming a block that is not among the survivors fails the same way
  (`a_raw_subset_refuses_on_survivor_mismatch`).
- **Row-group runs are units, taken whole.** With a read cache wired and
  `n > 1` partitions, `PlanCounts::units` cuts a segment's `G` surviving row
  groups into runs of `ceil(G / n)` (`run_len`) and makes every run one unit,
  where a row group is the PAGE_DIR group (`group_target_blocks` consecutive
  blocks, the unit the format stores column-major) and a pruned block stays
  with its group. A segment therefore yields at most `min(G, n)` units and is
  opened at most `min(G, n)` times, not once per row group
  (`runs_open_each_segment_at_most_min_groups_partitions_times`). Every
  partition waits for the whole plan pass, then the units are published once
  into one shared `UnitQueue`, and each partition takes the next unit
  whenever it finishes its current one, so every surviving row group is read
  by exactly one partition
  (`every_surviving_row_group_is_consumed_exactly_once_by_one_partition`).
  Behind a confirmed `ORDER BY ts LIMIT k` or `ORDER BY ts DESC LIMIT k`
  (`LogsScanExec::active_topk().is_some()`) with a read cache, at any
  partition count including one, the units and their order are the global
  deal's, unchanged from the per-partition deal: ascending, `global_order`
  sorts every segment's groups by `(group_key, segment index, group
  position)`, where `group_key` is a group's least stored minimum `ts`
  (`i64::MIN` for a group with no bound) and an unplanned segment is one unit
  keyed by its own minimum; descending, it sorts them by
  descending `group_max_key`, a group's greatest stored maximum `ts`
  (`i64::MAX` for a group with no bound), then ascending segment index and
  group position, and an unplanned segment is keyed by its own maximum;
  `global_runs` deals unit `i` to partition `i % n`, merges a
  partition's consecutive groups of one segment in ascending position into
  one run whose groups are read in block order, and publishes each run at
  the position of its first group. Under a descending TopK it merges
  nothing: every surviving row group is its own unit, published newest
  first. A run is read in ascending block order, so a merged run of a
  time-ordered segment would drain its oldest row group first and the
  heap's floor would stay below that segment's newer groups; one unit per
  group lets the floor rise inside the newest segment, at the deliberate
  cost of one segment open per surviving row group. No
  `ceil(G / n)` cut applies, and a segment is opened once per dealt run
  (`topk_units_match_main_global_deal_with_dealt_run_merge`,
  `descending_topk_units_publish_every_row_group_alone`). The queue hands
  units out in that order, so the earliest-`ts` groups (the latest, under a
  descending TopK) are taken first whichever partition asks and the TopK's threshold skip can cut off the rest
  (`topk_units_are_published_in_global_deal_order`). Otherwise the queue
  holds segments in visit order, or with a read cache and no pushed fetch
  in reverse visit order on alternate executions (see "A repeated scan
  alternates its publication direction" below), each segment's runs in
  group order (`striped_units_follow_visit_order_with_groups_in_sequence`).
  Either way every block of a group is on one partition
  (`a_row_group_stays_with_one_owner`), so the partition that takes a group
  decodes each of its dictionary pages once, as the reader's dictionary cache
  does for any scan over a whole group, where partitions splitting the group
  would each decode them. How many units a partition takes depends on how
  soon it finishes the ones it has, not on a fixed share, and a partition that
  finds the queue empty runs an empty stream. Without a read cache, or with
  one partition and no TopK (`LogsScanExec::striped`), each segment is one
  unit; with one partition under the TopK the global deal above applies
  (`topk_with_one_partition_follows_the_global_deal`), which publishes a
  segment whose groups no other segment's interleave as one unit
  (`topk_one_partition_time_disjoint_segments_open_once`).
- **A repeated scan alternates its publication direction** (ADR-0102's
  repeated-scan amendment). `SqlExecutor` owns one `ScanExecutions` record, a count
  per scan keyed by the tenant, the projection and the pushed predicates,
  but not the time bounds or the resolved segment set, so a scan keeps its
  count when its window moves or its tenant publishes another object
  between executions. Two statements with the same tenant, projection and
  predicates over different windows share one count, which moves only the
  direction each publishes in. It holds at most 4,096 scans, drops the least recently
  counted first, and is charged to no cache. With a read cache wired, no
  confirmed TopK and no pushed fetch limit, an execution's first
  publication takes and increments its scan's count, and an odd count
  publishes the segments in reverse visit order (`publication_order`), each
  segment's units still contiguous and in group order. A scan over more
  objects than the read cache holds then reads first, on each execution,
  the objects the previous one read last, while the cache still holds them.
  A re-executed round of the same plan node takes the direction its
  execution already took and is not counted again
  (`a_repeated_cached_scan_alternates_its_publication_direction`), and a
  scan under another pushed filter has its own count
  (`a_scan_under_another_pushed_filter_has_its_own_count`). Without a read
  cache, under a confirmed TopK, or under a pushed fetch, nothing is counted
  and the order is as above
  (`uncached_topk_and_fetch_publications_are_identical_across_executions`;
  through `SqlExecutor`,
  `a_pushed_fetch_and_a_confirmed_topk_do_not_alternate`).
  The predicate-free whole-segment fast path publishes no alternating
  units: it keeps its `j % n` deal under a fetch, a limit hint or a
  confirmed TopK (in the TopK's visit order under a confirmed TopK, in
  snapshot order otherwise, with one wave of small objects ahead of it when a
  limit can end the scan early), and a full drain takes its segments from a
  largest-first
  queue that is never reversed and counts nothing. Rows without an `ORDER BY` can come back in a different
  order from one execution to the next, and so can the rows of a statement
  whose answer depends on which rows the scan yields first, each set a
  valid answer: a `LIMIT` the scan does not take as a pushed fetch (one
  above a filter that stays a `FilterExec`, such as `body LIKE '%x%'`, or
  above a `SELECT DISTINCT`), an `ORDER BY` on a key other than `ts`, or on
  `ts DESC`, whose `LIMIT` cuts through tied rows, and `first_value`,
  `last_value` or `ARRAY_AGG` without an `ORDER BY`. These now differ on
  alternate executions even at one partition, where they used to repeat;
  with more than one partition they already varied with timing. On the
  planned route with a read cache, only a pushed fetch and a confirmed TopK
  keep the scan's order. Two identical scans in one statement (a self-join,
  a `UNION` of the same scan) share one count, so which of them reverses on
  a given execution depends on timing. Eight objects read four times through a read cache that holds
  four and a half of them are served 0, 2,792, 2,094 and 2,094 bytes from
  it, against 0 on every run with one fixed order
  (`a_repeated_scan_larger_than_the_cache_is_served_from_it_on_warm_runs`).
  With one new object published into the window before each of seven more
  executions, the eight still alternate and are served 0, 2,094, 2,094 and
  then 2,767 bytes on each of the last five, where a key holding the
  segment set served 0 on every run
  (`a_scan_over_a_growing_segment_set_keeps_alternating`).
- **The ranged plan covers the unit's own blocks.** A subset open
  intersects the ts and numeric candidate blocks with the blocks its unit
  holds before the projected page extents and the coverage crossover are
  computed, so a partition fetches the pages of the row groups it took only
  (`owned_block_plan_tests`). The coverage crossover therefore weighs the
  unit's own footprint. A unit holding every row group with a surviving block
  of an object, as a one-partition scan's segment unit does, keeps the
  whole-object crossover, also when a row group whose blocks were all pruned
  belongs to nobody
  (`a_wholly_pruned_row_group_leaves_a_sole_reader_a_full_share`,
  `a_partial_share_crossover_moves_its_own_span`). A unit sharing the object
  never reads it whole: it weighs its runs against its own span, from its first
  wanted page to its last, and on crossing joins every gap between its runs
  that holds no fence (below) into one range, so a unit whose span holds no
  other unit's page reads exactly that span in one GET
  (`a_partial_share_crossover_reads_its_own_span_not_the_object`,
  `a_partial_share_crossover_collapses_its_runs_into_one_range`,
  `a_partial_share_crossover_moves_its_own_span`).
- **A unit's runs never cross another unit's row group.** The pages that row
  groups held by other units have in the projected columns are
  fences: neither the coalescing of holes under the coalesce gap nor the bridging
  that holds an L0 object to `MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT` runs, nor a
  partial share's coverage crossover, joins two runs across one
  (`a_partial_share_crossover_does_not_read_through_a_fence`). Units
  therefore fetch disjoint spans of an object, and
  the block bytes they move for one object sum to at most the object's BLOCKS
  section (`partitions_dealt_interleaved_groups_fetch_disjoint_spans`,
  `two_partitions_move_each_runs_span_once`; the fence rule itself is
  `a_fence_stops_coalescing_and_bridging`). Holes inside a unit's own
  groups are still bridged.
  What this costs in requests: a unit's open issues one GET per run of its
  groups' projected chunks. With the default coalesce gap and projected chunks
  within the gap of each other that is at most one GET per group, so a
  partition taking units that hold `g` row groups between them issues at most
  `g` of them, fewer where consecutive groups of one unit coalesce. An L0
  object's runs are
  capped at `MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT` per open, and an open issues
  more than that only when a fence forbids a bridge the cap would otherwise
  have made; an L1 segment's runs are not capped. Units do not issue
  identical range sets for the read cache to merge, so an object's chunk
  requests are the sum over its units of their own runs, and the section reads
  the plan did not carry (the BLOOM section, in the fixtures above) come on
  top.
- A row-ref names a block by its position in the segment's surviving-block
  list, not by its whole-object index; the scan resolves the position through
  that list, so late materialization reopens the block the scan decoded. The
  whole-segment fast path has no plan-phase list: it stamps the decoded block's
  whole-object index only when that index equals the block's position in the
  scan's own drain, which holds while the open has pruned no earlier block.
  When the skip index prunes a block the catalog's bounds said was inside the
  window, the first block after it to be stamped fails the statement with a
  typed `Corrupted` survivor-mismatch error rather than stamping a row-ref that
  would resolve to another block
  (`a_fast_path_open_that_prunes_a_block_refuses_to_stamp_a_row_ref`).

## Selective (predicated) logs scan: request count

A statement with a block-level predicate (a declared-column or `attrs`
numeric comparison, the ClickBench q20 and q37-q43 shapes; a text
`has_word`; a stream filter) is not block-predicate-free, so it takes the
plan-then-stripe path, never the whole-segment fast path above. A pushed
`LIKE '%literal%'` contains arm is not a block predicate for this choice: no
index covers it, so it excludes no block, and a content list holding only
such arms keeps the whole-segment fast path, whose open carries the arm and
evaluates it per row (`route_predicate_free`,
`crates/ravel-sql/tests/logs_contains_route.rs`). Without the
numeric prune arms below, that path read every relevant object WHOLE twice
over: the plan phase opened
each segment to count survivors, and the scan's `fetch_object_with_footer`
resolved candidate blocks by `SkipIndex::candidate_blocks(ts, ts, None, &[])`
with no numeric arms, so every block was a ts candidate, the coverage crossover
(`candidate_bytes / BLOCKS-section bytes >= 0.75`) fired, and the read
collapsed to one whole-object GET. The predicate pruned blocks only at decode,
shrinking `blocks_scanned` but not the bytes moved. On the 8,424-object
ClickBench tenant q37 moved 19,690 GETs and 11.7 GB to decode 144 of
17,731 blocks, and q20 moved 29,614 GETs and 17.9 GB, more than the 11.1 GB
of objects on disk, because a cold cache re-read each surviving segment once
per owning partition.

The prune-only `NumRange` arms drive candidate selection. Each arm
is resolved against the object's own FIELD_DIR
(`FieldDir::numeric_range_arms`) to its column id, then applied to
`candidate_blocks` in two places:

- **Fetch side.** `fetch_object_with_footer` prunes the candidate set to the
  surviving blocks before it weighs the coverage crossover, so a selective
  query reads only those blocks (and the crossover fires only when the
  survivors genuinely cover >= 75% of the BLOCKS section; the threshold is
  unchanged). On a version-4 object the unit is the surviving blocks' pages in
  the projected columns' chunks rather than whole blocks; see "Requests per
  object on a version-4 object" below. This is byte-identical to the unpruned
  read: the skip index's
  per-block bounds are conservative (ADR-0013), so a block dropped at fetch is
  one the decode-side prune would drop anyway, and the reader still runs the
  full skip/POSTINGS/bloom prune over the fetched buffer.
- **Plan side.** `plan_segment` counts survivors from the skip index alone and
  fetches no block. Its `fetch_plan_directories` read takes the footer from the
  suffix probe, brings whichever of SKIP_IDX, PAGE_DIR, STREAM_DIR and FIELD_DIR
  the probe missed as coalesced range GETs, and decodes all four sections once;
  the plan phase charges what decompressing them produced to
  `decompressed_bytes`. FIELD_DIR resolves the NumRange arms, SKIP_IDX yields
  the candidate blocks, and the footer and the decoded directories are carried
  forward, so each per-partition subset open skips its own probe and decodes no
  directory (ADR-2414 decision A1). This is sound because for a query the skip
  index can decide (ts bounds and NumRange arms only) the reader's full prune
  reduces to its skip step, so the count equals the survivor list the scan
  stripes. It takes at least one NumRange arm to qualify: a query with no prune
  arm is skip-decidable too, but its plan read already fetches only the
  ts-candidate blocks and warms exactly the extents the subset opens stripe, so
  planning it this way would trade one shared read for N per-partition ones over
  the same bytes. The `fetch_plan_directories` read is wrapped in its own
  `page_fetch` span, recording the probe and section GET count and
  `BlockRangeStats::block_bytes_fetched` on it, the same way `plan_segment_fast`
  and `plan_segment_block_stats` do, so no plan-phase GET on the query path is
  invisible to a trace over the statement that took it.

A statement whose content arms are all `has_word` arms and whose other arms
the tail sections decide is planned from the object's tail above
`plan_whole_object_bound` (ADR-5009 decision 1, its 2026-12-13 tail-plan
amendment and its 2026-12-14 amendment; `LogQuery::plan_from_tail_sections`).
The content list holds `has_word` arms on `body` or `severity_text`, And-ed,
a phrase included, an `OR` of them on one column counting as one arm, and so
any other `AND`/`OR`/`NOT` tree of them on one column, and no other content
arm; it may be empty. Beside them the statement may hold, and with an empty
content list must hold at least one of:

- prune arms the skip index or POSTINGS decides: an I64/F64/Bool range
  (`NumRange`), a not-equal (`NumNotEq`), and an attribute equality
  (`attrs['k']='v'`, or `=` on a declared Str/Bytes column, both an `Equals`
  on an attribute);
- the arm PAGE_DIR decides, `trace_id IS NOT NULL` (`TraceIdPresent`);
- a stream-attribute filter (`LogQuery.stream_attrs`, which SQL does not
  build: a resource attribute equality in SQL is the attribute equality
  above);
- KEY_IDX equality or `IN` arms.

So SearchBench Q73's shape, an equality on a declared Str column and a `ts`
window with or without `ORDER BY ts DESC LIMIT k`, plans from the tail, and
so does a statement whose only block arm is a numeric range. A statement with
no such arm and no `has_word` arm (a `ts` window alone, with or without
pending erasure) is not accepted and keeps the route it took before.

`plan_segment_keyed` reads the suffix probe, then whichever of SKIP_IDX,
PAGE_DIR, STREAM_DIR and FIELD_DIR the probe missed, plus BLOOM when a content
arm is a `has_word` arm and POSTINGS when a prune arm is an attribute equality
(`FilterSections::for_query`, the sections `RlogReader::scan_blocks` reads for
the statement), and no BLOCKS byte. A tail section the
probe holds only part of is read whole again. The survivors are the reader's
own prune (`RlogReader::scan_blocks`: the skip step with the numeric arms,
then POSTINGS, then the per-block BLOOM check) over
those sections; with no content, stream or POSTINGS arm that prune is its
skip step, `candidate_blocks` over the ts window and the numeric arms. An
attribute equality on a field POSTINGS holds no entry for (an unindexed
field, or one dropped past `postings_max_distinct`) prunes nothing there, so
the survivors are the blocks the other arms keep and the scan evaluates the
equality per row. The footer and the four decoded directories are carried to
every subset open of the segment. The tail bytes the plan read (the probe's
extents, and each placed BLOOM or POSTINGS section the probe did not hold:
`ravel_query::PlanSections`) are carried too for the first `plan_concurrency` segments with a surviving
block to complete their plan (the cap and the budget rules are below, with
the whole-object carry's). A subset open places a carried tail before it reads
anything: the scan issues no suffix probe, no directory read, no footer or
trailer read and no BLOOM read for the segment, only the survivors' projected
pages. A segment that carries its footer and directories alone reads the
footer and trailer (the bytes after the last section) and the filter
sections the statement reads (BLOOM for a `has_word` arm, POSTINGS for an
attribute equality) in its scan, one GET each without a read cache, and no
directory. This holds for every
object the route plans: the plan's directory decode
(`RlogReader::decode_directories`) refuses an object without PAGE_DIR as
corrupt, so a carried footer never reaches the pre-version-4 branch of the
scan's ranged read, which locates blocks through SKIP_IDX and would place it
(and STREAM_DIR and FIELD_DIR) again. Such a segment is not counted in
`plan_full_reads`, and a segment the bloom prune empties is not opened by the
scan or counted in `data_objects_touched`. A segment at or under the bound, a
segment whose catalog span is unordered, and every other predicate shape, is
planned as before. `crates/ravel-sql/tests/logs_has_word_plan_bytes.rs` pins
the plan and scan reads; its
`mixed_has_word_plans_with_zero_whole_object_reads` runs a `has_word` arm
beside a numeric range, a not-equal, a declared-column equality and an
`attrs['service.name']` equality through the SQL logs scan and pins zero
whole-object plan reads, the plan bytes, and the same rows and blocks scanned
as the whole-object route. `q73_shape_plans_from_the_tail_sections` and
`a_numeric_range_alone_plans_from_the_tail_sections` pin the same for
statements with no content arm, with the `stats.phases` `plan` entry's
`wholeObjectGetRequests` 0 and its tail-section, whole-object and bridged
bytes exact, and `an_attribute_equality_without_postings_answers_exactly`
pins the widened survivors of an equality POSTINGS does not hold.

Every other predicate the skip index cannot decide still reads the whole
object in the plan phase above the bound and is counted in the
`plan_full_reads` metric, so a report can see which statements still pay it:
a `LIKE` (`Contains`) arm beside a `has_word` arm or an attribute equality,
whose match needs the decoded BLOCKS cells
(`non_has_word_statements_keep_their_route`); and a `ts` window alone on an
object it overlaps in part, whose plan read fetches that object's ts-candidate
blocks (the cost choice described above; `a_ts_window_alone_keeps_its_route`). A
`LogQuery` built directly with a lone `has_word` on an attribute
(`FieldSel::Attr`) does too. SQL never builds one: `has_word` over any column
but `body` or `severity_text` pushes no arm and stays a residual filter above
the scan, and so does an `OR` that mixes columns or holds an arm that is not
`has_word`, so such a statement has no block predicate at all and takes the
predicate-free route (`disjunctions_not_rewritten_keep_their_route`). An `OR`
whose every arm is `has_word` on the same one of `body` or `severity_text` is
pushed as one `AnyHasWord` arm (ADR-5009 decision 3), which counts as a
`has_word` arm for the planning above: a block survives its BLOOM check when
every token of some word passes (`or_of_has_word_prunes_blocks_and_matches_udf`).
Any other tree of `AND`, `OR` and `NOT` whose every leaf is `has_word` on the
same one of `body` or `severity_text` (an `OR` holding an `AND` or a `NOT`, as
searchbench Q09's `OR` of `AND`s, or a `NOT` conjunct, as Q28's and Q29's) is
pushed as one `HasWordTree` arm (ADR-5086 decision 3), reported `Exact`, and
counts as a `has_word` arm for the planning above
(`q09_shape_is_pushed_exact_and_plans_from_the_tail`). A tree that mixes
columns or holds any other leaf is not rewritten.
A body regex or `LIKE` arm (`BodyMatch`, ADR-5086 decision 4) prunes no block
and reads no filter section, so the logs scan leaves it out of the query it
hands the plan pass (`plan_pass_query` in `logs_scan/plan.rs`) and keeps it in
the query each segment's open evaluates: a statement plans as it would without
the arm (`a_body_match_keeps_the_plan_route`), and the route choice reads a
content list of only `BodyMatch` and `Contains` arms as empty.
A `has_word` arm beside a
KEY_IDX equality takes the keyed route below (`plan_segment_keyed`): the plan
probes KEY_IDX, drops the segment when a key is absent, and when the probe
names a present block set on an object above `plan_whole_object_bound` it
plans from the directories and BLOOM restricted to that set, reading no BLOCKS
byte and carrying no tail bytes. A probe that prunes nothing (no KEY_IDX
section, or every arm declined) plans from the tail sections unrestricted, as
the statement would without its key arm, and carries its tail bytes
(`has_word_with_stream_or_key_arm_plans_from_the_tail` in
`crates/ravel-query/tests/log_footer_carry.rs`). The same arms beside a
`Contains` arm still fall back to the whole-object plan read when the probe
prunes nothing.

A content list of only `Contains` arms (`col LIKE '%lit%'` on a declared Str
column) no longer takes that fallback above the bound (ADR-4203 decision 1).
`plan_segment` plans it on the skip-decidable branch when all of these hold
(`LogQuery::plan_contains_only_decidable` plus the branch's own guard): the
content list is non-empty and every arm is `Contains`, there is no
stream-attribute arm, every prune arm is `NumRange`, `NumNotEq` or
`TraceIdPresent` (the prune list may be empty), the segment's catalog span is well formed and overlaps the
query window, and the object is above `plan_whole_object_bound`. No index
covers a `Contains` arm, so the reader drops no block for it: the survivors are
`candidate_blocks` over the ts window and the numeric prune arms, less the
blocks with no `trace_id` page under a `TraceIdPresent` arm, the plan reads the footer and the four directories and no BLOCKS byte, the footer and
directories are carried to the subset opens, and the segment is not counted in
`plan_full_reads`. The scan evaluates the arm per row. A content list that
mixes `Contains` with any other arm keeps the fallback, and for an object at
or under the bound `plan_segment` still issues one whole-object GET and
returns those bytes as a `CarriedWholeObject`.
`crates/ravel-query/tests/log_contains_plan_differential.rs` checks the
survivor list against the reader's own prune on objects with BLOOM over every
string column and with bloom scope `Text`, and
`crates/ravel-sql/tests/logs_contains_plan_bytes.rs` pins the plan-phase reads
of a `LIKE` scan with more partitions than segments.

A segment at or under `LogSegmentFetcher::plan_whole_object_bound`, the larger
of the block-range threshold and the projection break-even (set under
`cost-based` only, below), can skip the plan (ADR-2677 decision 2). The fetch
reads such an object whole in one GET regardless, so planning it costs a second
read rather than saving one when the scan's carry does not hold it. The scan
decides once, over its whole segment list, before any partition starts: when it
holds at least as many such segments relevant to the query window as it has
target partitions, none of them is planned. One such segment is enough when the
scan carries a pushed fetch or a limit hint below the summed row counts those
segments have in the catalog (ADR-2677, limited-scan amendment;
`limited_scan_reads_no_whole_object_in_plan` in
`crates/ravel-sql/tests/logs_limit_route.rs`): the scan may end before it reads
them all. The plan pass issues no read for
them and they are not counted in `plan_full_reads`, `PlanCounts::units`
publishes each as one unit, the one partition that takes it opens it with one whole-object GET
(or a probe and ranges, under the wanted-bytes rule below, off by default)
and prunes blocks from the directory it already holds
(`RlogReader::scan_pruned`), taking the survivor list for row refs from that
open. `LogsScanExec` publishes `segments_unplanned` with the count, which
`/api/v1/sql` renders as `stats.pruning.unplannedSegmentsOpened`. The TopK
threshold skip applies to such a segment before the open, so a skipped one is
not read. With a read cache wired, these segments are not striped across
partitions. So a small `LIMIT` with a rare predicate, over fewer such segments
than partitions, reads every one of them and decodes each on one partition
(`a_rare_predicate_under_a_limit_opens_each_segment_once_unplanned`). Under such
a limit the partitions open a few of them first and the rest once one has been
read to its end without filling the limit ("The speculative budget of a limited
scan", above). When the
scan holds fewer such segments than target partitions and no such limit,
every segment keeps the planned route described above, unless the scan is on
the threshold route of ADR-5173 (the next paragraph): an unplanned segment
has one owner, so routing them unplanned would leave partitions idle that the
planned route stripes blocks over when a read cache is wired. The plan carry
budget below is then at least the number of such segments, so in a scan made
only of them the scan phase issues no second GET
(`fewer_sub_break_even_segments_than_partitions_keep_the_plan`); a scan that
mixes them with larger segments whose plan also reads whole shares that budget. The count is
taken over the whole scan, not one partition's share, so every partition
routes a segment the same way and none is read twice
(`sub_break_even_segments_are_read_once`). For a query with exact-key
equalities (the KEY_IDX probe below) such a segment above the block-range
threshold is not planned either: the plan pass probes its KEY_IDX
(`probe_segment_keyed`), drops it when a key is absent, and otherwise leaves
it to the one whole-object read.

**The wanted-bytes rule** (ADR-2677, wanted-bytes amendment). An unplanned
segment above the block-range threshold is read whole unless the scan's own
segments show that it wants few enough of their bytes.

The rule is off by default, and stays so until the bands of that amendment
are measured. `ravel-server --logs-wanted-bytes-reads`
(`RAVEL_LOGS_WANTED_BYTES_READS`) turns it on for the process, through
`EngineConfig::logs_wanted_bytes_reads` and
`LogSegmentFetcher::with_wanted_bytes_reads`. `ravel-cli` has no such flag and
keeps it off. With it off, every such segment is read whole and the rule
measures and reports nothing. With it on, the rule covers a scan off the
threshold route whose fetcher has a projection break-even, so `cost-based`
without an explicit `--logs-request-cost-bytes` (`WantedRule::covers`, `crates/ravel-sql/src/logs_scan/wanted.rs`). It changes
how such a segment is opened, not whether it is planned.

- **The estimate.** Each such open records, from the directory it decodes
  anyway, the bytes the scan wanted: the projected chunks of the blocks that
  survive pruning, with the gaps the rule would bridge. The estimate covers
  the last eight segments opened (`ESTIMATE_SEGMENTS`), over all partitions,
  and decides nothing before it holds eight. Because older segments leave it,
  the decision changes in both directions during a scan, a few segments after
  the data does.
- **The decision.** It is made when the segment is opened. The scan probes the
  segment's tail and range-reads the chunks when the requests that adds, each
  at one connection's time to first byte, take less time than the bytes it
  leaves out at one connection's throughput. Where the cost profile bills
  bytes (a transfer price above zero) the ranges must also save more than the
  added requests cost at the profile's request price. An object the read cache
  holds whole is read from there.
- **The measurement.** Time to first byte and throughput after it are means
  over the scan's own completed GETs whose store adapter reports the first
  byte (`mark_first_byte`): S3, GCS, Azure and an external adapter do, and the
  in-process store does not. The report reaches every decorator that times the
  GET, so the decorators a server wraps around its store do not hide it
  (`a_mark_reaches_every_enclosing_timer`,
  `crates/ravel-object-store/src/get_latency.rs`). The time starts when the
  fetcher calls the store, after its own GET permit, so it includes a wait for
  a `--store-scheduling` permit. Until a GET is measured, the cost of a request
  is the cost profile's latency times its throughput (6,300,000 bytes on the
  reference profile), or the fetcher's request cost when the profile has no
  timings.
- **The ranges** are coalesced at the time to first byte times the throughput
  that the decision uses, and at 64 KiB when that is less, not at the policy's
  coalescing gap. The bridged bytes count as wanted.
- **The budgets.** Under a bounded `max_store_requests` or `max_bytes_scanned`
  a probe is issued only when what is left of both holds the probe, the ranges
  the estimate expects, one whole read for each segment still to open including
  this one, one more whole read for each segment a partition has not finished,
  and the late-materialized row fetch at its bound. The one more is the reopen
  described below: whether a block needs it is known only once it is decoded.
  An opened segment keeps that part until it is reopened or finished. Every
  partition reserves from one count. A probe with no room is declined, and its
  segment is read whole. When the directory asks for more than was reserved,
  the rest is reserved on the same terms, and the segment is read whole when it
  cannot be. A statement with a second scan, a recursive term, or a row fetch
  with no known bound declines every probe under such a budget
  (`two_counts_in_one_statement_decline_every_probe`).
- **A count-index statement.** The scan a `CountIndexExec` runs over the
  segments the index does not count shares the planned scan's rule: its
  reservations, the reads the statement owes after it, and its counters
  (`the_outputs_the_count_index_leaves_are_range_read`).
- **A reopened segment.** A block with attributes outside the object's columns
  sends its segment to the row path, which reads the segment again, whole.
  After a range-read segment is reopened the scan reads its later segments
  whole. A segment can be reopened more than once. Under a bounded budget, once
  the scan has admitted a probe, a reopened segment goes back to the columnar
  path only if the budget holds another reopen, and otherwise decodes its
  remaining blocks as rows from the bytes it has.

`crates/ravel-sql/tests/logs_wanted_bytes.rs` pins the GETs, bytes and
decisions of each case against the store's own record, and
`services/ravel-server/tests/sql_wanted_bytes.rs` pins them through
`POST /api/v1/sql` over the server's own store decorators, with the flag and
without it.

On the threshold route of ADR-5173, a scan that feeds a confirmed `ts` TopK
with a read cache wired, the count does not apply: when the scan holds one
such segment or more, none of them is planned, whatever the partition count
(ADR-5173 decision 1, `skips_sub_bound_plans` in
`crates/ravel-sql/src/logs_scan/plan.rs`). A plan of such a segment would
read it whole, or drop it on an absent key, before the TopK has a bound that
could exclude it. Every partition takes its units from one shared queue, so
the unit goes to the next partition that asks. The cost is the one the count
rule avoids off the route: the one partition that takes the unit decodes all
of the segment's surviving blocks, and a scan whose queue holds fewer units than
partitions leaves the other partitions without one. Such a segment is one unit, tested on its catalog span when
a partition takes it: the scan reads it with one whole-object GET when the
bound does not exclude the span (none on a warm read-cache hit, more on a
retry that reopens it), and issues no GET for it when the bound does.
An inverted span is not excluded. For a keyed statement the KEY_IDX probe of
the paragraph above still runs first on such a segment above the block-range
threshold. In `crates/ravel-sql/tests/logs_topk_threshold_fetch.rs`,
`small_objects_are_one_unplanned_unit_under_a_topk` pins the plan's
`plan_full_reads` and `wholeObjectWireBytes` at 0, and one whole-object GET
for each such segment the bound does not exclude and none for one it does,
on a scan with twelve partitions and eight such segments, and
`a_keyed_plan_on_the_route_reads_no_blocks_byte` pins that the plan pass of a
`has_word` statement and of a keyed one reads no BLOCKS byte beyond a suffix
probe there. Off the route the count stands for a scan with no limit below
those segments' rows: a statement with no `ORDER BY` and no `LIMIT`, a
TopK on another column, a TopK the scan does not confirm, and a `ts` TopK with
no read cache plan those eight segments at twelve partitions
(`without_a_topk_the_count_rule_stands`). On the route, a scan with one or more
such segments is not served from the decoded cache by the serve-if-fits rule
below, whether or not a segment ends up unplanned (a KEY_IDX probe can drop
them all), and its large planned segments are not served either. A column a
Contains arm defers is then neither looked up in the decoded cache nor
offered to it, so a later statement finds none of those columns there either;
rows are unchanged (`crates/ravel-logseg/src/reader.rs`, the `serve_deferred`
test in the columnar exit)
(`sub_bound_segments_are_unplanned_at_every_count_on_the_threshold_route` in
`plan.rs`).

`plan_segment` itself still
reads an object under the bound whole for a direct caller
(`the_planned_route_reads_an_object_under_the_break_even_whole`). Above the
bound the planned route probes before the scan's coverage crossover decides,
and it does not weigh the projected fraction, so a wide statement whose
surviving ranges cover at least 75% of the object pays the probe and then reads
it whole.

That plan-phase whole-object read is carried forward into the scan
(`ravel_query::CarriedWholeObject`) for the first `plan_concurrency`
segments whose plan completes: those objects cross the wire once. A
statement planned from the tail sections above the bound reads no whole object, so it has
nothing of this kind to carry: its scan reuses the carried footer and
directories, and the tail bytes described above where the segment kept them,
and fetches the survivors' pages. Every
other relevant segment is re-fetched by the scan, a real GET unless the
cache still holds the object when the scan reaches it, so a corpus larger
than the cache pays the double read for those segments. The peak retained
whole-object bytes are bounded by the plan fan-out times object size, not by
corpus size.

The tail bytes of a tail-section plan are bounded the same way, by a count
of their own: the first `plan_concurrency` segments with a surviving block to
complete their plan keep them, and every later segment carries its footer and
directories alone. A kept tail is the footer probe's extents (the suffix probe,
and the footer read when the probe did not reach the footer) plus BLOOM when no
probe extent holds it. BLOOM is kept in a buffer of its own length (the run
it was read in when that run is BLOOM alone, otherwise a copy), since the run
can be one coalesced GET holding SKIP_IDX and PAGE_DIR too, so a kept
tail keeps alive exactly the bytes it reserves and the plan barrier holds at
most `plan_concurrency` times the largest kept tail in tail bytes
(`a_bloom_cut_from_a_coalesced_tail_run_retains_only_its_reserved_bytes`).
The plan read reserves nothing for its tail; the plan barrier reserves a
segment's directories first and its tail after, so a tail the fetch memory
budget refuses is dropped the same way. Tails give way to directories: when a
segment's directories reservation is refused, the tails already kept are
released, latest first, until it fits, and no later segment keeps one, so the
plan pass fails only when the directories alone do not fit. A kept tail stays
reserved until the segment's last owner finishes it, as the directories do,
so under a budget close to the scan's own needs it can still refuse a later
open's page or tail read, which a smaller budget, keeping no tail, would not
have. The kept whole objects and tails are both counted in the plan phase's
peak intermediate bytes (`observe_intermediate_bytes`: the largest total the
pass retained at once), and every
subset open that places a kept tail charges its length to
`QueryAccounting::add_bytes_reused` and reserves nothing for it, sharing the
plan barrier's one reservation
(`a_fetch_budget_below_the_summed_tail_carries_caps_the_sections_carry`,
`subset_opens_share_the_carried_sections_reservation`,
`a_refused_directories_reservation_releases_the_latest_kept_tail_alone`).

Removing the remaining duplicate reads needs the plan carry to stream
per partition instead of being held at the plan barrier. Reuse needs no
etag re-check: the plan and scan of one statement
share the same immutable `SegmentRef` out of one resolved snapshot, and the
whole-object cache key is already keyed on `seg_ref.content_hash`, so there
is no live GET spanning the gap between the two reads for a changed object
to be missed by. The one `plan_full_reads` GET remains the true cost; the
reused bytes are charged to `QueryAccounting::add_bytes_reused`, not folded
into the GET-bytes figure the plan phase already recorded, so a report
distinguishes a genuine wire GET from a carried reuse.

### Requests per object on a version-4 object

A version-4 RLOG object (ADR-0699) stores each row group's pages column-major
and lists every page in PAGE_DIR, so the fetch unit is a column chunk rather
than a block. The request law for one statement over one such object:

**One suffix probe, plus one coalesced range per surviving `(row group,
projected column)`, bounded at `MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT` (4,
ADR-2066 decision 1) on an L0 object and unbounded on an L1 segment, plus a
directory range (STREAM_DIR and FIELD_DIR together, in one GET, when the
query carries numeric arms or projects fewer than every column) only when the
probe's cached suffix does not already cover them.**
That law is per open. On the striped route an object's row groups are
separate units, each open bounds only its own unit's chunk runs, and a run
never bridges another unit's row group even where the cap would have bridged
it, so an object's request count is the sum over the units that open it (see
[the striped route](#the-striped-route-directories-once-per-segment-row-groups-whole)).
For a typical narrow projection over a small L0 object that is one to seven
GETs: the probe, a SKIP_IDX/PAGE_DIR chase when the probe falls short, the
directory pair when the probe does not cover it, and up to 4 chunk-run GETs.
The count excludes the tail
sections a predicate can need beyond those (BLOOM and POSTINGS, each one GET
when the probe does not cover it), which add to it. Below the cap the
chunk-run count grows with `row_groups x projected_columns` rather than with
the object's block count; above it an L0 object's candidate runs bridge down
to the cap, while an L1 segment issues one GET per coalesced run.

The pieces, and why each is where it is:

- The 256 KiB suffix probe brings the footer, SKIP_IDX and PAGE_DIR in one GET,
  and on an object written since the ADR-0699 amendment of 2026-10-24 also
  STREAM_DIR and FIELD_DIR, which follow PAGE_DIR. A 64 KiB probe would not:
  BLOOM (86 KB mean on the reference tenant) sat between SKIP_IDX and the
  footer in objects written before that amendment, so the shorter probe missed
  SKIP_IDX on 68.8% of above-threshold objects and cost 4,415 extra GETs per
  predicated statement. BLOOM and POSTINGS now sit before SKIP_IDX, so however
  large BLOOM grows it no longer pushes the directories out of the probe. A probe that still falls short costs one extra GET, not one per
  section: SKIP_IDX and PAGE_DIR are adjacent and are fetched as one range, and
  `BlockRangeStats::probe_misses` reports the residual rate. That per-read
  figure is also accumulated per phase on the `LogSegmentFetcher` that served
  the read (`LogSegmentFetcher::probe_miss_counter`), which is how
  it reaches a caller that measures whole statements: `BlockRangeStats` is
  dropped at the fetch boundary, and the `page_fetch` span field beside
  `s3_requests`/`s3_bytes` is not aggregated anywhere. The SQL latency bench
  reports the difference across one execution under `per_run_accounting` as
  `probe_misses_plan` and `probe_misses_scan`, so a measurement pass can say
  which phase's probe spent the extra requests. A miss is measured against the
  probe *window*, not against cache residency, so a warm run reports the same
  count as a cold one.
- STREAM_DIR and FIELD_DIR follow PAGE_DIR, ahead of the footer, so the narrow
  fast path reads the directory pair from the tail probe. FIELD_DIR is read only
  when the query needs it (a NumRange arm to resolve, or a projection narrower
  than every column), and it is an extra GET only when the probe's cached
  suffix does not cover it. That happens on an object written before the
  ADR-0699 amendment of 2026-10-24, which holds the pair at its *front*, where
  no suffix probe shorter than the object reaches it; `probe_misses` excludes
  the pair for that reason.
- Chunk ranges: one per surviving `(row group, projected column)`, fewer when
  adjacent chunks coalesce, and one for the whole group when the projection
  keeps every column and every block of the group survives. Pruned blocks' pages
  are the holes inside those runs, read through or split around by the
  `coalesce_gap` policy. On an L0 object, when the coalesced candidate runs
  still exceed `MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT` (4), `bounded_chunk_runs`
  bridges the smallest remaining gaps between them down to the cap: the same
  L0-only bound `SegmentFetcher::fetch_pages` already applied to metrics
  flushes (ADR-1306, below), which ADR-2066 decision 1 extends to RLOG L0
  objects. L1 segments (compaction and rewrite outputs) are exempt for the
  same reason the metrics path exempts them: a large segment with many row
  groups would bridge a narrow projection into spans covering most of the
  object.
- The 75% coverage crossover still applies, now computed against that bounded,
  bridged run set rather than the raw projected page bytes (ADR-2066 decision
  1): bridging can itself push the covered bytes over the threshold, so a
  projection whose own selected bytes stay well under it can still convert to
  one whole-object GET once its candidate runs bridge down to the cap. An
  all-columns read of every block still takes a single whole-object GET too.

Reference figures on the 8,424-object ClickBench tenant, at version 4. A
single-column, predicate-free statement reads 8,424 probes plus about one
coalesced range per object (these objects hold roughly two blocks, so one row
group), moving on the order of `1/N` of each object for `N` columns of similar
width, a few hundred MB against the 11.1 GB the version-3 whole-object reads
moved for the same statement. A selective statement adds its FIELD_DIR range
where the probe did not cover it and reads only the surviving blocks' pages:
q37-class drops from 19,690 GETs and 11.7 GB, and q20-class from 29,614 GETs and
17.9 GB, to between one and three GETs per relevant object either way. The
object count is the floor in every case: the probe is one per relevant object
however selective the predicate or narrow the projection, and only the chunk
ranges scale with them. These are predictions; the measured pass on the
reference tenant replaces them.

Staleness: the evaluator recognizes the Prometheus staleness marker (the
exact NaN bit pattern `0x7ff0_0000_0000_0002`, compared via
`f64::to_bits()`, never `is_nan()`). A selector whose newest in-window
sample is the marker treats the series as absent at that instant; range
windows exclude marker samples. Every other NaN payload is a live value
and passes through bit-exactly.

## Time-range and matcher pruning order

1. Segment level: commit-record event-time bounds vs padded range (already
   done by Catalog::resolve).
2. Series level: SERIES_META entry ts bounds vs padded range, then matcher
   evaluation against the LabelSet. The path depends on matcher shape and
   segment layout:
   - Ordinal equality path. When the segment carries the whole SERIES_META
     (below the 4096-series sparse threshold) and every matcher in the set is
     a non-empty positive equality, `SegmentFetcher::decode_selected` resolves
     each equality value to its LABEL_DICT ordinal once
     (`decode_catalog_matching_v4`) and materializes a LabelSet only for a
     series that already matched, not one per candidate. The catalog sections
     fetched and decoded are the same, so the fetched-byte cost is unchanged;
     the saving is one label-set materialization per selected series instead
     of per candidate, which dominates at low selectivity. A non-empty
     equality value that is absent from the dictionary resolves to nothing and
     yields zero series, the correct result, with no materialization.
   - Predicate path. When the segment carries the whole SERIES_META and the
     set holds any other matcher (a regex, a negated matcher, or an empty-value
     equality `l=""`, which means "absent or empty", a series shape the
     dictionary has no ordinal for), `decode_catalog_filtered_v4_charged`
     narrows the series by the set's non-empty equalities on dictionary
     ordinals, builds one LabelSet for each series they leave, and asks
     `matches_series` about it with every matcher of the set. This happens
     before the decode builds any per-sample provenance, and a series that
     matches keeps the LabelSet it was asked about. Without a non-empty
     equality in the set every series of the segment is asked about, which
     costs one LabelSet per series.
   - Ordinal equality path, sparse objects. When an at-or-above-threshold
     object takes the catalog-probe path (below) and the set holds at least one
     non-empty positive equality, the fetcher decodes through
     `decode_catalog_v5_chunked_matching` with those equalities. It
     resolves every equality name and value against
     LABEL_DICT first; when any of them is absent it returns zero series
     without reading SERIES_IDS, SERIES_IDX or SERIES_META_CHUNKS, so no
     chunk frame is decompressed. Otherwise it decodes every chunk and
     compares each series by ordinal, building label strings, a LabelSet
     and run vectors only for a series holding every pair. A non-matching
     series still has its ordinals resolved and its runs checked, so a
     corrupt section returns the same typed error as the unpruned decode.
     The fetcher then filters the result with `matches_series`, which applies
     the matchers that are not equalities.
   - Materializing path. Every other case decodes the catalog and filters with
     `matches_series`, which reads each label's value as a string, costing one
     materialization per series of the segment. This path takes: an empty
     matcher set; on the catalog-probe path, a set without a non-empty
     equality; and every at-or-above-threshold (sparse) object that does not
     qualify for the catalog-probe path, which reads its catalog through the
     whole-object path.
3. Page level: v1 has one page pair per series; nothing further to prune.

## Segment catalog fetch: whole-object vs sparse catalog-probe

`SegmentFetcher::decode_selected` decodes one segment's catalog before it
plans page ranges. How it fetches the catalog depends on the object's v5
shape (docs/segment-format.md, ADR-0026):

- **Below the 4096-series sparse threshold** the object carries the
  whole-section SERIES_META (kind 6). The fetcher GETs LABEL_DICT +
  SERIES_IDS + SERIES_META and decodes the run-major catalog. No page bytes
  are pulled.
- **At or above the threshold** SERIES_META is replaced by the SERIES_IDX
  directory (kind 8) and the chunked SERIES_META_CHUNKS (kind 9). These four
  catalog sections (LABEL_DICT, SERIES_IDS, SERIES_META_CHUNKS, SERIES_IDX)
  sit contiguously at the object front, ahead of the TS/VAL/HIST page
  sections. When the object qualifies for the **catalog-probe path**, the
  fetcher range-GETs only that catalog prefix (coalesced into as few GETs as
  the layout allows) and decodes via `decode_catalog_v5_chunked_matching`
  when at least one matcher is a non-empty positive equality, else via
  `decode_catalog_v5_chunked`, skipping the page bytes a whole-object GET
  would move. The matched series' pages are
  fetched selectively afterward, exactly as the below-threshold path already
  does. Each catalog section the decode reads has its crc32c re-verified on
  the fetched bytes, so a mis-ranged or corrupt fetch is a typed error, never
  wrong data. The matching decode reads only LABEL_DICT when an equality
  name or value is absent from it; under the one-step probe the other three
  sections are fetched but neither verified nor decoded in that case, and
  under the dictionary-first probe below they are not fetched at all.
- **Otherwise** (a sparse object that does not qualify) the fetcher keeps the
  unchanged whole-object GET and `decode_catalog_v5`.

Qualification (`SegmentFetcher::sparse_probe_qualifies`) requires all of: the
object carries both sparse sections; the query's matcher set is non-empty (an
empty matcher wants every series, so one whole-object GET beats a catalog GET
plus a page GET spanning the object); and the object is at least
`SPARSE_PROBE_MIN_OBJECT_SIZE`. The size floor is the crossover between one
whole-object GET and one catalog GET plus the extra selective page-range round
trips. Measured per-request latency (~1-5 ms loopback, ~15-80 ms projected
real S3) did not meter this specific within-segment crossover, so the floor
is set
conservatively (256 KiB: above the four fixed 64 KiB suffix/gap probes, far
below any real compacted sparse L1 segment) rather than fit to a measured point.
The within-segment GET/byte model is the `selective_read_accounting` bench.

### The dictionary-first probe and its per-plan gates (ADR-3694 decision 1)

On the catalog-probe path, a selector with at least one non-empty positive
equality matcher (`__name__` included) can take a two-step probe. Step one
GETs the LABEL_DICT range alone and checks it with
`ravel_segment::label_dict_holds_all`, under one fetch-memory reservation for
the inflated dictionary that is released as soon as the answer is known. When
any matched name or value is absent, the object holds no matching series: it
is dropped with no further GET and counted in `segmentsPrunedByDictionary`.
Otherwise step two GETs the other three catalog sections as one coalesced
request and the decode above runs unchanged; LABEL_DICT is not fetched again.
A corrupt dictionary at step one is the same typed corrupt-segment error the
one-step probe reports. `!=`, regex and empty-value matchers take no part in
the check, and a selector without a positive equality runs the one-step
probe. An object at or under the whole-object threshold
(`DEFAULT_WHOLE_OBJECT_THRESHOLD`, 512 KiB by default, set per fetcher with
`SegmentFetcher::with_whole_object_threshold`) already holds its whole catalog
after the first GET and never takes step one. Neither does an object whose
LABEL_DICT the footer tail already holds: it is checked with no GET.

Step one pays one extra GET for every object whose dictionary holds the
values, so the engine gates it within each statement, one
`DictionaryProbeGate` per selector plan (a distinct matcher set), per the
ADR's probe gate amendment:

- The name-only rule is per segment. When a statement's only positive
  equality matchers are `__name__` values, a segment the name postings
  filtered (a sealed segment of a snapshot whose `segmentsPruned` is above
  zero) runs the one-step probe, since its dictionary holds the name. Every
  other segment of the statement, a recent unsealed one included, goes
  through its plan's gate
  (`name_only_statement_gates_the_segments_the_postings_did_not_filter`,
  `crates/ravel-query/tests/dictionary_probe.rs`).
- Every other segment starts two-step under its plan's gate, so a selective
  plan and a non-selective one in the same statement decide apart
  (`each_selector_plan_switches_its_own_gate`). A gate decides on the first
  `K` of its plan's two-step probes to complete, `K` being the statement's
  PromQL fetch fan-out (`promql_fetch_fanout`): if fewer than half dropped
  their object, the plan's later objects use the one-step probe. Before the
  decision the cap is on probes in flight, at most `K` at once, so up to
  `2K - 1` can start (`K - 1` completed and `K` running when the `K`-th
  completes); an object arriving while `K` are in flight takes the one-step
  probe. Probes already in flight keep the mode they started with
  (`dictionary_probe_gate_decides_on_the_first_k_probes` in `fetcher.rs`).
- When a plan's gate switches off, its extra GETs over the one-step probe
  are the two-step probes started before the decision, at most `2K - 1`,
  under twice the fan-out. When at least half of its first `K` two-step
  probes dropped, the gate stays on: every later holder pays one extra GET,
  and the drops pay for them, each dropped object reading its LABEL_DICT
  alone instead of its whole catalog. Both probes decode the same catalog,
  so results are bit-identical; only the request count differs.

The gate is armed by the PromQL metrics fetch (`prefetch_metric_plans`). The
SQL, distributed and series-listing fetches leave it unarmed and run the
one-step probe. A dropped object still counts in `segmentsFetched`.

### The label-value route (ADR-3694 decision 3)

Before any metrics segment is opened, `prefetch_metric_plans` takes the
snapshot's catalog parts (`SnapshotParts`, ADR-3692 decision 1) from the same
resolve as the snapshot and routes each distinct positive equality value `v`
of the statement (a `k="v"` matcher with a non-empty `v`, `__name__`
included) through the tier-2 router (`key_index_route::route_values`, one
routing pass per value) as its own one-key set: field `label_value`, key
type `Str`, `key8(v)` (the ADR's per-value routing amendment). A part whose metrics leaf answers "absent"
proves that no object in it holds the string `v`, so no series in it carries
`k="v"`. The leaf exists only on parts a fold built with
the leaf build on (the default, unless `--no-fold-key-index-leaves`) and
without `--no-fold-metrics-label-index` (the metrics leaf is on by default
wherever leaves are built).

- A selector plan (a distinct matcher set) drops a segment when any of its
  values routes it `Pruned`: the values are a conjunction. `Blocks` and
  `Uncovered` both keep the segment; a metrics object has no blocks to read,
  so a `Blocks` list is never a read list. One multi-key set would prune a
  part only when every key is absent from it, so a metric name held by every
  object would keep them all
  (`promql_query_range_prunes_non_holders_by_label_index` in
  `services/ravel-server/tests/metrics_label_index_routing.rs`, whose metric
  name is in every object).
- `!=`, regex and empty-value matchers route nothing, and a plan with no
  positive equality value is not routed and reads every segment
  (`a_regex_only_selector_routes_nothing`).
- In a compound query each plan routes over the padded union window the one
  resolve covers and fetches only the segments it keeps, and those include
  every segment holding a series the plan matches
  (`a_compound_query_with_disjoint_selectors_equals_the_unrouted_run`).
- A recent segment above the fold watermark and a segment resolved from a
  `min_commit_token` belong to no part, route `Uncovered`, and are always
  read (`an_unfolded_recent_object_is_never_pruned`).
- While the pinned snapshot carries a pending erasure request, nothing is
  routed: no leaf GET and no prune (`a_pending_erasure_routes_nothing`).
- When no part a snapshot segment comes from carries a metrics leaf ref,
  nothing is routed: no leaf GET, and no part counted in
  `ravel_query_key_index_parts_total`
  (`without_the_switch_the_route_does_not_run`). The parts themselves are
  still resolved, since the check reads them.
- Each value is one routing pass under the router's one-key leaf GET
  ceiling, `P_max` and `B_run` admission, so leaf GETs grow with the number
  of distinct values: `KEY_INDEX_LEAF_GET_CEILING` bounds one pass, and a
  statement with n distinct values can issue n times it. The passes run at
  most `promql_fetch_fanout` at a time. A leaf that names another tenant or
  signal fails the statement; any other leaf failure leaves its part
  `Uncovered`.
- The leaf GETs count against `max_s3_requests` and `max_bytes_scanned`.
  When the route issued a leaf GET, both budgets are checked once it
  returns, before the first segment fetch, and so also when every segment
  was pruned and no fetch runs; such a query refuses with the same budget
  error a fetch batch returns
  (`a_route_that_prunes_every_object_is_held_to_the_budgets`). A route that
  issued no leaf GET adds no check before the fetch batches' own.

`segmentsPrunedByLabelIndex`, beside `segmentsPruned` in `data.stats`, counts
the snapshot segments no plan reads, except those on a part where the series
route (below) answered every plan: `segmentsPrunedBySeriesIndex` counts
those, and the two add up to every segment no plan reads. Unlike a dictionary drop, a pruned
segment is not counted in `segmentsFetched`. The leaf GETs and their wire
bytes are charged to the `keyIndex` phase, and the route's parts and leaf
GETs to `ravel_query_key_index_parts_total` and
`ravel_query_key_index_leaf_gets_total` under `signal="metrics"`. With no
metrics leaf in the snapshot, `segmentsPrunedByLabelIndex` and the
`keyIndex` figures are zero
(`without_the_switch_the_route_does_not_run`).

`labelIndexValues`, beside it, lists the passes: one object per distinct
routed value, in the order they were issued (the values' byte order). The
field is absent when the route did not run
(`a_route_that_did_not_run_reports_no_value`,
`a_pending_erasure_routes_no_value`). A value is identified by
`valueKey8`, its `key8` (the first 8 bytes of the value's unkeyed blake3,
what the leaf indexes) as 16 lowercase hex digits; the value itself is never
in the stats. Each object carries:

- `labels`: the label names of the positive equalities carrying the value,
  sorted. One pass serves every label with the same value.
- `leafGetRequests` and `leafWireBytes`: the pass's leaf GETs and their wire
  bytes as transferred, counted like the phase figures: a GET the store
  retried counts once with the bytes of its successful read only, and a
  range read counts the bytes it returned. The `leafGetRequests` of all
  entries sum to the metrics route's own leaf GETs, which are the `keyIndex`
  phase's GETs for a statement that reads only metrics
  (`each_routed_value_reports_its_own_pass_and_what_it_alone_pruned`). A
  statement that also reads logs merges the log lane's phases into the same
  totals, and the log lane's keyed page reads charge `keyIndex` too.
- `leafCacheHits`: leaf reads the read cache served with no GET; they add
  nothing to `leafGetRequests` (`a_passes_leaf_cache_hits_reach_its_figures`).
  A read handed another
  caller's in-flight GET counts neither here nor in `leafGetRequests`.
- `partsCovered`, `partsUncovered`, `partsOverTierOne`, `partsBeyondCeiling`,
  `leavesRejected`, `reservationsRefused` and `skippedByBudget`: the pass's
  part outcomes,
  the figures `ravel_query_key_index_parts_total` adds up.
- `segmentsPruned`: the segments the pass routed `Pruned`.
- `segmentsPrunedAlone`: of those, the segments for which some plan holding
  this value has no other value that routed them `Pruned`, so what this value
  removed that that plan's other values would not have. A plan drops a
  segment only for its own values: a value another plan carries prunes
  nothing from it
  (`a_value_only_another_plan_carries_prunes_nothing_from_this_plan`).

### The series route (ADR-4146 decisions 3 and 4)

The label-value route proves a value absent from an object, so it cannot
prune an object that holds `__name__="m"` on one series and `env="prod"` on
another but no series carrying both. The series route answers that case from
three per-part metrics key-index fields (leaf format version 3, posting kind
for the first two): `series_label` maps a `name=value` pair to the ascending
series keys carrying it, `series_class` maps a series key to its class, and
`class_objects` maps a class ordinal (`key8_i64`) to the entries holding it.
A series key is its 8-byte `key8` read as a big-endian `u64`. The fold
writes these fields only behind `CatalogConfig::metrics_series_index`, off by
default (docs/catalog-and-mvcc.md, "Per-part key-index leaves"), so without
it the route does not run on folded data.

`route_metric_statement` (`key_index_route::series`) runs first, the
label-value route second over what the series route left, and the
tier-1 fetch last. A plan with at least two distinct positive equality pairs
(non-empty value, `__name__` included) is routed; any other plan goes
straight to the label-value route (`a_plan_with_one_pair_is_not_series_routed`).
On each part that has a segment in the snapshot, three passes run, each one
set probe shared by the plans admitted to it:

- Pass A probes `series_label` with the union of the plans' pair keys. Each
  admitted plan intersects its own pairs' postings into its series set `S`.
  A plan whose `S` is empty keeps only the entries a probed leaf lists as
  uncovered
  (`a_plan_whose_pairs_share_no_series_keeps_only_uncovered_entries`).
- Pass B probes `series_class` with the union of the admitted `S`, giving
  each plan its classes.
- Pass C probes `class_objects` with the union of those classes. Each plan
  keeps the entries its classes name plus every entry any probed leaf of the
  part lists as uncovered.

A plan answered on a part keeps that answer there and is not probed on the
`label_value` field for that part; a plan declined on a part is routed there
by the label-value route exactly as it would be with no series fields.
Neither route drops a segment holding a series the plan matches, nor an
uncovered or unfolded segment (`the_series_route_never_drops_a_holder`, a
property test over random layouts, bounds and declines; it fails against an
intersection that drops uncovered entries and against a route reusing one
plan's `S` for the whole statement). In the row-3 shape above the series
route opens only the objects holding the matching series, where the
label-value route opens every object
(`the_row_three_shape_opens_only_the_series_holders`).

Bounds, all on on-object bytes past the slice prefixes, per part and summed
over a field's slices:

- `Q_A` = 8 MiB for pass A. Plans are admitted cheapest-first (each plan's
  own run bytes, ties in plan order) while the admitted union's runs fit; the
  first plan that does not fit and every plan after it decline `over_q_a`
  (`a_shared_pass_over_q_a_admits_the_cheapest_plans_and_sends_the_rest_on`).
- `Q_BC` = 4 MiB shared by passes B and C. Pass B's share is `Q_BC` less the
  whole `class_objects` body, so whenever `Q_BC` covers that body pass C has
  room for its whole field after B; pass C gets what B left. A plan B or C does not admit declines
  `over_q_bc` (`over_the_q_bc_share_falls_back_to_the_label_value_route`).
- `S_max` = 192 for pass B: when the whole `series_class` body (its slices'
  `size − prefix_len`) exceeds B's share, plans are pre-admitted smallest `S`
  first while the union of their `S` holds at most `S_max` keys, and the rest
  decline `over_s_max`. When the body fits B's share the pre-check is
  skipped
  (`over_s_max_falls_back_and_the_pre_check_is_skipped_when_the_body_fits`).
  `QueryEngine::with_series_route_s_max` overrides `S_max` for tests and the
  acceptance run; it is not a server flag
  (`the_series_route_s_max_override_reaches_every_query_clone`).
- Part admission: parts are probed largest entry count first, at most
  `KEY_INDEX_MAX_PROBED_PARTS`, and while each pass's worst-case leaf GETs
  stay within the label-value route's ceiling for its key count (passes B
  and C at `B_run` keys); the rest decline `beyond_ceiling`
  (`parts_past_the_ceiling_fall_back_to_the_label_value_route`). A pass whose
  worst-case GETs exceed 2 per segment of the part declines `over_tier_one`
  (`a_part_too_small_for_tier_one_falls_back_to_the_label_value_route`).

The other declines: a part lacking a ref for one of the three fields
(`no_series_refs`,
`a_part_lacking_a_series_field_falls_back_to_the_label_value_route`); a leaf
that fails to read, verify or agree with the other two fields (`rejected`,
`a_rejected_series_leaf_falls_back_to_the_label_value_route`); a refused
fetch or decode reservation (`reservation_refused`,
`a_refused_decode_reservation_falls_back_to_the_label_value_route`); and
`over_budget`, the probe's own backstop when a slice's runs exceed what the
pass has left, which admission checks first over the same runs. A series leaf that names
another tenant or signal fails the statement
(`a_series_leaf_of_another_tenant_is_an_isolation_error`). A snapshot with
no series ref on any part routes exactly as the label-value route alone,
with the same leaf GETs
(`leaves_with_no_series_fields_route_as_the_label_value_route_does`), and
with a pending erasure nothing is routed (`a_pending_erasure_routes_nothing`).

In `data.stats`:

- `segmentsPrunedBySeriesIndex`: the segments no plan reads on parts where
  the series route answered every plan
  (`promql_query_range_reaches_the_series_route` in
  `services/ravel-server/tests/metrics_label_index_routing.rs`).
- `seriesIndexPasses`: one row per pass, `A`, `B`, `C` in that order, each
  with `partsProbed`, `plansOffered`, `plansAdmitted`, `keysOffered`,
  `keysProbed`, `distinctBuckets`, `bridgedBytes`, `prefixBytes`,
  `bytesPastPrefix` (on-object bytes), and `leafGetRequests`,
  `leafWireBytes` and `leafCacheHits` counted as the label-value passes'
  are. The passes' GETs are charged to the `keyIndex` phase; for a
  metrics-only statement the series route answered on every part, their sum
  is the phase's GETs.
- `seriesIndex`: `plansRouted`, `planPartsAnswered`, and `declines`, every
  reason above with its (plan, part) count. Every routed plan counts once
  per part with a segment in the snapshot, answered or under one reason.

`seriesIndexPasses` and `seriesIndex` are absent when the series route did
not run (`stats_json_carries_the_series_index_counters_and_pass_rows`).

### The L0 page-range bound (ADR-1306)

An unsealed L0 flush is one ingest buffer. Ingest's 8 MiB `target_bytes` size
trigger does not cap it: a deferred trigger keeps merging into the same buffer,
and a native-histogram buffer can stay under the memory backstop while its
object grows past the target (`IngestConfig::default`, the `max_queued_flushes`
comment), so a flush can exceed 8 MiB. Above the 512 KiB whole-object
threshold its page-range GET count would otherwise grow with the page runs a
query selected: a matcher taking every other series of a 7,700,472-byte flush
leaves 48 runs that coalescing cannot join, which would be 48 page GETs.
`SegmentFetcher::fetch_pages` therefore bridges the smallest remaining gaps
(`bound_runs`) until at most `MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT` (4) runs are
left, on an L0 segment only.
Scalar and histogram runs are planned and fetched in one batch, and the
catalog sections go as one run (three on the dense path, four on the sparse
catalog-probe path) or, when the dictionary-first probe reads LABEL_DICT
first, as two, so the bound holds per segment fetch whichever page kinds a
query selects. One L0 fetch therefore costs at most
`MAX_GETS_PER_L0_SEGMENT_FETCH` = 1 + 1 + 2 + 4 = 8 GETs: the first GET, one
footer chase, two catalog GETs (the LABEL_DICT GET, then the rest of the
catalog) and 4 page GETs
(`sparse_l0_two_step_fetch_meets_the_per_segment_bound` in `fetcher.rs`; a
dense catalog read leaves the dictionary GET unused). Bridging moves the
bytes in a bridged gap that
the query did not ask for, which is the trade the bound makes: a bounded,
predictable request count per flush in exchange for bytes inside one segment.
The bridged gap bytes are fetched like any other page bytes: they are reserved
against the process fetch memory budget before the GETs are issued, and they
are charged to the scan phase and to `max_bytes_scanned`. A selective query over
large L0 flushes can therefore read up to about the object size per segment,
the same order as the existing whole-object fallback, which reads a segment at
or under the threshold, or a sparse object that does not qualify for the
catalog-probe path, whole.
An L1 segment keeps unbounded page runs, since a compacted segment can be far
larger than one flush and bridging its gaps would move far more.

## Fetch-layer memory reservations

The fetch layer reserves the bytes a GET will materialize on a shared
`MemoryBudget` (crate `ravel-memory`) before it issues the GET, and owns that
reservation for as long as the fetched buffer lives. `QueryEngine` holds one
`Arc<MemoryBudget>` and, through `QueryEngine::with_memory_budget`, wires it to
the two fetchers it owns: the RSEG metrics fetcher (`fetcher`) and the RLOG log
fetcher (`log_fetcher`), exactly as it shares one `GetLimiter`.

`QueryEngine::new` defaults to `MemoryBudget::unlimited()`. `ravel-server`
replaces it: `build_app_state` (`services/ravel-server/src/query.rs`) calls
`with_memory_budget` with the process-wide budget described under
"Process-wide memory budget (ADR-1170)" below, the same `Arc<MemoryBudget>`
instance `build_sql_state` hands to its `SqlExecutor`. `ravel-server` hands the
same instance to two more fetch paths:

- **Distributed fragments.** Under `--distributed-query`, a PromQL metrics
  fetch runs through `FragmentService` (`services/ravel-server/src/distrib.rs`),
  which builds one RSEG `SegmentFetcher` per slice. `start` wires the process
  budget into that service with `FragmentService::with_memory_budget`, so a
  slice a remote worker serves reserves against that worker process's budget,
  and a slice the coordinator runs on its own no-hop local path reserves
  against the coordinator's. A refusal ends the slice with a `BudgetExceeded`
  status, which the coordinator folds back into the typed
  `FetchMemoryExhausted`.
- **Cache warmup.** The startup warm pass (`cache_warm::warm_cache`) builds its
  own RSEG and RLOG fetchers, plus the RLOG fetcher of its logs metadata pass
  (see "Startup warm-up of logs metadata"), and wires the process budget into
  all of them: a whole-part warm fetch decodes the part it reads into a buffer
  held until the fetch returns, so it holds memory beyond the cache insert. A
  refused whole-part warm fetch is skipped like any other warm failure. The
  metadata pass reserves nothing: its probe and directory reads go through the
  plan phase's cache-routed section reads, which take no reservation, and the
  pass bounds itself by its share of the cache budget instead.

So a PromQL query's RSEG and RLOG fetches, on the local or the distributed
path, the warm pass, the SQL query path's RSEG/RLOG/RSPAN fetches, and the SQL
executor's per-tenant accountants draw down one limit, and any of these that
needs more than what the others leave free is refused.

The SQL query path's fetchers share this same budget too. `build_sql_state`
(`services/ravel-server/src/query.rs`) constructs its RSEG metrics, RLOG logs,
and RSPAN span fetchers with both `with_get_limiter` and `with_memory_budget`,
passing the identical `Arc<MemoryBudget>` instance the SQL executor itself
uses. A SQL fetch that would exceed the shared budget is refused with the same
typed `FetchMemoryExhausted` (`SqlError::Fetch`/`LogFetch`/`SpanFetch`), which
the HTTP layer maps to 422 `execution` with the budget's own message
(ADR-2633 section 5). It is the only RSPAN fetcher `ravel-server` builds.

Reservation sites, each taken **before** its GET, with the guard's lifetime
tied to the buffer it accounts for:

- **RSEG range fetch** (`SegmentFetcher::ensure_ranges`): the sum of the
  coalesced run lengths, reserved once ahead of the concurrent GETs. The guard
  is held by the `FetchedRegions` the runs fill, so it releases when those
  region bytes drop.
- **RSEG segment open** (`SegmentFetcher::open_segment`): the first GET (the
  footer tail, or the whole object below the whole-object threshold) and a
  footer chase each reserve their length before they are issued, held by the
  segment's `FetchedRegions` (`open_segment_reserves_each_get_before_issuing_it`).
- **RSEG metrics page batches** (ADR-3694 decision 4, whole-series batch
  amendment): an L1 segment's selected pages are fetched one batch at a time. A
  batch is a group of whole series, in catalog order, whose coalesced page
  bytes at the fetcher's coalesce gap, bridged gaps included, are at most
  `fetch_batch_bytes`, and whose decoded runs (below) are at most
  `fetch_batch_bytes` too: the budget's limit divided by twice the GET permits,
  never below 8 MiB (`FETCH_BATCH_FLOOR_BYTES`). The page count keeps one tail per
  page section (TS, VAL, HIST), reset at each batch, and also charges a gap the
  coalescer bridges between two sections (`page_batches`,
  `coalesced_batch_bytes_is_the_coalesced_runs`). A series whose own coalesced
  bytes or decoded runs exceed `fetch_batch_bytes` is a batch alone and
  reserves exactly its pages (`a_series_over_the_batch_bytes_is_fetched_alone`).
  Each batch is one
  `ensure_ranges` call into a `FetchedRegions` of its own, borrowing the
  segment's open and catalog regions rather than fetching them again, and is
  decoded into the query's sample fold and dropped before the next batch
  reserves. The batch reservation covers the page bytes as stored. Once a
  batch's pages are in, and before any of them is decoded, the batch also
  reserves its decoded runs, held until the sample fold has taken them:
  per sample its timestamp and value (a histogram's timestamp and inline
  value each counted twice, since a run's decode builds its samples once before
  splitting them) and, for a run with a per-sample provenance column, its
  `SamplePriority`; per emitted unit the unit and its copy of the series'
  labels (`decoded_units_len`). A histogram value's span and bucket vectors
  (8 bytes per span, 8 per bucket) are charged before the decode too, by a
  bound taken from the fetched pages: a HIST page record takes at least 14
  bytes besides its spans, buckets and custom bounds, and every 8-byte element
  of those vectors takes at least one payload byte, so a run whose page
  decompresses to P bytes over n samples holds at most 8 x (P - 14n) bytes of
  them (`hist_page_heap_bound`), whatever counts the page claims. The charge also covers the largest page's decompressed scratch.
  The batch decodes in groups of whole series whose charge is at most
  `fetch_batch_bytes` (`decode_groups`); each group reserves, decodes, is
  folded and released before the next reserves, and a series over the share
  is a group alone
  (`a_histogram_batch_charges_its_buckets_before_it_decodes`,
  `a_batch_over_its_decode_share_decodes_in_groups`). A page
  stores a regular counter in well under a byte per sample, so the decoded
  runs are many times the batch's pages. A decode the budget refuses is
  refused after the batch's page GET and before any page is decoded
  (`a_batch_whose_decode_does_not_fit_is_refused_before_it_decodes`). Every
  batch of more than one series reserves at most `fetch_batch_bytes` of pages,
  every decode group of more than one series at most `fetch_batch_bytes` of
  decoded runs, and the fetch's peak is one
  batch over what the segment already holds
  (`one_call_never_reserves_more_than_one_batch`,
  `an_l1_part_over_the_fetch_limit_answers_in_batches`). A batch after the
  first that does not fit fails the statement with fetch memory exhausted and
  no samples (`a_later_batch_over_the_limit_fails_the_statement_with_no_samples`).
  A segment pays at most (page sections) x batches - 1 extra scan GETs over one
  call, and at most (page sections - 1) x the coalesce gap extra wire bytes per
  batch, since a batch whose timestamp tail lies within the gap of its first
  value range bridges into the value section and reads pages other batches
  also fetch (ADR-3694, the whole-series batch amendment;
  `batching_keeps_the_gets_and_wire_bytes` pins the tighter case where no
  section boundary is bridged). An L0 segment is never batched,
  so its per-flush GET bound is unchanged
  (`l0_is_one_batch_whatever_the_fetch_share`). Its one batch still reserves
  its decoded runs before decoding, so an L0 read is charged the whole
  matched selection's decoded size at once, about 16 bytes a sample, where
  its stored pages hold a regular counter in well under a byte a sample.
  A statement over L0 objects holding a few million matched samples per
  object can therefore be refused with fetch memory exhausted under a
  budget that the page bytes alone fit, and with no batch cut it cannot
  answer in parts.
- **RLOG block-range fetch** (`BlockRangeFetcher`): a ranged read holds only
  the regions it placed, with no object-sized buffer. Each GET that places
  bytes reserves its length first; the chunk runs of `fetch_chunk_ranges` and
  the blocks of `fetch_blocks` are reserved as one summed length ahead of
  their concurrent GETs. The guards travel with the placed regions to the
  reader and release when it drops them. A covering read reserves the object
  size once and, when segmented at the fetch bound, keeps its sub-ranges as
  fetched.
- **RLOG / RSPAN whole-object fetch** (`whole_object_bytes`, and the RSPAN
  `fetch`): the object size, with the guard attached to the returned `Bytes`.
- **RSPAN ranged trace read** (`SpanSegmentFetcher::read_extent`, for a
  `trace_id` query): each extent it reads (the tail probe, a footer chase, a
  SKIP_IDX or BLOOM section outside the probe, each block run) reserves its own
  length before its GET, with the guard attached to the returned `Bytes`.
  Through the read cache the reservation is marked handed off on the hit arm
  and on the upstream arm alike, the shape the RLOG block-range path has.

The guard is never released because a GET completed; it releases only when the
buffer it accounts for drops.

**Handoff.** When a fetched buffer goes through the read cache -- a consumer
with its own byte ledger -- the reservation is marked handed off
(`Reservation::mark_handed_off`) rather than released, so the transient overlap
(both ledgers holding the same bytes) stays visible until this guard drops. The
mark is made on a hit and on a miss alike, whether or not the cache admitted a
missed buffer.
Buffers returned across the crate boundary to a consumer that reserves under its
own ledger (the SQL scan's `try_grow`) instead carry their guard inside the
returned `Bytes`; that guard releases when the consumer drops the bytes, so the
fetch reservation and the consumer's reservation coexist for the buffer's life
with no double-free.

**Refusal.** When the budget cannot cover a reservation the fetch fails with a
typed `FetchMemoryExhausted { requested, reserved, limit, cause }` (on each
fetcher's error enum), mapped onto the query error path. The refusal carries
only byte counts and the budget class that refused (the ledger's limit or the
host-memory gate) -- never an object key or tenant identity -- and is never a smaller fetch
or a partial result: no GET is issued for the refused bytes, and the budget is
left unchanged. This holds before any GET for the RSEG range, whole-object and
covering reservations. An RSEG page batch is refused before its own GET, with
`requested` naming that batch's coalesced bytes
(`a_limit_below_one_batch_refuses_before_any_page_get`); batches already folded
do not make a partial answer, since the refusal fails the whole fetch. A
ranged RLOG read reserves per placement, so a refusal after its probe and
directory-section GETs aborts a read that has already
issued those; the refused GET itself is never issued, and the regions already
placed release with the read.

**Decoded output (ADR-1702 decision 6).** The PromQL catalog decode is charged
to the same budget before it runs. `SegmentFetcher::decode_selected` (and
`decode_sparse_catalog` on the sparse probe path) reserves the footer-declared
`uncompressed_len` of every catalog section the object carries (LABEL_DICT,
SERIES_IDS, SERIES_META, SERIES_IDX, SERIES_META_CHUNKS), each clamped to the
reader's section ceiling, and the guard travels with the decoded entries rather
than with the fetched regions. A refusal is the same typed
`FetchMemoryExhausted`.

SERIES_META_CHUNKS is the one section whose footer figure is not what it
decodes to. It carries no section-level compression, so its `uncompressed_len`
is the STORED zstd frames' length, while `decode_catalog_v5_chunked` inflates
every frame and keeps an entry for every series. The reservation therefore uses
the SERIES_IDX chunk directory's summed `frame_uncompressed_len` for that
section (the directory is already fetched before the decode on every chunked
path), falling back to the footer figure only when that directory is not
readable. On the 4096-series fixture the two differ by an order of magnitude:
8,599 stored bytes against 90,356 inflated.

**Per-sample provenance.** An L1 segment whose runs the compactor
merged from several inputs carries the per-sample provenance extension
(ADR-0092 decision 1): four `encode_i64` columns over every flagged sample.
They store a run-wide constant in a few bytes, so no section figure covers what
they decode to. The catalog decode admits that to the budget through
`ravel_segment::CatalogCharge` before it allocates it, and what stays admitted
when it returns is the provenance of the entries it returns. How much it
decodes depends on the form of the catalog:

- **Whole SERIES_META** (a segment of fewer than 4,096 series). The decoder
  finds the matching series before it reads the columns, whatever matchers the
  selector holds. It then reads each column once, a few values at a time,
  checks every value of every flagged run, and builds one 32-byte
  `SampleProvenance` for each sample of a matching series' flagged runs. That
  is all it admits: a selector that matches nothing in the segment admits
  nothing. A selector with no matcher matches every series, so it admits 32
  bytes for every flagged sample of the segment. The label sets built to ask a
  regex, negated or empty-value matcher are not admitted
  (`a_mixed_selector_charges_only_the_accepted_series`,
  `a_regex_only_selector_charges_only_the_accepted_series`).
- **Chunked SERIES_META_CHUNKS.** When an equality names a label or a value the
  segment's dictionary does not hold, the decoder returns before it reads a
  frame. Otherwise, whatever the matchers, it builds the provenance of every
  flagged sample of each frame, whichever series match, through arrays of the
  four columns. It admits
  64 bytes of decoded columns per sample (16 per column, since an RLE column's
  buffer grows by doubling) and one 32-byte record, releases both once the frame
  is done, and holds one frame's beyond what its result keeps.

The CPU time of the whole-section decode still grows with the samples of the
segment, since it reads the columns to their end. A budget that cannot hold what
a decode admits refuses it with the same typed `FetchMemoryExhausted` before the
columns are decoded
(`crates/ravel-query/tests/l1_read_memory.rs`).

A series listing does not decode them. Its catalog decode
(`SegmentFetcher::list_series_phase_accounted`, see "Series held by a
discovery read" below) reads series ids and labels only, so its
`CatalogCharge` answers `false` to `decodes_provenance`, and the decoder passes
over the four sample-major columns by their `block_len` prefixes: they are
neither allocated nor charged, and the entries carry no provenance. The decoder
still decodes and validates the run-major presence column and checks each
column's `Enc` tag. A column payload that does not decode, an out-of-range
created time or in-page index, and the section cap on the decoded footprint
are not checked there, since they belong to a decode the listing does not run;
a sample read of the same object still reports them. The listing's charge is
then what it fetches plus the inflated catalog sections, and what still grows
with samples is stored bytes: the encoded columns inside the inflated
SERIES_META, and the page bytes of an object small enough to be fetched whole.
On a 288,000-sample L1 object of 19,474 bytes that is 324,364 bytes, about 1.13
per sample, where a decode that returns all 200 series with their provenance
charges 9,540,364 and one that returns one series of 1,440 samples 370,444
(`crates/ravel-query/tests/listing_skips_provenance.rs`). Every other catalog
decode, the PromQL and SQL sample paths and `fetch_series` among them, decodes
and charges provenance as above.

Once the matchers have run, `decode_selected` exchanges the whole-catalog
reservation for one sized to the entries that survived, measured over their
structs, label strings, runs and provenance. A selective query on a large object therefore
holds a few hundred bytes through its page fetches rather than the whole
catalog's charge. The exchange only ever shrinks: on an object small enough
that the decoded entries measure more than the sections they came from, the
original reservation stands rather than growing into a new refusal point. The
exchange never fails the query either, since the decode it follows already
succeeded: the retained reservation is taken before the whole-catalog one is
released, and a refusal keeps the whole-catalog one. A decode that retained no
entries releases its reservation and holds none.

**Where these are live.** These catalog-decode reservations are enforced in a
running server today wherever the segment fetcher runs under the process
budget: PromQL evaluation (`QueryEngine::with_memory_budget`, wired in
`ravel-server`), cache warming (`ravel-server`'s `cache_warm.rs`) and
distributed query fragments (`ravel-server`'s `distrib.rs`). A read whose
decode does not fit is refused with the 422 `FetchMemoryExhausted` maps to
(ADR-2633 section 5).
The SQL samples scan reaches the same `decode_selected`, and its fetcher now
reserves against the same process budget (see the SQL-path paragraph above),
so its decodes are charged and refused by the same code as the PromQL path's.
On the SQL path the scan also charges the batches it decodes to the SQL memory
pool, which draws on the same budget, so while fetched bytes and the data
decoded from them are both live the two ledgers can count overlapping bytes
(ADR-1170's SQL cross-boundary overlap). The
catalog resolve charges its own decodes the same way
(`Catalog::with_memory_budget`, docs/catalog-and-mvcc.md), and the server
passes it this same process budget, so a catalog decode that does not fit is
refused too. `/api/v1/query_exemplars` charges each L1 object's catalog
decode, per-sample provenance included, to the same process budget
(`ravel-server`'s `exemplars.rs`) and answers a refused decode with the 422
`FetchMemoryExhausted`. The `/api/v1/metadata` cache (`MetadataCache::with_memory_budget`)
still defaults to an unlimited budget and the server does not pass it the real
one, so its reservations account without refusing. These guards come from the
same RAII `reserve` API, so they read under `component="fetch"`.

**Series held by a discovery read.** Over metrics, `/api/v1/series`,
`/api/v1/labels` and `/api/v1/label/{name}/values` fold each segment's
matched series into one map as that segment's fetch completes, keeping one
copy per series id, and reserve
each series they add against the same budget: its id, its label set and each
label's two strings (`retained_series_len` in `engine.rs`). A series appears
in every object it wrote to, so keeping each segment's entries until the last
fetch held one copy per object. Each object's catalog decode skips the
per-sample provenance extension (see "Per-sample provenance" above), so an L1
object's provenance is neither decoded nor charged by these reads. They return
the series, labels and erasure exclusions the decode that materializes it
gives, so the map receives the same series and its `max_series` check and
`retained_series_len` charge are unchanged. This holds per `match[]` selector: a
selector whose retained series do not fit is refused with the same 422
`FetchMemoryExhausted`, against the budget's limit, and `max_series` is
checked as each series is added, so a selector over it is refused before its
remaining segments are fetched. The reservation is released when a selector's
map is handed to the endpoint. The endpoint's merge of several selectors'
series (`resolve_matched_series` in `http/service.rs`) and the response it
renders are not charged, and `max_series` does not bound that merged set.

**Samples held by a PromQL read.** The local sample prefetch folds each
object's scalar and histogram runs into one per-series accumulator as that
object's fetch completes (`RunFold` in `engine/sample_fold.rs`), keeping on a
duplicate `(series, timestamp, temporality)` the sample the dedup order
serves, so the result is the one `merge_soa_runs` gives over every object at
once, whatever order the objects complete in. The dedup order and the merge of
two held levels are in `crates/ravel-segment/src/merge/`, beside the merge
`merge_soa_runs` calls. Cross-selector and federation scalar runs fold
into the same accumulator. The fold charges its containers, against the
same budget, by capacity: each level's buffer (and each held histogram
value's heap bytes), each series' spine of levels, the `by_series` and
`prefix_ids` hash tables at hashbrown's allocation (the series id lives in
a `by_series` slot), the prefix Vec, and each label's slot plus its
strings' capacity. Before it folds a batch of runs in, it reserves what it
holds plus the batch's growth: every incoming sample as if kept, in a level
of its run's length; the labels of each new series; each spine's growth and
the `by_series` table's growth; and the prefix Vec's and `prefix_ids`'
growth, one entry per change of provenance prefix along the batch not yet
interned. To that it adds the larger of two amounts, the finish headroom
and one transient buffer, which is either a container buffer its growth
replaces or the level a merge builds, counted only for a series that can
merge. The bound is read off the fetched runs where they lie, sorted by
series in place, so the fold allocates nothing of its own before it
reserves. Each merge's level is sized exactly before it is built, and the
two levels it consumed are freed after it; nothing is shrunk, and the only
copy is the exact-size copy of a level a duplicate timestamp shortened,
which is charged beside the level it copies. A batch whose bound does not
fit is refused with the 422 `FetchMemoryExhausted` before any of it is
folded. Two charges lie outside the bound and can be refused after part of
the batch was folded, which then stays folded and charged: that exact copy
of a shortened level, and the finish headroom of a series not predicted to
merge. An allocation the allocator refuses fails with
`QueryError::AllocationRefused`, also a 422 `execution` error. After each
batch, successful or not, the reservation is shrunk to what the fold holds
plus the headroom its final merges need. The smaller reservation is taken
before the larger is released, so a budget without room for it beside the
larger refuses the shrink, and the fold stays over-charged, never
under-charged, until a later shrink succeeds. `max_series` is checked as
each series is added and `max_samples` once the fold is finished, with the
merge's errors. The local fetch holds a batch's decoded runs under the
batch's own reservation (above) while the fold takes them. Before it builds
the result, finishing the fold reserves the result's series list (72 bytes
per series) as a reservation of its own, and for a series holding delta
samples the runs that say which they are (16 bytes per run), so a query can be refused with
`FetchMemoryExhausted` after its last batch was folded. That reservation and
the fold's reservations move to the merged series the evaluator reads, and
are released with them when the evaluation ends, or when the read fails; a
range query's selector-cache copies are charged on top of them. The distributed coordinator still holds every slice's runs until the
last slice answers before they are folded, and federation histogram runs are
merged whole as before, both unreserved until they are folded.

**Objects a discovery read skips.** The same reads also keep the id of every
series a decoded object held, matched or not, and charge 32 bytes per id to
the budget (`SEEN_SERIES_LEN` in `engine.rs`). The set only saves work, so
it never refuses a read. Its charge is admitted only while the whole budget,
every holder counted, stays at or under half its limit, so all seen sets
together hold at most half the budget: concurrent listings share that half
rather than each taking one. A refused charge counts no budget refusal and evicts
no cache: the set is emptied, its charge released, and every remaining object
is decoded. The set is also released when the listing's local fetch ends,
before any federated series join it. An object's catalog sections
are fetched in the same single GET as before, and its SERIES_IDS section is
decoded first. When every id in it was already seen, the rest of the catalog
is not decoded, because the object adds nothing: a series id is canonical
over its labels, so the matchers and a windowless erasure predicate give it
the same verdict in every object. The skip saves CPU, not requests or bytes.
A read over many objects that repeat the same series then decodes roughly
one catalog per object that introduces a new series. It does not help an
object that adds even one new series: that object's whole catalog is
decoded. Objects fetched concurrently can each be decoded before any of them
is recorded as seen. A skipped object adds nothing to the query's
`seriesMatched`, so on these reads it counts roughly the distinct matched
series rather than one per object that holds each.

## Endpoints (Prometheus compatibility subset)

- `POST/GET /api/v1/query` (params: query, time, timeout) instant.
- `POST/GET /api/v1/query_range` (query, start, end, step, timeout).
- `GET /api/v1/labels`, `/api/v1/label/{name}/values` (match[] optional,
  start/end optional): from snapshot SERIES_META label dictionaries, unioned
  across configured remote clusters when federation is on (see Cross-cluster
  federation).
- `GET/POST /api/v1/series` (match[] required, start/end): likewise unioned
  across remote clusters under federation.
- `GET /api/v1/status/buildinfo`: Ravel's own crate version under `version`,
  never a Prometheus version string. `revision` carries the build's git SHA
  when the build environment exported `RAVEL_GIT_SHA`, otherwise it is empty,
  as are `branch`, `buildUser`, `buildDate`, and `goVersion`.
- `GET /api/v1/metadata`: per-tenant metric type/help/unit metadata (ADR-0085
  decision 1), served from a per-process, per-tenant, on-demand cache over the
  catalog record at `t/<tenant_hash>/m/meta`, never a per-request object-store
  read. The tenant is resolved from the same bearer credential `/api/v1/labels`
  uses; a request with no resolvable tenant gets
  `{"status":"success","data":{}}` (the endpoint never `401`s). Response shape
  is Prometheus' own: `data` maps each family name to a length-1 array of
  `{type, help, unit}`, with `type` one of `counter`/`gauge`/`histogram`/
  `summary`/`unknown` and names in deterministic sorted order. The optional
  `metric=<name>` param filters to one family (an unknown name yields an empty
  object, still `200`) and `limit=<n>` caps the number of names. The cache fills
  on the first request for a tenant (one GET), serves within a 60 s refresh
  horizon from memory, and past the horizon serves the cached record
  immediately while one background refresh GET runs (stale-while-revalidate);
  cost is one GET per (queried tenant, horizon, query process). When no cache is
  attached the endpoint returns the empty object.
- All accept `min_commit_token`. Errors use the Prometheus JSON error
  envelope (`status:"error"`, `errorType`, `error`) with correct HTTP codes
  (400 bad_data, 422 unprocessable for unsupported constructs and for an
  RSEG or RLOG data object whose trailer declares a format version
  outside this build's reader window while the object's bytes match the
  content hash its catalog entry recorded (message `stored object version N
  is outside this build's reader window; it needs migration`, ADR-2708 D5a;
  the same trailer over bytes that do not match the recorded hash is corrupt
  data, 500), 500 internal
  for corrupt stored data, including a catalog object (commit, compaction or
  rewrite record, erasure request, HEAD, snapshot part or postings) whose
  stored bytes fail to decode at a format version this build covers, carry a
  format version below the lowest it supports, or leave an enum field unset
  (proto3's default 0<!-- pin-allow: not a default of this system: proto3 -->) where a value is required, an erasure request or
  rewrite record naming a signal this build does not know, a provisioning
  record that fails to decode, is misfiled, carries a corrupt shard-generation
  or format-floor history, or carries a format version below the lowest this
  build supports, a supersession chain of compaction or rewrite records that
  is cyclic, deeper than the resolver's fixed bound, or names a predecessor
  with a different input set, 503 unavailable for transient store failures
  other than a checksum mismatch, which answers 500 on a catalog read as on a
  segment fetch (the server puts only the catalog on the read CPU gate, and a
  decode job for a catalog snapshot part, postings or column-statistics object
  that panics or that the gate cancels at shutdown answers no error: the
  resolve falls back and the query still answers exactly), and for a catalog
  object (commit, compaction or rewrite record, erasure request, HEAD,
  snapshot part or postings) written in a format version above the highest
  this build reads or carrying an enum value above the highest it reads (a
  snapshot part entry level), or a provisioning record written in a format
  version above the highest this build reads, which a peer on a newer build
  can read during a rolling upgrade).
- Timestamps: Prometheus float seconds in, RFC3339 or float accepted like
  Prometheus; responses use float seconds with ms precision.
- `resultType`: `vector`, `matrix`, `scalar`, `string`. A top-level scalar
  or string result from `/api/v1/query_range` is rendered Prometheus-style
  as a `matrix` with one synthetic empty-labeled series repeating that
  value at every evaluated grid step (`ravel-promql`'s `eval_range`
  resolves it once; materializing the repetition is this HTTP layer's
  job, not the evaluator's). `/api/v1/query` (instant) can also return
  `matrix`, not just `vector`/`scalar`/`string`: when the top-level
  expression is itself a range vector (for example a bare subquery, or a
  range function nested inside an outer subquery), Prometheus renders
  `resultType: matrix`, and Ravel matches that. Such a matrix already
  carries its own per-series timestamps from the evaluator, so no grid
  repetition is synthesized.
- Matrix rendering (both `/api/v1/query_range` and an instant query that
  returns a matrix) carries native-histogram steps in a `histograms` array
  alongside the float `values` array, per element type per timestamp, using
  Prometheus' `[ts, {count, sum, buckets}]` encoding (ADR-0108); a
  float-only series omits `histograms` and a histogram-only series omits
  `values`. One exception on the instant endpoint: an instant query whose
  top-level expression is a range vector *carrying native histograms* (a bare
  histogram matrix selector such as `h[5m]`, or a subquery over histogram
  data) is not rendered as a matrix with dropped histograms; it returns a
  typed 422 `Unsupported` instead (ADR-0108 decision 8), because the instant
  matrix channel is float-only. Range queries render histogram matrices
  normally.

## Budgets (static config)

Per query: max segments touched (a cap on the one shared snapshot, not
per selector; `EngineConfig::default()` is 1024, ravel-server sets
`--max-segments` and derives 1,000,000, `DERIVED_MAX_SEGMENTS`, when it is
unset), max concurrent GETs (8, applied both across selectors and across
one selector's own segments), max matched series and max samples
(ravel-server's `--max-series` and `--max-samples`, default
`DEFAULT_MAX_SERIES` 10,000 <!-- pin: server:--max-series --> and `DEFAULT_MAX_SAMPLES` 10,000,000 <!-- pin: server:--max-samples --> when
unset, resolved in `resolve_performance_defaults`), max range-evaluation
points per query (11,000, matching the Prometheus
resolution limit), wall deadline (server maximum
`--gc-max-query-duration`, default 660 s<!-- pin: server:--gc-max-query-duration -->; `EngineConfig::default()` is 30 s). The `timeout` param can only lower the deadline: values above the
server maximum are clamped to it. Exceeding a budget returns a
Prometheus-style error, never a partial silent result.

The series and samples caps are counts: they bound the plan's width, not
its bytes. The bytes a query holds are bounded by the memory budget
(ADR-1170), which fetch reservations and selector-cache entries are
charged to. The float series of every selector are folded into one
accumulator and checked against both caps (`ScalarFold` in
`crates/ravel-query/src/engine/sample_fold.rs`; see the fold step under
"Flow" above), so a multi-selector query shares one budget rather than
granting each selector its own; histogram series are folded and checked
per selector (`HistogramFold`). Over a cap the query is
refused with `query matched N series, exceeding the limit of M` (or the
samples form), answered as HTTP 422 with `errorType` `execution`. Both
flags are process-wide and have no limits-file key: `[defaults]` and
`[tenants.<id>]` promise per-tenant scope, and per-tenant query limits
are not enforced today. `--max-samples` also sets the selector-cache cap
described above (`2 * max_samples * 16` bytes, 320,000,000 at the
default), which startup logs as `selector_cache_max_bytes`.

Neither flag moves the per-slice caps a coordinator applies to a
distributed query's worker responses. `MAX_SLICE_RESPONSE_BYTES`
(230,331,648 wire bytes, sized from `DEFAULT_MAX_SAMPLES`) and
`MAX_SLICE_RESPONSE_FRAMES` (1,048,576) in
`crates/ravel-query/src/distrib/codec.rs` are compiled in, and
`slice_byte_cap` ignores the configuration. A distributed query on a
server raised above the defaults can therefore be refused for a slice's
wire size (`slice returned N response frame wire bytes, exceeding the
per-slice limit of ...`) before it reaches the configured samples cap.
A single-process query is bounded by the flags alone.

### Budgets under distributed fan-out (ADR-0071)

A distributed query dispatches the query's **whole** budget to every slice,
not a `budget / slice_count` share. Segment bytes are not spread evenly over
ingest shards, so a share would fail a skewed query that is under its own
total. What enforces the query budget is the coordinator's incremental
re-check over the folded per-slice accounting, which it performs as each
slice's summary arrives. The worst-case scan in flight before that fold trips
is bounded by `slice_count` times the budget plus what each slice overshoots
it by, and each worker also stops at its own limit. A metrics slice checks its
limit after each merged segment and overshoots by up to `promql_fetch_fanout`
segments and one second read
([How a worker reads a metrics slice](#how-a-worker-reads-a-metrics-slice)).

Every worker clamps the budget it receives to its own `EngineConfig`: the
effective byte limit for a slice is `min(wire, own max_bytes_scanned)`, and
the wire sentinel `0` (or an absent budget message) means the caller names no
cap, which resolves to the worker's own limit rather than to unlimited.
That clamp is per SLICE, not per worker: rendezvous routing can place several
of one query's slices on the same worker, each authorized for the full clamped
budget independently, so one worker can scan up to slices-per-worker times its
configured `max_bytes_scanned` for a single query. The per-query total is
bounded by the coordinator on the folded figures; size a worker from the
product rather than from the configured value alone. On the resolve scope (cross-cluster federation, where the
remote resolves its own snapshot and nothing downstream re-checks on its
behalf) the worker additionally enforces its own `max_series` and
`max_samples` over the slice result. An intra-cluster pinned slice that
returns raw runs is exempt from those two, because its counts fold at the
coordinator. One that answers an aggregation pushdown returns no samples to
fold, so it enforces both at `min(wire, own)` (see "Worker-side aggregation
pushdown").

A worker's budget refusal keeps its type end to end: the coordinator turns it
back into `TooManyBytesScanned`, `TooManySeries`, `TooManySamples`, or
`TooManySegments`, or into `FetchMemoryExhausted` with the class the worker's
budget reported (its ledger's limit, or its host-memory gate), so it renders
as the same 422 a local refusal does, with the worker's own budget message
(ADR-2633 section 5). A 503 means the fan-out itself failed, never that one
of the query caps (bytes, series, samples, requests) was hit and never that a
worker was out of fetch memory.

That holds on the cross-cluster path too. A remote answering `BudgetExceeded`
refused the query under its own caps (its wire-budget clamp, or the
`max_series`/`max_samples` a resolve-scope slice enforces over its own
result) or its own memory budget, so the coordinator renders it as the same
typed 422, not as the `Federation` error it redacts to 503. A refusal is told
apart from a fan-out
failure by the wire status code, which only a remote that answered can set: a
remote that was unreachable or timed out produces no status at all and keeps
the retryable 503. The remote's message text selects only which cap is
reported, and a message matching no known cap falls back to 503 rather than
naming a cap that may not be the one that was hit.

On the Flight SQL lane (`DistributedScanExec`, ADR-0071's SQL slice
amendment), each slice ticket carries the coordinator's effective byte,
request and segment limits; Flight carries no request budget, so these are the
coordinator's configured ceilings. The worker runs the slice under
`min(ticket, own)` for bytes and requests, each checked once per completed
fetch against the store bytes and store requests that slice's own fetches
charged (a fresh accounting handle per slice). The segment limit is carried
and clamped but checked only by the coordinator's resolve, over the whole
snapshot. The worker's own per-partition `max_series` applies to the slice
and counts every series of a segment, because a slice carries no matchers.
The coordinator adds each worker batch's decoded in-memory size
(`RecordBatch::get_array_memory_size`, not wire or store bytes) to the query's
scan accounting and refuses once that total, summed over all slices, passes
the byte limit. Nothing sums store requests across slices, so the request
limit binds each slice alone. The sample cap stays on the coordinator's dedup,
and the slice's memory comes from the worker's own query pool. A worker's
refusal under one of these caps reaches the client with the worker's status
and message, and the slice is neither re-dispatched nor read on the
coordinator (see "The metrics SQL lane's failure sequence").

### Process-wide memory budget (ADR-1170)

`ravel-server` in `all`, `query` and `maintain` mode derives one process-wide
ceiling, `memory_budget_bytes`, at startup. A `--mode gateway` process serves
no query and runs no fold, so it derives none: its budget and remainder read
`u64::MAX` with source `not-applicable`, no overhead reserve is subtracted,
each cache ceiling is its explicit flag or else `0`, and the startup refusal
below does not apply. The derived budget starts from `MemTotal`, or from the
smallest finite memory limit on the process's own cgroup or any ancestor it
can see, and is lowered by available memory when there is no limit or the
limit is shared with other processes
(docs/guides/operations/configuration.md, "Process memory budget"). It is
that memory minus an overhead reserve for the allocator, thread
stacks, the ingest buffer, and everything outside this accounting. The
reserve is a quarter of the memory, at most 2 GiB (so 2 GiB from 8 GiB of
memory up), but never less than what the mode holds outside the budget (a
256 MiB baseline, plus the `--max-ingest-buffer-bytes` ceiling in
`--mode all`), even where that is more than 2 GiB. A derived budget below 256 MiB refuses to start (ADR-1170's
2026-10-05 small-host reserve amendment). It is
`u64::MAX` (unlimited, source `fallback`) when memory cannot be read, never
`0`: "we could not measure the host" means no trustworthy ceiling can be
derived, which is unlimited, not the tightest possible ceiling (see
ADR-1170's 2026-09-07 amendment). A `0` budget here would build a
`MemoryBudget::new(0)` that refuses every real reservation while a no-op
query still answers, so the process looks healthy and then fails every
non-trivial query permanently.

Two things are carved from `memory_budget_bytes`, not from raw effective
memory: the fetcher (RSEG) read cache takes 25%, or 24% when `--store` is
`s3` and the `--s3-endpoint` is loopback (logged with the source
`budget-carve-loopback`; ADR-2023 decision 3 as amended for ADR-2677
decision 7), and the catalog byte cache takes a separate 5%. Rebasing both onto the budget instead of raw memory
keeps the percentages meaningful once the reserve is subtracted; deriving
25% of raw `MemTotal` on a host that is mostly cgroup-limited would size the
cache against memory the process can never actually use. Neither percentage
is taken on the unmeasured-memory path: a share of an unknown total is not a
number, so when memory cannot be read each cache falls back to a flat
compiled-in 256 MiB (`268435456`) rather than carving from the `u64::MAX`
budget above. An explicit `--cache-max-bytes` bounds the fetcher cache and an
explicit `--catalog-cache-max-bytes` bounds the catalog byte cache, each on
either path; neither flag reaches the other cache. The column-statistics
cache is the third hard carve: 2% of the budget
(`--column-stats-cache-max-bytes` overrides it), and a flat 64 MiB when
memory cannot be read. The catalog's process-wide record-cache budget is not
a carve: 2% of the budget, never below 90,000,000 bytes, and 10% of a budget
below 900,000,000 bytes (`--catalog-record-cache-max-bytes` overrides it), and
none when memory cannot be read; the record caches reserve the bytes they hold
on the shared accountant below, up to that budget, and decline an entry that
does not fit (ADR-3513, the record-cache charge amendment). Whatever remains
after the three carves (`memory_budget_bytes` minus the sum of the three
resolved hard carves)
sizes a single shared `ravel_memory::MemoryBudget`
accountant, one instance per process, that the SQL executor's per-tenant
memory accountants and the PromQL engine's RSEG and RLOG fetchers all reserve
against. Startup **refuses** to start, rather
than silently clamping, when the three resolved hard carves together leave no
strictly positive remainder of `memory_budget_bytes` -- caps at or above the
budget, not only strictly above it (see ADR-1170's 2026-09-07 amendment): a
remainder of exactly `0` is exactly as unusable as a negative one, since it
builds the same refuse-everything `MemoryBudget::new(0)`. A typed
`MemoryBudgetExceeded` error names every figure so the fix is in the error
message: lower `--cache-max-bytes`, `--catalog-cache-max-bytes` or
`--column-stats-cache-max-bytes`, or raise the host's available memory. A
separate refusal, `RecordCacheBudgetAboveRemainder`, stops an explicit
`--catalog-record-cache-max-bytes` above that remainder, since the record
caches could never charge it in full; it names the flag and the remainder.
A `0`-byte `memory_budget_bytes` reaching this
check at all is only possible through an explicit `--memory-budget-bytes 0`
today: a *derived* budget that small already refuses earlier, at startup,
with the separate `MemoryBudgetBelowMinimum` error below the 256 MiB minimum
(see above). Against an explicit `0`, the message says so instead: no
`--cache-max-bytes` value can satisfy the check (the hard caps are
non-negative byte counts, so their sum can never go below `0`), and the fix
is `--memory-budget-bytes` above `0`, or leaving it unset to derive the
budget from the host's memory.

`--disable-cache` is outside that check entirely. It builds none of the
three caches, so no resolved ceiling holds any memory: the hard-caps figure
is `0` regardless of `--cache-max-bytes`, `--catalog-cache-max-bytes` and
`--column-stats-cache-max-bytes`, the
remainder is the whole budget, and
startup never refuses. That is what keeps the flag usable as the remedy the
caching guide names it as, and it is the one path that can start with a
derived budget (and so a remainder) below the 256 MiB minimum, including
exactly `0`: `--disable-cache` is also exempt from the `MemoryBudgetBelowMinimum`
refusal described above, so a container too small to clear that minimum still
starts under it. Startup logs a WARN there rather than refusing, because such
a process still ingests; every query that reserves memory is refused for as
long as it runs that way.

This derivation runs once, at process startup, from the host profile
observed at that moment. There is no runtime budget re-derivation: the
ceiling never grows to match a host whose memory changed, and a reservation
refused against it is never retried against a larger budget computed later.
What a breach does depends on which of the two reservation paths took it.
`try_reserve` is fallible: a reservation that would push the counter past the
ceiling is refused and the caller handles the error. DataFusion's own memory
pool `grow` is infallible and maps onto `reserve_unchecked`, which adds to
the counter without checking it against the ceiling, so that path can
allocate past the budget before the next `try_reserve` reports the breach;
what bounds it is the overhead reserve, not a refusal. If the container's
cgroup limit changes while the process is running, the process does not
notice; only a restart re-derives the budget.

The ceiling is process-wide, not per-tenant, so a breach cascades across
tenants: once any one tenant's infallible `grow` (DataFusion's own memory
pool, adapted onto the same counter) pushes the shared counter above the
ceiling, every OTHER tenant's next reservation -- including a 1-byte one --
is also refused, until the first tenant releases enough for the counter to
fall back under the ceiling. This is faithful to the design (one shared
counter, one infallible `grow` path), not a separate defect; see ADR-1170's
2026-09-07 amendment for the full mechanism and its acceptance-measurement
consequence.

The `/metrics` endpoint exposes the budget's current state as three gauges,
unconditionally in every mode: `ravel_memory_budget_bytes`,
`ravel_memory_reserved_bytes{component="sql"|"fetch"}`
(bytes currently reserved against the budget, split by which side reserved
them), and `ravel_memory_handoff_overlap_bytes` (how many of the fetch share's
bytes went through the read cache, an upper bound on what its own cap counts
too, defined below).

`ravel_memory_budget_bytes` is the ceiling of the shared accountant, which is
the POST-carve remainder: the startup log's `memory_remainder_bytes`, not the
`memory_budget_bytes` it is named after. Both figures appear in that log, and
on the 30 GiB reference host they differ by the three hard carves,
9,620,726,742 bytes (about 9.6 GB, the log's `memory_hard_caps_bytes`), so
a dashboard comparing the gauge against the pre-carve line will find bytes it
cannot account for.
The gauge reads `u64::MAX` (unlimited) on the fallback path, which is any host
where memory could not be read, whatever `--cache-max-bytes` was set to: that
clamp keys off the budget's source alone, so an explicit cap on an unmeasured
host still renders unlimited here while the real ceiling behind it is
`u64::MAX` minus the three cache caps; the record caches charge the
accountant for what they hold, up to `--catalog-record-cache-max-bytes`
when it is set (that budget has no default when memory could not be read).
It also reads `u64::MAX` on every
`--mode gateway` process, which derives no budget, so a panel that takes the
maximum across pods filters on `mode!="gateway"`.

The PromQL engine's fetchers, the SQL path's fetchers and the SQL executor
share this one budget (see
"Fetch-layer memory reservations" above), and the two `component` samples
split its reserved total without double-counting. `component="fetch"` is
`MemoryBudget::fetch_reserved()`, the bytes held by live `Reservation` guards
(the RAII `reserve` API: fetched buffers, plus the decoded catalog output
described under "Decoded output" above, plus the entry id sets the on-demand
fold's outcome comparison holds until it answers). `component="sql"` is
`MemoryBudget::sql_reserved()`, the reserved total minus the fetch share,
which is what the SQL executor's per-tenant accountants hold through the raw
`try_reserve`/`reserve_unchecked`/`release` API. The two counters are separate
atomics: `reserve` adds to the total before the fetch share, and a dropped
`Reservation` clears the fetch share before the total, so the counters never
hold a state that puts the sql figure below SQL's share. The two samples sum to
the budget's reserved total when no reservation is changing. During a change
the sql figure may briefly over-read by at most the size of the reservation in
flight, and because a scrape reads the two counters with separate loads, a
reservation made or dropped between them can also make one reading low by its
size. A PromQL or SQL fetch that needs more than the budget's remainder fails
with `FetchMemoryExhausted`, which both HTTP APIs answer as 422 with the
budget's own message, the same status the SQL memory pool's own refusal,
`ResourcesExhausted`, takes (ADR-2633 section 5; ADR-1170 had these at
503); the refused query holds no reservation afterwards, so the next query is
admitted against the same remainder as before.

DataFusion 55.2 runs most grouped aggregates on its migrated streams
(`PartialHashAggregateStream`, `FinalHashAggregateStream`,
`SingleHashAggregateStream` and their ordered and partial-reduce variants).
Each keeps its materialized output reserved in the SQL query memory pool
(`TenantDelegatingPool`) while it cuts `batch_size` slices from it, but the
final and single-stage streams resize that reservation to zero as they return
the last slice, which still points into the output buffers. For a final or
single-stage stream that cannot spill, the pool holds that last release on
the query, tenant and process budgets until the stream's consumer unregisters;
every other shrink of a migrated stream is forwarded at once
(`crates/ravel-sql/tests/aggregate_emit_reservation.rs`). The ordered partial
stream also resizes to zero before its last batch and is not held: its state
covers only the groups still open under the input order, and an exchange
reserves what it buffers of the output. The partial-reduce stream never runs
here, because DataFusion skips it under a pool that reports a finite limit.

The migrated streams grow their reservation only after `aggregate_batch` has
grown the group table and the accumulator `Vec`s, and ask for less than
those allocations hold, so the pool charges a consumer named
`PartialHashAggregateStream[..]`, `FinalHashAggregateStream[..]` or
`SingleHashAggregateStream[..]` ahead of what it asks for
(`SqlConfig::aggregate_reserve_ahead`). Every grow and shrink
is charged at 1.25 times the bytes asked on the query, tenant and process
budgets, so a query's peak intermediate bytes and its ceiling checks read
the charged figure. The pool also reserves, on the process budget alone, an
envelope for a building stream's next step, sized from the query's
aggregate layout. The last physical optimizer rule of every SQL session
derives an `AggregateProfile` from the final plan's grouped `AggregateExec`
nodes (`ravel_sql::plan_aggregate_profile`) and sets it on the pool, so SQL,
Flight SQL and ES|QL plans all carry one before they execute: the group
table's entry size (16 bytes for a primitive or multi-column key, 32 for a
single `Utf8View`/`BinaryView` key), `W`, the per-group bytes of every `Vec`
that grows with the group count (key columns and accumulator state: 8 for
`COUNT`, 16 and 1 (an `i128` sum and a seen flag) for Ravel's checked integer
`SUM`, the return type's width for any other `SUM` and for `MIN` and `MAX`
over a primitive type, 24 for Ravel's exact `AVG`, 16 for DataFusion's float `AVG`), and `w_max`, the widest of them. Any other
key or accumulator (a single `Utf8` or `Boolean` key, a row-format key, a
`DISTINCT` aggregate, an accumulator without a groups form) makes the
profile `Unknown`, and across several aggregates `Unknown` wins, else the
largest `w_max / W`. Each grow is matched on its own size, within 3%, to
the predicted table steps `7/8 x 2^k x entry_size` and `Vec` steps
`2^k x W`; a match records the stream's largest table step `J_t` or `Vec`
step `J_v` so far (both, when it matches both), so a per-batch grow that
lands on a low rung does not lower either, and a grow off both is per-batch
growth. While a stream builds, until its first shrink, the envelope is 2.43
times its asked size while that is under 8 MiB, else the smaller of that
and the larger of `5.0 x J_t` (4.9 for 32-byte entries) and
`2.1 x J_v x (1 + w_max / W)`. Under an `Unknown` profile, with no profile,
or before the stream has made a step of either ladder, the second term is 5
times its largest single grow. A profile also records whether the group
table and every `Vec` in `W` report their bytes by capacity (true for
primitive and multi-column keys, false for the single string-view key map,
which counts its views by length). When they do, each holds between one and
two times the live groups, which bounds its share of the asked size `S`, and
the envelope from 8 MiB is also capped at the larger of
`16/7 x (s + 1) x (2S / (W + 2s) + 12) + 16` (the next table block, `s` the
entry size) and `(S + 12s) x 2(W + w_max) / (2W + s)` (the next `Vec`
transient). That cap matters when the two ladders coincide: a q33-shaped
layout (16-byte entries, `W` 56) has table steps `14 x 2^k` and `Vec` steps
`56 x 2^j`, every grow matches both and the ladder term reads 5 times the
largest grow, while the cap reads `1.125 x (S + 192)`. Only the largest `min(available parallelism,
SQL partition count)` envelopes on a budget are reserved, and none is in a
query or tenant figure; `ravel_sql::sql_memory_aggregate_envelope_bytes()`
returns the bytes they hold across the process, and no metric renders it
yet. A grow whose envelope the process budget cannot hold is refused with
`ResourcesExhausted` before it is charged. `AggregateReserveAhead::DEFAULT`
carries the factor and the envelope; `AggregateReserveAhead::OFF` charges
every consumer one to one with no envelope. ADR-1170's reserve-ahead
amendments have the derivation;
`crates/ravel-sql/tests/group_by_reservation_lag.rs` measures what live
memory still leads the charge by, before a stream's first reservation and
while it emits.

Those slices share the materialized batch's buffers, and
`RecordBatch::get_array_memory_size` reports every buffer an array
references in full, so each slice reports the size of the whole output. A
round-robin `RepartitionExec` passes a `batch_size`-row slice on as it is
(its coalescer's large-batch bypass emits a batch of more than half a
`batch_size` unchanged) and reserves that figure for every batch it
buffers; a `SortExec` (its TopK included) and a `SortPreservingMergeExec`
size each input batch with `get_record_batch_memory_size`, which counts
each buffer the batch references once, in full, and sum it over the
batches they hold. With `n` slices in flight at the exchange the pool is
charged `n` times the aggregate's output, and when the charge exceeds the
pool the exchange asks to spill, which a session without spill refuses: a
plan whose live bytes fit the pool several times over is answered with
"the query memory pool is full and spill is disabled" (upstream
apache/datafusion#24704). The session's `CompactSlices` physical optimizer
rule (`crates/ravel-sql/src/compact_slices.rs`, registered last in
`build_session`) places a `CompactSlicesExec` directly above every
`AggregateExec` whose output reaches a round-robin `RepartitionExec`, a
`SortExec` or a `SortPreservingMergeExec`, looking through the
`ProjectionExec`, `FilterExec` and `CoalescePartitionsExec` nodes between
them, and above nothing else; an aggregate feeding the plan root or another
aggregate is left alone. The left (build) input of a `NestedLoopJoinExec` or
a `CrossJoinExec` counts as such a consumer, since both collect it and
reserve `get_array_memory_size` per batch, while a `HashJoinExec`'s build
counter charges a shared buffer once and gets no exec. A hash or range `RepartitionExec` is left out for
a narrower reason than owning its buffers: `partition_grouped_take` does
one `take` over the input batch and slices the result per partition, and
`take` reuses a Utf8View or Dictionary column's data buffers, so its pieces
still reference the aggregate's whole buffers. What bounds the charge there
is the exchange's coalescer, which copies a piece of at most half a
`batch_size` into buffers of its own. The over-count survives a larger
piece (two partitions, or skewed keys), `preserve_order`, and unbounded
input, which run without a coalescer; that gap is accepted. The exec has
one child and its input's partitioning and distribution; without the TopK
pre-filter below it passes every row through in order and reports its
input's ordering and statistics. Its stream measures the bytes each batch's rows reference,
into nested columns (a List's child range, a Dictionary's keys slice plus
each distinct value its keys point at, once, a Struct's sliced children, a
byte-view column's referenced data), copies each batch whose charge is more
than twice that figure into new buffers that hold the bytes its rows
reference (`concat` with an empty array for a plain column, `gc` for a
byte-view column, a cast to the value type and back for a Dictionary
column, offsets rebuilt over the compacted child for a List column), and
passes every other batch through untouched, so a batch that already owns
its buffers costs one walk over its buffers and no copy. A Dictionary whose
value type has no per-value size in the measurement (a Boolean, List or
Map, for example) counts its values in full. `concat` through a Map or
FixedSizeList copies exactly the rows of a plain child but keeps a
byte-view or Dictionary child's buffers whole; such a column stays correct
and is charged above its rows. A Dictionary whose value type arrow's cast cannot pack (Boolean, List, Map
and others: the cast errors), or whose values hold a null, is copied by
`concat` instead and keeps its values whole unless
`should_merge_dictionary_values` merges them, which it never does for a
Boolean, List or Map value type. The measurement's fallback over-counts a
ListView, LargeListView, RunEndEncoded or Union column, so a batch carrying
one tends to pass through uncopied; its values stay correct.
The cost is one copy of each aggregate output that feeds an exchange or a
sort; `ravel-cli sql explain` shows the operator and its `--analyze` mode the
operator's `copied_bytes` (the referenced bytes of the batches it copied),
`compacted_batches` and `passed_through_batches` metrics. The regression test
(`crates/ravel-sql/tests/compact_slices.rs`) pins the repartition edge on
the q29 shape (`HAVING ... ORDER BY count DESC LIMIT` over a
single-partition final aggregate fanned back out to 4 partitions, 20,000
groups in 79 `batch_size`-row slices): without the exec the peak is 6.0x
the aggregate's output, with it 2.2x, every column of the output is the
same on both sides, and at a pool of 4x the output (8,844,276 bytes) the
run without the exec is refused with the spill-disabled error and the run
with it answers. The sort and merge edges are pinned by placement (the
rule's unit tests).

Under a TopK the exec copies less. When the nearest consumer above it is a
`SortExec` with `fetch = k`, reached through `ProjectionExec`s that pass the
sort keys as bare columns and a `CoalescePartitionsExec` with no fetch, the
rule hands the exec the sort's ordering and `k`
(`CompactSlicesExec::with_topk`). Each batch of more than `k` rows is then
cut to its own top `k` rows by that ordering before it is compacted, ranked
as the full sort ranks them (floats in total order, `-0.0` below `0.0`). A
row outside its batch's top `k` cannot be in the full sort's first `k` rows,
so wherever the TopK returns those rows the answer is the same, except that
at a tie on the k-th value the tied row that survives may differ, as SQL
allows. DataFusion 55's TopK does not always return them: over a float sort
key holding both `0.0` and `-0.0`, its dynamic filter compares with
`-0.0 = 0.0` while its heap ranks `-0.0` below `0.0`, so it can drop a row
that ranks ahead of its boundary only by its zero's sign, and the answer
depends on how its input is cut into batches. That holds with or without the
pre-filter, which on such input can change which wrong row is returned
(`datafusions_topk_misses_the_full_sorts_first_row_over_both_zero_signs`).
The plan shows `topk=[...], fetch=k` on the exec, and its
`topk_dropped_rows` metric counts the rows cut. Because the exec then drops
all but `k` rows of each batch and reorders the rows it keeps, it
reports a cardinality that can only shrink, no maintained input order and no
output ordering, and an inexact row count of at most `k` times its estimated
input batches (`ceil(rows / batch_size)` plus one per extra partition), which
`EXPLAIN` with `datafusion.explain.show_statistics` prints on its line
(`the_topk_prefilter_reports_fewer_rows_and_no_order`,
`explain_shows_the_prefilters_bounded_row_count`). This is pinned by
`the_topk_prefilter_engages_only_under_a_topk_through_projections`,
`prop_topk_prefilter_keeps_the_topk_answer` and
`the_q34_shape_plans_the_topk_prefilter_and_answers_the_same`.

`AggregateExec::execute_typed` still falls back to the legacy
`GroupedHashAggregateStream` for every shape it has not migrated: a
single-stage aggregate that carries a limit, such as `SELECT DISTINCT ...
LIMIT` with one SQL partition (`--sql-partition-count 1`); a single-stage
aggregate over input ordered on all or part of the group key; the partial
stage that expands a `GROUPING SETS`, `ROLLUP` or `CUBE`; and a
partial-reduce stage, because the pool always reports a finite limit. That
stream shrinks its reservation when it emits, while the emitted batch still
holds those bytes, so releasing them would let other
queries be granted memory that is still live. For that stream only, the pool
holds the bytes it releases instead of returning them to the budgets. The
held bytes stay charged and count toward every ceiling, a later grow by the
same aggregate is served from them first, and they are released when the
aggregate's stream is dropped. The hold is chosen per stream, from the
consumer name DataFusion gives the legacy stream and its spill flag: it
applies to a legacy aggregate whose memory consumer DataFusion marks as
unable to spill: a final or single-stage aggregate on a statement that runs
without spill, or one whose input is fully sorted on the group key. A
partial aggregate is never held, because it emits early into the exchange
that feeds the final aggregate and that exchange reserves what it buffers. A
final aggregate that can spill is not held either, because its shrink can
follow a spill to disk, which frees the memory. So on a deployment that runs
with `--sql-spill-dir`, a legacy final aggregate over an unordered group key
is built spillable and still hands its live bytes back to the pool at emit:
the hold does not cover it, and the over-release remains for those
statements. `ravel_sql::sql_memory_held_bytes()` returns the bytes held
across the process; no metric renders it yet. The hold can be removed once
Ravel runs a DataFusion release whose `execute_typed` no longer falls back to
the legacy stream; upstream tracks that removal as apache/datafusion#25902,
under the stream-split epic apache/datafusion#22710.

The hold over-charges. From the aggregate's first shrink until its stream is
dropped, its bytes stay charged while a downstream operator, for example a
Sort over the aggregate's output, also reserves the emitted batches it is
handed. A statement that fits under `max_query_bytes` without the hold can
therefore be refused with 422 `ResourcesExhausted`. The extra charge is
bounded by the aggregate's own peak: a held aggregate stays charged at the
largest reservation it has held, never more, because a later grow is served
from the hold first. The sizing guidance for `--sql-max-query-bytes` is
unchanged. On DataFusion 54.1, when every grouped aggregate ran on the legacy
stream, the reservation-lag matrix
(`crates/ravel-sql/tests/group_by_reservation_lag.rs`, where result batches
are dropped as they arrive) read peak reserved bytes with the hold on
-11.6% to +15.9% from a run with it off, no more than the 16.7% spread the
runs with it on show among themselves (303.1 to 353.7 MiB for one
configuration). A statement whose aggregate output is reserved downstream was
not measured, and that is where the extra charge appears.

`ravel_memory_handoff_overlap_bytes` is `MemoryBudget::handoff_overlap()`:
the summed sizes of live fetch reservations that a fetcher marked handed off
because the bytes they cover go through the read cache. Whenever a cache is
configured the fetchers mark every hit and every miss, whether or not the cache
admitted the missed bytes (`SegmentFetcher::ensure_ranges` marks the whole
batch; the RLOG whole-object path marks both its `Source::Cache` and
`Source::Upstream` arms), so this is an upper bound on the bytes the cache's own
byte cap counts alongside the fetch share, over by any miss the cache declined.
Each marked reservation counts at its full size from the mark until the
reservation drops; a cache eviction in between does not lower it.
It is a subset of `component="fetch"`, not an addition to the reserved total,
and it reads `0` when no read cache is configured.

### Catalog resolve GET concurrency

Before a query can fetch a single segment, the catalog must resolve which
segments exist for the requested tenant, signal, and time range:
`Catalog::resolve_impl` lists shard-hour prefixes and then GETs the
commit/compaction records those listings name. This is a separate phase
from, and a separate knob from, the fetch-phase `GetLimiter` described
below: resolve happens first and touches catalog metadata, fetch happens
second and touches segment data.

Two limits bound these requests, and a resolve request holds a permit of
each (ADR-1733 decision 1).

`CatalogConfig::resolve_prefix_concurrency` bounds how many of them may be
in flight under one key prefix, whatever else the process is doing. A
request's prefix is its key's parent path, so a commit record is bounded by
its shard-hour commit prefix, a snapshot's parts by the one `snap/`
directory they share, its postings and column stats by their `idx/`
directory, and a LIST by the prefix it lists (the keying is stated below and
amended on ADR-1733). It defaults to 128<!-- pin: const:catalog.resolve_prefix_concurrency -->, the figure measured below, and has
no CLI flag:
it is a property of what one S3 prefix sustains, not of the host. Its
semaphores are created on first use for a prefix and dropped once no
request holds one, so a resolve over many shard-hours does not leave a
semaphore per prefix resident.

`CatalogConfig::resolve_get_concurrency` is the per-process ceiling across
every prefix and every concurrent resolve. It is rejected at construction
time (a typed `CatalogError::InvalidConfig`, never a silent clamp to 1) if
configured to `0`, since a zero-permit semaphore would deadlock every
resolve, or above `MAX_RESOLVE_GET_CONCURRENCY` (4096), because nothing past
that is a sane operator value: at roughly 30 ms per round it is about
136,000 GET/s, twenty-five times S3's per-prefix guidance, so a larger
number is a typo, not a setting. Tokio's own ceiling
(`Semaphore::MAX_PERMITS`, `usize::MAX >> 3`) is far above it and is not what
the bound exists for. `ravel-server` exposes it as
`--catalog-resolve-concurrency` and derives it from the process's query
concurrency when the flag is unset; see
[the configuration guide](guides/operations/configuration.md#per-query-budgets).
Unset in any other caller, `CatalogConfig`'s own default applies, which is
the per-prefix bound.

The default comes from measuring against real S3 on a
10,000-record unsealed tail (one cold resolve each; every level below
issues the same 10,001 GETs and 13 LISTs, so the difference is entirely
concurrency, not request count):

| Concurrency | Wall time |
|---|---|
| 16  | 23.157s |
| 64  | 4.374s  |
| 128 | 2.341s  |

The basis for 128: a measured S3 GET round trip of about 30ms means 128
requests in flight sustain roughly 128 / 0.030s ~= 4,300 GET/s, comfortably
under S3's published guidance of about 5,500 GET/s per prefix. That guidance
is per prefix, which is what this bound is stated against: every request this
phase issues is bounded by the prefix it lands on, a commit record by its
`m/c/<shard>/<hour>/` prefix, a snapshot's parts by the one `snap/` directory
they share, its postings and column stats by their `idx/` directory, and a
LIST by the prefix it lists.

128 is what one prefix sustains, so it is where the per-prefix bound sits
and where the per-process ceiling starts. `ravel-server` builds exactly one
`Catalog` and shares it (an `Arc` clone per request, one underlying
`request_semaphore`), so N concurrent queries share that one ceiling: the
process never exceeds it, and no single prefix exceeds 128 however high it is
set. The ceiling scales with the queries the process admits rather than
staying at one prefix's worth, because N concurrent queries usually resolve
over N different shard-hours and would otherwise serialize behind a bound
sized for one.

### GET concurrency (ADR-1195)

The "max concurrent GETs (8, ...)" figure above is the ceiling for the
fetchers one `QueryEngine` owns, not a per-selector one. Inside an engine the
RSEG `SegmentFetcher`, RLOG's `LogSegmentFetcher` (both its own whole-object
funnel and the `BlockRangeFetcher` it delegates to above the block-range
threshold), and the RSPAN `SpanSegmentFetcher` draw their GET permits from
one shared `ravel_query::GetLimiter`, an `Arc`-based wrapper over a
`tokio::Semaphore`. `QueryEngine::new` builds this limiter once and hands
the same `Arc` to the fetchers it owns; `QueryEngine::with_get_limiter`
replaces it on all of them at once, so a process can share one ceiling
across several engines.

Every RLOG GET a `LogSegmentFetcher` issues takes a permit, on both paths.
The fetcher holds its own `GetLimiter` for its whole-object funnel
(`fetch_accounted` and `whole_object_bytes`, taken by every object at or
below the block-range threshold) in addition to the one it hands to its
internal `BlockRangeFetcher`; `with_get_limiter` sets both to the same
`Arc`, and `with_block_range` re-applies the fetcher's current limiter to a
replacement `BlockRangeFetcher` so builder order cannot drop it. For a
standalone fetcher (one that no `QueryEngine` owns), `with_max_concurrent_gets(n)`
builds exactly this dual-path arrangement itself: one private `GetLimiter` of
`n` permits, shared by the whole-object and block-range paths, bounding both
until a later `with_get_limiter` call replaces it. Which limiter that is
depends on who built the fetcher: the RLOG fetcher a `QueryEngine` owns
draws from the engine's shared limiter, sized by `store_get_concurrency()`;
a standalone one keeps its private limiter until `with_get_limiter` replaces
it. `ravel-server` makes that replacement on every fetcher it builds,
including the standalone RLOG fetcher of its SQL path (`build_sql_state`),
so inside the server process every RLOG GET, whole-object or ranged, draws
from the one process-wide limiter described next. The stock ClickBench path
runs through that SQL fetcher and is therefore bounded by
`--store-get-concurrency`.

A `SpanSegmentFetcher` constructed directly gets a private limiter sized to
the fetcher module's default concurrent-GET constant, unless
`with_get_limiter` wires it to the shared one instead.

The ceiling is process-wide, not per engine: `ravel-server` builds exactly
one `Arc<GetLimiter>` where it assembles its shared state and hands that same
`Arc` to every fetcher- and engine-construction site in the process (the
PromQL query path, the SQL executor's three fetchers, the distributed
fragment path, cache warming, exemplars, and alerting), via `with_get_limiter`
on each. No fetcher in the server process owns a private limiter.

`EngineConfig::fetch_concurrency` remains the legacy uniform knob: a bare
`EngineConfig::default()` (or any config that leaves the three knobs below
unset) resolves each of them to it. Because the fetchers draw on one
process-wide limiter, the in-flight GET ceiling is one value for the process,
not that value per fetcher. Three `Option<usize>` overrides on `EngineConfig`
take precedence over it when set, each resolved through a same-named accessor
method:

- `store_get_concurrency` / `store_get_concurrency()` -- the resolved
  permit count for the one shared `GetLimiter` described above.
- `sql_partition_count` / `sql_partition_count()` -- DataFusion
  `target_partitions`, read at `crates/ravel-sql/src/session.rs`. A statement
  the aggregate partition rule raises reads the aggregate count instead (see
  [the aggregate partition count](#the-aggregate-partition-count)
  below).
- `promql_fetch_fanout` / `promql_fetch_fanout()` -- the `buffer_unordered`
  fan-out width PromQL's per-selector fetch streams use, and the number of
  segments a [log selector](#log-selectors) and
  [a worker's metrics slice](#how-a-worker-reads-a-metrics-slice) each read at
  once.

`ravel-server` exposes these as `--store-get-concurrency`,
`--sql-partition-count`, and `--promql-fetch-fanout` (each unset derives from
host cores like `--fetch-concurrency` always has, except that on a loopback
store endpoint `--store-get-concurrency` is capped at 64, ADR-4203 decision
3, and `--sql-partition-count` at 32, ADR-4203 amendment 2026-11-16;
`--promql-fetch-fanout` is not capped). `--fetch-concurrency`
still sets all three together (source `legacy-flag` in the startup log);
combining it with any of the three, or passing `0` to any of the four or to
`--sql-aggregate-partition-count`, is a startup error naming the offending
flag(s), raised before any fetcher, engine, or SQL session is constructed. See
`docs/guides/operations/configuration.md` for the operator-facing flag
reference.

The permit bounds GETs in flight, not fetch tasks in flight. An RLOG
block-range read holds the regions it has already placed while its next
extent waits for a permit, so when `promql_fetch_fanout` or
`sql_partition_count` exceeds `store_get_concurrency`, up to that many
partially assembled reads can wait behind the limiter at once. Peak assembly
memory therefore follows the fan-out setting times the bytes each read places
(not the object size), and an operator who raises fan-out without raising GET
concurrency trades store pressure for memory, not for nothing.

`EngineConfig::validate` rejects zero on `fetch_concurrency` and on each
knob's resolved value (an explicit override of `0`, not just an unset one),
naming the specific knob in the returned `EngineConfigError`.

### The aggregate partition count

A statement on `/api/v1/sql` whose aggregates are all exact-typed can plan at a
second partition count (ADR-1195, aggregate partition amendment).
`--sql-aggregate-partition-count` sets that count. Without the flag it is 64 on a host
with exactly 16 cores and a derived `sql_partition_count`, capped at 32 on a
loopback store, and equal to `sql_partition_count` everywhere else, where the
rule changes no plan.

`aggregate_partitions::classify` (`crates/ravel-sql/src/aggregate_partitions.rs`)
reads the statement's analyzed logical plan and answers one of three outcomes:

- `aggregate`: the plan holds an aggregate or `DISTINCT` and every one is
  exact-typed (ADR-0094); it reads only `logs`; every `logs` scan, subquery
  plans included, is under an aggregate or `DISTINCT` with no `LIMIT` between
  the two; and no sort under a `LIMIT` leads with a bare `ts` grouping key.
  DataFusion drops a sort key that holds one value, so leading keys that may
  hold one are skipped first: a literal, and a key whose columns are all named
  by a filter or join predicate below the sort.
- `held`: one of those does not hold. The count is one per session, so a
  single scan that could carry a TopK threshold or a limit hint holds the
  whole statement.
- `unclassified`: the statement has no analyzed plan, or the plan has a node
  the rule does not know.

Only an `aggregate` statement takes the aggregate count. Its session's
`target_partitions`, logs scan, hash exchanges, plan-pass concurrency,
aggregate envelope width and `stats.io` fan-out all read that count, and a
spill retry plans at its first attempt's count. Flight SQL, ES|QL, MCP and
alert statements plan at `sql_partition_count`.

Each `/api/v1/sql` JSON response reports what ran in `stats.partitions`:
`planned`, the partition count the statement planned at, and `outcome`, one of
the three names above. `outcome` is the rule's reading of the statement, so it
is `aggregate` for such a statement even where the two counts are equal.

### Segment admission (ADR-0073)

`max_segments` no longer counts every segment in the resolved snapshot. A
resolve tags each segment with an origin (sealed-below-watermark, recent, or
token-resolved via an explicit `min_commit_token`) and `max_segments` applies
to the sealed count only; recent and token-resolved segments are exempt, so a
hot tenant's open hour and a read-your-write query no longer 422 on count.
Their cost is bounded instead by a per-query S3 request budget
(`EngineConfig::max_s3_requests`, derived from the deployment's shard count,
ingest flush cadence and catalog seal margin by `derive_max_s3_requests_for`
rather than a flat constant -- ADR-0075 decisions 1-2, ADR-1306 decisions 1
and 3; the derived default is 385,700 <!-- pin: const:max_s3_requests --> at the default 4 <!-- pin: server:--shards --> shards and the 2s <!-- pin: server:--max-flush-delay -->
flush cadence ADR-0076 decision 4 sets), checked
incrementally at the same points `max_bytes_scanned` already is, and reported
as `RequestBudgetExceeded` (HTTP 422) when tripped. A running server does not
use the `DEFAULT_BUDGET_REFERENCE_SHARDS` (4) and
`DEFAULT_BUDGET_REFERENCE_FLUSH_DELAY` (500ms) reference pair that
`EngineConfig::default` carries for context-free callers (tests, alerting,
other non-server callers); that pair derives 1,527,800, which is not the
deployment default.

The span the per-shard allowance is sized from is `covered_span` (ADR-1306
decisions 1-2): the longest unsealed tail a healthy catalog carries
(`healthy_tail_max`, the fold's seal margin plus the open ingest hour) plus
the time a stalled fold takes to page an operator (the seal margin again, the
`RavelCatalogFoldStalled` alert's `for:`, and the alert-delivery slack), 14,100
s at the shipped seal margin.

The seal margin in that span is the RUNNING catalog's, not a compiled-in
reference (ADR-1306 decision 3). `ravel-server` reads it off the
`CatalogConfig` its own `build_catalog` constructs -- the one config `start`
hands to both resolve and the fold task -- and passes it to
`derive_max_s3_requests_for`, so a deployment whose catalog seals on a
different margin gets a budget covering its own tail with no hand
recomputation, and the fold-stall ordering keeps holding at that margin. It is
`CatalogConfig::default`'s 1h + 5m + 15m = 4,800s today, which is also what
`SealMargin::REFERENCE` holds, so the shipped figure is the same either way;
`derived_request_budget_uses_the_catalogs_seal_margin`
(`services/ravel-server/src/query.rs`) is what holds the two together if the
catalog's margin ever moves. An explicit `--max-s3-requests` is still used
verbatim and follows no margin.

`ravel-server` logs the resolved budget once at startup, at info level, with
the span it is measured against (ADR-1306 decision 5):

```text
per-query S3 request budget resolved max_s3_requests=385700 source="derived" covered_span_secs=14100 seal_margin_secs=4800
```

`source` is `derived` or `explicit --max-s3-requests`, and `covered_span_secs`
is reported on both paths. It is the explicit path it exists for: that value
is used verbatim, so an operator who sets one below what the span costs gets
queries refused for fold lag before the fold-stall alert reaches them, and
this line is where they can see which span they undercut.

The other side of the same coupling is the
shipped alert: its threshold is that seal margin and its `for:` is
`FOLD_STALL_ALERT_FOR`, held there by
`shipped_fold_stall_alert_fits_the_budget_lag_allowance`
(`services/ravel-server/tests/shipped_fold_stall_alert_budget.rs`), so raising
either in `deploy/prometheus/ravel.rules.yaml` without widening
`lag_allowance` fails a test instead of silently putting the first refusal
before the page.

That the ordering holds in practice, and not only in the arithmetic, is
`fold_stall_alert_fires_before_first_request_budget_refusal`
(`services/ravel-server/tests/fold_lag_budget_ordering.rs`). It runs one
simulated timeline at a scaled cadence with the fold wedged by a fault on its
HEAD PUT, evaluates the shipped alert against the rendered
`/metrics` gauge every simulated minute, and runs a cold query each minute
under a budget built from `request_budget_parts`: the alert fires 9 minutes
before the first `RequestBudgetExceeded`, and the same timeline replayed
against ADR-0075's one-hour span is refused at the very first minute, before
any stall.

Each unsealed flush in that span is sized at
`BUDGETED_REQUESTS_PER_UNSEALED_FLUSH`, the larger of
`REQUESTS_PER_UNSEALED_FLUSH` (2, the measured cold cost of a flush at or under
the whole-object threshold) and `MAX_REQUESTS_PER_UNSEALED_FLUSH` (9, its
commit-record GET plus `MAX_GETS_PER_L0_SEGMENT_FETCH`), so the per-flush term
is an upper bound per selector fetch at any flush size ingest can produce, not
only under the threshold. At 4 shards and 2 s that is
`ceil(14,100 / 2) x 9 x 3/2 x 4 + 5,000 = 385,700`
(`derived_budget_covers_healthy_tail_plus_stall_alert_window`). A cold sparse
flush read with the two-step dictionary probe measures 8 of the 9
(`cold_sparse_flush_two_step_probe_fits_the_per_flush_ceiling`). The per-flush
term is not an upper bound per query: `prefetch` fetches each segment once per
selector (the `estimate_cost` comment in `engine.rs`), while the commit record
is read once at resolve, so an N-selector query pays up to `1 + 8N` requests
per unsealed flush against a budget sized at 9. The derived budget does not
scale with the selector count (ADR-1306, "Amendment (2026-09-27)" and the
dictionary GET amendment).

A refusal says when the unsealed tail, not the query, is what the budget was
spent on (ADR-1306 decision 6): each resolve records the tail it listed live
above the fold watermark, and a refusal whose tail is longer than the engine's
`fold_lag_threshold` appends that tail's length in seconds and names
`ravel_catalog_fold_last_success_timestamp_seconds`, the fold-liveness gauge
`RavelCatalogFoldStalled` reads, so an operator goes to the fold rather than to
the budget; every other refusal keeps its unchanged wording. Both forms stay
HTTP 422 on the PromQL path and `ErrorClass::Unsupported` (422, and gRPC
`FailedPrecondition` over Flight SQL) on the SQL path.

The threshold is three terms, not one (ADR-1306's 2026-09-27
refusal-threshold amendment): `healthy_tail_max` of the engine's
configured seal margin, plus the
`fold_interval` the scheduled fold waits between cycles, plus the
`head_cache_ttl` the resolve reads the watermark through. A fold leaves at most
`healthy_tail_max` unsealed at the instant it runs, then lets the tail grow for
one interval, and the HEAD a resolve reads may be one TTL older again, so a
fold that is keeping up can show up to that sum. At the defaults it is
8,400 <!-- pin-allow: derived: healthy_tail_max + fold_interval + head_cache_ttl --> + 300 + 30 = 8,730 s. `EngineConfig` carries all three
(`seal_margin`, `fold_interval`, `head_cache_ttl`). `ravel-server` fills them
from what this process is actually running, in the one place it turns a
`ServerConfig` into an `EngineConfig`
(`services/ravel-server/src/query.rs`'s `build_engine_config`): the seal margin
and the HEAD cache TTL off the `CatalogConfig` of the catalog it hands to both
resolve and the fold, and the fold interval off the `FoldTaskConfig` it spawns
the fold with. In a `--mode query` process, which runs no scheduled fold, the
fold interval comes from `--fold-lag-interval-secs` when it is set, so a query
node can classify against the interval the `maintain` processes fold on; the
operator passes it from `spec.maintain.fold.intervalSecs` when that fold runs.
Unset, a query node keeps the 300 s default. The compiled-in defaults remain
what an `EngineConfig` built with no deployment context falls back to.

The tail is read off the origins the resolve already produced, never a new
store request, and it is reported only when that resolve actually read a folded
snapshot part: a sealed, below-watermark segment or a postings-pruned one. A
resolve that found no usable snapshot lists the whole window live and tags every
key `Recent`, including hours the fold has already sealed, so its `Recent` tags
carry no watermark and its refusal names nothing. What a refusal therefore
guarantees is exactly this: it names fold lag only when the resolve behind it
read a snapshot part and the tail above that watermark exceeded
`fold_lag_threshold`. The rule is conservative the other way: a wide-enough
stall whose window holds no sealed segment goes unnamed rather than blaming a
fold that may be fine.

Which SQL refusals carry the clause: only one. The resolve-boundary check in
`crates/ravel-sql/src/executor.rs` is the sole SQL site with a resolve verdict
in hand, so a statement refused there during fold lag names the tail and the
gauge. A refusal raised mid-scan by the per-segment check in
`crates/ravel-sql/src/scan.rs` builds its budget from the session config and
gives the plain message, and so does the exemplars read
(`services/ravel-server/src/exemplars.rs`), which checks a bare `RequestLimit`.
A plain SQL budget refusal is therefore not evidence that the fold is healthy;
re-read it through PromQL, or check the gauge.

`crates/ravel-query/src/segment_admission.rs` is the one seam both checks go
through: `admit(&snapshot, &origins, &config)` for the sealed-count check,
`request_budget_exceeded(requests, budget)` for the incremental budget check,
where `budget` is a `RequestBudget` pairing the limit with that resolve's
fold-lag verdict (a bare `RequestLimit` converts in and blames nothing).
On the PromQL side the resolve and the admission are two steps:
`QueryEngine::resolve_unadmitted` (`engine.rs`) returns the segments inside an
`UnadmittedSnapshot`, and each of its callers calls `admit_all` on the result
at once, before the request-budget check that follows the resolve. The
SQL executor, the six SQL signal table providers, and the exemplars state moved onto
the same seam; no site still runs a pre-ADR-0073 per-surface check.

An end-to-end test proves this seam through both real HTTP query
surfaces rather than at the seam's own unit level: a real `IngestRouter`
sustains flushes past `max_segments`-worth of L0 objects in a tenant's
open hour against `MemoryStore`, and PromQL and SQL reads over that hot
window keep succeeding, returning results bit-identical
(`f64::to_bits`) to a post-compaction read of the same data once the hour
is folded sealed. A deliberately low `max_s3_requests` on the same hot
data trips the typed `RequestBudgetExceeded` rather than hanging or
truncating the result
(`services/ravel-server/tests/recent_hours_reachability_e2e.rs`).

Per-tenant max bytes scanned (`ByteLimit`, default `Unlimited`; ADR-0061
decision 1<!-- pin-allow: not a default of this system: the number is a decision of an ADR -->) bounds the total S3 bytes one query may fetch
across every segment its shared snapshot resolves to, protecting against a
selector that passes the count caps but whose covering segments are large.
It is checked once per completed segment fetch, inside the two fetch
fan-outs (`fetch_all_series` for the labels/series endpoints,
`fetch_all_samples_and_histograms` for instant/range queries) rather than
after the merge, so a tripped budget cancels the query mid-scan: returning
early drops the fetch stream and stops polling the remaining segments'
in-flight GETs. Exceeding it returns `TooManyBytesScanned` (HTTP 422),
distinct from the count-cap errors. The default is `Unlimited` so an
existing deployment is never silently rejected on upgrade; opting in to a
bound is explicit. Like every count cap, enforcement is per completed
segment, so a single very large segment can overshoot the bound by up to
its own size before the next check fires.

A log selector checks this bound and `max_s3_requests` after it merges each
segment, against counters that include the segments still in flight
(`fetch_log_series`). A query whose total is within the bound is not refused
by these checks, and one that no other limit or error ends first is refused
when its total is over it. The total includes second reads ("Log selectors"
above). The overshoot is up to `promql_fetch_fanout` segments and one second
read, and the refusal can come at an earlier segment than one-at-a-time reads
would give.

An operator configures the budget in `ravel-server`'s `--limits-file`, the
same TOML file that already carries the ingest admission caps (ADR-0051
section 3): a `max_bytes_scanned` key in the `[defaults]` table, set to a
positive byte count or the string `"unlimited"`, sits beside
`max_active_series` and the other per-tenant knobs. It is read once at
startup and threaded into the one process-wide `EngineConfig` that both the
PromQL/HTTP and SQL/HTTP query surfaces share, so the configured budget is
the enforced budget on both. Absent, it stays `Unlimited`. A
`[tenants.<id>]` table accepts the same key in the operator-familiar
per-tenant shape, but the process-wide engine holds a single `EngineConfig`
and is not tenant-parameterized: it enforces the `[defaults]` budget for
every tenant, so a per-tenant override is parsed and validated but not yet
enforced differently from the default (the server logs a startup warning
naming any tenant that set one). Enforcing a distinct budget per tenant
needs a tenant-aware `EngineConfig` lookup inside the engine, not yet built;
until then, set the budget in `[defaults]`.

The point cap is
enforced independently at every subquery evaluation node (`expr[5m:1m]`),
checked against that node's own grid before it is built, so a nested
subquery whose own grid alone exceeds the cap is rejected before any
allocation or recursive evaluation, at whatever nesting depth it occurs.

A per-node point cap alone does not bound the total cost of nested or
repeatedly re-evaluated subqueries: an outer range query re-evaluates a
matrix-function argument's subquery from scratch at every one of its own
grid steps, and a subquery may itself nest another subquery, so a query
whose every individual node sits safely under 11,000 points can still
multiply that cost across nesting levels and re-evaluations.
`ravel_promql::Evaluator` therefore also charges a shared, cross-level
evaluation budget (`Evaluator::with_max_total_eval_points`, default
`DEFAULT_MAX_TOTAL_EVAL_POINTS` = 1,000,000 <!-- pin: const:promql.max_total_eval_points --> grid points): every subquery
grid evaluation, at any nesting depth and however many times an enclosing
grid step re-triggers it, debits this one query-wide counter, and
exhausting it returns `Error::EvalBudgetExhausted` before the excess work
runs.

The evaluator is otherwise fully synchronous, so the wall deadline above
used to only take effect at the `tokio::time::timeout` wrapping an
instant/range query: a runaway evaluation ran to completion regardless,
and the deadline only changed how long the caller waited before seeing
the error. The evaluator now also carries its own copy of that deadline
(`Evaluator::with_deadline`) and checks it between subquery grid steps
(inside a subquery's own grid loop and inside the per-outer-step
re-evaluation loop that drives it), returning `Error::DeadlineExceeded` as
soon as it is past due. `QueryEngine::{instant,range}_with_stats` derive
this deadline from their own `Duration` parameter before evaluation starts
and fold whichever error surfaces first, the evaluator's own or the outer
timeout's, into the same `QueryError::DeadlineExceeded`.

A subquery that omits its own step (`expr[5m:]`) defaults to
`EngineConfig::default_evaluation_interval` (60 s<!-- pin: const:query.evaluation_interval -->, matching Prometheus'
global `evaluation_interval` default). Subquery grids are epoch-aligned:
the grid start is the smallest multiple of the step (measured from Unix
time zero) that is strictly greater than `end - range`, left-open like
this crate's own matrix-selector window, matching Prometheus' own
subquery alignment, not the query's own step or window start.

A subquery whose inner expression matches native-histogram data is not yet
supported: the subquery grid reducer keeps only the float value of each
step, so a histogram element would be silently dropped. When histogram data
is actually present in the fetched window, the evaluator returns
`Error::Unsupported` (`subquery over native histograms`, HTTP 422) instead
of a wrong empty answer. The trigger is the presence of matched histogram
data, not the syntactic shape: a float-only subquery, including
`rate(x[5m:1m])` over float series, is unaffected. Real histogram subquery
support is future work.

Range evaluation carries native-histogram elements end to end inside the
evaluator (ADR-0108). The internal range result is a
histogram-aware matrix (`RangeSample`, a per-step float-or-histogram element
mirroring the instant `InstantSample`), filled by three paths: a bare
histogram selector fetches its series once per query window via
`query_histograms` and picks a histogram per grid step under the same
left-open lookback rule the instant selector uses; the grid path
(`RangeCore::Generic`, top-level aggregates and binary expressions)
materializes each step's histogram element instead of collapsing it to a
`0.0` placeholder float, so range output stays faithful to the instant path
per step. Per-operator aggregation follows Prometheus 3.x: `sum`/`avg` over
histogram elements produce histogram elements, `count` a float, and the
operators Prometheus leaves undefined for histograms (`min`, `max`,
`stddev`, `stdvar`, `quantile`, `topk`, `bottomk`) drop the histogram
elements and annotate the drop with an info
(`HistogramIgnoredInAggregationInfo`, "ignored histogram in <op>
aggregation"), never a silent drop. `by`/`without` grouping preserves
element type.

The range counter functions and the `_over_time` family carry histograms too
(ADR-0108 decisions 4/5). `rate`/`increase`/`delta` reduce a
histogram window to a histogram element through the same
`histogram_extrapolated_rate` reducer the instant arm uses.
`sum_over_time`/`avg_over_time` produce a histogram element,
`count_over_time` counts histogram samples as a float, `last_over_time`
returns the newest histogram, and `present_over_time` is 1 for any non-empty
window. The float-only members (`min`/`max`/`stddev`/`stdvar`/
`quantile_over_time`, `predict_linear`, `irate`/`idelta`/`resets`/`changes`/
`deriv`) drop a histogram-only window, matching the pinned Prometheus
v3.13.1 binary exactly: its `if len(samples.Floats) == 0 { return }` early
exit yields no element and, because that return precedes the
histogram-ignored annotation, no annotation either. Both endpoints answer
the same class of value: the instant dispatch fetches the histogram matrix
alongside the float one, so a histogram-only series is no longer read as
empty. `absent`/`absent_over_time` count a native-histogram sample as
presence, so a histogram-only stream never reads as absent.

The histogram-aware result is exposed by
`Evaluator::eval_range_hist_annotated`; `Evaluator::eval_range_annotated`
(and any float-only caller) projects histogram elements away rather than
render them as `0.0` floats.

The max-samples budget is **count-yielded**: samples are counted as the
lazy k-way merge emits them (post-dedup), and the budget trips at exactly
`max + 1`. It does not count a fully materialized per-timestamp window
before checking, so it does not silently pass an over-budget query that
happens to dedup down to size. The count is independent of segment or
series iteration order, so the error is deterministic. It bounds only the
output size: every matched series in every matched segment is still fully
fetched and SoA-decoded before the merge runs, so peak fetch/decode memory
scales with the query's matched input, not with `max_samples`.

## Per-request budgets (ADR-1374)

Every budget above is a server ceiling, configured once at startup and the
same for every request. A caller that knows its own query is cheap, or that
wants a cheap query to fail fast rather than run long, can tighten those
ceilings for one request through `ravel_query::RequestBudgets`:

```rust
pub struct RequestBudgets {
    pub max_bytes_scanned: Option<ByteLimit>,
    pub max_store_requests: Option<RequestLimit>,
    pub max_segments: Option<usize>,
}
```

`RequestBudgets::clamp(&EngineConfig)` returns the `EffectiveBudgets` a
request actually runs under. It can only lower: a value above the server
ceiling yields the ceiling, `Unlimited` cannot lift a bounded ceiling, and
`None` (for one field or for the whole struct) yields the ceiling unchanged.
This is the same rule the `timeout` parameter already follows for the wall
deadline, and it is what makes the budgets safe to accept from a request
body: the worst a caller can do to the server is ask for less.

`max_store_requests` is the wire name for the ceiling
`EngineConfig::max_s3_requests` holds. The two names differ deliberately.
The config field keeps its name because renaming a frozen operator-facing
knob is a breaking change with no benefit; the wire name drops the `s3`
because a caller of a request API is not addressing a specific object-store
implementation, and the field name is a contract a client can hard-code. A
serde test pins the three serialized names, so a rename fails there rather
than at a client.

Enforcement adds no new check. The three effective values are substituted
into a scoped copy of the engine configuration, so `segment_admission::admit`,
`request_budget_exceeded`, and the three bytes-scanned check sites read the
lowered numbers through the same fields they already read. A tripped
per-request budget is the same typed error as a tripped server ceiling
(`TooManySegments`, `RequestBudgetExceeded`, `TooManyBytesScanned`, all HTTP
422), never a truncated result. The store-request budget is checked once
right after catalog resolution and then again at every fetch boundary, so a
resolve alone can trip a lowered budget even when the resolved snapshot has
no segments left to fetch.

On the PromQL side, `QueryEngine::instant_with_budgets`,
`range_hist_with_budgets`, and `resolve_series_with_budgets` are the entry
points that take `Option<&RequestBudgets>`; passing `None` is exactly the
pre-existing method. On the SQL side, `SqlRequest::budgets` carries them.

Enforcement on the SQL side is the same on all six signal tables. The
effective `max_store_requests` ceiling is checked once, immediately after
`resolve_admitted`'s catalog resolve, for every target signal: a caller cannot
finish a query above a lowered request budget merely because its snapshot
resolved empty. `max_segments` is enforced the same way, on the same shared
resolve, via `segment_admission::admit`. `resolve_admitted` computes the
effective configuration once and uses it for both.

The scans then re-check both `max_bytes_scanned` and `max_store_requests`
incrementally. Each table's provider carries a `ScanBudget`
(`crates/ravel-sql/src/scan_budget.rs`) built from the effective
configuration, and every check compares the STATEMENT total, summed over every
table the statement reads (ADR-2904), so a two-table statement whose tables
each fit a lowered budget alone but not together is refused. The check runs
after a store read completes and before the scan issues its next one or
decodes further:

- `samples`: after each partition's segment fetch, before its decode
  (`scan.rs`, `prepare_partition`).
- `logs`: after each plan or probe read (`logs_scan/plan.rs`), after each
  segment open, whole or ranged (`logs_scan/scan.rs`), and after each block
  fetch of a row-fetch source (`logs_scan/mod.rs`, `RowFetchSource`).
- `spans`: after each columnar fetch, before its decode
  (`spans_scan.rs`, `prepare_columnar`), and after each row-path fetch.
- `alerts` and `audit`: after each segment fetch, before the next one
  (`alerts_scan.rs`, `audit_scan.rs`, `prepare_partition`).

A tripped check is `SqlError::TooManyBytesScanned` or
`SqlError::RequestBudgetExceeded`, the same typed errors the server ceiling
produces. With no lowered budget the effective configuration is the server's,
so the checks run against the server ceilings and change no result that fits
them. `SignalStats::budgets` (`EnforcedBudgets`) reports, per table, the two
limits its scan checked and how many checks ran; a table that read no lane
reports `None`.

A distributed fan-out of any of these tables folds each worker batch's Arrow
footprint into the coordinating lane's scan accounting and refuses with
`TooManyBytesScanned` once that lane's folded total passes the effective
`max_bytes_scanned` (`distributed.rs`, `distributed_rlog.rs`). That fold
compares the lane's own total, not the statement total, and the executor
installs a fan-out only on the `samples` provider.

### The agent query knobs on `SqlRequest` (ADR-1374)

Three request fields exist for a caller that composes SQL on someone else's
behalf. All three default to the values that reproduce the shipped behavior,
and the HTTP surface (`ravel-server`'s `build_request`) sets exactly those
defaults, so an HTTP query is unaffected by any of them.

`row_window: bool` applies the request's own time window as a row filter,
not only as the segment-listing bound. Segment pruning is widen-only, so a
segment overlapping the window contributes every row it holds; a statement
that carries no time predicate of its own therefore returns rows outside the
window the caller asked for. With `row_window` set, the executor inserts
`<ts_col> >= window.start_ns AND <ts_col> < window.end_ns` directly above
each table scan in the unoptimized logical plan, on that table's event-time
column: `ts` for `samples`, `logs` and `exemplars`, `start_ts` for `spans`,
`ts_ns` for `alerts` and `audit`. The rewrite happens before optimization, where the
scan carries no projection, so the column is always in scope, and `Filter`
preserves the schema, so the result schema is unchanged. The rewrite runs
inside the attempt, so it survives the snapshot retry. A Parquet table has no
event-time column, so beside a signal table (ADR-2904 decision 11) its scans
get no filter and contribute every row they read, while the signal scans are
filtered as above. A statement naming only Parquet tables with `row_window`
set is `ParquetQueryError::RowWindowUnsupported`, before anything is read.

The two bounds the one `window` drives are deliberately different.
`ravel_types::TimeRange` is **closed**, `[start_ns, end_ns]`, and that is the
bound `Catalog::resolve` prunes segments on; a listing bound may only widen,
so an inclusive end can never drop a segment that holds a matching row. The
row window is **half-open**, `[start_ns, end_ns)`, per ADR-1374 decision 4,
because a row bound must be exact and adjacent windows must not both claim
the instant on their shared edge. One consequence follows directly and is
not a defect: a request whose `start_ns` equals its `end_ns` lists the
segments covering that instant and, under `row_window`, returns zero rows.

The traversal that plants the filter descends into subqueries embedded in
expressions (`Expr::ScalarSubquery`, `Expr::InSubquery`, `Expr::Exists`,
`Expr::SetComparison`) as well as into plan children, so every signal table's
`TableScan` in the statement
is filtered, including the scans of CTEs, set operations, self-joins, and a
`WHERE` clause's own `SELECT`. Filtering only the outer scan would answer
`SELECT ... WHERE value > (SELECT avg(value) FROM samples)` from an average
over rows the caller excluded.

The optimizer then pushes the injected predicate down exactly as it pushes
one the statement itself carried, so **pruning tightens**: the provider is
offered a filter it would not otherwise have seen, and it may skip segments
and blocks the bare statement would have read. That is sound rather than a
correctness risk either way a provider answers. Every provider but a local
`logs` scan reports `Inexact` for the filters it accepts, so DataFusion
re-applies the predicate above the scan; a segment straddling the window is
still read whole and cut by row. A local `logs` scan reports the injected pure
`ts` bound `Exact` (`logs_pushdown::filter_is_exact`) and no residual runs:
the RLOG reader re-checks every decoded row against `Predicate::TsRange`, with
the half-open end taken as `end_ns - 1`. `row_window_applies_to_logs_ts_and_alerts_ts_ns`
pins both answers on a segment with records either side of each edge.
`SqlStats::window_predicate` reports the applied predicate as the display of
the expression that was actually planted, so the reported text cannot
describe a different filter than the one that ran.

The pinned two-step entries (`resolve_pinned`, `resolve_pinned_lanes`, then a
`plan_pinned*` call, the Flight SQL path) carry no row window, so a request
with `row_window` set is refused there as `SqlError::RowWindowNotPinned`
(HTTP 400) before any store request (`a_pinned_resolve_refuses_a_row_window`).

`max_rows: Option<usize>` stops the stream once `max_rows + 1` rows have
been emitted. The extra row is deliberate: it is what distinguishes "this is
the whole result" from "this result was cut", reported as
`SqlStats::row_cap_hit`. The service layer above trims it. Stopping early
drops the inner stream on the existing cancellation path, so memory
reservations release exactly as they do at a normal end of stream.

`SqlExecutor::explain` validates, resolves, admits, computes the effective
schema (declared typed columns included), runs the cost estimator, and
renders the physical plan, without opening a single data object. It reports
the target table, that schema, the resolved/admitted/recent-exempt segment
counts, the `CostEstimate`, the row-window predicate it would apply, the
plan text, and `signals`: one `SignalStats` per signal table, the
`stats.signals` entry described under "JSON response shape", measured on
accounting handles of its own. `explain_accounted` merges their sum into the
caller's `QueryAccounting` when explain returns, fails or is dropped, so the
caller's total is the statement total and its figures arrive at the end
rather than as each read lands. Where the estimator cannot bound a component for the target it
names that component in `unbounded_components` rather than reporting a
structural zero a caller would read as a real estimate of zero:
`estimated_decompressed_bytes` is unbounded for the RLOG- and RSPAN-backed
tables, whose funnels never call the decompressor the metrics estimate
counts. The plan is physical, not logical, because the shapes worth linting
(which columns a TopK's input scan decodes, whether a repartition fans the
final aggregate out) exist only after physical planning.

## Intra-cluster read fan-out (ADR-0071)

Within one cluster, a read can be spread across peer query nodes so more than
one process's NIC, CPU, and memory serve it. This is off by default: a
`QueryEngine` built without a distributed context runs the byte-identical
local path, and `--distributed-query` (with the fragment key file and the
dedicated fragment listener it requires, and in a Flight SQL build the SQL
ticket key file) is what attaches one. The fan-out changes only *where* bytes are fetched and
decoded; aggregation and evaluation do not move, so the coordinator-merged
result is bit-for-bit identical to local execution, enforced by the
`distributed_merge_equals_local_bitwise` differential test over arbitrary
corpora and slice partitions.

### Coordinator, cost gate, and slices

The query node that receives a request is that query's coordinator (a
per-query role, not a process type). It resolves ONE pinned snapshot exactly
as the local path does, then consults the same pre-execution `CostEstimate`
the accounting layer already computes: distribution trips only when the
estimate reaches 256 MiB of estimated store bytes **or** 256 segments (either
axis, `DistribThresholds`). A query below both stays fully local, so a cheap
query pays nothing for the machinery. When the gate trips, the coordinator
partitions the snapshot **shard-major** (`partition_snapshot`): a segment's
ingest shard is the primary grouping key, a shard's segments are never split
across slices, and whole shard groups are packed so the slice count never
exceeds `max_parallel_slices`. Partitioning is total and disjoint, since every
segment lands in exactly one non-empty slice, and because the k-way merge is
order-insensitive over the flat pool of decoded runs, the specific
shard-to-slice assignment never changes the result.

Each slice is dispatched to a worker over the internal `SeriesFetch` gRPC
service. The worker executes the existing fetch path over only its listed
segments (reconstructing each `SegmentRef` from the shipped durable identity,
never trusting a wire key), applies the request's erasure predicates exactly
as the local path would, and streams the decoded series runs back unmerged,
one frame per series and segment run (f64 values as raw bit patterns, so NaN
payloads, -0.0, and the staleness marker survive), ending with one terminal
summary frame. A frame's `temporality` field says whether its samples are
cumulative or delta ("Delta series in a PromQL read" below). The coordinator merges the runs. A slice contributes
to the merge only after its summary arrives; partial frames from a failed
attempt are discarded whole, which is what makes re-dispatch safe with no
dedup bookkeeping. Worker membership is a heartbeat key per process with
rendezvous hashing of `(tenant_hash, signal, shard)` over the live set, with no
leader, no assignment object, and no new durable state, and the per-process
content-addressed read caches behave as one aggregate cache because segments
are immutable.

### Signals that fan out

The queryfrag lane distributes all five queryable signals: Metrics, Logs,
Alerts, Audit, and Spans. The worker's `run_slice_inner` decodes the request's
`signal` discriminant and dispatches to a per-signal fetch path
(`crates/ravel-query/src/distrib/service.rs`):

- **Metrics** resolves the pinned scope and fetches both scalar series (one
  `SeriesFrame` each) and native-histogram series (one `HistogramFrame` each)
  through the metric `SegmentFetcher`. As of `PROTOCOL_VERSION` 3 (ADR-0096
  decision 3 step 4) a run-merged L1 run and a native-histogram run cross the
  wire bit-exactly: `Run` and `HistogramRun` carry the four packed per-sample
  provenance columns, and `HistogramRun` also carries typed `HistogramRecord`s.
  Erasure predicates are applied to the decoded scalar and histogram series
  before they are encoded, so a fully-erased series is dropped rather than sent.
  The version gate (the request-level check plus the intra-cluster routing
  filter) guarantees only a same-version coordinator ever receives these frames,
  so the columns and records are never silently dropped by an older decoder.
- **Logs, Alerts, Audit** are one RLOG object family and share a single fetch
  path over `LogSegmentFetcher`, distinguished only by the object-key prefix the
  coordinator already resolved (the worker never re-derives it, it fetches the
  pinned segments the resolver maps). Each yields one `LogRecordFrame` per
  decoded record.
- **Spans** fetch through `SpanSegmentFetcher` (promoted into ravel-query from
  the SQL crate for this lane), the same funnel a local `spans` read uses, and
  yield one `SpanFrame` per surviving span.
- **Profiles** has no distributed path and stays single-process: the worker
  answers `Unsupported`.

Two per-signal preconditions on the worker also degrade to local fallback
(`Unsupported`), never a wrong or partial result: a Logs/Alerts/Audit or Spans
slice on a worker with no log/span fetcher wired (both are opt-in builder
extras, `with_log_fetcher`/`with_span_fetcher`), and a log/span slice carrying
matchers (matcher pushdown for those signals has no mapping in this lane yet, so
it fails closed rather than under-filter).

### How a worker reads a metrics slice

A worker reads up to its own `promql_fetch_fanout` segments of a metrics slice
at once (`run_slice_metrics`; its tests are in
`crates/ravel-query/tests/worker_slice_fanout.rs`). The coordinator runs several
slices at once, and each slice has this fan-out to itself; the process-wide GET
limiter holds for all of them together. A remote cluster that answers a
federated query reads its snapshot the same way, as one slice.

Reads can end in any order. Their results are merged in the order of the slice's
identities, so the frames, their order, the page counters and the requests and
bytes charged are the same at every fan-out
(`raw_frames_are_the_same_at_every_fan_out`,
`partial_aggregates_are_the_same_at_every_fan_out`), second reads apart. The
slice report's times, `timer_reads` after a second read and
`peak_reserved_bytes` can differ. A finished segment keeps its place in the
fan-out until it is merged.

When segments fail, the slice fails with the error of the first one in that
order, unless it goes over its byte limit at a segment before it. The reads
still in flight are dropped, and the summary's spend is taken after that. It
holds every GET the slice issued, those of the dropped reads included; a dropped
GET counts as a request and adds no bytes
(`the_first_failing_segment_in_order_decides_and_the_spend_is_what_was_issued`).

The byte limit is checked after each merged segment, against a counter that
includes the segments in flight. A slice whose total is within the limit is not
refused by it. A slice over it is refused, possibly at an earlier segment than
at a fan-out of 1
(`the_byte_limit_admits_a_slice_of_exactly_the_limit_and_refuses_one_over_it`).

Each segment being read reserves its fetched bytes, its decoded catalog and the
page group it is decoding against the worker's memory budget, which refuses a
reservation that does not fit instead of waiting. At the turn of the first
refused segment the worker starts no further one, lets the reads in flight end,
and reads that segment again alone. It then reads the remaining segments one at
a time, and only refused ones a second time
(`a_refused_segment_is_read_alone_after_the_reads_in_flight`). So the slice answers `BudgetExceeded` for memory when one segment read alone
does not fit beside what is reserved already. A second read starts over: without
a read cache it repeats the GETs the segment had issued before it was refused,
none if the first one was refused. They are part of the slice's spend and count
against its byte limit (`a_second_read_is_charged_to_the_slice`), so under
memory pressure a slice close to the limit can exceed it at a fan-out above 1.
Samples already decoded hold no reservation, merged or not.

### Worker-side aggregation pushdown

A Metrics `FetchRequest` may carry a `PartialAggregateRequest`
(`want_count`/`want_min`/`want_max`, plus `reduce_start_ns`/`reduce_end_ns`,
ADR-0103 decision 2 and its Amendment). The worker then returns one
`PartialAggregate` frame per series (series identity, labels, and whichever of
count/min/max was asked for, the bounds as raw f64 bit patterns) in place of
every `SeriesFrame`, under the same slice atomicity. All three value flags
false is the group-only request: identity frames with no value fields, the
distinct-group enumeration. The branch is per request, so a slice returns all
partials or all raw frames, never a mix, and a request with no
`partial_aggregate` is the unchanged raw-frame path.

`reduce_start_ns`/`reduce_end_ns` restrict the reduction to an exact
`(start, end]` window, matching the evaluator's own matrix-selector convention
(`crates/ravel-promql/src/eval.rs`'s `eval_matrix_selector`) rather than
whatever the fetched segments happen to span. The two bounds must both be
present or both absent, or the worker refuses with a typed `Internal` error.
The worker also unconditionally filters `STALE_NAN_BITS` samples out of its
merged set before counting, *after* `merge_soa_runs` runs, never before: the
merge's own dedup tie-break decides which candidate survives a shared
timestamp exactly as it does on the raw path, and filtering staleness first
could let a different candidate win that slot than the raw path resolves for
the same query.

The worker merges its own runs through the same total-order per-series merge the
coordinator runs (`merge_soa_runs`) *before* reducing, so a sample two of its
segments both carry is counted once. That local merge is what makes the partial
exact, given ADR-0103 decision 1's eligibility gate (not federated, every
resolved segment inside one shard generation's stable interval): under that gate
no other worker and no remote cluster holds runs of the same series, so nothing
is left for the coordinator's cross-worker dedup belt to reconcile. `min`/`max`
fold under `f64::total_cmp`, the ADR-0023 total order, never `PartialOrd`, but
per the Amendment, no caller combines min/max yet: `total_cmp` disagrees with
PromQL's own `min_over_time`/`max_over_time` (plain IEEE, NaN-overwrite) on NaN
and `-0.0` windows, so only `count` pushdown is wired to a caller.

A pushed slice returns no samples, so the series and sample caps are enforced
on its counts. The worker refuses with `BudgetExceeded` and the slice's spend
when the distinct series it fetched exceed `max_series`, or the samples its
merge produced exceed `max_samples`, each at the lower of the wire value and
its own configured cap (a wire `0` means its own). The terminal summary's
`samples_returned` is that merged count, staleness markers and samples outside
the reduction window included: what the local fold charges for the same
segments. As each slice lands, the coordinator counts its partials against
`max_series` and the running sum of `samples_returned` against `max_samples`,
and once the fetch completes it adds both to the scalar fold's own totals for
the query's other selectors and checks the caps again. Because the pushdown is
taken only when no other selector can read a series of the pushed matcher set
(the eligibility rule below), a query refuses with the same typed error and cap
on either route, unless a worker's own cap is below the query's: that worker
then refuses first, naming its own cap. A worker built before this check
reports only the in-window samples it counted and refuses nothing, so while
one serves a pushed slice during a rolling upgrade the pushed route can answer
a query over the sample cap that the local route refuses. Pushdown is
metrics-only: an aggregate request on a log or span
slice, on a slice holding native-histogram series (which have no scalar
count/min/max shape), or on a slice holding a delta series (a partial does not
say which temporality it counted), is refused with `Unsupported` (with the
real accounting already spent, never dropped) and falls back to raw fetch.

Reachable end to end: `QueryEngine::prefetch` runs the eligibility gate,
computes the pushdown target, and sends the resulting request live on the
wire for the one eligible plan; `MergedSource` overrides
`SeriesSource::query_precomputed_count` to serve the collected partials back
to the PromQL fast path, and `PROTOCOL_VERSION` 4 and later carry the wire opt-in.
The one eligible plan is a `count_over_time` over a literal matrix selector,
not under a subquery, in an instant query that holds exactly one such call and
reads that matcher set from no other selector, and whose every other selector
names a different metric by an equality `__name__` matcher, so that no other
selector can read a series of it (`count_over_time_pushdown_target` in
`engine.rs`). Under a subquery the call is evaluated once per subquery step,
each with its own window, which one pushed count for the instant's window
cannot answer, so the planner tags no `count_over_time` nested in a
subquery. A raw read of a matcher set whose fetch the pushdown answered fails
with `SourceError::PushedSelectorHasNoRawSource`, which the HTTP layer renders
as the non-retryable 500 `internal`, never as an empty series; with the
eligibility rule above no query reaches it, and the fast-path lookup
`query_precomputed_count` itself still answers `None` for any other window.
A worker's `count: Some(0)` (a real,
correctly-computed zero-in-window count) is dropped before it reaches
`MergedSource`, never surfaced as a phantom zero-valued series, the same
absence-of-output-sample contract the raw path already has.

This is the engine-level (queryfrag) fetch, merge, and federation machinery for
all five signals. For metrics it is the production path. For logs, alerts,
audit, and spans the worker serves slices, but production never decodes one:
no production caller dispatches a log or span slice fetch, the `SliceFetcher`
defaults for `fetch_logs` and `fetch_spans` answer `Unsupported`, and
`RemoteSliceFetcher` overrides only the metrics `fetch`, so a log or span query
in this lane runs locally and never becomes a slice. The test module drives the
log and span fan-out end to end over an in-process loopback worker, decoding
the frames with test-only decoders under the same per-slice frame and
wire-byte caps the metrics decoder enforces; that is where the per-signal
differential and erasure tests run (the federation tests live in the
federation module over stub fetchers, and the skew test is metrics-only). A
production override
of either fetch has to decode the worker's frames incrementally under those
caps, so a remote cannot decide how much the coordinator buffers. The
coordinator caller that actually dispatches a
Alerts/Audit/Spans distributed *search* is the SQL surface (trace search runs
through the `alerts`/`audit`/`spans` tables, not PromQL); logs are reachable
both ways, through the `logs` SQL table and, since ADR-1103, through the
PromQL engine's own fetch flow (see "Log selectors" above) -- but that PromQL
log lane is coordinator-local only. The PromQL engine's federation half still
drives `Signal::Metrics` only today: a log selector is never federated
(ADR-1103 decision 5).
The SQL-lane distributed scan that drives that log and trace search is a
separate step, and it exists only in a `flight-sql` build, which the published
image is; see "The SQL-lane distributed scan" below.

### The worker's slice report (ADR-4802)

A slice's terminal summary carries what the worker measured while it
ran the slice, in `Summary` field 7, a nested `SliceReport`. The worker times
the slice on its own monotonic clock (`SeriesFetchService::with_monotonic_clock`
replaces it, for tests) with the same per-phase timer the PromQL timing block
uses (see "Stage timings (ADR-4802)"). The fields are described for a metrics
slice; what differs for logs and spans follows the list:

- `wall_ns`: from the start of the slice's pinned resolve,
  after the request's protocol version check and decode, to the clock
  reading taken when this report is built: after the slice's series or
  partial frames are encoded and before this summary is, or at the failure
  on a failing path.
- `phases`: one `PhaseReport` for each of `resolve`, `plan`, `probe` and
  `scan`; the worker opens no `keyIndex` or `fetch` interval and reports
  neither. All times are integer nanoseconds: `busy_ns` is the summed
  duration of the phase's intervals and `union_ns` the wall they cover.
  `wait_ns` (GET limiter and read gate waits) is absent for resolve, and
  `compute_ns` (synchronous decode sections) is absent for resolve and plan,
  exactly where the PromQL timing block renders `null`. `get_requests` and
  `get_wire_bytes` count the GETs the worker's fetcher issues inside the
  phase and the bytes those GETs returned, as transferred. Resolve's busy and
  union time are the worker's pinned resolve; its record GETs do not pass the
  fetcher, so its GET figures are zero and the record GETs have fields of
  their own.
- `reduce_ns`: two clock readings around the aggregation pushdown's merge
  and reduce alone (`a_pushdown_reduce_is_timed_alone`). A raw slice
  carries a report with `reduce_ns` absent, and a pushdown slice refused
  before its reduce leaves it absent too.
- `peak_reserved_bytes`: all reservations on the worker's memory budget,
  read at this slice's timer readings, highest value kept. In
  `ravel-server` that is one budget for the whole process, so on a worker
  serving several queries at once the figure includes the other queries'
  reservations (`the_slice_report_peak_reads_the_worker_memory_budget`). It
  is the highest value at a reading, not a true maximum between readings.
- `record_get_requests` and `record_get_wire_bytes`: the pinned resolve's
  record GETs and the bytes they returned, the totals the worker's
  `RecordGetObserver` receives. They stay outside field 1 and off the slice's
  budget, as before.
- `timer_reads`: the clock readings the worker made for this report.

A logs or spans slice sends the same report with the GET figures of the
phases the store saw them in: a log segment read in ranges has its metadata
GETs under `probe` and its block GETs under `scan`, and a span slice has every
GET under `scan` (`log_and_span_slices_report_their_reads_by_phase`). Their
fetchers time no phase, so `scan`'s time covers whole segment fetches, `plan`
and `probe` read 0 and `wait_ns` and `compute_ns` are absent. The log fetcher
counts a GET to its phase once it returned, so a log GET that failed is in
field 1 and in no phase
(`failed_log_slice_reports_the_segments_it_already_paid_for`).

The report is sent on every summary a slice ends with from its pinned resolve
on, the deadline apart. For a metrics slice that is the raw and pushdown
answers (`a_worker_reports_its_slice_times_exactly`) and seven refusals. The
byte-budget refusal is pinned by `a_worker_reports_its_slice_times_exactly`,
a refused pushdown merge (over its series cap) by
`a_pushdown_reduce_is_timed_alone`, a fetch error, a pushdown with one
reduce bound, the pushdown refusal for native-histogram series and the
resolve-scope count refusal by
`every_listed_refusal_carries_the_slice_report`, and a refused resolve by
`a_refused_resolve_reports_its_record_gets`. For a logs or spans slice it is
the answer, a refused resolve (the same test), a fetch error
(`failed_log_slice_reports_the_segments_it_already_paid_for` and its span
twin) and the byte-budget refusal
(`a_log_or_span_slice_over_its_byte_budget_reports_its_reads`). A slice the
worker stopped at its deadline (`expired_slice_summary`) sends none, and
neither does a refusal before the pinned resolve (version skew, a malformed
request, an unsupported scope), which issued no store call. Coordinator-local
slices run through the same `SeriesFetchService`, so they carry it too.

The coordinator decodes the field into `SliceResponse::timing.report`
(`SliceTiming`, holding an `Option<WorkerSliceReport>`) in both
`decode_slice_frames` and `SliceStreamDecoder::finish`, through
`codec::decode_slice_report`. A phase entry with a name that is not a
`QueryPhase` name is skipped, and of two entries with one name the first is
kept. No budget check or refusal reads the report: field 1 decides what a
slice is charged. The report decides which phase of the query's cost the
slice's GETs and their wire bytes are charged to
(`PhaseAccounting::merge_worker_slice`, ADR-5559 decision 4):

- A phase the report names takes its `get_requests` and `get_wire_bytes`
  (`a_fan_out_reports_every_worker_read_under_its_phase`).
- What field 1 holds beyond the report's phases is **unattributed**, a line of
  its own in the cost report (`stats.phases`, below): every GET of a slice
  with no report (`an_older_workers_reads_are_unattributed`), a GET under a
  phase name the coordinator does not know, and the spend of an attempt
  abandoned before the one that answered
  (`a_retried_slice_counts_each_attempts_reads_once`). A report whose phases
  add up to more than field 1, in requests or in bytes, is not used, and the
  slice's GETs are all unattributed.
- Field 1's other counters (cache hits, segments opened, decoded bytes and the
  rest) have no split on the wire and are charged to `scan`.

The query's totals grow by field 1 whatever the report says
(`a_worker_slice_is_split_by_its_report_and_never_grows`). A federated
remote's summary is merged by the same rule. The report
rides in the summary frame, so its bytes count toward the coordinator's
slice byte cap like the rest of the frame, at most 370 bytes from a worker
of this build (`the_slice_report_adds_at_most_370_bytes_to_a_summary_frame`,
`a_slice_report_counts_toward_the_slice_byte_cap`). The PromQL timing block
renders it per slice under `timings.fanout` ("Stage timings (ADR-4802)").

Older peers, both ways. A worker built before the field sends no field 7, and
the coordinator records the report as not reported (`None`), never as zero.
A coordinator built before the field skips it and reads field 1 as before.
The field did not raise the protocol version: the repository's proto-record rule allows a new
field with no version change when an older reader that ignores it and an
older writer that omits it leave query answers, durability, retention and
fencing unchanged, and nothing in the report is charged to a series, sample
or memory budget or read to compute an answer.

### The log/span coordinator merge: order-independent, no dedup

The metrics coordinator merge is the order-insensitive k-way merge keyed on
`(series_id, ts, temporality)` with the provenance tie-break already described
under Flow;
duplicates there are harmless and collapse. The RLOG-family and span merges
(`merge_log_records`, `merge_spans` in `distrib/mod.rs`) differ in one decisive
way: **they never dedup.** `docs/consistency-model.md` ("logs and spans") and
ADR-0051 section 5 are explicit that logs, alerts, audit, and spans carry no
query-time dedup: a retry after a lost ack produces byte-identical rows that
are legitimately duplicate user data and must stay visible. Every record in the
pool is returned.

Correctness rests on two facts, neither of which is slice or shard atomicity
(ADR-0052 online resharding routes one stream's or one trace's segments to
different shard indices across generations, so a query window spanning a reshard
activation can land one stream's or one trace's segments in two different
slices):

- **Segment self-containment.** Every RLOG segment embeds the resource+scope
  `stream_attrs` blob for the streams it carries, and RSPAN rebuilds a span's
  whole merged `attrs` from one segment alone, so a worker reading only its
  slice's segments produces the exact per-record/per-span merged view a local
  read produces. The coordinator never re-derives attribute merging; it only
  orders.
- **Order defined on record identity, not arrival order.** The coordinator
  stable-sorts the flat pool under a stated total order over the whole record
  content (for logs: `(ts_ns, stream_id, stream_attrs, observed_ts_ns,
  severity_num, severity_text, body, trace_id, span_id, flags, attrs)`, with
  `attrs` compared by the frozen `canonical_attr_bytes` encoding so f64 values
  compare by bit pattern; for spans: `(trace_id, span_id, start_ts_ns,
  end_ts_ns, parent_span_id, name, status_code, status_message, service_name,
  attrs)`). Sorting the flattened multiset is a pure function of that multiset,
  so the shard-major slice grouping, which differs from the local per-segment
  grouping and which a reshard-straddling stream or trace makes differ
  further, never changes the result. The output is bit-identical to a local
  multi-segment read merged under the same order, which the differential test
  exercises with at least one generated case placing one stream's or trace's
  segments in two slices.

The worker applies erasure per segment, before it streams, through the same
fetch-level calls the local path makes. For metrics that is `retain_series_soa`
(and `retain_histogram_series` for native histograms), and for spans
`is_erased_span` over the span's merged attributes; both are the complete rule
for their signal. For the RLOG family it is the fetcher-level pre-filter
`retain_log_records`, threaded in through `LogQuery` erasure, which matches
per-record attributes only. The authoritative log exclusion,
`retain_unerased_log_records` over the merged resource, scope, and record view,
is not part of the fetch on either path: it runs in every reader that hands log
records to a caller (the `logs`, `alerts`, and `audit` table scans, the
export path, and the PromQL log-derived series lane, before it counts a record
into a series). A record erased only through a resource or scope attribute can
therefore cross the slice boundary; the reader's scan layer drops it before any
caller sees it. The pre-filter is per record, so it filters a stream whose
segments straddle two slices the same way in each. The worker-side erasure
tests diff a distributed slice set against a local read of the same segments
under the same predicates: they prove the two fetch paths agree, not that the
worker applies the authoritative rule, which it does not.

### The SQL-lane distributed scan (logs, alerts, audit, spans)

The two sections above describe the engine-level (queryfrag) machinery. The SQL
surface has its own distributed scan that drives log and trace *search* over the
`logs`, `alerts`, `audit`, and `spans` tables (ADR-0071;
`crates/ravel-sql/src/distributed_rlog.rs`). It fans a table scan out to worker
slices instead of scanning the local snapshot, then merges the per-slice streams
at the coordinator.

It reproduces the same total-order, no-dedup merge rule the queryfrag lane uses,
one layer up in the DataFusion plan. Each worker returns its slice as one
globally-sorted partition under the table's total-order key, and the coordinator
runs a `SortPreservingMergeExec` under that key with **nothing above it**: no
dedup node, no distinct. Logs, alerts, audit, and spans have no query-time dedup
(`docs/consistency-model.md`, ADR-0051 section 5), so every row every slice
returns stays visible, exactly as `merge_log_records`/`merge_spans` do in the
queryfrag lane. The scan machinery (`DistributedSliceScanExec`, the merge
assembly, byte accounting, schema validation) is signal-neutral and shared
across all four tables; the only per-signal surface is each table's ordering-key
column list. The slice-ticket plumbing (`WorkerSlice`, `WorkerSliceClient`,
`plan_distributed_slices`) is reused unchanged from the metrics SQL lane, since
a slice ticket pins a snapshot subset and carries no signal discriminator. The
one signal-specific thing a logs or spans slice ticket can carry is the
coordinator's pushdown, described next.

Reachability: the distributed scan is installed on a table provider through each
provider's `with_distributed_scan` (`LogsTableProvider` and the
alerts/audit/spans siblings) and is exercised end to end by the acceptance tests
(`crates/ravel-sql/tests/flight_distributed.rs`) driving `provider.scan(..)`. It
is also wired into a running server: `ravel-server` installs the
coordinator-side distributed scan on its Flight SQL service through
`RavelFlightSqlService::with_distributed_scan`, from the same live
query-worker roster and the same cost thresholds the PromQL distributed lane
uses, whenever `--distributed-query` is on in `all` or `query` mode. Absent
that flag the service runs every statement whole-set on the coordinator.

The whole seam sits behind the `flight-sql` cargo feature. The published image
builds that feature; a source build reaches this code only by asking for it.

#### Pushdown on the slice ticket (logs and spans)

A worker fragment scans under the coordinator's pushdown, so it decodes only
the blocks the predicate admits instead of its whole slice. The
coordinator extracts the pushdown from the statement's filters exactly as the
single-node scan does (`extract_spans`, `extract_logs`), and
`DistributedSliceScanExec` hands it to `WorkerSliceClient::fetch_slice_with_pushdown`
with every slice. `FlightWorkerSliceClient` writes it into the slice ticket as
an optional block after the statement and before the MAC, so a client cannot
alter it without the slice key (`crates/ravel-sql/src/flight_ticket.rs`,
`SlicePushdown`). What the block carries:

| Table | Carried | Not carried |
|---|---|---|
| `spans` | `ts_lo`, `ts_hi`, `trace_id`, the `trace_id IN` list (16-byte ids) | `duration_ns` window, `status_code` mask, `service_name`, `name` |
| `logs` | `ts_lo`, `ts_hi`, prune predicates: attribute or declared-column string/bytes equality, I64/F64/Bool range; exact-key equalities (field, key type, 8-byte key) for the KEY_IDX probe; the exact-key `IN` set (field, key type, sorted 8-byte keys) | the content channel (`has_word`, a pushed `LIKE '%literal%'`); `trace_id IS NOT NULL` and a prune predicate on a declared body column, which the ticket layout has no field for, so a worker also reads the blocks with no `trace_id` page and the blocks such a predicate excludes |

The pushdown-aware fragment is built by the provider's
`worker_fragment_with_pushdown`. No production `DoGet` calls it yet: the Flight
SQL service's slice `DoGet` decodes the ticket with `SqlTicketKeys::decode`,
which validates and drops the block, and serves only the metrics samples scan
(`crates/ravel-sql/src/flight/service.rs`). A logs and spans slice `DoGet`
that executes it is not built yet. Nor does production mint the block yet: the executor
installs a distributed scan on the metrics provider only, and a metrics slice
carries no block. What follows describes the fragment as
`worker_fragment_with_pushdown` builds it, which the tests in
`crates/ravel-sql/tests/flight_distributed.rs` drive directly.

A spans `trace_id` takes the ranged trace read, so the worker's tail probe,
footer and SKIP_IDX/BLOOM sections are recorded on the probe phase and only the
block runs holding the trace on the scan phase. A logs prune predicate drives
the same segment-stats and block pruning the single-node scan runs. A ticket
without the block decodes to the no-pushdown query. A slice served without the
pushdown still answers correctly: with a distributed scan installed the
providers report every filter as `Inexact`, so DataFusion re-applies them above
the merge and the pushdown only narrows what a worker decodes. That covers the
default `WorkerSliceClient::fetch_slice_with_pushdown`, which is the
coordinator-side client, not a worker: it calls `fetch_slice` and sends no
block, so the worker it reaches scans its whole slice. The fields that are not
carried only widen a worker's read for the same reason.

A ticket carrying the block is version 9. One without it is version 8 when it
pins the whole snapshot, and version 14 when it is a slice, which is what a
metrics slice is: the layout is version 8's, and the byte differs because the
worker's answer has the `temporality` column (ADR-5698). A worker without the
column refuses version 14 on its version byte instead of answering without it,
and `FlightTicket` decoding refuses a version 8 ticket that claims a slice, so
neither build reads the other's samples slice
(`a_samples_slice_is_version_14_and_is_not_read_as_version_8`). Version 10 is
the client
ticket of a statement over two or more signal tables, carrying one segment
group per table (see
[Statements over several signal tables](#statements-over-several-signal-tables-adr-2904)).
A slice ticket is never version 10: `verify_slice` refuses a version 10 ticket
signed under a slice key as `wrong_surface`. Version 11 is the slice ticket
whose logs block also carries the exact-key equalities the worker probes
KEY_IDX with (see the exact-key probe below); it is version 9's layout plus
that key section, so it is a slice-surface version and never a client one. A
slice ticket whose block carries no key stays version 9. Version 12 is the
slice ticket whose block carries a key set (ADR-3692 decision 6): version
11's layout plus, on a logs block, the equalities' count (0 allowed) and
equalities followed by the key-set section (field, key type, a count of 1
to 1,024, then that many 8-byte keys in strictly ascending order), and, on a
spans block, a trace-id list (a count of 1 to 1,024, then that many 16-byte
ids in strictly ascending order) after the version 9 block's single optional
trace id. Workers decode a slice ticket with `SqlTicketKeys::decode`, which
drops the pushdown block and re-plans the fragment from the statement text,
so the block never changes a worker's rows; what version 12 changes is a
mixed-version rollout, where a version 11 worker refuses these tickets on
their version byte, an error rather than wrong rows. A count of 0 or over 1,024, or
keys out of order, is `InvalidKeySet`. Versions 8 to 11 encode byte for byte
as before version 12 existed, each pinned by a golden-bytes test
(`version_11_bytes_unchanged_and_version_12_carries_key_set`). Each surface
decodes its own set: the client surface versions 8, 9, 10, 13 and 14, the slice
surface 8, 9, 11, 12, 13 and 14. Version 14 on the client surface and a version
8 ticket that is not a slice on the slice surface decode only so that the
service can refuse them as `wrong_surface`. Version 13 is a ticket that declares a body
column (see [Declared body columns](#declared-body-columns-adr-5699)):
the byte 13, then the version the ticket would have without one, then that
version's layout with a source after each column the ticket declares, and for a
body column its path. The second byte is held to the surface's own set as well. A ticket
without a body column keeps its version and its bytes. A worker on version 12
refuses a version 13 ticket on its version byte; read under its own layout, the
column would be the attribute of the same name
(`a_body_column_round_trips_as_version_13`,
`version_13_wire_bytes_are_pinned`). A version 11 or 12 ticket on the client surface is
refused as an unsupported version, as a version 10 ticket is on the slice
surface. Each surface mints only its own set: `FlightTicket::encode_for_surface`, which
`SqlTicketKeys` and the coordinator's slice client mint through, refuses a
version 10 ticket for the slice surface as `SignalGroupsOnSlice`, a
version 11 ticket for the client surface as `KeyEqualsOnClient`, and a
version 12 one as `KeySetOnClient`. A worker on version 11 refuses a version
12 ticket on its version byte. The
version moves because
the coordinator that mints a ticket and the worker that redeems it can run
different builds during a rolling upgrade, and the worker has to be able to
tell an authentic ticket it cannot read from a forged one.

The original goal was a block an older worker could ignore. That goal was not
met. The version 8 layout has no extension point: every byte after the
statement and before the MAC is a field the decoder knows, and anything else is
`TrailingBytes`. The only bytes an older decoder could skip are bytes it does
not parse, and the MAC covers the whole payload, so a skippable block would have
to sit outside the MAC, where a client could rewrite it. A worker older than
version 9 therefore refuses a version 9 ticket. Its decoder verifies the MAC
and then returns `UnsupportedVersion(9)`, but its slice `DoGet` maps every
decode error except truncation to `unauthenticated` and counts it as `bad_mac`.
From version 9 on, `verify_slice` maps `UnsupportedVersion` to `wrong_surface`
(`permission_denied`), since the error is only reported after the MAC verified
under a slice key, so a later version bump during a rolling upgrade is not
counted as a forgery. That mapping is on the dedicated slice listener; on a
combined listener a slice-key ticket that does not decode falls through to the
client path and is refused there as a malformed ticket. Every samples slice is a
version 14 ticket, so a fleet that runs builds from before and after that version
refuses slices in both directions until all servers are upgraded. The
coordinator tries one other worker and then reads the slice itself. No such skew
comes from version 9, because nothing in production mints one (see above).

The worker scan reports what it received: `SpansScanExec` prints
`trace_id=true` and `ts=[lo, hi]` when they are set, `LogsScanExec` prints its
`prune=N` arm count, and the coordinator's `DistributedSliceScanExec` prints
`pushdown=spans|logs|none`. The decoded block count is `blocks_decoded` on
`SpansScanExec` and `blocks_scanned` on `LogsScanExec`.

#### The metrics SQL lane's failure sequence

This part is the metrics SQL scan (`DistributedScanExec`,
`crates/ravel-sql/src/distributed.rs`), not the `DistributedSliceScanExec` the
rest of this section describes: the log/trace scan still propagates a worker
error straight out of its partition stream.

A heartbeat live-set keeps a dead worker registered for `3 * H`, so a slice can
be assigned to a location whose process is gone. Each metrics slice therefore
runs the same three steps the queryfrag lane runs
(`DistributedScanExec::execute`): the
assigned worker, EXACTLY ONE re-dispatch to another location in the endpoint
list, a coordinator-local read of the same slice ticket, then a typed error.
A worker's refusal under the byte, request, segment or series cap ends the
slice at once, typed as the worker's own refusal, with no re-dispatch and no
local read; a worker's memory refusal takes the next step like any other
failed attempt. When every step fails, a last cause of the budget class (such
as the local read's own refusal under the byte limit) surfaces as itself, and
any other as `SqlError::Execution` naming it. Never a partial merge.

The local step runs `RavelTableProvider::worker_fragment` over the ticket's
pinned segments -- the same plan `SqlExecutor::worker_fragment_stream` serves a
remote fetch from, against the same object store -- so a successful local read
is byte-identical to the remote result it replaces. Its store spend is folded
into the query's own phase accounting by the scan, not counted a second time as
wire bytes.

A step is taken when the previous one fails either at construction
(`WorkerSliceClient::fetch_slice` returns `Err`) or on the FIRST POLL of its
stream, which is where a lazily-dialed channel surfaces a refused or reset
connection and therefore where a dead worker usually appears. Every attempt is
probed for its first batch before the partition emits anything, so both shapes
are caught; a failure *after* the first batch is not re-dispatchable and
surfaces typed, because restarting the slice would feed the coordinator's
`SortPreservingMergeExec` a second, out-of-order run of the same rows.
`SliceFallbackCounters` counts the steps per query, split so a re-dispatch to
another worker and a coordinator-local read are never pooled into one figure.

Two things this lane does not have, and the queryfrag lane does: rendezvous
placement (slice `k` goes to roster entry `k % len`) and a quarantine map (a
dead location is retried by the next statement rather than skipped). Both need
state shared with the PromQL router. The roster itself already excludes the
coordinator's own endpoint, which the fleet live-set otherwise always contains:
the coordinator serves its own slices through the local path, so dispatching one
to itself over Flight would be a wasted hop.

### Budgets and the fault matrix

The coordinator re-enforces the query's budgets over the folded per-slice
accounting, so a worker that under-reports or lies about its own spend cannot
overrun the caps: the distinct-series cap is checked as each slice's series
arrive, and the bytes-scanned cap is checked against the saturating fold of
every slice's reported cost (saturating, never wrapping, so a counter near
`u64::MAX` clamps rather than slipping under the cap). Every slice's real
spend is folded into the query's live accounting handle before any failure or
fallback, so the reported cost reflects work already paid for: a query that
fetches remotely and then re-runs locally (a version-skew fallback) reports
both, never one.

Failures map to the same typed outcomes the local path produces:

- **Worker unreachable or mid-stream loss:** re-dispatch the slice to the
  next rendezvous worker once, then run it on the coordinator, then fail
  typed. Never a partial merge.
- **`SnapshotInvalidated`** (a pinned segment vanished under concurrent
  GC/compaction): all invalidated slices collapse to the single retryable
  error the local path raises for a vanished segment, so the engine
  re-resolves the snapshot and re-dispatches the whole query once, not once
  per slice; a second occurrence fails.
- **`Corrupt`:** terminal immediately, no retry, matching local semantics
  (retrying could mask corruption behind a clean local read).
- **A data object outside the worker's reader window** (ADR-2708 D5a): the
  worker answers `Unsupported`, not `Corrupt`, and the coordinator runs the
  query locally. The local read refuses the same object with the same
  out-of-window error when the coordinator's window does not cover the
  version either, so a distributed query answers what a local one does.
  A federated remote is different; see the `Unsupported` paragraph under
  Cross-cluster federation.
- **Budget trip** on a slice or on the folded total: the same typed
  `TooManySeries` / `TooManyBytesScanned` errors the local path produces.
- **Deadline:** the coordinator deadline (already bounded by the `sys/gc`
  `max_query_duration` that keeps workers inside the GC protection horizon)
  cancels the fan-out; stream teardown reaches workers and drop-based
  cancellation frees their GETs and permits.
- **Protocol version mismatch** (rolling deploy), a **`Profiles` signal**, an
  **unwired log/span fetcher**, or a **matcher-bearing log/span slice:** the
  worker answers `Unsupported`, and the
  coordinator silently falls back to fully local execution for the whole
  query, never an error and never a partial result. This is the load-bearing skew
  direction: a *new* coordinator against an *old* worker that predates the
  log/span fan-out sees `Unsupported` for Logs/Alerts/Audit/Spans and degrades
  to local execution, so the new `LogRecordFrame`/`SpanFrame` variants never
  reach a coordinator that cannot decode them (an *old* coordinator never
  dispatches these signals). Intra-cluster execution is all-or-nothing; only
  cross-cluster federation (below) ever returns partial.

Fragment admission runs under a separate internal workload class with its own
cap, so a coordinator holding a client-query permit can never deadlock
waiting on fragments that need the same pool.

## Cross-cluster federation (ADR-0071)

A coordinator can fan a read out to remote clusters and merge their series
into the same k-way merge that unions its own selectors (the pool described
under Flow). Federation is opt-in per deployment: each remote is one
repeatable `--remote-cluster` flag on `ravel-server`, whose value is a
comma-separated spec (`name`, `endpoint`, and `credential-file` required;
`tls`, `tls-ca-file`, `skip-unavailable`, and `soft-timeout` optional).
`--remote-cluster-soft-timeout <duration>` sets the default bound on how
long the coordinator waits on a remote before treating it as partially
unavailable, and a remote's own `soft-timeout` key overrides it. A
deployment with no `--remote-cluster` flag runs exactly the single-cluster
path. The operator guide is docs/guides/distributed-query.md.

Both the value-bearing endpoints (`/api/v1/query`, `/api/v1/query_range`)
and the discovery endpoints (`/api/v1/series`, `/api/v1/labels`,
`/api/v1/label/<name>/values`) federate, through the SAME `Federation`
coordinator and with identical semantics. A discovery request
sends its matchers and window to each remote; the remote resolves under its
own tenant auth, enforces its own admission/limits/erasure, and returns
series whose identities are unioned into the local discovery pool. The only
difference is what each keeps from the remote's response: the query path
keeps sample runs and merges them per timestamp, while the discovery path
keeps only `(series_id, labels)` identities (it enumerates series, not
samples). `skip_unavailable`, the skipped-cluster warnings, and the partial
marker behave identically on both paths: `skip_unavailable=false` fails the
request typed on a remote failure or timeout, and `=true` continues, names
the skipped cluster in the response envelope's `warnings`, and sets the
partial-coverage marker on the query stats. A single-cluster deployment runs
the byte-identical local discovery path (`fetch_all_series`); no federation
context means an empty, cheap fan-out.

### Two credential models, one wire type

ADR-0071 fetches carry a `Scope` on the `FetchRequest`. The two values are
not two transports; they are two trust boundaries over the same gRPC
service, and the distinction is a security invariant, not an optimization:

- **`Pinned` (intra-cluster slice).** A worker inside the coordinator's own
  cluster is handed a short-lived fragment token and the already-resolved
  `tenant_hash` on the wire. The worker trusts the coordinator: it uses the
  wire `tenant_hash` directly. This token is a slice credential, never a
  cross-cluster credential, and a remote cluster must reject it (see the
  `federation_rejects_the_fragment_token` test in
  `services/ravel-server/src/distrib.rs`).
- **`Resolve` (cross-cluster federation).** A remote cluster is a separate
  trust domain. The coordinator authenticates to it with an ordinary
  per-remote tenant credential (the `credential` on `RemoteClusterConfig`),
  and the remote resolves the tenant from *its own* `TenantResolver` applied
  to that credential, never from the wire `tenant_hash`, which it
  overwrites with the locally resolved value. A federated request therefore
  cannot name a tenant the presented credential does not authorize on the
  remote, exactly as a direct client request to that remote could not.

`RemoteClusterConfig`'s `Debug` is hand-written to print `credential:
<redacted>` so a config dump never leaks the operator secret.

The `Resolve` credential authorizes one tenant's data on the remote, so it
belongs to **one local tenant**: `RemoteClusterConfig::tenant` names it, and
`Federation::fetch` selects a remote by the caller's `TenantHash` before
dispatching anything. A query from any other local tenant presents no
credential and receives no remote series; a local tenant no remote names runs a
fully local query, reported complete rather than partial, because a remote it
holds no credential for is outside its query rather than missing from it. Two
local tenants sharing a remote endpoint is two `RemoteCluster` entries, each
with its own credential.

An entry with `tenant: None` is unkeyed and reachable by every local tenant.
That is the shape of a deployment written before the mapping existed, and it is
safe only where the coordinator runs queries for one local tenant, so
`ravel-server` refuses one at startup whenever it can serve more than one.
That covers a second `--tenant-token` tenant, a dynamic resolver, an
`--alert-rules-file` naming a tenant no token does, because the alert evaluator
queries the same federated engine, and `--tenant-hash-key-file` set (a keyed
bucket, which is the default for a fresh bucket) in All, Gateway or Query mode.
Those three modes install the durable `sys/auth` bearer resolver, so a tenant
can be onboarded without a restart, and the guard applies in all three; of
them, only All and Query serve queries. On a keyed bucket every
`--remote-cluster` needs `tenant=`, even with a single `--tenant-token`. The operator guide states which
configurations that covers:
docs/guides/distributed-query.md.

### Partial coverage is always surfaced, never silent

A federated query can return a correct-but-incomplete result when a remote
is slow (soft-timeout) or unreachable (`skip_unavailable`). This is never
silent: the query stats carry `partial: true` and one operator-facing
warning per degraded remote, merged into the Prometheus JSON envelope's
`warnings`. The warnings name only the operator-facing cluster name; remote
IP:port and errno are redacted out, because a client that reads the envelope
is not entitled to the coordinator's internal topology.

As of `PROTOCOL_VERSION` 3 (ADR-0096 decision 3 step 4) a native-histogram
frame is real data this build decodes and merges, so a malformed `Hist` frame
is corruption, never a coverage gap: it fails the query typed as a
`Federation` "malformed response" fault regardless of `skip_unavailable`, the
same as a malformed scalar frame. This is sound because the version gate (the
request-level check on the remote and, intra-cluster, the routing filter)
guarantees a `Hist` frame only ever reaches a coordinator whose version matches
the sender's, so if one arrives and fails to decode that is real corruption, not
a version-skew coverage gap. A version-skewed remote instead answers
`Unsupported` for the whole request (below), which is the coverage-gap path.

A remote that answers `Unsupported` for the whole query is the federation analog
of the intra-cluster skew fallback: a
remote resolves its own snapshot, so `Unsupported` can only mean "this cluster
does not serve this query kind yet", an availability/coverage property, not a
wrong-data one. The concrete cases are a remote running code that predates the
log/span fan-out (it rejects a Logs/Alerts/Audit/Spans query with `Unsupported`,
its `run_slice_inner` rejecting every non-Metrics signal) and a remote on an
older `PROTOCOL_VERSION` (its request-level version check answers `Unsupported`).
Federation routes that
through the same `skip_unavailable` path an unavailable
remote takes: under `skip_unavailable=true` the cluster is skipped, coverage is
marked partial, and the warning names only the operator-facing cluster (the
remote's internal status text is redacted out); under `=false` it fails with a
typed `Federation` error naming the cluster. Treating it as a non-skippable hard
fault would defeat exactly the availability `skip_unavailable` exists to provide
during a mixed-version fan-out rollout. The same path takes a remote that
answers `Unsupported` because one of its data objects is outside its reader
window (ADR-2708 D5a), so a federated query does not surface that object as
the local 422: with `skip_unavailable=false` the client gets the retryable
`QueryError::Federation` (503); with `skip_unavailable=true` it gets 200 with
partial results and the `remote cluster X unavailable; results are partial`
warning. Federation composes over all five fan-out
signals with no code beyond the per-signal `SliceFetcher`, and a per-signal
federation test proves it rather than assuming it.

#### The engine API cannot hand a caller a value without its coverage

Warnings in a response envelope only help a caller that reads an envelope,
so the engine API carries the same signal in its types (ADR-0071 "partial
results are consent-gated and envelope-visible" amendment, decision 4). The
bare convenience wrappers `QueryEngine::{instant, range, resolve_series}`
return their value paired with a `#[must_use] Coverage`
(`Complete | Partial { skipped }`), derived by `Coverage::from_stats` from
the same `QueryStats` their `_with_stats` sibling returns. Nothing new is
tracked; the wrappers cannot drop what the fan-out already recorded.
A caller that does not care must bind the coverage to a name, which puts the
decision to ignore it where review can see it. The `_with_stats` and
`_with_stats_annotated` variants are unchanged and remain the source for the
wire rendering.

The alert evaluator (`services/ravel-server/src/alerting.rs`, `run_query`)
is the caller this matters most for, and it treats `Coverage::Partial` as a
failed evaluation (amendment decision 5): the rule is logged, counted in the
tick's `rules_failed`, its prior alert state is left untouched, no transition
record is written, and the next tick retries. A rule can therefore never fire
or resolve on data a skipped cluster never returned. There is deliberately no
per-rule opt-in to evaluate on partial coverage; that policy belongs with the
alerting surface's own work.

### Cross-cluster duplicate tie-break limitation

The merge resolves a duplicate `(series_id, ts)` of one temporality under the
total order in docs/catalog-and-mvcc.md (created_unix_ns, writer_epoch,
writer_seq, in-page index). Those provenance fields are meaningful only *within* one
cluster: two clusters can mint the same `(writer_epoch, writer_seq)` for
unrelated writes. Federation therefore assumes disjoint series identity
across clusters: the intended deployment is region- or tenant-sharded, so
one series lives in exactly one cluster. When the same `(series_id, ts)`
does arrive from two clusters with different values, the winner is
unspecified (whichever the total order happens to order first); the merge
still emits exactly one sample per timestamp and temporality and never
duplicates or crashes. Making a cross-cluster tie-break deterministic on value
would need a cluster-identity component in the order, which would need its own
ADR: the behavior above is *defined* only for
disjoint cross-cluster series identity, and this limitation is recorded both
here and as a code comment at the merge site (`is_greater` in
crates/ravel-segment/src/merge/runs.rs).

The discovery endpoints (`/api/v1/series`, `/api/v1/labels`,
`/api/v1/label/<name>/values`) federate too, but their
cross-cluster union carries no such ambiguity. Discovery enumerates series
*identity*, and a `SeriesId` is a canonical function of a series' labels, so
the same id from two clusters always carries the same `LabelSet`: the union
is a plain set union of identities with no per-sample provenance to tie-break
on, and duplicate cross-cluster identities collapse cleanly regardless of
which cluster's writers minted the samples. The provenance-tuple limitation
above is therefore specific to the sample-merge path; the discovery union is
well-defined even for mirrored-ingest deployments.

## Query cost accounting and estimate (ADR-0044)

Every query carries a `ravel_types::accounting::QueryAccounting` handle,
created once per query attempt and passed explicitly (never thread-local
or task-local, since the fetch path fans out across `buffer_unordered`).
It is recorded at existing funnels only, never at scattered call sites:

- `SegmentFetcher::guarded_get` (crates/ravel-query/src/fetcher.rs), for
  every metric-path store call: `s3_requests`/`s3_bytes` split by op
  (get/list/head), `bytes_reused` (bytes served from an already-fetched
  region without a second GET), `decompressed_bytes`, `segments_opened`,
  `series_matched`.
- `LogSegmentFetcher::fetch_accounted` (crates/ravel-query/src/
  log_fetcher.rs), so the log path is accounted like the metric path
  instead of being silently free. `QueryEngine::new` (engine.rs) builds
  the `LogSegmentFetcher` it owns and wires it to the engine's shared
  `GetLimiter`; the production SQL callers reach the tenant-aware accounted
  funnels: `logs_scan` through `scan_accounted_with_tenant` and
  `scan_accounted_with_tenant_subset`, `alerts_scan` and `audit_scan`
  through `fetch_accounted_with_tenant`.
  The plain `fetch` remains for callers that pass no accounting handle.
- `Catalog::guarded_get`/`guarded_list_all` (crates/ravel-catalog), for
  every catalog-side store call `Catalog::resolve` makes on the query's
  behalf: `s3_requests`/`s3_bytes` for the resolve LISTs and GETs, plus
  `cache_hits`/`cache_misses`/`cache_bytes` for the record cache.
  `QueryEngine::resolve_unadmitted` calls the catalog's accounted resolve
  with the same handle the query attempt reports, so these counters are
  live in the snapshot today, not zero.

`s3_requests` counts store calls: one per `get`, `list` page or `head`.
The catalog's resolve funnel and the `ravel-query` fetchers also add the HTTP
requests a GET issued beyond its first to a separate counter,
`s3_get_extra_requests` (ADR-5171 decision 2), which no budget reads and
`total_s3_requests()` leaves out. "Store calls and HTTP requests" under "JSON
response shape" below says where the two are rendered and when the second is
a bound, not a count.

A `QueryAccountingSnapshot` (point-in-time copy via `.snapshot()`) is
attached to `QueryStats` alongside the existing `segments_fetched`/
`segments_pruned`/per-run `FetchStats` (`raw_f64_pages`/`raw_f64_bytes`,
narrower than `decompressed_bytes`: only `ValPageKind::RawF64` pages).

### Per-phase split

The pooled `QueryAccountingSnapshot` above sums every GET a statement
issues into one counter: the resolve's commit-record reads, the
plan-phase footer/skip-index probe, the segment catalog fetch, and the
actual block/page data reads all land in the same number, so a pooled
figure alone cannot say which stage is responsible for a runaway
request count.

`crates/ravel-query/src/phase_accounting.rs`'s `PhaseAccounting` wraps
six independent `QueryAccounting` handles, one per phase, using this
doc's own vocabulary:

- **resolve** -- the catalog snapshot resolve's commit-record GETs
  (`Catalog::resolve_pruned_with_generations` and friends).
- **plan** -- footer/skip-index probing to build a fetch plan
  (`SegmentFetcher::open_segment`, `LogSegmentFetcher::plan_segment`; see
  "Segment catalog fetch: whole-object vs sparse catalog-probe" and
  "Selective (predicated) logs scan: request count" above for what a plan
  phase does per format).
- **probe** -- the segment catalog fetch itself: whole-object, sparse
  catalog-probe, or whole-object-fallback (`SegmentFetcher::decode_selected`).
- **scan** -- the actual block/page/chunk data reads
  (`SegmentFetcher::fetch_scalar_pages`/`fetch_histogram_pages`,
  `LogSegmentFetcher::scan_accounted_with_tenant`).
- **keyIndex** -- the key-index leaf reads of the tier-2 router on a spans
  `trace_id =` lookup or a logs declared-key equality (ADR-3692 decisions 3
  and 4, "Tier-2 router" below), the
  KEY_IDX prefix and bucket reads of such a lookup (`SpanSegmentFetcher`'s
  ranged trace path, ADR-2707 decision 5) and of a logs exact-key equality
  (`LogSegmentFetcher::plan_segment_keyed`, see "Exact-key probe" under
  "Declared typed attribute columns" below). The store's GET latency histogram has no key-index slot, so
  these reads are timed there under `probe`. Its `decompressedOutputBytes`
  is what the probe decoded: per probed object, the KEY_IDX prefix
  (`[0, prefix_len)`, stored as is) once it parses, plus each bucket frame
  that decodes, at its declared length (`entry_count x 12`, which the decode
  checks the zstd output against). A bucket the prefix names empty is not
  read and adds nothing. The bytes count whether they came from a GET, the
  read cache or the footer suffix, since the read cache holds frames as stored
  and each probe decodes them again. On a small bucket this figure can be
  below the wire bytes: the frame's 8-byte header and zstd framing outweigh
  a few entries.
- **fetch** -- late materialization's phase-2 row fetch (the SQL logs scan's
  `RowFetchSource`): every GET it issues for the surviving rows' remaining
  columns, its metadata GETs and its BLOCKS ranges alike
  (`ReadPhases::FETCH` charges both to `fetch`), so the phase-2 reads never
  land on `probe` or `scan`. The pages it decodes are charged here too:
  its `page_bytes_decoded` is phase 2's alone.

The time each of these phases spent on a PromQL request (busy, union, wait
and compute) is in `stats.timings.phases`; see "Per-phase sums" under
"Stage timings (ADR-4802)" below.

Decode (turning fetched bytes into typed samples/rows) is deliberately
not a seventh phase: it issues no store request, so it has nothing to
attribute a request or wire-byte counter to. Its own byte figures
(`decompressed_bytes`, `page_bytes_fetched`/`page_bytes_decoded`) stay on
whichever handle its call site is passed -- by convention the `scan`
handle, since decode follows a scan in this crate's fetch pipelines, and
the `fetch` handle for late materialization's phase-2 decode.

`PhaseAccountingSnapshot::pooled()` sums all six phases back to one
pooled number: `QueryStats::accounting` is computed as
`phase_accounting.pooled()`. `QueryStats` additionally carries the
full `phase_accounting: PhaseAccountingSnapshot` for callers that want
the split.

Two kinds of read have a split of their own:

- Federation and distributed fan-out (`federate_discovery`,
  `federate_scalar`, `distrib::client`'s `SliceFetcher`) cross a wire
  boundary as one pooled `QueryAccountingSnapshot`
  (`SliceResponse.accounting`) beside the worker's slice report. A worker's
  GETs are merged phase by phase from the report, what it leaves out is
  unattributed, and every other counter is charged to `scan` ("The worker's
  slice report (ADR-4802)", above).
- `LogSegmentFetcher`'s three streaming entry points that return a live
  `LogSegmentScan` (`scan_accounted_with_tenant`,
  `scan_whole_accounted_with_tenant`, `scan_accounted_with_tenant_subset`)
  keep writing deferred `page_bytes_fetched`/`page_bytes_decoded` into
  their stored `QueryAccounting` handle after the constructing call
  returns (`LogSegmentScan::finish`, ADR-0107 decision 4, run from
  `next_block`'s exhaustion arm or from `Drop`). A disposable
  `PhaseAccounting` buffered and merged once before return -- the pattern
  used everywhere else in this split -- would silently drop those later
  writes, so these three keep taking a plain `&QueryAccounting` and are
  `scan` phase by construction instead, documented at each call site.

`ravel-sql`'s `SqlExecutor` builds its own `PhaseAccounting` per attempt
too: `SqlOutcome.phase_accounting` is the same split,
`SqlOutcome.accounting` its `.pooled()` counterpart, and `SqlOutcome.io_shape`
the SQL-side `QueryIoShape` (`sql_io_shape`, `executor.rs`). It is rendered
on `/api/v1/sql`'s JSON response the same way (see "JSON response shape"
below), but the split still does not reach `ravel-bench`'s
`sql_latency_bench` report, which reads only the pooled totals.

### Pre-execution cost estimate

The estimate has two parts, computed at two different moments, because
one moment cannot cover both (ADR-0044 decision 3, amended).

**The catalog term**, computed before `Catalog::resolve` runs:
`Catalog::estimated_catalog_requests` bounds the store requests resolve
will issue before it has listed anything, from inputs the planner already
has going in. Two pieces: one LIST per `(shard, hour)` pair, `shard_count`
times the number of hour buckets the padded window spans, with no snapshot
HEAD to shorten the listed suffix, plus
`SNAPSHOT_WINDOW_REQUESTS_UPPER_BOUND`, a fixed constant covering the
snapshot-window path (`Catalog::resolve_snapshot_window`) that
`resolve_impl` always tries first whenever the window is non-empty, before
any LIST runs. This term is folded into `estimated_requests`
unconditionally, including when the window resolves to zero segments, so a
fully-pruned window still carries a non-zero request estimate against its
non-zero actual request count.

`SNAPSHOT_WINDOW_REQUESTS_UPPER_BOUND` is not a structural bound and is the
one open gap in this estimate (see its doc comment in catalog.rs): it
covers one HEAD GET (always attempted), one part GET (capped at 1 because
every writer today emits exactly one part (v1 writes exactly one part,
even though the wire format's `repeated SnapshotPartRef parts` allows
more)), and one postings GET (worst case, for
an equality `__name__` filter). Part count is only knowable after the HEAD
GET this constant exists to avoid, so a future multi-part writer (the
sharding escape hatch the format already reserves) would silently make
this an under-estimate again. ADR-0044 decision 3 does not account for the
snapshot-acceleration path at all; this is flagged there as an open
question, not resolved by a data-dependent bound here.

**The segment term**, computed after `Catalog::resolve` returns a pinned
snapshot and before any page fetch: `engine::estimate_cost` computes the
rest of the `CostEstimate` from fields already on that snapshot's
`SegmentRef`s (`object_size`, `sample_count`, `series_count`); nothing
about the fetch plan needs to run first because it is deterministic
given the matchers.

Both terms are an upper envelope, never a prediction: every quantity the
planner cannot bound exactly takes the worst case, because
under-estimating is the failure that matters once a later ADR enforces a
budget on this number.

The PromQL estimate covers the coordinator's own resolve of the metrics
snapshot; a query naming a log metric (`ravel_log_lines`,
`ravel_log_bytes`) also spends through the log lane, and a federated query
also spends through each remote that answered; neither is in the estimate,
so such a query reports every estimate component unbounded and
`estimate_is_upper_envelope` false. A distributed fetch that falls back to
fetching locally after a worker answered `UNSUPPORTED` spends on the same
segments twice, which the estimate does not count either, and so does a
distributed slice that answered after a retry or a reroute: the slice's
response carries the spend the attempts abandoned before it reported
(ADR-0071), so its accounting can count some of its segments more than
once. A retry whose abandoned attempt reported nothing (a transport loss
before any summary) carries no spend and is not one of these. Nor does the
estimate count the label-value route's key-index leaf GETs (ADR-3694
decision 3), which run after it is computed: a query whose route issued at
least one leaf GET is one of these too. That spend
lands
in `QueryStats::accounting`, and `QueryStats::estimate_excludes_spend` is
true for each of these queries; the MCP envelope reads it. A federation
whose remotes were all skipped unanswered folds no remote spend and leaves
the flag false.

Constants (crates/ravel-query/src/engine.rs):

- `OPEN_REQUESTS_PER_SEGMENT = 2`: `open_segment`'s footer GET plus the
  worst-case one extra `NeedRange` chase.
- `CATALOG_REQUESTS_PER_SEGMENT = 4`: the sparse catalog-probe path's
  worst-case coalesced GET count over LABEL_DICT/SERIES_IDS/
  SERIES_META_CHUNKS/SERIES_IDX; the whole-object and below-threshold
  paths cost strictly less.
- `PAGE_REQUESTS_PER_RUN = 2` per matched series: a TS run and a VAL (or
  HIST) run, before `ensure_ranges`' `covers()` dedup can ever reduce it.
- `STORE_BYTES_SAFETY_FACTOR = 2` applied to `object_size`: covers
  re-reading a segment across a retry (snapshot invalidation) without
  claiming a tighter per-page bound than the catalog can prove pre-fetch.
- `Catalog::estimated_catalog_requests(window, now_ns)`: the catalog term,
  `shard_count * hour_buckets_spanned` LISTs plus
  `SNAPSHOT_WINDOW_REQUESTS_UPPER_BOUND` (3) for the snapshot-window path,
  computed pre-resolve.
- `segment_decompressed_bytes_upper_bound` applied per segment for
  `estimated_decompressed_bytes`, derived from the segment's own value
  kinds rather than one constant, per ADR-0044's amended requirement.
  `SegmentRef::sample_count` aggregates scalar and native-histogram
  samples with no split by kind, so this bounds every sample at
  `ReaderLimits::max_page_uncompressed_bytes` (the page-size ceiling no
  decoded sample can structurally exceed), capped again by twice
  `ReaderLimits::max_section_uncompressed_bytes` (a segment carries at
  most one VAL_PAGES and one HIST_PAGES section). This never
  under-shoots, but is deliberately loose for scalar-only segments:
  closing that gap needs a persisted per-kind sample count, which is a
  frozen-format change, not something this estimate can derive today.

`prefetch` fans out one independent fetch per selector against the same
shared snapshot, so `estimate_cost` takes a `fetch_multiplier` (the
selector/plan count; 1 for the single-fetch `resolve_series_inner` path)
and scales every estimated quantity by it: an N-selector query can cost
up to N times a single per-segment pass.

Each query records the estimate and the actual accounting snapshot side
by side, so the estimate's accuracy is itself measurable before anything
enforces it. `CostEstimate::divergence` computes the actual/estimated
ratio per quantity for that purpose. The estimate is recorded but never
enforced.

### Tracing spans

`tracing::instrument`/`debug_span!` spans on the query path, named for the
phase they cover: `catalog_resolve` (`Catalog::resolve_impl` in
`ravel-catalog`), `segment_open` (`open_segment`), `catalog_decode`
(`decode_selected`), `page_fetch`
(`fetch_scalar_pages`/`fetch_histogram_pages`), `decode`
(`build_scalar_decodes`/`build_histogram_decodes`), `evaluate` (wrapping
the evaluator call in `instant_inner`/`range_inner`). `catalog_resolve`
lives on the catalog's own resolve body rather than ravel-query's
`resolve_unadmitted` wrapper, so every caller of `Catalog::resolve*` gets it,
including ravel-sql's executor, which calls
`resolve_pruned_with_accounting` directly and never reaches the ravel-query
wrapper.

Each phase span also records the per-span byte/request counts ADR-0044
decision 5 requires, scoped to that call's own work rather than the whole
query. Except on `catalog_resolve`, these come from values local to the
phase (the bytes and request count of the GET/decode calls that
invocation makes itself), not from a before/after `QueryAccounting`
snapshot delta. A delta would be wrong for every fetch/decode phase: the
segment futures run concurrently over one shared `QueryAccounting` handle
(`buffer_unordered` in `engine.rs`), so a sibling segment's GETs land
between one phase's two snapshots and the delta would fold their cost into
this span. These GET counts are store-sourced only: `guarded_get` routes
cache-eligible ranges through the ADR-0046 read cache, and a cache hit
serves bytes with no store round trip at all (`record_cache_hit`, never an
`AccountedOp::Get`), so it contributes zero requests and zero bytes to the
span. Each `guarded_get` call returns its own `{requests, bytes}` cost,
`{1, len}` for a store GET this call made (the uncached path, or the cache
miss's single-flight leader that ran the fetch) and `{0, 0}` otherwise: a
cache hit, or a late serve, which is a single-flight follower riding another
caller's in-flight GET on either cache kind, or a read whose flight's RAM
recheck found bytes another flight admitted after its peek missed (a
follower of that recheck on either cache kind, and on the RAM-only cache the
leader that ran it too). A late serve is a cache miss in `QueryAccounting`,
not a hit; the log path below and the span whole-object read follow the same
rule. The
caller folds those costs in, so the store-vs-cache decision lives once, at
the seam that already knows it. `segment_open` sums the store-sourced cost
of its own one or two `guarded_get` calls; which of those can reach zero on
a warm cache depends on the first GET's shape. A segment at or below
`DEFAULT_WHOLE_OBJECT_THRESHOLD` reads its whole object with a
`GetRange::Full` first GET, which is cache-eligible, so both its GETs (and
thus the whole `segment_open` cost) are zero on a fully warm cache. A
segment above the threshold reads its footer as an absolute tail range
(`GetRange::Range(object_size - suffix_len, object_size)`), which
`guarded_get`'s `cacheable_range` routes through the cache keyed by content
hash plus absolute range, so that GET too is zero on a warm
cache and `segment_open`'s cost reaches zero for such a segment. The one
exception is a segment ref with no `object_size`, which cannot form an
absolute range and falls back to a `GetRange::Suffix` first GET that
bypasses the cache (a suffix has no total size to fabricate a hit from);
that fallback is counted by `SegmentFetcher::suffix_fallbacks` rather than
taken silently, and no production RSEG ref reaches it (the commit record
always records the object size). `page_fetch`
records the store-sourced count and bytes `ensure_ranges` reports for the
coalesced GETs it issued on that call; those are `GetRange::Range` GETs,
which are cache-eligible, so this phase's cost is the one that reaches zero
on a warm cache even for an above-threshold segment (a warm range adds
nothing); `decode`
sums each `decode_run`/`decode_histogram_run`'s own decompressed output. Only `catalog_resolve` still uses a snapshot delta, and correctly:
it runs once per query handle, sequentially, before any concurrent fetch
work starts, so nothing else writes the handle across its window. The
fields: `s3_requests`/`s3_bytes` on `catalog_resolve`, `segment_open`, and
`page_fetch`; `segments_pruned` on `catalog_resolve`; `series_matched` on
`catalog_decode`; `decompressed_bytes` on `decode`. The log-signal path
(`LogSegmentFetcher::fetch_accounted` and the production
`fetch_accounted_with_tenant`) carries the same `page_fetch` and `decode`
span names. What `page_fetch` records there depends on the object's size
(ADR-0107): at or below the block-range threshold, its one whole-object GET,
or zero on a cache hit or a late serve; above it, the total store GETs this
read's block-range sequence issued itself (probe, directory sections,
coalesced candidate-block ranges) and the bytes they moved, again zero when
every extent was a cache hit or a late serve.

On the log-signal path `decompressed_bytes` is the bytes zstd produced on
the RLOG scan and plan paths, both whole-object and ranged: the directory
sections the scan reader opens (`RlogReader::new` over STREAM_DIR, FIELD_DIR,
SKIP_IDX, PAGE_DIR) plus every block page the scan decodes plus, for a
postings-eligible arm, the one POSTINGS term block
`PostingsSection::probe_accounted` decompresses to resolve it, and, on the
plan path, the SKIP_IDX/FIELD_DIR a selective query decompresses to count
survivors. A section stored raw contributes nothing; a zstd one contributes
its decompressed output's actual length. It is zero on a query that opens no
RLOG section, and, unlike the wire-byte counters, it does not fall to zero on
a warm cache: a scan served entirely from the fetcher cache still decompresses
what it decodes, which is what makes this the figure that attributes a warm
run's engine time.

A decode charges no phase tag of its own: it adds to whichever
`QueryAccounting` handle its caller passed in, the same handle that read's
wire bytes are already charged against. The scan reader's own directory
decode lands on the `scan` phase handle (folded once at scan exhaustion by
`LogSegmentScan::finish`); a plan-phase survivor-count decode lands on the
`plan` handle. An above-threshold ranged fetch decodes SKIP_IDX itself (and,
on a version-4 object, PAGE_DIR) to resolve candidate blocks and their pages
before the scan reader opens the fetched buffer and decodes every directory
section again to build its own indices, so the ranged path's figure counts
SKIP_IDX and PAGE_DIR twice: once for locating the blocks before the buffer
exists, once for opening the reader over what was fetched. Both decodes are
real zstd work the query paid for. The whole-object path never separately
decodes a directory section before the scan reader opens it, so it carries no
such double count. A stream-attribute-equality query's STREAM_DIR resolution
(`LogSegmentFetcher::matching_streams`/`fetch_stream_dir`) decompresses the
same way, on whichever handle its own caller passed in. Spans (RSPAN) do not
yet report decompressed bytes.

Span fields otherwise carry only bounded values: `tenant_hash` as a hex
string, `object_size`, matcher/series counts, and fixed-set kind strings
(`page_kind`, `eval_kind`), never query text, label values, object keys,
or `shard` (ADR-0044 decision 5's rejected alternative 6: shard is not a
label), the same allowlist ADR-0044 sets for `/metrics` labels.

### JSON response shape

`GET /api/v1/query` and `/query_range`'s `stats` object carries these
cost fields alongside the existing `segmentsFetched`/`segmentsPruned`
(the stage wall time under `stats.timings` is in "Stage timings
(ADR-4802)" below):

- `stats.accounting`: the `QueryAccountingSnapshot`, split by op for the
  S3 counters (`s3GetRequests`/`s3GetBytes`, `s3ListRequests`/
  `s3ListBytes`, `s3HeadRequests`/`s3HeadBytes`), plus `cacheHits`/
  `cacheMisses`/`cacheBytes`, `lateServedBytes`, `decompressedBytes`,
  `segmentsOpened`, `seriesMatched`, `bytesReused`, `peakIntermediateBytes`, and the
  pre-existing per-run `rawF64Pages`/`rawF64Bytes`. `s3GetRequests` counts
  store calls, not HTTP requests, and this rendering carries no
  `s3GetHttpRequests` (see "Store calls and HTTP requests" below).
  `segmentsOpened` is the
  number of data objects whose footer this query decoded, counted once per
  object per selector fetch: an object pruned before its footer was opened
  does not count, and one object read by several ranged GETs still counts
  once. The engine does not dedupe across selectors, so an expression with
  N log selectors that all read one object counts that object N times
  (`two_log_selectors_on_api_v1_query_count_each_footer_once_per_selector`
  in `crates/ravel-query/tests/log_series_engine.rs`). A log object that is
  read a second time after its footer was decoded is opened again ("Log
  selectors" above) and counts twice. The metrics lane
  fetches once per distinct matcher set (`distinct_plans_by_matcher`) and
  each such fetch opens its objects through the RSEG fetcher, so selectors
  with identical matchers share one count and selectors with different
  matchers count an object once each. No `segmentsPruned`
  here: `stats.segmentsPruned` (below) is the sole source. For the metrics
  lane it is `Catalog::resolve`'s own postings-pruning count. For the log
  lane it comes from the lane itself: a segment that any plan fetched (it
  passed the time-window and stream-directory checks) counts once as
  fetched, and `segmentsPruned` is the rest of the resolved snapshot. The
  log lane's catalog resolve passes no name filter, so it prunes nothing
  of its own.
- `stats.segmentsPrunedByDictionary`, `stats.segmentsProbedTwoStep`,
  `stats.dictionaryProbeSwitchedOff`: the dictionary-first probe's figures
  (see "The dictionary-first probe and its per-plan gates"). The first
  counts objects dropped because their LABEL_DICT lacked a matched name or
  value; the second counts objects that paid the two-step probe's dictionary
  GET, so an object whose LABEL_DICT the footer tail already held is not in
  it; the third is whether any selector plan's gate switched to the one-step
  probe.
- `stats.estimate`: the `CostEstimate`, carrying `estimatedRequests`,
  `estimatedStoreBytes`, `estimatedDecompressedBytes`, `segments`,
  `series`.
- `stats.phases`: the same GETs and bytes `stats.accounting` pools, split
  by phase (`PhaseAccounting`, ADR-0927 decision 7). An array of one object
  per `QueryPhase`, in
  `QueryPhase::ALL` order, each phase present one time only: `resolve` (catalog
  snapshot resolve), `plan` (footer and skip-index probing), `probe`
  (segment catalog fetch), `scan` (block and page data reads), `keyIndex`
  (the KEY_IDX reads of a spans `trace_id =` lookup or a logs exact-key
  equality; 0 on every other statement), `fetch` (TopK late materialization's
  phase-2 row fetch of the winners, ADR-0774: every probe,
  footer, section and page read the winners' row fetch issues, held apart from
  the ordinary phase-1 `scan`; 0 on any statement that runs no late
  materialization). The rendering iterates `QueryPhase::ALL`, so a phase added to
  the enum cannot be silently dropped. On the PromQL endpoints, the GETs of a
  distributed or federated query that no known phase claims follow the phases
  as one more entry, `unattributed`, with only its `s3GetRequests` and
  `s3GetWireBytes` set ("The worker's slice report (ADR-4802)"). The entry is
  present only when it is not zero, it is not part of `scan`, and the entries
  with it still sum to `stats.accounting`
  (`an_older_workers_reads_are_unattributed`). A distributed query's GETs are
  in the phase its workers issued them in
  (`the_response_shows_a_workers_reads_under_their_phases`); what the phases
  leave out of its slices is `timings.fanout.ledger` ("Fan-out slices",
  below). Per-phase fields: `phase`,
  `s3GetRequests`, `s3GetWireBytes`, `s3ListRequests`, `cacheHits`,
  `cacheMisses`, `cacheServedBytes`, `lateServedBytes`,
  `decompressedOutputBytes`, `reusedRegionBytes`, `segmentsOpened`,
  `seriesMatched`. `s3GetRequests` counts the phase's store calls; the SQL
  and ES|QL renderings add `s3GetHttpRequests` beside it (see "Store calls
  and HTTP requests" below). `segmentsOpened` here is the same per-object open count as
  `stats.accounting.segmentsOpened`, split by one rule: an object counts
  once, under the phase its footer read is charged to, and a later phase
  that reuses the open footer does not count it again. On `/api/v1/query`
  "once" means once per selector fetch, as above; on the SQL and trace
  surfaces it means once per statement, whether the footer bytes came from
  a store GET or from the read cache. A prefetched open that the statement
  never consumes (the scan ended or was cancelled first) does not count,
  since the count is taken when the scan consumes the open: a prefetch
  revoked and reopened counts once, and an unconsumed one contributed no
  rows. A fast-path verdict read dropped mid-flight is likewise left to
  the scan's own open, which counts it. The counting paths,
  with the split each reports in the fixtures of
  `services/ravel-server/tests/stats_segments_opened.rs` unless named
  otherwise:

  - SQL `logs`: `plan` for a segment the plan pass read (planned, or probed
    for its KEY_IDX), `scan` for one the scan opens on the fast path or
    unplanned. An equality over three small objects reads `scan` 3
    (`small_object_equality_opens_every_object_under_scan`), and through a
    read cache, which stripes blocks and so plans every segment, `plan` 3 on
    the cold run and again on the warm run with 0 GETs in every data phase
    (`warm_logs_statement_opens_the_same_objects_with_zero_data_gets`); a
    KEY_IDX equality over three large objects reads `plan` 3 over 4 GETs,
    the scan's ranged read of a surviving object counting no second open
    (`key_indexed_equality_opens_every_object_under_plan_not_scan`); three
    objects probed for their KEY_IDX and then scanned whole read `plan` 3
    and `scan` 0 (`probe_only_keyed_scan_opens_every_object_once_under_plan`).
    The whole-segment fast path's serve-if-fits verdict reads its footers
    under `plan`, and the scan that then opens those objects does not count
    them again (`crates/ravel-sql/tests/logs_decoded_cache.rs`,
    `a_fitting_contains_scan_on_the_whole_segment_fast_path_is_served`). A GET that
    fails counts nothing (`a_failed_open_records_no_segment_open` in
    `crates/ravel-sql/src/logs_scan/scan.rs`). A segment the TopK threshold
    skips counts under `plan` when the plan pass already decoded its footer
    and in no phase otherwise: over three segments with the third skipped,
    the planned route reads `plan` 3 and `scan` 0, and the fast and
    unplanned routes read `scan` 2; with no threshold published, the planned
    route reads `plan` 3 and the others `scan` 3
    (`crates/ravel-sql/tests/topk_threshold_skip_order.rs`).
  - SQL `logs` with TopK late materialization (a `SELECT *` or wide
    projection under `ORDER BY ... LIMIT k`, ADR-0774): phase 1 (the ordinary
    scan) charges `scan`, and phase 2's row fetch of the winners charges
    `fetch` -- its probe, section and page GETs, its wire bytes, its cache
    hits and misses, its decompressed bytes and the opens it makes. The split
    is pinned on a fixture that fetches the winners of three non-adjacent
    blocks of one object
    (`crates/ravel-sql/tests/logs_topk_late_materialization.rs`,
    `phase_two_reads_only_the_winners_pages_and_opens_the_object_once` and
    `phase_two_at_production_gap_coalesces_the_winners_blocks`), and is
    reported on the real `/api/v1/sql` surface by
    `select_star_topk_reports_a_nonzero_fetch_phase_that_sums_to_accounting`
    in `services/ravel-server/tests/sql_topk_threshold_skip.rs`.
  - SQL `logs` and `spans` across a distributed query: a remote slice
    folds only its wire bytes into the coordinator's accounting, so the
    coordinator reports 0 `segmentsOpened` for the objects remote workers
    opened. This is a known gap, not a count of zero opens.
  - SQL `audit` and `alerts`: `scan`, through the fetcher's
    `fetch_accounted_with_tenant`; three objects read `scan` 3 on either
    table (`audit_table_statement_opens_every_object_under_scan`,
    `alerts_table_statement_opens_every_object_under_scan`).
  - PromQL over logs: `plan`, where `fetch_stream_dir` decodes the footer
    to read STREAM_DIR, an object that STREAM_DIR then prunes included; the
    scan of a surviving object reuses that open. Two objects, one pruned,
    read `plan` 2 and `scan` 0
    (`crates/ravel-query/tests/log_series_engine.rs`,
    `log_selector_on_api_v1_query_counts_each_footer_once_under_plan`).
  - spans: `probe` for a `trace_id` lookup, whose tail probe decodes the
    footer, and `scan` for a whole-object read without one. A trace lookup
    over three objects reads `probe` 3 through SQL and through
    `GET /api/traces/{id}`
    (`trace_lookup_by_sql_opens_every_object_under_probe_not_scan`,
    `trace_lookup_by_get_api_traces_opens_every_object_under_probe_not_scan`),
    and the warm second run reads `probe` 3 again with 0 GETs in every data
    phase
    (`adr_3692_row_4_warm_trace_lookup_opens_the_same_objects_with_zero_data_gets`).

  A window outside every object reads 0 in every phase
  (`a_window_outside_every_object_opens_nothing`).

  Additive to `stats.accounting`, which is unchanged: every per-phase
  counter sums back to its pooled counterpart there. Each byte field
  names its own kind because the five are different quantities that
  cannot be compared or summed with each other: `s3GetWireBytes` is what
  the wire carried (range reads and a coalesced run's unwanted in-between
  bytes included; a retried GET's failed attempts not, since the counter
  is written once from the response that succeeded, and request counts are
  logical calls rather than billed requests per ADR-0927 decision 8),
  `cacheServedBytes` never crossed the wire, `lateServedBytes` were handed
  to this query by another caller's in-flight read of the same key (a
  single-flight follower, or the leader's RAM recheck; the read counts as
  a cache miss, and the bytes are in neither of the two figures before it),
  `decompressedOutputBytes` is
  a decode-time output size no request paid for, and `reusedRegionBytes`
  is wire bytes avoided by reusing an already-fetched region rather than
  wire bytes moved.

  Four counters the pooled block renders have no per-phase field, because
  they are never recorded on a PromQL query and a per-phase zero would
  read as a measurement rather than an absence (ADR-0927 decision 7):
  `s3HeadRequests`/`s3HeadBytes`, `s3ListBytes`, and
  `peakIntermediateBytes` (SQL executor only).

`/api/v1/sql` and the ES|QL catalog path also render
`stats.accounting.peakAskedIntermediateBytes`, the high-water mark of the
bytes the query's memory consumers' reservations held live, before any
reserve-ahead factor. It is at most `peakIntermediateBytes`, the charged
peak, which includes the reserve-ahead factor (1.25 by default) for the
hash aggregate consumers; the two agree only when no reserve-ahead
consumer and no held release took part in the query (a scan, for
instance). A held release can put the charged figure above 1.25 times the
asked one: a held shrink lowers the asked gauge while the bytes it freed
stay charged, and a later grow served from that hold raises the asked
gauge while charging nothing new. This figure covers the coordinator's
local memory pool only: on a distributed run `peakIntermediateBytes` is
the maximum over the coordinator's and every remote slice's merged
accounting snapshots, while `peakAskedIntermediateBytes` is read directly
off the coordinator's pool and never merges a remote slice's figure. The
analytics and ES|QL row paths render it as 0 (there is no SQL memory pool
on those paths to report a pre-factor peak); PromQL's JSON shape carries
no such field at all, present or zero.

**`/api/v1/sql`'s JSON response** carries `stats.phases` and
`stats.io` alongside its own pre-existing `stats.accounting`/`stats.estimate`,
with the identical field names, `QueryPhase::ALL` ordering, and
per-phase/per-figure semantics described above, populated from
`SqlOutcome::phase_accounting`/`SqlOutcome::io_shape`. The rendering itself
(`crates/ravel-sql/src/stats_json.rs`) is independently built from the same
public `phase_accounting`/`io_shape` types rather than reusing this crate's
`http::json` module, which is private to it. The Arrow-IPC encoding of
`/api/v1/sql` carries no `stats` object at all (unchanged: it never carried
`stats.accounting`/`stats.estimate` either), and Flight SQL constructs no
`SqlOutcome` and has no stats envelope to extend, so neither surface renders
`stats.phases`/`stats.io`.

**`stats.signals`** (ADR-2904 decision 7) splits that cost by
table. It is an array with one entry per signal table the statement reads,
in the fixed order `samples`, `logs`, `spans`, `alerts`, `audit`,
`exemplars` (`SIGNAL_LANE_ORDER`), whatever order the statement names them in. A
statement that names no table resolves `samples` and reports its entry.
Each entry has exactly four fields, rendered by `stats_json::signals_json`:

- `table`: the table name.
- `segments`: segments in that table's resolved snapshot. The entries'
  `segments` sum to `stats.pruning.segments`.
- `segmentsPruned`: segments that table's catalog resolve pruned
  (`Snapshot.segments_pruned`). It is reported per table only; `stats` has
  no statement total of it.
- `phases`: the table's own cost in the same per-phase shape as
  `stats.phases`: the same six phases in the same order, the same fields,
  rendered by the same `phase_costs_json`. ADR-2904 decision 7 lists four
  phases; the entry carries `keyIndex` and `fetch` too because the same
  decision asks for the same per-phase shape.

On `/api/v1/sql` and the ES|QL endpoint, every entry of `stats.phases` and of
each table's `phases` also carries `s3HeadRequests`, the HEAD requests the
phase issued. The PromQL rendering does not carry it.

**Store calls and HTTP requests (ADR-5171 decision 4).** Two fields count a
statement's GETs, and they count different things:

- `s3GetRequests` counts store calls: one per `get` the statement's
  accounting handles charged, whatever the adapter sent for it.
- `s3GetHttpRequests` is those store calls plus the HTTP requests the store's
  HTTP connector counted beyond one per call
  (`QueryAccountingSnapshot::s3_get_extra_requests`, "Request tally" in
  docs/object-store-contract.md). A whole-object read the S3 adapter splits
  into three ranged requests is 1 in `s3GetRequests` and 3 here, and a call
  retried once is 1 and 2.

`s3GetHttpRequests` is rendered beside `s3GetRequests` in three places: every
entry of `stats.phases` on `/api/v1/sql` and on the ES|QL catalog path; every
entry of each table's `phases` under `stats.signals` on `/api/v1/sql`; and
`stats.accounting` on `/api/v1/sql`, on both ES|QL paths and on the analytics
endpoint, which share one renderer
(`ravel_server::query::accounting_stats_json`). An entry's figure is that
entry's `s3GetRequests` plus that entry's extra requests, and where a
response carries `stats.phases`, `stats.accounting`'s figure is the sum over
its entries. `s3GetRequests` keeps its value: a statement reports the same
`s3GetRequests` in every entry whether its calls sent one request each or
several. `services/ravel-server/tests/sql_get_http_requests.rs` pins all
three places through `POST /api/v1/sql`: a plan phase of 3 calls at 4 requests
each reads 3 and 12, a scan phase of 3 calls at 3 requests each reads 3 and 9,
a resolve phase of 4 calls at one request each reads 4 and 4, the `logs`
table's `phases` read the same, and `stats.accounting` reads 10 and 25. The
ES|QL and analytics responses are checked for the field in
`services/ravel-server/tests/esql_endpoint.rs` and
`services/ravel-server/tests/analytics_endpoint.rs`.

In these cases a call's requests beyond the first are not counted, so the
figure reads below the HTTP GET requests sent whenever such a call sent more
than one:

- A GET charged at a site that installs no request tally: the Parquet reads
  of `ravel-sql` and `ravel-parquet`. The sites that install one are the
  catalog's resolve funnel, the metrics, logs and spans fetchers, the
  key-index leaf reader and the distributed record resolver.
- A backend whose client is built without the counting connector (the GCS
  and Azure profiles of `ExternalStore`), and a request the connector does
  not record as an attempt: on GCS and Azure it counts only requests to the
  store's own authority.
- A slice a worker ran. A worker's accounting message comes back to the
  coordinator on the metrics fragment path, on the logs and spans paths and
  on the federated fetch, and the coordinator adds the extra requests it
  carries; a worker that sends no count contributes 0. SQL slices run over
  Flight return rows and no accounting message, so the extra requests of the
  workers that ran them are not counted at all.
- An attempt the statement discarded. `stats.phases` and `stats.accounting`
  report the attempt that succeeded.

A read dropped before it returned, by a LIMIT, a TopK early stop or a
deadline, can read either side of what it sent. The call is charged one store
call when it is issued, and its extra requests are added only when it
returns, so a dropped call adds none whatever it had sent
(`a_call_dropped_before_it_returns_charges_nothing` in
`crates/ravel-catalog/src/get_tally.rs`). A read dropped after it sent
several requests reads below them, one dropped after it sent one reads
exactly, and one dropped before it sent any reads above, as 1 for 0.

It is above the HTTP GET requests sent when a store call sent none, because a
call counts as one whether or not it sent a request: every call on
`MemoryStore`, which has no HTTP client
(`a_store_that_issues_no_http_request_reports_one_per_store_call` in the test
file above), and a call that fails before it sends one: a call whose tally
reads 0 adds no extra request and takes none away
(`a_call_charges_its_requests_less_one_and_never_below_zero` in
`crates/ravel-catalog/src/get_tally.rs`). On a client built without the
counting connector every call counts as exactly one, whatever it sent, so the
direction depends on the call: a call that sends one request reads exactly, a
split or retried read reads below, and only a call that sends nothing reads
above.

A credential refresh during a GET is not counted on the S3 adapter. Static
keys, a session token and a credentials file issue no HTTP request for
credentials, and an instance-role refresh goes to IMDS through the credential
provider's own HTTP client, not the counting connector. Two tests in
`crates/ravel-object-store/tests/s3_http_faults.rs` pin it:
`a_get_under_static_or_file_credentials_tallies_only_its_own_requests` and
`a_get_that_refreshes_instance_role_credentials_tallies_only_its_own_requests`.

These stay counts of store calls and carry no HTTP figure: the PromQL
response's `stats.accounting` and `stats.phases` (`/api/v1/query` and
`/query_range`), the exemplars endpoint's `stats.accounting`,
`stats.ioShape`'s `getRequests` and `requests`, the worker slice report's
`record_get_requests` and per-phase `get_requests`, and the
`ravel_query_s3_requests_total` metric. `max_s3_requests` bounds store calls
too.

On `/api/v1/sql`, the `plan` entry of `stats.phases` and of each table's
`phases` carries six more fields, the plan's RLOG wire bytes split by what
they read (`ravel_query::PlanWireSplit`, ADR-5009's 2026-12-13 amendment). The PromQL rendering
does not carry them.

- `tailSectionWireBytes` and `tailSectionGetRequests`: the suffix probe, the
  footer read, and the FOOTER, FIELD_DIR, STREAM_DIR, PAGE_DIR, SKIP_IDX,
  BLOOM and POSTINGS section reads, counting only the wanted bytes. KEY_IDX
  probes are charged to the `keyIndex` phase, not here; only KEY_IDX bytes
  that happen to fall inside the suffix probe are counted in this figure.
- `wholeObjectWireBytes` and `wholeObjectGetRequests`: the plan's data reads,
  whether one GET of the whole object or the ranged BLOCKS reads of a plan
  that reads data (the Contains-and-prune fallback, for example), counting
  only the wanted bytes.
- `bridgedWireBytes`: bytes a coalesced GET read between two wanted extents.
  This is the run's length less the union of the extents it was issued for,
  booked here and in neither bucket above, in both tail and data runs.
- `bridgedGetRequests`: the GETs that bridged a gap. Each one is also counted
  in one of the GET figures above, so this figure is not added to them.

The three byte figures sum to the plan's RLOG plan-read GET bytes. That sum
is the entry's `s3GetWireBytes` unless the statement also loaded a logs
`.cstat`, which the split does not count. A tail-section plan reports
`wholeObjectWireBytes` 0. `logs_has_word_plan_bytes::plan_bytes_split_into_tail_whole_and_bridged`
pins the exact split per bucket on a tail-section plan and on a fallback
plan, and the six keys on the fallback plan's rendered `plan` entry.
`owned_block_plan_tests::a_front_directory_gap_is_bridged_in_the_plan_wire_split`
(`crates/ravel-query/src/log_fetcher.rs`) pins the bridged pair on an object
holding STREAM_DIR and FIELD_DIR at the front with a 64-byte gap between
them: one front GET reads both, and the plan's split carries
`bridgedWireBytes` 64 and `bridgedGetRequests` 1.

The `probe` entry carries the same kind of split for the probe-labelled RLOG
GETs of a data read (`ravel_query::ProbeWireSplit`):
`tailSectionWireBytes` and `tailSectionGetRequests` for a read the footer,
already parsed when the GET was charged, places clear of BLOCKS;
`wholeObjectWireBytes` and `wholeObjectGetRequests` for a whole-object read
(the content-hash re-read of a version refusal, or a suffix probe as long as
the object); and `otherWireBytes` and `otherGetRequests` for every other
read, which includes a shorter suffix probe or footer chase, charged before
its footer was parsed. Each GET is in exactly one
of the three. On the SQL logs scan these GETs are counted in the `scan`
entry's `s3GetWireBytes`, the handle the partition's reads are called with,
not in the `probe` entry's own. `cache_admit_tail_splits_probe_tail_sections_out`
(`services/ravel-server/tests/cache_admit_tail.rs`) pins the cold figures
against the probe GETs the store saw and the hot figures at 0 under
`--cache-admit tail`.

The `scan` entry of `stats.phases` and of each table's `phases` carries four
more fields, the logs scans' GETs split by the kind of open that issued them
(`ravel_sql::ScanWireSplit`, ADR-5173 decision 6). They are accounting only:
nothing about what is fetched changes, and the entry's other figures are
charged as they were before the four existed, a GET's request when the open
issues it and its bytes when the response arrives, whichever kind of open
issued it. The PromQL rendering does not carry them.

- `thresholdUnitWireBytes` and `thresholdUnitGetRequests`: the scan-phase
  GETs of the opens of planned units under a confirmed `ts` TopK, the units
  `stats.pruning.thresholdUnitsFetched` counts. A unit's row-path reopen is
  an open of that unit and is counted here.
- `unplannedWireBytes` and `unplannedGetRequests`: the scan-phase GETs of
  the opens of unplanned units, the units
  `stats.pruning.unplannedSegmentsOpened` counts, under a TopK or not. A
  reopen is counted here as well.

It also carries five fields for the opens in the unplanned pair that the
wanted-bytes rule probed (`ravel_query::WantedReads`), all zero while the rule
is off, its default. They are inside that pair, not added to it. When such an
open then reads the object whole, that read is in the unplanned pair alone.

- `wantedProbeWireBytes` and `wantedProbeGetRequests`: the suffix probes and
  the section reads after them.
- `wantedRangeWireBytes` and `wantedRangeGetRequests`: the chunk ranges.
- `wantedBridgedWireBytes`: the part of `wantedRangeWireBytes` that no
  projected chunk asked for, the gaps coalescing bridged.

Each byte figure is wire bytes as those GETs transferred them: the bytes a
coalesced range read between two wanted extents are in it, and bytes served
from a cache are not. Each GET figure counts store GET calls. Both pairs
count a GET, a retried one included, as the entry's `s3GetWireBytes` and
`s3GetRequests` count it, because an open of either kind charges a child of
the entry's accounting handle (`QueryAccounting::child`), one child per kind
per partition: each charge made on a child is applied to the child's
counters and to the entry's in the same call. A pair is its children's GET
bytes and GET calls. The entry therefore holds an open's reads while the
open is still in flight, and so does the statement total, which is what a
scan checks `max_bytes_scanned` and `max_store_requests` against and what
`LiveAccounting::snapshot` returns to a caller whose statement failed.
Both pairs are inside those two figures, not added to them. The entry's GET
bytes in neither pair, `s3GetWireBytes - thresholdUnitWireBytes -
unplannedWireBytes`, are those of its other reads, among them the opens of a
whole-segment fast-path scan, the opens of planned units in a scan with no
confirmed TopK, and the scan-phase reads of the other signal tables. A unit
that is skipped under the threshold is not opened and adds to neither pair.
The `logs` table's entry in `stats.signals` carries the statement's four
figures and every other table's entry reports 0. `LogsScanExec` publishes
them per partition as `threshold_unit_wire_bytes`,
`threshold_unit_get_requests`, `unplanned_wire_bytes` and
`unplanned_get_requests`, read from the children each time the plan's
metrics are asked for.

`logs_topk_threshold_fetch::the_scan_entry_splits_unit_and_unplanned_bytes`
pins both pairs against the GETs a recording store saw, on a real
`SqlExecutor` with one partition: a `ts` TopK in each direction, each
opening four planned units and two unplanned objects, where the pairs sum to
the entry's GET bytes; a fast-path statement, where both pairs are 0; and a
planned statement with no TopK, where the eight unplanned opens are in their
pair and the planned opens are in neither. It pins the entry's
`s3GetRequests` per statement, and its `s3GetWireBytes` at the bytes the
store returned for those GETs.

`logs_scan_live_accounting` pins when the entry is charged, on a real
`SqlExecutor` at two partitions on a current-thread runtime, with one
partition's open held at one of its GETs while the other partition ends the
statement. `a_failed_statement_total_holds_the_reads_of_a_ranged_open_in_flight`
holds a fast-path ranged open between two GETs, and
`a_failed_statement_total_holds_the_get_of_an_unplanned_open_in_flight` an
unplanned open at its one GET; each fails a GET of the other partition and
asserts that the statement total read as the statement returns equals the
GET calls and response bytes the store saw. Before either failure, an
unfaulted run of the unplanned statement pins `unplannedGetRequests` and
`unplannedWireBytes` at the two partitions' GETs.
`the_bytes_budget_counts_the_arrived_reads_of_an_open_in_flight` sets
`max_bytes_scanned` one byte under what has arrived when the first open
returns and asserts the refusal at that return, its `scanned` figure
counting the held open's first response.

**Re-fetched bytes.** On `/api/v1/sql`, every entry of
`stats.phases` and of each table's `phases` carries two more fields, and
`stats` carries a `refetch` object. They count the RLOG bytes a statement
fetched more than once for the same object. They are accounting only:
nothing about what is fetched changes. The PromQL rendering does not carry
them.

- `refetchWireBytes`: wire bytes of this entry's GETs that an earlier GET
  of the same statement had already fetched for the same object key.
- `refetchGetRequests`: this entry's GETs that fetched at least one such
  byte.

A GET's re-fetch is charged to the entry whose accounting handle counted
the GET's request and bytes, so both figures are inside the same entry's
`s3GetWireBytes` and `s3GetRequests`, not added to them. The fetcher does
not see which entry a handle feeds, so the caller that picks the handle
names it on the fetcher clone's re-fetch scope (`RefetchScope::entry`). The
SQL logs scan passes its scan handle to every segment open, so an open's
suffix probe, footer chase and directory GETs are charged to `scan`, beside
its block reads, though the fetcher's per-phase wire-byte label calls them
probe reads; its plan pass reads through a clone charging `plan`, the entry
its plan handle feeds; and its row fetch charges `fetch`. A KEY_IDX GET is
charged to `keyIndex`, because the fetcher counts those GETs on the call's
separate key-index handle. A scan that re-reads bytes its plan read charges
them to `scan`.

What is tracked: every live GET the RLOG fetcher (`LogSegmentFetcher` and
its `BlockRangeFetcher`) issues through a fetcher clone that carries the
statement's re-fetch scope. The SQL logs scan gives each partition's
fetcher one (`LogsScanExec::execute`), and TopK late materialization's row
fetch gives its fetcher one too, with no partition. That covers the plan,
probe, scan, fetch and key-index reads of a logs statement, the key-index
leaf ranges among them. Bytes served from a read cache, and bytes handed
over from another caller's in-flight read, are not GETs and are never
counted. The `alerts` and `audit` scans, the spans and metrics readers,
catalog reads and the PromQL engine carry no scope, so their figures are 0.

How overlap is counted: the tracker keeps, per object key, the union of
the byte intervals the statement has fetched, each byte tagged with the
entry and partition of the GET that first fetched it. A GET's overlap is
taken against that union, so three reads of the same bytes count those bytes
twice. A GET is recorded when it completes, so of two concurrent GETs of
the same bytes the one that completes second is the re-fetch. The tracker
belongs to one attempt's accounting handles: a snapshot retry builds fresh
ones, so its reads are not compared with the failed attempt's, and `stats`
reports the attempt that succeeded.

`stats.refetch` splits the re-fetched bytes by cause, comparing the
re-fetching GET with the GET that first fetched the bytes:

- `otherPhaseWireBytes`: the first fetch was charged to another entry (a
  plan read, then a scan open of the same bytes).
- `otherPartitionWireBytes`: same entry, another partition.
- `samePartitionWireBytes`: same entry, same partition.
- `unattributedGetRequests` and `unattributedWireBytes`: the GETs, and their
  wire bytes, the tracker's bound kept it from storing or comparing.

The three cause figures sum to the phases' `refetchWireBytes`. The
partition is the DataFusion partition whose execution issued the GET, keyed
by its scan as well as its index: partition 0 of one scan and partition 0 of
another scan of the same statement (a self-join, a `UNION ALL`) are two
partitions, so re-reads between them are `otherPartition`. A re-executed
partition of one scan is the same partition. The shared plan pass runs
inside whichever partition polls it first, so plan reads carry that
partition, though each segment's read and decode runs in a task of its own,
at most `plan_concurrency` of them at a time, so that the decodes can use
several threads (`plan_reads_run_on_several_threads`,
`at_most_the_bound_of_plan_reads_is_in_flight`). The row fetch carries no
partition.

The bound: the tracker stores at most 8,192 intervals per object and
131,072 per statement (`REFETCH_MAX_INTERVALS_PER_OBJECT`,
`REFETCH_MAX_INTERVALS`). Intervals of one object are merged on insert
where they touch and share an origin. A GET whose insert would pass either
bound is neither stored nor compared: it is counted under
`unattributedGetRequests` and `unattributedWireBytes`, and whenever that
count is nonzero every re-fetch figure is a lower bound. The intervals are
dropped with the attempt's accounting handles at statement end.

`refetch::tests` (`crates/ravel-query/src/refetch.rs`) pins the union, the
cause rules, the scope's entry over the read label, the scan-keyed
partition and both bounds;
`refetch_whole_object_tests::uncached_reads_report_each_cause_exactly`
(`log_fetcher.rs`) pins one object's size per cause on the whole-object
path, and `cache_hits_are_not_refetches` pins zero with a read cache;
`owned_block_plan_tests::an_open_after_its_plan_refetches_the_plans_bytes`
pins a ranged open's re-fetch of its plan's bytes on `scan` under the SQL
wiring;
`tail_scope_range_class_tests::tail_scope_refetches_an_unadmitted_probe_and_not_an_admitted_one`
pins that under `--cache-admit tail` a suffix probe reaching into BLOCKS is
fetched again by the next open and counted, and one that settled is served
from the cache and not;
`a_reexecuted_partition_refetches_everything_it_reads`
(`crates/ravel-sql/src/logs_scan/scan.rs`) pins zero on a partition's first
execution and every byte of its second as `samePartition`;
`logs_refetch_accounting` (`crates/ravel-sql/tests/`) pins the exact
per-entry figures of a planned ranged open through the SQL logs scan
(`plan` 248 bytes in 1 GET, `scan` 3,754 bytes in 5 GETs, all inside each
entry's GET figures) and the `otherPartition` re-reads of two scans'
partition 0; and `stats_signals_is_rendered_in_the_json_response` in
`services/ravel-server/tests/sql_endpoint.rs` pins the rendered fields,
`stats.refetch`'s key set, and on a `UNION ALL` reading the logs object
twice the scan entry's one re-fetched GET of the object's bytes,
`otherPartition`.

Every table's reads record into an accounting handle of its own, Parquet
tables share one more, and a statement handle takes the charge that belongs
to no table (the memory pool's peak report, which only
`peakIntermediateBytes` carries and `phases` does not render).
`stats.phases` and `stats.accounting` are the sum of those handles, so for
every phase and every rendered field the entries plus the Parquet share
equal `stats.phases`. A Parquet table has no entry: a Parquet-only
statement has `"signals": []`, and the Parquet share is `stats.phases`
less the entries. That share also holds the lookups a statement naming a
signal table makes for any other name it names. The share's arithmetic is
pinned by a unit test on the view (`statement_accounting.rs`) and end to end
on a statement reading `logs` beside a Parquet table
(`a_mixed_statements_signals_and_parquet_share_sum_to_its_phases` in
`crates/ravel-sql/tests/parquet_tables.rs`): for every phase and operation,
the `logs` entry plus what the Parquet table costs alone equal
`stats.phases`. The `alerts` and `audit` scans take one handle for every read after
resolve, so their entries charge plan and probe reads to `scan`.

The resolve-time request budget, the `samples` scan's byte and request
checkpoint, the live cost reading and `stats.io` read the statement total,
not one table's entry: a request budget above the `samples` table's own cost
and below the statement's refuses a `samples JOIN logs` statement. The
Parquet read budget (`parquet::build_tables`) reads the statement total too:
beside a signal table it is given a view of the statement's pooled totals
(`ravel_parquet::ReadLimits::with_budget_view`), checks each request and its
bytes against that view before the request is sent, and records the request
on the Parquet handle. Alone, it reads the Parquet handle, which is then the
statement total, since the statement handle records only the memory pool's
peak. `a_mixed_statement_is_held_to_one_request_budget` in
`crates/ravel-sql/tests/parquet_tables.rs` pins it on a statement that joins
a `logs` aggregate with a Parquet table: the `logs` reads come before the
Parquet table's last file GET, a `max_s3_requests` one below the
statement's unbudgeted request count refuses exactly that GET, unsent, and
the Parquet share alone is under that budget.
`a_mixed_statement_is_held_to_one_byte_budget` pins the byte half on the
same statement: a `max_bytes_scanned` one below the statement's unbudgeted
wire bytes refuses that same GET, unsent, as
`SqlError::TooManyBytesScanned`, and the Parquet bytes alone are under that
budget. `cross_signal_tests.rs` pins the sum per phase and per field, each
entry's GET and LIST counts against the requests recorded under that
signal's keys, and the budget;
`services/ravel-server/tests/sql_endpoint.rs` pins the rendered entries.
Flight SQL and the Arrow-IPC encoding carry no `stats` object, so neither
renders `stats.signals`. The ES|QL route's catalog `stats` carries the other
sections but not `signals`.

`/api/v1/sql`'s JSON response also carries two objects PromQL has no
counterpart for (ADR-2677 decision 4), rendered by
`crates/ravel-sql/src/stats_json.rs`'s `timings_json` and `pruning_json`.

`stats.timings` holds wall times in fractional milliseconds, taken from
monotonic stamps. They are wall-clock stages, not the request accounting
buckets `stats.phases` names, and they live in their own object so the
`stats.phases` key set gains no timing field PromQL lacks:

- `attempts`: plan-and-execute attempts, 2 when the snapshot retry fired.
- `resolveMs`: the snapshot resolve (`SqlExecutor::resolve`: the catalog
  listing and HEAD reads, plus any Parquet table resolution). The next four
  keys split it into disjoint parts that sum to it. The first three are
  summed over the statement's signal tables and measured on the catalog's
  monotonic clock (`ravel_catalog::ResolveTimings`); `resolveOtherMs` is
  `resolveMs`, timed by the executor, minus those three.
- `resolveGenerationsMs`: the provisioning reads that open each catalog
  resolve, the once-per-pair `shard_count` check and the generation history
  read.
- `resolveListWaveMs`: the joined LIST wave, from its start until the last
  shard or `del/` LIST returns, plus each HEAD lookup that issued a store
  request.
- `resolveRecordsMs`: from the end of the LIST wave to the sorted segment
  set: the commit record pass and bucket processing that outlast the wave,
  the `min_tokens` probes and the sort.
- `resolveOtherMs`: the rest of `resolveMs`, such as loading the snapshot
  parts and postings, Parquet table resolution and the charge for decoded
  parts; on a statement that names only Parquet tables it equals
  `resolveMs` and the other three parts read 0. When the charge for a logs
  or spans lane's snapshot parts is refused and the lane resolves again
  without them, the refused resolve's whole time lands here, and only the
  second resolve's parts reach the other three keys.
- `planMs`: logical planning against the pinned snapshot.
- `startMs`: physical plan creation plus starting the stream.
- `firstBatchMs`: from the stream starting to its first batch; 0 when the
  statement returned no batch.
- `drainMs`: from the first batch (or the stream starting, when there was
  none) to the end of the stream.
- `auditMs`: building the query's audit receipt, which digests up to the
  first 1,000,000 rows of the result, plus the wait on the audit submission.
  Both run after the executor returns and before the response is released. An
  ES|QL statement's record has no result digest, so its figure is the wait
  alone. Always present: with the query audit off the server runs over the
  no-op sink, builds no receipt and reports that sink's immediate accept.
- `scans`: the number of logs scans (`LogsScanExec` nodes) in the executed
  plan. Always present. 0 means no `LogsScanExec` ran: the statement names
  no `logs` table, or its answer came from segment statistics (a
  predicate-free `COUNT(*)` or `MIN`/`MAX(ts)` over `logs`, and the other
  metadata-only aggregate shapes, plan no scan). 1 for a single-table logs
  statement that scans (a late-materialized `ORDER BY ... LIMIT` included,
  whose second phase re-reads rows without a second scan), and 2 or more
  for a `UNION ALL` of two logs branches, a self-join, an
  `IN (SELECT ... FROM logs)`, or a CTE read twice.
- `planInitMs`: the logs scan's shared plan barrier. Present only when
  `scans` is 1.
- `planningWaitMaxMs`: the longest single scan partition's wait on that
  barrier.
- `openMaxMs`: the longest single scan partition's segment-open stall.
- `decodeBuildMaxMs`: the longest single scan partition's synchronous decode
  and Arrow build.
- `firstBatchMinMs`: from scan creation to the earliest batch any partition
  emitted; 0 when none emitted one. Present only when `scans` is 1.
- `streamMaxMs`: from scan creation to the last partition finishing. Present
  only when `scans` is 1. Under late materialization it covers the first
  phase's scan only, and a `LIMIT` that stops the stream early can leave it
  low or 0.

The last six are the logs scan's own timers (`SqlStats::scan_timing`). Each
scan pays its own plan barrier and times its offsets from its own creation,
so with more than one scan `planInitMs` would be a sum of barriers and
`firstBatchMinMs`/`streamMaxMs` would mix origins; with none there is
nothing to time. Those three are therefore omitted unless `scans` is 1.
`planningWaitMaxMs`, `openMaxMs` and `decodeBuildMaxMs` are always present:
they are maxima over every partition of every scan, and read 0 when `scans`
is 0. Only the figures that hold across partitions are rendered: the scan's
per-partition sums add overlapping intervals and are not rendered, nor are
its per-segment timeline rows.

The five executor stages (`resolveMs`, `planMs`, `startMs`, `firstBatchMs`,
`drainMs`) run one after another; the scan timers overlap them. None of
them sums to the latency a client sees.
`drainMs` covers the scan, decode and every operator above it. The six
scan figures are measured inside the scan, which is created during `startMs`
and runs on through `firstBatchMs` and `drainMs`, so they overlap those
three. Admission, request parsing and response encoding are in no field,
and neither is the executor's work before its first stamp: resolving the
tenant's declared typed attribute columns
(`SqlExecutor::resolve_declared_columns`) and checking which tables the
statement names (`SqlExecutor::statement_tables`). A retried statement reports the stages of its
successful attempt only, with `attempts` saying a retry happened, so the
discarded attempt's time is in no field either.

`stats.pruning` holds the successful attempt's pruning counts, object-level
and block-level reported independently:

- `segments`: segments in the resolved snapshots, summed over every signal
  table the statement names. Each table's own count is its
  `stats.signals` entry's `segments`.
- `segmentsPrunedByStats`: segments a logs scan skipped before any fetch
  because a typed attribute column's stamped statistics excluded a
  pushed-down predicate (ADR-2121 D1).
- `segmentsAnsweredFromStamp` and `segmentsAnsweredFromCstat`: the touched
  segments a metadata-only aggregate answered from their stamps alone, and
  those with at least one figure read from `.cstat` (ADR-4628 decision 5;
  see "Logs aggregates from exact per-object column statistics"). Summed over
  every `MetadataOnlyExec` in the plan; 0 for a statement the rule does not
  answer.
- `segmentsPrunedByKeyIndex`: segments a spans `trace_id =` lookup or a logs
  exact-key equality read no blocks of because their KEY_IDX section proved
  the key absent, or, for several logs keys joined by `AND`, named no block
  every key shares (ADR-2707 decision 5). It also counts the segments the
  tier-2 router dropped before the scan because their part's leaves prove
  the trace or every id of a `trace_id IN` list (spans), or the key of the
  one declared-key arm, an equality or every key of an `IN` set (logs),
  absent (ADR-3692 decisions 3, 4 and 6); a segment is counted by one tier
  only, since a tier-2 prune is never opened.
- `blocksPrunedByKeyIndex`: blocks the skip index kept, in the segments that
  lookup did read, that KEY_IDX named no entry for. On spans it is 0 when the
  skip index already narrows the object to the trace's blocks, which it does
  on every object written in trace order, as `RspanWriter::finish` writes
  every object today. On logs it is the kept blocks outside the KEY_IDX block
  set. An absent key's segment counts in `segmentsPrunedByKeyIndex`, not
  here.
- `blocksTotal`: blocks a logs scan saw in the segments it read.
- `blocksScanned`: of those, blocks it read.
- `blocksPrunedByPostings`: blocks POSTINGS ruled out.
- `blocksSkippedByThreshold`: blocks of opened segments a logs scan skipped
  undecoded because their minimum `ts` was above an ascending `ORDER BY ts
  ... LIMIT k` TopK's threshold, or their maximum `ts` below a descending
  one's (see "Ordered block skip for `ORDER BY ts [DESC] LIMIT k`").
- `segmentsSkippedByThreshold`: segments a logs scan did not open for their
  blocks for the same reason; their blocks are not in
  `blocksSkippedByThreshold`. On the whole-segment fast path such a segment
  is never fetched and its blocks are not in `blocksTotal`; on the planned
  path its footer and directories were already read at plan time and its
  blocks are in `blocksTotal`. On the striped scan path the count is of
  units, not segments: each run of row groups that was not opened because
  the threshold excludes the run's own `ts` pair counts once, so one segment
  can count several times.
- `blocksSkippedBeforeFetch`: the blocks owned by the planned units counted
  in `segmentsSkippedByThreshold`. The scan phase issued no GET for them.
  The plan phase had already run: where it read a segment whole (the scan's
  `plan_full_reads`), the bytes of these blocks were read at plan time,
  before any unit was taken. The count is of blocks the scan phase did not
  fetch, not of bytes that were never read. An unplanned segment that was
  not opened adds nothing here, because the scan never read its block
  count.
- `thresholdUnitsFetched`: planned units a logs scan opened under a
  confirmed `ts` TopK.
- `thresholdUnitsDecoded`: of those, the units that decoded at least one
  block. The difference is the units opened that decoded nothing, which
  happens when the threshold tightens between a unit's take and its first
  decode and then excludes every block the unit owns.
- `unplannedSegmentsOpened`: unplanned logs segments a scan opened, the
  scan's `segments_unplanned` counter. An unplanned segment the TopK
  threshold skipped was not opened and is not counted. The `scan` entry's
  `unplannedWireBytes` and `unplannedGetRequests` are the GETs of these
  opens.
- `firstWaveSegments`: the width of the first wave of small objects each logs
  scan chose, the scan's `first_wave_segments` counter, summed over every logs
  scan in the plan. 0 means no scan had a wave: no limit could end one early,
  one of a scan's `k` smallest objects was over 4 MiB, or the scan had a
  confirmed TopK or took the plan pass. It is the width chosen and not the
  number of objects opened, because a limit can fill before every partition
  has opened its wave object (ADR-5480, first wave amendment;
  `a_wave_object_that_leaves_the_fetch_unfilled_lifts_the_budget`,
  `an_object_over_the_cap_among_the_smallest_leaves_a_wave_of_none`).
- `wantedBytesSegments`: an object of two counts, `ranged` and `whole`: the
  segments the wanted-bytes rule decided, by how it read them. The segments
  opened before the estimate held eight are in neither. Both are zero while
  the rule is off, its default (`--logs-wanted-bytes-reads`).
- `probesDeclined`: segments the rule would have probed but for the request
  or byte budget. Each is in `wantedBytesSegments.whole` too.
- `wantedFraction`: the wanted bytes of the segments the estimate covered
  when the scan ended, over their sizes. `null` when the rule measured no
  segment.
- `measuredFirstByteMicros` and `measuredThroughputBytesPerSecond`: the mean
  time to first byte of the scan's own GETs and one connection's throughput
  after it. `null` when the store reported no first byte to the scan, in
  which case the rule used the configured request cost.
- `subBoundSegments`: per statement, the segments its logs scans could open
  without a plan and compared with `subBoundNeeded`: at or under the plan
  bound, relevant to the query window and not pruned by the tier-2 router.
- `subBoundNeeded`: per statement, the sum over the scans that held such a
  segment of the count each needed to skip its plans: its target partitions,
  or 1 on the threshold route of ADR-5173 and for a scan whose pushed fetch or
  limit hint is below the summed rows of those segments.
- `subBoundPlansSkipped`: per statement, the logs scans whose comparison
  skipped the plans of those segments.
- `subBoundPlansKept`: per statement, the logs scans that held at least one
  such segment and planned it, because they held fewer than they needed.
- `scansWithFetch`: per statement, the logs scans that carried a pushed
  fetch, the exact row cap of a `LIMIT` with no inexact filter in between.
- `scansWithLimitHint`: per statement, the logs scans that carried a limit
  hint and no pushed fetch: a `LIMIT` above a filter the scan does not apply
  exactly.
- `thresholdRouteScans`: per statement, the logs scans planned on the
  threshold route of ADR-5173. One that took the whole-segment fast path is
  counted in `fastPathScans` only.
- `fastPathScans`: per statement, the logs scans on the whole-segment fast
  path, which has no plan pass and adds nothing to the four `subBound` fields.
- `speculativeOpens`: per statement, the segments its limited logs scans
  opened, or read ahead, under the speculative budget (ADR-5480 decision 4).
  An open after the lift is not counted. A read-ahead that a fetch memory
  refusal dropped before the lift counts again when it is admitted again.
- `speculativeOpenBytes`: the catalog sizes of those segments, summed. It is
  not a count of bytes read.
- `speculativeWaits`: the segments a partition had to wait for an admission
  for. A read-ahead the budget held back is not one.
- `speculativeBudgetLifted`: the scan executions whose budget was lifted, 0 or
  1 for each. All four are 0 for a scan the budget does not bind.
- `blocksPredicateDropped`: scanned blocks whose rows the exact content
  predicate kept without evaluating any: every arm was a `ts` window or stream
  set the block's skip-index bounds proved true for all of its rows, or there
  was no arm (ADR-2773 decision D2).
- `rowsPredicateEvaluated`: rows of the other scanned blocks, which the
  predicate's remaining arms evaluated a block at a time.
- `containsCellsTested`: cells a pushed `LIKE '%literal%'` or
  `NOT LIKE '%literal%'` arm (`Predicate::Contains`, ADR-2773 contains-arm
  amendment) tested for its needle: a dictionary entry once per test, a
  plain-page cell once. 0 when no such arm was pushed.
- `bodyPathFallbackObjects`, `bodyPathFallbackRows` and
  `bodyPathFallbackBodyBytes`: the log objects whose body text a scan read for
  a declared body column because the object has no column of the path and type,
  the rows it built that way, and the body text bytes of those rows,
  decompressed. An object is counted once in a scan however many partitions
  read it, and a body once however many body columns are read from it. The
  columnar path builds a block's columns before it applies the filters the scan
  evaluates itself (`<>` and `i64` `=` on a declared attribute), so there the
  rows and bytes include rows those filters drop. The row path filters first
  and does not count them. All
  three are 0 when every object the scan read has the columns
  (`fallback_rows_and_bytes_are_reported`).
- `strCellsValidated`: string cells the scan UTF-8 validated, in two
  halves. The reader's half is every string dictionary entry it validated,
  once per validation, on either path, so undeclared attribute columns'
  dictionaries count when `attrs` is projected; and, on the columnar path
  with a decoded-column cache attached, every present cell of a plain-page
  `Str` attribute column it decoded on a cache miss that the cache will
  admit (an interactive statement, or a bulk-scan or maintenance statement
  on its second touch of the block) and found all UTF-8. A column served
  from the decoded-column cache keeps the validation its decode did and adds
  nothing (ADR-3326 decision 5). The columnar build's half is every
  plain-page `Str` cell of a surviving row its declared and per-key
  `attrs['k']` cursors validated: every such cell of a page the decode did
  not validate (no cache attached, a miss the cache will not admit, such as
  a bulk scan's first touch, or a page that is not all UTF-8), plus the
  cells a cached column's values memo validates when it is built, once per
  cache entry on the call that builds it: the block's rows for a plain
  column, the dictionary's entries for a dictionary (ADR-3326, values-memo
  amendment, decision 6;
  `str_cells_validated_counts_the_memo_build_once_per_entry`). The row path, taken when `attrs` is
  projected or an erasure is pending, validates no plain page at decode and
  validates its cells per row without counting them. With a pushed `Contains` arm the reader
  validates only the dictionary entries the arm read as text or a kept row
  references, and the build never validates a row the arm dropped, so a
  pushed arm can lower this count.
- `rowpathBatches`: batches a logs scan built on the row path, straight from
  a decoded block's columns and its streams' resource and scope attributes
  with no per-row record (ADR-2773 decision D4): every batch of a statement
  projecting `attrs` or under a pending erasure, the batches of a block
  carrying an `attrs_raw` overflow page, every batch of the rest of a
  segment once `MAX_CONSECUTIVE_ATTR_RAW_FALLBACKS` consecutive overflow
  blocks commit it to the row path, and the batches of a block the columnar
  exit refused for an unexpected pending erasure. Only batches handed
  downstream count: a chunk whose rows were all erased, or that the scan's
  row filters emptied, emits nothing and counts nothing.
- `columnarBatches`: batches a logs scan built on the columnar fast path
  (ADR-0099 decision 2).

The two key-index counts are 0 for a statement with no spans
`trace_id =` lookup and are sums over every spans scan in the plan. The two
carrier counts are 0 for a statement with no metadata-only answer. The
other counts after `segments` are 0 for a statement with no logs scan.
They are sums over every logs scan in the plan (`stats.timings.scans`),
while `segments` counts every segment of every resolved snapshot. With one
scan, `segmentsPrunedByStats` is a subset of `segments`; with two, each scan
prunes the same logs snapshot on its own, so the sum can exceed the logs
snapshot's segments, and a block both scans read counts in `blocksTotal`
twice.
`services/ravel-server/tests/sql_declared_prune_reachability_e2e.rs` drives
both pruning levels through `POST /api/v1/sql`.
`services/ravel-server/tests/spans_trace_key_index_routing.rs` drives the
two key-index counts the same way, and
`services/ravel-server/tests/sql_like_contains_e2e.rs` the two `LIKE`
counts.

`stats.keyIndex` and `stats.signals[].keyIndex` (the spans or logs entry)
carry the tier-2 router's figures and the fetcher's SKIP_IDX drops for a
spans `trace_id =` lookup, summed over every spans scan in the plan, and the
router's figures for a logs declared-key equality, summed over every logs
scan. On spans both are present, zeros included, exactly when a spans scan
carried a pushed `trace_id`, and absent for every other spans statement
(`key_index_stats_are_absent_without_a_trace_key`). On logs both are
present, zeros included, when a logs scan carried a declared-key equality,
the logs entry holding the same eleven fields as `stats.keyIndex`
(`folded_equality_opens_only_the_holder`, and the zeros of
`a_refused_parts_charge_degrades_to_tier_one`). The keys, in render order
(`ravel_sql::key_index_json`):

- `partsCovered`: parts the router answered from their leaves.
- `partsUncovered`: parts with no leaf for `trace_id`, whose segments go
  to the tier-1 probe.
- `partsOverTierOne`: parts whose worst-case leaf GET count exceeds the
  tier-1 cost of the part's segments in the routed snapshot (1 GET for a
  segment tier 1 reads whole, 2 for any other), left to the tier-1 probe
  without a leaf GET.
- `partsBeyondCeiling`: parts past the statement's leaf GET ceiling or the
  probed-parts ceiling, whose segments go to the tier-1 probe.
- `leavesRejected`: parts whose leaf did not answer, read as uncovered: a
  leaf that failed validation (`Corrupted`, a stale part binding), a leaf
  GET that failed, or leaf refs whose slices do not tile the key space
  (rejected before any GET).
- `reservationsRefused`: parts whose frame decode reservation the statement's
  memory budget refused, read as uncovered.
- `leafGetRequests`: leaf GETs issued to the store; a leaf range served from
  the read cache is not counted.
- `leafWireBytes`: the bytes those GETs returned, as transferred.
- `keysProbed`: keys in the probed set, 1 for a `trace_id =` lookup the
  router ran for and the distinct id count for a routed `trace_id IN` list
  of 2 to 1,024 distinct ids, 0 when the lookup fell back to tier 1 before routing (a
  refused parts charge, below).
- `skippedByBudget`: parts the bridged-read allowance left uncovered.
- `skipIdxDropped`: objects the fetcher read the key present in and then
  dropped because SKIP_IDX kept none of the key's blocks inside the
  statement's window (a `duration_ns` floor no block meets, say), with no
  BLOOM or block read.

`services/ravel-server/tests/trace_by_id_tier2.rs` pins each figure on a
tenant folded with leaves, through `GET /api/traces/<id>` and
`POST /api/v1/sql`.

`stats.accounting.strDictValuesBuilt` counts the string dictionary values
arrays the scans built for declared `Str` columns: one per row group
dictionary per scan opening, one per per-block dictionary page, one per
plain-page block. A block whose values come from a decoded-cache entry's
values memo builds nothing and counts nothing
(`str_values_releases_a_memo_arrays_charge_once_no_batch_holds_it`).
With a pushed `Contains` arm the reader hands each block
a dictionary narrowed to its surviving rows, so a dictionary column builds
one per block that keeps a row instead.

Neither object reaches the Arrow-IPC encoding or Flight SQL, for the reasons
given above. The MCP `sql_execute` tool's envelope renders neither, and it
does not render `stats.phases` or `stats.io` either.

`stats.cache` is present only when the server runs a fetcher cache, and
only on `/api/v1/sql`'s JSON response; the ES|QL route's `stats` does not
carry it. It is rendered by `stats_json::cache_json` and has exactly six
keys:

- `intent`: the access intent the statement read under, `interactive`,
  `bulkScan` or `maintenance` (see "Which statements read as bulk" in
  [the caching guide](guides/caching.md#which-statements-read-as-bulk)).
- `interactive`, `bulkScan`, `maintenance`: one object per intent, each with
  exactly two keys, `hits` (RAM-tier hits under that intent) and
  `servedBytes` (bytes those hits served).
- `misses`: RAM-tier misses under any intent.
- `admittedBytes`: bytes admitted to the RAM tier under any intent.

Every figure is the movement of the process-wide RAM-tier counters between
the statement's start and its end, so statements that run at the same time
move each other's figures. `misses` and `admittedBytes` are not split by
intent because the cache does not count them per intent.

### Stage timings (ADR-4802)

`/api/v1/query` and `/api/v1/query_range` render `stats.timings` on every
successful response (ADR-4802 decision 1, "Where time is recorded"). An
error response carries no block. The block is built by the HTTP handlers of
`ravel_query::http::router` only: `ravel-server`'s `QueryService` and the
MCP backend call the untraced `promql_instant`/`promql_range`, which keep
their signatures and render nothing new. The code is
`crates/ravel-query/src/timings.rs`.

Fields, keys exact. Durations are nanoseconds divided by 1e6, as fractional
milliseconds, the way `/api/v1/sql`'s `stats.timings` renders them:

- `queryId`: the request's query id as 32 lowercase hex digits, the value
  of the `X-Ravel-Query-Id` response header ("Query id and diagnostic
  record", below). The first key of the block.
- `route`: `none`, `local`, `fanout`, `pushdown` or `fallback`, the route
  the metrics fetch took (below).
- `fallbackReason`: present only when `route` is `fallback`. Today the one
  reason is `unsupported`: a worker answered that it cannot serve a slice,
  and the coordinator fetched that matcher set locally.
- `wallMs`, `otherMs`.
- `stages`: `admissionMs`, `resolveMs`, `fetchMs`, `foldMs`, `evaluateMs`,
  `auditMs`, `encodeMs`, and the catalog's split of the resolve stage,
  `resolveGenerationsMs`, `resolveListWaveMs`, `resolveRecordsMs` and
  `resolveOtherMs` (below).
- `snapshot`: `l0Segments`, `l1Parts`, each an integer, or `null` when the
  query did not reach it ("Counts", below).
- `segmentsPredicted`, `segmentsOpened`, `seriesFolded`, `samplesFolded`,
  each an integer or `null` in the same way, then `peakReservedBytes`,
  `timerReads`.
- `phases`: one member per query phase, keyed `resolve`, `plan`, `probe`,
  `scan`, `keyIndex`, `fetch` in that order (the names and order of
  `QueryPhase::ALL`, the same phases as `stats.phases`), each
  `{ busyMs, unionMs, waitMs, computeMs }` (below).
- `fanout`: `{ wireUnionMs, slices, slicesOmitted, ledger }`, present only when the
  query dispatched at least one metrics slice ("Fan-out slices", below).

**The identity.** The stages run one after another. Opening a stage closes
the open one at the same clock reading, so the stages leave no gap between
them, and `otherMs` is the wall time outside every stage:
`otherMs + admissionMs + resolveMs + fetchMs + foldMs + evaluateMs +
auditMs + encodeMs == wallMs`, exactly in the integer nanoseconds the
figures are rendered from (`timings_tile_the_request` in
`crates/ravel-query/src/http/mod.rs`). The four resolve-split members of
`stages` sit inside `resolveMs` and are not part of the sum. A stage
entered twice, as resolve and fetch are when a snapshot is invalidated and
the query re-resolves, sums both intervals.

**What each stage covers.** Each runs from where it is entered until the
next stage is entered:

- **admission**: from the fleet-global admission check. The check is
  `try_admit`, which never queues: a query over the ceiling is refused at
  once with a 503, so this stage measures the check, not a wait. It also
  holds the request setup that follows (deadline and budget clamping, the
  usage guard, selector planning) up to the first resolve.
- **resolve**: the catalog snapshot resolve with its segment admission, for
  each resolve attempt of the metrics lane and for the log lane's resolve.
  On the metrics lane it also holds the request-budget check that follows
  the resolve; the log lane runs that check in its fetch stage.
- **fetch**: from the end of a resolve until the fetch returns. On the
  metrics lane that is the dictionary probe's arming, key-index routing,
  every segment fetch, the distributed slice fetches, federation
  (`federate_scalar`), the per-batch fold the fetch runs as each object
  completes, and each matcher set's native-histogram fold and their union.
  On the log lane it is the lane's budget checks and its log fetch.
- **fold**: the metrics lane's post-fetch merge on the coordinator: the
  scalar fold's result, the cap checks over it and any pushed partials, the
  sorting of the scalar and histogram series, and the precomputed count.
  The log lane has no fold stage.
- **evaluate**: the PromQL evaluation, including any wait for the read
  gate's `promql_eval` site, and the usage record's fold that follows the
  engine call.
- **audit**: the audit submission and its durability wait.
- **encode**: converting the result to its JSON form.

`otherMs` is therefore the time before admission (authentication and
parameter parsing) and the time between audit and encode (the
partial-coverage gate and cost recording). A query with no selector (a
literal) runs no resolve, fetch or fold, so its admission stage runs until
evaluate.

**The encode boundary.** `wallMs` starts at the handler's first statement
and ends when the handler seals the block, after the result is converted and
before the response body is built. Serializing the body, which includes the
block itself, is outside `wallMs`.

**Route.** `none` when no metrics matcher set reached its fetch: a literal
such as `1 + 1`, a query over the log metrics only, or a query that failed
before its metrics fetch. `local` when the engine has no distributed context
or the cost gate declined to distribute; `fanout` when the slices were asked
for raw runs; `pushdown` when they were asked for a partial aggregate
(ADR-0103); `fallback` when a distributed fetch fell back to the local path.
`local` is noted before the local fetch starts, and `fanout` and `pushdown`
when the slices are asked, before their answers return, so a query whose
slice fetch the deadline cuts still names its route. A metrics query whose
snapshot holds no segment still reaches its fetch, which notes its route
before it finds nothing to read: `local` unless the cost gate distributes
it. A query whose matcher sets took different routes reports the highest of
`fallback`, `pushdown`, `fanout`, `local`, `none`, in that order. The log
lane is never distributed and leaves the route as it is.

**Counts.** All from the metrics lane; a scalar query such as `1 + 1`, which
resolves nothing, reports null for each.
`l0Segments` and `l1Parts` count the resolved segments
by level (`SegmentLevel::L0` and `SegmentLevel::L1`, the compacted
segments), before key-index pruning, from the last resolved attempt.
`segmentsPredicted` is that attempt's estimate (`stats.estimate.segments`);
`segmentsOpened` is its pooled `segmentsOpened`, so on a query with log
selectors it leaves out the log lane's opens that
`stats.accounting.segmentsOpened` includes.
`seriesFolded` is the series the fold produced plus pushed partial series
plus native-histogram series; `samplesFolded` is the samples the fold
produced (the sum `max_samples` is checked against) plus the pushed samples
plus the histogram samples.

Each count is written when the query reaches it, so a query that timed out,
was canceled or failed reports the counts it reached, and a count it did not
reach is null, never 0. `l0Segments`, `l1Parts` and
`segmentsPredicted` are the last resolved attempt's, written once its resolve
and the request-budget check that follows it pass, before its fetch starts,
so a query that check refuses reports them as null; a retry overwrites them
with the second attempt's (code only: `engine.rs`,
`resolve_snapshot_with_retry`).
`segmentsOpened` is the segments that attempt opened before it
ended, written on any exit: when the attempt returns, or when the deadline or
a client disconnect drops it. `seriesFolded` and `samplesFolded` are written
only when the metrics fold completes and passes its series and sample cap
checks, so a query cut before that, or refused by those caps, reports them as
null. A query cut in its first resolve reports all six as null. Tests:
`a_timed_out_and_a_cancelled_query_each_leave_one_record` (a fetch cut on a
held GET: both levels, `segmentsPredicted`, the one segment opened before
the held GET, null fold counts), `a_query_cut_in_its_resolve_reports_no_counts`,
`a_cut_distributed_query_lists_its_abandoned_slice` (a coordinator that
opened none reports 0), `the_first_failure_keeps_its_stage` (the sample cap
refuses the fold), `a_request_that_fetches_nothing_reports_route_none` (null
for `1 + 1`, known zeros for an empty snapshot) and
`unwritten_counts_are_not_reported`.

**`peakReservedBytes`** is the highest `reserved()` of the engine's memory
budget seen at any of this request's clock readings. The budget is shared by
every query in the process, so the figure includes other queries'
reservations, and it is sampled, so a peak between two readings is missed.

**The resolve split.** `resolveGenerationsMs`, `resolveListWaveMs`,
`resolveRecordsMs` and `resolveOtherMs` are the catalog's `ResolveTimings`
(`crates/ravel-catalog/src/resolve_timings.rs`): the provisioning and
generation history reads, the joined LIST wave with its HEAD lookups, the
record pass up to the sorted segment set, and the rest of the resolve. They
are summed over every resolve the request ran that returned: the log lane's
and each metrics attempt's. They read the catalog's own clock, so their sum
is at most `resolveMs` when both clocks keep the same time (the default
`InstantClock` on both sides does); the rest of `resolveMs` is the engine's
own work around the catalog call, such as segment admission and, on the
metrics lane, the request-budget check.

**Per-phase sums.** `phases` sums each query phase's work over the
segments a metrics fetch runs concurrently (ADR-4802 decision 1). Four
figures per phase:

- `busyMs`: the summed duration of the phase's intervals. Under
  concurrency it can exceed the wall time they span.
- `unionMs`: the wall time covered by at least one of the phase's
  intervals, so overlapping intervals count once; at most `busyMs`. A
  snapshot or the seal takes its clock reading while it holds every phase's
  lock, so a phase figure counts only time up to that reading: `unionMs` is
  at most `busyMs` and at most `wallMs`, and work that ends after the seal
  changes no phase figure of the sealed block.
- `waitMs`: for each GET issued in the phase, the wait for the GET
  limiter's permit; for each catalog decode job sent through the read gate,
  the gate call's time outside the job itself (the permit wait, the handoff
  to the blocking pool and the return, or only the call overhead for a job
  the gate runs inline). Without a read gate no gate wait is counted.
- `computeMs`: the sections the fetch times as compute: the catalog decodes
  (probe), and the page decodes with the per-batch fold (scan). It is the
  busy time of those sections, not operating-system CPU time, and it is
  `null` where a phase's synchronous work is not timed.

The rest of a phase's `busyMs` is neither wait nor compute: the GETs
themselves, from the permit to the last byte; read cache lookups and waits
behind another fetch of the same range; work outside the timed sections; and
the time a segment's fetch waits to be polled while its task runs other
segments. The engine runs a matcher set's segment fetches with
`buffer_unordered` on one task (`fetch_all_samples_and_histograms` in
`crates/ravel-query/src/engine.rs`), so while one segment's fetch runs,
another segment's open interval keeps counting busy time. A probe split with
a large remainder and small wait and compute points at the store and at
scheduling, not at the decode.

Per phase:

- **resolve**: `busyMs` and `unionMs` are `resolveMs`, since resolves run
  one at a time. `waitMs` and `computeMs` are `null`: the resolve's waits
  and decodes run inside ravel-catalog, whose split is the four resolve
  fields above.
- **plan**: one interval per segment, around its open (the footer read and
  any footer chase). `waitMs` is its GETs' limiter wait; `computeMs` is
  `null`: the footer decode and identity check run without awaiting but are
  not timed, so they count in `busyMs` only.
- **probe**: one interval per segment, around its catalog fetch and
  decode. `waitMs` is its GETs' limiter wait plus the gate wait of its
  catalog decode jobs (the catalog decode and the sparse probe's dictionary
  check); `computeMs` is those decodes, inside the job when gated.
- **scan**: one interval per page batch, from the batch's page fetch to the
  end of its last decode group. `waitMs` is the page GETs' limiter wait;
  `computeMs` is, per decode group, the scalar and histogram page decodes
  and the per-batch fold the fetch hands them to.
- **keyIndex**: one interval around each key-index route call of the
  metrics fetch, which issues the leaf reads. `waitMs` is the leaf GETs' limiter
  wait; `computeMs` is `null`: the route's leaf decode runs without awaiting
  but is not timed, so it counts in `busyMs` only.
- **fetch**: TopK late materialization's row fetch. No PromQL path opens a
  fetch interval, so `busyMs` and `unionMs` read 0, and `waitMs` and
  `computeMs` are `null`.

**Phases against stages.** Every plan, probe, scan and keyIndex interval
opens and closes inside the fetch stage, so each of their `unionMs` is at
most `fetchMs`. The phases sit inside `fetchMs` without tiling it: the
fetch stage also holds the dictionary probe's arming, the distributed slice
fetches, federation, the budget check after each segment completes (the
check inside each batch's fold is scan compute), and each matcher set's
native-histogram fold and their union, which are in no phase, and a
phase's `busyMs` can exceed `fetchMs` under concurrency. The phases do not
sum to `fetchMs`.

**Not timed.** The phase timers run on the PromQL metrics lane's segment
fetch only (`SegmentFetcher::fetch_decoded`) and its key-index route. The
log lane (`LogSegmentFetcher`, its GETs and its read gate jobs), the span
fetcher, the series listing paths' segment opens
(`fetch_series_phase_accounted`, `list_series_phase_accounted`), and every
pooled fetch entry point (`PhaseAccounting::pooled_over`, which `ravel-sql`
reaches) are not timed: no phase scope or interval is set on them, so they
add nothing to phases. Slices fetched by workers are
not in these figures; `fanout` lists them.

**Fan-out slices.** When the metrics fetch distributes a matcher set
(`route` `fanout` or `pushdown`, or a `fallback` after slices answered),
`Distributed::fetch_reporting_carried_spend` records one entry per slice
result it takes, in completion order, each before the fetch returns on it:
an OK answer, every non-OK status and a transport error alike
(`two_slice_query_reports_each_slice_exactly`,
`an_errored_slice_is_listed_with_null_worker_figures`); a decode error takes
the same error arm and is listed the same way, as `error` (code only). The
coordinator reads the request's clock three times per slice it takes: when
the slice's future is first polled (its start), when it takes the slice's
result (received), and when that slice's accounting fold is done (folded).

Every slice the fetch started has one entry, no more and no fewer, listed
or, past the first 64, counted in `slicesOmitted`. One the fetch stopped
waiting for is listed `abandoned`: on an early return on a refused or failed
slice (`an_abandoned_slice_is_listed_once`, legs a and b), at the wall
deadline (its leg c, and the deadline leg of
`a_cut_distributed_query_lists_its_abandoned_slice`) and on a client
disconnect (that test's cancel leg). Its `wallMs` runs from its start to one
reading of the request's clock taken when its future is dropped, which is
also its received and folded instant; `reported` is false and
`firstFrameMs`, `worker` and every worker figure are `null`, never 0. It adds
nothing to `wireUnionMs`, which runs from a first frame: an abandoned
slice's decoder is dropped with its future, so no stamp arrives. A slice
never polled has no entry (the leg of `an_abandoned_slice_is_listed_once`
whose first slice is refused before the second is polled). `fanout` holds:

- `slices`: at most 64 entries (`MAX_FANOUT_SLICES`), the first 64 recorded:
  completed entries (answered or `error`) in completion order, then
  abandoned ones by index (`an_abandoned_slice_is_listed_once`, the leg with
  two abandoned slices).
- `slicesOmitted`: the entries recorded after the first 64.
- `wireUnionMs`: the wall covered by at least one slice's interval from its
  first frame to its fold, merged over every slice with a first-frame
  stamp, listed or not, so overlapping slices count once. `null` when no
  slice carries a stamp.
- `ledger`: what `stats.phases` leaves out of the slices' GETs (ADR-5559
  decision 4), over every slice recorded, listed or not
  (`fanout_lists_64_entries_and_unions_every_stamped_slice`). `recordGets`
  `{ requests, wireBytes }` is a figure: the record GETs of the workers'
  pinned resolves, summed over the reports that arrived. The other four count
  slices, because the coordinator has no figure for the reads behind them:
  - `slicesUnreported`: answered without a slice report. Their record GETs
    are unknown; their other GETs are `unattributed`.
  - `slicesRetried`: answered after an attempt that had reported spend was
    abandoned. That attempt's record GETs are unknown; its other GETs are
    `unattributed`.
  - `slicesLost`: ended as `error`. What its attempts read is unknown, except
    spend an attempt reported before it failed, which is `unattributed`.
  - `slicesCancelled`: `abandoned` by the coordinator. What they read is
    unknown.

  When the four counts are zero, the query resolved once and no attempt was
  abandoned without reported spend (see the end of this paragraph),
  `stats.phases` plus `recordGets` is every GET the store served the query
  (`a_fan_out_reports_every_worker_read_under_its_phase`,
  `the_response_shows_a_workers_reads_under_their_phases`). Otherwise the
  store's count is higher by the unknown reads, which
  `a_lost_slice_is_counted_and_its_reads_are_the_store_remainder`,
  `a_cancelled_slice_is_counted_and_its_reads_are_the_store_remainder`,
  `a_retried_slice_counts_each_attempts_reads_once` and
  `an_older_workers_reads_are_unattributed` measure at the store. A query that
  resolved again after a snapshot invalidation has the slices of every attempt
  here, and only the last attempt's reads in `stats.phases`. No count shows
  an attempt that was abandoned with no reported spend and answered by
  another worker (ravel-server's `RoutingSliceFetcher`): one lost inside the
  transport, or one whose pinned resolve read some records and then failed
  as unavailable. `slicesRetried` stays 0 and the record GETs of that attempt
  are in no figure.

Each entry, keys exact. The coordinator fills `index`, `segments`, `status`,
`wallMs`; the transport fills `firstFrameMs` and `worker`; the worker's own
slice report ("The worker's slice report", below) fills the rest:

- `index`: the slice's position in dispatch order within one fetch call. A
  query whose distinct matcher sets each distribute, or that resolves again
  after a snapshot invalidation, makes one fetch call per matcher set and
  attempt; each lists its slices from 0, so indexes can repeat, and every
  call shares the cap of 64. Entries with the same index are different
  slices, told apart by their position in the list, never by index alone
  (code only: `engine.rs`, the per-plan fetch stream and
  `resolve_snapshot_with_retry`).
- `segments`: the segments the slice was dispatched with.
- `status`: the lower snake case of the slice's `queryfrag` status code
  (`ok`, `bad_data`, `unsupported`, `corrupt`, `unavailable`, `timeout`,
  `snapshot_invalidated`, `budget_exceeded`, `internal`), or `error` for a
  transport or decode error, or `abandoned` for a slice the fetch stopped
  waiting for.
- `wallMs`: from the slice's start to received.
- `firstFrameMs`: from the slice's start to the first frame that passed the
  decoder's frame and byte caps; `null` without a stamp.
- `worker`: the worker that answered, as the transport names it; `null`
  when the transport does not set it.
- `reported`: false when the worker sent no slice report (a worker built
  before it, or a slice that ends without one); every field below is then
  `null`, never 0.
- `workerWallMs`, `reduceMs` (`null` also for a slice that ran no reduce),
  `workerPeakReservedBytes`, `recordGets` `{ requests, wireBytes }`,
  `workerTimerReads`: the report's `wall_ns`, `reduce_ns`,
  `peak_reserved_bytes`, record GETs and `timer_reads`, on the worker's
  clock.
- `phases`: one member per phase the worker reported, keyed by the
  `QueryPhase` name, each `{ busyMs, unionMs, waitMs, computeMs,
  getRequests, getWireBytes }`.

The first-frame stamp is read by the transport, not by the coordinator's
loop: `SliceFetcher::fetch` returns a whole `SliceResponse`, so only the
code that reads the worker's stream sees the first frame arrive. A
`SliceStreamDecoder` built `with_first_frame_clock` reads the clock it was
given once, at the first frame that passes both caps, into
`SliceTiming::first_frame_ns`; `RemoteSliceFetcher::with_first_frame_clock`
passes its clock to each slice's decoder. `firstFrameMs` subtracts the
slice's start from that reading, so the clock must be the one the request's
`QueryTimings` reads, the coordinator engine's monotonic clock: a stamp read
on any other clock is off by the gap between the two. `SliceTiming::worker`
is the transport's to set. On ravel-server's `RoutingSliceFetcher` lane, the
PromQL fan-out of a `--distributed-query` process, a remote slice carries
`firstFrameMs`, stamped on the coordinator engine's clock, and `worker`, the
fragment endpoint that answered; a slice the coordinator ran itself,
self-mapped or as the fallback after its remote attempts failed, has
`worker` `local` and `firstFrameMs` `null`, because it has no wire; an
`error` or `abandoned` entry keeps both `null`; `wireUnionMs` covers the
slices another process answered and is `null` when none was. The federation
fetcher is not covered: it sets neither, and what it fetches from a remote
cluster records no `fanout` entry. A server built before ravel-server set
them reads `null` for all three in its responses and records. The worker
figures are present for every worker that sends the report. The first-frame
reading is not counted in `timerReads`: the decoder holds the clock, not the
`QueryTimings`.

Nothing in an entry is charged to a budget or used to
compute an answer (`an_older_worker_is_reported_not_reported` pins that a
slice without a report merges and costs in total as one with). `fold_slice`
reads the report's per-phase GETs to split the slice's cost ("The worker's
slice report (ADR-4802)"). The exact figures over
two overlapping slices are pinned by
`two_slice_query_reports_each_slice_exactly`, the `null`s without a stamp by
`wire_union_is_null_without_first_frame_stamps`, and the block on both
endpoints and in the record by
`fanout_block_on_both_endpoints_and_in_the_record`. The log and span
fan-outs and federation record no entries.

**`timerReads`** counts this request's clock readings: one at the start,
one per stage transition and one at the seal, and the phase timers'
readings in the metrics fetch: two per plan and per probe interval of each
segment, two per scan page batch and two per decode group in it, four per
catalog decode job sent through the read gate and two per catalog decode run
without one, two per key-index route call, two per GET issued inside a
phase, one per metrics slice started, two per slice result the coordinator
takes and one per slice abandoned (`an_abandoned_slice_is_listed_once` pins
the count on each leg). Nothing reads the clock per sample, series or page
row, so the count is linear in segments, page batches, decode groups, gate
jobs, GETs and slices. A
metrics-only query with one resolve attempt over L0 segments of one series
each, each opened by one whole-object GET, with no read gate, reads the
clock 12 + 12 x segments times (`timings_tile_the_request` pins this over
1, 2 and 4 segments and 10 and 1,000 samples per series;
`timer_reads_are_linear_in_segments_and_gate_jobs` pins the gate-job term
and that 1 and 50 series in one L0 segment differ only by the GET term).

The timings read time only through the `ravel_cpu_gate::MonotonicClock` the
engine holds (`QueryEngine::with_monotonic_clock`, `InstantClock` by
default); the engine's deadlines keep their own clock. The resolve split is
the exception: the catalog measures it on its own clock
(`Catalog::with_monotonic_clock`). The
figures live in a request-scoped `QueryTimings` handle, not in
`QueryStats`, which exists only when the query succeeds, so a holder of
the handle can still read them after an error, a timeout or a dropped
future.

### Query id and diagnostic record (ADR-4802)

Every `/api/v1/query` and `/api/v1/query_range` request has a query id, and
every one that passed admission leaves exactly one diagnostic record, on
each of the exits listed below (ADR-4802 decision 1, "What a deadline or a
cancellation leaves behind" and "The id"). The code is
`crates/ravel-query/src/diagnostic.rs`.

**The id.** 16 bytes. A client may send it in the `X-Ravel-Query-Id`
request header (the name matches in any case) as 32 hex digits or in the
36-character `8-4-4-4-12` dashed form, in any case. It is rendered
everywhere as 32 lowercase hex digits. Any other value, and a missing
header, gets a freshly minted id (a uuid v4's 16 bytes): a malformed id is
ignored, never refused with a 400. Every response the two handlers return
names the id that counts in its `X-Ravel-Query-Id` header, a 400, 401, 503
or 504 included, and a successful one also in `stats.timings.queryId`. A
response written before the handler runs, such as the router's 405,
carries no id.
ADR-4802 names that field `data.stats.queryId`; it is built inside the
timings block instead. The Flight SQL side (task SQ0) is to accept only 32
lowercase hex digits, so a harness that sends its id in that form can use
one id on both surfaces. This id is not the fragment protocol's
`query_id`, which `distrib` derives from the tenant, signal, deadline and
snapshot.

**When a record is written.** The handler wrapper owns a
`QueryDiagnosticGuard`. The traced service function arms it right after the
admission check passes, so a request refused before admission leaves no
record: a 401, a 400 from parameter parsing, the 503 of the concurrency
ceiling, and a client that disconnects before admission. An armed guard
hands exactly one record to the sink. Each exit, and where its stage in
flight is read:

- **Success**: status `ok`, no stage in flight. The timings block is the
  one the handler sealed for the response, so the record's `timings` and
  `phases` equal the response's `stats.timings` and `stats.phases` on a
  metrics-only query that resolved once, whose slice entries all fit the
  record and whose worker names are at most 128 bytes (the record's bound,
  below).
- **Engine error**: right after the engine call returns its error, before
  usage and audit, the traced function keeps the stage the engine left
  open. A `max_samples` refusal is in `fold`; an expression that does not
  parse fails before any resolve, in `admission`.
- **The engine's own deadline**, such as a slice answering `TIMEOUT`: the
  same point, so the stage is where it tripped (`fetch` for a slice).
- **The engine's timeout**, which drops its inner future: the same point.
  The dropped future's stage is still open there (`fetch` while a GET is
  held), and its elapsed time is read on the timings clock, not on tokio's.
- **A client disconnect**, which drops the handler future: the guard's
  `Drop` reads the open stage from one snapshot and records `canceled`.
  It reads only its own handles, takes only the request's own short locks,
  never awaits and makes no store call.

An audit failure keeps `audit` as the stage, unless an engine failure
already kept one: the first failure's stage wins. A panic that unwinds
through the handler future drops the guard too, so it records `canceled`.
A partial-coverage refusal runs between stages, so its stage in flight is
`null`, and an encode failure leaves `encode` open. `ravel-server` keeps the
record in a ring, serves it through
`GET /api/v1/query_diagnostics/{query_id}` and logs it
(docs/guides/observability.md, section "PromQL query diagnostics";
docs/reference/http-api.md for the route).

**Fields**, keys exact:

- `queryId`, `tenant` (the tenant hash in hex), `endpoint` (`query` or
  `query_range`).
- `status`: `ok`, `error`, `timeout` (the response was a 504 `timeout`) or
  `canceled` (the future was dropped).
- `errorType`: the response's `errorType`, `null` on `ok` and `canceled`.
- `inFlightStage`: the stage open at the exit, by its `stats.timings` name
  without `Ms`; `null` on `ok` and when no stage was open. `inFlightMs`:
  how long that stage had run, `null` with it.
- `timings`: the `stats.timings` block, sealed on every exit, so `otherMs`
  plus the seven stages is exactly `wallMs` and the stage in flight's time
  sits inside its stage's figure. It carries the response block's `null`s:
  `waitMs` and `computeMs` are `null` where nothing times them, and the
  fetch phase's `busyMs` and `unionMs` read 0 because no PromQL path opens
  a fetch interval. Its six counts are `null` where the query ended before
  reaching them ("Stage timings (ADR-4802)", Counts).
- `phases`: one entry per query phase in the shape of a `stats.phases`
  entry, read from the live per-phase handles of every lane and attempt
  the request ran, summed phase by phase and not pooled, with the
  `unattributed` entry when it is not zero. A GET counts as
  soon as it is issued, so a GET held when the query ended is in it. A
  worker's GETs count when its summary is folded.

The success path reads the clock no more than it did before the record
existed; another exit may add one reading for its stage in flight and one
for its seal. On a record whose `inFlightStage` is `resolve` (an error or a
deadline inside a resolve), the four resolve parts sum only the resolves
that returned. The resolve that did not return sits, unsplit, in the rest
of `resolveMs`, beside the engine's own work around each catalog call: a
part reading 0 there means not split, not no time.

**What it never holds, and its size.** No query text, no matcher, no label
name or value, no tenant name, no error message (a `bad_data` message can
quote the query) and no header value but the id. Every string is from a
closed set (endpoint, status, `errorType`, stage, route, `fallbackReason`,
phase names, slice statuses) or hex, except a slice entry's `worker`, the
transport's name for the worker, which the record cuts to at most 128 bytes
(`MAX_RECORD_WORKER_BYTES`). A serialized record is at most
`MAX_DIAGNOSTIC_RECORD_BYTES` (16 KiB), which holds by construction: a closed
field set, no list longer than the query phases except `timings.fanout.slices`,
and that list fitted to the bound. The record lists the response block's
entries in its order while the serialized record, measured on its bytes,
stays within 16 KiB; the first entry that does not fit and every later one
are counted in `slicesOmitted`, so the record lists a prefix and never skips
an entry to list a later one (`the_record_lists_the_prefix_that_fits`, which
also pins a record of exactly 16,384 bytes listing its entries and one byte
more listing one fewer). One pass measures each entry once and predicts the
record's length for each count listed, `slicesOmitted`'s digits included
(the same test checks the prediction against the serialized length for
every count). A record that holds at least `MIN_RECORD_FANOUT_SLICES`, 4,
entries lists at least 4 whatever their figures: the worst case, not a cap.
With every figure at `u64::MAX`, every phase reported and 128-byte worker
names of control bytes, which JSON escapes to six bytes each, a record of 8
entries lists 4 and counts 4, in 14,455 bytes; with 5 listed it would be
16,807 (14,474 and 16,826 when `slicesOmitted` is already `u64::MAX`;
`a_worst_case_record_fits_its_bound`). Ordinary entries cost far less: one
with walls of a few ms, 37 segments, a 14-byte worker name and a raw
slice's report is 698 bytes, and 8 of them beside the rest of the record at
its worst case are all listed, in 10,639 bytes
(`eight_ordinary_slices_fit_the_record`). The response block keeps its own
cap of 64, so a record can list fewer entries than its response.

**Where it goes.** The guard hands the record to the `QueryDiagnosticSink`
on `AppState` (`AppState::with_diagnostic_sink`); `AppState::new` installs
`NoopQueryDiagnosticSink`, which keeps nothing. A sink's `record` must not
block and must not panic: it runs on the request's exit path, including the
guard's `Drop`, and a panic there while the guard drops during an unwind
aborts the process. `ravel-server` installs its own sink, the ring and the
log line of `services/ravel-server/src/query_diagnostics.rs`, on the two
PromQL `AppState`s it builds in the `all` and `query` modes: the one the
public HTTP listener serves and, when an mTLS client listener is
configured, the one that listener serves. ADR-4802 puts the record on the
guard that folds usage; that guard is consumed before audit and encode,
inside a service future the handler outlives, so the record lives on a
sibling guard the handler owns. The metadata endpoints (labels, label
values, series) and the untraced `promql_instant`/`promql_range`, which
`ravel-server`'s `QueryService` and the MCP backend call, own no guard and
leave no record.

### I/O dependency shape

`stats.phases` above answers "how many requests and bytes did each phase
spend." It cannot answer a different question: how many of those requests
had to run one after another because a later stage needed an earlier
stage's bytes to know its own keys, versus how many ran in one concurrent
round. **Dependency depth and phase cost are different dimensions**: a
query can be cheap by `stats.phases` (few requests, few bytes) and still be
slow because its requests chain, and a query can be expensive by request
count and still be fast because every request ran at depth 1. Neither
number predicts the other.

`crates/ravel-query/src/io_shape.rs`'s `QueryIoShape` is recorded per query
and rendered as `stats.io`, additive beside `stats.phases`:

- `dependencyDepth`: the longest chain of object-store stages, across every
  segment the query opened, where a stage needed a previous stage's bytes to
  know its own keys. Four independent segment GETs report depth 1; a
  footer-tail read that may need a dependent catalog fetch and a dependent
  page fetch reports depth 4, an upper bound, not a single true value: this
  crate cannot tell from `object_size` alone whether the footer-tail guess
  covered the real footer in one GET or needed a `FooterOutcome::NeedRange`
  chase for another GET before the dependent catalog and page fetches, so it
  reports the worst case rather than risk understating the chain. Classified
  structurally from each
  segment's `object_size` against the fetcher's whole-object threshold (the
  same size test `SegmentFetcher::open_segment` itself branches on), not
  from a live per-request trace, matching `CostEstimate`'s existing
  upper-envelope convention: a fully-cached large segment still reports its
  structural depth, because the plan has that many dependent stages even
  when a cache absorbs one. A segment with unknown size (`object_size == 0`)
  also takes the footer-tail path, not the whole-object path, and reports
  the same upper bound.
- `listPageDepth`: serial LIST pages, recorded independently of
  `dependencyDepth` because pagination (`Catalog::list_shard_hours`) and the
  GET dependency chain are different object-store mechanisms with different
  causes. Reported as the resolve phase's total LIST request count, an
  upper-bound serial depth: this crate cannot see from here whether two
  shards' LIST pages ran concurrently with each other or one after another,
  only that they happened (`ravel-catalog` owns that fan-out).
- `serviceBatches`: a deterministic model figure for the serial service
  rounds this query's per-segment fan-out needs, under a wave-synchronous
  model of the nested fan-out. The metrics fetch is a NESTED fan-out with three levels of
  admission, all of which bound the round count: an OUTER
  `buffer_unordered(promql_fetch_fanout)` over distinct matcher plans
  (`distinct_plans_by_matcher` in `crates/ravel-query/src/engine.rs`), which
  admits at most `promql_fetch_fanout` plans at once, however many distinct
  matcher sets the query has; each admitted plan's own INNER
  `buffer_unordered(promql_fetch_fanout)` over that plan's segments
  (`prefetch_metric_plans`/`fetch_all_samples_and_histograms`); and the one
  shared `GetLimiter` described under "GET concurrency (ADR-1195)" above,
  whose permit count is the resolved `store_get_concurrency` and which every
  GET from every plan passes through regardless of which level admitted it.
  In `ravel-server` that limiter is process-wide (one `Arc` shared by every
  engine and fetcher), but this figure models only the PromQL plans of one
  query: GETs that other queries, the SQL path, or the RLOG whole-object
  funnel (which takes a permit too since ADR-1195) issue at the same time
  compete for the same permits and are not counted here.
  Every figure here counts the whole resolved snapshot, before the
  label-value route runs: when the route prunes segments, each plan reads
  only its own surviving segments, so for that query `serviceBatches` can
  exceed the rounds the fetch needed and none of the lower bounds below
  holds.
  Within a single wave, that wave's own `batches_w` (defined below) is a
  true lower bound: the OUTER `buffer_unordered`'s binding capacity for
  that wave cannot service more than `capacity_w` requests per round, so
  the wave cannot finish in fewer than `batches_w` rounds. But
  `serviceBatches` sums `batches_w` across waves, and that sum is a model
  figure, not a bound in either direction, because the OUTER
  `buffer_unordered` is a SLIDING window, not a wave-synchronous one: as
  soon as one admitted plan finishes, the next plan is admitted
  immediately, without waiting for its siblings, so a later wave's work
  can start -- and finish -- before an earlier wave's is done. Concretely, in the formula's own
inputs: 18 distinct matcher plans of one segment each, an outer fan-out width
of 17, and 16 shared permits. Wave 0 admits 17 plans, 17 requests against a
capacity of `min(17 * 17, 16) = 16`, so `ceil(17 / 16) = 2` batches; wave 1
admits the last plan, 1 request, 1 batch; the summed model reports 3. The real
scheduler drains all 18 requests through the 16 permits in two rounds, because
the last plan's request is admitted into the round that clears wave 0's one
leftover request, so the model is one round too many. The same sliding
  window can also undercount: modeling the whole query as wave-synchronous
  in one shot -- one binding concurrency (`min(promql_fetch_fanout *
  min(distinctMatcherSets, promql_fetch_fanout), sharedGetPermits)`)
  dividing the total work (`segment_count * distinctMatcherSets` GETs) in a
  single division -- undercounts whenever the outer window is not full for
  the query's whole duration: 3 distinct matcher sets, 1 segment each,
  `promql_fetch_fanout` 2, and 1000 shared permits gives peak capacity
  `min(2 * 2, 1000) = 4`, so that single division reports `ceil(3 / 4) = 1`
  round, but plans 1 and 2 admit together in the first round and plan 3
  only after one of them finishes, in a second round: the real schedule
  takes two rounds.
  So this figure is computed per WAVE of the outer fan-out instead: `waves
  = ceil(distinctMatcherSets / promql_fetch_fanout)`; for 0-based wave `w`,
  `active_w = min(promql_fetch_fanout, distinctMatcherSets - w *
  promql_fetch_fanout)` plans are admitted, `capacity_w =
  min(promql_fetch_fanout * active_w, sharedGetPermits)` is that wave's
  binding concurrency, and `batches_w = ceil(segment_count * active_w /
  capacity_w)` is its own serial round count, a true lower bound on that
  wave in isolation; `serviceBatches` sums `batches_w` over every wave
  (distinct matcher sets, not the raw plan count `stats.estimate` scales
  by -- a query naming two `SelectorPlan`s that share one matcher set, `up + up offset 5m`, is fetched in one pass, so its `serviceBatches` does not
  double). This sum is a deterministic model, not a bound: identical work
  always produces the same number, which makes it comparable across
  queries and useful for spotting a fan-out or permit-sizing regression,
  but once more than one wave is involved the sum is neither an upper nor
  a lower bound on the real scheduler's round count (see the 17-plus-1
  counterexample above). 64 segments,
  `promql_fetch_fanout` 8, two distinct matcher sets, and 16 shared permits:
  one wave, `active_0 = 2`, `capacity_0 = min(16, 16) = 16`, `batches_0 =
  ceil(128 / 16) = 8`. `promql_fetch_fanout` 1 with three distinct matcher
  sets, 20 segments, and 1000 shared permits: three waves, each `active_w =
  1`, `capacity_w = min(1, 1000) = 1`, `batches_w = ceil(20 / 1) = 20`,
  summing to 60 -- not the 20 a single `min(1 * 3, 1000) = 3`-capacity
  division would report, which would silently assume all 3 plans ran at
  once when the outer stream never admits more than 1. A single-plan query
  always has exactly one wave with `active_0 = 1`, reducing to
  `ceil(segment_count / promql_fetch_fanout)`, since `min(promql_fetch_fanout,
  sharedGetPermits)` is the fan-out width whenever the shared pool is at
  least as large as one plan's own fan-out bound, as it is for any config
  that leaves both ADR-1195 knobs unset (both then resolve to
  `fetch_concurrency`). Lower `--store-get-concurrency` below
  `--promql-fetch-fanout` and the limiter binds instead, for a single-plan
  query too; this figure follows whichever bound is smaller.

  `ravel-sql`'s `SqlExecutor::sql_io_shape` computes the identical
  single-plan reduction, `ceil(segment_count / min(sql_partition_count,
  sharedGetPermits))`, reading `sharedGetPermits` off the same process-wide
  `GetLimiter` its three fetchers share with the PromQL path (`services/
  ravel-server/src/query.rs` wires one `Arc<GetLimiter>` into all of them).
  A SQL query resolves exactly one target signal per statement, so there is
  no `distinct_plans`/wave concept to sum over here, only the single-plan
  case above with `sql_partition_count` in place of `promql_fetch_fanout`, or
  the aggregate partition count for a statement planned at it.
- `unfoldedSegmentsResolved`: the EXACT (never estimated) count of segments
  this query's resolve took from the recent (unfolded) listing path rather
  than a folded snapshot part (`SegmentOrigin::Recent`, ADR-0073 decision 1).
  Exact because it gates a downstream fold-benefit decision an approximation
  would silently corrupt. A SEGMENT count, not a commit-record count:
  `SegmentOrigin` is parallel to `Snapshot::segments` (one entry per resolved
  `SegmentRef`), and a multi-part L1 compaction record contributes one
  `Recent` entry per part, so this figure counts every part, not the single
  underlying compaction record. `ravel-query` cannot recover the record
  count from `SegmentOrigin` alone, so the field is named for the quantity
  it actually counts. Excludes `SegmentOrigin::TokenResolved`: a
  read-your-write token match always costs its own GET by explicit key,
  whether or not a fold has run, so folding can never remove that cost and
  counting it here would overstate the fold benefit.
- `unfoldedRecordsServedFromCache`: the EXACT count of COMMIT RECORDS this
  query's resolve found already resident in its resolve-wide cache lookup
  before any record GET, read straight from accounting
  (`QueryAccountingSnapshot::commit_record_cache_hits`) rather than inferred
  from any pooled cache counter. That lookup is the whole of it: a
  record served afterwards through a read-your-write token lookup is not
  counted, and neither are the records an attempt abandoned to a snapshot
  invalidation had warmed. A RECORD count, not a segment count, diverging
  from `unfoldedSegmentsResolved` by its own mechanism and in the opposite
  direction to the compaction-part expansion described above: the listing
  window is padded by `max_ingest_lag_ns` and
  runs to the current hour regardless of the query's end, so a resolve
  prewarms commit-record buckets its range never touches and
  `include_l0_if_overlaps` drops those records afterwards -- on a live
  tenant a narrow range counts records from hours that contribute no segment
  at all. The figure exists to be the numerator of a cold-resolve fraction
  (records served from cache over records the resolve touched), not a
  segment total.
- `planClass`: `metadata_only` (a labels/label-values/series discovery query
  that never reaches a page fetch), `selective_indexed` (the resolve's
  postings-based pruning excluded at least one snapshot-sourced segment),
  `exhaustive_scan` (every listed segment in the resolved window was
  opened), or `unclassified` (the lane's own resolve carries no signal this
  crate can use to tell a pruned fetch from a full scan). The log lane
  always reports `unclassified`: `resolve_unadmitted` always resolves
  `Signal::Logs` with `name_filter: None` (ADR-1103's log discovery has no
  name-postings filter to prune against), so `Snapshot::segments_pruned` is
  structurally always 0 for that lane no matter how narrow the resolved
  window actually is, and reporting `exhaustive_scan` on that basis alone
  would be a fabricated severity this crate cannot back up. Decided before
  any segment is opened, from the query's shape and the resolve's own
  pruning outcome, not from the fetch's actual cost.

  `ravel-sql`'s `sql_io_shape` reports the same `unclassified` value on its
  `Logs`/`Spans`/`Alerts`/`Audit` targets, for the same structural reason (see
  `ravel_query::io_shape::PlanClass::Unclassified`'s own doc comment for the
  full rationale). Only a `Metrics` target's resolve carries a real
  name-postings filter, so only `Metrics` distinguishes `selective_indexed`
  from `exhaustive_scan` on the SQL side. A statement that names a Parquet
  table beside `samples` resolves the `samples` lane without that filter
  (see "Statements over several signal tables"), so its postings prune
  nothing there.
  This does not yet cover SQL's metadata-only fast paths (a predicate-free
  `SELECT COUNT(*)` answered from partition statistics, or a declared-column
  min/max/count answered from ingest stamps, both with no scan node in the
  plan): `sql_io_shape` has no signal for "the optimizer removed the scan
  node entirely," so those queries still report `selective_indexed`,
  `exhaustive_scan`, or `unclassified` rather than `metadata_only`.

What is knowable from `ravel-query`, and what is not: the per-segment fetch
pipeline this crate owns is visible here, so `dependencyDepth` reflects it
directly. What is NOT knowable from this crate: the catalog snapshot
resolve's own internal dependency chain
(`Catalog::resolve_pruned_with_generations` and any HEAD-then-part-GET
sequence it takes) lives entirely inside `ravel-catalog`; `dependencyDepth`
therefore reports only the segment-fetch chain's depth, and the true
end-to-end depth (resolve's own chain, however deep, prefixed to the
segment-fetch chain) can only be equal to or greater than what is reported.
A federated query (a metrics lane and a log lane) folds both lanes'
contributions together. The two lanes run STRICTLY SERIALLY -- the log
lane's resolve is only reached after the metrics lane has already been
awaited to completion, never alongside it -- and each field's combining
rule follows from one criterion, not from the same criterion applied
loosely three times:
`listPageDepth` and `serviceBatches` are both SERIALIZATION-ROUND figures,
and ADD across lanes for that reason: because the lanes never overlap, a
query's end-to-end figure is one lane's followed by the other's. They differ
in what the per-lane figure is. `listPageDepth` counts pages the lane really
paginated through, so a query whose metrics lane paginated 4 LIST pages and
whose log lane paginated 2 more paginated 6 serial pages, not 4.
`serviceBatches` is a deterministic MODEL of a lane's rounds, not a count of
rounds it waited through (see the field's own description above: within one
wave it is a lower bound, and the cross-wave sum can overcount or undercount
the real sliding-window scheduler). Adding the lanes therefore adds two model
figures: a query whose metrics lane models 3 batches and whose log lane
models 2 reports 5, not `max(3, 2)`, and that 5 carries the same
model-versus-scheduler caveat each lane's figure does.
`dependencyDepth` uses a DIFFERENT criterion -- DATA independence, not
serialization order -- and stays max-based across lanes: the log lane's
fetch chain has no DATA dependency on the metrics lane's bytes, so the two
chains are independent chains that happen to run one after the other, and
the reported figure is the longest independent chain, not their sum.
`unfoldedSegmentsResolved` sums across lanes (an exact total count, with no
ambiguity about how the two lanes' costs compose).
`unfoldedRecordsServedFromCache` follows the same rule for the same reason:
it is an exact count of commit records served from cache during each lane's
own resolve, and the two lanes' resolves are distinct resolves against
(possibly) distinct commit records, so the query's total is the sum, not a
max. `planClass` takes
the more severe of the two (`exhaustive_scan` outranks `selective_indexed`
outranks `unclassified` outranks `metadata_only`), so a lane that never ran
cannot understate a lane that did, and the log lane's `unclassified` result
cannot fabricate a worse classification than a metrics lane that pruned
correctly.

`stats.io` carries no object keys, field values, predicates, or index
terms: every figure is a structural count.

### Report-only I/O budgets (ADR-5060 decision 7)

A statement on `POST /api/v1/sql` reports the shape of the object-store I/O
it issued and every budget that shape would have exceeded, under
`stats.ioShape`. **It is report-only for one release**: no figure or budget in
it refuses, truncates or changes a statement. The existing enforced budgets
(`max_s3_requests`, `max_bytes_scanned` and the rest, "Budgets (static
config)" above) still refuse exactly as before, and a statement's rows and
its other stats do not depend on the `ioShape` budgets
(`sql_endpoint::io_shape_reports_a_budget_crossed_by_one_and_leaves_rows_unchanged`).
Whether a later release refuses a statement on these budgets, with a typed
error naming the limit, is a separate decision on this release's evidence.

`stats.ioShape` (`ravel_sql::stats_json::io_report_json`, computed by
`ravel_query::io_shape::statement_io_shape`) has four parts:

- `phases`: one entry per phase in `stats.phases` order (`resolve`, `plan`,
  `probe`, `scan`, `keyIndex`, `fetch`), each with `phase` and the figures
  below.
- `totals`: the same figures for the statement.
- `budgets`: the budget for each figure, `null` where it has none.
- `wouldExceed`: one entry per budget the totals went past, in the order
  `requestsCadence`, `requestsCommitRate`, `dependencyDepth`,
  `serialListPages`, `serviceBatches`, `wireBytes`, each with `budget`,
  `figure`, `limit` and `excess` (`figure - limit`). A figure equal to its
  budget is within it. An empty list means no budget was passed.

Unlike `stats.phases`, which reports the attempt that succeeded, every
request and byte figure here covers **every attempt** the statement ran. A
statement retried after a snapshot invalidation or a spill refusal counts the
discarded attempt's requests in the phase that issued them and again in the
retried figures, so `totals.requests - totals.retriedRequests` is the
succeeding attempt's request count
(`cross_signal_tests::io_report_counts_a_retried_get_in_its_phase_and_as_retried`).

The figures, per phase and in `totals`:

- `getRequests`, `listRequests`, `headRequests`: requests by kind, as the
  statement's accounting handles counted them. Each LIST page is one
  request. `requests` is their sum. `getRequests` and `requests` count store
  calls: `stats.ioShape` carries no count of HTTP requests (see "Store calls
  and HTTP requests" above). A GET that failed is counted as one
  request and no wire bytes in the phase that issued it, on every path:
  catalog, metrics, spans, KEY_IDX and the logs fetcher's RLOG reads. The
  same request counts toward `max_s3_requests`, and appears in that phase's
  `stats.phases` `s3GetRequests` when its attempt is the one that succeeded.
  A failed RLOG GET fetched nothing, so it is not a re-fetch in
  `stats.refetch`. An RLOG GET is charged when it is issued, so one dropped
  mid-flight (a LIMIT or TopK early stop, a deadline) is also one request
  and no bytes.
- `wireBytes`: GET response body bytes as transferred, range reads included,
  the same bytes as `stats.phases`' `s3GetWireBytes` summed over attempts.
  LIST and HEAD responses are not counted.
- `retriedRequests`, `retriedWireBytes`: the requests (all kinds) and GET
  wire bytes of the attempts the statement discarded, already inside the
  figures above.
- `fallbackRequests`, `fallbackWireBytes`: the plan's whole-object fallback
  reads (`PlanWireSplit::whole_object_gets` and `whole_object_bytes`, the
  `plan` entry's `wholeObjectGetRequests` and `wholeObjectWireBytes`), already
  inside the plan phase's figures; 0 in every other phase.
- `dependencyDepth`: a model figure, not the longest dependent chain
  (`stats.io.dependencyDepth` is the ADR-1199 chain model). For `resolve` it
  is the phase's LIST pages plus one stage when the phase issued a GET or
  HEAD: one LIST page and ten parallel record GETs are depth 2, not 11
  (`io_shape::tests::parallel_gets_under_one_list_are_depth_two`). That
  over-counts when the catalog lists shards and the erasure prefix
  concurrently (every page is added, though they run side by side), and
  under-counts the HEAD object GET that precedes the part GETs. Every other
  phase counts one stage when it issued any request, which under-counts a
  logs footer-then-range read, a KEY_IDX probe chain and a metrics object
  read past the whole-object threshold. `totals` sums the phases. Read it as
  a regression figure to compare between runs of one statement, not as a
  latency bound.
- `serialListPages`: the phase's LIST pages counted as if they ran one after
  another. It is exact when the phase ran one listing and an upper bound on
  one listing's serial pages otherwise: the catalog lists each shard's commit
  keys and the pending-erasure prefix concurrently, and this crate sees only
  the pages, not which listing each belongs to. Five commit records in one
  shard at two keys per page take three commit pages and one erasure page,
  and report 4 (`cross_signal_tests::io_report_counts_list_pages_at_page_size_two`).
  `totals` is the largest phase's figure.
- `serviceBatches`: rounds of concurrent requests the statement waited on,
  a model figure. Each LIST page is one round, and the phase's GETs and HEADs
  take `ceil(count / permits)` more. The permits are the catalog's
  `resolve_prefix_concurrency` under its `resolve_get_concurrency` ceiling
  for `resolve` (128 by default), and the smaller of the partition count the
  statement planned at and the GET limiter's permits of the statement's lanes
  for the other phases. `totals` sums the phases.

The structural figures in `stats.io` above are a different model of the
segment fetch chain and are unchanged.

What this does not see. The figures come from the statement's own accounting
handles, so a request beneath them is not counted: `object_store`'s own HTTP
retries under `InstrumentedStore` (the store-level `attempts` counter counts
those). The catalog's in-place retries of an exact `min_token` GET (after a
NotFound and after a retryable error) are counted as further resolve GETs but
not in the retried figures, because the catalog does not mark them. LIST and
HEAD response bytes are not counted in any byte figure. The only fallback
counted is the plan's whole-object read; the catalog's fall back to a full
listing is not. `stats.ioShape` is rendered only on a statement that
succeeds: a statement refused by an enforced budget, or one that fails,
returns no `stats` and so no `ioShape`. `requestsCadence` is checked against
`totals.requests`, which covers every attempt, while `max_s3_requests` is
enforced per attempt, so a retried statement can be listed past a cadence
budget its enforcer did not refuse.

The budgets:

- `requests`: two derivations, both reported, each checked on its own
  against `totals.requests`:
  - `cadence` (`requestsCadence` in `wouldExceed`): the statement's
    effective per-query request budget, `max_s3_requests` after any
    per-request lowering. The server derives it from the flush cadence,
    `ceil(covered_span / max_flush_delay) x 9 x 3/2 x shards + 5,000`
    (ADR-1306, `request_budget_parts`), unless an operator sets it. `null`
    when it is unlimited.
  - `commitRate` (`requestsCommitRate`): the same formula with the flush
    count taken from the commit rate the tenant actually has:
    `unfoldedSegments x requestsPerCommit x 3/2 + 5,000`. `unfoldedSegments` is
    the segments the statement's resolve took from the commit listing
    rather than from a folded snapshot part (`SegmentOrigin::Recent`,
    the same count as `stats.io.unfoldedSegmentsResolved`), which is one per
    L0 commit record the resolve listed in its window. `requestsPerCommit`
    is 9, the requests one unsealed flush costs at most (ADR-1306 decision
    4, `BUDGETED_REQUESTS_PER_UNSEALED_FLUSH`), and the headroom and fixed
    overhead are the cadence formula's. A multi-part L1 compaction record
    the resolve listed counts once per part, and a record the listing
    returned for an hour outside the statement's window is not counted.
  - `tighter`: `commitRate`, `cadence` or `equal`, whichever derivation is
    smaller; an unlimited cadence budget is never the tighter one. A
    tenant whose flushes are size-triggered commits more often than the
    cadence formula assumes, and the commit-rate derivation follows it.
- `dependencyDepth`, `serialListPages`, `serviceBatches`, `wireBytes`:
  `null`. ADR-5060 decision 7 asks for these figures and their budgets but
  states no value for any of them, and neither ADR-1199 (whose decision 1
  calls the depth, LIST-page and batch figures planner and regression
  figures, not admission control) nor ADR-1306 does. The "LIST depth under
  200" in ADR-5060's experiment T1 is that experiment's decision threshold
  for a 100,000-record, 16-shard resolve, not a per-statement budget. A
  `null` budget is never named in `wouldExceed`.

`ravel_query::io_shape::tests::would_exceed_reported_one_over_each_budget`
pins the comparison: for each budget, a figure exactly at it reports nothing
and one over reports exactly that budget with an excess of 1.

## PromQL conformance (ADR-0035)

What Ravel supports, what it deliberately refuses, and what is merely
untested, one row per construct. The classification is ADR-0035's:

1. **supported** -- implemented, with a passing test proving it. The Evidence
   column names that test: a corpus file in
   `crates/ravel-promql-difftest/corpus/` when the differential harness
   exercises the construct, or a `ravel-promql` unit test when it does not
   (which the row also reports as a corpus gap).
2. **intentionally rejected** -- refused with a typed error, never a panic and
   never silently wrong data. Every row here is proved by a rejection case in
   `crates/ravel-promql-difftest/tests/conformance_table.rs`, which asserts
   the response is a Prometheus error envelope with a stable `errorType`, a
   non-empty message, and no data payload.
3. **accepted divergence** -- a difference from Prometheus an ADR already
   investigated and accepted. These are not misses and are not re-triaged;
   the row cites the ADR.
4. **unclassified** -- implemented but untested, or claimed-supported but
   actually failing. The actionable bucket: every row here is a ticket.

The score is states 1, 2, and 3 over the full enumerated surface, so it can
neither be inflated by defining misses out of the surface (unclassified rows
stay in the table) nor deflated by constructs Ravel never claimed (a verified
typed rejection is conformant).

Surface: the 72 functions and 12 aggregation operators promql-parser 0.10
marks non-experimental, all 16 binary operators, and the AST node and modifier
categories below. Prometheus' experimental functions and aggregators
(`limitk`, `limit_ratio`, `info`, `double_exponential_smoothing`,
`sort_by_label`, `mad_over_time`, `first_over_time`, `histogram_quantiles`,
the `ts_of_*` family) are out of the scored surface: they are not part of the
stable language, so including them would move the denominator every time
Prometheus promotes one. `Expr::Extension` is out of scope for the same kind
of reason -- it is promql-parser's hook for downstream dialects and has no
Prometheus counterpart -- and Ravel rejects it with a typed
`Error::Unsupported` regardless.

One note on those out-of-surface constructs: promql-parser 0.10 parses the
experimental aggregation operators `limitk` and `limit_ratio`, so a tenant
can reach them on the query path even though they are outside the scored
surface. `ravel-promql`'s aggregation dispatch rejects both with a typed
`Error::Unsupported` naming the operator, never a panic, honoring the state-2
"rejected, not panicking" guarantee. They stay out of the scored
surface (they are not part of the stable language), and are not implemented;
the clean rejection is what the guarantee requires.

The same state-2 guarantee applies below the scored surface too, at the
evaluator's own internal dispatch arms. Nine of them -- an unknown
aggregator token, an aggregate whose inner expression evaluates to a
non-vector, a missing or wrongly-typed `limitk`/`count_values` parameter, a
binary operator whose operands are neither both scalar nor both vector, a
`ManyToMany` vector match on a non-set operator, and a matrix-typed function
argument that is not a matrix node -- return a typed `Error::Unsupported`
naming the operator or type rather than reaching `unreachable!()`. Under
promql-parser 0.10 no parsed query reaches them, but promql-parser's own
`check_ast` is a third-party guarantee on a caret version range, where a minor
upgrade can relax a check without any signal here, so Ravel's own evaluator
refuses the shape rather than inheriting the refusal.

The arms that remain `unreachable!()` are the ones an exhaustive prior match
inside `ravel-promql` already narrows out of reach before they run. For
example, `apply_arith`'s fallback is narrowed by `eval_binary`'s
operator-class check, which refuses any token that is neither arithmetic nor
a comparison, and refuses a set operator (`and`/`or`/`unless`) on a
Scalar/Scalar or Scalar/Vector operand pair, before `eval_scalar_scalar` or
`eval_scalar_vector` runs. That check is Ravel's, not the parser's: the
operand-type dispatch in `eval_binary` never looked at the operator class, so
without the check a set operator on scalar operands reached `apply_arith` and
aborted the process. Each remaining arm carries a one-line comment naming the
arm that rejects first. `scripts/guards/check-promql-unreachable.sh`
keeps this from regressing: every `unreachable!()` under
`crates/ravel-promql/src` must carry that comment, so a new defensive arm
added without one fails the gate instead of becoming the next reachable
panic.

Binary operators over native histograms compute a specific subset and drop
the rest, matching the pinned Prometheus v3.13.1 binary rather than refusing
the query. Seven pairings compute: `h + h` and `h - h` (a histogram), `h * f`,
`f * h` and `h / f` (a scaled histogram), and `h == h` and `h != h` (filter
mode passes the surviving histogram through, `bool` mode answers 1 or 0).
Every other pairing carrying a histogram operand drops the sample and raises
one info annotation on the response's `infos` channel: arithmetic between a
histogram and a float other than those three scaling forms, `h * h`, `h / h`,
every `%`, `^` and `atan2` pairing, any ordering comparison (`<`, `>`, `<=`,
`>=`) involving a histogram, and `==`/`!=` between a histogram and a float. A
filter-mode comparison that is supported but does not hold drops with no
annotation, as it does for floats. The set operators (`and`, `or`, `unless`)
pass matched samples through without combining values, so they carry
histograms unchanged and are outside this split.

`h + h` and `h - h` align their two operands before merging buckets, and only
one shape has no common layout at all. An exponential-schema histogram paired
with a custom-buckets (NHCB) one cannot be combined: the sample drops with one
warning annotation on the response's `warnings` channel, reading `incompatible
bucket layout encountered for binary operator <op>`, matching Prometheus, which
catches `ErrHistogramsIncompatibleSchema` from `FloatHistogram.Add`/`Sub` and
raises `NewIncompatibleBucketLayoutInBinOpWarning`.

Every other layout difference reconciles rather than dropping. Two
custom-buckets histograms with different bounds are each re-bucketed onto the
intersection of their two boundary sets and then merged (Prometheus'
`addCustomBucketsWithMismatches`); the result carries one info annotation,
`mismatched custom buckets were reconciled during addition` (or `during
subtraction`). There is no `ErrHistogramsIncompatibleBounds` in v3.13.1;
differing bounds are not an error. Two exponential histograms at different
schemas are both down-converted to the coarser one first, so each bucket index
means the same value range on both sides, and the result carries the coarser
schema. Two exponential histograms with different zero thresholds have the
narrower threshold widened to the larger, folding the regular buckets that now
fall inside it into the zero count before the merge (Prometheus'
`reconcileZeroBuckets`). None of these is a corner case: RSEG down-converts a
flush whose bucket count exceeds its limit, so two flushes of one series can
persist at different schemas.

One more difference is carried through as a warning without blocking the merge.
When the two operands disagree on their counter-reset hint (one `CounterReset`,
one `NotCounterReset`), the buckets still combine but the result carries the
warning `conflicting counter resets during histogram <op>`, matching
Prometheus' `NewHistogramCounterResetCollisionWarning`.

The table below is generated from a run, not hand-maintained: the state
column is recomputed from which corpus entries actually exercise each
construct and whether they actually passed, so a regression appears as a diff
in the same change that caused it. Everything between the markers is
overwritten on regeneration; the prose above and below survives.

The block is regenerated by a Ravel-only run with no Prometheus binary in
the loop, so its headline row counts **reached**: the constructs Ravel parsed
and answered, classified as supported, intentionally rejected, or accepted
divergence. It does not measure agreement with Prometheus. Agreement is a
second, independent row, **agreed with Prometheus**, and it counts
constructs whose compared corpus entries matched the pinned binary in a
differential run. It is populated only when a run report from that
differential run (`RAVEL_DIFFTEST_REPORT`, a JSON `RunReport`) is folded into
the generation, and it reads `not measured in this run` otherwise. A
committed block whose agreed row says `not measured in this run` is stating
that this repository's checked-in table proves reachability, not conformance.
Each row of the per-construct table keeps carrying the reached state, and a
construct that diverged from Prometheus in a folded-in run says so in its
evidence column.

The agreed row is scored against the constructs the run actually compared,
not against the whole surface. Its four counts are separate on purpose:
agreed over agreed plus diverged is the score, and the constructs no corpus
entry exercises are reported beside it as `not compared`. Summing that count
into the denominator would make a run in which Prometheus agreed with
everything it saw publish less than full agreement, and would leave a reader
unable to tell a construct that diverged from one that was never put to
Prometheus at all, which is the collapse the reached/agreed split exists to
remove. A run that compared nothing reads `no construct was compared`, since
`0/0` is neither 0% nor 100%.

The fourth count, `accepted divergence`, is out of both halves of the score.
A construct whose every exercising corpus entry is one an ADR already accepts
as diverging was never put to Prometheus for a match: a
`mode: ravel_error_prom_success` entry passes exactly when Ravel rejects and
Prometheus accepts (ADR-0030), and an ADR-0025 `tolerance:` entry matches
only within a declared ULP band. Counting either as agreement would publish a
documented divergence under a row that reads "constructs whose compared corpus
entries matched the pinned binary", so those constructs are counted on their
own, and each such row says so in its evidence column. That is a third thing
from both `agreed` and `diverged`, and a reader can tell all three apart in the
block.

A construct can also carry ADR-accepted entries beside ordinary ones. It is
scored on its ordinary entries, since those are the ones the run put to
Prometheus for a match, and its row names how many of its entries were not
compared. The construct count and the entry count answer different questions:
`accepted divergence` in the score row counts constructs whose every entry is
accepted, while a row's evidence column counts entries.

Where the agreed figures are published: CI's `promql-difftest` job, and not
the block above. The differential run writes its `RunReport` to the path
`RAVEL_DIFFTEST_REPORT_OUT` names before it fails on a mismatch, and the job
feeds that file straight back into the conformance test through
`RAVEL_DIFFTEST_REPORT`, which prints the four counts in the job's log and
fails if the report is missing or malformed. The committed block stays the
Ravel-only rendering, because it is regenerated by a run with no Prometheus
binary in the loop and a differential rendering could not be reproduced by
anyone without the pinned binary: committing one would report the table as
stale in every environment that has none. So the agreed row above will keep
reading `not measured in this run` until something publishes a differential
block from a lane's archived report, which no lane does today.

<!-- BEGIN GENERATED PROMQL CONFORMANCE TABLE -->

Generated by `cargo test -p ravel-promql-difftest --test
conformance_table`; regenerate that same command with
`RAVEL_UPDATE_CONFORMANCE_TABLE=1`. Do not edit the block between
the markers by hand.

Run: Ravel only. No Prometheus binary was in the loop, so the states
below are what Ravel reached and answered, not what Prometheus agreed
with.

Surface: 132 constructs over 276 corpus entries in 10 corpus files.

| State | Constructs |
| --- | --- |
| supported | 124 |
| intentionally rejected | 6 |
| accepted divergence | 2 |
| unclassified | 0 |
| **reached** (supported + intentionally rejected + accepted divergence / total) | **132/132 = 100%** |
| **agreed with Prometheus** (constructs whose compared corpus entries matched the pinned binary / constructs compared) | **not measured in this run** |

| Construct | Category | State | Evidence |
| --- | --- | --- | --- |
| aggregate expression | ast node | supported | `corpus/aggregate.txt`, 26 entries |
| binary expression | ast node | supported | `corpus/binop.txt`, 54 entries |
| function call | ast node | supported | `corpus/transform.txt`, 59 entries |
| matrix selector | ast node | supported | `corpus/selectors.txt`, 4 entries |
| number literal | ast node | supported | `corpus/binop.txt`, 29 entries |
| paren expression | ast node | supported | `corpus/selectors.txt`, 2 entries |
| string literal | ast node | supported | `corpus/transform.txt`, 6 entries |
| `subquery` | ast node | supported | `corpus/subquery.txt`, 11 entries |
| unary expression | ast node | supported | no difftest corpus entry; proven by `ravel-promql`'s `unary_minus_negates_value_and_drops_metric_name` |
| vector selector | ast node | supported | `corpus/selectors.txt`, 31 entries |
| @ <timestamp> | modifier | supported | `corpus/selectors.txt`, 2 entries |
| @ end() | modifier | supported | `corpus/selectors.txt`, 1 entry |
| @ start() | modifier | supported | `corpus/selectors.txt`, 1 entry |
| `bool` | modifier | supported | `corpus/binop.txt`, 10 entries |
| `by` | modifier | supported | `corpus/aggregate.txt`, 16 entries |
| `group_left` | modifier | supported | `corpus/binop.txt`, 2 entries |
| `group_right` | modifier | supported | `corpus/binop.txt`, 1 entry |
| `ignoring` | modifier | supported | `corpus/binop.txt`, 1 entry |
| instant matrix selector over native histograms | modifier | intentionally rejected | `Unsupported: instant query returning a range vector of native histograms (422 execution)`; rejection verified; a bare matrix selector is a valid instant query whose top-level result is a range vector; Ravel's instant `Value::Matrix` is float-only (the histogram-aware channel is the range endpoint's `RangeValue`, ADR-0108 decision 8), so a selector matching native-histogram data refuses in `eval_expr`'s `MatrixSelector` arm (issue #643) rather than silently dropping the histograms at HTTP 200; distinct from the subquery-over-histograms refusal, which triggers inside `eval_subquery_matrix` |
| label matcher != | modifier | supported | `corpus/selectors.txt`, 1 entry |
| label matcher !~ | modifier | supported | `corpus/selectors.txt`, 1 entry |
| label matcher = | modifier | supported | `corpus/selectors.txt`, 8 entries |
| label matcher =~ | modifier | supported | `corpus/selectors.txt`, 1 entry |
| label matcher or-group | modifier | intentionally rejected | `Unsupported: label matcher or-group (422 execution)`; rejection verified; `{a="1" or b="2"}` is a Prometheus experimental matcher form; ravel-promql's `matchers::has_or_group` refuses it before any matching runs rather than silently dropping a branch |
| negative offset | modifier | supported | `corpus/selectors.txt`, 1 entry |
| `offset` | modifier | supported | `corpus/selectors.txt`, 4 entries |
| `on` | modifier | supported | `corpus/binop.txt`, 7 entries |
| subquery over native histograms | modifier | intentionally rejected | `Unsupported: subquery over native histograms (422 execution)`; rejection verified; the subquery grid reducer keeps only each step's float value, so a histogram element would be silently dropped; the trigger is matched histogram data, not the syntactic shape |
| vector matching fill values | modifier | intentionally rejected | `Unsupported: vector matching fill-in values (422 execution)`; rejection verified; `fill`/`fill_left`/`fill_right` are a promql-parser dialect extension with no Prometheus counterpart; ravel-promql's `binop` refuses the modifier rather than evaluating it as plain matching |
| `without` | modifier | supported | `corpus/aggregate.txt`, 1 entry |
| `!=` | binary operator | supported | `corpus/binop.txt`, 4 entries |
| `%` | binary operator | supported | `corpus/binop.txt`, 2 entries |
| `*` | binary operator | supported | `corpus/binop.txt`, 9 entries |
| `+` | binary operator | supported | `corpus/binop.txt`, 7 entries |
| `-` | binary operator | supported | `corpus/binop.txt`, 4 entries |
| `/` | binary operator | supported | `corpus/binop.txt`, 5 entries |
| `<` | binary operator | supported | no difftest corpus entry; proven by `ravel-promql`'s `scalar_vector_filter_and_bool_both_directions` |
| `<=` | binary operator | supported | `corpus/binop.txt`, 2 entries |
| `==` | binary operator | supported | `corpus/binop.txt`, 5 entries |
| `>` | binary operator | supported | `corpus/binop.txt`, 6 entries |
| `>=` | binary operator | supported | `corpus/binop.txt`, 1 entry |
| `^` | binary operator | supported | `corpus/binop.txt`, 3 entries |
| `and` | binary operator | supported | `corpus/binop.txt`, 1 entry |
| `atan2` | binary operator | supported | `corpus/binop.txt`, 3 entries |
| `or` | binary operator | supported | `corpus/binop.txt`, 1 entry |
| `unless` | binary operator | supported | `corpus/binop.txt`, 1 entry |
| `avg` | aggregation operator | supported | `corpus/aggregate.txt`, 1 entry |
| `bottomk` | aggregation operator | supported | `corpus/aggregate.txt`, 1 entry |
| `count` | aggregation operator | supported | `corpus/aggregate.txt`, 1 entry |
| `count_values` | aggregation operator | supported | `corpus/aggregate.txt`, 1 entry |
| `group` | aggregation operator | supported | `corpus/aggregate.txt`, 1 entry |
| `max` | aggregation operator | supported | `corpus/aggregate.txt`, 2 entries |
| `min` | aggregation operator | supported | `corpus/aggregate.txt`, 1 entry |
| `quantile` | aggregation operator | supported | `corpus/aggregate.txt`, 2 entries |
| `stddev` | aggregation operator | supported | `corpus/aggregate.txt`, 1 entry |
| `stdvar` | aggregation operator | supported | `corpus/aggregate.txt`, 1 entry |
| `sum` | aggregation operator | supported | `corpus/aggregate.txt`, 12 entries |
| `topk` | aggregation operator | supported | `corpus/aggregate.txt`, 2 entries |
| `abs` | function | supported | `corpus/transform.txt`, 1 entry |
| `absent` | function | supported | `corpus/transform.txt`, 3 entries |
| `absent_over_time` | function | supported | `corpus/over_time.txt`, 3 entries |
| `acos` | function | supported | `corpus/transform.txt`, 1 entry |
| `acosh` | function | supported | `corpus/transform.txt`, 1 entry |
| `asin` | function | supported | `corpus/transform.txt`, 1 entry |
| `asinh` | function | supported | `corpus/transform.txt`, 1 entry |
| `atan` | function | supported | `corpus/transform.txt`, 1 entry |
| `atanh` | function | supported | `corpus/transform.txt`, 1 entry |
| `avg_over_time` | function | supported | `corpus/over_time.txt`, 2 entries |
| `ceil` | function | supported | `corpus/transform.txt`, 1 entry |
| `changes` | function | supported | `corpus/rate.txt`, 2 entries |
| `clamp` | function | supported | `corpus/transform.txt`, 6 entries |
| `clamp_max` | function | supported | `corpus/transform.txt`, 2 entries |
| `clamp_min` | function | supported | `corpus/transform.txt`, 2 entries |
| `cos` | function | supported | `corpus/transform.txt`, 1 entry |
| `cosh` | function | supported | `corpus/transform.txt`, 1 entry |
| `count_over_time` | function | supported | `corpus/over_time.txt`, 1 entry |
| `day_of_month` | function | supported | `corpus/transform.txt`, 1 entry |
| `day_of_week` | function | supported | `corpus/transform.txt`, 1 entry |
| `day_of_year` | function | supported | `corpus/transform.txt`, 1 entry |
| `days_in_month` | function | supported | `corpus/transform.txt`, 2 entries |
| `deg` | function | supported | `corpus/transform.txt`, 1 entry |
| `delta` | function | supported | `corpus/rate.txt`, 2 entries |
| `deriv` | function | supported | `corpus/rate.txt`, 1 entry |
| `exp` | function | supported | `corpus/transform.txt`, 1 entry |
| `floor` | function | supported | `corpus/transform.txt`, 1 entry |
| `histogram_avg` | function | supported | `corpus/histogram_native.txt`, 1 entry |
| `histogram_count` | function | supported | `corpus/histogram_native.txt`, 5 entries |
| `histogram_fraction` | function | supported | `corpus/histogram_classic.txt`, 3 entries |
| `histogram_quantile` | function | supported | `corpus/histogram_classic.txt`, 8 entries |
| `histogram_stddev` | function | intentionally rejected | `Unsupported: function call (422 execution)`; rejection verified; not in ravel-promql's function registry; native-histogram dispersion is not implemented |
| `histogram_stdvar` | function | intentionally rejected | `Unsupported: function call (422 execution)`; rejection verified; not in ravel-promql's function registry; native-histogram dispersion is not implemented |
| `histogram_sum` | function | supported | `corpus/histogram_native.txt`, 3 entries |
| `hour` | function | supported | `corpus/transform.txt`, 2 entries |
| `idelta` | function | supported | `corpus/rate.txt`, 1 entry |
| `increase` | function | supported | `corpus/rate.txt`, 4 entries |
| `irate` | function | supported | `corpus/rate.txt`, 1 entry |
| `label_join` | function | supported | `corpus/transform.txt`, 2 entries |
| `label_replace` | function | supported | `corpus/transform.txt`, 4 entries |
| `last_over_time` | function | supported | `corpus/over_time.txt`, 1 entry |
| `ln` | function | supported | `corpus/transform.txt`, 1 entry |
| `log10` | function | supported | `corpus/transform.txt`, 1 entry |
| `log2` | function | supported | `corpus/transform.txt`, 1 entry |
| `max_over_time` | function | supported | `corpus/over_time.txt`, 1 entry |
| `min_over_time` | function | supported | `corpus/over_time.txt`, 2 entries |
| `minute` | function | supported | `corpus/transform.txt`, 1 entry |
| `month` | function | supported | `corpus/transform.txt`, 1 entry |
| `pi` | function | supported | `corpus/transform.txt`, 1 entry |
| `predict_linear` | function | supported | `corpus/rate.txt`, 2 entries |
| `present_over_time` | function | supported | `corpus/over_time.txt`, 1 entry |
| `quantile_over_time` | function | supported | `corpus/over_time.txt`, 3 entries |
| `rad` | function | supported | `corpus/transform.txt`, 1 entry |
| `rate` | function | supported | `corpus/rate.txt`, 8 entries |
| `resets` | function | supported | `corpus/rate.txt`, 1 entry |
| `round` | function | supported | `corpus/transform.txt`, 2 entries |
| `scalar` | function | supported | `corpus/transform.txt`, 2 entries |
| `sgn` | function | supported | `corpus/transform.txt`, 1 entry |
| `sin` | function | supported | `corpus/transform.txt`, 1 entry |
| `sinh` | function | supported | `corpus/transform.txt`, 1 entry |
| `sort` | function | supported | `corpus/transform.txt`, 1 entry |
| `sort_desc` | function | supported | `corpus/transform.txt`, 1 entry |
| `sqrt` | function | supported | `corpus/transform.txt`, 1 entry |
| `stddev_over_time` | function | supported | `corpus/over_time.txt`, 1 entry |
| `stdvar_over_time` | function | supported | `corpus/over_time.txt`, 1 entry |
| `sum_over_time` | function | supported | `corpus/over_time.txt`, 2 entries |
| `tan` | function | supported | `corpus/transform.txt`, 1 entry |
| `tanh` | function | supported | `corpus/transform.txt`, 1 entry |
| `time` | function | supported | `corpus/transform.txt`, 1 entry |
| `timestamp` | function | supported | `corpus/transform.txt`, 2 entries |
| `vector` | function | supported | `corpus/transform.txt`, 6 entries |
| `year` | function | supported | `corpus/transform.txt`, 1 entry |
| float-precision residue (ULP tolerance) | accepted divergence | accepted divergence | ADR-0025, 9 corpus entries; arithmetic and transcendental residue between two independent implementations of the same formula; each entry carries a written justification for its tolerance in the corpus file |
| subquery per-node point cap | accepted divergence | accepted divergence | ADR-0030, 2 corpus entries; Ravel's per-subquery-node 11,000-point budget has no Prometheus counterpart, so Ravel rejects by design where Prometheus accepts; the comparator asserts exactly that shape |
<!-- END GENERATED PROMQL CONFORMANCE TABLE -->

## Exact acceleration matrix

This matrix documents what the evaluator does today, for each range-vector
function: whether its value over a window can be rebuilt bit for bit from
per-hour sufficient statistics. `Catalog::build_rollups` can store such
statistics as rollup objects (ADR-0118), but no server path, schedule or command
of this build calls it and no query reads one. Requests with
`min_commit_token` read raw whatever the matrix says (ADR-3694 decision 8).

The test is `crates/ravel-promql/tests/exact_hour_statistics.rs`. It splits
each window `(eval - range, eval]` into hour segments `(kH, (k+1)H]`, which
are left-open like the matrix window itself. For the EXACT and EXACT UNDER
CONDITION rows it computes each segment's statistic and their combination
through the library, module `hour_stats` of `ravel-promql`
(`crates/ravel-promql/src/hour_stats/`): `hour_row` summarises one series'
samples of one hour, and `combine_float` and `combine_histogram` rebuild the
window's value. It compares the result with `Evaluator::instant` over the same
window by bit pattern (`f64::to_bits`, and for a histogram result every field,
floats by bit pattern). The test itself computes the RAW ONLY rows' statistics,
which the library does not hold, and the wrong combinations below. The module
carries the verdicts as code too: `float_rows_match_the_matrix_table` and
`histogram_forms_match_the_matrix_table` compare its lists with the two tables
of this section, and `every_function_has_a_rollup_verdict` fails when a
registered function has no float verdict. No query path answers from an hour row
yet.

The combinations have their own ports of the evaluator's folds, extrapolation
and `irate`/`idelta` step, but share its conversion of nanoseconds to seconds.
The native-histogram statistics and combinations call the library's
`FloatHistogram::detect_reset`, `equals`, `copy_to_scale`, `add_assign`,
`sub_assign`, `mul` and `div`, `histogram::histogram_quantile`, and the RAW ONLY
rows `histogram::sum_histograms`. A defect in any shared function would affect
both sides equally.

`hour_row` and the combination of raw samples drop staleness markers by the
`STALE_NAN_BITS` bit pattern, as the matrix selection does (in
`Evaluator::eval_matrix_selector` for instant queries and in
`Evaluator::eval_range_matrix_reduction` for range queries). ADR-0103's
amendment requires the marker to be dropped after `merge_soa_runs` picks the
winner at a timestamp. `staleness_marker_dropped_after_cross_source_dedup`
checks that hour statistics taken in that order equal the evaluator, on two
fixtures (`tests/fixtures/stale_dedup.rs`) in which sources A and B, B written
later, both hold samples at some timestamps. The test merges them with its own
port of the ADR-0010 order, so B wins each shared timestamp whatever the value
bits, and gives the merged series, its markers included, both to
`Evaluator::instant` and, as hour segments, to the library. Every EXACT and
EXACT UNDER CONDITION float row then agrees with the evaluator on every window.
`merge_soa_runs` is in `ravel-query`, the per-series merge it calls is
`ravel_segment::merge::merge_series_runs`, and neither is called here. The
matrix selection keeps every sample at a shared timestamp (ADR-1103), so the
evaluator is given the merged series. Five of the eight windows are not aligned to hours:
`(34m,167m]`, `(25m,50m]`, `(35m,95m]`, `(85m,95m]` and `(70m,130m]`. Their
partial edge hours go to the combination as raw samples, so an accelerated read
of such a window still reads its edge hours raw. The test also summarises them
with the same statistic, with the same result.

**A raw hour with two or more resets.** The condition of `increase`, `rate` and
the native-histogram rate rows is about hours read from a row, because a row
holds only the sum of its reset corrections. The combination refuses a row with
two or more in-hour resets (`CombineRefusal::ConditionFailed`). An hour read raw
gives its corrections to the combination one at a time in time order, the order
in which the evaluator adds them, and may hold any number of resets. So a window
with such an hour stays exact when that hour alone is read raw and its
neighbours come from rows. `raw_hour_with_two_resets_beside_rollup_hours` pins
this on `two_resets_beside_rollups` over `(0m,180m]`, with the middle hour raw:
`increase` gives `0x40362227983c131d` and `rate` `0x3f60c9e21c3e4152`, as the
evaluator does, where the middle hour's summed corrections give
`0x40362227983c131e` and `0x3f60c9e21c3e4153`. The same test checks the three
histogram forms for both schema kinds, and
`hours_from_rows_and_raw_samples_equal_the_evaluator` checks every EXACT and
EXACT UNDER CONDITION row over random samples, windows and splits between rows
and raw hours.

The float fixtures are:

- `nan_payloads`: two NaN payloads, and one hour holding only NaN.
- `signed_zero`: `0.0` and `-0.0` on both sides of every hour boundary.
- `staleness`: markers between a reset pair and between two equal values,
  plus a window, `(85m,95m]`, that holds a marker and nothing else.
- `resets`: a reset inside an hour, one across the 60m boundary, and one on
  the 120m boundary.
- `rounding`: values whose sum depends on how it is associated.
- `two_resets_one_hour`: two counter resets inside `(0m,60m]`.
- `reset_at_window_start`: a reset across the 60m boundary as the first pair
  of `(0m,180m]`, and a second reset inside `(60m,120m]`.
- `two_resets_beside_rollups`: one reset inside `(0m,60m]`, two inside
  `(60m,120m]` and one across the 120m boundary. Only the test of the raw hour
  above uses it.
- `stale_dedup_marker_wins`: B's marker wins 50m over A's `-2.5`, whose bit
  pattern is above the marker's, and 100m over A's `7.0`.
- `stale_dedup_marker_loses`: A's marker loses 50m to B's `5.0`, whose bit
  pattern is below the marker's, 100m to B's `-0.0` and 140m to B's NaN
  payload `0x7ff800000000beef`.

The native-histogram fixtures are of two kinds. The exponential-schema
fixtures are:

- `hist_schema_change`: a scale decrease inside an hour, a scale increase
  across the 60m boundary (a reset), a bucket reset inside `(60m,120m]`, and
  NaN sums with two payloads.
- `hist_two_resets_one_hour` and `hist_two_resets_one_hour_offset`: two
  bucket resets inside `(0m,60m]`.
- `hist_staleness`: a reset inside `(0m,60m]`, one across the 60m boundary
  and one inside `(60m,120m]`, with float staleness markers on the same
  series at 40m and 90m, so that `(85m,95m]` holds a marker and nothing else.

The custom-bucket fixtures (schema -53, explicit `custom_values`) are:

- `hist_custom_buckets`: `hist_staleness`'s layout and markers with bounds
  `[0.5, 1, 2]`. Its constant first bucket makes the 0.9 quantile depend on
  how many reset corrections were added.
- `hist_custom_two_resets_one_hour`: `hist_two_resets_one_hour` with bounds
  `[0.5, 1, 2]`.
- `hist_custom_beside_exponential`: a custom-bucket histogram at 50m between
  exponential ones.
- `hist_custom_bounds_change`: the bounds change from `[0.5, 1, 2]` to
  `[0.5, 1, 4]` between 70m and 90m.

A native-histogram series carries no histogram staleness marker. A marker
arrives as a float `STALE_NAN` sample on the same label set, and
`Evaluator::eval_histogram_matrix_selector` reads only the histogram samples
of the window, so the marker never reaches a histogram row. The two marked
fixtures feed both markers to the evaluator. `hour_row` is handed the
markers of each hour it summarises and drops them, so no marker is in a row
a combination reads.

`histogram_rate` (`histogram.rs`) returns no value for a window that mixes
custom-bucket and exponential schemas or holds custom bounds that differ by
bit pattern. Each hour therefore also carries its schema family
(exponential, or custom with one set of bounds), and a window whose hour
families differ gives no value on both sides. The `irate` and `idelta`
combinations port `instant_value_hist` (`functions/rate.rs`), schema checks
included. Both are pinned on every fixture, and
`histogram_rows_exact_where_the_window_mixes_schemas_or_bounds` asserts the
mixed windows of `hist_custom_beside_exponential` and
`hist_custom_bounds_change` give no value while a single-family window of the
same series gives one.

Each verdict means one thing:

- EXACT: the combined value is bitwise equal to the evaluator's on every
  fixture and window. A fixture where the evaluator returns no value in any
  window fails the test, so a row cannot pass on absent values alone
  (`absent_over_time` excepted, whose count of compared windows is pinned).
- EXACT UNDER CONDITION: the values are equal wherever the condition holds.
  The condition column names a fixture where it fails, with both bit
  patterns.
- RAW ONLY: combining the named statistic gives a different value, and the
  test asserts both bit patterns (for the native-histogram rows, the
  fixtures and windows where any field differs). The verdict is about that
  statistic. It does not prove that no per-hour statistic exists.
- NO VALUE: the evaluator returns no element for a native-histogram window,
  and the test asserts that on every fixture and window.

| Function | Verdict | Sufficient statistic | Condition | Test |
|---|---|---|---|---|
| `count_over_time` | EXACT | hour sample count, summed as an integer | none | `count_over_time_exact_from_hour_counts` |
| `min_over_time` | EXACT | the hour's own `min_over_time` fold (`min_over_time` in `functions/over_time.rs`), folded again over the hours in time order | none | `min_over_time_exact_from_hour_fold` |
| `max_over_time` | EXACT | the hour's own `max_over_time` fold, folded again over the hours in time order | none | `max_over_time_exact_from_hour_fold` |
| `last_over_time` | EXACT | the hour's last sample | none | `last_over_time_exact_from_hour_last_sample` |
| `present_over_time` | EXACT | whether the hour holds a sample | none | `present_over_time_exact_from_hour_presence` |
| `absent_over_time` | EXACT | whether the hour holds a sample | none | `absent_over_time_exact_from_hour_presence` |
| `resets` | EXACT | in-hour count of adjacent pairs with `b < a`, plus the hour's first and last value so that each boundary pair is counted | none | `resets_exact_from_hour_pairs_and_edges` |
| `changes` | EXACT | in-hour count of adjacent pairs with `b != a` (IEEE `!=`, with two NaNs counting as equal, `changes` in `functions/rate.rs`), plus the hour's first and last value | none | `changes_exact_from_hour_pairs_and_edges` |
| `irate` | EXACT | the hour's last two samples, timestamps included | none | `irate_exact_from_hour_last_two_samples` |
| `idelta` | EXACT | the hour's last two samples, timestamps included | none | `idelta_exact_from_hour_last_two_samples` |
| `delta` | EXACT | first and last sample with timestamps, and the sample count; the combination ports `extrapolated_rate` (`functions/rate.rs`) | none | `delta_exact_from_hour_endpoints` |
| `increase` | EXACT UNDER CONDITION | first and last sample with timestamps, the sample count, and the earlier value of each in-hour reset pair summed in time order; boundary resets and hour sums are added in time order, then extrapolated as `extrapolated_rate` does | at most one counter reset inside each hour segment (a reset across an hour boundary counts toward neither hour); fails on `two_resets_one_hour` over `(0m,120m]`, evaluator `0x402401dca01dca00`, combined `0x402401dca01dca01` | `increase_exact_with_one_reset_per_hour`, `increase_condition_fails_on_two_resets_in_one_hour` |
| `rate` | EXACT UNDER CONDITION | as `increase` | as `increase`; fails on `two_resets_one_hour` over `(0m,120m]`, evaluator `0x3f56c38a61fb357b`, combined `0x3f56c38a61fb357c` | `rate_exact_with_one_reset_per_hour`, `rate_condition_fails_on_two_resets_in_one_hour` |
| `sum_over_time` | RAW ONLY | per-hour compensated sum (`kahan_sum_inc`), combined by the same compensated sum over the hours | differs on `rounding` over `(0m,180m]`, evaluator `0x405c5147ae147ae2`, combined `0x405c5147ae147ae1` | `sum_over_time_raw_only_compensated_hour_sums_differ` |
| `avg_over_time` | RAW ONLY | per-hour incremental mean times the hour count, compensated sum over the hours, divided by the total count | differs on `rounding` over `(0m,180m]`, evaluator `0x4022e0da740da742`, combined `0x4022e0da740da741` | `avg_over_time_raw_only_weighted_hour_means_differ` |
| `stdvar_over_time` | RAW ONLY | per-hour compensated Welford `(count, mean, M2)`, merged by Chan's pairwise formula | differs on `rounding` over `(0m,180m]`, evaluator `0x4087624c8ae66094`, combined `0x4087624c8ae66095` | `stdvar_over_time_raw_only_merged_hour_moments_differ` |
| `stddev_over_time` | RAW ONLY | as `stdvar_over_time`, then the square root | differs on `rounding` over `(0m,180m]`, evaluator `0x403b5ad6eadfdf79`, combined `0x403b5ad6eadfdf7a` | `stddev_over_time_raw_only_merged_hour_moments_differ` |
| `quantile_over_time` | RAW ONLY | per-hour quantile, combined by the same quantile over the hour results; only the window's full multiset of values reproduces the evaluator, and that is the raw data | differs on `rounding` over `(0m,180m]` at 0.5, evaluator `0x3fd3333333333333` (0.3), combined `0x3fe0000000000000` (0.5) | `quantile_over_time_raw_only_median_of_hour_medians_differs` |
| `predict_linear` | RAW ONLY | per-hour regression sums `(n, Σx, Σy, Σxy, Σx²)`, `x` in seconds from the evaluation timestamp, added over the hours | differs on `rounding` over `(0m,180m]` at 600 s, evaluator `0x401303a9f975b340`, combined `0x401303a9f975b348` | `predict_linear_raw_only_summed_hour_moments_differ` |
| `deriv` | RAW ONLY | as `predict_linear`, with `x` measured from the window's first sample | differs on `rounding` over `(0m,180m]`, evaluator `0xbf4baa157caa451d`, combined `0xbf4baa157caa4526` | `deriv_raw_only_summed_hour_moments_differ` |

The native-histogram rows, one per function and kind. Every hour statistic
below also includes the hour's schema family. `rate`, `increase` and `delta`
over native histograms go through `histogram_extrapolated_rate`
(`functions/rate.rs`, `delta_hist` for `delta`) and `histogram::histogram_rate`;
the other accepted functions go through `histogram_over_time`
(`functions/over_time.rs`), except `absent_over_time`, which tests both the
float and the histogram samples of the window.

| Function | Kind | Verdict | Sufficient statistic | Condition | Test |
|---|---|---|---|---|---|
| `histogram_count(increase(h[w]))` | exponential | EXACT UNDER CONDITION | first and last histogram with timestamps, the sample count, the hour's minimum scale, and the earlier histogram of each in-hour reset pair (`FloatHistogram::detect_reset`) summed in time order; the combination ports `histogram_rate` and its extrapolation with the library's `copy_to_scale`, `sub_assign`, `add_assign` and `mul` | at most one histogram reset inside each hour segment; fails on `hist_two_resets_one_hour` over `(0m,120m]`, evaluator `0x403401dca01dca00`, combined `0x403401dca01dca01` | `histogram_count_exact_with_one_reset_per_hour`, `histogram_rows_condition_fails_on_two_resets_in_one_hour` |
| `histogram_count(increase(h[w]))` | custom | EXACT UNDER CONDITION | as exponential | as exponential; fails on `hist_custom_two_resets_one_hour` over `(0m,120m]`, evaluator `0x403401dca01dca00`, combined `0x403401dca01dca01` | `histogram_count_custom_buckets_exact_with_one_reset_per_hour`, `custom_histogram_rows_condition_fails_on_two_resets_in_one_hour` |
| `histogram_sum(rate(h[w]))` | exponential | EXACT UNDER CONDITION | as `histogram_count` | as `histogram_count`; fails on both exponential two-reset fixtures over `(0m,120m]`, evaluator `0x3f56c38a61fb357b`, combined `0x3f56c38a61fb357c` | `histogram_sum_exact_with_one_reset_per_hour`, `histogram_rows_condition_fails_on_two_resets_in_one_hour` |
| `histogram_sum(rate(h[w]))` | custom | EXACT UNDER CONDITION | as `histogram_count` | as `histogram_count`; fails on `hist_custom_two_resets_one_hour` over `(0m,120m]`, evaluator `0x3f56c38a61fb357b`, combined `0x3f56c38a61fb357c` | `histogram_sum_custom_buckets_exact_with_one_reset_per_hour`, `custom_histogram_rows_condition_fails_on_two_resets_in_one_hour` |
| `histogram_quantile(0.9, rate(h[w]))` | exponential | EXACT UNDER CONDITION | as `histogram_count`, then `histogram::histogram_quantile` | as `histogram_count`; fails on `hist_two_resets_one_hour_offset` over `(0m,120m]`, evaluator `0x400feaf9372573ad`, combined `0x400feaf9372573ab` | `histogram_quantile_exact_with_one_reset_per_hour`, `histogram_rows_condition_fails_on_two_resets_in_one_hour` |
| `histogram_quantile(0.9, rate(h[w]))` | custom | EXACT UNDER CONDITION | as exponential | as `histogram_count`; on `hist_custom_two_resets_one_hour` over `(0m,120m]` the quantile agrees (`0x3fe0000000000000`) while `histogram_count` and `histogram_sum` of the same reduced histogram differ, so the row keeps the condition | `histogram_quantile_custom_buckets_exact_with_one_reset_per_hour`, `custom_histogram_rows_condition_fails_on_two_resets_in_one_hour` |
| `delta` | exponential | EXACT | first and last histogram with timestamps, the sample count and the hour's minimum scale; no reset correction | none | `delta_histogram_exact_from_hour_endpoints` |
| `delta` | custom | EXACT | as exponential | none | `delta_custom_histogram_exact_from_hour_endpoints` |
| `irate` | exponential | EXACT | the hour's last two histograms, timestamps included; the combination ports `instant_value_hist` | none | `irate_histogram_exact_from_hour_last_two_samples` |
| `irate` | custom | EXACT | as exponential | none | `irate_custom_histogram_exact_from_hour_last_two_samples` |
| `idelta` | exponential | EXACT | as `irate` | none | `idelta_histogram_exact_from_hour_last_two_samples` |
| `idelta` | custom | EXACT | as `irate` | none | `idelta_custom_histogram_exact_from_hour_last_two_samples` |
| `resets` | exponential | EXACT | in-hour count of adjacent pairs where `detect_reset` holds, plus the hour's first and last histogram so that each boundary pair is counted | none | `resets_histogram_exact_from_hour_pairs_and_edges` |
| `resets` | custom | EXACT | as exponential | none | `resets_custom_histogram_exact_from_hour_pairs_and_edges` |
| `changes` | exponential | EXACT | in-hour count of adjacent pairs that are not `FloatHistogram::equals`, plus the hour's first and last histogram | none | `changes_histogram_exact_from_hour_pairs_and_edges` |
| `changes` | custom | EXACT | as exponential | none | `changes_custom_histogram_exact_from_hour_pairs_and_edges` |
| `count_over_time` | exponential | EXACT | hour sample count, summed as an integer | none | `count_over_time_histogram_exact_from_hour_counts` |
| `count_over_time` | custom | EXACT | as exponential | none | `count_over_time_custom_histogram_exact_from_hour_counts` |
| `present_over_time` | exponential | EXACT | whether the hour holds a histogram | none | `present_over_time_histogram_exact_from_hour_presence` |
| `present_over_time` | custom | EXACT | as exponential | none | `present_over_time_custom_histogram_exact_from_hour_presence` |
| `absent_over_time` | exponential | EXACT | whether the hour holds a histogram | none | `absent_over_time_histogram_exact_from_hour_presence` |
| `absent_over_time` | custom | EXACT | as exponential | none | `absent_over_time_custom_histogram_exact_from_hour_presence` |
| `last_over_time` | exponential | EXACT | the hour's last histogram | none | `last_over_time_histogram_exact_from_hour_last_sample` |
| `last_over_time` | custom | EXACT | as exponential | none | `last_over_time_custom_histogram_exact_from_hour_last_sample` |
| `sum_over_time` | exponential | RAW ONLY | per-hour `sum_histograms`, combined by `sum_histograms` over the hour sums | differs on `hist_two_resets_one_hour` and `hist_two_resets_one_hour_offset` over `(34m,167m]`, and on `hist_staleness` over `(0m,180m]`, `(0m,120m]` and `(34m,167m]` | `sum_over_time_histogram_raw_only_hour_sums_differ` |
| `sum_over_time` | custom | RAW ONLY | as exponential | differs on `hist_custom_buckets` over `(0m,180m]`, `(0m,120m]` and `(34m,167m]`, and on `hist_custom_two_resets_one_hour` over `(34m,167m]` | `sum_over_time_custom_histogram_raw_only_hour_sums_differ` |
| `avg_over_time` | exponential | RAW ONLY | as `sum_over_time`, divided by the total count | differs on the same fixtures and windows as `sum_over_time` | `avg_over_time_histogram_raw_only_hour_sums_differ` |
| `avg_over_time` | custom | RAW ONLY | as exponential | differs on the same fixtures and windows as `sum_over_time` | `avg_over_time_custom_histogram_raw_only_hour_sums_differ` |
| `min_over_time`, `max_over_time`, `stddev_over_time`, `stdvar_over_time`, `quantile_over_time`, `predict_linear`, `deriv` | both | NO VALUE | none: `histogram_over_time` drops the series (`HistOverTime::Drop`) | none | `float_only_range_functions_drop_histogram_windows` |

Every EXACT row is also run against wrong combinations, and the tests assert
that each one disagrees with the evaluator on a named fixture and window:

- (b), keeping the staleness marker as a sample (the `Stale::Keep` branch of
  `float_segments`, which hands the library an ordinary NaN in its place): every
  EXACT scalar row has a test named
  `<function>_rejects_counted_staleness_marker`, and `rate`/`increase` share
  `rate_rejects_counted_staleness_marker`.
- On the two-source fixtures, four wrong orders: the markers dropped before
  the merge, the markers kept after it, the merge decided by value bits alone,
  and a timestamp dropped whenever either source holds a marker
  (`stale_dedup_rejects_*`). Each disagrees with the evaluator on a named
  fixture and window.
- (a), reassociating a floating-point sum across hours, in two forms. The
  telescoped hour sum adds each hour's own delta and the gap from the
  previous hour (`delta_rejects_telescoped_hour_sum`,
  `rate_rejects_telescoped_hour_sum`, `increase_rejects_telescoped_hour_sum`).
  Corrections summed once adds every reset correction, boundary and in-hour,
  into one total first, then adds that total once to last minus first
  (`increase_rejects_corrections_summed_once`,
  `rate_rejects_corrections_summed_once`). On `reset_at_window_start` over
  `(0m,180m]` the increase before extrapolation is `0x4030cccccccccccc` in
  time order and `0x4030cccccccccccd` summed once, and after it the evaluator
  gives `0x4033999999999999` and the mutant `0x403399999999999a`. `delta` adds no reset correction, so for
  `delta` the second form is the documented combination
  (`delta_corrections_summed_once_is_the_documented_combination`).
  For `count_over_time`, summing the hour counts as `f64` agrees on every
  fixture, because the counts are small integers
  (`count_over_time_reassociated_f64_sum_is_harmless`). The other EXACT rows
  combine no floating-point sum. They are tested against the nearest wrong
  combination instead: `min_over_time` and `max_over_time` under
  `f64::total_cmp`, the ordering ADR-0103's amendment excluded
  (`*_rejects_total_order_combination`); `resets` and `changes` without the
  pair across each hour boundary (`*_rejects_dropped_boundary_pair`); and
  `irate` and `idelta` read from the final hour only
  (`*_rejects_final_hour_only`). `last_over_time`, `present_over_time` and
  `absent_over_time` have no (a) test.

For the native-histogram rows the two wrong combinations were run once when
the rows were added and are not kept as tests. Mutant (b) merged each float
marker into the hour segments as an empty histogram of the series' schema
with a `STALE_NAN` sum. Every one of the 24 EXACT and EXACT UNDER CONDITION
native-histogram tests failed, on `hist_staleness` and `hist_custom_buckets`
alike: `histogram_count`, `histogram_sum`, `histogram_quantile`, `irate` and
`idelta` over `(25m,50m]`; `delta` over `(34m,167m]`; `resets`, `changes`
and `count_over_time` over `(0m,180m]`; `last_over_time` over `(35m,95m]`;
`present_over_time` and `absent_over_time` over `(85m,95m]`. Of the
histogram rows with a floating-point sum, the telescoped `delta` (hour
deltas plus boundary gaps, no correction) disagreed on
`hist_schema_change`, `hist_staleness` and `hist_custom_buckets`, among them
`(0m,180m]` on each. The three `rate`/`increase` rows are run against both
forms of (a) in a kept test
(`histogram_rows_reassociations_disagree_on_pinned_windows`), which pins
every disagreeing fixture, window, row and form. The telescoped form
disagrees with every row on at least one fixture of each kind: through the
NaN sum of the 120m histogram on `hist_schema_change`, which the evaluator
never reads (`histogram_sum_rejects_telescoped_hour_sum`, over
`(34m,167m]`, evaluator `0x3f7624fe38ca86e2`, telescoped
`0x7ff8000000000001`), and through rounding on `hist_staleness` and
`hist_custom_buckets`. Corrections summed once disagrees on
`hist_custom_buckets` only. `count_over_time` sums integer counts, and the
remaining EXACT histogram rows combine no floating-point sum.

The following range-vector functions and argument forms have no row:

- A subquery as the range argument (`f(expr[w:s])`). Its samples are
  computed for each query and are not stored, so there are no stored hour
  segments to summarise. The matrix covers matrix selectors only.
- `histogram_count`, `histogram_sum` and `histogram_quantile` over anything
  other than `increase` or `rate` of a native-histogram selector. All three
  take an instant vector, not a range vector: `histogram_count` and
  `histogram_sum` are `FunctionKind::VectorMap`
  (`functions/histogram_native.rs`), and `histogram_quantile`
  is `FunctionKind::HistogramQuantile` (`functions/histogram_classic.rs`).

The remaining public functions take no range-vector argument, so they are
outside the class: `histogram_avg`, `histogram_fraction`, classic
`histogram_quantile` over `le` buckets, `label_replace`, `label_join`,
`absent`, `vector`, `scalar`, `time`, `timestamp`, the date functions
(`minute`, `hour`, `day_of_week`, `day_of_month`, `day_of_year`,
`days_in_month`, `month`, `year`), the math functions, `round`, `clamp`,
`clamp_min`, `clamp_max`, `sort` and `sort_desc`.

## SQL statement complexity gate

`ravel_sql::validate` is the single gate every SQL surface reaches: the
`POST /api/v1/sql` handler, Flight SQL's `get_flight_info_statement` and
`do_get_statement`, and the page plan. Its first step, before the text is
parsed at all, is a structural-complexity check over the raw statement
(`ravel_sql::complexity_guard`). A statement over the bound is rejected with
HTTP 400 (`InvalidArgument` on the Flight surface), and the message carries
the measured count and the maximum and nothing else of the caller's input.

The check exists because a flat operator chain (`SELECT 1+1+1+...`) parses at
a nesting depth of one while building a tree one level deep per operator: the
parser consumes same-precedence infix operators in a loop, so its own
recursion limit never sees them. Every later walk over that tree -- the
read-only and excluded-function visitors here, the page-plan rewrites,
DataFusion's SQL-to-`LogicalPlan` conversion, and the tree's `Drop` -- then
recurses once per level, and a stack overflow on a tokio worker's 2 MiB stack
aborts the process rather than raising a catchable panic, taking every other
tenant on the node with it.

What is bounded is not nesting depth but a sound invariant: a
recursive-descent parser cannot produce more tree levels than it has tokens
to consume. The count is of tokens outside literals and comments, so a long
`LIKE` pattern, an embedded JSON document, a long identifier, or a long
comment costs nothing beyond the one token itself, while every construct that
can deepen a tree is bounded, including ones nobody has tested. Counting
tokens rather than characters is what keeps the bound independent of quoting:
a bare identifier and a quoted one cost the same.

Three numbers, one decision:

- `ravel_sql::MAX_STATEMENT_COMPLEXITY` is 1,000 tokens. On a 2 MiB stack in
  a release build, DataFusion's SQL-to-`LogicalPlan` conversion survives
  1,807 units of a binary-operator chain and aborts at 1,907, about 950 tree
  levels. (The validation walk itself survives 50,007 and aborts at 60,007,
  so the planner, not the gate's own caller, is the binding consumer.) No
  construct costs fewer than two tokens per tree level, so an admitted
  statement cannot exceed 500 levels against those 950. (Two constructs sit
  below that floor and are excluded for the same reason: a prefix unary chain
  such as `SELECT NOT NOT ... TRUE` or `SELECT - - - ... 1` adds one level per
  token, and parenthesis nesting costs two, but all three descend through
  `parse_subexpr` and the pinned recursion limit below refuses them long
  before the token bound bites.) The bound is not
  lower because a lower one refuses real analytic SQL: the whole ClickBench
  corpus in `benchmarks/clickbench/hits.corpus.json` is pinned as accepted in
  `crates/ravel-sql/tests/statement_complexity.rs`.
- The parser recursion limit is pinned at 50 rather than inherited from
  `datafusion-sql`'s default. It is a second, independent bound: it catches
  nested constructs (parentheses, subqueries) that the complexity count would
  otherwise let through, and the complexity count catches the flat chains it
  cannot see.
- `POST /api/v1/sql` caps the request body at 64 KiB. A
  statement at the complexity bound fits in it many times over, with room for
  whitespace, string literals, and `min_commit_token` values.

One construct is priced on its own (ADR-3692, key set amendment): a flat
`IN` list whose every element is a literal, a bare `'...'` string, an
`X'...'` hex string or a number with an optional sign, costs one token for
the list plus one per 64 literals, rounded up, so a 1,000-key lookup costs
17 instead of about 2,000 and fits under the bound with room for the rest of
the statement. It is sound because the parser holds the list as one `Vec` of
leaves under one `InList` node: the list adds width, not depth. Anything else
between the parentheses (an identifier, an operator, a nested parenthesis, a
comment) declines the allowance and every token counts as before. A flat list
of more than 4,096 literals (`MAX_IN_LIST_LITERALS`) is refused with the same
typed error, whose message names the list cap. Every other token's cost and
the 1,000-token bound are unchanged. The body cap still applies: 1,000 hex
trace ids are about 37 KB of text.

The check is not a call each parse site is expected to remember. It is part of
the parse: `ravel_sql::complexity_guard::parse_guarded` runs the check and then
builds the parser with the pinned recursion limit, and it is the only parse of
caller text in the crate. `validate`, the audit redactor, and the page plan all
go through it. `scripts/guards/check-guarded-sql-parse.sh` refuses any other
mention of a
parser front end under `crates/ravel-sql/src/` and runs in `scripts/gates.sh`
and in CI. Test code that needs a raw parse carries a `guarded-parse-allow:`
marker with its reason.

## SQL over logs (the `logs` table, ADR-0033)

`POST /api/v1/sql` serves six signal tables from one endpoint, of which this
section covers two: `samples` (`Signal::Metrics`) and `logs` (`Signal::Logs`). There is
no separate logs endpoint and no protocol change. DataFusion does not choose
which signals to read: `SqlExecutor` decides which tables a query names by
parsing its `FROM` clause *before* planning (through the same parser the
read-only gate uses, never a raw-text scan), resolves one snapshot for each
signal it names, and registers exactly those tables in the per-query
`SessionContext`: `Signal::Logs` when the query references `logs`,
`Signal::Metrics` when it references `samples` or no table at all. A
`WITH <name> AS (...)` CTE that happens to be named `logs` or `samples` is a
query-local name, not a base-table reference, and does not change the target
(`WITH logs AS (SELECT value FROM samples) SELECT count(*) FROM logs` is a
metrics-only query). A query naming several of the six signal tables runs on
the HTTP endpoint and over Flight SQL; the next subsection gives its terms.

### Statements over several signal tables (ADR-2904)

`POST /api/v1/sql` and Flight SQL run a statement that names two or more of
`samples`, `logs`, `spans`, `alerts`, `audit` and `exemplars`, for example a
join of `samples` and `logs` on their timestamps:

```sql
SELECT samples.ts, samples.value, logs.body
FROM samples JOIN logs ON samples.ts = logs.ts
ORDER BY samples.ts
```

- **One snapshot per signal, no order between them.** The statement resolves
  one snapshot for each signal it names, all at the request's one clock
  reading and window and all before anything is planned. Each table's rows
  come from one immutable snapshot of its signal. There is no atomicity and
  no ordering across the snapshots: a statement may see a span whose log
  lines are not yet visible, or the reverse. On the HTTP endpoint a retry
  resolves every signal again; it never pairs one attempt's snapshot of one
  signal with another attempt's snapshot of a different one. Over Flight SQL
  a `DoGet` retry redeems the same ticket and replans against the snapshots
  it pinned, with no second resolve (next bullet).
- **Flight SQL pins one snapshot per signal (ADR-2904 decision 10).**
  `GetFlightInfo` resolves the snapshots as above and mints a version 10
  ticket carrying one segment group per signal table, in lane order, each
  with the segments and pending erasure its own resolve returned
  (`crates/ravel-sql/src/flight_ticket.rs`, `SignalGroup`). `DoGet` rebuilds
  every table's snapshot from its group and resolves nothing, so a commit to
  any of the signals between the two RPCs is not visible; a snapshot retry
  inside `DoGet` replans against the same groups. Before any store request,
  `DoGet` refuses a version 8 or 9 ticket whose statement names two or more
  signal tables with `SqlError::TicketPinsOneSignal`, and a version 10 ticket
  whose groups are not the statement's signal tables with
  `SqlError::PinnedSignalsMismatch`, both `INVALID_ARGUMENT`. A statement
  over one signal table keeps its version 8 or 9 ticket byte for byte. A
  statement over several signal tables always runs on one endpoint.
- **Joins run on the coordinator, in one memory pool.** A statement over
  several tables never fans out to query workers: the distributed samples
  scan stays a single-table path. The join runs in the coordinator's
  per-query session under the statement's one memory pool. The memory
  ceiling is best-effort for join operators (ADR-0013 amendment "memory
  ceilings are best-effort for joins"): they reach the pool
  through DataFusion's infallible grow path, which is not checked against the
  limit, so an over-budget join is not guaranteed to fail with the typed
  memory error.
- **Admission is per statement.** `max_segments` is checked against the sum of
  the segments admitted across every snapshot. Every signal table's local
  scan enforces the byte and store-request budgets at scan time, a caller's
  lowered ones included, against the statement total (ADR-2904 decision 6 and
  its scan budget amendment).
- **`min_commit_token` is qualified by table (ADR-2904 decision 3).** On the
  HTTP statement path and in Flight SQL's `x-ravel-min-commit-token`
  metadata a token is `<token>` or `<table>:<token>`, split once at the first
  colon (`ravel_sql::MinCommitToken::parse`). `admit_http_tokens` assigns
  each token to one signal lane from the statement text alone, before any
  catalog or object-store request, and every resolve attempt of the statement,
  the snapshot retry included, reuses that assignment: each lane's resolve
  waits for its own tokens and no other lane's. An unqualified token applies
  to a statement's one signal table; on a statement naming two or more it is
  `SqlError::CommitTokenNeedsQualifier`, naming the tables in lane order. A
  qualifier that is not exactly the lower-case name of a signal table the
  statement reads (a Parquet table's name included) is
  `SqlError::CommitTokenQualifierNotRead`, which quotes it cut to 64 bytes on
  a char boundary. Any token on a statement naming no signal table but some
  other table is `SqlError::CommitTokenOnParquetStatement`. All three are
  HTTP 400. An unsatisfiable token stays the fixed 503 that names no table.
  Flight SQL's `GetFlightInfo` admits its tokens with the same
  `admit_http_tokens`, so each refusal is the HTTP path's error and text,
  mapped by `status_from_sql`: the three 400s are `INVALID_ARGUMENT` and the
  unsatisfiable token is `UNAVAILABLE`. A metadata value that does not parse
  is `INVALID_ARGUMENT` quoting the value and the parse error. The ticket
  keeps the tokens as an untagged list (decision 10): their qualifiers did
  their work in `GetFlightInfo`'s resolve, and `DoGet` resolves nothing.
  `POST /api/v1/esql` takes no `min_commit_token`.
- **An alias or CTE name may not shadow a table name.** A statement
  that reads two or more tables, signal or Parquet, is
  `SqlError::ShadowedTableName` (HTTP 400, Flight `INVALID_ARGUMENT` at
  `GetFlightInfo`) when it declares a relation alias, derived-table alias or
  CTE name equal to one of its other tables' names or to any of the six
  signal table names (`SqlExecutor::statement_tables`, from the statement
  text, before any catalog or object-store request). The message names the
  declared name and the table. Names compare as the planner compares them:
  `AS LOGS` shadows `logs`, `AS "LOGS"` does not. `FROM logs AS logs` is
  admitted, since its qualifier still names the table it reads, and a
  one-table statement is not checked.
- **`LIKE` beside another table (ADR-2904 LIKE-scope amendment).** In a
  session that registers `logs` beside another table, a case-sensitive
  `LIKE` runs on the logs evaluator (`like_udf.rs`, `LikeScope::LogsColumnsOnly`)
  when its operands reference at least one column, every one qualified
  `logs`, and no outer reference; it then behaves exactly as in a logs-only
  statement, a custom `ESCAPE` and a non-string typed attribute column
  included.
  The shadowing refusal above is what makes the `logs` qualifier name the
  `logs` table. A scalar subquery operand's own columns are not tested, since
  its plan is rewritten separately. Any other `LIKE`, such as one on `l.body`
  under `FROM logs AS l`, is the engine's built-in operator, which refuses
  an escape other than the backslash and a non-string operand.
- **Parquet tables beside signal tables (ADR-2904 decision 11).** A statement may name Parquet tables of the caller's tenant
  beside one or more signal tables, over HTTP and Flight SQL. Its Parquet
  tables resolve first, exactly as a Parquet-only statement's do (each
  name's newest live manifest, then the tenant's grants), and its signal
  lanes then resolve as above, so every lane's resolve-time budget check
  sees the Parquet reads
  (`a_lanes_resolve_budget_check_counts_the_parquet_resolve_reads`). The
  estimate is the sum of the Parquet estimate and the lanes'
  (`a_mixed_estimate_is_the_parquet_estimate_plus_the_lanes`). The checks
  that compare the statement total against its budgets are that
  resolve-time request check, the Parquet reader's request and byte check
  before each Parquet read, and the `samples` scan's checkpoint; the
  `logs`, `spans`, `alerts` and `audit` scans make no scan-time request
  check and no byte check (see "Admission is per statement" above and
  "Per-request budgets"). The session registers every signal table the statement
  names beside its Parquet tables, carries the Parquet store registry and
  takes `parquet_session_config`; a signal-only session keeps the registry
  that answers nothing, and a Parquet-only session registers no signal
  table. Those settings leave the signal scans' physical plans as they are
  in the same statement without its Parquet tables. The `samples` lane
  resolves without the `__name__` pushdown (`pushed_down_name_filter`),
  because the throwaway session that derives it cannot plan a Parquet table
  before its footers are read, so its postings do not prune beside a
  Parquet table: there a `samples` filter on `__name__` reads every segment
  in the window, where alone it reads only the segments whose postings name
  the metric. The rows are the same. A token bounds the signal tables only:
  an unqualified one applies to the one signal table, and one qualified with
  the Parquet table's name is `SqlError::CommitTokenQualifierNotRead`,
  refused by token admission before any store request. Flight SQL refuses
  any token on a statement naming only Parquet tables at `GetFlightInfo` as
  `SqlError::CommitTokenOnParquetStatement` (`INVALID_ARGUMENT`), as HTTP
  does. A Flight ticket pins the Parquet tables' manifest versions beside
  the signal snapshots in the existing ticket layouts, so `DoGet` reads
  neither a newer manifest nor a newer commit; a distributed slice ticket
  still carries no Parquet table. A row window filters the signal scans
  only (see "The agent query knobs on `SqlRequest`").
- **Surfaces that keep the one-table rule.** ES|QL reads one table per query
  and refuses a statement naming two or more signal tables with
  `SqlError::CrossSignalQuery` before any catalog listing. Paging (`page_plan`) refuses such a
  statement, and one naming a signal table beside any other table, with
  `PagePlanError::CrossSignal`. The MCP SQL tools' check,
  `ravel_sql::refuse_several_tables`, refuses two or more signal tables with
  `SqlError::CrossSignalQuery` and any other second table, including a second
  Parquet table, with `SqlError::OneTablePerStatement`. No shipped MCP tool
  calls it yet.

Schema (fixed columns plus one map):

- `ts`, `observed_ts`: `Timestamp(ns)`.
- `severity_num`: `UInt8`; `severity_text` and `body`: `Utf8`.
- `trace_id`: `FixedSizeBinary(16)`; `span_id`: `FixedSizeBinary(8)`, both
  nullable; `flags`: `UInt32`.
- `attrs`: `Map(Utf8, Utf8)` carrying each record's resource, scope, and
  per-record dynamic attributes merged into one map. On a key collision the
  per-record value wins over the resource/scope value. Positional scope name
  and version are excluded (no synthetic `scope.name`/`scope.version` keys).

Supported predicates (all pushdown is widen-only; DataFusion always re-applies
the original predicate above the scan, so pruning can only ever widen the fetch,
never drop a true result):

- `ts` range comparisons: exact segment-level pruning from the catalog
  summary, the same shape as the metrics table's `ts` bounds.
- `has_word(body, 'literal')`: a word/phrase content search whose SQL
  semantics equal the RLOG reader's exact token filter, so it both pushes down
  (bloom-accelerated pruning inside the scan) and needs no residual correction.
  The same holds for `has_word` on `severity_text`, and for a boolean
  combination of `has_word` calls on one of the two columns: an `OR` of calls
  is pushed as one `AnyHasWord` arm (ADR-5009 decision 3), and any other tree
  of `AND`, `OR` and `NOT` over them (for example `(has_word(body, 'a') AND
  has_word(body, 'b')) OR has_word(body, 'c')`, or `NOT has_word(body, 'a')`)
  as one `HasWordTree` arm (ADR-5086 decision 3). The reader tokenizes each
  row's value once and evaluates the whole tree from that pass; up to 32
  distinct leaf words it allocates nothing per row. For a `HasWord` arm whose
  word holds a token, and an `AnyHasWord` arm of up to eight words that all
  hold one, a page with at least one selected row in ten (for a dictionary
  page, one per ten entries) is first searched once, ignoring ASCII case, for
  the bytes of the tokens it checks: at most three per phrase, and the
  longest token of each `AnyHasWord` word. An all-ASCII value that lacks a
  needle the match needs is rejected without being tokenized, and the
  tokenizer decides every other row, so the rows returned do not change. A
  query with no tokens and a `HasWordTree` arm get no such pre-check
  (ADR-5009, 2026-12-15 amendment). A block is pruned only
  when its bloom proves the tree false: a leaf is possibly true when every
  token of its word passes the bloom, a `NOT` subtree and a word with no
  tokens are unknown (the bloom can prove a token absent, never present, so
  a `NOT` never prunes), an `AND` is false when any child is, and an `OR`
  only when every child is. A tree that mixes columns or holds any other
  condition is not rewritten and stays a filter above the scan.
  A `LIKE '%word%'` on `body` is never rewritten into `has_word`, because
  token matching is not a superset of SQL substring `LIKE`; it is pushed as
  the body match below instead.
- A regex or `LIKE` match on `body` against literal arguments (ADR-5086
  decision 4): `regexp_like(body, 'p')` and `regexp_like(body, 'p',
  'flags')`, `body ~ 'p'`, `~*`, `!~` and `!~*`, `body LIKE 'p'` (any
  `ESCAPE` character Ravel's `like` UDF accepts), `body ILIKE 'p'`,
  `NOT LIKE`, `NOT ILIKE` and the `NOT` of a `regexp_like` call, and
  `starts_with(body, 'p')`, which DataFusion rewrites into a `LIKE`. Each is
  pushed as one `Predicate::BodyMatch` arm and reported `Exact`. `body` is
  never NULL, so a negated match is exactly the `NOT` of the match. The
  pattern is compiled once per pushdown extraction with the `regex` crate,
  under the flag handling of Ravel's `regexp_like` (flags embedded as
  `(?flags)`, a `g` flag refused, an empty pattern matching every value);
  a `LIKE` pattern becomes the equivalent regex (`%` any run of characters,
  `_` exactly one, the escape making the next character literal), compiled
  case-insensitively for `ILIKE` as arrow-string compiles it, so answers
  equal the unpushed path's (`body_regex_pushdown_matches_unpushed` in
  `crates/ravel-sql/tests/logs_body_regex.rs`). The reader matches each
  surviving row's body cell in place, after the column kernels of the other
  content arms, so a rejected row never becomes an Arrow string. Before running the regex it
  checks the literal runs every match must contain (from the pattern's
  `regex-syntax` parse tree; for `LIKE`, the literals between wildcards); a
  row missing one is rejected without the regex. Under the `i` flag a run
  holds only characters whose simple case folding class is entirely ASCII,
  matched ASCII case-insensitively, so `k` and `s` (which KELVIN SIGN and
  LONG S fold to) and any non-ASCII character end a run. A pattern with no
  provable run is matched on every row. The arm prunes no block. A pattern
  the reader cannot compile, a non-literal pattern or flags argument, and
  any column but `body` stay a filter above the scan.
- `attrs['k'] = 'v'`: an attribute equality. `extract_logs` sends it to a
  prune-only channel that drives POSTINGS block pruning (ADR-0049). The channel
  never becomes the reader's per-row filter, so it cannot drop a resource-only
  match. The merged `attrs` residual evaluates the equality exactly.
  `attrs['k'] IN (...)` stays unextracted, because an `IN` list is a
  disjunction the intersecting prune channel cannot represent soundly.
- `trace_id IS NOT NULL` as a top-level conjunct (ADR-5697 decision 6), with
  `index_trace_id` on or off. The writer stores no `trace_id` page for a block
  none of whose rows carries a trace id, so the scan drops every block PAGE_DIR
  lists no `trace_id` page for (`Predicate::TraceIdPresent`, prune-only). A
  block where some rows carry one is kept, and the filter, which stays
  `Inexact`, drops its other rows above the scan. The drop intersects with the
  ts window, the other prune arms, a KEY_IDX arm and a TopK threshold. Under
  `OR` or `NOT`, and as `trace_id IS NULL`, the conjunct prunes nothing. The
  prune does not choose between the whole-segment fast path and the planned
  path, and an object at or under `plan_whole_object_bound` is still fetched
  whole, so there the drop saves only the decode. For an object above the bound
  it changes how the object is read:
  - On the fast path the object is opened by range whatever the projection's
    width, until a full drain decides for whole objects ("Which read shape
    each assigned segment takes", above). One with no `trace_id` page then
    costs its footer and directories and no BLOCKS byte. A wide projection
    pays those reads before its block reads, where without the conjunct it may
    read the object whole. After the decision the object costs the one whole-object GET it
    costs without the conjunct, and the drop saves only the decode. A scan
    with no such decision pays the footer and directory reads on every object
    above the bound.
  - On the planned path the object is planned from its tail sections, with no
    BLOCKS byte read by the plan, unless another predicate is one the tail
    sections do not decide. Without the conjunct, a window that clips the
    object, and no other predicate, has the plan read the blocks the window
    may touch.

  `LogsScanExec` counts the blocks dropped this way as
  `blocks_pruned_without_trace_id`, which `ravel-cli sql explain --analyze`
  prints. Tests: `crates/ravel-sql/src/trace_id_presence_tests.rs`.
- A predicate on a **declared typed column** (ADR-0093). `extract_logs` resolves
  a bare `Expr::Column` whose name is not one of the nine fixed columns against
  the tenant's declared vocabulary and dispatches on the declared type:
  - `i64`/`bool` with `<`, `<=`, `>`, `>=`, `=`, or `BETWEEN` against a
    matching-type literal → a prune-only `Predicate::NumRange` with bit-pattern
    bounds, driving the RLOG skip index's per-block `NumStat` min/max
    (ADR-0095). `status_code > 500` and `is_active = true` skip blocks that
    provably hold no matching value.
  - `i64` `IN (v1, v2, ...)` → ONE envelope `NumRange` spanning `[min, max]`, not
    one arm per value (the reader intersects prune arms, so a per-value arm would
    drop rows the full `IN` keeps). The envelope is coarser than the exact set,
    so a value between the listed ones is excluded by the residual, never the
    prune. DataFusion's simplifier rewrites a small `IN` into a same-column
    `col = v1 OR col = v2 OR ...` disjunction before the scan; that shape maps to
    the same envelope.
  - `str`/`bytes` `=` against a matching-type literal → the same
    `Predicate::Equals` the `attrs['k'] = 'v'` shape builds, driving POSTINGS.
  - `str` `LIKE '%literal%'` or `NOT LIKE '%literal%'` as a top-level
    conjunct → a content arm `Predicate::Contains` (ADR-2773, contains-arm
    amendment), which the reader tests as a byte substring of each row's
    merged value: the record cell, else the stream's resource or scope value.
    A row whose value has another type, or whose key sits in an `attrs_raw`
    entry, is kept. The filter stays `Inexact`, so DataFusion re-applies the
    `LIKE` above the scan. Only a pattern of a leading `%`, a non-empty
    literal and a trailing `%` is pushed: a `_`, a backslash, an inner `%`,
    an `ESCAPE` clause or `ILIKE` keeps the whole `LIKE` in the residual, and
    so does the same pattern on `body`, on `attrs['k']`, on an undeclared
    name, on a column of another declared type, or under `OR` or `NOT`.
    `stats.pruning.containsCellsTested` counts the cells the arm tested.
    The arm prunes no block, and a content list holding only `Contains`
    arms does not count as a block predicate for the route, so a
    full-window statement keeps the whole-segment fast path. A `has_word`
    arm beside it still makes the statement not block-predicate-free, and
    the scan records `fast_path_rejected_block_predicate`. The fetcher
    places BLOOM or POSTINGS only when the reader reads that section for the
    predicate (`FilterSectionReads::for_scan` in ravel-logseg, which both
    sides call), so a statement whose only content arms are `Contains`
    fetches the same ranges as the same `LIKE` evaluated above the scan
    (`crates/ravel-sql/tests/logs_contains_fetch_bytes.rs`).
  Everything else (`!=`, `NOT`, negated `BETWEEN`, `IS [NOT] NULL` on any
  column but the `trace_id IS NOT NULL` above, a general
  `OR`, a range operator on a `str`/`bytes` column, a `str`/`bytes` `IN`, or a
  type-mismatched literal, including one DataFusion coercion has already wrapped
  in a `Cast`, which is no longer a bare column) is not extracted and scans as
  before. Two soundness caveats: the equality half declines all pruning on a
  POSTINGS section that predates the current writer (a section-version gate,
  so no per-predicate code carries it), and inherits
  the over-conservative rule that a name also carrying a non-`str` column
  anywhere declines equality pruning entirely (a performance no-op, not a
  correctness gap). The `NumRange` half has no version gate: under ADR-0095's
  single-version RLOG regime every stat is merged-view-correct, and a block with
  no stat for the column (an object predating the declaration) is scanned, never
  pruned (ADR-0013). `f64` is not reachable yet (no declared `f64` type); its
  future arm must honor `NumRange`'s float contract (widen a zero-including range
  across both `0.0`/`-0.0` bit patterns, never build a bound from a NaN literal),
  which the i64/bool code does not need.

Those same `NumRange` arms also skip whole segments before any fetch
(ADR-2121 D1). `LogsTableProvider::scan` drops a segment when one arm is
disjoint from the segment's exact `[min, max]` for its column, taken from the
`SegmentRef` stamp (ADR-0873). The stamp is folded from the merged value SQL
returns (the record cell, or the resource or scope value a row falls back to).
A `.cstat` entry alone never skips a segment, because it tallies only the
record-level cells and a row whose value lives only in the resource or scope
attributes can match outside its `[min, max]`. A segment with no stamp for the
column is never skipped by that column's arm; another column's arm or the ts
window can still drop it. When the scan has loaded the segment's `.cstat`
entry and it differs from the stamp, the segment is not skipped either. This
is a rule of skipping alone: the declared-column MIN/MAX shortcut answers from
the stamp whatever the entry says. A filtered scan
usually does not load `.cstat`, so in practice the stamp alone decides. A segment whose
column is NULL in every row is skipped for any arm, since its stamp proves the
NULL count equal to the row count. The comparison runs in signed `i64` order
(`false < true` for `bool`), never on the arms' unsigned bit patterns.
`str`/`bytes` equality never skips a segment, and neither does a shape
`extract_logs` declines. A skipped segment costs no GET and is counted as
`segments_pruned_by_stats` in the scan's metrics (`ravel-cli sql explain
--analyze` prints them) and in `SqlStats`. `max_segments` admission still
counts the whole resolved snapshot,
and the distributed coordinator fan-out does not skip. A Flight SQL `DoGet`
rebuilds its segments from the ticket, whose pin carries no stamps, so it
skips nothing by statistics.

### Declared typed attribute columns (ADR-0090)

An operator can declare a per-tenant set of attribute keys as native typed
columns, appended after `attrs` (schema index 9 onward) in declaration order.
The column name is the attribute key verbatim, never mangled, so a key
containing `.` or uppercase characters needs double-quoting in SQL. Four
declarable types: `str` (`Dictionary(Int32, Utf8)`), `i64` (`Int64`), `bool`
(`Boolean`), and `bytes` (`Binary`). A declared `str` column is
dictionary-encoded end to end (ADR-0099 decision 5): a dict-encoded RLOG page
becomes the Arrow dictionary and its ids with no per-row allocation, a plain
page becomes a degenerate identity dictionary, and the row fallback path builds
the same dictionary type so every batch validates against the one schema
DataFusion checks. The public Flight statement stream sets
`DictionaryHandling::Resend`, so the column stays a dictionary on the wire
rather than being hydrated back to plain `Utf8`. Over HTTP JSON the row *values*
are identical to the pre-dictionary form (`output.rs` unwraps the
`Dictionary(Int32, _)` cell and recurses to a string per row), but the JSON
envelope's declared `columns[].type` changes from `Utf8` to
`Dictionary(Int32, Utf8)`, and the Arrow IPC schema and batch columns carry the
dictionary type verbatim (`to_arrow_ipc` hands the schema and batches to the
writer unchanged). Both are client-visible: a consumer reading the reported
column type or the IPC schema must expect the dictionary type. There is no
`f64` column type (a declared float aggregate is order-sensitive under
ADR-0013/ADR-0022), and no date or timestamp type (they would need a lifting
rule from `i64` storage plus a declared unit); the four types that exist all
aggregate exactly under any partitioning.

A declared key stays in `attrs` too, so `SELECT attrs` and `SELECT *` keep
working for a tenant that adopts typed columns after querying through the map.
A row whose stored value has a different type than the declaration reads NULL:
there is no cast, ever, and the raw value stays reachable through
`attrs['key']`. A query naming a column the tenant has not declared fails at
planning with an unknown-column error, never silently as NULLs.

Resolution happens once per plan, at the entry point that carries both the
tenant and the query's `now_ns` (`SqlExecutor::execute`/`run` for HTTP, Flight
SQL's `get_flight_info`), and the resolved list is threaded down as a plain
parameter. Flight pins it into the ticket, so the paired `DoGet` streams
against the exact schema `get_flight_info` planned; a refresh in between cannot
change it. The declaration itself comes from two places: the process flags
`--typed-attr-column`/`--typed-attr-column-tenant`, and the durable per-tenant
`TenantConfig.typed_attr_columns` override (written by `ravel-cli
typed-attr-column set`), which replaces the flag-derived list for that tenant
when present -- including when present and empty, which means "declares
nothing". The record's log body paths add columns after either list (see
[declared body columns](#declared-body-columns-adr-5699)). A query process
reads that record cache-aside on a 60s staleness
horizon and never fails a query on an unreadable config object; it serves the
last resolved declaration instead and counts
`ravel_typed_attr_columns_stale_fallback_total`. See
[typed attribute columns](guides/operations/configuration.md#typed-attribute-columns)
for the operator-facing contract.

Predicates on a typed attribute column are pushed down as prune-only arms
(ADR-0093):
an `i64`/`bool` comparison or `BETWEEN` and an `i64` `IN` drive the skip index,
and a `str`/`bytes` equality drives POSTINGS, exactly as the "Supported
predicates" list above describes. That pushdown is always `Inexact`, so the typed
comparison is still re-evaluated exactly as a residual filter above the scan; the
prune only changes which blocks the fetch decodes. The two exceptions are a
`str` column's `<>` against a string literal, which no prune arm carries, and
an `i64` column's `=` against a non-NULL integer literal, which keeps its
prune arm and KEY_IDX key: the scan itself evaluates each and it leaves no
residual filter (see "Logs `COUNT(*)` from catalog row counts" above). A typed attribute column
referenced by the query's projection -- which DataFusion also folds
residual-filter columns
into -- is decoded by the scan's column selection, and so is the column of a
`<>` the scan evaluates, so `WHERE` on a typed attribute column decodes only the
pages it needs. Moving an equality predicate from
`attrs['k'] = 'v'` to a declared `k = 'v'` now prunes through the same POSTINGS
index (subject to the section-version caveat above). Declare for typed
comparisons and aggregates, which the map cannot express at all.

#### Declared body columns (ADR-5699)

A column of the declared list can read a path inside the JSON body instead of an
attribute. `DeclaredColumn::from_body_path` takes the SQL name, the path and
the type (`str`, `i64` or `bool`) as three separate facts.

**Where the list comes from.** A server builds it from the tenant's config
record with `ravel_server::declared_columns::tenant_columns`: the attribute
columns in their order, then the record's body paths in declaration order. The
body paths apply whether the record has an attribute list of its own, an empty
one or none. In the last case the attribute columns are the flag-derived ones,
and one of them with the SQL name of a body path is left out for that tenant
and logged. Both halves come from one read and one cache entry, under the
staleness and fallback rules above, and a stored list that the declaration rules
refuse is handled as an unreadable record. `ravel-cli sql explain` and the SQL
latency bench call the same function without flag columns, and stop on a refused
list. Every surface that plans on the server's executor has the columns: SQL,
ES|QL, Flight SQL and the MCP tools
(`services/ravel-server/tests/body_path_columns_e2e.rs`).

**One route per object.** A scan decides for each object, by the full
`(path, type)` pair in its FIELD_DIR:

- The object has the column: the column is read, and the body is not fetched
  for it (`body_is_not_fetched_for_an_object_that_lists_the_path`). A block
  without a page of the column holds nulls and is not a fallback.
- It does not (RLOG 5, RLOG 6 that does not list the path, or the path at
  another type only): the values come from the body text of its rows, through
  the function ingest extracts with. Every such column of a statement is read
  in one scan of each body.

Both routes return the same rows
(`column_route_and_fallback_route_return_identical_rows`), on the columnar path
and on the row path
(`columnar_fast_path_matches_row_path_with_body_columns`). A block whose scan
selected neither the column nor the body is an internal error, not nulls.

**Separate from attributes.** The SQL name of a body column is not looked up
as an attribute. `attrs['k']` and the `attrs` map hold attributes only,
whatever body column is named `k`. Two columns of one name, a fixed column's
included, make a `logs` statement fail with
`ValidationError::DuplicateLogsColumn`. ES|QL binds the same list, so a body
column has its SQL name there too.

**What a predicate prunes.** A predicate on a body column drops blocks of an
object that lists the column's `(path, type)` pair, and no block of any other
object (`predicate_on_a_body_column_prunes_blocks_on_the_column_route_only`). An
object that lists the path at another type only is such another object
(`a_path_listed_at_another_type_prunes_nothing`). The arms are those of a
declared attribute (ADR-0093) with the path in them, so an attribute that has the
column's SQL name, or the encoded name of its path, answers for none of them
(`an_attribute_of_either_name_prunes_nothing`). The filter itself stays above the
scan: no conjunct on a body column is reported `Exact`.

| Predicate | Attribute column | Body column |
|---|---|---|
| `i64` `=` | skip index, KEY_IDX; also a row filter in the scan | skip index |
| `i64` `<`, `<=`, `>`, `>=`, `BETWEEN` | skip index | skip index |
| `i64` `IN`, or an `OR` of `=` on the one column | skip index, one range over the values; KEY_IDX | skip index, one range over the values |
| `i64` `<>` | skip index: a block in which every value is the literal | the same |
| `bool` `<`, `<=`, `>`, `>=` | skip index | skip index |
| `bool` `=`, or `BETWEEN` two equal values | nothing: DataFusion rewrites `b = true` to `b` before the pushdown, and a bare column has no arm | nothing, for the same reason |
| `bool` `<>`, `IN` | nothing | nothing |
| `str` `=` | POSTINGS where the field is indexed; KEY_IDX | POSTINGS where the path is indexed |
| `str` `IN` | KEY_IDX | nothing |
| `str` `<>` | nothing; a row filter in the scan | nothing |
| `str` `LIKE '%x%'` | nothing; the reader tests each row | nothing |
| `IS [NOT] NULL`, `COALESCE`, any other `OR`, a `NOT` that DataFusion does not rewrite to a comparison above | nothing | nothing |

A conjunct on another column of the same statement prunes as it does without the
body column. The pushdown's half of the table is
`body_columns_reach_the_prune_channel_only`. A value of another type is null in
the column and no comparison keeps a null, so the blocks a pair's own values
exclude hold no row the predicate keeps. That is also why a string equality on a
body column prunes in an object that lists the path as an integer too, where one
on an attribute declines: `attrs` shows an integer as text beside the strings,
and nothing shows a body value so.

The block fetcher and the reader resolve an arm through one function,
`FieldDir::selected_column`. On a ranged read a numeric arm fetches only the
pages of the blocks it keeps
(`a_numeric_body_path_arm_fetches_the_kept_blocks_of_a_listing_object_only`). A
POSTINGS arm does so when the scan planned the object before it fetched blocks,
and otherwise narrows the decode only. In an object that is read whole, an arm
saves decoding and no bytes.

**What a body column does not have yet.** No stamp, `.cstat` entry, `.npost`
posting or key index field is read for one. So a predicate on it drops no object
before its footer is read, gives no key to the KEY_IDX probe, and `MIN`, `MAX`
and `COUNT` over it scan (`a_body_column_skips_no_object_and_is_read_by_the_scan`,
`stamps_and_statistics_of_either_name_are_unused`,
`a_key_indexed_body_path_is_not_probed`). A distributed slice's ticket has no
field for an arm on a body path: a worker reads the blocks the arm would have
dropped, and the ticket keeps its version and its bytes
(`body_path_prune_arms_are_dropped_from_the_ticket`).

**Seeing the arm.** `LogsScanExec` counts an arm on a body column in `prune=N`,
as it does an attribute's, and names the path and type of each:
`body_path_prune=[["user", "id"] i64]`
(`the_plan_names_the_path_of_a_pushed_body_arm`).

**Seeing the fallback.** The three `bodyPathFallback` figures of
`stats.pruning` count its objects, rows and body bytes. A plan shown after it
ran has `body_path_fallback=[...]` on its `LogsScanExec` line: the first ten
fallback objects in key order, then `and N more`
(`analysed_plan_names_objects_on_the_fallback_route`). A plan that has not run
has opened no object and names none.

#### Exact-key probe (KEY_IDX tier 1, ADR-2707 decision 5)

An equality on a declared `i64`, `str` or `bytes` column, or on `trace_id`,
also probes each object's KEY_IDX section (`LogsPushdown::key_equals`,
`LogSegmentFetcher::plan_segment_keyed`). The shapes are a bare column against
a literal of exactly the declared type, in either operand order, and `trace_id`
against a 16-byte value (a 32-character hex string or a 16-byte binary
literal). A negation, a `Cast`-wrapped column, a column inside an
expression (`status_code + 0 = 500`), a literal of another type, a `bool`
column, `attrs['k']` and an `OR` carry no key. The pushdown stays `Inexact`.

A key is kept only for a field the tenant's key-index declaration names
(`KeyIndexDeclaration`: the typed attribute columns in its `key_index` list,
and `trace_id` when `index_trace_id` is on). `SqlExecutor` resolves it per
plan from the `DeclaredColumnSource`, beside the typed attribute columns, and
does not pin it: it only decides which equalities reach the probe, which
narrows the blocks read, not the rows returned. An equality on a typed
attribute column the declaration does not name issues no KEY_IDX read, even on
an object whose section indexes it. A distributed logs slice does not resolve it again: the
coordinator's kept keys travel in the slice ticket (version 11, or version 12
when it carries an `IN` set; version 10 is the grouped client ticket of
ADR-2904), and a version 11 ticket carrying a spans block is refused.

Each object above the block-range threshold that the catalog keeps reads the
section's prefix
(header, field directory and bucket directory) once, then at most one bucket
per key, as range GETs on the `keyIndex` phase; the keys are probed in order
and the first one found absent ends the probe. A range already resident from
the tail probe, or held in the extent cache, issues no GET. The answer is one
of four:

- The section does not index the field under the key's type, the section is
  KEY_IDX version 1, or the object has no KEY_IDX section: the probe declines
  for that key. An object every key declines for is planned as if the query
  carried no key, from the footer and directory extents the probe already
  read, so it issues the same GETs as the unkeyed plan plus the prefix read.
  Version 1 sections resolve declared keys differently from the reader, so
  their answer is not trusted; a column retyped after an object was written
  is indexed there under the old type and declines the same way.
- The key is absent: the object is dropped before any directory past its tail
  probe is read (`segmentsPrunedByKeyIndex`).
- The key is present: above the plan's whole-object bound the plan reads
  only the named blocks among those SKIP_IDX kept (`blocksPrunedByKeyIndex`
  counts the rest). At or under the bound the object is read whole, as the
  unkeyed plan reads it there, after the probe's reads.
- The section fails to decode: the probe warns, naming the object, and the
  object is planned as if it had no KEY_IDX. A store error on a KEY_IDX read
  fails the query with the store's typed error.

Several equalities joined by `AND` intersect: an object any one key is absent
from is dropped, and the blocks read are those every key names. A key that
declines takes no part in the intersection. An empty intersection drops the
object the same way an absent key does, and counts in
`segmentsPrunedByKeyIndex`. The probe runs for every object above the
block-range threshold (`LogSegmentFetcher::block_range_threshold`), whatever
the projection break-even, so an object between the threshold and the
whole-object bound is dropped when a key is absent rather than read whole. An
object at or under the threshold is read whole and not probed.

The cost is one probe per keyed object above the threshold: its tail read,
the KEY_IDX prefix, and at most one bucket per key. A present or declined
object at or under the whole-object bound then takes one whole read, with no
second read. When the scan opens such objects unplanned (ADR-2677 decision
2), the plan pass probes each one through `probe_segment_keyed`, which reads
nothing past the tail and KEY_IDX and plans nothing, and the scan reads each
object the probe keeps whole once. When the scan plans them, the unkeyed plan
takes that one read, or leaves it to the scan when the skip index alone
decides the survivor count.

A key counts as a block predicate (`LogQuery::is_block_predicate_free`), so a
`trace_id`-only query on a tenant that indexes `trace_id` no longer takes the
scan-level whole-segment fast path. It probes each object above the
block-range threshold instead, through the plan or, on the unplanned route,
through `probe_segment_keyed`; on the planned route an object whose every key
declines (no KEY_IDX section, a version 1 section, a field the section does
not carry) is handed back to `plan_segment_primed` with its keys cleared, so
the contained-segment plan still applies there. The cost of that route change
on objects written before the tenant indexed `trace_id` is one footer probe
per object above the threshold, which on an object at or under the
whole-object bound comes on top of its whole read. An equality on a typed
attribute column already carried a prune predicate, so its route changes only
for an object between the threshold and the whole-object bound, which is now
probed and read whole only when the probe keeps it. The
ranged logs scan also stops fetching an object's KEY_IDX section as part of
its tail sections on every route: the reader never reads it, so the bytes
were a pure cost.

A row whose stored value has another type than the declaration cannot match
a probed equality, so dropping it loses nothing: the writer indexes only values
stored under the field's KEY_IDX type, and the scan reads such a row as NULL in
the typed attribute column. `attrs['k'] = '500'` still finds it.

The probe trades block reads for index reads: a selective equality reads
fewer bytes, but every object probed pays the prefix GET and up to one bucket
GET per key whether or not it holds the key.

**Exact-key `IN` lists (ADR-3692 decision 6).** A top-level
`column IN (v1, ..., vn)` carries one key set of 1 to 1,024 distinct keys.
On logs it is `LogsPushdown::key_in` (`LogQuery::key_in`, a
`ravel_query::KeyIn`): a declared key-index `i64`, `str` or `bytes` column
against literals of exactly its type, or `trace_id` (with `index_trace_id`
on) against 16-byte binary or 32-character hex literals. On spans it is
`SpansPushdown::trace_ids`, for `trace_id IN` 16-byte binary or 32-character
hex literals; a hex list plans because the `trace_id_hex_in_list` analyzer
rule rewrites it into the column's native literals before type coercion
(`crates/ravel-sql/src/trace_id_planner.rs`). A `NOT IN`, a mixed-type list, a
list holding a NULL or an expression, a list of more than 1,024 distinct
values, and a list nested under `OR` carry no key; a declared `i64` list
keeps its envelope `NumRange` prune arm whatever happens to the key. The first
such list of a conjunction is the set; a second carries nothing. DataFusion
rewrites a list of at most three values into `=` disjuncts before the scan
sees it (one value into a plain `=`, which is an equality arm). A top-level
disjunction whose every arm, at any nesting of `OR`, is `=` between one key
column and a literal the list would accept carries the same key set as that
list, so a key list of 2 to 1,024 distinct values carries its key set. A disjunction
with arms on two columns, an arm on a non-key column, a non-equality arm, or a
literal the list would refuse (a NULL, another type, a wrong-width trace id)
carries no key. The pushdown stays `Inexact`: the residual re-applies the list over
the full values, so a `key8` collision only adds a block. On spans the reader
filters a set's rows by the time window alone, and the residual is the `IN`
list's exact evaluator.

The set is ANDed with the equality arms: an object is dropped when every key
of the set is absent or when an equality is absent, and the blocks read are
the union of the set's keys' block sets intersected with every equality's.
Tier 1 with a set reads the KEY_IDX prefix once and locates every key in its
bucket directory; a key whose bucket is empty is absent with no read. When the
set touches at most `B_run` = 64 distinct non-empty buckets
(`KEY_INDEX_SET_PROBE_MAX_RUNS`), each is one read; above that, one ranged
read spans the touched buckets from the first one's start to the last one's
end, and every touched bucket is decoded from it
(`set_probe_reads_the_bucket_area_above_b_run` on both fetchers). So an
uncovered object costs the prefix and at most `min(buckets touched, B_run)`
bucket reads, or the prefix and one read of at most the section's bucket area.
On spans the set takes the ranged trace read: the probe's union names the
blocks read, and an object whose KEY_IDX says nothing for the set reads every
SKIP_IDX candidate of the window, each adjacent run in one GET.

A scan routes through the tier-2 router below only when it carries exactly
one key arm: one declared-key equality or one `IN` set. A scan with two or
more arms, an `IN` set beside an equality included, stays on the tier-1
probe, which intersects their block sets where the router would answer from
one (`route_needs_exactly_one_key_equality`). On spans a `trace_id =`
equality governs: a statement carrying both it and a `trace_id IN` list
routes and reads the one id, since the equality alone already pins the rows.
`stats.keyIndex.keysProbed` is the routed set's distinct `key8` count, so a
routed `IN` list of `n` distinct keys reads `n`, and a scan that did not route
reads 0 (`in_list_rows_equal_the_union_of_equalities` in
`services/ravel-server/tests/sql_key_in.rs`).

**Tier-2 router (ADR-3692 decisions 1 and 2).** `ravel_query::key_index_route`
is the one per-part leaf router the spans and logs read paths share. Given a
snapshot resolved with `Catalog::resolve_pruned_with_parts`, which returns
each sealed segment's `(part, ordinal)` and each part's handle (blake3,
entry count, hours and leaf refs), it answers every segment `Pruned` (the
part's leaves prove every key of the set absent), `Blocks` (the blocks
holding the set) or `Uncovered` (tier 1 decides), from the leaves alone: it
reads no part object and no HEAD. The statement's leaf GET ceiling is
`P_max x (1 + min(k, B_run))` for a set of `k` keys (2,048 at k = 1, 66,560
at k >= 64; ADR-3692's key-set ceiling amendment), computed from the set
where `route` builds its bounds. It is an absolute cap: each admitted part
is charged its worst case and refunded down to the GETs it issued, so the
cap's worst-case division is the fewest parts it admits. A part whose worst
case exceeds the tier-1 cost of its segments in the routed snapshot, its
own tier-1 probe's cost over the statement's window, is not probed and
counts in `partsOverTierOne`, not `partsUncovered`. Each segment is charged
by `TierOneCost` from its `object_size`: 1 GET when tier 1 reads it whole in
one GET without a KEY_IDX probe (at or under the logs fetcher's
`block_range_threshold`, default 512 KiB <!-- pin: server:--logs-block-range-threshold --> and capped there for the
charge, or the spans fetcher's `trace_probe_bytes`, default 8 KiB<!-- pin: const:query.trace_probe_bytes -->), 2
otherwise, ADR-2707 decision 5's
conservative per-object probe cost (ADR-3692's per-segment tier-1 cost
amendment;
`a_part_of_small_objects_dearer_than_their_whole_reads_goes_to_tier_one`,
`a_mixed_part_is_admitted_at_its_tier_one_cost_and_not_one_get_past`,
`the_whole_read_band_ends_at_the_block_range_threshold`,
`tier_one_cost_caps_the_logs_whole_read_bound`)
(`a_part_costing_more_than_its_tier_one_probe_is_left_to_tier_one`,
`a_part_with_few_segments_in_the_routed_snapshot_is_left_to_tier_one`,
`the_same_part_with_every_segment_in_the_routed_snapshot_is_admitted`). The
admission order, the `P_max` and `B_run` ceilings, the bridged read and the
decoded-bound reservation are the leaf reader's rules in
docs/catalog-and-mvcc.md, "Per-part key-index leaves". A part the ceilings
leave out, a part dearer than its tier-1 probe, a rejected leaf, a refused
reservation and a part without a leaf for the field are `Uncovered`, never
sent to a scan; a leaf of another tenant or signal fails the statement and
moves `ravel_catalog_isolation_breach_total`. Leaf reads are charged to the
`keyIndex` phase with the caller's access intent, and its figures come back
with the routes; `stats.keyIndex` above renders them under their exact
names.

The spans `trace_id =` lookup and a spans `trace_id IN` list call it
(ADR-3692 decisions 3 and 6), and so does a logs scan carrying exactly one
key arm, one declared-key equality or one `IN` set (decisions 4 and 6,
below). A logs scan carrying two or more arms, joined by `AND`, stays on the
tier-1 probe, which intersects their block sets where the router would
answer from one (`route_needs_exactly_one_key_equality`). The SQL
executor resolves the window with
`resolve_pruned_with_parts` (`crates/ravel-sql/src/executor.rs`, the spans
lane's resolve; without parts when the charge is refused, below) and hands
the parts to `SpansTableProvider` with the snapshot it pins; the provider
builds the key set from the trace id's `key8`, or from every id of a
`trace_id IN` list (`trace_ids_key_set`), and routes with
`SpanLeafRangeReader`, which reads
each leaf range through the span fetcher's read path, so leaf bytes share
the read cache (keyed by the leaf's blake3) and the `keyIndex` phase with
the KEY_IDX reads. A `Pruned` segment is dropped before any of its bytes are
read; a `Blocks` segment's block set is passed to the row and columnar fetch
paths (the columnar path's row fallback carries the same set), which then
read no KEY_IDX for it; an `Uncovered` segment is fetched with no set and
probed at tier 1. The ranged fetch of every object reads in this order, each
by its own range unless an earlier read already holds it:

1. A suffix of `min(object length, 8 KiB)`
   (`ravel_query::span_fetcher::DEFAULT_TRACE_PROBE_BYTES`, the fold's
   `KEY_INDEX_FOOTER_SUFFIX_LEN`), on the `probe` phase, chased once when the
   footer is longer.
2. With no block set, the KEY_IDX prefix and the trace's bucket, on the
   `keyIndex` phase. An object the trace is absent from stops here: no
   SKIP_IDX, BLOOM or block read.
3. SKIP_IDX, on the `probe` phase, to intersect the known blocks with the
   statement's window; an object left with none counts in `skipIdxDropped`.
4. BLOOM, only when the statement pushed predicates that need it.
5. The kept block runs, on the `scan` phase.

So per lookup: a covering part costs two leaf GETs (prefix and bucket) and
its pruned segments none; an uncovered object without the trace whose
footer fits the 8 KiB suffix costs three GETs, the suffix and the two
KEY_IDX reads, the first at most 8 KiB and all three under 16 KiB (ADR-3692's
acceptance band: over three is a miss); a footer longer than the suffix adds
the one chase GET, and the count drops when the suffix already holds KEY_IDX
or the trace's bucket is empty; a holder costs its suffix, SKIP_IDX and its
runs, plus the two KEY_IDX reads when it is uncovered; a part past the
ceilings sends its segments to tier 1. The process counters are
`ravel_query_key_index_parts_total{signal,outcome}`, the parts the router
settled with `outcome` one of `covered`, `uncovered`, `over_tier_one`,
`beyond_ceiling`,
`rejected`, `reservation_refused` and `skipped_by_budget`, and
`ravel_query_key_index_leaf_gets_total{signal}`, the leaf GETs it issued.
The Flight SQL pinned path and `EXPLAIN` do not route: they probe at tier 1.

The logs scan routes once per scan, in the plan pass before its per-segment
loop (ADR-3692 decision 4; `route_segments` in
`crates/ravel-sql/src/logs_scan/plan.rs`). The SQL executor resolves the
logs lane with `resolve_pruned_with_parts` as it does the spans lane, and
`LogsTableProvider` hands the parts to the scan. The key set is the scan's
one key arm: its declared-key equality (`log_key_set`) or its `IN` set
(`log_key_in_set`), and only the
segments whose time range meets the statement's window are routed; the leaf
ranges are read by `LogLeafRangeReader` through the log fetcher's read path,
so leaf bytes share the read cache and the `keyIndex` phase with the KEY_IDX
reads, and each leaf GET is charged to that phase when it is issued, a GET
that then fails included
(`a_dropped_log_leaf_read_still_charges_the_get_it_issued`). The decoded-bound
reservation is taken from the statement's DataFusion memory pool. The
segment routes:

- `Pruned`: never opened, whatever its size. The block-range threshold and
  the whole-object bound that otherwise let a small object be read whole
  unprobed do not apply to it. On a folded tenant of 24 objects, 16 of them
  at or under the bound, an equality held by one object costs the part's two
  leaf GETs and the holder's reads, with no byte of the other 23 read and
  `segmentsPrunedByKeyIndex` 23 (`folded_equality_opens_only_the_holder`).
- `Blocks`: planned by `LogSegmentFetcher::plan_segment_routed`, which reads
  no KEY_IDX prefix or bucket. Above `plan_whole_object_bound` the plan is
  restricted to the leaf's block set; at or under it the object is read whole
  as an unrouted one is (`folded_equality_opens_only_the_holder` asserts no
  KEY_IDX read of the holder).
- `Uncovered`: tier 1, unchanged. Objects at or under the bound are read
  whole unprobed and larger ones are probed by their own KEY_IDX. An entry
  whose RLOG KEY_IDX section is at a version the reader does not resolve
  (version 1) is listed in the leaf's `uncovered_entry_ordinals` by both the
  fold and `--rebuild-key-index`, so it is uncovered and its row is still
  returned (`version_one_sections_are_uncovered_in_the_leaf`,
  `version_one_sections_are_uncovered_in_a_rebuilt_leaf`). A leaf GET that
  fails or a leaf failing its checksum rejects the leaf (`leavesRejected` 1),
  and every segment of its part takes tier 1 with the same answer and reads
  as a scan with no leaf
  (`a_failed_leaf_get_leaves_the_part_uncovered`,
  `a_leaf_failing_its_checksum_leaves_the_part_uncovered`). A refused
  reservation leaves the part uncovered the same way
  (`a_refused_reservation_leaves_the_part_uncovered` in the router), and
  `a_bound_over_the_pool_is_refused_and_a_granted_one_is_held` pins that the
  reservation is the statement pool's. There is no end-to-end case, because
  a statement pool too small for a leaf's decoded bound is too small for the
  tier-1 scan too.

A logs leaf at `format_version` 1 is rejected (`leavesRejected` 1, the
`rejected` outcome) and its part reads uncovered: a version 1 leaf may
predate the fold's version 1 section check and prove absent a key its
part holds. Spans still accept version 1 (ADR-3692, the leaf format version 2
amendment; docs/catalog-and-mvcc.md, "Per-part
key-index leaves"; `a_logs_version_one_leaf_is_rejected_and_the_part_reads_uncovered`,
`a_spans_version_one_leaf_still_prunes_and_opens_only_the_holder`). A
leaf range the log fetcher's memory budget refuses before its GET is a
refused reservation (`reservationsRefused`), not a rejected leaf
(`a_refused_log_leaf_fetch_counts_as_a_refused_reservation`). The scan
routes once per statement: a plan pass DataFusion retries reuses the
first pass's routes and figures (`a_retried_plan_pass_routes_once`). Part
origins that do not match the pinned snapshot's segments, which the
executor never produces, degrade the scan to tier 1 with a warning rather
than failing the statement. A `Blocks` segment at or under the
whole-object bound is opened whole and unplanned, so its rows are still
returned when the plan pass skips it
(`a_sub_bound_block_set_opens_the_holder_unplanned`).

The logs lane routes on exactly the surfaces whose executor entry passes
the resolve's parts on (`SqlExecutor::run` in
`crates/ravel-sql/src/executor.rs`, which takes them from the lane):

- SQL over HTTP, `POST /api/v1/sql` (`QueryService::sql_execute` in
  `services/ravel-server/src/service/mod.rs`, through
  `execute_accounted_at`).
- ES|QL, `POST /api/v1/esql` (`execute_statement_accounted`, called from
  `crates/ravel-sql/src/esql/run.rs`).
- MCP tools that run SQL, `search_logs` among them (`sql_execute` in
  `services/ravel-server/src/mcp/service_impl.rs`, which calls
  `QueryService::sql_execute_at`; `search_logs` in
  `crates/ravel-mcp/src/tools/search_logs.rs` calls it).

Flight SQL, the pinned path and the distributed and worker scans alike
(`plan_checked_lanes` in `crates/ravel-sql/src/executor.rs`), and
`EXPLAIN` (`explain_inner`, same file) pass no parts: their logs scans
take the tier-1 routes above.

The parts are charged to the catalog's memory budget with the snapshot
(`Catalog::resolve_pruned_with_parts` reserves their handles' heap bytes).
That budget is the process-wide one `--memory-budget-bytes` sizes, shared by
every statement and the decoded cache, so the charge is refused under
process-wide memory pressure, not by a per-statement limit. A refused
charge costs the spans or logs lane its router, not the statement:
the lane resolves the window again with `resolve_pruned_with_admission`,
without parts, paying that resolve's requests a second time, and every
segment takes the tier-1 KEY_IDX probe. The fallback is visible: a
`trace_id =` lookup still renders `stats.keyIndex`, with every figure 0 and
`keysProbed` 0, since the router never ran, and
`ravel_query_key_index_parts_total` does not move
(`a_trace_lookup_degrades_to_tier_one_on_a_refused_parts_charge`). A logs
declared-key equality degrades the same way, with the tier-1 answer and
every `stats.keyIndex` figure 0
(`a_refused_parts_charge_degrades_to_tier_one`). A spans
statement without a trace key resolves the same way and answers
(`a_spans_statement_without_a_trace_key_survives_a_refused_parts_charge`).
Any other resolve error still fails the statement.

There is also a wire-size trade for a *high-cardinality* `str` column. ADR-0099
decision 5's "leaves that case exactly as expensive as it is today" is a
statement about CPU, not egress: a plain (all-distinct) page becomes a
degenerate identity `Dictionary(Int32, Utf8)`, and with `DictionaryHandling::Resend`
that dictionary is sent as its values *plus* a 4-byte `Int32` key per row, and
re-emitted for every batch a block larger than the batch size splits into. For a
column whose values barely repeat, that is larger on the wire than the old plain
`Utf8` column, which sent each value once with no key. Declaring a
high-cardinality attribute (a URL, a request id) as `str` is therefore a
CPU-neutral but egress-heavier choice; it is the low-cardinality case (a status,
a region) where the dictionary both saves allocation and shrinks the wire.

### Scan execution: streaming and column projection (ADR-0087)

`LogsScanExec` streams. A partition opens its segments one at a time, decodes
one RLOG block, emits that block's rows as a batch, and releases the block
before decoding the next. Peak memory is therefore a function of block size and
partition count, not of table size.

#### How many partitions, and the read-cache precondition (ADR-0102)

What a partition owns is *units of work*, not a fixed share of segments: once
the plan pass has finished, every segment's surviving row groups are published
as runs into one shared queue (whole segments where the bullets below say so),
and each partition takes the next
unit whenever it finishes its current one (take-next ownership, ADR-0102
decision 1 as amended). So a query touching fewer segments than
`target_partitions` can still fan out past the segment count. The declared
partition count is set at construction and does not depend on how many units
the plan publishes; a partition that finds the queue empty runs an empty
stream.

That fan-out is gated on the logs fetcher carrying ADR-0046's read cache, which
is the precondition ADR-0102 decision 1 names for it:

- **Cache wired** (`ravel-server` built a read cache and called
  `LogSegmentFetcher::with_cache`, i.e. `--disable-cache` is off): the scan
  declares `target_partitions` partitions, even where the snapshot has fewer
  segments than that. Under a confirmed `ts` TopK, ascending or
  descending, the units are
  the global deal's runs at any partition count (see "Row-group runs are
  units, taken whole"). Otherwise, with `n > 1` partitions, each run of
  `ceil(G / n)` of a segment's `G` surviving row groups is a unit, so the
  segment is opened at most `min(G, n)` times; with one partition each
  segment is one unit.
- **No cache** (`--disable-cache`, or any embedding that never calls
  `with_cache`): the scan declares `min(target_partitions, segment_count)`, the
  pre-ADR-0102 bound, and each segment is one unit.

The reason is the fetch unit. The partition that takes a unit opens that unit's
segment itself, so each unit issues its own read sequence at that key. Which
sequence depends on the object's size (ADR-0107,
`--logs-block-range-threshold`, 512 KiB by default): at or below the threshold
one whole-object GET; above it a suffix probe, one GET per directory section,
and coalesced GETs covering only the candidate blocks skip-index pruning kept.
With the cache, every GET of either shape is keyed by the extent it fetched and
coalesces through single-flight (the whole object below the threshold, and the
probe, each section, and each block above it), so the units of one segment
cost one request per distinct extent rather than one sequence each. Without
a cache each is a real object-store GET, and partitions beyond the segment count
would multiply GETs with nothing absorbing them. Note what the cap does and does
not buy: it stops `target_partitions` from setting the multiplier, and without
a cache each segment is one unit opened once, but the planning prune that
counts surviving blocks adds one more read per segment above the plan bound. `ravel-bench`'s `logs_scan_scaling` report measures the cached and
un-cached request counts side by side, on above-threshold and whole-object read
shapes alike; its figures describe that fixture (a `MemoryStore`, and on the
cached rows a cache sized to hold the whole dataset), not striping in general.
Its rows put a number on the residual multiplier and show where it no longer
applies: each row carries reads per segment and bytes fetched over dataset
bytes, derived in the report rather than left to the reader. For a
block-predicate-free statement whose window contains every relevant segment
(the report's `SELECT ts, body FROM logs`, and the shape the whole-segment fast
path serves) those two figures are about 1
(the reads figure divides every accounted GET by the segment count, so the
resolve's one catalog probe lifts it slightly above 1: 1.03 on the 32-segment
fixture) and 1.0 at every partition count that fits inside the segment count,
on both read shapes and with or without a cache: object size does not gate
the fast path, so the plan phase is skipped
and each segment is read whole once, and there is nothing left for the cache to
absorb. The multiplier reappears only on the cache-wired row whose partition
count exceeds the segment count, which falls back to plan-then-stripe, and even
there only on the above-threshold read shape, since a whole-object stripe
coalesces onto the one `(0, object_size)` cache key.
`crates/ravel-query/tests/log_block_range.rs` pins the
above-threshold cached case exactly: on its 906,791-byte fixture, 2 partitions
and 8 partitions striping one segment both cost 6 store GETs (one probe, four
directory sections, one coalesced candidate run), and 8 concurrent cold
partitions cost the same 6.

The peak-memory consequence follows the same gate, with a second term above the
block-range threshold. Concurrently-held *decoded* memory is bounded by block
size times the number of partitions decoding at once, so only the cached
configuration raises that bound above the old
`min(target_partitions, segment_count)` one; an un-cached deployment's bound is
unchanged by ADR-0102. Raw bytes behave differently on the two read shapes: at
or below the threshold every partition shares one cached whole-object `Bytes`
(a cheap clone), while above it each partition holds only the regions its own
ranged read placed, so resident raw bytes are at most `n ×` the placed bytes
rather than `n × object_size`; with the cache wired, each region is offered to
the cache, and the ones it admits are shared by the partitions that read them
rather than copied per partition. The per-query
DataFusion pool enforces the decoded bound either
way: a partition count that would exceed the budget fails the query rather than
spilling (ADR-0013).

Two consequences an operator and a plan reader both see:

- **The scan declares no output ordering.**
  `RlogReader` emits a segment's records grouped by `stream_ref`, with `ts`
  ascending within a stream only when the object carries no sort descriptor
  (under one, ADR-2135, a stream's records are ordered by time bucket, then
  clustering key, then `ts`), never globally by `ts`, and a partition spans several segments, so a
  block-at-a-time scan cannot truthfully claim that order. `ORDER BY ts`
  returns correctly sorted results; the ordering comes from a `SortExec`
  DataFusion inserts above the scan, visible in a `ravel-cli sql explain` plan.
- **Projection reaches the reader.** The scan's output schema *is* DataFusion's
  requested projection; there is no `ProjectionExec` above it discarding
  columns the scan already decoded. The decoded column set is the projected
  columns, plus `ts`/`stream_ref` (always), plus every field a pushed content
  predicate names, plus every attribute key a pending erasure predicate names
  (ADR-0064). `read_block` decompresses and decodes only those columns' pages.
  Because `attrs` is one merged map column, a query that uses the whole map
  -- `SELECT *` included -- resolves to every dynamic column plus the
  `attrs_raw` overflow. A query that reads `attrs` only through literal
  subscripts (`attrs['k']`) decodes only those keys' columns plus `attrs_raw`
  when the `AttrsPerKeyProjection` rule applies: the rule rewrites the scan to
  one per-key column each, through `LogsScanExec::reproject_attr_keys`, for a
  single-scan plan with no pending erasure. Any other shape keeps the whole
  map.
  Skip-index, POSTINGS, and bloom pruning are unchanged: they read stored
  statistics, not decoded pages.

`LogsScanExec` publishes `pages_decoded` and `pages_skipped` per partition
alongside its block counters, so `ravel-cli sql explain --analyze` shows how
much of each block the projection avoided touching.

Two decode-time byte counters sit next to those page counts on the query's
`QueryAccounting` handle (ADR-0107 decision 4): `page_bytes_fetched`, the stored
(post-compression) bytes of every page present in the blocks a scan decoded,
regardless of the projection; and `page_bytes_decoded`, the stored bytes of only
the pages the `ColumnSelection` kept. `LogSegmentScan::finish` folds each scan's
`ScanStats` totals into the handle once, at exhaustion. Their gap is the
column-filtering waste: for an all-columns scan they are equal; for a
wide-schema, narrow-projection query `page_bytes_decoded` can be a small
fraction of `page_bytes_fetched`.

These are a decode-time measurement, a **different axis** from the wire bytes the
`page_fetch` span and `s3_bytes` record (and from `BlockRangeStats::
block_bytes_fetched`, the T1 block-range fetch counter above): they count stored
page bytes that a fetched block already holds, not bytes moved over the network.
Under version 4 (ADR-0699 decision 5) the projection IS the
fetch selection, so the wire counters shrink with it and the two axes move
together; the gap between them is then only the pruned-page holes coalescing
chose to fetch. Reading them together tells both stories in one place -- how
many bytes the fetch brought in, and how many of the bytes already resident
the decode actually needed.

On the predicate-free full-window whole-segment fast path (above), the two
axes never move together for a projection the fast path routes to the
whole-object read (a wide one; see "Which read shape each assigned segment
takes" above): it issues exactly one whole-object `GetRange::Full` GET per
segment, so `page_bytes_fetched` equals the object's full stored page bytes.
A narrow projection takes the ranged entry from inside the fast path, and the
two axes move together there exactly as they do on every other ranged read.
The paragraphs below describe the whole-object branch.

`page_bytes_decoded` narrows with the projection:
`scan_whole_accounted_with_tenant` threads the caller's `ColumnSelection`
into the same `decode_v4_block` page-level skip every other read path uses,
so a one-column scan (`SELECT ts, body FROM logs`, the report's own statement
shape) decodes only that column's pages on a version-4 object.
`narrow_projection_decodes_only_wanted_columns`
(`crates/ravel-query/src/log_fetcher.rs`) pins it: a one-column
projection over a 6-block, 8-column-per-block fixture decodes exactly 3
pages per block (`ts`, `stream_ref`, `body`) against 8 for
`ColumnSelection::all()` on the same object, and the difference matches
`pages_skipped` exactly. A user observes the effect in `pages_decoded` on
`ScanStats` (the per-partition page counters `ravel-cli sql explain
--analyze` prints), in `page_bytes_decoded` on the query's accounting, and in
reduced peak decode
memory, never in request count or wire bytes -- those stay exactly where the
fast path already put them. The
"one GET per segment" figure counts one logical `GetRange::Full` read; a warm
read cache serves it with zero store requests and zero wire bytes, as the
tracing section states.
Reachable from any predicate-free, fully-contained, narrow-projection
statement whose segments the fast path routes to the whole-object read, one
whose saving does not clear the request-cost break-even, typically a small
object. `SELECT ts, body FROM logs` is the
worked example below: two selected SQL columns, and the reader also decodes
the required `stream_ref`, which is why three pages per block survive and not
one. The same page-level narrowing applies unchanged on the ranged branch,
where it also shrinks the wire fetch.
Object size does not gate it: the fast path is chosen for a segment at or
below the block-range threshold too, as the request-count paragraph above
states.

The per-query DataFusion memory pool now bounds concurrently-held scan memory:
the reservation grows when a decoded block and the batch built from it are held
and shrinks as each is released. It is not a cumulative-output budget, and
raising it does not change how much a full-table scan holds at one instant.

This bounds decoded memory, not the raw bytes a whole-object fetch brings into
RAM. Per-block ranged reads are
`RlogRangeReader`'s territory (used by compaction) and are not on the SQL read
path.

#### TopK late materialization (ADR-0774)

Projection pushdown only helps a query that asks for few columns. A
`SELECT <wide projection> ... WHERE ... ORDER BY ... LIMIT k` asks for all of
them, and gets them for every row, to return `k`. On the ClickBench reference
tenant (100M rows, 8,424 objects, 105 typed attribute columns) that is the
difference between a query and a timeout:

| statement | before | expected after |
|---|---|---|
| `SELECT COUNT(*) FROM logs WHERE URL LIKE '%google%'` | 22.9 s | unchanged (the rule does not fire) |
| `SELECT ts, URL FROM logs WHERE URL LIKE '%google%' ORDER BY ts LIMIT 10` | 24.8 s | unchanged (projection already narrow) |
| `SELECT * FROM logs WHERE URL LIKE '%google%' ORDER BY ts LIMIT 10` (q24) | exceeds a 900 s deadline | within 1.5x of the two-column variant |

The first two bound the third: the count proves the scan and the substring
`LIKE` cost about 23 s, and the two-column ordered variant proves the sort adds
about 2 s. `prune=0`/`content=0` in that plan was not a missed block prune --
a substring `LIKE` is neither a block prune nor a bloom probe -- so every block
is a candidate and the scan decodes all 105 columns of every one of them before
the filter or the TopK sees a row. These figures predate the contains arm: a
declared `str` column such as `URL` now pushes `LIKE '%google%'` as a content
predicate (`content=1`), which drops rows inside each decoded block but still
prunes no block, so every block remains a candidate, and a statement that
takes the whole-segment fast path without the arm keeps it with the arm. The
whole difference is the 103
columns nobody looks at until ten rows have been chosen.

`TopKLateMaterialization` is a physical optimizer rule (installed by
`build_session` when `SqlConfig::late_materialization_extra_columns` is `Some`,
which it is by default at 8<!-- pin: const:sql.late_materialization_extra_columns -->) that splits such a plan in two. It fires only on a
`SortExec` that has a `fetch`, does not preserve partitioning, reaches a
`LogsScanExec` through nothing but filters and schema-preserving plumbing, and
projects more than the threshold's worth of columns beyond what its filter and
sort read. An aggregate or join in between, a sort with no fetch, an
already-narrow projection, and any RSEG or spans scan all leave the plan alone.

```text
LogsRowFetchExec: row_ref=__ravel_row_ref, restored_columns=41
  SortExec: TopK(fetch=10), expr=[ts@0 ASC NULLS LAST], preserve_partitioning=[false]
    FilterExec: like(body@1, %NEEDLE%)
      CooperativeExec
        LogsScanExec: partitions=1, content=0, prune=0, projection=[ts, body, __ravel_row_ref]
```

Both phases are visible in one `ravel-cli sql explain` plan. The first phase
is the scan line: the same TopK over the same filter, but over a scan
projecting only `ts` and `body` plus
`__ravel_row_ref`, a synthetic non-nullable `UInt64` column packing each row's
`(segment ordinal, surviving-block position, surviving-row position)` -- all
three cursor state the scan already holds, so nothing is decoded to produce
them. The second phase is `LogsRowFetchExec`: it groups the at-most-`k` surviving row
refs by block, re-opens exactly those blocks with the original column selection
through the same accounted fetch entry point the striped scan path uses, and
emits the rows in phase-1 order under the original schema. `restored_columns`
is that schema's width. No projection node above it drops the row ref, because
the fetch node's own output schema is the restored one; the rule runs under
DataFusion's `schema_check`, so that equality is asserted for every query.

The result is identical to the un-rewritten plan's, ties included: phase 1's
TopK is the same operator over the same rows in the same order, and phase 2
does not sort. What makes a row ref resolvable is that pruning never consults
the column selection, so both phases see the same surviving blocks in the same
order, and the object is immutable with the etag pinned across the read. The
rule declines under a pending selective erasure, where scan-layer exclusion
would shift surviving-row positions between the phases. It also declines when
the statement projects or filters on a declared body column: phase 2 builds its
rows from records, which do not say whether their object has the column.

What it costs is at most `k` logical block fetches (winners in one block
share a fetch); the object-store requests behind them depend on the fetch
path, as the next paragraph says. Those are accounted under the `fetch` entry
of `stats.phases`, apart from phase 1's `scan`, and
`LogsRowFetchExec` publishes `row_refs`, `blocks_fetched`, and
`segments_fetched` as metrics (`ravel-cli sql explain --analyze` prints them)
so a report can state phase 2's cost instead of inferring it. With a read
cache wired and an object below the
block-range threshold they land on the cache key phase 1 already admitted and
cost no request at all; with `--disable-cache` they are one GET each.

Requests and bytes do not say the same thing here. The fetch entry point phase
2 uses restricts the *decode* to the named block, not the byte fetch, which is
the query's ordinary fetch for that object: a whole-object GET at or below the
block-range threshold, and above it the version-4 coalesced ranges over the
fetch-side candidate set -- every block, for a query whose only predicate is a
residual the skip index cannot decide. So phase 2 moves up to `k` objects'
bytes, not `k` blocks'. Narrowing that is a ravel-query follow-up (ADR-0774
consequences).

`crates/ravel-sql/tests/logs_topk_late_materialization.rs` pins all of it: on
its 16-block, 41-column fixture phase 1 decodes 3 pages per block against the
single-phase plan's 39 over the same 16 blocks, and un-cached, a `k = 10`
statement moves 103,606 bytes in 14 GETs against a single pass's 29,645 in 4.

#### Ordered block skip for `ORDER BY ts [DESC] LIMIT k` (ADR-2677 decision 6)

A `SortExec` with a `fetch` (a TopK) publishes a dynamic filter that is
`true` until its heap holds `k` rows and a bound on `ts` after that, where
`t` is the `ts` of the heap's current worst row, and it only ever tightens:
`ts < t` for an ascending key, `ts > t` for a descending one, and with
further sort keys `ts < t OR (ts = t AND ...)` or `ts > t OR (ts = t AND
...)`. A nulls-first key adds `ts IS NULL OR` in front. DataFusion pushes
that filter to the scan during its post-optimization filter pushdown.
`LogsScanExec` keeps the first pushed dynamic filter whose leading term
bounds the bare `ts` column, and reports every filter unsupported, so the
TopK above stays the exact evaluator and no row is ever dropped by the
filter itself.

A kept filter does nothing until the `ConfirmTopKThreshold` physical
optimizer rule, which runs after every built-in rule, confirms it. The rule
collects the dynamic filter and leading sort key of every `SortExec` with a
`fetch`, and confirms the scan's filter only when its expression id is one
of them and that key is one whose filter bounds the scan's rows
(`confirmed_direction`); otherwise the scan drops it:

- `ts ASC NULLS LAST` (`ts < t`) is confirmed ascending: `t` is a ceiling.
- `ts DESC NULLS LAST` (`ts > t`) is confirmed descending: `t` is a floor.
- `ts DESC NULLS FIRST` (`ts IS NULL OR ts > t`), which is what a plain
  `ORDER BY ts DESC` gets, is confirmed descending because the logs `ts`
  column is non-nullable (`Field::new("ts", ..., false)` in
  `crates/ravel-sql/src/logs_schema.rs`), so no row the scan produces
  satisfies the null branch. The rule checks the scan's `ts` field and
  confirms nothing for this key over a nullable one.
- `ts ASC NULLS FIRST` (`ts IS NULL OR ts < t`) is not confirmed.

The filter itself does not say which operator published it or in which
direction: an `ASC NULLS FIRST` TopK, an aggregate's `min(ts)` bound, or a
hash join's build-side bounds can all lead with `ts`, and none of them is a
threshold this skip can serve. Such a scan orders and pipelines exactly as without
the filter: the fast path takes largest object first in a full drain, and
one wave of small objects ahead of the snapshot order when a limit can end
the scan early, with its open pipelining, and the planned route keeps
snapshot visit order without a
read cache, while with one (and no pushed fetch) it publishes in reverse
visit order on alternate executions (the "A repeated scan alternates its
publication direction" bullet under
[the striped route](#the-striped-route-directories-once-per-segment-row-groups-whole)).
The scan keeps only the first such filter, so when another operator's
filter reaches it ahead
of the TopK's, nothing is confirmed and nothing is skipped. A confirmed scan
shows `topk_threshold=ts ASC` or `topk_threshold=ts DESC` in a `ravel-cli
sql explain` plan, followed with a read cache by `overlap_depth=N`, the
figure the fast path's refusal reads (see "Predicate-free full-window logs
scan: request count" above). The scan only reads `t` off the confirmed filter's
current expression and uses it twice:

- Without a read cache wired, segments are visited in ascending
  `min_event_ts_ns` under an ascending TopK, or descending
  `max_event_ts_ns` under a descending one (ties by snapshot index in both),
  instead of snapshot order (dealt to partitions on the whole-segment fast
  path, queued as units otherwise), and a partition does not open a segment
  it owns whose `min_event_ts_ns` is strictly above a ceiling `t`, or whose
  `max_event_ts_ns` is strictly below a floor `t`. A row ref's segment
  ordinal is still the snapshot index. With a read cache wired, at any
  partition count, the order moves to row-group granularity instead:
  `global_order` orders every segment's groups by minimum or maximum as
  above and the unit queue hands the global deal's runs out in that order,
  as described under "Row-group runs are units, taken whole" above. Within
  a unit, blocks are drained in block order in both directions. Under a
  descending TopK each row group is its own unit, so a segment is opened
  once per surviving row group rather than once per dealt run: the trade
  that lets the floor rise inside the newest segment instead of after it
  (`descending_topk_floor_rises_inside_the_newest_segment`).
- When a partition takes a unit from the queue it reads `t` and does not
  open a unit whose `ts` pair `t` excludes, by the same strict comparison
  (ADR-5173 decision 1). The pair of a run of row groups is the least
  stored minimum and the greatest stored maximum of the blocks the run
  owns, read from the skip index's level-0 entries by each block's number
  in the object. A run with a block that has no entry, or an inverted one,
  has no pair and is not excluded under any bound. The pair of a unit that
  is a whole segment (an unplanned segment, a fast-path segment, or a
  planned segment without a read cache) is the segment's catalog span. A
  unit that is not opened is dropped, not handed back to the queue, and its
  rows count as consumed once. The take issues no GET for it. It undoes no
  read of the plan phase, which ran before the first take: the segment's
  tail sections, or the whole segment where the plan read that.
- Before decoding each block, the scan skips every block at the cursor
  whose skip-index minimum `ts` is strictly above a ceiling `t`, or whose
  skip-index maximum is strictly below a floor `t`. No column of a skipped
  block is fetched for decode or decoded. Each candidate is checked, not
  only up to the first survivor: several streams interleave in one
  segment, so block bounds are not ordered.

The rule is exact because, under a ceiling, a row with `ts > t` can never
enter the heap and every row of a skipped block or segment has `ts >= min >
t`; under a floor, a row with `ts < t` can never enter it and every skipped
row has `ts <= max < t`. The tie rule is the same in both directions: a
block or segment whose minimum (ascending) or maximum (descending) equals
`t` is read, since its rows can tie on `ts` and win on a second key
(`ORDER BY ts, x` or `ORDER BY ts DESC, x`). Before the heap is full the
filter is `true`, which bounds nothing, so nothing is skipped. Bounds that
are inverted (`min > max`) prove nothing and are never skipped on. A row
that arrives late lowers its segment's `min_event_ts_ns` or raises its
`max_event_ts_ns`, so the visit order reaches that segment early, not
last. Each partition reads the shared threshold on its
own, before each segment open and each block decode. The whole-segment
fast path's open pipelining (ADR-2414 decision A2) is off under a confirmed
threshold, because a pipelined open would fetch a segment before the
threshold that could skip it is read. The scan's `prefetch_share` metric is
the sum over its partitions of the opens each may have in flight: 1 per
partition under a confirmed threshold.

Nothing is skipped for `ASC NULLS FIRST` (its filter is never confirmed,
see above), a leading key other than the bare
`ts` column (a string key, an expression over `ts`), or the distributed
plan, whose coordinator answers the statement with a fetch on the merge of
the workers' sorted slices and so builds no TopK. Setting
`datafusion.optimizer.enable_topk_dynamic_filter_pushdown` to `false` turns
the skip off along with the filter.

A residual `FilterExec` between the TopK and the scan (a `WHERE x <> ''`
the scan cannot evaluate) coalesces its output up to
`datafusion.execution.batch_size` rows before the TopK sees any of it, so
the threshold appears only once that many rows have passed the filter. The
writer's default block holds 8192 <!-- pin: const:logseg.block_target_records --> records, the same as the default batch
size, so with the defaults a filtered TopK sees rows about once per block.

`TopKLateMaterialization` runs after DataFusion's filter pushdown, so it
hands its phase-1 TopK's filter to the narrow scan itself, under the same
setting, and the residual filters it rebuilds keep their batch size. The
block skip applies there too: a skipped block advances the scan's row-ref
cursor with it, so every phase-1 row ref still names the block phase 2
reopens.

`stats.pruning.blocksSkippedByThreshold` and
`segmentsSkippedByThreshold` report what was skipped, from the scan's
`blocks_skipped_by_threshold` and `segments_skipped_by_threshold`
counters. What a skipped segment still costs depends on the path. On the
whole-segment fast path it is never fetched, and its blocks are not in
`blocksTotal`. On the planned path (a block predicate, a `ts` bound that
cuts a segment, a pending erasure, fewer segments than partitions, or the
overlap-depth refusal of ADR-5173 decision 2) the
plan phase runs before any threshold exists: it reads the footer and
directories of every segment, and partition 0 records every planned
segment's blocks in `blocksTotal`. A skipped segment there still costs its
plan-time reads; the skip saves only what opening it for its blocks would
have read and decoded on top of those, and its blocks count in
`blocksTotal` without being scanned or counted in
`blocksSkippedByThreshold`. On the fast path, `blocksTotal -
blocksScanned` equals `blocksSkippedByThreshold` only while no segment
falls back from the columnar path to the row path for an `attrs_raw`
column: the fallback reopens the segment and decodes every block before
its cursor again, the skipped ones included, and `blocksScanned` counts
each decode, so it can exceed `blocksTotal`. On the striped path
`segmentsSkippedByThreshold` counts units: each run of row groups that was
not opened counts once, so a segment whose row groups are several units can
count several times. `blocksSkippedBeforeFetch` is the blocks those runs
own. `thresholdUnitsFetched` counts the planned units opened under the
confirmed threshold and `thresholdUnitsDecoded` those of them that decoded
at least one block. Their difference is the units opened that decoded
nothing: the threshold tightened between the unit's take and its first
decode and then excluded every block the unit owns
(`a_unit_fetched_and_then_excluded_is_counted_fetched_and_not_decoded`).
The three are
the scan's `blocks_skipped_before_fetch`, `threshold_units_fetched` and
`threshold_units_decoded` counters, and all three are 0 for a scan with no
confirmed threshold.
`crates/ravel-sql/tests/logs_topk_threshold_skip.rs` pins the answers
against the same statements with the skip off.
`crates/ravel-sql/tests/logs_topk_threshold_fetch.rs` records every GET
with its byte range: `a_unit_the_bound_excludes_is_never_fetched` pins the
exact GETs that follow a published bound, in both directions,
`threshold_fetch_returns_the_oracle_rows` the answers and the block
accounting at 1, 2 and 8 partitions, with each statement's exact
`blocks_skipped_before_fetch` and scan-phase GET count at one partition, and
`the_stats_surface_reports_the_three_threshold_counters` the three
figures on the stats a `SqlExecutor` returns. For the descending
direction, `crates/ravel-sql/src/logs_scan/threshold.rs` pins a fixture
whose `k`-th row ties on `ts` with the maximum of a block holding a row that
wins on the second key: that block is read, one block and one segment are
skipped on the fast path and on the planned route without a read cache, two
row-group units are not opened on the striped route, and the rows equal the
unpruned scan's
(`descending_topk_skips_blocks_with_ties_equal_to_unpruned`).
`services/ravel-server/tests/sql_topk_threshold_skip.rs` checks the same
through `POST /api/v1/sql`, against the fixture's own answer and the same
statement led by `observed_ts` (equal to `ts` there), which the skip does
not read.

#### Bounded top-k grouped aggregation

`BoundedTopKAggregate` is a physical optimizer rule (installed by
`build_session` when `SqlConfig::bounded_topk_max_limit` is `Some`) that stops
a `GROUP BY <high-cardinality key> ... ORDER BY <aggregate> LIMIT k` from
materialising one accumulator per distinct group to return `k` rows. It fires
only when every one of these holds: the plan is a single-stream `SortExec` with
a `fetch` at or below the configured limit, ordering by exactly one column;
every node between that sort and the aggregate is a coalesce, a repartition, a
cooperative wrapper, or a renaming projection (a `HAVING` filter refuses, since
it decides which groups reach the sort); the aggregate has exactly one group
key, no `FILTER` clause, and exactly one aggregate expression; that aggregate is
`max` under a descending sort or `min` under an ascending one; its input type
is not floating point; and its input is a plain column that the input schema
marks non-nullable. Under those conditions the aggregate is rebuilt with
DataFusion's `LimitOptions`, which executes it as a bounded priority map of `k`
groups. Outside them the plan is byte-identical to the one the uninstalled rule
produces, which `crates/ravel-sql/tests/bounded_topk_aggregate.rs` asserts for
every conjunct by comparing the rendered physical plans rather than the answers.

The rule is exact, and the gate is what makes it exact. A `max`/`min` group's
result is the extreme of independently contributed row values, so the priority
map drops a group only when its best value so far loses to the current k-th
best, and that k-th best only tightens; a group whose true extreme beats the
final k-th therefore beat every earlier threshold too, was admitted the moment
that value arrived, and carries exactly that value. `count` and `sum` do NOT get
this treatment even though they are monotone non-decreasing, because
monotonicity makes a running value a *lower* bound on the final one and pruning
needs an upper bound: `ORDER BY count(*) DESC LIMIT 1` over the row sequence
`A, B, B, B` would evict `B` three times at a running count of 1 and answer `A`
with 1 instead of `B` with 3. The float exclusion keeps the answer provably
ravel's: the priority map's heap orders floats with `total_cmp`, the same
comparison ADR-0023 mandates, but its worse-than pre-check compares with
`PartialOrd` instead, so whether `-0.0` against `0.0` and NaN payloads end up
ordered the way ADR-0023 requires is not something this rule can prove.
DataFusion's own `TopKAggregation` rule, which admits float input (and an
unbounded `LIMIT`), defaults on and is turned off in `session_config` for
exactly this reason.

The ordering-input nullability conjunct closes a separate hole: DataFusion's
priority map never admits a group whose ordering value is NULL, so under the
default `NULLS FIRST` such a group belongs first in the unbounded answer, and
under `NULLS LAST` it still belongs whenever fewer than `k` non-null groups
exist. A plain column the input schema marks non-nullable is the only input
this rule can prove the map's NULL-blind admission exact for. Every typed
attribute column is nullable by construction
(`crates/ravel-sql/src/logs_schema.rs`), so today the conjunct only admits a
fixed column such as `ts`, `severity_num`, or `flags`; widening it to a typed
attribute column needs a statistics-derived proof that the column holds no
NULLs, which is a separate change. At a tie on the k-th value the bounded map
keeps the later-arriving group, and the unbounded sort's own tie-break is
arrival-order dependent too; SQL leaves that order unspecified.

On the test fixture (200,000 distinct keys, `ORDER BY max(ts) DESC LIMIT 10`)
`peakIntermediateBytes` is 1,706,120 with the rule installed against 9,438,720
without it. Across a tenfold increase in distinct keys the rule-off figure grows
8.26x and the rule-on figure 1.62x, and the residual growth on the rule-on side
is the scan's own batches rather than aggregate state. The statement orders by
`ts`, a fixed non-nullable column, rather than a typed attribute column: a
typed attribute column is always nullable and the ordering-input conjunct
above refuses it regardless of whether any row's value is actually NULL.

Both gaps ADR-0033 recorded are now closed. Both were deliberate, not
oversights.

1. ~~**`attrs['k']` subscript planning is not wired.**~~ **Closed.** This
   crate's DataFusion is built with `features = ["sql"]` only, so no
   nested-expression `ExprPlanner` (`GetFieldAccess`/`NamedStructField`) came
   registered, and the `attrs['k']` subscript failed query planning with a
   loud `GetFieldAccess not supported` error. `map_field_planner.rs` now
   registers a hand-written `ExprPlanner` for the map-field case, so
   `attrs['k'] = 'v'` plans and answers. Enabling DataFusion's `nested_expressions`
   feature would have done the same thing at the cost of a much larger
   dependency surface for one expression form.

   The planner is registered in `session.rs`'s logs session and covered end to
   end at the HTTP boundary
   (`services/ravel-server/tests/sql_endpoint.rs::a_logs_attrs_subscript_query_succeeds_over_http`),
   not only against a session the crate's own tests build. Gap 2 below is
   what remains, and it is about pruning, not planning.
2. **A stream-attribute equality prunes through a prune-only channel.**
   `attrs` merges resource, scope, and per-record attributes. On a key
   collision the record wins. A stream-level (STREAM_DIR) match therefore
   cannot prune the equality: it would drop a record whose match lives only in
   its per-record attributes, and no residual restores a dropped record. The
   reader's per-record `Equals` reads a record's own column and `attrs_raw`
   overflow only. It never reads the resource or scope blob. So it matches a
   strict subset of the merged equality. To evaluate it as the reader's exact
   per-row filter drops every resource-only match.

   ADR-0049 closes the gap in two layers. Layer 1 is the index: a version 2
   POSTINGS section prunes blocks exactly on an indexed attribute value in the
   merged view (resource, scope, and per-record attributes, the record winning
   on a key collision) -- the same view `attrs` exposes. Layer 2 is a
   prune-only channel: `extract_logs` sends `attrs['k'] = 'v'` to
   `LogsPushdown::prune`, and `RlogReader::scan_pruned` applies that channel to
   POSTINGS block pruning alone. The channel never feeds the per-row filter. If
   the POSTINGS index does not cover a field, the channel prunes nothing, so it
   stays widen-only (ADR-0013). DataFusion's `Inexact` residual still evaluates
   the equality exactly over the merged `attrs` column. The prune changes which
   blocks the fetch reads. It does not change which rows the query returns.

   Version 1 (the description below applies to version 1 objects only) indexed
   the per-record layer only. For those objects the channel declines one arm: a
   key that also appears at resource or scope level anywhere in the object. One
   record carrying a key per-record makes it an indexed column for the whole
   object, including for records whose value for that key lives in their
   resource blob. Those records are in no version-1 posting list, so probing
   the term would prune their block away. An exact index over one layer cannot
   prune a query over the union of two, so the reader declines to prune that
   key on a version 1 object and the residual does the work alone. Declining is
   widen-only; pruning wrongly is not.

   That exclusion cost the common case on version 1. `service.name` is a
   resource attribute in ordinary OTLP, so a version 1 object holding it that
   way prunes nothing for it. Version 2 removes the cost by indexing the merged
   view, so a merged-view prune on such a key is sound and applied directly; the
   exclusion is kept for version 1 objects, which are not rewritten. The move to
   the merged view is the ADR-0049 amendment, a change
   to the POSTINGS grammar version only, not the trailer version.

   `ravel_query::LogQuery` carries a `prune` field (with
   a `with_prune` builder) that the fetch hands to `RlogReader::scan_pruned`,
   and `LogsScanExec` fills it from `LogsPushdown::prune`. A live
   `SELECT ... FROM logs WHERE attrs['k'] = 'v'` prunes blocks through
   POSTINGS. A `LogQuery` with an empty `prune` prunes nothing through it.

   What an operator sees change is cost, not answers. `LogsScanExec` publishes
   `blocks_total`, `blocks_scanned`, `blocks_pruned_by_postings` and
   `blocks_pruned_without_trace_id` (blocks a `trace_id IS NOT NULL` conjunct
   dropped) per
   partition, so `ravel-cli sql explain --analyze` shows whether a query
   pruned; a selective equality on an indexed key reads a fraction of the
   blocks it read before, and
   returns the same rows. A key the object does not index reports
   `blocks_pruned_by_postings=0` and reads everything, which is the widen-only
   fallback, not a failure.

#### Bounded groups for an unordered GROUP BY ... LIMIT (ADR-3985)

`FirstGroupsLimit` is a physical optimizer rule (installed by `build_session`
right after `BoundedTopKAggregate` when `SqlConfig::bounded_groups_max_limit`
is above 0; the default is 1024 <!-- pin: const:sql.bounded_groups_max_limit --> and ravel-server has no flag for it) that
stops a `GROUP BY ... LIMIT n` with no `ORDER BY` from building every group
in its final aggregate to return `n` rows. It places a `FirstGroupsExec`,
shown by `EXPLAIN` as `FirstGroupsExec: n=<bound>`, as the direct child of a
final-stage `AggregateExec` (`FinalPartitioned`, `Final`, `Single` or
`SinglePartitioned`) when every one of these holds: the aggregate's output
reaches a `GlobalLimitExec`, a `LocalLimitExec` or a `CoalescePartitionsExec`
with a fetch through nothing but projections, cooperative wrappers,
fetch-less coalesces and `CompactSlicesExec` nodes with no TopK pre-filter
(so a sort, a `HAVING` filter, a window, a join or a union between them
refuses); the aggregate has at least one aggregate expression, one grouping
set with no null mask or grouping id, no limit of its own and unordered
input; and the bound, `n + s` for `OFFSET s LIMIT n`, is between 1 and the
configured ceiling. A `GROUP BY` with no aggregate expression is left to
DataFusion's `LimitedDistinctAggregation`.

Per output partition the exec interns each input batch's group keys in a
DataFusion `GroupValues` built over the aggregate's own group schema, so
NULL keys and out-of-line `Utf8View` strings group exactly as the aggregate
groups them, and passes on only the rows of the first `bound` groups it has
seen. When its table grows past `bound` groups it keeps the first `bound` and
rebuilds, and it charges the table to the query pool under its own
`FirstGroups[<partition>]` consumer. It reads its input to the end.

The answer is exact because the exec sits above the hash exchange: the final
aggregate's input distribution sends every partial state of a group to the
one partition that owns it, so a group the exec keeps reaches the aggregate
with every one of its rows, and a group it drops reaches it with none. SQL
leaves unspecified which `n` groups an unordered `LIMIT` returns, so the
groups returned can differ from the rule-off plan's; their aggregates cannot.
`crates/ravel-sql/tests/first_groups.rs` pins the counts and sums per
returned group against a filter placed below the exchange and against a soft
limit that stops reading after `n` groups, both of which return short
counts.

On its fixture of 1,000,000 distinct `(Int64, Utf8View)` groups over 8
partitions with `LIMIT 10`, the query pool's charged peak was 9.7 to 18.1 MB
with the rule and 81 to 93 MB with `bounded_groups_max_limit = 0` across
executor and CI runs, and the aggregate envelopes peaked at 1.6 to 7.86 MB
against 81 to 162 MB. The charged peak with the rule varies with how much
the hash exchange buffers; the aggregate envelope is the part the rule
bounds. An ordered top-k
by `count` or `sum` (`ORDER BY count(*) DESC LIMIT k`) is not bounded by this
rule or by `BoundedTopKAggregate`, still builds every group, and keeps the
ADR-0954 refusal-retry.

#### Bounded keys for GROUP BY ... ORDER BY group key LIMIT (ADR-4002)

`TopKeysAggregateLimit` is a physical optimizer rule (installed by
`build_session` right after `FirstGroupsLimit` when
`SqlConfig::bounded_top_keys_max_limit` is above 0; the default is 1024 <!-- pin: const:sql.bounded_top_keys_max_limit --> and
ravel-server has no flag for it) that stops a `GROUP BY ... ORDER BY <group
key> LIMIT n` from building every group in its final aggregate to return `n`
rows. It replaces a final-stage `AggregateExec` (`FinalPartitioned`, `Final`,
`Single` or `SinglePartitioned`) with a `TopKeysAggregateExec`, shown by
`EXPLAIN` as `TopKeysAggregateExec: n=<bound>`, when every one of these
holds:

- a `SortExec` with a fetch and no preserved partitioning reads the aggregate
  through nothing but projections, cooperative wrappers and coalesces, none of
  them with a fetch of its own. A subquery's `LIMIT` or `OFFSET` between them
  refuses, since its skip could drop kept keys, and so does a `HAVING`
  filter;
- the bound, `n + s` for `OFFSET s LIMIT n`, is between 1 and the configured
  ceiling;
- every sort expression is deterministic, is not a float, and reads only
  group-key columns that are not floats. Columns are resolved through each
  projection by position, not by name, so an aggregate output aliased to a
  key's name does not pass for the key. A key, several keys, a prefix of the
  keys and a function of keys such as `date_trunc('hour', m)` qualify, and so
  do the two-term sort and the `__ravel_tiebreak_*` projection of the
  tie-order rewrite;
- the aggregate has one grouping set with no null mask or grouping id, no
  limit of its own, unordered input, and at least one aggregate expression,
  each with a `GroupsAccumulator`, no `ORDER BY`, no `FILTER`, and either no
  float state field or a float state on the allowlist below, and its input is
  not a `FirstGroupsExec`.

An `ORDER BY` on an aggregate stays with `BoundedTopKAggregate`, an
aggregate with a float state off the allowlist, such as a float `sum`, keeps
the stock plan, and any refused statement keeps the ADR-0954 refusal-retry.
Non-distinct `avg` over a `Float64` or `Float32` column is admitted.

Per output partition the exec interns each input batch's group keys in a
DataFusion `GroupValues` built over the aggregate's own group schema and
merges the partial states (or, in the single modes, updates from the rows)
into one `GroupsAccumulator` per aggregate expression. It encodes each key's
sort value as an arrow row with the sort's own options. Once the table holds
`2n` groups or more it ranks them by sort row and then by group index,
keeps the first `n`, rebuilds the table and fresh accumulators from them
with the kept keys at indexes 0 to `n - 1` in rank order, and from then on
drops input rows whose sort row comes after the worst kept key's. Rows tied
with that key pass. At end of input it evaluates every group, applies the
same cut once and emits at most `n` rows. `EXPLAIN ANALYZE` reports
`rebuilds`, `evictions`, `dropped_rows` and `interned_at_threshold`, the
groups interned after a rebuild whose sort row equals the threshold; every
evicted key that is seen again is among them, since its rows pass only on a
tie. The table, the accumulators and each rebuild's transient
copies are charged to the query pool under the exec's own `TopKeys[<partition>]`
consumer, one to one; a refused grow fails the query with
`ResourcesExhausted`, and nothing spills.

The answer is exact because a group's sort value depends only on its key and
the final stage's distribution gives each partition every partial state of
the keys it owns: a key the exec evicts already has `n` kept keys ranked
ahead of it, and if it is seen again it re-enters with a group index above
every kept key's, so it stays behind them at every later cut and is absent
from the output rather than partial. `crates/ravel-sql/tests/top_keys.rs`
pins every returned group against the rule-off plan, under ascending,
descending and shuffled arrival, with ties at the `n`-th key, an evicted key
seen again, NULL keys first and last, and `OFFSET`, in all four modes. The
aggregates it covers are `count(*)`, `count`, `sum`, `avg`, `min` and `max`
over integer columns, and non-distinct `avg` over float columns, with
non-float keys. The float `avg` is covered in three plan shapes, not four:
`FinalPartitioned` over 8 partitions, each holding its keys ascending under
`ORDER BY ... DESC`, in the exact-typed session; and, in the session
production gives a float `avg` (not exact-typed, ADR-0094), `Final` over a
`CoalescePartitionsExec` with the partial stage passing rows on as their own
states, and `Single` on one partition. Those two read one fixed arrival
order: the first rows of an order-sensitive group (`1e16`, `1.0`, `-1e16`)
and of a `-0.0`-only group, then 199 keys descending, adversarial for
`ORDER BY k`, then the next rows of both groups, so both are held across a
rebuild and receive rows after it. `SinglePartitioned` and shuffled arrival
are not covered for the float `avg`. Among keys tied on the sort, which ones
are returned follows arrival order, which SQL leaves unspecified, and under
the tie-order rewrite the sort is total on the keys. Float keys are
refused because `GroupValues` folds -0.0 into +0.0 while the row encoding
orders them apart. A rebuild merges each kept state into a fresh
accumulator, so a float state is admitted only when that merge returns it bit
for bit (ADR-4002, float-state allowlist amendment). Ravel's sequential-fold
`avg`, state `[Float64 sum, Int64 count]`, qualifies: a fresh group holds no
sum, and merging copies the incoming sum rather than adding it to a seed, so
-0.0, NaN payloads, infinities and subnormals survive. The match is on the
function's implementation type, its argument type and its state layout: a
same-named `avg` with the same state layout and a 0.0-seeded sum stays
refused on its implementation type, and DataFusion's own `avg`, state
`[UInt64 count, Float64 sum]`, on its layout. A float `sum`
starts each group at 0.0, and `0.0 + -0.0` is +0.0, so it stays refused.
`the_identity_merge_is_bit_exact_for_admitted_float_states`,
`an_admitted_float_aggregate_is_exact_through_rebuilds`,
`a_float_avg_is_exact_through_rebuilds_in_the_final_and_single_modes`,
`a_float_state_that_is_not_an_identity_stays_refused`,
`a_same_named_avg_with_another_accumulator_stays_refused` and
`a_same_named_avg_with_a_matching_state_layout_stays_refused` pin this.

On its fixture of 1,000,000 distinct `Int64` keys over 8 partitions with
`ORDER BY k LIMIT 10`, keys arriving in the worst order or shuffled, the
query pool's charged peak measured 4.1 to 8.9 MB with the rule and 60 to 71
MB with `bounded_top_keys_max_limit = 0`. The test asserts below 32 MiB with
the rule, about twice the largest figure because the hash exchange's buffers
vary with scheduling, and above 32 MiB without it. The memory envelope
measured 4.7 to 6.2 MB with the rule and 107 to 134 MB without it, asserted
below 16 MiB and above 32 MiB. Each `TopKeys[`
consumer's own peak measured 0.9 to 1.0 MB, and the test asserts it below
`(2n + batch size) × 256` bytes, 2,102,272 at the default batch of 8192<!-- pin-allow: not a default of this system: DataFusion, its batch_size -->:
the exec holds at most `2n` groups plus one batch's keys. The partial stage
and the exchange still carry every group.

#### Bucketed final aggregation (ADR-3565)

`SqlConfig::bucketed_final_aggregation` (`--sql-bucketed-final-aggregation` on
ravel-server, off by default) replaces a `FinalPartitioned` hash aggregate with
`BucketedFinalAggregateExec` when every group key is an integer, date, time,
timestamp or interval column, every aggregate's state is integer, temporal or
`Decimal128` (never float), and the aggregate has no limit, input ordering or
grouping sets. The rule runs after the bounded top-k rule and before the
compact-slices rule; `SinglePartitioned` and `Final` aggregates are left alone.
Because the compact-slices rule wraps only `AggregateExec`, a qualifying
aggregate under this switch gets neither half of that rule: the slice
compaction, which the exec's owned output batches make redundant, and the
TopK pre-filter, which the per-bucket top-k described below replaces inside
the exec.
Each partition first aggregates into one table, as the stock final does. When
the table reaches the engage threshold (65,536 groups by default) the partition
routes the table's state and every later input row into 2^bits hash buckets (64
by default), hashed with a seed and bit range independent of the repartition
exchange. Once input ends it aggregates, emits and frees one bucket at a time.
The partition's peak is therefore one bucket's table plus every routed row
still buffered (one slot per input row, keys and state, no dedup until its
bucket is aggregated) plus up to one chunk of slack per bucket per column; it
is lower than the stock final's only when the routed rows are close to the
group count, as on unique keys, not when many partial rows reach the final per
group. Memory is
charged one to one to a `BucketedFinalAggregate[p]` consumer per partition, with
no reserve-ahead factor; a refused grow fails the query with
`ResourcesExhausted` naming that consumer, and nothing spills. `EXPLAIN ANALYZE`
reports `engaged`, `routed_rows` and `buckets_non_empty`. Answers match the
stock final; output row order can differ.

When `--sql-bucketed-final-aggregation` is on and a sort with a fetch sits above
a converted final aggregate, `BucketedFinalAggregateExec` keeps that TopK and
cuts each bucket's output to its own top k before emitting it. The sort may
reach the aggregate through projections that pass its keys as bare columns and
through a coalesce without a fetch. The cut is exact for the same reason as the
CompactSlices TopK pre-filter: a bucket's groups are complete when it is
evaluated, so any row outside its bucket's top k already has k rows ahead of it
bound for the same TopK. With 64 buckets, the sort above therefore reads at most
64 × k rows per engaged partition instead of every group. A partition that
stayed below the engage threshold emits its single table uncut. `EXPLAIN` shows
the ordering and k as `topk=[...], k=N` on the exec's line, and `EXPLAIN
ANALYZE` reports the rows cut as `topk_rows_dropped`. When the k-th value is
tied, which tied rows survive can differ from the stock plan, as SQL allows. The
cut does not lower peak memory, because each bucket's table is charged in full
before its output is cut, and the evaluated bucket batch and its sort indices
are held uncharged for the duration of the cut, at most one bucket's evaluated
output per partition; sizing a ceiling from the one-to-one charging sentence
above leaves that transient out.

#### The decoded column-block cache (ADR-3326)

`--decoded-cache-max-bytes` (default 0 bytes<!-- pin: server:--decoded-cache-max-bytes -->, off) sizes a process-wide cache of
decoded RLOG columns, `ravel_logseg::decoded_cache::DecodedColumnCache`. At
`0` no cache is built and every response and counter is what it is without
the flag.

- Key: tenant hash, object content hash, block index, column id, and a layout
  tag. A hit clones the entry's `Arc`s; no column data is copied.
- Only the columnar path reads or fills it, and only from a whole-block
  decode: a hit removes the column from the decode's wanted set, and the
  columns the decode did produce are offered afterwards. The row exits
  neither read nor fill it: the record exit (`next_block`, used by
  `fetch_block` and `next_block_on_gate`) and the row-block exit
  (`next_row_block` and `next_row_block_on_gate`, which the logs SQL row
  path and every scan with a pending erasure decode through). A column deferred
  for a `Contains` arm is never looked up or offered, unless the scan fits
  the cache (next item)
  (`decoded_cache_never_serves_the_contains_column_when_the_scan_does_not_fit`
  in `crates/ravel-sql/tests/logs_decoded_cache.rs`).
- Serve if it fits (ADR-3326, serve-if-fits amendment): a scan with a
  `Contains` arm also looks up and offers its deferred columns when its plan
  pass estimates the scan's whole decoded set at most 0.95 of the cap. The
  verdict is made once per scan, in the plan pass every partition awaits
  (`compute_plan_counts` in `crates/ravel-sql/src/logs_scan/plan.rs`), and
  `BlockScan::decode_block` reads it once per block. The estimate
  (`SegmentDirectories::decoded_set_estimate`) is summed over every
  projected column of every block the plan publishes, from PAGE_DIR page
  lengths before compression and SKIP_IDX row counts: exact for fixed-width
  columns, close for plain strings and per-block dictionaries, and an upper
  bound for a row group dictionary, which it charges whole to each block
  (`the_decoded_set_estimate_matches_heap_bytes_per_kind` in
  `crates/ravel-logseg/src/reader.rs`). A scan that leaves a sub-bound
  segment unplanned does not fit
  (`a_scan_that_skips_sub_bound_plans_is_withheld`), a limited scan among them
  (`a_limited_scan_that_skips_sub_bound_plans_is_withheld`). The whole-segment
  fast path runs no plan pass, so it makes the same estimate and verdict
  itself, once per scan before any partition opens a segment, from each
  relevant segment's directories read once through the read cache and
  charged to the plan phase (`compute_fast_path_verdict` in
  `crates/ravel-sql/src/logs_scan/plan.rs`;
  `a_fitting_contains_scan_on_the_whole_segment_fast_path_is_served`,
  `an_over_cap_contains_scan_on_the_whole_segment_fast_path_is_not_served`,
  `the_fast_path_verdict_reads_directories_once_per_segment_cold_and_nothing_hot`).
  The exception is a scan under a filter that carries a `LIMIT`, with no
  `ORDER BY ... LIMIT` above it: the planner gives that scan a limit hint,
  which never truncates its output, and its partitions open their segments
  without the verdict, so the plan phase reads no directory and the deferred
  columns are not served
  (`a_like_limit_scan_skips_the_verdict_and_a_topk_keeps_it`,
  `the_hint_does_not_truncate_a_scan_whose_filter_drops_most_rows`,
  `a_topk_or_an_aggregate_above_the_scan_keeps_the_verdict`).
  The fast path memoises each segment's estimate on the decoded cache per
  tenant, object and projection, so its hot verdict does no directory read
  (`the_fast_path_verdict_reads_directories_once_per_segment_cold_and_nothing_hot`,
  `the_fast_path_estimate_memo_is_keyed_by_projection`). The plan pass uses the
  same memo for a segment it keeps every block of
  (`a_second_plan_pass_takes_whole_object_estimates_from_the_memo`) and reads
  that segment's directories all the same, since the scan needs them. The
  estimate of a segment it keeps only some blocks of is computed on each run
  and not memoised (`a_skip_index_subset_is_estimated_without_the_memo`,
  `a_key_idx_subset_is_estimated_without_the_memo`).
  In a scan
  that fits, a hit serves the deferred column, and a miss the cache will
  admit is decoded validated and offered before the survivor narrowing, so
  the entry holds the whole column and only the block's copy is narrowed
  (`a_contains_deferred_column_is_served_whole_when_the_scan_fits`). `offer`
  refuses a dictionary whose entries were not validated
  (`offer_refuses_an_unvalidated_dictionary`), so a later scan without the
  arm reads a served column exactly
  (`a_column_cached_by_a_contains_scan_serves_a_later_scan_exactly`).
- Admission: an `Interactive` statement admits on first decode. Every other
  intent (`BulkScan`, `Maintenance`) admits on the second touch, through a
  ghost list of keys spanning the cap in bytes. Eviction is CLOCK, weighted
  by entry bytes.
- Age: an entry older than `ravel-cache`'s `DEFAULT_MAX_ENTRY_AGE_NS` (23 h)
  is dropped at its first access after expiry, and an hourly sweep
  (`DEFAULT_SWEEP_INTERVAL_NS`) drops the rest. The clock is injected.
- Memory: each entry holds a reservation on the process memory budget. The
  reservation is taken by an atomic check-and-reserve that keeps
  `max(1 GiB, 5% of the limit)` unreserved with the memory gate open, and it
  lives in a cell that the entry, its string column and every Arrow buffer
  over that column's bytes hold (`ReservationCell`), so it is released when
  the last of them drops, not when the index lets go of the entry
  (`the_reservation_is_released_by_the_last_handle_not_by_eviction` in
  `crates/ravel-logseg/src/decoded_cache.rs`;
  `an_arrow_array_is_the_last_holder_of_an_evicted_entrys_reservation` in
  `crates/ravel-sql/src/logs_scan/batch.rs`). A scan holds the entries it
  was served, and its own resident charge excludes them, so a cached column
  is charged once, to the process budget. The per-query and per-tenant
  ceilings (`--sql-max-query-bytes`, `--sql-tenant-max-bytes`) do not count
  served columns (ADR-3326, tenant-ceiling amendment). When the budget refuses a reservation, the cache's
  registered evictor frees the shortfall plus the same margin from entries
  nothing outside the cache holds: no scan holds the entry, nothing beyond
  the entry holds the column object that carries its reservation cell
  (`pressure_eviction_counts_an_entry_whose_column_is_held_outside_as_held`;
  a block's own dictionary is freed once the scan has left its block,
  `a_block_dictionary_is_freed_by_pressure_once_the_scan_moves_on`), and
  no batch holds a buffer of its column's values array (next item;
  `pressure_eviction_counts_an_entry_whose_memo_is_held_outside_as_held`),
  and the reservation is retried once; `reserve_best_effort`
  never evicts. Each pressure pass logs one INFO line, and a refusal that
  stands logs WARN. The cache evicts to fit the cap before it reserves, so a
  full cache swaps one entry for another rather than needing room for both.
  The server warns at startup when the cap is nonzero and the budget limit is
  below twice the margin, since admission then rarely succeeds, and when the
  cap plus the margin exceeds the limit, since the cache then cannot fill to
  its cap without eating into the margin.
- Shared string values (ADR-3326, the 2026-10-31 amendment on an Arrow
  values array kept with each cached string column, here the values-memo
  amendment): a
  cached plain `Str` column whose text the decode validated, and a block's
  own dictionary built validated, keep one Arrow `StringArray` in a memo
  slot, built once over the column's own buffers with safe constructors
  (`build_str_memo` in `crates/ravel-sql/src/logs_scan/batch.rs`). A hit
  then copies none of the column's string bytes into its values array; the
  array's buffers are the entry's (the "values share the memo's buffer"
  assertion): a served or just-admitted plain column
  that no filter narrowed, with a single-typed key and every row present,
  takes identity keys and the memo's buffers instead of the per-row loop,
  and a dictionary takes the memo instead of a per-scan copy. Either result
  is byte-identical to the loop
  (`memo_str_block_is_byte_identical_to_the_loop`). A block's own dictionary
  that no filter narrowed, with a single-typed key, every row present and no
  NULL (non-UTF-8) entry, also shares its keys with the cache entry instead
  of reading one key per row, with the same keys as the loop (same test; the
  key path runs only on such a block,
  `the_dictionary_key_path_runs_only_on_an_all_valid_fully_present_block`),
  and a batch holding only those keys keeps the entry held and its bytes
  reserved (`a_batch_holding_only_the_shared_keys_keeps_the_entry_held`).
  Each scan holds its own
  `Arc` over a clone of the memo and charges its layout bytes. For a plain
  column the charge is released once no batch of that scan holds the
  array. For a dictionary it stays while the cache entry holds the
  dictionary, as a dictionary's values have always stayed while the
  dictionary is alive, and is released once the batches, the blocks and
  the cache are all gone
  (`str_values_releases_a_memo_arrays_charge_once_no_batch_holds_it`, both
  cases). The scan takes nothing from `strDictValuesBuilt`. `offer` charges such a column
  `VALUES_MEMO_BYTES` (576) beyond its `heap_bytes` for the memo
  (`the_entry_charge_includes_the_memo_constant`). The figure is measured
  through ravel-sql's own memo build: one memo fill leaves 432 heap bytes
  live for a plain `Text` column or a `Text` dictionary, 568 for a `Text`
  dictionary whose keys buffer the key path has also built, and 560 for a
  `Mixed` dictionary, which the key path refuses, and the constant is the
  largest rounded up to a multiple of 16
  (`values_memo_charge_covers_the_measured_memo_and_no_more` in
  `crates/ravel-sql/tests/memo_overhead_alloc_pin.rs`). Every other column, and
  a row group dictionary, keeps the per-scan build.
- Known under-count: a dictionary column's entry is charged its share of the
  dictionary but can keep the whole dictionary alive. An Arrow buffer over
  an entry's bytes is not under-counted: it holds the entry's reservation
  (`an_arrow_array_is_the_last_holder_of_an_evicted_entrys_reservation`).
- Known over-count: an `i64` column-reference column and its target are
  charged separately when both are cached.

When the cap is nonzero each SQL response's `stats` carries `decodedCache`
once per statement: `hits`, `misses`, `admissions`, `evictions`, `ghostHits`,
`marginSkips`, `filledCellRefusals`, `pressureEvictions`,
`pressureFreedBytes`, `residentBytes`, `deferredServed`,
`deferredSetEstimateBytes`, and `deferredSetEstimatePartial`.
`filledCellRefusals` counts offers refused because the column already
carries a filled reservation cell: it was admitted concurrently under
another key, or its entry was evicted (by the cap or the age bound) while
something outside the cache still held the column
(`an_offer_of_a_column_with_a_filled_cell_is_refused_and_counted` in
`crates/ravel-logseg/src/decoded_cache.rs`). `deferredSetEstimateBytes` is
the plan-time decoded-set estimate, summed over the statement's scans with
a `Contains` arm, and is present when such a scan ran its plan pass or took
the whole-segment fast path. On the fast path the estimate stops once its
running sum passes 0.95 of the cap; then `deferredSetEstimatePartial` is
`true` and `deferredSetEstimateBytes` is a lower bound of the decoded set.
The key is absent otherwise
(`an_over_cap_fast_path_verdict_stops_reading_once_past_the_threshold` in
`crates/ravel-sql/tests/logs_decoded_cache.rs`). A scan that carries a
limit hint (a `LIKE` filter with a `LIMIT` and no `ORDER BY ... LIMIT` above
it) makes no verdict, so the key is absent for it
(`a_like_limit_scan_skips_the_verdict_and_a_topk_keeps_it`).
`deferredServed` is true when a scan of the statement serves its deferred
columns, and false otherwise (`decoded_cache_json` in
`crates/ravel-sql/src/stats_json.rs`;
`decoded_cache_stats_appear_once_when_enabled_and_never_at_zero` in
`services/ravel-server/tests/sql_decoded_cache_e2e.rs`).
`/metrics` publishes `ravel_decoded_cache_resident_bytes`, `_max_bytes` and
`_entries` as gauges and `_hits_total`, `_misses_total`, `_admissions_total`,
`_evictions_total`, `_ghost_hits_total`, `_margin_skips_total`,
`_pressure_evictions_total` and `_expired_drops_total` as counters (eight);
none of these families appears at `0`.

## SQL over spans (the `spans` table, ADR-0045)

`POST /api/v1/sql` serves `spans` (`Signal::Spans`) alongside `samples` and
`logs`, and alongside the `alerts` and `audit` tables the next section covers.
It follows the same table dispatch the logs table established. `SqlExecutor`
decides the tables from the `FROM` clause before planning, resolves one
snapshot for each signal named, and registers exactly those tables in the
per-query `SessionContext`. A query that also names another signal table runs
on the HTTP endpoint on the terms of
[Statements over several signal tables](#statements-over-several-signal-tables-adr-2904).
A CTE named `spans` is a query-local name, not a base-table reference.

The operator-facing walkthrough, with worked queries, is
[docs/guides/traces.md](guides/traces.md). This section is the reference: the
exact schema, the exact pushdown, and which predicate prunes where.

Schema (fixed columns plus one map, `crates/ravel-sql/src/spans_schema.rs`):

- `trace_id`: `FixedSizeBinary(16)`, non-null; `span_id`:
  `FixedSizeBinary(8)`, non-null.
- `parent_span_id`: `FixedSizeBinary(8)`, nullable (NULL on a root span, never
  zero-filled).
- `name`: `Utf8`, non-null (the span/operation name).
- `start_ts`, `end_ts`: `Timestamp(Nanosecond, None)`, non-null.
- `status_code`: `UInt8`, non-null, the stored OTLP byte, `0=Unset`, `1=Ok`,
  `2=Error`. A `UInt8` for the same reason `logs.severity_num` is one: a tiny
  fixed enum a plain integer round-trips exactly. Map it to text in SQL when a
  caller wants the string.
- `status_message`: `Utf8`, nullable.
- `attrs`: `Map(Utf8, Utf8)`, the span's already-merged resource, scope, and
  span attributes. RSPAN stores that merged map directly, so unlike `logs`
  there is no separate stream-identity blob to fold in at scan time.
- `service_name`: `Utf8`, nullable, populated from `attrs["service.name"]`
  (NULL when the span has no such attribute). RSPAN stores it as a
  block-local dictionary column (ADR-0054); the scan exposes it as a plain
  column so `WHERE service_name = '...'` is pushdown-eligible.
- `events`: `List(Struct{ts_unix_nano: Int64, name: Utf8, attrs: Map(Utf8,
  Utf8)})`, nullable (NULL when the span carries no event, never an empty
  list). Built from RSPAN's four nested event columns; the event attribute
  map uses the same label map type as `attrs`. The raw protobuf blob remains
  queryable as `attrs["_events_raw"]`.
- `links`: `List(Struct{trace_id: FixedSizeBinary(16), span_id:
  FixedSizeBinary(8), trace_state: Utf8, attrs: Map(Utf8, Utf8)})`, nullable
  (NULL when the span carries no link, never an empty list). Unlike `events`,
  built directly from the plain `attrs["_links_raw"]` protobuf blob at scan
  time, on every RSPAN version: RSPAN is a frozen persistent format, so
  promoting links into a nested on-disk column the way `events` was (RSPAN v4)
  needs an ADR and a version bump. The raw blob remains queryable as
  `attrs["_links_raw"]`.
- `duration_ns`: `Int64`, non-null, **computed** as `end_ts - start_ts`, never a
  stored column (ADR-0045 decision 5, rejected alternative 3). Both endpoints
  are already stored, so materializing the difference per row would add bytes to
  answer a question the block bounds answer for free. It is exposed as a SQL
  column so `WHERE duration_ns > 5e8` is expressible, and the pushdown maps it
  onto each block's stored duration bounds.

Supported predicates (all pushdown is widen-only; `supports_filters_pushdown`
returns `Inexact` for every filter, so DataFusion always re-applies the original
predicate above the scan, and pruning can only ever widen the fetch, never drop
a true result). Six shapes are recognized; every other predicate contributes no
prune and is evaluated as a residual only:

- `trace_id = <literal>`: the RSPAN fast path (ADR-0041). The literal is a
  16-byte binary or a 32-character hex string. It compiles to a
  `SpanQuery::trace` lookup, and the skip index drops every block whose
  `[min_trace_id, max_trace_id]` range excludes the target: a bounded
  single-trace scan instead of a full window scan.
  On a catalog folded with key-index leaves the tier-2 router drops every
  segment whose part's leaves prove the trace absent and hands the rest
  their block sets ("Tier-2 router" above). Each remaining object without a
  set is probed in its KEY_IDX section before its SKIP_IDX is read, and one
  that does not hold the trace is not read further (ADR-2707 decision 5,
  reported in `stats.pruning`, `stats.keyIndex` and the `keyIndex` phase
  above). No listed
  object is skipped by its shard: the lookup does not route by shard.
- `start_ts` / `end_ts` range comparisons (`>=`, `>`, `<`, `<=`, `=`, and
  `BETWEEN`): both columns fold into one inclusive `[ts_min, ts_max]` window
  the reader prunes blocks against by time-interval overlap. Folding both
  endpoints into one window is a widen, never a narrow, because `end_ts >=
  start_ts` on every record.
- `duration_ns` range comparisons: fold into a `[lo, hi]` window exactly as
  the ts window folds, pruned against each block's `min/max_duration_ns` (RSPAN
  v2 skip-index fields). Strict `>`/`<` use `checked_add`/`checked_sub`.
- `status_code = <literal>`, `status_code IN (...)`, and a same-axis `OR` of
  `status_code` equalities: map to the skip index's status bits and prune
  against each block's one-byte `status_mask` (RSPAN v2). `status_code = 2`
  skips every block with no Error span. Multiple sibling equalities
  AND-intersect; a same-axis `OR`/`IN` unions.
- `service_name = <literal>`: a per-block `service.name` bloom probe (RSPAN
  v3, ADR-0054). A block whose bloom proves the token absent is skipped before
  decode.
- `name = <literal>`: the span-name sibling of `service_name`, the other field
  the v3 per-block bloom is built over.

Prune site by predicate: `trace_id`, `start_ts`/`end_ts`, `duration_ns`, and
`status_code` prune at the **skip index** (exact min/max ranges and the status
mask). `service_name` and `name` prune at the **bloom** (a false-positive-only
membership test, so a negative excludes a block and a positive changes nothing,
under the widen-only rule ADR-0013 established). Everything else, including
`attrs['k'] = 'v'` and any predicate on `span_id`, `parent_span_id`, or
`status_message`, prunes nothing and is evaluated exactly as a DataFusion
residual. Span attribute pruning (postings, analogous to RLOG's) is not a
current capability.

Conjunctive shape: the pruning predicates must be top-level `AND` conjuncts. A
disjunction inside a conjunct's subtree drops that whole conjunct from pruning
(refusing is always widen-safe: the residual re-applies it). The exception is a
**same-axis** `OR`/`IN` on `status_code` or `duration_ns`, pushed as the union
of its disjuncts; a **cross-axis** disjunction (`status_code = 2 OR duration_ns
> 5e8`) is refused. A disjunction whose every arm is `trace_id = <literal>`
carries the same key set as the equivalent `trace_id IN` list (see "Exact-key
`IN` lists"); a `trace_id` disjunction with any other arm is refused.

Scan paths and their partition metrics (ADR-0110). `SpansScanExec` runs one of
two paths per partition: a columnar fast path that builds Arrow arrays straight
from RSPAN's block view, taken when the projection excludes `attrs`, `events`,
and `links`, no pending erasure predicate applies, and no scanned block carries
an `attrs_raw` overflow page; and the row path, which rebuilds each
`SpanRecord` and is what a query touching `attrs`, `events`, or `links`
(`SELECT *` included) runs. `events` joins `attrs` in that rule because it is
reconstructed from the nested event columns the fast path exists to skip;
`links` joins them for a different reason, since it is never promoted into
nested columns at all, but decoded from the plain `attrs["_links_raw"]` value
that only the row path's merged `attrs` map carries. Five partition metrics
show what happened, and `ravel-cli sql explain --analyze` prints them:

- `blocks_decoded`: RSPAN blocks the partition decoded, on either path. A
  `trace_id` lookup decodes only the blocks holding the trace; a scan without
  one decodes every block the skip index admits for its other bounds, less the
  blocks whose bloom proves a `service_name` or `name` equality absent. A
  partition whose columnar attempt falls back to the row path counts the blocks
  the abandoned attempt decoded and then the row path's blocks again, so there
  the figure can exceed the number of distinct blocks.

- `columnar_batches` / `rowpath_batches`: batches emitted by each path. The two
  paths' output is identical by construction, so these are the only external
  proof of which one ran.
- `pages_decoded` / `pages_skipped`: column pages the partition's decode
  decompressed and walked past. **Both counters are written on both paths.** The
  row path decodes every page of every block it scans, so a direct row scan
  reports its whole page count as decoded and 0 as skipped; the columnar path
  reports the split its projection produced. One case is neither: when an
  `attrs_raw` block makes the columnar attempt fall back (ADR-0110 decision 3),
  the partition carries the abandoned attempt's counts into the row path's, so
  it reports that attempt's skipped pages as skipped and its decoded pages on
  top of the row decode. Those pages were really decompressed -- the query's
  `page_bytes_decoded` counts them too -- so the totals are the partition's
  decode work, not one arm's. A zero therefore always means the decode did that
  much, never that the arm did not count.

The page-byte counters on `QueryAccounting` (`page_bytes_fetched` /
`page_bytes_decoded`, ADR-0107 decision 4) sit next to these on both paths, as
they do for logs. They are the byte-weighted view of the same decode: page
counts weight every page equally, while an attribute or event page usually
carries far more bytes than a fixed-width one.

## SQL over alerts and audit (the `alerts` and `audit` tables, ADR-1101)

`POST /api/v1/sql` and Flight SQL serve `alerts` (`Signal::Alerts`) and `audit`
(`Signal::Audit`) as the fourth and fifth tables, on the same terms as the three
above. `SqlExecutor` reads the tables from the `FROM` clause before planning,
resolves one snapshot for each signal named and registers exactly those tables
in the per-query `SessionContext`, as it does for every other table; a CTE
named `alerts` or `audit` is a query-local name and does not change the target.
A query naming two of the six runs over HTTP and Flight SQL on the terms of
[Statements over several signal tables](#statements-over-several-signal-tables-adr-2904).
Flight SQL's `CommandGetTables` lists all six tables with their public
schemas: that is static catalog metadata built from the six schema functions,
independent of the per-query session, which registers only the tables a
statement names.

Both tables are built on the logs table's machinery. An alert record and an
audit record are RLOG records (ADR-0040), so both providers scan through the
same `LogSegmentFetcher` the `logs` table reads through, with the query's tenant
hash, the same cache attachment, the same erasure filtering, and the same
`QueryAccounting` handle. Cost estimation reuses the logs estimator rather than a
renamed copy: the fetch funnel is identical, so the estimate is identical, and
two estimators over one funnel would only drift.

Schemas (`crates/ravel-sql/src/alerts_schema.rs`,
`crates/ravel-sql/src/audit_schema.rs`):

- `alerts`: `ts_ns` (`Timestamp(Nanosecond, None)`, non-null); `alert_id`,
  `rule_id`, `state` (`Utf8`, nullable) and `generation` (`Int64`, nullable),
  the four promoted scalar attributes every well-formed alert record carries;
  `writer_id` (`Utf8`), `writer_epoch` (`UInt64`) and `writer_seq` (`UInt64`),
  non-null, stamped from the commit record of the object the row was read from;
  and `attrs` (`Map(Utf8, Utf8)`), the whole merged attribute map, including the
  promoted keys and the open-ended `label.<name>` and `annotation.<name>` sets.
- `audit`: `ts_ns` (`Timestamp(Nanosecond, None)`), `severity_text` and `body`
  (`Utf8`), all non-null, and `attrs` (`Map(Utf8, Utf8)`). No record-specific
  field is promoted, because the record kinds differ (`kind = query`,
  `legal_hold`, `reshard`) and a later kind must not need a schema change.

Row contract. `alerts` exposes raw history: one row per state transition, never
a folded current-state row. Retention bounds that history: transitions older
than the `--alert-retention` window are deleted, except each identity's
current-state record, so current-state queries keep working. The three
write-identity columns exist because `ts_ns` alone is not a total order over
that history. Two evaluators can overlap
briefly at a lease handover and write the same `alert_id` at the same `ts_ns`;
the evaluator's own fold breaks that tie with the record's epoch and sequence,
and the table exposes the same keys plus `writer_id` so a SQL fold has a total
order and can never return two current rows for one alert. Current state is the
row that sorts first per `alert_id` under `ts_ns DESC, writer_epoch DESC,
writer_seq DESC, writer_id DESC`.

The key is a tie-break, not a causal order between evaluators. `writer_epoch`
is stamped from `ALERT_WRITER_EPOCH`, a constant rather than a lease term, and
each evaluator task mints a fresh `writer_id` and restarts `writer_seq` at 1,
so at a handover the departing evaluator's higher sequence sorts first. What
the key guarantees is that exactly one row wins, deterministically, and that it
is the same row `load_latest_records` picks, so the SQL surface never diverges
from the evaluator's own view. Making the epoch a real fencing term is the
change that would turn this into handover ordering.

```sql
SELECT *
FROM (
  SELECT *,
         ROW_NUMBER() OVER (
           PARTITION BY alert_id
           ORDER BY ts_ns DESC, writer_epoch DESC, writer_seq DESC,
                    writer_id DESC
         ) AS rn
  FROM alerts
)
WHERE rn = 1;
```

`row_number` is an admitted window function. A rule that reads
`SELECT * FROM alerts` (alerts-on-alerts, ADR-0043) would see every transition,
which is what the generation guard in ADR-0040 is meant to count over. That
path is not live: the evaluator passes an empty consumed-generation set to
`compute_generation`, so every record such a rule produced sits at generation 1
and the `max_alert_generation` breaker cannot trip. The table is queryable from
the SQL endpoint; only the evaluator's side of the loop is missing. `audit`
likewise exposes one row per record.

Supported predicates (widen-only on both tables; `supports_filters_pushdown`
returns `Inexact` for every filter, so DataFusion re-applies the originals above
the scan):

- `ts_ns` range comparisons (`>=`, `>`, `<`, `<=`, `=`, and `BETWEEN`) on both
  tables, folded into one inclusive window that feeds segment-level pruning and
  the fetch's `LogQuery` bounds.
- On `alerts` only, `alert_id = '<literal>'` and `rule_id = '<literal>'`
  equality, compiled to a `Predicate::Equals` on the corresponding record
  attribute and handed to the RLOG reader, which prunes blocks by the attribute
  bloom and re-checks each surviving row. Unlike the `logs` table's
  stream-attribute equalities, these are genuine per-record attributes, so the
  push narrows correctly.
- Nothing else on either table. Every other predicate, `attrs['k'] = 'v'`
  included, contributes no prune and is evaluated as a residual. Neither table
  registers a scalar UDF: every shape their extractors accept is a plain column
  comparison or a map subscript the existing planner already serves.

Fixed-shard signals and the read-side floor (ADR-1101 decision 2). Alerts and
audit are the two signals whose writers pin their shard by constant: alert
records on shard 0, legal-hold and reshard records on shard 0 of the audit
prefix, and query-audit records on its shard 1. The floor covers shard 1
whether or not anything writes there: a stock build installs no audit pipeline,
so it emits no `kind = query` record at all, and an empty query-audit stream is
evidence of that missing install rather than of a quiet cluster. `Catalog::resolve` derives a
scan set from the (tenant, signal) shard-generation history, and neither signal
is ever provisioned, so both take the implicit generation 0 at the process
`--shards` value. `Signal::fixed_read_shards` is the floor under that
derivation: 1 for `Alerts`, 2 for `Audit`, 0 for every other signal. The three
scan-set derivations in `ravel-catalog` take the maximum of the history-derived
count and that floor through one shared helper, so a `--shards 1` deployment
still lists the query-audit shard instead of returning an exact-looking answer
with every statement missing. The writer constants pin themselves to the floor
with compile-time assertions, so moving a writer to a shard the reader would not
scan fails the build rather than the query. It is a floor and never a cap: a
provisioning record or a wider `--shards` widens the scan exactly as it does for
any other signal.

Cost. Neither signal is folded into the catalog or maintained by the compaction
loop, so a query lists commit records live for its window, one bounded LIST per
shard in the scan set, which is the recent-hours cost a `logs` query already
pays. The query-audit shard keeps its own separate compaction and 90-day sweep.
The bounds a `logs` query runs under hold here unchanged: segment admission caps
the resolved snapshot, every emitted batch grows the query's memory reservation
so an over-budget scan fails with `ResourcesExhausted` at the tenant's pool
ceiling, and the request deadline bounds wall time. Both scans also check the
statement's effective `max_bytes_scanned` and `max_store_requests` after each
segment fetch, before the next (see "Per-request budgets (ADR-1374)"
above). Neither scan takes a pushed
LIMIT: `AlertsScanExec` and `AuditScanExec` implement no `fetch`, so the LIMIT
stays a limit operator above the scan, which ends a partition only by no longer
polling it. `SpansScanExec` is the same, and the `spans` provider forwards a
LIMIT only on its distributed coordinator path. `LogsScanExec` is the one that
takes it: each partition stops at exactly the pushed `fetch` rows, partway
through a segment if need be, and opens no further owned segment.

The operator-facing pages are [docs/guides/alerting.md](guides/alerting.md) for
alert history and [docs/guides/audit.md](guides/audit.md) for the audit trail.

## SQL over exemplars (the `exemplars` table, ADR-5697)

`POST /api/v1/sql` and Flight SQL serve `exemplars` as the sixth signal table.
Exemplars are stored in the `EXEMPLARS` section of the metrics segments
(ADR-0047), so the table has no signal of its own: `TargetSignal::Exemplars`
resolves a `Signal::Metrics` snapshot, with the retention, the pending
erasures and the tenant isolation of the `samples` read. A statement naming
both `samples` and `exemplars` resolves one metrics snapshot for each.

Schema (`crates/ravel-sql/src/exemplars_schema.rs`), one row per stored
exemplar:

| Column | Type | Value |
|---|---|---|
| `ts` | `Timestamp(Nanosecond, None)` | the exemplar's own timestamp |
| `value` | `Float64` | the exemplar's value |
| `series_id` | `FixedSizeBinary(16)` | the series it is attached to |
| `labels` | the `samples` `labels` type | that series' labels |
| `trace_id` | `FixedSizeBinary(16)`, nullable | NULL when the stored id is all zero |
| `span_id` | `FixedSizeBinary(8)`, nullable | NULL when the stored id is all zero |
| `exemplar_labels` | the `samples` `labels` type | the exemplar's own attributes |

`exemplar_labels` renders the attributes as `/api/v1/query_exemplars` does: a
repeated name keeps its last value, and an attribute named `trace_id` or
`span_id` is left out, so it cannot be taken for the stored id.

The read is one function shared with `/api/v1/query_exemplars`:
`ExemplarReader::read_segment` (`crates/ravel-query/src/exemplar_read.rs`). It
fetches the whole object with one GET, verifies the footer's identity against
the tenant and the commit record, and, when the object has an `EXEMPLARS`
section, decodes the catalog and that section in one job on the read CPU gate
(`ReadSite::SegmentSection`). The GET and its bytes are charged to the `scan`
phase, for a segment without exemplars too. The object is not read through the
fetcher cache.

- **The window selects segments.** As for `samples`, the request window bounds
  the segments the resolve returns, and a row outside it that sits in a
  returned segment is still a row unless the statement filters on `ts`. The
  endpoint always drops an exemplar outside `[start, end]`, so an equal answer
  needs a `ts` predicate when a segment crosses the window's edge.
- **A `ts` predicate filters rows, not segments.** An exemplar's timestamp can
  lie outside its segment's event bounds, which come from the samples.
- **Labels select series.** `label(labels, 'k')` comparisons, `label_match` and
  `series_id` equality are pushed down with the extractor `samples` uses, and a
  `__name__` equality prunes a folded snapshot through its postings. Every
  filter is reported `Inexact`, so DataFusion applies it again above the scan.
- **No label predicate is not an error.** The scan then reads every series in
  the window under the statement's budgets, as a `samples` scan does. The
  `max_series` and `max_samples` ceilings are those of `samples`, counted on
  the exemplars' series and rows, and exceeding one refuses the statement.
- **Copies collapse.** A row that two segments hold, as an L1 segment and its
  inputs do during the overlap window, is returned once. The key is the full
  stored identity, as on the endpoint. The scan has one output partition for
  this reason and reads up to `target_partitions` segments at a time.
- **A delta series' exemplar is returned.** Neither surface computes on the
  value or says which temporality the series has; see
  [Delta value kinds](#delta-value-kinds-which-surfaces-evaluate-them-adr-5698).
- **A Parquet table of the name refuses the statement.** A tenant could create
  a Parquet table called `exemplars` before the signal table existed. On an
  executor with Parquet sources, which the server always installs, a statement
  that names `exemplars` first looks for a live one, with or without a
  credential profile file. The look-up is one LIST, and one GET of the newest
  manifest when the name has versions, charged to the `resolve` phase. A live
  table refuses the statement with an HTTP 400 or `INVALID_ARGUMENT` that says
  `DROP TABLE exemplars` frees the name, and neither table is read. A look-up
  that fails fails the statement with the store's error. A Flight ticket that
  pins a Parquet table called `exemplars` is refused at `DoGet`.
- **A vanished segment.** Segments are read while batches are emitted, so the
  [retry rule](consistency-model.md) shows both of its halves here: a segment
  gone before the first batch is answered by one new resolve and one retry, and
  one gone after it by `SnapshotInvalidated`.

A 32-digit hex string literal compared with `exemplars.trace_id` is rewritten to
binary, as for `spans`; a comparison with `span_id` takes a binary literal,
`X'..'`. A join on `trace_id` runs under the terms
of [Statements over several signal tables](#statements-over-several-signal-tables-adr-2904)
and moves no keys between its sides: until ADR-2983 is built, the `spans` side
reads the whole window whatever the `exemplars` side matched.

## Parallel final aggregation for exact-typed queries (ADR-0094)

A query whose aggregation is provably order- and partition-independent
(exact-typed) fans its `Final` stage across partitions behind a
hash-partitioning `RepartitionExec`; every other query plans single-partitioned:
DataFusion's `repartition_aggregations` knob stays off, so a `Partial`
`AggregateExec` runs per scan partition, a `CoalescePartitionsExec` collapses
them into one stream, and a single serial `Final` `AggregateExec` produces the
result. The single-partition plan keeps float aggregation bit-exact against the
differential gate (ADR-0013), whose reference depends on a deterministic fold
order.

This behavior is on by default (`SqlConfig::parallel_final_aggregation`; see
the ADR-0094 amendment for the ClickBench measurement that motivated the
default). It is process-wide with no
live-reload, so flipping it needs a restart, and
`--sql-parallel-final-aggregation=false` is the operator opt-out that restores
the pre-amendment single-partition final for every query (the bare
`--sql-parallel-final-aggregation` stays accepted and still means on). Admission
is per-query and decided from the query's fully type-coerced (analyzed) plan:

- **Eligible:** `count(...)` and `count(DISTINCT ...)` over any type; `sum`,
  `min`, `max` over a resolved **non-float** input; `avg`/`mean` over a
  resolved **integer** input other than `UInt64`, plain or
  dictionary-encoded (ADR-0825).
- **Never eligible:** `avg`/`mean` over a resolved **Float64** input (its UDAF
  runs plain IEEE f64 addition for that kind, which is not associative once a
  running sum exceeds 2^53, so it depends on the single-partition fold order),
  which includes a `UInt64` argument, plain or dictionary-encoded, because the
  built-in coercion widens it to Float64; any `sum`, `min`, `max` over a
  `Float16`/`Float32`/`Float64` input, plain or dictionary-encoded; and any
  **float GROUP BY key** (including a bare `SELECT DISTINCT float_col`),
  because no merge-order-stable representative bit pattern for a float group
  key is proven: DataFusion 55 folds `-0.0` into `0.0` when it groups, but NaN
  payloads stay bit-significant here (ADR-0094, negative-zero group key
  amendment).

A `DISTINCT ON` is classified by its ON keys the same way: a non-float key
is eligible. The optimizer turns it into a `first_value` aggregate ordered by
the statement's `ORDER BY`, and the statement is admitted only when every
selected column is an `ORDER BY` term (ADR-0022, DISTINCT ON amendment), so
the row each group keeps is the same whichever order the partial states merge
in.

DataFusion's built-in `avg` coerces every non-decimal, non-duration argument
to `Float64` before planning finishes, so an integer argument would never
reach an accumulator as an integer, and the classifier would have no resolved
type by which to tell `avg(int_col)` from `avg(float_col)` apart. The
`avg`/`mean` UDAF (`crate::avg`) therefore coerces an admitted integer
argument (`Int8`-`Int64`, `UInt8`-`UInt32`, or a `Dictionary` of one of
those) to `Int64` and keeps it there
instead of widening to `Float64` (ADR-0825), and sums it exactly in `i128`
with checked addition. That partial state is an exact `(sum, count)` pair,
carried as `(Decimal128(38, 0), Int64)`, and integer addition is
associative, so merging it across partitions in any order reproduces the
single-partition result exactly. `avg(int_col)` and `avg(float_col)` are
therefore different analyzed nodes: the integer argument keeps its Int64 type
through analysis instead of widening, which is what the
classifier keys on. `avg` over a Float64 argument is unaffected and stays
excluded for the reason above.

A single disqualifying aggregate or key anywhere in the query -- including inside
a scalar/`IN`/`EXISTS` subquery -- forces the whole query onto the
single-partition plan: `repartition_aggregations` is one session-wide switch, not
a per-node choice. Any error building or analyzing the classification plan
fails closed to the single-partition plan (a missed optimization, never a wrong
result). With the opt-out set, no classification runs and every query is
single-partition.

A **non-float `GROUP BY` key, string keys included, is eligible**: the gate
rejects only *float* group keys (and float/`avg` aggregates), so a string-keyed
`GROUP BY count(...)` is admitted and its final is repartitioned. This governs
the **final** stage only. It does not address the **partial** stage: a
high-cardinality `GROUP BY` can still exhaust the per-query memory pool at the
`Partial` `AggregateExec` -- the `partitions x distinct` pre-final state
materialized per scan partition -- even with the final repartitioned. That
partial-stage memory problem is a separate concern; it is why some
high-cardinality statements still fail with parallel final aggregation on. Do
not read this
feature as making every high-cardinality `GROUP BY` complete.

Row order is unaffected. A `GROUP BY` without an explicit `ORDER BY` has **no
row-order guarantee** in this engine -- single-partition or repartitioned, and
unchanged by ADR-0094. Under repartitioned final aggregation the physical merge
order is completion-order-dependent (nondeterministic even at a fixed partition
count), so a client that needs a stable order must add `ORDER BY`. The result
*content* is identical across partition counts for an admitted query; only
arrival order varies.

## String-keyed `GROUP BY`, and the panic boundary under it

A declared `Str` column reaches Arrow as `Dictionary(Int32, Utf8)` (ADR-0099
decision 5). That is the type a client receives, and it is deliberately not the
type the engine groups on. DataFusion 55 has no specialized group-value table
for `Dictionary`: it is absent from both the single-column dispatch in
`aggregates::group_values::new_group_values` and the `supported_type` list the
multi-column `GroupValuesColumn` is built from, so a `GROUP BY` over one falls
through to `GroupValuesRows`. That table encodes each key into arrow's
comparable row format and decodes the whole table back into one array on emit,
through `arrow_row`'s `i32` offsets. A tenant with enough distinct keys to
cross `i32::MAX` bytes of key data crosses it inside that single decode, and
nothing bounds it first: the aggregate stream slices its output to `batch_size`
only after the emit has already built the batch, and the memory pool
reservation is released before it.

`DictionaryGroupKeysAsViews` (`crates/ravel-sql/src/group_keys.rs`), a physical
optimizer rule every session installs, casts dictionary-encoded string group
keys to `Utf8View` on the aggregate that first reads them and casts the emitted
group column back to its declared type in a projection directly above the
aggregate that produces final values. `Utf8View` is in both of DataFusion's
dispatch tables, so the grouping runs on `GroupValuesBytesView`, which stores
its values in a list of 2 MiB blocks addressed per view and has no single
offset buffer to overflow. `Utf8` would also leave the row-converter path and
is deliberately not what the rule casts to: it carries the same `i32` offsets
in one buffer, so it would move the limit rather than remove it. Both casts are
cheap -- arrow builds views directly over an existing dictionary's values
buffer without copying string data -- and neither is visible to a caller: the
projection restores the column's name, position, and declared type, so the
query's result schema is identical with and without the rule. Grouping sets and
aggregates that already carry an output ordering are left on the original path;
an ordered aggregate emits incrementally (`EmitTo::First`) and is bounded
already.

Underneath that sits a guarantee that does not depend on the rewrite being
right. Every batch from every SQL transport passes through `PinnedStream`, and
its poll catches an unwinding panic raised anywhere in the plan and returns
`SqlError::OperatorPanic` instead, then fuses the stream. A panic in an
operator or in an arrow kernel it calls is a bug, and the fix belongs where it
is raised; what the boundary guarantees is that such a bug fails one query with
a typed error rather than unwinding out of the task serving it. The panic
message reaches the server log only: like `SqlError::Internal` it redacts to a
fixed client string, because a panic payload can quote whatever values the
operator was holding.

## Caching note

ADR-0046 added a content-addressed RAM read-cache tier (`ravel-cache`,
S3-FIFO eviction, single-flighted) consulted at five funnels:
`SegmentFetcher::guarded_get`, `Catalog::guarded_get`,
`LogSegmentFetcher::fetch`, for an RLOG object above the block-range
threshold, `BlockRangeFetcher` (ADR-0107), which routes its suffix probe, each
directory section, and each candidate block through the cache on that extent's
own key, admitting one entry per verified block and never a coalesced range,
and `SpanSegmentFetcher::read_extent`, which keys an RSPAN whole-object read
on `(0, object_size)` and, for a `trace_id` query, routes the tail probe, a
footer chase, each section read outside the probe, and each block run through
the cache on that extent's own key, admitting no extent whose GET returned
fewer bytes than asked.
Cache keys are `(tenant_hash, content_hash, offset,
len)`, so entries survive object-key churn and two writers producing
identical bytes share one entry. Each funnel credits its own hit/miss and
byte counters to `QueryAccounting` (ADR-0044), so a query's accounting
distinguishes cache hits from store round trips; the server publishes those
counts as `ravel_query_cache_hits_total` and `ravel_query_cache_misses_total`.

Alongside the byte cache, `ravel-catalog` keeps its five decoded-structure
caches (commit records, compaction records, HEAD with a TTL, snapshot
parts, postings), now with hit/miss/byte counters and a capacity bound on
`HeadCache`.

Deliberately not cached: a suffix GET (the footer-first read on segment
open) always bypasses the byte cache, because a suffix has no total object
size to key a `(offset, len)` entry on. `ravel-cache`'s disk tier is wired
to both the RSEG/RLOG fetcher cache and the catalog byte cache: passing
`--cache-dir` attaches a RAM-over-disk `TieredCache` to each, single-
flighted and corruption-gated per ADR-0046 decisions 3-5.

### Admission scope (`--cache-admit`, ADR-5087)

`--cache-admit` sets which reads of an RLOG data object the logs fetchers
admit into the fetcher cache. `all`, the default, admits every read described
above. `tail` admits only extents outside the BLOCKS section: the suffix probe,
the footer and trailer, FIELD_DIR, PAGE_DIR, SKIP_IDX, STREAM_DIR, BLOOM,
POSTINGS and KEY_IDX. It does not admit a BLOCKS range, a whole-object read,
the per-block entries `fetch_blocks` and `admit_blocks_from_whole` would cut
from a probe or a whole-object read, or a coalesced section read whose range
reaches into BLOCKS. Lookups are unchanged: a resident extent is served, and a
miss the scope does not admit is fetched from the store outside the cache's
single-flight. So under `tail` a repeated
statement is served its tail extents from the cache, and a BLOCKS range or
whole-object read that an earlier statement made under `tail` was not admitted,
so the repeat pays those bytes again. The scope governs what is admitted from
startup on, not what is already resident: a `--cache-dir` disk tier filled
under `all` keeps its unexpired entries across a restart, BLOCKS ranges and
whole-object reads included, and still serves them under `tail`. Start `tail`
on an empty or fresh `--cache-dir` for a cache that holds no BLOCKS byte.
Under `tail` every read (one whole section, the suffix probe, a footer chase,
a coalesced run of sections, the trailer range, a KEY_IDX range) is admitted
only when its byte range shares no byte with the BLOCKS section the object's
parsed footer locates, so a non-BLOCKS section that a malformed footer places
over BLOCKS is not admitted either; the suffix probe and a footer chase are
read before that footer, so a miss on either is fetched outside the cache and
admitted after the footer is parsed, and each statement that probes an object
whose tail is shorter than the probe fetches that probe again. The scope
applies to the logs
fetchers (the SQL logs scan, the `QueryEngine`'s logs fetcher and the startup
warm-up's logs reads); the samples and spans fetchers and the catalog byte
cache admit as before. Under `tail` the startup warm-up's whole-part step
reads no logs part, since every read it would make is a whole-object read,
and logs the number of parts it skipped as `logs_parts_skipped_by_admission`;
the metadata pass below still reads the footer and directories. Startup
refuses `tail` with `--disable-cache`, or when the fetcher cache size resolves
to 0, the size `store::build_cache` builds no cache at (`--cache-max-bytes 0`,
or `--mode gateway` with that flag unset), and logs the resolved scope as
`setting="cache_admit"`.

### Startup warm-up of logs metadata

Before `/readyz` latches, `cache_warm::warm_cache` discovers the tenants and
then runs three steps concurrently: part resolution, which resolves each
tenant's warm set for both signals; the whole-part warm, which reads the 4
most recent parts of each (tenant, signal) whole, skipping logs parts above
`LogSegmentFetcher::plan_whole_object_bound` (see below); and a
logs metadata pass (ADR-4203 decision 8). Resolution runs at most 4 tenants at once
(`PART_RESOLUTIONS_IN_FLIGHT`), each holding one permit of the shared store
GET limiter while it runs, and hands each tenant's set on in discovery order
as it completes, so the first tenants are warmed while later ones still
resolve and a store with slow listings spends the deadline warming tenants
rather than resolving all of them first. The whole-part warm takes tenants
in discovery order as their sets arrive and fetches one tenant's metric and
logs parts concurrently, at most 2 parts of each signal at once
(`WHOLE_PARTS_IN_FLIGHT_PER_SIGNAL`), each GET through the shared store GET
limiter. The metadata pass runs on its own future, takes tenants in the same
order, and reads at most one object fewer than the limiter's permit count at
once (at least one). With at least 2 permits one permit stays free of the
pass, so one tenant's pass does not hold back a later tenant's whole-part
warm; with 1 permit the pass reads on the only permit, and a hung probe holds
it, and with it every later resolution and whole-part GET, until the
deadline.

The whole-part warm reads a logs part the way the query path does
(ADR-0046 amendment 2026-11-16): whole only when its object size is at or under
`LogSegmentFetcher::plan_whole_object_bound`, and not at all above it. Above
the bound the query path plans the part from its directories, which the
metadata pass below warms, and then reads by range only the blocks a
statement's plan keeps; a whole read here would fetch blocks a statement may
never read. A logs part above the bound is dropped from the whole-part set,
before the 4-part cap, and counted in `parts_above_plan_bound`; the cap then
takes the most recent parts at or under the bound, and a part at or under the
bound past the cap is counted in `parts_beyond_cap` and warmed by neither
step. The whole-part warm's logs fetcher is built with the same block-range
threshold, request cost, projection break-even and fetch bound
(`max_fetch_run_bytes`) as the metadata pass, so the two steps agree on the
bound, warm a part at or under it under the same extent keys the query path's
`covering_read` later asks for, and never both read one logs part. (Without the
fetch bound, a part at or under the bound but larger than it would be warmed
under one whole extent, while the query path, splitting the read on the bound,
reads it under smaller sub-range extents and misses the cache.) When the
metadata pass does not run (its fetcher refuses the configured fetch bound), a
logs part above the bound gets no warm at all, and the warm-up logs one
`warn!` per pass saying so. The metric side is unchanged: a metric part above
`DEFAULT_WHOLE_OBJECT_THRESHOLD` is still warmed, on its footer tail.

The whole-part warm holds to the cache budget minus the pass's ceiling
(below), or to the whole budget when the pass does not run. Each part
reserves what its fetch reads before the fetch starts: a logs part its object
size, since the logs funnel reads the object whole; a metric part what the
metrics funnel's first GET reads, the whole object at or below 512 KiB
(`DEFAULT_WHOLE_OBJECT_THRESHOLD`) and otherwise a 64 KiB footer tail
(`DEFAULT_SUFFIX_LEN`), since a warm with no matchers reads only the footer
and catalog sections. A part that does not fit what is left waits for its
signal's fetches in flight and is tested again after each completes; one that
does not fit with none in flight is skipped and counted. Once a fetch
completes, its reservation becomes the bytes the fetch read from the store,
none on a cache hit. Together the two steps insert no more than
`--cache-max-bytes`, so neither evicts entries the other counted, as long as
each stays inside its share: a metric part whose catalog sections lie
outside its footer tail reads more than it reserved, and the pass can end
above its ceiling (see Bounds). The whole-part warm's reads are unchanged: it still reads an
object at or under 512 KiB in one whole-object GET keyed `(0, object_size)`,
and at the default thresholds (`logs_block_range_threshold` 512 KiB<!-- pin: server:--logs-block-range-threshold -->, so
`plan_whole_object_bound` is at least 512 KiB) that is the key the query
path reads for such an object, which it opens whole without a probe.

"Most recent" is by ingest time, not event time. The warm set
of a (tenant, signal) is every part filed under an ingest-hour bucket from 24
hours before the tenant's latest ingest hour through that hour, whatever the
parts' event times (`Catalog::resolve_ingest_hours`), ordered newest ingest
hour first and, within an hour, by latest `max_event_ts_ns` first. Both the
whole-part warm and the pass take parts in that order. A tenant loaded with
event times years before its ingest time is warmed like any other; an
event-time window anchored at its ingest hours would match none of its parts.

The pass is not held to the 4-part cap: it
visits every logs object in the warm set, in that order, and skips
the objects the query path reads whole (at or below
`LogSegmentFetcher::plan_whole_object_bound`). For each remaining object it
calls `BlockRangeFetcher::fetch_plan_directories`, the plan phase's own
unkeyed read, on a fetcher built with the query path's logs block-range
threshold, request cost, projection break-even and fetch bound. It reads the
suffix probe under the key `(object_size - p, p)` with `p` =
`derive_suffix_len(object_size)`, then, for the directories the probe does
not hold whole, one coalesced range read of SKIP_IDX and PAGE_DIR and one of
STREAM_DIR and FIELD_DIR, each keyed by its own `(offset, len)`. The pass
reads no column page.

Which first statements hit those entries:

- Striped route (more SQL partitions than objects), a `LIKE` whose pushed
  `Contains` arm plans from the directories: the plan phase's unkeyed
  directory read finds the probe and both directory reads in the cache, so it
  issues no GET for an object the pass reached, including one whose
  directories reach past the probe.
- Whole-segment fast path, narrow projection: the scan opens the object by
  range and finds the probe in the cache. When the footer and all four
  directories fit in the probe that is its only read before the column
  pages; its own directory reads for sections beyond the probe are not
  matched against the pass's keys by any test.
- Whole-segment fast path, wide projection: the scan reads the whole object
  in one GET with no probe, so the pass's entries do not serve it.
- A keyed plan (`fetch_keyed_plan`, a statement with key-equality arms) finds
  the probe, but also reads KEY_IDX and the BLOOM and POSTINGS sections its
  filter needs, none of which the pass reads. When a BLOOM or POSTINGS
  section it needs lies outside the probe within the coalesce gap of a
  missing SKIP_IDX and PAGE_DIR, it is coalesced into the same read, and that
  read's extent differs from the pass's and misses the cache.

Bounds. The pass runs inside the warm-up's 10-second deadline, beside the
whole-part warm; one deadline bounds discovery, resolution and both steps.
Its ceiling is half of `--cache-max-bytes`,
charged only with the bytes the pass's own reads fetch from the store,
including the reads of an object whose read then fails. The whole-part
warm's residents do not count against it, so a whole-part warm that fills
its own share does not stop the pass, and an object whose
probe and directories are already cached charges nothing. It admits an
object only while the charged bytes, plus the probe lengths of the objects
in flight, plus its own probe length stay within the ceiling. An object that
does not fit waits for the reads in flight; one that does not fit beside the
completed reads alone ends the pass for every later tenant too, and startup
continues. The admission check counts an in-flight object's probe length,
not the directory reads after it, so the bytes the pass fetches can end
above the ceiling when directories reach past the probe. At most one object
fewer than the store GET concurrency's permit count (at least one) is read
at once. A failed read skips that object.

The `cache warmup: pass complete` log line reports `metadata_objects_warmed`,
`metadata_bytes_warmed` (bytes fetched from the store) and
`metadata_budget_reached` beside `parts_warmed`, and the milliseconds each
step took: `tenant_discovery_elapsed_ms`, `part_resolution_elapsed_ms`,
`whole_part_warm_elapsed_ms` and `metadata_pass_elapsed_ms`. When the
deadline fires first, the deadline warning reports `parts_warmed`,
`metadata_objects_warmed` and `metadata_bytes_warmed` as warmed so far, and
`step`, the comma-separated steps still running. Both lines also report
`metadata_get_permits`, the pass's concurrency, and
`whole_part_bytes_reserved`, the bytes the whole-part warm holds against its
share. Each per-(tenant, signal) `cache warmup: warmed tenant signal` line
reports `parts_over_budget`, the parts skipped because they did not fit that
share. When the pass runs, each tenant that has an object above the bound gets
one of two lines: a `warn!` when the pass started at least one read for it and
every one failed, or otherwise `cache warmup: warmed tenant logs metadata` at
`info!`, reporting the first two. The `warn!` (`cache warmup: tenant has logs
parts above the plan bound but the metadata pass warmed none`) exists because
the per-(tenant, signal) line stays at `info!` for parts above the bound and
the per-read failures are logged only at `debug!`.

`services/ravel-server/tests/cache_warm_footers_e2e.rs` pins this on a
restarted server. Over six objects whose directories fit in the probe
(`a_restarted_server_serves_the_first_scan_footers_from_the_warmed_cache`),
on both the striped route and the fast path with a narrow projection, the
first statement issues no footer GET and no directory GET, the phase that
first opens each object takes one cache hit per object, and column-page GETs
equal an unwarmed run's; while the server starts, the warm-up reads one probe
per object, no column page, and only 4 objects whole. Over two objects whose
STREAM_DIR and FIELD_DIR start before the probe
(`the_warm_covers_directories_beyond_the_suffix_probe`), the striped route's
first statement issues no footer GET and no directory GET, where an unwarmed
run issues one probe and two directory reads per object. Two more tests pin
the bounds: `the_metadata_warm_stops_at_the_cache_budget` (footer GETs equal
the objects the pass did not reach, and the cache holds exactly the whole
parts that fit their share plus the admitted probes) and
`a_failed_metadata_read_skips_only_that_object`. In `cache_warm.rs`,
`a_metadata_pass_that_spends_the_deadline_leaves_later_whole_part_warms_intact`
pins the order, and `the_metadata_ceiling_counts_only_the_pass_s_own_bytes`
pins the ceiling to the byte: with the whole-part warm's residents above
the ceiling, a ceiling equal to the sizes of the two objects the pass
fetches admits both, and one byte less admits one.
`the_whole_part_warm_reads_at_most_two_parts_per_signal_at_once` pins the
in-flight bound, and
`the_whole_part_warm_leaves_every_counted_metadata_entry_resident` pins the
share: on a cache smaller than two tenants' whole parts, every probe the pass
counted is still cached after the warm.
`tenants_resolved_before_the_deadline_are_warmed_while_later_ones_resolve`
pins the streamed resolution: with every commit listing held 100 ms, 32
tenants take several deadlines to resolve, and the tenants resolved before
the deadline are warmed.
`metric_parts_larger_than_the_share_warm_on_their_footer_reservation` pins
the metric reservation, and
`a_part_that_does_not_fit_waits_for_the_fetches_in_flight_to_settle` pins
the wait: parts whose in-flight fetches settle to cache hits all warm on a
share one byte short of two parts.

See docs/guides/caching.md for CLI flags, metrics, and known gaps, and
docs/adrs/0046-read-cache-tier.md for the funnel/keying/eviction design
and its rejected alternatives.

## Delta value kinds: which surfaces evaluate them (ADR-5698)

RSEG 8 can hold delta scalar and delta histogram series. OTLP and OTAP ingest
write them once `rseg` 8 is active. PromQL evaluates them. SQL
`samples` returns their samples and names the temporality of each row.
`ravel-cli export` refuses them, because its output does not say which samples
are delta.

### SQL `samples`

The public columns, in order:

| Column | Type | Null |
|---|---|---|
| `ts` | `Timestamp(ns)` | no |
| `value` | `Float64` | no |
| `series_id` | `FixedSizeBinary(16)` | no |
| `labels` | dictionary-encoded `Map(Utf8, Utf8)` | no |
| `temporality` | `Utf8`, `cumulative` or `delta` | no |

- **The column names the stored kind of the row's own run.** A series that
  changed temporality between two flushes has rows of both, before and after
  compaction. `RsegScanExec` takes it from the value kind the object stores the
  series under.
- **Dedup.** `RsegDedupExec` keeps one row per `(series_id, ts, temporality)`.
  A cumulative and a delta sample at one timestamp are two rows; a retried
  flush adds none. Inside one key the total order of docs/catalog-and-mvcc.md
  picks the winner.
- **Native histograms.** A histogram of either temporality is not a row. It is
  counted in `histogram_series_skipped` and a JSON response carries one
  warning, whatever the temporality. A distributed scan reports neither, for
  either temporality.
- **Aggregates read the rows.** No sample aggregate is answered from commit
  records or segment statistics, and none is pushed to a worker, so `count`,
  `sum`, `min`, `max` and `avg` cover exactly the rows a `SELECT` returns. A
  predicate or a `GROUP BY` on `temporality` prunes no segment and no series.
- **Totals.** The engine does not refuse a `sum(value)` over rows of both
  temporalities, which adds running totals to changes. Filter or group by the
  column.
- **Page order.** The row identity of `samples` is `ts`, `series_id`,
  `temporality`. `ravel_query_sql` appends the keys a statement projects and
  its `ORDER BY` lacks. A statement that projects `ts` and `series_id` and not
  `temporality` is not a total order, and pages in whole groups of equal rows.
- **Distributed scan.** A worker sends the column with each row and the
  coordinator's dedup uses it. The slice ticket is version 14, which a worker
  without the column refuses (see
  [the metrics SQL lane's failure sequence](#the-metrics-sql-lanes-failure-sequence)).

The scan reads through `SegmentFetcher::fetch_soa_with_delta_phase_accounted`,
which returns every matched scalar series with its stored kind. ES|QL reads
`logs` only and has no such column.

### `ravel-cli export`

Export refuses at the fetch. When a sample fetch selects a delta series in a
segment, it fails with `FetchError::UnsupportedValueKind`, naming the object,
the series and the kind. Every public sample fetch of `SegmentFetcher` does
this except the one the SQL scan uses. Returning delta samples takes
`DeltaSeries::Return`, which is private to `ravel-query` and passed by three
callers: that fetch, the PromQL engine's local fetch and the distributed
worker's. Each of them hands the kind on with the samples.

### PromQL

A delta sample is the change over its own interval, so the functions that read
a counter have a rule of their own for it (ADR-5698 decision 7). The rule is
chosen per series and per window, from the live samples in the window the
function reduces: staleness markers are dropped first. Windows are left-open,
`(t - range, t]`. Alert rules are evaluated through the same engine and follow
the same rules. Alert evaluation refuses a rule whose answer carries the warning
for a mixed window described below.

A window whose live samples are all delta:

| Function | Float series | Native histogram series |
|---|---|---|
| `increase` | the compensated sum `sum_over_time` computes over the same samples, bit for bit | the sum `sum_over_time` computes, by histogram addition |
| `rate` | that sum divided by the range in seconds | that sum divided by the range in seconds |
| `irate` | the last sample divided by the seconds between the last two | the last histogram divided by the seconds between the last two |
| `resets` | 0 | 0 |
| every other range function | the stored values, as for a cumulative series | the stored values, as for a cumulative series |

- `rate` and `increase` do not extrapolate, and one sample is enough. `irate`
  has no value with fewer than two samples.
- Histograms whose schema families or custom bounds do not add up have no
  `increase` or `rate`, as they have no `sum_over_time`. `irate` adds nothing
  and answers.
- The warning that a native histogram is not a counter is not raised for a
  delta window under `irate`, although a delta histogram is stored with the
  gauge hint. `histogram_quantile` takes the rate's output and is unchanged.
- The info that a metric name has no counter suffix is raised for `rate` and
  `increase` over floats of either temporality.

**A window that holds both temporalities** has no value for that series at that
step, under every range function that reduces a series. The query carries one
warning for the series, which names it by its label set. At most 10 series are
named, the first in label order, and one more warning counts the others
(`MAX_NAMED_MIXED_SERIES`). A range query across a
change of temporality therefore has values, then a gap of up to one range, then
values. `absent_over_time` does not reduce a series: the window holds samples,
so it does not report 1. A bare range selector (`m[5m]` as an instant query)
returns the stored samples of both.

`Annotations::mixed_temporality` gives the same warnings, and the number of
series they stand for, to a caller that must not act on such an answer. The
alert evaluator is one: it refuses the rule (ADR-5698, alert evaluation
amendment). The evaluation that fills it runs in the process that serves the
query, on samples that still carry their temporality, so the fact does not
cross a process boundary.

**An instant selector** returns the stored value of the most recent sample in
the lookback, whatever its temporality, and older samples of the other one do
not matter. When the most recent timestamp holds a live cumulative and a live
delta sample, the series has no value there and the same warning names it. A
staleness marker there is dropped beside a live sample of the other
temporality. When the most recent timestamp holds only markers, the series is
absent, as it is for a cumulative series.

`absent()` sees only the result of its argument. It returns 1 when a temporality
change leaves every matched series without a value, as `absent(rate(m[5m]))`
does in the gap, and the warning tells the two cases apart.

**A subquery** keeps the values its inner expression computed and not what they
were computed from, and one sample can answer several of its steps. `rate`,
`increase`, `irate` and `resets` over a subquery fail with
`ravel_promql::Error::Unsupported`, HTTP 422, when any selector evaluated for
the inner expression had a live delta sample in its window: its lookback for an
instant selector, its range for a range selector. A delta sample that was
fetched and lies outside all of those windows does not matter. The rule refuses
no other function, so `max_over_time(rate(m[5m])[1h:1m])` over a float delta
series is answered. A subquery whose inner expression gives native histograms is
refused for its own reason, whatever their temporality.

A selector that matches cumulative and delta series evaluates each by its own
temporality. The rule for a window is decided in one place for the instant and
the range endpoint and for the per-step path of aggregates and binary
expressions (`QueryWindow::one_temporality` in `crates/ravel-promql/src/eval.rs`);
the property tests `range_equals_instant_at_every_step_*` compare the endpoints
at every step, bit for bit and warning for warning.

### The refusal over HTTP

`FetchError::UnsupportedValueKind` maps to a 422 with a message that names the
kind and nothing else, on the PromQL and the SQL surface. No statement reaches
it today: both surfaces fetch delta samples with their kind.

### Exemplars

Exemplars are outside these rules. `/api/v1/query_exemplars` and the SQL
`exemplars` table return an exemplar of a delta series as stored, because
neither computes on its value.

## Delta series in a PromQL read (ADR-5698 decisions 5 and 8)

One series can be stored under both temporalities, when its SDK was
reconfigured between two flushes. Each decoded run carries the value kind its
object stores the series under.

**Merge and dedup.** A sample's slot is `(series, timestamp, temporality)`.
Two samples in one slot are duplicates, and the total order in
docs/catalog-and-mvcc.md picks one, as it does for a cumulative series; a
retried delta flush therefore reads as its samples once. A cumulative and a
delta sample at one timestamp are not duplicates: they are not compared and
both are kept. The rule is in `crates/ravel-segment/src/merge/`, in the level
steps the streaming fold (`engine/sample_fold.rs`) is built from and in the
k-way merge that `merge_soa_runs` and `merge_histogram_soa_runs` call. The
union of two clusters' histograms of one label set applies it too.
`max_samples` counts slots. `max_series` counts series, so a series with both
temporalities counts once.

**What the evaluator receives.** A series with both temporalities is one entry
with one label set. Its samples are one vector ascending by timestamp,
the cumulative sample before the delta one at a timestamp holding both, and
`TemporalityRuns` names each index where the temporality changes. A series
with no delta sample holds no run.

**Two samples at one timestamp.** The evaluator's rule for equal timestamps
(`pick_sample` in `crates/ravel-promql/src/eval.rs` serves the largest value
bits) applies within one temporality only. Between the two it would serve
whichever of an increase and a running total is larger, so an instant selector
there has no value and a warning (the PromQL section above).

**The wire.** `SeriesFrame` and `HistogramFrame` carry a `temporality` field,
which applies to every run in the frame. The worker sends one frame per series
and segment run, so a series with both temporalities arrives as separate
frames with one `series_id`, and the coordinator's fold makes them one series.
A value the coordinator does not know is `CodecError::UnknownTemporality`. An
absent field reads as cumulative. That is safe because `PROTOCOL_VERSION` 6 is
matched exactly: a worker answers a request of any other version `Unsupported`
before it fetches, so a frame comes only from a worker that sets the field on
delta samples.

**Shortcuts.** Two paths answer without handing the evaluator the samples a
plain read would:

- A worker asked for a partial aggregate answers `Unsupported` when the slice
  holds a delta series, whether or not its samples are in the reduction
  window. The coordinator then reads the raw runs, so a precomputed
  `count_over_time` never counts a delta sample.
- A selector-cache entry keeps the temporality of its samples, and each
  request is decided by its own window, so a step gets the answer, the warning
  or the subquery refusal that its own read would give.
- A source of hour segments ([ADR-0118](adrs/0118-exact-rollup-tier.md)) must
  not answer for a window that holds a delta sample, since an hour row does not
  say which samples are delta. When it declines, the raw samples are
  evaluated by the rules above.
