//! `LogsScanExec`: the leaf of the `logs` pipeline, the log-signal sibling of
//! [`crate::scan::RsegScanExec`] (ADR-0033).
//!
//! Partitions the snapshot's work across `target_partitions` partitions in one
//! of two modes, chosen once at construction from whether the fetcher carries
//! ADR-0046's read cache ([`LogSegmentFetcher::has_cache`], ADR-0102 amended by
//! #693). In both, the plan publishes units of work into one shared
//! [`UnitQueue`] and each partition takes the next unit whenever it finishes
//! its current one (take-next ownership, ADR-0102 decision 1 as amended by
//! issue #3080), so every unit has exactly one owner and each partition opens
//! its units in publication order. A partition that finds the queue empty
//! runs an empty stream.
//!
//! - **Cache-wired: intra-segment block striping.** A segment of `G`
//!   surviving row groups scanned by `n` partitions is cut into runs of
//!   `ceil(G / n)` consecutive row groups, each run one unit, published in
//!   segment order, then group order, and an unplanned segment is one unit in
//!   the same sequence. A segment is therefore opened at most `min(G, n)`
//!   times. This lets a query touching fewer segments than
//!   `target_partitions` still fan out to `target_partitions` partitions: the
//!   old segment-granular rule (`min(target_partitions, segment_count)`)
//!   pinned such a query to at most `segment_count` partitions. A scan with
//!   one partition publishes each segment as one unit, since its sole
//!   partition owns every row group anyway ([`LogsScanExec::striped`]).
//!   Under a confirmed `ts` TopK, at any partition count, the row groups are
//!   instead sorted across all segments by their blocks' least minimum `ts`
//!   for an ascending TopK, or by their blocks' greatest maximum `ts`,
//!   descending, for a descending one (issue #5067), an unplanned segment by
//!   its own minimum or maximum ([`global_order`]), and dealt as ADR-2677
//!   decision 6 deals them: unit `i` to queue `i % n`, a queue's consecutive
//!   row groups of one segment in ascending position merged into one run
//!   read in block order, and the runs published in the order of their first
//!   row group ([`global_runs`]). Under a descending TopK every row group is
//!   its own unit instead, published newest first: a run is read in
//!   ascending block order, so a merged run would drain a segment's oldest
//!   row group first. That costs one segment open per surviving row group,
//!   the deliberate trade for a floor that rises inside the newest segment.
//!   The row groups nearest the TopK's end are taken first, so its threshold
//!   tightens early. Without that TopK and without
//!   a pushed fetch, a repeated scan publishes its segments in reverse on
//!   alternate executions, counted in the executor's [`ScanExecutions`]
//!   (ADR-0102's #3192 amendment, [`Alternation`]), so each execution reads
//!   first what the previous one read last, while the cache still holds it.
//!   The whole-segment fast path keeps its own assignment in either case
//!   (a full drain's largest-first queue, or the static deal; see below).
//! - **Un-cached: segment-granular.** Each segment is one unit, so every
//!   segment is opened by exactly one partition. The partition count is
//!   capped at the segment count.
//!
//! The block-striping fan-out is gated on the cache because without single-
//! flight to coalesce re-opens it would multiply object-store reads by the
//! partition count. See [`LogsScanExec::new`], [`PlanCounts::publish`], and
//! the request-count paragraph below for why.
//!
//! The per-segment surviving-block counts the assignment needs are determined
//! once, before draining, by [`LogSegmentFetcher::plan_segment`] (a prune with
//! no block decode), shared across partitions through a
//! [`tokio::sync::OnceCell`]. Each partition then opens each segment it owns
//! blocks in through [`LogSegmentFetcher::scan_accounted_with_tenant_subset`]
//! (the same [`LogQuery`] and cache-aware GET as the whole-segment path,
//! restricted to that partition's own block-index list), decodes **one block
//! at a time**, and turns each block's [`ravel_logseg::LogRecord`]s into Arrow
//! arrays matching this scan's projection of [`crate::logs_schema::logs_schema`].
//!
//! A segment at or under [`LogSegmentFetcher::plan_whole_object_bound`] (the
//! larger of the block-range threshold and the projection break-even) is not
//! planned when the scan holds at least `target_partitions` such segments
//! relevant to the query window, or holds one and carries a limit below the
//! rows of such segments (ADR-2677 decision 2 and its limited-scan amendment,
//! [`LogSegmentFetcher::plans_segment`], [`skips_sub_bound_plans`]): the plan
//! pass issues no read for it beyond the KEY_IDX probe below,
//! [`PlanCounts::publish`] publishes it as one unit, and the partition that
//! takes that unit opens it with one
//! whole-object read and prunes blocks from the directory that read already
//! holds, unless the wanted-bytes rule ([`wanted`]) range-reads it. With
//! fewer such segments and no such limit, every segment takes the
//! plan-then-stripe route described here, except on the threshold route of ADR-5173 (a
//! confirmed `ts` TopK with a read cache wired), where such a segment is
//! unplanned at every partition count: its unit is tested on its catalog span
//! when a partition takes it, and a plan would read it whole before the TopK
//! has a bound. For a query with KEY_IDX equalities (ADR-2707) the
//! plan pass probes the KEY_IDX of each such segment above the block-range
//! threshold ([`LogSegmentFetcher::probe_segment_keyed`]), whatever the
//! projection break-even: an absent key drops it with no block read, and any
//! other answer leaves it to that one whole-object read.
//!
//! # Object-store request count, and the cache gate
//!
//! Every unit's owner opens that unit's segment itself, so it issues its own
//! read sequence at that segment's key. The shape of that
//! sequence depends on the object's size (ADR-0107,
//! [`LogSegmentFetcher::with_block_range_threshold`], 512 KiB by default): at or
//! below the threshold it is one whole-object GET; above it, a suffix probe, one
//! GET per directory section, and coalesced GETs for the candidate blocks
//! skip-index pruning kept. What those reads cost depends on the cache, and so
//! does how many partitions are planned:
//!
//! - **Un-cached fetcher.** The assignment is segment-granular (#693): each
//!   segment is one unit ([`PlanCounts::units`]), so a segment
//!   is opened by exactly one partition and issues exactly one scan read
//!   sequence, whatever `target_partitions` is. The request count is one plan
//!   read per relevant segment above the plan bound (`compute_plan_counts`)
//!   plus one scan read per relevant segment, and the partition count is capped at the segment count
//!   (a query touching fewer segments than `target_partitions` cannot fan out
//!   past them, since a partition with no segment does no work). This is the
//!   pre-ADR-0102 whole-segment request count restored: without the cache there
//!   is no single-flight to coalesce re-opens, so striping a segment across
//!   partitions would multiply object-store reads by the partition count for no
//!   benefit. `ravel-bench`'s `logs_scan_scaling` report measures both.
//! - **Cache-wired fetcher.** The partition count is `target_partitions`, so
//!   several partitions can take row groups of one segment. Every GET of either
//!   shape is keyed by the extent it fetched and routed through the cache's
//!   single-flight -- the whole object below the threshold, and the probe, each
//!   section, and each block above it -- so the partitions striping one segment
//!   coalesce onto one request per distinct extent rather than one sequence
//!   each, and on the bench fixture the scan reads are flat across the whole
//!   `target_partitions` sweep. The plan reads do NOT coalesce with them: a
//!   [`tokio::sync::OnceCell`] barrier makes every partition await the whole
//!   plan pass before draining, so each plan read is the first, cold touch of
//!   its extent and completes before any scan read starts -- there is no
//!   concurrent in-flight GET for the scan to collapse onto, and an evicted plan
//!   entry is simply re-fetched by the scan (issue #691). Coalescing is not free
//!   of request count in general either: a read that misses the in-flight
//!   window, or finds its key already evicted, issues its own GET. So striding
//!   past the segment count *can* raise the GET count above the whole-segment
//!   path's, and that is the cost ADR-0102 accepts in exchange for the cache
//!   absorbing the repeat reads and for the extra scan parallelism.
//! - **Predicate-free full-window fast path (#693 part 3, amended by #739).**
//!   When the query has no block-level predicate, no pending erasure, and its
//!   window fully contains every relevant segment, and there are at least
//!   `target_partitions` of them, the plan phase is skipped entirely
//!   ([`LogsScanExec::whole_segment_fast_path`]), with no plan phase and no
//!   suffix probe from it, and each relevant segment is one whole-segment unit
//!   with exactly one owner. Which partition owns it depends on the scan
//!   (ADR-0102's #5335 amendment):
//!
//!   - **A full drain: one shared queue, largest first.** A scan with no
//!     pushed fetch, no limit hint and no confirmed TopK publishes every
//!     relevant segment once ([`full_drain_units`]), by descending
//!     `object_size`, ties by snapshot index, into its round's shared
//!     [`UnitQueue`], at the first take ([`LogScanStream::publish_drain_queue`],
//!     or right after the ADR-3326 verdict when the scan awaits one). Every
//!     partition takes the next segment when it finishes its current one, and
//!     its prefetch ([`fast_path_prefetch_share`]) claims ahead from the same
//!     queue, the head only, only when it is a ranged open, and only while
//!     the queue holds more segments than the round has partitions, tested
//!     and taken under the queue's one lock. The last partitions-many
//!     segments are left for partitions to take when they need their next
//!     one, so every partition gets a first segment and a prefetch never
//!     takes work an idle partition could start: with as many segments as
//!     partitions nothing is prefetched, and each partition opens exactly
//!     one when every partition asks for a first segment before any finishes
//!     its own, as when they are polled in turn. A claimed segment
//!     belongs to that partition, and a revoked prefetch goes back to its
//!     own work, never to the queue. The scan therefore ends on the
//!     smallest objects instead of on the partition a static deal gave the
//!     most bytes. When the fetcher has a projection break-even the prefetch
//!     claims nothing until the drain's route is decided (see below). A
//!     partition whose stream is dropped takes what it claimed
//!     with it: no other partition reads those segments. DataFusion drops a
//!     scan stream on cancellation or failure, and also on success when the
//!     consumer needs no more rows (a limit the scan did not take as a fetch
//!     or hint, a join whose build side is empty), so a dropped partition's
//!     unread segments never change a completed answer.
//!   - **Every other fast-path scan: the static deal.** With a pushed fetch, a
//!     limit hint or a confirmed TopK, relevant segment `j` of an order goes
//!     to partition `j % n` ([`owned_whole_segments`]), as before. The order
//!     is the scan's visit order ([`topk_visit_order`]). A scan that a limit
//!     can end early ([`LogsScanExec::limit_can_end_early`]) opens one wave
//!     of its smallest objects ahead of that deal, at most one a partition,
//!     when each is at most [`FIRST_WAVE_MAX_OBJECT_BYTES`] ([`first_wave`],
//!     [`wave_then_share`]; ADR-5480's first wave amendment). A fetch stops a
//!     partition at its first rows, so which rows it returns must not depend
//!     on how fast its siblings take segments; a limit hint and a TopK read
//!     their segments in an order chosen to stop or skip early, and a TopK
//!     must not open a segment before the threshold that could skip it is
//!     read. A limit that can end the scan early also paces the first opens
//!     ([`speculative`]), which leaves the deal as it is.
//!
//!   The assignment changes which partition opens a segment, not how: every
//!   relevant segment is still opened exactly once, through the read route
//!   chosen for it below. With a cold read cache and no fetch memory refusal
//!   the GET count of a full drain equals the static deal's, except on a full
//!   drain that decides its route from its own sample (below), which may open
//!   whole a segment the static deal opens ranged; a warm cache's
//!   hits and a refusal's re-issued opens depend on the order segments are
//!   opened in, which the queue changes.
//!
//!   How each assigned segment is then READ is a
//!   separate, per-segment decision (#862, [`PartitionCtx::open_by_column_chunk`]):
//!   a projection wide enough to want most of the object's bytes takes the one
//!   whole-object GET ([`LogSegmentFetcher::scan_whole_accounted_with_tenant`]),
//!   and a narrow one takes the probe-and-range path
//!   ([`LogSegmentFetcher::scan_accounted_with_tenant`]), which brings one
//!   coalesced range per surviving `(row group, projected column)`. Every block
//!   surviving is what the fast path's conjuncts prove; under RLOG v4 that no
//!   longer implies every byte is needed. The arbiter is the fetch layer's
//!   request-cost model ([`LogSegmentFetcher::ranged_projection_pays`]), so the
//!   ranged path is taken only where the bytes it skips outweigh the round trips
//!   it adds. That estimate counts columns, not bytes, so a full drain whose
//!   projection break-even comes from the store cost profile (the
//!   `cost-based` policy, [`LogSegmentFetcher::projection_break_even_bytes`])
//!   checks it against its first ranged opens, as many as it has partitions
//!   ([`DrainRoute`], ADR-2414's coverage-verdict amendment): when more than
//!   half of them turn out to read their object whole, every segment taken
//!   after that is decided opens whole, with no probe. A `trace_id IS NOT NULL`
//!   conjunct overrides the estimate, not that decision: it routes every
//!   segment above [`LogSegmentFetcher::plan_whole_object_bound`] ranged
//!   ([`PartitionCtx::page_dir_decides_blocks`]) until the drain decides for
//!   whole objects. After that its blocks are pruned from the PAGE_DIR in the
//!   whole object's bytes, which saves the decode and no byte. A scan with no
//!   such decision (no break-even, or the static deal) keeps the conjunct's
//!   ranged route for the whole statement.
//!   Object size does not decide WHETHER a segment joins the fast
//!   path (it orders a full drain's queue and picks the first wave of a scan
//!   a limit can end early, nothing more): a segment at or below the block-range
//!   threshold is read whole by both entries, on the same
//!   `(0, object_size)` cache key, so it joins the assignment without changing
//!   what is read (#739 -- as a query-wide conjunct the threshold let one small
//!   tail object per `(shard, hour)` veto an entire 8,424-object snapshot).
//!   When there are fewer relevant segments than partitions the striped
//!   path runs instead, but the plan footer it read is carried to each subset
//!   open ([`LogSegmentFetcher::fetch_object_with_footer`]) so those opens skip
//!   their own re-probe. Any other query shape runs the plan-then-stripe path
//!   above unchanged, and publishes a `fast_path_rejected_*` counter naming the
//!   conjunct that sent it there. A scan under a confirmed `ts` TopK with a
//!   read cache is one such shape when the plan pass plans one of its
//!   segments and more of their catalog spans than `target_partitions` share
//!   an instant (ADR-5173 decision 2, `fast_path_rejected_topk_threshold`).
//!
//! Above the threshold each partition's read already covers only the pruned
//! candidate blocks rather than every byte of the segment, so bytes on the wire
//! are pruning-proportional; what stays per-partition is the object-sized
//! assembly buffer each one builds
//! (`crates/ravel-query/tests/log_block_range.rs` measures both).
//!
//! Any "no amplification" or "flat request count" figure reported for this path
//! (here, in `ravel-bench`'s `logs_scan_scaling` report, or in that bench's
//! smoke test) is a measurement of one fixture -- a `MemoryStore`, a specific
//! segment/block/partition shape, a cache sized to hold the whole dataset -- and
//! not a general result about striping. Cache size, eviction, object size, and
//! store latency all move it.
//!
//! # Whole-object fallback carry, and its memory bound (issue #835)
//!
//! `plan_segment`'s whole-object fallback (an undecidable block predicate, e.g.
//! a text `has_word` arm the skip index cannot resolve) already reads the
//! entire object to count survivors. Before #835 that read was thrown away:
//! the scan phase re-opened the same object and, unless a read cache happened
//! to be wired AND large enough to still hold every relevant object's bytes by
//! the time the scan reached it, paid a second real wire GET for content the
//! plan phase had just fetched. This is a different failure from issue #691's
//! "an evicted plan entry is simply re-fetched by the scan" a few paragraphs
//! up: #691 is about a cache-keyed footer/probe/section entry on the ABOVE-
//! threshold ranged path, which by design may be re-fetched on a miss; #835 is
//! about the whole object itself never being cache-size-dependent in the first
//! place. Only a segment above the plan bound is planned, so the carry below
//! applies only there; a segment at or under it is read once by its owner
//! without any plan read to carry. Since #835, [`LogSegmentFetcher::plan_segment`]'s fallback branch carries its fetched
//! bytes forward as a [`ravel_query::CarriedWholeObject`] (held by the
//! segment's `CarrySlot` and handed through [`OwnedSeg::whole_object`] to
//! each unit's subset open, then released when the segment's last owner
//! finishes its unit), so the
//! object is read once for the statement, rather than twice, for the first
//! `plan_concurrency` segments whose plan completes: their subset open issues
//! neither a store GET nor a cache lookup. Every other relevant segment is re-fetched by the
//! scan exactly as it was before #835; the peak bytes this carry retains is
//! bounded by the plan fan-out (`plan_concurrency` objects) times object
//! size, not by corpus size. Removing the remaining duplicate reads needs
//! the carry to stream per partition instead of being held at the plan
//! barrier, tracked separately as issue #1272. A reused read is charged to
//! [`ravel_types::accounting::QueryAccounting::add_bytes_reused`], not folded
//! into the GET-bytes figure the issuing (plan) phase already recorded.
//!
//! This carry's memory cost is bounded by `plan_concurrency`, not by corpus
//! size: [`compute_plan_counts`] consumes the segment-plan stream as each
//! `plan_segment` call completes (`buffer_unordered(plan_concurrency)`), not
//! after the whole pass finishes, so it never retains more carried whole
//! objects than are actually in flight at once. The first `plan_concurrency`
//! segments to COMPLETE with a carried whole object -- arrival order, not
//! segment order, so which segments those are is scheduling-dependent -- keep
//! their carried whole object; every later arrival has its
//! `whole_object` forced to `None` before it is stored, so that segment's
//! subset open pays a second read during the scan, a wire GET whenever the
//! cache does not still hold the object, exactly as it would have
//! before #835. `compute_plan_counts` sums only the bytes actually retained
//! and records that figure via
//! [`ravel_types::accounting::QueryAccounting::observe_intermediate_bytes`]; a
//! dropped whole object is never charged to
//! [`ravel_types::accounting::QueryAccounting::add_bytes_reused`], since the
//! scan performs a real GET for it and that GET's own accounting covers it.
//!
//! The barrier itself is unchanged by this bound: no partition drains a block
//! until every segment is planned, because the units are published only once
//! the whole pass completes, in an order (the TopK [`global_order`] in
//! particular) that needs every segment's row groups. Only the CARRIED-BYTES
//! retention is now concurrency-bounded; survivor counts, stats, and footers
//! for every relevant segment are still held until the pass completes,
//! because [`PlanCounts::publish`] indexes all of them by segment position.
//! Letting a partition start draining before the whole pass completes would
//! need ADR-0102's partitioning protocol itself to change, and is not made
//! here.
//!
//! # Streaming, and why no ordering is declared (ADR-0087)
//!
//! This stage declares **no** output ordering. It used to declare `ts`
//! ascending per partition, and earned that by collecting the whole partition
//! and sorting it before emitting anything -- which made peak memory
//! proportional to the partition, i.e. to the table. `RlogReader` itself only
//! emits a segment's records grouped by `(stream_ref, ts)`, not globally by
//! `ts`, and a partition draws from several segments, so a block-at-a-time
//! scan cannot truthfully claim a global per-partition `ts` order.
//!
//! Declaring one anyway would be silently wrong, not merely optimistic:
//! DataFusion trusts a leaf's declared ordering and would skip the sort an
//! `ORDER BY ts` needs. So the guarantee is gone, and an `ORDER BY ts` gets an
//! explicit `SortExec` that DataFusion inserts above this leaf. Nothing here
//! sorts, buffers a partition, or otherwise reintroduces the bound this
//! removes.
//!
//! Memory is reserved against the query's DataFusion pool for what the scan
//! *currently holds* -- the decoded block being drained plus the batch just
//! handed downstream -- and released as each goes away, so the pool bounds
//! concurrently-held scan memory rather than cumulative bytes emitted.
//!
//! The two batch-building paths hold different things, and each charges what it
//! actually holds. The row path's [`ravel_logseg::BlockScan::next_row_block`]
//! hands the decoded block out owned ([`ravel_logseg::RowBlock`]), so what
//! remains resident is that block (its decoded bytes, charged when it is held)
//! plus the batch handed downstream. The columnar path's `next_block_columnar` hands out a view
//! *borrowing* the decoded block, which the reader releases only when the next
//! block is decoded, so the block stays resident alongside the Arrow batches
//! built from it. The two are charged separately: the batches when they are
//! held ([`LogScanStream::hold_batches`]) and released as they are emitted, the
//! decoded block in `LogScanStream::resident` until the decode that replaces it
//! has run, including any wait for a read-gate permit before that decode.
//! Charging the batches alone would admit a query at a fraction of its
//! resident footprint. A shared dictionary's values array, which the batches
//! of many blocks read, is charged once, by the scan's [`StrValuesCache`],
//! before the array is built.
//!
//! # Column projection
//!
//! The scan's output schema *is* the projection DataFusion asked for; there is
//! no `ProjectionExec` above it dropping columns the scan already paid to
//! produce. The projected columns, plus every field a pushed content predicate
//! names, plus every attribute key a pending erasure predicate names, are
//! resolved into a [`ColumnSelection`] that the reader uses to decode only
//! those columns' pages ([`resolve_columns`]). A reference to the whole SQL
//! `attrs` map column (a bare `attrs` projection, `SELECT *`) resolves to every
//! dynamic column plus `attrs_raw`, because the map's contract is that every key
//! is present. A projection that reaches the map only through literal-key
//! `attrs['k']` subscripts is rewritten by
//! [`crate::attrs_per_key::AttrsPerKeyProjection`] into synthetic per-key
//! columns (issue #1768), which resolve to just those keys' FIELD_DIR columns
//! plus `attrs_raw` like a declared column does (ADR-0087, amended
//! 2026-09-14).
//!
//! # Row refs, for TopK late materialization (ADR-0774)
//!
//! [`LogsScanExec::reproject`] builds a sibling of an existing scan over a
//! narrower projection, optionally appending one synthetic `UInt64` column
//! (`__ravel_row_ref`) past every projected index. Each row's value packs the
//! `(segment ordinal, surviving-block position, surviving-row position)` this
//! stream is currently at -- cursor state the scan already holds, so nothing
//! extra is read or decoded to produce it.
//!
//! Only [`crate::late_materialization::TopKLateMaterialization`] builds such a
//! scan, and a scan without it is byte-identical to the pre-ADR-0774 one. What
//! that address means, and why it still resolves when a second phase re-reads
//! the block with a wider column selection, is that module's doc.
//!
//! # Correctness: the merged `attrs` column plus DataFusion's residual
//!
//! This scan pushes three predicate kinds into [`LogSegmentFetcher::fetch`]:
//! the ts range (a segment-level and reader-level prune, exact), content
//! predicates ([`crate::logs_pushdown`]: `has_word`, whose SQL semantics equal
//! the reader's exact filter, and `Contains` from a `LIKE '%literal%'` on a
//! declared `Str` column, which may keep a row the `LIKE` rejects and never
//! drops one it keeps, so its residual stays), and the prune-only channel
//! ([`crate::logs_pushdown::LogsPushdown::prune`], attribute equalities that
//! drive POSTINGS block pruning and are never evaluated per row). It does
//! **not** push stream-attribute equalities, and it performs no per-record
//! re-verification: it emits every record the fetcher returns. Attribute
//! filtering is entirely DataFusion's job.
//!
//! The prune channel changes only how much of an object the fetch decodes. An
//! arm proves a block holds no record carrying the term, so dropping that block
//! cannot drop a row the query needs, and an arm the object's POSTINGS index
//! does not cover prunes nothing (ADR-0049 decision 5, ADR-0013's widen-only
//! rule). What it costs is visible: the `blocks_total`,
//! `blocks_scanned`, and `blocks_pruned_by_postings` DataFusion metrics below
//! report it per partition, so `EXPLAIN ANALYZE` shows whether a query pruned.
//!
//! The reason is the ADR-0033 merge. `attrs` is the resource + scope + record
//! attributes merged into one map with the record winning on a key collision, so
//! a record's `attrs['k']` value can differ from its stream-identifying
//! resource/scope attributes. Any prune keyed on stream-level attributes — the
//! fetcher's STREAM_DIR match resolved into a `Predicate::StreamIn`, or a
//! scan-level re-check of `stream_attrs` — is therefore **not** a sound
//! over-approximation of `attrs['k'] = 'v'`: it drops a record whose match lives
//! only in its per-record dynamic attributes (resource `service.name = worker`,
//! record attribute `service.name = api`, query `= 'api'`), which the merged map
//! resolves to `api` and must keep. Pushing such a predicate as a fetch prune is
//! a data-loss bug; so this scan does not, and stream-attribute equalities are
//! not extracted into the fetch at all ([`crate::logs_pushdown`]).
//!
//! Correctness comes solely from the merged `attrs` column plus the residual.
//! An attribute predicate's pushdown is always `Inexact`
//! ([`crate::logs_pushdown::filter_is_exact`] answers `true` for the ts and
//! `has_word` shapes and for a declared `Str` column's `<>` against a string
//! literal only), so DataFusion re-applies the *original* predicate against
//! the emitted batch. The declared `Str` `<>` has no residual: this scan
//! evaluates DataFusion's own expression for it on every batch it builds, on
//! the merged value the column holds (`row_filter`;
//! `answers_match_the_residual_on_every_value_shape`). [`build_row_batch`]
//! populates the `attrs` column from the fully merged view (ADR-0033 amendment), so the
//! residual evaluates `attrs['k'] = 'v'` against exactly the data a row's SQL
//! semantics demand: a resource-only match survives (the residual sees it in the
//! merged column), and a record-attribute override survives (the merge resolves
//! the key to the record's value, which wins). The merged column and the
//! residual are the whole correctness story.
//!
//! # Block decodes leave the runtime worker
//!
//! A block decode at or above the read gate's inline floor runs on the read
//! CPU gate rather than on a tokio worker (ADR-1702 decision 1): with a gate on
//! the fetcher, each block is one `log_block` job, the columnar decode and its
//! Arrow build together, the row path's through
//! [`LogSegmentScan::next_block_on_gate`], and the stream returns `Pending`
//! from [`LogScanState::DecodingColumnar`] or [`LogScanState::DecodingRows`]
//! while it runs. With no gate the decode runs inline.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Instant;

use datafusion::arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, DictionaryArray, FixedSizeBinaryBuilder, Int32Array,
    Int64Builder, MapBuilder, NullBufferBuilder, StringArray, StringBuilder,
    StringDictionaryBuilder, TimestampNanosecondArray, UInt8Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::ColumnStatistics;
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, Literal,
};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::StatisticsArgs;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, Metric, MetricBuilder, MetricValue, MetricsSet, Time,
};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties, RecordBatchStream,
    SendableRecordBatchStream, Statistics,
};
use datafusion::scalar::ScalarValue;
use futures::{Stream, StreamExt};
use ravel_catalog::{
    Catalog, DeclaredColumnStats, KeyIndexLeafLimits, LoadedColumnStats, SegmentRef, Snapshot,
    SnapshotParts, unique_column_stat, validate_min_max_presence,
};
use ravel_commit::declared_stats::{StatCarrier, observe_declared_stat_drops};
use ravel_cpu_gate::{CpuGateError, JobSize, ReadGate, ReadSite};
use ravel_logseg::body_path::BodyPathType;
use ravel_logseg::footer::LogFooter;
use ravel_logseg::page_dir::PageDir;
use ravel_logseg::record::resolve_value;
use ravel_logseg::{
    AttrColumn, BoolCursor, BytesCursor, ColumnSelection, ColumnarBlockView, DictValues,
    F64BitsCursor, FieldSel, FieldType, I64Cursor, LogRecord, LogSegError, Predicate, RowBlock,
    ScanStats, SegmentDirectories, StrDictColumn,
};
use ravel_object_store::StoreError;
use ravel_proto::catalog::v1::column_value::Kind as ColumnValueKind;
use ravel_proto::catalog::v1::{ColumnStat, ColumnStatsSegment, ColumnValue};
use ravel_query::erasure::{ErasurePredicate, is_erased_log_row};
use ravel_query::key_index_route::{
    BudgetRefused, LeafDecodeBudget, LeafDecodeGuard, RouteFigures, RouteInput, SegmentRoute,
    route, route_with_max_parts,
};
use ravel_query::{
    BlockRangeStats, CarriedWholeObject, ColumnarBlockOutcome, CoverageVerdictSink, KeyEquals,
    KeyIn, KeyIndexPruning, LogFetchError, LogLeafRangeReader, LogQuery, LogSegmentFetcher,
    LogSegmentScan, PhaseAccounting, ProbePhase, QueryPhase, ReadBound, RefetchPartition,
    RowBlockOutcome, log_key_in_set, log_key_set,
};
use ravel_types::TenantHash;
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use ravel_types::declared_stats::{DeclaredStatType, DeclaredStatValue};
use ravel_types::logstream::AttrValue;
use tokio::sync::OnceCell;

use crate::declared::{DeclaredColumn, DeclaredType, body_path_type};
use crate::error::SqlError;
use crate::late_materialization::{RowRef, row_ref_field};
use crate::logs_pushdown::{content_is_route_neutral, prune_is_rewrite_neutral};
use crate::logs_schema::{
    FIRST_DECLARED_COL, LOG_COL_ATTRS, LOG_COL_BODY, LOG_COL_FLAGS, LOG_COL_OBSERVED_TS,
    LOG_COL_SEVERITY_NUM, LOG_COL_SEVERITY_TEXT, LOG_COL_SPAN_ID, LOG_COL_TRACE_ID, LOG_COL_TS,
    SPAN_ID_WIDTH, TRACE_ID_WIDTH, attr_key_field_name,
};
use crate::rlog_attrs::{attr_value_to_string, decode_stream_attrs, find_attr, merged_attrs};
use crate::scan_budget::{ReadHold, ScanBudget};
use ravel_logseg::record::canonical_value_bytes;

mod batch;
mod body_columns;
mod count_index;
mod drain_route;
mod limit_hint;
mod partition_topk;
mod plan;
mod row_filter;
mod scan;
mod speculative;
mod threshold;
mod wanted;

use batch::*;
use body_columns::{BodyFallback, FallbackObjects, body_column_at, body_columns};
pub(crate) use body_columns::{
    METRIC_BODY_PATH_FALLBACK_BODY_BYTES, METRIC_BODY_PATH_FALLBACK_OBJECTS,
    METRIC_BODY_PATH_FALLBACK_ROWS,
};
use drain_route::{DrainDecision, DrainRoute, SampleOpen};
pub(crate) use plan::ScanExecutions;
use plan::*;
pub(crate) use row_filter::RowFilters;
use row_filter::{BoundRowFilters, filter_batches};
use scan::*;
use speculative::{Admission, AdmissionRounds, AdmissionShare, AdmissionTicket};
pub(crate) use speculative::{
    METRIC_SPECULATIVE_BUDGET_LIFTED, METRIC_SPECULATIVE_OPEN_BYTES, METRIC_SPECULATIVE_OPENS,
    METRIC_SPECULATIVE_WAITS, SpeculativeBudget,
};
use threshold::*;
pub use wanted::WantedBytesStats;
pub(crate) use wanted::{
    METRIC_WANTED_BRIDGED_BYTES, METRIC_WANTED_PROBE_BYTES, METRIC_WANTED_PROBE_GETS,
    METRIC_WANTED_RANGE_BYTES, METRIC_WANTED_RANGE_GETS, note_reads_owed_after_scan,
};
use wanted::{WantedRule, open_segment_by_wanted_bytes};

#[doc(hidden)]
pub use batch::values_memo_build;
pub(crate) use count_index::{CountIndexAnswer, CountIndexShape, outcome_names};
pub(crate) use limit_hint::LogsLimitHint;
pub(crate) use partition_topk::LogsPartitionTopK;
pub(crate) use threshold::ConfirmTopKThreshold;
#[doc(hidden)]
pub use threshold::{TsBound, topk_filter_bound};

/// The per-partition counter of the scan's input rows consumed, before the
/// row filter and any operator above the scan. While a unit is open it moves
/// with the rows of every block the columnar path decoded
/// ([`ColumnarBlockView::record_count`], before the pushed exact predicate)
/// and the rows the row path built before its row filter (after the reader's
/// exact predicate). When the partition finishes a unit it is topped up to
/// the unit's whole row count, so a block skipped under the TopK threshold or
/// a row the reader's predicate dropped counts then; a segment skipped
/// unopened under the threshold counts whole; and partition 0 counts the
/// rows no unit stands for (the plan's `unpublished_rows`, or the segments
/// outside the ts range on the whole-segment fast path) once. Summed over
/// partitions it equals [`LogsScanExec::sample_count_total`] when every
/// partition ran to its end; a partition stopped by a pushed `fetch`, an
/// error or a cancel leaves it below. This is the `n` of the bucket spill
/// derivation (ADR-3565 amendment 2); [`LogsScanExec::rows_consumed`] sums
/// it.
pub const METRIC_ROWS_CONSUMED: &str = "rows_consumed";

/// The `LogsScanExec` counters behind the scan entry's byte split (ADR-5173
/// decision 6), which the executor sums into
/// [`crate::executor::ScanWireSplit`]. [`scan::UnitTallies`] says what each
/// counts. They are not registered counters: `LogsScanExec::metrics` reads
/// them from the tallies each time it is called.
pub(crate) const METRIC_THRESHOLD_UNIT_WIRE_BYTES: &str = "threshold_unit_wire_bytes";
pub(crate) const METRIC_THRESHOLD_UNIT_GET_REQUESTS: &str = "threshold_unit_get_requests";
pub(crate) const METRIC_UNPLANNED_WIRE_BYTES: &str = "unplanned_wire_bytes";
pub(crate) const METRIC_UNPLANNED_GET_REQUESTS: &str = "unplanned_get_requests";

/// The `LogsScanExec` counters behind [`crate::executor::LogsPlanRoute`]
/// (ADR-5480 decision 7), which the executor sums over the plan's logs scans.
/// Each is added to once per scan, not once per partition: the `sub_bound_*`
/// ones by the partition whose poll completes the shared plan pass
/// ([`plan_counts_future`]), the rest by the scan's first
/// `LogsScanExec::execute`. A counter with nothing to add is not registered.
pub(crate) const METRIC_SUB_BOUND_SEGMENTS: &str = "sub_bound_segments";
pub(crate) const METRIC_SUB_BOUND_NEEDED: &str = "sub_bound_needed";
pub(crate) const METRIC_SUB_BOUND_PLANS_SKIPPED: &str = "sub_bound_plans_skipped";
pub(crate) const METRIC_SUB_BOUND_PLANS_KEPT: &str = "sub_bound_plans_kept";
pub(crate) const METRIC_SCANS_WITH_FETCH: &str = "scans_with_fetch";
pub(crate) const METRIC_SCANS_WITH_LIMIT_HINT: &str = "scans_with_limit_hint";
pub(crate) const METRIC_THRESHOLD_ROUTE_SCANS: &str = "threshold_route_scans";
pub(crate) const METRIC_FAST_PATH_SCANS: &str = "fast_path_scans";

/// `rows` as a counter increment, saturating on a target where `usize` is
/// narrower.
fn rows_usize(rows: u64) -> usize {
    usize::try_from(rows).unwrap_or(usize::MAX)
}

/// Rows accumulated into one output batch before it is emitted.
///
/// A block usually decodes to fewer rows than this (RLOG's default block target
/// is 8192 records, and predicate evaluation only removes rows), so one block
/// normally becomes one batch. This bounds the other direction: a block written
/// with a larger target is still emitted in pieces of at most this many rows, so
/// one batch's Arrow footprint stays bounded whatever the writer chose.
const BATCH_ROWS: usize = 8192;

/// Rough resident size of a decoded record in row form, for the memory
/// reservation.
///
/// Deliberately an estimate, not an exact figure: the point is that the pool
/// sees a charge proportional to what the scan actually holds, which nothing
/// charged at all before (ADR-0087 context). It counts the struct itself, the
/// owned string and blob payloads, and the attribute vector's spine and
/// contents. It does not chase `AttrValue::List`/`Map` recursively past their
/// direct children, so a deeply nested attribute is undercounted; the fixed
/// per-record and per-attribute terms dominate at the cardinalities this
/// bound exists for.
pub(crate) fn records_memory(records: &[LogRecord]) -> usize {
    let mut total = std::mem::size_of_val(records);
    for r in records {
        total += r.stream_attrs.len() + r.severity_text.len() + r.body.len();
        total += r.attrs.len() * std::mem::size_of::<(String, AttrValue)>();
        for (k, v) in &r.attrs {
            total += k.len() + attr_value_memory(v);
        }
    }
    total
}

fn attr_value_memory(v: &AttrValue) -> usize {
    match v {
        AttrValue::Str(s) => s.len(),
        AttrValue::Bytes(b) => b.len(),
        AttrValue::I64(_) | AttrValue::F64(_) | AttrValue::Bool(_) => 0,
        AttrValue::List(items) => items.len() * std::mem::size_of::<AttrValue>(),
        AttrValue::Map(entries) => entries.len() * std::mem::size_of::<(String, AttrValue)>(),
    }
}

/// Block columns every RLOG object carries whatever the tenant declares: the
/// ten fixed columns of `ravel_logseg::record` (`ts`, `observed_ts`,
/// `stream_ref`, `severity_num`, `severity_text`, `body`, `trace_id`, `span_id`,
/// `flags`, `attrs_raw`). The denominator of [`ResolvedColumns::fraction_of`],
/// alongside the tenant's declared attribute columns.
const FIXED_OBJECT_COLUMNS: usize = 10;

/// Object columns a [`ColumnSelection`] decodes whatever it names: `ts` (the
/// exact ts re-check) and `stream_ref` (stream identity). See
/// `ravel_logseg::columns`.
const IMPLICIT_OBJECT_COLUMNS: usize = 2;

/// The column selection one query resolves to, and how wide it is.
///
/// The width is what makes the whole-segment fast path's routing decision
/// possible (issue #862): whether reading a segment by column chunk beats
/// reading it whole is a question about how much of the object the projection
/// wants, and `ColumnSelection` itself exposes no count. Both come out of one
/// walk over the projection in [`resolve_columns`], so they cannot disagree.
struct ResolvedColumns {
    /// What the reader decodes, and on a version-4 object what the fetch brings
    /// (ADR-0699 decision 5).
    selection: ColumnSelection,
    /// Distinct object columns the selection names, or `None` when it names
    /// every column (`SELECT *`, any reference to the merged `attrs` map, or
    /// the fail-open widening).
    width: Option<usize>,
}

impl ResolvedColumns {
    /// The share of an object's bytes this selection is expected to read, as a
    /// column-count ratio over the object's column population (the fixed
    /// columns plus `declared_columns` dynamic ones).
    ///
    /// A ratio of counts, not of bytes: per-column byte volumes are not known
    /// until PAGE_DIR is read, and the point of this figure is to be available
    /// with no I/O at all. It feeds
    /// [`LogSegmentFetcher::ranged_projection_pays`], whose threshold is an
    /// order of magnitude away from the borderline cases, and the byte-exact
    /// decision still runs one layer down in the fetcher's coverage crossover.
    /// A tenant carrying dynamic attributes it never declared has more object
    /// columns than this denominator counts, which over-states the fraction and
    /// so errs toward the unchanged whole-object read.
    fn fraction_of(&self, declared_columns: usize) -> f64 {
        let Some(width) = self.width else {
            return 1.0;
        };
        let total = FIXED_OBJECT_COLUMNS + declared_columns;
        (width as f64 / total as f64).min(1.0)
    }
}

/// The block columns one query needs decoded (ADR-0087 decision 3, extended by
/// ADR-0090 decision 4).
///
/// Six contributors, and every one of them is load-bearing:
///
/// - the **projected schema columns**, which are what the query's output and
///   DataFusion's residual `FilterExec` above this leaf read (the projection
///   DataFusion hands `TableProvider::scan` already includes the columns its
///   residual filters need, which is why the residual is safe over a projected
///   scan);
/// - the **`ts`/`stream_ref` fixed columns**, added unconditionally by
///   [`ColumnSelection`] because every rebuilt record and every exact
///   ts re-check needs them;
/// - every field a **pushed content predicate** names, because
///   `RlogReader` evaluates those exactly per row and a column it cannot see
///   reads as absent, i.e. as not matching, i.e. as dropped rows;
/// - every attribute key a **pending erasure predicate** names, at record level
///   and at merged resource/scope/record level, both matched by
///   [`build_row_batch`] here (ADR-0064). A key the selection omits makes an
///   erased row reappear.
/// - every **declared typed attribute column** the projection names (ADR-0090
///   decision 4). A declared column occupies a schema index at or above
///   [`FIRST_DECLARED_COL`]; DataFusion already folds a residual-filter column
///   into the projection it hands the scan, so a declared column named only in
///   a `WHERE` clause is still decoded. This adds the declared key to the
///   selection exactly like the content- and erasure-predicate contributors do.
///   Since #278/ADR-0093, an I64/Bool comparison or a Str/Bytes equality on a
///   declared column of either source IS extracted into the prune-only channel
///   (`crate::logs_pushdown::extract_logs`) -- see that module's doc for the
///   exact allowlist. The declared column is still, separately, added to the
///   selection here regardless, because the prune channel narrows candidate
///   blocks but never substitutes for DataFusion's own Inexact residual
///   re-evaluation of the original predicate above the scan.
/// - every **declared body column** the projection names (ADR-5699), which
///   selects its `(path, type)` column in an object that extracted the path and
///   `body` in one that did not. The width counts the path and not the body,
///   since which objects lack the column is not known before their footers are
///   read.
///
/// The prune-only channel contributes nothing: its arms drive POSTINGS block
/// pruning and are never evaluated per row, so no page has to be decoded for
/// them.
///
/// Resource and scope attributes cost nothing to keep: they live in STREAM_DIR,
/// reached through `stream_ref`, not in a block column. So an erasure subject
/// named only at resource level is matched under any selection.
fn resolve_columns(
    projection: &[usize],
    content: &[Predicate],
    erasure: &[ErasurePredicate],
    declared: &[DeclaredColumn],
    attr_keys: &[String],
    full_len: usize,
) -> ResolvedColumns {
    // Accumulated as sets first, and turned into a `ColumnSelection` below, so
    // the same walk that decides what to decode also counts how many distinct
    // object columns that is. Counting from the finished selection is not an
    // option (it exposes no width), and a second walk beside this one would be
    // free to drift from it.
    let mut all = false;
    let mut all_attrs = false;
    let mut fixed: BTreeSet<usize> = BTreeSet::new();
    let mut attrs: BTreeSet<String> = BTreeSet::new();
    let mut body_paths: BTreeSet<(Vec<String>, BodyPathType)> = BTreeSet::new();

    for &i in projection {
        match i {
            // `ts` is always decoded; naming it changes nothing.
            LOG_COL_TS => {}
            LOG_COL_OBSERVED_TS
            | LOG_COL_SEVERITY_NUM
            | LOG_COL_SEVERITY_TEXT
            | LOG_COL_BODY
            | LOG_COL_TRACE_ID
            | LOG_COL_SPAN_ID
            | LOG_COL_FLAGS => {
                fixed.insert(i);
            }
            // The merged `attrs` map exposes every key, so referencing it at
            // all means every dynamic column plus the overflow.
            LOG_COL_ATTRS => all_attrs = true,
            // A synthetic per-key attribute column (index >= full_len): decode
            // exactly that key's FIELD_DIR column(s) plus `attrs_raw`, the same
            // per-key selection a declared column resolves to (issue #1768).
            // This is what keeps the whole `attrs` map off the selection so the
            // scan decodes one key's pages instead of every dynamic column.
            other if other >= full_len => match attr_keys.get(other - full_len) {
                Some(key) => {
                    attrs.insert(key.clone());
                }
                None => all = true,
            },
            // A declared typed attribute column (FIRST_DECLARED_COL..full_len):
            // decode exactly that key's dynamic column, the same per-key path
            // an erasure predicate uses. `i` here is never a fixed index
            // (0..=8 are matched above), so the subtraction cannot underflow;
            // `declared.get` fails open (decode everything) only if the index
            // is somehow past the declared set, which `LogsScanExec::new`'s
            // projection validation already rules out.
            other => match other
                .checked_sub(FIRST_DECLARED_COL)
                .and_then(|k| declared.get(k))
            {
                // A body column: its column where the object extracted the
                // path, the body where it did not, chosen per object.
                Some(dc) => match (dc.body_path(), dc.attribute_key()) {
                    (Some(path), _) => match body_path_type(dc.ty) {
                        Some(ty) => {
                            body_paths.insert((path.to_vec(), ty));
                        }
                        None => all = true,
                    },
                    (None, Some(key)) => {
                        attrs.insert(key.to_string());
                    }
                    (None, None) => all = true,
                },
                None => all = true,
            },
        }
    }
    for p in content {
        content_columns(p, &mut fixed, &mut attrs, &mut body_paths);
    }
    for p in erasure {
        for (key, _) in p.matchers() {
            attrs.insert(key.clone());
        }
    }

    let selection = if all {
        ColumnSelection::all()
    } else {
        let mut sel = ColumnSelection::fixed_only();
        for &i in &fixed {
            sel = match i {
                LOG_COL_OBSERVED_TS => sel.with_observed_ts(),
                LOG_COL_SEVERITY_NUM => sel.with_severity_num(),
                LOG_COL_SEVERITY_TEXT => sel.with_severity_text(),
                LOG_COL_BODY => sel.with_body(),
                LOG_COL_TRACE_ID => sel.with_trace_id(),
                LOG_COL_SPAN_ID => sel.with_span_id(),
                // `fixed` is only ever filled from the arm above, which admits
                // exactly the seven names matched here; `flags` is the last.
                _ => sel.with_flags(),
            };
        }
        if all_attrs {
            sel = sel.with_all_attrs();
        }
        for key in &attrs {
            sel = sel.with_attr(key.clone());
        }
        for (path, ty) in &body_paths {
            sel = sel.with_body_path_or_body(path.clone(), *ty);
        }
        sel
    };
    let width = if all || all_attrs {
        None
    } else {
        Some(IMPLICIT_OBJECT_COLUMNS + fixed.len() + attrs.len() + body_paths.len())
    };
    ResolvedColumns { selection, width }
}

/// Add every column an exact content predicate reads. `TsRange` and `StreamIn`
/// need only the two always-decoded fixed columns.
fn content_columns(
    pred: &Predicate,
    fixed: &mut BTreeSet<usize>,
    attrs: &mut BTreeSet<String>,
    body_paths: &mut BTreeSet<(Vec<String>, BodyPathType)>,
) {
    match pred {
        Predicate::And(arms) => {
            for a in arms {
                content_columns(a, fixed, attrs, body_paths);
            }
        }
        // `NumRange` is prune-only (ADR-0095 decision 6): it never reaches the
        // exact content channel, so it reads no columns, same as ts/stream. The
        // planner-side pushdown that would emit it is #278's job. `NumNotEq` is
        // prune-only on the same terms, and so is `TraceIdPresent`.
        Predicate::TsRange { .. }
        | Predicate::StreamIn(_)
        | Predicate::NumRange { .. }
        | Predicate::NumNotEq { .. }
        | Predicate::TraceIdPresent => {}
        Predicate::HasWord { field, .. }
        | Predicate::AnyHasWord { field, .. }
        | Predicate::HasWordTree { field, .. }
        | Predicate::Equals { field, .. } => match field {
            FieldSel::Body => {
                fixed.insert(LOG_COL_BODY);
            }
            FieldSel::SeverityText => {
                fixed.insert(LOG_COL_SEVERITY_TEXT);
            }
            FieldSel::Attr(name) => {
                attrs.insert(name.clone());
            }
            // The pushdown builds no content arm on a body path. One would read
            // what the column itself reads, at the type of its value.
            FieldSel::BodyPath(path) => {
                let ty = match pred {
                    Predicate::Equals { value, .. } => resolve_value(value).0,
                    _ => FieldType::Str,
                };
                if let Some(ty) = BodyPathType::from_field_type(ty) {
                    body_paths.insert((path.clone(), ty));
                }
            }
        },
        Predicate::Contains { key, .. } => {
            attrs.insert(key.clone());
        }
        Predicate::BodyMatch(_) => {
            fixed.insert(LOG_COL_BODY);
        }
    }
}

/// A prune arm on a body path as the plan line shows it, its path and type
/// (`["user", "id"] i64`), or `None` for an arm on any other field.
fn body_path_arm(arm: &Predicate) -> Option<String> {
    let (field, ty) = match arm {
        Predicate::Equals { field, value } => (field, resolve_value(value).0),
        Predicate::NumRange { field, ty, .. } => (field, *ty),
        Predicate::NumNotEq { field, .. } => (field, FieldType::I64),
        _ => return None,
    };
    let FieldSel::BodyPath(path) = field else {
        return None;
    };
    let ty = match BodyPathType::from_field_type(ty)? {
        BodyPathType::Str => "str",
        BodyPathType::I64 => "i64",
        BodyPathType::Bool => "bool",
    };
    Some(format!("{path:?} {ty}"))
}

/// The query-shape half of the columnar fast-path eligibility rule (ADR-0099
/// decision 2), decided once at plan time. The fast path is taken only when
/// this AND the per-block `has_attrs_raw_page() == false` check both hold;
/// otherwise the row path runs unchanged.
///
/// Two clauses live here because they do not vary per block:
///
/// - **(a) the projection touches only fixed and declared typed columns.** A
///   reference to the merged `attrs` map ([`LOG_COL_ATTRS`]) makes the query
///   ineligible: the map needs the stream-blob overlay the fast path exists to
///   avoid. A declared typed column (index `>= FIRST_DECLARED_COL`) is fine: it
///   is read from a FIELD_DIR column of the view or, for a body column the
///   object does not list, from the view's body page.
/// - **(c) no pending erasure predicate applies.** Erasure exclusion is
///   record-level and has no columnar form yet, so a scan carrying one drains
///   the row path. This clause fails closed on purpose: the failure mode of
///   getting erasure wrong is an erased record served to a client, not a slow
///   query. In practice this also falls out of handling
///   [`ColumnarBlockOutcome::ErasurePending`], but it is asserted here as its
///   own condition so the fast path is never even attempted under erasure.
///
/// Content predicates are deliberately absent: the reader evaluates them into
/// the surviving-row set before the view is handed out, so the fast path never
/// re-evaluates them and their shape cannot make it unsound.
fn columnar_static_eligible(projection: &[usize], erasure: &[ErasurePredicate]) -> bool {
    erasure.is_empty() && projection.iter().all(|&i| i != LOG_COL_ATTRS)
}

/// The identity tuple `fold::entry_identity` uses for `seg`, so a column-
/// stats lookup joins by identity rather than ordinal position (ADR-0850).
/// An L1 (compacted) segment's `writer_id` is `Uuid::nil()` by convention
/// ([`SegmentRef::writer_id`]'s doc); column stats are only ever built for L0
/// entries (a fold-time filter, not enforced here), so an L1 segment's
/// identity simply never matches an entry in the loaded stats and the lookup
/// falls back to scanning it, with no special case needed.
fn segment_identity(seg: &SegmentRef) -> ravel_catalog::EntryIdentity {
    (
        seg.ingest_hour_bucket,
        seg.shard,
        *seg.writer_id.as_bytes(),
        seg.writer_epoch,
        seg.writer_seq,
    )
}

/// Decode `value` as the Arrow scalar `ty` projects to, or `None` when
/// `value`'s oneof kind does not match `ty` (a corrupt or version-mismatched
/// stat). `Str` is unreachable here: callers check for it before ever calling
/// this (see [`LogsScanExec::declared_min_max_all`]).
fn declared_scalar(ty: DeclaredType, value: &ColumnValue) -> Option<ScalarValue> {
    match (ty, value.kind.as_ref()) {
        (DeclaredType::I64, Some(ColumnValueKind::I64(v))) => Some(ScalarValue::Int64(Some(*v))),
        (DeclaredType::Bool, Some(ColumnValueKind::B(v))) => Some(ScalarValue::Boolean(Some(*v))),
        (DeclaredType::Bytes, Some(ColumnValueKind::BytesVal(v))) => {
            Some(ScalarValue::Binary(Some(v.clone())))
        }
        _ => None,
    }
}

/// One segment's coverage of one declared column as one carrier states it.
///
/// `min`/`max` both absent is a coverage statement, not a gap: the column had
/// zero non-null values in that segment, which is exact.
///
/// Only a stamp's coverage ([`stamp_coverage`]) answers a statistic or skips a
/// segment, and its `null_count` passed the row-count clauses before the
/// container [`stamp_coverage`] takes could be built. A `.cstat` entry's
/// coverage ([`cstat_coverage`]) never answers: it is compared with a stamp's,
/// or read only for its defect tally.
#[derive(Clone)]
pub(crate) struct SegmentCoverage {
    pub(crate) min: Option<ScalarValue>,
    pub(crate) max: Option<ScalarValue>,
    pub(crate) null_count: u64,
}

impl SegmentCoverage {
    /// Whether two carriers state the same triple for one segment and column.
    /// Exact equality on all three fields, with no widening or narrowing.
    pub(crate) fn agrees_with(&self, other: &SegmentCoverage) -> bool {
        self.min == other.min && self.max == other.max && self.null_count == other.null_count
    }
}

/// The exact statistics the stamps prove for one declared column over every
/// segment a scan touches, from [`LogsScanExec::declared_min_max_all`].
///
/// `null_count` is `None` when the per-segment NULL counts overflow `u64`
/// when summed; the extrema are still exact in that case.
#[derive(Clone)]
pub(crate) struct DeclaredExactStats {
    pub(crate) min: ScalarValue,
    pub(crate) max: ScalarValue,
    pub(crate) null_count: Option<u64>,
}

/// Keep whichever of `current` and `candidate` is the extreme in the `want`
/// direction, under `ScalarValue`'s own ordering (the comparator DataFusion's
/// `MIN`/`MAX` accumulators apply, which is what makes the shortcut answer the
/// same question the scan would). A tie keeps the incumbent.
fn keep_extreme(
    current: Option<ScalarValue>,
    candidate: ScalarValue,
    want: std::cmp::Ordering,
) -> Option<ScalarValue> {
    match current {
        Some(cur) if candidate.partial_cmp(&cur) != Some(want) => Some(cur),
        _ => Some(candidate),
    }
}

/// The stamp type a declared column of `ty` may carry, or `None` when the
/// ADR-0873 decision 2 allowlist excludes the type.
///
/// The float gate is here, and it is a gate rather than an accident of the
/// current vocabulary: `DeclaredType` has no float variant today (ADR-0090
/// declares four types), and when ADR-0101's declarable `f64` lands, this
/// exhaustive match stops compiling until someone decides its comparator, its
/// NaN rule, and its `-0.0` rule -- rather than the new type quietly reaching
/// a `Precision::Exact` extremum through a wildcard arm. An excluded type has
/// no stamp, which is not an error: its statistics questions are answered by
/// the scan.
fn stamp_type_of(ty: DeclaredType) -> Option<DeclaredStatType> {
    match ty {
        DeclaredType::I64 => Some(DeclaredStatType::I64),
        DeclaredType::Bool => Some(DeclaredStatType::Bool),
        // Unbounded byte strings: a stamped extremum would put arbitrary user
        // data on the commit record and the hot resolve path, and truncating
        // it would make the stat a bound rather than an extremum.
        DeclaredType::Str | DeclaredType::Bytes => None,
    }
}

/// One stamped extremum as the Arrow scalar `ty` projects to, or `None` when
/// the stamp's value kind disagrees with `ty`.
fn stamp_scalar(ty: DeclaredType, value: DeclaredStatValue) -> Option<ScalarValue> {
    match (ty, value) {
        (DeclaredType::I64, DeclaredStatValue::I64(v)) => Some(ScalarValue::Int64(Some(v))),
        (DeclaredType::Bool, DeclaredStatValue::Bool(b)) => Some(ScalarValue::Boolean(Some(b))),
        _ => None,
    }
}

/// What the `SegmentRef` stamps say about `declared` for one segment, or
/// `None` when they say nothing usable: an excluded type, no entry for the
/// column, or an entry this query cannot read (its `declared_type` or a value
/// kind disagreeing with the type the tenant declares the column as).
///
/// The parameter is [`DeclaredColumnStats`], the validated container, not a
/// slice of entries, and the signature is the argument: callers trust the NULL
/// count returned here with no further check (summed into `COUNT(col)`, and
/// compared with `sample_count` to skip an all-NULL segment), so this
/// function's correctness rests on the entries having passed the full
/// statistics validity predicate, row-count clauses included.
/// `DeclaredColumnStats`'s only non-empty constructor is `from_validated`, so
/// possessing one is that proof (ADR-0873 decision 2), and a caller cannot
/// satisfy this signature with entries it decoded itself. A
/// `&[DeclaredColumnStat]` parameter would leave the same claim resting on a
/// caller invariant nothing checks, which is the #970 shape.
///
/// Because the container is the validated form, at most one entry names the
/// column (ADR-0873 clause 6 drops every occurrence of a duplicated name, so a
/// duplicate arrives here as no entry at all) and the lookup is a lookup rather
/// than a pick between claims.
///
/// `None` for a body column: a stamp of its SQL name is an attribute's.
pub(crate) fn stamp_coverage(
    declared: &DeclaredColumn,
    stamps: &DeclaredColumnStats,
) -> Option<SegmentCoverage> {
    let stat_type = stamp_type_of(declared.ty)?;
    let stat = stamps.column(declared.attribute_key()?)?;
    if stat.declared_type() != stat_type {
        return None;
    }
    // A one-sided pair cannot exist in the validated form (clause 2), so
    // mapping each side independently cannot produce one here either.
    let min = match stat.min() {
        Some(v) => Some(stamp_scalar(declared.ty, v)?),
        None => None,
    };
    let max = match stat.max() {
        Some(v) => Some(stamp_scalar(declared.ty, v)?),
        None => None,
    };
    Some(SegmentCoverage {
        min,
        max,
        null_count: stat.null_count(),
    })
}

/// The one `.cstat` entry naming `key` in `seg_stats`, or `None` when no figure
/// that entry carries may be granted `Precision::Exact`: no entry for the
/// column, more than one entry under the name (`unique_column_stat` refuses to
/// pick between two claims about one immutable object), or row accounting
/// (`non_null_count + null_count`) that does not reconcile against the joined
/// [`SegmentRef::sample_count`].
///
/// This is ADR-0873 decision 2 clause 4's `.cstat` arm, and it binds here rather
/// than in `unique_column_stat` because the reconciliation needs the joined
/// segment, which a lookup over one segment's entry list does not have. Every
/// `.cstat` read goes through this wrapper -- [`cstat_coverage`] and
/// [`merged_view_entry`], the second being the only route by which
/// [`LogsScanExec::declared_not_equal_count`],
/// [`LogsScanExec::declared_group_counts`] and
/// [`LogsScanExec::declared_column_sum`] reach an entry -- so a new path cannot
/// reach an entry without the gate (#1037).
///
/// The refusal covers the WHOLE entry -- extrema, dictionary and sum alike --
/// because a stale or miscounted entry describes rows this immutable object does
/// not have, or omits rows it does, so no figure it carries describes the object
/// the query reads. The add is checked, so an overflowing sum is itself a
/// disagreement rather than a wrap.
///
/// The two DEFECT refusals, a duplicated column name and a row-accounting
/// disagreement, each report one drop observation under [`StatCarrier::Cstat`]
/// per read; the metric has observation semantics, so a defective entry read by
/// two paths of one statement is counted by each. An absent entry is not a
/// defect and is not counted: it is the ordinary uncovered state of every tenant
/// whose fold never built that column.
fn reconciled_column_stat<'a>(
    seg_stats: &'a ColumnStatsSegment,
    seg: &SegmentRef,
    key: &str,
) -> Option<&'a ColumnStat> {
    let stat = match unique_column_stat(seg_stats, key) {
        Some(stat) => stat,
        None => {
            // `unique_column_stat` folds "no entry" and "more than one entry"
            // into one `None`, and only the second is a defect: a duplicated
            // name means no rule can pick the right claim about one immutable
            // object. Re-deriving which case it was costs one pass over the
            // entries of one segment, on the refusal path only.
            let duplicated = seg_stats.columns.iter().any(|column| column.name == key);
            if duplicated {
                observe_declared_stat_drops(StatCarrier::Cstat, 1);
            }
            return None;
        }
    };
    let accounted = stat.non_null_count.checked_add(stat.null_count);
    if accounted != Some(seg.sample_count) {
        observe_declared_stat_drops(StatCarrier::Cstat, 1);
        return None;
    }
    Some(stat)
}

/// What the loaded `.cstat` object says about `declared` for one segment, or
/// `None` when that carrier grants nothing: no object, no entry for this
/// segment, no entry for the column, more than one entry under the column's
/// name (`unique_column_stat` refuses to pick), an entry whose extrema
/// presence disagrees with its `non_null_count` in either direction (#970), an
/// entry whose row accounting (`non_null_count + null_count`) does not
/// reconcile against the joined [`SegmentRef::sample_count`] (#1023), or a
/// value of the wrong kind.
///
/// Three of those refusals are DEFECTS rather than absences, and each reports
/// one drop observation under [`StatCarrier::Cstat`] (ADR-0873 decision 2's
/// metric, whose stamp-carrier labels are fed by the carrier reads in
/// `ravel-commit`): a duplicated column name and a row-accounting disagreement
/// with the joined `sample_count`, both in [`reconciled_column_stat`], plus a
/// presence contradiction here. The other refusals are not counted, and the
/// distinction is the point of the metric: an absent object, an absent segment
/// entry, and an absent column entry are the ordinary uncovered state of every
/// tenant whose fold never built that column, while a value of a kind the
/// tenant's current declared type does not match is a legal consequence of
/// re-declaring a column, not a writer bug.
///
/// The entry tallies the record-level cells only, so what it says is not what
/// SQL returns for a row whose value comes from its resource or scope
/// attributes; see [`segment_declared_coverage`].
pub(crate) fn cstat_coverage(
    declared: &DeclaredColumn,
    seg: &SegmentRef,
    seg_stats: Option<&ColumnStatsSegment>,
) -> Option<SegmentCoverage> {
    let stat = reconciled_column_stat(seg_stats?, seg, declared.attribute_key()?)?;
    entry_coverage(declared, stat)
}

/// [`cstat_coverage`] for an entry [`reconciled_column_stat`] already granted.
fn entry_coverage(declared: &DeclaredColumn, stat: &ColumnStat) -> Option<SegmentCoverage> {
    // The presence clause is called, not restated: `LoadedColumnStats` has a
    // public constructor and can be populated by a carrier that never decoded
    // an object, so the check has to bind here, where coverage is granted.
    if validate_min_max_presence(stat).is_err() {
        observe_declared_stat_drops(StatCarrier::Cstat, 1);
        return None;
    }
    let min = match stat.min.as_ref() {
        Some(v) => Some(declared_scalar(declared.ty, v)?),
        None => None,
    };
    let max = match stat.max.as_ref() {
        Some(v) => Some(declared_scalar(declared.ty, v)?),
        None => None,
    };
    Some(SegmentCoverage {
        min,
        max,
        null_count: stat.null_count,
    })
}

/// The loaded `.cstat` entry for `seg`, joined by content hash and then by
/// segment identity, or `None` when no statistics are loaded or none name it.
pub(crate) fn segment_column_stats<'a>(
    column_stats: Option<&'a LoadedColumnStats>,
    seg: &SegmentRef,
) -> Option<&'a ColumnStatsSegment> {
    column_stats.and_then(|stats| stats.stat_for(&seg.content_hash, &segment_identity(seg)))
}

/// This segment's exact coverage of one declared column, which is its
/// `SegmentRef` stamp, where `seg_stats` is [`segment_column_stats`] for `seg`.
///
/// SQL returns the merged value for a declared column: the record's own
/// attribute when the record sets the key, otherwise the stream's resource or
/// scope attribute of the same name. The stamp is folded from that merged
/// value. A `.cstat` entry tallies the record-level cells only, so a row whose
/// value comes from its resource or scope reads NULL to the entry, and the
/// entry's extrema and NULL count can differ from the stamp's with neither
/// carrier wrong. The entry therefore never answers and is never compared with
/// the stamp here: a segment the stamp does not cover declines the column even
/// when a `.cstat` entry covers it, and where both exist the stamp's triple is
/// returned as is. The entry is still read when one was loaded, so a defective
/// one is counted on the [`StatCarrier::Cstat`] drop tally. The executor loads
/// the column statistics only for a statement with an aggregate shape the
/// metadata-only rewrite answers (`SqlExecutor::logs_column_stats_eligible`,
/// issue #3244), so through it a statement with no such shape, a lone
/// `MIN`/`MAX` among them, reaches this with `seg_stats` `None` and tallies
/// nothing. The read is
/// also limited to segments this is called for:
/// [`LogsScanExec::declared_min_max_all`] stops calling it for a column at the
/// first touched segment with no stamp for that column, so on a stamp-less
/// tenant only the first touched segment's entry is read on that path.
///
/// `None` declines the column for this segment: a `Str` column (no scalar form
/// on the statistics paths), or a segment with no usable stamp for it.
pub(crate) fn segment_declared_coverage(
    declared: &DeclaredColumn,
    seg: &SegmentRef,
    seg_stats: Option<&ColumnStatsSegment>,
) -> Option<SegmentCoverage> {
    if matches!(declared.ty, DeclaredType::Str) {
        return None;
    }
    let _ = cstat_coverage(declared, seg, seg_stats);
    stamp_coverage(declared, &seg.declared_column_stats)
}

/// The `.cstat` entry for `declared` on `seg` when it may answer for the
/// merged value SQL returns, or `None`.
///
/// The entry describes the record-level cells only (see
/// [`segment_declared_coverage`]), and the dictionary and sum the exact
/// aggregate paths read have no counterpart on the stamp. The entry is used
/// only when the segment's stamp states the same `min`, `max` and NULL count:
/// every row the entry counts as non-null sets the key on the record, which is
/// the value SQL reads for that row, so equal NULL counts mean no row took its
/// value from the resource or scope. A segment with no stamp for the column,
/// or whose stamp differs from the entry, declines.
fn merged_view_entry<'a>(
    declared: &DeclaredColumn,
    seg: &SegmentRef,
    seg_stats: &'a ColumnStatsSegment,
) -> Option<&'a ColumnStat> {
    let stat = reconciled_column_stat(seg_stats, seg, declared.attribute_key()?)?;
    let stamp = stamp_coverage(declared, &seg.declared_column_stats)?;
    stamp
        .agrees_with(&entry_coverage(declared, stat)?)
        .then_some(stat)
}

/// Which carrier answered one segment's figure for one declared column
/// (ADR-4628 decision 5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FigureCarrier {
    /// The segment's own stamp (`SegmentRef::declared_column_stats`).
    Stamp,
    /// The loaded `.cstat` entry [`merged_view_entry`] grants.
    Cstat,
}

/// The figure a statistics reader asks [`resolve_segment_figure`] for.
#[derive(Clone, Copy, Debug)]
pub(crate) enum FigureRequest<'a> {
    /// The exact sum and non-null count of an `I64` column.
    Sum,
    /// The count of non-null rows not equal to the literal, which is already
    /// the column's own scalar type ([`literal_stat_value`]).
    NotEqual(&'a ScalarValue),
}

/// One segment's figure for one declared column, from one carrier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SegmentFigure {
    Sum { sum: i128, non_null_count: u64 },
    NotEqual(u64),
}

/// `literal` as a stamp value of `declared`'s own type, or `None` when its
/// scalar type is not the column's (`Int64` for `I64`, `Boolean` for `Bool`)
/// or it is NULL.
fn literal_stat_value(
    declared: &DeclaredColumn,
    literal: &ScalarValue,
) -> Option<DeclaredStatValue> {
    match (declared.ty, literal) {
        (DeclaredType::I64, ScalarValue::Int64(Some(v))) => Some(DeclaredStatValue::I64(*v)),
        (DeclaredType::Bool, ScalarValue::Boolean(Some(b))) => Some(DeclaredStatValue::Bool(*b)),
        _ => None,
    }
}

/// The stamp entry for `declared` together with its coverage, under the same
/// checks [`stamp_coverage`] applies (eligible type, the entry's declared type
/// equal to the column's, value kinds matching).
fn stamp_entry<'a>(
    declared: &DeclaredColumn,
    stamps: &'a DeclaredColumnStats,
) -> Option<(
    &'a ravel_types::declared_stats::DeclaredColumnStat,
    SegmentCoverage,
)> {
    let coverage = stamp_coverage(declared, stamps)?;
    Some((stamps.column(declared.attribute_key()?)?, coverage))
}

/// The stamp's answer to `request` for one segment, or `None` when the stamp
/// does not carry it: no usable entry, an absent field, or a not-equal
/// literal that none of ADR-4628 decision 5's three cases covers.
fn stamp_figure(
    declared: &DeclaredColumn,
    seg: &SegmentRef,
    request: FigureRequest<'_>,
) -> Option<SegmentFigure> {
    let (stat, coverage) = stamp_entry(declared, &seg.declared_column_stats)?;
    let non_null_count = seg.sample_count.checked_sub(coverage.null_count)?;
    match request {
        FigureRequest::Sum => {
            if stat.declared_type() != DeclaredStatType::I64 {
                return None;
            }
            Some(SegmentFigure::Sum {
                sum: stat.sum()?,
                non_null_count,
            })
        }
        FigureRequest::NotEqual(literal) => {
            let lit = literal_stat_value(declared, literal)?;
            let equal = stamp_equal_count(stat, lit, non_null_count)?;
            Some(SegmentFigure::NotEqual(non_null_count.checked_sub(equal)?))
        }
    }
}

/// Rows of one stamped segment whose value equals `lit`, which has the
/// stamp's type: the zero count when `lit` is the type's zero and the stamp
/// carries one; 0 when `lit` lies outside `[min, max]` or no non-null row
/// exists; every non-null row when `min == max == lit`; otherwise `None`.
///
/// Over a segment with non-null rows, two zero counts contradict the
/// extrema, and for either the stamp answers nothing for that segment, so
/// the resolver falls to the `.cstat` entry or declines: a zero count of 0
/// beside a `min` or `max` that is the zero (an extremum is a value some row
/// holds), and a zero count equal to the non-null count beside a `min` or
/// `max` that is not the zero (every non-null row would be the zero).
fn stamp_equal_count(
    stat: &ravel_types::declared_stats::DeclaredColumnStat,
    lit: DeclaredStatValue,
    non_null_count: u64,
) -> Option<u64> {
    let is_zero = matches!(
        lit,
        DeclaredStatValue::I64(0) | DeclaredStatValue::Bool(false)
    );
    if is_zero && let Some(zero_count) = stat.zero_count() {
        let min_zero = stat.min() == Some(lit);
        let max_zero = stat.max() == Some(lit);
        if non_null_count > 0
            && ((zero_count == 0 && (min_zero || max_zero))
                || (zero_count == non_null_count && !(min_zero && max_zero)))
        {
            return None;
        }
        return Some(zero_count);
    }
    let (Some(min), Some(max)) = (stat.min(), stat.max()) else {
        // Absent extrema state that no row is non-null.
        return (non_null_count == 0).then_some(0);
    };
    let same_type = |v: DeclaredStatValue| v.stat_type() == lit.stat_type();
    if !same_type(min) || !same_type(max) {
        return None;
    }
    let rank = |v: DeclaredStatValue| match v {
        DeclaredStatValue::I64(v) => i128::from(v),
        DeclaredStatValue::Bool(b) => i128::from(b),
    };
    let (lo, hi, l) = (rank(min), rank(max), rank(lit));
    if l < lo || l > hi {
        return Some(0);
    }
    if lo == l && hi == l {
        return Some(non_null_count);
    }
    None
}

/// The granted `.cstat` entry's answer to `request` for one segment, or
/// `None`: no statistics loaded, no entry for the segment, an entry
/// [`merged_view_entry`] refuses, no stored sum, or (not-equal) a dictionary
/// not loaded, omitted, or not summing to the entry's non-null count.
fn cstat_figure(
    declared: &DeclaredColumn,
    seg: &SegmentRef,
    column_stats: Option<&LoadedColumnStats>,
    request: FigureRequest<'_>,
) -> Option<SegmentFigure> {
    let stats = column_stats?;
    if let FigureRequest::NotEqual(_) = request
        && !stats.dictionary_loaded(declared.attribute_key()?)
    {
        return None;
    }
    let seg_stats = stats.stat_for(&seg.content_hash, &segment_identity(seg))?;
    let stat = merged_view_entry(declared, seg, seg_stats)?;
    match request {
        FigureRequest::Sum => Some(SegmentFigure::Sum {
            sum: i128::from(stat.sum?),
            non_null_count: stat.non_null_count,
        }),
        FigureRequest::NotEqual(literal) => {
            if !stat.dictionary_present {
                return None;
            }
            let mut matching: u64 = 0;
            let mut dict_total: u64 = 0;
            for entry in &stat.dictionary {
                let value = entry.value.as_ref()?;
                let v = declared_scalar(declared.ty, value)?;
                if v == *literal {
                    matching = matching.checked_add(entry.count)?;
                }
                dict_total = dict_total.checked_add(entry.count)?;
            }
            // An entry whose dictionary does not account for its non-null
            // count is rejected at load; decline here too.
            if dict_total != stat.non_null_count {
                return None;
            }
            Some(SegmentFigure::NotEqual(
                stat.non_null_count.checked_sub(matching)?,
            ))
        }
    }
}

/// One segment's figure for one declared column from exactly one carrier
/// (ADR-4628 decision 5): the stamp when it carries the figure, else the
/// `.cstat` entry [`merged_view_entry`] grants, else `None`, which declines
/// the whole statement. Figures from the two carriers are never added or
/// mixed for one segment; granting the entry still compares the stamp's min,
/// max and NULL count with the entry's.
///
/// Every exactness condition of the statement (pending erasure, filters, ts
/// containment) is the caller's to check first
/// ([`LogsScanExec::metadata_rewrite_stats_are_exact`]); this answers only
/// for the segment's whole row set.
///
/// When the stamp answers, the segment's `.cstat` entry is still read through
/// [`merged_view_entry`] for the [`StatCarrier::Cstat`] drop tally, and the
/// result is discarded: the figure and carrier returned do not change. That
/// read runs only when a `.cstat` object is already loaded and names the
/// segment; it reads the loaded statistics in memory, issues no I/O, and
/// triggers no load.
pub(crate) fn resolve_segment_figure(
    declared: &DeclaredColumn,
    seg: &SegmentRef,
    column_stats: Option<&LoadedColumnStats>,
    request: FigureRequest<'_>,
) -> Option<(FigureCarrier, SegmentFigure)> {
    match request {
        FigureRequest::Sum => {
            if declared.ty != DeclaredType::I64 {
                return None;
            }
        }
        FigureRequest::NotEqual(literal) => {
            literal_stat_value(declared, literal)?;
        }
    }
    if let Some(figure) = stamp_figure(declared, seg, request) {
        let _ =
            segment_column_stats(column_stats, seg).map(|s| merged_view_entry(declared, seg, s));
        return Some((FigureCarrier::Stamp, figure));
    }
    cstat_figure(declared, seg, column_stats, request).map(|figure| (FigureCarrier::Cstat, figure))
}

/// The `None`-valued Arrow scalar `ty` projects to, for a declared column
/// whose exact MIN/MAX is `NULL` (every covered segment's column entirely
/// null, or zero segments). `Str` is unreachable, matching [`declared_scalar`].
fn declared_null_scalar(ty: DeclaredType) -> ScalarValue {
    match ty {
        DeclaredType::I64 => ScalarValue::Int64(None),
        DeclaredType::Bool => ScalarValue::Boolean(None),
        DeclaredType::Bytes => ScalarValue::Binary(None),
        DeclaredType::Str => ScalarValue::Utf8(None),
    }
}

/// Exact `GROUP BY <declared column>, COUNT(*)` result from
/// [`LogsScanExec::declared_group_counts`] (ADR-0850's q08 shape): one exact
/// count per distinct non-null value, plus the count of NULL rows kept
/// separately so a caller can decide whether SQL's NULL group applies (it
/// does when `null_count > 0`, and a zero-segment or all-null scan still
/// answers correctly with `counts` empty and `null_count` set accordingly).
pub(crate) struct DeclaredGroupCounts {
    pub(crate) counts: Vec<(ScalarValue, u64)>,
    pub(crate) null_count: u64,
    /// The touched segments, every one answered from its `.cstat` entry.
    pub(crate) segments: usize,
}

/// Exact aggregate inputs for the `SUM(col + k)` and `AVG(col)` decompositions
/// (ADR-0850's q03/q04/q30 shapes, #861), from
/// [`LogsScanExec::declared_column_sum`]: the exact sum of every touched
/// segment's non-null values, in `i128` so the cross-segment fold cannot
/// overflow, plus the exact count of those non-null rows. `SUM(col + k)` is
/// `sum + k * non_null_count`, `AVG(col)` is `sum / non_null_count`, and both
/// are `NULL` when `non_null_count == 0` (SQL sum/avg over all-null or zero-row
/// input), so the caller needs both figures.
pub(crate) struct DeclaredColumnSum {
    pub(crate) sum: i128,
    pub(crate) non_null_count: u64,
    /// The carrier [`resolve_segment_figure`] answered each touched segment
    /// from, in touched-segment order.
    pub(crate) carriers: Vec<FigureCarrier>,
}

/// The exact `COUNT(*) WHERE col <> lit` from
/// [`LogsScanExec::declared_not_equal_count`], with the carrier each touched
/// segment's count came from, in touched-segment order.
pub(crate) struct DeclaredNotEqualCount {
    pub(crate) count: u64,
    pub(crate) carriers: Vec<FigureCarrier>,
}

/// Log segment scan producing block-at-a-time batches over a projection of the
/// public `logs` schema. Declares no ordering (ADR-0087 decision 1).
pub struct LogsScanExec {
    tenant_hash: TenantHash,
    fetcher: LogSegmentFetcher,
    /// Every segment in the snapshot, in snapshot order. The plan resolved
    /// lazily into [`Self::counts`] publishes their units of work (row groups
    /// with a read cache, whole segments without) into [`Self::units`], and
    /// partitions take them one at a time.
    segments: Arc<Vec<SegmentRef>>,
    /// The SQL partition count the scan was built for. The declared count is
    /// this with a read cache and this capped at the segment count without
    /// one. Partitions take units from one shared queue until it is empty,
    /// so with fewer units than declared partitions the rest run empty
    /// streams (DataFusion tolerates them).
    target_partitions: usize,
    /// The shared per-segment block plan (surviving-block counts and
    /// whole-segment prune stats), computed once by the first partition to
    /// poll and reused by the rest (ADR-0102). `None` entries are ts-irrelevant
    /// segments that issue no GET.
    counts: Arc<OnceCell<Arc<PlanCounts>>>,
    /// The tier-2 router's answer for this scan, resolved once beside
    /// [`Self::counts`] and kept across a retried plan pass.
    routes: Arc<RoutesCell>,
    /// The queues the planned route's partitions take units from, one per
    /// execution round ([`UnitRounds`]).
    units: Arc<UnitRounds>,
    /// The statement's prefetch pool (ADR-2414 decision A2): every
    /// partition's issued, unconsumed fast-path opens, one slot per
    /// partition, so a partition whose current open the fetch memory budget
    /// refuses can drop all of them, not only its own.
    prefetch_pool: Arc<PrefetchPool>,
    /// The speculative budget each execution of this scan starts under when a
    /// `LIMIT` can end it early (ADR-5480 decision 4), installed with
    /// [`Self::with_speculative_budget`]. `None`, the default, bounds nothing.
    speculative: Option<SpeculativeBudget>,
    /// The [`Admission`] of each execution of this node.
    admissions: Arc<AdmissionRounds>,
    /// The [`first_wave`] of [`Self::segments`], chosen by the first partition
    /// that needs it and read by the rest. Shared with this node's siblings,
    /// which hold the same segments, window, partition count, GET limiter and
    /// [`Self::first_wave_max_object_bytes`].
    first_wave: Arc<std::sync::OnceLock<Vec<usize>>>,
    /// The cap on each object of [`Self::first_wave`]:
    /// [`FIRST_WAVE_MAX_OBJECT_BYTES`], unless a test lowers it.
    first_wave_max_object_bytes: u64,
    /// Inclusive ts bounds for the fetch's [`LogQuery`].
    ts_min: i64,
    ts_max: i64,
    /// Content predicates handed to `RlogReader::scan_pruned` as its per-row
    /// filter: `has_word` and `BodyMatch` arms, exact, and `Contains` arms,
    /// which only drop rows the residual `LIKE` would drop too.
    content: Arc<Vec<Predicate>>,
    /// Prune-only predicates (attribute equalities) handed to the fetch as
    /// `LogQuery::prune`. They drive POSTINGS block pruning inside the reader
    /// and are never evaluated per row, so they cannot change which records the
    /// fetch returns for a block it reads, only which blocks it reads.
    prune: Arc<Vec<Predicate>>,
    /// Exact-key equalities handed to the fetch as `LogQuery::key_equals`, for
    /// the plan's tier-1 KEY_IDX probe (ADR-2707 decision 5). Like `prune`,
    /// they narrow which blocks are read and never which rows a read block
    /// returns. Set by [`Self::with_key_equals`].
    key_equals: Arc<Vec<KeyEquals>>,
    /// The exact-key `IN` set handed to the fetch as `LogQuery::key_in`
    /// (ADR-3692 decision 6), beside `key_equals` and like it prune-only. Set
    /// by [`Self::with_key_in`].
    key_in: Option<Arc<KeyIn>>,
    /// Pending selective-erasure predicates from the resolved snapshot
    /// (ADR-0064 decision 2). Fed to [`LogQuery::with_erasure`] so
    /// `LogSegmentFetcher::fetch`'s existing post-fetch, post-cache filter
    /// (`retain_log_records`) engages; empty when the snapshot has no pending
    /// erasure, which is a no-op there.
    erasure: Arc<Vec<ErasurePredicate>>,
    /// Indices into the resolved full schema this scan emits, in output order.
    /// Always concrete: a `None` projection from DataFusion becomes every index.
    projection: Arc<Vec<usize>>,
    /// The conjuncts the scan evaluates on each batch it builds (ADR-0093,
    /// exact not-equal amendment), bound to the resolved full schema. Empty
    /// unless the provider extracted one.
    row_filters: RowFilters,
    /// `projection` followed by every column `row_filters` reads that it does
    /// not name, in full-schema order: what each batch is built with before
    /// the row filter runs. Equal to `projection` with no row filter.
    build_projection: Arc<Vec<usize>>,
    /// The schema batches are built in: `build_projection`'s fields, then the
    /// row-ref column when `row_refs` is set. Equal to [`Self::schema`] with no
    /// row filter column outside the projection.
    build_schema: SchemaRef,
    /// `row_filters` bound to `build_schema`, with the build columns that form
    /// the output; `None` with no row filter.
    bound_row_filters: Option<Arc<BoundRowFilters>>,
    /// The block columns the reader must decode, resolved once from
    /// `build_projection`, `content`, `erasure`, and `declared` (see
    /// [`resolve_columns`]).
    columns: ColumnSelection,
    /// The share of an object's bytes `columns` is expected to read
    /// ([`ResolvedColumns::fraction_of`]), resolved once beside it. This is what
    /// the whole-segment fast path routes on (issue #862): it is the only input
    /// [`LogSegmentFetcher::ranged_projection_pays`] needs that the catalog
    /// summary does not already carry.
    projected_fraction: f64,
    /// The tenant's declared typed attribute columns (ADR-0090), in schema-
    /// append order. Index `k` here is schema index `FIRST_DECLARED_COL + k`.
    /// Empty for a zero-declaration query, which is byte-identical to the
    /// pre-ADR-0090 scan.
    declared: Arc<Vec<DeclaredColumn>>,
    /// Synthetic per-key attribute columns (issue #1768). Each renders one
    /// `attrs['k']` subscript as a `Utf8` column using the merged map's rules
    /// (record-wins over resource/scope, values rendered as text, NULL for an
    /// absent key), so a projection that reaches the `attrs` map only through
    /// literal-key subscripts drops the whole-map projection: the reader decodes
    /// only these keys' FIELD_DIR columns plus `attrs_raw` (like a declared
    /// column) instead of every dynamic column, and the scan stays on the
    /// columnar fast path. Index `j` here is the synthetic schema index
    /// `full_schema.fields().len() + j`, past every declared column. Empty for
    /// every query the [`crate::attrs_per_key::AttrsPerKeyProjection`] rule did
    /// not rewrite, which is byte-identical to the pre-#1768 scan.
    attr_keys: Arc<Vec<String>>,
    /// Exact per-segment column statistics for the tenant's declared columns
    /// (ADR-0850), loaded once per plan and threaded down from
    /// [`crate::executor::SqlExecutor`]. `None` when no usable column-stats
    /// object exists (nothing folded yet, no configured typed columns, or the
    /// last fold's build/PUT failed): every metadata-only path degrades to
    /// scanning in that case. A live segment no loaded part carries has no
    /// exact statistics either, and a column whose dictionary the load did
    /// not request (`LoadedColumnStats::dictionary_loaded`) has no exact
    /// per-value counts; both are checked at the point of use rather than
    /// here.
    column_stats: Option<Arc<LoadedColumnStats>>,
    /// Whether this scan publishes its per-segment scan timeline
    /// (`SqlConfig::segment_timing`, issue #913). `false` by default,
    /// installed with [`Self::with_segment_timing`]; gates
    /// [`LogScanStream::mark_segment`] to a no-op (no label allocation, no
    /// metric registration) so a production query pays nothing for a
    /// timeline only the bench reporter reads.
    segment_timing: bool,
    /// Segments the provider skipped by declared-column statistics before
    /// building this scan (ADR-2121 D1), published as the
    /// `segments_pruned_by_stats` counter. Installed with
    /// [`Self::with_segments_pruned_by_stats`] and carried across every
    /// rebuild, because the skipped segments are not in [`Self::segments`]
    /// for a rebuild to recount.
    segments_pruned_by_stats: usize,
    /// The row count DataFusion's `LimitPushdown` optimizer rule pushed into
    /// this scan (issue #362), installed with [`Self::with_fetch`]. `None`
    /// (the default) reproduces the pre-#362 scan exactly: every segment this
    /// partition owns is opened.
    ///
    /// Set, it caps each partition's own output at exactly `fetch` rows:
    /// [`LogScanStream`] truncates the batch that reaches it and opens no
    /// further owned segment. The cap must be exact, because `LimitPushdown`
    /// removes the `GlobalLimitExec` above a scan that accepted the fetch, and
    /// a single-partition plan has no `CoalescePartitionsExec` above it either
    /// (issue #2616). With several partitions the `CoalescePartitionsExec`
    /// that absorbed the pushdown applies the cross-partition total. Emitting
    /// fewer than `fetch` while more of a partition's owned data remains would
    /// silently under-answer the query and must never happen.
    fetch: Option<usize>,
    /// The `fetch` of a `FilterExec` above this scan, installed by
    /// [`LogsLimitHint`] when only pass-through nodes sit between them and no
    /// TopK sits above. Unlike [`Self::fetch`] it never truncates output or
    /// stops a partition: the filter above is inexact, so the scan cannot know
    /// how many of its rows the filter keeps. It tells the whole-segment
    /// fast path that the query may stop early, so the serve-if-fits verdict's
    /// directory reads are not awaited before the first open
    /// ([`fast_path_verdict_future`]), and the plan pass that a limit below
    /// the sub-bound segments' rows needs no plan of them
    /// ([`skips_sub_bound_plans`]). A hint below the rows of the relevant
    /// segments also puts the scan under the speculative budget and lets its
    /// whole segments start with a [`first_wave`]
    /// ([`Self::limit_can_end_early`]). Pinned by
    /// `the_hint_does_not_truncate_a_scan_whose_filter_drops_most_rows` and
    /// `a_like_limit_scan_skips_the_verdict_and_a_topk_keeps_it` in
    /// `tests/logs_limit_hint.rs`, and by
    /// `limited_scan_reads_no_whole_object_in_plan` in
    /// `tests/logs_limit_route.rs`.
    limit_hint: Option<usize>,
    /// A dynamic filter pushed into this scan whose leading child is `ts`
    /// (ADR-2677 decision 6), kept for its `ts` threshold and never applied
    /// to a row: the TopK stays the exact evaluator. It changes nothing until
    /// [`ConfirmTopKThreshold`] matches it to an `ORDER BY ts ASC NULLS LAST`
    /// or `ORDER BY ts DESC ... LIMIT k` sort ([`confirmed_direction`]); see
    /// [`Self::active_topk`] and [`TopKThreshold`].
    topk: Option<TopKThreshold>,
    /// The resolved full `logs` schema this scan projects, i.e.
    /// `logs_schema_with_declared(&declared)`. Kept so [`Self::reproject`] can
    /// build a narrower sibling scan over the same table without re-deriving
    /// it (ADR-0774).
    full_schema: SchemaRef,
    /// This scan's output schema: the resolved full schema
    /// (`logs_schema_with_declared(&declared)`) projected by `projection`, plus
    /// the synthetic row-ref column appended when `row_refs` is set.
    schema: SchemaRef,
    /// Whether this scan appends the synthetic `__ravel_row_ref` column
    /// (ADR-0774): one `UInt64` per row packing the row's `(segment ordinal,
    /// surviving-block position, surviving-row position)` address, so a second
    /// phase can re-read exactly the rows a TopK kept. Set only by
    /// [`Self::reproject`], i.e. only by
    /// [`crate::late_materialization::TopKLateMaterialization`]; every other
    /// scan is byte-identical to the pre-ADR-0774 one.
    row_refs: bool,
    /// Whether this scan may take the columnar fast path (ADR-0099 decision 2),
    /// decided once from the query shape: the projection touches only fixed and
    /// declared columns (no `attrs` map), and no pending erasure predicate
    /// applies. The remaining per-block clause (no `attrs_raw` overflow page) is
    /// checked as each block is decoded; see [`columnar_static_eligible`].
    columnar_eligible: bool,
    /// The assignment mode, decided once at construction from
    /// [`LogSegmentFetcher::has_cache`] (ADR-0102, amended by #693). `true` (a
    /// cache is wired) publishes each segment as runs of its surviving row
    /// groups when the scan has more than one partition ([`Self::striped`]),
    /// or under a confirmed `ts` TopK at any partition count
    /// ([`global_order`]), so a segment's row groups spread across
    /// partitions; `false` publishes each
    /// segment as one unit, so an un-cached scan opens each segment exactly
    /// once. Threaded into the stream and [`PlanCounts::publish`]; the same
    /// predicate gates `declared_partitions` above.
    stripe_blocks: bool,
    properties: Arc<PlanProperties>,
    /// This query's phase-split accounting handle (ADR-0044, issue #796),
    /// threaded into every per-partition fetch so log fetches are recorded
    /// like every other funnel, split by phase.
    phase_accounting: PhaseAccounting,
    /// Block-level pruning counters, reported through `EXPLAIN ANALYZE`.
    metrics: ExecutionPlanMetricsSet,
    /// The [`scan::UnitTallies`] of every partition executed so far, which
    /// [`ExecutionPlan::metrics`] publishes beside [`Self::metrics`]. Shared
    /// wherever that set is.
    unit_tallies: Arc<std::sync::Mutex<Vec<scan::UnitTallies>>>,
    /// The objects a body column was read from body text in, which an executed
    /// plan's line names. Shared wherever [`Self::metrics`] is.
    fallback_objects: Arc<FallbackObjects>,
    /// The wanted-bytes rule's estimate, reservations and counters
    /// ([`wanted`]), one per plan node and shared by its partitions. A scan
    /// built from this one shares it wherever it shares [`Self::metrics`]; one
    /// with its own metric set replaces this one while the statement is still
    /// being planned, before the rule holds anything.
    wanted: Arc<WantedRule>,
    /// The one monotonic origin every partition's timeline offsets
    /// (`seg_*_offset`, `first_batch_elapsed`, `stream_elapsed`) are measured
    /// from, so events from different partitions can be ordered against each
    /// other. Taken when the plan node is built, before any partition exists.
    created_at: Instant,
    /// The executor's record of how often each scan has run (issue #3192),
    /// from [`crate::logs_provider::LogsTableProvider::with_scan_executions`].
    /// `None` publishes every execution in [`visit_order`].
    scan_executions: Option<Arc<ScanExecutions>>,
    /// This plan node's publication direction once its first publication has
    /// counted it ([`Alternation::reversed`]), shared with its siblings so
    /// every partition and re-execution round takes the same one.
    reversed: Arc<std::sync::OnceLock<bool>>,
    /// Set by this plan node's first `execute`, which records the scan's
    /// route ([`Self::record_scan_route`]). Shared with its siblings, as
    /// [`Self::metrics`] is.
    route_recorded: Arc<std::sync::Once>,
    /// The statement's byte and request budgets, checked after every plan,
    /// open and row-fetch read completes, before its blocks are decoded.
    budget: ScanBudget,
    /// The tier-2 router's inputs aligned to [`Self::segments`] (ADR-3692
    /// decision 4), set by [`Self::with_key_index_route`]. `None` leaves every
    /// segment to its object's KEY_IDX.
    key_index_route: Option<Arc<LogsKeyIndexRoute>>,
    /// This plan node's id in the re-fetch tracker's partition key
    /// ([`RefetchPartition::scan`], issue #5093), unique in the process and
    /// shared with its siblings, so partition 0 of two scans in one statement
    /// are two partitions.
    refetch_scan: u64,
    /// The whole resolved snapshot and the parts the same resolve returned,
    /// for the count-index shortcut ([`crate::count_index`]); set by the
    /// provider only when `SqlConfig::count_index_reads` is on.
    count_index: Option<Arc<CountIndexSource>>,
}

/// What the count-index reader needs beyond a logs scan's own fields: the
/// unpruned snapshot the provider resolved (validity runs on unpruned
/// groups, ADR-5255 decision 9), the [`SnapshotParts`] the same resolve
/// returned (a value rebuilt with `SnapshotParts::new` carries no references)
/// and the store the `.cidx` objects are read from.
pub(crate) struct CountIndexSource {
    pub(crate) snapshot: Arc<ravel_catalog::Snapshot>,
    pub(crate) parts: SnapshotParts,
    pub(crate) store: Arc<dyn ravel_object_store::ObjectStoreBackend>,
}

/// The next [`LogsScanExec::refetch_scan`].
static NEXT_REFETCH_SCAN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// What the tier-2 router needs beyond a logs scan's segments (ADR-3692
/// decision 4).
pub(crate) struct LogsKeyIndexRoute {
    pub(crate) catalog: Arc<Catalog>,
    /// From the same resolve as the segments; `origin` is parallel to the
    /// segments of the scan holding it.
    pub(crate) parts: SnapshotParts,
    /// A lowered part ceiling; `None` is the ADR's.
    pub(crate) max_probed_parts: Option<usize>,
}

/// A frame decode reservation drawn from the statement's memory pool, so a
/// leaf's decoded bound is counted against the same limit as the scan.
struct PoolLeafBudget(Arc<dyn MemoryPool>);

impl LeafDecodeBudget for PoolLeafBudget {
    fn try_reserve(&self, bytes: u64) -> Result<LeafDecodeGuard, BudgetRefused> {
        let reservation = MemoryConsumer::new("logs key-index leaf").register(&self.0);
        let size = usize::try_from(bytes).map_err(|_| BudgetRefused { bytes })?;
        reservation
            .try_grow(size)
            .map_err(|_| BudgetRefused { bytes })?;
        Ok(LeafDecodeGuard::new(reservation))
    }
}

/// [`LogQuery::is_block_predicate_free`] for route selection, reading a prune
/// list of only `NumNotEq` and `TraceIdPresent` arms as empty
/// ([`prune_is_rewrite_neutral`]) and a content list of only `Contains` and
/// `BodyMatch` arms as empty ([`content_is_route_neutral`]).
///
/// Neither list may move a scan onto the planned route. A `NumNotEq` arm
/// saves less decode than a plan pass costs in wall time, and a `Contains` or
/// `BodyMatch` arm excludes no block in a plan pass at all, since no index
/// covers it. A `TraceIdPresent` arm is decided by the PAGE_DIR every open
/// reads. The whole-segment open still carries all of them: the reader skips
/// every block whose stat proves min == max == the `NumNotEq` literal and
/// every block with no `trace_id` page, from directories the open reads
/// anyway, and evaluates the `Contains` and
/// `BodyMatch` arms per row of every block it decodes. The scan records that open's survivor list for row refs. A
/// content list holding any other arm (`HasWord`, `Equals`) keeps rejecting.
fn route_predicate_free(query: &LogQuery) -> bool {
    let clear_prune = !query.prune.is_empty() && prune_is_rewrite_neutral(&query.prune);
    let clear_content = !query.content.is_empty() && content_is_route_neutral(&query.content);
    if !clear_prune && !clear_content {
        return query.is_block_predicate_free();
    }
    let mut neutral = query.clone();
    if clear_prune {
        neutral.prune.clear();
    }
    if clear_content {
        neutral.content.clear();
    }
    neutral.is_block_predicate_free()
}

/// Which conjunct kept a statement off the predicate-free full-window
/// whole-segment fast path (issue #739). Recorded as a DataFusion counter by
/// [`BlockMetrics::record_fast_path_rejection`] so a report reading the scan's
/// metrics can say why a statement striped instead of guessing from GET counts.
///
/// The variants are exactly the query-wide conjuncts
/// [`LogsScanExec::whole_segment_fast_path`] tests, in the order it tests them,
/// and the first failure wins: a query with both a `HasWord` content predicate
/// and a partial window reports [`Self::BlockPredicate`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FastPathRejection {
    /// The snapshot carries a pending selective erasure (ADR-0064 decision 2).
    PendingErasure,
    /// The query carries a stream-attribute arm, a content arm other than
    /// `Contains` or `BodyMatch`, or a prune-only arm other than `NumNotEq`
    /// or `TraceIdPresent`,
    /// so the plan phase can exclude a block and the survivor count is not the
    /// block count. A prune list of only those two arms and a content list of only
    /// `Contains` and `BodyMatch` arms do not reject (`route_predicate_free`):
    /// the fast path takes them, the open itself drops the blocks the
    /// prune arms rule out, and the reader evaluates the content arms per
    /// row of every block it decodes.
    BlockPredicate,
    /// Some relevant segment is not fully contained in the query window (a
    /// partial ts overlap), or its catalog span is ill-formed (`min > max`), so
    /// containment cannot be proved without reading the segment.
    SegmentNotContained,
    /// Fewer relevant segments than partitions: a whole-segment assignment
    /// would leave partitions empty, which is the striped path's job.
    FewerSegmentsThanPartitions,
    /// The scan is on the threshold route ([`threshold_route`]: a confirmed
    /// `ts` TopK and a read cache), the plan pass plans at least one relevant
    /// segment ([`LogSegmentFetcher::plans_segment`]), and more relevant
    /// segments than partitions have catalog spans that share an instant
    /// ([`overlap_depth`]), so the segment-span skip cannot separate them
    /// (ADR-5173 decision 2). The planned route tests each unit on the `ts`
    /// pair of its own blocks before its fetch. Tested last, so it names
    /// only statements every other conjunct would have let through.
    TopKThreshold,
}

impl FastPathRejection {
    /// The counter name this reason is published under. One static name per
    /// variant, so `EXPLAIN ANALYZE` and any metrics reader see the reason
    /// directly rather than a numeric code they must decode.
    fn metric_name(self) -> &'static str {
        match self {
            FastPathRejection::PendingErasure => "fast_path_rejected_pending_erasure",
            FastPathRejection::BlockPredicate => "fast_path_rejected_block_predicate",
            FastPathRejection::SegmentNotContained => "fast_path_rejected_segment_not_contained",
            FastPathRejection::FewerSegmentsThanPartitions => {
                "fast_path_rejected_fewer_segments_than_partitions"
            }
            FastPathRejection::TopKThreshold => "fast_path_rejected_topk_threshold",
        }
    }
}

/// The per-partition block counters this scan publishes as DataFusion metrics.
///
/// They are the only externally visible difference the prune channel makes:
/// `blocks_total` is what the fetched objects hold, `blocks_scanned` is what the
/// reader actually decoded, and `blocks_pruned_by_postings` is how many
/// candidate blocks POSTINGS removed. Rows are unaffected either way, so an
/// operator watching a prune land watches these, not the result.
#[derive(Clone)]
struct BlockMetrics {
    total: Count,
    scanned: Count,
    pruned_by_postings: Count,
    /// Blocks dropped by a `trace_id IS NOT NULL` conjunct because PAGE_DIR
    /// lists no `trace_id` page for them
    /// ([`ScanStats::blocks_without_trace_id`]).
    pruned_without_trace_id: Count,
    /// Column pages this partition decompressed and decoded.
    pages_decoded: Count,
    /// Column pages this partition walked past because the resolved
    /// [`ColumnSelection`] excluded them. This is the externally visible proof
    /// that column projection reached the page level rather than being a
    /// post-decode filter: a query that touches two of a hundred attributes
    /// leaves this large and `pages_decoded` small.
    pages_skipped: Count,
    /// Integer column value buffers this partition's block decodes built, one
    /// per integer column decoded from its own value page per block
    /// ([`ScanStats::int_values_buffers`], ADR-2773 decision 1).
    int_values_buffers: Count,
    /// Blocks this partition decoded whose rows were all kept without
    /// evaluating the pushed exact predicate, every arm proven by the block's
    /// skip-index bounds ([`ScanStats::blocks_predicate_dropped`], ADR-2773
    /// decision D2).
    blocks_predicate_dropped: Count,
    /// Rows of this partition's decoded blocks the pushed exact predicate was
    /// evaluated over ([`ScanStats::rows_predicate_evaluated`]).
    rows_predicate_evaluated: Count,
    /// Cells this partition's pushed `Contains` arms tested for their needle
    /// ([`ScanStats::contains_cells_tested`], ADR-2773 contains-arm amendment).
    contains_cells_tested: Count,
    /// Rows this partition built and then removed with its row filter
    /// ([`LogsScanExec::row_filters`], ADR-0093 exact not-equal amendment), on
    /// either path, before any of them was emitted or charged
    /// (`answers_match_the_residual_on_every_value_shape`).
    rows_dropped_by_row_filter: Count,
    /// Rows this partition's row path built an `attrs` map for. With a row
    /// filter, only the rows it keeps (ADR-0093, I64 equality amendment;
    /// `row_path_builds_attrs_only_for_rows_the_row_filter_keeps`).
    attrs_rows_built: Count,
    /// The scan's input rows this partition consumed ([`METRIC_ROWS_CONSUMED`]).
    rows_consumed: Count,
    /// String cells this partition UTF-8 validated: the reader's dictionary
    /// entries on either path (undeclared columns included when `attrs` is
    /// projected) and the cells of the all-UTF-8 plain `Str` pages its
    /// columnar exit decoded on a decoded-cache miss for a column the cache
    /// will admit ([`ScanStats::str_cells_validated`]), plus every plain-page
    /// `Str` cell of a surviving row the columnar build's declared and per-key
    /// cursors validated ([`build_columnar_batches`]): every cell of a page
    /// not validated at decode, which is every page with no cache attached
    /// and, with one, a page not all UTF-8 or a non-interactive first touch
    /// the cache did not admit. A column served
    /// from the decoded-column cache adds nothing. The row path's per-cell
    /// plain-page validations are not counted.
    str_cells_validated: Count,
    /// What this partition's declared body columns read from body text, in the
    /// objects that did not extract their path ([`body_columns`]).
    body_fallback: BodyFallback,
    /// String dictionary values arrays this partition's declared `Str` columns
    /// built: one per row group dictionary per scan opening, one per per-block
    /// dictionary page (with a pushed `Contains` arm, one per block that keeps
    /// a row, since the reader narrows each block's dictionary to its
    /// survivors), one per plain-page block, and one per extended copy
    /// built for a set of fallback values, again after the copy was freed
    /// ([`StrValuesCache`], ADR-2773 decision D3).
    str_dict_values_built: Count,
    /// Output batches this partition built through the columnar fast path
    /// (ADR-0099 decisions 2-3), straight from a [`ColumnarBlockView`] with no
    /// `LogRecord` and no `merged_attrs`. The output of the two paths is
    /// identical by construction, so this and [`Self::rowpath_batches`] are the
    /// only externally visible proof of which path a query took.
    columnar_batches: Count,
    /// Output batches this partition built through the row path
    /// ([`build_row_batch`], from the decoded block with no `LogRecord`): an
    /// ineligible query (an `attrs` projection, a pending erasure predicate)
    /// or an eligible one that hit a block carrying an `attrs_raw` overflow
    /// page, including the rest of a segment committed to rows after
    /// `MAX_CONSECUTIVE_ATTR_RAW_FALLBACKS`. Non-empty emitted batches only.
    rowpath_batches: Count,
    /// Relevant segments whose plan phase had to read the whole object rather
    /// than counting survivors from the skip index (#761). Two causes: a
    /// predicate the tail sections cannot decide (a `Contains` or other
    /// non-`has_word` content arm; `has_word` beside such an arm), or an
    /// object at or below the larger
    /// of the block-range threshold and the projection break-even, which the
    /// fetch reads whole in one GET regardless.
    /// Published once by partition 0, so a report can tell a fully-skip-planned
    /// query from one still paying the plan-phase read.
    plan_full_reads: Count,
    /// Planned segments a declared-column or `trace_id` equality read no
    /// block of because the object's KEY_IDX section says the key is absent,
    /// and skip-index survivors of the other planned segments KEY_IDX named
    /// no entry for (ADR-2707 decision 5). Published once by partition 0.
    segments_pruned_by_key_index: Count,
    blocks_pruned_by_key_index: Count,
    /// The width of the [`first_wave`] this execution chose, 0 for a scan with
    /// no wave. A limit can fill before every partition has opened its wave
    /// segment, so it is not a count of segments opened. Published once by
    /// partition 0.
    first_wave_segments: Count,
    /// The tier-2 router's figures and the plan's SKIP_IDX drops (ADR-3692
    /// decision 4), one global counter each under
    /// [`crate::spans_scan::METRIC_KEY_INDEX_FIGURES`], registered only for a
    /// scan carrying a declared-key equality so their presence is what tells
    /// the stats renderer one was pushed down. Published once by partition 0.
    key_index_figures: Option<[Count; 11]>,
    /// Whole-segment fast-path segments this partition opened with one
    /// whole-object GET, and the ones it opened by column chunk instead (issue
    /// #862). Which way the request-cost model routed a statement is otherwise
    /// invisible short of counting store requests, and the two together are this
    /// partition's fast-path segment count, so a report can see both the split
    /// and that nothing fell through it.
    fast_path_whole_object_segments: Count,
    fast_path_ranged_segments: Count,
    /// Wall time this partition spent with a segment open in flight: from the
    /// `NextSegment` arm constructing the open future to the `Opening` arm
    /// seeing it ready. It is the exposed open stall, not network time: an
    /// open can mix cache hits, carried bytes, and real GETs, and the
    /// partition does no decode while it waits.
    open_elapsed: Time,
    /// `Opening` polls that returned `Pending`, the count of times this
    /// partition yielded to the runtime with an open in flight.
    open_pending_polls: Count,
    /// Units this partition opened (on the striped path one per row-group run
    /// it took, so possibly several of one segment; first opens only, the
    /// `attrs_raw` reopen counts under
    /// [`Self::reopens`]).
    segments_opened: Count,
    /// Wall time in `ReopenRows` opens (the `attrs_raw` fallback), kept apart
    /// from [`Self::open_elapsed`] so a fallback's second open is visible.
    reopen_elapsed: Time,
    reopens: Count,
    /// Current fast-path opens (a first open, a consumed prefetch, or the
    /// `attrs_raw` reopen) the fetch memory budget refused and this partition
    /// retried once, after dropping every unconsumed prefetch of the statement
    /// and turning its pipeline off (ADR-2414 decision A2,
    /// [`LogScanStream::on_open_refused`]).
    prefetch_memory_reopens: Count,
    /// Unconsumed prefetches, of any partition of the statement, that this
    /// partition's refused opens dropped ([`PrefetchPool::revoke_all`]). Each
    /// dropped prefetch's segment goes back to its owner's work, to be opened
    /// again at its turn.
    prefetch_revocations: Count,
    /// Retried fast-path opens the fetch memory budget refused again while
    /// sibling partitions held opens, each of which narrowed the statement's
    /// fan-out and parked this partition for a turn
    /// ([`LogScanStream::on_open_refused`], issue #3899).
    fan_out_narrowings: Count,
    /// Wall time in the synchronous decode and Arrow build sites inside
    /// `poll_next`: `next_block_columnar` plus `build_columnar_batches` on the
    /// columnar path, `next_row_block` on the row path. A decode on the read gate
    /// is timed from the job's submission to its return, so this includes the
    /// wait for a permit. Nothing nested is timed twice, and the
    /// buffered-output drain is under [`Self::emit_elapsed`].
    decode_build_elapsed: Time,
    /// Wall time handing buffered output downstream: `emit_next_row_batch`
    /// (which builds the row-path batch) and `emit_next_columnar_batch`.
    emit_elapsed: Time,
    /// This partition's wait on the shared plan barrier, from the stream's
    /// creation to the `Planning` arm seeing the counts. Every partition waits
    /// on the one cell, so the SUM over partitions overstates the query-level
    /// delay; the barrier's own cost is [`Self::plan_init_elapsed`].
    planning_wait_elapsed: Time,
    /// Wall time of the one `compute_plan_counts` run, recorded by whichever
    /// partition's poll initialized the shared cell. Non-zero on exactly one
    /// partition per query, so its sum over partitions is the query's planning
    /// cost counted once.
    plan_init_elapsed: Time,
    /// Offset from the exec's creation to this partition's first emitted
    /// batch, and to the stream reporting `Done`. Both on the exec's clock.
    first_batch_elapsed: Time,
    stream_elapsed: Time,
    /// `poll_next` calls, and how many of them returned `Pending`.
    polls: Count,
    polls_pending: Count,
    /// Blocks of opened segments this partition skipped undecoded because
    /// their stored ts range lay wholly beyond the TopK threshold: minimum
    /// above an ascending TopK's ceiling, maximum below a descending one's
    /// floor (ADR-2677 decision 6, issue #5067; [`TsBound::excludes`]).
    blocks_skipped_by_threshold: Count,
    /// Owned segments (on the striped path, owned shares of a segment) this
    /// partition did not open for their blocks because their ts range lay
    /// wholly beyond the TopK threshold, by the same rule. Their blocks are
    /// not in
    /// [`Self::blocks_skipped_by_threshold`]; on the planned path the plan
    /// phase has already read their footers and counted their blocks in
    /// `blocks_total`. A segment at or under the plan bound that is skipped
    /// here is never read at all, and its blocks are not in `blocks_total`.
    segments_skipped_by_threshold: Count,
    /// The owned blocks ([`OwnedSeg::indices`]) of the planned units counted
    /// in [`Self::segments_skipped_by_threshold`] (ADR-5173 decision 6):
    /// blocks the plan published that no open was issued for. An unplanned
    /// or fast-path segment skipped whole has no block list and adds
    /// nothing.
    blocks_skipped_before_fetch: Count,
    /// Planned units this partition opened under a confirmed TopK (ADR-5173
    /// decision 6): the takes the bound did not exclude. Unplanned and
    /// fast-path segments are not counted, and neither is a row-path reopen
    /// of a unit already counted.
    threshold_units_fetched: Count,
    /// Of [`Self::threshold_units_fetched`], the units this partition decoded
    /// at least one block of. The difference is the units opened that
    /// decoded nothing.
    threshold_units_decoded: Count,
    /// Segments this partition opened without a plan read
    /// ([`PlanCounts::unplanned`], ADR-2677 decision 2): one whole-object GET
    /// each, or the wanted-bytes rule's probe and ranges, pruned in the scan.
    unplanned_segments: Count,
    /// The fast path's ranged-open prefetch depth this partition ran with
    /// (`1` is no prefetch), added once at execute, so the plan-wide sum is
    /// the partitions' depths summed.
    prefetch_share: Count,
}

impl BlockMetrics {
    /// Add the router's figures to [`Self::key_index_figures`], in
    /// [`crate::spans_scan::METRIC_KEY_INDEX_FIGURES`] order. A keyed scan
    /// that did not route publishes zeros.
    fn record_key_index_figures(&self, figures: Option<RoutedFigures>) {
        let (Some(counts), Some(f)) = (&self.key_index_figures, figures) else {
            return;
        };
        let r = f.route;
        let values = [
            r.parts_covered,
            r.parts_uncovered,
            r.parts_beyond_ceiling,
            r.leaves_rejected,
            r.reservations_refused,
            r.leaf_get_requests,
            r.leaf_wire_bytes,
            r.keys_probed,
            r.skipped_by_budget,
            r.parts_over_tier_one,
            f.skip_idx_dropped,
        ];
        for (count, v) in counts.iter().zip(values) {
            count.add(usize::try_from(v).unwrap_or(usize::MAX));
        }
    }

    fn new(
        metrics: &ExecutionPlanMetricsSet,
        partition: usize,
        keyed: bool,
        fallback_objects: &Arc<FallbackObjects>,
    ) -> Self {
        BlockMetrics {
            body_fallback: BodyFallback::new(metrics, partition, fallback_objects),
            key_index_figures: keyed.then(|| {
                std::array::from_fn(|i| {
                    MetricBuilder::new(metrics)
                        .global_counter(crate::spans_scan::METRIC_KEY_INDEX_FIGURES[i])
                })
            }),
            open_elapsed: MetricBuilder::new(metrics).subset_time("open_elapsed", partition),
            open_pending_polls: MetricBuilder::new(metrics)
                .counter("open_pending_polls", partition),
            segments_opened: MetricBuilder::new(metrics).counter("segments_opened", partition),
            reopen_elapsed: MetricBuilder::new(metrics).subset_time("reopen_elapsed", partition),
            reopens: MetricBuilder::new(metrics).counter("reopens", partition),
            prefetch_memory_reopens: MetricBuilder::new(metrics)
                .counter("prefetch_memory_reopens", partition),
            prefetch_revocations: MetricBuilder::new(metrics)
                .counter("prefetch_revocations", partition),
            fan_out_narrowings: MetricBuilder::new(metrics)
                .counter("fan_out_narrowings", partition),
            decode_build_elapsed: MetricBuilder::new(metrics)
                .subset_time("decode_build_elapsed", partition),
            emit_elapsed: MetricBuilder::new(metrics).subset_time("emit_elapsed", partition),
            planning_wait_elapsed: MetricBuilder::new(metrics)
                .subset_time("planning_wait_elapsed", partition),
            plan_init_elapsed: MetricBuilder::new(metrics)
                .subset_time("plan_init_elapsed", partition),
            first_batch_elapsed: MetricBuilder::new(metrics)
                .subset_time("first_batch_elapsed", partition),
            stream_elapsed: MetricBuilder::new(metrics).subset_time("stream_elapsed", partition),
            polls: MetricBuilder::new(metrics).counter("polls", partition),
            polls_pending: MetricBuilder::new(metrics).counter("polls_pending", partition),
            blocks_skipped_by_threshold: MetricBuilder::new(metrics)
                .counter("blocks_skipped_by_threshold", partition),
            segments_skipped_by_threshold: MetricBuilder::new(metrics)
                .counter("segments_skipped_by_threshold", partition),
            blocks_skipped_before_fetch: MetricBuilder::new(metrics)
                .counter("blocks_skipped_before_fetch", partition),
            threshold_units_fetched: MetricBuilder::new(metrics)
                .counter("threshold_units_fetched", partition),
            threshold_units_decoded: MetricBuilder::new(metrics)
                .counter("threshold_units_decoded", partition),
            unplanned_segments: MetricBuilder::new(metrics)
                .counter("segments_unplanned", partition),
            total: MetricBuilder::new(metrics).counter("blocks_total", partition),
            scanned: MetricBuilder::new(metrics).counter("blocks_scanned", partition),
            pruned_by_postings: MetricBuilder::new(metrics)
                .counter("blocks_pruned_by_postings", partition),
            pruned_without_trace_id: MetricBuilder::new(metrics)
                .counter("blocks_pruned_without_trace_id", partition),
            pages_decoded: MetricBuilder::new(metrics).counter("pages_decoded", partition),
            pages_skipped: MetricBuilder::new(metrics).counter("pages_skipped", partition),
            int_values_buffers: MetricBuilder::new(metrics)
                .counter("int_values_buffers", partition),
            blocks_predicate_dropped: MetricBuilder::new(metrics)
                .counter("blocks_predicate_dropped", partition),
            rows_predicate_evaluated: MetricBuilder::new(metrics)
                .counter("rows_predicate_evaluated", partition),
            contains_cells_tested: MetricBuilder::new(metrics)
                .counter("contains_cells_tested", partition),
            rows_dropped_by_row_filter: MetricBuilder::new(metrics)
                .counter("rows_dropped_by_row_filter", partition),
            attrs_rows_built: MetricBuilder::new(metrics).counter("attrs_rows_built", partition),
            rows_consumed: MetricBuilder::new(metrics).counter(METRIC_ROWS_CONSUMED, partition),
            str_cells_validated: MetricBuilder::new(metrics)
                .counter("str_cells_validated", partition),
            str_dict_values_built: MetricBuilder::new(metrics)
                .counter("str_dict_values_built", partition),
            columnar_batches: MetricBuilder::new(metrics).counter("columnar_batches", partition),
            rowpath_batches: MetricBuilder::new(metrics).counter("rowpath_batches", partition),
            plan_full_reads: MetricBuilder::new(metrics).counter("plan_full_reads", partition),
            segments_pruned_by_key_index: MetricBuilder::new(metrics)
                .counter("segments_pruned_by_key_index", partition),
            blocks_pruned_by_key_index: MetricBuilder::new(metrics)
                .counter("blocks_pruned_by_key_index", partition),
            first_wave_segments: MetricBuilder::new(metrics)
                .counter("first_wave_segments", partition),
            fast_path_whole_object_segments: MetricBuilder::new(metrics)
                .counter("fast_path_whole_object_segments", partition),
            fast_path_ranged_segments: MetricBuilder::new(metrics)
                .counter("fast_path_ranged_segments", partition),
            prefetch_share: MetricBuilder::new(metrics).counter("prefetch_share", partition),
        }
    }

    /// Records which way the whole-segment fast path routed one segment (issue
    /// #862). Called once per segment, at its first open; an `attrs_raw`
    /// fallback re-opens the same segment the same way and does not re-count.
    fn record_fast_path_route(&self, by_column_chunk: bool) {
        if by_column_chunk {
            self.fast_path_ranged_segments.add(1);
        } else {
            self.fast_path_whole_object_segments.add(1);
        }
    }

    /// Publishes why this partition did NOT take the whole-segment fast path
    /// (issue #739): one increment on the counter named by `reason`, per
    /// partition, exactly once per `execute` call that struck out. The counter is
    /// created only when a rejection happens, so a statement that takes the fast
    /// path publishes none of these names at all.
    ///
    /// Takes the metrics set rather than living on `self` because the rejection
    /// is decided before the per-partition [`BlockMetrics`] is built, and because
    /// which counter exists depends on the reason.
    fn record_fast_path_rejection(
        metrics: &ExecutionPlanMetricsSet,
        partition: usize,
        reason: FastPathRejection,
    ) {
        MetricBuilder::new(metrics)
            .counter(reason.metric_name(), partition)
            .add(1);
    }

    /// Accumulates one segment's *whole-segment* prune totals: `blocks_total`,
    /// `blocks_pruned_without_trace_id` and `blocks_pruned_by_postings` (the
    /// drop across the postings step alone, `blocks_after_skip` minus
    /// `blocks_after_postings`, so it credits POSTINGS with nothing the skip
    /// index or the bloom did; `saturating_sub` because a degraded postings
    /// section leaves the two counts equal rather than ordered by
    /// construction).
    ///
    /// On the striped path this is recorded once per relevant segment by
    /// partition 0 during planning (ADR-0102), never per partition: several
    /// partitions stripe one segment's blocks, and each re-prunes the whole
    /// segment to open its own subset, so attributing the whole-segment totals
    /// per partition would multiply them. On the predicate-free full-window
    /// whole-segment fast path (#693 part 3) there is no plan phase, but each
    /// segment has exactly one owning partition, so its owner records these
    /// totals once at exhaustion straight from the scan's own stats -- still
    /// exactly once per segment. A pushed `fetch` that stops the owner
    /// mid-segment records them at that stop instead; they are final from the
    /// open, so the figure is the whole segment's. A fast-path segment the
    /// owner never opened, because `fetch` was already met, records none.
    /// Either way the per-partition decode counts come from
    /// [`Self::record_scan`].
    fn record_segment_totals(&self, stats: &ScanStats) {
        self.total.add(stats.blocks_total as usize);
        self.pruned_by_postings.add(
            stats
                .blocks_after_skip
                .saturating_sub(stats.blocks_after_postings) as usize,
        );
        self.pruned_without_trace_id
            .add(stats.blocks_without_trace_id as usize);
    }

    /// Accumulates what one partition's cursor actually decoded: the blocks it
    /// scanned and the column pages it decoded or skipped. Per partition, unlike
    /// [`Self::record_segment_totals`], because each partition decodes only its
    /// own striped subset of a segment's blocks. Summed across every partition
    /// this equals what a single whole-segment scan would have reported for
    /// `blocks_scanned`/`pages_*`. A partition that a pushed `fetch` stops
    /// mid-segment records what its scan decoded up to the stop, so the sum is
    /// then the decode work actually done, not the whole segment's.
    fn record_scan(&self, stats: &ScanStats) {
        self.scanned.add(stats.blocks_scanned as usize);
        self.pages_decoded.add(stats.pages_decoded as usize);
        self.pages_skipped.add(stats.pages_skipped as usize);
        self.int_values_buffers
            .add(stats.int_values_buffers as usize);
        self.blocks_predicate_dropped
            .add(stats.blocks_predicate_dropped as usize);
        self.rows_predicate_evaluated
            .add(stats.rows_predicate_evaluated as usize);
        self.contains_cells_tested
            .add(stats.contains_cells_tested as usize);
        self.str_cells_validated
            .add(stats.str_cells_validated as usize);
    }
}

impl LogsScanExec {
    /// The checked sum of [`SegmentRef::sample_count`] over the segments this
    /// scan touches: its input rows before any filter, or `None` on
    /// overflow.
    pub fn sample_count_total(&self) -> Option<u64> {
        self.segments
            .iter()
            .try_fold(0u64, |acc, seg| acc.checked_add(seg.sample_count))
    }

    /// The scan's input rows consumed so far, summed over its partitions
    /// ([`METRIC_ROWS_CONSUMED`]): readable at any point of an execution,
    /// including at a refusal above the scan.
    pub fn rows_consumed(&self) -> usize {
        self.metrics
            .clone_inner()
            .sum_by_name(METRIC_ROWS_CONSUMED)
            .map_or(0, |value| value.as_usize())
    }

    /// Build a scan over `segments`, whose partitions take its units of work
    /// (row groups or whole segments, see [`PlanCounts::units`]) from one
    /// shared queue: `target_partitions` partitions when `fetcher` carries
    /// ADR-0046's read cache and `min(target_partitions, segments.len())` when it does
    /// not (see the `declared_partitions` comment below), with the given ts
    /// bounds, content predicates, and prune-only predicates. Stream-attribute
    /// equalities are deliberately not accepted: they are not pushed into the
    /// fetch, because a stream-level prune is unsound against the merged `attrs`
    /// column (see the module doc). DataFusion's residual filters attributes.
    ///
    /// `prune` is the POSTINGS channel, not a filter. An empty `prune` makes
    /// this scan read and emit exactly what it did before the channel existed.
    // `tenant_hash` widened this past clippy\'s 7-argument
    // threshold; the codebase allows it at the equivalent sites
    // (scan.rs, ravel-query\'s fetcher.rs).
    /// `full_schema` is the resolved full `logs` schema this scan projects, i.e.
    /// `logs_schema_with_declared(&declared)` for the tenant's `declared`
    /// columns (ADR-0090 decision 3). It is passed in rather than built here so
    /// the provider resolves it once and the projection, batch builder, and
    /// column-set resolution all agree with the schema the planner saw.
    /// `declared` is the same tenant's declared columns in schema-append order,
    /// so [`build_batch`] and [`resolve_columns`] can map a projected declared
    /// index back to its key and type. Both are empty/base for a
    /// zero-declaration query.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        tenant_hash: TenantHash,
        fetcher: LogSegmentFetcher,
        segments: &[SegmentRef],
        target_partitions: usize,
        ts_min: i64,
        ts_max: i64,
        content: Arc<Vec<Predicate>>,
        prune: Arc<Vec<Predicate>>,
        erasure: Arc<Vec<ErasurePredicate>>,
        projection: Option<&Vec<usize>>,
        phase_accounting: PhaseAccounting,
        full_schema: SchemaRef,
        declared: Arc<Vec<DeclaredColumn>>,
    ) -> DFResult<Self> {
        let projection: Option<Vec<usize>> = projection.cloned();
        Self::build(
            tenant_hash,
            fetcher,
            segments,
            target_partitions,
            ts_min,
            ts_max,
            content,
            prune,
            erasure,
            projection,
            phase_accounting,
            full_schema,
            declared,
            Vec::new(),
            false,
            RowFilters::default(),
        )
    }

    /// The same scan over a different projection of the same table, optionally
    /// appending the synthetic row-ref column (ADR-0774).
    ///
    /// Everything that decides which bytes are read -- the tenant, the fetcher,
    /// the segment list, the ts bounds, the content and prune predicates, the
    /// erasure list -- is carried over unchanged, so the narrow phase-1 scan
    /// this builds prunes to the same surviving blocks, in the same order, and
    /// evaluates the same exact content filter over the same surviving rows as
    /// the wide scan it replaces. That identity is what makes a row-ref
    /// resolvable: see [`crate::late_materialization`].
    ///
    /// `projection` is in terms of the resolved FULL schema, exactly like
    /// [`Self::new`]'s.
    pub(crate) fn reproject(&self, projection: Vec<usize>, row_refs: bool) -> DFResult<Self> {
        Self::build(
            self.tenant_hash,
            self.fetcher.clone(),
            &self.segments,
            self.target_partitions,
            self.ts_min,
            self.ts_max,
            Arc::clone(&self.content),
            Arc::clone(&self.prune),
            Arc::clone(&self.erasure),
            Some(projection),
            self.phase_accounting.clone(),
            Arc::clone(&self.full_schema),
            Arc::clone(&self.declared),
            self.attr_keys.as_ref().clone(),
            row_refs,
            self.row_filters.clone(),
        )
        .map(|scan| {
            scan.with_column_stats(self.column_stats.clone())
                .with_segment_timing(self.segment_timing)
                .with_segments_pruned_by_stats(self.segments_pruned_by_stats)
                .with_key_equals(Arc::clone(&self.key_equals))
                .with_key_in(self.key_in.clone())
                .with_fetch_pushed(self.fetch)
                .with_limit_hint(self.limit_hint)
                .with_topk(self.topk.clone())
                .with_scan_executions(self.scan_executions.clone())
                .with_scan_budget(self.budget.clone())
                .with_speculative_budget(self.speculative)
                .with_key_index_route(self.key_index_route.clone())
        })
    }

    /// A sibling scan over the same table that materializes `attr_keys` as
    /// synthetic per-key `Utf8` columns instead of the whole `attrs` map (issue
    /// #1768). `projection` is over this scan's EXTENDED schema: the resolved
    /// full schema (`logs_schema_with_declared`) followed by one `Utf8` field
    /// per entry of `attr_keys`, in `attr_keys` order, so a projection index
    /// `full_schema.fields().len() + j` selects `attr_keys[j]`. The whole-map
    /// projection index [`LOG_COL_ATTRS`] must not appear in `projection`; the
    /// [`crate::attrs_per_key::AttrsPerKeyProjection`] rule that calls this
    /// replaces it with the per-key indices and rewrites the `get_field` above
    /// the scan to match. Everything that decides which bytes are read is
    /// carried over unchanged, so the surviving-block and surviving-row sets are
    /// identical to the wide scan this replaces.
    pub(crate) fn reproject_attr_keys(
        &self,
        projection: Vec<usize>,
        attr_keys: Vec<String>,
    ) -> DFResult<Self> {
        Self::build(
            self.tenant_hash,
            self.fetcher.clone(),
            &self.segments,
            self.target_partitions,
            self.ts_min,
            self.ts_max,
            Arc::clone(&self.content),
            Arc::clone(&self.prune),
            Arc::clone(&self.erasure),
            Some(projection),
            self.phase_accounting.clone(),
            Arc::clone(&self.full_schema),
            Arc::clone(&self.declared),
            attr_keys,
            false,
            self.row_filters.clone(),
        )
        .map(|scan| {
            scan.with_column_stats(self.column_stats.clone())
                .with_segment_timing(self.segment_timing)
                .with_segments_pruned_by_stats(self.segments_pruned_by_stats)
                .with_key_equals(Arc::clone(&self.key_equals))
                .with_key_in(self.key_in.clone())
                .with_fetch_pushed(self.fetch)
                .with_limit_hint(self.limit_hint)
                .with_topk(self.topk.clone())
                .with_scan_executions(self.scan_executions.clone())
                .with_scan_budget(self.budget.clone())
                .with_speculative_budget(self.speculative)
                .with_key_index_route(self.key_index_route.clone())
        })
    }

    /// This scan evaluating `row_filters` on every batch it builds (ADR-0093,
    /// exact not-equal amendment), rebuilt through [`Self::build`] so the build
    /// projection, the decoded columns and the bound expressions follow from
    /// it. Everything else is carried over as [`Self::reproject`] carries it.
    pub(crate) fn with_row_filters(&self, row_filters: RowFilters) -> DFResult<Self> {
        Self::build(
            self.tenant_hash,
            self.fetcher.clone(),
            &self.segments,
            self.target_partitions,
            self.ts_min,
            self.ts_max,
            Arc::clone(&self.content),
            Arc::clone(&self.prune),
            Arc::clone(&self.erasure),
            Some(self.projection.as_ref().clone()),
            self.phase_accounting.clone(),
            Arc::clone(&self.full_schema),
            Arc::clone(&self.declared),
            self.attr_keys.as_ref().clone(),
            self.row_refs,
            row_filters,
        )
        .map(|scan| {
            scan.with_column_stats(self.column_stats.clone())
                .with_segment_timing(self.segment_timing)
                .with_segments_pruned_by_stats(self.segments_pruned_by_stats)
                .with_key_equals(Arc::clone(&self.key_equals))
                .with_key_in(self.key_in.clone())
                .with_fetch_pushed(self.fetch)
                .with_limit_hint(self.limit_hint)
                .with_topk(self.topk.clone())
                .with_scan_executions(self.scan_executions.clone())
                .with_scan_budget(self.budget.clone())
                .with_speculative_budget(self.speculative)
                .with_key_index_route(self.key_index_route.clone())
        })
    }

    /// A sibling of this scan whose row filter conjuncts have `rewrite`
    /// applied, or `None` when it changes none (issue #4660). `rewrite` must
    /// keep the columns each conjunct reads, so the build projection, the
    /// decoded columns and the bound positions stay as they are; everything
    /// else is shared as [`Self::sibling`] shares it.
    pub(crate) fn with_row_filters_rewritten(
        &self,
        rewrite: row_filter::RewriteExpr,
    ) -> DFResult<Option<Self>> {
        let Some(row_filters) = self.row_filters.rewritten(&self.full_schema, rewrite)? else {
            return Ok(None);
        };
        let bound_row_filters = match &self.bound_row_filters {
            Some(bound) => Some(Arc::new(bound.rewritten(&self.build_schema, rewrite)?)),
            None => None,
        };
        let mut scan = self.sibling(self.fetch, self.topk.clone());
        scan.row_filters = row_filters;
        scan.bound_row_filters = bound_row_filters;
        Ok(Some(scan))
    }

    /// Attach this plan's loaded column statistics (ADR-0850), resolved once
    /// per plan by [`crate::executor::SqlExecutor`] and threaded down through
    /// [`crate::logs_provider::LogsTableProvider::with_column_stats`]. A
    /// builder method rather than a constructor parameter for the same reason
    /// [`crate::logs_provider::LogsTableProvider::with_declared_columns`] is
    /// one: every existing call site of [`Self::new`] stays source-compatible.
    pub(crate) fn with_column_stats(
        mut self,
        column_stats: Option<Arc<LoadedColumnStats>>,
    ) -> Self {
        self.column_stats = column_stats;
        self
    }

    /// Turn on this scan's per-segment scan timeline (`SqlConfig::
    /// segment_timing`, issue #913). A builder method for the same reason
    /// [`Self::with_column_stats`] is one: every existing call site of
    /// [`Self::new`] stays source-compatible, and `false` (the default)
    /// reproduces the pre-gate scan exactly.
    pub(crate) fn with_segment_timing(mut self, segment_timing: bool) -> Self {
        self.segment_timing = segment_timing;
        self
    }

    /// Start each execution of this scan under `budget` when a `LIMIT` can end
    /// it early ([`Self::admission`]). `None` bounds nothing.
    pub(crate) fn with_speculative_budget(mut self, budget: Option<SpeculativeBudget>) -> Self {
        self.speculative = budget;
        self
    }

    /// This scan with the cap on each object of its first wave set to
    /// `max_object_bytes`. It takes a wave cell of its own, since the nodes it
    /// shared one with keep their cap.
    #[cfg(test)]
    pub(crate) fn with_first_wave_max_object_bytes(mut self, max_object_bytes: u64) -> Self {
        self.first_wave_max_object_bytes = max_object_bytes;
        self.first_wave = Arc::default();
        self
    }

    /// Record how many segments the provider skipped by declared-column
    /// statistics before building this scan (ADR-2121 D1), and publish the
    /// figure as the `segments_pruned_by_stats` counter on this scan's metric
    /// set, where `EXPLAIN ANALYZE` and the executor's `SqlStats` read it.
    /// Registered at plan time, so a scan that skipped nothing reports `0`
    /// rather than omitting the counter.
    pub(crate) fn with_segments_pruned_by_stats(mut self, pruned: usize) -> Self {
        self.segments_pruned_by_stats = pruned;
        MetricBuilder::new(&self.metrics)
            .global_counter("segments_pruned_by_stats")
            .add(pruned);
        self
    }

    /// Install the exact-key equalities the plan's KEY_IDX probe answers
    /// (ADR-2707 decision 5), from [`crate::logs_pushdown::LogsPushdown::key_equals`].
    pub(crate) fn with_key_equals(mut self, key_equals: Arc<Vec<KeyEquals>>) -> Self {
        self.key_equals = key_equals;
        self
    }

    /// Install the exact-key `IN` set the plan's KEY_IDX probe and the
    /// tier-2 router answer (ADR-3692 decision 6), from
    /// [`crate::logs_pushdown::LogsPushdown::key_in`].
    pub(crate) fn with_key_in(mut self, key_in: Option<Arc<KeyIn>>) -> Self {
        self.key_in = key_in;
        self
    }

    /// Hand this scan the executor's record of scan executions (issue
    /// #3192), so a repeated execution with a read cache, no confirmed TopK
    /// and no pushed fetch publishes its units in the opposite direction to
    /// the previous one ([`Alternation`]).
    pub(crate) fn with_scan_executions(
        mut self,
        scan_executions: Option<Arc<ScanExecutions>>,
    ) -> Self {
        self.scan_executions = scan_executions;
        self
    }

    /// Check `budget` after every read this scan issues, in place of the
    /// unlimited budget [`Self::new`] starts with.
    pub(crate) fn with_scan_budget(mut self, budget: ScanBudget) -> Self {
        self.budget = budget;
        self
    }

    /// Route this scan's declared-key equality through the parts' key-index
    /// leaves once, before the plan pass's per-segment loop. `route`'s origins
    /// must be parallel to this scan's segments.
    pub(crate) fn with_key_index_route(mut self, route: Option<Arc<LogsKeyIndexRoute>>) -> Self {
        self.key_index_route = route;
        self
    }

    /// Whether this scan carries any exact-key arm, so its plan pass probes
    /// KEY_IDX: an equality ([`Self::with_key_equals`]) or an `IN` key set.
    /// Despite the name, a scan whose only arm is a key set answers `true`.
    pub(crate) fn has_key_equals(&self) -> bool {
        !self.key_equals.is_empty() || self.key_in.is_some()
    }

    /// Carry a pushed `fetch` (issue #362) across a rebuild that otherwise
    /// starts from `fetch: None` ([`Self::build`]'s default), the same way
    /// [`Self::with_column_stats`] and [`Self::with_segment_timing`] carry
    /// their fields across [`Self::reproject`] and [`Self::reproject_attr_keys`].
    /// Not `pub(crate)`: the only external installer of a NEW fetch value is
    /// the `ExecutionPlan::with_fetch` trait method, which builds the whole
    /// struct itself rather than starting from [`Self::build`].
    fn with_fetch_pushed(mut self, fetch: Option<usize>) -> Self {
        self.fetch = fetch;
        self
    }

    /// Install (or carry across a rebuild) the non-truncating limit hint
    /// [`LogsLimitHint`] computes; see [`Self::limit_hint`] the field.
    fn with_limit_hint(mut self, limit_hint: Option<usize>) -> Self {
        self.limit_hint = limit_hint;
        self
    }

    /// Install (or carry across a rebuild) the TopK threshold this scan
    /// skips by. The threshold names the `ts` column by name, not by index,
    /// so it stays valid across [`Self::reproject`] and
    /// [`Self::reproject_attr_keys`], which change the output column indices.
    fn with_topk(mut self, topk: Option<TopKThreshold>) -> Self {
        self.topk = topk;
        self
    }

    /// This scan keeping `filter`, the dynamic filter of a `SortExec` TopK
    /// over it, as an unconfirmed threshold when that filter's leading key is
    /// the bare `ts` column, and keeping nothing otherwise: any threshold
    /// carried from an earlier TopK is dropped. Late materialization builds
    /// its phase-1 TopK after DataFusion's filter pushdown has run, so it
    /// hands that TopK's filter over through this instead.
    pub(crate) fn with_topk_filter(self, filter: &Arc<DynamicFilterPhysicalExpr>) -> Self {
        self.with_topk(TopKThreshold::from_filter(filter))
    }

    /// The threshold this scan acts on: its kept filter once
    /// [`ConfirmTopKThreshold`] has confirmed it, and none otherwise. Every
    /// execution-time use of [`Self::topk`] goes through this.
    fn active_topk(&self) -> Option<&TopKThreshold> {
        self.topk.as_ref().filter(|topk| topk.confirmed.is_some())
    }

    /// The direction of [`Self::active_topk`], which orders the scan's visit
    /// ([`topk_visit_order`], [`global_order`]).
    fn topk_direction(&self) -> Option<TopKDirection> {
        self.active_topk().and_then(|topk| topk.confirmed)
    }

    /// Whether the planned route without a confirmed TopK publishes row-group
    /// runs rather than whole segments: a read cache is wired and the scan has
    /// more than one partition. A sole partition owns every row group of a
    /// segment, so it reads each segment as one unit. Under a confirmed `ts`
    /// TopK a read cache alone selects [`global_order`].
    fn striped(&self) -> bool {
        self.stripe_blocks && self.target_partitions > 1
    }

    /// This scan with its kept filter confirmed in the direction
    /// [`confirmed_direction`] gives when `producers` holds the filter's id
    /// (mapped to its TopK's leading-key options), or dropped otherwise;
    /// `None` when that changes nothing (no kept filter, or already confirmed
    /// in that direction). A `DESC NULLS FIRST` key confirms only because
    /// this scan's `ts` field is non-nullable.
    fn confirm_topk(&self, producers: &HashMap<u64, SortOptions>) -> Option<Self> {
        let topk = self.topk.as_ref()?;
        let ts_nullable = self
            .full_schema
            .field_with_name(TS_COLUMN)
            .map_or(true, |field| field.is_nullable());
        let direction = topk
            .expression_id()
            .and_then(|id| producers.get(&id))
            .and_then(|options| confirmed_direction(*options, ts_nullable));
        if direction.is_some() && topk.confirmed == direction {
            return None;
        }
        let topk = direction.map(|direction| TopKThreshold {
            filter: Arc::clone(&topk.filter),
            confirmed: Some(direction),
        });
        Some(self.sibling(self.fetch, topk))
    }

    /// A sibling of this scan with `fetch` and `topk` installed.
    ///
    /// An exhaustive struct literal rather than a call through [`Self::build`]:
    /// every field of [`LogsScanExec`] is named here explicitly, so a field
    /// added to the struct later without a matching line here is a compile
    /// error, not a silently-dropped one. `counts`, `routes`, `units`,
    /// `prefetch_pool`, `admissions`, `first_wave` and `metrics` are shared
    /// with `self` rather than rebuilt: the optimizer replaces `self` with the
    /// returned plan, so `self` is never executed and nothing is
    /// double-counted or double-planned.
    fn sibling(&self, fetch: Option<usize>, topk: Option<TopKThreshold>) -> Self {
        LogsScanExec {
            tenant_hash: self.tenant_hash,
            fetcher: self.fetcher.clone(),
            segments: Arc::clone(&self.segments),
            target_partitions: self.target_partitions,
            counts: Arc::clone(&self.counts),
            routes: Arc::clone(&self.routes),
            units: Arc::clone(&self.units),
            prefetch_pool: Arc::clone(&self.prefetch_pool),
            speculative: self.speculative,
            admissions: Arc::clone(&self.admissions),
            first_wave: Arc::clone(&self.first_wave),
            first_wave_max_object_bytes: self.first_wave_max_object_bytes,
            ts_min: self.ts_min,
            ts_max: self.ts_max,
            content: Arc::clone(&self.content),
            prune: Arc::clone(&self.prune),
            key_equals: Arc::clone(&self.key_equals),
            key_in: self.key_in.clone(),
            erasure: Arc::clone(&self.erasure),
            projection: Arc::clone(&self.projection),
            row_filters: self.row_filters.clone(),
            build_projection: Arc::clone(&self.build_projection),
            build_schema: Arc::clone(&self.build_schema),
            bound_row_filters: self.bound_row_filters.clone(),
            columns: self.columns.clone(),
            projected_fraction: self.projected_fraction,
            declared: Arc::clone(&self.declared),
            attr_keys: Arc::clone(&self.attr_keys),
            column_stats: self.column_stats.clone(),
            segment_timing: self.segment_timing,
            segments_pruned_by_stats: self.segments_pruned_by_stats,
            fetch,
            limit_hint: self.limit_hint,
            topk,
            full_schema: Arc::clone(&self.full_schema),
            schema: Arc::clone(&self.schema),
            row_refs: self.row_refs,
            columnar_eligible: self.columnar_eligible,
            stripe_blocks: self.stripe_blocks,
            properties: Arc::clone(&self.properties),
            phase_accounting: self.phase_accounting.clone(),
            metrics: self.metrics.clone(),
            unit_tallies: Arc::clone(&self.unit_tallies),
            fallback_objects: Arc::clone(&self.fallback_objects),
            wanted: Arc::clone(&self.wanted),
            created_at: self.created_at,
            scan_executions: self.scan_executions.clone(),
            reversed: Arc::clone(&self.reversed),
            route_recorded: Arc::clone(&self.route_recorded),
            budget: self.budget.clone(),
            key_index_route: self.key_index_route.clone(),
            refetch_scan: self.refetch_scan,
            count_index: self.count_index.clone(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build(
        tenant_hash: TenantHash,
        fetcher: LogSegmentFetcher,
        segments: &[SegmentRef],
        target_partitions: usize,
        ts_min: i64,
        ts_max: i64,
        content: Arc<Vec<Predicate>>,
        prune: Arc<Vec<Predicate>>,
        erasure: Arc<Vec<ErasurePredicate>>,
        projection: Option<Vec<usize>>,
        phase_accounting: PhaseAccounting,
        full_schema: SchemaRef,
        declared: Arc<Vec<DeclaredColumn>>,
        attr_keys: Vec<String>,
        row_refs: bool,
        row_filters: RowFilters,
    ) -> DFResult<Self> {
        // Blocks, not segments, are what get striped (ADR-0102), but the
        // per-segment block counts are not known until a prune runs, which is
        // async and cannot happen in this synchronous constructor. So the
        // declared partition count is a function of `target_partitions` alone
        // and the units of work are published lazily on first poll, shared
        // through `counts` and `units`. When there are fewer units than
        // partitions the surplus partitions find the queue empty and run
        // empty; DataFusion handles empty partitions.
        //
        // Striping past the segment count is gated on the fetcher carrying
        // ADR-0046's read cache, which is the precondition ADR-0102 decision 1
        // names for it: K partitions sharing one segment each open it
        // themselves, so each issues its own read sequence at that key -- one
        // whole-object GET at or below the ADR-0107 block-range threshold, and a
        // probe plus section and candidate-block ranges above it. With the cache
        // every GET of either shape is keyed by its extent and coalesces onto one
        // request through single-flight; without it each is a real request, and
        // requesting more partitions than there are segments would multiply
        // object-store GETs for no reason. So an un-cached fetcher falls back to
        // the pre-ADR-0102 bound, `min(target_partitions, segment_count)`, and
        // never plans a partition whose extra GETs nothing absorbs.
        // `stripe_blocks` decides both the partition count and the per-unit
        // assignment, and is computed once from the same `has_cache` predicate:
        // with the cache and more than one partition, or with the cache under a
        // confirmed `ts` TopK, each segment is cut into runs of row
        // groups, otherwise each segment is one unit taken whole by one
        // partition (see `LogsScanExec::striped`, `PlanCounts::units`).
        let stripe_blocks = fetcher.has_cache();
        let declared_partitions = if stripe_blocks {
            target_partitions.max(1)
        } else {
            target_partitions.max(1).min(segments.len().max(1))
        };
        let full = full_schema;
        let full_len = full.fields().len();
        // The scan's EXTENDED schema is the resolved full schema followed by one
        // `Utf8` field per synthetic per-key attribute column (issue #1768), in
        // `attr_keys` order. A projection index at or past `full_len` selects
        // `attr_keys[i - full_len]`. With no per-key columns this is exactly the
        // full schema, so every pre-#1768 caller is unaffected.
        let effective: SchemaRef = if attr_keys.is_empty() {
            Arc::clone(&full)
        } else {
            let mut fields = full.fields().to_vec();
            for key in &attr_keys {
                fields.push(Arc::new(Field::new(
                    attr_key_field_name(key),
                    DataType::Utf8,
                    true,
                )));
            }
            Arc::new(Schema::new(fields))
        };
        // A `None` projection means every column, in schema order. Resolving it
        // here rather than carrying an `Option` keeps one code path for the
        // schema, the batch builder, and the column-set resolution. A `None`
        // projection never selects a synthetic per-key column: those are only
        // ever introduced through an explicit projection by the
        // `AttrsPerKeyProjection` rule.
        let projection: Vec<usize> = match projection {
            Some(p) => p,
            None => (0..full_len).collect(),
        };
        for &i in &projection {
            if i >= effective.fields().len() {
                return Err(DataFusionError::Internal(format!(
                    "logs scan projection index {i} out of range"
                )));
            }
        }
        // A row filter column the projection does not name is built too, and
        // dropped once the filter has run.
        let mut build_projection = projection.clone();
        let mut filter_only: Vec<usize> = Vec::new();
        for name in row_filters.column_names() {
            let i = effective.index_of(&name)?;
            if !build_projection.contains(&i) && !filter_only.contains(&i) {
                filter_only.push(i);
            }
        }
        filter_only.sort_unstable();
        build_projection.extend(filter_only);
        let resolved = resolve_columns(
            &build_projection,
            &content,
            &erasure,
            &declared,
            &attr_keys,
            full_len,
        );
        let projected_fraction = resolved.fraction_of(declared.len());
        let columns = resolved.selection;
        // The row-ref column is synthesized per row from the scan's own cursor
        // position, not decoded, so it contributes nothing to `columns` and
        // sits last, past every projected column, where a remapped column index
        // cannot collide with it.
        let with_row_ref = |projected: Schema| -> SchemaRef {
            if row_refs {
                let mut fields = projected.fields().to_vec();
                fields.push(Arc::new(row_ref_field()));
                Arc::new(Schema::new(fields))
            } else {
                Arc::new(projected)
            }
        };
        let schema = with_row_ref(effective.project(&projection)?);
        let build_schema = if build_projection.len() == projection.len() {
            Arc::clone(&schema)
        } else {
            with_row_ref(effective.project(&build_projection)?)
        };
        let keep = (build_projection.len() != projection.len()).then(|| {
            (0..projection.len())
                .chain(row_refs.then_some(build_projection.len()))
                .collect()
        });
        let bound_row_filters = row_filters.bind(&build_schema, keep, Arc::clone(&schema))?;
        let columnar_eligible = columnar_static_eligible(&build_projection, &erasure);
        let properties = Arc::new(Self::compute_properties(&schema, declared_partitions));
        let wanted = Arc::new(WantedRule::new(&fetcher));
        Ok(LogsScanExec {
            tenant_hash,
            fetcher,
            segments: Arc::new(segments.to_vec()),
            target_partitions: declared_partitions,
            counts: Arc::new(OnceCell::new()),
            routes: Arc::new(RoutesCell::new()),
            units: Arc::new(UnitRounds::new(declared_partitions)),
            prefetch_pool: Arc::new(PrefetchPool::new(declared_partitions)),
            speculative: None,
            admissions: Arc::new(AdmissionRounds::new(declared_partitions)),
            first_wave: Arc::default(),
            first_wave_max_object_bytes: FIRST_WAVE_MAX_OBJECT_BYTES,
            ts_min,
            ts_max,
            content,
            prune,
            key_equals: Arc::new(Vec::new()),
            key_in: None,
            erasure,
            projection: Arc::new(projection),
            row_filters,
            build_projection: Arc::new(build_projection),
            build_schema,
            bound_row_filters,
            columns,
            projected_fraction,
            declared,
            attr_keys: Arc::new(attr_keys),
            column_stats: None,
            segment_timing: false,
            segments_pruned_by_stats: 0,
            fetch: None,
            limit_hint: None,
            topk: None,
            full_schema: full,
            schema,
            row_refs,
            columnar_eligible,
            stripe_blocks,
            properties,
            budget: ScanBudget::unlimited(&phase_accounting),
            phase_accounting,
            metrics: ExecutionPlanMetricsSet::new(),
            unit_tallies: Arc::default(),
            fallback_objects: Arc::default(),
            wanted,
            created_at: Instant::now(),
            scan_executions: None,
            reversed: Arc::new(std::sync::OnceLock::new()),
            route_recorded: Arc::new(std::sync::Once::new()),
            key_index_route: None,
            refetch_scan: NEXT_REFETCH_SCAN.fetch_add(1, Ordering::Relaxed),
            count_index: None,
        })
    }

    /// No output ordering (ADR-0087 decision 1). A block-streaming scan emits a
    /// partition's blocks in stored order, which is `(stream_ref, ts)` within a
    /// block and, across a partition, whatever striped subset of segments'
    /// blocks it was assigned, so no `ts` ordering holds. Striping blocks rather
    /// than whole segments (ADR-0102) removes even the per-segment grouping a
    /// partition used to have, which only reinforces that no ordering can be
    /// declared. Downstream operators that need one get an explicit sort.
    /// Whether the sum of the snapshot's `SegmentRef::sample_count` values is
    /// the exact row count of this scan's output, and its ts span the exact
    /// min/max over every touched segment (issue #698, widened by issue #723).
    /// Both hold only when nothing between the committed counts and the emitted
    /// rows can remove a row:
    ///
    /// - the ts bound fully contains every resolved segment: `ts_min <=
    ///   seg.min_event_ts_ns && seg.max_event_ts_ns <= ts_max` (inclusive) for
    ///   every entry in `self.segments`, matching the fast-path containment
    ///   convention in `ravel_query::log_fetcher`. A bound that clips even one
    ///   segment removes rows the sum still counts (and leaves the true span
    ///   unknown), so it fails closed; reading a clipped segment's real count
    ///   from its block index is issue #721. The no-ts-bound case (`i64::MIN`/
    ///   `i64::MAX`, the sentinels a `None` `LogsPushdown::ts_lo`/`ts_hi` lower
    ///   to) is the trivial instance: every segment's span is inside
    ///   `[i64::MIN, i64::MAX]`. `self.segments` is already the ts-relevant
    ///   (overlapping) subset the provider resolved, so a fully-out-of-range
    ///   segment never reaches this check;
    /// - no content predicate (`LogsPushdown::content`: `has_word`,
    ///   `Contains` and `BodyMatch` arms, each evaluated per row and able to
    ///   drop rows);
    /// - no attribute-equality prune predicate (`LogsPushdown::prune`); a prune
    ///   is block-only and widen-safe, so it never changes the row count, but a
    ///   present prune means a predicate was pushed, so treat it as not-exact
    ///   too and only claim the count for a truly predicate-free query;
    /// - no exact-key equality (`LogsPushdown::key_equals`): the KEY_IDX probe
    ///   drops whole blocks and objects, so the scan emits fewer rows than the
    ///   committed counts hold;
    /// - no row filter (`LogsPushdown::row_filters`): the scan drops every row
    ///   a conjunct does not hold for, so it emits fewer rows than the
    ///   committed counts hold (ADR-0093, exact not-equal amendment;
    ///   `a_pushed_fetch_counts_rows_after_the_row_filter`);
    /// - no pending selective erasure (ADR-0064 decision 2): a pending erasure
    ///   predicate removes rows the committed counts still include, so the sum
    ///   overstates the answer. Fail closed.
    ///
    /// The projection is irrelevant to the count, so it is not consulted.
    /// `LogsPushdown::requires_trace_id` reaches this scan as a
    /// [`Predicate::TraceIdPresent`] arm of the prune list, so the prune check
    /// covers it; `erasure` comes from the resolved snapshot rather than the
    /// pushdown.
    fn stats_are_exact(&self) -> bool {
        self.prune.is_empty() && self.metadata_rewrite_stats_are_exact()
    }

    /// Whether a [`Predicate::TraceIdPresent`] arm is all that keeps
    /// [`Self::stats_are_exact`] from holding. The committed counts are then an
    /// upper bound on the rows this scan emits, reported as `Inexact` so a join
    /// or a filter above it still has a size to estimate from.
    fn stats_are_a_trace_id_presence_bound(&self) -> bool {
        !self.prune.is_empty()
            && self
                .prune
                .iter()
                .all(|p| matches!(p, Predicate::TraceIdPresent))
            && self.metadata_rewrite_stats_are_exact()
    }

    /// [`Self::stats_are_exact`] for the metadata-only aggregate rewrite
    /// ([`crate::metadata_agg`]), which replaces the whole scan: a prune list
    /// of only `NumNotEq` and `TraceIdPresent` arms counts as empty
    /// ([`prune_is_rewrite_neutral`]), since what those arms prune cannot
    /// change an answer read from the statistics. Every other caller keeps the
    /// strict check, because the scan does emit fewer rows when the arm prunes.
    fn metadata_rewrite_stats_are_exact(&self) -> bool {
        self.content.is_empty()
            && prune_is_rewrite_neutral(&self.prune)
            && self.key_equals.is_empty()
            && self.key_in.is_none()
            && self.row_filters.is_empty()
            && self.erasure.is_empty()
            && self
                .segments
                .iter()
                .all(|seg| self.ts_min <= seg.min_event_ts_ns && seg.max_event_ts_ns <= self.ts_max)
    }

    /// Narrow whole-plan statistics computed under [`Self::stats_are_exact`]
    /// to what a scan carrying a pushed `fetch` emits: each partition stops at
    /// `min(fetch, rows it owns)`, so over `n` partitions and `total` committed
    /// rows the scan emits between `min(fetch, total)` and
    /// `min(fetch * n, total)`. `num_rows` becomes `min(fetch, total)`, `Exact`
    /// when the two bounds meet (one partition, `fetch == 0`, or `total <=
    /// fetch`) and `Inexact` otherwise.
    ///
    /// Unless every committed row is emitted (`total <= fetch`), the scan emits
    /// a subset whose min/max/NULL count the catalog figures only bound, so
    /// every column statistic drops to `Inexact` too. An unknown total proves
    /// nothing either way and is treated the same.
    ///
    /// A scan with a row filter counts `fetch` in rows after the filter, so no
    /// count of committed rows says how many it emits: `num_rows` drops to
    /// `Inexact` (`a_pushed_fetch_counts_rows_after_the_row_filter`).
    fn apply_fetch_to_statistics(&self, stats: &mut Statistics, fetch: usize) {
        if !self.row_filters.is_empty() {
            stats.num_rows = std::mem::take(&mut stats.num_rows).to_inexact();
        }
        if let Precision::Exact(total) = stats.num_rows {
            if total <= fetch {
                return;
            }
            let partitions = self.properties().partitioning.partition_count();
            let upper = fetch.saturating_mul(partitions).min(total);
            stats.num_rows = if upper == fetch {
                Precision::Exact(fetch)
            } else {
                Precision::Inexact(fetch)
            };
        }
        stats.column_statistics = std::mem::take(&mut stats.column_statistics)
            .into_iter()
            .map(ColumnStatistics::to_inexact)
            .collect();
    }

    /// Exact MIN/MAX (plus the exact NULL count) for every declared column at
    /// once, indexed by `k` (`FIRST_DECLARED_COL + k`), resolved in a SINGLE
    /// pass over the touched segments.
    ///
    /// The one carrier is the `SegmentRef` stamp
    /// (`SegmentRef::declared_column_stats`, ADR-0873), which rides snapshot
    /// resolution itself and so covers the live tail and token-resolved
    /// segments. It is a `DeclaredColumnStats`, the constructor-gated validated
    /// container, and [`stamp_coverage`] takes that type rather than a slice of
    /// its entries: holding one is proof the statistics validity predicate ran,
    /// row-count clauses included, so this reader re-checks only what is local
    /// to the query (the declared type it was resolved under) and its
    /// `null_count` needs no reconciliation here. A `.cstat` entry does not
    /// answer, because it describes the record-level cells rather than the
    /// merged value SQL returns ([`segment_declared_coverage`]).
    ///
    /// `result[k]` is `None` when the #849 safety lemma requires falling back
    /// to scanning for that column: a touched segment with no usable stamp for
    /// it (never stamped, a type the stamp vocabulary excludes such as `Bytes`,
    /// or a stamp the reader refuses), whether or not a `.cstat` entry covers
    /// it, or an unsupported declared type (`Str`, projected as
    /// `Dictionary(Int32, Utf8)`, has no scalar form on this path).
    ///
    /// A result whose `min`/`max` are `None`-valued scalars is still exact,
    /// not a fallback: every covered segment's column was entirely null, or
    /// there are zero segments, and SQL `MIN`/`MAX` over all-NULL or zero-row
    /// input is `NULL`.
    ///
    /// [`DeclaredExactStats::null_count`] is the sum of the stamps' NULL
    /// counts, each of which passed clauses 4 and 5 against the carrying
    /// record's own row count before the type existed.
    ///
    /// Resolving every column in one segment walk instead of one full walk per
    /// column keeps `statistics_from_inputs` cost at
    /// `O(segments x columns_per_segment)` rather than
    /// `O(segments x declared x columns_per_segment)`; DataFusion may call
    /// `statistics_from_inputs` several times per plan, so the per-call cost
    /// matters.
    fn declared_min_max_all(&self) -> Vec<Option<DeclaredExactStats>> {
        let n = self.declared.len();
        let mut result: Vec<Option<DeclaredExactStats>> = vec![None; n];

        // Per-column running extrema and NULL-count sum, plus a "declined"
        // flag: a column declines its whole answer the moment one touched
        // segment has no stamp for it. A `Str` or body column declines up front.
        struct Acc {
            declined: bool,
            min: Option<ScalarValue>,
            max: Option<ScalarValue>,
            null_count: Option<u64>,
        }
        let mut acc: Vec<Acc> = self
            .declared
            .iter()
            .map(|d| Acc {
                declined: matches!(d.ty, DeclaredType::Str) || d.attribute_key().is_none(),
                min: None,
                max: None,
                null_count: Some(0),
            })
            .collect();

        for seg in self.segments.iter() {
            let seg_stats = segment_column_stats(self.column_stats.as_deref(), seg);
            for (k, a) in acc.iter_mut().enumerate() {
                if a.declined {
                    continue;
                }
                // No stamp (the ordinary state of pre-stamp history, never an
                // error): the column falls back to a scan.
                let Some(coverage) = segment_declared_coverage(&self.declared[k], seg, seg_stats)
                else {
                    a.declined = true;
                    continue;
                };

                if let Some(min) = coverage.min {
                    a.min = keep_extreme(a.min.take(), min, std::cmp::Ordering::Less);
                }
                if let Some(max) = coverage.max {
                    a.max = keep_extreme(a.max.take(), max, std::cmp::Ordering::Greater);
                }
                a.null_count = a
                    .null_count
                    .and_then(|sum| sum.checked_add(coverage.null_count));
            }
            // Nothing left to resolve once every column has declined, which is
            // the common shape on a tenant with no stamps: one segment
            // decides it and the remaining segments would only be walked to
            // re-skip every column.
            if acc.iter().all(|a| a.declined) {
                break;
            }
        }

        for (k, a) in acc.into_iter().enumerate() {
            if a.declined {
                continue;
            }
            let null_scalar = declared_null_scalar(self.declared[k].ty);
            result[k] = Some(DeclaredExactStats {
                min: a.min.unwrap_or_else(|| null_scalar.clone()),
                max: a.max.unwrap_or(null_scalar),
                null_count: a.null_count,
            });
        }
        result
    }

    /// Exact count of rows whose declared column at schema index
    /// `FIRST_DECLARED_COL + k` is non-null and not equal to `literal`
    /// (ADR-0850's q02 shape: `COUNT(*) WHERE <declared column> <> <literal>`,
    /// which per SQL three-valued logic excludes NULL rows as the scan's
    /// per-row `<>` does). `None` means fall back to scanning.
    ///
    /// [`Self::metadata_rewrite_stats_are_exact`] runs first: no pending
    /// erasure, no content predicate, row filter or key predicate, no prune
    /// arm other than `NumNotEq` and `TraceIdPresent`, and a ts bound that
    /// clips no touched segment. A clipped segment's contribution cannot be derived from any
    /// whole-segment figure, so that check is what makes a clipping bound
    /// safe. Then each touched segment's count comes from one carrier
    /// ([`resolve_segment_figure`], ADR-4628 decision 5): the stamp when one
    /// of its three cases covers `literal`, else a `.cstat` entry
    /// [`merged_view_entry`] grants, with its dictionary loaded and present
    /// and summing to its non-null count; one segment with neither declines
    /// the statement. A `Str` column and a literal of another scalar type
    /// decline.
    pub(crate) fn declared_not_equal_count(
        &self,
        k: usize,
        literal: &ScalarValue,
    ) -> Option<DeclaredNotEqualCount> {
        if !self.metadata_rewrite_stats_are_exact() {
            return None;
        }
        let declared = self.declared.get(k)?;
        if matches!(declared.ty, DeclaredType::Str) {
            return None;
        }
        let mut total: u64 = 0;
        let mut carriers = Vec::with_capacity(self.segments.len());
        for seg in self.segments.iter() {
            let (carrier, SegmentFigure::NotEqual(not_equal)) = resolve_segment_figure(
                declared,
                seg,
                self.column_stats.as_deref(),
                FigureRequest::NotEqual(literal),
            )?
            else {
                return None;
            };
            total = total.checked_add(not_equal)?;
            carriers.push(carrier);
        }
        Some(DeclaredNotEqualCount {
            count: total,
            carriers,
        })
    }

    /// The declared-column index (into `self.declared`) that this scan's
    /// output column `output_col` projects, or `None` when that output column
    /// is not a declared attribute column: no statistics describe a body column
    /// (ADR-5699). The metadata-only aggregate rule
    /// receives filter and group-key column indices in this scan's *output*
    /// space (projection pushdown has already rewritten them by the time the
    /// rule fires), so it resolves them through `self.projection` before
    /// indexing `self.declared`; passing a raw output index straight into
    /// [`Self::declared_not_equal_count`]/[`Self::declared_group_counts`]
    /// would consult the wrong column whenever the scan is projected.
    pub(crate) fn declared_index_for_output(&self, output_col: usize) -> Option<usize> {
        let full = *self.projection.get(output_col)?;
        full.checked_sub(FIRST_DECLARED_COL).filter(|&k| {
            self.declared
                .get(k)
                .is_some_and(|d| d.attribute_key().is_some())
        })
    }

    /// Exact GROUP BY value -> COUNT(*) for the declared column at schema
    /// index `FIRST_DECLARED_COL + k` (ADR-0850's q08 shape), merging every
    /// touched segment's exact dictionary. `None` means fall back to
    /// scanning, for the same reasons [`Self::declared_not_equal_count`]
    /// does, the [`merged_view_entry`] gate on every entry read and the
    /// [`Self::metadata_rewrite_stats_are_exact`] gate included: this shape carries
    /// no `FilterExec` at all, so a `WHERE ts < ...` bound that clips a
    /// touched segment reaches here purely as `self.ts_min`/`self.ts_max` and
    /// nothing else in the plan would refuse for it.
    /// `ScalarValue`'s `Eq`/`Hash` are used directly as the merge key:
    /// `DeclaredType` has no floating-point variant, so the NaN/-0.0 hazards
    /// that motivate this repo's bit-pattern float-comparison rule elsewhere
    /// never arise for a declared column's value domain.
    pub(crate) fn declared_group_counts(&self, k: usize) -> Option<DeclaredGroupCounts> {
        if !self.metadata_rewrite_stats_are_exact() {
            return None;
        }
        let declared = self.declared.get(k)?;
        if matches!(declared.ty, DeclaredType::Str) {
            return None;
        }
        let stats = self.column_stats.as_ref()?;
        if !stats.dictionary_loaded(declared.attribute_key()?) {
            return None;
        }
        let mut merged: HashMap<ScalarValue, u64> = HashMap::new();
        let mut null_count: u64 = 0;
        for seg in self.segments.iter() {
            let seg_stats = stats.stat_for(&seg.content_hash, &segment_identity(seg))?;
            let stat = merged_view_entry(declared, seg, seg_stats)?;
            if !stat.dictionary_present {
                return None;
            }
            let mut dict_total: u64 = 0;
            for entry in &stat.dictionary {
                let value = entry.value.as_ref()?;
                let v = declared_scalar(declared.ty, value)?;
                dict_total = dict_total.checked_add(entry.count)?;
                *merged.entry(v).or_insert(0) += entry.count;
            }
            // Fail closed on an internally-inconsistent record, as in
            // `declared_not_equal_count`: rejected at load, declined here too.
            if dict_total != stat.non_null_count {
                return None;
            }
            null_count += stat.null_count;
        }
        Some(DeclaredGroupCounts {
            counts: merged.into_iter().collect(),
            null_count,
            segments: self.segments.len(),
        })
    }

    /// Exact sum and non-null count for the declared `I64` column at schema
    /// index `FIRST_DECLARED_COL + k` (ADR-0850's q03/q04/q30 shapes, #861),
    /// summed in `i128` over every touched segment. `None` means fall back to
    /// scanning: [`Self::metadata_rewrite_stats_are_exact`] refuses (checked
    /// first), the column is not `I64`, a segment has no figure from either
    /// carrier, or a total leaves `i128` or `u64`.
    ///
    /// Each segment's figure comes from exactly one carrier
    /// ([`resolve_segment_figure`], ADR-4628 decision 5): the stamp's sum
    /// (field 6 or 7) with `sample_count - null_count` as the non-null count,
    /// else the `int64` sum of a `.cstat` entry [`merged_view_entry`] grants.
    /// An absent sum on both is no answer, never 0. The result type's own
    /// range is the callers' to check (`sum_array`, `sum_count_array`).
    pub(crate) fn declared_column_sum(&self, k: usize) -> Option<DeclaredColumnSum> {
        if !self.metadata_rewrite_stats_are_exact() {
            return None;
        }
        let declared = self.declared.get(k)?;
        if !matches!(declared.ty, DeclaredType::I64) {
            return None;
        }
        let mut sum: i128 = 0;
        let mut non_null_count: u64 = 0;
        let mut carriers = Vec::with_capacity(self.segments.len());
        for seg in self.segments.iter() {
            let (
                carrier,
                SegmentFigure::Sum {
                    sum: seg_sum,
                    non_null_count: seg_non_null,
                },
            ) = resolve_segment_figure(
                declared,
                seg,
                self.column_stats.as_deref(),
                FigureRequest::Sum,
            )?
            else {
                return None;
            };
            sum = sum.checked_add(seg_sum)?;
            non_null_count = non_null_count.checked_add(seg_non_null)?;
            carriers.push(carrier);
        }
        Some(DeclaredColumnSum {
            sum,
            non_null_count,
            carriers,
        })
    }

    /// Exact count of the rows this scan emits, for a `COUNT(*)` the metadata
    /// rewrite answers beside a [`Self::declared_column_sum`] aggregate: the
    /// sum of every touched segment's [`SegmentRef::sample_count`], the figure
    /// [`Self::stats_are_exact`] grants DataFusion as `num_rows`. `None` means
    /// fall back to scanning, under the same
    /// [`Self::metadata_rewrite_stats_are_exact`] gate as the other
    /// statistics answers, or when the sum overflows `u64`.
    pub(crate) fn declared_row_count(&self) -> Option<u64> {
        if !self.metadata_rewrite_stats_are_exact() {
            return None;
        }
        self.sample_count_total()
    }

    /// Whether this scan can take the predicate-free full-window whole-segment
    /// fast path (#693 part 3 deliverable 1, amended by #739), returning the
    /// count of relevant (ts-overlapping) segments when it can and the conjunct
    /// that refused when it cannot. Decided with ZERO I/O from the resolved
    /// snapshot and `query`:
    ///
    /// - the snapshot carries no pending selective erasure, and the query
    ///   carries no block-level predicate
    ///   ([`LogQuery::is_block_predicate_free`]: no content, prune-only,
    ///   stream-attribute, pending-erasure, or exact-key arm), a prune list of
    ///   only `NumNotEq` and `TraceIdPresent` arms and a content list of only
    ///   `Contains` and `BodyMatch` arms excepted ([`route_predicate_free`]), and
    /// - every relevant segment has a well-formed span (`min <= max`) and is
    ///   fully CONTAINED in the window
    ///   (`ts_min <= seg.min && seg.max <= ts_max`). Containment is
    ///   strictly stronger than the overlap
    ///   [`LogsTableProvider::pruned_segments`] already filtered on, so no block
    ///   of a relevant segment can fall outside the window and every block
    ///   survives -- the survivor count is the whole segment.
    ///
    /// and finally there are at least `target_partitions` relevant segments, so
    /// a whole-segment assignment still fills every partition. Fewer segments than
    /// partitions is the striped path's job (deliverable 2 carries the plan
    /// footer there so its subset opens still skip re-probing); a partial
    /// overlap, a predicate, or a pending erasure falls to the unchanged
    /// plan-then-stripe path, byte for byte.
    ///
    /// # A `ts` TopK whose spans do not separate its segments (ADR-5173)
    ///
    /// A scan every conjunct above lets through is still refused, with
    /// [`FastPathRejection::TopKThreshold`], when all three of these hold
    /// (ADR-5173 decision 2):
    ///
    /// - it is on the threshold route ([`threshold_route`], the test the plan
    ///   pass reads);
    /// - the plan pass plans at least one relevant segment
    ///   ([`LogSegmentFetcher::plans_segment`]);
    /// - its overlap depth ([`Self::overlap_depth`]) is greater than
    ///   `target_partitions`.
    ///
    /// The fast path skips a segment only on its catalog span, and at most the
    /// overlap depth of spans contain any one bound. Past `target_partitions`
    /// the planned route, which tests each unit on the `ts` pair of its own
    /// blocks before its fetch, is the one that can separate them. With no
    /// planned segment every unit of that route is a whole segment tested on
    /// the same catalog span, so the scan keeps the fast path.
    ///
    /// # The block-range threshold is not a conjunct (issue #739)
    ///
    /// It used to be one, query-wide: every relevant segment had to satisfy
    /// `object_size > block_range_threshold`, on the reasoning that at or below
    /// the threshold there is no probe to save. Query-wide, that made a single
    /// small object veto the whole snapshot. A bulk load leaves one small tail
    /// object per `(shard, hour)`, so on the 8,424-object ClickBench tenant
    /// (#680) a predicate-free full-window statement striped after all and issued
    /// 22,473 GETs instead of 8,424.
    ///
    /// The conjunct is gone rather than made per segment, because per segment it
    /// decides nothing: at or below the threshold
    /// [`ravel_query::LogSegmentFetcher::scan_whole_accounted_with_tenant`] and
    /// the striped path's ranged entry both land in the same `whole_object_bytes`
    /// read -- one `GetRange::Full` on the `(0, object_size)` cache key, the same
    /// accounting, and no etag pin on either, since one GET observes one object
    /// state. So a sub-threshold segment reads identically whichever entry opens
    /// it, and it can join the whole-segment assignment while the above-threshold
    /// segments around it keep the probe the fast path removes.
    ///
    /// # This decides the assignment, not the read (issue #862)
    ///
    /// Every conjunct here is about which BLOCKS survive, and the answer it
    /// establishes is always "all of them" -- which is what lets the plan phase
    /// go. None of them is about which COLUMNS the projection wants, and under
    /// RLOG v4 those are independent questions: reading every block no longer
    /// means needing every byte. So the read shape is chosen per segment at open
    /// time by [`PartitionCtx::open_by_column_chunk`], and a narrow projection
    /// takes the probe-and-range path from inside this fast path rather than
    /// falling out of it. Rejecting here instead would be strictly worse: the
    /// plan-then-stripe path it falls to adds a whole plan pass per segment, so
    /// a narrow statement would pay MORE requests to move fewer bytes.
    fn whole_segment_fast_path(&self, query: &LogQuery) -> Result<usize, FastPathRejection> {
        // Checked ahead of `is_block_predicate_free` (which folds erasure in)
        // only so the recorded reason names erasure rather than the generic
        // block-predicate arm.
        if !self.erasure.is_empty() {
            return Err(FastPathRejection::PendingErasure);
        }
        if !route_predicate_free(query) {
            return Err(FastPathRejection::BlockPredicate);
        }
        let mut relevant = 0usize;
        let mut planned = false;
        for seg in self.segments.iter() {
            if !LogSegmentFetcher::ts_range_relevant(seg, self.ts_min, self.ts_max) {
                continue;
            }
            relevant += 1;
            let contained = seg.min_event_ts_ns <= seg.max_event_ts_ns
                && self.ts_min <= seg.min_event_ts_ns
                && seg.max_event_ts_ns <= self.ts_max;
            if !contained {
                return Err(FastPathRejection::SegmentNotContained);
            }
            planned = planned || self.fetcher.plans_segment(seg);
        }
        if relevant < self.target_partitions {
            return Err(FastPathRejection::FewerSegmentsThanPartitions);
        }
        if planned
            && threshold_route(self.stripe_blocks, self.topk_direction()).is_some()
            && self.overlap_depth() > self.target_partitions
        {
            return Err(FastPathRejection::TopKThreshold);
        }
        Ok(relevant)
    }

    /// The rows this scan's `LIMIT` needs, when it carries one: its pushed
    /// fetch, or its limit hint when it has no fetch.
    fn row_limit(&self) -> Option<usize> {
        self.fetch.or(self.limit_hint)
    }

    /// Whether a limit can end this scan early (ADR-5480, interface
    /// correction): it carries a pushed fetch or a limit hint below the summed
    /// [`SegmentRef::sample_count`] of its relevant segments, and no confirmed
    /// TopK. A larger limit needs every read. It decides which scans the
    /// speculative budget binds ([`Self::admission`]) and which fast-path
    /// scans open a [`first_wave`] ahead of their deal.
    fn limit_can_end_early(&self) -> bool {
        if self.active_topk().is_some() {
            return false;
        }
        let Some(limit) = self.row_limit().and_then(|limit| u64::try_from(limit).ok()) else {
            return false;
        };
        let rows = self
            .segments
            .iter()
            .filter(|seg| LogSegmentFetcher::ts_range_relevant(seg, self.ts_min, self.ts_max))
            .fold(0u64, |rows, seg| rows.saturating_add(seg.sample_count));
        limit < rows
    }

    /// `partition`'s place in the speculative budget of its next execution
    /// (ADR-5480 decision 4), or `None` for a scan it does not bind: one with
    /// no budget installed, and one no limit can end early. `ends_early` is
    /// the answer of [`Self::limit_can_end_early`].
    fn admission(&self, partition: usize, ends_early: bool) -> Option<AdmissionTicket> {
        let budget = self.speculative.filter(|_| ends_early)?;
        Some(self.admissions.join(partition, || {
            Admission::new(budget, self.fetch, &self.metrics)
        }))
    }

    /// Record what this scan carried and the route it took, once per scan
    /// whichever partition executes first ([`Self::route_recorded`]).
    /// `fast_path` is the answer of [`Self::whole_segment_fast_path`]. A scan
    /// on the fast path is not counted on the threshold route: it has no plan
    /// pass and publishes no unit in [`global_order`].
    fn record_scan_route(&self, fast_path: bool) {
        self.route_recorded.call_once(|| {
            let add_one = |name: &'static str| {
                MetricBuilder::new(&self.metrics)
                    .global_counter(name)
                    .add(1);
            };
            if self.fetch.is_some() {
                add_one(METRIC_SCANS_WITH_FETCH);
            } else if self.limit_hint.is_some() {
                add_one(METRIC_SCANS_WITH_LIMIT_HINT);
            }
            if fast_path {
                add_one(METRIC_FAST_PATH_SCANS);
            } else if threshold_route(self.stripe_blocks, self.topk_direction()).is_some() {
                add_one(METRIC_THRESHOLD_ROUTE_SCANS);
            }
        });
    }

    /// The overlap depth `D` of ADR-5173 decision 2 over the segments
    /// relevant to this scan's window ([`overlap_depth`]). It is not counted
    /// over the whole segment list: the fast path deals only relevant
    /// segments to its partitions ([`owned_whole_segments`]), so the span of
    /// one outside the window is not among those a bound has to separate.
    fn overlap_depth(&self) -> usize {
        overlap_depth(&self.segments, self.ts_min, self.ts_max)
    }

    /// Indices into the resolved full schema this scan emits, in output order
    /// (ADR-0774: what a late-materialization rewrite narrows and then
    /// restores).
    pub(crate) fn projection(&self) -> &[usize] {
        &self.projection
    }

    /// The width of the resolved full schema
    /// (`logs_schema_with_declared(&declared).fields().len()`). A projection
    /// index at or past this selects a synthetic per-key attribute column
    /// (issue #1768); the [`crate::attrs_per_key::AttrsPerKeyProjection`] rule
    /// builds its per-key indices as `full_schema_len() + j`.
    pub(crate) fn full_schema_len(&self) -> usize {
        self.full_schema.fields().len()
    }

    /// Whether this scan already carries synthetic per-key attribute columns
    /// (issue #1768). The `AttrsPerKeyProjection` rule refuses to rewrite a scan
    /// twice, so a scan it already touched reports `true` and is left alone.
    pub(crate) fn has_attr_keys(&self) -> bool {
        !self.attr_keys.is_empty()
    }

    /// Whether this scan's `attrs` map may be replaced with per-key columns
    /// (issue #1768): no pending erasure, and not phase 1 of a row-ref fetch.
    pub(crate) fn attrs_per_key_candidate(&self) -> bool {
        self.erasure.is_empty() && !self.row_refs
    }

    /// Whether this scan can be split into a narrow phase 1 and a row-ref
    /// fetch (ADR-0774).
    ///
    /// Two refusals. A projected body column (ADR-5699), which a filter on one
    /// also projects: phase 2 builds its rows from records, which do not say
    /// whether their object extracted the column's path ([`build_batch`]).
    ///
    /// And a pending selective erasure. A row-ref addresses a
    /// row by its position in the block's surviving-row list, and the scan
    /// layer's erasure exclusion ([`build_row_batch`]) removes rows from that
    /// list after the reader produced it, so the position a phase-1 row
    /// carries would not be the position phase 2 reads. Refusing is also the
    /// fail-closed direction: the failure mode of getting erasure wrong is an
    /// erased record served to a client.
    ///
    /// A scan that already emits row refs is not a candidate either: it is
    /// itself phase 1 of a rewrite this rule already performed.
    pub(crate) fn late_materialization_candidate(&self) -> bool {
        self.attrs_per_key_candidate()
            && !self
                .build_projection
                .iter()
                .any(|&i| body_column_at(i, &self.declared).is_some())
    }

    /// Everything [`crate::late_materialization::LogsRowFetchExec`] needs to
    /// re-read this scan's rows one block at a time (ADR-0774). Every field is
    /// this scan's own, so phase 2 fetches the same objects, prunes to the same
    /// surviving blocks, and decodes the same columns the single-phase scan
    /// would have.
    pub(crate) fn row_fetch_source(&self) -> RowFetchSource {
        RowFetchSource {
            tenant_hash: self.tenant_hash,
            fetcher: self
                .fetcher
                .clone()
                .with_refetch_scope(self.phase_accounting.refetch_scope(QueryPhase::Fetch, None)),
            segments: Arc::clone(&self.segments),
            ts_min: self.ts_min,
            ts_max: self.ts_max,
            content: Arc::clone(&self.content),
            prune: Arc::clone(&self.prune),
            columns: self.columns.clone(),
            projection: Arc::clone(&self.projection),
            declared: Arc::clone(&self.declared),
            attr_keys: Arc::clone(&self.attr_keys),
            full_len: self.full_schema.fields().len(),
            schema: Arc::clone(&self.schema),
            accounting: self.phase_accounting.fetch().clone(),
            budget: self.budget.clone(),
            concurrency: self.target_partitions,
        }
    }

    fn compute_properties(schema: &SchemaRef, n: usize) -> PlanProperties {
        let eq = EquivalenceProperties::new(Arc::clone(schema));
        PlanProperties::new(
            eq,
            Partitioning::UnknownPartitioning(n),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
    }
}

/// The read half of a [`LogsScanExec`], detached so a second phase can re-open
/// individual blocks of it (ADR-0774).
///
/// It is a value, not a plan node: [`crate::late_materialization::
/// LogsRowFetchExec`] holds one and uses it to turn a batch of row refs into
/// the rows the wide single-phase scan would have emitted. Every field is
/// cloned straight off the scan that produced the row refs, so the fetch it
/// drives is the same fetch, restricted to one block.
#[derive(Clone)]
pub(crate) struct RowFetchSource {
    tenant_hash: TenantHash,
    fetcher: LogSegmentFetcher,
    /// Every segment in the snapshot, in snapshot order. A row-ref's segment
    /// field indexes this.
    segments: Arc<Vec<SegmentRef>>,
    ts_min: i64,
    ts_max: i64,
    content: Arc<Vec<Predicate>>,
    prune: Arc<Vec<Predicate>>,
    /// The FULL projection's column selection, i.e. what the single-phase scan
    /// would have decoded. Used as both the fetch and the decode selection, as
    /// `scan_accounted_with_tenant_subset` requires (ADR-0699 decision 5).
    columns: ColumnSelection,
    projection: Arc<Vec<usize>>,
    declared: Arc<Vec<DeclaredColumn>>,
    /// Synthetic per-key attribute columns (issue #1768), so phase 2 rebuilds
    /// the same per-key `Utf8` columns the single-phase scan would have.
    attr_keys: Arc<Vec<String>>,
    /// The resolved full schema width, so a projection index past it maps to
    /// `attr_keys[index - full_len]` (issue #1768).
    full_len: usize,
    /// The scan's original output schema, which is also this fetch's: the
    /// rewrite restores column order, names, and nullability exactly.
    schema: SchemaRef,
    accounting: QueryAccounting,
    /// The originating scan's budget, checked after each block fetch.
    budget: ScanBudget,
    /// How many block fetches may be in flight at once. The scan's declared
    /// partition count, which is the query's `target_partitions`: phase 2 has
    /// at most `k` blocks to read and no partitions of its own, so it borrows
    /// the same fan-out figure rather than inventing one.
    concurrency: usize,
}

impl RowFetchSource {
    /// This fetch's output schema: the original scan's, with no row-ref column.
    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The number of columns the restored projection carries, for `EXPLAIN`.
    pub(crate) fn projected_columns(&self) -> usize {
        self.projection.len()
    }

    /// How many block fetches may be in flight at once.
    pub(crate) fn concurrency(&self) -> usize {
        self.concurrency
    }

    /// At most what fetching `rows` rows reads: each segment is opened once
    /// and one at or under the plan bound is read whole, so this is a whole
    /// read of each of the `rows` largest. `None` when a segment is above the
    /// bound, where the ranges depend on the winning blocks.
    pub(crate) fn reads_bound(&self, rows: usize) -> Option<ReadBound> {
        let mut whole_reads = Vec::new();
        for seg in self.segments.iter() {
            if !LogSegmentFetcher::ts_range_relevant(seg, self.ts_min, self.ts_max) {
                continue;
            }
            if self.fetcher.plans_segment(seg) {
                return None;
            }
            whole_reads.push(self.fetcher.whole_read_bound(seg.object_size));
        }
        // More bytes never take fewer requests, so one order serves both.
        whole_reads.sort_unstable_by_key(|read| std::cmp::Reverse(read.bytes));
        let largest = whole_reads.into_iter().take(rows);
        Some(largest.fold(ReadBound::default(), ReadBound::saturating_add))
    }

    /// The [`LogQuery`] the originating scan ran. Rebuilt from the same fields
    /// in the same order as [`LogsScanExec::execute`], so the pruning is
    /// identical and a row-ref's surviving-block position means the same thing
    /// in both phases. Erasure is deliberately absent: a scan carrying one is
    /// not a late-materialization candidate
    /// ([`LogsScanExec::late_materialization_candidate`]).
    fn query(&self) -> LogQuery {
        let mut query = LogQuery::new(self.ts_min, self.ts_max);
        for c in self.content.iter() {
            query = query.with_content(c.clone());
        }
        for p in self.prune.iter() {
            query = query.with_prune(p.clone());
        }
        query
    }

    /// Decode one block of one segment and return the records at the named
    /// surviving-row positions, paired with the output position each belongs
    /// at: [`fetch_blocks`](Self::fetch_blocks) for a single block.
    #[cfg(test)]
    pub(crate) async fn fetch_block(
        &self,
        segment: usize,
        block: usize,
        rows: &[(usize, usize)],
    ) -> DFResult<Vec<(usize, LogRecord)>> {
        self.fetch_blocks(segment, &[(block, rows.to_vec())]).await
    }

    /// Decode several blocks of one segment through one open of it (issue
    /// #797) and return the records at the named surviving-row positions,
    /// paired with the output position each belongs at.
    ///
    /// Each `blocks` entry is a block position in the segment's surviving-block
    /// list for this query, exactly as [`LogsScanExec`]'s striped path uses,
    /// with positions in that block's surviving-row list. Both are what phase 1
    /// recorded while draining the same block of the same immutable object
    /// under the same query, so both resolve; an index that does not is a typed
    /// error, never a wrong row. The block positions must be strictly
    /// ascending: the open drains them in the order given, and the fetcher
    /// narrows an above-threshold object's ranged read to exactly those blocks
    /// only for an ascending list.
    pub(crate) async fn fetch_blocks(
        &self,
        segment: usize,
        blocks: &[(usize, Vec<(usize, usize)>)],
    ) -> DFResult<Vec<(usize, LogRecord)>> {
        let seg = self.segments.get(segment).ok_or_else(|| {
            DataFusionError::Internal(format!("row-ref segment ordinal {segment} out of range"))
        })?;
        if !blocks.windows(2).all(|w| w[0].0 < w[1].0) {
            return Err(DataFusionError::Internal(format!(
                "row-ref blocks of segment {} are not strictly ascending",
                seg.data_object_key
            )));
        }
        let positions: Vec<usize> = blocks.iter().map(|&(block, _)| block).collect();
        let query = self.query();
        let opened = self
            .fetcher
            .scan_accounted_with_tenant_subset(
                seg,
                self.tenant_hash,
                &query,
                &self.columns,
                &positions,
                None,
                None,
                ProbePhase::Fetch,
                &self.accounting,
            )
            .await
            .map_err(SqlError::from)?;
        self.budget.check()?;
        // `None` means the catalog summary proved the segment ts-irrelevant.
        // Phase 1 read a row out of it under the same bounds, so this cannot
        // happen; say so as an error rather than silently returning no rows.
        let Some(mut scan) = opened else {
            return Err(DataFusionError::Internal(format!(
                "row-ref segment {} became ts-irrelevant between phases",
                seg.data_object_key
            )));
        };
        let mut out = Vec::with_capacity(blocks.iter().map(|(_, rows)| rows.len()).sum());
        for (block, rows) in blocks {
            // On the fetcher's read gate when it carries one, like the scan's
            // own row path.
            let records = scan
                .next_block_on_gate()
                .await
                .map_err(SqlError::from)?
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "row-ref block {block} not in segment {}'s surviving list",
                        seg.data_object_key
                    ))
                })?;
            self.budget.check()?;
            for &(row, position) in rows {
                let record = records.get(row).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "row-ref row {row} past block {block}'s {} surviving rows in segment {}",
                        records.len(),
                        seg.data_object_key
                    ))
                })?;
                out.push((position, record.clone()));
            }
        }
        Ok(out)
    }

    /// Build the output batch for `records`, in the original scan's schema.
    pub(crate) fn build_batch(&self, records: &[LogRecord]) -> DFResult<RecordBatch> {
        build_batch(
            records,
            Arc::clone(&self.schema),
            &self.projection,
            &self.declared,
            &self.attr_keys,
            self.full_len,
            None,
        )
    }

    /// Rows accumulated into one output batch, shared with the scan so a
    /// late-materialized result is chunked exactly as the single-phase one.
    pub(crate) const BATCH_ROWS: usize = BATCH_ROWS;
}

impl fmt::Debug for LogsScanExec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "LogsScanExec {{ partitions: {}, segments: {} }}",
            self.target_partitions,
            self.segments.len()
        )?;
        if let Some(hint) = self.limit_hint {
            write!(f, " limit_hint={hint}")?;
        }
        Ok(())
    }
}

impl DisplayAs for LogsScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "LogsScanExec: partitions={}, content={}, prune={}, projection=[{}]",
            self.target_partitions,
            self.content.len(),
            self.prune.len(),
            self.schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )?;
        let body_paths: Vec<String> = self.prune.iter().filter_map(body_path_arm).collect();
        if !body_paths.is_empty() {
            write!(f, ", body_path_prune=[{}]", body_paths.join(", "))?;
        }
        if !self.row_filters.is_empty() {
            write!(f, ", row_filters=[{}]", self.row_filters)?;
        }
        if let Some(direction) = self.topk_direction() {
            write!(f, ", topk_threshold=ts {direction}")?;
        }
        // On the threshold route, the depth the fast path's refusal compares
        // with `partitions` (ADR-5173 decision 6).
        if threshold_route(self.stripe_blocks, self.topk_direction()).is_some() {
            write!(f, ", overlap_depth={}", self.overlap_depth())?;
        }
        if let Some(hint) = self.limit_hint {
            write!(f, ", limit_hint={hint}")?;
        }
        if let Some(objects) = self.fallback_objects.describe() {
            write!(f, ", body_path_fallback={objects}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for LogsScanExec {
    fn name(&self) -> &str {
        "LogsScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    // Visits nothing: content/prune are Ravel `Predicate`s, not
    // `PhysicalExpr`s, and reporting the kept dynamic filter would tell a
    // join or aggregate producer, which checks for a consumer through this
    // walk, to compute a filter the scan only applies from a confirmed TopK.
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    /// The registered counters, and the four split figures of ADR-5173
    /// decision 6 read from each executed partition's
    /// [`scan::UnitTallies`] as they stand at this call.
    fn metrics(&self) -> Option<MetricsSet> {
        let mut set = self.metrics.clone_inner();
        for tallies in self
            .unit_tallies
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
        {
            tallies.publish(&mut set);
        }
        self.wanted.publish(&mut set);
        Some(set)
    }

    /// The row count DataFusion's `LimitPushdown` optimizer rule has pushed
    /// into this scan (issue #362), if any. See [`Self::fetch`] the field's
    /// doc comment for what this scan may act on it for.
    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    /// Install a pushed `fetch` (issue #362), returning a sibling scan that is
    /// otherwise identical to this one (see [`Self::sibling`]).
    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(Arc::new(self.sibling(limit, self.topk.clone())))
    }

    /// Keep the first dynamic filter whose leading key is `ts` as an
    /// unconfirmed threshold (ADR-2677 decision 6), and report every parent
    /// filter unsupported.
    ///
    /// The scan never applies the filter to a row: it only reads its `ts`
    /// threshold to skip whole blocks and segments that cannot hold a
    /// qualifying row, so the TopK above stays the exact evaluator. Only the
    /// `Post` phase carries TopK filters. A filter leading with `ts` may come
    /// from an `ASC NULLS FIRST` TopK, an aggregate, or a join, none of which
    /// the skip can serve, so it does nothing until [`ConfirmTopKThreshold`]
    /// matches it to a TopK whose bound it can read.
    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> DFResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let filters = vec![PushedDown::No; child_pushdown_result.parent_filters.len()];
        if phase != FilterPushdownPhase::Post || self.topk.is_some() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                filters,
            ));
        }
        let topk = child_pushdown_result.parent_filters.iter().find_map(|f| {
            let filter: Arc<dyn PhysicalExpr> = Arc::clone(&f.filter);
            let dynamic = Arc::downcast::<DynamicFilterPhysicalExpr>(filter).ok()?;
            TopKThreshold::from_filter(&dynamic)
        });
        let mut propagation = FilterPushdownPropagation::with_parent_pushdown_result(filters);
        if let Some(topk) = topk {
            let node: Arc<dyn ExecutionPlan> = Arc::new(self.sibling(self.fetch, Some(topk)));
            propagation = propagation.with_updated_node(node);
        }
        Ok(propagation)
    }

    /// Report the exact row count and `ts` span straight from the catalog's
    /// committed row counts and segment bounds, for any query where nothing
    /// removes a row the committed counts still include: no content/prune
    /// predicate, no pending erasure, and a `ts` bound (if any) that fully
    /// CONTAINS every resolved segment (issue #698, widened by #723).
    ///
    /// For the genuinely predicate-free query (no `ts` bound at all, the
    /// trivial contained case) this statistic reaches DataFusion's
    /// `AggregateStatistics` physical-optimizer rule undisturbed and the rule
    /// rewrites the aggregate into a literal, so this scan is never executed
    /// (issue #698: on the ClickBench tenant, issue #680, a scanning
    /// `count(*)` moved 23 GB from object storage to add up 8424 numbers the
    /// resolve already had). A query with an actual, contained `ts` bound now
    /// reaches the rule the same way: `LogsTableProvider::supports_filters_\
    /// pushdown` reports a pure `ts` bound `Exact` (issue #733), so no
    /// `FilterExec` survives above this node to report its own non-exact
    /// statistics in place of this one.
    ///
    /// `num_rows` is `Exact` only for the whole-plan request (`partition` is
    /// `None`) and only when [`Self::stats_are_exact`] holds; a per-partition
    /// request gets `Absent`, because a partition's count is its lazily
    /// resolved striped share of the blocks, not known here. Under the same
    /// condition the `ts` column's `column_statistics` report an `Exact`
    /// min/max spanning every touched segment.
    ///
    /// A declared typed column reports an `Exact` min/max too, and an `Exact`
    /// `null_count`, whenever [`Self::declared_min_max_all`] resolves it from
    /// the ADR-0873 `SegmentRef` stamps. Every column that is neither `ts` nor
    /// a resolved declared column stays `Absent`, as does a declared column
    /// any touched segment leaves unstamped. `total_byte_size` stays `Absent`.
    ///
    /// A pushed `fetch` narrows all of this to what the scan emits under it,
    /// as [`Self::apply_fetch_to_statistics`] describes.
    ///
    /// Under a prune list of only [`Predicate::TraceIdPresent`] arms the same
    /// figures are reported `Inexact`: the scan may drop blocks, so they bound
    /// what it emits.
    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        let partition = args.partition();
        // Validate the partition index exactly as the trait default does, so an
        // out-of-range request is an internal error, never a silent answer.
        if let Some(idx) = partition {
            let partition_count = self.properties().partitioning.partition_count();
            if idx >= partition_count {
                return Err(DataFusionError::Internal(format!(
                    "Invalid partition index: {idx}, the partition count is {partition_count}"
                )));
            }
        }

        let mut stats = Statistics::new_unknown(&self.schema());
        let presence_bound = self.stats_are_a_trace_id_presence_bound();
        if partition.is_none() && (presence_bound || self.stats_are_exact()) {
            // Sum in u64 with checked addition; overflow of either the sum or
            // the usize conversion falls back to Absent rather than a wrong
            // count or a panic.
            let total: Option<u64> = self
                .segments
                .iter()
                .try_fold(0u64, |acc, seg| acc.checked_add(seg.sample_count));
            if let Some(total) = total
                && let Ok(n) = usize::try_from(total)
            {
                stats.num_rows = Precision::Exact(n);
            }

            // The ts span is exactly `[min(min_event_ts_ns), max(max_event_ts_ns)]`
            // over the touched segments: the containment check in
            // `stats_are_exact` proves the bound removes no rows, so no segment's
            // extremum is clipped away. Report it on the `ts` column wherever the
            // projection keeps it (a projected-out ts leaves nothing to fill);
            // empty segments leave both `None`, so the column stays `Absent`.
            if let (Some(min), Some(max)) = (
                self.segments.iter().map(|s| s.min_event_ts_ns).min(),
                self.segments.iter().map(|s| s.max_event_ts_ns).max(),
            ) && let Some(ts_idx) = self.projection.iter().position(|&i| i == LOG_COL_TS)
            {
                let col = &mut stats.column_statistics[ts_idx];
                col.min_value = Precision::Exact(ScalarValue::TimestampNanosecond(Some(min), None));
                col.max_value = Precision::Exact(ScalarValue::TimestampNanosecond(Some(max), None));
            }

            // ADR-0873: the same gate widens to a declared column's exact
            // min/max and NULL count, taken from the `SegmentRef` stamps.
            // `declared_min_max_all` resolves every declared column in one
            // segment walk and enforces the per-column fallback (an unstamped
            // segment, a refused stamp, or an unsupported declared type all
            // report `None`, leaving the column `Absent`); this loop only
            // decides which output index to fill.
            // Skip the whole walk when the projection carries no declared
            // column: statistics_from_inputs runs several times per plan, and a
            // ts-only statement must not pay one lookup per (segment, column).
            let projects_declared = self.projection.iter().any(|&i| i >= FIRST_DECLARED_COL);
            let declared_min_max = if projects_declared {
                self.declared_min_max_all()
            } else {
                Vec::new()
            };
            for (k, exact) in declared_min_max.into_iter().enumerate() {
                let schema_idx = FIRST_DECLARED_COL + k;
                if let Some(out_idx) = self.projection.iter().position(|&i| i == schema_idx)
                    && let Some(exact) = exact
                {
                    let col = &mut stats.column_statistics[out_idx];
                    col.min_value = Precision::Exact(exact.min);
                    col.max_value = Precision::Exact(exact.max);
                    // An unproven NULL count leaves `null_count` `Absent`
                    // rather than reporting an unproven figure as exact;
                    // the extrema stay exact either way.
                    if let Some(nulls) = exact.null_count
                        && let Ok(nulls) = usize::try_from(nulls)
                    {
                        col.null_count = Precision::Exact(nulls);
                    }
                }
            }

            if let Some(fetch) = self.fetch {
                self.apply_fetch_to_statistics(&mut stats, fetch);
            }
            if presence_bound {
                stats = stats.to_inexact();
            }
        }
        Ok(Arc::new(stats))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        self.prefetch_pool.register(partition)?;
        let mut query =
            LogQuery::new(self.ts_min, self.ts_max).with_erasure((*self.erasure).clone());
        for c in self.content.iter() {
            query = query.with_content(c.clone());
        }
        // The prune channel, kept out of `content` on purpose: the reader
        // evaluates an `Equals` content arm per row against per-record
        // attributes only, which would drop a resource/scope-only match the
        // merged residual must keep. A `Contains` arm in `content` reads the
        // stream's resource or scope value too, and is not exact: it keeps
        // the rows it cannot decide for the residual `LIKE`.
        for p in self.prune.iter() {
            query = query.with_prune(p.clone());
        }
        for k in self.key_equals.iter() {
            query = query.with_key_equals(k.clone());
        }
        if let Some(k) = &self.key_in {
            query = query.with_key_in(k.as_ref().clone());
        }

        let reservation = MemoryConsumer::new(format!("LogsScanExec[{partition}]"))
            .register(context.memory_pool());

        let fast_path = self.whole_segment_fast_path(&query);
        let ends_early = self.limit_can_end_early();
        let fetcher = self
            .fetcher
            .clone()
            .with_refetch_scope(self.phase_accounting.refetch_scope(
                QueryPhase::Scan,
                Some(RefetchPartition {
                    scan: self.refetch_scan,
                    partition,
                }),
            ));
        let wanted = (fast_path.is_err()
            && WantedRule::covers(
                &fetcher,
                threshold_route(self.stripe_blocks, self.topk_direction()),
            ))
        .then(|| Arc::clone(&self.wanted));
        let ctx = Arc::new(PartitionCtx {
            fetcher: match &wanted {
                Some(rule) => rule.measuring(fetcher),
                None => fetcher,
            },
            wanted,
            tenant_hash: self.tenant_hash,
            query,
            columns: self.columns.clone(),
            projected_fraction: self.projected_fraction,
            phase_accounting: self.phase_accounting.clone(),
            budget: self.budget.clone(),
            serve_deferred: std::sync::atomic::AtomicBool::new(false),
            key_index_route: self
                .key_index_route
                .clone()
                .map(|route| (route, Arc::clone(context.memory_pool()))),
        });

        // #693 part 3 deliverable 1, amended by #739: a predicate-free query
        // whose window fully contains every relevant segment, with at least
        // `target_partitions` of them, skips the plan phase entirely, whatever
        // those segments' sizes are. Each partition takes whole segments with
        // no I/O, from the full drain's shared queue or its static share, and
        // opens each with one whole-object GET or by column chunk (no plan
        // probe, no scan-side probe). Any other shape,
        // and a `ts` TopK the catalog spans do not separate (ADR-5173 decision
        // 2), falls to the plan-then-stripe path below, byte for byte, and
        // records which conjunct sent it there.
        let blocks = BlockMetrics::new(
            &self.metrics,
            partition,
            self.has_key_equals(),
            &self.fallback_objects,
        );
        let unit_tallies = scan::UnitTallies::new(self.phase_accounting.scan(), partition);
        self.unit_tallies
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(unit_tallies.clone());
        let (work, round, alternation, fast_whole_segment, state) = match fast_path {
            Ok(relevant) => {
                self.record_scan_route(true);
                // Issue #5335: a full drain (no fetch, no limit hint, no
                // confirmed TopK) joins the round's shared queue, which
                // its first taker publishes largest object first
                // ([`full_drain_units`]). The other shapes keep the
                // static deal: they need a fixed per-partition order, or
                // must not open a segment early. One a limit can end early
                // opens its first wave ahead of that deal.
                let full_drain = self.fetch.is_none()
                    && self.limit_hint.is_none()
                    && self.active_topk().is_none();
                let (work, round) = if full_drain {
                    (VecDeque::new(), Some(self.units.join(partition)))
                } else {
                    let n = self.target_partitions.max(1).min(relevant.max(1));
                    let work = if ends_early {
                        let wave = self.first_wave.get_or_init(|| {
                            first_wave(
                                &self.segments,
                                self.ts_min,
                                self.ts_max,
                                n.min(self.fetcher.get_limiter_permits()),
                                self.first_wave_max_object_bytes,
                            )
                        });
                        if partition == 0 {
                            blocks.first_wave_segments.add(wave.len());
                        }
                        wave_then_share(
                            &self.segments,
                            wave,
                            self.ts_min,
                            self.ts_max,
                            partition,
                            n,
                        )
                    } else {
                        owned_whole_segments(
                            &self.segments,
                            &topk_visit_order(&self.segments, self.topk_direction()),
                            self.ts_min,
                            self.ts_max,
                            partition,
                            n,
                        )
                    };
                    (work, None)
                };
                // No partition owns a segment outside the ts range, so
                // partition 0 counts its rows consumed up front.
                if partition == 0 {
                    let outside = self
                        .segments
                        .iter()
                        .filter(|seg| {
                            !LogSegmentFetcher::ts_range_relevant(seg, self.ts_min, self.ts_max)
                        })
                        .try_fold(0u64, |acc, seg| acc.checked_add(seg.sample_count))
                        .unwrap_or(u64::MAX);
                    blocks.rows_consumed.add(rows_usize(outside));
                }
                // ADR-3326, serve-if-fits amendment: a `Contains` scan with
                // a decoded cache awaits the one shared verdict before its
                // first open, unless it carries a limit hint and no
                // confirmed TopK; the opens themselves are unchanged.
                let state = match fast_path_verdict_future(
                    self.limit_hint.is_some() && self.active_topk().is_none(),
                    Arc::clone(&self.counts),
                    Arc::clone(&ctx),
                    Arc::clone(&self.segments),
                    self.target_partitions,
                    blocks.plan_init_elapsed.clone(),
                ) {
                    Some(verdict) => LogScanState::Planning(verdict),
                    None => LogScanState::NextSegment,
                };
                (work, round, None, true, state)
            }
            Err(reason) => {
                self.record_scan_route(false);
                BlockMetrics::record_fast_path_rejection(&self.metrics, partition, reason);
                // The block-level assignment needs each segment's surviving-block
                // count, which a prune must produce (async). The first partition
                // to poll runs that prune for every segment through the shared
                // `counts` cell, with as many prunes in flight as the scan has
                // partitions; the rest await its result. Building the future here
                // (not awaiting it) keeps `execute` synchronous, as DataFusion
                // requires.
                let counts_fut = plan_counts_future(
                    Arc::clone(&self.counts),
                    Arc::clone(&self.routes),
                    Arc::clone(&ctx),
                    Arc::clone(&self.segments),
                    self.target_partitions,
                    self.stripe_blocks,
                    self.topk_direction(),
                    self.row_limit(),
                    blocks.plan_init_elapsed.clone(),
                    self.metrics.clone(),
                );
                let alternation = Alternation::for_scan(
                    self.scan_executions.as_ref(),
                    self.stripe_blocks,
                    self.active_topk().is_some(),
                    self.fetch,
                    || {
                        ScanExecutions::key(
                            self.tenant_hash,
                            &self.projection,
                            &self.attr_keys,
                            self.row_refs,
                            &self.content,
                            &self.prune,
                            &self.key_equals,
                            self.key_in.as_deref(),
                        )
                    },
                    &self.reversed,
                );
                (
                    VecDeque::new(),
                    Some(self.units.join(partition)),
                    alternation,
                    false,
                    LogScanState::Planning(counts_fut),
                )
            }
        };
        // ADR-2414 decision A2: the fast path pipelines its ranged opens at
        // its share of the GET permits, which `get_limiter_permits` reads off
        // the process-shared limiter the server wires into the fetcher. Not
        // under a confirmed TopK threshold: a prefetch opens a segment before
        // the threshold that could skip it is read.
        let prefetch_share =
            if fast_whole_segment && self.fetch.is_none() && self.active_topk().is_none() {
                fast_path_prefetch_share(self.fetcher.get_limiter_permits(), self.target_partitions)
            } else {
                1
            };
        blocks.prefetch_share.add(prefetch_share);

        Ok(Box::pin(LogScanStream {
            schema: Arc::clone(&self.schema),
            build_schema: Arc::clone(&self.build_schema),
            build_projection: Arc::clone(&self.build_projection),
            row_filters: self.bound_row_filters.clone(),
            declared: Arc::clone(&self.declared),
            attr_keys: Arc::clone(&self.attr_keys),
            full_len: self.full_schema.fields().len(),
            ctx,
            erasure: Arc::clone(&self.erasure),
            columnar_eligible: self.columnar_eligible,
            str_values: Arc::new(std::sync::Mutex::new(StrValuesCache::new(
                blocks.str_dict_values_built.clone(),
                reservation.new_empty(),
            ))),
            blocks,
            metrics: self.metrics.clone(),
            segment_timing: self.segment_timing,
            origin: self.created_at,
            stream_started: Instant::now(),
            open_started: None,
            first_batch_seen: false,
            done_seen: false,
            partition,
            stripe_blocks: self.striped(),
            fast_whole_segment,
            prefetch_share,
            topk: self.active_topk().cloned(),
            prefetch_pool: Arc::clone(&self.prefetch_pool),
            current_by_chunk: false,
            sample_open: None,
            read_ahead_held: false,
            retrying: false,
            retry_releases: 0,
            admission_deadline: None,
            admission: self.admission(partition, ends_early),
            current_share: None,
            next_unit: None,
            segments: Arc::clone(&self.segments),
            work,
            round,
            alternation,
            queue: None,
            resident: reservation.new_empty(),
            reservation,
            held: 0,
            emitted: 0,
            pending: Pending::None,
            row_refs: self.row_refs,
            current_seg: None,
            current_seg_ordinal: 0,
            block_cursor: 0,
            consecutive_fallbacks: 0,
            pending_range: None,
            current_indices: Vec::new(),
            current_survivors: None,
            current_footer: None,
            current_whole_object: None,
            current_dirs: None,
            current_unplanned: false,
            current_hold: None,
            current_ranged: Arc::default(),
            unit_rows: 0,
            unit_rows_base: 0,
            threshold_unit_undecoded: false,
            unit_tallies,
            count_current_open: false,
            plan_counts: None,
            state,
            decoded: None,
            fetch: self.fetch,
            rows_emitted: 0,
        }))
    }
}

/// Per-partition record-batch stream (ADR-0087 decisions 1 and 2).
///
/// Holds at most one segment's decoded block plus the batch built from it, and
/// charges the query's memory pool for exactly that: `held` is the charge
/// covering `pending`'s records or batches, `emitted` the charge covering the
/// batch handed downstream on the previous poll, and `resident` the columnar
/// path's decoded block, which travels into a read-gate job with the scan and
/// back. Each is released as its data goes away, so the reservation tracks
/// live resident memory rather than cumulative output and a pool overrun
/// surfaces as `ResourcesExhausted` at the moment the scan genuinely holds too
/// much. On the row path `held` also covers the block's decoded stream
/// attributes, and [`build_row_batch`] charges each chunk's decoded
/// `attrs_raw` entries and merge scratch for the length of its build.
///
/// The reservations live on the stream (not on the state) so they are the same
/// ones for the partition's lifetime, and each frees exactly once on drop.
struct LogScanStream {
    /// The output schema every emitted batch carries.
    schema: SchemaRef,
    /// The schema batches are built in ([`LogsScanExec::build_schema`]).
    build_schema: SchemaRef,
    /// Indices into the resolved full schema each batch is built with
    /// ([`LogsScanExec::build_projection`]).
    build_projection: Arc<Vec<usize>>,
    /// The row filter run on each built batch before it is emitted or
    /// charged, which also drops the build-only columns.
    row_filters: Option<Arc<BoundRowFilters>>,
    /// The tenant's declared typed attribute columns (ADR-0090), consulted by
    /// [`build_batch`] and [`build_columnar_batches`] for a projected declared
    /// index.
    declared: Arc<Vec<DeclaredColumn>>,
    /// Synthetic per-key attribute columns (issue #1768), consulted by
    /// [`build_batch`] and [`build_columnar_batches`] for a projected per-key
    /// index (>= [`Self::full_len`]).
    attr_keys: Arc<Vec<String>>,
    /// The resolved full schema width (`full_schema.fields().len()`): a
    /// projection index at or past it selects a synthetic per-key attribute
    /// column, `attr_keys[index - full_len]`.
    full_len: usize,
    ctx: Arc<PartitionCtx>,
    erasure: Arc<Vec<ErasurePredicate>>,
    /// Whether this scan may attempt the columnar fast path (the query-shape
    /// clauses of [`columnar_static_eligible`]). When false, every segment
    /// drains the row path.
    columnar_eligible: bool,
    blocks: BlockMetrics,
    /// The Arrow values of the shared string dictionaries this partition's
    /// columnar blocks read, built once per dictionary and fallback list
    /// (ADR-2773 decision D3). The cache charges its arrays to a sibling of
    /// [`Self::reservation`], once per array rather than once per batch
    /// sharing it.
    str_values: SharedStrValuesCache,
    /// This stream's DataFusion partition index: its round in
    /// [`LogsScanExec::units`], its prefetch slot, and partition 0 publishes
    /// the plan's per-segment totals.
    partition: usize,
    /// The assignment mode (ADR-0102, amended by #693): row-group runs when a
    /// cache is wired and the scan has more than one partition, segment units
    /// otherwise, since a sole partition owns every row group of a segment and
    /// reads them best as one share. Passed to [`PlanCounts::publish`], which
    /// ignores it when the plan carries [`global_order`].
    stripe_blocks: bool,
    /// The predicate-free full-window whole-segment fast path (#693 part 3,
    /// deliverable 1). When set, the units come from [`owned_whole_segments`]
    /// in `work`, or on a full drain from [`full_drain_units`] in the round's
    /// shared queue (issue #5335), with no plan phase, each segment is opened
    /// through [`open_segment_fast`]
    /// (one whole-object GET, or the ranged path when the projection is narrow
    /// enough to pay for it -- #862 -- and the drain's sample has not decided
    /// for whole objects, [`DrainRoute`]), and the segment's whole-segment prune
    /// totals are recorded per segment at exhaustion (each segment has one owner,
    /// so no double count) instead of by partition 0 during planning.
    fast_whole_segment: bool,
    /// The pipeline depth of the ranged fast path (ADR-2414 decision A2,
    /// [`fast_path_prefetch_share`]): how many of this partition's owned
    /// segments may be open at once, counting the one being opened or drained.
    /// While that segment is a ranged open, [`Self::top_up_prefetch`] issues the
    /// next owned segments' ranged opens up to this bound, and they are consumed
    /// in owned order, so rows and per-segment counters are those of the
    /// sequential walk, and so is per-query accounting unless a refused open
    /// drops prefetches, whose requests and bytes are then counted on top. A
    /// prefetched open holds the fetched
    /// column-chunk bytes of its segment, reserved against the fetcher's memory
    /// budget like any open's, so the bytes this partition holds for opened
    /// segments are bounded by this share times one segment's projected bytes,
    /// and a statement's by its partition count times that. On a full drain
    /// with a [`DrainRoute`] nothing is prefetched before its decision.
    ///
    /// `1`, no prefetch, everywhere else: on the striped route, and under a
    /// pushed `fetch`, which may stop the partition before segments it would
    /// have prefetched. A whole-object fast-path open is never prefetched and
    /// stops the pipeline at its turn, because an in-flight whole-object open
    /// holds a full object per slot; the `attrs_raw` fallback reopen also stays
    /// sequential, with the prefetches behind it left in flight unless the
    /// budget refuses it ([`Self::on_open_refused`]).
    prefetch_share: usize,
    /// [`LogsScanExec::active_topk`]: the confirmed TopK threshold this
    /// partition reads before opening each owned segment and before decoding
    /// each block, and whose presence selects [`global_order`] over
    /// segment-then-group order on the striped path ([`topk_visit_order`]
    /// elsewhere, by whole segment, when no read cache is wired), in its
    /// direction.
    topk: Option<TopKThreshold>,
    /// The statement's prefetch pool, shared with the exec and every other
    /// partition's stream. This partition's issued opens of the owned
    /// segments after the current one live in its slot, [`Self::partition`].
    prefetch_pool: Arc<PrefetchPool>,
    /// Whether the current fast-path segment was opened ranged, the
    /// precondition for prefetching behind it.
    current_by_chunk: bool,
    /// The current segment's place in the full drain's sample
    /// ([`DrainRoute`]), held from its take until its open resolves.
    sample_open: Option<SampleOpen>,
    /// Whether a read-ahead claim behind the current segment was skipped
    /// because the drain's route was undecided
    /// ([`Self::resume_read_ahead`]).
    read_ahead_held: bool,
    /// Whether the open in flight is [`Self::on_open_refused`]'s one retry of
    /// a refused open. Cleared when an open resolves and at the next segment.
    retrying: bool,
    /// [`PrefetchPool::releases`] when the open in flight was reissued after
    /// a refusal, so a refusal of it can tell whether a sibling finished a
    /// segment in between (issue #3899).
    retry_releases: u64,
    /// The bound on a wait for a turn under the statement's narrowed fan-out
    /// ([`NARROWED_ADMISSION_WAIT`]), armed when the wait begins and cleared
    /// on a turn.
    admission_deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    /// This partition's place in its scan's speculative budget; `None` for a
    /// scan the budget does not bind ([`LogsScanExec::admission`]) and once
    /// the stream has ended.
    admission: Option<AdmissionTicket>,
    /// The current unit's admission, held from before its first open until
    /// the unit ends. `None` for a unit the budget does not bind.
    current_share: Option<AdmissionShare>,
    /// The unit taken and not opened yet: it waits for its admission or, with
    /// one, for its turn in the fan-out.
    next_unit: Option<NextUnit>,
    /// Every segment in the snapshot, snapshot order, shared with the exec.
    /// Publication indexes this by segment position.
    segments: Arc<Vec<SegmentRef>>,
    /// The whole-segment fast path's owned segments ([`owned_whole_segments`]),
    /// and on a full drain the segments a revocation handed back. Drained
    /// front to back before [`Self::queue`] is asked.
    work: VecDeque<OwnedSeg>,
    /// This execution's membership of its round, on the planned route and on
    /// the fast path's full drain (issue #5335); `None` on every other
    /// fast-path scan and once the stream is finished.
    round: Option<RoundTicket>,
    /// The planned route's publication direction (issue #3192); `None` on the
    /// fast path and wherever [`Alternation::for_scan`] leaves the order as
    /// it was.
    alternation: Option<Alternation>,
    /// The round's shared unit queue, set once [`LogScanState::Planning`]
    /// resolves, or on the fast path's full drain at the first take
    /// ([`LogScanStream::publish_drain_queue`]); this partition takes its
    /// next unit from it.
    queue: Option<Arc<UnitQueue>>,
    reservation: MemoryReservation,
    /// Reservation bytes currently covering `pending`.
    held: usize,
    /// Reservation bytes currently covering the batch emitted last poll.
    emitted: usize,
    /// The charge for the decoded block the columnar cursor's reader still
    /// holds. The reader frees that block only when it decodes the next one,
    /// so this moves into the next block's job with the scan and is resized to
    /// the new block right after its decode ([`ColumnarBlockJob::run`]), not
    /// released when the old block's batches drain: on the read gate the next
    /// decode can wait for a permit while the old block stays resident.
    /// Charging the batches alone would break ADR-0087 decision 2's contract
    /// that the pool bounds concurrently-held scan memory.
    resident: MemoryReservation,
    /// The block being drained into batches, in row or columnar form.
    pending: Pending,
    /// Whether this stream appends the synthetic row-ref column (ADR-0774).
    row_refs: bool,
    /// The segment currently being drained, kept so the `attrs_raw` fallback can
    /// re-open it on the row path. Set when a segment's open resolves.
    current_seg: Option<SegmentRef>,
    /// [`Self::current_seg`]'s position in the snapshot's segment list, i.e.
    /// the segment field of every row-ref stamped while draining it.
    current_seg_ordinal: usize,
    /// How many blocks of the current segment's cursor this partition has
    /// fully emitted, i.e. the position within [`Self::current_indices`] of the
    /// block being drained. Advanced by both the columnar path and the row
    /// path, so it stays correct across an `attrs_raw` fallback's `Columnar` ->
    /// `RowFallbackBlock` -> `Columnar` round trip: it is the `skip` count a
    /// later fallback's [`LogScanState::ReopenRows`] re-derives from. A
    /// row-ref's block comes from the scan's own next block, not from this
    /// count ([`Self::current_block`]). Reset when a new segment starts.
    block_cursor: usize,
    /// Count of `attrs_raw`-overflow fallbacks (issue #1769) since the last
    /// clean columnar block in the current segment, reset to 0 at
    /// `NextSegment` and by [`ColumnarStep::Held`]. `max_dynamic_columns`
    /// (`crates/ravel-logseg/src/writer.rs`, `block.rs`) is a PER-OBJECT
    /// budget, so once a tenant's declared-plus-dynamic key count for a
    /// segment exceeds it, the overflow keys recur across most of that
    /// object's blocks: two fallbacks in a row is evidence the object's
    /// budget is exhausted for its remaining blocks, not that this one block
    /// was unlucky. [`MAX_CONSECUTIVE_ATTR_RAW_FALLBACKS`] is the count of
    /// consecutive fallbacks tolerated before the rest of this partition's
    /// block list for the segment is committed to the row path in one
    /// reopen instead of retrying columnar block by block,
    /// which is what bounds the segment's total reopens to a constant
    /// (`MAX_CONSECUTIVE_ATTR_RAW_FALLBACKS + 1`) instead of one per
    /// overflowing block.
    consecutive_fallbacks: usize,
    /// The address the row-path batch builder stamps from while draining the
    /// held block. `None` when this scan emits no row refs.
    pending_range: Option<RowRefRange>,
    /// The surviving-block index list this partition owns for [`Self::
    /// current_seg`], kept so the `attrs_raw` fallback re-opens the row path
    /// over the SAME list (ADR-0102). Set alongside `current_seg`.
    current_indices: Vec<usize>,
    /// The segment's whole surviving-block list, for resolving a row-ref's
    /// block position ([`OwnedSeg::survivors`]).
    current_survivors: Option<Arc<Vec<usize>>>,
    /// The plan-phase footer for [`Self::current_seg`] (#693 part 3, deliverable
    /// 2), kept so the `attrs_raw` fallback re-opens the subset with the same
    /// footer it first used. `None` on the whole-segment fast path.
    current_footer: Option<LogFooter>,
    /// The plan fallback's whole-object bytes for [`Self::current_seg`]
    /// (issue #835), consumed once per [`OwnedSeg`] open of this segment by
    /// the FIRST open of each (`Option::take` at the `NextSegment` state,
    /// before `open_segment_subset`): with row-group runs a stream can take
    /// several `OwnedSeg`s of one segment, each its own `NextSegment`
    /// transition and each taking its own carry. `None` whenever the plan
    /// phase did not carry whole-object bytes forward for this segment,
    /// always `None` on the whole-segment fast path, and `None` here after
    /// that open's take even though the carry existed -- a later
    /// `ReopenRows`/`attrs_raw`-overflow reopen of the SAME `OwnedSeg`
    /// therefore takes the normal fetch/cache path rather than reusing these
    /// bytes a second time.
    ///
    /// Once per `OwnedSeg` open, not once per buffer: under block striping a
    /// segment's row groups can be taken by several partitions, and several
    /// by one partition, each as its own `OwnedSeg`, each of which
    /// clones the carry and charges the object's length to
    /// `QueryAccounting::add_bytes_reused`. That matches what the figure
    /// counts, one avoided store call per open, and is the same convention
    /// those opens were charged under as cache hits before this carry existed.
    /// The memory bound is unaffected: `Bytes` clones share one allocation.
    current_whole_object: Option<CarriedWholeObject>,
    /// This partition's handle on the segment's directories, decoded once by
    /// the plan phase (ADR-2414 decision A1), kept so the `attrs_raw` fallback
    /// re-opens the subset through the same reused decode rather than a fresh
    /// one. Dropped when this partition finishes the segment
    /// ([`Self::finish_segment`]), which releases the directories' reservation
    /// once every owner has. `None` on the whole-segment fast path (no plan
    /// phase).
    current_dirs: Option<Arc<CarriedDirs>>,
    /// [`OwnedSeg::unplanned`] for [`Self::current_seg`]: opened and reopened
    /// whole, its survivor list taken from the open, and its prune totals
    /// recorded by this owner at exhaustion as on the fast path, since the
    /// plan produced none for partition 0 to publish.
    current_unplanned: bool,
    /// [`OwnedSeg::hold`] for [`Self::current_seg`], given back when this
    /// partition finishes the unit ([`Self::finish_segment`]).
    current_hold: Option<Arc<ReadHold>>,
    /// Set by the current unit's open when it range-read an unplanned
    /// segment, whose reopen then costs a whole read
    /// ([`WantedRule::ranges_reread`]).
    current_ranged: Arc<AtomicBool>,
    /// [`OwnedSeg::rows`] for [`Self::current_seg`], and this partition's
    /// [`METRIC_ROWS_CONSUMED`] when it took that unit: finishing the unit
    /// ([`Self::finish_segment`]) tops the counter up to the unit's rows.
    unit_rows: u64,
    unit_rows_base: usize,
    /// The current unit is counted in
    /// [`BlockMetrics::threshold_units_fetched`] and no block of it has been
    /// decoded yet: the first decode counts it in
    /// [`BlockMetrics::threshold_units_decoded`] and clears this.
    threshold_unit_undecoded: bool,
    /// This partition's tallies of what its unit opens read, by kind
    /// (ADR-5173 decision 6): the handles its opens are called with.
    unit_tallies: scan::UnitTallies,
    /// The current segment's open still owes this query its one
    /// `segments_opened` record ([`PartitionCtx::record_segment_opened`]):
    /// set when the segment is taken unless the plan pass already recorded
    /// it, and cleared by the first open that succeeds.
    count_current_open: bool,
    /// The shared plan pass's result once this partition leaves `Planning`
    /// (the fast-path verdict's on the whole-segment fast path), read for the
    /// segments whose footer it already recorded
    /// ([`PlanCounts::footer_opened`]). `None` before then and when no plan
    /// pass ran.
    plan_counts: Option<Arc<PlanCounts>>,
    state: LogScanState,
    /// The block a [`LogScanState::DecodingColumnar`] or
    /// [`LogScanState::DecodingRows`] job decoded, taken by the state the job
    /// returned its scan to on the next turn of the poll loop.
    decoded: Option<Decoded>,
    /// The `fetch` pushed into the exec (issue #362), carried unchanged from
    /// [`LogsScanExec::fetch`]. `None` means this stream drains every segment
    /// it owns, exactly the pre-#362 behavior.
    fetch: Option<usize>,
    /// Rows this partition has emitted so far, summed at every batch actually
    /// handed downstream (post content-filter and post `attrs_raw` erasure --
    /// whatever a caller of this stream actually receives). Once it reaches
    /// `fetch` the stream ends, so a partition finishes with exactly
    /// `min(fetch, rows it owns)` rows, never more and never fewer.
    rows_emitted: usize,
    /// The exec's metric set, kept so per-segment timeline points can be
    /// published as labelled metrics (`segment=<ordinal>`) alongside the
    /// per-partition totals in [`Self::blocks`].
    metrics: ExecutionPlanMetricsSet,
    /// Whether [`Self::mark_segment`] does anything (`SqlConfig::
    /// segment_timing`, issue #913). `false` by default: no label
    /// allocation, no metric registration, so `accumulate_scan_timing` finds
    /// no per-segment rows.
    segment_timing: bool,
    /// The exec's creation instant; every `*_offset` metric is measured from it.
    origin: Instant,
    /// When this partition's stream was built; `planning_wait_elapsed` and
    /// `stream_elapsed` start here.
    stream_started: Instant,
    /// When the open (or reopen) currently in flight was constructed.
    open_started: Option<Instant>,
    /// Whether `first_batch_elapsed` has been recorded.
    first_batch_seen: bool,
    /// Whether `stream_elapsed` has been recorded. `LogScanState::Done` keeps
    /// returning `Poll::Ready(None)`, and the metric holds an offset from the
    /// origin rather than an interval, so a second poll after completion would
    /// overwrite a correct figure with a larger one that still looks monotone.
    done_seen: bool,
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod cstat_reconcile_tests {
    //! The ADR-0873 clause 4 row-accounting gate at the three exact aggregate
    //! paths (#1037), pinned at the granularity the drop metric is defined on:
    //! ONE read of the entry.
    //!
    //! These call [`LogsScanExec::declared_not_equal_count`],
    //! [`LogsScanExec::declared_group_counts`] and
    //! [`LogsScanExec::declared_column_sum`] directly rather than through a
    //! statement, because a planned statement also resolves
    //! `statistics_from_inputs`, which reads the same entry again through
    //! [`cstat_coverage`]: the metric has observation semantics (one increment
    //! per read, no per-entry dedup), so an exact-delta assertion means
    //! something only when the test knows how many reads it performed. The
    //! answer-level half of these deliverables, where the fallback scan's
    //! aggregate is compared against the truth over real RLOG objects, is in
    //! tests/logs_metadata_agg.rs.
    //!
    //! All tests hold one lock: the tally is process-wide and monotonic.
    //! Nothing here reads an object, so the segment is fabricated and the store
    //! stays empty.

    use super::*;
    use ravel_commit::declared_stats::declared_stat_drops_observed;
    use ravel_object_store::ObjectStoreBackend;
    use ravel_object_store::memory::MemoryStore;

    const TENANT: TenantHash = TenantHash([7u8; 16]);
    const COL: &str = "status";
    /// Rows in the fabricated segment, the figure an entry's
    /// `non_null_count + null_count` must reconcile against.
    const SAMPLE_COUNT: u64 = 5;

    static DROPS: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn drops_lock() -> std::sync::MutexGuard<'static, ()> {
        match DROPS.lock() {
            Ok(guard) => guard,
            // A poisoned lock means a sibling test panicked; the tally is still
            // sound to read, and re-reporting that failure here would only
            // obscure it.
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// A `sample_count`-row segment stamped with what a writer stamps for the
    /// rows a reconciled [`status_stat`] describes (`[200, 404]`, four non-null
    /// rows), so the stamp matches that entry and the entry may answer. A
    /// segment too small to hold four rows carries no stamp.
    fn seg_ref(sample_count: u64) -> SegmentRef {
        let declared_column_stats = match sample_count.checked_sub(4) {
            Some(null_count) => {
                let stat = ravel_types::declared_stats::DeclaredColumnStat::new(
                    COL,
                    DeclaredStatType::I64,
                    Some(DeclaredStatValue::I64(200)),
                    Some(DeclaredStatValue::I64(404)),
                    null_count,
                )
                .expect("valid stamp");
                let mut record = ravel_proto::commit::v1::CommitRecord {
                    sample_count,
                    ..Default::default()
                };
                ravel_commit::declared_stats::stamp_commit_record(&mut record, &[stat]);
                DeclaredColumnStats::from_validated(
                    &ravel_commit::declared_stats::read_commit_record(&record),
                )
            }
            None => DeclaredColumnStats::default(),
        };
        SegmentRef {
            data_object_key: "logs/seg-1.rlog".to_string(),
            object_size: 1,
            min_event_ts_ns: 0,
            max_event_ts_ns: 1_000,
            ingest_hour_bucket: 0,
            sample_count,
            series_count: 0,
            shard: 0,
            content_hash: [0u8; 32],
            writer_id: uuid::Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 0,
            level: ravel_catalog::SegmentLevel::L0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            declared_column_stats,
        }
    }

    fn i64_value(v: i64) -> ColumnValue {
        ColumnValue {
            kind: Some(ColumnValueKind::I64(v)),
        }
    }

    /// A `status` entry over the dictionary `{200: 3, 404: 1}`: four non-null
    /// rows, an exact sum of 1004, and `null_count` supplied by the caller so
    /// the same otherwise-valid entry can be built reconciled (`null_count =
    /// 1`, so `4 + 1 == SAMPLE_COUNT`) or divergent.
    fn status_stat(null_count: u64) -> ColumnStat {
        ColumnStat {
            name: COL.to_string(),
            declared_type: 2, // ravel.sys.v1.TypedAttrColumnType::I64
            non_null_count: 4,
            null_count,
            min: Some(i64_value(200)),
            max: Some(i64_value(404)),
            dictionary_present: true,
            dictionary: vec![
                ravel_proto::catalog::v1::DictEntry {
                    value: Some(i64_value(200)),
                    count: 3,
                },
                ravel_proto::catalog::v1::DictEntry {
                    value: Some(i64_value(404)),
                    count: 1,
                },
            ],
            sum: Some(1004),
        }
    }

    /// A scan over one fabricated `sample_count`-row segment carrying `columns`
    /// as its `.cstat` entries. No predicate and unbounded ts, so
    /// `stats_are_exact` holds and the entry itself is what decides each read.
    fn scan_with(sample_count: u64, columns: Vec<ColumnStat>) -> LogsScanExec {
        scan_with_prune(sample_count, columns, Vec::new())
    }

    /// [`scan_with`] carrying `prune` as the scan's prune arms.
    fn scan_with_prune(
        sample_count: u64,
        columns: Vec<ColumnStat>,
        prune: Vec<Predicate>,
    ) -> LogsScanExec {
        let seg = seg_ref(sample_count);
        let declared = vec![DeclaredColumn::new(COL, DeclaredType::I64)];
        let mut segments = HashMap::new();
        segments.insert(
            segment_identity(&seg),
            ColumnStatsSegment {
                ingest_hour_bucket: seg.ingest_hour_bucket,
                shard: seg.shard,
                writer_id: seg.writer_id.as_bytes().to_vec(),
                writer_epoch: seg.writer_epoch,
                writer_seq: seg.writer_seq,
                columns,
            },
        );
        let stats = Arc::new(LoadedColumnStats::from_maps(segments, HashMap::new()));
        let backend: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let schema = crate::logs_schema::logs_schema_with_declared(&declared);
        LogsScanExec::new(
            TENANT,
            LogSegmentFetcher::new(backend),
            std::slice::from_ref(&seg),
            1,
            i64::MIN,
            i64::MAX,
            Arc::new(Vec::new()),
            Arc::new(prune),
            Arc::new(Vec::new()),
            None,
            PhaseAccounting::new(),
            schema,
            Arc::new(declared),
        )
        .expect("scan")
        .with_column_stats(Some(stats))
    }

    /// Perform exactly one read of the entry and report what it answered plus
    /// the `cstat`-labelled drop delta across that single read.
    fn one_read<T>(
        sample_count: u64,
        columns: Vec<ColumnStat>,
        read: impl FnOnce(&LogsScanExec) -> Option<T>,
    ) -> (Option<T>, u64) {
        let guard = drops_lock();
        let scan = scan_with(sample_count, columns);
        let before = declared_stat_drops_observed(StatCarrier::Cstat);
        let answered = read(&scan);
        let delta = declared_stat_drops_observed(StatCarrier::Cstat) - before;
        drop(guard);
        (answered, delta)
    }

    /// The key-index route set on a logs scan survives every rebuild the
    /// optimizer applies: `reproject`, `reproject_attr_keys` and the sibling
    /// a pushed fetch or TopK builds. A rebuild that drops it sends the scan
    /// back to the tier-1 probe for every segment.
    #[test]
    fn the_key_index_route_survives_every_rebuild() {
        let backend: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let route = Arc::new(LogsKeyIndexRoute {
            catalog: Arc::new(
                ravel_catalog::Catalog::new(backend, ravel_catalog::CatalogConfig::default())
                    .expect("catalog"),
            ),
            parts: SnapshotParts::new(Vec::new(), Vec::new()),
            max_probed_parts: None,
        });
        let scan = scan_with(10, Vec::new()).with_key_index_route(Some(Arc::clone(&route)));
        let declared = [DeclaredColumn::new(COL, DeclaredType::I64)];
        let full_len = crate::logs_schema::logs_schema_with_declared(&declared)
            .fields()
            .len();

        let carried = |s: &LogsScanExec| {
            s.key_index_route
                .as_ref()
                .is_some_and(|r| Arc::ptr_eq(r, &route))
        };
        assert!(carried(&scan));
        assert!(carried(&scan.reproject(vec![0], false).expect("reproject")));
        assert!(carried(
            &scan
                .reproject_attr_keys(vec![0, full_len], vec!["k".to_string()])
                .expect("reproject_attr_keys")
        ));
        assert!(carried(&scan.sibling(Some(5), None)));
    }

    fn not_equal_404(scan: &LogsScanExec) -> Option<u64> {
        scan.declared_not_equal_count(0, &ScalarValue::Int64(Some(404)))
            .map(|c| c.count)
    }

    /// q02 (`declared_not_equal_count`): an entry accounting for four of the
    /// segment's five rows describes an object that does not exist, so the read
    /// is refused and counted once. Every other reason this path declines is
    /// excluded by construction: the dictionary is present and its counts sum
    /// to `non_null_count`, so before this change the site subtracted from an
    /// unreconciled entry and answered 3.
    ///
    /// Prove-the-test: replace `reconciled_column_stat` with
    /// `unique_column_stat(seg_stats, &declared.key)?` at the
    /// `declared_not_equal_count` site (logs_scan.rs) and this reads
    /// `(Some(3), 0)`; both assertions fail.
    #[test]
    fn q02_read_of_an_unreconciled_entry_is_refused_and_counted_once() {
        let (answered, delta) = one_read(SAMPLE_COUNT, vec![status_stat(0)], not_equal_404);
        assert_eq!(answered, None, "4 + 0 != 5, so the entry grants nothing");
        assert_eq!(delta, 1, "one refused read, counted once");
    }

    /// The reconciled half of the same site: `4 + 1 == 5`, so the entry still
    /// answers exactly (four non-null rows less the single 404) with no drop.
    /// Without this a reconciliation that refused every entry would satisfy the
    /// test above.
    #[test]
    fn q02_read_of_a_reconciled_entry_answers_exactly_with_no_drop() {
        let (answered, delta) = one_read(SAMPLE_COUNT, vec![status_stat(1)], not_equal_404);
        assert_eq!(answered, Some(3), "4 non-null rows less the one 404");
        assert_eq!(delta, 0, "a reconciled entry is not a defect");
    }

    /// A stamp answer still reads the segment's loaded `.cstat` entry for the
    /// drop tally: `<> 0` lies outside the stamp's `[200, 404]`, so the stamp
    /// answers all four non-null rows, and the unreconciled entry beside it
    /// is counted once, as one read of it is everywhere else.
    ///
    /// Prove-the-test: remove the `merged_view_entry` call on the stamp
    /// branch of `resolve_segment_figure` and the delta reads 0.
    #[test]
    fn a_stamp_answer_still_counts_an_unreconciled_entry_once() {
        let (answered, delta) = one_read(SAMPLE_COUNT, vec![status_stat(0)], |scan| {
            scan.declared_not_equal_count(0, &ScalarValue::Int64(Some(0)))
                .map(|c| c.count)
        });
        assert_eq!(
            answered,
            Some(4),
            "the stamp's figure: 0 is outside [200, 404]"
        );
        assert_eq!(delta, 1, "one read of the unreconciled entry, counted once");
    }

    /// The metadata rewrite counts a prune list of only `NumNotEq` arms as
    /// empty: the `status <> 404` arm its own q02 filter pushes leaves the
    /// answer at 3. A `NumRange` arm beside it refuses the rewrite, and the
    /// strict `stats_are_exact` the plan statistics read refuses for the
    /// `NumNotEq` arm alone, since the scan emits fewer rows when it prunes.
    ///
    /// Pre-fix demonstration: making `prune_is_rewrite_neutral` answer `true`
    /// for every prune list reads `Some(3)` for the two-arm scan.
    #[test]
    fn q02_ignores_only_not_equal_prune_arms() {
        let not_eq = Predicate::NumNotEq {
            field: FieldSel::Attr(COL.to_string()),
            value: 404,
        };
        let range = Predicate::NumRange {
            field: FieldSel::Attr("bytes".to_string()),
            ty: FieldType::I64,
            min: Some(0),
            max: None,
        };
        let _guard = drops_lock();

        let ne_only = scan_with_prune(SAMPLE_COUNT, vec![status_stat(1)], vec![not_eq.clone()]);
        assert_eq!(not_equal_404(&ne_only), Some(3), "a NumNotEq arm alone");
        assert!(
            !ne_only.stats_are_exact(),
            "plan statistics stay strict for a NumNotEq arm"
        );

        let both = scan_with_prune(SAMPLE_COUNT, vec![status_stat(1)], vec![not_eq, range]);
        assert_eq!(not_equal_404(&both), None, "a NumRange arm refuses");
    }

    /// q08 (`declared_group_counts`): the same divergent entry is refused and
    /// counted once.
    ///
    /// Prove-the-test: revert the `declared_group_counts` site to
    /// `unique_column_stat(seg_stats, &declared.key)?` and this reads groups
    /// `{200: 3, 404: 1}` with a NULL group of 0 and a delta of 0.
    #[test]
    fn q08_read_of_an_unreconciled_entry_is_refused_and_counted_once() {
        let (answered, delta) = one_read(SAMPLE_COUNT, vec![status_stat(0)], |scan| {
            scan.declared_group_counts(0)
                .map(|counts| (counts.counts, counts.null_count))
        });
        assert!(
            answered.is_none(),
            "4 + 0 != 5, so the entry grants nothing"
        );
        assert_eq!(delta, 1, "one refused read, counted once");
    }

    /// The reconciled half of the q08 site: the exact groups and the exact NULL
    /// group, with no drop.
    #[test]
    fn q08_read_of_a_reconciled_entry_answers_exactly_with_no_drop() {
        let (answered, delta) = one_read(SAMPLE_COUNT, vec![status_stat(1)], |scan| {
            scan.declared_group_counts(0).map(|counts| {
                let mut pairs: Vec<(i64, u64)> = counts
                    .counts
                    .into_iter()
                    .map(|(value, count)| match value {
                        ScalarValue::Int64(Some(v)) => (v, count),
                        other => panic!("unexpected group key {other:?}"),
                    })
                    .collect();
                pairs.sort_unstable();
                (pairs, counts.null_count)
            })
        });
        assert_eq!(
            answered,
            Some((vec![(200, 3), (404, 1)], 1)),
            "the exact dictionary plus the one NULL row"
        );
        assert_eq!(delta, 0, "a reconciled entry is not a defect");
    }

    /// q03/q04/q30 (`declared_column_sum`): the same divergent entry is refused
    /// and counted once. Its `sum` is present, so `stat.sum?` cannot be what
    /// declines here.
    ///
    /// Prove-the-test: revert the `declared_column_sum` site to
    /// `unique_column_stat(seg_stats, &declared.key)?` and this reads
    /// `Some((1004, 4))` with a delta of 0.
    #[test]
    fn sum_read_of_an_unreconciled_entry_is_refused_and_counted_once() {
        let (answered, delta) = one_read(SAMPLE_COUNT, vec![status_stat(0)], |scan| {
            scan.declared_column_sum(0)
                .map(|cs| (cs.sum, cs.non_null_count))
        });
        assert_eq!(answered, None, "4 + 0 != 5, so the entry grants nothing");
        assert_eq!(delta, 1, "one refused read, counted once");
    }

    /// The reconciled half of the sum site: the exact sum and non-null count,
    /// with no drop.
    #[test]
    fn sum_read_of_a_reconciled_entry_answers_exactly_with_no_drop() {
        let (answered, delta) = one_read(SAMPLE_COUNT, vec![status_stat(1)], |scan| {
            scan.declared_column_sum(0)
                .map(|cs| (cs.sum, cs.non_null_count))
        });
        assert_eq!(answered, Some((1004, 4)), "200*3 + 404*1 over 4 rows");
        assert_eq!(delta, 0, "a reconciled entry is not a defect");
    }

    /// The overflow arm of the same gate: `non_null_count + null_count` that
    /// does not fit `u64` is a disagreement, not a wrap. The segment here holds
    /// ZERO rows, which is what makes the arm observable rather than incidental:
    /// `u64::MAX + 1` wraps to exactly 0, so a wrapping add reconciles this
    /// entry against an empty object and grants a sum over `u64::MAX` rows that
    /// no object holds.
    ///
    /// Prove-the-test: replace the `checked_add` in `reconciled_column_stat`
    /// with `wrapping_add`; the entry then reconciles instead of being
    /// refused, so the drop delta reads 0 and the `delta` assertion fails.
    /// The `answered == None` assertion does not distinguish the two paths:
    /// `reconciled_column_stat` (the overflow refusal and its drop count) runs
    /// before `stamp_coverage`, and this zero-row segment carries no stamp, so
    /// `merged_view_entry` declines at `stamp_coverage` whether or not the
    /// entry was refused. The drop counter is what pins the overflow refusal.
    #[test]
    fn an_overflowing_row_accounting_is_refused_and_counted_once() {
        let mut overflowing = status_stat(1);
        overflowing.non_null_count = u64::MAX;
        overflowing.null_count = 1;
        let (answered, delta) = one_read(0, vec![overflowing], |scan| {
            scan.declared_column_sum(0)
                .map(|cs| (cs.sum, cs.non_null_count))
        });
        assert_eq!(
            answered, None,
            "no stamp on a zero-row segment, so nothing answers"
        );
        assert_eq!(
            delta, 1,
            "the overflowing entry is refused and counted once"
        );
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod projection_width_tests {
    //! [`ResolvedColumns::width`] and the fraction it feeds the whole-segment
    //! fast path's routing decision (issue #862).
    //!
    //! The width counts DISTINCT OBJECT COLUMNS, which is not the length of the
    //! projection: `ts` and `stream_ref` are always decoded and never named, a
    //! declared column and an erasure matcher on the same key are one column,
    //! and the merged `attrs` map is every dynamic column at once.

    use super::*;

    /// Ten declared columns, so the object's column population is
    /// `FIXED_OBJECT_COLUMNS + 10 = 20`, the denominator every case below uses.
    fn declared() -> Vec<DeclaredColumn> {
        (0..10)
            .map(|k| DeclaredColumn::new(format!("d{k:02}"), DeclaredType::Str))
            .collect()
    }

    fn resolve(projection: &[usize]) -> ResolvedColumns {
        let declared = declared();
        let full_len = FIRST_DECLARED_COL + declared.len();
        resolve_columns(projection, &[], &[], &declared, &[], full_len)
    }

    /// `ts` plus one declared column: three object columns, the q07 shape.
    #[test]
    fn a_single_declared_column_is_three_object_columns() {
        let r = resolve(&[LOG_COL_TS, FIRST_DECLARED_COL]);
        assert_eq!(r.width, Some(3));
        assert_eq!(r.fraction_of(10), 3.0 / 20.0);
        assert!(!r.selection.is_all());
        assert!(!r.selection.wants_all_attrs());
    }

    /// Naming `ts` alone adds nothing: it is decoded either way.
    #[test]
    fn ts_alone_is_the_two_implicit_columns() {
        let r = resolve(&[LOG_COL_TS]);
        assert_eq!(r.width, Some(IMPLICIT_OBJECT_COLUMNS));
        assert_eq!(r.fraction_of(10), 2.0 / 20.0);
    }

    /// The merged `attrs` map means every dynamic column plus the overflow, so
    /// the width is unknown-and-wide and the fraction saturates. This is the
    /// `SELECT *` case, which must keep the whole-object read.
    #[test]
    fn the_attrs_map_widens_to_every_column() {
        let r = resolve(&[LOG_COL_TS, LOG_COL_BODY, LOG_COL_ATTRS]);
        assert_eq!(r.width, None);
        assert_eq!(r.fraction_of(10), 1.0);
        assert!(r.selection.wants_all_attrs());
    }

    /// Every fixed column and every declared column, but not `attrs`: nineteen
    /// of twenty, which is wide by arithmetic rather than by the `attrs`
    /// shortcut.
    #[test]
    fn every_column_but_attrs_is_nineteen_of_twenty() {
        let mut projection: Vec<usize> = (0..LOG_COL_ATTRS).collect();
        projection.extend((0..10).map(|k| FIRST_DECLARED_COL + k));
        let r = resolve(&projection);
        assert_eq!(r.width, Some(19));
        assert_eq!(r.fraction_of(10), 19.0 / 20.0);
    }

    /// A repeated key counts once, whichever contributor names it: the declared
    /// projection and an erasure matcher on the same attribute resolve to the
    /// same object column.
    #[test]
    fn a_key_named_twice_counts_once() {
        let erasure = vec![ErasurePredicate::windowless(vec![(
            "d00".to_string(),
            "v".to_string(),
        )])];
        let declared = declared();
        let full_len = FIRST_DECLARED_COL + declared.len();
        let r = resolve_columns(
            &[LOG_COL_TS, FIRST_DECLARED_COL],
            &[],
            &erasure,
            &declared,
            &[],
            full_len,
        );
        assert_eq!(r.width, Some(3));
    }

    /// A content predicate contributes its column to both the selection and the
    /// width, so a residual filter's column is never counted as free.
    #[test]
    fn a_content_predicate_widens_the_count() {
        let content = vec![Predicate::HasWord {
            field: FieldSel::Body,
            word: "x".to_string(),
        }];
        let declared = declared();
        let full_len = FIRST_DECLARED_COL + declared.len();
        let r = resolve_columns(&[LOG_COL_TS], &content, &[], &declared, &[], full_len);
        assert_eq!(r.width, Some(3), "ts, stream_ref, body");
    }

    /// A tenant with no declared columns has a ten-column object population, so
    /// the same two-column selection is a larger share of it. The denominator is
    /// the tenant's, not a constant.
    #[test]
    fn the_denominator_follows_the_declared_set() {
        let r = resolve_columns(&[LOG_COL_TS], &[], &[], &[], &[], FIRST_DECLARED_COL);
        assert_eq!(r.width, Some(2));
        assert_eq!(r.fraction_of(0), 2.0 / 10.0);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod pool_leaf_budget_tests {
    //! The logs router's frame reservations come out of the statement's pool:
    //! a bound the pool cannot hold is refused (the router then leaves the
    //! part uncovered; `key_index_route`'s
    //! `a_refused_reservation_leaves_the_part_uncovered` pins that half), and
    //! a granted one is held until its guard drops.

    use super::*;
    use datafusion::execution::memory_pool::GreedyMemoryPool;

    #[test]
    fn a_bound_over_the_pool_is_refused_and_a_granted_one_is_held() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let budget = PoolLeafBudget(Arc::clone(&pool));
        assert_eq!(
            budget.try_reserve(101).err(),
            Some(BudgetRefused { bytes: 101 })
        );
        assert_eq!(pool.reserved(), 0);
        let guard = budget.try_reserve(64).expect("fits the pool");
        assert_eq!(pool.reserved(), 64);
        assert_eq!(
            budget.try_reserve(37).err(),
            Some(BudgetRefused { bytes: 37 })
        );
        drop(guard);
        assert_eq!(pool.reserved(), 0);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod figure_resolver_tests {
    //! [`resolve_segment_figure`], carrier asserted (ADR-4628 decision 5).

    use super::*;
    use ravel_types::declared_stats::DeclaredColumnStat;

    const COL: &str = "status";
    /// Rows `{200, 200, 200, 404, NULL}`: four non-null, sum 1004.
    const SAMPLE_COUNT: u64 = 5;

    fn i64_col() -> DeclaredColumn {
        DeclaredColumn::new(COL, DeclaredType::I64)
    }

    fn i64_stamp(fields: bool) -> DeclaredColumnStat {
        let stat = DeclaredColumnStat::new(
            COL,
            DeclaredStatType::I64,
            Some(DeclaredStatValue::I64(200)),
            Some(DeclaredStatValue::I64(404)),
            1,
        )
        .expect("valid stamp");
        if fields {
            stat.with_sum(1004)
                .expect("sum")
                .with_zero_count(0)
                .expect("zero count")
        } else {
            stat
        }
    }

    fn seg(stamps: &[DeclaredColumnStat]) -> SegmentRef {
        let (seg, dropped) = seg_read(stamps);
        assert_eq!(dropped, 0, "valid stamps");
        seg
    }

    /// The segment a commit record carrying `stamps` yields through the real
    /// decode, with the number of entries decode dropped.
    fn seg_read(stamps: &[DeclaredColumnStat]) -> (SegmentRef, usize) {
        let mut record = ravel_proto::commit::v1::CommitRecord {
            sample_count: SAMPLE_COUNT,
            ..Default::default()
        };
        ravel_commit::declared_stats::stamp_commit_record(&mut record, stamps);
        let validated = ravel_commit::declared_stats::read_commit_record(&record);
        let seg = SegmentRef {
            data_object_key: "logs/seg-1.rlog".to_string(),
            object_size: 1,
            min_event_ts_ns: 0,
            max_event_ts_ns: 1_000,
            ingest_hour_bucket: 0,
            sample_count: SAMPLE_COUNT,
            series_count: 0,
            shard: 0,
            content_hash: [0u8; 32],
            writer_id: uuid::Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 0,
            level: ravel_catalog::SegmentLevel::L0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            declared_column_stats: DeclaredColumnStats::from_validated(&validated),
        };
        (seg, validated.dropped().len())
    }

    fn i64_value(v: i64) -> ColumnValue {
        ColumnValue {
            kind: Some(ColumnValueKind::I64(v)),
        }
    }

    /// A reconciled entry agreeing with [`i64_stamp`]'s extrema and NULL
    /// count, whose sum (999) and dictionary (`{200: 2, 404: 2}`) differ from
    /// the stamp's rows, so an answer names the carrier it came from.
    fn loaded_entry(seg: &SegmentRef) -> LoadedColumnStats {
        let stat = ColumnStat {
            name: COL.to_string(),
            declared_type: 2,
            non_null_count: 4,
            null_count: 1,
            min: Some(i64_value(200)),
            max: Some(i64_value(404)),
            dictionary_present: true,
            dictionary: vec![
                ravel_proto::catalog::v1::DictEntry {
                    value: Some(i64_value(200)),
                    count: 2,
                },
                ravel_proto::catalog::v1::DictEntry {
                    value: Some(i64_value(404)),
                    count: 2,
                },
            ],
            sum: Some(999),
        };
        let mut segments = HashMap::new();
        segments.insert(
            segment_identity(seg),
            ColumnStatsSegment {
                ingest_hour_bucket: seg.ingest_hour_bucket,
                shard: seg.shard,
                writer_id: seg.writer_id.as_bytes().to_vec(),
                writer_epoch: seg.writer_epoch,
                writer_seq: seg.writer_seq,
                columns: vec![stat],
            },
        );
        LoadedColumnStats::from_maps(segments, HashMap::new())
    }

    #[test]
    fn a_stamp_with_the_field_beats_a_granted_entry() {
        let seg = seg(&[i64_stamp(true)]);
        let stats = loaded_entry(&seg);
        assert_eq!(
            resolve_segment_figure(&i64_col(), &seg, Some(&stats), FigureRequest::Sum),
            Some((
                FigureCarrier::Stamp,
                SegmentFigure::Sum {
                    sum: 1004,
                    non_null_count: 4
                }
            ))
        );
        assert_eq!(
            resolve_segment_figure(
                &i64_col(),
                &seg,
                Some(&stats),
                FigureRequest::NotEqual(&ScalarValue::Int64(Some(0)))
            ),
            Some((FigureCarrier::Stamp, SegmentFigure::NotEqual(4)))
        );
    }

    #[test]
    fn a_stamp_without_the_field_gives_the_granted_entry() {
        let seg = seg(&[i64_stamp(false)]);
        let stats = loaded_entry(&seg);
        assert_eq!(
            resolve_segment_figure(&i64_col(), &seg, Some(&stats), FigureRequest::Sum),
            Some((
                FigureCarrier::Cstat,
                SegmentFigure::Sum {
                    sum: 999,
                    non_null_count: 4
                }
            ))
        );
        // 0 is outside [200, 404]: the extrema alone answer, from the stamp.
        assert_eq!(
            resolve_segment_figure(
                &i64_col(),
                &seg,
                Some(&stats),
                FigureRequest::NotEqual(&ScalarValue::Int64(Some(0)))
            ),
            Some((FigureCarrier::Stamp, SegmentFigure::NotEqual(4)))
        );
        // 200 is the min of a wider range: no stamp case covers it.
        assert_eq!(
            resolve_segment_figure(
                &i64_col(),
                &seg,
                Some(&stats),
                FigureRequest::NotEqual(&ScalarValue::Int64(Some(200)))
            ),
            Some((FigureCarrier::Cstat, SegmentFigure::NotEqual(2)))
        );
    }

    #[test]
    fn neither_carrier_gives_none() {
        let seg = seg(&[i64_stamp(false)]);
        assert_eq!(
            resolve_segment_figure(&i64_col(), &seg, None, FigureRequest::Sum),
            None
        );
        assert_eq!(
            resolve_segment_figure(
                &i64_col(),
                &seg,
                None,
                FigureRequest::NotEqual(&ScalarValue::Int64(Some(200)))
            ),
            None
        );
    }

    #[test]
    fn a_bool_stamp_under_an_i64_declaration_gives_none() {
        let stamp = DeclaredColumnStat::new(
            COL,
            DeclaredStatType::Bool,
            Some(DeclaredStatValue::Bool(false)),
            Some(DeclaredStatValue::Bool(true)),
            1,
        )
        .expect("valid stamp")
        .with_zero_count(3)
        .expect("zero count");
        let seg = seg(&[stamp]);
        for request in [
            FigureRequest::Sum,
            FigureRequest::NotEqual(&ScalarValue::Int64(Some(0))),
        ] {
            assert_eq!(
                resolve_segment_figure(&i64_col(), &seg, None, request),
                None,
                "{request:?}"
            );
        }
        // And an I64 stamp carrying a sum under a BOOL declaration.
        let seg = seg_i64_under_bool();
        assert_eq!(
            resolve_segment_figure(
                &DeclaredColumn::new(COL, DeclaredType::Bool),
                &seg,
                None,
                FigureRequest::Sum
            ),
            None
        );
    }

    fn seg_i64_under_bool() -> SegmentRef {
        seg(&[i64_stamp(true)])
    }

    #[test]
    fn not_equal_cases_from_the_stamp() {
        let one_valued = DeclaredColumnStat::new(
            COL,
            DeclaredStatType::I64,
            Some(DeclaredStatValue::I64(7)),
            Some(DeclaredStatValue::I64(7)),
            1,
        )
        .expect("valid stamp");
        let one_seg = seg(&[one_valued]);
        let ne = |v: i64| {
            resolve_segment_figure(
                &i64_col(),
                &one_seg,
                None,
                FigureRequest::NotEqual(&ScalarValue::Int64(Some(v))),
            )
        };
        // (c) min == max == lit: every non-null row is equal.
        assert_eq!(
            ne(7),
            Some((FigureCarrier::Stamp, SegmentFigure::NotEqual(0)))
        );
        // (b) outside the range, the zero included when field 8 is absent.
        assert_eq!(
            ne(0),
            Some((FigureCarrier::Stamp, SegmentFigure::NotEqual(4)))
        );
        assert_eq!(
            ne(8),
            Some((FigureCarrier::Stamp, SegmentFigure::NotEqual(4)))
        );
        // A literal of another scalar type answers nothing.
        assert_eq!(
            resolve_segment_figure(
                &i64_col(),
                &one_seg,
                None,
                FigureRequest::NotEqual(&ScalarValue::Int32(Some(7)))
            ),
            None
        );
        // All NULL: no non-null row, so nothing equals anything.
        let all_null = DeclaredColumnStat::new(COL, DeclaredStatType::I64, None, None, 5)
            .expect("valid stamp");
        let null_seg = seg(&[all_null]);
        assert_eq!(
            resolve_segment_figure(
                &i64_col(),
                &null_seg,
                None,
                FigureRequest::NotEqual(&ScalarValue::Int64(Some(3)))
            ),
            Some((FigureCarrier::Stamp, SegmentFigure::NotEqual(0)))
        );
    }

    /// An I64 stamp `[min, max]` with NULL count 1 and zero count 0, over the
    /// five-row segment, so four rows are non-null.
    fn zero_count_zero_stamp(min: i64, max: i64) -> DeclaredColumnStat {
        zero_count_stamp(min, max, 0)
    }

    /// An I64 stamp `[min, max]` with NULL count 1 and `zero_count`, over the
    /// five-row segment, so four rows are non-null.
    fn zero_count_stamp(min: i64, max: i64, zero_count: u64) -> DeclaredColumnStat {
        DeclaredColumnStat::new(
            COL,
            DeclaredStatType::I64,
            Some(DeclaredStatValue::I64(min)),
            Some(DeclaredStatValue::I64(max)),
            1,
        )
        .expect("valid stamp")
        .with_zero_count(zero_count)
        .expect("zero inside the range")
    }

    /// A BOOL stamp `[false, true]` with NULL count 1 and `zero_count`.
    fn bool_zero_count_stamp(zero_count: u64) -> DeclaredColumnStat {
        DeclaredColumnStat::new(
            COL,
            DeclaredStatType::Bool,
            Some(DeclaredStatValue::Bool(false)),
            Some(DeclaredStatValue::Bool(true)),
            1,
        )
        .expect("valid stamp")
        .with_zero_count(zero_count)
        .expect("false inside the range")
    }

    const ZERO: DeclaredStatValue = DeclaredStatValue::I64(0);
    const FALSE: DeclaredStatValue = DeclaredStatValue::Bool(false);

    /// A reconciled entry agreeing with [`zero_count_zero_stamp`]`(min, max)`:
    /// four non-null rows `{min, min, max, max}` and one NULL.
    fn agreeing_entry(seg: &SegmentRef, min: i64, max: i64) -> LoadedColumnStats {
        let stat = ColumnStat {
            name: COL.to_string(),
            declared_type: 2,
            non_null_count: 4,
            null_count: 1,
            min: Some(i64_value(min)),
            max: Some(i64_value(max)),
            dictionary_present: true,
            dictionary: vec![
                ravel_proto::catalog::v1::DictEntry {
                    value: Some(i64_value(min)),
                    count: 2,
                },
                ravel_proto::catalog::v1::DictEntry {
                    value: Some(i64_value(max)),
                    count: 2,
                },
            ],
            sum: Some(2 * min + 2 * max),
        };
        let mut segments = HashMap::new();
        segments.insert(
            segment_identity(seg),
            ColumnStatsSegment {
                ingest_hour_bucket: seg.ingest_hour_bucket,
                shard: seg.shard,
                writer_id: seg.writer_id.as_bytes().to_vec(),
                writer_epoch: seg.writer_epoch,
                writer_seq: seg.writer_seq,
                columns: vec![stat],
            },
        );
        LoadedColumnStats::from_maps(segments, HashMap::new())
    }

    /// `stamp`, a zero count that contradicts its extrema over the four
    /// non-null rows, gives no figure from `stamp_equal_count`. Decode drops
    /// it, so the segment reaches the resolver unstamped and has no figure,
    /// with or without a `.cstat` entry for rows `{min, min, max, max}`.
    fn assert_contradiction_gives_no_stamp_answer(stamp: DeclaredColumnStat) {
        let (Some(DeclaredStatValue::I64(min)), Some(DeclaredStatValue::I64(max))) =
            (stamp.min(), stamp.max())
        else {
            panic!("an I64 stamp with extrema");
        };
        assert_eq!(
            stamp_equal_count(&stamp, ZERO, 4),
            None,
            "[{min}, {max}] zero count {:?}",
            stamp.zero_count()
        );
        let (seg, dropped) = seg_read(&[stamp]);
        assert_eq!(dropped, 1, "[{min}, {max}]: decode drops the stamp");
        let zero = ScalarValue::Int64(Some(0));
        assert_eq!(
            resolve_segment_figure(&i64_col(), &seg, None, FigureRequest::NotEqual(&zero)),
            None,
            "[{min}, {max}] with no .cstat"
        );
        let stats = agreeing_entry(&seg, min, max);
        assert_eq!(
            resolve_segment_figure(
                &i64_col(),
                &seg,
                Some(&stats),
                FigureRequest::NotEqual(&zero)
            ),
            None,
            "[{min}, {max}]: with no stamp, `merged_view_entry` grants no entry"
        );
    }

    /// A zero count of 0 beside an extremum that is the zero, over non-null
    /// rows, cannot describe its object: an extremum is a value some row
    /// holds. Minimum or maximum at 0, and the BOOL `[false, true]`.
    ///
    /// Prove-the-test: remove the zero-count checks in `stamp_equal_count`
    /// and each direct read answers `Some(0)`.
    #[test]
    fn a_zero_count_of_zero_beside_a_zero_extremum_gives_no_stamp_answer() {
        for (min, max) in [(0, 5), (-5, 0)] {
            assert_contradiction_gives_no_stamp_answer(zero_count_zero_stamp(min, max));
        }
        assert_eq!(stamp_equal_count(&bool_zero_count_stamp(0), FALSE, 4), None);
    }

    /// A zero count equal to the non-null count says every non-null row is
    /// the zero, so a minimum or maximum that is not the zero contradicts it.
    /// `[0, 5]` and `[-3, 4]` with zero count 4 of 4, and the BOOL
    /// `[false, true]` with 4 false rows of 4.
    ///
    /// Prove-the-test: remove the zero-count checks in `stamp_equal_count`
    /// and each direct read answers `Some(4)`; require both extrema to be
    /// non-zero and the `[0, 5]` and BOOL reads answer `Some(4)`.
    #[test]
    fn a_zero_count_equal_to_non_null_beside_a_nonzero_extremum_gives_no_stamp_answer() {
        for (min, max) in [(0, 5), (-3, 4)] {
            assert_contradiction_gives_no_stamp_answer(zero_count_stamp(min, max, 4));
        }
        assert_eq!(stamp_equal_count(&bool_zero_count_stamp(4), FALSE, 4), None);
    }

    /// The boundaries of both checks: each stamp can describe its object,
    /// decode keeps it, and `stamp_equal_count` answers its zero count.
    #[test]
    fn zero_counts_consistent_with_the_extrema_still_answer() {
        for (stamp, lit, non_null, expected) in [
            (zero_count_stamp(-5, 5, 0), ZERO, 4, 0),
            (zero_count_stamp(0, 0, 4), ZERO, 4, 4),
            (zero_count_stamp(0, 5, 1), ZERO, 4, 1),
            (zero_count_stamp(-3, 4, 3), ZERO, 4, 3),
            (bool_zero_count_stamp(1), FALSE, 4, 1),
            (bool_zero_count_stamp(3), FALSE, 4, 3),
        ] {
            assert_eq!(
                stamp_equal_count(&stamp, lit, non_null),
                Some(expected),
                "{stamp:?}"
            );
            let (_, dropped) = seg_read(&[stamp]);
            assert_eq!(dropped, 0, "decode keeps it");
        }
        // Neither check applies with no non-null row.
        assert_eq!(
            stamp_equal_count(&zero_count_zero_stamp(0, 5), ZERO, 0),
            Some(0)
        );
    }

    /// The control: `[1, 5]` with zero count 0 is consistent, and 0 lies
    /// outside the range, so the stamp still answers every non-null row.
    #[test]
    fn a_zero_count_of_zero_with_zero_outside_the_range_still_answers() {
        let seg = seg(&[zero_count_zero_stamp(1, 5)]);
        assert_eq!(
            resolve_segment_figure(
                &i64_col(),
                &seg,
                None,
                FigureRequest::NotEqual(&ScalarValue::Int64(Some(0)))
            ),
            Some((FigureCarrier::Stamp, SegmentFigure::NotEqual(4)))
        );
    }

    /// A not-equal literal whose scalar type is not `Int64` gives no figure
    /// for an I64 column, even where a lossy cast to `i64` would land on a
    /// value a stamp case covers. The stamp is `[0, 5]` with two zeros among
    /// four non-null rows, so `<> 0.5` holds for all four rows, while 0.5
    /// cast to 0 would read the zero count and answer 2.
    ///
    /// Prove-the-test: let `literal_stat_value` take a `Float64`, `UInt64` or
    /// `Decimal128` literal for an I64 column by casting it to `i64`; the
    /// `0.5` read then answers `(Stamp, NotEqual(2))`.
    #[test]
    fn a_literal_of_another_numeric_type_gives_none() {
        let stamp = DeclaredColumnStat::new(
            COL,
            DeclaredStatType::I64,
            Some(DeclaredStatValue::I64(0)),
            Some(DeclaredStatValue::I64(5)),
            1,
        )
        .expect("valid stamp")
        .with_sum(8)
        .expect("sum")
        .with_zero_count(2)
        .expect("zero count");
        let seg = seg(&[stamp]);
        for literal in [
            ScalarValue::Float64(Some(0.5)),
            ScalarValue::Float64(Some(0.0)),
            ScalarValue::UInt64(Some(1 << 63)),
            ScalarValue::Decimal128(Some(0), 20, 0),
        ] {
            assert_eq!(
                resolve_segment_figure(&i64_col(), &seg, None, FigureRequest::NotEqual(&literal)),
                None,
                "{literal:?}"
            );
        }
        assert_eq!(
            resolve_segment_figure(
                &i64_col(),
                &seg,
                None,
                FigureRequest::NotEqual(&ScalarValue::Int64(Some(0)))
            ),
            Some((FigureCarrier::Stamp, SegmentFigure::NotEqual(2))),
            "the Int64 zero reads the zero count"
        );
    }

    /// The scan [`LogsTableProvider::plan_filters`] builds over one segment
    /// stamped with the fields (`[200, 404]`, sum 1004, zero count 0), with no
    /// `.cstat`, so only the stamp could answer.
    fn stamped_scan(filters: &[datafusion::prelude::Expr]) -> Arc<dyn ExecutionPlan> {
        let backend: Arc<dyn ravel_object_store::ObjectStoreBackend> =
            Arc::new(ravel_object_store::memory::MemoryStore::new());
        let provider = crate::LogsTableProvider::new(
            Snapshot {
                segments: vec![seg(&[i64_stamp(true)])],
                segments_pruned: 0,
                pending_erasure: Vec::new(),
            },
            TenantHash([7u8; 16]),
            LogSegmentFetcher::new(backend),
            PhaseAccounting::new(),
        )
        .with_declared_columns(vec![i64_col()]);
        provider.plan_filters(1, filters).expect("plan_filters")
    }

    fn as_scan(plan: &Arc<dyn ExecutionPlan>) -> &LogsScanExec {
        plan.downcast_ref::<LogsScanExec>().expect("a logs scan")
    }

    /// The prune-arm refusal of `metadata_rewrite_stats_are_exact`, alone. No
    /// SQL statement reaches the rule with a prune arm other than `NumNotEq`
    /// and nothing else refusing (`logs_stamp_guards.rs`,
    /// `every_prune_arm_statement_carries_another_refusal`), so the scan is
    /// built from filters directly: each filter leaves one prune arm, no
    /// content arm, no key, no row filter, no erasure and no ts bound, and the
    /// stamp's sum and not-equal count are refused. A `<> 0` filter, whose arm
    /// is `NumNotEq`, answers.
    ///
    /// Prove-the-test: make `prune_is_rewrite_neutral` return `true` and each
    /// refused read answers `Some`.
    #[test]
    fn a_prune_arm_other_than_not_equal_refuses_the_stamp_answer() {
        use datafusion::prelude::{col, lit};
        let zero = ScalarValue::Int64(Some(0));
        let control_plan = stamped_scan(&[col(COL).not_eq(lit(0i64))]);
        let control = as_scan(&control_plan);
        assert!(
            matches!(control.prune.as_slice(), [Predicate::NumNotEq { .. }]),
            "{:?}",
            control.prune
        );
        assert_eq!(
            control.declared_not_equal_count(0, &zero).map(|c| c.count),
            Some(4)
        );
        let sum = control.declared_column_sum(0).expect("the stamp's sum");
        assert_eq!((sum.sum, sum.non_null_count), (1004, 4));

        for filter in [
            col(COL).gt(lit(1i64)),
            col(COL).eq(lit(200i64)),
            col(COL).between(lit(0i64), lit(1000i64)),
            col(COL).in_list(vec![lit(200i64), lit(404i64)], false),
        ] {
            let plan = stamped_scan(std::slice::from_ref(&filter));
            let scan = as_scan(&plan);
            assert!(
                !scan.prune.is_empty()
                    && scan
                        .prune
                        .iter()
                        .all(|p| !matches!(p, Predicate::NumNotEq { .. })),
                "{filter}: a prune arm other than NumNotEq: {:?}",
                scan.prune
            );
            assert!(
                scan.content.is_empty()
                    && scan.key_equals.is_empty()
                    && scan.key_in.is_none()
                    && scan.row_filters.is_empty()
                    && scan.erasure.is_empty()
                    && (scan.ts_min, scan.ts_max) == (i64::MIN, i64::MAX),
                "{filter}: the prune arm is the only refusal"
            );
            assert!(
                scan.declared_not_equal_count(0, &zero).is_none(),
                "{filter}"
            );
            assert!(scan.declared_column_sum(0).is_none(), "{filter}");
        }
    }
}
