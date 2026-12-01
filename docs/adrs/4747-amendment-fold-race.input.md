Draft for the owner's approval. The section below, from its heading to its
`Refs:` line, is the text to add at the end of
`docs/adrs/4747-erasure-boundary-for-statistics-bearing-objects.md`. The list
after it gives the inline pointers the earlier sections need and the index
row. Nothing here is applied yet.

---

## Amendment (2026-12-01, #4747): a clear answer counts only from a HEAD newer than the rewrite

<!-- amendment-applies: sections="(a) Completion rule|(e) Stale objects after an erasure|Consequences|Residuals|Test plan|Task decomposition" pointer="fold race amendment" -->
<!-- amendment-supersedes: phrase="An absent HEAD passes" pointer="fold race amendment" -->

Review of the completion check (task W1) found that rule 1 of decision (a)
holds for the HEAD the check read and not for the HEAD a fold already in
flight publishes afterwards. A test now reproduces it. This amendment adds
one condition to rule 1, retires "An absent HEAD passes" for a request that
has a rewrite, adds one task and changes one. It changes no persistent
format. Approval: pending.

Line numbers are approximate, at `9f7b4ec`, the completion-check change on
`3ee37ab`, and every cited site was read in that tree. A statement marked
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
  5067), lists (near 5314 to 5604), and writes HEAD conditional on the
  version it read (near 6584 to 6611). It does not list again before the
  write. Only a refused write sends it back to a fresh read and listing
  (near 6621 to 6639).
- A fold whose listing shows the rewrite record leaves the superseded
  objects out (`classify_bucket`, near 7966 to 8087). So a listing taken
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
   and it completes as before.
6. A request held only by this condition is counted on a gauge by signal
   and logged with its hours on every pass. It also counts on the no-route
   counter of decision (a) when this process does not fold the pair: the
   scheduled fold is off, or the fold's tenant restriction leaves the
   tenant out. The test is per tenant and signal, not per process.

The entry check of rule 1 stays. A changed version alone proves nothing
about the entries (the first row of the test plan already rules that out).

**Why it is sound.** Let K be the live record of a gated chain, w its first
sight, and V the HEAD a later pass reads, with V different from w and V
naming no object of the chain.

1. HEAD has one line of versions. Every writer of HEAD reads it and writes
   conditional on the version it read: the fold (`fold.rs` near 6584 to
   6588) and the key-index rebuild (`publish_batch`,
   `crates/ravel-catalog/src/key_index_rebuild.rs` near 966 to 1000). Store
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
   and adds only what its listings contribute (`fold.rs` near 5160 to 5354
   and 7745 to 7781); the key-index rebuild adds no entry.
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
  (`fold.rs` near 6650 to 6659). The same comment names the exception: a
  corrupt body written twice with the same bytes. An absent HEAD recurs
  only if HEAD is deleted, which no Ravel code does.
- The first-sight read is issued after the listing that showed the record.
  The pass's one HEAD GET serves when it follows the listing; otherwise the
  pass issues a second GET of HEAD after its listings.
- The first sight and the completing read are both taken with a GET, so
  one version has one spelling. A token spelled two ways (a quoted and an
  unquoted ETag, say) would read as a difference, which is the unsafe
  direction. The contract states the version is the same string on every
  path for GCS only (near 1052 to 1054); a metadata request is not used
  for the first sight for that reason.
- The pass takes its first sights before it sends blocked hours to the
  refold queue, so the refold it asks for is the change it then sees.

**The cases.**

| Case | Outcome under the rule |
|---|---|
| HEAD absent, a first fold in flight | First sight is "absent", which never completes. The fold's create lands and the next pass reads its HEAD (blocked by its entries, or clear if it listed after the record), or it loses to another create and lists again |
| The hour above HEAD's watermark | The reproduction. First sight is v1. The held fold's write on v1 lands and is read, or is refused |
| An hour HEAD covers, an input HEAD does not name, a re-listing fold in flight | Same argument: the rule does not ask whether HEAD covers the hour. Reachable through a held-open hour, where a fold adds a commit HEAD does not hold (`fold.rs` near 7694 to 7704), and through any re-listed bucket that holds a compaction or rewrite record, whose whole contribution is taken again (near 7729 to 7781) |
| Two folders, one loses its write | One write per base version lands. The loser reads HEAD and lists again (near 6621 to 6639) |
| A rebuild after a corrupt HEAD | The corrupt HEAD blocks and gives no first sight. The first readable HEAD is the first sight, and the next version can complete |
| Folds disabled or not advancing, or a tenant the fold's restriction leaves out | `.done` is withheld. The gauge, the no-route counter (counted per pair) and the 72 h gauges (`ravel_maintain_erasure_requests_past_deadline`, `ravel_maintain_erasure_oldest_pending_request_age_seconds`) show it |
| A restart between rewrite and completion | The first sight is gone. The new process takes one on its first pass and completes on a later version |
| Rewrite and completion by different replicas | As a restart |
| A second rewrite of the hour for another request | The chain has a new live record with its own first sight. Chains in other buckets keep theirs |

**Options considered.**

1. **Accept only a HEAD whose fold started after the rewrite record was
   created.** No new field is needed for the fold's side: HEAD's
   `created_unix_ns` is the caller's clock, read before the fold's first
   request and kept across its retries (`fold.rs` near 6577;
   `services/ravel-server/src/fold.rs` near 1002). Lost because it compares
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
   (`erasure_rewrite.rs`, the test near 4519), so no entry can ever show
   it. And a covered hour that HEAD names nothing in is dropped by the
   targeted pass (`fold.rs` near 7818 to 7825). It would need the rule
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
  (`fold.rs` near 5130 to 5151 and 5627 to 5640), a targeted pass that
  finds nothing dirty included, so task W6 does not shorten these waits.
- With no fold of the pair, a request that has a rewrite never completes.
  Before this amendment such a request completed when the tenant had no
  HEAD. That covers a deployment running `--disable-fold`, whose text task
  W2 changes to say so, and a tenant the fold's restriction leaves out
  while the maintain loop still runs its erasure pass. Both loops narrow
  tenants through `services/ravel-server/src/tenant_discovery.rs`
  (`fold.rs` of the server near 900, `maintain.rs` near 2150); that they
  are always given the same allow-list was not read.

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
queue. No release has run the completion check, so no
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
`services/ravel-server/src/maintain.rs`. "Pass" is one erasure pass.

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
| W1 | unchanged | lands as it is. Its documents claim only the HEAD the check read | | | |
| W1b (new) | `crates/ravel-maintain` (`erasure_rewrite.rs`, `reachability.rs`, tests) | the first-sight state with its two operations (record a first sight, permit a completion); the completion outcome names the live record of each gated chain and the request ids it was gated for; the cache reports what it read (absent, unreadable or a version); a GET of HEAD's version for the first sight when the pass's GET came before the listing; the `.dreq` sweep's observation returns the hours of the chains it held because HEAD names them; test rows 1 to 7 and 9 to 11; the reproduction lands inverted | W1 | executor (`-p ravel-maintain`) | 60 |
| W2 | as before | as before, and: keep the state per tenant and signal in the maintain memo; take first sights after the listings and before sending blocked hours; gate `.done` on it; the waiting gauge, the no-route count per pair and the log line; the `.dreq` sweep's held hours go to the refold queue; test row 8; the wording of decisions (a) and (e) with this condition, and the `--disable-fold` text | W1b, S6 | executor (`-p ravel-server`) | 60 |

The catalog crate is not changed, and task W6 is not changed. The rule
makes the ordering the completion check's cache asks for (HEAD read after
the pass's rewrites) no longer the safety argument: a record first listed
on a pass cannot complete on that pass. W1, W1b and W2 ship in one release.
If W1 ships first, no document or release note states rule 1 of decision
(a), or decision (e)'s "`T_f` no later than `T_done`", as holding after
`.done` until W1b and W2 are in the same release. The reproduction branch
is kept until W1b lands.

**Residuals added.**

13. **No fold of the pair.** A request that has a rewrite never completes:
    under `--disable-fold`, and for a tenant the fold's restriction leaves
    out. The gauge, the no-route counter and the 72 h gauges show it; a
    fold run by an operator ends it.
14. **A HEAD version that comes back.** The argument assumes it does not. A
    corrupt body written twice with the same bytes on a store whose version
    is a content ETag, or a deleted and re-created HEAD, would let a held
    write land late. No Ravel code does either.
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
    (`erasure_rewrite.rs` near 3296). Unchanged.

**Not established.**

- The rule was not run. Its argument is by reading; rows 1 to 11 are what
  would show it.
- What can head a chain other than a rewrite record, and whether the live
  record of every gated chain names the request it was gated for.
- `fold.rs` between 5658 and 6500 was not read line by line. That an
  advancing fold always publishes a HEAD, an idle tenant's included, rests
  on the early returns read near 5130 to 5151 and 5627 to 5640.
- HEAD's writers were found by a search for the two HEAD key helpers in
  `crates` and `services`; a writer that builds the key another way would
  not be found. The key-index rebuild was read at `publish_batch` only.
- Read-after-write on an overwrite of HEAD: the contract's capability row
  says "Create + read-after-write consistency"; the probe behind it was not
  read for the overwrite case.
- That a record's planner read its predecessor before publishing.
- The waits are sums of defaults, not measurements.

Refs: #4747, #4749, #1920, #1375

---

Inline pointers for the earlier sections (apply with the text above; not
part of it):

- `### (a) Completion rule`, after rule 1 of the numbered list: "Rule 1 has
  a second condition: the HEAD read must be newer than the request's
  rewrites (see the fold race amendment below)."
- `### (a) Completion rule`, in the sentence "An absent HEAD passes: with no
  HEAD no snapshot names a catalog object", on the same line as the phrase:
  "(no longer for a request that has a rewrite: see the fold race amendment
  below)".
- `### (e) Stale objects after an erasure`, after the table: "`T_f` no later
  than `T_done` holds under the condition the fold race amendment below
  adds to decision (a)."
- `## Consequences`, a new bullet: "`.done` also waits for one HEAD
  published after the rewrite was first seen, and a tick that first lists
  a live record may read HEAD twice; the waits and the no-fold case are in
  the fold race amendment below."
- `## Residuals`, after item 12: "Items 13 to 18 are in the fold race
  amendment below."
- `## Test plan`, after the table: "Eleven more rows for decision (a) are
  in the fold race amendment below."
- `## Task decomposition`, after the second table: "Task W1b and the change
  to task W2 are in the fold race amendment below."
- `docs/adrs/README.md`, the 4747 row's status: "Accepted (2026-12-01);
  amended (2026-12-01): `.done` is written only from a HEAD version newer
  than the one the pass read after first listing the request's rewrite
  records, and an absent HEAD no longer completes a request that has a
  rewrite".
