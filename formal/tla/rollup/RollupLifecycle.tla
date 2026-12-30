--------------------------- MODULE RollupLifecycle ---------------------------
(*****************************************************************************)
(* The lifecycle of an exact metrics rollup day (ADR-0118, issues #5728 and  *)
(* #5779).                                                                   *)
(*                                                                           *)
(* One tenant, one signal, one catalog HEAD that names at most one rollup    *)
(* day through one manifest. The fold process builds and drops the day, the  *)
(* catalog sweep deletes its objects, the erasure completion check reads its *)
(* manifest, and one reader with a cached HEAD chooses a source per hour.    *)
(*                                                                           *)
(* The sweep is the shipped one: it takes an object's age from its PUT, it   *)
(* does not spare an object a builder has adopted, and its re-verify and its *)
(* delete are two steps. So HEAD can name an object the store does not hold. *)
(* The reader then reads raw, and the fold unnames the object.               *)
(*                                                                           *)
(* The store is RavelObjectStore.tla: HEAD, every entry's commit record, the *)
(* .rday part, the .rroot manifest, the .dreq, the .done and the retention   *)
(* tombstone are keys of it, and HEAD is written only by PutCasVersion.      *)
(*                                                                           *)
(* A coverage digest is modelled as the entry set it hashes, so two digests  *)
(* are equal exactly when the sets are (blake3 collisions are assumed away). *)
(* A .rday and a .rroot key carry the coverage they were built from, which   *)
(* stands for the content hash in the real key: two builders of one coverage *)
(* write one key (ADR-0118 (d) rule 3).                                      *)
(*                                                                           *)
(* Invariants over a read, over the completion check or over the sweep use   *)
(* what that step observed (`stmt`, `check`, `sweep`), not the state at the  *)
(* time of evaluation.                                                       *)
(*                                                                           *)
(* README.md states the abstraction boundary and the bound on a cached HEAD. *)
(*****************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Workers,            \* fold workers
    EnvEvents,          \* which environment events may happen, a subset of
                        \* {"late", "unsealed", "erase", "tombstone"}
    ReaderOn,           \* TRUE enables the reader's actions
    MaxCrashes,         \* bound on fold worker crashes
    MaxBuilds,          \* bound on builds started, 0 for no bound. Without a
                        \* VIEW each HEAD write is a new version, so a search
                        \* without one needs the bound to end.
    Reduced,            \* TRUE takes three shortcuts that change no safety
                        \* verdict (README.md, "Reductions"): an ingest hour has
                        \* always ended, a worker whose CAS is already lost is
                        \* idle at once, and the sweep leaves a dead object
                        \* alone. FALSE for liveness.
    ProtectionHorizon,  \* the age gate of both sweeps, in ticks
    (* An assumption, TRUE in every checked configuration. unenrolled/ holds a
       configuration with it FALSE. *)
    CacheLifeBelowHorizon, \* no statement resolves from a cached HEAD as old as
                        \* the horizon. FALSE puts no limit on that age.
    (* Guard switches, FALSE in the correct model. *)
    ReaderSkipsDigestCheck,
    ReaderIgnoresToken,
    ReaderIgnoresPendingErasure,
    ReaderServesPastAbsentPart,
    CompletionSkipsManifest,
    FoldKeepsStaleDay,
    EdgeHourAlsoFromRollup,
    RawOnlyRowServed,
    SweepIgnoresManifest,
    BuilderRebuildsRetiredDay

ASSUME EnvEvents \subseteq {"late", "unsealed", "erase", "tombstone"}
ASSUME ProtectionHorizon \in Nat \ {0} /\ MaxCrashes \in Nat /\ MaxBuilds \in Nat

VARIABLES
    store, lastModified, versionCounter, uploads, listState,
    age,        \* [AgedKeys -> 0..MaxAge]: ticks since the object's PUT
    due,        \* an ingest hour above HEAD's watermark has ended
    builds,     \* builds started, counted only under a bound
    crashes,    \* fold worker crashes so far
    worker,     \* [Workers -> worker record]: a fold or build in progress
    sweep,      \* the catalog sweep: its step, the key it re-verified and the
                \* days the HEAD it read then names
    check,      \* the erasure completion check: its step, the HEAD it read
    cache,      \* the reader's cached HEAD, until a statement takes it, and its
                \* age, until that statement ends
    stmt        \* the reader's statement: its step and what it observed

(* --- Entries, buckets and hours ------------------------------------------ *)

EventHours == 1..2
Series     == {"keep", "erased"}
Entries    == {"a1", "a1r", "l1", "b2", "u3"}
Buckets    == {<<"A", 1>>, <<"B", 1>>, <<"B", 2>>, <<"A", 3>>}

\* The ingest-hour watermark of a HEAD. Hours 1 and 2 are sealed from the start.
\* Hour 3 is the last that can hold an entry of the day, so a watermark that
\* moves past it stays 3 here. Only "unsealed" puts a record in hour 3; without
\* it the watermark starts at 3, because the move would change nothing.
LastHour  == 3
FirstMark == IF "unsealed" \in EnvEvents THEN 2 ELSE LastHour

\* a1: a record holding both series. a1r: the erasure rewrite of a1. l1: a late
\* record in the sealed bucket (B, 1). b2: a record of event hour 2. u3: a
\* record of event hour 2 that arrives in ingest hour 3 while it is unsealed.
BucketOf(e) == CASE e = "a1"  -> <<"A", 1>>
                 [] e = "a1r" -> <<"A", 1>>
                 [] e = "l1"  -> <<"B", 1>>
                 [] e = "b2"  -> <<"B", 2>>
                 [] e = "u3"  -> <<"A", 3>>
HoursOf(e)  == IF e \in {"a1", "a1r", "l1"} THEN {1} ELSE {2}
SeriesOf(e) == IF e = "a1" THEN Series ELSE {"keep"}

RetiredBucket == <<"B", 2>>

\* The hourly coverage digests of an entry set (ADR-0118 (a)).
Digest(es) == [h \in EventHours |-> {e \in es : h \in HoursOf(e)}]

\* Every coverage a build can have under these constants: the builder reads only
\* HEAD's entries, and builds without b2 only when it ignores a retired bucket.
Covs == {<<x \cup l, y \cup u>> :
           x \in {{"a1"}} \cup (IF "erase" \in EnvEvents THEN {{"a1r"}} ELSE {}),
           l \in {{}} \cup (IF "late" \in EnvEvents THEN {{"l1"}} ELSE {}),
           y \in {{"b2"}} \cup (IF BuilderRebuildsRetiredDay THEN {{}} ELSE {}),
           u \in {{}} \cup (IF "unsealed" \in EnvEvents THEN {{"u3"}} ELSE {})}

(* --- Store keys and contents --------------------------------------------- *)

HeadKey     == <<"head">>
DreqKey     == <<"dreq">>
DoneKey     == <<"done">>
TombKey     == <<"tomb">>
EntryKey(e) == <<"entry", e>>
PartKey(c)  == <<"rday", c>>
RootKey(c)  == <<"rroot", c>>
RollupKeysOf(c) == {PartKey(c), RootKey(c)}
CovOf(k)    == k[2]     \* the coverage of a rollup key
RollupKeys  == {PartKey(c) : c \in Covs} \cup {RootKey(c) : c \in Covs}
AgedKeys    == RollupKeys \cup {DoneKey}
Keys == {HeadKey, DreqKey, DoneKey, TombKey}
            \cup {EntryKey(e) : e \in Entries} \cup RollupKeys

\* One record shape for every object. Only HEAD uses the fields after the kind:
\* its watermark, the entries its parts hold, the retired buckets it records, and
\* the rollup day its manifest lists (the empty set when HEAD names no manifest).
Rec(k, wm, es, rs, ds) ==
    [kind |-> k, wm |-> wm, ents |-> es, retired |-> rs, days |-> ds]
NoContent  == Rec("none", 0, {}, {}, {})
Plain      == Rec("object", 0, {}, {}, {})
Content == [kind: {"none", "object", "head"}, wm: 0..LastHour,
            ents: SUBSET Entries, retired: SUBSET Buckets, days: SUBSET Covs]
InitHead   == Rec("head", FirstMark, {"a1", "b2"}, {}, {})

S == INSTANCE RavelObjectStore WITH Clients <- {"reader"}

Has(k) == store[k].present
Head   == store[HeadKey].content

(* --- Derived views ------------------------------------------------------- *)

\* The entries a fold's listing yields for the hours up to a watermark: present,
\* not superseded by the rewrite, not in a tombstoned bucket.
SealedLive(wm) == {e \in Entries :
                     /\ BucketOf(e)[2] <= wm
                     /\ Has(EntryKey(e))
                     /\ ~(e = "a1" /\ Has(EntryKey("a1r")))
                     /\ ~(Has(TombKey) /\ BucketOf(e) = RetiredBucket)}

TombstonedBuckets == IF Has(TombKey) THEN {RetiredBucket} ELSE {}

\* The entries resolve adds from the store above a HEAD's watermark.
UnsealedLive(wm) == {e \in Entries : BucketOf(e)[2] > wm /\ Has(EntryKey(e))}

\* "Pending" is a listed .dreq, whether or not its .done exists: what
\* list_pending_erasure returns, and the reading ADR-0118 uses throughout.
ErasurePending == Has(DreqKey)

\* The request still has work to do: its rewrite and its completion.
ErasureIncomplete == Has(DreqKey) /\ ~Has(DoneKey)

MaxAge == ProtectionHorizon + 1

\* The age of the .done matters only until it lets the .dreq go.
Aging(k) == Has(k) /\ (k = DoneKey => Has(DreqKey))

IdleSweep  == [pc |-> "idle", keys |-> {}, seen |-> {}]
IdleWorker == [pc |-> "idle", cov |-> {}, ver |-> 0, next |-> NoContent]
IdleStmt   == [pc |-> "idle", days |-> {}, resolved |-> Digest({}),
               pending |-> FALSE, afterDone |-> FALSE, token |-> FALSE,
               row |-> "served", edge |-> {}, absent |-> FALSE,
               rollup |-> {}, raw |-> {}]
NoCache    == [head |-> NoContent, age |-> 0]

\* An answered statement is a finished step whose only use is to be judged by
\* the invariants. The other actions wait for EndStatement, which is enabled
\* there and changes `stmt` alone, so no order of the others is lost.
Quiet == stmt.pc # "answered"

\* A coverage no later HEAD can have. HEAD's entries change one way only: a1 and
\* b2 leave for good, a1r, l1 and u3 arrive for good.
Past(c) ==
    LET es == c[1] \cup c[2] IN
    \/ \E e \in {"a1", "b2"} \cap es : e \notin Head.ents
    \/ \E e \in {"l1", "u3"} \cap Head.ents : e \notin es

\* The objects of c are dead: nothing names them, holds them or can name them
\* again.
Dead(c) ==
    /\ Past(c)
    /\ c \notin Head.days \cup cache.head.days \cup stmt.days
    /\ \A w \in Workers : c \notin worker[w].cov \cup worker[w].next.days
    /\ sweep.keys \cap RollupKeysOf(c) = {}

vars == <<store, lastModified, versionCounter, uploads, listState,
          age, due, builds, crashes, worker, sweep, check, cache, stmt>>
storeUnchanged ==
    UNCHANGED <<store, lastModified, versionCounter, uploads, listState>>

(* --- Initial state ------------------------------------------------------- *)

InitPresent == {HeadKey, EntryKey("a1"), EntryKey("b2")}

Init ==
    /\ store = [k \in Keys |->
                 IF k \in InitPresent
                 THEN [present |-> TRUE,
                       content |-> IF k = HeadKey THEN InitHead ELSE Plain,
                       version |-> 1]
                 ELSE [present |-> FALSE, content |-> NoContent, version |-> 0]]
    /\ lastModified = [k \in Keys |-> 0]
    /\ versionCounter = 1
    /\ uploads = [u \in {"reader"} |->
                    [active |-> FALSE, key |-> HeadKey, content |-> NoContent]]
    /\ listState = [active |-> FALSE, snapshot |-> {},
                    delivered |-> [k \in Keys |-> 0]]
    /\ age = [k \in AgedKeys |-> 0]
    /\ due = Reduced
    /\ builds = 0
    /\ crashes = 0
    /\ worker = [w \in Workers |-> IdleWorker]
    /\ sweep = IdleSweep
    /\ check = [pc |-> "idle", head |-> NoContent]
    /\ cache = NoCache
    /\ stmt = IdleStmt

(* --- Environment --------------------------------------------------------- *)

PutPlain(k) ==
    /\ Quiet
    /\ ~Has(k)
    /\ S!PutCreateIfAbsent(k, Plain)
    /\ UNCHANGED <<age, due, builds, crashes, worker, sweep, check, cache, stmt>>

\* A late commit record lands in a sealed source bucket.
LateCommit == "late" \in EnvEvents /\ PutPlain(EntryKey("l1"))

\* A record of the day lands in ingest hour 3 before any fold has sealed it. A
\* day built before it was built under the settle override of (f) rule 3.
UnsealedCommit ==
    /\ "unsealed" \in EnvEvents
    /\ Head.wm < LastHour
    /\ \A w \in Workers : worker[w].next.wm < LastHour
    /\ PutPlain(EntryKey("u3"))

\* One request per behaviour: the .done outlives the .dreq and keeps a second
\* PUT of the same key out.
RequestErasure ==
    "erase" \in EnvEvents /\ ~Has(DoneKey) /\ PutPlain(DreqKey)

\* The erasure rewrite of a1. The lifecycle area models its two steps.
PublishRewrite == ErasureIncomplete /\ PutPlain(EntryKey("a1r"))

\* A retention tombstone on the bucket of b2.
Tombstone == "tombstone" \in EnvEvents /\ PutPlain(TombKey)

\* One tick ages every rollup object in the store, the .done and the cached
\* HEAD. Ages saturate one past the horizon, so time is unbounded and the graph
\* finite. A cached HEAD too old to resolve from is dropped.
Older(n) == IF n < MaxAge THEN n + 1 ELSE n
Tick ==
    /\ Quiet
    /\ LET agedKeys == [k \in AgedKeys |-> IF Aging(k) THEN Older(age[k]) ELSE 0]
           older == [cache EXCEPT !.age = Older(@)]
           agedCache ==
             IF stmt.pc = "resolved" THEN older
             ELSE IF cache.head = NoContent THEN cache
             ELSE IF CacheLifeBelowHorizon /\ older.age >= ProtectionHorizon
             THEN NoCache ELSE older
       IN  /\ agedKeys # age \/ agedCache # cache
           /\ age' = agedKeys
           /\ cache' = agedCache
    /\ storeUnchanged
    /\ UNCHANGED <<due, builds, crashes, worker, sweep, check, stmt>>

\* An ingest hour ends, so the next fold can advance the watermark.
HourEnds ==
    /\ Quiet
    /\ ~due
    /\ due' = TRUE
    /\ storeUnchanged
    /\ UNCHANGED <<age, builds, crashes, worker, sweep, check, cache, stmt>>

(* --- HEAD writes --------------------------------------------------------- *)

\* The one HEAD write: a CAS on the version the worker read. A worker that loses
\* it starts again from a new read. Under Reduced a win sends every worker that
\* holds the old version there at once.
CasHead(w) ==
    /\ Quiet
    /\ S!PutCasVersion(HeadKey, worker[w].ver, worker[w].next)
    /\ worker' = [v \in Workers |->
                    IF v = w \/ (Reduced /\ worker[v].ver # 0)
                    THEN IdleWorker ELSE worker[v]]
    /\ UNCHANGED <<age, builds, crashes, sweep, check, cache, stmt>>

(* --- Fold ---------------------------------------------------------------- *)

\* The next HEAD of a fold: the advanced watermark, the entries its listing
\* found, the retired buckets it records, and the day while every hour's digest
\* is unchanged ((d) rule 4) and the GET of the manifest finds it ((d) rule 6).
FoldedHead ==
    LET wm   == IF Head.wm < LastHour THEN Head.wm + 1 ELSE LastHour
        live == SealedLive(wm)
    IN  Rec("head", wm, live, Head.retired \cup TombstonedBuckets,
            {c \in Head.days : /\ Has(RootKey(c))
                               /\ FoldKeepsStaleDay \/ c = Digest(live)})

\* A fold whose watermark has not advanced returns here and is not a step. An
\* absent object does not start a fold: HEAD without a day and with nothing to
\* change needs none, and HEAD with a day is folded whether or not the objects
\* are there. A fold with no day left to carry has no part to list.
FoldRead(w) ==
    /\ Quiet
    /\ due
    /\ worker[w].pc = "idle"
    /\ Head.days # {} \/ FoldedHead # Head
    /\ worker' = [worker EXCEPT ![w] =
                    [pc |-> IF FoldedHead.days = {} THEN "folding" ELSE "listing",
                     cov |-> {}, ver |-> store[HeadKey].version,
                     next |-> FoldedHead]]
    /\ storeUnchanged
    /\ UNCHANGED <<age, due, builds, crashes, sweep, check, cache, stmt>>

\* (d) rule 6: the listing of the .rday keys, which begins after the manifest was
\* read. A day with a part it does not hold is left out of the next HEAD. When
\* the edition then equals HEAD in all that this model holds, its CAS would
\* change only the version, and the fold ends here.
FoldList(w) ==
    LET next == [worker[w].next EXCEPT !.days = {c \in @ : Has(PartKey(c))}]
        same == worker[w].ver = store[HeadKey].version /\ next = Head
    IN  /\ Quiet
        /\ worker[w].pc = "listing"
        /\ worker' = [worker EXCEPT ![w] =
                        IF same THEN IdleWorker
                        ELSE [@ EXCEPT !.pc = "folding", !.next = next]]
        /\ due' = IF same /\ ~Reduced THEN FALSE ELSE due
        /\ storeUnchanged
        /\ UNCHANGED <<age, builds, crashes, sweep, check, cache, stmt>>

\* A fold that wins its CAS has used the ended hour up.
FoldCas(w) ==
    /\ worker[w].pc = "folding"
    /\ due' = IF ~Reduced /\ S!CasResult(HeadKey, worker[w].ver) = "Ok"
              THEN FALSE ELSE due
    /\ CasHead(w)

(* --- Build --------------------------------------------------------------- *)

\* A PUT of a rollup object. AlreadyExists is success ((d) rule 3) and leaves
\* the object's age as it was. The check of an adopted object's bytes ((d) rule
\* 8) is not a step, because no object here is damaged.
PutRollup(k) ==
    /\ S!PutCreateIfAbsent(k, Plain)
    /\ age' = [age EXCEPT ![k] = IF Has(k) THEN @ ELSE 0]
    /\ UNCHANGED <<due, crashes, sweep, check, cache, stmt>>

\* The build reads HEAD, computes the coverage and PUTs the part. It refuses a
\* day with a pending erasure ((e) rule 2) or a retired bucket ((f) rule 1).
BuildPutPart(w) ==
    LET cov == Digest(Head.ents) IN
    /\ Quiet
    /\ worker[w].pc = "idle"
    /\ MaxBuilds = 0 \/ builds < MaxBuilds
    /\ Head.days = {}
    /\ ~ErasurePending
    /\ Head.retired = {} \/ BuilderRebuildsRetiredDay
    /\ PutRollup(PartKey(cov))
    /\ builds' = IF MaxBuilds = 0 THEN 0 ELSE builds + 1
    /\ worker' = [worker EXCEPT ![w] =
                    [pc |-> "part", cov |-> {cov}, ver |-> 0, next |-> NoContent]]

BuildPutManifest(w) ==
    /\ Quiet
    /\ worker[w].pc = "part"
    /\ \E c \in worker[w].cov : PutRollup(RootKey(c))
    /\ worker' = [worker EXCEPT ![w].pc = "manifest"]
    /\ UNCHANGED builds

\* The next edition reads HEAD again and names the day only when its digests
\* still equal those of that HEAD's entries ((d) rule 1). Otherwise the objects
\* stay unnamed. Nothing here looks for the objects.
BuildReadHead(w) ==
    /\ Quiet
    /\ worker[w].pc = "manifest"
    /\ worker' = [worker EXCEPT ![w] =
                    IF Head.days = {} /\ worker[w].cov = {Digest(Head.ents)}
                    THEN [pc |-> "naming", cov |-> worker[w].cov,
                          ver |-> store[HeadKey].version,
                          next |-> [Head EXCEPT !.days = worker[w].cov]]
                    ELSE IdleWorker]
    /\ storeUnchanged
    /\ UNCHANGED <<age, due, builds, crashes, sweep, check, cache, stmt>>

BuildCas(w) == worker[w].pc = "naming" /\ CasHead(w) /\ UNCHANGED due

\* A worker loses its local state between any two of its steps.
Crash(w) ==
    /\ Quiet
    /\ worker[w].pc # "idle"
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ worker' = [worker EXCEPT ![w] = IdleWorker]
    /\ storeUnchanged
    /\ UNCHANGED <<age, due, builds, sweep, check, cache, stmt>>

(* --- Erasure completion -------------------------------------------------- *)

\* The check reads HEAD and its manifest. It passes when HEAD names no entry
\* the rewrite superseded, the manifest is there, and every hour of a named day
\* carries the digest of that HEAD's own entries ((e) rule 4). A check that does
\* not pass changes nothing and is not a step.
CompletionRead ==
    /\ Quiet
    /\ check.pc = "idle"
    /\ ErasureIncomplete
    /\ Has(EntryKey("a1r"))
    /\ "a1" \notin Head.ents
    /\ CompletionSkipsManifest
         \/ \A c \in Head.days : Has(RootKey(c)) /\ c = Digest(Head.ents)
    /\ check' = [pc |-> "passed", head |-> Head]
    /\ storeUnchanged
    /\ UNCHANGED <<age, due, builds, crashes, worker, sweep, cache, stmt>>

CompletionWrite ==
    /\ Quiet
    /\ check.pc = "passed"
    /\ S!PutCreateIfAbsent(DoneKey, Plain)
    /\ check' = [check EXCEPT !.pc = "done"]
    /\ UNCHANGED <<age, due, builds, crashes, worker, sweep, cache, stmt>>

\* The erasure-request sweep removes a .dreq once its .done exists and the
\* horizon has passed since. The .done stays for good.
SweepRequest ==
    /\ Quiet
    /\ Has(DreqKey)
    /\ Has(DoneKey)
    /\ age[DoneKey] >= ProtectionHorizon
    /\ S!Delete(DreqKey)
    /\ age' = [age EXCEPT ![DoneKey] = 0]
    /\ UNCHANGED <<due, builds, crashes, worker, sweep, check, cache, stmt>>

(* --- Catalog sweep ------------------------------------------------------- *)

\* HEAD's reference set holds the manifest and, by decoding it, the parts. A
\* named manifest that cannot be read stops the pass ((d) rule 5).
Unnamed(k) ==
    \A c \in Head.days : Has(RootKey(c)) /\ k \notin RollupKeysOf(c)

\* The sweep has listed an object older than the horizon and reads HEAD and its
\* manifest again before the delete. The age counts from the PUT. The first
\* listing is not a step: only this sweep deletes the object, so it can only be
\* older at the re-verify than it was when listed.
SweepVerify(k) ==
    /\ Quiet
    /\ sweep.pc = "idle"
    /\ Has(k)
    /\ age[k] > ProtectionHorizon
    /\ Unnamed(k) \/ SweepIgnoresManifest
    /\ Reduced => ~Dead(CovOf(k))
    /\ sweep' = [pc |-> "verified", keys |-> {k}, seen |-> Head.days]
    /\ storeUnchanged
    /\ UNCHANGED <<age, due, builds, crashes, worker, check, cache, stmt>>

\* The delete is a second request. It rests on the re-verify and reads nothing.
SweepDelete(k) ==
    /\ Quiet
    /\ sweep.pc = "verified"
    /\ k \in sweep.keys
    /\ sweep' = IdleSweep
    /\ S!Delete(k)
    /\ age' = [age EXCEPT ![k] = 0]
    /\ UNCHANGED <<due, builds, crashes, worker, check, cache, stmt>>

(* --- Reader -------------------------------------------------------------- *)

\* A statement starts from a HEAD younger than the horizon, and ends while that
\* HEAD is still inside it.
MayResolve == CacheLifeBelowHorizon => cache.age < ProtectionHorizon
MayRead    == CacheLifeBelowHorizon => cache.age <= ProtectionHorizon

\* The cached HEAD is replaced between statements, never under one. A HEAD that
\* names no manifest is not cached: a statement over it reads raw.
RefreshCache ==
    /\ ReaderOn
    /\ stmt.pc = "idle"
    /\ Head.days # {}
    /\ cache' = [head |-> Head, age |-> 0]
    /\ cache' # cache
    /\ storeUnchanged
    /\ UNCHANGED <<age, due, builds, crashes, worker, sweep, check, stmt>>

\* Resolve: the cached HEAD's entries at or below its watermark, the store's
\* listing above it, and the pending erasures. The statement takes the cached
\* HEAD with it: a reader writes nothing, so a second statement over one cached
\* HEAD does what it does in a behaviour without the first.
Resolve ==
    /\ stmt.pc = "idle"
    /\ cache.head # NoContent
    /\ MayResolve
    /\ cache' = [cache EXCEPT !.head = NoContent]
    /\ stmt' = [IdleStmt EXCEPT !.pc = "resolved",
                                !.days = cache.head.days,
                                !.resolved = Digest(cache.head.ents
                                                \cup UnsealedLive(cache.head.wm)),
                                !.pending = ErasurePending,
                                !.afterDone = Has(DoneKey)]
    /\ storeUnchanged
    /\ UNCHANGED <<age, due, builds, crashes, worker, sweep, check>>

\* Whether the statement may ask for a rollup object at all ((b) steps 2 to 4).
AsksRollup(token, row) ==
    /\ ~token \/ ReaderIgnoresToken
    /\ ~stmt.pending \/ ReaderIgnoresPendingErasure
    /\ row = "served" \/ RawOnlyRowServed

\* The hours of day c the reader wants from its part ((b) steps 5 and 6). An edge
\* hour is one the window covers in part.
WantedHours(c, edge) ==
    {h \in EventHours : /\ h \notin edge \/ EdgeHourAlsoFromRollup
                        /\ c[h] = stmt.resolved[h] \/ ReaderSkipsDigestCheck}

\* GET the manifest, then the part when an hour wants it, and choose a source per
\* hour, for every series. A GET that returns not-found sends the whole statement
\* raw ((c), the absent-object amendment). Under ReaderServesPastAbsentPart the
\* part stands for one of several of its day: the reader keeps the hours it has
\* from the others, which the model does not hold.
\* The token, the row and the window belong to the statement from its start.
\* No step before this one reads them, so they are drawn here, at most one of
\* them out of the ordinary: each alone is enough to read raw.
Draws == {<<FALSE, "served", {}>>, <<TRUE, "served", {}>>,
          <<FALSE, "raw_only", {}>>, <<FALSE, "served", {1}>>}

ReadManifestAndChoose(token, row, edge) ==
    /\ stmt.pc = "resolved"
    /\ MayRead
    /\ LET asked    == IF AsksRollup(token, row) THEN stmt.days ELSE {}
           rootGone == \E c \in asked : ~Has(RootKey(c))
           wanted   == IF rootGone THEN {}
                       ELSE UNION {WantedHours(c, edge) : c \in asked}
           partGone == wanted # {} /\ \E c \in asked : ~Has(PartKey(c))
           rollupHours == IF partGone /\ ~ReaderServesPastAbsentPart
                          THEN {} ELSE wanted
           rawHours == {h \in EventHours : h \in edge \/ h \notin rollupHours}
       IN  stmt' = [stmt EXCEPT !.pc = "answered", !.token = token,
                                !.row = row, !.edge = edge,
                                !.absent = rootGone \/ partGone,
                                !.rollup = rollupHours \X Series,
                                !.raw = rawHours \X Series]
    /\ storeUnchanged
    /\ UNCHANGED <<age, due, builds, crashes, worker, sweep, check, cache>>

\* A statement ends after its answer, or at its deadline, which is inside the
\* protection horizon.
EndStatement ==
    /\ stmt.pc = "answered"
         \/ (stmt.pc = "resolved" /\ ~MayRead)
    /\ stmt' = IdleStmt
    /\ cache' = NoCache
    /\ storeUnchanged
    /\ UNCHANGED <<age, due, builds, crashes, worker, sweep, check>>

(* --- Specification ------------------------------------------------------- *)

Next ==
    \/ LateCommit
    \/ UnsealedCommit
    \/ RequestErasure
    \/ PublishRewrite
    \/ Tombstone
    \/ Tick
    \/ HourEnds
    \/ \E w \in Workers :
         \/ FoldRead(w)
         \/ FoldList(w)
         \/ FoldCas(w)
         \/ BuildPutPart(w)
         \/ BuildPutManifest(w)
         \/ BuildReadHead(w)
         \/ BuildCas(w)
         \/ Crash(w)
    \/ CompletionRead
    \/ CompletionWrite
    \/ SweepRequest
    \/ \E k \in RollupKeys : SweepVerify(k)
    \/ \E k \in RollupKeys : SweepDelete(k)
    \/ RefreshCache
    \/ Resolve
    \/ \E d \in Draws : ReadManifestAndChoose(d[1], d[2], d[3])
    \/ EndStatement

Spec == Init /\ [][Next]_vars

\* Weak fairness of the fold process (a build is part of it: (d) rule 1), of the
\* sweep, of the end of an ingest hour, without which no fold runs, and of time,
\* without which no object passes the age gate.
FairnessButHourEnds ==
    /\ \A w \in Workers :
         /\ WF_vars(FoldRead(w))
         /\ WF_vars(FoldList(w))
         /\ WF_vars(FoldCas(w))
         /\ WF_vars(BuildPutManifest(w))
         /\ WF_vars(BuildReadHead(w))
         /\ WF_vars(BuildCas(w))
    /\ WF_vars(\E k \in RollupKeys : SweepVerify(k))
    /\ WF_vars(\E k \in RollupKeys : SweepDelete(k))
    /\ WF_vars(Tick)

FairSpec == Spec /\ FairnessButHourEnds /\ WF_vars(HourEnds)

\* Every fairness but that of the watermark's advance.
StillWatermarkSpec == Spec /\ FairnessButHourEnds

(* --- Invariants ---------------------------------------------------------- *)

TypeOK ==
    /\ S!StoreTypeOK
    /\ Has(HeadKey)
    /\ Head.kind = "head"
    /\ Cardinality(Head.days) <= 1
    /\ age \in [AgedKeys -> 0..MaxAge]
    /\ due \in BOOLEAN
    /\ builds \in 0..MaxBuilds
    /\ crashes \in 0..MaxCrashes
    /\ \A w \in Workers :
         /\ worker[w].pc \in {"idle", "listing", "folding", "part", "manifest",
                              "naming"}
         /\ worker[w].cov \subseteq Covs
         /\ worker[w].next \in Content
    /\ sweep.pc \in {"idle", "verified"}
    /\ sweep.keys \subseteq RollupKeys
    /\ sweep.seen \subseteq Covs
    /\ (sweep.pc = "idle") = (sweep.keys = {})
    /\ check.pc \in {"idle", "passed", "done"}
    /\ check.head \in Content
    /\ cache.head \in Content
    /\ cache.age \in 0..MaxAge
    /\ stmt.pc \in {"idle", "resolved", "answered"}
    /\ stmt.absent \in BOOLEAN
    /\ stmt.rollup \subseteq (EventHours \X Series)
    /\ stmt.raw \subseteq (EventHours \X Series)

Answered == stmt.pc = "answered"

\* The hours the answered statement took from a rollup, for any series.
RollupHours == {h \in EventHours : \E s \in Series : <<h, s>> \in stmt.rollup}

\* (b) step 6, (f) rule 4.
RollupHourMatchesResolvedEntries ==
    Answered => \A h \in RollupHours : \E c \in stmt.days : c[h] = stmt.resolved[h]

\* (b) step 2.
TokenStatementReadsRaw == (Answered /\ stmt.token) => stmt.rollup = {}

\* (b) step 3, (e) rule 1. Pending is what the statement's resolve saw.
PendingErasureReadsRaw == (Answered /\ stmt.pending) => stmt.rollup = {}

\* (e) rule 4. The HEAD is the one the check read before it wrote .done.
CheckedHeadIsClean == \A c \in check.head.days : c = Digest(check.head.ents)
DoneImpliesNoStaleDayNamed == Has(DoneKey) => CheckedHeadIsClean

\* (d) rule 4, (e) rule 3.
ChangedHourDropsDay ==
    \A c \in Head.days : \A h \in EventHours : c[h] = Digest(Head.ents)[h]

\* (b): each hour is answered by exactly one source, for every series.
OneSourcePerHour ==
    Answered => \A h \in EventHours : \A s \in Series :
                    (<<h, s>> \in stmt.rollup) # (<<h, s>> \in stmt.raw)

\* (b), the matrix.
RawOnlyRowReadsRaw == (Answered /\ stmt.row = "raw_only") => stmt.rollup = {}

\* (d) rule 5. A key in `sweep` is one whose delete no later step can stop, and
\* `seen` is what the HEAD read before that delete, and its manifest, name.
SweepDeletesOnlyUnnamed ==
    \A k \in sweep.keys : \A c \in sweep.seen : k \notin RollupKeysOf(c)

\* (c), the absent-object amendment. Absent is a not-found the statement got.
AbsentObjectReadsRaw == (Answered /\ stmt.absent) => stmt.rollup = {}

\* (f) rule 1. HEAD's retired set only grows, so a HEAD that records a retired
\* source bucket and names no day holds the rule for every later manifest.
RetiredDayNeverRenamed == Head.retired # {} => Head.days = {}

\* For every statement resolved after .done, whatever HEAD its reader has cached.
\* README.md, "Invariants", says which guards decide it.
NoErasedValueServedAfterDone ==
    (Answered /\ stmt.afterDone) =>
        \A c \in stmt.days : \A h \in RollupHours : \A e \in c[h] :
            "erased" \notin SeriesOf(e)

(* --- Liveness ------------------------------------------------------------ *)

StaleNamed(c)   == c \in Head.days /\ c # Digest(SealedLive(Head.wm))
GoneForGood(c)  == c \notin Head.days /\ \A k \in RollupKeysOf(c) : ~Has(k)

StaleDayEventuallyDroppedAndSwept ==
    \A c \in Covs : StaleNamed(c) ~> GoneForGood(c)

Named(k) == \E c \in Head.days : k \in RollupKeysOf(c)

\* (d) rule 6. A second builder of the same coverage can PUT the object again
\* while HEAD names it. HEAD then names an object the store holds, and no fold
\* has a reason to unname it.
AbsentObjectEventuallyUnnamed ==
    \A k \in RollupKeys : (Named(k) /\ ~Has(k)) ~> (~Named(k) \/ Has(k))

\* The same property in the words of the absent-object amendment, which that
\* second PUT makes false: unenrolled/absent-object-restored.cfg.
AbsentObjectUnnamedAsWorded ==
    \A k \in RollupKeys : (Named(k) /\ ~Has(k)) ~> ~Named(k)

(* --- View ---------------------------------------------------------------- *)

\* Versions matter only through a worker's CAS, which asks whether the version
\* it read is still HEAD's. The view keeps that answer and drops the numbers.
\* For safety configurations only, with three more things dropped (README.md,
\* "Reductions"): under Reduced, the dead objects, which no step then reads; of
\* the HEAD the completion check read, all but the verdict of the invariant, its
\* only reader; and everything but the statement once it is answered, or once no
\* answer of it can hold a rollup hour.
BoundToRaw ==
    /\ stmt.pc = "resolved"
    /\ \/ ~AsksRollup(FALSE, "served")
       \/ \A c \in stmt.days : WantedHours(c, {}) = {}

View ==
    LET dead == {k \in RollupKeys : Has(k) /\ Reduced /\ Dead(CovOf(k))}
    IN  IF Answered \/ BoundToRaw THEN <<stmt>>
        ELSE << {k \in Keys \ dead : Has(k)}, Head,
                [w \in Workers |-> <<worker[w].pc, worker[w].cov, worker[w].next,
                                     worker[w].ver = store[HeadKey].version>>],
                [k \in AgedKeys |-> IF k \in dead THEN 0 ELSE age[k]],
                due, builds, crashes, sweep, check.pc, CheckedHeadIsClean,
                cache, stmt >>

=============================================================================
