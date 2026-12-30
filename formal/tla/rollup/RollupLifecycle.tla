--------------------------- MODULE RollupLifecycle ---------------------------
(*****************************************************************************)
(* The lifecycle of an exact metrics rollup day (ADR-0118, issue #5728).     *)
(*                                                                           *)
(* One tenant, one signal, one catalog HEAD that names at most one rollup    *)
(* day through one manifest. The fold process builds and drops the day, the  *)
(* catalog sweep deletes its objects, the erasure completion check reads its *)
(* manifest, and one reader with a cached HEAD chooses a source per hour.    *)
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
(* Invariants over a read or over the completion check use what that step    *)
(* observed (`stmt`, `check`), not the state at the time of evaluation.      *)
(*                                                                           *)
(* README.md states the abstraction boundary, the three assumptions about    *)
(* the sweep that ADR-0118 does not state, and the bound on a cached HEAD.   *)
(*****************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Workers,            \* fold workers
    EnvEvents,          \* which environment events may happen, a subset of
                        \* {"late", "unsealed", "erase", "tombstone"}
    ReaderOn,           \* TRUE enables the reader's actions
    MaxCrashes,         \* bound on fold worker crashes
    ProtectionHorizon,  \* the age gate of both sweeps, in ticks
    (* Assumptions, TRUE in every checked configuration. ADR-0118 states none
       of them; unenrolled/ holds one configuration with each FALSE. *)
    AgeFromUnnaming,    \* the age gate counts from the HEAD write that stopped
                        \* naming the object. FALSE counts from the object's PUT,
                        \* which is what last_modified gives the shipped sweep.
    SweepSparesInFlight, \* the sweep keeps an object that a live worker has PUT,
                        \* or adopted through AlreadyExists, and not yet named
    SweepVerifyDeleteAtomic, \* the sweep's re-verify and its delete are one
                        \* step. FALSE makes them two, as in the shipped sweep.
    CacheLifeBelowHorizon, \* no statement resolves from a cached HEAD as old as
                        \* the horizon. FALSE puts no limit on that age.
    (* Guard switches, FALSE in the correct model. *)
    ReaderSkipsDigestCheck,
    ReaderIgnoresToken,
    ReaderIgnoresPendingErasure,
    CompletionSkipsManifest,
    FoldKeepsStaleDay,
    EdgeHourAlsoFromRollup,
    RawOnlyRowServed,
    SweepIgnoresManifest,
    BuilderRebuildsRetiredDay

ASSUME EnvEvents \subseteq {"late", "unsealed", "erase", "tombstone"}
ASSUME ProtectionHorizon \in Nat \ {0} /\ MaxCrashes \in Nat

VARIABLES
    store, lastModified, versionCounter, uploads, listState,
    age,        \* [AgedKeys -> 0..MaxAge]: ticks since the sweep's age basis
    crashes,    \* fold worker crashes so far
    worker,     \* [Workers -> worker record]: a fold or build in progress
    sweep,      \* the catalog sweep: its step and the key it listed
    check,      \* the erasure completion check: its step, the HEAD it read
    cache,      \* the reader's cached HEAD and its age
    stmt        \* the reader's statement: its step and what it observed

(* --- Entries, buckets and hours ------------------------------------------ *)

EventHours == 1..2
Series     == {"keep", "erased"}
Entries    == {"a1", "a1r", "l1", "b2", "u3"}
Buckets    == {<<"A", 1>>, <<"B", 1>>, <<"B", 2>>, <<"A", 3>>}

\* The ingest-hour watermark of every HEAD the model writes. Hour 3 is the
\* unsealed hour: resolve lists it from the store.
Watermark == 2

\* a1: a record holding both series. a1r: the erasure rewrite of a1. l1: a late
\* record in the sealed bucket (B, 1). b2: a record of event hour 2. u3: a
\* record of event hour 2 that arrives in the unsealed ingest hour 3.
BucketOf(e) == CASE e = "a1"  -> <<"A", 1>>
                 [] e = "a1r" -> <<"A", 1>>
                 [] e = "l1"  -> <<"B", 1>>
                 [] e = "b2"  -> <<"B", 2>>
                 [] e = "u3"  -> <<"A", 3>>
HoursOf(e)  == IF e \in {"a1", "a1r", "l1"} THEN {1} ELSE {2}
SeriesOf(e) == IF e = "a1" THEN Series ELSE {"keep"}

SealedEntries == {e \in Entries : BucketOf(e)[2] <= Watermark}
RetiredBucket == <<"B", 2>>

\* The hourly coverage digests of an entry set (ADR-0118 (a)).
Digest(es) == [h \in EventHours |-> {e \in es : h \in HoursOf(e)}]

\* Every coverage a build can have: the builder reads only HEAD's entries.
Covs == {<<x, y>> : x \in {{"a1"}, {"a1r"}, {"a1", "l1"}, {"a1r", "l1"}},
                    y \in {{"b2"}, {}}}

(* --- Store keys and contents --------------------------------------------- *)

HeadKey     == <<"head">>
DreqKey     == <<"dreq">>
DoneKey     == <<"done">>
TombKey     == <<"tomb">>
EntryKey(e) == <<"entry", e>>
PartKey(c)  == <<"rday", c>>
RootKey(c)  == <<"rroot", c>>
RollupKeysOf(c) == {PartKey(c), RootKey(c)}
RollupKeys  == {PartKey(c) : c \in Covs} \cup {RootKey(c) : c \in Covs}
AgedKeys    == RollupKeys \cup {DoneKey}
Keys == {HeadKey, DreqKey, DoneKey, TombKey}
            \cup {EntryKey(e) : e \in Entries} \cup RollupKeys

\* One record shape for every object. Only HEAD uses the last three fields:
\* the entries its parts hold, the retired buckets it records, and the rollup
\* day its manifest lists (the empty set when HEAD names no manifest).
Rec(k, es, rs, ds) == [kind |-> k, ents |-> es, retired |-> rs, days |-> ds]
NoContent  == Rec("none", {}, {}, {})
Plain      == Rec("object", {}, {}, {})
Content == [kind: {"none", "object", "head"}, ents: SUBSET Entries,
            retired: SUBSET Buckets, days: SUBSET Covs]
InitHead   == Rec("head", {"a1", "b2"}, {}, {})

S == INSTANCE RavelObjectStore WITH Clients <- {"reader"}

Has(k) == store[k].present
Head   == store[HeadKey].content

(* --- Derived views ------------------------------------------------------- *)

\* The entries a fold's listing yields for the sealed hours: present, not
\* superseded by the rewrite, not in a tombstoned bucket.
SealedLive == {e \in SealedEntries :
                 /\ Has(EntryKey(e))
                 /\ ~(e = "a1" /\ Has(EntryKey("a1r")))
                 /\ ~(Has(TombKey) /\ BucketOf(e) = RetiredBucket)}

TombstonedBuckets == IF Has(TombKey) THEN {RetiredBucket} ELSE {}

\* The entries resolve adds from the store above the watermark.
UnsealedLive == {e \in Entries \ SealedEntries : Has(EntryKey(e))}

\* "Pending" is a listed .dreq, whether or not its .done exists: what
\* list_pending_erasure returns, and the reading ADR-0118 uses throughout.
ErasurePending == Has(DreqKey)

\* The request still has work to do: its rewrite and its completion.
ErasureIncomplete == Has(DreqKey) /\ ~Has(DoneKey)

MaxAge == ProtectionHorizon + 1

\* The age of the .done matters only until it lets the .dreq go.
Aging(k) == Has(k) /\ (k = DoneKey => Has(DreqKey))

IdleSweep  == [pc |-> "idle", keys |-> {}]
IdleWorker == [pc |-> "idle", cov |-> {}, ver |-> 0, next |-> NoContent]
IdleStmt   == [pc |-> "idle", days |-> {}, resolved |-> Digest({}),
               pending |-> FALSE, afterDone |-> FALSE, token |-> FALSE,
               row |-> "served", edge |-> {}, rollup |-> {}, raw |-> {}]

\* An answered statement is a finished step whose only use is to be judged by
\* the invariants. The other actions wait for EndStatement, which is enabled
\* there and changes `stmt` alone, so no order of the others is lost.
Quiet == stmt.pc # "answered"

vars == <<store, lastModified, versionCounter, uploads, listState,
          age, crashes, worker, sweep, check, cache, stmt>>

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
    /\ crashes = 0
    /\ worker = [w \in Workers |-> IdleWorker]
    /\ sweep = IdleSweep
    /\ check = [pc |-> "idle", head |-> NoContent]
    /\ cache = [head |-> InitHead, age |-> 0]
    /\ stmt = IdleStmt

(* --- Environment --------------------------------------------------------- *)

PutPlain(k) ==
    /\ Quiet
    /\ ~Has(k)
    /\ S!PutCreateIfAbsent(k, Plain)
    /\ UNCHANGED <<age, crashes, worker, sweep, check, cache, stmt>>

\* A late commit record lands in a sealed source bucket.
LateCommit == "late" \in EnvEvents /\ PutPlain(EntryKey("l1"))

\* A record of the day lands in the unsealed ingest hour, above the watermark.
\* A day built before it was built under the settle override of (f) rule 3.
UnsealedCommit == "unsealed" \in EnvEvents /\ PutPlain(EntryKey("u3"))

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
\* finite.
Older(n) == IF n < MaxAge THEN n + 1 ELSE n
Tick ==
    /\ Quiet
    /\ LET agedKeys == [k \in AgedKeys |-> IF Aging(k) THEN Older(age[k]) ELSE 0]
           agedCache == IF ReaderOn THEN [cache EXCEPT !.age = Older(@)] ELSE cache
       IN  /\ agedKeys # age \/ agedCache # cache
           /\ age' = agedKeys
           /\ cache' = agedCache
    /\ UNCHANGED <<store, lastModified, versionCounter, uploads, listState,
                   crashes, worker, sweep, check, stmt>>

(* --- HEAD writes --------------------------------------------------------- *)

\* The one HEAD write: a CAS on the version the worker read. A success that
\* stops naming a day restarts the age of that day's objects under
\* AgeFromUnnaming.
CasHead(w) ==
    /\ Quiet
    /\ S!PutCasVersion(HeadKey, worker[w].ver, worker[w].next)
    /\ LET won     == S!CasResult(HeadKey, worker[w].ver) = "Ok"
           dropped == IF won THEN Head.days \ worker[w].next.days ELSE {}
       IN  age' = [k \in AgedKeys |->
                     IF AgeFromUnnaming /\ \E c \in dropped : k \in RollupKeysOf(c)
                     THEN 0 ELSE age[k]]
    /\ worker' = [worker EXCEPT ![w] = IdleWorker]
    /\ UNCHANGED <<crashes, sweep, check, cache, stmt>>

(* --- Fold ---------------------------------------------------------------- *)

\* The next HEAD of a fold: the entries its listing found, the retired buckets
\* it records, and the day only while every hour's digest is unchanged
\* ((d) rule 4).
FoldedHead ==
    Rec("head", SealedLive, Head.retired \cup TombstonedBuckets,
        {c \in Head.days : FoldKeepsStaleDay \/ c = Digest(SealedLive)})

FoldRead(w) ==
    /\ Quiet
    /\ worker[w].pc = "idle"
    /\ FoldedHead # Head
    /\ worker' = [worker EXCEPT ![w] =
                    [pc |-> "folding", cov |-> {}, ver |-> store[HeadKey].version,
                     next |-> FoldedHead]]
    /\ UNCHANGED <<store, lastModified, versionCounter, uploads, listState,
                   age, crashes, sweep, check, cache, stmt>>

FoldCas(w) == worker[w].pc = "folding" /\ CasHead(w)

(* --- Build --------------------------------------------------------------- *)

\* A PUT of a rollup object. AlreadyExists is success ((d) rule 3) and leaves
\* the object's age as it was.
PutRollup(k) ==
    /\ S!PutCreateIfAbsent(k, Plain)
    /\ age' = [age EXCEPT ![k] = IF Has(k) THEN @ ELSE 0]
    /\ UNCHANGED <<crashes, sweep, check, cache, stmt>>

\* The build reads HEAD, computes the coverage and PUTs the part. It refuses a
\* day with a pending erasure ((e) rule 2) or a retired bucket ((f) rule 1).
BuildPutPart(w) ==
    LET cov == Digest(Head.ents) IN
    /\ Quiet
    /\ worker[w].pc = "idle"
    /\ Head.days = {}
    /\ ~ErasurePending
    /\ Head.retired = {} \/ BuilderRebuildsRetiredDay
    /\ PutRollup(PartKey(cov))
    /\ worker' = [worker EXCEPT ![w] =
                    [pc |-> "part", cov |-> {cov}, ver |-> 0, next |-> NoContent]]

BuildPutManifest(w) ==
    /\ Quiet
    /\ worker[w].pc = "part"
    /\ \E c \in worker[w].cov : PutRollup(RootKey(c))
    /\ worker' = [worker EXCEPT ![w].pc = "manifest"]

\* The next edition reads HEAD again and names the day only when its digests
\* still equal those of that HEAD's entries ((d) rule 1). Otherwise the objects
\* stay unnamed.
BuildReadHead(w) ==
    /\ Quiet
    /\ worker[w].pc = "manifest"
    /\ worker' = [worker EXCEPT ![w] =
                    IF Head.days = {} /\ worker[w].cov = {Digest(Head.ents)}
                    THEN [pc |-> "naming", cov |-> worker[w].cov,
                          ver |-> store[HeadKey].version,
                          next |-> [Head EXCEPT !.days = worker[w].cov]]
                    ELSE IdleWorker]
    /\ UNCHANGED <<store, lastModified, versionCounter, uploads, listState,
                   age, crashes, sweep, check, cache, stmt>>

BuildCas(w) == worker[w].pc = "naming" /\ CasHead(w)

\* A worker loses its local state between any two of its steps.
Crash(w) ==
    /\ Quiet
    /\ worker[w].pc # "idle"
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ worker' = [worker EXCEPT ![w] = IdleWorker]
    /\ UNCHANGED <<store, lastModified, versionCounter, uploads, listState,
                   age, sweep, check, cache, stmt>>

(* --- Erasure completion -------------------------------------------------- *)

\* The check reads HEAD and its manifest. It passes when HEAD names no entry
\* the rewrite superseded and every hour of a named day carries the digest of
\* that HEAD's own entries ((e) rule 4). A check that does not pass changes
\* nothing and is not a step.
CompletionRead ==
    /\ Quiet
    /\ check.pc = "idle"
    /\ ErasureIncomplete
    /\ Has(EntryKey("a1r"))
    /\ "a1" \notin Head.ents
    /\ \A c \in Head.days : CompletionSkipsManifest \/ c = Digest(Head.ents)
    /\ check' = [pc |-> "passed", head |-> Head]
    /\ UNCHANGED <<store, lastModified, versionCounter, uploads, listState,
                   age, crashes, worker, sweep, cache, stmt>>

CompletionWrite ==
    /\ Quiet
    /\ check.pc = "passed"
    /\ S!PutCreateIfAbsent(DoneKey, Plain)
    /\ check' = [check EXCEPT !.pc = "done"]
    /\ UNCHANGED <<age, crashes, worker, sweep, cache, stmt>>

\* The erasure-request sweep removes a .dreq once its .done exists and the
\* horizon has passed since. The .done stays for good.
SweepRequest ==
    /\ Quiet
    /\ Has(DreqKey)
    /\ Has(DoneKey)
    /\ age[DoneKey] >= ProtectionHorizon
    /\ S!Delete(DreqKey)
    /\ age' = [age EXCEPT ![DoneKey] = 0]
    /\ UNCHANGED <<crashes, worker, sweep, check, cache, stmt>>

(* --- Catalog sweep ------------------------------------------------------- *)

InFlight(k) == \E w \in Workers : \E c \in worker[w].cov : k \in RollupKeysOf(c)

\* HEAD's reference set holds the manifest and, by decoding it, the parts. A
\* named manifest that cannot be read stops the pass ((d) rule 5).
Sweepable(k) ==
    /\ Has(k)
    /\ age[k] > ProtectionHorizon
    /\ \/ SweepIgnoresManifest
       \/ \A c \in Head.days : Has(RootKey(c)) /\ k \notin RollupKeysOf(c)
    /\ ~(SweepSparesInFlight /\ InFlight(k))

SweepList(k) ==
    /\ Quiet
    /\ sweep.pc = "idle"
    /\ Sweepable(k)
    /\ sweep' = [pc |-> "listed", keys |-> {k}]
    /\ UNCHANGED <<store, lastModified, versionCounter, uploads, listState,
                   age, crashes, worker, check, cache, stmt>>

\* The re-verify judges the listed key again and drops it when it no longer
\* qualifies. It is a step of its own only without SweepVerifyDeleteAtomic.
SweepVerify(k) ==
    /\ Quiet
    /\ ~SweepVerifyDeleteAtomic
    /\ sweep.pc = "listed"
    /\ k \in sweep.keys
    /\ sweep' = IF Sweepable(k) THEN [sweep EXCEPT !.pc = "verified"] ELSE IdleSweep
    /\ UNCHANGED <<store, lastModified, versionCounter, uploads, listState,
                   age, crashes, worker, check, cache, stmt>>

\* With SweepVerifyDeleteAtomic the delete judges the listed key itself. Without
\* it the delete rests on the earlier re-verify and reads nothing.
SweepDelete(k) ==
    /\ Quiet
    /\ sweep.pc = IF SweepVerifyDeleteAtomic THEN "listed" ELSE "verified"
    /\ k \in sweep.keys
    /\ sweep' = IdleSweep
    /\ IF sweep.pc = "verified" \/ Sweepable(k)
       THEN /\ S!Delete(k)
            /\ age' = [age EXCEPT ![k] = 0]
       ELSE UNCHANGED <<store, lastModified, versionCounter, uploads, listState, age>>
    /\ UNCHANGED <<crashes, worker, check, cache, stmt>>

(* --- Reader -------------------------------------------------------------- *)

\* A statement starts from a HEAD younger than the horizon, and ends while that
\* HEAD is still inside it.
MayResolve == CacheLifeBelowHorizon => cache.age < ProtectionHorizon
MayRead    == CacheLifeBelowHorizon => cache.age <= ProtectionHorizon

\* The cached HEAD is replaced between statements, never under one.
RefreshCache ==
    /\ ReaderOn
    /\ stmt.pc = "idle"
    /\ cache' = [head |-> Head, age |-> 0]
    /\ cache' # cache
    /\ UNCHANGED <<store, lastModified, versionCounter, uploads, listState,
                   age, crashes, worker, sweep, check, stmt>>

\* Resolve: the cached HEAD's entries at or below the watermark, the store's
\* listing above it, and the pending erasures.
Resolve ==
    /\ ReaderOn
    /\ stmt.pc = "idle"
    /\ MayResolve
    /\ stmt' = [IdleStmt EXCEPT !.pc = "resolved",
                                !.days = cache.head.days,
                                !.resolved = Digest(cache.head.ents \cup UnsealedLive),
                                !.pending = ErasurePending,
                                !.afterDone = Has(DoneKey)]
    /\ UNCHANGED <<store, lastModified, versionCounter, uploads, listState,
                   age, crashes, worker, sweep, check, cache>>

\* The reader's guards for hour h of a manifest's day c ((b) steps 2 to 6).
\* An edge hour is one the window covers in part.
TakesRollup(c, h, token, row, edge) ==
    /\ Has(RootKey(c)) /\ Has(PartKey(c))
    /\ ~token \/ ReaderIgnoresToken
    /\ ~stmt.pending \/ ReaderIgnoresPendingErasure
    /\ row = "served" \/ RawOnlyRowServed
    /\ h \notin edge \/ EdgeHourAlsoFromRollup
    /\ c[h] = stmt.resolved[h] \/ ReaderSkipsDigestCheck

\* GET the manifest and part and choose a source per hour, for every series.
\* The token, the row and the window belong to the statement from its start.
\* No step before this one reads them, so they are drawn here.
ReadManifestAndChoose(token, row, edge) ==
    /\ stmt.pc = "resolved"
    /\ MayRead
    /\ LET rollupHours == {h \in EventHours :
                             \E c \in stmt.days : TakesRollup(c, h, token, row, edge)}
           rawHours == {h \in EventHours : h \in edge \/ h \notin rollupHours}
       IN  stmt' = [stmt EXCEPT !.pc = "answered", !.token = token,
                                !.row = row, !.edge = edge,
                                !.rollup = rollupHours \X Series,
                                !.raw = rawHours \X Series]
    /\ UNCHANGED <<store, lastModified, versionCounter, uploads, listState,
                   age, crashes, worker, sweep, check, cache>>

\* A statement ends after its answer, or at its deadline, which is inside the
\* protection horizon.
EndStatement ==
    /\ stmt.pc = "answered"
         \/ (stmt.pc = "resolved" /\ ~MayRead)
    /\ stmt' = IdleStmt
    /\ UNCHANGED <<store, lastModified, versionCounter, uploads, listState,
                   age, crashes, worker, sweep, check, cache>>

(* --- Specification ------------------------------------------------------- *)

Next ==
    \/ LateCommit
    \/ UnsealedCommit
    \/ RequestErasure
    \/ PublishRewrite
    \/ Tombstone
    \/ Tick
    \/ \E w \in Workers :
         \/ FoldRead(w)
         \/ FoldCas(w)
         \/ BuildPutPart(w)
         \/ BuildPutManifest(w)
         \/ BuildReadHead(w)
         \/ BuildCas(w)
         \/ Crash(w)
    \/ CompletionRead
    \/ CompletionWrite
    \/ SweepRequest
    \/ \E k \in RollupKeys : SweepList(k)
    \/ \E k \in RollupKeys : SweepVerify(k)
    \/ \E k \in RollupKeys : SweepDelete(k)
    \/ RefreshCache
    \/ Resolve
    \/ \E token \in BOOLEAN, row \in {"served", "raw_only"}, edge \in {{}, {1}} :
         ReadManifestAndChoose(token, row, edge)
    \/ EndStatement

Spec == Init /\ [][Next]_vars

\* Weak fairness of the fold process (a build is part of it: (d) rule 1), of
\* the sweep, and of time, without which no object passes the age gate.
Fairness ==
    /\ \A w \in Workers :
         /\ WF_vars(FoldRead(w))
         /\ WF_vars(FoldCas(w))
         /\ WF_vars(BuildPutManifest(w))
         /\ WF_vars(BuildReadHead(w))
         /\ WF_vars(BuildCas(w))
    /\ WF_vars(\E k \in RollupKeys : SweepList(k))
    /\ WF_vars(\E k \in RollupKeys : SweepVerify(k))
    /\ WF_vars(\E k \in RollupKeys : SweepDelete(k))
    /\ WF_vars(Tick)

FairSpec == Spec /\ Fairness

(* --- Invariants ---------------------------------------------------------- *)

TypeOK ==
    /\ S!StoreTypeOK
    /\ Has(HeadKey)
    /\ Head.kind = "head"
    /\ Cardinality(Head.days) <= 1
    /\ age \in [AgedKeys -> 0..MaxAge]
    /\ crashes \in 0..MaxCrashes
    /\ \A w \in Workers :
         /\ worker[w].pc \in {"idle", "folding", "part", "manifest", "naming"}
         /\ worker[w].cov \subseteq Covs
         /\ worker[w].next \in Content
    /\ sweep.pc \in {"idle", "listed", "verified"}
    /\ sweep.keys \subseteq RollupKeys
    /\ (sweep.pc = "idle") = (sweep.keys = {})
    /\ check.pc \in {"idle", "passed", "done"}
    /\ check.head \in Content
    /\ cache.head \in Content
    /\ cache.age \in 0..MaxAge
    /\ stmt.pc \in {"idle", "resolved", "answered"}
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
DoneImpliesNoStaleDayNamed ==
    Has(DoneKey) => \A c \in check.head.days : c = Digest(check.head.ents)

\* (d) rule 4, (e) rule 3.
ChangedHourDropsDay ==
    \A c \in Head.days : \A h \in EventHours : c[h] = Digest(Head.ents)[h]

\* (b): each hour is answered by exactly one source, for every series.
OneSourcePerHour ==
    Answered => \A h \in EventHours : \A s \in Series :
                    (<<h, s>> \in stmt.rollup) # (<<h, s>> \in stmt.raw)

\* (b), the matrix.
RawOnlyRowReadsRaw == (Answered /\ stmt.row = "raw_only") => stmt.rollup = {}

\* (d) rule 5: for the current HEAD, and for a cached HEAD inside the horizon.
NamedPartsExist ==
    /\ \A c \in Head.days : \A k \in RollupKeysOf(c) : Has(k)
    /\ (ReaderOn /\ cache.age <= ProtectionHorizon) =>
          \A c \in cache.head.days : \A k \in RollupKeysOf(c) : Has(k)

\* (f) rule 1. HEAD's retired set only grows, so a HEAD that records a retired
\* source bucket and names no day holds the rule for every later manifest.
RetiredDayNeverRenamed == Head.retired # {} => Head.days = {}

\* For every statement resolved after .done, whatever HEAD its reader has cached.
\* The reader's pending test decides it until the .dreq is gone, and any one of
\* three other guards after that: README.md, "Invariants".
NoErasedValueServedAfterDone ==
    (Answered /\ stmt.afterDone) =>
        \A c \in stmt.days : \A h \in RollupHours : \A e \in c[h] :
            "erased" \notin SeriesOf(e)

(* --- Liveness ------------------------------------------------------------ *)

StaleNamed(c)   == c \in Head.days /\ c # Digest(SealedLive)
GoneForGood(c)  == c \notin Head.days /\ \A k \in RollupKeysOf(c) : ~Has(k)

StaleDayEventuallyDroppedAndSwept ==
    \A c \in Covs : StaleNamed(c) ~> GoneForGood(c)

(* --- View ---------------------------------------------------------------- *)

\* Versions matter only through a worker's CAS, which asks whether the version
\* it read is still HEAD's. The view keeps that answer and drops the numbers.
\* For safety configurations only.
View ==
    << {k \in Keys : Has(k)}, Head,
       [w \in Workers |-> <<worker[w].pc, worker[w].cov, worker[w].next,
                            worker[w].ver = store[HeadKey].version>>],
       age, crashes, sweep, check, cache, stmt >>

=============================================================================
