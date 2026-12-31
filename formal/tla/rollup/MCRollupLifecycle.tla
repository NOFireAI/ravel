-------------------------- MODULE MCRollupLifecycle --------------------------
(*****************************************************************************)
(* Model-check entry module for the rollup area (ADR-0118, issues #5728 and  *)
(* #5779).                                                                   *)
(*                                                                           *)
(* The model, its guard switches, its invariants and its fairness are in     *)
(* RollupLifecycle.tla. Each cfg pins the finite instance and the switches,  *)
(* so a negative configuration is the checked model with one constant        *)
(* changed, not a second copy of it. This module adds the symmetry set, the  *)
(* batched sweep of positive/batch-sweep.cfg and the predicates of the       *)
(* configurations in unenrolled/.                                            *)
(*****************************************************************************)
EXTENDS RollupLifecycle, TLC

\* The fold workers are alike. For safety configurations only.
Symmetry == Permutations(Workers)

(* --- One re-verify for a batch of deletes --------------------------------- *)

\* The shipped sweep reads HEAD once more for all its candidates and then deletes
\* them one after the other. positive/batch-sweep.cfg puts these two actions in
\* place of SweepVerify and SweepDelete. The batch is any set of deletable
\* objects, because the listing before it can be older than the last of them.
BatchVerify(k) ==
    /\ Quiet
    /\ sweep.pc = "idle"
    /\ \E ks \in SUBSET {j \in RollupKeys : /\ Has(j)
                                            /\ age[j] > ProtectionHorizon
                                            /\ Unnamed(j) \/ SweepIgnoresManifest
                                            /\ Reduced => ~Dead(CovOf(j))} :
         /\ k \in ks
         /\ sweep' = [pc |-> "verified", keys |-> ks, seen |-> Head.days]
    /\ storeUnchanged
    /\ UNCHANGED <<age, due, builds, crashes, worker, check, cache, stmt>>

BatchDelete(k) ==
    /\ Quiet
    /\ sweep.pc = "verified"
    /\ k \in sweep.keys
    /\ sweep' = IF sweep.keys = {k} THEN IdleSweep
                ELSE [sweep EXCEPT !.keys = @ \ {k}]
    /\ S!Delete(k)
    /\ age' = [age EXCEPT ![k] = 0]
    /\ UNCHANGED <<due, builds, crashes, worker, check, cache, stmt>>

(* --- Probes: each is FALSE in a state the model must reach --------------- *)

\* Interleaving 1 of the absent-object amendment: the sweep is about to delete
\* an object that a running statement's HEAD names and the current one does not.
ProbeCachedHeadKeepsItsObjects ==
    \A k \in sweep.keys : \A c \in stmt.days : k \in RollupKeysOf(c) => Named(k)

\* Interleaving 2: the sweep deleted an object before the CAS that names it, and
\* that CAS is about to win.
ProbeWinningCasNamesStoredObjects ==
    \A w \in Workers : worker[w].pc = "naming" /\ worker[w].ver = Head =>
        \A c \in worker[w].next.days : \A k \in RollupKeysOf(c) : Has(k)

\* HEAD names no object the store does not hold.
ProbeNamedObjectsExist == \A k \in RollupKeys : Named(k) => Has(k)

\* Interleaving 3: a CAS named an object between its re-verify and its delete.
ProbeVerifiedKeyStaysUnnamed == \A k \in sweep.keys : ~Named(k)

\* From some point on, HEAD names no object the store does not hold.
HealingEnds == <>[]ProbeNamedObjectsExist

=============================================================================
