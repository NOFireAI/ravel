-------------------------- MODULE MCRollupLifecycle --------------------------
(*****************************************************************************)
(* Model-check entry module for the rollup area (ADR-0118, issues #5728 and  *)
(* #5779).                                                                   *)
(*                                                                           *)
(* The model, its guard switches, its invariants and its fairness are in     *)
(* RollupLifecycle.tla. Each cfg pins the finite instance and the switches,  *)
(* so a negative configuration is the checked model with one constant        *)
(* changed, not a second copy of it. This module adds the symmetry set and   *)
(* the predicates of the configurations in unenrolled/.                      *)
(*****************************************************************************)
EXTENDS RollupLifecycle, TLC

\* The fold workers are alike. For safety configurations only.
Symmetry == Permutations(Workers)

(* --- Probes: each is FALSE in a state the model must reach --------------- *)

\* Interleaving 1 of the absent-object amendment: the sweep is about to delete
\* an object that a running statement's HEAD names and the current one does not.
ProbeCachedHeadKeepsItsObjects ==
    \A k \in sweep.keys : \A c \in stmt.days : k \in RollupKeysOf(c) => Named(k)

\* Interleaving 2: the sweep deleted an object before the CAS that names it.
ProbeNamedObjectsExist == \A k \in RollupKeys : Named(k) => Has(k)

\* Interleaving 3: a CAS named an object between its re-verify and its delete.
ProbeVerifiedKeyStaysUnnamed == \A k \in sweep.keys : ~Named(k)

\* From some point on, HEAD names no object the store does not hold.
HealingEnds == <>[]ProbeNamedObjectsExist

=============================================================================
