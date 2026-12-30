-------------------------- MODULE MCRollupLifecycle --------------------------
(*****************************************************************************)
(* Model-check entry module for the rollup area (ADR-0118, issue #5728).     *)
(*                                                                           *)
(* The model, its guard switches, its invariants and its fairness are in     *)
(* RollupLifecycle.tla. Each cfg pins the finite instance and the switches,  *)
(* so a negative configuration is the checked model with one constant        *)
(* changed, not a second copy of it.                                         *)
(*****************************************************************************)
EXTENDS RollupLifecycle

=============================================================================
