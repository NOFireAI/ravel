# gap2 local loop: expectations written before any build or run (2026-11-29)

Local branch on gcp1 /home/builder/wt/gap2:
- f57382d0e mutant (listing_gate RewritePresent refusal skipped under lifecycle/compaction-ignores-rewrite)
- d2d15b3ad local-only diagnostics (never pushed): three WARN lines
  - D1 "gap2-diag: compaction plan listing holds a rewrite record" (compact_bucket_scoped, gate=?listing_gate)
  - D2 "gap2-diag: compaction over a rewritten bucket finished" (run_pipeline, outcome=?)
  - D3 "gap2-diag: a version 1 compaction record is dominated by a live rewrite" (catalog note_erasure_dominance, once per pair per process)
  plus the existing #4449 conflict WARN (D4).

Code reading before the run: ravel_catalog::erasure_dominance (ADR-1029, 2026-11-21 #4449
amendment) drops a version 1 compaction record whose inputs one live rewrite covers. A
mutant compaction over a sealed bucket's raw L0, beside a rewrite over the same L0, is that
case. So the pair should be masked on every read path.

Predictions:
- Capture test gap2_diag_mutant_compaction_beside_a_rewrite: outcome Compacted, one compaction
  record beside the rewrite, served == rewrite parts (true), dominated total >= 1, conflicts 0.
- Plain run: D1 with gate=Some(RewritePresent) on >= 1 distinct rewrite record key (the erasure
  pass, run by the unit-0 owner over every shard, can reach a just-sealed bucket before the
  shard owner's compaction). 0 distinct keys = silent by construction. D2 0. D3 0.
- Mutant run: D1 with gate=None on >= 1 distinct key; D2 Compacted{publish: Published..} on
  >= 1 of them (those with >= 2 planning inputs); D3 count = number of published D2 records;
  D4 0.
- Properties, mutant run: "lifecycle: no read returns a record more often than it was written"
  NOT violated; "erasure: an erased subject is never returned after its request" NOT violated.
  That is "neither", a case the three pre-registered outcomes do not name, so STOP and report.
- Miss bands: any P4 or P1 violation in the mutant run; D3 below D2's published count; D4 > 0;
  plain-run D1 = 0 (silent, then outcome (c) applies).
