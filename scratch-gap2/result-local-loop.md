# gap2 local loop result (2026-11-29)

Pre-registration: prereg-local-loop.md (written before any build or run).

Branch: Mac /Users/pmoust/nofire/store-wt-gap2, local branch test/4326-compaction-ignores-rewrite, not pushed.
- f57382d0e test(maintain): add the compaction-ignores-rewrite mutant
- d2d15b3ad local-only diagnostics (D1 plan listing with a rewrite record, D2 pipeline outcome over a rewritten bucket, D3 dominated v1 record), never to be pushed
gcp1: /home/builder/wt/gap2 at d2d15b3ad; logs /home/builder/logs/gap2.

## Capture-lane experiment (cap.log, rc 0)
gap2_diag_mutant_compaction_beside_a_rewrite, features capture + antithesis-mutants, the
resolve_serves_exactly_one_part_set_after_a_rewrite fixture under the mutant:
- outcome Compacted { parts: 1, publish: Published }
- bucket holds l1.9b39b468c9ce8c58.cmt beside rw.bf996b976f2d8581.cmt
- served == rewrite parts: true (one key, the rewrite's part)
- dominated_compaction_records_total 1 (process-global; the conflicts total 1 came from the
  earlier erasure_completion_sees_the_l0_only_a_losing_record_names fixture in the same process)
So with the mutant, a compaction beside a rewrite over the same raw L0 is published, and
ravel_catalog::erasure_dominance (ADR-1029, 2026-11-21 #4449 amendment) drops it on resolve.

## Images (build.log, rc 0 0)
ravel-antithesis-server:lifecycle-gc a4d2a709 ref d2d15b3ad sql,antithesis
ravel-antithesis-server:lifecycle-gc-mutants c701f96f ref d2d15b3ad sql,antithesis,antithesis-mutants
build.sh: "registers the 5 lifecycle mutants". check-tla.sh traceability -a lifecycle: PASS (29 rows).

## Plain run lr-plain (17:55-18:14Z, PASS)
- D1: 13 lines, 7 distinct rewrite records, every one gate=Some(RewritePresent) with commit_keys=0
  late=0, at fake times 2026-12-02T04:23 and 2026-12-03T05:43 (after the horizon jumps swept the
  raw L0). D2 0, D3 0, #4449 conflict WARN 0.
- P1 erasure, P3 exactly-once, P4 over-count: hit, held. violated.tsv empty.

## Mutant run lr-mut (18:14-18:28Z, local-run FAIL: P4 never violated)
- run.txt: mutant lifecycle/compaction-ignores-rewrite, server c701f96f ref d2d15b3ad antithesis-mutants.
- D1: 13 lines, 7 distinct rewrite records, every one gate=None (the mutant waived the refusal),
  every one commit_keys=0 late=0, at fake times 2026-12-02T04:37 and 2026-12-03T05:58. With zero
  planning keys each goes to BelowMinInputs (min 2) before the pipeline.
- D2 0 (no compaction over a rewritten bucket published or ran), D3 0, #4449 conflict WARN 0.
- P1, P3, P4 hit and held. violated.tsv empty; no REPORT lines.

## Classification
Changed-behaviour events in the workload: 0. The mutant waived 13 refusals, all on buckets whose
raw L0 was already gone, so every outcome is the same as in the plain run. Silent.
A forced action (a ravel-cli erasure rewrite ahead of the server's compaction) would make the
mutant publish, but the capture experiment shows erasure dominance then drops that record on
resolve, so neither the over-count property nor the erasure property can go false. None of the
three pre-registered outcomes fits; stopped.

## Corrections and the fold path (added after review)
- Recount from ANSI-stripped logs, bucket = signal/shard/hour: plain D1 named 10 distinct rewrite
  records (logs 6, metrics 4; hours 20261129T17 and T20), all gate=Some(RewritePresent), all
  commit_keys=0. Mutant D1 named 7 distinct (logs 3, metrics 4; hour 20261129T18), all gate=None,
  all commit_keys=0. The earlier "7 distinct" for the plain run was a broken-regex count.
- Fold path, cap.log second run at c5bed477b (local-only test commit; images stay at d2d15b3ad):
  fold1 with the rewrite present (buckets_folded 1, entry_count 1), then the mutant compaction
  (Compacted { parts: 1, publish: Published }), then resolve: served = the rewrite's part only;
  fold2 is a no-op (the hour is already folded), resolve again: the rewrite's part only. The fold's
  own bucket path (crates/ravel-catalog/src/fold.rs, erasure_dominated_compaction_records before
  select_authoritative_compaction_records) drops dominated records too. Neither read path serves
  both record sets.
- Strength: one plain and one mutant timeline. The expected race (the unit-0 owner's erasure pass
  rewriting raw L0 before the shard owner's compaction, with L0 still present) did not occur in
  either; these runs do not show that it cannot.
