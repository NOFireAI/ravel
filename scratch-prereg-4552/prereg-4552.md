## Pre-registration: lifecycle-gc mutant run, lifecycle/complete-ignores-served-set (#4552)

### Summary

One Antithesis run of the lifecycle-gc workload (default profile, test name `ravel-lifecycle-gc-mutant`), with `RAVEL_ANTITHESIS_MUTANT=lifecycle/complete-ignores-served-set`, from images built at main 886eeab9c, the last commit of #4728 (the open-bucket completion property). The basis is the #4552 decision (option C: keep the Rust mutant and the production guard, add one SUT property for the open-bucket clause, map the mutant to it) and the ADR-4326 completion-mutant amendment (#4724, merged as f692809c4). The run is the one Antithesis run that decision priced.

| Run | Selector | Cap | Planned h | Passes when | Blocks |
|---|---|---|---|---|---|
| r4552-mutant | `lifecycle/complete-ignores-served-set` | 12 | 16 | `erasure: a completion is written only once every bucket open at its acknowledgement is judged` has >= 1 counterexample; `erasure: a completion is written only when no pre-rewrite object is still served` has >= 1 example and 0 counterexamples; no other Always or AlwaysOrUnreachable has a counterexample, except `erasure: an erased subject is never returned after its request`, which is reported and not gated | the new property with 0 evaluations, or evaluated with 0 counterexamples; a served-set counterexample; any other Always counterexample (table under "Mutant") |

No rerun is inside this reservation. Free budget: 207.5 h (1200 - 992.5 billed, `snouty runs usage --rollup month`).

The expected set is `expected-set.tsv`: 99 SDK assertion messages, 52 expected-hit, 1 expected-false, 1 report, 40 expected-unreached, 5 risk.

### What the run shows

The completion gate in `bucket_erasure_completion` (`crates/ravel-maintain/src/erasure_rewrite.rs`) returns one blocked set from two checks: the open-bucket check, which blocks every in-scope request whose acknowledgement fell in a bucket that is still open, without reading that bucket; then the served-set check. The guard in `services/ravel-server/src/maintain.rs` tests the union, so the mutant switches off both. The TLA model splits them (`CompleteIgnoresServedSet` and `CompletionIgnoresOpenBucket`).

Before #4728 the mutant's tsv property was the served-set one. The fresh read behind that property skips buckets it cannot judge, by design. So in this workload the mutant reached only the open-bucket check, and the served-set property stayed true: the run would have been vacuous. #4728 added the SUT property `erasure: a completion is written only once every bucket open at its acknowledgement is judged`, evaluated at the `.done` write, and mapped the mutant to it in `formal/tla/lifecycle/antithesis-mutants.tsv`.

This run shows the new property can fail in Antithesis: under the mutant it goes false with a counterexample. It also shows the split: the served-set property, which the mutant also switches off, stays true in the same run. In the two fault-free local mutant runs, every completion the mutant let through was an open-bucket one. The code says why a served-set break is rare here too. The mutant skips only the `catalog_blocked` guard in the completion loop. A pass in which any in-scope bucket was not brought up to date this tick (a rewrite that failed, a claim lost or backed off) is `deferred`, and a deferred pass writes no `.done`, mutant or not (`services/ravel-server/src/maintain.rs`, the erasure completion step). So under the mutant a served-set counterexample needs a pass that is not deferred while the catalog resolver still serves the subject from a sealed bucket: the one-hop against catalog-resolver divergence of ADR-0064 §4 F1. The capture-lane test `completion_waits_for_the_served_set` Part B (`services/ravel-server/src/erasure_e2e.rs`) shows the mutant breaking the served-set property; this run is not asked to.

### Baselines and what each row rests on

| Export | Selector, ref | Billed | Holds |
|---|---|---|---|
| `3879bb714e33d371a8ac5aaa513ecb36-67-29` (lifecycle-smoke) | plain, 3d464a12f | 14.5 h | 75 of the 99 messages, the plain baseline for each |
| `31a28908ce8c9428ef895b31051b44e4-67-29` | `lifecycle/refresh-failure-is-no-hold`, 30bba371b | 14.7 h | the same 75 |
| `c9b73edd7ca11a82cfa27a27c9ecfcc4-67-29` | `lifecycle/delete-before-horizon`, 30bba371b | 14.4 h | the same 75 |
| `6835a7965ad78b7e3d3103a646328a64-67-29` | `lifecycle/rewrite-keeps-erased-records`, 30bba371b | 14.2 h | the same 75 |

Each export holds the same 75 SDK messages, all of them in the local set. The other 24 are newer than every export: the new property (#4728), the two `maintain:` late-record literals, 11 `maintenance:` literals (memo, heartbeat, loser) and 10 `resharding:` literals. Their rows rest on the local runs only and are marked "local-only evidence" in the TSV. A mutant export's counterexamples on its own target are that mutant working, not a baseline; the TSV says so on those three rows. `gc: a failed hold refresh skips the maintain tick` is 0/0 in the refresh-failure export because that mutant takes a failed hold read as an empty hold set and never skips; that export is left out of the row's baseline.

`complete-ignores-served-set` has never run in Antithesis. No plain Antithesis run holds the new property either: its plain behaviour rests on the plain local runs and the capture-lane tests.

### Expected set

Sources:

- the mutant local run at the image ref (`lr-mut`, 99 messages in `assertions.tsv`, every `sdk-*.jsonl` including the `hit:false` registration lines);
- the four exports;
- as supporting evidence only, a plain local run at 92541cc52 (`lr-plain-b`, the pre-rebase head of #4728, the same 99 messages, 0 violated). 92541cc52..886eeab9c changes no file under `antithesis/lifecycle-gc`, `antithesis/catalog-maintenance/ravel`, `crates/ravel-maintain`, `crates/ravel-invariant` or `formal/tla/lifecycle`. Under `services/ravel-server` it changes only the 0.37.0 version pins in `Cargo.toml`. The rest is the 0.37.0 release.

Every literal in the workload README's Properties table (16) and its list of SUT lifecycle assertions (7) is in the TSV, with the type the README gives.

There is one row per message in `expected-set.tsv`. Its columns are message, type, process, class, band, the local mutant counts, the local plain counts and each export's examples/counterexamples.

| Class | Always | Reachable | Sometimes | Unreachable | AlwaysOrUnreachable | Total |
|---|---|---|---|---|---|---|
| expected-hit | 21 | 27 | 4 | 0 | 0 | 52 |
| expected-false | 1 | 0 | 0 | 0 | 0 | 1 |
| report | 1 | 0 | 0 | 0 | 0 | 1 |
| expected-unreached | 9 | 24 | 3 | 3 | 1 | 40 |
| risk | 1 | 1 | 3 | 0 | 0 | 5 |

- **Expected-hit** is the 45 messages reached in the mutant local run (for a sometimes, at least one true), plus 7 unhit there that every export reached at 8 or more examples. The 7 are `commit: flush abandoned`, `commit: one commit identity holds one content hash`, `commit: put retried`, `gc: orphan sweep delete`, both `strict write timed out` reachables and `server: a shutdown signal started a graceful drain`. Every `REQUIRED` literal of `local-run.sh` is expected-hit except three: the new property (expected-false), the driver's erasure property (report) and `erasure: a rewrite record was observed` (risk, below).
- **Expected-false** is the new property.
- **Report** is `erasure: an erased subject is never returned after its request`.
- **Expected-unreached** has five parts:
  - 21 messages at Failing 0/0 in every export and unhit locally: commit, ingest, fault-switch and drain rows; `catalog: a published compaction record is never replaced` and `catalog: delete pass refused on an unreadable HEAD`; and the SUT's `gc: a failed hold re-read skips a delete batch`, `gc: a legal hold is placed` and `gc: a legal hold is released`, which lifecycle-smoke also left at 0/0 (its result says most likely because the driver places holds through `ravel-cli`, not an instrumented module there, and that this was not confirmed);
  - 14 local-only messages unhit locally: 10 `resharding:` and 4 `maintenance:` loser rows;
  - `maintain: a plan left a late commit record out`, a sometimes evaluated twice and never true in all three local runs: this workload seeds no late commit record, so no plan leaves one out. It is in no export;
  - the 3 Unreachable;
  - the 1 AlwaysOrUnreachable. It and the 3 Unreachable pass at 0/0.
- **Risk** is five rows where either outcome is expected:
  - the three rewrite rows, `erasure: a rewrite record published`, `erasure: a rewrite record was observed` and `erasure: a rewrite's output is its inputs minus the erased records`;
  - `commit: an abandoned flush's commit record is absent at the abandon`, split across the exports;
  - `commit: a commit token's stale-answer evidence read evaluated`, hit locally and 0/0 in three of the four exports.

**Why the rewrite rows are risk.** The mutant writes `.done` at the request's first completion tick, before its rewrite, and a completed request is not rewritten (a request with a `.done` is no longer pending, so no later pass revisits it: `crates/ravel-maintain/src/erasure_rewrite.rs`). In the mutant local run at the image ref, all four requests' `.done` were observed before the sealing jump, no rewrite was published, and the driver ended with "rewrite seen false". In the mutant local run at 3963da3c8, one rewrite came first and the rewrite property held once. A rewrite reaches these rows only where it runs before the completion, so they are not banded. A counterexample of the rewrite property is still a finding.

The mutant run's would-fail set locally is the plain local run's 44 plus five rows, and all five are the mutant's effect: the new property, the driver's erasure property, and the three rewrite rows. Every other row has the same hit status in the two local runs.

**Set-level checks** (each is a miss if false):

1. The export holds exactly 99 SDK assertion properties under "Antithesis SDK", plus `Antithesis SDK version is supported` and `Always: Commands finish with zero exit code: main/first_start_workload`. The mutant images register no extra literal, and the driver's `ravel-cli` is not built with `antithesis-mutants`. Any other count is reconciled before triage.
2. Every Always and AlwaysOrUnreachable has 0 counterexamples, in any area, with three exceptions: the new property (expected false), the driver's erasure property (reported), and the served-set property, whose counterexample blocks (see "Mutant").
3. Every Unreachable has 0 hits.
4. Owned rows (`erasure:`, `lifecycle:`, `gc:`, `clock:`) and the rows `local-run.sh` requires by name: each expected-hit row is reached, and none is failing. An other-area expected-hit row that goes unreached is noted, never a miss. Predicted failing total: 37 (the 36 expected-unreached Always, Reachable and Sometimes rows, plus the new property) to 43 (plus the driver's erasure property and the 5 risk rows). Checked against the local run as sets, not counts: the local `would-fail.tsv` (49 rows) minus the 43 is exactly the 7 expected-hit rows that only the exports reach, and the 43 minus the local set is exactly `commit: a commit token's stale-answer evidence read evaluated`, a risk row that was true locally.
5. Outside the SDK: `No unexpected container exits` passes. In lifecycle-smoke it passed with 1635 container deaths: 494 with status 0, 1072 with 137, 69 with 143, none with 1. `No Antithesis errors` and `No Antithesis session errors` pass. `Software was instrumented` and `Every instrumented module has symbols` pass.

**Bands.** Each expected-hit row's band is >= 1 example. For a sometimes that means >= 1 true; its false evaluations are not violations. Each expected-hit Always's band is also 0 counterexamples. The TSV quotes the local counts and each export's counts beside each band. The volume predictions below are recorded so that a surprise shows. They are guesses from lifecycle-smoke, where "erasure: a completion .done was written" had 181 examples, the served-set property 181/0, and "erasure: an erasure request was acked" 242. They are not gates, except where the miss column says so.

| Figure | Predicted | Miss |
|---|---|---|
| new property, counterexamples | 50 to 400 (nearly every completion under the mutant comes before the request's ack-open hour seals) | 0: blocks |
| new property, examples (true) | 0 to 50 (a completion whose ack-open buckets had all sealed by its tick) | none: not gated |
| served-set property, examples | 50 to 400 (one per completion) | 0 examples: blocks (the property never ran); any counterexample: blocks |
| `erasure: a completion .done was written` | 50 to 400 | below 10 |
| driver erasure property, counterexamples | 1 or more (local: 1 false of 2 SDK lines; the rewrite-keeps export 112/4) | none: reported |
| `erasure: a rewrite record published` | 0 to 100 | none: risk |

### How the situation is reached, and why its band is a guess

In the mutant local run (`lr-mut`, 19:19 to 19:33Z), the driver's drawn `erase` rule acked four requests before any clock jump: two on metrics (`...0022`, `...0101`) and two on logs (`...0110`, `...014e`). The driver observed each request's `.done` before the 9000 s sealing jump, so every completion was written while the request's ack-open hour was still open. The new property went false once on maint1 (request `...0022`) and once on maint2 (request `...014e`). The served-set property was true for those same two requests on the same nodes. The local SDK writes only the first evaluation of each outcome per process, which is why four completions give two lines. So the local counts are line counts, not evaluation counts.

The README states the situation as "a completion tick while a bucket open at the request's acknowledgement is still unsealed", and gives as its example a request acked after the sealing jump. The local run reached it earlier, before any jump, through the drawn rule. The eventually also submits one request per signal that has none and then takes the sealing jump, which is a second way in. In lifecycle-smoke, 242 acked requests and 181 `.done` writes came from both paths. So the counterexample band is wide and rests on those counts, not on a measurement of this mutant.

A count of 0 counterexamples for the new property means the open-bucket situation was not reached under the mutant, or the property is vacuous. Either way the run blocks and is not rerun blind. The next step is a harness or property change with its own local proof and the owner's go.

### Mutant

ADR-4326 decision 3 and the completion-mutant amendment: the mutant passes only when its tsv property has a counterexample. A property with no evaluation shows as Failing at 0/0, the same as one that went false, so only a counterexample count of 1 or more counts as false. The same definition applies to "no other Always fails": a must-hit Always left unreached is not a counterexample. It is read against its class in the expected set.

| New property | Served-set property | Verdict |
|---|---|---|
| >= 1 counterexample | >= 1 example, 0 counterexamples | pass |
| >= 1 counterexample | >= 1 counterexample | blocks: band miss. The mutant also switches off the served-set check, so the counterexample is read from its moment as the mutant's direct effect (a `.done` written while a pre-rewrite object of a sealed bucket was still served). If it is that, it is not a product finding, and the result goes to the owner. If it is not, it is a finding. |
| >= 1 counterexample | 0 examples | blocks: the served-set property never ran, so the split is not shown |
| evaluated, 0 counterexamples | any | blocks: the new property held under the mutant, so it is vacuous here; a finding against the property; no blind rerun |
| 0 evaluations (Failing 0/0) | any | blocks: the situation was unreached; no blind rerun |

**How the rows are checked.** The properties export carries counts and moments only, so one example of each row is read with `snouty runs logs <run> <input_hash> <vtime>` at its moment:

- One counterexample of the new property. Its details give `request_id` and `tenant`. The maint node's lines must show a `.done` written for that request while a bucket open at its acknowledgement was unsealed. Where the log shows it, the driver line "erase: request <id> ... acked" must come before that tick.
- One example of the served-set property for the same request, where one exists, to show the split in one timeline.
- If the driver's erasure property is false: one counterexample. Its details split hits into `hits_after_completion` and `hits_while_pending`, and by placement. A counterexample whose hits are all after completion is the mutant's direct effect: the `.done` came before any rewrite, and once the `.dreq` was swept the unrewritten victims were served. It is reported, not gated. A counterexample with `hits_while_pending` above 0 is not explained by the mutant: it is read from its moment, and it is a finding unless the log ties it to the mutant.

Where a log cannot be read, that part stays local-only evidence and the report says so.

**Collateral.** None is expected beyond the rows above. The local `violated.tsv` held exactly the new property and the driver's erasure property. Its other reports were the three rewrite rows unreached, which is the mutant's effect (above), and the new property never holding, which is the mutant working. Any other Always with a counterexample is a finding unless its example shows the mutant's direct effect: a `.done` before the request's rewrite, or a victim served after its `.dreq` was swept.

### Budget and stop rules

Billing basis, cited from the #4561 pre-registration and the run log (not re-read for this one): the 16 cap-12 runs from 2026-11-21 to 2026-11-24 billed 14.2 to 15.2 h (median 14.6), and the two cap-12 runs on 2026-11-28 billed 14.7 and 15.0 h. The four lifecycle-gc runs billed 14.2 to 14.7 h.

| Item | h |
|---|---|
| r4552-mutant, cap 12, expected bill | 14.2 to 15.2 |
| Reservation | 16 |
| Free now | 207.5 |
| Left after the run | about 192 |

Stop rules:

1. The verdict table above. Every row but the first blocks, and none is rerun blind. In particular, a pass on everything else with the new property unreached, or evaluated and never false, blocks.
2. Any Always or AlwaysOrUnreachable counterexample outside the three named rows, or any Unreachable hit, is triaged and filed. The mutant verdict is still read on its own terms.
3. Billing: a run billing over 17 h stops any further launch until the bill is explained. Any rerun is outside this reservation and needs the owner's go.
4. A run that did not complete, or set-level check 1 or 5 false: triaged before any further launch. An incomplete run is never counted met.

### What counts as a finding

- The new property evaluated under the mutant with no counterexample (the property is vacuous against its mutant in Antithesis).
- A served-set counterexample that is not the mutant's direct effect.
- Any Always or AlwaysOrUnreachable counterexample in any other row, unless its example shows the mutant's direct effect (above).
- A driver erasure counterexample with hits while pending that the log does not tie to the mutant.
- Any Unreachable hit.
- A container exit outside the shapes lifecycle-smoke showed (status 0, 137, 143).

The situation unreached, or an owned expected-hit row unreached, is a miss in the harness, not a product finding.

### Stamp

**Ref.** main 886eeab9c8102cb83b0e99762a9a69cc0ddd2cd9 ("test(antithesis): scope the open-bucket evidence with the skew allowance"), the last commit of #4728 and origin/main at the build. `launch.sh push` refuses unless the checkout equals the driver image's `org.ravel.antithesis.ref`, so the push runs from a checkout at 886eeab9c.

**Images** (built on the gcp2 host, `scripts/build.sh all` then `MUTANTS=1 scripts/build.sh all`, both rc 0, 18:53 to 19:19Z; every image labelled `org.ravel.antithesis.ref=886eeab9c8102cb83b0e99762a9a69cc0ddd2cd9`):

| Tag | Image ID | Features |
|---|---|---|
| `ravel-antithesis-server:lifecycle-gc` | sha256:401e1625508f1bc7676c3ce670afda014dff0ab4243d76a5d000d7ecf2b6d714 | sql,antithesis |
| `ravel-antithesis-driver:lifecycle-gc` | sha256:2bef2306b5aaf82f6766aacf29fc180d44e6cd6de51c283dcac322d91914e5ca | |
| `ravel-antithesis-server:lifecycle-gc-mutants` | sha256:f94f516c4e534ffdb2a3e4ad4ba108fb4a111a04d6cf10bfa82314a53b6501fd | sql,antithesis,antithesis-mutants |
| `ravel-antithesis-driver:lifecycle-gc-mutants` | sha256:8692c0add004bc22f9bbd99d4650e40db542120f0cab1b24295a24e7c4b83e09 | |

The run uses the two `-mutants` images. Build check lines: each of the four images "links the shim and carries sancov sections" (`/symbols/ravel-server` or `/symbols/driver`), and `ok ravel-antithesis-server:lifecycle-gc-mutants: /symbols/ravel-server registers the 4 lifecycle mutants`.

**Local run at those images** (0 Antithesis hours, ADR-4326 decision 3): `RAVEL_ANTITHESIS_MUTANT=lifecycle/complete-ignores-served-set scripts/local-run.sh` (`lr-mut`, 19:19:23 to 19:33:52Z), rc 0, under `flock /root/.gcp-docker.lock` with no other ravel-antithesis stack running, open-file limit 65536:

- It printed `mutant OK: lifecycle/complete-ignores-served-set violated "erasure: a completion is written only once every bucket open at its acknowledgement is judged"` and PASS.
- `violated.tsv` holds exactly that property and `erasure: an erased subject is never returned after its request`.
- `assertions.tsv` (type, hits, passes): `Always 2 0` for the new property, `Always 2 2` for the served-set property, `Always 2 1` for the driver's erasure property.
- The driver's false line came from the final logs scan: 67 hits, all after completion (record 25, resource 25, scope 17), 0 while pending.
- The reports beside it, each the mutant's effect: the rewrite property never hit, `erasure: a rewrite record was observed` never true, and the new property never true.
- The driver ended the timeline with survivors 1107, missing 0, extra 0, inconclusive 0, rewrite seen false, and peak memory 27 MiB. Every container was running or exited 0.

**Expected set**: `expected-set.tsv`, 99 rows plus a header, sha256 238b626ba10a15fd0b5fac831a994bd869e7e21f4b243684a9286ea422c80993. It was built from the `lr-mut` catalogue, the `lr-plain-b` catalogue and the four exports.

**Budget**: `snouty runs usage --rollup month` shows 2026-11: 54 runs, 992.5 h, so 1200 - 992.5 = 207.5 h free. No run is in progress: in `snouty runs list`, the latest runs completed 6 hours ago.

**Verified state, 2026-11-28T19:35Z**:

- Verified:
  - the four image IDs and their ref label, read after the build and before and after the local run, unchanged and equal to the run's `run.txt`;
  - the 4 lifecycle mutant names registered in the mutant server image;
  - the local run's exit status, `violated.tsv`, `assertions.tsv` and the mutant OK line;
  - the month's usage and the run list above (`snouty runs usage --rollup month`, `snouty runs list`). The per-run bills in "Budget and stop rules" are cited from the #4561 pre-registration and the run log, not re-read here;
  - the host idle afterwards, with no lifecycle container left.
- Not verified, required before launch:
  - `scripts/launch.sh push --mutant lifecycle/complete-ignores-served-set` pushing both images and the config image, and the pushed digests (the push prints them);
  - the four image IDs re-inspected and equal to this table;
  - `snouty runs usage` rechecked just before the launch.
