## Pre-registration: catalog-maintenance mutant run, catalog/head-names-unwritten-part (#4326, gap 1)

### Summary

One Antithesis run of the catalog-maintenance workload (default profile, test name `ravel-catalog-maintenance-mutant`), with `RAVEL_ANTITHESIS_MUTANT=catalog/head-names-unwritten-part`, from images built at main d7d6098a4, the last commit of #4744 (the mutant). The basis is the ADR-4326 gap-mutants amendment (#4743, merged as 19c62e8bc), which gives the owner's go for this run, cap 12, priced at 15.2 h. The bands below are set before the launch, as that amendment requires.

| Run | Selector | Cap | Planned h | Passes when | Blocks |
|---|---|---|---|---|---|
| rgap1-mutant | `catalog/head-names-unwritten-part` | 12 | 16 | `catalog: every object HEAD names exists` has >= 1 counterexample whose `missing.first` names a `snap/*.csnap` part key; no other Always or AlwaysOrUnreachable has a counterexample, except one whose example shows the mutant's direct effect, which is reported and not gated; no Unreachable is hit | the property with 0 evaluations, or evaluated with 0 such counterexamples; any other Always counterexample not shown to be the mutant's direct effect (table under "Mutant") |

No rerun is inside this reservation. Free budget: 192.9 h (1200 - 1007.1 billed, `snouty runs usage --rollup month`).

The expected set is `expected-set.tsv`: 122 SDK assertion messages. For this run (its mutant columns): 67 expected-hit, 1 expected-false, 45 expected-unreached, 9 risk.

### What the run shows

Under the mutant, a server fold that builds a new snapshot part skips the part's `create_if_absent` PUT and still names the part in the HEAD it publishes (`crates/ravel-catalog/src/fold.rs`). This is the Rust form of the model's `HeadNamesUnwrittenPart` switch (`formal/tla/catalog/CatalogMVCC.tla`). The driver's store audit (`antithesis/catalog-maintenance/driver/src/main.rs`, `audit_head`) inspects HEAD, lists the tenant prefix, inspects again, and asserts `catalog: every object HEAD names exists` over every key HEAD names. A HEAD a mutant fold published names a part that the listing does not hold, so the property goes false. The run shows that it can go false in Antithesis, under faults.

No forced situation is needed. Every server fold that builds a new part reaches the switch; only a part whose exact bytes the previous HEAD already names is carried by reference and skips the PUT anyway.

True evaluations are expected too. The mechanism below is an inference from the code and the local logs, not traced to a publisher:

- The driver's own folds (`ravel-cli catalog fold`, the on-demand fold and every race's fold) run `ravel-cli` (`driver/src/cli.rs`, `RAVEL_CLI` unset), which the ravel image builds with no features (`antithesis/catalog-maintenance/ravel/Dockerfile`). It carries no mutant, so a HEAD it published names only written parts. Part keys carry a content hash, so a later unmutated fold that builds the same bytes also writes the part a mutant fold named.
- A server fold that finds the previous HEAD's part unreadable rebuilds from the commit layout, so folds keep running and HEAD keeps changing. The mutant local run's server logs hold 36 `previous snapshot part unreadable, rebuilding from commit layout` lines; `lr-plain-b`'s hold none.

### Baselines and what each row rests on

| Source | Selector, ref | Billed | Holds |
|---|---|---|---|
| `c831d4475aed3939ff82a646d64360b1-67-29` (plain) | plain, d23dbb245 | 14.7 h | 121 of the 122 messages, the plain baseline for each |
| `78b9b1312235fb7bf7bfac335e1c393a-67-29` (plantakes) | `catalog/plan-takes-late-record`, d23dbb245 | 15.0 h | the same 121 |
| `lr-mut`, local | `catalog/head-names-unwritten-part`, d7d6098a4, these images | 0 | all 122 |
| `lr-plain-b`, local (supporting only) | plain, d23dbb245 | 0 | 121 |

The 122nd message is `erasure: a completion is written only once every bucket open at its acknowledgement is judged` (#4728). ravel-server declares it, and it belongs to the lifecycle-gc workload. It is newer than both exports and unhit locally, so it is expected unreached.

The plantakes export's counterexamples on its own two fence properties are that mutant working, not a baseline; the TSV says so on those rows.

d23dbb245..d7d6098a4 is 36 commits. Under `antithesis/catalog-maintenance` it changes the README, `mutant-tsv.sh` (catalog 6 to 7), one log line in `local-run.sh`, and the driver: the final multiset check now also asserts the scan upper bounds (#4735). In crates and services it adds this mutant (`crates/ravel-catalog/src/fold.rs`, `crates/ravel-invariant`), the #4728 erasure completion check in `services/ravel-server/src/maintain.rs` and its capture-lane tests, and the 0.37.0 version pins. No plain local run was made at d7d6098a4 (none was asked for), so the plain local column is `lr-plain-b` at d23dbb245 and is supporting evidence only.

`catalog: every object HEAD names exists` had 303 examples and 0 counterexamples in the plain export, and 237 and 0 in the plantakes export. Export counts are examples across branches, not independent evaluations.

### Expected set

There is one row per message in `expected-set.tsv`. Its columns: message, type, process, the plain class and band, the mutant class and band (`as plain` where they agree), then the local mutant counts (hits/true/false, SDK lines), the local plain counts, and each export's examples/counterexamples. This run is gated on the mutant columns.

The plain classes are the r4561 expected set's, with two changes:

- The three `resharding:` grace rows move from expected-unreached to risk. Both r4561 exports reached them under plain faults: an s3proxy outage fails the provisioning-record refresh, as the reshard profile's `refuse-read` does (the r4561 result).
- The new `erasure:` row is added as expected-unreached.

The mutant columns differ from the plain ones on seven rows:

- `catalog: every object HEAD names exists`: expected-false.
- Four rows are risk under the mutant:
  - the Always `catalog: a sweep never deletes an object the current HEAD names`;
  - three that `local-run.sh` requires: `catalog: sweep deleted a superseded compaction input`, `catalog: a token read ran after its input commit record was swept` and `commit: a commit token's stale-answer evidence read evaluated`.
- `catalog: HEAD was overwritten with garbage through raw S3` and `catalog: inspect reported a corrupt HEAD` stay expected-hit, with a note. Both were unhit in `lr-mut`. The drawn `corrupt_head` rule fires at `weighted_booleans(0.1)` and needs only a known HEAD key, so the mutant does not starve it. r4561's mutant local run also left the garbage row at 0/0/0. The inspect row fires when `catalog inspect --json` fails with "is corrupt" after that rule. r4561's mutant local run left both rows at 0/0/0, and both r4561 plain local runs hit both. Both exports reached the two rows 70 to 136 times.

**Why the four are risk and not expected-unreached.** The workload README at d7d6098a4 names these four as expected unreached under this mutant. That rests on the local mutant run at the #4744 head, which reported "4 other gate(s) failed in this mutant run". The mutant local run at these images reached all four, each with at least one true and the sweep Always with no false. In the driver's SDK file, the sweep and swept-token lines come after the property's false line. So the README's reading does not hold in every timeline: one local run reached the four and one did not. Either outcome is expected. An unreached row among the four is neither a miss nor a finding. A counterexample of the sweep Always is a finding unless its example shows the mutant's direct effect (below).

| Class (mutant) | Always | Reachable | Sometimes | Unreachable | AlwaysOrUnreachable | Total |
|---|---|---|---|---|---|---|
| expected-hit | 23 | 25 | 19 | 0 | 0 | 67 |
| expected-false | 1 | 0 | 0 | 0 | 0 | 1 |
| expected-unreached | 10 | 22 | 4 | 8 | 1 | 45 |
| risk | 2 | 4 | 3 | 0 | 0 | 9 |

- **Expected-hit** is the r4561 expected-hit set less the property and the four. Every `REQUIRED` literal of `local-run.sh` is expected-hit except the three above, which are risk.
- **Expected-unreached** is 28 other-area rows at Failing 0/0 in both exports, the new `erasure:` row, 7 `resharding:` rows (this profile reshards nothing), the 8 Unreachable and the 1 AlwaysOrUnreachable. The last 9 pass at 0/0.
- **Risk**: the four, the three grace rows, `gc: a failed hold re-read skips a delete batch` (0/0 plain, 3 plantakes) and `server: a graceful drain did not complete cleanly` (0/0 in both; a hit is read together with any container exit).

**Set-level checks** (each is a miss if false):

1. The export holds exactly 122 SDK assertion properties, plus `Antithesis SDK version is supported` and `main/first_start_workload`, so 124 rows in the triage's SDK table. The mutant images register no extra literal: `inv_mutant!` emits only a const assert. Any other count is reconciled before triage.
2. Every Always and AlwaysOrUnreachable has 0 counterexamples, in any area, except the property.
3. Every Unreachable has 0 hits.
4. Owned rows (`catalog: `, `clock: `) and the rows `local-run.sh` requires by name: each expected-hit row is reached and none fails. An other-area expected-hit row that goes unreached is noted, never a miss.
   - Predicted failing total: 37 to 46. The floor is the 36 expected-unreached Always, Reachable and Sometimes rows, plus the property. The ceiling adds the 9 risk rows.
   - For comparison, the plantakes export failed 38: its 2 fence properties, 35 expected-unreached rows and one risk row. Its three grace rows passed.
   - Checked against the local run as sets: `lr-mut`'s `would-fail.tsv` (49 rows) is `lr-plain-b`'s 45 plus exactly four, with none removed. The four are the property, the new `erasure:` row and the two drawn corrupt-HEAD rows.
5. Outside the SDK: `No unexpected container exits` and `No unexpected crashes` pass. `No unexpected container exits` may fail only with exits that are the drain timeout under a proxy outage, checked from the exit logs. `No Antithesis errors` and `No Antithesis session errors` pass.

**Bands.** Each expected-hit row's band is >= 1. For a sometimes that means >= 1 true; its false evaluations are not violations. Each expected-hit Always's band is also 0 counterexamples. The TSV quotes the local and export counts beside each band. The volume predictions below are inferences, recorded so that a surprise shows. They are not gates, except where the miss column says so.

| Figure | Predicted | Miss |
|---|---|---|
| property, examples + counterexamples | 50 to 400 (the audit's cadence does not depend on the mutant: plain 303, plantakes 237; some audits under the mutant may end with no verdict) | 0: blocks (unreached) |
| property, counterexamples | 1 to 300 (most audits of a HEAD a server fold published) | 0: blocks |
| property, true | 0 to 300 (a HEAD the driver's `ravel-cli` published, or one naming only reused parts) | none: not gated |
| `catalog: every data object the catalog resolves exists`, evaluations | 10 to 300 (it runs only when `rlog footprint` resolves everything, which a missing part can prevent) | 0: an owned expected-hit row unreached, a miss |
| `catalog: the system recovers once faults stop`, true | 10 to 60 (plain 24, plantakes 37) | below 5 |
| `catalog: compaction preserves the acked multiset`, true | 1 to 50 (plain 28, plantakes 45) | 0: a harness miss |

The local counts are SDK lines, not evaluations. The local SDK writes only the first evaluation of each outcome per process. So `lr-mut`'s 2/1/1 for the property means it was evaluated true at least once and false at least once, not twice in all.

### Mutant

ADR-4326 decision 3 and the gap-mutants amendment: the mutant passes only when its tsv property (`formal/tla/catalog/antithesis-mutants.tsv`) has a counterexample. A property with no evaluation shows as Failing at 0/0, the same as one that went false, so only a counterexample count of 1 or more counts as false. The same definition applies to "no other Always fails": a must-hit Always left unreached is not a counterexample. It is read against its class in the expected set.

| Property | Verdict |
|---|---|
| >= 1 counterexample, and the one read names a `snap/*.csnap` key in `missing.first` | pass |
| >= 1 counterexample, but the one read has `missing` empty and only `parse` set | blocks until read: the audit's text and JSON forms of `catalog inspect` disagreed. Read a second counterexample. If none names a missing part, the run blocks, and the parse disagreement is a finding against the audit. |
| evaluated, 0 counterexamples | blocks: the property held under the mutant, so it is vacuous here; a finding against the property; no blind rerun |
| 0 evaluations (Failing 0/0) | blocks: the audit never reached a verdict; no blind rerun |

**How the property is checked.** The properties export carries counts and moments only. So one counterexample is read with `snouty runs logs <run> <input_hash> <vtime>` at its moment:

- Its details give `head_key`, `created_unix_ns`, `named`, `listed` and `missing`. `missing.first` must be a `t/<tenant>/catalog/<signal>/snap/<hour>.<hash>.csnap` key.
- Where the log shows it, the HEAD with that `created_unix_ns` was published by a server fold (ravel1, ravel2, maint1 or maint2), not by the driver's `ravel-cli`. The local logs did not show this: neither the server logs nor the s3proxy log name the missing part's PUT or the HEAD's publisher. So this item may stay unread, and the verdict does not wait on it.
- One true example is read too where one exists, to say which kind of HEAD it audited.

Where a log cannot be read, that part stays local-only evidence and the report says so.

**The mutant's direct effect**, for reading any other row: a read, an inspect or a footprint that fails with not found on a `.csnap` part key that a server fold named in HEAD, and what follows from that failure. The mutant local run's server logs hold 180 not-found lines, 144 of them naming a `.csnap` key, from the fold's rebuild and from SQL queries; `lr-plain-b`'s hold none. The rows a missing part could move are named in advance:

- `catalog: the system recovers once faults stop`;
- the token-read rows (`catalog: a token read returns each acked record of its write exactly once` and its `ran after` sometimes);
- the multiset rows (`catalog: compaction preserves the acked multiset` and `catalog: no scan shows a phantom or an excess copy`);
- `catalog: every data object the catalog resolves exists`.

A counterexample on any of them is read from its moment. If the read or scan behind it hit a HEAD naming a missing part, it is the mutant's direct effect: reported, not a product finding. One case goes to the owner as an observation: a server answering a read successfully with records missing, rather than failing it. If the counterexample is not tied to a missing part, it is a finding.

**Collateral.** None is expected beyond the rows above. `lr-mut`'s `violated.tsv` holds exactly the property. It reported no other gate, and `never-hit-owned.tsv` is empty.

### Budget and stop rules

Billing basis: the 16 cap-12 runs from 2026-11-21 to 2026-11-24 billed 14.2 to 15.2 h (median 14.6), cited from the #4561 pre-registration. The ADR-4326 gap-mutants amendment lists five cap-12 runs at 14.6 to 15.2 h, the last three on 2026-11-28: c831d447 14.7, 78b9b131 15.0 and ec3149f0 14.6.

| Item | h |
|---|---|
| rgap1-mutant, cap 12, expected bill | 14.2 to 15.2 |
| Reservation | 16 |
| Free now (shared 1200 h ceiling) | 192.9 |
| Left after the run | about 177 to 179 |

The 192.9 is the shared ledger: 1200 less every Antithesis run billed (1007.1 h, all in 2026-11). `snouty runs usage --rollup month` resets on 2026-12-01; the ledger does not. A launch in December rechecks the free hours as 1200 less the November total and the December total.

Stop rules:

1. The verdict table above. Every row but the first blocks, and none is rerun blind. A pass on everything else with the property unreached, or evaluated and never false, blocks.
2. Any Always or AlwaysOrUnreachable counterexample outside the property, or any Unreachable hit, is triaged. It is filed unless its example shows the mutant's direct effect. The mutant verdict is still read on its own terms.
3. Billing: a run billing over 17 h stops any further launch until the bill is explained. Any rerun is outside this reservation and needs the owner's go. The gap-mutants amendment's 15.2 h rerun reserve is not drawn without that go.
4. A run that did not complete, or set-level check 1 or 5 false: triaged before any further launch. An incomplete run is never counted met.

### What counts as a finding

- The property evaluated under the mutant with no counterexample: it is vacuous against its mutant in Antithesis.
- Only parse-only counterexamples of the property: the audit's two inspect forms disagree, and no missing part was seen.
- Any Always or AlwaysOrUnreachable counterexample in any other row, unless its example shows the mutant's direct effect.
- Any Unreachable hit.
- A container exit outside the drain-timeout shape.

The property unreached, or an owned expected-hit row unreached, is a miss in the harness, not a product finding. An unreached row among the four risk rows is neither.

### Stamp

**Ref.** main d7d6098a49f1a13623ea343cd3cde2330f34f4ab ("docs(antithesis): list what the unwritten-part mutant leaves unreached"), the last commit of #4744 (merged 2026-11-29T15:33:09Z) and origin/main at the build. `launch.sh` refuses unless the checkout equals the images' `org.ravel.antithesis.ref`, so the launch runs from a checkout at d7d6098a4.

**Images** were built on the gcp1 host from a clean worktree (dirty 0). `scripts/build.sh all` ran 15:38:39 to 15:52:38Z, then `MUTANTS=1 scripts/build.sh all` ran to 16:03:46Z; both returned rc 0. Every image is labelled `org.ravel.antithesis.ref=d7d6098a49f1a13623ea343cd3cde2330f34f4ab`:

| Tag | Image ID | Features |
|---|---|---|
| `ravel-antithesis-server:catalog-maintenance` | sha256:fb7f4ada9e6b5520dbff732a732fb58a5ac7f0f9e9034a8b0f01b51ce371d2ed | sql,antithesis |
| `ravel-antithesis-driver:catalog-maintenance` | sha256:921fca6d8a53d3d3083b090bef1178f57119811b81afad80553c2faf1221a24d | |
| `ravel-antithesis-server:catalog-maintenance-mutants` | sha256:b5bf01876e14701511e92375d610e51f14d5a1142f38b613e01b07812b151419 | sql,antithesis,antithesis-mutants |
| `ravel-antithesis-driver:catalog-maintenance-mutants` | sha256:7241a80f0648e06677453ff355df48e5d0dc81653f93ea3df54b6dfe82e88f0f | |

The run uses the two `-mutants` images. Build check lines:

- `ravel-server`, `driver`, `driver-reshard`, `s3-proxy` and `ravel-cli-ant` each "links the shim and carries sancov sections", in both builds.
- `driver` "holds the reshard literal: no"; `driver-reshard` "yes".
- `catalog: 7 mutants (expected 7)`, `resharding: 2`, `maintenance: 2`.
- `ok ravel-antithesis-server:catalog-maintenance-mutants: /symbols/ravel-server registers the 11 mutants (catalog 7, resharding 2, maintenance 2)`.

**Local run at those images** (0 Antithesis hours, ADR-4326 decision 3): `RAVEL_ANTITHESIS_MUTANT=catalog/head-names-unwritten-part scripts/local-run.sh` (`lr-mut`, 16:04:59 to 16:34:36Z), rc 0. It ran under `flock /root/.gcp-docker.lock` with no other ravel-antithesis stack running, open-file limit 65536, and `down --remove-orphans` afterwards.

- It printed `mutant OK: catalog/head-names-unwritten-part violated "catalog: every object HEAD names exists"` and `assertions: 122, would fail: 49`. It printed no "other gate(s) failed" line, and `never-hit-owned.tsv` is empty.
- `violated.tsv` holds exactly the property.
- The property had 2 SDK lines, both in the driver:
  - true: `named` 1, `listed` 23, `missing` 0;
  - false: HEAD `t/646219ab819d2b585711f6f13f4368c7/catalog/l/HEAD`, `created_unix_ns` 1795977377939591348, `named` 1, `listed` 38, `missing` count 1, first `t/646219ab819d2b585711f6f13f4368c7/catalog/l/snap/20261129T16.e8d752ed4cac92b4.csnap`, `parse` null.
- That HEAD was created 5.8 s after the eventually's 9000 s clock jump landed. Which process published it, and which published the true one, was not traced in the logs.
- The four rows the README names were all reached, each with >= 1 true, after the false line in the driver's file:
  - `catalog: a sweep never deletes an object the current HEAD names`: 1/1/0 on maint2;
  - `catalog: sweep deleted a superseded compaction input`: 2/1/1;
  - `catalog: a token read ran after its input commit record was swept`: 2/1/1;
  - `commit: a commit token's stale-answer evidence read evaluated`: 3/3/0.
- `lr-mut`'s `would-fail.tsv` is `lr-plain-b`'s 45 plus exactly four rows, with none removed.

**Expected set**: `expected-set.tsv`, 122 rows plus a header, sha256 3f0e1965bddf5e172c6fad7601d8b72c7316811396fd5c487792abcde0379153. It was built by `tools/expected_set_gap1.py` from the r4561 expected set, the `lr-mut` and `lr-plain-b` catalogues, and the two exports.

**Budget**: `snouty runs usage --rollup month` shows 2026-11: 55 runs, 1007.1 h, so 1200 - 1007.1 = 192.9 h free. No run is in progress: in `snouty runs list`, the latest run completed 19 hours ago.

**Verified state, 2026-11-29T16:39Z**:

- Verified:
  - the four image IDs and their ref label, read after the build, before the local run and after it, unchanged;
  - the 11 mutant names registered in the mutant server image, catalog 7;
  - the local run's exit status, `violated.tsv`, `assertions.tsv`, `would-fail.tsv` and the mutant OK line;
  - the month's usage and the run list above;
  - the host idle afterwards, with no `ravel-antithesis-catalog` container left.
- Not verified, required before launch:
  - `scripts/launch.sh` pushing both `-mutants` images and the config image, and the pushed digests (the push prints them);
  - `snouty validate` on the config, which `launch.sh` runs unless `SKIP_VALIDATE=1`;
  - the four image IDs re-inspected and equal to this table;
  - `snouty runs usage` rechecked just before the launch.
