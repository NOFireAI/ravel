# ADR-0066: format migration machinery and restart-free tenant lifecycle

Status: Accepted

Amends: ADR-0051 (section 3), ADR-0055 (the role table, `sys/auth` and `t/<hash>/config`)
Supersedes: ADR-0027 (at first public release, the single-supported-version policy)
Amended-by: ADR-0531, ADR-1133, ADR-1331, ADR-1746, ADR-2135, ADR-2707, ADR-3130, ADR-4233, ADR-5812 (when implemented)

## Context

This ADR closes two gaps: no data-format migration machinery, and
tenant-lifecycle changes requiring a fleet restart (maintenance
discovers tenants live, but ingest auth maps and provisioning stay
config-bound; ADR-0052 gives an additive proto-field precedent but no
general migration harness).

Every persistent format in Ravel is a frozen contract, and nearly every one is already version-tagged in its encoded bytes with a fail-closed check. The gap is not detection; it is that nothing exists between "the reader fails closed on an old version" and "wipe the bucket". ADR-0027 made that explicit and temporary: "No migration tooling. Development object stores holding pre-v5 objects are wiped or re-ingested. Acceptable only because nothing has shipped" (decision 6), and "this policy expires at the first public release" (decision 7). ADR-0032 (RLOG v2) and ADR-0045/0054 (RSPAN) applied the same single-version, no-dual-reader policy, each noting it is a pre-release state, not a standing rule. This ADR builds what ADR-0027 decision 7 promises, before the formats are frozen in anger.

### What is already versioned, per format

**Bulk data objects.** All three carry a 16-byte trailer with a crc-covered u16 version and a 4-byte format-family magic, and fail closed on any version other than the single supported one:

- RSEG (metrics): magic `RSG1`, version 6 only (`crates/ravel-segment/src/format.rs:47`, gate `reader.rs:85-87`), typed `SegmentError::UnsupportedVersion(u16)`. The nested SERIES_IDX section carries its own version byte with its own typed error (`sparse.rs:52`, `:167-170`).
- RLOG (logs): magic `RLG1`, version 2 only (`crates/ravel-logseg/src/footer.rs:22`, gate `:250-254`), but the error is stringly typed (`LogSegError::Corrupted(format!(...))`), not a distinct variant. The nested POSTINGS section is the one multi-version decoder in the tree: it accepts versions 1 and 2 and records which it saw (`postings.rs:350-354`, `:521-522`; ADR-0049's deliberate carve-out).
- RSPAN (spans): magic `RSP1`, version 3 only (`crates/ravel-rspan/src/footer.rs:16,24`), also stringly typed.

**Commit-family metadata records** (immutable protobufs, field numbers frozen): `CommitRecord`, `CompactionRecord`, `RetentionTombstone` each carry their own `format_version` (= 1) with a typed check (`crates/ravel-commit/src/record.rs:127-131`; true of `CommitRecord` only until the 2026-09-08 amendment below made it true of all three), and `CommitRecord.segment_format_version` (proto field 17) plus `CompactionPart.segment_format_version` (field 11) record the trailer version of every live data object. The catalog therefore knows the format version of every live segment without a single data-object GET. `ravel-cli maintain audit-versions` (`services/ravel-cli/src/maintain.rs:277-408`) already exploits this: an operator-triggered walk of a whole tenant, histogramming live L0/L1 objects by version from commit and compaction records alone, exiting nonzero on any anomaly. Its own doc comment states the gap this ADR closes: "there is no migration path, only this report".

**Catalog snapshot objects** (derived state, rebuilt continuously by the fold): `.csnap` parts have magic `RCS1` + envelope version byte + a redundant header `format_version` cross-check (`crates/ravel-catalog/src/snapshot_format/part.rs:95-133`); `.npost` postings have magic `RNP1` + version byte; the HEAD is a bare protobuf with `format_version` checked at `snapshot_format/head.rs:29-33`. One hazard found in this survey: the fold treats any HEAD decode failure, including `UnsupportedHeadVersion`, as `HeadState::Corrupt` and CAS-overwrites it (`crates/ravel-catalog/src/fold.rs:866-869`, `:796-798`). Under a rolling upgrade a lagging process would clobber a newer-format HEAD written by an upgraded one. Migration machinery makes this path load-bearing, so Decision 2 fixes it.

**Sys/control objects**: `TenancyMarker`, `TenantRecoveryManifest`, `ProvisioningRecord`, `GcConfig` all carry `format_version` documented as a reader floor: "a reader that only knows a lower version refuses rather than misreading a future layout as v1" (`proto/ravel/sys.proto`). ADR-0052 established the additive-evolution precedent in writing: adding the `generations` field did not bump the floor, with the reasoning recorded inline in the proto.

**Identity and token encodings** (`crates/ravel-types`): versioned by domain separation rather than a readable tag. `SeriesId` hashes the literal prefix `ravel-series-v1\0` (`lib.rs:415`); the version is hashed, never stored, so a bump is a silent identity split, not a decode error, and no v2 domain string has ever existed. `TenantHash` derivation is the one identity format with deployment-level pinning: the immutable `sys/tenancy` marker records the scheme and a process whose build disagrees refuses to start (ADR-0050 §3). The commit token carries a literal `v2:` prefix but an unknown version collapses into the same flat `TypeError::InvalidCommitToken` as garbage input (`lib.rs:526-554`).

**Object key layout**: no version component anywhere, by design. A v6 and a hypothetical v7 RSEG share the `.rseg` suffix (`crates/ravel-commit/src/keys.rs:15-17`); the only key discriminators are suffix and level directory. Version truth is byte-level plus commit-record metadata, and this ADR keeps it that way.

### Prior format changes, in practice

RSEG went v1 through v6. Through v5 every bump kept a dual reader dispatching on all prior versions; ADR-0017 called out the cost of a "third permanent reader-dispatch branch", and ADR-0049 recorded the sharper datum that hand-mirrored version literals cost "sixteen sites across three tasks for the RSEG bump alone". ADR-0027 then deleted all but the latest version and declared the single-version pre-release policy; ADR-0032 (RLOG v1 to v2) and ADR-0054 (RSPAN v3) followed it with "no dual-reader path". ADR-0050 shipped the tenant-hash v2 scheme with, in its own words, "the entire migration story" being that pre-existing buckets are pinned unkeyed permanently — and its rejected alternative 4 is precisely the rewrite-everything migration this ADR must also reject. ADR-0052 changed a persistent contract additively (generation-versioned `shard_count`, no data movement) and, in its hybrid alternative, explicitly left open "optional background re-generation compaction later (rewrite an old generation's L1 parts through the existing compaction supersession machinery, which already handles token-to-superseded-object resolution)", noting it "needs its own ADR". Decision 5 below is that ADR-ed rewrite machinery, generalized to format versions.

Two structural facts about compaction bound what "rewrite" can mean:

- Every compaction output is a brand-new object PUT with `CreateIfAbsent`, stamped with the current format version (`crates/ravel-maintain/src/build.rs:70-72`, `rlog.rs:103`, `rspan_codec.rs:80`), superseding its inputs through the compaction record. Rewrite-shaped migration inherits durability, custody (ADR-0042 holds bind to objects; sweep is hold-aware), and commit-token resolution for free only if it rides this exact path.
- RSEG compaction copies page bytes verbatim, never decoded (`build.rs:1-14`; ADR-0018: "a re-layout, not a rewrite"). So the existing compactor can carry a trailer/section-layer version bump but not a page-grammar change; a page-grammar migration needs a true decode-and-re-encode primitive that does not exist today (it has since shipped; see the 2026-09-12 amendment below). RLOG and RSPAN compaction genuinely re-encode already.

And one blocking fact: today's readers accept exactly one version, so the compactor cannot open an old-version object at all (`crates/ravel-maintain/src/read.rs:257` via the single-version gates). Any convergence mechanism presupposes the N/N-1 reader window of Decision 1.

The format-change skill already requires every format ADR to answer "the dual-reader question" and keep both read paths "until retention clears the old data" — but nothing today can make old data converge faster than retention, verify that it has converged, or say when the old read path may be deleted. That is the machinery gap. (The skill also still asserts "data written today must be readable by every future version", which the pre-release ADRs contradict; Consequences amends it to state both regimes.)

### Tenant lifecycle today

Every tenant-shaped input is a clap flag parsed once into an immutable `ServerConfig`: the bearer token map (`--tenant-token`, `services/ravel-server/src/config.rs:58`), per-tenant admission limits (`--limits-file`, `config.rs:237`, installed once at `lib.rs:496-503` — `admission.rs:422-424` says outright "changing limits is a restart", codified by ADR-0051 §3), per-tenant retention, indexed fields, alert rules, and `--shards`. There is no SIGHUP handler, no file watch, no reload endpoint (`main.rs:392-410` handles shutdown signals only). The operations guide documents restart as the mechanism: "To add, remove, or rotate a tenant token, restart ravel-server with a different flag set" (`docs/guides/operations.md:1060-1062`). The k8s operator makes the restart structural: a tenant-token Secret change restamps a checksum annotation and rolls the Deployments (`services/ravel-operator/src/reconcile.rs:44,:378,:1010`).

What "narrowed" means, precisely: maintenance, fold, and scrub discover tenants live by LISTing `t/` (`crates/ravel-maintain/src/discover.rs:23`, `services/ravel-server/src/tenant_discovery.rs:47`) — but only when the restriction set is empty. Any deployment using `--tenant-token` gets a startup-frozen allowlist (`main.rs:109` unions token tenants into `config.fold_tenants` once), so a newly onboarded tenant is discovered-but-excluded until restart, and — worse — removing a token to "deprovision" a tenant leaves its data present but no longer compacted, swept, or retention-enforced, since the maintenance cycle iterates only maintained tenants. Deprovisioning as such does not exist; ADR-0019 deferred offboarding and nothing since picked it up.

One mechanism already does restart-free per-tenant config, and it is the model to generalize: `GenerationSwitch` (`crates/ravel-ingest/src/generation.rs:11-59`) caches each tenant's durable `prov` record and re-reads it on a 60s horizon, failing the flush closed if the re-read fails — which is why `ravel-cli provision reshard` changes fleet-wide routing with no restart. ADR-0057 adds the fleet-wide transport shape (self-owned snapshot keys, interval reads off the hot path, staleness rule, last-known-value on read failure). Nothing applies either pattern to auth, limits, or lifecycle today.

## Decision

Classify every persistent format into one of four migration classes with a named convergence mechanism per class; record per-(tenant, signal) format floors in the durable provisioning record so old-version read paths are retired on evidence instead of hope; build the rewrite machinery inside maintenance as a variant of compaction, not a new service; and move tenant lifecycle from process flags to durable control objects with bounded-staleness refresh, the pattern the codebase already trusts twice.

### 1. Version lifecycle policy: N/N-1 window, readers first

From the baseline release, writers no longer always emit N: they emit the activated version, and the window opens at the baseline rather than v1.0; see the ADR-4233 amendment below.

ADR-0027's single-version policy is superseded at (and only at) first public release, exactly as its decision 7 anticipated. From then on, for the bulk data-object formats (Class A below):

- Writers always emit the current version N. There is never a "write the old format for compatibility" mode.
- Readers accept N and N-1. Support for N-1 is deleted only when every bucket's recorded format floor (Decision 3) is >= N; that deletion is its own reviewed change citing the floors.
- Rollout is readers-before-writers: a release that writes N+1 requires a fleet already reading N+1. With Decision 2 this is safe rather than merely intended: a lagging process meeting N+1 data halts loudly instead of misbehaving.
- A version bump still requires an ADR, a version bump, and the format-change skill procedure — the machinery lowers the cost of carrying a transition, not the bar for starting one.
- Version constants stay single-sourced in each format crate (`VERSION_V6`, `footer::VERSION`), which audit-versions and the migration job read, so a bump does not repeat ADR-0049's sixteen-hand-edited-sites experience.

Until first release, ADR-0027 stands unchanged; this ADR's machinery lands exercised by tests and dry-runs rather than by carrying real dual versions in anger.

"First public release" here is settled by ADR-0531 (Accepted 2026-09-19): it is the **v1.0 release**, distinct from the software's first public release at 0.9.0. This decision's N/N-1 window therefore does not open before v1.0: it is staged and not in force at HEAD, which is why the reader window is still single-version and the 0.10.0 (RSEG v6) and 0.12.0 (RLOG v3) deletions acted correctly under ADR-0027's pre-release regime, where a format change may break backward compatibility outright. 0.11.0, which introduced RLOG v4 while keeping the v3 reader, is a deviation from that regime rather than an early start of this decision's window; ADR-0892 closed it.

### 2. Fail-closed-on-newer, everywhere, typed

Every decoder of a persistent format must, on a version newer than it knows, return a typed error distinct from corruption, and no caller may treat that error as absence, corruption, or a miss. (Sole deliberate exception: the local disk cache, where old-version-equals-miss is correct semantics, `crates/ravel-cache/src/disk.rs:143-148`.) Concretely:

- RLOG and RSPAN trailer version failures become typed `UnsupportedVersion(u16)` variants instead of `Corrupted(String)`, matching RSEG.
- The catalog fold distinguishes `UnsupportedHeadVersion` from a corrupt HEAD and fails its cycle instead of CAS-clobbering (`fold.rs:866-869`) — the rolling-upgrade hazard from Context. This is a hard prerequisite for multi-part fold (ADR-0063). The refusal covers a HEAD above `HEAD_FORMAT_VERSION` only; a HEAD below the supported version is rebuilt (see the below-floor HEAD amendment).
- The commit token parser surfaces an unknown version prefix as its own typed error rather than flat `InvalidCommitToken`, so a future v3 token is diagnosable at the client boundary.

### 3. Durable format floors in the provisioning record

Extend `ProvisioningRecord` additively (no reader-floor bump; the ADR-0052 `generations` reasoning applies verbatim) with an append-only list of format floors:

```
message FormatFloor {
  uint32 family = 1;         // enum: RSEG, RLOG, RSPAN, CSNAP, ...
  uint32 floor_version = 2;  // no live object of family < this version
  sfixed64 raised_unix_ns = 3;
  string raised_by = 4;      // job identity, informational
}
repeated FormatFloor format_floors = 7;  // CAS append, like generations
```

A recorded floor F for family X asserts that no live object of family X below version F exists for this (tenant, signal). Floors are raised only by the verification step of the migration job (Decision 5) after an audit-versions enumeration over current commit and compaction records comes back clean at >= F, and never lower. The load-bearing consumer is release engineering: deleting version V's read support is legal only when every bucket's floor exceeds V — a checkable fact, where today there is only ADR-0027's wipe-and-hope. This is deliberately the ADR-0052 shape: version facts live in the per-(tenant, signal) durable record, appended under CAS, never rewritten.

ADR-1746 amends this decision: a floor also records the basis of the audit that raised it, a stored floor counts as evidence only when re-classified `Current` against current records, and a writer below a floor warns at startup and refuses in the write path. That writer policy (ADR-1746 decisions 3 to 5: the startup warning, the write-path refusal, and the `--write-below-format-floor` override) has shipped; ADR-1746's writer policy shipped amendment records where each check sits. `family` shipped as a lowercase string rather than the enum sketched above; see the `family` string amendment below.

### 4. Convergence, by migration class

**Class A — bulk data objects (RSEG, RLOG, RSPAN).** Large, immutable, never rewritten in place. Three convergence forces, in preference order:

1. Retention: old-version objects age out with their hour buckets at zero marginal cost. Deployments whose retention window is shorter than their release cadence converge on this alone. (Narrowed to versions this build can read by the 2026-09-13 amendment below.)
2. Rewrite-on-touch: compaction outputs are always current-version, so L0 converges through the normal maintenance loop once the N-1 reader exists. Additionally, maintenance treats "live L1 part with `segment_format_version` < current" as compaction-eligible at low priority under the existing maintenance cost budget, so compacted data converges opportunistically too. Caveat honored from Context: this carries trailer/section-layer bumps through the existing verbatim-copy pipeline; a page-grammar bump routes through the re-encode primitive of Decision 5 instead. ADR-1331 narrows this force to compaction parts: a rewrite record's below-target parts are reported as a blocked bucket with a reason and are not migrated. How a re-encoded compaction part set supersedes its predecessor is set by the force 2 superseding-record amendment below.
3. The operator-triggered migration job (Decision 5) for the tail neither force reaches fast enough, and for verify-and-raise-floor.

**Class B — derived catalog objects (.csnap, .npost, HEAD).** Rebuildable from commit records by construction; the fold rewrites them continuously. A version bump needs no migration tool: the upgraded fold emits the new version, supersession GCs the old parts, and dual-read is needed only across the rolling-upgrade window. Multi-part fold (ADR-0063) is exactly such a bump and is this rule's first consumer.

**Class C — immutable metadata records (commit records, compaction records, tombstones, sys/* objects, idempotency markers).** Never rewritten; commit-record immutability is a repo invariant and migration machinery gets no exemption. Default evolution is additive protobuf change (frozen field numbers, new fields only — the ADR-0052 precedent, now normative). A genuinely incompatible change requires a new record kind under a new key suffix, dual-listed alongside the old kind until retention tombstones the old records' hour buckets; the reader-floor `format_version` these records already carry keeps an incompatible in-place edit detectable and refused. **(Corrected by the R1 amendment below: "never rewritten" holds for the commit-family records and the write-once sys/* markers, NOT for the several sys/* records that ARE rewritten whole under CAS. For those, additive-only is unsafe without a version bump.)**

**Class D — identity and domain-hash encodings (series-identity domain string, tenant-hash scheme, commit-token version).** Not migratable by generic machinery: a bump splits identity rather than failing a decode. The obligation here is containment, not migration: the active version is pinned per bucket in a durable control object — the `sys/tenancy` `TenantHashScheme` pattern, extended to record the series-identity domain and token version — and a process whose build disagrees refuses to start. An actual identity re-key is out of scope here; each such event is its own ADR (as the unkeyed-tenant-hash re-key already is).

### 5. The migration job: a compaction variant, resumable, verifying

A new maintenance operation, `ravel-cli maintain migrate`, also runnable under server maintain-mode, per (tenant, signal, format family, target version):

- Discovery walks commit and compaction records (the audit-versions enumeration; never LISTs data objects) selecting live objects with `segment_format_version < target`.
- Rewrite is a single-input compaction: read the old object with the N-1 reader, decode and re-encode with the current writer (the new primitive; RLOG/RSPAN reuse their existing re-encode paths, RSEG gains one), publish through the existing compaction publish path — new `CreateIfAbsent` object, compaction record superseding the input, record-count conservation check (sum in == sum out) — so the old object becomes sweepable exactly like any superseded input. Commit-token resolution and ADR-0042 custody continuity are inherited from the supersession machinery, which ADR-0052's hybrid alternative already identified as the sanctioned vehicle; held buckets defer deletion via the existing hold-aware sweep, so a migration never fights a legal hold.
- Resumability: a durable per-(tenant, signal, family) cursor in the advisory CAS maint-cursor pattern (`crates/ravel-maintain/src/scan.rs`), so a killed job resumes rather than restarts. Rate and cost ride the existing maintenance budget; the job is idempotent by construction.
- Verification and floor raise: after a clean walk, re-run the audit enumeration from current records; any straggler exits nonzero and the floor is not raised; otherwise CAS-append the floor (Decision 3). ADR-1331 splits that straggler count into raw L0 records, compaction parts, and rewrite record parts, and has the walk migrate the first two only: a rewrite record's parts are reported as a named blocked bucket instead.
- Role: runs under the maintenance credential (ADR-0055). Query and ingest roles never rewrite objects; there is no read-path migration.
- Once leased maintenance (ADR-0065) lands, `migrate` becomes a leased work kind like compaction and sweep; until then it follows today's maintain-mode single-runner rules.

### 6. Tenant lifecycle without restart

Move per-tenant lifecycle state from flags to durable control objects, read on a bounded-staleness horizon — the `GenerationSwitch` pattern (60s refresh, fail-closed on unrefreshable state) with ADR-0057's transport discipline (interval reads off the hot path, staleness rule, last-known-value on transient read failure, a staleness metric).

- **A per-tenant config record**, `t/<tenant_hash>/config` (protobuf with a reader-floor `format_version`, CAS-versioned writes): admission-limit overrides, per-tenant retention, indexed-field config, and a lifecycle state: `active`, `suspended` (refuse ingest/query, keep maintenance), `offboarding` (refuse ingest/query, maintenance and retention keep running until the data is gone). Defaults still come from flags/limits-file at startup; the durable record overrides them per tenant. The admission controller's existing `set_tenant_limits` is re-invoked from the refresh loop, so the hot path is untouched — only the numbers change, exactly as ADR-0057 did for fleet thresholds. ADR-0051 §3 ("changing limits is a restart") is amended by this decision.
- **Auth without restart**: the static bearer-token map becomes a durable `sys/auth` object holding keyed token hashes (blake3 keyed by the deployment key, the tenant-hash-v2 pattern) mapped to tenant ids — never plaintext tokens in the bucket. The resolver refreshes it on the horizon, with an on-miss re-read (rate-limited) so a freshly provisioned token authenticates within seconds, and removal takes effect within the horizon, fail-closed. OIDC/mTLS deployments already derive tenant from claims and are untouched.
- **The maintenance allowlist thaw**: `config.fold_tenants` stops being a startup-frozen union; the restriction set is re-derived each discovery cycle from the durable records, so a new tenant is maintained from its first cycle and an offboarding tenant keeps retention enforcement until empty — closing the removed-token-disables-retention hazard from Context.
- **Operator**: the CRD's tenant Secret continues to hold tokens, but the operator writes the hashed map and per-tenant config objects instead of restamping pod templates; a tenant change becomes a control-object write, not a Deployment roll.
- Staleness semantics are explicit and asymmetric: grants (new tenant, raised limit) may take up to the horizon to appear everywhere; revocations are also horizon-bounded, and the horizon is a documented, configurable constant of the same order as `GenerationSwitch`'s 60s. A process that cannot refresh past a hard multiple of the horizon treats auth-affecting state as stale and fails closed for lifecycle-gated operations, mirroring ADR-0052's prov-staleness rule.

Deleting an offboarded tenant's data is selective deletion's (ADR-0064) mechanism, not this ADR's; the `offboarding` lifecycle state is the hook it consumes.

## Rejected alternatives

**Unbounded dual-read (every reader understands every historical version forever).** The pre-ADR-0027 reality: five RSEG versions in weeks, each dragging a permanent reader-dispatch branch, goldens, fuzz seeds, bench builders, and an amendment layer (ADR-0017 named the cost; ADR-0049 measured the version-literal sprawl at sixteen sites for one bump). Rejected because the cost is recorded history here, and because "every consumer handles every version" spreads that cost to the fold, the compactor, the CLI inspectors, and every future reader. The N/N-1 window plus evidence-based retirement keeps reader surface proportional to two versions, not the version count.

**Stop-the-world offline migration on upgrade.** Rewrite everything to N before the fleet runs N. Violates the deliverable ("does not require rewriting all data at once"); its cost grows with stored volume forever; ADR-0050 rejected exactly this shape for the tenant-hash re-key ("a full copy of every object, plus dual-read during the copy, imposed on every existing deployment at upgrade"), and ADR-0052 rejected it again for resharding — doubling storage and PUT spend, an unbounded degraded window, and dangling every issued commit token. Rejected on the same grounds.

**A dedicated migration service.** Rejected: every compute process is disposable, and maintenance already owns "walk a tenant's records and rewrite objects under a budget" (compaction, sweep, retention, scrub), with leases arriving via ADR-0065. A separate service duplicates that machinery, needs its own credential role under ADR-0055, and adds a standing component for a rare-by-design operation.

**Version tags in object keys (`.rseg7` suffixes or a version path segment).** Would let migration find old objects by LIST alone. Rejected: the key layout is itself a frozen contract, the suffix is version-free on purpose (`keys.rs:15-17`), and commit-record metadata already answers "which version is this object" without a GET. A second source of version truth in keys can only ever disagree with the first.

**Rewrite-on-read (the query path migrates what it touches).** Rejected: it puts writes on the read path, and under ADR-0055 the query role deliberately holds no write grant — a migration mechanism that requires violating the credential boundary is not a mechanism. It also converts read latency into write amplification at the worst moment (a hot query over cold old data).

**Bump protobuf package names (`ravel.commit.v2`) as the versioning mechanism for metadata.** Rejected: package version names the schema namespace, not the data; a package bump forks every message type and call site while the wire bytes stay additive anyway. The existing convention — frozen field numbers, additive fields, per-message reader-floor `format_version` — already covers Class C with none of that churn.

**For tenant lifecycle: SIGHUP / file-watch reload of the limits and token files.** Fixes the restart, keeps the architecture wrong: a file is per-process state, so a fleet applies changes raggedly with no record of who converged, and under the operator the file is a Secret mount whose change already implies a pod roll. Also contradicts the founding invariant that object storage is the only durable backend — tenant existence is durable state and belongs there. Rejected as the mechanism (a dev-mode convenience may still exist).

**For tenant lifecycle: control-plane push (config service or watch channel).** Rejected: a new always-on coordination dependency and a second source of truth against the S3-only architecture. Bounded-staleness polling of durable objects is the established, tested pattern (GenerationSwitch, ADR-0057), and its staleness bound is already this codebase's accepted consistency currency.

## Consequences

- ADR-0027 is superseded at first public release on the terms its own decision 7 set; until then it stands, and this ADR's Class A machinery is exercised by tests and dry-runs. ADR-0531 fixes that point at the v1.0 release, so the supersession, and with it the N/N-1 window, is dated to v1.0 and the machinery stays staged until then.
- The format-change skill is amended: state the format's migration class (A-D) and convergence plan in every format ADR; for Class A, land the N-1 reader before any N writer ships; deleting an old version's reader requires citing every bucket's floor. The skill's "readable by every future version" sentence is corrected to state both regimes (pre-release single-version per ADR-0027; post-release N/N-1 window per this ADR) — today the carve-out lives only inside ADR-0027 and the skill contradicts it.
- `docs/segment-format.md`, `docs/log-segment-format.md`, `docs/catalog-and-mvcc.md` each gain a normative migration paragraph; ADR-0051 §3 and `docs/guides/admission-limits.md` and `operations.md` drop "restart to change"; README/PROGRESS updated in the same commits as the code (doc-currency rule).
- Interaction with multi-part fold (ADR-0063): it is a Class B bump — envelope version bump, fold regenerates, dual-read across the rolling window only. Decision 2's HEAD fix must land before its format change dispatches, or a lagging fold process will CAS-clobber its new-format HEAD during rollout. This ADR should sequence that task first for its benefit.
- Interaction with selective deletion (ADR-0064): its erasure rewrite (read object, drop a subject's records, write new object, supersede) is structurally Decision 5's rewrite primitive with a different conservation predicate (this ADR: exact conservation; ADR-0064: exact minus the erased set). The primitive is built once in ravel-maintain and shared; whichever lands second consumes it. ADR-0064 also consumes the `offboarding` lifecycle state as its whole-tenant entry point. Both ADRs must reference this split.
- Interaction with leased maintenance (ADR-0065): `migrate` becomes a leased work kind when leases land; its cursor and budget design must not assume a single runner in a way it would have to unwind.
- New failure surface accepted: a floor CAS-appended over a stale audit would be a false assertion; hence the raise re-audits from current records after the walk and the whole raise rides behind the same publish-side guards as compaction. Named as an acceptance test.
- New failure surface accepted: bounded-staleness auth means a revoked token can authenticate for up to the horizon; this is documented and bounded, versus today's alternative of a fleet restart per revocation. The fail-closed staleness rule converts an unreachable store into refused lifecycle-gated operations, the same availability trade ADR-0052 made for prov staleness.
- Cost: the migration job's rewrite is a read+PUT per object, bounded by the maintenance budget; floors add one small CAS append per (tenant, signal, family) per migration; tenant-config refresh adds one GET per tenant per horizon per process, the same order as the existing GenerationSwitch reads.

## Out-of-scope findings, reported not fixed

1. **Live rolling-upgrade bug**: the catalog fold treats an `UnsupportedHeadVersion` HEAD as corrupt and CAS-clobbers it (`crates/ravel-catalog/src/fold.rs:866-869`, `:796-798`). A lagging process would overwrite a newer-format HEAD during any future rollout. Folded into this ADR as Decision 2, but it is a live hazard today, independent of whether this ADR is approved, and gates multi-part fold (ADR-0063).
2. **Spec/code contradiction**: the format-change skill asserts "data written today must be readable by every future version" and "keep both paths", but ADR-0027/0032/0045/0054 delete old read paths pre-release; the carve-out lives only in ADR-0027 decision 7. The skill was never amended.
3. **Stale doc pointers**: `docs/adrs/README.md` still lists ADR-0045 as "RSPAN v2 and v3" (amended to v2/v4 by ADR-0054), and `crates/ravel-segment/src/reader.rs:3,:135` and `lib.rs:4` doc comments still say "v5 only" while the gate is v6.
4. Minor: `CommitRecord.segment_format_version` is copied through unvalidated (`record.rs:97`); many tests hardcode `1` and nothing rejects it.

## Amendment: `family` is a lowercase string, not an enum

<!-- amendment-applies: sections="3. Durable format floors in the provisioning record" pointer="`family` string amendment" -->

The implementation shipped `FormatFloor.family` as `string family = 1` (lowercase format-family
id: `"rseg"`, `"rlog"`, `"rspan"`, mirroring each format's trailer magic),
not the `uint32 family` enum sketched in Decision 3. Reason: by the time it
landed, the typed `UnsupportedVersion` work had already established no
family-naming convention — those variants carry only a numeric version, no
family tag — so there was no enum to be consistent with, and a free-form
string keeps a new format family (a future signal, or a sub-format within an
existing one) addable without a proto change, matching the additive-evolution
discipline the rest of this record follows. Decoding enforces `family` is
non-empty and lowercase, fail-closed on either violation, so the field is not
an unconstrained string in practice — see `ravel_catalog::provisioning::FloorDefect`.

## Amendment (R1, #1300): the CAS-mutable sys/* records version on every additive change

<!-- amendment-applies: sections="4. Convergence, by migration class" pointer="R1 amendment" -->

Decision 4's Class C filed every sys/* object as "never rewritten, so
additive-only evolution is safe without a `format_version` bump." That premise
is false for a subset of them, and the additive-only rule applied to that subset
licenses a real data-loss bug: a lagging writer strips fields a newer writer
added.

**The mechanism.** Three sys/* records are rewritten WHOLE under CAS: a reader
reads the record, this build re-encodes it through the field set THIS build
knows, and writes it back. `prost` drops fields it does not know on decode, so a
binary that predates an additive field re-emits the record without it. The
existing reader gates were all the permissive `format_version > CONSTANT` form,
so a lagging binary happily read a newer record, dropped the unknown field, and
CAS-wrote the stripped record back. Three additive fields shipped this way with
no version bump: `ProvisioningRecord.generations` (f6) and `format_floors` (f7),
and `TenantConfigRecord.typed_attr_columns` (f12). The `generations` reasoning
copied into the proto (from ADR-0052) proves only that an old *reader* reads a
new record correctly; it never considered an old *writer* rewriting one.

**Classification of every `format_version`-carrying sys/* message** (enforced by
the enumeration test `crates/ravel-catalog/tests/sys_proto_format_version_classification.rs`,
which fails if a new versioned message lands unclassified):

| Message | Class | Writer / rewrite site | Read set today |
|---|---|---|---|
| `TenancyMarker` | never rewritten (write-once) | `sys/tenancy`, CreateIfAbsent | {1} |
| `TenantRecoveryManifest` | never rewritten (write-once) | `sys/t/<h>`, CreateIfAbsent | {1} |
| `IpcryptPolicyMarker` | never rewritten (CreateIfAbsent; `set-policy` replaces it under CAS with a body built from the local policy file, never from the stored bytes) | `sys/ipcrypt/policy` | {1} (row added by the ADR-4233 R1 rows amendment below) |
| `AdmissionUsageSnapshot` | never rewritten (sole-writer Overwrite, fresh dump) | ADR-0057 snapshot, `PutMode::Overwrite` | {1} |
| `WorkerHeartbeat` | never rewritten (sole-writer Overwrite, fresh dump) | ADR-0065 heartbeat, `PutMode::Overwrite` | **{2}** (version 2 adds the record MAC and version 1 is refused as `missing_mac`: ADR-3130 decision 2) |
| `GatewayHeartbeat` | never rewritten (sole-writer Overwrite, fresh dump) | `sys/gateway/workers/<process_id>`, `PutMode::Overwrite`; no process writes the record yet | {1} (row added by ADR-5812 decision 4) |
| `ProvisioningRecord` | **CAS-mutable** | `provisioning::append_generation`, `raise_format_floor` | **{1, 2, 3}** (3 read, not written: ADR-1746 Release A; 3 is written since the Release B amendment below; {1, 2, 3, 4} since the ADR-4233 R1 rows amendment below) |
| `CompatRecord` | **CAS-mutable** | `sys/compat`, `compat::create_compat` then `update_compat` | {1} (row added by the ADR-4233 R1 rows amendment below) |
| `TenantConfigRecord` | **CAS-mutable** | `tenant_config::set_tenant_config` | **{1, 2, 3}** (3 read, and written only behind the `StorageLayoutWrite` opt-in: ADR-2135's rollout opt-in amendment; {1, 2, 3, 4} since the ADR-4233 R1 rows amendment below) |
| `MetricMetadataRecord` | **CAS-mutable** | ingest metadata sink read→`merge_entries`→write | **{1, 2}** |
| `AuthTokenMap` | **CAS-mutable** | `sys/auth` CAS-replace | {1, 2} (managed_by; floor added in R2) |
| `GcConfig` | **CAS-mutable** | `ravel-maintain::gc_config::set_gc_config` | {1}, ceiling-only gate (stale: {1, 2} with a floor since ADR-1133 decision 4, see the GcConfig read-set amendment below) |
| `CompactionClaim` | **CAS-mutable** | ADR-1029 claim renew/steal/complete | {1}, ceiling-only gate |
| `KeyEpochRecord` | **CAS-mutable** | `ravel-catalog::key_epoch` append-epoch CAS | {1} (floor added in R2) |

The enumeration test does not read this markdown table. It keeps its own
copy of the classification (`classification_table()`), fails when a versioned
message in `proto/ravel/sys.proto` is missing from that copy or the copy
names one the proto lacks, and asserts the copy's read sets for
`ProvisioningRecord`, `TenantConfigRecord`, `MetricMetadataRecord`,
`AuthTokenMap` and `KeyEpochRecord` against each reader's own
`MIN_READ_VERSION..=MAX_READ_VERSION` constants, so a widened gate that does
not update the test's copy fails. This table, and the test's entries for the
other six messages, are maintained by hand (counts updated by the ADR-4233 R1
rows amendment below).

"Never rewritten" covers the write-once markers AND the sole-writer
`PutMode::Overwrite` snapshots (`AdmissionUsageSnapshot`, `WorkerHeartbeat`): each
of those is a fresh dump of the owning process's live state, never a
read-modify-write of prior bytes, so no peer strips them. The CAS-mutable rows
are the ones the false premise endangered.

**The rule.** A CAS-mutable sys/* record bumps `format_version` on every additive
change, sequenced readers-before-writers: the release that TEACHES readers to
accept version N+1 ships and rolls out fully BEFORE any writer emits N+1, and a
rewrite path refuses a record newer than the writer can reproduce byte-for-byte
rather than strip it. This is exactly the precedent `AuthTokenMap` set for
`managed_by` (ADR-0072 decision 4 amendment, #897): a purely additive `optional`
field still bumped the map's `format_version` to 2 and required every
`ravel-server` to understand 2 before any writer stamped it, precisely so a
lagging reader fails closed instead of silently mishandling the record. The
generalization here is that a CAS-mutable record must do this even though the
field is additive, because the danger is not an old *reader* misreading the
layout (additive fields are safe for that) but an old *writer* re-encoding the
record without the field.

**R1 (this change, #1300).** The reader half, for the three records whose gates
were permissive: `ProvisioningRecord`, `TenantConfigRecord`, `MetricMetadataRecord`
now accept the read set exactly {1, 2} and their CAS rewrite paths refuse a
record whose version exceeds what this build's writer stamps (1 as of R1; see
the R2 amendment below, which raised it to 2),
preventing the strip before any version-2 writer exists. The accepted set is a
set with a floor, not a ceiling: each reader gate rejects a version below 1 as
well as one above 2. (R1 reported both sides with one typed
`UnsupportedVersion` error; R2 split them, see below.) A
version-0 record — a valid-shaped record from a writer that never stamped
`format_version` — is therefore refused rather than admitted and later rewritten
as version 1 by a CAS path; whether any pre-release binary ever wrote such a
record into a live bucket is unknown, which is exactly why the gate is a set and
not a ceiling. The two-release split is
not optional: `ProvisioningRecord` is read on the ingest hot path by
`GenerationSwitch`, which fails a flush CLOSED on a read failure, so a
single-release reader-and-writer bump would be a fleet-wide ingest outage during
any rolling upgrade. R1 is the readers; **R2** (a later task, after this reader
is fleet-wide) is the writer flip that stamps 2 with a new additive field and
models it.

**R2's obligation.** R2 flips the writer to stamp 2. The read set stays {1, 2}
and the rewrite paths stop refusing 2, because 2 becomes what this build's writer
itself produces. Until R2, a version-2 record cannot exist (every writer stamps
1), so R1's refusals only ever fire during a mixed-version window the R2 rollout
opens. See the R2 amendment below for what actually shipped.

**A note on `MetricMetadataRecord`'s serve path.** Its record is read by two
callers with opposite obligations: the ingest sink merges and CAS-writes it back
(a rewrite, which must stay strict) and the query `/api/v1/metadata` cache serves
it read-only (which must not fail closed on a version it will never rewrite). R1
splits the read accordingly rather than forcing both through one function.
`read_metrics_meta` stays strict: it returns the CAS version a caller writes back
with, so it refuses a version-2 record and keeps the sink from stripping.
`read_metrics_meta_for_serve` is the read-only decoder for the cache; it applies
the shared `decode_body` gate ({1, 2}) and does NOT apply the rewrite refusal, so
a record above what this build rewrites has its readable fields served rather
than turned into an empty snapshot. BOTH of the query metadata cache's reads —
the inline fill and the background refresh — call the serve reader; the strict
`read_metrics_meta` survives only on the paths that write the record back (the
ingest metadata sink and the server's metadata sink task). An earlier
draft of this amendment accepted "serve an empty record for one horizon" on a
version-2 record during an R2 rollout as a bounded cost; the split removes that
degradation, so it is no longer a trade-off this ADR accepts.

**The four never-audited records.** `TenantRecoveryManifest` and
`AdmissionUsageSnapshot` are never-rewritten (write-once and
sole-writer-overwrite respectively), so they carry no strip risk. `GcConfig`
(ravel-maintain) and `KeyEpochRecord` (ravel-catalog `key_epoch`) ARE CAS-mutable
and, at R1, still carried the permissive reader gate; neither has an additive
field shipped past version 1 today, so neither is a *live* strip instance, but
both would be if an additive field lands before their gate is widened.
`CompactionClaim` (ADR-1029) is likewise CAS-mutable with a permissive gate and
no post-v1 additive field. R1 did not touch any of their gates. R2 fixed
`KeyEpochRecord`'s (it lives in this crate); `GcConfig` and `CompactionClaim`
remain flagged for their owning tasks in ravel-maintain and ravel-fleet
(`GcConfig`'s gate has since been closed to {1, 2}; see the GcConfig
read-set amendment below).

**Rejected R1 alternatives** (and why the reader-set-plus-rewrite-refusal shape
won): an unknown-tail bytes field to carry unmodeled fields across a rewrite (its
own format decision, hand-rolled decoders for three messages, and a new field
number on a frozen schema — a bigger change than the bug); a recorded-floor write
gate (a durable read on every CAS path, and it cannot protect the first write
after a bump); and prospective-only (bump only future writers), which leaves f6,
f7, and f12 strippable by every already-deployed binary — the live half of the
bug.

## Amendment (R2, 2026-09-07, #1300): the writer flip, and floors on the last two gates

<!-- amendment-applies: sections="Amendment (R1, #1300): the CAS-mutable sys/* records version on every additive change" pointer="R2 amendment" -->

**The writer flip.** From this change the three CAS-mutable records this crate
owns are stamped version 2 by every writer that emits them:
`ProvisioningRecord` (`validate_or_adopt`, `append_generation`,
`raise_format_floor`), `TenantConfigRecord` (`set_tenant_config`), and
`MetricMetadataRecord` (`write_metrics_meta`). The readers' accepted set is
unchanged at {1, 2}, so every version-1 record any earlier build wrote stays
readable and nothing is migrated. The two CAS rewrite paths on
`ProvisioningRecord` also re-stamp: a version-1 record they append to comes back
as version 2. (`ProvisioningRecord`'s writer has since moved to 3; see the
Release B amendment below.)

**What the flip buys, which is the whole point of the issue.** A binary that
predates R1 accepts only version 1. Against a record this build wrote, it now
REFUSES rather than decoding it, dropping the fields it does not model, and
CAS-writing the stripped record back. That is the fail-closed behaviour #1300
asks for, and it is now the observable behaviour of a real code path rather than
a claim: each of the three record families has a test that seeds a current-writer
record carrying a field this build does not model, hands it to the shared decode
gate instantiated at the pre-R1 bounds (exactly {1}), asserts the typed
above-ceiling refusal, and asserts the stored bytes are byte-identical afterwards
— then flips the stamp to 1 and asserts the same rewrite strips the field, so the
hazard is demonstrated and not merely asserted.

**Rollout precondition, unchanged from R1 and now load-bearing.** This flip is
safe only because R1's readers are already fleet-wide. A deployment that has NOT
rolled out an R1 build must not run an R2 build: `ProvisioningRecord` is read on
the ingest hot path by `GenerationSwitch`, which fails a flush CLOSED, so a
pre-R1 binary meeting a version-2 record refuses the flush. That is the intended
fail-closed direction, but during a rolling upgrade it is an outage, which is
precisely why the bump was split across two releases.

**Deleting version-1 read support is a later, separate change.** It is legal only
when every bucket's recorded `format_floors` for the affected family exceeds
version 1, per decision 3: the floor is raised by the migration job's
verification step after an `audit-versions` enumeration comes back clean, and the
change that drops the read support must cite those recorded floors. Nothing in
R2 authorizes it. Until then the read set stays {1, 2} and a version-1 record is
a first-class readable record.

**The last two ceiling-only gates.** `AuthTokenMap` (`decode_map`) and
`KeyEpochRecord` (`read_epochs_checked`) carried the same defect R1 fixed on the
other three: a `format_version > CONSTANT` test with no floor, so version 0 — an
unstamped record no supported writer produced — was admitted, decoded, and then
re-encoded whole by the next CAS write, stamped at this build's version with any
unmodeled field dropped. Both now gate on a closed set:
`AUTH_TOKEN_MAP_MIN_READ_VERSION..=AUTH_TOKEN_MAP_MAX_READ_VERSION` = {1, 2} and
`KEY_EPOCH_MIN_READ_VERSION..=KEY_EPOCH_MAX_READ_VERSION` = {1}. Neither ceiling
is widened: widening one would start an unrequested readers-before-writers
sequence for a record with no additive field to ship.

**Split diagnostics.** All five gates now report the two ways a version can fall
outside the set with two different typed errors. `UnsupportedVersion` names the
ceiling and tells the operator to upgrade the binary; `VersionBelowFloor` names
the floor and says explicitly that the record is unstamped or predates the floor
and is *not* a future format. R1 used one variant whose message called a
below-floor version "a future record format", which points at the opposite
remediation from the one that would work.

**Formal method: RUST_ONLY.** No TLA+ or Alloy model. The version stamp is a
field on a record, not a protocol step: there is no new interleaving to check,
because the ordering constraint (readers everywhere before any writer emits the
new version) is the same readers-before-writers sequencing R1 already stated as
the class rule, and this change is one release of that sequence. The properties
that could go wrong here are single-record decode properties — which versions a
gate admits, and whether a refused rewrite leaves the object untouched — and
those are pinned by tests over the real code, including a `MemoryStore`
byte-identity assertion after each refusal.

## Amendment (2026-09-08, #1301): the Context claim made true for all three commit-family records

<!-- amendment-applies: sections="What is already versioned, per format" pointer="2026-09-08 amendment" -->

The Context above (under "What is already versioned, per format") stated that
`CommitRecord`, `CompactionRecord`, and `RetentionTombstone` "each carry their
own `format_version` (= 1) with a typed check". That was true only for
`CommitRecord`: its `validate`/`decode` pair in `crates/ravel-commit/src/record.rs`
refused an unsupported version, but `CompactionRecord` and `RetentionTombstone`
had no decode-and-validate pair. Every production reader decoded them with the
raw `prost` `Message::decode` and checked identity and key consistency only, so a
record a future writer stamped `format_version` 2 would have been read as version
1 with no error — the exact fail-open this ADR's decision 2 forbids. The claim
was latent, not enforced: nothing writes a version 2 today (both writers,
`ravel-maintain::publish` and `ravel-maintain::retention`, stamp 1 explicitly),
so the gap was invisible until a compaction-record change shipped.

This change makes the claim true. `ravel-commit::record` now exports
`decode_compaction`/`validate_compaction` and `decode_tombstone`/`validate_tombstone`,
mirroring the `CommitRecord` pair, each routing through a shared supported-set
check with a floor and a ceiling ({1} for both) and a typed
`RecordError::UnsupportedRecordFormatVersion` naming the record kind and the
version seen. Every production decode site in `ravel-catalog`, `ravel-maintain`,
`ravel-cli`, and `ravel-bench` is routed through the new pair; the raw `prost`
decode survives only in test helpers. An enumeration guard test asserts every
record kind that carries a `format_version` has a versioned validate pair, so a
fourth kind cannot ship ungated.

**Formal method: RUST_ONLY.** A reader gate on a frozen record. The RSEG layout,
the protobuf schemas, series identity, commit tokens, and the object key layout
are all unchanged: no persistent format moves, only the reader stops admitting a
version it does not support. There is no new interleaving to model — the property
is the single-record decode property this ADR already pins for `CommitRecord`,
and it is checked by tests over the real code (a version-2 and a version-0 record
of each kind refused with the typed error, version 1 accepted, and, at each
enforcement layer, a version-2 compaction record neither swept nor resolved as
version 1).

## Amendment (2026-09-12): the Context's "does not exist today" primitive has since shipped

<!-- amendment-applies: sections="Prior format changes, in practice" pointer="2026-09-12 amendment" -->

Context (under "Prior format changes, in practice") says a page-grammar
migration "needs a true decode-and-re-encode primitive that does not exist
today." That was true when this ADR was written; supplying it is decision 5's
own subject. The primitive has since landed as the shared rewrite primitive in
`crates/ravel-maintain/src/rewrite.rs`, and RSEG's `build_parts` now decodes
and re-encodes an input recorded below the current output version instead of
only copying pages verbatim (see that module's doc comment). The Context
sentence is left as written, a record of the gap this ADR closes; this note
points forward to where it closed.

## Amendment (2026-09-13, #530): retention ages out only what this build can read

<!-- amendment-applies: sections="4. Convergence, by migration class" pointer="2026-09-13 amendment" -->

Decision 4, Class A, convergence force 1 reads: "Retention: old-version objects
age out with their hour buckets at zero marginal cost." That is true of an
object this build can read. Applied to one it cannot, it is decision 2 inverted:
the running binary meets a version outside its window, gets the typed
`UnsupportedVersion` decision 2 requires, and then the retention sweep deletes
the object anyway on its ordinary age schedule. The object was only unreadable
*here* -- the other side of a rolling upgrade reads it, and so does the build a
rollback returns to -- so what decision 4 called convergence at zero marginal
cost was, across an unfinished bump, destruction of the only copy. This is the
first half of issue #530.

Force 1 is therefore narrowed: **retention ages out an object only when this
build can read its version.** Concretely, in
`crates/ravel-maintain/src/retention.rs`:

- Before the first delete of the horizon-gated physical sweep, every data object
  the sweep would delete is probed for its trailer version through
  `ravel_segment::classify_trailer`, which applies the same version gate a full
  read applies and answers readable-here, outside-this-build's-window, or
  corrupt. The distinction is a typed classification, never a string match, per
  decision 2.
- An out-of-window object holds the whole bucket: nothing in it is deleted this
  pass, the tombstone stays in place (so bucket-wide exclusion still holds), and
  the outcome is `SweptPartial`. The hold is bucket-wide rather than per object
  because deleting a commit record while the object it names survives leaves
  that object undiscoverable, which loses the data by a slower route.
- A corrupt object is swept exactly as before. No build reads it, so holding it
  protects nothing and would strand the bucket forever.
- Holding is counted, not silent:
  `ravel_maintain::retention::held_out_of_window_objects_total` rises once per
  held object per declining pass.

The cost of the narrowing is that a held bucket retains data past its retention
window for as long as the hold lasts. That is deliberate and bounded by operator
action, and it is the reason the counter exists rather than being optional: a
nonzero rate means a deployment is refusing deletes right now, and the remedies
are the ones this ADR already names -- finish the readers-first rollout, run
`maintain migrate` (decision 5) so the objects converge to the current version,
or roll back. Once the window covers the version again the next pass sweeps the
bucket normally, with no state to reconcile: the sweep is stateless and
idempotent.

Scope: RSEG (metrics) only. RLOG and RSPAN objects carry their own trailers and
their own windows in `ravel-logseg` and `ravel-rspan`; probing them with the
RSEG gate would classify every one of them as corrupt, which is exactly the
collapse decision 2 forbids. Those two signals keep the unnarrowed sweep until
their readers grow the same probe. (Since widened to RLOG and RSPAN: see the
2026-09-27 amendment below.)

Decision 1's window also changed shape in the same change, without changing
which versions it admits. The trailer gate and the structural validator each
carried their own version literal (`SUPPORTED_VERSIONS.contains` and a `match`
on `VERSION_V7`); with a one-version window they agreed by coincidence, and at
the first bump they would not have. The admitted set is now written down once,
as `SegmentVersion::WINDOW`, and both the gate and the validator resolve through
one function against it; the validator's rule set is selected by an exhaustive
match over the token type, so an admitted version without a rule set fails to
compile. Adding N-1 at a bump is one line in that slice plus the variant and the
rule set the compiler then demands.

Still open from #530, not addressed here: one migration exercised end to end
through `maintain migrate` across a real bump, and a documented rollback stance.

## Amendment (2026-09-27, #530): the retention version hold covers logs and spans

<!-- amendment-applies: sections="Amendment (2026-09-13, #530): retention ages out only what this build can read" pointer="2026-09-27 amendment" -->

The 2026-09-13 amendment scoped retention's version hold to RSEG (metrics)
and left RLOG and RSPAN on the unnarrowed sweep until their readers grew the
same probe. They did not need a new probe: `ravel_logseg::open_from_suffix`
and `ravel_rspan::open_from_suffix` check magic and then the version window
before any footer byte, and return the typed `UnsupportedVersion` decision 2
requires. The hold now runs each bucket's data objects through the gate of
its own format over the same 16-byte suffix GET, so force 1's narrowing
("retention ages out an object only when this build can read its version")
holds for the metrics, logs and spans buckets. Audit logs are also RLOG but
age out through their own sweep, which applies no version hold. The rollback
consequence is
recorded in ADR-0531's 2026-09-27 amendment.

## Amendment (2026-09-28, #2093): force 2 for compaction parts, a superseding compaction record

<!-- amendment-applies: sections="4. Convergence, by migration class" pointer="force 2 superseding-record amendment" -->

Decision 4, Class A, force 2 says maintenance treats a live L1 part below the
current `segment_format_version` as compaction-eligible. Nothing implements it
(issue #2093), and nothing can without a format change: a compaction record's
key is `l1.<input_set_hash16>.cmt`, the hash covers only the inputs, so a
re-encode of the same inputs gets the predecessor's key, `CreateIfAbsent`
answers `AlreadyExists`, and the publish converges on the old record. Only
`RewriteRecord` carries a `superseded_record_key`, and borrowing a rewrite
record fails `validate_rewrite` (no drops), writes a false erasure audit entry,
drops column statistics, and blocks the bucket from every later migration
under ADR-1331. So a compaction record gains its own supersession.

1. **Format.** `CompactionRecord` gains `string superseded_record_key = 11`. A
   record that sets it is stamped `format_version = 2`; every other record stays
   version 1, byte for byte. A build that predates this amendment refuses a v2
   record with its existing typed unsupported-version error rather than
   misreading it (the Class C rule). This is a version bump of the compaction
   record, recorded here as the ADR the frozen-format rule requires. Decoding
   validates the field as `validate_rewrite` validates its twin, narrowed to
   compaction records: a v2 record's `superseded_record_key` must be non-empty
   and must parse as a compaction record key in the same tenant, signal, shard
   and hour bucket, and its stored `input_set_hash` must equal the version-2
   hash of item 2; a v1 record that sets the field is rejected. A rewrite
   record key there is rejected too: force 2 never re-encodes a bucket that
   holds a rewrite record (item 4), and the selector sees only compaction
   records, so it could not exclude one. Without these checks a malformed or
   wrong-bucket value would exclude a live record in the selector with nothing
   to catch it.
2. **Key and hash.** A v2 record's inputs are copied verbatim from its
   predecessor. Its hash is taken over a new domain,
   `(inputs, superseded_record_key)`, so the key shape is unchanged
   (`l1.<hash16>.cmt`) and the key differs from the predecessor's. Key
   reconstruction is unchanged: the key follows the stored hash, as it does for
   version 1. The version-2 domain lives in `ravel_commit::erasure` beside the
   existing version-1 and rewrite domains, so the decode-time check and the
   writer share one preimage; the compactor's call site,
   `ravel_maintain::read::input_set_hash`, selects it for a v2 record (not
   so: see the 2026-10-03 note after the task list), and
   `seal_divergence` recomputes the hash for the record's own version.
3. **Resolution.** Supersession is applied inside the shared authoritative
   selector before the overlap-component winner is chosen: a compaction record
   that a present v2 record names is excluded, and the chase is bounded and
   cycle-checked (a cycle is a typed error, never a guess). Resolve, the token
   fallback, the fold, scrub, the erasure completion gate, the sweep and
   `migrate` all call that selector, so they agree. The rewrite-record chase
   treats a v2 record as a link, not an end.
4. **Where force 2 does not run.** A bucket whose overlap component holds more
   than one compaction record, counted after item 3's supersession exclusion,
   is not re-encoded: a v2 record's new hash could
   lose the winner tie-break to the old loser and serve the loser's inputs raw
   after their parts are gone. `migrate` names such a bucket as blocked with its
   own reason. A bucket with a rewrite record stays blocked as ADR-1331 says.
5. **Erasure dominance.** If a live rewrite record and a v2 record both
   supersede the same predecessor, the rewrite wins and the v2 record is
   excluded, since its parts may still hold an erased subject. The shared
   selector sees only compaction records, so the rule is applied where rewrite
   and compaction records are both in view: in each caller's bucket resolution
   before the selector runs (resolve, the token fallback, the fold, scrub, the
   erasure completion gate and `migrate`). No record's `superseded_record_key`
   names the dominated v2 record, so the sweep gets an explicit rule for it: a
   v2 record whose predecessor a present rewrite record also supersedes joins
   that rewrite's chain group and is deleted with its parts under the same
   horizon, reachability and hold rules as the predecessor.
6. **Reclaiming the predecessor.** The sweep deletes a predecessor and its parts
   as one chain group entered from the v2 record, only once
   `now >= v2.created_unix_ns + protection_horizon_ns`, only when no reachable
   HEAD still names the predecessor's parts, never under a legal hold, parts
   first and records after. A reader that pinned the predecessor's parts gets
   `SnapshotInvalidated` and its re-resolve picks the v2 record.
7. **Exact contents.** The re-encode must reproduce every record of the
   predecessor's parts, including the RSEG per-sample dedup provenance columns;
   the conservation gate (sample-count sums) is necessary but not sufficient,
   so each signal gets a differential exact-contents test.
8. **Rollout.** Readers first: the format, resolution and sweep changes ship in
   a release before any v2 record is written. The writer is behind a switch
   that defaults to off until every node runs a reading build. A build that
   cannot read v2 fails every resolve and `migrate` walk over a bucket that
   holds one, and the record is immutable, so there is no rollback past a
   reading build once the switch has been on; recovery is rolling forward.
   The switch is therefore turned on only when the release before the running
   one also reads v2, so a one-release rollback stays safe. Turning the switch
   off stops new v2 records and leaves the existing ones in place.
9. **Losing records and the floor.** A losing compaction record's parts keep
   counting toward the below-target figure. A build that predates the
   authoritative-selection rule may still serve them (the sweep keeps them for
   the same reason), and the reachability gate answers "nothing blocked" when
   no HEAD exists, so neither is a safe basis for raising the floor over them.
   `migrate` instead names a bucket blocked only by a losing record's parts
   with its own reason, so the report says what holds the floor. That reason
   covers a bucket whose authoritative records are all at target; a bucket
   item 4 refuses is reported with item 4's reason, since its winner has not
   converged either. Reclaiming
   loser parts is a recorded follow-up.

`docs/catalog-and-mvcc.md` (the record-kind and supersession sections) and the
`CompactionRecord` proto comment change in the same commit as task T2.

Tasks, in order: T1 the loser-parts blocked reason in `migrate`; T2 the
proto field, version 2, hash domain and decoding in `ravel-commit`; T3
resolution in `ravel-catalog`; T4 sweep and erasure; T5 the re-encode
primitive in `rewrite.rs`, writer switch off by default; T6 `migrate` wiring;
T7 (optional) background low-priority re-encode. T2 to T4 release before T5 to
T7 are switched on.

Note (2026-10-03, T5): item 2's "the compactor's call site,
`ravel_maintain::read::input_set_hash`, selects it for a v2 record" does not
describe the code. `read::input_set_hash` computes the version 1 hash only. The
T5 writer, `rewrite::reencode_compaction_parts`, and the publish path it calls
take the version 2 hash from
`ravel_commit::erasure::compute_superseding_compaction_input_set_hash`
directly, so the writer and the decode-time check still share one preimage. T5
re-encodes an RSEG record part for part (same part indexes, every run's
provenance and per-sample provenance column kept); RLOG and RSPAN parts go
through their codec's compaction merge, so their part split can differ from the
predecessor's.

Note (2026-10-03, T6): the `migrate` walk calls the T5 writer for a sealed,
untombstoned bucket that serves no below-target L0 record raw, holds no rewrite
record, and whose authoritative compaction records carry parts below the target.
Item 4 refuses only a contested component, but T5 also refuses a bucket where
more than one compaction record survives supersession, each in its own
component, because it re-encodes a bucket's one record only. Without a reason of
its own that bucket would hold the floor down with nothing in the report, so
`migrate` names it with a third blocked reason beside item 4's and the one for a
writer switch that is off: `ReencodeBlockedReason::MultipleRecords`, alongside
`ContestedOverlap` and `WriterDisabled`, on
`FamilyMigrateReport::reencode_blocked`. A bucket counts as migrated only when
this run published its version 2 record. The predecessor's parts keep counting
toward the below-target figure until `sweep` reclaims it (item 6), which takes
two passes under the ADR-1133 unnamed-since marker gate: the first pass that
finds the predecessor past the protection horizon and unnamed by HEAD only
writes its marker, and a pass at least the pinned-query window later
(`max_query_duration + head_cache_ttl + 4 * clock_skew_allowance`, 1 h 20 min
30 s at the defaults) deletes it with its parts. The floor is raised by the
first `migrate` run after that second pass, through the existing fresh
re-audit. The switch is still off by default. The operator turns it on per
run with `ravel-cli maintain migrate --reencode-compaction-parts`, whose help
states item 8's rollout rule, and the command prints one `reencode_blocked`
line per bucket with its reason and one `not_migrated` line per bucket whose
rewrite published nothing. A run that drains the walk exits nonzero when
either is present, unless the fresh re-audit raised the floor, in which case
another writer carried those buckets to the target and the run succeeded. A
run that stops on its budget exits zero; each such bucket still holds parts or
records below the target, so the run that drains the walk fails on it through
the re-audit's stragglers.
`migrate --dry-run` runs only the read-only re-audit, because the walk writes
its cursor and the floor whatever `CompactorConfig::dry_run` says.

## Amendment (2026-10-03, #2271): a below-floor HEAD is rebuilt, not refused as newer

<!-- amendment-applies: sections="2. Fail-closed-on-newer, everywhere, typed" pointer="below-floor HEAD amendment" -->

Decision 2 has the fold refuse a HEAD it reads as `UnsupportedHeadVersion`
rather than rebuild and CAS-overwrite it, because the HEAD may have been
written by an upgraded peer and carry state this process cannot see. That
reasoning holds for a `format_version` above `HEAD_FORMAT_VERSION` only. The
fold refused every unsupported version, 0 included, and logged a below-floor
HEAD as newer, so a HEAD from a writer that never set the field left the fold
stuck behind a log line naming the wrong cause, while the query surfaces
already answered the same HEAD as corrupt.

The rule is now: a HEAD whose `format_version` is above `HEAD_FORMAT_VERSION`
is refused and never written over, exactly as decision 2 says. A HEAD below
the supported version takes the same path as any HEAD that fails to decode
(`HeadState::Corrupt`): the fold rebuilds it and CAS-overwrites it, and logs
that the version is below the supported one. `decode_head` accepts only
`HEAD_FORMAT_VERSION`, so the supported floor equals that constant today; if a
later version widens the accepted range, the floor moves with it and the
comparison against the maximum is unchanged. No persistent format changes.

Today the only value below the floor is 0, which no released binary writes,
so such a HEAD is corrupt. That is not the reason the rebuild is safe in
general: while ADR-0027's single-version rule applies, a later HEAD bump can
ship a reader that accepts only the new version, and during that rolling
upgrade an older peer does write a below-floor HEAD. Rebuilding it is still
right. The HEAD is derived state the fold rebuilds from commit records, the
overwrite is a CAS conditioned on the version just read, and the older peer
reads the rebuilt HEAD as above its maximum and refuses, so overwrites only
ever move a HEAD forward and two peers cannot alternate.

## Amendment (2026-10-10, #1746): `ProvisioningRecord` writes version 3 (ADR-1746 Release B)

<!-- amendment-applies: sections="Amendment (R2, 2026-09-07, #1300): the writer flip, and floors on the last two gates" pointer="Release B amendment" -->
<!-- amendment-supersedes: phrase="3 read, not written: ADR-1746 Release A" pointer="Release B amendment" -->

The R1 table row for `ProvisioningRecord` read "3 read, not written" after
ADR-1746 Release A widened the read set to {1, 2, 3} one release ahead of the
writer. Release B is the writer flip, the same step R2 was for version 2:
every writer of the record (`validate_or_adopt`, `append_generation`,
`raise_format_floor`) stamps 3, and the two CAS rewrite paths accept a
version-3 record and re-stamp any version-1 or version-2 record they extend as
3. The read set stays {1, 2, 3}, so nothing is migrated. The rewrite refusal
now starts at 4.

`raise_format_floor` takes the observation basis as a required argument and
records it on the entry it appends; it refuses a basis whose shard range is 0,
since every audit that can justify a raise scans at least one shard and an
all-zero basis would decode as none. `migrate` passes the basis of the
re-audit that found zero stragglers, from that same enumeration: the live
entries it counted, the newest `created_unix_ns` among them, and the shard
range it scanned. Floors already in a history keep their stored basis, so a
floor raised before Release B stays basis-less and classifies `Unknown`.

The rollout precondition is R2's, one version up: a binary predating Release A
reads only {1, 2} and refuses a version-3 record on every path, including
`GenerationSwitch`'s flush-time read, so every process must run a Release A
build (v0.20.0) or later before any process runs Release B (the release after
v0.23.0). A Release A binary reads a
version-3 record and refuses to rewrite it, which is the intended strip guard.

## Amendment (2026-11-15, #4233): writers emit the activated version, from a baseline release

<!-- amendment-applies: sections="1. Version lifecycle policy: N/N-1 window, readers first" pointer="ADR-4233 amendment" -->

ADR-4233 replaces decision 1's "writers always emit the current version N"
from its baseline release onward. A release that introduces version N+1 of
a family ships the reader and the writer for N and N+1, and every writer
takes its emitted version from the family's activation in `sys/compat`, so
installing a binary does not change what it writes. Readers-before-writers
becomes enforced rather than advised: activation is the step that lets
writers emit N+1, and processes that cannot read it are fenced (ADR-4233
decision 4). Deleting the N reader still needs evidence, now an ADR-4233
certificate rather than every bucket's floor alone, and only for the class A
families. The window opens at the baseline release, not at v1.0. The
`ProvisioningRecord` read set becomes {1, 2, 3, 4}; version 4 carries
`compat_epoch` and `compat_fenced_unix_ns` and is written only by an
activation's fence (too narrow: `stamp_for` also stamps 4 on a record that
carries either field or is already at 4, see the ADR-4233 R1 rows amendment
below), so the R1 table row for `ProvisioningRecord` changes
with the code that adds the reader.

## Amendment (2026-11-17, #4250): the ADR-4233 R1 rows

<!-- amendment-applies: sections="Amendment (R1, #1300): the CAS-mutable sys/* records version on every additive change" pointer="ADR-4233 R1 rows amendment" -->
<!-- amendment-supersedes: phrase="the test's entries for the other six messages" pointer="ADR-4233 R1 rows amendment" -->

The R1 table rows below now match `classification_table()` in
`crates/ravel-catalog/tests/sys_proto_format_version_classification.rs`.
This amendment does not reconcile the `GcConfig` row: the table and the
test both give it {1}, while `GcConfigValues::from_proto`
(`crates/ravel-maintain/src/gc_config.rs`, around lines 246-257) reads 1
and 2. That difference is tracked in issue #4399 and reconciled by the
GcConfig read-set amendment below.

- `ProvisioningRecord` reads {1, 2, 3, 4}. Its writers stamp 3, and stamp
  4 when the record carries `compat_epoch` (field 8) or
  `compat_fenced_unix_ns` (field 9), or was already at 4 (`stamp_for` in
  `crates/ravel-catalog/src/provisioning.rs`): an activation's fence, a
  raise before a writer's first publish above a family's baseline, or a
  first touch after an activation. The two rewrite paths keep a version-4
  record at 4 and refuse a record above 4 (ADR-4233 decision 4).
- `CompatRecord` (`sys/compat`, ADR-4233 decision 3) is a new CAS-mutable
  row at {1}. It is created with `CreateIfAbsent` and replaced whole under
  CAS, and a record above version 1 is read as `CompatRecordNewer` and
  never overwritten.
- `TenantConfigRecord` reads {1, 2, 3, 4}: ADR-2707 added version 4
  (`key_index` and `index_trace_id`), stamped behind the same storage-layout
  opt-in as 3. The writer's default stamp stays 2.
- `IpcryptPolicyMarker` (`sys/ipcrypt/policy`) is added as a never-rewritten
  row at {1}: it is created with `CreateIfAbsent`, and `set-policy`
  replaces it under CAS with a body built from the operator's policy file,
  never from a decoded view of the stored bytes, so no writer can strip a
  field.

The test now asserts the read sets of six records against their readers'
constants (`ProvisioningRecord`, `CompatRecord`, `TenantConfigRecord`,
`MetricMetadataRecord`, `AuthTokenMap` and `KeyEpochRecord`), and its
entries for the other seven messages are maintained by hand (six since the
GcConfig read-set amendment below); the R1 text
counting "the other six messages" predates the two added rows (see the
ADR-4233 R1 rows amendment).

## Amendment (2026-11-18, #4399): the `GcConfig` read set is {1, 2}, and provisioning version 4's stamp rule

<!-- amendment-applies: sections="Amendment (R1, #1300): the CAS-mutable sys/* records version on every additive change" pointer="GcConfig read-set amendment" -->
<!-- amendment-supersedes: phrase="entries for the other seven messages are maintained by hand" pointer="GcConfig read-set amendment" -->
<!-- amendment-supersedes: phrase="is written only by an activation's fence" pointer="ADR-4233 R1 rows amendment" -->

Two statements above disagree with the code. The code is right in both
cases, so this amendment corrects the text and the classification test. No
persistent format, reader or writer changes.

**`GcConfig` reads {1, 2}, closed at both ends.** ADR-1133 decision 4 added
`head_cache_ttl_ns` to `sys/gc` and set `GC_FORMAT_VERSION` to 2
(`crates/ravel-maintain/src/gc_config.rs`). `GcConfigValues::from_proto`
accepts version 1, reading the TTL as the compiled default, and version 2,
refusing a non-positive TTL. It refuses every other version, 0 included, as
`UnsupportedVersion`. The R1 table's "{1}, ceiling-only gate" and the R1
text that leaves `GcConfig` flagged are therefore stale. Bootstrap writes
version 1. `gc-config set` writes 2 when it records a HEAD cache TTL or the
object it read is already at 2, and 1 otherwise. A `set` reads the current
object through the same decoder before its CAS write, so it refuses a
version above 2 and writes nothing, which is decision 5's rewrite refusal.

The classification test's `GcConfig` entry is now {1, 2}, and
`gc_config_read_set_matches_its_readers_constants` checks it against
ravel-maintain's `GC_FORMAT_VERSION_V1..=GC_FORMAT_VERSION`. Because
ravel-maintain depends on ravel-catalog, the test reads the two constants
from ravel-maintain's source text, as it reads the proto. Six entries
(`TenancyMarker`, `TenantRecoveryManifest`, `IpcryptPolicyMarker`,
`AdmissionUsageSnapshot`, `WorkerHeartbeat` and `CompactionClaim`) remain
maintained by hand, not seven.

**Provisioning version 4.** The ADR-4233 amendment of 2026-11-15 says
version 4 "is written only by an activation's fence". `stamp_for`
(`crates/ravel-catalog/src/provisioning.rs`) stamps 4 whenever the record
carries `compat_epoch` or `compat_fenced_unix_ns`, or is already at 4, so
every writer that sets either field writes 4, not only an activation's
fence, and no rewrite path stamps a version-4 record lower. The
ADR-4233 R1 rows amendment states that rule, and the older sentence now
points to it.
