# Retained-data compatibility

This page is the normative statement of which persisted formats a Ravel
build reads and writes, which releases may run beside each other on one
store, and which upgrade, rollback and downgrade paths are supported.
[ADR-4233](adrs/4233-retained-data-compatibility-contract.md) decides the
contract; this page states it as the code on `main` implements it. The
operator procedure is
[Rolling a format bump](guides/operations/maintenance.md#rolling-a-format-bump)
in the maintenance guide.

## Terms

- **Family.** A persisted format whose write version is governed through
  `sys/compat`. `KNOWN_FAMILIES` in `ravel_catalog::compat` names fourteen:
  the data families `rseg`, `rlog` and `rspan`; the catalog families
  `catalog-head`, `csnap`, `npost`, `cstat` and `kidx`; the record
  families `commit-record`, `compaction-record`, `rewrite-record` and
  `retention-tombstone`; `didx`, the derived-index container of ADR-5255;
  and `rollup`, the metrics rollup part and manifest of ADR-0118.
- **Baseline release.** The first release that ships the `sys/compat`
  writer policy together with `ravel-cli` commands that create and
  activate `sys/compat` (ADR-4233 decision 1 and its baseline-release
  amendment). The baseline release is v0.34.0 (2026-11-18), and
  `compat init` records 0.34 by default. v0.33.0 ships neither the policy
  nor the `ravel-cli compat` subcommands. v0.34.0 ships the subcommands as
  a preview: the next release changes the refusal exit code from 2 to 5
  and adds the required `--writer-roles-can-read-compat` attestation to
  `compat activate`, and leaves `sys/compat` and every persisted version
  as v0.34.0 writes them.
- **Baseline version.** The version a family is written at before any
  activation: the value `compat init` records for it, and the value every
  writer emits while `sys/compat` is absent. A baseline of 0 means "write
  nothing": `compat init` records no entry for such a family
  (`BASELINE_ZERO_FAMILIES`; on `main`, `didx` and `rollup`), and a missing
  entry reads as active at 0 (ADR-4233, ADR-5255 amendment).
- **Active version.** The family's `active_write_version` in `sys/compat`.
- **Activation.** The one-step raise of a family's active version and of
  the store-wide `compat_epoch`, followed by the fence walk (ADR-4233
  decisions 3 and 4).
- **Certificate.** The census result `compat certify` writes into a class A
  family's entry; the only evidence a release that drops that family's
  older reader accepts (ADR-4233 decision 7).
- **Classes A to D.** The migration classes of ADR-0066 decision 4: A, bulk
  data objects; B, derived catalog objects; C, metadata records; D,
  identity and domain-hash encodings.

## Supported starting releases

- **v0.33.x and later.** A store written by v0.33.x is adopted in place by
  `compat init` (ADR-4233 decision 1). v0.33.0 writes RSEG 7, RLOG 5 and
  RSPAN 5, which are the baseline versions of `rseg`, `rlog` and `rspan`.
- **Before v0.33.** Stores, data and processes from releases before v0.33.0
  are outside the contract. No test covers them and no bridge exists.
- **Decided by content.** Nothing in a store records which release wrote
  it, so "v0.33.x onward" is a support statement, not a check. `compat
  init` adopts any store whose objects all sit inside this build's read
  sets and refuses one that holds any other version
  (`CompatInitError::OutsideReadSet`, whose message gives the number of
  tenant, signal, family and version groups it found and the first group
  in full). The remedy for a refused object is to re-ingest or
  discard it; the retention version hold keeps it meanwhile.

## Persisted-format inventory

Read set and written version are those of the build on `main`. "Compat
family" names the `sys/compat` family that governs the written version; a
dash means the format is not an activation family. A constant given with a
path is public at that path, and a bare name after it in the same cell is
public beside it; a constant marked crate-private is not public at all.

| Format | Key | Read set | Written | Class | Compat family | Constants |
|---|---|---|---|---|---|---|
| RSEG trailer | `m/l0`, `m/l1` `.rseg` | {7, 8} | 7 until `rseg` is activated at 8, then 8 | A | `rseg` | `ravel_segment::SUPPORTED_VERSIONS`, `SegmentVersion::WINDOW`, `SegmentVersion::CURRENT`, `VERSION_V7`, `VERSION_V8`, `VERSION_V6` (no longer read; `VERSION` and `VERSION_V2` to `VERSION_V5`, also no longer read, are crate-private in `format`), `ravel_ingest::SEGMENT_FORMAT_VERSION`, `ravel_maintain::build::OUTPUT_FORMAT_VERSION` |
| RLOG trailer | logs, alerts and audit data objects | {5, 6} | 5 until `rlog` is activated at 6, then 6 | A | `rlog` | `ravel_logseg::footer::VERSION`, `VERSION_6`, `SUPPORTED_VERSIONS`, `ravel_ingest::LOG_SEGMENT_FORMAT_VERSION`, `ravel_maintain::rlog::OUTPUT_FORMAT_VERSION` |
| RLOG POSTINGS | inside RLOG | {1,2} | 2 | A, nested | `rlog` | `ravel_logseg::postings::POSTINGS_VERSION`, `POSTINGS_VERSION_V1` |
| RLOG and RSPAN KEY_IDX | inside RLOG and RSPAN | {1,2} | 2 (RLOG), 1 (RSPAN) | A, nested | `rlog`, `rspan` | `ravel_codec::key_idx::KEY_IDX_VERSIONS`, `KEY_IDX_VERSION_1`, `KEY_IDX_VERSION_2`, `ravel_logseg::key_index::RLOG_KEY_IDX_VERSION` |
| RSPAN trailer | spans data objects | {5} | 5 | A | `rspan` | `ravel_rspan::footer::VERSION`, `ravel_rspan::footer::SUPPORTED_VERSIONS`, `ravel_ingest::SPAN_SEGMENT_FORMAT_VERSION`, `ravel_maintain::rspan_codec::OUTPUT_FORMAT_VERSION` |
| Format-drill version (RSEG 9, RLOG 7, RSPAN 6) | test builds only | the release build's set and N+1, N its newest version | N+1 once activated | A | `rseg`, `rlog`, `rspan` | `ravel_segment::VERSION_DRILL`, `ravel_logseg::footer::VERSION_DRILL`, `ravel_rspan::footer::VERSION_DRILL` |
| Commit record | `c/<shard>/<hour>/…cmt` | {1} | 1 | C, immutable | `commit-record` | `ravel_commit::record::FORMAT_VERSION` |
| Compaction record | `l1.<h16>.cmt` | {1,2,3} | by content: 1, or 2 for a `--reencode-compaction-parts` run; 3 for a compaction or `migrate` record carrying `count_index` (ADR-5255 decision 5), written only with `count_index_build` on, which `ravel-server` sets by default and `ravel-cli` sets only for `maintain migrate --reencode-compaction-parts --count-index-build` (the `ravel-bench` S1c census sets it with no compat policy, so it names none), `didx` active at 1 and the run's `compaction-record` ceiling at 3 or more | C, immutable | `compaction-record` | `ravel_commit::record::COMPACTION_FORMAT_VERSION`, `COMPACTION_SUPERSEDING_FORMAT_VERSION`, `COMPACTION_COUNT_INDEX_FORMAT_VERSION` |
| Rewrite record | `rw.` | {1,2} | by content: 1; 2 (a record carrying `count_index`, ADR-5255 decision 5), written by the erasure rewrite when it builds the index over the rows it keeps | C, immutable | `rewrite-record` | `ravel_commit::erasure::FORMAT_VERSION`, `REWRITE_COUNT_INDEX_FORMAT_VERSION` |
| Derived-index container (count index, kind 1) | `<signal>/cidx/…cidx` | container {1}, kind {1}, count-index grammar {1} | nothing at the baseline 0; at 1, compaction and `migrate` write an index for an RLOG output whose builder finished, when `count_index_build` is on, which `ravel-server` sets by default and `ravel-cli` sets only for `maintain migrate --reencode-compaction-parts --count-index-build` (ADR-5255 decision 12) | derived; converges as A does, by retention and rewrites (ADR-5255) | `didx` | `ravel_catalog::compat::FAMILY_DIDX`, `DIDX_CONTAINER_VERSIONS`, `BASELINE_ZERO_FAMILIES`; `ravel_codec::didx::CONTAINER_VERSIONS`, `CONTAINER_VERSION_1`, `COUNT_INDEX_KIND`, `COUNT_INDEX_GRAMMAR_VERSION` |
| Erasure request, completion | `del/` | {1} | 1, whatever `rewrite-record`'s active version: the writers stamp `FORMAT_VERSION` | C, immutable | `rewrite-record` | `ravel_commit::erasure::FORMAT_VERSION` |
| Retention tombstone | `retire.tmb` | {1} | 1 | C, immutable | `retention-tombstone` | `ravel_commit::record::TOMBSTONE_FORMAT_VERSION` |
| Catalog HEAD | `catalog/<signal>/HEAD` | {1,2,3} | by content: 2 only when a part ref carries a retired hour; 3 is the version of a HEAD that names a rollup manifest, which a rollup build pass writes, and a fold only over a HEAD that already names one | B | `catalog-head` | `ravel_catalog::HEAD_FORMAT_VERSIONS`, `HEAD_FORMAT_VERSION_1`, `HEAD_FORMAT_VERSION_2`, `HEAD_FORMAT_VERSION_3`, `HEAD_FOLD_MAX_WRITE_VERSION` |
| `.csnap` part | catalog part | {1} | 1 | B | `csnap` | `ravel_catalog::VERSION` |
| `.npost` part | catalog part | {1} | 1 | B | `npost` | `POSTINGS_VERSION`, crate-private in `ravel-catalog`'s `snapshot_format` |
| `.cstat` object | catalog part | {3} | 3 | B | `cstat` | `COLUMN_STATS_ACCEPTED_READ_VERSIONS`, crate-private in `ravel-catalog`'s `snapshot_format` |
| `.kidx` leaf | catalog part | {1,2,3}: 1 for every signal but logs, 2 for every signal, 3 for metrics only | 2 | B | `kidx` | `ravel_catalog::KEY_INDEX_LEAF_FORMAT_VERSION`, `KEY_INDEX_LEAF_FORMAT_VERSION_1`, `KEY_INDEX_LEAF_FORMAT_VERSION_3`, `KEY_INDEX_LEAF_FORMAT_VERSIONS_KNOWN` |
| `.rday` rollup part | `catalog/m/idx/` | {1}; no query reads one yet | nothing with `rollup` at 0; 1 with `rollup` at 1 and `catalog-head` at 3, by `Catalog::build_rollups`, which no server path calls yet | derived (ADR-0118) | `rollup` | `ravel_catalog::ROLLUP_PART_FORMAT_VERSION`; `ravel_catalog::compat::FAMILY_ROLLUP`, `ROLLUP_FAMILY_VERSIONS` |
| `.rroot` rollup manifest | `catalog/m/idx/` | {1}; no query reads one yet | 1, by `Catalog::build_rollups` under the same condition, and by a fold that drops days from a manifest HEAD already names, whatever `rollup` is at | derived (ADR-0118) | `rollup` | `ravel_catalog::ROLLUP_MANIFEST_FORMAT_VERSION` |
| `sys/compat` | `sys/compat` | {1} | 1 | C, CAS-mutable | none | `ravel_catalog::compat::COMPAT_FORMAT_VERSION`, `COMPAT_MIN_READ_VERSION`, `COMPAT_MAX_READ_VERSION` |
| Provisioning record | `t/<h>/<signal>/prov` | {1,2,3,4} | 3; 4 when it carries `compat_epoch` or `compat_fenced_unix_ns`, or was already at 4 | C, CAS-mutable | none | `ravel_catalog::PROVISIONING_FORMAT_VERSION`, `PROVISIONING_FENCED_FORMAT_VERSION`, `PROVISIONING_MIN_READ_VERSION`, `PROVISIONING_MAX_READ_VERSION` |
| Tenant config | `t/<h>/config` | {1,2,3,4,5} | by content: 2; 3, 4 and 5 behind the storage-layout opt-in, 5 for a record that carries a declared log body path (ADR-5699) | C, CAS-mutable | none | `ravel_catalog::TENANT_CONFIG_FORMAT_VERSION`, `TENANT_CONFIG_MIN_READ_VERSION`, `TENANT_CONFIG_MAX_READ_VERSION`, `TENANT_CONFIG_STORAGE_LAYOUT_WRITER_VERSION`, `TENANT_CONFIG_KEY_INDEX_WRITER_VERSION`, `TENANT_CONFIG_BODY_PATH_WRITER_VERSION` |
| Metric metadata | `t/<h>/m/meta` | {1,2} | 2 | C, CAS-mutable | none | `ravel_catalog::METRICS_META_FORMAT_VERSION`, `METRICS_META_MIN_READ_VERSION`, `METRICS_META_MAX_READ_VERSION` |
| Key epoch record | per tenant | {1} | 1 | C, CAS-mutable | none | `ravel_catalog::KEY_EPOCH_FORMAT_VERSION`, `KEY_EPOCH_MIN_READ_VERSION`, `KEY_EPOCH_MAX_READ_VERSION` |
| Auth token map | `sys/auth` | {1,2} | 2 | C, CAS-mutable | none | `ravel_catalog::AUTH_TOKEN_MAP_FORMAT_VERSION`, `AUTH_TOKEN_MAP_MIN_READ_VERSION`, `AUTH_TOKEN_MAP_MAX_READ_VERSION` |
| GC configuration | `sys/gc` | up to 2 | 1 at bootstrap, 2 when a HEAD cache TTL is recorded | C, CAS-mutable | none | `ravel_maintain::gc_config::GC_FORMAT_VERSION`, `GC_FORMAT_VERSION_V1` |
| Unnamed-tenant marker | per tenant | {1} | 1 | C | none | `ravel_maintain::unnamed_marker::UNNAMED_MARKER_FORMAT_VERSION` |
| Parquet table manifest and grants | `t/<h>/pq/` | {1}, {1} | 1, 1 | C | none | `ravel_pqtable::manifest::PARQUET_TABLE_FORMAT_VERSION`, `PARQUET_TABLE_MIN_READ_VERSION`, `PARQUET_TABLE_MAX_READ_VERSION`, `ravel_pqtable::grants::PARQUET_GRANTS_FORMAT_VERSION`, `PARQUET_GRANTS_MIN_READ_VERSION`, `PARQUET_GRANTS_MAX_READ_VERSION` |
| Idempotency marker | `idem/…idm` | {1} | 1 | C, write-once | none | private to `ravel_ingest::idempotency` |
| Tenancy marker, recovery manifest | `sys/tenancy`, `sys/t/<h>` | {1} | 1 | D, write-once | none | the proto `format_version` field |
| Maintain heartbeat, compaction claim | `sys/maintain/…` | {2}, {1} | 2, 1 | advisory | none | `ravel_fleet::worker_set::HEARTBEAT_FORMAT_VERSION`, `ravel_fleet::claim::CLAIM_FORMAT_VERSION` |
| Maintain heartbeat information block (`WorkerInfo.info_version`) | inside the maintain heartbeat | {1}; a reader rejects a block at any other version and still admits the heartbeat | 1, in every heartbeat (ADR-5812) | advisory, nested | none | `ravel_fleet::worker_info::WORKER_INFO_VERSION` |
| Query worker record (JSON) and its information block (`info.info_version`) | `sys/query/workers/…`, the block inside it | the record has no version; {1} for the block, and a reader rejects a block at any other version and still admits the record | the record with a block at 1 (ADR-5812) | advisory, nested | none | `ravel_fleet::worker_info::WORKER_INFO_VERSION` |
| Gateway process record and its information block (`WorkerInfo.info_version`) | `sys/gateway/workers/…`, the block inside it | {1}, {1}; a reader rejects a signed block at any other version and still returns the record | 1 and 1, by a process that serves ingest and runs no maintenance loop (ADR-5812) | advisory | none | `ravel_fleet::gateway_workers::GATEWAY_RECORD_FORMAT_VERSION`, `ravel_fleet::worker_info::WORKER_INFO_VERSION` |
| Alert state memo, alert lease | `t/<h>/a/…` | {1}, JSON | 1 | advisory | none | `ravel_server::alert_state_memo::ALERT_STATE_MEMO_FORMAT_VERSION` |
| Agents HEAD and objects | `t/<h>/ag/<id>/head`, `t/<h>/ag/<id>/o/<hash>` | {1,2}, {1} | 2, 1 | C | none | `ravel_agents_core::head::FORMAT_VERSION`, `INLINE_FORMAT_VERSION`, `OBJECT_FORMAT_VERSION` |
| Distributed-query wire protocol | network only | protocol 6, capability claims 1 | protocol 6, capability claims 1 | not persisted | none | `ravel_query::distrib::codec::PROTOCOL_VERSION`, `CAPABILITY_VERSION` |
| Commit token | client-held | `v2:` | `v2:` | D | none | the domain string in `ravel-types` |
| Series identity | domain `ravel-series-v1` | v1 | v1 | D | none | the domain string in `ravel-types` |
| Local disk cache | local disk only | RVCD 3 | 3 | none, a mismatch is a miss | none | private to `ravel-cache` |

Class D encodings (commit tokens and series identity) are never activated
through `sys/compat`; a change to one is its own ADR with per-bucket
containment (ADR-4233 decision 8).

The distributed-query wire protocol is not persisted. Within a protocol
version, `Summary` field 7, the worker's slice report (ADR-4802), is additive: a
worker built before it sends none and the coordinator reports it as not
reported, and a coordinator built before it skips it. It rides in the
summary frame, so its bytes count toward the coordinator's slice byte cap
like the rest of that frame, at most 370 bytes per slice. Nothing in it is
charged to a series, sample or memory budget or read to compute an answer.
Peers of different protocol versions exchange no slices, since the worker
refuses the request. Inside one cluster the coordinator then runs the slice
locally and the answer is the same (the `PROTOCOL_VERSION` doc in
`ravel_query::distrib::codec`). The field adds no protocol version, so the
table's row for the protocol is unchanged.

**Operator note: a protocol version change affects federated queries.** A
coordinator cannot run a remote cluster's part of a query locally. While a
cluster and its remote are on different protocol versions, a query federated
between them fails with a retryable 503. For a remote with
`skip-unavailable=true` it returns a partial result with a warning instead.
Both end when the two clusters run the same protocol version
(docs/guides/operations/deployment.md, "Federating to a remote cluster").

## Regimes by family

Every family follows one of six regimes. A new version of any family is
activated, never just deployed: installing a build that can write N+1 does
not change what it writes.

| Regime | Families | Writer emits | Retiring the older reader |
|---|---|---|---|
| Class A, certified | `rseg`, `rlog`, `rspan` | the active version | only by a release that starts on a certificate (ADR-4233 decision 7) |
| Class B, catalog | `csnap`, `npost`, `cstat`, `kidx`, `catalog-head` | at or below the active version, which is a ceiling | no certificate; the release that drops a catalog version rebuilds parts below its window from commit records on its first fold |
| Content-versioned ceiling | `catalog-head`, `compaction-record`, `rewrite-record` | the version the object's content needs, at or below the active version | as for the family's class; the record families' older readers are never retired, since a record is never rewritten (ADR-5255 decision 6 keeps the rewrite record's version-1 reader) |
| Ceiling with no certificate and no rebuild | `didx` | the active container version, or nothing: with writable set {0, 1}, an answer of 0 or a refusal writes no index | no certificate and no rebuild, because the fold cannot rebuild an index from commit records; a release that drops a container version leaves those indexes `incompatible`, and their outputs scan until retention or a rewrite replaces them (ADR-5255 decision 6) |
| Gate with no certificate and no rebuild | `rollup` | nothing at the baseline 0. `Catalog::build_rollups` asks `rollup_gate` before any request, and the gate is open only with `rollup` at 1 and `catalog-head` at 3; it then writes parts and manifests at version 1. No server path calls it yet. A fold that drops days from a named manifest writes the shorter one at version 1 and asks for `catalog-head` at 3, not for `rollup` | nothing to retire: version 1 is the only one |
| Immutable record, single version | `commit-record`, `retention-tombstone` | the active version | never: an immutable record is never rewritten, so its older versions never converge |

The ceiling rule (ADR-4233 ceiling amendment): for a ceiling family a writer
refuses when the active version is not one its build can write, and
otherwise emits what its content needs, at or below the active one. The fold
checks every catalog family this way before it reads anything, against the
highest version a fold of that signal can emit, and refuses the whole cycle,
writing nothing, when that version is above the active one or the active
version is outside its read set. So the fold accepts as active any version
it reads at or above the one it writes: for `kidx`, which it writes at 2,
that is 2 and 3, and for `catalog-head`, which it writes at 2 at most, also
2 and 3
(`a_build_that_reads_head_three_still_folds_below_catalog_head_three`). One
version is checked later, when the fold meets it: a fold over a HEAD that names
a usable rollup manifest would write HEAD version 3, so it needs `catalog-head`
active at 3 and otherwise fails its cycle before any PUT
(`carrying_a_manifest_needs_catalog_head_three_and_other_folds_do_not`). A
process with no policy installed is not refused, as for the other families.
Compaction and `migrate` treat `compaction-record` as a ceiling: a plain
compaction writes version 1 records whatever the active version, or version
3 when the record names a count index, which it does only when the ceiling
the run started with is 3 or more and `didx` answers 1. The `didx` answer is
asked at the record's publish and is not one of the run's families: an
answer of 0, a refusal, no installed policy or a ceiling below 3 publishes
the record without the index, at the version its other content needs, and
does not fail the run (ADR-5255 writer-scope amendment). A
`--reencode-compaction-parts` run, which writes version 2, is refused unless
`compaction-record` is active at 2 or 3. The erasure rewrite treats
`rewrite-record` as a ceiling: it writes version 1 records whatever the
active version, because it builds no count index yet, and it is refused when
`rewrite-record` is active at a version this build cannot write. A run that
takes its record family as a ceiling owes a bucket no fence for that family.
A `--reencode-compaction-parts` run that starts its own compat run takes
`compaction-record` as a written family instead, so once that family is
active above 1 the run raises the fence of a bucket fenced below the
family's `activated_epoch` to that epoch before its first PUT, as any run
writing above a baseline does. Inside an outer run that took
`compaction-record` as a ceiling it uses that run, and owes the bucket no
fence for the family.

`compat activate` takes a narrower set, the versions this build writes
(`WritableVersions::current`), and refuses any other with `NotWritable`. On
`main` that set is each family's baseline alone, except `rseg` {7, 8},
`rlog` {5, 6}, `compaction-record` {1, 2, 3}, `rewrite-record` {1, 2},
`didx` {1}, `catalog-head` {2, 3} and `rollup` {1}, so activating `kidx` at 3
is refused although a fold would accept 3 as active. `catalog-head` 3 and
`rollup` 1 are in it for `Catalog::build_rollups`; `compat init` still writes 2
for `catalog-head` and no entry for `rollup`
(`catalog_head_3_then_rollup_1_activate_in_that_order_only`). Outside
the `format-drill` test feature `rseg` and `rlog` are the class A families with
a version above their baseline to activate. `compat activate`
refuses version 0 for any family (`ZeroTarget`). For a baseline-0 family the
record has no entry for, it inserts the entry at version 1; for any other
family without an entry it refuses `FamilyNotInRecord`. Three activations
need another family first, and refuse `PrerequisiteNotActive` otherwise,
naming the missing step as a full `compat activate --family F --version N`
command (ADR-5255 decision 6): `rewrite-record` at 2 needs
`compaction-record` active at 3 or more, and `didx` at 1 needs
`compaction-record` active at 3 or more and `rewrite-record` at 2 or more.
From a store at the baseline the order is therefore `compaction-record` 2,
then 3, then `rewrite-record` 2, then `didx` 1. The third is `rollup` at 1,
which needs `catalog-head` active at 3
(`rollup_family_starts_at_zero_and_needs_catalog_head_three`,
`catalog_head_3_then_rollup_1_activate_in_that_order_only`), the only HEAD
version that can name a rollup manifest. `rewrite-record` 2 waits for
`compaction-record` 3 because a build older than the release that introduced
`didx` writes only `rewrite-record` 1, so with `rewrite-record` active at 2
it would refuse every erasure rewrite (`ActiveVersionNotWritable`). The
binary-rollback limit therefore starts at `compaction-record` 3, as ADR-5255
decision 6 states. Both checks run inside the `sys/compat` CAS that writes
the activation. A build from before `didx` keeps the entry when it activates
another family: its update edits entries in place, and `sys/compat`'s
monotone check refuses a removal. The same holds for `rollup` and a build
from before it: a record naming a family the build does not know is read,
and the entry is carried through its own activations
(`a_family_this_build_does_not_know_is_tolerated`).

### RSEG 8

RSEG 8 (ADR-5698 decisions 2 and 3) is RSEG 7 with two more values for the
per-series `value_kind`, for series of delta temporality
([segment-format.md](segment-format.md#versions-7-and-8)). It is activated on its
own: no other family has to be active first. Until `rseg` is active at 8 every
writer writes 7. From the activation on, the ingest flush, compaction, `migrate`
with its part re-encode, and the erasure rewrite write 8 in a process that reads
`sys/compat`, and a bucket that holds objects at both versions reads and compacts
as one. Nothing needs a rewrite: a version 7 object stays valid. Activating it
makes ingest accept delta metrics, which it rejects at 7, and changes no answer
over data that is already stored. Every process that reads the bucket has to read
RSEG 8 before the activation, and a rollback after it can only go to a release
that does
([the operator's steps](guides/ingest.md#accept-delta-metrics)).

An unkeyed deployment has no `sys/compat`, cannot activate, and stays at 7. The
`ravel-cli` load and maintenance commands install no policy for metrics, so they
write 7 after an activation too. A `ravel-cli` compaction refuses a bucket that
already holds an RSEG 8 input rather than rewrite it down.

### RLOG 6

RLOG 6 (ADR-5699 decision 5) is RLOG 5 with an `origin` byte in every FIELD_DIR
entry and a footer list of the JSON body paths the object holds as columns
([log-segment-format.md](log-segment-format.md#versions-5-and-6)). It is the
version of every object of the logs, alerts and audit signals, and it is
activated on its own: no other family has to be active first. Until `rlog` is
active at 6 every writer writes 5. From the activation on, the ingest log flush,
compaction, `migrate` with its part re-encode, the erasure rewrite, the audit
and legal-hold writers and the alert evaluator write 6 in a process that reads
`sys/compat`, and a bucket that holds objects at both versions reads and
compacts as one. Nothing needs a rewrite: a version 5 object stays valid.
Activating it changes no answer: from then on the ingest log flush copies
the body paths a tenant declares into columns
([ingest.md](ingest.md#declared-body-paths-adr-5699)), and a query reads the
column where an object has it and the body text where it does not. Compaction, `migrate` and the erasure rewrite carry the paths
their inputs list ([log-segment-format.md](log-segment-format.md#rewrites)), and
`ravel-cli maintain migrate --body-paths` adds the declared ones to stored
objects; the alert, audit and legal-hold writers are given none.

An unkeyed deployment has no `sys/compat`, cannot activate, and stays at 5. The
`ravel-cli` load and maintenance commands install no policy for logs, except a
`maintain migrate` run with `--body-paths`, which is refused unless 6 is active,
or with `--reencode-compaction-parts --count-index-build`, so the others write 5
after an activation too. Unlike RSEG, a compaction that writes 5
accepts an RLOG 6 input: every record and attribute survives, and the only loss
is a body-path column, which copies what the body text still holds. A re-encode
of compacted parts holds a bucket that has a part above its target, as for RSEG.

### Order for the rollup formats

**Do not activate `catalog-head` at 3 or `rollup` at 1 yet.** No server path,
schedule or command of this build calls the builder, so there is nothing to gain
from either, and neither activation can be undone.

Readers first, then activations, then a writer (ADR-0118):

1. Deploy, everywhere, a build that reads HEAD version 3 and both rollup
   objects. Two more things have to hold before step 3. Release 0.41.0 reads
   HEAD version 3 and is not enough: it has neither.

   - Every process that folds runs a build whose fold carries a named manifest
     forward and drops the days that are no longer current (the changelog
     entry "A catalog fold carries forward the rollup manifest its HEAD names";
     [catalog-and-mvcc.md](catalog-and-mvcc.md#rollup-objects)). The fold of
     0.41.0 refuses to replace a HEAD that names a manifest, so the tenant's
     metrics HEAD stops advancing while such a process is the one that folds.
   - Every process that runs maintenance, that is the erasure completion check
     and the catalog sweep, runs a build with the changelog entry "A metrics
     erasure no longer completes while a stale rollup day is still named". Its
     completion check judges every pending metrics request against the named
     manifest (`a_request_with_no_rewrite_is_judged_by_the_manifest`). An older
     check does not, so it can write `.done` while a named rollup still holds the
     erased value.

   This build has both.
2. Activate `catalog-head` at 3. Nothing is built yet, and a fold still writes
   version 1 or 2 over a HEAD that names no manifest
   (`a_build_that_reads_head_three_still_folds_below_catalog_head_three`). This
   step cannot be undone: see "Rolling back from HEAD version 3" below.
3. Activate `rollup` at 1. `compat activate` refuses it before step 2
   (`PrerequisiteNotActive`). This step cannot be undone either.
4. Turn the writer on. The writer is `Catalog::build_rollups`. No server path,
   schedule or command calls it yet, so there is nothing to turn on in this
   build, and steps 2 and 3 alone build nothing.

What a fold and a build pass do at each state
(`at_catalog_head_3_and_rollup_0_a_named_manifest_is_carried_and_nothing_built`,
`carrying_a_manifest_needs_catalog_head_three_and_other_folds_do_not`,
`a_closed_gate_issues_no_request`):

| `catalog-head` | `rollup` | A fold, HEAD names no manifest | A fold, HEAD names a manifest | A build pass |
|---|---|---|---|---|
| 2 | 0 | writes HEAD 1 or 2 | fails before any PUT | no request |
| 3 | 0 | writes HEAD 1 or 2 | carries it at HEAD 3 | no request |
| 3 | 1 | writes HEAD 1 or 2 | carries it at HEAD 3 | builds, and writes HEAD 3 when it names a day |

`rollup` at 1 with `catalog-head` at 2 is a state `compat activate` does not
reach; the gate is closed there as well. No command lowers `rollup` to 0 again.

## Reader and writer versions under `sys/compat`

- **Absent record.** A process treats an absent `sys/compat` as every
  family at its baseline version.
- **Refresh.** `ravel-server` builds one view of `sys/compat` per process
  in every mode on a keyed bucket (one started with
  `--tenant-hash-key-file`), reads it before any writer starts, and re-reads
  it every 60 seconds. On an unkeyed bucket it builds no view, and every
  writer emits its built-in version.
- **Staleness.** A writer refuses to start an object, and refuses every PUT
  attempt, once its last successful read of `sys/compat` is 10 minutes old
  or there has been none (`view_stale`). The exception is a blind view,
  below.
- **Blind view.** A view is blind while no read has succeeded, no GET of
  `sys/compat` has returned an object, and the refresh that finished last,
  if any, was refused with `AccessDenied`. A blind view writing to a bucket
  whose provisioning record carries no `compat_epoch` answers the baseline
  with no time bound, so a credential without the grant does not stop
  writers on a store that was never activated. The exemption does not cover a
  metrics request that holds delta points: ingest refuses it as `view_stale`,
  because the baseline cannot store them (ADR-5698). A refresh that fails any
  other way before the first success suspends the exemption until a later
  refresh succeeds or is refused with `AccessDenied` again. A role without
  the grant never observes an activation: on a fenced bucket its writers
  refuse as stale, but the audit and legal-hold writers carry no
  provisioning record, so for them no fence ends the exemption and they
  keep writing the baseline version. A blind gateway that first writes to
  a bucket after the activation's fence walk creates its provisioning
  record unfenced and writes the baseline there until `compat certify`'s
  census fences that bucket. A blind alert evaluator refuses to act on a
  lease the walk parked, but on a tenant with no lease it creates an
  unparked one and writes alert history at the baseline version. Certify's
  census or the late-write pass finds what such writers wrote below the
  target. That is why activation refuses unless the operator attests that
  every writer role can read `sys/compat` (ADR-4233 blind-view amendment). `ravel-cli compat activate` takes that attestation
  from its own required flag, `--writer-roles-can-read-compat`, separate
  from `--pre-baseline-processes-terminated`, and records it in the
  family's `activated_by`. The CLI cannot check the grant: a writer role
  not granted read on `sys/compat` keeps writing the baseline version to
  unprovisioned paths and to buckets it first touches after the
  activation.
- **A build that cannot write the active version** refuses that family's
  publishes with `ActiveVersionNotWritable` (retryable), counted under
  `ravel_compat_publish_refused_total{family,reason}`. It still starts,
  serves queries over what it reads, folds, and runs the retention version
  hold.
- **Missing record after an activation.** A writer refuses with
  `CompatRecordMissing` when `sys/compat` is absent but the bucket's
  provisioning record carries a `compat_epoch`, or the process has already
  seen one. That refusal is not retryable: restore `sys/compat` from bucket
  versioning; never re-create it at the baseline. `compat init` refuses a
  store whose provisioning records carry a `compat_epoch`.
- **Monotone views.** A view never lowers a version, an epoch or a
  certificate it has seen in this run, whatever a later read returns.
- **Newer records.** A `sys/compat` above `format_version` 1 is read as
  `CompatRecordNewer`, never as absent, and is never overwritten.

The writer rules for each pipeline are in
[ingest.md](ingest.md#format-activation-policy-adr-4233) for the three
ingest flushes, the
[maintenance guide](guides/operations/maintenance.md#writer-versions-under-syscompat)
for compaction, migration, erasure and the audit and legal-hold writers, and
the [alerting guide](guides/alerting.md#the-format-write-policy-and-the-alert-lease)
for the alert evaluator.

## Compatibility matrix

For a family F with baseline version N and a release that introduces N+1:

| Release | Reads F | Writes F | Runs beside |
|---|---|---|---|
| v0.33.x (pre-baseline) | N | N | the baseline and B+1, until the first activation above the baseline; after it, not at all |
| Baseline B | N | N | B+1 before and after activation; after activation it refuses F's publishes |
| B+1, introduces N+1 | N, N+1 | the active version | B and B+2 |
| B+2, retires N | N+1 | N+1 | B+1; starts only on a certificate |

A release never ships two new versions of one family, and never ships a
writer for a version it cannot read (ADR-4233 decision 2).

## Upgrade paths

Supported:

1. v0.33.x to B: a rolling upgrade with no activation. Then run
   `ravel-cli compat init` once.
2. B to B+1: a rolling upgrade. B+1 writes N until F is activated.
3. On B+1: terminate every pre-baseline process, activate F at N+1 with
   `ravel-cli compat activate --pre-baseline-processes-terminated
   --writer-roles-can-read-compat`,
   migrate with `ravel-server --mode maintain --background-migrate`,
   certify with `ravel-cli compat certify`, and let the maintain process,
   under a role with the grants the maintenance guide's step 1 lists,
   run the late-write pass (or run `ravel-cli compat verify`).
4. B+1 to B+2: a rolling upgrade, which B+2 permits only on F's certificate.

An upgrade from 0.39.0 or earlier also needs the `t/*/l/cidx/*` grants in
the maintain and query roles. A role copied from an older template lacks
them. [Checking a role that was copied before these
grants](../deploy/iam/README.md#checking-a-role-that-was-copied-before-these-grants)
lists the six statements and gives a command that answers for a deployed role.

Refused:

- B straight to B+2, and any store with `sys/tenancy` but no `sys/compat`:
  B+2 refuses to start (see [Refusal of unsupported paths](#refusal-of-unsupported-paths)).
- A store holding a version outside B's read sets: `compat init` refuses it.

## Mixed-version rollout

- Before any activation every baseline-or-later build writes the baseline
  version of every family, so builds of any supported release may be rolled
  in any order and run side by side.
- After F is activated at N+1, a build that cannot write N+1 refuses F's
  publishes (retryable) and fails closed with a typed `UnsupportedVersion`
  error on any N+1 object it is asked to read. It writes nothing it cannot
  read and serves every query that touches only N objects.
- A pre-baseline (v0.33.x) process must be gone before the first activation
  above the baseline. The provisioning and alert-lease fences stop the
  common returns of one (its request admission, folds, maintenance under
  `m`, `l` and `s`, queries and alert evaluation on fenced buckets), but
  they are defence in depth; the termination is the guarantee (ADR-4233
  prerequisite amendment). `ravel-cli compat activate` refuses, exit 5,
  unless `--pre-baseline-processes-terminated` attests it, and records the
  attestation in the family's `activated_by`. The flag cannot detect a
  missed process; it records that the operator checked.
- The ravel-operator rolls the gateway, query and maintain Deployments from
  one image and the ingest router from its own, each with a plain
  `RollingUpdate`. It performs no activation, termination check or
  certification.

## Rollback versus downgrade

The irreversible step is the first activation of a version some deployed
binary cannot read, not the binary install.

| Situation | Supported | What happens |
|---|---|---|
| B+1 installed, F not activated, roll back to B | yes, a rollback | B+1 wrote only versions B reads |
| F activated, no N+1 object published yet, roll back to B | the data is safe; F's writes stop | B sees F above what it writes and refuses F's publishes; the activation is not undone, so F's writes wait for a roll forward |
| F activated and N+1 objects exist, roll back to B | no, a downgrade | B refuses F's publishes and fails closed, typed, on N+1 objects, so queries touching them fail; nothing is deleted; the remedy is to roll forward |
| F activated, roll back to a pre-baseline release | no, outside the contract | excluded by the termination prerequisite; the fences make its admission, folds, maintenance under `m`, `l` and `s`, queries and alert evaluation fail closed on fenced buckets, and nothing stops its other paths (see [Residuals](#residuals)) |
| F certified, B+2 installed, roll back to B+1 | yes, a rollback | B+1 reads N+1 |
| `compaction-record` activated at 3, roll back to a build that cannot write version 3 | no; roll forward only | the older build cannot write the active version and refuses compaction publishes (`ActiveVersionNotWritable`), whether or not a version 3 record exists; once one exists it also refuses to read it. `compat activate` prints this limit when it activates 3 (ADR-5255 decision 6) |
| `catalog-head` activated at 3, roll back to a build that reads HEAD versions 1 and 2 only | no; roll back only to a build that reads 3 | the older build refuses every fold, of every signal (`ActiveVersionNotWritable`). `compat activate` prints this limit when it activates 3 (`catalog_head_3_and_rollup_1_print_what_they_make_impossible`) |
| a rollup is named, roll back to 0.41.0 | no | its fold refuses to replace a HEAD that names a manifest, and its completion check can write `.done` too early: see step 1 of [Order for the rollup formats](#order-for-the-rollup-formats). `compat activate` prints this limit when it activates `rollup` at 1 |
| a HEAD is at version 3, roll back to a build that reads 1 and 2 only | no, a downgrade | see "Rolling back from HEAD version 3" below |

### Rolling back from HEAD version 3

ADR-0118 residual 8 leaves this statement to this page. A build that reads
HEAD versions 1 and 2 only refuses a version 3 HEAD as
`UnsupportedHeadVersion`. On the metrics of a tenant whose HEAD is at 3 it
then behaves as a build does on any HEAD newer than it reads: queries fall
back to listing the commit records
(`corrupt_head_falls_back_to_full_listing`), the fold refuses and does not
overwrite the HEAD (`newer_format_head_fails_loudly_and_never_clobbers`), and
the retention and catalog sweeps delete nothing
(`sweep_blocked_fail_closed_when_head_undecodable`,
`catalog_sweep_corrupt_head_deletes_nothing`).

This build reads version 3. While a tenant's metrics HEAD names a rollup
manifest:

- its folds carry the manifest forward at version 3
  (`a_fold_carries_an_unchanged_manifest_forward`), without the days whose
  sources changed, whose source hours retired or whose parts are gone. A HEAD
  goes back to version 1 or 2 when the last day drops
  (`dropping_the_last_day_leaves_head_naming_no_manifest`), or when the store no
  longer holds a usable manifest (`the_fold_drops_a_manifest_the_store_lost`,
  `an_unusable_manifest_is_unnamed_after_a_second_read`). A build pass adds days
  back when `rollup` is active at 1, and no server path calls one yet;
- its catalog sweep keeps the manifest and the parts it lists
  (`the_sweep_protects_every_object_a_named_manifest_lists`), and deletes
  nothing while it cannot read the manifest;
- a metrics erasure completion waits while the manifest lists a stale day that
  the request's window covers (any day without one) over a bucket the check
  judges
  (`completion_is_withheld_while_a_named_day_is_stale_over_a_rewritten_bucket`)
  or cannot be read
  (`completion_is_withheld_when_the_manifest_cannot_be_read`), and it still
  waits after the sweep has deleted the inputs the rewrite superseded
  (`the_rollup_hold_outlives_the_superseded_inputs_stale_day`,
  `the_rollup_hold_outlives_the_superseded_inputs_unreadable_manifest`). A
  stale day ends when a HEAD without it is published, which the next fold that
  writes a HEAD does (`a_changed_hour_drops_its_day_in_the_same_cas`);
- its key-index rebuild writes the HEAD back at version 3
  (`rebuild_key_index_keeps_the_rollup_reference_and_head_version_three`).

Two states stand in the way of a build that reads 1 and 2 only, and the
second one cannot be undone:

- **The HEADs.** `ravel-cli catalog inspect` prints each HEAD's
  `format_version`. No command removes the manifest reference from a HEAD, and
  a fold keeps it while one day is still current. A
  fold that finds no HEAD object rebuilds one from the commit records, and
  that one names no manifest (the end of
  `every_fold_that_replaces_head_carries_its_manifest`). So
  an operator who has to leave version 3 stops whatever names rollups,
  deletes the tenant's `catalog/m/HEAD` object, and runs a fold. The shipped
  maintenance role is denied that delete, so it needs other credentials
  (`docs/guides/disaster-recovery.md`).
- **The activation.** `catalog-head` stays at 3, since no command lowers a
  version. A build whose HEAD read set is {1, 2} refuses every fold, of every
  signal, while 3 is active, because 3 is outside its read set
  (`ActiveVersionNotWritable`). So once `catalog-head` is active at 3 there is
  no supported rollback to such a build: roll back only to one that reads
  version 3. This build's folds accept 3 as active and write 1 or 2 over a
  HEAD that names no manifest
  (`carrying_a_manifest_needs_catalog_head_three_and_other_folds_do_not`).

A rollback to an earlier build that reads version 3 is not blocked by the
HEADs. A build that reads version 3 and predates the carry, though, refuses to
replace a HEAD that names a manifest, so its folds of that tenant's metrics
write nothing until this build or a later one folds it again.

`Catalog::build_rollups` is the one code path that names a first manifest. It
asks `rollup_gate`, which is closed until `catalog-head` is active at 3
(`rollup_gate_is_closed_below_catalog_head_three`), so before that activation no
HEAD is at 3 and rolling back needs no step for the HEADs. After it, and until a
build pass has named a day, no HEAD is at 3 either, and the activation alone
stands in the way.

Activation never lowers a version, and no command lowers one. A deleted or
rolled-back `sys/compat` is restored from bucket versioning.

## Refusal of unsupported paths

The `ravel-cli compat` subcommands (`init`, `activate`, `certify`,
`verify`, `status`) share one set of exit codes: 0 done; 1 an error (a
store, listing or `sys/compat` fault, or an `activate` whose 8 attempts
all lost the conditional write or met a retryable store error), printed to
stderr; 2 a command-line usage error from the argument parser, before the
command runs; 3 contradicted; 4 pending, rerun the same command; 5
refused, with `sys/compat` unchanged and the reason printed. The
[maintenance guide](guides/operations/maintenance.md#rolling-a-format-bump)
gives each command's flags and report fields.

- **`ravel-cli compat init`** exits 5, writing nothing, on: an unkeyed
  store; a publish lifetime that is not positive; an object it cannot read
  or classify; any object outside this build's read sets (the message
  gives the number of tenant, signal, family and version groups and the
  first group in full); a provisioning record that already carries a
  `compat_epoch`; and an existing `sys/compat` that differs from the
  record it would write. A listing error, a key it cannot address, an
  entry under `t/` that is not a tenant, or a failed GET exits 1. An
  identical existing record is a no-op, exit 0.
- **`ravel-cli compat activate`** exits 5 before any read without
  `--pre-baseline-processes-terminated` or without
  `--writer-roles-can-read-compat`, and before any write on: an unkeyed
  store; an absent `sys/compat`; a family with no entry; a version
  this build does not write; a version not above the active one; and a
  version more than one above it. It exits 4 when the version is active
  but the fence walk stopped; a rerun resumes the walk.
- **`ravel-cli compat certify`** exits 5 for any family but `rseg`, `rlog`
  and `rspan`, and before its census until `activated + H + P + T_req` and
  the newest `compat_fenced_unix_ns + G_pre` (plus the clock-skew
  allowance) have passed, or while the activation's fence walk is
  incomplete. The newest fence time is taken over the provisioned buckets
  of the family's own signals, and a fence time of 0 (a bucket born
  fenced) is skipped. The census fences, at the activation epoch, any
  bucket provisioned unfenced after the walk, so certify writes
  provisioning records, and such a bucket then refuses the run with
  `BucketRecentlyFenced` until its new fence time plus `G_pre` (6 h 0 m
  30 s with the defaults) and the skew allowance. Its census exits 3 on a
  member below the target, and 5 on a member it cannot read, a trailer
  that disagrees with its record's stamp, or an incomplete shard listing;
  an entry under `t/` that is not a tenant, or a key under `t/` it cannot
  address, exits 1. It exits 4 when
  `--budget-records` stopped it or when a written certificate waits for a
  late-write pass to finish its floor raises.
- **`ravel-cli compat verify`** exits 3 when its late-write pass finds a
  record below the certified version, which also marks the certificate
  `contradicted`, or when any family is already `contradicted`. When the
  certificate is replaced while the pass runs, the pass marks nothing, so
  a late write it found exits 3 with `contradicted` still `false`.
- **The retired-reader startup gate.** A release that drops a class A
  reader starts, in every mode, only when the family carries an
  uncontradicted certificate at or above the oldest version it reads with
  the late-write watermark past the certified time. It treats a store with
  neither `sys/compat` nor `sys/tenancy` and nothing under `t/` as fresh,
  and refuses one with `sys/tenancy` and no `sys/compat`, or with data
  under `t/` and neither marker. No current release has retired a reader,
  so the gate's reader set is empty.
- **Readers** fail closed with a typed error on a version they do not
  admit. ADR-4233 decision 4's hazard table lists, site by site, how the
  baseline refuses or holds an object written by a newer build instead of
  repairing, overwriting or deleting it (hazards H1 and H3 to H11). The
  alert evaluator refuses its tick only on a history object newer than its
  read set and skips an older one (ADR-4233 H3 amendment).

## Residuals

These are stated, not prevented:

- **A pre-baseline process that outlives the rollout.** Several v0.33.0
  write paths never read the provisioning record: the teardown flush and
  its idempotency markers, the metadata sink (`t/<h>/m/meta`), `t/<h>/enc`,
  `t/<h>/config`, audit maintenance, alert retention deletes and sweep, and
  several `ravel-cli` paths. A teardown data object lands at a version the
  baseline reads, and the certify census and the late-write pass flag it.
  Such a process can also write per-query audit records at the older RLOG
  version, which the late-write pass finds.
- **Alert and audit retention deletion.** A pre-baseline maintain process
  deletes alert history and audit objects by age with no version hold
  after an activation. No fence and no pass detects a deletion. The
  termination prerequisite is the only control (ADR-4233 audit retention
  amendment and prerequisite amendment); `compat activate`'s
  `--pre-baseline-processes-terminated` records that it was met and does
  not enforce it.
- **A paused process.** A process paused between its staleness check and a
  PUT is bounded by no timer. Its late write is caught by the late-write
  pass, not prevented.
- **The baseline's ungated writers.** The baseline's metadata sink,
  idempotency markers and `enc` writer carry no `sys/compat` gate. That is
  safe only because none of those formats is an activation family. A future
  bump of any of them must add the gate first.
- **Restores.** Restoring a noncurrent object version from bucket
  versioning after certification can bring back an N object. Run the
  release that reads both versions, re-run `migrate`, then re-certify.
