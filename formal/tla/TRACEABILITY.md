# Traceability index

One row per area, indexing into that area's own `traceability.md`. Row
counts are exact data-row counts (header and separator excluded).
`scripts/check-tla.sh traceability` resolves every Rust path and symbol
named in every area table and fails when one no longer exists.

An area whose directory holds `antithesis-mutants.tsv` is enrolled in
Antithesis: its tables carry a sixth column, `Antithesis property`, and the
`.tsv` maps each `negative/*.cfg` to a Rust mutant and a property the table
carries (ADR-4326 decision 6; grammar in [README.md](README.md#the-antithesis-property-column)).
The common, commit, catalog, lifecycle, resharding and maintenance areas
are enrolled; the agents table is five-column.

| Area | Specification | Rows | Rust crates covered | Table |
|---|---|---|---|---|
| common | `common/RavelObjectStore.tla` | 9 | ravel-object-store, ravel-commit, ravel-ingest | [common/traceability.md](common/traceability.md) |
| commit | `commit/CommitProtocol.tla` | 21 | ravel-ingest, ravel-commit, ravel-catalog, ravel-maintain, ravel-types | [commit/traceability.md](commit/traceability.md) |
| catalog | `catalog/CatalogMVCC.tla` | 26 | ravel-catalog, ravel-commit, ravel-maintain, ravel-query | [catalog/traceability.md](catalog/traceability.md) |
| lifecycle | `lifecycle/LifecycleGC.tla` | 29 | ravel-maintain, ravel-commit, ravel-query, ravel-catalog | [lifecycle/traceability.md](lifecycle/traceability.md) |
| resharding | `resharding/OnlineResharding.tla` | 19 | ravel-ingest, ravel-catalog, ravel-commit, ravel-types, services/ravel-cli | [resharding/traceability.md](resharding/traceability.md) |
| maintenance | `maintenance/MaintenanceOwnership.tla`, `maintenance/CompactionClaims.tla` | 45 | ravel-fleet, ravel-maintain, services/ravel-cli, services/ravel-server | [maintenance/traceability.md](maintenance/traceability.md) |
| agents | `agents/AgentProtocol.tla`, `agents/AgentEffects.tla`, `agents/AgentIntegrated.tla` | 54 | ravel-agents-core, ravel-agents-store | [agents/traceability.md](agents/traceability.md) |

Total: 203 traceability rows across the suite.

## Test debt

Every row still lacking a test, gathered from each area's `traceability.md`
and tagged by area, the Rust path the row cites, and the reason no test
covers it.

### maintenance (1 row, test gap)

- `AbandonPublish` —
  `crates/ravel-maintain/src/claim_guard.rs::ClaimGuard::checkpoint` — the
  shipped guard answers Cancel only once the claim is lost or gone, and the
  shipped site of the abandon-on-present-part step is not mapped yet; a test
  of that step follows its mapping (#4520)

### lifecycle (2 rows, test gap)

- `PublishRewrite` (no lease fence) —
  `crates/ravel-maintain/src/erasure_rewrite.rs::publish_rewrite_record` —
  every convergence test in ravel-maintain replays one snapshot through the
  publish path twice; none has identity B list the bucket after identity A's
  lease expires and publish before A's own publish lands
- `ExpireQuery` (exclusive deadline) —
  `crates/ravel-query/src/log_series.rs::deadline_exceeded` and
  `crates/ravel-sql/src/flight/stream.rs::statement_stream::fragment_stream::SnapshotInvalidated`
  — no test pins a
  redemption at exactly `now_ns == deadline_ns`:
  `an_expired_ticket_is_rejected` advances one second past the deadline, and
  `log_series_deadline_exceeded_before_any_fetch` pins at-or-past but not
  the exact tick

### agents (14 rows, test gap)

- `Destroy` — `crates/ravel-agents-core/src/kernel.rs::Kernel::tombstone` —
  the tombstone leaves a scheduled timer in HEAD and `check_active` refuses
  its fire, but no test schedules a timer, tombstones the agent and asserts
  `FireTimer` is `AgentGone` and the recreated HEAD holds no scheduled timer;
  the property test's refused fire is skipped, not asserted
- `Takeover` — `crates/ravel-agents-core/src/kernel.rs::Kernel::takeover` —
  no test asserts `Reply::Owned` with the epoch equal to the observed epoch
  plus one; the stale-commit test refuses on the owner id as well and the
  property test asserts only that the epoch does not go back
- `BeginTurn` — `crates/ravel-agents-core/src/kernel.rs::Kernel::begin_turn` —
  no test begins a turn with two pending inputs and asserts the lower
  `accept_seq` is bound
- `CancelTimer` — `crates/ravel-agents-core/src/kernel.rs::Kernel::cancel_timer`
  — no test cancels an armed generation, asserts `TimerCancelled`, and then
  asserts a fire for that generation enqueues nothing; the only cited test
  exercises the late cancel the model does not cover
- `MonotonicIdentity` — `crates/ravel-agents-core/src/kernel.rs::Kernel::publish`
  — `kernel_sequences_keep_the_head_invariants` asserts `root_revision`,
  `incarnation` and epoch but no clause on `timer_generation`; the model
  and the kernel disagree on whether it survives a recreate (#3344)
- `TenantIncarnationIsolation` —
  `crates/ravel-agents-store/src/publish.rs::AgentStore::decode_head` — no
  test reaches the "HEAD names a different agent" refusal or
  `Kernel::create`'s tenant and agent check

- `ReplayIntentDrift` (`crates/ravel-agents-core/src/kernel.rs::Kernel::commit_intent`):
  no test recommits an intent key with a different input hash and asserts
  the turn is blocked with the intent unchanged
- `AdminAuthorize` (`crates/ravel-agents-runtime/src/effects.rs::Coordinator::reconcile_authorize`):
  no test calls `reconcile_authorize` on an effect that is `Authorized` at
  an earlier attempt and asserts it is refused with nothing dispatched
- `AdminRecordResult` (`crates/ravel-agents-runtime/src/effects.rs::Coordinator::reconcile_attach`):
  no test calls `reconcile_attach` on an effect `Authorized` without a
  result and asserts it is refused with HEAD unchanged
- `CommitCancelled` (`crates/ravel-agents-core/src/kernel.rs::Kernel::complete_turn`):
  no test requests a cancel while an effect of the turn is `InDoubt` and
  asserts the completion is refused until reconciliation
- `PutPayloadLostResponse` (`crates/ravel-agents-store/src/publish.rs::AgentStore::put_object_at`):
  no test loses the response of a payload PUT that applied and asserts the
  retried enqueue is accepted with one payload object
- `StepTranscriptCompatible` (`crates/ravel-agents-core/src/kernel.rs::Kernel::commit_intent`):
  the intent half, the same gap as `ReplayIntentDrift`
- `DispatchRequiresCommittedAuthorization` (`crates/ravel-agents-core/src/kernel.rs::Kernel::authorize_attempt`):
  no test asserts the refusal of an effect that is not journaled
- `CancellationRespected` (effects form,
  `crates/ravel-agents-runtime/src/effects.rs::Coordinator::refuse_cancelled`):
  the kernel refuses an owner authorization under a cancel request
  (`kernel.rs:1764`) and ignores a result for a cancelled input
  (`kernel.rs:1856`), but no test records a step after a cancel request and
  asserts whether `require_running` refuses it

Total test-debt rows: 17 (maintenance 1, lifecycle 2, agents 14).
