# Troubleshooting

Find your symptom, confirm the cause, then take the action. Every entry has
the same four parts: the symptom, the cause, a command or a metric that
confirms the cause, and the action.

If an alert is paging, read the first three sections in full before you act.
In those three cases the obvious first action makes the situation worse.

Two facts apply to every entry:

- Only a process that runs the maintenance loop compacts, applies
  retention, sweeps or scrubs: `--mode maintain`, and `--mode all` unless it
  was started with `--disable-maintenance`. If storage grows or retention
  deletes nothing, first make sure that such a process exists. See
  [Maintenance](maintenance.md).
- You can delete a catalog HEAD object as a supported repair. Deleting any
  other object by hand is not a supported repair. The sweeper's orphan rule
  treats a data object whose commit record you removed as garbage to reclaim.

Sections:

- [The mass-orphan circuit breaker tripped](#the-mass-orphan-circuit-breaker-tripped)
- [Commit records were deleted out of band](#commit-records-were-deleted-out-of-band)
- [Queries are missing recently written data](#queries-are-missing-recently-written-data)
- [A process refuses to start](#a-process-refuses-to-start)
- [Readiness, storage and authentication](#readiness-storage-and-authentication)
- [Maintenance is not running, or not finishing](#maintenance-is-not-running-or-not-finishing)
- [Data integrity and correctness alarms](#data-integrity-and-correctness-alarms)
- [Query cost and results](#query-cost-and-results)
- [Profile server memory](#profile-server-memory)

## The mass-orphan circuit breaker tripped

### Breaker trip

**Symptom.** `increase(ravel_maintain_orphan_breaker_tripped_total[5m]) > 0`

**Cause.** A sweep pass found a large set of data objects whose commit records
are gone. This usually means that records were deleted out of band, and not
that many flushes were abandoned.

**Confirm.** The counter increment is the confirmation. The counter increments
only on a real trip.

- A trip can happen only on a tick that ran candidate selection. Candidate
  selection runs on the full-sweep cadence (`interior_reverify_ns`, 6 hours by
  default), not on every tick.
- `ravel_maintain_orphans_withheld` on `/metrics` gives the size of the set
  that the last such pass withheld. A tick that skipped selection leaves the
  gauge unchanged.
- To run the same evaluation and delete nothing, run
  `ravel-cli maintain sweep --tenant <t> --signal <s> --shard <n> --dry-run`.
- The `--signal` option of that command accepts `metrics`, `logs` and `spans`
  only. A trip under `signal="alerts"` or `signal="audit"` has no CLI dry run.
- The alerts and query-audit shards are swept on every maintain tick of the
  process that owns the unit, not only on the full-sweep cadence. The next
  such tick re-evaluates the breaker from live counts.
- `ravel_maintain_orphans_withheld` is not set for those two shards. Their
  only signals are the tripped counter and the error log line that carries
  the withheld count.

**Action.** Restore the missing commit records before the next pass runs. Do
not wait for the trip to persist. The reasons are below.

### What a trip means

Alert on the **first trip**, with `increase(...) > 0`. Do not alert on a
sustained condition. The counter only increments, so any increase is a trip
that happened, whether or not the shard still trips now.

A trip means that both of these conditions held on that pass:

- The pass found at least `orphan_breaker_min_count` orphan candidates
  (default 50<!-- pin: const:gc.orphan_breaker_min_count -->).
- The candidates were more than `orphan_breaker_max_ratio` of the shard's
  listed L0 objects (default 10%<!-- pin: const:gc.orphan_breaker_max_ratio -->).

The pass deleted nothing and halted. The other two sweep rules,
superseded-input and unreferenced-L1, still ran. They are anchored on durable
records and not on the absence of a record.

### A trip can clear unrepaired

Each pass recomputes the trip condition from live counts, with no memory of a
prior trip. So a shard can stop tripping while the missing records are still
missing:

- **Dilution.** New well-recorded writes to the same shard lower the ratio
  below the threshold, and the orphan count does not change. 55 orphans among
  500 objects trips at 11%. 200 further writes with no data loss give 55/700,
  which is 7.9% and does not trip. The next pass deletes those same 55
  objects.
- **Partial restoration.** You restore some of the missing records and the
  remaining count falls below the floor. 55 orphans trips. If you restore 6,
  49 remain, under the default floor of 50<!-- pin: const:gc.orphan_breaker_min_count -->. The next pass does not trip and
  deletes the other 49 before you restore them.

Relying on the breaker to hold a shard open until every record is back is
relying on a guarantee that does not exist. The only durable way to stop the
deletion is to restore the missing records before the next pass runs. Follow
[commit records were deleted out of band](#commit-records-were-deleted-out-of-band).

### Force a pass

```sh
ravel-cli maintain sweep --tenant <t> --signal <metrics|logs|spans> \
  --shard <n> --override-orphan-breaker
```

This command runs one overridden pass, which deletes the withheld candidates
despite the trip. The override applies to that one invocation. The server
never sets it, and the breaker has no memory across invocations, so a later
pass without the override evaluates fresh.

Use the override only after you confirm that deletion is safe. Either restore
the records, or independently verify that the candidates are abandoned data.
Out-of-band record loss forges the same record-absence signal that the orphan
rule re-verifies against.

The alerts and query-audit shards have no override, because the command does
not accept those signals. The maintain tick that next sweeps the shard moves
the candidates to `quarantine/` as soon as the live counts fall below the
thresholds. So restore the records first, or restore the objects from
quarantine within its retention.

### What the breaker misses

A quiet breaker is not an all-clear. The breaker has four gaps:

- It never trips below the count floor, whatever the ratio. So one pass can
  always delete a total loss on a small shard.
- One pass can delete up to the ratio ceiling of a large shard's objects and
  never trip.
- Dilution and partial restoration can let a pass through the remaining loss.
- Each unit is evaluated in isolation, with no cross-shard or cross-tenant
  aggregation. Loss spread thin across many shards can stay under every
  shard's threshold while the total is large.

The gauge `ravel_maintain_orphans_present` closes the small-scale gap. It
carries the total candidate count of the most recent pass, whether or not the
breaker tripped.

"Most recent pass" means the most recent pass that ran the orphan rule:

- Orphan candidate selection runs on the full-sweep cadence
  (`interior_reverify_ns`, default 6 h<!-- pin: server:--maintain-interior-reverify -->), not on every maintain tick (default
  300 s<!-- pin: server:--maintain-interval-secs -->).
- The ticks in between skip the rule and report nothing about orphans. They
  leave the gauge unchanged and do not reset it to zero.
- The gauge is refreshed once per full-sweep interval, so a value can be up
  to one full-sweep interval old.
- Read a change as "the last orphan pass found this", never as "as of this
  scrape". A return to zero shows on the next pass that runs, not on the
  next tick.

The gauge also reports only one unit per tick. Its labels are mode and signal,
while the sweep runs per tenant, signal and shard. Each pass overwrites the
same series, so a unit that measured zero can mask the nonzero measurement of
another unit.

### Orphans below the thresholds

**Symptom.** `ravel_maintain_orphans_present > 0` for `12h`

**Cause.** One of two conditions holds. A small number of commit records were
lost for one shard, below both breaker thresholds. Or an abandoned flush is
stuck.

**Confirm.**
`ravel-cli maintain status --tenant <t> --signal <s> --shard <n> --hour <n>`
reports the L0 record count of that bucket against what is present.
`ravel-cli maintain sweep ... --dry-run` prints the candidate set and deletes
nothing.

**Action.** Investigate before `grace + max_flush_lifetime` elapses (25 h on
the defaults: 24 h <!-- pin: const:gc.grace --> plus 1 h<!-- pin: server:--gc-max-flush-lifetime -->). If records are missing, follow
[commit records were deleted out of band](#commit-records-were-deleted-out-of-band).

Twelve hours is approximately half the grace window. One normal
abandoned-flush cleanup between passes does not page, and real loss alarms
with hours to spare. Twelve hours is also longer than the default 6 h <!-- pin: server:--maintain-interior-reverify -->
full-sweep interval that refreshes the gauge, so a sustained alert window
always spans at least one orphan pass. If you raise `interior_reverify_ns`,
keep the alert window longer than it, or the window can close on a single
stale sample.

Do not alert on `ravel_maintain_orphans_withheld`. It reflects only the most
recent pass that ran the orphan rule. It drops to zero on the next pass that
does not trip, including one that stopped tripping through dilution.

## Commit records were deleted out of band

**Symptom.** Data that was written is invisible to queries, and the orphan
breaker tripped or `ravel_maintain_orphans_present` is nonzero.

**Cause.** Commit records for a shard were removed outside Ravel: an
accidental delete, a lifecycle rule on the wrong prefix, or a mistyped prefix
delete.

**Confirm.**
`ravel-cli maintain sweep --tenant <t> --signal <s> --shard <n> --dry-run`
lists the record-less data objects as orphan candidates.
`ravel-cli catalog list --tenant <t> --shards <n>` shows what the catalog
still resolves.

**Action.** Do the five steps below in order. Step 1 is mandatory.

Readers cannot see the data objects that those records named. Two clocks run
against the repair:

- After the orphan grace horizon, the sweeper moves the objects out of the
  live keyspace to a `quarantine/` prefix. `commit reconstruct` does not look
  there.
- After `quarantine_horizon_ns` (default 7 days<!-- pin: const:gc.quarantine_horizon -->), a second reaper deletes the
  quarantine copy. The object is then gone permanently.

`ravel-cli commit reconstruct` does the recovery. It rebuilds the commit
record of each record-less L0 data object from the footer of that object. It
reads the live L0 prefix only, so you must first copy back anything already
quarantined (step 2).

1. **Stop maintenance for the tenant.** Stop every process that runs the
   maintenance loop: stop each `--mode maintain` process completely, and
   restart each `--mode all` process with `--disable-maintenance`. If
   maintenance runs anywhere, the sweeper's orphan rule quarantines the
   objects while you reattach them.

   - This is the one method that protects a tenant under repair whatever its
     config-record status.
   - `--maintain-tenant` excludes only tenants that do not yet carry a
     durable config record. After a tenant carries one, no flag excludes it
     from maintenance. A restart restricted to other tenants does not keep
     the sweeper off it.
   - Do not rely on the orphan breaker to hold the shard open. See
     [a trip can clear unrepaired](#a-trip-can-clear-unrepaired).

2. **Restore anything already quarantined.** List the tenant's quarantine
   prefix and compare it against the orphan candidates that the sweep
   reported:

   ```sh
   aws s3 ls --recursive s3://<bucket>/quarantine/t/<tenant_hash>/
   ```

   Each entry is `quarantine/<original key>/q<quarantined_at_ns>`. To get the
   live key, remove the `quarantine/` prefix and the trailing `/q<ns>`
   segment. The original key is preserved verbatim in between, so the
   transform is textual and needs no lookup. Copy the object back to the live
   key. Copy, do not move, until step 4 passes: the quarantine copy is the
   only other copy.

   `ravel-cli` has no command for this step yet, so use the object-store
   tooling that the bucket takes. Objects whose quarantine timestamp is older
   than `quarantine_horizon_ns` are already gone and are not recoverable from
   here.

3. **Reconstruct the missing records**, one shard at a time:

   ```sh
   ravel-cli commit reconstruct --tenant <name> --signal <metrics|logs> --shard <n>
   ```

   The command lists the shard's record-less L0 data objects. It rebuilds a
   commit record for each one from its footer and writes the record
   create-if-absent. It never overwrites an existing record and never deletes.
   It prints a per-object report of reconstructed, already-present and
   failed, and exits nonzero if any candidate failed. Repeat for each shard in
   the affected range.

4. **Verify custody and catalog state** before you resume maintenance:

   ```sh
   ravel-cli maintain verify-custody --tenant <name>
   ravel-cli catalog verify --tenant <name> --signal <signal>
   ```

   `verify-custody` re-hashes every live data object against its key. It also
   confirms that the data of every surviving record is present.
   `catalog verify` re-lists sealed records and diffs them against the
   snapshot for the one signal that `--signal` names. The default is metrics,
   so run it once for each signal that the tenant writes. Both commands must
   exit zero before you trust the repair.

5. **Resume maintenance.** Start the `--mode maintain` processes again, and
   restart the `--mode all` processes without `--disable-maintenance`. The sweeper
   now sees the reconstructed records and treats their data objects as
   referenced. Then delete the quarantine copies that you restored from in
   step 2. If you do not, the reaper leaves them until their own horizon.

Reconstruction rebuilds two fields as approximations:

| Field | Rebuilt from | Why |
|---|---|---|
| The record's creation time | The data object's own last-modified time | No footer carries it. |
| The ingest-hour bucket, for logs | The earliest observed sample | Log footers do not carry it. |

The rebuilt record is a reconstruction and does not claim byte-for-byte
provenance. Reconstruction also does not detect bit rot: it rebuilds a record
that describes the bytes currently stored. Use `verify-custody` for the
content-hash check.

## Queries are missing recently written data

A query that pins a commit token reads that commit key directly and not
through the snapshot, so it still returns the data. Use that difference to
tell this case apart from data that was never written.

### A write returns no commit token, or is not visible for up to 40 s

**Symptom.** An OTLP or OTAP export returns 2xx with no
`x-ravel-commit-token` header, and a query right after it does not see the
data. The data appears later, at the default flush settings up to about 40 s <!-- pin: server:--max-flush-delay-idle -->
after the write (up to 1 h with `--idle-flush-byte-floor` set).

**Cause.** The request named no acknowledgement mode, so it got the server's
`--default-ingest-mode`, which is `buffered` unless an operator set it. A
buffered acknowledgement carries no token, and a buffer under 256 KiB of
estimated object bytes flushes 40 s after its oldest row
(`--max-flush-delay-idle`). Until that flush a crash can lose the
acknowledged rows, and so can a flush that cannot complete within its time
budget.

**Confirm.** The response to the write says
`x-ravel-effective-ingest-mode: buffered`. On the server, the startup log
line `default ingest mode is buffered` on the process that took the write,
and the absence of an `x-ravel-ingest-mode` header on the request.

**Action.** Send `x-ravel-ingest-mode: strict` on a request that needs its
token or an immediate read-back. Run the server with
`--default-ingest-mode strict` (`RAVEL_DEFAULT_INGEST_MODE=strict`) when no
client may lose an acknowledged write in a crash or a storage outage. A client
that names `buffered` still gets buffered under that default; run the server
with `--required-ingest-mode strict` (`RAVEL_REQUIRED_INGEST_MODE=strict`) to
make its writes strict too.

### Acknowledged rows dropped without a crash

**Symptom.** The `RavelIngestAcknowledgedRowsDropped` alert fires, or a
buffered write that was acknowledged never becomes queryable although no
process crashed. No client saw an error for those rows.

**Cause.** Rows were dropped after they were acknowledged and before their
commit was confirmed. `ravel_ingest_acknowledged_rows_lost_total` counts them
in rows, by `signal`, and its `cause` label says why:

| `cause` | What it points at | See also |
|---|---|---|
| `retry_exhausted` | A slow, failing or refusing store | `ravel_ingest_abandoned_retry_exhausted_total` |
| `queue_deadline`, `hour_bound` | A stalled shard or a full write gate | `ravel_ingest_abandoned_queue_deadline_total`, `ravel_ingest_abandoned_hour_bound_total` |
| `stale_provisioning` | Failing reads of the provisioning record | `ravel_ingest_abandoned_stale_provisioning_total` |
| `input_rejected` | A broken host clock or a writer defect | `ravel_ingest_abandoned_input_rejected_total` |
| `gate_fault` | A server defect on the write gate, or an encode cancelled at shutdown | `ravel_ingest_flush_gate_faults_total` |
| `format_floor` | A build older than the bucket's format floor | `ravel_format_floor_refused_total`, which also counts writes refused before they were acknowledged |
| `compat_refused` | The `sys/compat` activation policy | `ravel_compat_publish_refused_total`, by `reason` |
| `merge_refused` | Two identities under one series or stream id, or log rows that cannot be converted | `ravel_ingest_collisions_total`, `ravel_ingest_lines_refused_without_waiter_total` |
| `shutdown_residue`, `shutdown_overrun`, `listener_join_abandoned` | A shutdown that could not write every row | [Shutdown lost acknowledged rows](#shutdown-lost-acknowledged-rows) |

The [consistency model](../../consistency-model.md), buffered mode, lists
every case. The counter is an upper bound in the cases
[the observability guide](../observability.md#the-acknowledged-loss-alert)
lists: some of the counted rows can be in the store, or belong to a request
that got no 2xx. It does not cover a crash, and it does not move when a shard
actor dies with rows in its buffers (`ravel_ingest_shard_deaths_total`).

**Confirm.** `increase(ravel_ingest_acknowledged_rows_lost_total[10m]) > 0` on
the process, by signal and cause. Each loss also writes an ERROR line with
`cause` and `rows`, which names the shard and the tenant hash for every cause
except `shutdown_overrun` and `listener_join_abandoned`. For the three shutdown
causes read the log of the process that exited: a scrape is unlikely to see
them.

**Action.**

1. Fix what the `cause` label points at. The
   [cause table](../observability.md#the-acknowledged-loss-alert) in the
   observability guide has one action for each.
2. The dropped rows are not recoverable from Ravel. Have the sender
   re-send the window if it can.
3. For writes that must not be lost this way, run the server with
   `--default-ingest-mode strict` or send `x-ravel-ingest-mode: strict`: a
   strict write in a dropped flush is answered with an error instead. If some
   senders name `buffered` themselves, run it with
   `--required-ingest-mode strict`, which overrides that header.

### Sealed commits missing from the snapshot

**Symptom.** A query over a recent window returns fewer series or rows than
were written. The same query with an explicit minimum commit token returns
them.

**Cause.** A folder whose clock ran fast beyond its seal margin sealed an hour
before every writer's flush for it had landed. A commit published into the
already-sealed bucket is invisible to snapshot-reading queries. A hand fold
with `--max-flush-lifetime 0s` or `--writers-stopped`, or a `ravel-cli load
--fold-after-load`, run while another writer was live, has the same effect
for a commit no fold picked up before the hour's natural seal margin passed.
Every fold whose own seal margin has not yet passed an hour sealed early
re-lists it and folds what it finds (see
[Sealed hours](../../catalog-and-mvcc.md#sealed-hours)), so this needs a
commit published after that margin, or no such fold running between the
commit and the margin.

**Confirm.** `ravel-cli catalog verify --tenant <name> --signal <signal>`
exits nonzero with a nonempty "missing from snapshot" count.
`increase(ravel_scrub_seal_divergence_total[1h]) > 0` is the scheduled form of
the same check.

**Action.** [Rebuild the snapshot](#rebuild-the-snapshot).

### Flushes refused for clock lag

**Symptom.** All of these occur on one process:

- Writes return retryable 503s (strict mode), or its buffered rows never
  flush.
- Later writes get HTTP 429 after its buffer byte budget fills.
- The WARN log reads
  `flush clock lags the object store's observed clock beyond the clock-skew allowance; refusing the flush`.

**Cause.** The clock of the process host runs behind the object store's clock
by more than five minutes. Five minutes is the compiled-in clock-skew
allowance. The check does not read a configured `clock_skew_allowance_ns`.

A publish can stamp an ingest hour that the fold already sealed. So the
process refuses every flush and puts the rows back in the
buffer, where they stay until they can be published. A flush moves neither
clock, so the refusals continue until the host clock converges. The growing
buffer fills the process-wide byte budget, and then new writes are shed with
HTTP 429.

**Confirm.** `increase(ravel_ingest_clock_lag_refused_total[10m]) > 0` on that
process, by signal (the `RavelWriterClockLagRefused` alert). A nonzero
`ravel_ingest_clock_lag_bypassed_at_shutdown_total` on a process that is
shutting down means that its teardown drain published rows with the check
bypassed.

**Action.**

1. Fix NTP on the host. Refused flushes retry on the next trigger and publish
   when the lag is back inside the allowance.
2. If `ravel_ingest_clock_lag_bypassed_at_shutdown_total` moved, those rows
   can sit in a sealed hour. If a token-less read is missing them,
   [rebuild the snapshot](#rebuild-the-snapshot).

### Rebuild the snapshot

1. Run `ravel-cli catalog verify --tenant <name> --signal <signal>`, once for
   each signal that the tenant writes. A nonzero exit with a nonempty missing
   count confirms sealed commits that the snapshot does not know about.
2. Delete the tenant's HEAD object for the affected signal,
   `t/<tenant_hash_hex>/catalog/<signal>/HEAD`. `ravel-cli` has no subcommand
   for this. Use the store's own tooling (`aws s3 rm`, with `--endpoint-url`
   against RustFS or any other S3-compatible store). The delete is safe: an
   absent HEAD means "no snapshot yet", and the next fold rebuilds one from a
   full listing.
3. Run `ravel-cli catalog fold --tenant <name> --shards <n> --signal <signal>`,
   or wait for the next background fold tick. The `rebuilt: true` line in the
   report confirms that the fold rebuilt from scratch and did not extend the
   prior snapshot.
4. Run `ravel-cli catalog verify` again to confirm that the divergence is
   gone.

Ravel has no force-rebuild flag. Deleting HEAD is the supported way to force a
rebuild, because it uses the same absent-HEAD path that a new tenant takes on
its first fold.

Then fix the cause. Review the clock of the folder host, or the seal margins
that you changed. See
[the seal margin](maintenance.md#the-seal-margin-and-why-it-matters).

## A process refuses to start

Every refusal below is a hard error before any listener binds. None is
transient and none clears on restart.

Most are a disagreement between the process configuration and what object
storage records. `CorruptGenerations` is the exception: the record is invalid
on its own, with no configuration value to disagree with, and the process
cannot trust it to route on.

### Shard count hides data

**Symptom.** Startup error that adopting a tenant's data would hide it. The
error names a tenant, a signal, and an observed shard index at or above the
configured `--shards`.

**Cause.** The process is configured with a lower `--shards` than the tenant's
pre-record data already used. A record written at the configured value leaves
existing series in higher shards unroutable.

**Confirm.** The error names the observed index and the configured value.
`ravel-cli catalog list --tenant <t> --shards <n>` against the higher value
resolves those records.

**Action.** Raise `--shards` to cover every observed shard index for that
tenant, or first run `ravel-cli provision adopt` at the correct value.

A difference between the live default and the recorded count of an
already-provisioned tenant does not refuse startup. That tenant keeps its
recorded count and routes over it.

### Corrupt generation history

**Symptom.** Startup error `CorruptGenerations`. It names a tenant, a signal,
and the specific structural defect (for example `ScalarMismatch` or
`FirstActivationNonzero`).

**Cause.** The provisioning record of a statically-known tenant decoded, but
its `generations` history fails a structural invariant:

- The scalar `shard_count` disagrees with the count of generation 0.
- Generation 0 is not at `activation_hour` 0.
- The history is not dense or not activation-increasing.
- The count of a generation is out of range or is a no-op repeat.

`validate_static_provisioning` propagates the error before any listener
binds. The same defect fails the first ingest touch of a dynamic tenant and
increments `ravel_provisioning_shard_count_mismatch_total`. If the maintain
loop hits the defect first, it skips the maintenance tick of that tenant.

**Confirm.** The error names the tenant, signal, and defect variant.

**Action.** No live-configuration flag corrects this. Repair the record by
hand, or re-provision the tenant:

- Restore a valid `generations` history for that (tenant, signal) object.
- Or delete the record and run `ravel-cli provision adopt` again, if it is
  safe to re-derive shard_count from currently observed data.

### Garbage-collection value mismatch

**Symptom.** Startup error that names a configured and a stored
garbage-collection value and the rule violated.

**Cause.** A `--gc-*` flag disagrees with the durable `sys/gc` object. In a
process that runs the maintenance loop (`--mode maintain`, and `--mode all`
without `--disable-maintenance`) the horizon and grace must be equal to the
stored values. It is
not sufficient that they satisfy the inequality.

**Confirm.** `ravel-cli gc-config show` prints the stored values and whether
the bucket is bootstrapped.

**Action.** Align the flags with the stored object. To change the stored
values instead:

1. Change the object with `ravel-cli gc-config set`.
2. Bring the flags of every mode into line.

A query deadline above the stored maximum is rejected, never clamped.

### Store not qualified

**Symptom.** Startup error that the store is not qualified, or that its
qualification is stale.

**Cause.** A fresh bucket was never qualified, or its record predates the
required suite floor of this binary.

**Confirm.** The startup output reports the two conditions as distinct named
errors.

**Action.**

1. Run `ravel-cli store qualify --store s3 ...` against the bucket. If the
   record is stale, use a current build.
2. Start the server.

### Tenant-hash key missing

**Symptom.** Startup error that a fresh bucket needs a tenant-hash key.

**Cause.** A fresh bucket was started with neither `--tenant-hash-key-file`
nor `--tenant-hash-unkeyed`. Keyed is the default and the choice is permanent
for the bucket.

**Confirm.** The error names both flags.

**Action.** Pass the key file. If you intend the unkeyed scheme, pass
`--tenant-hash-unkeyed`. Decide before you start: no migration between the two
schemes is possible.

### Key fingerprint mismatch

**Symptom.** Startup error that the fingerprint of the configured key
disagrees with the bucket marker.

**Cause.** The wrong deployment key was mounted.

**Confirm.** `ravel-cli tenancy show --tenant-hash-key-file <path>` verifies a
key against a bucket offline, without starting a server.

**Action.** Mount the correct key. A wrong key is a failed deploy and does not
create a second namespace. Do not switch schemes to get past the error.

### Fragment key file missing

**Symptom.** Startup error that names `--distributed-query` and a missing key
file.

**Cause.** Distributed reads were enabled without `--fragment-key-file`.

**Confirm.** The error names both flags.

**Action.** Provide the key file. It holds 32-byte keys, one per non-empty
line. Each line is 64 hexadecimal characters. A file with no key line, or
with a line of another length, fails startup with a line number.

### Bucket protection violated

**Symptom.** Startup error that the bucket's protection configuration violates
the required bucket configuration.

**Cause.** `--require-bucket-protection` is set on `--store s3` and the bucket
fails a refusing condition: `object-lock`, `abort-multipart`,
`no-foreign-rule`, or `noncurrent-expiration` on a versioned bucket.

**Confirm.** The error names each failed refusing condition with the reason.
The process exits before any listener binds, so it serves no `/metrics` to
scrape. Read the error from the startup output (`kubectl logs --previous <pod>`
for a pod that the refusal restarts). `ravel-cli store verify-protection`
prints every condition.

**Action.** Correct each named condition at the bucket layer and restart. For
a development deployment, you can drop the flag instead.

An unknown condition warns and starts. Only a failed refusing condition
refuses. See [Deployment](deployment.md#bucket-protection-at-startup).

### Retention window below floor

**Symptom.** Startup error that a retention window is below the floor.

**Cause.** `--retention-default` or `--retention-tenant` is shorter than the
ingest lag, flush lifetime, skew allowance and one bucket span combined.

**Confirm.** The error names the configured window and the floor.

**Action.** Raise the window. Startup refuses a short window and does not
clamp it, so that a bucket can never be tombstoned before it is sealed.

### Admission limits file error

**Symptom.** Startup error that names a key in the admission limits file.

**Cause.** The file is not valid TOML, names an unknown key, has an empty
tenant id, has a zero or negative count, or has a burst with no rate to pair
with.

**Confirm.** The error names the offending table and key.

**Action.** Correct the file. Validation is fail-closed: a bad file never
falls back to the shipped defaults.

### Conflicting credential flags

**Symptom.** Startup error that names two conflicting credential flags.

**Cause.** `--s3-auth instance-role` was combined with a static credential
flag. An exported `RAVEL_S3_ACCESS_KEY` counts.

**Confirm.** The error names both the auth mode and the offending flag.

**Action.** Remove the static credential, including from the environment.

### mTLS listener address

**Symptom.** Startup error that `--mtls-enabled` requires `--mtls-listener`,
or that one listener address must not equal or overlap another.

**Cause.** The mTLS resolver is installed only on its own listener, and each
dedicated listener must bind an address of its own. `0.0.0.0:9000` overlaps
`127.0.0.1:9000`, because the first takes the port on every IPv4 address. See
[the dedicated fragment listener](deployment.md#the-dedicated-fragment-listener)
for the rule.

**Confirm.** The error names the flags and the colliding address.

**Action.** Give the mTLS and fragment listeners their own addresses.

### mTLS listener not loopback

**Symptom.** Startup error that `--mtls-listener` does not bind a loopback
address and requires `--mtls-trust-forwarded-header`.

**Cause.** The resolver believes a proxy-forwarded header and does not verify
a certificate. Only a loopback bind proves by topology that a local proxy is
the only possible source of the header.

**Confirm.** The error names the bound address and the flag.

**Action.** Bind the listener to loopback. Or add
`--mtls-trust-forwarded-header` to assert that a verifying proxy fronts the
address and that no client can reach it directly. The flag turns nothing on.
It records your choice.

### Fragment endpoint not advertised

**Symptom.** Startup error that `--distributed-query` requires
`--advertise-fragment-endpoint` because a published listener binds an
unspecified address.

**Cause.** Under distributed query the process publishes the bound address of
its `--fragment-listener` for siblings to dial. No peer can dial `0.0.0.0` or
`::`.

**Confirm.** The error names the offending listener flag with its address.

**Action.** Pass `--advertise-fragment-endpoint <host[:port]>` with a host
that peers can reach, or bind the listener to a specific address. Without the
flag the failure is silent: siblings fail at connect and fall back to local
execution.

### Fragment certificate key usage

**Symptom.** Startup error that `--fragment-tls-cert` is missing the
`serverAuth` or `clientAuth` extended key usage, or both.

**Cause.** The fragment listener is mutual TLS and one certificate serves both
directions:

- A `serverAuth`-only certificate (what earlier releases documented) cannot
  dial a peer.
- A `clientAuth`-only certificate cannot be dialled.
- `anyExtendedKeyUsage` alone satisfies neither verifier.

**Confirm.** The error names the certificate path, the missing usage, and the
usages that the certificate does carry.
`openssl x509 -in <cert> -noout -ext extendedKeyUsage` shows the same.

**Action.** Reissue the certificate with
`extendedKeyUsage = serverAuth, clientAuth` (cert-manager:
`usages: [server auth, client auth]`) and restart.

Without the refusal, the process starts and serves the direction that the
certificate carries. It fails every handshake in the other direction and
falls back to coordinator-local execution, and nothing reports why.

### Distributed query without the dedicated listener

**Symptom.** Startup error that `--distributed-query` requires
`--fragment-listener`, or that it requires `--sql-ticket-key-file`.

**Cause.** Both distributed lanes dial only each worker's dedicated TLS
fragment listener, so `--distributed-query` needs that listener. In a build
that serves Flight SQL, every node also signs and verifies SQL slice tickets
with the keys in the SQL ticket key file, and no ticket key is derived from
the fragment key file.

**Confirm.** The error names the missing flag.

**Action.** Set `--fragment-listener` with `--fragment-tls-cert`,
`--fragment-tls-key` and `--fragment-tls-ca`, and `--sql-ticket-key-file`
(see [the deployment guide](deployment.md#the-dedicated-fragment-listener)).
A `RavelCluster` with `spec.query.distributedQuery.enabled` and all four Secret
references set already renders both. Or drop `--distributed-query`.

## Readiness, storage and authentication

### Fleet not ready

**Symptom.** `/readyz` returns 503 across the fleet and the load balancer has
taken it out.

**Cause.** The background store probe failed four consecutive reads of
`sys/tenancy`.

**Confirm.** `ravel_store_reachable == 0` on `/metrics`, and
`ravel_store_probe_failures_total` rises.
`curl -sS -o /dev/null -w '%{http_code}' http://<host>/readyz` returns 503
with no store call of its own.

**Action.** Fix the store or the credential. Readiness recovers on the first
successful probe, without a restart.

Do not lower the threshold. It is a fixed constant so that a single blip
cannot eject a fleet. Liveness is unaffected, so nothing restarts the
processes.

### Rollout halted on readiness

**Symptom.** A deployment gated on readiness halted mid-roll.

**Cause.** The same condition as [fleet not ready](#fleet-not-ready).
Readiness reflects store reachability, so a rollout stops while the store is
unreachable.

**Confirm.** As for [fleet not ready](#fleet-not-ready).

**Action.** Resolve the store outage. The roll then resumes.

### One process not ready

**Symptom.** A single process reports `/readyz` 503 while the store is
reachable and the fleet is otherwise healthy.

**Cause.** An ingest shard actor on that process was condemned because a flush
kept panicking. The usual cause is a poison-pill input for one shard, not a
transient fault.

- On the metrics pipeline, condemnation follows exhaustion of the respawn
  budget (`MAX_SHARD_RESPAWNS`, 3 deaths within one decay window).
- The logs and spans pipelines never respawn, so the first shard-actor death
  condemns immediately.

A condemned shard cannot recover in-process.

**Confirm.** `shards_condemned > 0` on `/metrics` for that process, with
`ravel_store_reachable == 1`. The `signal` label names the pipeline.

- On the metrics signal, `shard_deaths` first climbs to at least the respawn
  budget on that shard.
- On logs or spans, a single `shard_deaths` is enough.
- Writes to the condemned shard return the typed shard-unavailable error.

**Action.** Roll the process yourself. Nothing replaces it automatically: a
503 at `/readyz` only removes the pod from its Service endpoints, and
`/healthz` stays 200 by design. The pod is not restarted or rescheduled and
stays condemned indefinitely.

1. Capture the panicking flush from the error logs of that shard. If one
   tenant or series is the poison pill, a replacement condemns as fast.
2. Run `kubectl delete pod <pod>`, or
   `kubectl rollout restart deployment/<name>` for the whole set.

A fresh process starts with all shards live. On the metrics signal,
`shard_deaths` alone (with `shards_condemned == 0`) is transient respawn
recovery and is not a page.

### Bucket protection unknown

**Symptom.** `ravel_bucket_protection_unknown == 1`

**Cause.** `--require-bucket-protection` is on and the startup check could not
determine at least one bucket-protection condition. On S3 the usual causes
are:

- An access denial on one of the three configuration GETs. No IAM template
  under `deploy/iam/` grants them to a server role.
- A bucket-configuration read that did not finish within its 10-second bound.
- Lifecycle rules whose coverage of `t/` the check cannot prove.

Every backend other than S3 reports every condition unknown.

**Confirm.** The gauge, `ravel_bucket_protection_conditions_unknown` for how
many, and the single startup warning that names each unknown condition and
why.

**Action.** This is not necessarily a misconfiguration, but the platform
cannot see the protection that it depends on. Do one of these:

- Grant the read-only configuration permissions.
- Restate the lifecycle rules in a form that the check proves.
- Confirm the bucket settings out of band. `ravel-cli store verify-protection`
  reads them from the configuration of an S3 bucket and exits nonzero on
  anything that it cannot confirm. You can also use the provider console or
  the provider CLI.

Until `ravel_bucket_protection_conditions_unknown` is 0, a zero
`ravel_bucket_protection_conditions_failed` is not evidence that the bucket
is compliant.

### Bucket protection failed

**Symptom.** `ravel_bucket_protection_conditions_failed > 0`

**Cause.** `--require-bucket-protection` is on and the startup check found
that the bucket fails a condition that does not refuse to start:

- `versioning` off
- no `expired-delete-marker` cleanup
- `rule-scope` (the sanctioned rules do not cover every key under `t/`)
- a failing `noncurrent-expiration` on an unversioned bucket

**Confirm.** The gauge counts the failed conditions. The single startup
warning names each one with the reason. `ravel-cli store verify-protection`
prints every condition.

**Action.** Correct each named condition at the bucket layer. The gauge moves
at the next restart. See
[Deployment](deployment.md#bucket-protection-at-startup) for which conditions
refuse and which only warn.

### Orphaned multipart uploads

**Symptom.** Orphaned multipart uploads accumulate in the bucket.

**Cause.** Multipart uploads end without a confirmed abort, so parts can stay
behind and be billed. Ravel tracks this internally but does not yet export it
on `/metrics`.

**Confirm.** List multipart uploads directly against the bucket, for example
with `aws s3api list-multipart-uploads --bucket <bucket>`, or use the storage
console of your provider.

**Action.**

1. Make sure that the bucket has an **enabled**
   `AbortIncompleteMultipartUpload` lifecycle rule with a cleanup period of
   seven days or less.
2. Make sure that the scope of the rule covers Ravel's uploads. Use an empty
   prefix, so that the rule applies to the whole bucket, or a set of prefixes
   that together cover every `t/` prefix.

A rule that is present but disabled, or scoped to a prefix that Ravel never
writes, passes a "does a rule exist" check and reaps nothing. The parts keep
accumulating and stay billed. Nothing in Ravel reaps those parts, so that rule
is the only bound on the cost.

The platform-CLI checklist in the
[disaster recovery](../disaster-recovery.md) guide gives the
`get-bucket-lifecycle-configuration` query, gated on `Status==Enabled` and
that same whole-bucket-or-every-`t/`-prefix scope.

### Durable auth refresh fails

<a id="durable-auth-refresh-is-failing"></a>

**Symptom.** `increase(ravel_durable_auth_refresh_failures_total[15m]) > 0`

**Cause.** The background refresh cannot read or decode `sys/auth`. The usual
causes are a storage credential that broke or lost read on that key, an
object that is corrupt, or an object written under a different deployment key.

**Confirm.** The counter, labeled by mode, on `/metrics`. The cached map still
serves, so requests do not fail yet.

**Action.** Fix the credential or the object now. This is the early warning:
the staleness gate does not advance, and token resolution fails closed after
the hard-stale horizon passes.

### Durable tokens refused

**Symptom.** `increase(ravel_durable_auth_stale_fail_closed_total[5m]) > 0`

**Cause.** The cached token map is past the hard-stale bound, and durable
tokens are refused.

**Confirm.** The counter on `/metrics`, and clients that receive
authentication failures for tokens that worked before.

**Action.** Restore `sys/auth` readability. Resolution recovers on the first
successful refresh. The entry above,
[durable auth refresh fails](#durable-auth-refresh-fails), is the early
warning for this failure.

### Provisioning check failed

**Symptom.** `increase(ravel_provisioning_shard_count_mismatch_total[5m]) > 0`

**Cause.** A tenant failed its provisioning check hard. The check runs on the
first touch of a dynamic tenant and on the per-tenant gate of the maintenance
loop. One of three failures occurred:

- The record is unreadable: corrupt, or a future format version.
- The record decodes, but its generation history fails its structural
  invariants (`CorruptGenerations`, see
  [corrupt generation history](#corrupt-generation-history)).
- Data written before the record existed is present that a lower
  `shard_count` would hide.

A recorded count that only differs from the live `--shards` default is not
counted here. It is tolerated, and `ravel_provisioning_shard_count_drift_total`
counts it.

**Confirm.** The counter on `/metrics`. Neither source takes the process down,
and the two have different blast radii:

- A first-touch failure fails only the triggering request (a query that
  resolves the tenant, or an ingest write) with a typed error.
- A maintenance-loop failure fails no request, but skips the maintenance tick
  of that tenant for the cycle.

To tell which source fired, correlate ingest error logs against
`ravel_maintain_units_stalled` and the maintain pass log.

**Action.** Read the durable record for that tenant. Any nonzero increase is a
real problem, not a rate to threshold. The remedy depends on the failure:

| Failure | Remedy |
|---|---|
| Future-format record | Upgrade the binary to one that reads that version. |
| Corrupt record, or a generation history that fails its structural invariants | Restore the record from a known-good copy, or safely re-provision the tenant. An upgrade does not repair persisted history. |
| Record would hide data | Raise `--shards` to cover the observed shards of the tenant. |

If the source was the maintenance loop, maintenance does not continue for
that tenant while the record is broken. Retention, compaction, and everything
else that the loop drives are paused for the tenant until you fix the record.

### Unexpected unkeyed adoption

**Symptom.** `ravel_tenancy_v1_unkeyed_adoptions_total` incremented
unexpectedly.

**Cause.** A bucket with data and no tenancy marker was adopted as unkeyed,
permanently.

**Confirm.** The counter, and the log line beside it that names the adoption.

**Action.** If that bucket was meant to be keyed, stop. The adoption is
permanent and no migration is possible. Start a fresh keyed bucket and drain
into it.

## Maintenance is not running, or not finishing

### No process runs maintenance

**Symptom.** Storage keeps growing, retention deletes nothing, and object
counts per hour stay in the thousands.

**Cause.** No process runs the maintenance loop: no `--mode maintain`
process runs, and every `--mode all` process, if any, was started with
`--disable-maintenance`. Ingest, query and alert evaluation all run without
one. The scheduled catalog fold runs only in `maintain` and `all` processes,
so a deployment of `gateway` and `query` processes alone also pays listing
cost for the whole unsealed span.

**Confirm.** With no process running the maintenance loop, no
`ravel_maintain_*` series is present at all. Alert on
`absent(ravel_maintain_workers_live)`.

If a maintaining process runs but falls behind, four series show which part is
behind. Each has its own entry below.

| Series | Behind |
|---|---|
| `ravel_maintain_l0_records_pending` climbing | Compaction |
| `ravel_maintain_retention_lag_seconds` climbing past one protection horizon | Retention |
| `increase(ravel_maintain_objects_deleted_total[6h]) == 0` with a flat `ravel_maintain_bytes_reclaimed_total` | The sweep |
| `ravel_maintain_erasure_requests_past_deadline` above 0 | Selective erasure |

`ravel-cli maintain status --tenant <t> --signal <s> --shard <n> --hour <n>`
then narrows it to one bucket: a sealed, uncompacted bucket with a high L0
record count.

**Action.** Deploy a maintain process, or drop `--disable-maintenance` from
an `all` process. See [Maintenance](maintenance.md).

### No live maintain worker

**Symptom.** `ravel_maintain_workers_live` is `0`, or lower than the number of
processes that maintain the bucket.

**Cause.** The two values mean different things:

- `0`: the maintenance loop of that process has not started. A running loop
  counts its own process, so the gauge is at least 1 from then on, even while
  its heartbeat writes or registry reads fail. The shipped alert
  `RavelMaintainWorkersNotLive` (warning) fires when
  `ravel_maintain_workers_live == 0` holds for `5m`. It therefore reports a
  loop that has not started. Failing heartbeat writes and registry reads have
  their own alerts: [heartbeat writes fail](#heartbeat-writes-fail) and
  [registry reads fail](#registry-reads-fail).
- Lower than the number of processes: this process does not admit some of the
  others. Their records are stale, because their heartbeat writes fail or a
  clock is off by more than the 3 minute liveness window, or this process
  rejects their records. A process whose registry reads fail keeps its last
  live set, so its gauge does not move.

**Confirm.** The gauge is a count. To see who is live, who is stale, and which
records are rejected and why:

- Request `GET /api/v1/admin/cluster` from a maintaining process started with
  `--admin-listener`. In `maintain_workers`, `workers` has each worker's
  `state`, and `rejects` has each rejected key with its `reason`. A `status`
  of `degraded` or `unavailable` with reason `store_error` means that the
  registry read fails, and `error` has the text.
- Run `ravel-cli cluster status --maintain-key-file <path>` under the Admin
  storage role. It reads the records from the bucket and needs no server. A
  record from a server started without `--maintain-key-file` shows as
  `bad_mac`.

A process always lists itself as live, so ask a different process, or run the
command, to check that its heartbeat reaches the bucket. See
[who maintains a bucket](maintenance.md#who-maintains-a-bucket) and
[the limits of the view](maintenance.md#limits-of-the-cluster-view).

**Action.** For a `0` that persists after the process has started, the
maintenance loop of that process is not running. Read its log from the start
for a `maintenance:` error, then restart the process. If no process in the
deployment runs the loop, see
[no process runs maintenance](#no-process-runs-maintenance).

For a stale worker that still runs, look for
`maintenance: worker heartbeat write failed` in its log, and check the write
grant of the maintain role on `sys/maintain/workers/`. For a failed registry
read, check the list and read grants on the same prefix. For a `bad_mac`
reject, give every maintaining process the same `--maintain-key-file`; see
[two maintaining processes without a shared key](maintenance.md#two-maintaining-processes-without-a-shared-key).

### Heartbeat writes fail

**Symptom.**
`increase(ravel_maintain_heartbeat_write_failures_total[5m]) >= 3`, the
shipped alert `RavelMaintainHeartbeatWritesFailing` (critical).

**Cause.** The process cannot write its record under `sys/maintain/workers/`.
It writes one on each heartbeat tick, every 60 s, and no flag changes that
interval. Three failures in a row are the 3 minute liveness window. After it,
the other maintaining processes drop this one from their live set and take over
its units. This process still counts itself as live and as the owner of those
units, so two processes can work on one unit.

**Confirm.**

- Look for `maintenance: worker heartbeat write failed` in the log of the
  process the alert names. `error` has the answer of the store.
- Request `GET /api/v1/admin/cluster` on the `--admin-listener` address of a
  different maintaining process, or run
  `ravel-cli cluster status --maintain-key-file <path>`. The failing process
  shows as `stale`, or is absent once its key was deleted. Do not ask the
  failing process: it lists itself as live. When the registry reads of the
  other process fail as well, its `maintain_workers` section is `degraded` and
  can still list the failing process as `live`.

**Action.** Check the write grant of the maintain role on
`sys/maintain/workers/`, then the reachability of the store. The next
successful write puts the process back in the live sets, without a restart.

The counter counts failed ticks, not store requests. A tick writes the
heartbeat and then reads the registry, and the next tick waits for both. Against
S3 the client retries a failed or timed-out request before it reports an error.
A store that answers an error promptly uses those retries up in seconds, so the
ticks keep their pace and the alert fires. A store that hangs, or answers
slowly, can hold one call for up to about 200 s. A process can then finish
fewer than three failed ticks in five minutes, and neither this alert nor
`RavelMaintainRegistryReadsFailing` fires for as long as the store behaves that
way. `RavelMaintainHeartbeatStale` covers that case: it reads the age of the
last successful write, which grows while a call is in flight; see
[heartbeat is stale](#heartbeat-is-stale). It does not cover a process whose
`/metrics` is not scraped at all, because it then has no sample to compare.
`RavelMaintainWorkersDisagree` does not cover it when the whole store hangs:
every process then keeps its last live set, and the counts stay equal.
Check `ravel_store_reachable` as well. Its probe reads `sys/tenancy`, so it
does not see a fault limited to `sys/maintain/workers/`.

The alert counts any three failed ticks in five minutes, not three in a row.
Failures that alternate with successful writes raise it although no other
process dropped this one.

### Heartbeat is stale

**Symptom.** `ravel_maintain_heartbeat_write_age_seconds > 180` for `1m`, the
shipped alert `RavelMaintainHeartbeatStale` (critical).

**Cause.** No heartbeat write of this process has succeeded for longer than
the 3 minute liveness window, which is three heartbeat intervals of 60 s; no
flag changes the interval. The gauge is the whole seconds from the heartbeat
tick of the last successful write to the scrape. While no write has succeeded,
it counts from the start of the heartbeat task. A failed write does not reset
it. A maintaining process that can still read the registry drops a process
whose record is older than the window from its live set and takes over its
units, while this process still counts itself as live and as the owner of
those units. When the store hangs for every process, each keeps its last live
set and none takes over.

The gauge is computed at each scrape, not by the heartbeat tick. It therefore
also grows while a write is in flight against a store that hangs or answers
slowly, and while the registry read of the same tick is in flight, because the
next write waits for it. A call that hangs returns an error after up to about
200 s, and the tick is counted as failed only then. A hanging store therefore
gives fewer than three failed ticks in five minutes, and
[heartbeat writes fail](#heartbeat-writes-fail) stays silent.

A write that succeeds counts from the tick that started it, not from the
moment it returned. That is the time in the record, which the other processes
compare with their own clock.

**Confirm.**

- Read `increase(ravel_maintain_heartbeat_write_failures_total[5m])` for the
  process the alert names. At 3 or more, the store answers with errors: follow
  [heartbeat writes fail](#heartbeat-writes-fail). Below 3, a call hangs or is
  slow, or the heartbeat task does not run. The call can be the write or the
  registry read of the same tick.
- Request `GET /api/v1/admin/cluster` on the `--admin-listener` address of a
  different maintaining process, or run
  `ravel-cli cluster status --maintain-key-file <path>`. When the fault affects
  this process only, it shows as `stale`, or is absent once its key was
  deleted. Do not ask the process itself: it lists itself as live.
- A `live` row does not clear the alert when the whole store hangs. The other
  process then answers from its last good read and still lists this one as
  `live`. Look at the `maintain_workers` section of its answer: an `age_ns`
  above the 60 s heartbeat interval that keeps growing, or the status
  `degraded`, shows that the view is old. The command reads the same store, so
  it can hang or report `store_error`.
- Check `ravel_store_reachable`. Its probe reads `sys/tenancy`, so it does not
  see a fault limited to `sys/maintain/workers/`.

**Action.** Check the reachability and the latency of the store, then the
write grant of the maintain role on `sys/maintain/workers/`. The next write
that succeeds promptly brings the gauge back below the heartbeat interval and
puts the process back in the live sets, without a restart.

The alert needs a scraped gauge. A process whose `/metrics` is not scraped at
all raises nothing here; watch the scrape itself, for example with the `up`
series Prometheus keeps for each target.

### Registry reads fail

**Symptom.**
`increase(ravel_maintain_registry_read_failures_total[5m]) >= 3`, the shipped
alert `RavelMaintainRegistryReadsFailing` (warning).

**Cause.** The process cannot list `sys/maintain/workers/`, or cannot read a
record under it. It tries once on each heartbeat tick, every 60 s, and no flag
changes that interval. It keeps its last known live set, so its
`ravel_maintain_workers_live` does not move. It does not take over the units
of a worker that stopped since then, and it does not give up units to a worker
that joined.

**Confirm.**

- Look for `maintenance: worker live-set read failed` in the log of the
  process the alert names. `error` has the answer of the store.
- Request `GET /api/v1/admin/cluster` on the `--admin-listener` address of
  that process. `maintain_workers` has a `status` of `degraded`, or
  `unavailable` when no read has succeeded, with reason `store_error`, and
  `error` has the text.
- Run `ravel-cli cluster status --maintain-key-file <path>` to see which
  records the bucket holds now.

**Action.** Check the list and read grants of the maintain role on
`sys/maintain/workers/`, then the reachability of the store. The next
successful read replaces the live set, without a restart.

### Live worker counts differ

**Symptom.**
`max(ravel_maintain_workers_live) != min(ravel_maintain_workers_live)` for
`10m`, the shipped alert `RavelMaintainWorkersDisagree` (warning).

**Cause.** The maintaining processes do not have the same live set, so a unit
can have two owners or none. The usual reasons are:

- The heartbeat writes of one process fail. It counts itself, and the others do
  not count it.
- The registry reads of one process fail, and a worker joined or left since its
  last successful read.
- One process rejects the records of the others, for example because it was
  started with a different `--maintain-key-file`.
- The maintenance loop of one process has not started, so its gauge is `0`.
- One Prometheus scrapes more than one Ravel cluster. The expression removes
  every label, `mode` and `instance` included, and compares all the processes
  it finds. Add `by (<cluster label>)` to both sides.

A worker that wrote its drained record as it stopped leaves a live set at the next
successful read. One that crashed, or that stopped without that write, leaves it
at the first successful read after its 3 minute liveness window. Reads are 60 s
apart. A restart alone therefore does not hold the condition for ten minutes.

Equal counts do not prove equal live sets. Two processes that do not admit each
other both read `1`, and the alert stays silent.

**Confirm.** Read `ravel_maintain_workers_live` for each instance to find the
process that differs. Then compare `maintain_workers` in the
`GET /api/v1/admin/cluster` answers of two processes, on their
`--admin-listener` addresses, or run
`ravel-cli cluster status --maintain-key-file <path>`: `stale` rows and
rejected records name the worker and the reason.

**Action.** Follow the entry for the reason you found:
[heartbeat writes fail](#heartbeat-writes-fail),
[registry reads fail](#registry-reads-fail), or
[no live maintain worker](#no-live-maintain-worker) for a rejected record or a
loop that has not started.

### Tenants without an owner

**Symptom.**
`ravel_maintain_tenants_maintained < ravel_maintain_tenants_discovered` for
`10m`

**Cause.** A tenant prefix holds data with no maintaining owner.

**Confirm.** The two gauges on `/metrics`. Ten minutes is two cycles at the
default interval, so a restart or a tenant mid-onboarding does not page.

**Action.** The gap means that `--maintain-tenant`, `--tenant-token` or
`--tenant-token-file` names tenants, and that a tenant none of them names has
no config record. These flags restrict the maintained set and never enable
maintenance: with no tenant named by any of them, every tenant that storage
holds data for is maintained. Name the tenant with one more
`--maintain-tenant`, or give it a config record, to put it back under
maintenance, erasure included.

### Tenant discovery fails

**Symptom.**
`increase(ravel_maintain_tenant_discovery_failures_total[5m]) > 0`

**Cause.** A tenant listing failed. That skips the whole cycle for every
tenant, not only one.

**Confirm.** The counter on `/metrics`.

**Action.** Treat this as a full maintenance outage and act on the first
occurrence. The supervisor never treats a failed enumeration as "no tenants",
so nothing is maintained while the failure persists. Check the list grant of
the maintain credential, including the bare tenant-prefix entry.

### Stalled unit

**Symptom.** `ravel_maintain_units_stalled > 0` for `30m`

**Cause.** The last several ticks of one unit all failed with no success in
between. A single success resets the streak, so this is the same unit failing
and not a rotation of transient faults.

**Confirm.** The gauge on `/metrics`. To reproduce the failing pass, run
`ravel-cli maintain compact-tenant --tenant <t> --signal <s> --dry-run`. It
prints the outcome and error line of each bucket.

**Action.** A stall that survives multiple intervals needs an operator. A
blip during a store hiccup clears within a cycle or two. Thirty minutes covers
several cycles at the default interval.

### Conservation abort

**Symptom.** `increase(ravel_maintain_conservation_aborts_total[15m]) > 0`

**Cause.** A compaction publish was refused because input and output record
counts disagreed. Nothing was written.

**Confirm.** The counter, labeled by signal, on `/metrics`.
`ravel-cli maintain compact-bucket --tenant <t> --signal <s> --shard <n> --hour <n> --dry-run`
recomputes the same plan and writes nothing.

**Action.** A bucket that retries every tick and never compacts needs an
operator, not another retry.

### Compaction refused for merge geometry

**Symptom.** `ravel_maintain_compaction_refused_total{reason="geometry"} > 0`:
the counter is nonzero since the process started. Alert on that, not on
`increase(...[1h])`, because the refusal is memoized until the process
restarts, so the counter moves once per bucket and an hourly increase stops
showing it after the first hour. A warn line `compaction refused a bucket: its cursor merge would decode
more than max_amplification rows per input record and more than
floor_decoded_rows rows in all` naming the signal, shard and ingest hour.

**Cause.** The bucket's merge plan chose cursor mode, and the rows that mode
would decode exceed 16 times the bucket's input records. The prediction comes
from catalog metadata alone: for every stream, the record counts of every block
that may carry it, summed over every input. A bucket with many inputs whose
blocks each carry many streams decodes each block once per stream, so the merge
would read the same blocks many times over. The refusal happens after the
catalog reads and before the first block is fetched. Nothing is fetched or
published, the claim is released, and the L0 inputs stay live, so queries
still read the bucket. A cursor bucket under the ratio, with few streams per
block, compacts as before. A bucket predicting at most 10 million decoded
rows is never refused, whatever its ratio.

**Confirm.** The counter on `/metrics` and the warn line, which carries the
inputs, streams, blocks, records and predicted decoded rows, with the ratio
(`max_amplification`) and the floor (`floor_decoded_rows`) they were refused
against.
`ravel-cli maintain compact-bucket --tenant <t> --signal <s> --shard <n> --hour <n> --dry-run`
prints `outcome: GeometryUnsupported` with the same figures, and
`maintain compact-tenant` lists the bucket as `outcome=GeometryUnsupported`.

**Action.** No data is at risk. The server records the refusal in its
in-memory maintain memo and does not plan the bucket again until the process
restarts; retention still runs on it. Each restart refuses it once more and
moves the counter by one. To compact these buckets, give the process that
runs the maintenance loop a local scratch directory with
`--maintain-scratch-dir` and restart it; a release in which such a process
has a scratch directory by default needs no flag unless the default cannot be used, which the startup warning
`maintenance: the default scratch directory cannot be used` reports with its
reason, or `--no-maintain-scratch-dir` is set. It then builds them through the scatter route or in two
levels instead of refusing them; see
[Compaction scratch](configuration.md#compaction-scratch) for sizing. A
two-level merge that cannot run is refused instead, and counted under
`reason="two_level"` (its groups or runs do not fit the memory ceiling),
`reason="scratch_headroom"` or `reason="scratch_locked"`, or under
`reason="scratch_root_changed"` when the default scratch directory was
removed or replaced while the process ran; the process then creates a fresh
one before its next pass, which tries the bucket again (see
[The default scratch directory](maintenance.md#the-default-scratch-directory)).

### Legal hold refresh fails

**Symptom.**
`increase(ravel_maintain_legal_hold_refresh_failures_total[15m]) > 0`

**Cause.** The maintenance loop could not read the hold records. A failed
per-tick refresh skips the whole tick of that tenant; a failed re-read before a
delete batch skips that batch, which deletes nothing, and the pass goes on.

**Confirm.** The counter on `/metrics`. `ravel-cli hold list --tenant <id>`
reads the same records from the CLI.

**Action.** Fix the read path before anything else. The skip is the
fail-closed behavior, and a sustained failure means that a tenant receives no
maintenance at all.

### Data deleted despite hold

**Symptom.** A legal hold was set but data under its scope was still deleted.

**Cause.** A legal hold whose set record was durable before a delete batch
re-read the hold set is honored by that batch; every delete batch re-reads the
hold set immediately before its first delete, and a batch that cannot read it
deletes nothing. So a delete under the scope came from a batch that re-read
before the hold's record was durable and was still deleting when it landed,
or the scope does not cover the key: one shard spans three prefixes, and a
hold on one of them leaves the others deletable.

**Confirm.** `ravel-cli hold list --tenant <id>` shows whether the scope is
recorded and which prefixes it covers. Compare the hold's set time with the
time of the delete.

**Action.** Hold a shard with the `--signal` and `--shard` form, which writes
all three prefixes. A batch that started before the hold finishes its own
deletes; every later batch honors the hold.

### Catalog fold stalled

**Symptom.** The `RavelCatalogFoldStalled` alert fires. For the signal that
the alert names, no live folding process advanced
`ravel_catalog_fold_last_success_timestamp_seconds` within the unsealed ingest
span that the configuration allows.

**Cause.** No process completed a catalog fold of that signal for longer than
the unsealed ingest span that the configuration implies. Each signal is
folded by its own task:

- One signal alarms while the others stay fresh: that one task is dead.
- All signals alarm together: the process is gone, its store credentials no
  longer work, or tenant discovery fails every cycle.

**Confirm.** The gauge on `/metrics`, read per `signal`. Read
`ravel_catalog_fold_failures_total` for the same signal to tell a fold that
runs and fails from one that does not run at all. The fold task logs the
underlying error per tenant at `warn`.

**Action.** Act within a bounded time. The unsealed span grows for as long as
the alert holds. A cold recent-window query over a wide enough span is refused
because it exceeds its object-store request budget.

[The observability guide](../observability.md#the-fold-stalled-alert) carries
the rule with its expression, threshold and state-by-state behaviour, the
arithmetic behind the 4800, and the two limits on what the gauge can see.

### Catalog fold refused by the memory budget

**Symptom.** `RavelCatalogFoldFailing` fires, and the fold logs this line at
`warn` for one tenant on every tick:

```text
catalog fold failed; the index degrades to listing until a later fold succeeds
  tenant=<hex> signal=<signal> error=catalog decode refused: memory exhausted:
  requested <N> bytes, <R> of <L> byte limit already reserved
```

`RavelCatalogFoldStalled` can stay quiet while this happens. Its expression
takes the freshest fold per signal, so the other tenants keep it under the
threshold.

**Cause.** A fold re-reads the tenant's previous snapshot parts and its
previous postings object. Before it decodes each one, it reserves the
object's declared decoded size against the process memory budget. It holds
those reservations until the fold attempt ends. When the budget refuses one,
that tenant's fold tick fails, the HEAD stays where it was, and the next tick
tries again. The fold does not rebuild from the commit layout instead,
because a rebuild reads more than the decode that was refused. Each part is
at most 256 MiB, but the parts of one tenant are charged together.

Two cases give the same line:

- The budget was busy. Queries or other folds held most of it at that
  moment. A later tick gets through, and the failures stop on their own.
- The tenant's previous parts do not fit the budget at all. `<N>` plus the
  share of `<R>` that the same fold already holds is more than `<L>`, every
  tick, even when the process is idle. The tenant's fold never succeeds until
  the budget grows.

**Confirm.** Read `ravel_catalog_fold_failures_total` for the signal, and the
log line above for the tenant. If the same tenant fails on consecutive ticks
while query load is low, it is the second case.

**Action.** For the second case, raise `--memory-budget-bytes` on the
processes that fold that tenant, or give them more memory. The budget is
derived from host or cgroup memory when the flag is not set (see
[Process memory budget](configuration.md#process-memory-budget)). Until a
fold succeeds, queries for the tenant still read its data through listing,
and the unsealed span grows as it does for a stalled fold.

### Scrub cursor stuck

**Symptom.** `ravel_scrub_cursor_position` stuck near 0 for longer than the
scrub period.

**Cause.** The scrubber does not keep pace with `--scrub-period`, so the
effective staleness bound is not that period.

**Confirm.** The gauge, per signal, on the `/metrics` of the maintain process.

**Action.** Lengthen `--scrub-period`, or give the maintain process more read
bandwidth. Sustained scrub bandwidth is the corpus size divided by the period.

### Scrub cannot read

**Symptom.** `increase(ravel_scrub_unreadable_total[1h]) > 0`

**Cause.** The scrubber could not read an object or record, so it went
unverified this rotation. This is not corruption: the bytes were never read.
The `reason` label gives the cause:

| `reason` | Meaning |
|---|---|
| `reason="access_denied"` | A key policy, a bucket policy, or a credential fault on the maintain process. |
| `reason="permanent"` | Any other store error that a retry cannot clear, or a record whose bytes do not decode. |
| `reason="retry_exhausted"` | A read that kept failing with a retryable error (throttled, timeout, transient) through six held ticks and once more. The scrub then moved past it. |

**Confirm.** The counter, labeled by signal, `level` and `reason`, on the
`/metrics` of the maintain process. The ERROR log line beside each count names
the key. `ravel_scrub_marker_held_ticks` climbing toward 6 precedes a
`retry_exhausted` count.

**Action.**

| `reason` | Action |
|---|---|
| `access_denied` | Fix the read grant of the maintain role or the encryption-key policy of the object. The count recurs every rotation until then. |
| `permanent` | Read the named object with the same credentials to see the store's error. A record that does not decode needs the same investigation as a checksum mismatch. |
| `retry_exhausted` | Check the health of the store for that prefix. An error that the backend reports as transient and that never clears (an archived object, for example) lands here every rotation. |

### L0 records pending

**Symptom.**
`ravel_maintain_l0_records_pending{signal="metrics|logs|spans"}` climbs and
stays nonzero.

**Cause.** Buckets seal faster than they cross `min_compaction_inputs`
(default 2<!-- pin: const:compact.min_inputs -->), so more L0 segments pile up uncompacted than the compactor
clears. A small, transient count is normal: a bucket with fewer than
`min_compaction_inputs` records waits for its next writer flush before it can
compact.

**Confirm.** The gauge, labelled by signal, on `/metrics`.

- The gauge is a per-process total, summed over every tenant and shard that
  the process maintains.
- It is republished once per maintenance cycle (default 300 s<!-- pin: server:--maintain-interval-secs -->), after the
  cycle covers all of them. A mid-cycle scrape reads the complete total of
  the previous cycle, not a partial sum.
- Buckets that the interior memo skipped (`interior_reverify_ns`, default
  6 h<!-- pin: server:--maintain-interior-reverify -->) still contribute their last-known count. So the figure is the whole
  pending population on every cycle, not only what that cycle re-read.
- With several maintain replicas, sum the gauge across them. Each replica
  owns a disjoint share of the units.
- For one bucket,
  `ravel-cli maintain status --tenant <t> --signal <s> --shard <n> --hour <n>`
  prints the L0 record count as `l0_commit_records`. It does not print the
  `min_compaction_inputs` threshold. Read the threshold from the configuration
  of the maintain process and compare by hand.

**Action.** A steady count that tracks normal per-bucket flush cadence needs
no action. It clears when the next flush of each bucket crosses the
threshold.

A count that grows without bound, or that does not fall after
`ravel_maintain_units_stalled` clears, means that compaction does not keep
pace with ingest. Follow [stalled unit](#stalled-unit).

### Late commit records

**Symptom.** `increase(ravel_maintain_late_commit_records_total[1h]) > 0`.

**Cause.** The store stamped a commit record at or after its bucket's
late-commit cutoff, `end(H) + max_flush_lifetime + clock_skew_allowance`. The
cause is one of these:

- a writer's commit PUT that reached the store after its flush gave up on
  it;
- a writer whose clock runs behind the store's;
- a process paused while its PUT was in flight;
- a bucket whose records were rebuilt or re-stamped after it sealed.

Maintenance leaves each such record out of its plans and keeps it,
so nothing is lost and queries still return its rows. One warn
line per bucket names the count, and a debug line names each
record's key. A compaction plan for a bucket whose every record is
late but fewer than the compaction minimum logs only the debug
lines; the migration and erasure passes still warn for it.

**Confirm.** For one bucket, `ravel-cli maintain status --tenant <t> --signal
<s> --shard <n> --hour <n>` prints `late_commit_records`. Every pass that
plans the bucket counts its late records again, so a steady rise from a few
buckets is one population being counted repeatedly, not new arrivals.

**Action.** Check the writers' flush durations and their clock skew against
the store (`ravel_ingest_abandoned_hour_bound_total`,
`ravel_ingest_clock_lag_refused_total`). For a bucket rebuilt by `commit reconstruct` or a
re-stamping restore, run maintenance for that shard once with
`--late-commit-fence off` after its writers are gone. See
[maintenance](maintenance.md#commit-records-that-land-after-the-seal).

### No objects deleted

**Symptom.** `increase(ravel_maintain_objects_deleted_total[1h]) == 0` while
storage keeps growing.

**Cause.** Either nothing is eligible for deletion yet, or the sweep does not
reach this shard. The counter is labelled by `kind`, and each kind has a
by-design delay before it can move:

| `kind` | Waits for |
|---|---|
| `superseded_records_deleted`, `superseded_data_deleted` | The record of a compaction to clear the protection horizon (about 25 h on the defaults). |
| `quarantine_reaped` | `quarantine_horizon_ns` (7 days on the defaults), much the longest of the three. |
| `unreferenced_parts_deleted` | `grace + max_compaction_lifetime`. It also needs an `l1/` part to exist, which only a compaction writes. |

A zero on any single kind is expected for its own window and is not evidence
of a stuck sweep.

**Confirm.** The counter on `/metrics`, per `kind`. Compare against
`ravel_maintain_units_stalled` and the maintain pass log to tell "nothing
eligible yet" from "sweep is not running."

**Action.** A flat counter alone is not an alarm. Investigate only when
another symptom in this section is present:

- a stalled unit
- no process that runs the maintenance loop at all
- storage growth that persists well past the protection horizon while
  compaction is otherwise healthy

### Retention lag

**Symptom.**
`min_over_time(ravel_maintain_retention_lag_seconds{signal=~"metrics|logs|spans"}[6h]) > 90300`
(with a `for: 6h` in the alert). 90300 s is one `protection_horizon` on the
defaults (25 h 5 min<!-- pin: const:gc.default_protection_horizon -->). Substitute your own.

**Cause.** The physical sweep of retention falls behind. The oldest
expired-but-still-present bucket for the signal sat past its retention
deadline longer than one protection horizon, so expired data is not deleted
on schedule.

A steady value near one horizon is the healthy floor: a tombstone waits out
the horizon before its physical sweep runs. The alarm is a value that stays
well above the floor or climbs. Use `min_over_time` and a long `for:`. Then a
single high scrape does not page, and neither does a brief rise while one
bucket expires before its sweep runs.

**Confirm.** The gauge, labelled by signal, on `/metrics`.

- The gauge is a per-process, per-cycle maximum over the units that the
  process owns, so it names the single worst bucket. With several maintain
  replicas, take the maximum across them, not the sum.
- The maintain pass log names why the physical sweep of a bucket was blocked:
  a HEAD-reachability block from a lagging or unreadable fold snapshot, an
  out-of-window format version, a legal hold, or a refused count-index
  listing.
- Cross-read `ravel_maintain_units_stalled` and the age of
  `ravel_catalog_fold_last_success_timestamp_seconds`.
- `ravel-cli maintain status --tenant <t> --signal <s> --shard <n> --hour <n>`
  shows the tombstone and residue of a bucket.

**Action.**

| Block | Action |
|---|---|
| HEAD-reachability block | It clears when the fold's retention-frontier reconcile drops the bucket from the live snapshot. If the fold is stalled, fix that first: see [catalog fold stalled](#catalog-fold-stalled). |
| Out-of-window format version | Use a reader build that covers it. |
| Legal hold, or a version hold that you set | The hold keeps its bucket past the deadline by design, so this alert fires for as long as the hold stands. Accept the alert for that tenant, or exclude the held tenant from the alert. Do not release a hold to silence a page. |
| Refused count-index listing (`ravel_maintain_count_index_list_refused_total{site="retention"}` rises) | The bucket's data is deleted; its tombstone, and any count index, stay until the maintain role may list `cidx/`. Add the grant: see [a refused count-index listing](maintenance.md#a-refused-count-index-listing). |
| None of these, and the lag still climbs | The sweep does not reach the shard. Check that a maintain process runs, and check for a stalled unit. |

### No bytes reclaimed

**Symptom.** `increase(ravel_maintain_bytes_reclaimed_total[6h]) == 0` while
`ravel_maintain_retention_lag_seconds` climbs.

**Cause.** The sweep frees no bytes on the three size-known deletion paths,
while expired data accumulates. The three paths are quarantine reap,
unreferenced parts, and superseded inputs charged at their recorded
`object_size`.

A zero alone is not an alarm. This counter excludes retention deletions,
which delete by key without a known size. Storage can shrink from those while
the counter stays flat. Read it only against a climbing retention lag.

**Confirm.** The counter, labelled by signal, on `/metrics`. It is per
process, so sum across maintain replicas. Compare with
`ravel_maintain_objects_deleted_total{kind=...}`, which counts objects on the
same sweep paths. Neither counter sees retention deletions, and no metric
counts them. The retention lag is the series that shows the progress of
retention.

**Action.** Investigate [retention lag](#retention-lag). This counter
corroborates that entry and is not a primary alarm.

### Erasure request past its deadline

**Symptom.** `ravel_maintain_erasure_requests_past_deadline > 0`

**Cause.** A selective erasure request is still pending more than 72 h
(`erasure_rewrite_deadline`) after its acknowledgement. The deadline is a
fixed constant, not a flag. The maintenance pass withholds the request's
`.done` while any of these holds:

- A legal hold covers a bucket of the tenant and signal. The rewrite skips the
  bucket and no `.done` is written for any request of that tenant and signal
  that tick.
- The catalog resolver still serves the subject from a bucket in scope: a
  live L0 input or part that no rewrite superseded, or a commit record the
  store stamped after its bucket's late-commit cutoff, which stays raw while it
  is stored.
- A bucket in scope is unsealed, or holds an object the rewrite cannot write
  (`ravel_maintain_erasure_unwritable_objects_total`), or its rewrite fails
  with an error.
- The `.done` write itself fails.
- A shard's bucket listing or a bucket's completion check fails, or a rewrite
  publishes nothing, for example because another process holds the bucket's
  claim. No `.done` is written for any request of that tenant and signal that
  tick.
- The catalog HEAD the completion check read still names an object the
  request's rewrites superseded. The pass queues the hour for the scheduled
  fold of the pair, which re-lists it; in a process with no scheduled fold
  (`--disable-fold`) it logs the hours in a `WARN` line containing `no refold
  route` and `erasure completion blocked by catalog HEAD entries`, and the
  request waits for an operator fold. Check
  `ravel_maintain_erasure_requests_blocked_by_head`,
  `ravel_maintain_erasure_requests_without_refold_route_total` and that
  `WARN` line.
- The HEAD check blocks the request without naming an hour to refold: HEAD,
  or a snapshot part HEAD names, is present but cannot be read or is
  missing, or a rewrite chain of the bucket could not be walked to its end
  (the `WARN` line containing `a supersession chain walk was refused`).
  Neither clears on its own. The request counts on
  `ravel_maintain_erasure_requests_blocked_by_head`, and with
  `--disable-fold` on the no-route counter, but nothing is queued for the
  fold and no `no refold route` line names its hours. The per-request `INFO` line
  `erasure completion withheld; the catalog HEAD still names an object`
  carries `refold_hours={}` for it on a pass that deferred nothing.
- No HEAD read since this process first listed the request's rewrite records
  is at another version yet (the first-sight condition), so the
  request waits for a fold of the pair to publish a new HEAD. Check
  `ravel_maintain_erasure_requests_waiting_for_newer_head` and the `INFO`
  line `erasure completion held for a newer catalog HEAD`, which names the
  request ids.

Query-time exclusion keeps hiding the subject while the request is pending.
What the deadline guards is physical erasure from storage.

**Confirm.**

- `ravel_maintain_erasure_oldest_pending_request_age_seconds`, labelled by
  signal, gives the age of the oldest pending request. Both gauges are per
  process and cover only the (tenant, signal) pairs whose erasure pass the
  process ran: take the maximum of the age and the sum of the count across
  maintain replicas.
- The maintain log carries one `WARN` line per request past the deadline on
  every tick, `erasure request pending past its 72h erasure_rewrite_deadline`,
  with the tenant hash, signal, `request_id` and `age_seconds`. The pass log
  around it names why the `.done` was withheld: a bucket under legal hold, a
  completion withheld because the catalog resolver still serves the subject, a
  failed bucket rewrite, listing or completion check, or a failed `.done`
  write.
- For the two catalog causes, by signal and per process (sum across maintain
  replicas): `ravel_maintain_erasure_requests_blocked_by_head` counts the
  requests the HEAD check held, and
  `ravel_maintain_erasure_requests_waiting_for_newer_head` the requests held
  only for a newer HEAD, both in the most recent completed cycle.
  `ravel_maintain_erasure_requests_without_refold_route_total` rises by one a
  pass for each such request in a process with no scheduled fold. The
  maintain log carries the `WARN` line containing `no refold route` and
  `erasure completion blocked by catalog HEAD entries`, with the blocked
  hours, in a process with no scheduled fold, the `INFO` line
  `erasure completion withheld; the catalog HEAD still names an object` per
  HEAD-blocked request on a pass that deferred nothing, and the `INFO` line
  `erasure completion held for a newer catalog HEAD` on every pass that holds
  a request only for a newer HEAD. A deferred pass counts what it judged, so
  it can miss a request.
- A second `WARN` line containing `no refold route` and
  `a completed erasure request's .dreq is kept` concerns a request that already has its `.done`:
  its `.dreq` and query filter stay at least until a fold re-lists the hours
  it names, and after that until a deleting sweep has walked the chain and
  the pinned-query window has passed. It is not counted on
  `ravel_maintain_erasure_requests_without_refold_route_total` and does not
  hold this alert.
- `ravel-cli erase status --tenant <name> --signal <signal>` lists the request
  as `PENDING` with its `created_unix_ns`.
- Every gauge and the counter above count nothing for a (tenant, signal)
  pair whose erasure pass did not run that cycle, so they can read low while
  one of these lasts:
  - The pair's pending-request listing failed. The `WARN` line `pending
    erasure request listing failed` is the signal, and
    `ravel_store_errors_total{op="list"}` rises with it, though that counter
    counts every failed listing.
  - The legal-hold refresh failed, which skips the tenant's whole tick:
    `ravel_maintain_legal_hold_refresh_failures_total`, see
    [legal hold refresh fails](#legal-hold-refresh-fails).
  - The pair's provisioning check or shard-generation read failed:
    `ravel_maintain_units_scan_failed`.
  - The `--maintain-tenant` or `--tenant-token` restriction leaves the tenant
    out, so it gets no maintenance tick at all: no rewrite, no `.done`, and
    no erasure series counts its requests. `ravel_maintain_tenants_maintained`
    below `ravel_maintain_tenants_discovered` shows it, and the shipped rule
    `RavelMaintainTenantsUnmaintained` fires once that lasts 10 minutes. Naming the tenant with
    `--maintain-tenant`, or giving it a config record, puts it back under the
    pass and the fold.

**Action.**

| Cause | Action |
|---|---|
| Legal hold | A hold wins over erasure, so the alert fires for as long as the hold stands. The alert carries no tenant label, so a silence on it hides every other tenant's late request on that signal too; compare the count against the late requests the `WARN` lines name for the held tenant. Do not release a hold to silence a page. |
| Catalog resolver still serves the subject | Check for a late commit record in the bucket: see [late commit records](#late-commit-records). Otherwise inspect the bucket with `ravel-cli maintain status`. |
| Unsealed bucket, unwritable object, or failed rewrite | The bucket open at the acknowledgement seals within 4 h 5 min on the defaults, well inside the deadline, so a request past it is held by something else. For an unwritable object see [maintenance](maintenance.md#a-log-object-an-erasure-rewrite-cannot-rewrite). For a failed rewrite, fix the error the log names. |
| Failed `.done` write | Check the maintain role's write grant on the tenant's `del/` prefix. The pass retries every tick. |
| HEAD blocks with no hour to refold (`refold_hours={}`) | Read the `cause` of the `WARN` line that names a rollup hold, if there is one: `stale_rollup_day` ends at the next fold of the pair that publishes a HEAD, and so does `rollup_manifest_unreadable` when the manifest is missing, damaged or does not decode; one from a newer build needs a build that reads it. No fold ends any other wait of this row, and it does not clear on its own. For a HEAD or snapshot part that cannot be read or is missing, [rebuild the snapshot](#rebuild-the-snapshot). For a refused chain walk, the `WARN` line names the record and the reason; the bucket stays blocked until that chain can be walked. |
| HEAD names a superseded input (`refold_hours` not empty), or held for a newer HEAD | A fold of the pair ends both. Where a process runs the scheduled fold for the pair, check that its fold is advancing: see [catalog fold](#catalog-fold-stalled). Where none does (`--disable-fold`), run the fold yourself: `ravel-cli catalog fold` with `--refold-from-hour` and `--refold-to-hour` covering the hours of the `WARN` line containing `erasure completion blocked by catalog HEAD entries`; for a request held only for a newer HEAD, any `ravel-cli catalog fold` of the pair that publishes a new HEAD (a fold with nothing to publish leaves HEAD as it is, and the request keeps waiting). |
| Tenant left out by the restriction | Name the tenant with `--maintain-tenant`, or give it a config record. An operator fold does not end the wait, because no pass judges the request. |

## Data integrity and correctness alarms

Page on any nonzero increase for the first four entries. None is a rate to
threshold.

The last entry is read differently. A drain that loses acknowledged rows is a
data-loss event on a process that is exiting, so its counters can go
unscraped. Its ERROR log line is the reliable signal.

### Checksum mismatch

**Symptom.** `increase(ravel_scrub_checksum_mismatch_total[1h]) > 0`

**Cause.** At-rest corruption. A whole object's hash does not match the
recorded content hash, from bit rot or a partial write, or a section checksum
fails.

**Confirm.** The counter on `/metrics`, labeled by signal and by `level`. The
`level` label names where the corrupt object came from:

| `level` | Object |
|---|---|
| `l0` | An original ingested segment |
| `l1` | A compaction output part |
| `rewrite` | A selective-erasure rewrite output part |

To confirm the extent, run `ravel-cli maintain verify-custody --tenant <t>`.
It re-hashes every live data object and exits nonzero on any anomaly.

**Action.** No redundant copy is kept to repair from, and the scrubber only
detects.

1. For a `level="l0"` mismatch, first check whether the hour is already
   compacted. An L0 segment that a live compaction has folded stays in the
   rotation. Its mismatch can name a redundant copy that the catalog already
   excludes from queries, not data that a query can still reach.
2. For any other mismatch, identify the affected objects with
   `verify-custody`.
3. Restore from your bucket-level controls. See
   [disaster recovery](../disaster-recovery.md).

### Postings disagreement

**Symptom.** `increase(ravel_scrub_postings_disagreement_total[1h]) > 0`

**Cause.** A covering name-index object omitted a name that the data object
carries. A query that filters on that name skips matching data and reports no
error.

**Confirm.** The counter, labeled by signal, on `/metrics`.

**Action.** Capture the affected tenant and signal, and escalate. This is a
correctness defect, not a capacity problem. Do not trust a query result for
that name that was computed while the counter is nonzero.

### Seal divergence

**Symptom.** `increase(ravel_scrub_seal_divergence_total[1h]) > 0`

**Cause.** The folded snapshot under-counts the sealed commit history.

| `reason` | Meaning |
|---|---|
| `reason="missing"` | A sealed record is absent from the snapshot. |
| `reason="mismatched"` | The content hash of a snapshot entry disagrees with the record. |

**Confirm.** The counter, labeled by signal and reason, on `/metrics`.
`ravel-cli catalog verify --tenant <t> --signal <s>` is the same check on
demand.

**Action.** Follow
[queries are missing recently written data](#queries-are-missing-recently-written-data).
Any increase is real. A snapshot entry with no surviving commit record is the
expected shape after retention deletes a folded record, and it is never
counted here.

### Isolation breach

**Symptom.** `increase(ravel_catalog_isolation_breach_total[5m]) > 0`

**Cause.** A cross-tenant key-layout or hashing fault. Either a tenant-hash
mismatch occurred on a catalog HEAD, snapshot part or index object, or a
resolve listing returned a key that does not begin with the prefix of the
requesting tenant.

**Confirm.** The counter, labeled by mode, on `/metrics`. Every increment
corresponds to a query, a fold tick or a scrub tick that already failed with
an explicit isolation-fault error, or to an on-demand fold whose outcome
classification refused a foreign part (logged at `warn`). A failed query
reached the client; a failed fold tick left that tenant's HEAD where it was; a
failed scrub tick logged the part at `error` and skipped that check for the
tick, so a foreign part counts again on every scrub tick until it is fixed. The command-line readers,
`ravel-cli catalog verify`, `ravel-cli catalog fold --rebuild-key-index` and
the coverage check of `ravel-cli load`, fail with the same error and a
non-zero exit; they count in their own process, which serves no `/metrics`.

**Action.** Escalate immediately. Every increment is a real isolation fault.
The two anomaly counters rendered beside it are different: they tally an
overlap that the query resolves past.

Coverage is not complete, so a zero reading is not proof of isolation:

- A mismatch on a commit or compaction record fails its query and does not
  increment this counter.
- These snapshot part readers check its tenant hash: the query path, the
  fold, the key-index rebuild, the scrub's covering-postings load and
  seal-divergence check, `ravel-cli catalog verify` and the coverage check of
  `ravel-cli load`. Each checks before it charges the decode to the memory
  budget, so a budget refusal does not hide a foreign part. The on-demand
  fold's read of a part's entry ids also checks and counts here; it then
  declines to compare entry sets and the route answers `published`, so that
  increment matches no failed request. A budget refusal of the comparison's
  entry id sets also makes the route answer `published`, with no breach
  counted. The GC reachability sweep checks the
  HEAD's tenant and signal and each part's tenant, but holds no `Catalog`,
  so it does not increment this counter: it refuses the HEAD or part, blocks
  the candidate's delete fail-closed as unreadable (counted on the retention
  pass report's `blocked_by_unreadable_head`), and logs one `error`-level
  line, `maintain sweep: snapshot HEAD names another tenant; blocking deletes
  fail-closed` or `maintain sweep: snapshot part names another tenant;
  blocking deletes fail-closed` with the object's `key`, `expected_tenant`
  and `actual_tenant`, or `maintain sweep: snapshot HEAD names another
  signal; blocking deletes fail-closed` with `key`, `expected_signal` and
  `actual_signal`. Escalate on any of these lines as on an increment.
  Two more readers check a part's tenant hash and count nothing, because no
  `Catalog` exists where they run. The startup format-window audit reports
  the (tenant, signal) pair as a check that could not run, with a reason
  naming both tenant hashes and `isolation fault`; under
  `--format-window-check refuse` startup fails on it, and under `warn` it is
  logged. `ravel-cli catalog inspect` fails with `refusing to decode a
  foreign part` and a non-zero exit. The scrub's covering-postings load does
  not count a tenant-hash mismatch on the postings object itself: it logs it
  at `error` and skips the postings check for the tick.

### Shutdown lost acknowledged rows

**Symptom.** A graceful shutdown (rolling deploy, pod eviction) lost
buffered-mode rows that were already acknowledged to the client.

**Cause.** The clock of the node stepped back past the monotonic flush-open
floor on every retry pass of the drain. Buffered mode is the default for an
OTLP or OTAP request without an `x-ravel-ingest-mode` header, so any such
client is exposed, unless the server runs with `--default-ingest-mode strict`
or `--required-ingest-mode strict`. Each pass refused to open a flush and
re-inserted the tenant's buffer. Those rows were acked at enqueue in buffered
mode and are gone when the process exits (see
[Consistency model](../../consistency-model.md)).

A drain whose STORE calls stall is a different case. The buffer moves into a
spawned task before any store call, so the tenant is already out of the map
when the PUT hangs. When `--shutdown-timeout` ends that drain, the process
counts the rows not yet written under
`ravel_ingest_acknowledged_rows_lost_total{cause="shutdown_overrun"}`, raises
`ravel_shutdown_drain_overrun_total`, and leaves
`ravel_ingest_flush_all_residue_tenants_total` alone.

A drain can also end in time and lose rows. A connection that stays open past
the listeners' share of `--shutdown-timeout` (four fifths) makes the drain go on
without them, and such a listener can still acknowledge a buffered write after
the last flush. The process counts those rows under
`ravel_ingest_acknowledged_rows_lost_total{cause="listener_join_abandoned"}`
at the end of the drain. It raises neither of the other two counters.

**Confirm.** `ravel_ingest_flush_all_residue_tenants_total` on `/metrics`, by
signal.

- The counter is process-global and does not survive the process exit. A
  nonzero value on the `/metrics` of the dying process is the loss.
- A scrape against the NEXT process starts back at zero and tells you nothing
  about the prior one.
- A live scrape is unlikely to catch the event. See
  [Reachability during shutdown](../observability.md#reachability-during-shutdown).
- So grep the logs of that process for
  `ravel-ingest: flush_all left buffered tenants unflushed after exhausting retry passes`.
  The line names the shard, tenant count, and buffered point count.
- For an overrun, grep the same logs for
  `ravel-ingest: the shutdown timeout ended the drain with rows acknowledged in buffered mode not yet written`.
  There is one such ERROR line for each signal that had rows waiting, with
  `signal`, `cause="shutdown_overrun"` and `rows`. It names no tenant. `rows`
  is an upper bound: a flush in flight can still commit before the process
  exits.
- For a drain that did not join its listeners, grep for
  `ravel-ingest: the drain ended without joining the listeners, with rows acknowledged in buffered mode not yet written`.
  The line has the same fields, with `cause="listener_join_abandoned"`.

**Action.** The rows already lost are not recoverable. Buffered mode returns
no commit token, so this side has nothing to replay from.

1. Find the time of the loss from the log line. The residue line gives the
   shard and the number of tenants. The other two lines give the signal and the
   number of rows, and no tenant.
2. Check whether the client can detect the loss and resend. Buffered mode has
   no idempotency key for metrics. Logs and spans can dedup a resend with
   `x-ravel-idempotency-key`.
3. If a residue loss recurs, investigate the clock of the node. Do not
   investigate the object store or `--shutdown-timeout`. A receding clock is the only
   condition that leaves residue here, and `--shutdown-timeout` only bounds
   how long the process waits before it gives up. If an overrun recurs, do
   the opposite: find why the store is slow, or raise `--shutdown-timeout`
   together with the termination grace period. If a `listener_join_abandoned`
   loss recurs, find the client whose request stays open that long.

## Query cost and results

### Slow recent queries

**Symptom.** Queries over recent history are slow and issue far more
object-store requests than the tenant has objects.

**Cause.** The catalog fold is disabled or behind, so resolve lists commit
records per bucket and does not read a snapshot.

**Confirm.** `ravel-cli catalog inspect --tenant <t> --signal <s>` prints the
watermark. Compare it against the queried window. When no HEAD is present,
the command reports that and does not error. A logs tenant inspected without
`--signal logs` shows this.

**Action.** Fold the affected signal with
`ravel-cli catalog fold --tenant <t> --shards <n> --signal <s>`, and make sure
that `--disable-fold` is not set. The listing path does not scale past
approximately 10,000 commit records in one bucket.

### Slow logs or spans

**Symptom.** The logs or spans queries of a tenant are slow while its metrics
queries are fine.

**Cause.** Only metrics were folded. Each signal has its own snapshot object,
and both `catalog fold` and `catalog verify` default to metrics.

**Confirm.** `ravel-cli catalog inspect --tenant <t> --signal logs` reports no
HEAD.

**Action.** Fold and verify each signal that the tenant writes. Name
`--signal` every time.

### Wide scan fails

**Symptom.** A wide scan fails or truncates on a tenant with a lot of sealed
history.

**Cause.** The per-query segment cap. Only the recent set, approximately the
last two hours, is exempt from it.

**Confirm.** The query error names the cap.

**Action.** Raise `--max-segments` for that workload, or narrow the query
window. See [per-query budgets](configuration.md#per-query-budgets).

### Duplicate samples

**Symptom.** Duplicate samples at the same timestamp for one series.

**Cause.** Delivery is at-least-once. A client retry after a lost
acknowledgement re-ingests the same points, and both copies are stored. A
query takes the last value at a given timestamp.

**Confirm.** Compare the retry log of the client against the ingested points
for that window.

**Action.** This is expected behavior, not a defect. Log and span ingest
accept an optional `x-ravel-idempotency-key` header that collapses a retried
request within its dedup window. Use it on a client that retries. Metrics have
no such header.

### Typed column fallback climbs

**Symptom.** `ravel_typed_attr_columns_stale_fallback_total` climbs steadily.

**Cause.** The tenant config object is unreadable, or a list in it is not
valid, so the typed attribute columns and log body paths in effect are not the
ones written.

**Confirm.** The counter, labeled by mode, on `/metrics`.
`ravel-cli typed-attr-column show <tenant>` reads the durable record directly
and shows whether it is present, empty or absent. `ravel-cli body-path list
--tenant <tenant>` shows the log body paths of the same record.

**Action.** Fix the read failure if the counter keeps climbing. If the record
reads but holds a list that is not valid, write the list again with `ravel-cli
typed-attr-column set`, or remove the body path that is not valid with
`ravel-cli body-path remove`. A brief rise
immediately after a config write is expected, because resolution is
cache-aside on a 60 second horizon.

### Replicas disagree on columns

**Symptom.** Two replicas answer the same query against different typed
attribute columns or log body path columns.

**Cause.** A `typed-attr-column set`, or a `body-path declare` or `remove`, is
propagating. Resolution is per tenant on a 60 second staleness horizon.

**Confirm.** `ravel-cli typed-attr-column show <tenant>` and `ravel-cli body-path
list --tenant <tenant>` show the durable
state. The divergence closes within the horizon.

**Action.** Wait out the horizon. If the divergence does not close, treat it
as [typed column fallback climbs](#typed-column-fallback-climbs).

## Profile server memory

**Symptom.** The resident memory of a server runs well above what its ledgers
account for (`ravel_memory_reserved_bytes` plus `ravel_cache_resident_bytes`).

**Confirm.** First read `ravel_process_allocator_bytes` on `/metrics`. Its
`resident`, `active` and `allocated` samples split the resident memory of the
process three ways:

| Figure | Meaning |
|---|---|
| `stat="resident"` minus `stat="active"` | Pages that the allocator holds but has not returned to the operating system. A large figure here is allocator retention, and no buffer is to blame. |
| `stat="active"` minus `stat="allocated"` | Size-class fragmentation inside live allocations. |
| `stat="allocated"` | The live allocations. If this is close to resident, live buffers hold the memory, and a heap profile names the allocation sites. |

Two more samples describe address space rather than resident memory.
`stat="mapped"` is the bytes in the allocator's active extents, and
`stat="retained"` is virtual memory the allocator keeps reserved for reuse
instead of unmapping it. Neither is a resident figure: `resident` can exceed
`mapped`, because it also counts the allocator's metadata and unused dirty
pages outside the active extents, and `retained` holds no physical pages, so
never subtract either one from a resident figure.

Freed pages that jemalloc has not yet returned count toward `stat="resident"`.
At startup the server enables jemalloc's background thread, which returns
them to the operating system on a timer. Without it, jemalloc returns them
only during later allocator calls, so an idle server keeps them. The startup
log stamps the state and who decided it. The state is read back from the
allocator, except for `source="unavailable"` and `source="start-failed"`,
which always stamp `false`:

```
INFO allocator background purge thread resolved allocator_background_thread=true source="server"
```

- `source="malloc_conf"` means that `_RJEM_MALLOC_CONF` sets
  `background_thread`, and the server left that setting as it was.
- `/metrics` reports the state as
  `ravel_process_allocator_background_thread{allocator="jemalloc"}`: `1` when
  the thread is enabled, `0` when it is not, read from the allocator at
  scrape time. After a failed start (below) it reports `0` without reading
  the allocator; the server starts the thread once, so that holds for the
  life of the process.
- `source="unavailable"` means that this host's jemalloc has no
  background-thread support (macOS), so there is no thread to enable. The
  server logs one info line, stamps `false`, and starts. This is expected on
  such a host and is not a failure.
- `source="start-failed"` means that the server tried to start the thread on
  a host that supports it and the attempt failed, usually because the host
  refused to create the thread. The allocator sets its enabled flag before
  it creates the thread and leaves it set when creation fails, and while the
  flag is set the allocator leaves decay purging to the thread that is not
  running. So the server writes the thread back off (except in the last case
  below), stamps `false`, and starts anyway. Check the process's thread
  limit (`ulimit -u`, a container `pids` limit) and the warning's error.
  What happens until the next restart depends on the warnings:
  - One warning, which says the server turned the thread back off: freed
    pages return to the operating system on allocator activity, as with
    `background_thread:false`.
  - Two warnings, the second saying that decay purging is off until
    restart: turning the thread back off failed too, so freed pages return
    to the operating system only through forced purges, such as the one the
    memory gate runs below `--memory-gate-purge-available-bytes`. Restart the
    server once the thread limit is raised. If the second warning says this
    only "if that start left jemalloc's enabled flag set", the server did
    not recognise the first error, so it cannot tell whether the flag was
    set; treat it the same way.
  - One warning saying that jemalloc failed before it reached the setting:
    the allocator could not initialise itself or its control interface,
    which it reports as a memory allocation failure, so the server's write
    never reached the enabled flag. The server writes nothing back, the
    setting and decay purging are as they were, and the stamp still says
    `source="start-failed"` because the start failed.
- To turn the thread off, start the server with
  `_RJEM_MALLOC_CONF=background_thread:false`. To combine it with the
  profiling options below, separate the options with commas.

**Action.** Take a heap profile:

1. Build the server with jemalloc's profiler compiled in. The profiler is off
   by default and is not in the published image. The binary lands at
   `target/release/ravel-server`:

   ```sh
   cargo build --release --locked -p ravel-server --features "sql,flight-sql,otap,agents,mcp,heap-profiling"
   ```

   That is the feature set of the published image (the Dockerfile builds
   `sql`, `flight-sql`, `otap`, `agents` and `mcp` with `--locked`) plus
   `heap-profiling`. To
   profile a different deployment, add `heap-profiling` to the feature list
   that the deployment was built with. Allocation sites under a surface that
   the profile lacks cannot appear in the dump.

2. Start that binary with profiling on, fresh for each reproduction, from an
   empty dump directory:

   ```sh
   rm -rf /tmp/ravel-heap && mkdir -p /tmp/ravel-heap
   _RJEM_MALLOC_CONF=prof:true,lg_prof_sample:17,prof_gdump:true,prof_prefix:/tmp/ravel-heap/g \
     target/release/ravel-server ...
   ```

   - The vendored jemalloc is built with an `_rjem_` symbol prefix, so it
     reads `_RJEM_MALLOC_CONF`, not `MALLOC_CONF`.
   - `prof_gdump` writes a dump each time the total virtual memory of the
     process exceeds its previous maximum. That tracks the live peak only
     while nothing earlier in the process mapped more. For this reason each
     reproduction starts a fresh server.
   - `lg_prof_sample:17` samples approximately every 128 KiB allocated.
   - jemalloc does not create the dump directory.

3. Reproduce the workload. Then read the last dump, which was written at the
   virtual-memory high-water of the run, with `jeprof` (Debian and Ubuntu
   ship it in `libjemalloc-dev`):

   ```sh
   jeprof --text --inuse_space target/release/ravel-server "$(ls -1v /tmp/ravel-heap/g.*.heap | tail -1)"
   jeprof --collapsed --inuse_space target/release/ravel-server "$(ls -1v /tmp/ravel-heap/g.*.heap | tail -1)"
   ```

   A dump is named `g.<pid>.<seq>.u<n>.heap`. The version sort picks the last
   dump only while the directory holds a single run. `--collapsed` gives full
   stacks for grouping by the innermost Ravel frame.

4. Before you trust the dump, compare its in-use total with
   `ravel_process_allocator_bytes` `stat="allocated"` observed at the peak of
   the workload. A large gap means one of two conditions: the sample interval
   is too coarse to attribute from, or the dump was not taken at the live
   peak.

A dump at every new high-water slows allocation-heavy statements, so measure
timings on a build without profiling.

## Background

Decision records behind this page:
[maintenance safety and coverage](../../adrs/0048-maintenance-safety-and-coverage.md),
[commit record reconstruction and the disaster-recovery posture](../../adrs/0058-commit-record-reconstruction-and-dr-posture.md),
[durability hardening](../../adrs/0059-durability-hardening.md),
[fail-closed isolation and startup invariants](../../adrs/0050-fail-closed-isolation-and-startup-invariants.md),
[leased distributed maintenance](../../adrs/0065-leased-distributed-maintenance.md),
and [query cost accounting](../../adrs/0044-query-cost-accounting.md).
