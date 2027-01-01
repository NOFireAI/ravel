# Maintenance (day 2)

Keep a running deployment compact, within retention and readable by current
builds: compact small segments, delete expired and superseded data, verify
the catalog and stored objects, and raise on-object format versions.

**A `--mode maintain` process, and a `--mode all` process unless it is
started with `--disable-maintenance`, run maintenance**: compaction,
retention, the sweeper that issues the deletes, and the at-rest integrity
scrubber. This guide calls either one a maintaining process. `all` is the
default mode, so a server started with no `--mode` compacts what it ingests.
A deployment with no maintaining process, made only of `gateway`, `query`
and `all --disable-maintenance` processes, never compacts an object and
never deletes one. Its L0 segments accumulate, retention windows have no
effect, and nothing reclaims storage. If nothing is reclaimed, first make
sure that a maintaining process runs.
[Process modes](configuration.md#process-modes) lists what each mode runs,
and [which processes fold](#which-processes-fold) covers the catalog fold.

| Task | Section |
|---|---|
| Run maintenance continuously | [Running the maintenance loop](#running-the-maintenance-loop) |
| Compact a bucket or a tenant | [Compaction](#compaction) |
| Apply retention and delete superseded data (the sweep) | [Garbage collection and retention](#garbage-collection-and-retention) |
| Fold or verify the catalog | [Catalog fold and verify](#catalog-fold-and-verify) |
| Check stored objects for corruption | [The at-rest integrity scrubber](#the-at-rest-integrity-scrubber) |
| Raise a format version | [Format migration](#format-migration), [Rolling a format bump](#rolling-a-format-bump) |
| Keep data past its retention window | [Legal hold](#legal-hold) |
| Remove legacy cache files | [Reclaiming a pre-namespacing cache directory](#reclaiming-a-pre-namespacing-cache-directory) |
| Repair a forged Parquet table version | [Repairing a forged Parquet table version](#repairing-a-forged-parquet-table-version) |
| Run one pass by hand | [The maintenance and inspection commands](#the-maintenance-and-inspection-commands) |

## Running the maintenance loop

**Continuously.** `ravel-server --mode maintain` runs the loop per tenant, over
all three signals and every shard, and pauses `--maintain-interval-secs`
(default 300<!-- pin: server:--maintain-interval-secs -->) after a pass that compacted nothing; see
[how passes are paced](#how-passes-are-paced). It needs a backend that reports the `multipart` capability. It serves no
ingest or query routes, and it still binds `--listen-http` for liveness.
It also requires `--maintain-key-file`, the keys that sign and verify the
registry records maintain processes divide the work through, and refuses to
start without it; see
[the maintain key file](deployment.md#the-maintain-key-file).

**In the default mode.** `ravel-server --mode all`, the default, runs the same
loop beside ingest, queries and the fold: the same flags, ownership and
claims as a maintain process, and the same need for the `multipart`
capability, which it checks at startup. `--disable-maintenance` turns the
loop off there; see [keeping the old default](#keeping-the-old-default).
How it signs its registry record depends on `--maintain-key-file`, and
[two maintaining processes without a shared key](#two-maintaining-processes-without-a-shared-key)
covers running more than one:

- With the flag, it signs and verifies registry records under that file, as
  a maintain process does. Every process that maintains one bucket, `all` and
  `maintain` alike, then divides the units with the others that hold the
  same file.
- Without it, the process generates one random key at startup, keeps it in
  memory only and never writes it anywhere, and logs one `WARN` line saying
  the key is ephemeral and that two processes maintaining one bucket need a
  shared `--maintain-key-file`. The key signs only this process's registry
  record and memo snapshots. No other process can verify them, so the
  process admits no sibling, counts itself as the only live worker, and owns
  every unit. That is what a single process needs. A restart generates a new
  key: the previous process's record then fails verification and is counted
  under `ravel_maintain_worker_record_rejects_total{reason="bad_mac"}` until
  its modification time leaves the liveness window, and it is reaped once it
  passes the reap horizon, as any dead worker's record is.

`--mode maintain` still refuses to start without `--maintain-key-file`.

### Who maintains a bucket

There are two ways to see which processes maintain a bucket and which one
owns a `(tenant, signal, shard)` unit:

- **Ask a running process.** Start it with `--admin-listener <addr>` and
  request `GET /api/v1/admin/cluster` on that address. A process that runs the
  maintenance loop answers with the maintain workers it sees, each with its
  state and with the release, mode and address it reports, the records it
  rejects and why, the number of units each live worker owns, and the claims it
  holds. `?tenant_hash=<32 hex>` adds the owner of each of
  one tenant's units. The
  [route reference](../../reference/http-api.md#cluster-status-route) has the
  fields, and [the admin listener](deployment.md#the-admin-listener) says
  where to bind the address.
- **Read the bucket.** `ravel-cli cluster status` needs no running server. It
  reads the maintain worker records, the query worker records, the gateway
  process records and the compaction claims, and it writes and deletes nothing.
  It needs LIST and GET on `sys/maintain/workers/`, `sys/query/workers/`,
  `sys/gateway/workers/` and `sys/maintain/claims/compaction/`. With
  `--tenant <id>` it also reads `sys/tenancy` and that tenant's provisioning
  records, and lists the tenant's prefix when it finds no record. The Admin
  storage role allows all of these.
  With `--tenant <id>` it prints the tenant's hash and the owner of each unit
  of a signal whose shard count the bucket records; a signal without a
  recorded shard count is reported as not enumerated. Without `--tenant` it
  reports no ownership. A record is verified only when you pass the key file
  that verifies it, `--maintain-key-file` for maintain workers,
  `--fragment-key-file` for query workers and the top-level
  `--tenant-hash-key-file` for gateways, and the record is fresh enough to
  be fetched: a key whose modification time is outside the liveness window is
  not read, so its row stays unverified. It judges liveness against the clock
  of the host it runs on. The owners it prints are computed from the bucket
  and can differ from what the servers do;
  [inspecting data](../inspecting-data.md) lists the cases. See
  the [CLI reference](../../reference/ravel-cli-flags.md) and
  [inspecting data](../inspecting-data.md).

#### Limits of the cluster view

- **Age.** The route answers from memory. Its worker sections are as old as
  the last registry read, which a process makes once per 60 s heartbeat tick.
  The units under `ownership` are as old as the last discovery cycle of the
  maintenance loop. `age_ns` in each `ok` or `degraded` section gives the age;
  an `unavailable` section has none.
- **Processes that are not listed.** A `gateway` process answers the
  `responder` section only, and it appears in no other process's answer. It
  writes its own record under `sys/gateway/workers/`, as an `all` process with
  `--disable-maintenance` does, and of the shipped storage roles only Admin can
  read that. So the `gateways` section of the route is `unavailable` with the
  reason `admin_role_only` in every mode, and `ravel-cli cluster status` lists
  these processes. A `query` process without `--distributed-query` writes no
  record, so neither the route of another process nor the command lists it.
- **Stopped processes.** A stopped worker is `stale` once its record is older
  than the 3 minute liveness window, and it is listed only until a maintaining
  process deletes its key. A key can be deleted once it is older than 6
  minutes. After that the worker is absent. A worker that shut down cleanly shows
  as `drained` before it turns `stale`, and the other maintaining processes drop
  a drained maintain worker on their next registry read. A worker that crashed,
  or that stopped without that last write, goes from `live` to `stale`.
- **Processes of an earlier release.** A row has no `version`, `mode` or
  `advertised_address` when the process that wrote the record runs a release
  that does not report them. During a rolling upgrade, a `live` row with neither
  `version` nor `info_rejected` is a process that is not upgraded yet. A gateway
  of such a release has no record, so the command does not list it at all.
- **The answering process.** A process does not read its own row from the
  bucket. It lists itself as live even while its heartbeat writes fail. To see
  whether its record reaches the bucket, ask another process that holds the
  same key file, or run the command. The gauge `ravel_maintain_workers_live`
  has the same limit. On `/metrics`, failed ticks show in
  `ravel_maintain_heartbeat_write_failures_total` and
  `ravel_maintain_registry_read_failures_total`. Three shipped alerts read
  these series: `RavelMaintainHeartbeatWritesFailing`,
  `RavelMaintainRegistryReadsFailing` and `RavelMaintainWorkersDisagree`.
  [Heartbeat writes fail](troubleshooting.md#heartbeat-writes-fail) and
  [Live worker counts differ](troubleshooting.md#live-worker-counts-differ) say
  which faults they miss. A write that hangs instead of failing shows in
  `ravel_maintain_heartbeat_write_age_seconds`, which the alert
  `RavelMaintainHeartbeatStale` reads; see
  [Heartbeat is stale](troubleshooting.md#heartbeat-is-stale).
- **Which units.** `ownership` covers the `(tenant, signal, shard)` units of
  the discovery loop. The query-audit shard, the alerts shard, the reap of
  query worker keys, the reap of gateway record keys and the `sys/compat`
  late-write keys also have owners, and the section does not list them.
- **Whose view.** Ownership is computed from the live set of the process that
  answers. Two processes agree on owners only when their live sets agree, so
  compare two answers to find a split.
- **Units left out.** A discovery cycle leaves out a tenant and signal in
  three cases: it could not refresh the tenant's legal holds (this leaves out
  all three signals), the check of the tenant's durable shard count failed, or
  it could not read the history of shard-count changes. `complete` is then
  `false`, and `?tenant_hash=` returns one row for that signal with
  `not_enumerated: true` and no owner. The log has an `ERROR` line with the
  cause.

### How passes are paced

What the last pass did decides when the next one starts:

- A pass that compacted a bucket is followed at once, since more sealed work
  may be waiting. A bucket compaction admission deferred does not count as
  compacted.
- A pass that compacted nothing pauses `--maintain-interval-secs` (plus up to
  10% jitter) when any owned unit's scan failed, so a pass that fails and
  compacts nothing cannot spin, and when it found nothing to do.
- A pass that compacted nothing, failed nowhere and left units deferred by
  compaction admission is followed at once, but not twice in a row: the second
  such pass in a row pauses the interval.
- "At once" never means sooner than one second after the previous pass
  started. That floor is fixed; no flag changes it.

On a node that ingests continuously, compaction of a backlog of sealed hours is
therefore no longer held to one pass per interval. The price is more
object-store requests while the backlog drains.

A pass that compacted is followed at once even when another unit's scan failed
in it. So during a partial store degradation, while some unit keeps
compacting, a unit whose scan keeps failing is retried on every pass, at most
once a second, instead of once per interval; so is a tenant whose legal-hold
refresh keeps failing, which skips that tenant's tick without counting as a
failed scan. The back-to-back retries stop once a pass compacts nothing, apart
from the one extra pass a pass that only deferred units buys when the only
failure was a legal-hold refresh. To spot it, look
for `ravel_maintain_units_scan_failed` above zero, or
`ravel_maintain_legal_hold_refresh_failures_total` rising, while
`ravel_maintain_last_cycle_completed_timestamp_seconds` advances about once a
second.

Not everything runs on a pass that starts at once. A pass runs everything
when no pass has yet run everything since the process (or the loop, after a
restart) started, or when at least `--maintain-interval-secs` has passed since
the last such pass started; a loop paced at the interval therefore runs
everything on every pass, as before. A pass that runs everything runs tenant
discovery, each tenant's legal-hold refresh and the retention and compaction
scan of every owned unit, and then the per-interval work: the shard sweeps, the
idempotency-marker and catalog-object sweeps, the erasure pass, the query-audit
and alert shards, the reaps of dead query worker and gateway records (one LIST
of each prefix), the memo snapshot write and the stalled-unit count behind
`--maintain-stalled-after-intervals`. A pass that starts at once in between runs
only discovery, the legal-hold refresh and the retention and compaction scan.
Where this guide says a sweep or the erasure pass runs on every tick, it runs on
every pass that runs the per-interval work.
The erasure and catalog-hold gauges keep the values that pass computed until
the next one. The worker heartbeat and the catalog fold run on their own
timers and are unaffected.

What a pass that starts at once and finds little costs: one delimited LIST of
`t/` and each tenant's lifecycle read for discovery; per tenant, the legal-hold
refresh; per tenant and signal, the shard-count provisioning check and the
shard-generation read; per owned unit, one delimited LIST of the shard's hours
and the tenant's retention-window read; and per sealed head or tail hour, a
LIST of the hour, a GET of each of its commit, compaction and rewrite records
when the tenant has a retention window (once tombstoned, its tombstone
instead, and its rewrite records until the memo holds their answer), and, when retention leaves the hour live, the compaction check's
own LIST of the hour. A head hour not yet sealed, and an interior hour the
memo holds as done, cost no request. So with a retention window set, every
such pass reads every record of each owned unit's sealed head hours. The
one-second floor bounds a loop that compacts one small bucket per pass to that
set of requests once a second, and the run of passes ends once a pass
compacts nothing, apart from the one extra pass a pass that only deferred
units buys.

`--maintain-tenant <name>`, repeatable, restricts the loop. With neither it
nor `--tenant-token` or `--tenant-token-file` set, the loop maintains every
tenant that storage holds data for, so a deployment that authenticates
through OIDC or mTLS needs no flag. Once any of them names a tenant, a tenant
with no durable config record is maintained only if one of them names it, and
a tenant that carries a config record is maintained whatever the flags say.
A tenant the restriction leaves out gets no maintenance, erasure included;
`ravel_maintain_tenants_maintained` then reads below
`ravel_maintain_tenants_discovered` and `RavelMaintainTenantsUnmaintained`
fires.

These flags size how much work one tick does, where the scatter route and the
two-level log merge write their scratch, and how quickly a stuck unit is
visible:

| Flag | Default | What to change it for |
|---|---|---|
| `--maintain-interval-secs` | `300` <!-- pin: server:--maintain-interval-secs --> | The pause after a pass that compacted nothing, and the least time between two passes that run the per-interval work; see [how passes are paced](#how-passes-are-paced). `0` is refused at startup. |
| `--maintain-cpu-share` | `0.375` <!-- pin: server:--maintain-cpu-share --> | The share of the usable cores, rounded up, that the compaction units of an `all` process may use together while it ingests: 3 of 8 at the default. Raise it on a node with CPU to spare beyond its ingest peak; `0.25` gives the 2 of 8 that was the default before, and `1.0` <!-- pin-allow: example value: a share an operator may set --> gives the units the whole machine. A logs or audit unit that cannot meet its deadline on the share stays alone on the share's cores when it can take the scatter route (the default); one that cannot take the route runs alone on the least cores that let it ([deadline widening](#deadline-widening)). The share needs unit admission: with `--no-maintain-unit-admission` it is off, and a value below 1.0 given with that flag is refused at startup. Ignored in `--mode maintain`. Values outside 0.1 to 1 are refused at startup. See [the maintenance CPU share](#the-maintenance-cpu-share). |
| `--maintain-unit-cpu-budget` | off <!-- pin-allow: no manifest key: server:--maintain-unit-cpu-budget is a switch, which has no manifest row --> | Bounds the CPU-bound steps of a logs or audit unit the scatter route builds to the unit's core share, and runs the build's window step on the blocking pool. Off by default: a budgeted build takes longer, and compaction fell behind in the one run that measured it beside ingest. With the flag on, unit admission prices the one-unit grant of a unit that can take the scatter route under the CPU share with the budgeted route model; it prices no other grant that way. Given without `--maintain-unit-cpu-low-priority`, it turns that setting off. Refused at startup in a process that runs no maintenance loop (`--mode query`, `--mode gateway`, or `--mode all --disable-maintenance`). See [the unit CPU budget](#one-pass-scatter-route-on-by-default-in-ravel-server). |
| `--maintain-unit-cpu-idle-cores` | off <!-- pin-allow: no manifest key: server:--maintain-unit-cpu-idle-cores is a switch, which has no manifest row --> | Lets a unit under `--maintain-unit-cpu-budget` also run steps on the cores above its share, on threads under the idle scheduling policy (`SCHED_IDLE`), or at nice 19 where the kernel refuses the policy, while the budgeted units of the process together hold fewer permits than there are usable cores and the process's measured CPU leaves at least one physical core idle beyond the idle permits already held. Off Linux the CPU is not measured, so no idle permit is handed out and no step runs above the share. Refused at startup without `--maintain-unit-cpu-budget`, or in a process that runs no maintenance loop (`--mode query`, `--mode gateway`, or `--mode all --disable-maintenance`). Nothing reserves those cores, so watch the compaction backlog. See [the unit CPU budget](#one-pass-scatter-route-on-by-default-in-ravel-server). |
| `--maintain-unit-cpu-low-priority` | on in a process that runs the maintenance loop, unless `--maintain-unit-cpu-budget` is given <!-- pin-allow: derived: on in a process that runs the maintenance loop, unless --maintain-unit-cpu-budget is given --> | Runs the CPU-bound steps of a logs or audit unit that the scatter route builds while the process ingests, and holds on its CPU share, on the `ravel-maint-cpu-N` threads under the idle scheduling policy (`SCHED_IDLE`), or at nice 19 where the kernel refuses the policy, with one permit per usable core and no read gate permit for its encodes and read-backs, and lets its spill run up to one more worker than the physical cores where that is above the share and fits its memory. Acts on no unit in `--mode maintain`, with a share of 1.0, or widened for its deadline. `=false` turns it off, and the flag with no value means `true`. `RAVEL_MAINTAIN_UNIT_CPU_LOW_PRIORITY` sets it too. `true` is refused at startup with `--maintain-unit-cpu-budget`, or in a process that runs no maintenance loop (`--mode query`, `--mode gateway`, or `--mode all --disable-maintenance`), where the setting is off. See [the low-priority pool](#one-pass-scatter-route-on-by-default-in-ravel-server). |
| `--maintain-ingest-idle-secs` | `60` <!-- pin: server:--maintain-ingest-idle-secs --> | How long an `all` process must see no ingest request before units planned after that may use the whole machine. `0` is refused at startup: it would widen every unit while ingest runs; `--maintain-cpu-share 1.0` turns the share off. |
| `--maintain-unit-concurrency` | `4` <!-- pin: server:--maintain-unit-concurrency --> | How many owned units this process maintains at once within one tenant's tick, so one pathological unit cannot starve the rest. Raise it on a process that owns many units and has spare request concurrency to spend, lower it on a host shared with other work. It is clamped to at least 1, and `0` degrades to a sequential walk rather than deadlocking. |
| `--no-maintain-unit-admission` | admission on <!-- pin-allow: no manifest key: server:--no-maintain-unit-admission is a switch, which has no manifest row --> | Turns off the admission rule that gives a logs or audit compaction unit 1/k of the merge budget and cores, for the largest k up to `--maintain-unit-concurrency` at which its estimated wall time fits the compaction lifetime, and defers it to a later tick when that grant is not free. The estimate is the two-level merge model's, except at k = 1 under the CPU share for a unit that can take the scatter route, where it is the route model's. Every unit then starts at once with 1/m of the budget and cores, as before, and an `all` process holds no [CPU share](#the-maintenance-cpu-share), since nothing prices a unit to widen it past the share; startup logs a warn line saying so, and refuses `--maintain-cpu-share` below 1.0 given with this flag. The lifetime deadline checks stay on. See [Compaction lifetime: deadline checks and unit admission](#compaction-lifetime-deadline-checks-and-unit-admission). |
| `--maintain-unit-admission-fraction` | `0.6` <!-- pin: server:--maintain-unit-admission-fraction --> | The share of the 1 h compaction lifetime an admitted unit's estimate may reach. Lower it if units are still abandoned at a deadline checkpoint; raise it only with measured wall times below 1.45 times the estimate, the top of the model's band. Values outside (0, 1] are refused at startup. |
| `--maintain-scratch-dir` | `ravel-maintain-scratch-<pid>-<suffix>` under the system temporary directory <!-- pin-allow: derived: ravel-maintain-scratch-<pid>-<suffix> under the system temporary directory --> | The local directory the scatter route and the two-level RLOG merge write their scratch under. Omitted, the process uses `ravel-maintain-scratch-<pid>-<suffix>`, the suffix 16 random hex digits, under the system temporary directory (`TMPDIR`, else `/tmp`) when it can create it owner-only at startup, capped at half the bytes available on its filesystem, and otherwise logs one warning and runs without a scratch directory; if that directory is removed or replaced later, the unit that finds it is refused under `reason="scratch_root_changed"` and the process tries, by the same rules, to create a fresh one before its next pass. See [The default scratch directory](#the-default-scratch-directory) for those rules, what that is in a container and what happens when it is small. A configured directory that cannot be created stops startup, and one removed later is created again on demand. A process that does not run the maintenance loop gets no directory, and the flag is refused at startup there. The startup line `maintenance: scratch directory resolved` names the directory once, with `source="default"` or `source="configured"`. The directory is a cache: each unit's scratch is wiped when the unit ends and nothing durable is read from it, so an `emptyDir` serves. Give each process its own directory, because the first merge that uses it locks `ravel-scratch.lock` in it for the life of the process; a second process refuses the bucket under `reason="scratch_locked"`. Size it at about 3 times the stored input bytes of the largest bucket it merges: the scatter route admits a unit only when 3 times them is free and the two-level merge when 1.3 times is, and a unit neither admits is refused under `reason="scratch_headroom"`. |
| `--maintain-scratch-max-bytes` | none with `--maintain-scratch-dir`; half the available bytes with the default directory <!-- pin-allow: derived: none with --maintain-scratch-dir; half the available bytes with the default directory --> | A cap on the bytes the scratch directory may hold, for a directory on a volume larger than its share, such as an `emptyDir` with a size limit on the node's root disk. A unit is admitted against the smaller of the volume's free bytes and this cap less the bytes already under the directory; the scatter route and the two-level merge both are. Omitted with the default directory, the cap is the bytes available to this user on its filesystem at startup (`statvfs` `f_bavail` times `f_frsize`) divided by 2, rounded down, and the startup line `maintenance: scratch directory resolved` logs it as `max_bytes` with the directory. Omitted with a configured directory, there is no cap. `0`, or the flag with no directory to cap (with `--no-maintain-scratch-dir`, or in a process that does not run the maintenance loop), is refused at startup. |
| `--maintain-scratch-punch` | `auto` <!-- pin: server:--maintain-scratch-punch --> | Whether a unit the scatter route builds punches holes in the scratch it releases: `auto` follows the unit's CPU mode (no punch for a unit on the low-priority pool, the default beside ingest, or under the unit CPU budget alone), `release` punches each released run in every CPU mode, and `off` punches nothing in any. Any other value is refused at startup. `RAVEL_MAINTAIN_SCRATCH_PUNCH` sets it too. It has effect only in a process that runs the maintenance loop, with the scatter route on. See [the scratch punch](#one-pass-scatter-route-on-by-default-in-ravel-server). |
| `--maintain-level1-workers` | derived <!-- pin-allow: derived: from the unit core share, merge concurrency and memory ceiling, per bucket --> | How many level-1 groups of one two-level merge run at once, each under its share of the unit's memory ceiling. Omitted, it is derived per bucket from the unit's share of the usable cores, the usable cores divided by `--maintain-unit-concurrency` and at least 1, and the largest count whose groups still fit. `0`, or the flag with no directory to use (see `--maintain-scratch-max-bytes`), is refused at startup. |
| `--maintain-level2-workers` | derived <!-- pin-allow: derived: from the unit core share, merge concurrency and memory ceiling, per bucket --> | How many level-2 range workers one two-level merge runs, each merging its own contiguous share of the bucket's ranges into its own parts. Omitted, it is derived jointly with `--maintain-level1-workers` from the same core share. No more workers run than the bucket has ranges, and a count whose level-2 read side does not fit the unit's memory ceiling is refused. `0`, or the flag with no directory to use (see `--maintain-scratch-max-bytes`), is refused at startup. |
| `--maintain-run-block-records` | `1024` <!-- pin: server:--maintain-run-block-records --> | Records per block of a level-1 run; it changes what level 2 reads and holds per run. Leave it unset outside a measurement. `0`, or the flag with no directory to use (see `--maintain-scratch-max-bytes`), is refused at startup. |
| `--no-maintain-rlog-scatter` | route on <!-- pin-allow: no manifest key: server:--no-maintain-rlog-scatter is a switch, which has no manifest row --> | Turns the one-pass scatter route off, so a logs unit bound for the two-level merge runs that merge directly. `--maintain-rlog-scatter` turns it on again, and the later of the two flags wins; `--maintain-rlog-scatter` with no directory to use is refused at startup. A process that does not run the maintenance loop has the route off and refuses both flags at startup. See [One-pass scatter route](#one-pass-scatter-route-on-by-default-in-ravel-server). |
| `--maintain-scatter-group-memory-bytes` | the smaller of 512 MiB and the unit's memory ceiling divided by its spill workers <!-- pin-allow: derived: the smaller of 512 MiB and the unit's memory ceiling divided by its spill workers --> | The group memory of the scatter route's spill, in bytes: what the decode estimates of the inputs one spill worker reads as one group may sum to, a group holding at least one input whatever its estimate. `--maintain-scatter-group-memory-bytes 268435456` restores the earlier default, 256 MiB<!-- pin-allow: historical: an earlier ravel-server default -->, for a unit whose ceiling over its spill workers is at least that; a unit with less keeps its derived value, and its worker count, only with the flag unset. Otherwise a measurement setting; leave it unset outside a sweep. A larger value makes fewer, larger groups, and a unit runs fewer spill workers when the ones it would run do not fit its memory ceiling together. A unit whose ceiling one worker does not fit is refused under `reason="worker_memory"` and built by the two-level merge. That ceiling is the 1/k share of the 20 GiB merge cursor budget that unit admission grants the unit; with `--no-maintain-unit-admission` it is always the budget divided by `--maintain-unit-concurrency`, 5 GiB at the default 4<!-- pin: server:--maintain-unit-concurrency -->, so startup accepts values there that no unit can hold. The 20 GiB upper bound is the merge cursor budget and takes no account of the process memory budget. Refused at startup below 1 MiB, above the 20 GiB budget, with `--no-maintain-rlog-scatter`, with no directory to use, or in a process that does not run the maintenance loop. See [workers and memory](#one-pass-scatter-route-on-by-default-in-ravel-server). |
| `--maintain-metadata-read-concurrency` | `128` <!-- pin: server:--maintain-metadata-read-concurrency --> | How many small metadata reads a compaction unit keeps in flight at once: the GETs of its input commit records, then the loads of its input catalogs, which are separate steps. `--maintain-metadata-read-concurrency 32` restores the earlier width; [the metadata read width](#the-metadata-read-width) has the measurements behind the default. It also applies to a format migration's rewrite of one bucket, and does not change how many block reads the merge has in flight or what the unit writes. A higher value holds more in memory while the catalogs load: one footer read per load in flight (128 KiB for logs, 64 KiB for metrics and spans) and up to four loaded catalogs per load in flight that wait for an earlier input's. At 128 that is, for each unit, up to 16 MiB of footer reads for logs or 8 MiB for metrics and spans, and up to 512 waiting catalogs. `0`, a value above 1024, or the flag in a process that runs no maintenance loop (`--mode query`, `--mode gateway`, or `--mode all --disable-maintenance`) is refused at startup. The width each burst reached is on the latency line: see [store cost per unit](#compaction-cost-report). |
| `--no-maintain-scratch-dir` | default directory on <!-- pin-allow: no manifest key: server:--no-maintain-scratch-dir is a switch, which has no manifest row --> | Runs with no scratch directory, as earlier releases did without `--maintain-scratch-dir`: no default directory is created, capped or swept, and a unit that needs scratch is refused under `reason="geometry"`. Together with `--no-maintain-rlog-scatter` it restores the earlier releases' maintenance behaviour in full. It cannot be combined with `--maintain-scratch-dir`, the flags that need a directory are refused with it, and it is refused at startup in a process that does not run the maintenance loop. |
| `--maintain-stalled-after-intervals` | `3` <!-- pin: server:--maintain-stalled-after-intervals --> | Consecutive failed ticks a unit must accrue, with no intervening success, before it counts as stalled. Lower it to be paged sooner on a flaky unit at the cost of noise from transient faults; raise it to tolerate a noisier store at the cost of a slower page. A single success resets that unit's counter. Only passes that run the per-interval work count, so the threshold stays a number of intervals while passes run back to back. |
| `--maintain-interior-reverify` | `6h` <!-- pin: server:--maintain-interior-reverify --> | The slow safety-net cadence for hours that are neither at the head nor the tail of the keyspace this tick. An interior bucket's memoized state is re-verified no less often than this, and the sweeper runs a full-keyspace pass on the same cadence instead of its per-tick head-and-tail pass. Head and tail hours are unaffected and are evaluated every tick. Zero disables the safety net, which makes every interior bucket always due. |

**One-shot.** Every loop also has a `ravel-cli` form, for inspection or to run
one pass by hand. See
[the maintenance and inspection commands](#the-maintenance-and-inspection-commands).

A unit is one `(tenant, signal, shard)` triple. In a multi-replica maintain
deployment, the live workers share the units so that one live worker owns each
unit. A unit's owner runs its retention and compaction. The sweep pass
(superseded inputs, unreferenced parts, orphan collection) of every shard of a
`(tenant, signal)` pair runs on the owner of the pair's shard 0, which is the
process that folds the pair, so a hold the sweep finds on any shard reaches
that pair's fold. [The observability guide](../observability.md) catalogues the metric
families that report ownership, stalls and merge memory.

### The metadata read width

`--maintain-metadata-read-concurrency` defaults to 128<!-- pin: server:--maintain-metadata-read-concurrency -->. Measured 2026-12-23 on
Google Cloud Storage, on one replayed full-hour logs unit of 140,637,919 rows
and 12,491 inputs, with objects left 15 minutes to go cold, 512 MiB spill
groups and ingest load, width 32 against width 128: the catalog load took
35.3 s against 8.7 s, the commit record reads 24.4 s against 3.8 s, the time
before the spill started 46.0 s against 19.8 s, the spill's fetch wait 53.2 s
against 17.9 s, and the whole unit 798.1 s against 763.6 s. In a read probe on
the same store, 64 or 128 requests in flight did not raise the latency per
request: 56 ms and 64 ms, against 61 ms cold. One live run held 160,000 log
lines per second for five hours at width 128 with no line dropped. Not
measured: any store other than Google Cloud Storage, metrics or spans units,
and a node with less than 32 GB of memory.

### Two maintaining processes without a shared key

Two `--mode all` processes on one bucket, each without
`--maintain-key-file`, each reject the other's registry record (both count
`ravel_maintain_worker_record_rejects_total{reason="bad_mac"}` on every
heartbeat, and both read `ravel_maintain_workers_live` 1). Each considers
itself the owner of every unit, so both run retention, compaction, the
sweeps, the scrubber and the fold over everything, for as long as both run.

To see this case, request the
[cluster status route](#who-maintains-a-bucket) from either process. Its
`maintain_workers` section lists the other process's key under `rejects` with
reason `bad_mac`, and `hint` says what that means. `key_source` is `ephemeral`
on a process started without `--maintain-key-file`. It is `file` on a process
that has one, and two processes with different key files reject each other in
the same way. One keyless process on its own also shows a `bad_mac` reject for
up to 3 minutes after a restart, from the record its previous run left behind.

What keeps this correct is the step every compaction ends with, not the
membership. The compaction record is written with a create-if-absent PUT at
`l1.<input_set_hash16>.cmt` in the bucket's prefix, a key derived from the
sealed bucket's input set, so two compactions of one sealed bucket race for
one key and the store lets exactly one PUT land. The loser gets
`AlreadyExists`, reads the winner's record, checks that it names the same
input set and that every part it names is present, and reports that it
converged; it publishes nothing of its own. Parts it wrote that the winning
record does not name are collected by the unreferenced-part sweep. The bucket
claim (`--maintain-claims on`, the default) still works between the two,
because its key is the bucket and nothing else:
`sys/maintain/claims/compaction/<work_id>`, where the work id is a hash of
the tenant, signal, shard and ingest hour. The claiming process's id is a
field inside the claim, not part of its key, and the claim carries no MAC, so
the maintain key plays no part in it. Both processes therefore contend for
the same claim object: the process that takes it builds the bucket, and the
other finds a live claim held by another process, skips the bucket and counts
`ravel_maintain_claims_skipped_total`, having paid one bucket listing and one
GET per input commit record. A key that included the process id would give
each process its own uncontended claim, and both would build. The same claim keeps fencing a compaction
against an erasure rewrite of the bucket. Retention tombstones are also
create-if-absent, the sweeps are idempotent and horizon-gated, the scrubber
only reads, and the fold publishes its HEAD by compare-and-swap. This is the
overlap two maintain processes have while a membership change settles, held
for the life of the two processes.

What it wastes is work. Every listing, scrub read, sweep pass and fold runs
twice, and a bucket whose claim one process holds still costs the other its
listing and commit-record reads each pass. With `--maintain-claims off`,
both processes merge every bucket in full and one merge is thrown away, and
the compaction-rewrite fence falls back to the pre-publish re-list, as on any
deployment with claims off.

What to do: give every maintaining process of one bucket the same
`--maintain-key-file` (see
[the maintain key file](deployment.md#the-maintain-key-file)), so they divide
the units, or start all but one with `--disable-maintenance`.

### Resources in the default mode

The loop shares the process's cores and memory with ingest and queries. Up
to `--maintain-unit-concurrency` units (4 by default) run at once, fewer
while the process ingests (see
[the maintenance CPU share](#the-maintenance-cpu-share)), and their
log and audit merges share the merge cursor budget, a fixed 20 GiB that is
not scaled to the host or to `--memory-budget-bytes`; unit admission decides
each unit's share (see
[Compaction lifetime](#compaction-lifetime-deadline-checks-and-unit-admission)).
The memory split target of a compacted segment is derived from the process
memory budget as [L1 segment size](#l1-segment-size) describes. Where the host memory is
unknown and neither `--memory-budget-bytes` nor
`--maintain-l1-part-memory-target-bytes` is set, it falls back to 256 MiB and
every process that runs the loop logs a `WARN` line saying so.

A default-mode process gets a scratch directory as a `--mode maintain`
process does: `--maintain-scratch-dir` when given, and otherwise
[the default scratch directory](#the-default-scratch-directory) under the
system temporary directory, which the scatter route and the two-level merge
write to and which takes local disk (or memory, where `/tmp` is a `tmpfs`)
up to its cap. It has none with `--no-maintain-scratch-dir`, or when the
default cannot be used (a read-only root filesystem, for one; startup logs a
warning). Without one, metrics and spans buckets merge in one level as on
any maintain process, and a logs or audit bucket merges in one level too,
unless its cursor merge would decode more than 16 <!-- pin: const:compact.max_cursor_decode_amplification --> rows per input record and
more than 10 million rows in all: that bucket is refused and counted under
`ravel_maintain_compaction_refused_total{reason="geometry"}`, and its L0
inputs stay live and queryable. Give the process a scratch directory, sized
as [Compaction scratch](configuration.md#compaction-scratch) describes, to
compact those buckets.

Under per-role storage credentials, a maintaining `all` process writes and
deletes what a maintain process does, so it needs the Maintain grants
([storage credential roles](configuration.md#storage-credential-roles)), or
`--disable-maintenance`.

### The maintenance CPU share

An `all` process ingests on the same cores its compaction units run on. A
unit sized for the whole machine takes the CPU ingest needs: on one 8-core
node ingesting a ramp from 10,000 to 180,000 log lines per second, the stored
rate fell to 98,000 at the 110,000 step and 8.5 million lines were dropped
while compaction units ran with workers derived from all 8 cores; between
units, ingest tracked its target up to 160,000 with none dropped (measured
2026-12-09). So while an `all` process ingests, its compaction units
together get `--maintain-cpu-share` of the usable cores, default 0.375<!-- pin: server:--maintain-cpu-share -->. The
share is the fraction times the usable cores, rounded up to whole cores and
at least 1: at the default, 3 <!-- pin-allow: derived: --maintain-cpu-share x the usable cores, rounded up --> of 8, 6 of 16, 2 of 4 and 1 of 2. The default
was chosen from runs on 8<!-- pin-allow: historical: the nodes the default was measured on -->-core nodes only (see
[the default share](#the-default-share) below); on every other size it is
what the rounding gives, and nothing was measured there. The usable cores
are the process's available parallelism
(`std::thread::available_parallelism`). On the same node, a build that held
every unit to a share of 2 cores (0.25, the default then) moved the first
ingest dip from about 110,000 to about 135,000 lines per second (measured
2026-12-10). This release holds fewer units there: a unit that fits its
admission limit on the share runs on it, and so does one that does not but
can take the scatter route. A unit that fits on the share at no grant and
cannot take the route runs past it under
[deadline widening](#deadline-widening), and ingest competes with that unit
for the extra cores while it runs.

A run on three nodes of 8 vCPUs on 4 physical cores, at the default
settings, measured ingest against widening (2026<!-- pin-allow: historical: the date of a measurement -->-12-18), at 150,000,
160,000 and 170,000 log lines/s, each with an ingest ramp into its first
hour. The process counts each vCPU as a core, so "cores" below are vCPUs.
The ramp hour's units were small enough that some fit the 2,160 s limit on
4 or 8 cores but not on the share's 3, and the build measured, whose
admission searched upward before it asked about the route, widened them
though they could take the route. Lines dropped were counted by the load
writer over the window that held the ramp hour's compaction (measured):

| Rate | Ramp-hour units | Lines dropped |
|---|---|---|
| 150,000 lines/s | 3 `share_route` on 3 cores, 1 `deadline_widening` on 8 | 5,931,200, all in the scrapes from 01:20:20 to 01:22:40Z; the 8-core unit ran from 01:17:21 to 01:22:30Z, and the `share_route` units before and after it dropped none |
| 160,000 lines/s | 4 `deadline_widening` on 4 cores | 13,745,328, in four bursts, one at the end of each widened unit |
| 170,000 lines/s | 4 `share` on 3 cores (they fit the limit there) | 0 |

Every ramp-hour unit in that run was built by the scatter route, and
widening bought it little: the 8-core unit built about 16% faster than the
`share_route` units on 3 cores on the same node (one unit, measured).
Admission had priced these units at 2,164 to 2,615 s on the share, about
seven times what they took, because it priced the two-level merge and the
route built them. So a unit that can take the route is now held on the
share's cores instead of widened, and its one-unit grant there is priced
by the route model ([Compaction lifetime: deadline checks and unit
admission](#compaction-lifetime-deadline-checks-and-unit-admission)).
With route units held there, a node of the same size on the default server
settings of that time, before the low-priority pool was one of them, dropped
nothing at 150,000 lines/s in two later runs of 7 hours
each (measured 2026-12-19 and 2026-12-20). The load writer
asked for buffered acknowledgement in both; no strict run at that rate was
measured. Compaction had no headroom at that rate: it took 3,518 to 3,536 s
for each hour of data in the first run and 3,560 to 3,633 s for the last
four full hours of the second, where anything above 3,600 s falls behind.
Holding a unit on the share does not rule out a drop: in the 2026-12-18 run
at 150,000 lines/s, one full-hour unit shed ingest in the last 7 minutes of
its build while planned on the share's 3 cores, with the unit CPU budget
off (measured). No run measured ingest against a widened unit that cannot
take the route.

The share applies where a unit derives work from cores:

- Each logs or audit unit's core share divides the share's cores instead of
  the usable cores. The core share sizes the scatter route's spill decode
  workers (a unit on the low-priority pool can run more),
  range workers and encode tasks per range worker, and the two-level
  merge's level-1 and level-2 workers.
- At most as many units run at once as the share has cores, since a unit
  needs at least one. Unit admission admits at most that many logs and audit
  units, and each tenant tick's fan-out starts at most that many `(signal,
  shard)` units at once, sweeps and metrics and spans units included, never
  more than `--maintain-unit-concurrency`. The fan-out takes its bound when
  it starts and keeps it until it ends. With the defaults on 8 <!-- pin-allow: example value: an 8-core host --> cores, up to
  three units run at once on one core each, or one alone on three, or one
  that cannot take the scatter route alone on more under
  [deadline widening](#deadline-widening).

**Ingesting and idle.** Every ingest request that asks the process-wide
in-flight ingest limit for a permit records the time it asked, whether the
permit was granted or the request was shed: each OTLP HTTP, OTLP gRPC and
Remote Write request, and each OTAP batch. An OTLP or Remote Write request
counts before its tenant credential is checked. Idle is the wall-clock time since the latest
such request; a process counts its own startup as one. A unit is planned when
it starts: if idle is then at least `--maintain-ingest-idle-secs` (default
60<!-- pin: server:--maintain-ingest-idle-secs -->), the unit uses the whole machine, as in `--mode maintain`; otherwise it
gets the share. A unit keeps the plan it started with for its whole run: a
unit started while idle keeps the whole machine after ingest resumes, and
units planned after that wait under the share for a slot. A wall clock that
steps back never moves the latest request earlier. `0` is refused at
startup, since every unit would then be planned on the whole machine while
ingest runs; `--maintain-cpu-share 1.0` is the way to turn the share off.

`--maintain-cpu-share 1.0` restores the whole-machine derivation. Values
outside 0.1 to 1 are refused at startup. `--mode maintain` ignores both
flags, since it ingests nothing, and so does an `all` process with
`--disable-maintenance`.

**The share needs unit admission.** Only
[admission](#compaction-lifetime-deadline-checks-and-unit-admission)
prices a unit, and only admission can widen a unit the share would hold
below the cores its lifetime needs. With `--no-maintain-unit-admission` an
`all` process holds no share: its units derive their workers from the whole
machine, as before this release, and startup logs the warn line
`maintenance CPU share is off because unit admission is off`. An explicit
`--maintain-cpu-share` below 1.0 together with
`--no-maintain-unit-admission` is refused at startup with an error naming
both flags.

Each unit that runs logs `compaction unit planned under a CPU share` with
`cpu_share_reason` (`share`, `idle_widening`, `maintain_mode`,
`deadline_widening` or `share_route`), `cpu_share_cores` (the cores the process's units
share), `usable_cores`, `unit_concurrency` (the units its core share was
divided among) and its own `unit_core_share`. A unit admission admitted
also carries `estimate_secs`, the estimate it was admitted on, and
`estimate_model`, the model that priced it (`two_level` or `route`). A
widened or `share_route` unit adds `share_cores`, `share_estimate_secs` and
`deadline_fits` ([deadline widening](#deadline-widening)); a unit that fits
at a grant on the share carries none of the three. The two-level merge and
scatter route plan lines carry `cpu_share_reason` and `cpu_share_cores` too.

#### The default share

The default of 0.375 <!-- pin: server:--maintain-cpu-share --> comes from one comparison. Two 8-core nodes
(n2d-standard-8) each ingested 120,000 log lines/s for 7 hours with buffered
acknowledgements, each into its own empty bucket, one at a share of 2 of 8
cores (`--maintain-cpu-share 0.25`, the default then) and one at 3 <!-- pin-allow: historical: the share of a measured run --> of 8
(`0.375`), measured 2026-12-14. An hour at that rate is 432,000,000 rows.

- At 2 of 8, each full hour of about 432 million rows took 3,587 to 3,668 s
  to compact, 117,800 to 120,400 rows/s. That is 99.6 to 101.9% of the hour
  the rows arrived in, and the backlog grew by about a minute an hour.
- At 3 of 8, each full hour took 2,977 to 3,044 s, 141,900 to 145,100
  rows/s. That is 82.7 to 84.6% of the hour, and every hour was compacted
  before the next became eligible.
- Ingest was unaffected on both nodes: stored over sent was at least 0.998
  in each 5-minute window and no line was dropped. The process's CPU use,
  as a 10-minute maximum, was 6.28 of 8 cores at 2 of 8 and 7.16 at 3 of 8.

Of the two shares measured, 0.375 is the one at which compaction kept up
with that rate. Both runs were on 8-core nodes at one ingest rate. On other
sizes the default gives what the rounding gives: 2 <!-- pin-allow: derived: --maintain-cpu-share x the usable cores, rounded up --> cores of 4 where 0.25
gave 1, 6 of 16 where 0.25 gave 4, and 1 of 2 as before. Neither ingest nor
compaction was measured on those sizes. Raise `--maintain-cpu-share` if a
node's compaction backlog grows while it ingests with no idle periods, and
lower it if ingest falls short while units run. `--maintain-cpu-share 0.25`
restores the share that was the default before.

#### Deadline widening

The share is a ceiling that a unit's deadline can raise, by the least amount
that meets it, for a unit that cannot take the scatter route. Admission (on
by default, and required by the share) prices each logs or audit unit with
the models in [Compaction lifetime: deadline checks and unit
admission](#compaction-lifetime-deadline-checks-and-unit-admission): the
two-level model, except that under the share the one-unit grant (`k = 1`)
of a unit that can take the route is priced by the route model. When a
unit planned under the share fits the admission limit (2,160 s by default)
at no grant on the share's cores, and no other admitted unit is running,
admission first asks whether the unit can take the
[scatter route](#one-pass-scatter-route-on-by-default-in-ravel-server):

- If it can, which is the default, it is admitted alone on the share's
  cores, with the whole merge budget and reason `share_route`, whether or
  not a core count above the share would fit. Such a unit fits at no
  grant only when its `k = 1` route price passes the limit too: with
  `--maintain-unit-cpu-budget` off, from 313,043,479 rows on a share of 3
  and from 208,695,653 rows on a share of 2 (predicted from the model).
  "Can" is what admission
  knows before it reads the unit: the route is on, the process has a
  scratch directory, the stored-size segment target is not below the
  memory split target, and admission remembers neither a route refusal,
  nor a lifetime abandon of a `share_route` run, nor a lifetime abandon of
  a run admitted on the route price for the bucket (it remembers 256
  buckets, and forgets the one it added first).
- If it cannot, admission adds one core at a time, from one above the share
  up to the usable cores, and plans the unit alone, with the whole merge
  budget and reason `deadline_widening`, on the first count at which its
  estimate fits. When it fits at none, it is admitted alone on the whole
  machine, as it was before the share. A unit cannot take the route with
  `--no-maintain-rlog-scatter`, with no scratch directory
  (`--no-maintain-scratch-dir`, or a default directory that could not be
  established at startup), with a stored-size segment target below the
  memory split target, and in a bucket for which admission remembers a
  route refusal, a lifetime abandon of a `share_route` run or a lifetime
  abandon of a run admitted on the route price.

Admission runs the same upward search for a unit it holds on the share, only
to report it: the plan line's `deadline_fits` says whether some count above
the share would have fit. For such a unit the search prices each count
with the route model too, which measured low on 4 and 8 cores;
`deadline_fits` decides nothing for such a unit.

"Can take the route" does not mean the route builds the unit. That is
decided when the unit merges. The merge calls the route only for a unit
whose geometry sends it to the two-level merge, and the route then applies
its own checks, among them an input's sort descriptor, the sizing of its
workers, its lifetime estimate and its scratch need. The merge of a `share_route` unit
the route does not take still runs on the share's cores: the one-level
merge when its geometry allows that, and the two-level merge when the route
refuses it. When the route refuses the unit for any reason, or
`max_compaction_lifetime` abandons, at any of its checks, the `share_route`
run or a run admitted on the route price, admission plans the bucket's next
attempt as a unit that cannot take the route: priced by the two-level
model, and, if it then fits at no grant on the share, alone on the least
cores at which it fits, or on the whole machine when it fits at none.

A unit planned on the whole machine (idle widening, `--mode maintain`,
`--maintain-cpu-share 1.0`) is admitted as before, priced by the two-level
model at every grant, whether or not it can take the route. A unit that
fits at some grant on the share gets the grant it got before the route
price, whether or not it can take the route; when it can, its `k = 1`
grant is priced by the route model, so a unit that fits only at `k = 1`
is planned `share` there, not forced, with the route model's estimate.

While a widened unit or a `share_route` unit runs, admission admits no
other logs or audit unit: it is admitted only when none is running, it
holds the whole merge budget, and every unit that asks while it runs is
deferred with `reason="no_slots"`. A unit planned `share` at `k = 1` holds
the whole merge budget too, so no other logs or audit unit is admitted
while it runs either: a unit that fits some grant finds no budget left and
is deferred with `reason="no_slots"`, and one that fits at no grant is
deferred with `reason="estimate"`. A `share_route` unit already uses all of
the share's cores, so a second unit beside it would pass the share. Units
admission does not cover (metrics and spans compaction, sweeps) keep running
beside it within the fan-out's bound.

On an 8-core node at a share of 2 (`--maintain-cpu-share 0.25`) while ingest
is active, a unit of run D's shape (117,000,000 rows) whose stream estimate
a previous attempt measured is predicted by the two-level model at 3,871 s
alone on the share's 2 cores (run D's own row in the calibration table
below), 2,614 s on 3 and 1,986 s on 4. Without the route it runs alone on
4. With the route, the default, its `k = 1` <!-- pin-allow: derived: the grant the route model prices --> grant on the share's 2 cores is
priced by the route model at 1,211 s, which fits, so it is planned `share`
at `k = 1` on the share's 2 cores, not forced; its grant of `k = 2` keeps
the two-level price, past the limit. At the default share of 3 <!-- pin-allow: derived: --maintain-cpu-share x the usable cores, rounded up --> the same
two-level predictions apply: 2,614 s alone on the share's 3 cores is past
the 2,160 s limit and 1,986 s on 4 is not, so without the route the
search, which starts one core above the share, ends at 4; with it, its
`k = 1` grant on the share's 3 cores is priced at 807 s and it is planned
`share` there (predicted). On a first attempt no stream estimate is known,
level 2 is priced at one worker, and by the two-level model the same unit
fits at no core count (5,808 s on 2, 4,433 s on all 8). Without the route
it runs alone on the whole machine, as before the share, and ingest on that
node competes with it for CPU while it runs. With the route its first
attempt is priced as above, since the route model does not use the stream
estimate, and is planned `share` at `k = 1` on the share's cores; it is
built by the route only when its geometry sends it to the two-level merge
and the route's own checks pass. At a share of 2 the route's estimate
check does not refuse a unit of this size that reaches it with no time
elapsed. A unit is planned `share_route` on the share only from 208,695,653
rows on a share of 2 and 313,043,479 on a share of 3 (predicted).

The route's own estimate check prices the route's spill and build with the
route model in [Compaction lifetime: deadline checks and unit
admission](#compaction-lifetime-deadline-checks-and-unit-admission), at the
route's worker counts. On a share of 2 with a budget that does not hold
them lower those are 2 spill and 2 range workers, 10.35 microseconds per
row. With no time elapsed before the check, 108,000,000 rows are predicted
to finish at 1,118 s and 117,000,000 rows at 1,211 s, inside the 3,600 s
lifetime, and the route proceeds; 348,000,000 rows are predicted at
3,602 s, and the route refuses the unit as `estimate_over_lifetime`. At a
share of 2 it refuses from 347,826,087 rows, fewer when the listing and
reads before the check took time. A refused unit goes to the two-level
merge on the share's cores, and its bucket's next attempt is planned
without the route; that is the intended outcome for a unit the route's
estimate says cannot finish on the share.

With `--maintain-unit-cpu-budget` the check prices the unit with the
budgeted route model of that section instead, which at 2 spill workers on a
share of 2 takes 16.6 microseconds per row: 108,000,000 rows are predicted
at 1,793 s, 117,000,000 at 1,942 s and 348,000,000 at 5,777 s, and the
check refuses from 216,867,470 rows. Without the flag, the default, none of
the figures in the paragraph above change.

The route's worker counts and row figures in the paragraph above are those
of a share of 2. They were not recomputed for the default share of 3<!-- pin-allow: derived: --maintain-cpu-share x the usable cores, rounded up -->. An hour
of 120,000 log lines/s is 432,000,000 rows, four units of 108,000,000 rows
when four shards hold it evenly, and the route's check does not refuse such
a unit on a share of 2. [The default share](#the-default-share) has the
measured time to compact such hours at shares of 2 and 3.

`ravel_maintain_compaction_deadline_widened_total` counts the units planned
`deadline_widening`, one per admitted attempt: units that cannot take the
scatter route. It does not count a `share_route` unit, whether or not a
count above the share would have fit. It does count an attempt planned `deadline_widening`
after a route refusal, a lifetime abandon of a `share_route` run or a
lifetime abandon of a run admitted on the route price. So a
`share_route` run, or a run admitted on the route price, that the lifetime
abandons shows as one count in
`ravel_maintain_compaction_deadline_abandoned_total`, under the reason of
the check that stopped it (none when publish stopped it), and one count
here when the bucket's next attempt is widened. Each widened unit's plan
line,
`compaction unit planned under a CPU share`, carries `cpu_share_reason`
`deadline_widening`, `cpu_share_cores` (the cores chosen), `share_cores`
(the share's), `share_estimate_secs` and `widened_estimate_secs` (the
estimates at each), and `deadline_fits`, which is `false` for a unit that
fit at no count and took the whole machine. A `share_route` unit's line
carries `share_cores`, `share_estimate_secs` and `deadline_fits`: `true`
when some count above the share would have fit, so the unit was held on
the share because it can take the route, and `false` when none would. A
unit that fits at a grant on the share, including one planned `share` at
`k = 1` on the route price, carries none of `share_cores`,
`share_estimate_secs`, `widened_estimate_secs` and `deadline_fits`. Every
admitted unit's line carries `estimate_secs` and `estimate_model`: for a
widened unit they are its widened estimate and `two_level`, and for a
`share_route` unit its share estimate and `route` when its `k = 1` grant
was priced by the route model. Every forced admit also logs the warn line
`compaction admitted a unit whose estimate passes the admission limit even
with the whole merge budget, because no other unit is running`: a unit
widened to the whole machine, and every `share_route` unit, `deadline_fits`
`true` or `false`. The warn line carries `estimate_model` and the worker
counts of that model, `spill_workers` and `range_workers` for `route`, and
`level1_workers` and `level2_workers` for `two_level`. A unit planned
`share` on the route price logs no warn line.

What the share does not bound:

- A worker count set by flag (`--maintain-level1-workers`,
  `--maintain-level2-workers`) runs as given.
- Encode tasks are sized per range worker, so a scatter unit with two range
  workers of two encode tasks each can have four encodes in flight beside
  its two workers. A level-2 range worker with one builder still encodes
  one closed part while the next fills.
- Part encodes run on the read CPU gate, whose permits
  (`--cpu-gate-read-permits`; unset, 2 on a server with 2 usable cores,
  otherwise `max(1, cores - 1)`) are shared with queries and fixed at
  startup, and the workers themselves run as tasks on the runtime ingest also
  uses. The share limits how much work a unit starts, not which threads run
  it: holding the gate to the share would hold queries to it too.

### Keeping the old default

Before this release a `--mode all` process never compacted, applied
retention, swept or scrubbed. `--disable-maintenance` keeps that behaviour:
set it on every `all` process of a deployment that runs a separate `--mode
maintain` tier, so that only that tier maintains, or on any `all` process
that should spend no CPU, memory or object-store requests on maintenance. It
is refused in every other mode, and `--maintain-key-file`,
`--background-migrate`, the scratch and scatter route flags
(`--maintain-scratch-dir`, `--no-maintain-scratch-dir`,
`--maintain-scratch-max-bytes`, `--maintain-rlog-scatter`,
`--no-maintain-rlog-scatter` and `--maintain-scatter-group-memory-bytes`),
`--maintain-metadata-read-concurrency` and the unit CPU flags
(`--maintain-unit-cpu-budget`, `--maintain-unit-cpu-idle-cores` and
`--maintain-unit-cpu-low-priority`) are refused with it, except
`--maintain-unit-cpu-low-priority=false`, which asks for what such a process
does anyway. Such a process creates no default scratch directory and sweeps
none.

### The default scratch directory

A process that runs the maintenance loop (`--mode maintain`, or `--mode all`
without `--disable-maintenance`) given neither `--maintain-scratch-dir` nor
`--no-maintain-scratch-dir` tries to write compaction scratch to local
temporary storage: `ravel-maintain-scratch-<pid>-<suffix>` under `TMPDIR`, or
`/tmp` when `TMPDIR` is unset, where the suffix is 16 random hex digits (64
bits). Another local user cannot practically guess the name to create it
first, and if anything is at the path anyway the process takes another name.
The process id is there for whoever reads the listing; no process decides by
it. Nothing durable is read from the directory, so
losing it loses no data: a unit whose scratch fails is retried from the
bucket's objects in object storage on a later pass.

- **Best effort.** The temporary directory is shared and may be read-only,
  missing or crowded, so the default never stops startup. When the
  directory cannot be created, verified, locked or capped as below, the
  process logs one warning, `maintenance: the default scratch directory
  cannot be used`, with the directory and the reason, and starts without a
  scratch directory: a unit that needs scratch is refused
  under `reason="geometry"`, as in earlier releases without
  `--maintain-scratch-dir`. A configured `--maintain-scratch-dir` stays
  strict: one that cannot be created stops startup.
- **Private.** The temporary directory must be a directory, and when group
  or other users may write to it, it must carry the sticky bit, so no other
  user can rename or remove an entry this user owns. The process creates the
  directory with mode `0700` under the name with `.staging` appended, using a
  create call that fails if anything already exists at the path, and never
  uses a path that already exists: it draws a fresh suffix and tries again.
  It then opens the new directory with `O_NOFOLLOW` and checks that it is
  owned by the process's effective uid with no group or other permission
  bits.
- **Owned for the life of the process.** Once the directory passes, and
  while it still has its `.staging` name, the process creates
  `ravel-scratch-owner.lock` inside it, again without following a symlink,
  takes that file's lock without waiting and holds it until it exits or
  replaces the directory. Only then does it rename the directory to its
  default name, with a rename that fails if anything is at that name, and
  check that the name still names the directory it locked. So a directory
  has a default name only while its owner holds its lock, or after its owner
  has released it by exiting or by replacing the directory. A name that already exists, a lock another process holds, or a
  directory removed or moved in between sends it to a fresh name, up to 8
  names in all (with a 100 ms pause after either of the last two), and then
  to the warning; the staging directory of a try that failed is removed. A
  process killed between creating its staging directory and renaming it
  leaves that directory, holding at most an empty lock file, until you
  remove it.
- **Not created again, not trusted once changed.** The process records the
  directory's device and inode. Compaction does not create the default
  directory: before a unit writes anything under it, the unit opens the path
  without following a symlink and checks that it is still that directory,
  owned by this user with no group or other permission bits, creates its own
  subdirectory through that descriptor, and checks the path again once the
  subdirectory is open. One race remains: a directory removed between the
  unit creating its subdirectory and the scratch store opening it is created
  again, empty and with the process umask, by the store; the last check
  refuses that unit and removes its subdirectory, and the empty directory
  stays (no sweep removes it, since it has no owner lock file) until you
  remove it. When the path is missing (an
  age-based temporary-file cleaner such as `systemd-tmpfiles` removing an
  idle directory is the ordinary cause), names another directory, is a
  symlink, or has been opened to other users, the unit is refused under
  `ravel_maintain_compaction_refused_total{reason="scratch_root_changed"}`,
  with a warning naming what was found, and the unit writes nothing under
  the path. That refusal is not a failure of the pass, and the bucket is tried
  again on the next pass. Before that next pass the process creates a fresh
  default directory by the rules above and logs one warning, `maintenance:
  the default scratch directory is no longer the directory this process
  created, so it established a fresh one`, with the old directory
  (`previous`), what was found (`found`) and the new directory (`dir`). It
  establishes at most one directory per pass, so a removed directory costs
  the units that needed scratch in the pass that found it, not scratch for
  the rest of the process's life. When no fresh directory can be created,
  the process logs one warning with the reason and runs without a scratch
  directory from then on, as at startup.
- **Capped.** Without `--maintain-scratch-max-bytes`, the cap is half the
  bytes available to this user on the directory's filesystem at startup:
  `statvfs` `f_bavail` times `f_frsize`, divided by 2 and rounded down, read
  after the stale-directory sweep below. The startup line `maintenance:
  scratch directory resolved`, logged once, carries the directory (`dir`),
  the cap (`max_bytes`), the bytes available it was derived from
  (`available_bytes`) and `max_bytes_source`. The figure is fixed at startup,
  and a fresh directory established later keeps it; the admission also
  reads the filesystem's free bytes on every unit, so a disk that fills later
  still refuses units. When half the available bytes is zero, the process
  warns and runs without a scratch directory. A given
  `--maintain-scratch-max-bytes` replaces the default cap, and a configured
  directory has no cap unless the flag is given.
- **In a container without a volume**, `/tmp` is on the container's writable
  layer, which is the node's disk. Under Kubernetes it counts against the
  pod's `ephemeral-storage`, and a pod over its limit is evicted. The default
  cap is half of the node filesystem's available bytes, not of what the limit
  leaves, so on such a pod set `--maintain-scratch-max-bytes` below the
  limit, or mount an `emptyDir` with a size limit and pass it as
  `--maintain-scratch-dir`. With a read-only root filesystem the default
  cannot be created and the process runs without a scratch directory. Where
  `/tmp` is a `tmpfs`, scratch takes memory.
- **When the directory is small**, the scratch refusals bound what it takes.
  The scatter route admits a unit only when 3 times its stored input bytes
  is free (under the cap), and otherwise refuses it as `scratch_headroom`; a
  write past that need or past the cap is refused as `scratch_need` or
  `scratch_cap`. Each refusal gives the scratch back and lets the two-level
  merge build the unit at its own 1.3 times. A unit the two-level merge
  cannot admit either is refused under
  `ravel_maintain_compaction_refused_total{reason="scratch_headroom"}`, and
  its bucket stays uncompacted and queryable.
- **A restarted process** gets a new directory, and once its own directory
  is secured it removes the directories earlier processes left. It looks only
  at entries in the temporary directory named exactly
  `ravel-maintain-scratch-<pid>-<suffix>`, with the id in decimal digits, a
  dash and 16 lowercase hex digits, and nothing after them. It opens each
  without following a symlink and leaves one that is not a directory, and
  the one directory it established itself (the same device and inode),
  without opening anything inside them; it skips one that another user owns.
  For every other entry the owner lock decides, whatever process id the name
  carries. A restarted container usually runs under the process id its
  previous run had, often 1, and an unrelated live process can have taken a
  dead owner's id, so the id is no guide: a restarted container whose
  temporary directory survived the restart reclaims its previous run's
  directory, crashed units' scratch included. The process
  opens the entry's `ravel-scratch-owner.lock` without following a symlink
  and never creates it: an entry with no owner lock file is skipped, because
  a directory gets its default name only with that file in it, so such an
  entry was not made that way. Such an entry stays until someone removes it
  by hand. It removes an entry only while holding that lock, taken without
  waiting, and only when the path still names the directory it opened; an
  entry whose lock is held is skipped. A process starting at the same moment
  is safe: it takes its lock while its directory still has the `.staging`
  name, which the sweep never looks at, and gives the directory its default
  name only after, so the sweep never meets a directory whose owner has yet
  to lock it. The startup line `maintenance:
  reclaimed stale default scratch directories` gives the count removed
  (`removed`), the directories removed (`removed_dirs`), the bytes their
  files held (`removed_bytes`) and the directories skipped with the reason
  (`skipped`, `skipped_dirs`). The sweep
  runs only when the default directory is in use: with
  `--maintain-scratch-dir` or `--no-maintain-scratch-dir` the process sweeps
  nothing, and leftover unit directories in a configured directory are
  removed when the first merge takes its lock.

## Catalog fold and verify

The fold lowers query cost. It is not a durability mechanism. Resolve always
falls back to a direct listing of commit records, so a fold that never runs,
crashes or falls behind never loses or hides data. Queries then pay listing
cost over a wider window.

Two cases list commit records per bucket on every query:

- The open window above the fold watermark, bounded by `max_ingest_lag`
  (default 2h<!-- pin: server:--max-ingest-lag -->).
- Any tenant with folding disabled or not yet caught up.

That listing path does not scale past roughly 10,000 commit records in one
bucket. A tenant whose fold stalls behind a heavy load sees the cost first at
query time.

### Which processes fold

| Mode | Scheduled fold | On-demand `POST /api/v1/admin/fold` |
|---|---|---|
| `maintain` | Yes, for the `(tenant, signal)` pairs it owns | No. It serves no query surface. |
| `all` | Yes. For every pair, its live set being itself, unless it runs the maintenance loop under a `--maintain-key-file` other maintaining processes share; then for the pairs it owns. | Yes |
| `query` | No | Yes |
| `gateway` | No | No. It cannot fold by any route. |

A deployment with neither a `maintain` nor an `all` process never folds on a
timer. Its catalog stays unsealed until someone calls the on-demand route. Run
at least one `maintain` or `all` process.

A `maintain` process folds only the `(tenant, signal)` pairs that it owns. It
uses the same rendezvous hash and the same heartbeat live set that distribute
maintenance units.

- Scaling `maintain` from one replica to N divides the fold work N ways. It
  does not run N full copies.
- A non-owner issues no request for a pair that it does not own. The ownership
  test is pure computation over the tenant listing. It runs before every
  per-tenant read, including that pair's `t/<hash>/config` lifecycle record
  and its `HEAD` peek.
- A tick makes one request that no owned pair accounts for: the single
  delimited listing of `t/` that finds the tenants.
- Ownership is evaluated per tick. A replica that leaves the fleet hands its
  pairs to the survivors with no operator action.

At the defaults, the handover bound is 570 s <!-- pin-allow: derived: 3 x 60 s + 60 s + 330 s, the sum of the table below --> (9 min 30 s). The liveness window
alone bounds when the departure becomes visible. It does not bound when the
pairs are folded again. Three terms add up, and each is the worst case of the
one before it:

| Term | Default | Seconds |
|---|---|---|
| Liveness window, `liveness_factor * heartbeat_interval` | 3 x 60 s <!-- pin-allow: derived: ravel_fleet::worker_set::DEFAULT_LIVENESS_FACTOR x DEFAULT_HEARTBEAT_INTERVAL --> | 180 |
| The survivor's next heartbeat tick, which is when it re-lists and recomputes the live set | 60 s <!-- pin: const:fleet.heartbeat_interval --> | 60 |
| The survivor's next fold tick, `--fold-interval-secs` plus up to 10% jitter | 300 s <!-- pin: server:--fold-interval-secs --> + 30 s | 330 |
| **Sum** | <!-- pin-allow: derived: the sum of the rows above --> | **570** |

This is the bound after a crash. A replica that stops on purpose and writes its
drained record leaves the live set at the survivor's next heartbeat tick, so the
first term is 0 and the bound is 390 s.

570 s bounds the survivor's first fold tick over the pair. The re-fold lands
within 630 s (10 min 30 s) of departure in every case, ignoring clock skew
between replicas:

- If the departed replica folded the pair just before it left, the pair's
  `HEAD` stays younger than `--fold-interval-secs` for 300 s after departure.
  A survivor tick inside that span skips the pair as already fresh.
- The survivor's next fold tick is at most 330 s (300 s plus 10% jitter) after
  the skipped tick. The re-fold therefore lands within 300 + 330 = 630 s.
- A survivor tick at or after the 300 s mark folds the pair on that tick,
  inside the 570 s.
- A fold earlier than just before departure only moves the 300 s mark earlier.

Neither figure is a durability bound. An unfolded pair costs query listing and
nothing else. A shorter `--fold-interval-secs` shortens the third term
proportionally. The heartbeat interval and the liveness factor carry no flag
and are always the defaults above.

Two flags configure the scheduled fold and nothing else:

- `--disable-fold` turns the scheduled task off.
- `--fold-interval-secs` (default 300<!-- pin: server:--fold-interval-secs -->) controls only how often the task wakes
  to check for newly sealed hours. It has no bearing on when an hour becomes
  eligible to seal.

A `gateway` or `query` process refuses to start when either flag is passed
explicitly. The error names the flag and the mode.

If you disable the fold, change your alerts:

- The fold-liveness gauge
  (`ravel_catalog_fold_last_success_timestamp_seconds`) never advances past
  its `0` sentinel, because no fold stamps it. The `RavelCatalogFoldStalled`
  alert in the observability guide then pages about ten minutes after start.
- The page is consistent with the unsealed span growing. If you run a fleet
  with the fold intentionally off, drop that alert for that fleet.
- A fleet with no scheduled-fold process renders that gauge nowhere, and the
  alert's `absent()` arm fires.
- Such a fleet can still render `ravel_catalog_fold_cycles_total` and
  `ravel_catalog_fold_failures_total`. A `query` process reports both for the
  on-demand route.

### The seal margin, and why it matters

A fold seals an hour only once:

```
now >= hour_end + max_flush_lifetime + clock_skew_allowance + fold_safety_margin
```

The defaults are 1h<!-- pin: const:max_flush_lifetime -->, 5m <!-- pin: const:clock_skew_allowance --> and 15m<!-- pin: const:fold.safety_margin -->, so 1h20m in total. The three margins give
every writer's flush for that hour time to land before the fold treats the
hour as closed.

If you widen `max_flush_lifetime`, review `fold_safety_margin` at the same
time. Do the same if you widen the tolerated wall-clock skew between writers
and the fold. If you do not, the clock-skew divergence that
[routine verification](#routine-verification) detects becomes reachable.

### Fold after writers exit

After a bulk load whose loader process has exited, you can fold the loaded
hours without the 1h20m wait:

```sh
ravel-cli catalog fold --tenant <name> --shards <n> --signal <signal> \
  --max-flush-lifetime 0s
```

**Do not use this command while a writer for that tenant is live.** A commit
record published into a bucket that this fold sealed early is picked up by a
later fold only until that fold's own seal margin passes the hour; after that
it is not picked up, because the reconcile window re-lists hours below the
watermark but skips a bucket holding only level-0 commit records.
The repair is the HEAD-deletion rebuild in
[troubleshooting](troubleshooting.md#queries-are-missing-recently-written-data).

The margin exists for writers that still run. After the loader exits, nothing
can publish into those hours. Until the fold covers them, every query pays one
commit-record read per segment.

The command drops only the flush-lifetime term. The clock-skew allowance and
the fold safety margin still apply, a 20 minute margin, so the hour that is
being written is still not sealed. The report's `seal_margin` line shows the
sum that the run used.

To seal that hour as well, assert that every writer has stopped:

```sh
ravel-cli catalog fold --tenant <name> --shards <n> --signal <signal> \
  --writers-stopped
```

`--writers-stopped` seals through the hour the fold runs in and every earlier
one, without moving the fold's clock, and the report's `seal_through_hour` line
names that hour. The same warning applies, to the current hour too. A logs
load can do this itself: `ravel-cli load --fold-after-load` folds once the load
succeeds, sealing through the latest ingest hour it wrote, and prints the
result in its summary. It refuses to start when the logs HEAD has already
sealed the current hour, since every object written into the sealed hour would
then be invisible to queries without a commit token. Seal after compacting, not before: a later fold
in the same hour has nothing left to seal, so it does not pick up compaction
records published into the sealed hours. The watermark advances only once the
natural seal margin passes the next hour, or on another `--writers-stopped`
fold (or `--fold-after-load` load) run in a later hour. See
[Sealed hours](../../catalog-and-mvcc.md#sealed-hours).

### Fold with a retention window

A fold by hand applies a retention window only when the tenant's durable
config record carries one. To give it the deployment default that the
maintain pods run with, pass the same value as their `--retention-default`:

```sh
ravel-cli catalog fold --tenant <name> --shards <n> --signal <signal> \
  --retention-default 30d
```

The tenant's own window still wins when its record sets one. With a window,
the fold's frontier reconcile also re-lists the snapshot-named hours at or
approaching the retention frontier, so it observes retention tombstones in
hours far outside the fixed reconcile window and drops their entries from
HEAD. The report's `frontier_hours_reconciled` line counts those hours.
Without a window, a tenant whose record sets none gets no frontier reconcile.
The flag takes a humantime duration and refuses `0`.

### Refold named hours

A fold that advances the watermark lists the hours from 26 hours <!-- pin: const:fold.reconcile_window_hours --> below the
previous watermark (its reconcile window) through the new one. Three things
reach an older hour: a rebuild derives every hour; ravel-server's scheduled
fold re-lists the hours its maintain loop queues for it, from two senders,
the superseded-input sweep and the erasure pass (the hours whose HEAD entries
hold back a pending erasure request's `.done`, and those that keep a completed
request's `.dreq`); and, with a retention window, the retention
frontier pass lists the snapshot-named hours near the retention frontier. A
compaction or rewrite published into an older hour none of those reach stays
unseen: HEAD keeps naming the superseded inputs, the superseded-input sweep
keeps them, and an erasure request with a rewrite there does not complete.
When no process runs the scheduled fold for the tenant, the maintain process
logs the erasure pass's hours in up to two WARN lines containing
`no refold route`, one for a pending request's `.done`
(`erasure completion blocked by catalog HEAD entries`) and one for a completed
request's `.dreq` (`a completed erasure request's .dreq is kept`); those,
and any hours a compaction left unseen, are the hours to name on a
fold by hand, as an inclusive range of ingest-hour buckets (hours since the
Unix epoch, the unit `maintain compact-tenant --from-hour` takes):

```sh
ravel-cli catalog fold --tenant <name> --shards <n> --signal <signal> \
  --refold-from-hour 491000 --refold-to-hour 491023
```

The fold's re-fold pass re-lists each requested hour that a snapshot entry
names and that the fold does not list anyway. It takes at most 168 hours <!-- pin: const:fold.refold_max_hours --> per
fold and remembers nothing between folds, so a range of more than 168 hours
is refused before the store is read: split it into runs of at most 168
hours. A reversed range, or one ending after the current hour, is refused the
same way.

The report adds five lines after `refold_hours_reconciled`, and `--json` the
same five keys. Every requested hour counts in exactly one of the last four:

- `refold_hours_asked`: the hours in the range.
- `refold_hours_relisted`: the requested hours this fold re-listed. On a
  first fold or a rebuild, every one at or below `watermark_hour`. On a fold
  that advances the watermark, those its re-fold pass re-listed plus every one
  in its reconcile window or above it through the new watermark, which that
  fold lists anyway, even an hour no snapshot entry names. On any other fold,
  those its re-fold pass re-listed. Nothing more to do.
- `refold_hours_not_named`: on a fold that advances the watermark, the
  requested hours below its reconcile window that no snapshot entry names.
  When `frontier_hours_reconciled` is above 0 it also counts requested hours
  the retention frontier pass listed, which are re-listed already. Nothing to
  do.
- `refold_hours_unsealed`: the requested hours above `watermark_hour`, which
  the seal margin has not passed. Run the same command again once the seal
  margin passes them.
- `refold_hours_not_advanced`: on a fold that does not advance the watermark,
  every requested hour at or below `watermark_hour` its re-fold pass did not
  re-list: the hours an earlier `--writers-stopped` fold holds open, which
  that pass leaves out, and the hours no snapshot entry names, which such a
  fold cannot tell apart from held ones. Such a fold runs the pass over every
  other requested hour. It loads the whole snapshot to do so, lists one
  bucket per shard of each hour it re-lists, and writes a HEAD at the same
  watermark only when that changes the snapshot. A requested sealed hour no
  entry names therefore exits 3 on such a fold. A later run whose fold
  advances the watermark counts that hour in `refold_hours_relisted` when it
  lies in that fold's reconcile window and in `refold_hours_not_named` below
  it, and neither exits 3. Run the same command again
  once its fold can advance the watermark: normally within the hour, when
  the next hour seals; after a `--writers-stopped` fold, once the seal margin
  passes the watermark that fold raised.

When `refold_hours_unsealed` or `refold_hours_not_advanced` is above 0 the
command prints the report, then an error naming the tenant, the signal and
each of the last three figures that is above 0, with its action, and exits 3. The fold itself succeeded
and HEAD is published. When every requested hour is re-listed or not named it
exits 0. Any other failure exits 1, and a usage error 2.

### The fold under the format write policy

On a keyed bucket (`--tenant-hash-key-file`), the server's scheduled and
on-demand folds follow the `sys/compat` write policy. Before a fold cycle
starts, it checks every catalog family it writes: `catalog-head`, `csnap`,
`npost`, `cstat` and `kidx`. A family's active version is a ceiling. The
check is made against the highest version this build's fold of the signal can
write for the family (for `kidx` that is 2 on every signal), and a HEAD
whose content needs less still carries the lower version. A store with no
record folds as it did before the policy.
The cycle is refused and writes nothing when one of these holds:

- a family it writes is active below that highest version
- the record names a version this build does not read
- the process's last successful read of `sys/compat` is 10 minutes old or
  more, or no read has succeeded and the view is not blind: a GET of
  `sys/compat` has returned an object, or the latest failed read was not an
  `AccessDenied`
- the record is missing after an activation

The refusal is logged with the family and counted in
`ravel_compat_publish_refused_total{family}`. Queries keep resolving through
the commit-record listing until a build that writes the active version folds.
`ravel-cli catalog fold` installs no policy and writes what this build
writes.

### Routine verification

```sh
ravel-cli catalog verify --tenant <name> --signal <signal>
```

`catalog verify` re-lists every sealed commit record for one signal and diffs
the list against that signal's snapshot. It prints counts of entries missing
from the snapshot or mismatched against it, and exits nonzero on any
divergence. It only lists and compares and never mutates, so you can run it
at any time against a live tenant.

Run it on a schedule, and after you deploy or reconfigure seal margins. It
catches a clock-skew divergence before a query does.

Run it once per signal that the tenant writes. A tenant's logs snapshot is a
separate object from its metrics snapshot, and `--signal` defaults to metrics.
On a logs-only tenant the default invocation reports "nothing to verify".

The same rule applies to a fold by hand. The background fold task covers all
three signals, but `ravel-cli catalog fold` folds the one signal that
`--signal` names. Folding metrics on a logs-only tenant reports an entry count
of zero and publishes an empty metrics HEAD.

## Compaction

The compactor rewrites the many small L0 segments of a sealed ingest-hour
bucket into a handful of large L1 segments. Object count per hour drops from
thousands to a handful, and every query over that hour pays proportionally
fewer requests.

- A bucket is sealed at its end plus `max_flush_lifetime` and
  `clock_skew_allowance`. After that, no further commit can appear.
- The compactor publishes one compaction record that names the L0 inputs it
  superseded.
- It never deduplicates. Before it publishes, it checks that the L1 outputs
  hold the same number of records as the L0 inputs. A query over the L1 output
  therefore returns the same rows as a query over the L0 inputs.
- Metrics, logs and spans go through the same code.

To compact by hand, one bucket or one whole tenant and signal:

```sh
ravel-cli maintain compact-bucket --tenant <t> --signal <metrics|logs|spans> \
  --shard <n> --hour <n> [--dry-run] [--no-claim] \
  [--scratch-dir <path>] [--scratch-max-bytes <n>] [--level1-workers <n>]

ravel-cli maintain compact-tenant --tenant <t> --signal <metrics|logs|spans> \
  [--shards <n>] [--from-hour <n>] [--to-hour <n>] [--bucket-concurrency <n>] \
  [--merge-cursor-budget-bytes <n>] [--dry-run] [--no-claim] \
  [--scratch-dir <path>] [--scratch-max-bytes <n>] [--level1-workers <n>]
```

Reports go to stdout and log lines go to stderr. With `RUST_LOG` unset,
`ravel-cli` logs warnings from every crate plus the compactor's info lines,
such as the RLOG merge's `rlog merge read mode` line. A set `RUST_LOG`
replaces that default entirely, and `RUST_LOG=off` silences it.

Under per-role storage credentials, run both with the Maintain credential, not
Admin. They take compaction claims and write L1 segments and compaction
records, which only the Maintain policy grants (see
[the Admin credential](deployment.md#the-admin-credential)).

`compact-tenant` discovers the hours itself:

- It walks each shard's ingest hours in ascending order and stops at the first
  unsealed one, because every later hour is unsealed too.
- It streams one line per bucket as each completes. Then it prints a summary:
  the compacted, already-compacted, rewrite-present, not-sealed,
  below-minimum, tombstoned, claim-skipped, claim-cancelled,
  held-out-of-window, geometry-unsupported and held-reader-bound counts,
  segments written, part PUT retries, wall time, the failure count and the
  concurrency it used.
- An L1 segment PUT that fails with a retryable store error, such as a
  connection the store reset, is retried in place: at most 3 <!-- pin: const:compact.part_put_attempts --> attempts per
  segment, 100 ms and then 400 ms apart, before the bucket fails. Each
  `outcome=Compacted` and `outcome=Failed` line ends with
  `part_put_retries=<n>`, the bucket's retry attempts (one per retry, not one
  per segment), and the summary prints their sum over every bucket as
  `part_put_retries: <n>` after the segments line. Each retry also logs a
  `part PUT failed retryably; retrying` warning with the key and the error,
  and each bucket's per-phase request line (`part_put_requests` and the rest)
  carries the same `part_put_retries`. A nonzero count on a clean run means the
  store or the network failed transiently and the retry absorbed it. A bucket
  whose segment PUT still fails after a retry fails with `part PUT of <key>
  failed after <n> attempts: <error>`, and a rerun reuses the segments it
  already wrote.
- A bucket whose compaction errors does not abort its siblings. The walk
  completes and prints each failed bucket's own outcome line. Then it exits
  nonzero with an aggregate that names how many failed and how many succeeded.
- A clean run exits zero. A not-sealed bucket is a reported outcome and not a
  failure.
- A bucket the compactor refused and held is not a failure either. A bucket
  with one series over a segment's reader bound
  ([below](#l1-segment-size)) prints `outcome=HeldReaderBound
  series_id=<id> quantity="<quantity>" count=<n> bound=<n>` and counts on the
  `held_reader_bound` line. A log bucket whose merge was refused for its part
  index prints `outcome=PartIndexRefused refusal=<kind> error=<text>`, where
  the kind is `part_key_space` or `part_range_window`, and counts on the
  `geometry_unsupported` line. Both count among the buckets that succeeded,
  and neither makes the run exit nonzero. The same build refuses a
  reader-bound bucket again, so a nonzero exit for it would fail every rerun
  with nothing to fix. A part-index refusal seen under a non-default
  `--range-records` can compact on a rerun at the default.
- With no `--shards` and no provisioning record, `compact-tenant` refuses and
  names the tenant. With both, the two must agree.

`--bucket-concurrency N` runs up to N buckets at once and is refused at 0.
`--bucket-concurrency 1`, the default, is the fully sequential walk. Without
`--merge-cursor-budget-bytes`, each concurrent bucket gets a per-bucket share
of the 20 GiB <!-- pin: const:compact.merge_cursor_budget --> default merge cursor budget, the budget divided by N, and that
share is also the bucket's resident ceiling. The memory envelope of an
N-bucket run therefore stays inside one host. A merge that no longer fits its
budget fails closed with a typed `MergeCursorBudgetExceeded` error and does
not grow past it. At N = 3 the share is 7,158,278,826 bytes. On one measured
run at N = 3, five of the eight buckets of a one billion row tenant failed
closed this way, needing 7,161,308,010 to 7,167,732,927 bytes each (the
measured run of 2026-12-15 on the one billion row corpus).

`--merge-cursor-budget-bytes B` sets each bucket's merge cursor budget and
resident ceiling to B. B is per bucket and never divided by
`--bucket-concurrency`, so N buckets at once may hold N times B. The log part
target derivation deducts N times B from the host's memory, so a large B
makes log parts smaller (see
[L1 segment size](#l1-segment-size) below). B is refused at
0, and when N times B exceeds the host's memory less the overhead reserve;
both refusals come before any store request, including the tenancy read and
the key-epoch bootstrap `--tenant-kms-config` adds. When the host memory cannot be read, the
host check is skipped and only 0 is refused. The report prints the value each bucket runs
with on one line, after `input_read_concurrency`:

```text
merge_cursor_budget_bytes: 8700000000 (flag, per bucket)
merge_cursor_budget_bytes: 7158278826 (default 21474836480 / 3)
```

The first is `--merge-cursor-budget-bytes 8700000000`; the second is the
default at `--bucket-concurrency 3`<!-- pin-allow: example value: --bucket-concurrency of the example -->, with the flag unset.

**`--max-flush-lifetime` on either command is a safety override, not a tuning
knob.** Use it only for a tenant known to be quiescent, such as one whose bulk
load has finished. It is unsafe below the ingest path's real flush lifetime. A
bucket that a writer still flushes into can then be sealed and compacted, and
the compaction misses that writer's later-published object.

- The flag overrides the compactor's flush lifetime for that invocation. It
  has the same humantime grammar as the server flag (`30m`, `1h5m`, `0s`).
- A bucket is sealed only once
  `now >= hour_end + max_flush_lifetime + clock_skew_allowance`. A freshly
  finished load therefore waits over an hour before its final hours can be
  compacted. A lower value seals them at once.
- With the late-commit fence on, the default, a value other than `1h` <!-- pin: cli:maintain compact-bucket:--max-flush-lifetime --> <!-- pin: cli:maintain compact-tenant:--max-flush-lifetime --> is
  refused, because it moves the fence's cutoff away from the one every other
  maintainer uses. Pass `--late-commit-fence off` with it; see
  [Commit records that land after the seal](#commit-records-that-land-after-the-seal)
  for what that requires first.

### Two-level merge scratch

A logs bucket with many inputs can need the two-level RLOG merge, which writes level-1 runs to a local scratch directory. Both commands take the
same five flags as `ravel-server`'s `--maintain-scratch-dir`,
`--maintain-scratch-max-bytes`, `--maintain-level1-workers`,
`--maintain-level2-workers` and `--maintain-run-block-records`. For sizing, see
[Compaction scratch](configuration.md#compaction-scratch).

| Flag | Meaning |
|---|---|
| `--scratch-dir <path>` | Directory the level-1 runs go under. It is a cache: nothing durable is read from it, and each unit's subdirectory is wiped when the unit ends. The first two-level merge locks `ravel-scratch.lock` in it and removes the unit subdirectories a dead process left; other files are kept and count against `--scratch-max-bytes`. A directory another process holds is refused as `ScratchLocked`; a unit is admitted only when about 1.3 times its input bytes is free, and is otherwise refused as `ScratchHeadroom`. `compact-tenant` merges `--bucket-concurrency` buckets through the one directory at once, so size it there at about 1.3 times the summed input bytes of that many of the largest buckets. Omitted, a bucket whose cursor merge would decode more than 16 <!-- pin: const:compact.max_cursor_decode_amplification --> rows per input record is refused as `GeometryUnsupported`. |
| `--scratch-max-bytes <n>` | Cap on the bytes the directory may hold. A unit is admitted against the smaller of the volume's free bytes and the cap less the bytes already there. Omitted, the volume's free bytes alone decide. |
| `--level1-workers <n>` | Level-1 groups of one bucket merged at once, each under its share of the unit's memory ceiling. Omitted, it is derived per bucket, jointly with the level-2 count, from the bucket's share of the usable cores. The share is the usable cores divided by `compact-tenant`'s `--bucket-concurrency` (1 for `compact-bucket`), at least 1, so 8 buckets at once on 16 cores derive their workers from 2 cores each. |
| `--level2-workers <n>` | Level-2 range workers of one bucket: the merged stream order is cut into ranges, each closed at the first stream end at which it holds 2,500,000 records (the last may hold fewer), and each worker merges its own contiguous share of them into its own parts. Omitted, it is derived jointly with `--level1-workers`. Never more workers run than the bucket has ranges, and a count whose level-2 read side does not fit the unit's memory ceiling is refused. The count does not change where parts are cut. |
| `--run-block-records <n>` | Records per block of a level-1 run, 1,024 by default. It changes the runs' blocks, and so what level 2 reads and holds per run. |

By default `W1` (level-1 workers) and `W2` (level-2 workers) are derived
together: of the level-1 counts up to the bucket's core share, the one whose
pair scores the smallest `1/W1 + 1/W2` is kept, ties to the smaller `W1`.
Leave both flags unset in normal operation. Set
`--level1-workers` or `--level2-workers` to pin a count for a measurement or
to compare runs, and `--run-block-records` only to measure level 2's read
cost against the run block size.

A zero value, or `--scratch-max-bytes`, `--level1-workers`,
`--level2-workers` or `--run-block-records` without `--scratch-dir`, is
refused before any store request. A bucket that went through the two-level
merge adds a `two_level: level1_groups=<n> level1_workers=<n>
level2_workers=<n> level2_ranges=<n>` line after `outcome: Compacted` in the
`compact-bucket` report; `compact-tenant` appends the same four figures to
that bucket's line. The worker counts are the ones the merge ran with, after
any cap, not the flags' values, and `level2_ranges` is the number of ranges
level 2 cut. A refused bucket's outcome names the reason.

### One-pass scatter route (on by default in ravel-server)

The two-level merge decodes and encodes every row twice, once per level. The
scatter route builds the same unit in one pass instead. It decodes each input
once into local extents in the scratch directory, then encodes each published
segment once from them, in the order the two-level merge emits the same rows.
At the same settings it publishes the same segment keys and bytes and the
same compaction record as the two-level merge.

The route is on by default in a `ravel-server` process that runs the
maintenance loop (`--mode maintain`, or `--mode all` without
`--disable-maintenance`), which also has a scratch directory by default
([The default scratch directory](#the-default-scratch-directory)).
`--no-maintain-rlog-scatter` turns it off and `--maintain-rlog-scatter` turns
it on; the later of the two wins. `ravel-cli maintain compact-bucket` and
`compact-tenant` keep it off, and no `ravel-cli` flag turns it on. When it is
on, only a compaction unit that would otherwise take the two-level merge
reaches it: a unit that merges in one pass keeps that merge unless the
compactor setting `rlog_scatter_min_unit_rows` is set (see **Fallback**
below), and rewrites and erasure rewrites never reach the route. It uses the
two-level merge's scratch directory, lock and admission. A unit is admitted
only when 3 times its stored input bytes is free (the compactor setting
`rlog_scatter_scratch_need_percent`, 300 by default; no flag sets it), and
every extent write is charged, cumulatively, against that need and against
`--maintain-scratch-max-bytes` when set. The two-level merge keeps its own
need of 1.3 times.

`--no-maintain-rlog-scatter` alone keeps the scatter route off but not the
rest of the earlier behaviour: the two-level merge still writes to a scratch
directory, the default one when `--maintain-scratch-dir` is not given, and
builds a unit that earlier releases refused under `reason="geometry"` for
want of a directory. To restore the earlier releases' behaviour in full, pass
both `--no-maintain-rlog-scatter` and `--no-maintain-scratch-dir`.

**Fallback.** The route refuses a unit it cannot build exactly, and the
two-level merge then builds the whole unit as if the route were off. A unit is
never split between the two. Before the two-level merge starts, the route
closes its scratch unit: it removes its extents and gives back its
reservation, so the two-level merge is admitted against the same free space
it would have had with the route off. A unit directory the route fails to
remove stays counted until the next process to lock the directory reclaims
it. Every refusal comes before the route's first segment PUT. A refusal
logs one info line, `scatter route refused the unit; the two-level merge
builds it`, with the bucket, `reason`, `detail`, `rows_read`, `unit_rows` and
`fallback`. `rows_read` is absent when the spill stopped partway. `fallback`
names the merge that then builds the unit, and the message names the same one:

- `two_level`: the two-level merge. This is the value for every unit when the
  compactor setting `rlog_scatter_min_unit_rows` is unset, as it is by default.
- `single_level`: the single-level merge. That setting sends the route some
  units the single-level merge would build, and such a unit goes back to that
  merge when the route refuses it. No flag sets it and no binary does.

An error that is not a refusal fails the run exactly as a two-level merge
error would, and does not fall back: a store error, a scratch I/O error, or a
deadline check that abandons the run. A spill whose row total differs from the
inputs' footers is such an error, not a refusal.

| `reason` | When |
|---|---|
| `sort_descriptor` | An input carries a sort descriptor. |
| `stored_target_below_memory` | The stored-size segment target is below the memory split target, where the row path closes segments on an exact-encode probe the route does not reproduce. |
| `range_cut_off` | The merge does not cut its output into ranges. |
| `no_scratch_dir` | No scratch directory is configured. The bucket is then refused as with the route off. |
| `scratch_headroom` | Admission found less free than the unit's need. |
| `scratch_need` | An extent write would take the route's writes past the unit's need. |
| `scratch_cap` | An extent write would take the directory past `--maintain-scratch-max-bytes`. |
| `column_overflow` | A gathered row carries a residual attribute with no column in its input object. |
| `column_pairs` | The unit holds more distinct dynamic column `(name, type)` pairs than the writer's column cap. |
| `carry_over_budget` | A stream would carry more than the window budget into its next window. |
| `worker_memory` | One worker of the spill or the build does not fit the merge's resident ceiling, or a configured `level2_workers` count does not. With the [count-index build](#activating-the-count-index-didx) on, the count-index builder budget (160 MiB) is taken out of that ceiling before the build's workers are sized. `detail` names the stage, the workers and the bytes they need. |
| `estimate_over_lifetime` | With unit admission on, the elapsed time plus the route's own estimate (`rows * 13.1 / min(spill workers, share) + rows * 7.6 / min(range workers, share)` microseconds, the route model of the deadline section below), at the route's spill and range worker counts, passes `max_compaction_lifetime`. Under `--maintain-unit-cpu-budget` the estimate is that section's budgeted model, `rows * 13.1 / min(spill workers, share) + rows * 20.1 / share` microseconds. `detail` names the worker counts and both times in milliseconds. |

The spill writes one fragment per stream per group of inputs, so a unit whose
groups each hold one or two inputs can write well past its stored bytes. On
the test fixtures it wrote 2 to 3 times. Measured on 2026-12-07 with zstd
scratch pieces: a real shard-hour of the logs benchmark (117.5 million
records) wrote 1.62 times its stored bytes and a synthetic bucket of the same
width 3.3 times. Scratch pieces are lz4 now, which are larger: the synthetic
bucket wrote 5.2 times. Measured on 2026-12-14 with lz4 pieces at 256 MiB
group memory, the default then, 14 <!-- pin-allow: historical: measured units at a past default --> real shard-hour units of 65 to 145 million
rows each wrote 1.985 to 2.015 times their stored bytes
(`benchmarks/rlog-compaction/scatter-scratch-def6-2026-12-14.md`). The default need
of 3 <!-- pin: const:compact.scatter_scratch_need_ratio --> times admits the real-hour shape with margin; a unit that writes past it,
such as the synthetic bucket, is refused as `scratch_need` and built by the
two-level merge.

**Why the worker count is bounded by memory.** When a range worker's share
of the unit's memory is smaller than what its segments reserve, the window
budget falls to 1 byte. Measured on 2026-12-07, before the sizing below,
with one range worker per core: a real shard-hour with 32 workers was
refused as `carry_over_budget` after its spill had run, and a synthetic
bucket with 16 workers was built at a peak tracked memory of 2.4 times the
unit's ceiling. With 8 workers and the same memory the route built
the real shard-hour in 1,256 windows.

**Workers and memory.** The route sizes its workers from the unit's core
share and the merge's resident ceiling `U` before it reserves scratch. The
spill runs the largest number of workers, up to the core share, whose group
memory, or the largest input's decode estimate when that is larger, fits `U`
between them. For a unit on the low-priority pool
(`--maintain-unit-cpu-low-priority`, below) the limit is one more than the
physical cores under the process's affinity mask, counted up to the usable
cores, where that is above the core share. The build gives each range worker an equal share `U / W`.
With the count-index build on, the count-index builder budget (160 MiB) is
taken out of `U` before that division, and the range workers' index builders
share it equally.
A quarter of that share is kept for the ordering window, and the rest must
hold at least two segments at the memory split target: one being filled and
one being encoded. The encode tasks per worker are the segments that rest
holds, up to the core share, and the window budget is the share less two
segments or the encode tasks' segments, whichever is more. `W` is the core
share when that fits, and otherwise falls to the largest count that does,
down to one. A worker needs `8/3` times the memory split target:
715,827,883 bytes at a 256 MiB target, and 3,093,824,854 bytes at the
1,160,184,320-byte target of the measured shard-hour run. A configured
`level2_workers` count is used as given. When one worker cannot fit, or the configured count does not, the
route refuses the unit as `worker_memory` before the spill. The `scatter
route built the unit` line reports the plan: `spill_workers`,
`group_memory_bytes`, `range_workers`, `encode_tasks`, `window_budget_bytes`
and `worker_share_bytes`, and `spill_worker_bound`, `group_memory_bound`,
`encode_task_bound` and `range_worker_bound`, each `cores`, `memory` or
`configured` (`group_memory_bound` is `default` at the 512 MiB <!-- pin: const:compact.scatter_group_memory --> cap, and
`spill_worker_bound` is `physical_cores` for a spill on the low-priority
pool at its physical cores plus one), for what set that figure. The line also carries `stored_bytes`, the inputs'
stored bytes the scratch need is taken from, and the build's wall timers
summed over its tasks: `read_ns`, `order_ns`, `append_ns`, `cut_ns` and
`encode_ns`. `--maintain-scatter-group-memory-bytes` sets the group memory:
the line then carries its value as `group_memory_bytes`, with
`group_memory_bound="configured"`, and the published segments are the same
bytes as without it. The spill workers, encode tasks and scratch need
percentage can also be set by compactor settings that no command-line flag
reaches yet (the profile binary `rlog_compaction_profile` sets them); a set
spill worker count runs as given, even above the core share, and the route
refuses the unit as `worker_memory` when those workers do not fit `U`
together.
Tracked memory covers the ordering window and each worker's open and
encoding segments. The batch of rows between them is not tracked while it
fills, and is handed on at the end of each window. A window can pass its
budget by its last fragment and a segment its target by its last row.

**Encode sections.** The `scatter route built the unit` line also splits
`encode_ns` by section of the segment encode and reports what the segments'
block bloom filters staged. It carries these fields in every build, with no
cargo feature, and each is summed over the unit's segments. The section
times are wall time on the encode task, as `encode_ns` is, not CPU time.
They cover a segment's encode from the start of its build to its footer and
trailer, so their sum is at most `encode_ns`.

| Field | What it counts |
|---|---|
| `encode_sections_sort_group_ns` | Time merging the stream directory, gathering each row's fixed columns, building the clustering key values, sorting the rows and cutting the blocks. |
| `encode_sections_column_build_ns` | Time assigning the dynamic columns, building `attrs_raw`, materializing each block's rows, and releasing the per-row arrays. |
| `encode_sections_page_encode_ns` | Time staging, choosing and sealing each block's pages. The pages' zstd is counted here. |
| `encode_sections_group_layout_ns` | Time in the row-group dictionary decision, with the sealing and zstd of its pages, and in page placement. |
| `encode_sections_section_zstd_ns` | Time in zstd over the sections a reader fetches whole: STREAM_DIR, FIELD_DIR, SKIP_IDX and PAGE_DIR. No page's zstd is counted here. |
| `encode_sections_bloom_ns` | Time building each block's bloom filter and encoding the BLOOM section. The next four fields divide it and add to it, so leave them out of a sum of the sections. |
| `encode_sections_bloom_gather_ns` | Of `encode_sections_bloom_ns`, the time collecting each block's string cells per column. Bodies, severity texts and dictionary columns are read as they are fed and are not counted here. |
| `encode_sections_bloom_feed_ns` | Of `encode_sections_bloom_ns`, the time feeding each block's texts to its bloom: tokenizing them and staging the keys. It includes creating the block's bloom builder and, for a dictionary column, finding the values present in the block. |
| `encode_sections_bloom_finish_ns` | Of `encode_sections_bloom_ns`, the time hashing each block's staged keys, then sizing and filling its filter, with the bookkeeping beside it. |
| `encode_sections_bloom_section_encode_ns` | Of `encode_sections_bloom_ns`, the time encoding the BLOOM section from the finished filters, once per segment. |
| `encode_sections_postings_ns` | Time in the POSTINGS term pass over each block, the field table, and the section encode with its zstd. |
| `encode_sections_skip_key_idx_ns` | Time building and encoding SKIP_IDX and encoding and placing KEY_IDX. |
| `encode_sections_framing_ns` | Time in each block's time-range and stream-range bookkeeping, the STREAM_DIR, FIELD_DIR and PAGE_DIR encodes, the placement of every section, and the footer and trailer. |
| `bloom_short_texts` | Text values of at most 64 bytes fed to the block blooms, those a bloom's cache of recent values answered included. Longer values are not counted here, only by their tokens in `bloom_keys`. |
| `bloom_keys` | Keys offered to the block blooms: one for each word token of a text value a bloom tokenized, and one more for such a value of at most 64 bytes, which is also inserted whole. A repeat of a value that the bloom's cache of recent values still holds for the same column is not tokenized again and offers no key. |
| `bloom_keys_cached` | Of `bloom_keys`, the keys a bloom's cache of recently staged keys answered. |
| `bloom_probes` | Probes of the blooms' staged key sets: `bloom_keys` less `bloom_keys_cached`. |
| `bloom_staged` | Of `bloom_probes`, the keys that were new to their block and were staged. A block has a bloom of its own, so a key that occurs in several blocks is staged once in each. |
| `bloom_hashed` | Keys hashed when the blooms were built. A bloom hashes each key it staged once, so this equals `bloom_staged`. |

To time the sections the encode reads a monotonic clock once when a
segment's build starts and once at each section or bloom stage boundary: 22
reads for a segment, 9 more for each of its blocks, and 2 more when the
segment carries a POSTINGS section. No read is per row. The two-level
merge's lines do not carry these fields.

**The unit CPU budget (off by default).** The worker counts above bound how
many workers a unit starts, not how many threads it keeps busy. Each range
worker reads its windows, orders and cuts them, and keeps its own closed
segments encoding, so a unit planned on 3 cores can use more than 3. One unit
of 68,539,087 rows, planned at 3 range workers and 3 encode tasks on a share
of 3 cores, used about 5.2 cores over a 263 s build, and ingest at 140,000
and at 160,000 log lines/s on that 8-vCPU node dropped lines during every
unit's build (measured 2026-12-14).

`--maintain-unit-cpu-budget` gives each unit the route builds as many
permits as its core share. Each CPU-bound step holds one permit while it
runs and waits when none is free: in the spill, each input's decode and each
group's push to scratch; in the build, each range worker's entry listing, each
window's scratch read, each window step (order, append and cut), each
segment's encode and each segment's read-back before its PUT. With the flag,
the window step also runs on the blocking pool instead of on an async worker
thread. Store requests, opening and finishing a scratch extent and the
spill's read-ahead hold no permit, and neither does the build of a unit the
two-level merge builds. The first input of a worker's next group, when the worker
fetched it ahead (read-ahead in the spill, below), is fetched with no permit
and decoded under one, like any other input. A segment's encode takes its
permit before the encode section times above start, so those times leave out
the wait for a permit. The segments published are the same bytes with the
flag and without it.

Planning a large unit's merge counts too. It comes before the route, so it
takes its permits from a budget of the same size that ends before the route's
begins, and it does so for a unit the route then refuses as well. The `cpu_`
fields below leave it out. The `prespill_plan_streams_wall_ns` row under the
latency lines below says when a plan is large.

`--maintain-scratch-punch` (or `RAVEL_MAINTAIN_SCRATCH_PUNCH`) sets whether a
unit the route builds punches holes in the scratch it releases:

| Value | What happens to a unit's released scratch |
|---|---|
| `auto` (the default) | No punch for a unit on the low-priority pool (below), which is where a unit held on the CPU share runs by default, and none under the budget alone. A punch per released run for every other unit |
| `release` | A punch per released run, in every CPU mode |
| `off` | No punch, in every CPU mode: scratch goes back when an extent file is truncated or deleted |

Under `auto` a unit on the low-priority pool does not punch, and neither does
one under the budget alone, without `--maintain-unit-cpu-idle-cores`. What
counts is where the unit runs, not the flag: with the low-priority setting on,
a unit widened for its deadline, one planned on the whole machine, and one
whose process has no low-priority pool still punch. So every other unit the
route builds under `auto` punches
each released stream range's fragments out of an extent file that is still in
use (on Linux), which gives the space back early at the cost of one
`fallocate` call per contiguous run. On an 8-vCPU node at 160,000 log
lines/s that was 2.54 to 2.76 million calls a unit, and other writers on the
node blocked for up to 14 s; under the budget with no punch no writer blocked
and no line was dropped (measured 2026-12-21 and 2026-12-22).
Without the punch an extent file is still truncated behind its last
unreleased range and deleted with it, but up to the unit's spill peak can
stay on disk until its build ends. That fits in the scratch need admission
reserved for the unit, which no release lowers. A unit admitted while that
build runs can see less free space on the scratch volume than it would with
the punch, because admission reads the free space from the filesystem
(`statvfs`) and still subtracts the running unit's whole need, and when what
is left is below the new unit's own need the route refuses it as
`scratch_headroom` and falls back to the two-level merge. So with `off` a
second unit that runs beside the first can take the two-level merge where the
punch would have let it through. `auto` keeps the punch with idle cores,
and for a unit with neither the budget nor the pool. There no run has shown
that ingest keeps its cores without it, and in one run at 160,000 log
lines/s with neither and no punch 2.18 percent of the lines were dropped
(measured 2026-12-21). So do not set `off` together with
`--maintain-unit-cpu-low-priority=false` and no budget. The
`scatter route built the unit` line
reports `scratch_punch` (the resolved value, `release` or `off`, and not
`auto`), `scratch_punch_calls` (the punches that succeeded, 0
off Linux), `scratch_punch_bytes` (the bytes of the runs they covered) and
`scratch_allocated_peak_bytes` (the most scratch the unit held on disk: bytes
written less bytes punched, truncated and deleted, each spill worker's peak
summed). The route releases no scratch before its spill has written its last
byte, so that peak is the bytes the unit spilled under all three values; the
punch changes how soon after the peak the space goes back.
`scratch_allocated_byte_seconds` on the same line measures that: see
[What a unit did to the node](#what-a-unit-did-to-the-node).

`--maintain-unit-cpu-budget` is off by default because a budgeted build takes
longer. The build of the unit above was predicted at 393 to 459 s under a
budget of 3, against the 263 s it took: 1.49 to 1.75 times as long. That unit
was not run under the budget, and the run below measured less. With the budget on, the route's
`estimate_over_lifetime` check uses the budgeted route model of the
compaction lifetime section below, which prices a build on its share's cores
(459 s for that unit); with the flag off the check is unchanged. With the
flag on, unit admission prices the one-unit grant of a unit that can take
the route under the CPU share with the same budgeted model; every other
grant keeps the two-level estimate, which does not allow for the longer
build. The earlier of two runs that measured `--maintain-unit-cpu-budget`
beside ingest (2026-12-19; the later one is the 160,000 log lines/s run
above) was at 150,000 log lines/s on 8 vCPUs: the build took 1.27 times
as long per row as on a node without the flag, and compaction took 3,910
and 3,967 s for an hour of data, so it fell behind. Under the budget alone
the steps run at the priority they ran at before.

The `scatter route built the unit` line reports the budget:

| Field | Meaning |
|---|---|
| `cpu_budget_cores` | The unit's permits, its core share. 0 with the flag off, and then the four fields below are 0 too, except `cpu_wait_ns` for a unit on the low-priority pool (below), where it is the wait for one of that unit's own permits. |
| `cpu_peak_running` | The most of those permits held at once, at most `cpu_budget_cores`. |
| `cpu_wait_ns` | The time steps waited for a permit, summed over the steps. Near zero, no step waited for a core. |
| `cpu_busy_ns` | The time the steps ran under those permits, summed over the steps. It leaves out the wait for a permit, for a blocking thread and for the read gate. |
| `cpu_busy_oncpu_ns` | The time the threads those steps ran on spent on a CPU, over the same intervals as `cpu_busy_ns`, from each thread's CPU clock. It is at most `cpu_busy_ns` up to the skew between the two clocks, and the gap is the time the steps were runnable or blocked but off a CPU. 0 off Linux. |

**Idle cores above the share.** A budgeted unit leaves idle whatever cores
neither it nor ingest uses. `--maintain-unit-cpu-idle-cores`, given with
`--maintain-unit-cpu-budget`, lets a unit use those cores at low priority.
The idle cores are counted in physical cores, not vCPUs (below), so on a
node with SMT there can be none to use: the node above has 8 vCPUs on 4
physical cores, ingest at 140,000 log lines/s uses about 3.7 vCPU, and a
unit busy on its share of 3 uses 3 more. The measured load holds both, so
the idle figure is 4 - 3 - 3.7, below zero, read as none: the flag hands
out no idle permit there. An hour ingested at that rate took 4,103 s to
compact. On a host of 8 cores without SMT, the same unit busy on its share
of 3 beside ingest using 2 cores leaves 8 - 3 - 2 = 3 cores idle, so the
unit can take up to 3 idle permits, and 6 permits held stay below the 8
usable cores.
Without `--maintain-unit-cpu-budget` the server refuses to start:

```text
--maintain-unit-cpu-idle-cores requires --maintain-unit-cpu-budget: the idle cores are a second tier of the unit CPU budget, and without the budget a compaction unit's steps are not bounded at all
```

With both flags a step that finds every permit of its unit's share taken
may take an idle permit instead. The idle permits belong to the process and
not to a unit: one is handed out only while both of these hold.

- The permits held by every budgeted unit of the process, share and idle
  together, are fewer than the usable cores. Four units with a share of 2
  each on 8 usable cores, the share `--maintain-unit-concurrency 4` gives a
  unit that is planned on the whole machine, hold 8 permits when each keeps
  both of its share permits busy, and no idle permit is handed out. One such
  unit running alone reports a `cpu_idle_cores` of 6.
- The process's measured CPU leaves at least one idle core beyond the idle
  permits already held. The process reads its own CPU time from
  `/proc/self/stat` over a 250 ms window, less the CPU the
  `ravel-maint-cpu-N` threads used, and takes it from its capacity: the
  physical cores that the CPUs in its affinity mask sit on (from
  `/sys/devices/system/cpu/cpu<N>/topology/thread_siblings_list`), capped by
  the usable cores, so by a cgroup CPU quota floored to whole cores. A
  process owning all 8 vCPUs of 4 SMT cores has a capacity of 4; one under a
  quota of 4 cores on a 64-vCPU, 32-core host has 4, as does one pinned to
  one vCPU of each of 4 cores. The figure then loses one core for each share
  step more running now than when its window began, since the window counted
  a step that started inside it for at most part of its length. A share step
  counts from its start on the thread it runs on to its return, not from
  when its permit was handed out: steps that return and are replaced inside
  the window take nothing off, as the window already counted the CPU of
  their slots, and a permit handed out before the window began whose step
  waited at the read gate counts once the step starts. Until the first
  window ends there is no figure, and a window whose two reads are more than
  two windows apart, after a stretch with no idle request, gives none
  either: no idle permit is handed out without one. With the affinity mask or the topology unreadable
  the capacity is the usable cores, and the process logs that once.

A step that is refused waits for a permit of its share or for an idle
permit, whichever comes first, and asks again when any permit is given back
and once per 250 ms window.

The process does not bound the share's permits: a step takes a free permit
of its unit's share as it does under the budget alone. So when a unit
starts steps on its share while other units hold idle permits, more steps
than usable cores can run until those idle steps return. No idle permit is
handed out while they do.

A step under an idle permit runs on a pool of threads named
`ravel-maint-cpu-N`, which the first unit with idle cores, or the first unit
on the low-priority pool (below), starts, with as
many threads as there are usable cores, each with a 2 MiB stack. On Linux
each of those threads sets itself to the idle scheduling policy
(`SCHED_IDLE`) and then to nice 19, so ingest and queries are meant to win
any core they also want. When the kernel refuses the policy the thread runs
at nice 19 alone and the process logs one warning:

```text
a maintenance CPU pool thread could not set the idle scheduling policy; the pool runs at nice 19
```

On other systems the process cannot
measure its CPU, so a unit gets no idle tier and the pool is not started:
every step waits for a permit of its share, as under the budget alone, and
`cpu_idle_cores` is 0. A segment's
encode or read-back that runs this way takes no read gate permit, so it
cannot hold one a query is waiting for. A step that gets a permit of the
share runs as it does under the budget alone. The segments published are
the same bytes with the flag and without it.

The route's line reports the idle tier:

| Field | Meaning |
|---|---|
| `cpu_idle_cores` | An upper bound, shared with the other units: the usable cores less the unit's core share. The measured capacity, at most the physical cores the process owns, caps the idle tier below it, and the units running beside it draw on the same cores, so it is not what the unit gets. 0 with the flag off, off Linux, and for a unit planned on every usable core, except for a unit on the low-priority pool (below), for which this and the three fields below carry that unit's own permits, their peak and its steps' time. |
| `cpu_idle_peak_running` | The most idle permits the unit held at once. 0 beside a `cpu_idle_cores` above 0 means no step found its share's permits all taken while the process had room, or every such step found the measured CPU without an idle core. |
| `cpu_idle_busy_ns` | The time the unit's steps ran under idle permits, summed over the steps. `cpu_busy_ns` beside it counts only the steps under the share's permits. |
| `cpu_idle_busy_oncpu_ns` | The time the threads of the steps under idle permits spent on a CPU, over the same intervals as `cpu_idle_busy_ns`. The gap to `cpu_idle_busy_ns` is the time those steps were runnable or blocked but off a CPU, which on the pool includes waiting for cores other work held. 0 off Linux. |

Nothing reserves the idle cores. The route's estimate prices a budgeted unit
on its share alone, and how much a unit gets above it depends on what
ingest, queries and the other units leave. So watch the compaction backlog
and not these fields to know whether compaction keeps up:
`ravel_maintain_compaction_backlog_buckets` and
`ravel_maintain_compaction_backlog_oldest_age_seconds` (see "Measuring the
compaction backlog" below). Alert on the oldest age. No run has measured a build on
idle cores, or ingest beside one, and both flags stay off by default until
one has.

**The low-priority pool (on by default).** With the pool and the budget both
off, a route unit's window steps run on the async worker threads and its
other CPU-bound
steps on the blocking pool, the two kinds of thread ingest runs on, at the
same priority. On two nodes of 8 vCPUs on 4 physical cores ingesting
150,000 log lines/s (measured 2026-12-19), the node with both off used
7.31 to 7.58 of its 8 cores in the 7 minutes before each unit's built
line, against 2.76 to 3.10 with ingest alone, and ingest's async workers
waited 1.05 to 1.09 times their run time there, against 0.07 to 0.09 with
ingest alone; it compacted each hour in 3,518 to 3,536 s. The node under
`--maintain-unit-cpu-budget` took 3,910 and 3,967 s for an hour, falling
behind by about 6 minutes an hour.

`ravel-server` turns the pool on in every process that runs the maintenance
loop, unless `--maintain-unit-cpu-budget` is given:

| Flags given | Low-priority pool | Unit CPU budget |
|---|---|---|
| neither | on | off |
| `--maintain-unit-cpu-budget` | off | on |
| `--maintain-unit-cpu-low-priority=false` | off | off |
| `--maintain-unit-cpu-low-priority`, or `=true` | on | off |
| `--maintain-unit-cpu-low-priority` and `--maintain-unit-cpu-budget` | startup is refused | startup is refused |

To restore the behaviour from before the pool was the default, give
`--maintain-unit-cpu-low-priority=false` (or set
`RAVEL_MAINTAIN_UNIT_CPU_LOW_PRIORITY=false`) and leave
`--maintain-scratch-punch` at `auto`: units then run on the threads ingest
uses and punch again. The startup log says which mode was chosen and why:

```text
INFO performance default resolved setting="rlog_unit_cpu_low_priority" value=true source="default"
```

`source` is `default`, `flag` for a value given by the flag or the
environment variable, or `unit-cpu-budget` when the budget flag turned the
pool off.

The setting moves a unit's CPU-bound steps to the
`ravel-maint-cpu-N` threads at low priority instead of capping them. It acts
only on a logs or audit unit that the scatter route builds while the
process ingests and holds the unit on its CPU share: a plan line with
`cpu_share_reason` `share` or `share_route` on fewer cores than are usable.
It does not act in `--mode maintain`, with `--maintain-cpu-share 1.0`, on a
unit planned on the whole machine because ingest was idle, on a unit
widened for its deadline, or on a unit the two-level merge builds.

Such a unit gets one permit per usable core, its own: no other unit's
permits count against them and the process's measured CPU is not asked.
Each step the unit CPU budget counts (listed above) holds one and runs on
the pool, and a segment's encode or read-back takes no read gate permit.
What holds no permit under the budget holds none here either and runs
where it ran: store requests, opening, finishing and dropping a scratch
extent, the window plan's replay and the spill's read-ahead. The steps of a
large merge plan run on the pool as well, no more of them at once than the
unit's core share. They run before the route has accepted the unit, so a unit
the two-level merge then builds has run them there too. The pool has
as many threads as there are usable cores, so a step that holds a permit
can still wait for a thread, and that wait is in no field.

The spill's derived worker count goes up to one more than the physical
cores under the process's affinity mask, counted up to the usable cores,
where that is above the share and those workers fit the resident ceiling:
on 8 vCPUs of 4 physical cores at a share of 3, 5 workers where it would
be 3. When the mask or the CPU topology cannot be read the limit stays at
the share, and the process logs that once. A configured spill worker count
runs as given. The range workers, the encode tasks and the window budget
follow the share as before. The segments published are the same bytes with
the flag and without it.

Each pool thread sets the idle scheduling policy (`SCHED_IDLE`) and then
nice 19 on itself, and reads both back. The line reports `sched_idle` when
every thread read back the idle policy; when the kernel refused it the
threads run at nice 19, the line reports `nice19`, and the process logs the
warning above once. Off Linux, and when no pool thread could lower its
priority, a unit runs as with the flag off and the process logs a warning
once. The flag given as true is refused together with
`--maintain-unit-cpu-budget`:

```text
--maintain-unit-cpu-low-priority cannot be given with --maintain-unit-cpu-budget: the budget holds a compaction unit's steps to its cores on the default threads, and the low-priority pool runs them with no such cap
```

The idle policy and a nice value order threads that want the same logical
CPU. Neither arbitrates the two threads of one physical core, so on a node with SMT a
low-priority step can run on the sibling of a core ingest is using and slow
it. No run has measured how much.

The `scatter route built the unit` line reports the mode:

| Field | Meaning |
|---|---|
| `cpu_low_priority` | `true` for a unit that ran its steps on the pool. `false` with the flag off, for a unit the flag does not act on, and for a unit whose process has no low-priority pool. |
| `cpu_sched_policy` | What the pool's threads read back when the pool started: `sched_idle` when every thread reads back the idle policy, `nice19` when the kernel refused it and the threads read back nice 19. `none` when `cpu_low_priority` is `false`. |
| `spill_worker_bound` | `physical_cores` when the spill ran one more worker than the physical cores, above the share. |

For such a unit `cpu_idle_cores` is its permits, the usable cores,
`cpu_idle_peak_running` the most it held at once, `cpu_idle_busy_ns` and
`cpu_idle_busy_oncpu_ns` its steps' wall and on-CPU time, and `cpu_wait_ns`
the wait for a permit; `cpu_budget_cores`, `cpu_peak_running`,
`cpu_busy_ns` and `cpu_busy_oncpu_ns` are 0.

The unit's price and admission do not change. Admission sizes the spill at
the share, and the route model, which admission and the route's lifetime
check both use, prices a spill at no more workers than the share, so the
extra spill workers are not in the price. The model was measured with the
steps at the default priority, and a unit that gets little CPU on the pool
can take longer than its price: the deadline checks end it as they end any
unit that overruns, and a next attempt widened for its deadline runs off
the pool.

Two nodes of 8 vCPUs on 4 physical cores, one with the flag and one
without, ingested 150,000 log lines/s with buffered acknowledgement
(measured 2026-12-20, one run, before the pool set the idle policy, so with
its threads at nice 19):

| | Flag off | Flag on, nice 19 |
|---|---|---|
| Time to compact each full hour of data | 3,429 to 3,633 s | 2,961 to 3,304 s |
| Median spill, per unit | 362 s | 278 s |
| Median build after the spill, per unit | 394 s | 387 s |
| Ingest's async workers, wait over run time, in the 7 minutes before each built line | 1.04 to 1.12 | 0.71 to 0.75 |
| Server CPU in the same 7 minutes | 7.35 to 7.47 cores | 7.32 to 7.47 cores |
| Lines dropped | 0 | 0 |

The time saved is in the spill, which ran 5 workers instead of 3. The flag
reorders the CPU work and does not reduce it. With ingest alone the async
workers waited 0.06 to 0.08 times their run time. The target set before the
run was at most 0.45 with the flag on, so the pool still delays ingest too
much at nice 19.

A later run switched the pool's threads to the idle policy from a
privileged pod on a node of 8 vCPUs ingesting 150,000 log lines/s with the
flag, beside an identical node at nice 19. Ingest's async
workers waited 0.42 to 0.44 times their run time in the 7 minutes before
each built line under the idle policy, against 0.71 to 0.76 at nice 19, with
0 lines dropped on both nodes, and the one full hour under load compacted in
3,342 s against 3,217 s.

The pool became the default on a ladder of runs with the pool on and the
punch off, on one node type, n2d-standard-8 (8 vCPUs on 4 physical cores),
with buffered acknowledgement and every other flag at its default. A rung
passes when no line is dropped and each scored hour of data is published within 3,600 s of becoming eligible for compaction. On
pd-balanced and on local SSD the node held 120,000 and 140,000 log lines/s
for four scored hours each. At 150,000 it held 24 scored hours on
pd-balanced, publishing each hour 2,454 to 2,902 s after it became eligible,
and four on local SSD. At 160,000 it held on pd-balanced, and on local SSD
it dropped 123,328 lines, for a cause not known yet. Not measured: a node
with fewer than 8 vCPUs, another node type, and strict acknowledgement. Watch
`ravel_maintain_compaction_backlog_oldest_age_seconds` and
`ravel_maintain_compaction_backlog_buckets`, not these fields, to know
whether compaction keeps up.

**Read-ahead in the spill.** A spill worker reads its inputs one group at a
time, a group being the consecutive inputs whose decode estimates fit the
group memory less the largest input's fetched bytes. While the worker
decodes one input it keeps the GETs of the group's next inputs in flight,
so their fetch time runs beside the decode instead of after it. Once the
GETs of its group are all sent, the worker also claims its next group and
fetches that group's first input, so that fetch runs beside the rest of
the current group. A group whose first input was not fetched that way
starts by waiting for it with nothing to decode: each worker's first
group, the last groups of the unit (one fewer than the spill workers,
which stay unclaimed for whichever worker is free first), and a group
whose first input the memory limit below holds back. Any other input is
waited for only for the part of its fetch that the work before it did not
cover. A group claimed that way stays with its worker. The read-ahead
issues the same GETs, one per row group, each once: it changes when they
are sent, not how many or how many bytes. Two limits bound it, and the
core share is not one of them:

- **Requests.** A worker has at most `input_read_concurrency` GETs in
  flight, the input it is waiting for and the next group's first input
  included. That compactor setting is 32 by default and `ravel-server` has
  no flag for it.
- **Memory.** Inside its current group a worker fetches an input ahead
  only when the input's fetched bytes are no more than the decode estimate
  the group memory already counts for it. It fetches the next group's
  first input only under the same condition and only when those bytes,
  added to the current group's estimates, fit the group memory; groups are
  cut short of the group memory by the largest input's fetched bytes to
  leave that room. So read-ahead reserves no memory past the group
  memory, changes neither the worker count nor the group memory, and
  refuses no unit. A smaller ceiling gives a smaller group memory, shorter
  groups and less read-ahead inside a group, and none for a group of one
  input.

A spill worker that stops partway through a group drops the requests it had
in flight, the next group's included, and releases the bytes it held ahead.

The `scatter spill wrote the unit's rows to scratch` line reports what the
read-ahead did and how the workers' time divides between the stages:

| Field | Meaning |
|---|---|
| `spill_wall_ns` | The spill's wall time. |
| `fetch_wait_ns` | The time the workers waited for a GET while they had nothing to decode, summed over the workers, so it can reach `spill_wall_ns` times the worker count. Near that product the spill is waiting on the store; near zero it is bound by the workers' own stages, which the next three fields time. |
| `decode_ns_sum` | The time the workers spent decoding fetched inputs into rows. Like the next two fields it is wall time summed over the workers, so it can exceed `spill_wall_ns`, and it leaves out the wait for a fetch, for a CPU budget permit and for a thread. |
| `partition_ns_sum` | The time they spent assigning each group's rows to streams and building each stream's batch, with the pushes in between left out. |
| `push_ns_sum` | The time they spent handing those batches to the extent writers, compression and scratch writes included, and finishing the extents. A slow scratch volume shows here. |
| `read_ahead_inputs_max` | The most inputs any one worker had fetched, or in flight, ahead of the input it was decoding or waiting for, the next group's first input included. 0 when no input was fetched ahead. |
| `read_ahead_bytes_peak` | The most fetched bytes any one worker held for such inputs at once. Each input enters it at no more than its decode estimate. A group of two or more inputs has estimates that fit `group_memory_bytes`, and the next group's first input enters only while its bytes fit there beside them. |
| `spill_carry_inputs` | The groups whose first input a worker requested ahead, while it still worked on the group before. `groups` less this figure is the groups that started with their first input not yet requested. |

`inputs` over `groups` on the same line is the average group length. The
`scatter route built the unit` line repeats the eight figures as
`spill_wall_ns`, `spill_fetch_wait_ns`, `spill_decode_ns_sum`,
`spill_partition_ns_sum`, `spill_push_ns_sum`, `read_ahead_inputs_max`,
`read_ahead_bytes_peak` and `spill_carry_inputs`. The route model's spill constant of the
compaction lifetime section below was measured before the spill read ahead,
so the route's `estimate_over_lifetime` check is expected to overestimate
the spill by whatever fetch wait the read-ahead removes. No run has
measured that yet.

**Counters.** Two log lines carry three figures for the run: `compaction merge
ended` and `compaction store requests by phase`. `scatter_rows` counts the
records the route published. `fallback_rows` counts the records of a unit it
refused, whatever share of them it had read. `fallback_reason` is the last
refusal's label, or `none`. With the route off, or with a unit that never
reached it, both counts are 0 and the reason is `none`. The figures are not
yet in the `compact-bucket` report or in a Prometheus metric. The route's
extent writes count in `scratch_write_bytes` on the store requests line, so a
refused unit's figure holds what the spill wrote before it refused plus the
two-level merge's runs. A spill that completes also logs its own total as
`scratch_bytes` on its `scatter spill wrote the unit's rows to scratch` line.

The deadline checks of the compaction lifetime section below apply to the
route as well: `between_levels` after the spill and before the build, and
`before_part_put` before each segment PUT. Both compare the clock against
the lifetime; neither uses an estimate. The after-plan estimate is a
refusal on the route, not an abandon: once its worker counts are sized, and
before it reserves scratch, a unit whose elapsed time plus the route
model's estimate (the route model in that section) passes the lifetime is
refused as `estimate_over_lifetime`. The route's check prices the route,
not a two-level merge: at 2 spill and 2 range workers on a share of 2, the
two-level model gives a 109,822,045 row unit 3,538.7 s after its plan,
which with 112 s of the run elapsed passes the hour, and the route model
gives it 1,136.7 s, which does not. That refusal counts no abandon, so
the two-level merge then runs its own `estimate_after_plan` check, with the
two-level model at its own worker counts, and builds the unit or abandons
the run there.

### Compaction cost report

Both commands print the call's cost after the `wall_time_ms: <n>` line, on
every outcome. `compact-tenant` prints it before `failed:`. The lines come in
this order, and a figure that does not apply prints `null`:

| Line | Meaning |
|---|---|
| `process_cpu_s` | CPU seconds the whole `ravel-cli` process used during the call, summed over every thread. |
| `input_records` | Records the call's RLOG merges read, summed from each merge's `rlog merge read mode` event. A metrics or spans compaction prints 0. |
| `cpu_us_per_input_record` | `process_cpu_s` times 1,000,000 divided by `input_records`; `null` when there are no input records. |
| `peak_rss_bytes` | The process's peak resident set (`VmHWM` in `/proc/self/status`) in bytes. It is the peak over the process's lifetime, not over the call alone, and `null` off Linux. |
| `plan_wall_s`, `plan_cpu_s` | From the `compaction merge started` event to the `rlog merge read mode` event. |
| `level1_wall_s`, `level1_cpu_s`, `level1_cpu_us_per_record` | From the read-mode event to the compactor's two-level event. The match is on that event's whole message, `rlog two-level merge` followed by its ADR reference in parentheses, not on the prefix alone. |
| `level2_wall_s`, `level2_cpu_s`, `level2_cpu_us_per_record` | From the two-level event to the `compaction merge ended` event. The compactor publishes the compaction record before that event, so the publish is counted here. |
| `publish_wall_s`, `publish_cpu_s` | From the merge-ended event to the end of the call: the command's own work after the merge, not the compaction publish. |

The window CPU figures are process CPU, read at each event. The two
per-record level figures divide the level's CPU by `input_records`, in
microseconds. The split is cut only when exactly one bucket merge ran in the
call and it took the two-level merge. Otherwise the ten window lines print
`null` and one more line says why, as `level_split: null (<reason>)`:

- `no bucket merge ran`: the call merged nothing.
- `the merge ran single-level`: the one merge never emitted the two-level
  event.
- `<n> bucket merges ran concurrently in this call; their windows overlap`:
  `compact-tenant` ran merges at once, so no window belongs to one bucket.
- `<n> bucket merges ran in this call; a later bucket's work would fall
  inside the publish window`: the merges ran one after another. Run
  `compact-bucket`, or narrow `compact-tenant` to one bucket, for the split.

**Store cost per unit.** A compaction run also logs what it cost in object
storage, as two `INFO` lines written when the run ends. Both carry `bucket`
(the bucket's commit prefix, the value on the `compaction merge started` and
`compaction merge ended` lines), `signal`, `shard`, `ingest_hour_bucket` and
`outcome` (`ok` or `err`):

- `compaction store requests by phase` has each phase's `<phase>_requests`,
  the wire bytes the phase moved where the compactor sees them
  (`<phase>_wire_bytes_received`, `<phase>_wire_bytes_sent`), the totals and
  the merge's counters.
- `compaction store request latency by phase` has each phase's
  `<phase>_timed_requests`, `<phase>_latency_ns_sum` and
  `<phase>_latency_ns_max`. `record_reads_in_flight_max`, beside the
  `record_read` figures, is the largest number of commit record GETs in flight
  at once. `record_reads_reused` is the number of commit records the unit took
  from memory, where an earlier attempt that unit admission deferred had left
  them (see [Unit
  admission](#compaction-lifetime-deadline-checks-and-unit-admission)), and 0
  for a unit that read its records from the store. When it is not 0, the unit
  read no commit record: `record_read_timed_requests` and
  `record_reads_in_flight_max` are 0. Three figures cover the load of the inputs'
  catalogs. `catalog_load_wall_ns` is the wall time of that load, from just
  before its first read to the last catalog admitted, or to the load that
  failed it, and 0 for a run that loaded none. `catalog_load_in_flight_max`
  is the largest number of catalog loads in flight at once. Both in-flight
  figures are at most `--maintain-metadata-read-concurrency` in
  `ravel-server`, 128 by default, and at most `input_read_concurrency` in
  `ravel-cli`, 32 by default. A value below both that and the unit's input
  count means the reads finished faster than new ones began.
  `catalog_load_in_flight_max` reports the peak and cannot show a
  head-of-line stall; a stall reads as `catalog_load_wall_ns` well above
  `catalog_read_latency_ns_sum` divided by the read width.
  `catalog_decode_ns_sum` is the time the logs catalog loads
  spent outside their store GETs (footer and section decodes, pricing and
  building the catalog), summed over the inputs; it is 0 for metrics and
  spans, whose loads have no decode timer. The loads decode on the one task
  that drives them, so the two compare directly.
  `catalog_read_latency_ns_sum` adds up GETs that were in flight together,
  so it compares with `catalog_load_wall_ns` only after that division.
  It also has the `prespill_` fields, described after the phase table, which
  split the time before the merge reads its first block.

| Phase | Requests it counts |
|---|---|
| `list` | Listing pages of the bucket. |
| `record_read` | GETs of the input commit records. |
| `catalog_read` | Footer and directory reads of each input. |
| `block_read` | Page and block reads during the merge. |
| `part_put` | PUTs of the L1 segments, retries included. |
| `publish` | The compaction record's PUT, and the HEADs and GETs of the publish protocol. |
| `coordinate` | The advisory claim's requests, such as its acquisition, renewals and completion. |
| `floor_read` | The format-floor read of the provisioning record. |
| `count_index` | The count index's PUT, the HEAD and re-PUT after the record when that PUT found the key present, and a losing run's HEAD of the winner's index. |

The `prespill_` fields on the latency line are wall times in nanoseconds of
consecutive intervals: each starts where the previous one ends. The stretch
runs from just before the unit's planning LIST to its `rlog merge read mode`
line, and `prespill_wall_ns` is its whole length. The fields below, with
`catalog_load_wall_ns` in its place, add up to it. An interval marked CPU
awaits nothing: it is work on the one task that drives the unit. The last
interval is the exception for a large unit, as its row says.

| Field | What the unit does in it |
|---|---|
| `prespill_listing_wall_ns` | The planning LIST, every page. |
| `prespill_gates_wall_ns` | Checks the listing and picks the commit records to read. CPU. |
| `prespill_record_reads_wall_ns` | Reads the input commit records, from the start of the first read to the end of the last. It is a wall time, so it can be far below `record_read_latency_ns_sum`. For a unit that took its records from memory (`record_reads_reused` above 0) it is the time that took. |
| `prespill_admit_and_claim_wall_ns` | Orders the inputs, admits the unit, reads the format floor and takes the claim. The unit's plan line and its `compaction merge started` line are logged at the end. |
| `prespill_validate_and_hash_wall_ns` | Checks the input records and hashes the input set. CPU. |
| `prespill_input_set_checkpoint_wall_ns` | Checks the claim, renewing it when due, and queues the catalog loads. |
| `catalog_load_wall_ns` | Loads the inputs' catalogs, as described above. |
| `prespill_unwritable_check_wall_ns` | Checks every loaded catalog for content the writer would refuse. For logs it decodes every stream's attributes in every input. CPU. |
| `prespill_field_union_wall_ns` | Merges the inputs' lists of indexed, declared and key-indexed fields. CPU. |
| `prespill_stream_union_wall_ns` | Merges the inputs' stream directories. CPU. |
| `prespill_declared_schema_wall_ns` | Looks up the declared fields in the merged streams' attributes. CPU. |
| `prespill_bloom_scope_wall_ns` | Reads the bloom scope from one input, with at most one GET. |
| `prespill_plan_row_groups_wall_ns` | Plans the merge, first pass: every input's row groups and block costs, and which streams it carries in which blocks. CPU. |
| `prespill_plan_streams_wall_ns` | Plans the merge, second pass: prices every merged stream from what the first pass kept, and picks the read mode. CPU for a small unit. From 65,536 pairs of a merged stream and an input that carries it, it runs on up to the unit's core share of threads instead, under the unit's CPU permits when it has a budget, and the interval includes any wait for them. |

`plan_stream_workers` on the `rlog merge read mode` line is the number of
workers the second pass was split over, each on one thread. It is 1 for a
small unit and for a unit with a share of one core.

To account for the time between a unit's `compaction unit planned under a CPU
share` line and its `rlog merge read mode` line, add the fields from
`prespill_validate_and_hash_wall_ns` down. The listing, the record reads and
the claim come before the first of those lines.

The fields from `prespill_field_union_wall_ns` down belong to the logs merge.
Metrics and spans units report 0 for them, and their stretch ends where the
merge is handed the catalogs. A unit that fails part way reports 0 for the
intervals it did not finish, except that a listing, record read or catalog
load that fails counts up to its failure. Its `prespill_wall_ns` ends with the
last interval it counted.

`ravel-server` logs the two lines for every unit whose merge started, once,
when the unit ends, whatever the merge returned. A visit that stops before
the merge starts logs neither, for example at a bucket that is already
compacted. A merge whose task is dropped mid-run logs neither as well; its
`compaction merge ended` line says `outcome=dropped`. Each unit counts into a
ledger of its own, so the figures of units that run at the same time are not
pooled. `compact-tenant` logs the two lines for every bucket it visits, on
every outcome, and `compact-bucket` does when `--scratch-dir` is set.

A latency figure is a call-site duration in nanoseconds: from the compactor
issuing the request to the compactor seeing its result. That includes any
time the request waited inside the process without being polled, and
everything the store client does under one call. It is not the store's own
latency, which is `ravel_store_latency_seconds` on `/metrics`: that histogram
is timed around the store call and is split by operation for the whole
process, not by unit or phase. Every request a phase counts is timed, so
`<phase>_timed_requests` equals `<phase>_requests`, and
`<phase>_latency_ns_sum` divided by it is the mean. A phase that issues
requests concurrently can report a sum above the unit's wall time. A claim
call issues up to three requests and is timed as one span, so
`coordinate_latency_ns_max` is the longest claim call, not the longest
single request.

### L1 segment size

Two targets decide where the compactor closes one L1 segment and starts the
next:

- The **memory split target**, `l1_part_memory_target_bytes`, sizes the
  decoded record heap that one segment holds while it is merged. It is a split
  point, not a ceiling. A span merge checks it only between traces, so a
  segment can run past it by a whole trace. Set it with
  `--maintain-l1-part-memory-target-bytes` on the server and
  `--l1-part-memory-target-bytes` on `compact-bucket` and `compact-tenant`.
- The **stored-size target**, `max_l1_part_bytes` (default 256 MiB<!-- pin: const:compact.max_l1_part_bytes -->), is the
  cap on the encoded object size of a log or metrics segment, measured by
  encoding the segment. Set it with `--max-l1-part-bytes` on `compact-bucket`
  and `compact-tenant`. The server has no flag for it.

Which target a merge reads depends on the codec:

| Codec | Memory split target | Stored-size target |
|---|---|---|
| Logs (RLOG) | Read. The segment closes on the target that it reaches first. | Read |
| Spans (RSPAN) | Read. It is 256 MiB unless `--l1-part-memory-target-bytes` was set explicitly, and the `rspan_l1_part_memory_target_bytes` line names it. | Not read |
| Metrics (RSEG) | Not read | Read |

A metrics segment also closes on a second criterion that no flag sets: what
the reader decodes from one segment. A segment's flagged provenance samples
(the samples of its run-merged runs) and its run total are each kept at or
under the most the reader's catalog decode accepts under its default limits,
so the reader does not refuse a published segment on either of the two. The
reader's page and section size limits are not checked this way. The check on the two bounds
runs before a series is added, so a series that would take the segment over
the bound closes the segment first. One segment can hold scalar series and
native histogram series together. A series that changed value kind within the
hour, from scalar to native histogram or back, is placed as one series per kind,
and its two kinds go to different segments whatever their size: the scalar
samples of every such series are written with the unchanged series, and the
histogram samples follow in a further segment. A bucket with such series
therefore gets one extra segment boundary, however many of them there are, and a
bucket without any gets none. Segments split only between series in that sense, so a
single series that is over the bound on its own in one kind cannot be placed. The
bucket's compaction is then refused
before its first page fetch with this error, where the quantity is
`flagged provenance samples` or `runs`:

```text
RSEG compaction refused: series <series_id> alone carries <count> <quantity>, over the <bound> one part may hold under the reader's default limits; parts split only between series, so nothing is written or published and the L0 inputs stay live
```

Nothing is written or published for that bucket, its L0 inputs stay live, and
the hour stays readable at L0. The bucket is held, not failed: the maintenance
loop's shard scan counts it in the scan report's `held_reader_bound` field,
marks its claim completed when it holds one, and goes on, so later hours of
the shard still compact. The compaction cursor stays below the held hour. The
loop's in-memory memo then skips the bucket until the process restarts, and
the next evaluation refuses it again. Each refusal logs a warning, `compaction refused a bucket:
one series alone is over the reader bound of one part`, with the fields
`series_id`, `quantity`, `count` and `bound`. `ravel-cli maintain
compact-tenant` prints the bucket as `outcome=HeldReaderBound
series_id=<series_id> quantity="<quantity>" count=<count> bound=<bound>`,
counts it on the summary's `held_reader_bound` line and not as a failure, and
still runs the tenant's other buckets. A held bucket does not make the run
exit nonzero.

- Log segment bytes also depend on the compaction zstd level.
- When the memory target is derived, the RLOG stored-size cap is set to the
  same value. The memory target then closes every segment and no probe runs.
- A log segment that lists [declared body paths](configuration.md#declared-log-body-paths)
  holds fewer rows. The memory target also counts, for each row, every path the
  segment lists, whether or not the row has a value: 80 bytes for an `i64` or
  `bool` path, so 5,120 bytes for 64 of them, and 56 bytes for a `str` path, or
  112 if it is indexed. That sum is at most 112 bytes for each `:` in the body.
  If any `str` path is listed, a row also counts its body once more, or twice
  more if one is indexed. A body whose first character other than white space is
  not `{` counts nothing.
- `--max-l1-part-bytes` sets the RLOG and the metrics cap together.
- None of these settings is part of a compaction record's identity. Two
  processes that resolve different log targets cut the same bucket into
  different segments. On a 30 GiB host at the default unit concurrency of 4<!-- pin: server:--maintain-unit-concurrency -->,
  the server derives 256 MiB per merge and `compact-bucket` 1 GiB.

When the memory split target is not set, the log merge's target is derived
from the memory budget. The span merge's target stays 256 MiB, because span
segments have no stored-size target to cap them:

```text
budget = host memory - overhead reserve - merge cursor budget  (at least 0)
reserve = max(min(2 GiB, host memory / 4), 256 MiB)
target = max( min( budget / 8 / concurrent_merges,
                   claim lease * 10 MiB/s / 2,
                   8 GiB ),
              256 MiB )
```

The three terms inside `min` are the memory share, the claim lease and the
ceiling. The 256 MiB <!-- pin: const:compact.l1_part_memory_target_floor --> floor is applied last. The memory share
divides the budget by 8 <!-- pin: const:compact.l1_part_memory_budget_divisor --> and then by the concurrent merges, and the
ceiling is 8 GiB<!-- pin: const:compact.l1_part_memory_target_ceiling -->. The reserve is a quarter of host memory, at most
2 GiB <!-- pin: const:compact.memory_reserve --> and at least 256 MiB<!-- pin: const:compact.memory_reserve_floor -->.

- The merge cursor budget is the memory that a merge can hold in its cursors
  on top of the segment that it builds. It is 20 GiB by default.
  `compact-tenant --merge-cursor-budget-bytes B` sets it per bucket, and the
  derivation then subtracts `B * --bucket-concurrency`. The derivation
  subtracts it so that the segment does not get memory that the cursors
  already claim.
- The lease term keeps the segment small enough to encode and upload inside
  the claim lease. The server's startup check assumes 10 MiB/s and warns when
  the lease is under twice the transfer time. A lease of 300 s allows
  1500 MiB.
- An explicit flag wins over the derivation, is used as given for both log
  and span merges, and is refused at 0.
- When the host memory cannot be read, the target falls back to 256 MiB.
  `ravel-cli` prints a note on stderr that says so, and a `--mode maintain`
  server logs a warning.

The inputs differ between the server and `ravel-cli`:

| Input | Server | `ravel-cli` |
|---|---|---|
| Host memory | Its effective memory: `MemTotal` lowered to a cgroup limit, from the same cgroup resolution that `ravel-cli` uses. | `MemTotal` from `/proc/meminfo`, lowered to a cgroup memory limit when one is set (`sysctl hw.memsize` on macOS). |
| Concurrent merges | `--maintain-unit-concurrency` | `--bucket-concurrency` (1 for `compact-bucket`) |
| Cursor budget | Deducted once. At a unit concurrency above 1 the server therefore undercounts what that many concurrent merges can hold in their cursors. | Without `--merge-cursor-budget-bytes`, `compact-tenant` splits the one 20 GiB cursor budget between its concurrent buckets, so the whole 20 GiB is deducted whatever `--bucket-concurrency` is. With `--merge-cursor-budget-bytes B`, each bucket holds B undivided and `B * --bucket-concurrency` is deducted. |

Worked figures, from a segment of 256 MiB being about 32k rows and 2.1 MB
stored on the 104-column schema below and scaled linearly from there:

| Host and command | Budget | Target | Bound by | Rows | Stored |
| --- | --- | --- | --- | --- | --- |
| Server, 30 GiB, 4 units | 30 - 2 - 20 = 8 GiB | 256 MiB | share (equal to the floor) | 32k | 2.1 MB |
| `compact-bucket`, 32 GiB | 32 - 2 - 20 = 10 GiB | 1.25 GiB | share | 160k | 10.5 MB |
| `compact-bucket`, 64 GiB | 42 GiB | 1.46 GiB | claim lease | 188k | 12.3 MB |
| Server, 64 GiB, 1 unit, `--maintain-claim-lease 1200s` | 64 - 2 - 20 = 42 GiB | 5.25 GiB | share | 672k | 44 MB |

Decoded heap is far larger than stored bytes on a wide schema. On a
104-column schema a decoded record is about 8 KiB. The 1.25 GiB target that a
32 GiB host derives holds five times the rows per segment of the 256 MiB
target.

The 256 MiB floor binds while the budget is at most 2 GiB per concurrent
merge:

- `compact-bucket` keeps 256 MiB up to a 24 GiB host.
- `compact-tenant` without `--merge-cursor-budget-bytes` keeps it up to
  `22 GiB + 2 GiB * --bucket-concurrency`.
- `compact-tenant --merge-cursor-budget-bytes B` keeps it up to
  `2 GiB + (B + 2 GiB) * --bucket-concurrency`.
- A server at the default `--maintain-unit-concurrency` of 4 <!-- pin: server:--maintain-unit-concurrency --> keeps it up to a
  30 GiB host.
- A lease too short for 256 MiB (under about 51 s) still gets 256 MiB. The
  server's startup check then warns, which is the signal to raise the lease.

To get bigger log segments, raise one of the three things that the derivation
reads: the host's memory, the claim lease, or the flags. Set the claim lease
with `--maintain-claim-lease` on the server. The CLI takes the compactor's
default. A smaller `--merge-cursor-budget-bytes` on `compact-tenant` leaves
more of the budget to the parts, and a larger one leaves less.

When you set the larger target by hand, give `compact-bucket` and
`compact-tenant` both flags. `--l1-part-memory-target-bytes` above 256 MiB
without `--max-l1-part-bytes` leaves the log stored-size cap at 256 MiB. The
log merge then runs exact-encode probes once a segment's uncompressed payload
reaches that cap. Each probe is a clone and encode of the whole in-progress
segment. The server has no stored-size flag to raise the cap with.

The stored-size target stays the operator's cap. Set `--max-l1-part-bytes` to
bound object size regardless of how much memory the host has. Set it below
the derived target if you want it to bind.

Each run says which values it used and why. `compact-bucket` and
`compact-tenant` print one line per codec in their report:

- `rlog_l1_part_memory_target_bytes:`, for example
  `rlog_l1_part_memory_target_bytes: 1342177280 (resolved from a memory budget of
  10737418240 over 1 concurrent merge; bound by the memory share, budget / 8 /
  merges)` from `compact-bucket` on a 32 GiB host, or
  `rlog_l1_part_memory_target_bytes: 1073741824 (set by flag)`. The `bound by`
  clause names the derivation term that decided the target: the memory share,
  the claim lease, the 256 MiB floor or the 8 GiB ceiling.
- `rlog_max_l1_part_bytes:`, the log merge's stored-size cap.
- `rspan_l1_part_memory_target_bytes:`, the span merge's target.
- `max_l1_part_bytes:`, the cap that metrics merges read.

The server logs them once at startup as a `performance default resolved` line.
The line has `setting=rlog_l1_part_memory_target_bytes`, `source` set to
`derived`, `flag` or `fallback`, `bound` naming the term (`memory_share`,
`claim_lease`, `floor` or `ceiling`), `rlog_max_l1_part_bytes`,
`rspan_l1_part_memory_target_bytes` and `max_l1_part_bytes`.

#### Record names an absent part

A run can fail with "compaction converged on a prior record that references
part ... which is absent", or with the `AlreadyExists` variant that says the
part was gone when HEAD-verified.

Hold the inputs at once with a [legal hold](#legal-hold) on that shard
(`ravel-cli hold set --tenant <id> --signal <signal> --shard <n>`), and keep
the hold until a repair command ships. The record keeps pointing at the absent
part. The superseded-input sweep deletes the bucket's L0 inputs once the
record is older than the protection horizon, which turns the gap into data
loss.

- No shipped command rebuilds the part today. Once a bucket's listing carries
  a compaction record, `compact-bucket`, `compact-tenant` and the server's
  maintenance loop return `AlreadyCompacted` and build nothing. A rerun with
  other flags changes nothing.
- The message names the settings that decide part boundaries. A rebuild of
  that part reproduces its key only with the values that the run that wrote
  the record used.
- The record writer's report or startup log names the memory target that it
  resolved.

### Compaction beside a live cluster

The background supervisor and a `compact-bucket` or `compact-tenant` run can
reach the same sealed bucket at the same time. Both ask for the bucket's claim
first, and the one that is refused the claim does not merge.

The CLI asks for a claim on every bucket before it merges the bucket, whatever
the bucket's size. It takes one claim per bucket at any
`--bucket-concurrency`, all under one process id per invocation. The report
header prints that id on its `claims:` line. A supervisor names that holder
when it skips a bucket that the CLI holds.

A run reports two claim outcomes. Neither counts as a failure. The walk
continues and exits zero unless some other bucket failed, the same as for a
not-sealed bucket. `compact-bucket` prints the same two outcomes and also
exits zero.

- `outcome=ClaimSkipped`: the bucket was refused its claim and is not merged.
  The line has the reason, the claim's `work_id` (the last segment of its key,
  `sys/maintain/claims/compaction/<work_id>`), the holder's process id
  (`unknown` when there is no readable claim to name one), the claim's expiry
  as `claim_expiry_unix_ms`, the earliest useful retry point as
  `retry_after_unix_ms`, and the next time a running maintenance process looks
  at the bucket as `recheck_after_unix_ms`. The bucket is counted in
  `claim_skipped`.
- `outcome=ClaimCancelled`: the bucket lost its claim mid-merge, because
  another process took the claim over or the claim object is gone. The run
  stops without publishing and prints the checkpoint that it stopped at. The
  bucket is counted in `claim_cancelled`. Parts that the run had already
  written stay in the store, content-addressed, for a later run to reuse.

To compact a skipped bucket yourself, rerun at `retry_after_unix_ms`, not at
`claim_expiry_unix_ms`. The retry point tracks the printed expiry only for
`held_by_another`. If the holder finished its merge by then, the rerun reports
the bucket as already compacted. For `unreadable_claim` the two later instants
can differ: `recheck_after_unix_ms` is at most one claim lease plus the jitter
past the observation, and `retry_after_unix_ms` is the 24 h steal threshold.
For every other reason they are equal. A one-off rerun by hand should use
`retry_after_unix_ms`, since a rerun at `recheck_after_unix_ms` against a
still-present unreadable claim skips the bucket again. `version_protected_claim`
is the one exception: it has no retry point at all (see below). The five
reasons are:

- `held_by_another`: a live claim, held by the process id printed. The retry
  point is one millisecond past the printed expiry.
- `steal_lost`: the claim had expired and this run tried to steal it, but
  another contender's steal won the compare-and-swap first. The printed expiry
  is the one already in the past. The winner has just written a fresh lease,
  so the retry point is a full lease from the moment of the loss.
- `unreadable_claim`: the claim object does not decode as a claim of a
  `format_version` this build knows, and it is not yet older than the 24 h
  lease ceiling plus this process's jitter. See below.
- `version_protected_claim`: the claim's `format_version` is 0 (never written
  by any build) or above `CLAIM_FORMAT_VERSION` (written by a newer build).
  Unlike `unreadable_claim` this is never stolen, at any age. See below.
- `vanished_twice`: the claim key disappeared between the create and the read
  that followed it, twice in a row. Nothing is held, so the printed expiry is
  `0` and the retry point is immediate.

An `unreadable_claim` holds the bucket, for compaction and for erasure alike,
for at most 24 hours after the claim object was last written, plus a jitter of
at most 10% of the configured claim lease (30 s at the 300 s <!-- pin: const:compact.claim_lease --> default). A lease
configured longer than 24 h counts as 24 h here, so the jitter is at most 10%
of 24 h. The printed expiry is the object's last write plus 24 h, and the
retry point is one millisecond past that expiry plus the jitter. A run at or
after the retry point takes the claim over with a compare-and-swap on the
version it read, logs a warning that names the claim's key, and then compacts
or erases holding the claim. If anything writes the claim object between the
read and the takeover, the takeover fails and the bucket is retried later.
Ravel never deletes a claim object.

A running maintenance process does not wait for the retry point before it looks
again. It re-checks a bucket held by an unreadable claim about once per
configured claim lease plus the jitter. Each re-check costs one rejected
CreateIfAbsent PUT, one GET and one HEAD of the claim key, the same as any
contended claim request. At the 300 s default lease one process re-checks a
stuck bucket at most 288 times a day (24 h / 300 s; the jitter and the extra
millisecond make it slightly fewer), so at most 288 rejected PUTs per stuck
bucket per day for each running process: every maintenance process that holds
the bucket in its schedule pays it. If the key is gone, it claims the bucket
and compacts. If the key is still there and younger than the 24 h ceiling, it
skips the bucket again. Past the ceiling, it takes the claim over as described
above.

A run never continues without the claim. Such a run could publish a compaction
built from data that an erasure of the same bucket already removed. A claim
written by a newer release, in a `format_version` this release does not know,
is version-protected rather than unreadable (see `version_protected_claim`
above): a rollback across such a release holds every bucket that the newer
release claimed until a build that knows the version runs again, not for a
bounded 24 hours.

A claim object that something rewrites more often than once every 24 hours
holds its bucket for as long as the rewrites continue. Find and stop the
writer: only principals with write access to `sys/maintain/` can do this.

A `version_protected_claim` is a different hazard and has no 24 h ceiling, no
retry point, and no automatic end (see Background, retained-data
compatibility). Its
`format_version` is either 0, meaning no build ever wrote this claim in a
format any reader of this protocol recognizes, or above `CLAIM_FORMAT_VERSION`,
meaning a newer build claimed the bucket and this build cannot read enough of
the claim to judge its age or steal it safely. This process logs the hazard
once per claim, at `warn`, naming the claim object's key
(`sys/maintain/claims/compaction/<work_id>`), the first time it observes the
claim; later passes over the same held bucket count in
`ravel_maintain_claims_skipped_total` without repeating the log line. The
bucket's compaction or erasure stays pending until one of:

1. A build that knows the claimed `format_version` runs and reclaims it, or
2. An operator deletes the claim object by hand, the same removal described
   below for `unreadable_claim`, after confirming with
   `ravel-cli maintain` or a direct `GET` on the claim key that its
   `format_version` is genuinely out of this build's known range and not a
   decode failure that `unreadable_claim` would otherwise cover.

To end a hold sooner than 24 hours:

1. Confirm the reason. The holder prints as `unknown`, and the reason stays
   `unreadable_claim` on every retry.
2. Make sure that no compaction, migration or erasure of that bucket runs.
3. Remove that one key by hand. A running maintenance process picks the
   bucket up at its next re-check, within one claim lease plus the jitter.

`--dry-run` and `--no-claim` take no claims. `--no-claim` is for repair work
when a claim is in the way:

- Between two compactions it is safe. The compaction record's create-if-absent
  still decides which output is published. The merge can duplicate one that
  another maintainer runs.
- Avoid `--no-claim` while an erasure request for the tenant is pending.
  Against an erasure of the same bucket the only check left is the re-list
  that each run makes just before it publishes, which leaves a short window.
  A compaction that publishes inside that window leaves the erased sample
  readable, with duplicate rows, and no reader reports it: a query returns
  those rows without an error. Only a rerun of the erasure does, by failing
  on the bucket's two live records.

`maintain migrate` takes the same claims, prints the same `claims:` line, and
accepts the same `--no-claim`. Its `--dry-run` also takes no claims, but it is
not compaction's plan report. It skips the walk and runs only the read-only
re-audit (see [Re-encoding compaction parts](#re-encoding-compaction-parts)).

### Compaction lifetime: deadline checks and unit admission

A compaction run that is still unpublished `max_compaction_lifetime` (1 h,
compiled in) after it started is abandoned at publish, because garbage
collection may already treat its parts as unreferenced. On a small node a
large logs unit can merge for most of that hour and then throw the work away.
Two mechanisms stop that. Neither changes the lifetime.

**Deadline checks.** Besides the check at publish, a run checks its own
start time against the lifetime at three earlier points, and with unit
admission on, a two-level merge also checks its estimated finish once, after
its plan. Each abandons the run the same way publish does: nothing is published, the claim is released,
the L0 inputs stay live, and the next tick retries the bucket. An abandoned
run counts once in `ravel_maintain_compaction_deadline_abandoned_total`,
under the reason of the first check that stopped it, and logs one warn line
with the bucket, the elapsed time and the lifetime, however many of its
level-2 workers reach a check past the deadline.

| `reason` | Where | What it saves |
|---|---|---|
| `after_plan` | after the input listing and plan, before any block GET | every block fetch and part PUT |
| `estimate_after_plan` | in a two-level merge with admission on, once its worker counts are settled and before level 1, when the elapsed time plus the estimate below passes the lifetime | level 1, level 2 and every part PUT |
| `between_levels` | in a two-level merge, after level 1 and before level 2 reads its runs | the level-2 merge and every part PUT |
| `before_part_put` | before each part PUT | the remaining part PUTs |

The `after_plan` check runs in every compaction, including
`maintain compact-bucket` and `compact-tenant`. The two in-merge checks run
only in a maintaining `ravel-server`, which installs the shared wall clock
they read. An in-merge abandon logs a "cancelled at a claim checkpoint" line
naming the checkpoint (`estimate_after_plan`, `deadline_between_levels` or
`deadline_before_part_put`) as well.

**Unit admission.** Before a logs or audit unit starts merging,
a maintaining `ravel-server` decides how much of the process it gets. It
never refuses a unit: a deferred unit counts as compacted with nothing
published for that tick, its claim is not taken, and it is planned again on
the next tick.

A deferral also ends that tick's pass over the unit's shard: no later hour
of the same tenant, signal and shard is listed or read, for compaction or
retention, and the next tick tries the deferred hour first, so the oldest
plannable hour stays first. The first deferral of a unit costs its input
listing and its commit records: one bucket LIST (more pages for a large
hour) and one GET per commit record. While it stays deferred, each later
tick prices it from the inputs that deferral read, before any request, and
defers it again with nothing read; the shard's pass then costs its hour
listing and the tenant config GET retention makes, however many hours wait
behind it. In the test that pins this, a shard with six pending two-input
hours costs one bucket LIST and two record GETs on the tick that first
defers, and no bucket LIST or record GET on the next, where every hour was
listed and read on every tick before. If the learned shapes the deferral is
kept with (256 buckets per process) have dropped the unit, the tick reads it
first and then defers it.

The warn line says which of three cases a deferral was:

- Deferred before reading: "nothing read". The line has no `kept_records`.
- Deferred after reading: "its listing and commit records were read from the
  store, nothing claimed, written or merged".
- Deferred after reusing: "its listing was read and its commit records reused
  from those kept at an earlier deferral, nothing claimed, written or merged".
  When a slot frees, several deferred units can pass the check before their
  reads, and all but the one that gets the slot are deferred again this way.

A unit deferred with its commit records in hand, read or reused, leaves them in
the process's memory for its next attempt; `kept_records` on the warn line is
how many. The next attempt still lists the bucket, and uses the kept records
only when the commit record keys it would read, those left once the late-commit
fence has set late records aside, are exactly the keys the records were kept
for. On any difference it drops them and reads every record from the store.

The process keeps the records of at most 4 units and at most 64 MiB of them,
and evicts the oldest unit's first. Those two bounds are the only limit on how
long kept records last, apart from a restart, which loses them. The 64 MiB is a
bound on an estimate of the heap the decoded records and their keys take
(struct sizes plus the capacity of their strings and lists, without the
allocator's own overhead), not on their stored size. This memory is outside the
merge budget unit admission grants from.

A two-level merge's wall time is set by its level worker counts, not by the
cores it is given, and its level-2 worker count `W2` is set by memory: the
unit's resident ceiling divided by level 2's per-worker read side, which the
largest stream estimate dominates on real logs data. Admission therefore
sizes the unit, not only the queue. With `m` = `--maintain-unit-concurrency`
and the 20 GiB merge cursor budget, a unit admitted at `k` (1 <= k <= m)
merges with a resident ceiling of `budget / k` and a core share of
`cores / k`. Admission picks the largest `k` at which the unit's estimate stays
at or under `--maintain-unit-admission-fraction` of the lifetime (0.6 of
1 h, 2,160 s, by default). The estimate is the two-level model below, except
at `k = 1` under the CPU share for a unit that can take the scatter route,
where it is the route model (both are below, with the rule that picks
one):

- The unit fits at that `k` and its ceiling fits in the budget the running
  units leave: it starts. A running unit keeps the grant it started with,
  so the granted ceilings never sum past the budget.
- The unit fits at that `k` but the running units already number `m`, or
  leave less of the budget than `budget / k`, or a deadline-widened or
  `share_route` unit is running: it is deferred with `reason="no_slots"`.
  A unit that fits only at a `k = 1` grant priced by the route model waits
  here while any other unit holds part of the budget.
- The unit fits at no `k`, even with the whole budget: it starts alone at
  `k = 1` once nothing else runs, with a warn line, and is deferred with
  `reason="estimate"` until then.

Units that fit at `k = m` all start at once with `budget / m` and
`cores / m`, as without admission. With admission off every unit runs that
way, on the whole machine, since an `all` process then holds no CPU share.
Under [the maintenance CPU share](#the-maintenance-cpu-share), `cores` is
the share's cores and `m` is at most that many. A unit that fits at no `k`
there, its `k = 1` route price included, starts alone on the share's cores
when it can take the scatter route ([deadline widening](#deadline-widening)). When it cannot, it starts alone
on the least cores above the share at which it fits, or on the whole
machine when it fits at none.

The estimate is

```text
wall_secs = rows * p + rows * c1 / min(W1 * e, share) + rows * c2 / min(W2 * e, share)
p  = 0.86   wall microseconds of plan per row    (run A: 98 s / 114,022,374 rows)
c1 = 28.2   level-1 core-microseconds per row    (midpoint of A 24.6 and B 31.8)
c2 = 29.8   level-2 core-microseconds per row    (midpoint of A 27.8 and B 31.8)
e  = 0.9    busy cores per level worker          (A level 2 0.86, B level 1 0.96)
```

where `rows` is the summed record count of the planned inputs and `share`
is the unit's core share. `W1` and `W2` are the worker counts the merge would
run with at that grant: `W1` from the merge's own joint derivation over a
shape built from the listing (the largest input's stored size stands in for
its decoded cost, so `W1` is at or above the merge's), and `W2` from the
resident ceiling over `max(runs * 2 * block, stream estimate) + in-flight
GETs + part target`. The stream estimate is only known after a level 1 has
run, so admission uses one a previous attempt of the same bucket measured,
and otherwise prices `W2` at 1, the conservative end. With `W2` at 1 a large
unit fits at no `k` and runs alone with the whole budget.

Right after a two-level merge's plan, when its real `W1` and predicted `W2`
are known, the unit is checked again: when the elapsed time plus the two
levels' estimate passes the lifetime, the run stops before level 1 with the
`estimate_after_plan` reason above. The merge's shape is kept, so the next
attempt of that bucket is admitted on it.

The scatter route's after-plan check (`estimate_over_lifetime`, in the
one-pass scatter route section above) prices the route with its own model instead,
the remaining seconds of its spill and build:

```text
route_secs = rows * s / min(Ws, share) + rows * b / min(Wr, share)
s = 13.1   spill worker-microseconds per row   (measured 12.66 to 13.02)
b = 7.6    build worker-microseconds per row   (measured 7.27 to 7.55)
```

where `Ws` and `Wr` are the route's spill and range worker counts and each
divisor is at least 1. A worker-microsecond is wall time times workers, so
no busy-cores factor applies. The constants are the upper end of five route
units of 61,378,050 to 105,493,203 rows, rounded up, measured on
2026-12-12 at 2 spill and 2 range workers on a share of 2 of an
n2d-standard-8's 8 cores, with 120,000 log lines/s of ingest on the same
node. The model predicts those units at
635.3 s to 1,091.9 s and they measured 611.6 s to 1,053.0 s, 0.96 to 0.99
of it. Worker counts other than 2 and a node with no ingest load are
predicted, not measured.

Admission prices a unit with the two-level estimate above, with one
exception. Under the CPU share (an `all` process while it ingests, on fewer
cores than are usable), the one-unit grant (`k = 1`) of a unit that can
take the scatter route ([deadline widening](#deadline-widening)) is priced
by this route model, at the spill and range workers the route would size
for that grant: the whole merge budget on the share's cores, with the
listing's largest stored input size as the largest input, or the decoded
per-input cost a previous two-level attempt of the bucket measured. Under
`--maintain-unit-cpu-budget` that grant is priced by the budgeted model
below. A grant of `k` of 2 or more keeps the two-level price, and so does
a `k = 1` grant at which the route's sizing refuses the unit. Whole-machine
plans (idle widening, `--mode maintain`, `--maintain-cpu-share 1.0`) keep
the two-level price at every grant, because the route model measured 2.11
times low on 8 cores, more than the 0.6 admission fraction leaves room for.
The search over `k` is the same either way, so no unit's `k`, resident
ceiling or cores change: a unit that fits the two-level price at some `k`
of 2 or more runs there as before (33,000,000 rows fit at `k = 3` on a
share of 3, 2,155 s on one core each), and a unit that does not is decided
at `k = 1` on the share's cores, now on the route price. What moves for
that unit is its estimate, whether it is forced, and its reason: `share`
where its route price fits, `share_route` only where it passes the limit.
A full-hour unit of 137,262,256 rows on a share of 3 of 8 is priced at
947 s at `k = 1` and planned `share`, where the two-level model priced it
at 6,097 s and it was planned `share_route`, forced, on the same grant
(predicted from the models).

Measured wall time over the route model, from a unit's plan line to the
route's line saying it built the unit: three ramp-hour units of 58.0 to
58.9 million rows on a share of 3 with the budget off took 0.912 to 0.924
of it (measured 2026-12-18). The model ran low on more cores: four units on
4 cores took 1.20 to 1.24 of it and one on 8 cores 2.11 (measured
2026-12-18). A full-hour unit of 131,860,760 rows on a share of 3 with the
budget off took 0.917 of it, and one of 137,262,256 rows with the budget on
took 0.64 of the budgeted model (measured 2026-12-19). The route price on a
share of more than 3 cores is not measured.

Admission does not know before the merge whether the unit's geometry sends
it to the two-level merge, where the merge calls the route, or whether the
route's merge-time checks pass. A unit that merges in one level is priced
at `k = 1` by the route model all the same, and a unit the route refuses
runs the two-level merge on the share's cores. A refusal is recorded for
the bucket, and so is a lifetime abandon of a run admitted on the route
price and not planned `share_route`, at any of its checks including
publish. The bucket's next attempt is then priced as a unit that cannot
take the route, by the two-level model, and widened past the share when it
fits at no grant there. The record lasts as long as the bucket's learned
state.

Under `--maintain-unit-cpu-budget`, and only then, the check, and
admission where it prices a grant with the route model, price the route
with a budgeted model, whose build term is over the share's cores and not
the range workers:

```text
budgeted_route_secs = rows * s / min(Ws, share) + rows * c / share
s = 13.1   spill worker-microseconds per row   (as above)
c = 20.1   build core-microseconds per row     (measured 20.09)
```

A core-microsecond is the time the build's steps ran, summed over the
threads that ran them. The build constant is one unit's read, order, append,
cut and encode times, 1,376.7 s together over 68,539,087 rows, rounded up,
measured on 2026-12-14 on a share of 3 of 8 cores. Changes to the segment
encode merged since are predicted, not measured, to lower it to about 18.0
to 19.1. The build term is the build's whole CPU cost spread over the
share's cores, which is what a build takes under the budget when it keeps
its permits busy. It counts no core above the share, with
`--maintain-unit-cpu-idle-cores` or without it. No budgeted build has been
measured against it. Every build measured so far ran with no budget, on
more threads than its share has cores, and finished sooner than the
budgeted model says: the 68,539,087 row unit's build is priced at 459.2 s
and took 263 s, and the five units above are priced at 1,018.9 s to
1,751.2 s for spill and build and measured 611.6 s to 1,053.0 s, 0.60 to
0.62 of it. That is why the budgeted model is not used with the flag off.

The two-level model's calibration runs (ravel-server 0.37.0, real logs
data, one shard-hour per unit; a count marked * was not reported and is the
value taken):

| Run | Node, units at once | Rows | W1 | W2 | Share | Predicted | Measured | Measured / predicted |
|---|---|---|---|---|---|---|---|---|
| A | n2d-standard-32, 1 | 114,022,374 | 7 | 4 | 32 | 1,552 s | 1,470 s | 0.95 |
| B | n2d-standard-8, 1 | 114,022,374 | 6 | 5 | 8 | 1,449 s | 1,500 s | 1.04 |
| C | n2d-standard-32, 4 | 92,000,000 | 4 | 1 | 8 | 3,846 s | 3,929 to 4,119 s, abandoned | 1.02 to 1.07 |
| D | n2d-standard-8, 4 | 117,000,000 | 2* | 2 | 2 | 3,871 s | 5,100 to 5,400 s, abandoned | 1.32 to 1.40 |
| E | n2d-standard-16, 4 | 117,000,000 | 4* | 1 | 4 | 4,891 s | not finished after 5,220 s | over 1.07 |
| F | n2d-standard-32, 2 processes | 114M to 119M | 7* | 4* | 32 | 1,552 to 1,620 s | 1,038 to 1,074 s | 0.64 to 0.69 |

The model is held to measured / predicted between 0.60 and 1.45. Admission
depends on the upper end: an estimate at the 2,160 s limit that runs 1.45
times longer ends at 3,132 s, inside the hour. The model has no term for
units contending for shared hardware threads, which is where run D runs
long. A unit that merges in one level is priced as if it took two.

Run C under the rule, with the stream estimate its abandoned attempt
measured (predicted): at `k = 4` each unit gets W2 1 and 3,846 s; at
`k = 3`, W2 2 and 2,179 s, past the limit; at `k = 2`, 10 GiB, W1 8, W2 3
and 1,455 s. Two units start, two wait for a tick after those end, and the
last publishes about 2,955 s after the first started. Without a known
stream estimate each unit runs alone with the whole budget (W2 6, 756 s)
and the last of the four publishes at about 3,456 s on a 300 s tick. On
an 8-core node (run D's shape) `k = 2` predicts 2,309 s, so the four units
run one at a time with the whole budget, 1,205 s each (predicted), and the
last ends about 5,705 s after the first started: no unit is abandoned, but
four such units take longer than an hour.

That conclusion holds where units are planned on the whole machine: in
`--mode maintain`, and in an `all` process whose ingest has been idle for
`--maintain-ingest-idle-secs`. On the same 8-core node in `all` mode at a
share of 2 (`--maintain-cpu-share 0.25`) while ingest is active, the units
share 2 cores (predicted, stream estimate known): `k = 2` gives each unit 1
core and 7,641 s, and a lone unit on the share's 2 cores is run D's own row,
3,871 s, both past the limit by the two-level model. Where the units cannot
take the scatter route, [deadline widening](#deadline-widening) then plans
each unit alone on 4 cores, 1,986 s each, one at a time, so four such units
take at least 7,942 s (4 x 1,985.6 s) end to end, against about 5,705 s on
the whole machine. Where they can, the default, a lone unit's `k = 1` <!-- pin-allow: derived: the grant the route model prices --> grant
on the share's 2 cores is priced by the route model at 1,211 s, which fits,
so each unit is planned `share` there, alone, not forced, one at a time. At
the default share of 3 <!-- pin-allow: derived: --maintain-cpu-share x the usable cores, rounded up --> a lone unit on the share's cores is predicted at
2,614 s by the two-level model, also past the limit, and widened to 4 cores
the same way when it cannot take the route; when it can, its `k = 1` grant
is priced at 807 s and it is planned `share` on the share's 3 cores
(predicted). A first attempt, with no stream estimate known, fits at no
core count by the two-level model and runs alone on all 8 with the whole
budget, as on a node without the share, unless it can take the scatter
route; then it is priced and planned as above, since the route model does
not use the stream estimate.

Admission is visible in three gauges:
`ravel_maintain_compaction_admission_granted_units` (the last `k`
granted), `ravel_maintain_compaction_admission_granted_ceiling_bytes` (that
grant's ceiling) and `ravel_maintain_compaction_admission_granted_bytes`
(the ceilings the running units hold, at or under the budget). Deferrals
count under `ravel_maintain_compaction_admission_deferred_total`, once per
deferred unit per tick, with a warn line giving `estimate_secs` and
`limit_secs`. A unit whose `k = 1` route price fits waits for the merge
budget with `reason="no_slots"` while other units hold part of it; before
the route price such a unit, fitting at no grant, waited with
`reason="estimate"`.

Limits: admission counts units in one process only, and only logs and
query-audit units; metrics and spans compaction and the `maintain`
commands keep `budget / m`. A large unit that fits at no `k` waits until no
other unit runs, so a stream of small units can hold it back; the deadline
checks still bound what that costs. A unit the model says cannot finish
even alone on the whole machine is admitted and, when it merges in two levels, stopped after its plan on every tick until
the lifetime or the unit changes. Every shape outside runs A to F is
predicted, not measured. Turn admission off with
`--no-maintain-unit-admission` to compare against the old behavior; that
also turns the CPU share of an `all` process off.

### Compaction claim metrics

The metrics below count claims. To list the claims themselves:

- The `claims` section of the
  [cluster status route](#who-maintains-a-bucket) lists the bucket claims that
  the answering process holds now, its background migrate's included, each
  with its tenant hash, signal, shard and ingest hour.
- `ravel-cli cluster status` lists the claims prefix in the bucket, whoever
  wrote the claims. A claim does not name its unit. With `--tenant <id>` the
  command names the claims whose work id it can recompute for that tenant over
  the last `--claim-hours` hours (default 72<!-- pin: cli:cluster status:--claim-hours -->), and shows every other claim it
  fetched as unidentified. It does not fetch a claim last written more than
  24 hours ago, or one beyond `--max-claim-pages` or `--max-claim-gets`; it
  counts those it listed and says when the listing stopped early. Ravel does
  not delete claims, so old ones can be most of the prefix.

A claim does two jobs:

- Between two compactions, a claim only saves work. The two still converge on
  one compaction record through its `CreateIfAbsent` and content-addressed
  parts, so a claim bug there can only waste work.
- Between a compaction and an erasure of the same bucket, the claim also keeps
  them apart. Their records have different keys, so the create-if-absent does
  not. A compaction that publishes after the erasure serves the erased data
  again. The claim and the re-list before each publish stop that. A claim bug
  there can delay an erasure. With the re-list's short window, such a bug
  costs more than wasted work.

The background supervisor's per-unit tick takes claims. So does the server's
background migrate (`--background-migrate`), on the same clock and lease as
the tick but under its own process id, so each stands down for a bucket the
other holds. The server logs that id at startup, beside its own, in the line
`background migrate takes bucket claims under its own process id`. So do
`ravel-cli maintain compact-bucket`, `compact-tenant` and
`migrate`. `--no-claim` on the
CLI and `--maintain-claims off` on the server are the two ways to opt a run
out.

The server's `/metrics` endpoint renders five claim counters, one family per
signal. They count this server's own maintenance supervisor only. A
`ravel-cli maintain compact-*` run is a separate process. It reports its
outcomes in its walk summary and never moves these counters.

- `ravel_maintain_claims_acquired_total`: claims taken. A claim is fresh,
  taken over from an expired claim, or taken back from this process's own
  leftover claim.
- `ravel_maintain_claims_stolen_total`: the subset of the above taken over
  from an expired claim. Expect steals after a crash, a restart, or a failed
  run whose process stopped maintaining that bucket, because each leaves an
  expired claim behind. A process that still runs takes its own leftover claim
  back as an acquisition.
- `ravel_maintain_claims_lost_total`: claims that this process held and lost
  before publishing. Another process took the claim over after its lease
  expired, or the claim object was deleted, and this run cancelled at its next
  checkpoint. A lifecycle rule or a manual delete on the claim prefix also
  moves it, so rule that out before you raise the lease.
- `ravel_maintain_claim_renew_failures_total`: renewals that failed with a
  store error, distinct from a lost claim. The run stops with an error and
  leaves its claim in place. The same process takes it back on its next pass
  and compacts the bucket. Any other process waits for the claim to expire.
- `ravel_maintain_claims_skipped_total`: bucket evaluations that did not
  compact, or erasure rewrites that published nothing, because they could not
  take the bucket's claim. Most often an unexpired claim held the bucket. The
  other causes are a lost steal race, a claim that could not be read, a claim
  at a `format_version` this build does not know (never stolen, at any age;
  see `version_protected_claim` above), or one that vanished twice (something
  outside the protocol is deleting claims). A held bucket adds one per
  maintenance pass for as long as it is held; for every reason but
  `version_protected_claim` that ends when the claim expires, and for
  `version_protected_claim` it does not end on its own at all. The pass that
  observed the claim logs a skip line with the reason. The later passes of the
  same hold count without logging.

Read the acquired, stolen, lost and skipped counts as lower bounds. They are
gathered per shard pass and added when the pass completes, and a pass that
ends in an error drops what it had counted. A renewal store error is counted
where it surfaces, so `ravel_maintain_claim_renew_failures_total` is not
affected.

Alert on lost claims, not on steals:
`rate(ravel_maintain_claims_lost_total[15m]) > 0` held for 30 minutes (`for:
30m`). A lost claim means that a run was still working when its lease expired
and another process took the bucket over. The lease is then shorter than that
deployment's merges, so raise `--maintain-claim-lease`. A steal is the other
side of that event, but it also follows every crash and restart, so a steal
rate alone over-alerts.

Two flags configure claiming, and a third has no effect:

- `--maintain-claim-lease <DURATION>` (default `300s`<!-- pin: server:--maintain-claim-lease -->): how long a claim stays
  live without a renewal. Zero is refused. A lease below twice the time to
  encode and PUT the largest L1 segment at a conservative rate logs a startup
  warning and is not refused.
- `--maintain-claims on|off` (default `on`): `off` disables claiming
  everywhere on that process, for the tick and the background migrate alike.
  Use it for a store whose qualification record
  predates the CAS probes, or for an emergency. Two racing compactions still
  converge at the compaction record, and the loser pays its merge first. With
  claims off, a compaction and an erasure rewrite of the same bucket are kept
  apart only by the re-list that each runs just before it publishes, which
  leaves a short window. A compaction or migration that publishes inside it
  leaves the erased sample readable, with duplicate rows, and no reader
  reports it. Only a rerun of the erasure does, by failing on the bucket's
  two live records.
- `--maintain-claim-min-input-bytes <BYTES>` (default 64 MiB<!-- pin: server:--maintain-claim-min-input-bytes -->): has no effect
  and will be removed. With claims on, every bucket is claimed whatever its
  size, because the claim also keeps a compaction and an erasure rewrite of
  the same bucket from publishing over each other. The flag is still accepted
  so that existing deployments start unchanged. Zero is still refused.

### Commit records that land after the seal

A writer stops issuing commit PUTs for hour `H` at `end(H) +
max_flush_lifetime`, but the store can apply a PUT it already received later
than that. Such a record is a late commit record. Readers serve it as an
extra segment. Without a fence, two maintenance passes over the same bucket
could list different commit records, and a compaction could then publish
next to an erasure rewrite that it only partly overlaps.

The late-commit fence closes that. It is on by default in `ravel-server`'s
maintenance loop and in `ravel-cli maintain compact-bucket`, `compact-tenant`
and `migrate`:

- The cutoff of hour `H` is `C(H) = end(H) + max_flush_lifetime +
  clock_skew_allowance`, 65 minutes past the hour at the defaults, truncated
  to a whole second.
- A compaction, a format migration or a raw-L0 erasure rewrite of the bucket
  plans only from the commit records that the store stamped (`LastModified`)
  before `C(H)`. A record stamped at or after `C(H)` is left out of the plan.
  It is still served, kept by the sweep, held by a legal hold and expired by
  retention, the same as any other record.
- A pass plans the bucket only once its own clock and the store's clock are
  both at least `C(H) + 60 s`. The pass reads the store's clock from the
  `Date` of a response it gets after its planning LIST. Before that the
  bucket reports `NotSealed`, so the first compaction of an hour starts about
  a minute later than it did before the fence.
- An erasure request whose scope held the bucket when it was acknowledged
  completes only after the same point: the completion check does not judge
  the bucket while a pass could not yet plan it.

Every maintainer of a store must use the same `max_flush_lifetime` and
clock-skew allowance while the fence is on. The cutoff is derived from those
values, so two maintainers with different ones disagree about which records
are late, and a compaction can again publish next to an erasure rewrite that
it only partly overlaps. The clock-skew allowance is compiled in. The flush
lifetime is held at its default while the fence is on:

- A maintaining `ravel-server` (`--mode maintain`, or `--mode all` without
  `--disable-maintenance`) refuses to start with a
  `--gc-max-flush-lifetime` other than the default.
- `ravel-cli maintain compact-bucket` and `compact-tenant` refuse a
  `--max-flush-lifetime` other than the default.

To run another flush lifetime, switch the fence off on every maintainer
first. To move to a build with another clock-skew allowance, either switch
the fence off on every maintainer first, or stop every maintainer on the old
build before any maintainer starts on the new one.

A maintainer on a release without the fence plans from every listed commit
record. During a rolling upgrade such a maintainer, running beside a fenced
one, can still publish a compaction that an erasure rewrite only partly
overlaps, so the fence protects a store only once every maintainer of it,
`ravel-server` maintenance and every `ravel-cli maintain` run, is upgraded.

The fence depends on two store behaviours that Ravel cannot check: the
store's `LastModified` stamp of an object does not change, and an object
appears in listings within 60 s of its stamp. If either fails for a bucket,
that bucket behaves as it did before the fence, and
`ravel_catalog_erasure_overlap_conflicts_total` reports any conflict that
follows. The fence prevents new conflicts; it does not repair a store that
already holds one.

What you see:

- `ravel_maintain_late_commit_records_total{signal}` counts the late records
  each plan left out. Each plan that leaves records out logs one warn line
  for the bucket with their count, and a debug line names each record's key.
  A bucket whose every record is late and that holds fewer than
  `min_compaction_inputs` of them gets only the debug lines.
  A late record stays in its bucket, so every pass that plans the bucket
  counts it again.
- `ravel_maintain_all_inputs_late_buckets_total{signal}` counts the buckets a
  maintenance pass did not compact because every commit record in them is
  late, each time a pass plans one; see
  [a bucket whose every commit record is late](#a-bucket-whose-every-commit-record-is-late).
- `ravel_maintain_store_clock_unobserved_total{signal}` counts the plans that
  got no store clock reading. Those plans rely on this process's clock alone.
  The S3 adapter reads the store's clock from every response, so this counter
  should stay at zero against S3.
- `ravel-cli maintain status ... --hour <n>` prints `late_commit_records`
  under `l0_commit_records`.
- `maintain migrate` names a bucket whose remaining below-target commit
  records are late under `not_migrated` with
  `reason=late_commit_records records=<n>`. It migrates the bucket's on-time
  records. The format floor stays down while the late records are stored.

A late record stays raw for the life of its bucket. An erasure request whose
window overlaps it stays blocked while the record is stored, and so does a
format floor raise. Both were already true of a late record that landed
after a bucket's compaction. The fence extends them to a record that lands
between the seal and the first plan.

A late record can also land after an erasure request has completed. No
rewrite erased it, so the erasure-request sweep keeps that request's `.dreq`
past its horizon, and with it the query filter that hides the subject, while
the record is stored and the request's window may overlap its event times. A
request with no window is kept by any late record of its tenant and signal.
The sweep counts each keep in
`ravel_maintain_dreq_held_by_superseded_inputs_total` and logs a warn line
naming the bucket. The keep ends when the record is deleted. A retention
tombstone does not end it, because a bucket a catalog HEAD already folded
is still served until the next fold observes the tombstone; the keep ends
once retention deletes the bucket's records.

`--late-commit-fence off` plans from every listed commit record as soon as
the bucket seals, which was the behaviour before the fence. Use it for a
bucket whose commit records were all written after it sealed:

- records that `ravel-cli commit reconstruct` rebuilt;
- a store restored or copied by a path that gives every object a new
  `LastModified`.

With the fence on, such a bucket is never compacted, and every pass that
plans it counts all of its records as late. Run the affected shard's maintenance once with the
flag, after the writers for those hours are gone, then go back to the
default.

**Before you switch the fence off, check for completed erasure requests.**
A run with the fence off over a bucket holding a late record copies that
record's rows into L1 segments, and the rewrite of an erasure request that has
already completed never reaches them there. Once the sweep reclaims the late
record, the request's `.dreq` is deleted and those rows are served again.
List the tenant's requests first:

```sh
ravel-cli erase status --tenant <name> --signal <signal>
```

`erase status` prints the matchers and window of a `PENDING` request only.
For a `COMPLETED` request it prints the request id, the times and the
per-bucket dropped counts, so take the matchers and window from your own
record of the original `erase submit`. The counts list one line per bucket
whose rewrite chain has a record naming the request, retention-tombstoned
buckets included, and 0 where the request's window reached the bucket but
matched nothing. A bucket the window did not reach is not listed. The
maintain loop writes no `.done` until it has read every such chain, so a
failed read keeps the request pending for another pass rather than shortening
the list. Each count is the records dropped along the bucket's chain of
rewrites, summed over its generations; two live sibling rewrites of one
bucket count once, as the larger of their chains. The count can read low
when a superseded generation was already swept or the siblings read
different inputs. A completion written by an older server lists no bucket.
After the request lines it can print one legal-hold notice for the tenant
and signal; see
[Catalog objects under a hold](#catalog-objects-under-a-hold). After the run, resubmit every
`COMPLETED` request with `ravel-cli erase submit` and those same matchers and
window, so a new rewrite covers the L1 segments. If you have no record of a
completed request's matchers, keep the fence on for that tenant: its late
buckets stay uncompacted, which costs read performance, not correctness.

### A bucket whose every commit record is late

When every commit record a bucket lists is late, and there are at least
as many as the compaction minimum (`min_compaction_inputs`, 2 by default),
its compaction reports the outcome `AllInputsLate` with the number of late
records. A bucket that is merely small still reports `BelowMinInputs`, and
so does an all-late bucket with fewer records than the minimum, since it
would not compact on time either; its count is then the late records. Such
a below-minimum bucket logs no warn line from its compaction pass, only the
debug line for each late record. The minimum applies to the compaction
pass's warn only: a migration or erasure-rewrite plan of the same bucket
still logs its one all-late warn line. Neither shape adds to `ravel_maintain_l0_records_pending`: a record
the fence left out is not waiting on a flush. With
the fence on, an `AllInputsLate` bucket does not compact. That is
the late-commit fence working as designed: the records are still served,
kept by the sweep, held by a legal hold and expired by retention.

What you see:

- Each time a pass plans the bucket, the maintain log carries one warn line
  for it, naming `tenant_hash`, `signal`, `shard`, `ingest_hour_bucket` and
  `late_commit_records`, the count. The key of each late record is logged
  at debug.
- `ravel_maintain_all_inputs_late_buckets_total{signal}` rises by one each
  time a pass plans the bucket. The loop remembers the bucket like any other
  that has nothing to do: an hour outside the newest hours and the retention
  tail is planned on the first pass and then again once
  `--maintain-interior-reverify` (6 h by default) has passed, or sooner
  after a restart or an erasure on it. So a bucket that stays late counts
  about once per re-verify interval, and a restore that leaves every sealed
  hour late does not re-list the whole tenant on every pass.
- The shipped alert `RavelMaintainAllInputsLateBuckets` fires when that
  counter increased in the last 6 h 15 min: one default re-verify interval,
  plus one default pass interval of 300 s <!-- pin: server:--maintain-interval-secs --> with its 10% jitter, plus margin
  for scrapes and pass time. Its `for:` is 5 minutes, one pass at the
  default `--maintain-interval-secs` of 300<!-- pin: server:--maintain-interval-secs -->, so it fires within one pass of
  the first count and stays firing while the bucket stays late. If you
  raise either flag, widen the window to match.
- `ravel-cli maintain compact-bucket` prints `outcome: AllInputsLate`, and
  `compact-tenant` prints `outcome=AllInputsLate late_commit_records=<n>`
  for the bucket and counts it under `below_min`.

Likely causes:

- The store was copied or restored by a path that gives every object a new
  `LastModified`. Every commit record the copy wrote is stamped at the time
  of the copy, so every bucket whose cutoff had passed before the copy
  reports `AllInputsLate`.
- A writer's clock runs far behind the store's. It writes commit records
  into an hour whose cutoff the store's clock has already passed.

Safe responses:

- Do not delete the commit records to clear the alert. They are how
  readers find the data, which is still served.
- For a writer clock, fix the clock. The buckets it already wrote stay late.
- To compact the affected buckets, follow the fence-off procedure in
  [commit records that land after the seal](#commit-records-that-land-after-the-seal),
  including its check for completed erasure requests: run the affected
  shards' maintenance once with `--late-commit-fence off` after the writers
  for those hours are gone, resubmit every completed erasure request, then
  go back to the default. A compacted bucket reports `AlreadyCompacted`
  and stops counting. If you have no record of a completed request's
  matchers, keep the fence on: the buckets stay uncompacted, which costs
  read performance, not correctness.

### Whether compaction keeps up

Two gauges on `/metrics` say how far compaction is behind. Each process that
runs maintenance keeps them, by signal, and updates one (tenant, shard)
unit's part of them when that unit's pass returns, without waiting for the
maintenance cycle to complete:

- `ravel_maintain_compaction_backlog_buckets{signal}` is the number of
  shard-hour buckets the units' most recent passes evaluated and left
  waiting for compaction.
- `ravel_maintain_compaction_backlog_oldest_age_seconds{signal}` is how many
  seconds the oldest of those buckets has been plannable at the scrape. It
  is 0 when the backlog is empty.

A bucket becomes plannable at the end of its ingest hour plus
`max_flush_lifetime` plus `clock_skew_allowance`. Under the late-commit fence,
which is on by default, that instant is truncated to a whole second and the
60 s settle allowance is added. With 1 h and 5 m for the two margins that is
1 h 6 m after the hour ends, or 1 h 5 m with `--late-commit-fence off`. The
age is the clock at the scrape minus that instant.

Read them like this: an oldest age above 3,600 s, or a count that rises from
one cycle to the next, means compaction is not keeping up. A shard that takes
writes gains one bucket an hour, so a bucket still waiting an hour after it
became plannable means hours arrive faster than they are merged. Alert on the
oldest age. The count can be lower than the number of buckets that are
waiting (see the limits below), so do not compare it with a fixed threshold
such as the shard count.

The count comes from what each pass already found. A pass issues no store
request for it. A bucket the pass evaluated, past its plannable instant, is
counted when:

- admission deferred its unit
  (`ravel_maintain_compaction_admission_deferred_total`);
- its run was abandoned without publishing, at a deadline check
  (`ravel_maintain_compaction_deadline_abandoned_total`) or because its
  record set changed under the run;
- another attempt holds its claim, or took the claim mid-merge
  (`ravel_maintain_claims_skipped_total`,
  `ravel_maintain_claims_lost_total`).

A bucket is not counted when it is not sealed yet, when the pass compacted
it, when it is already compacted, holds a rewrite record or a tombstone, is
below `min_compaction_inputs` (see `ravel_maintain_l0_records_pending`), or
has every commit record late. It is not counted when it is held for an input
outside the reader window or with unknown section kinds, or refused for its
merge geometry, its scratch, a reader bound, the format floor or the
`sys/compat` write policy: more compaction time does not clear those. An
expired bucket is retention's, not compaction's.

Limits:

- The age is computed at every scrape, so it advances between passes and
  through a long cycle. Which buckets are counted, and so which bucket is the
  oldest, changes only when a unit's pass returns.
- A bucket a pass compacted stays counted until that pass returns. If it was
  the oldest, the age goes on rising for it until then, which is at most the
  length of one unit's pass.
- A unit the cycle in progress has not reached yet keeps the figures of its
  pass in the previous cycle, so no unit's count is older than that: at most
  the previous cycle, the wait between the two and the part of this cycle
  that has run. A bucket is counted only after a pass evaluated it and left it
  waiting, so an hour that became plannable since its unit's last pass is
  not in the count, and does not set the age, until that unit's next pass
  returns. The age then starts from the bucket's plannable instant, not from
  the pass.
- The count covers only the buckets a pass evaluated. Once a pass defers an
  hour it reads no later hour of that shard, and an hour it did not read is
  not counted, whether it is compacted or waiting. While a deferral stops a
  shard's pass early, the count is therefore a lower bound on what that pass
  would have counted had it gone on to the later hours: a shard stuck on one
  deferred hour reports that hour and nothing for the hours behind it,
  however many are waiting. The oldest age does not have this limit: the
  deferred hour is counted and is older than every hour behind it.
- Two kinds of bucket stay counted on what the process last knew: a unit
  deferred again before its reads, and a bucket on a claim hold. Each is
  counted until a pass reads it, even if another process has published the
  bucket.
- A unit whose scan failed keeps its last figures until the cycle ends and
  adds nothing after that; see `ravel_maintain_units_scan_failed`. The same
  holds for a unit this process stopped owning.
- Both are per process. Across maintain replicas, sum the bucket counts and
  take the largest age.

`ravel-cli maintain backlog`, below, reads the store instead and reports
rows for one tenant.

### What a unit did to the node

The backlog gauges say what is waiting. These figures say how late each hour
was published and what its unit cost the node.

**Publish lag.** `ravel_maintain_hour_publish_lag_seconds{signal}` is a
histogram of the time from a bucket's plannable instant, as defined above, to
the publication of its compaction record. That instant comes from the hour and
the configuration, not from a pass, so the wait before the first plan is in
the figure. The share of hours published within an hour is the `le="3600"`
bucket over the count. Each observation also writes one INFO line, `ingest
hour compaction published`, which a histogram cannot replace when you need the
worst hour. It is a diagnostic log line and can be lost like any other, so
check the number of lines against the histogram's `_count`. An audit bucket
writes the line and has no series, because the family renders the maintained
signals only:

| Field | Meaning |
|---|---|
| `signal`, `shard`, `ingest_hour_bucket` | The bucket. The hour is in whole hours since the Unix epoch. |
| `publish_lag_seconds` | The bucket's lag. 0 when the record was published before the plannable instant. |

A bucket is recorded once, by the process whose record PUT won. An attempt that
was deferred or abandoned records nothing, and the attempt that publishes
records the whole time. These record nothing either: a run that converged on a
record already in the store, which includes a run whose own PUT landed but
whose reply was lost, a format migration, and an hour that a raw-L0 erasure
rewrite replaced, which is never compacted. For an hour whose reply was lost,
the stored compaction record's creation time, which is read just before the
PUT, gives the publish instant to within the PUT's duration. An
hour still waiting is not in the histogram; the backlog's oldest age covers
it.

**Scratch.** Read these for units the scatter route builds:

- The peak does not depend on `--maintain-scratch-punch`. A unit releases no
  scratch before its last spill write, so `ravel_maintain_scratch_peak_bytes`
  and the line's `scratch_allocated_peak_bytes` equal the spill under `auto`,
  `release` and `off`. Compare the peak with
  `ravel_maintain_scratch_reserved_bytes` to see how much of the reservation
  the unit used.
- What differs between `release` and `off` is how long the space stays
  allocated. `ravel_maintain_scratch_allocated_bytes` shows it over time:
  under `release` it falls through the build, and under `off` it falls only
  when an extent file is truncated or deleted.
- `scratch_allocated_byte_seconds` on the `scatter route built the unit` line
  is that gauge for one unit, integrated from its first spill write to the end
  of its build. Two units of the same spill compare directly; a slower build
  raises it too, so read it beside the build's duration. Divided by
  `scratch_allocated_peak_bytes` it is the number of seconds the unit held the
  equivalent of its peak.
- `ravel_maintain_scratch_punch_calls_total` counts the punches as they
  succeed, so its rate shows a unit's punching while it runs.
  `scratch_punch_calls` gives the figure of one built unit.

The peak and reserved gauges describe the last unit the route built, and are
set when its build ends. The allocated gauge and the punch counter cover every
route unit of the process, failed ones included.

**CPU permit wait.** `ravel_maintain_unit_cpu_permit_wait_seconds` is the
distribution behind the line's `cpu_wait_ns`: one observation per permit, over
every unit, in planning, spill and build. Units on the low-priority pool, the
default beside ingest, take permits, and so do units under
`--maintain-unit-cpu-budget`. Long waits mean the unit has more ready steps
than permits. A process whose units take no permits leaves it at 0.

### Measuring the compaction backlog

`ravel-cli maintain backlog --tenant <t>` reports, for each (shard, ingest
hour) of one tenant and signal, how many rows compaction has rewritten and how
many it still owes. It is read-only: one LIST walk of the signal's commit
prefix and one GET per commit or compaction record, with no claim, no write
and no HEAD request. `--signal` defaults to `logs`; a report that finds
nothing says which signal it looked at and whether that was the default.
Without `--from-hour`/`--to-hour` it reports every hour that has an L0 commit
record; with them it reports every hour in the range that holds any record.
`--now-ns` evaluates the report at a fixed clock instead of the wall clock.

Rows are the `sample_count` each commit record carries, so a count is in
rows, never in records. A compaction record covers the commit records it
names, and only the records the winner rule keeps count: the same
`select_authoritative_compaction_records` selection the catalog fold and
`maintain migrate` use, so a superseded version 1 record and a losing
overlapping record cover nothing. An hour is sealed once a compactor may plan
it under the late-commit fence: past its late-commit cutoff (end of hour plus
the seal margin) plus the 60 s settle allowance. A commit record
whose object-store timestamp is at or past the cutoff is late.

| Field | Counts |
|---|---|
| `committed_rows` | Rows of on-time commit records. Late records are not in it. |
| `late_rows` | Rows of late commit records. Compaction never takes them as inputs, so they are never eligible. |
| `compaction_records` | Compaction records listed in the hour, winners and losers. `winning_compaction_records` counts the winners. |
| `superseded_rows` | Rows of listed commit records a winning compaction record names, each record counted once however many records in a chain name it. A winner that names two of three records supersedes those two only. |
| `eligible_outstanding_rows` | On-time rows no winner names, in a sealed hour whose listing holds no retention tombstone, no compaction record and no rewrite record: the rows a compactor takes on its next pass over the hour. |
| `unsealed_rows` | On-time rows no winner names, in an hour that is not sealed yet and whose listing holds no tombstone, compaction record or rewrite record. They become eligible when it seals. |
| `stranded_rows` | On-time rows no winner names, in an untombstoned hour whose listing holds a compaction record (winning or losing) or a rewrite record, sealed or not. The compactor refuses such an hour before planning it (`AlreadyCompacted` for a compaction record, `RewritePresent` for a rewrite record), so no compactor takes these rows. |
| `sealed` | Whether the hour is plannable at the report's clock. |
| `plannable_since_ns` | When the hour became plannable; `null` before then. |
| `oldest_eligible_age_s` | Seconds since `plannable_since_ns` when the hour has eligible rows, else `null`. Stranded rows do not set it. |

Sealed is necessary for a compactor to take an hour, not sufficient: it also
refuses an hour whose listing holds a tombstone, a compaction record or a
rewrite record. So in an untombstoned hour, `committed_rows` equals the
on-time part of `superseded_rows` plus `eligible_outstanding_rows` plus
`unsealed_rows` plus `stranded_rows`; in a tombstoned hour the last three
are 0. A row only a losing compaction record names is stranded, and so is
an input a compaction run left out of its record (see
[A log object compaction cannot rewrite](#a-log-object-compaction-cannot-rewrite)).
`superseded_inputs_unlisted` counts the
records a winner names that are no longer listed, which is normal once the
sweeper has deleted them. Rewrite records (`rewrite_records`) are counted;
they supersede no rows, and their presence strands the hour's unnamed rows.

The `shards` list gives each shard's eligible and stranded rows, its oldest
hour with eligible rows and that hour's age. `totals` carries `buckets`, the
number of reported buckets, and sums `commit_records`, `committed_rows`,
`late_commit_records`, `late_rows`, `compaction_records`, `superseded_rows`,
`eligible_outstanding_rows`, `unsealed_rows` and `stranded_rows` over them;
its `oldest_eligible_age_s` is the largest shard age, not a sum. `requests`
reports what the run cost: `list_pages`, `get` and `bytes_read` (record bytes
as returned by the GETs, no retries), plus `cache_hits`.

Records are immutable, so `--cache-file PATH` keeps a local JSON file of the
counts read from each record key. A repeat run GETs only records not in the
file, and rewrites the file with the commit and compaction record keys of
the buckets it reported, which lie inside the hour range. A swept record
drops out, and so does every key outside the range of that run. On an unchanged bucket the second run costs its LIST pages
and no GET.

This differs from `ravel_maintain_l0_records_pending`. That gauge counts L0
commit records, not rows, and only in sealed buckets the compactor left
because they hold fewer than `min_compaction_inputs` records, summed over
every tenant and shard one maintenance process owns. It leaves out records
the late-commit fence left out of the plan, so a bucket whose every record
is late adds 0. It is zero for a bucket
the compactor would compact this tick, and for an unsealed bucket. `maintain backlog` counts rows for one tenant in every hour,
whatever the threshold, and splits them by state.

It also differs from the two gauges under
[Whether compaction keeps up](#whether-compaction-keeps-up). Those count
buckets, not rows, over every tenant and shard one maintenance process
scanned, from what its passes found, and they cost no store request.

Three commit records of 5, 7 and 11 rows, one compaction record naming the
first two, 90 s after the hour sealed. The third record is stranded: the
compaction record makes the compactor skip the hour.

```sh
ravel-cli maintain backlog --tenant acme
```

```text
shard=0 hour=490000 sealed=true committed_rows=23 late_rows=0 superseded_rows=12 eligible_outstanding_rows=0 unsealed_rows=0 stranded_rows=11 oldest_eligible_age_s=-
shard=0 eligible_outstanding_rows=0 stranded_rows=11 oldest_eligible_hour=- oldest_eligible_age_s=-
total buckets=1 committed_rows=23 late_rows=0 superseded_rows=12 eligible_outstanding_rows=0 unsealed_rows=0 stranded_rows=11
requests list_pages=1 get=4 bytes_read=900 cache_hits=0
store_calls_by_task: task=harness delete=0 get=4 head=0 list=1 list_delimited=0 put=0
store_calls_by_task: task=unattributed delete=0 get=0 head=0 list=0 list_delimited=0 put=0
```

`--json` prints the same report as one JSON object with `buckets`, `shards`,
`totals`, `requests` and `store_calls_by_task`. The last one, also in the
reports of `maintain copy-census` and `catalog fold`, splits the store calls of
the command by the task they count under
([Object-store contract](../../object-store-contract.md)). It lists each task
that has a call, and `unattributed` always, which is expected to be zero. The
startup read of `sys/tenancy` runs before the count starts and is not in it.
Neither are the calls on the tenant's key-epoch record that `catalog fold`
makes under `--tenant-kms-config`.

### Measuring the copy census of one log bucket

`ravel-cli maintain copy-census --tenant <t> --signal logs --shard <s>
--hour <h>` runs the RLOG copy census over one logs bucket: how much of it a
block-copy path could carry to L1 unchanged, and why the rest could not. It
is read-only: LIST and GET requests, no claim and no write. The census
definitions are in `benchmarks/rlog-compaction/README.md`, "Copy census".

The command takes the inputs a compactor would plan from. It lists the
bucket, drops the late commit records (object-store timestamp at or past
the late-commit cutoff), reads the remaining commit records, and puts them
in canonical order, `(writer_id, writer_epoch, writer_seq)`, the order the
compactor loads them in. Each record names its data object, and the census
reads the objects in that order. Object key order is not canonical order: a
writer epoch is not zero-padded in the key, so epoch 10 lists before
epoch 9.

It refuses a bucket a compactor would not plan, before reading any data
object:

- a signal other than `logs`;
- an hour that is not sealed at the command's clock (`--now-ns`, default
  the wall clock), or at the store's own clock when the store reports one
  after the listing;
- an hour whose listing holds a retention tombstone, a compaction record or
  a rewrite record;
- an hour with no on-time commit record.

`--min-block-rows N` (default 1024<!-- pin: cli:maintain copy-census:--min-block-rows -->) is the census's minimum-rows rule.
Without `--what-if` the command classifies blocks only, and `what_if` and
`stream_order` are null. With it, the command also reads every input's
BLOCKS section and reports the what-if tables and the stream-order table:

| Field | Counts |
|---|---|
| `stream_order.rows` | Rows decoded, over every input. |
| `stream_order.out_of_order_rows` | Rows whose ts is strictly below the largest ts an earlier input (in canonical order) carried for the same stream. An equal ts is in order. |
| `stream_order.streams`, `streams_out_of_order` | Streams with at least one decoded row, and those with at least one out-of-order row. |
| `stream_order.max_stream_out_of_order_rows` | The most out-of-order rows in one stream. |
| `stream_order.max_displacement_inputs` | The largest distance, in inputs, from an out-of-order row's input back to the earliest input that carried a larger ts for its stream: how far back an ordered merge has to reach for that row. |
| `stream_order.footer_out_of_order_inputs` | Positions of inputs whose footer `min_ts` is below the largest footer `max_ts` of an earlier input. Footer bounds only: it can list an input that has no out-of-order row. |

The report also carries `commit_records`, `late_commit_records_excluded`,
`inputs` and `copy_census` (the classification totals and reasons).
`requests` splits the cost by phase: `list` and `record_read` (the commit
records) count calls and response body bytes, and `census_catalog`,
`census_exact` and `census_what_if` count the census's GETs and their body
bytes. LIST pages report 0 bytes, and a retry inside the store client is
not counted. `store_calls_by_task` splits the same calls by issuing task and
operation. `--json` prints the report as one JSON object; without it the
command prints one line per section.

### A log object compaction cannot rewrite

The RLOG writer refuses a `stream_attrs` blob the reader cannot decode (a
resource or scope attribute nested past the decoder's cap, or a scope name or
version that is not UTF-8). A log object written before the writer checked
this can still carry one, and compaction cannot write its records
into an L1 segment. Compaction leaves that object out of the merge and merges
the rest of the bucket. The compaction record does not name the skipped object,
so no sweep deletes it as superseded, and the catalog keeps serving it as an
L0 object.

Queries still read the object. A query that has to decode its stream
attributes fails with a typed error rather than returning its records: a SQL
query that projects `attrs` or a declared attribute column, a metric query
over logs that decodes the object's stream labels, and a logs query while an
erasure request is pending for the tenant's logs. These failures do not depend
on compaction: they are the same whether or not compaction has skipped the
object.

What an operator sees:

- `ravel_maintain_compaction_inputs_skipped_total{signal="logs",reason="unwritable_stream_attrs"}`
  (or `signal="audit"` for the query-audit shard) moves by one per skipped
  object. The counter is per process and resets to 0 on restart. Each object
  counts once per process, and only when compaction reads it: once the rest of
  its bucket is compacted no later evaluation reads the object, so after a
  restart the counter stays at 0 while the object remains. Alert on an
  increase, not on a level.
- One `WARN` line per object per process, `compaction skipped an input object
  it cannot rewrite`, carrying `object_key` (the object's storage key),
  `reason` and `error` (the decoder's refusal), with the bucket's signal,
  shard and hour. The warning line is the durable trace of a skip; the counter
  is not.
- The rest of the bucket compacts as usual when at least
  `min_compaction_inputs` (default 2<!-- pin: const:compact.min_inputs -->) healthy inputs remain. When fewer remain,
  including when every input is such an object, nothing is published and the
  bucket reports below-minimum. `ravel_maintain_l0_records_pending` then counts
  the healthy inputs that remain and not the skipped objects, so a bucket whose
  inputs are all skipped adds 0 to it. The process that skipped the object does
  not read it again; a bucket left this way has no compaction record, so each
  new process, and this one after a restart, reads the object once, counts it
  and warns.
- The evaluation that reads and skips the object takes and completes the
  bucket's claim, as any compaction does. A later evaluation, in the same
  process, of a bucket left below the minimum by its skipped objects returns
  before the claim and takes none.
- A bucket whose listing holds fewer than `min_compaction_inputs` L0 records
  is never read by compaction, so an object of this kind alone in such a bucket
  is not counted or warned. It is counted in
  `ravel_maintain_l0_records_pending` like any other on-time L0 record.

No maintenance path rewrites the object. Retention expiry deletes it with the
rest of its bucket. There is no supported manual procedure to remove or repair
it yet: a data object's key is derived from its content, so it cannot be
rewritten in place, and deleting only the data object leaves its commit record
pointing at an object that no longer exists. Leaving it until retention removes
it changes nothing for reads, since the failures above do not depend on
compaction. The exception is erasure:

- In a bucket with a compaction record, the erasure rewrite rewrites only the
  record's outputs and never reaches the skipped object, so an erasure request
  whose window covers the object stays pending.
- In a bucket with no compaction record (every input skipped, or too few left
  to meet the minimum), the erasure rewrite of that bucket finds the object
  before it merges, writes nothing to the bucket and reports it blocked. See
  [A log object an erasure rewrite cannot
  rewrite](#a-log-object-an-erasure-rewrite-cannot-rewrite).

`ravel-cli maintain migrate`, which skips no input, does not rewrite a bucket
that has no compaction record and holds the object. It skips that bucket,
walks on to the later ones, and leaves the family's floor where it is while
the object remains; the same section describes what it prints. A
`compact-bucket` or `compact-tenant` run skips the object the same
way and logs the same warning, but it is a separate process with no `/metrics`
endpoint, so it moves no server counter.

### A log object an erasure rewrite cannot rewrite

The erasure rewrite of a bucket with no compaction record reads every live L0
object in it. When one of them carries a `stream_attrs` blob the RLOG writer
refuses (the object described in [A log object compaction cannot
rewrite](#a-log-object-compaction-cannot-rewrite)), the rewrite checks every
input before it merges, builds and publishes nothing for the bucket, and
reports the bucket blocked by that object. Unlike compaction, it does not
leave the object out and rewrite the rest.

A blocked bucket writes nothing, so every live object in it, healthy ones
included, stays live. The completion check counts each of them as live raw
L0, so an erasure request whose event-time window reaches any live object of
the bucket stays pending while the object exists: its `.dreq` and its
query-time filter stay, and no `.done` is written. The blocked bucket does
not hold back anything else. Every other bucket of the tenant and signal is
rewritten and verified on the same tick, and a request whose window reaches
no live object of a blocked bucket completes. The pass still takes and
completes the bucket's claim, and counts it like any other.

In a bucket that does have a compaction record the rewrite rewrites only that
record's parts and never reaches the object, so it is not blocked, counted or
warned about there. A request whose window covers the object stays pending in
that case too.

What an operator sees:

- `ravel_maintain_erasure_unwritable_objects_total{signal="logs",reason="unwritable_stream_attrs"}`
  moves by one per blocking object. It counts objects, not passes: each
  object counts once per process however many ticks it blocks. The counter
  resets to 0 on restart, and the first pass after a restart that tries to
  rewrite the bucket for a pending request counts the object again. Alert on
  an increase, not on a level.
- One `WARN` line per object per process, `erasure rewrite of a bucket is
  blocked by an input object it cannot rewrite`, carrying `object_key` (the
  object's storage key, escaped), `reason` and `error` (the decoder's
  refusal), with the bucket's tenant, signal, shard and hour.
- Every request whose window reaches a live object of the bucket stays
  pending with no `.done`, on every tick, while the object exists.

`ravel-cli maintain migrate` skips such a bucket in the same way. The run
prints one line per skipped bucket, followed by a `# ` line that says what it
means:

```
buckets_unwritable_skipped: 1
unwritable_skipped: shard=0 hour=495001 reason=unwritable_stream_attrs object_key="t/.../logs/..."
# Each unwritable_skipped bucket holds a log object whose stream_attrs blob the RLOG writer refuses (issue #2580). ...
```

The walk goes on to the next bucket, and the skipped bucket's below-target L0
records count against `--budget-records` as a migrated bucket's would. The
fresh re-audit counts those records as stragglers, so the floor is not raised
while the object remains. A run that skipped a bucket exits nonzero however it
ended, including a run that stopped on its budget, because a later run that
resumes from the cursor does not name that bucket again. Re-running migrate is
not the remedy.

No maintenance path removes or repairs the object, and there is no supported
manual procedure to remove or repair it yet, for the reasons given in [A log
object compaction cannot rewrite](#a-log-object-compaction-cannot-rewrite):
its key is derived from its content, and deleting only the data object leaves
its commit record pointing at an object that no longer exists. Retention
expiry deletes it with the rest of its bucket. Until then, every request it
holds stays pending, with its `.dreq` and query-time filter in place.

### A live rewrite record that names an absent part

An erasure pass over a bucket whose live rewrite record names a pending
erasure request HEADs each part that record names before it does anything
else with the bucket. When a part is absent, the pass fails with
`RewriteLiveRecordPartMissing`, which names the bucket, the record and the
part, and builds and publishes nothing. The server defers completion: every
pending erasure request of that tenant and signal stays pending (its `.dreq`
and its query-time filter stay, and no `.done` is written), so
`RavelMaintainErasureRequestPastDeadline` fires once the request passes its
deadline. Each later pass fails the same way while the part is absent,
unless the bucket is held, carries a retention tombstone or is not yet
sealed.

No shipped command repairs the part. The superseded-input sweep deletes the
inputs that record supersedes once they pass the protection horizon, which
makes the loss permanent. While those inputs are still stored, place a legal
hold on the bucket's shard (`ravel-cli hold set --tenant <tenant> --signal
<signal> --shard <shard>`): a held bucket keeps the request pending and the
inputs in storage until the part is rebuilt under the same key from them. A
store error on the HEAD also defers completion, for that pass only; the next
pass checks again.

### An input outside this build's reader window

During a rolling upgrade across a format bump, the newer side can write an L0
object whose format version the older side does not read. When compaction on
the older side reads that object's catalog, the reader refuses its version.
Compaction then reads the whole object and compares its blake3 hash with the
`content_hash` in the object's commit record:

- **The hash matches.** The object is intact data that another build reads.
  Compaction holds the bucket: it writes nothing to it and publishes no
  compaction record, and the bucket's outcome is `HeldOutOfWindow`. The scan
  goes on to later hours, which compact as usual.
- **The hash does not match.** Every reader checks the version before the
  footer checksum, so a flipped version byte reads the same as a newer object.
  Only the content hash tells them apart. A mismatch is corruption, and the
  scan fails with the reader's own error, as for any other undecodable input.

For an RLOG input the refused version can also be a section's own version: a
trailer this build reads whose POSTINGS or KEY_IDX section carries a version
this build cannot read. Compaction treats it the same
way, hash check included, and the hold names the section next to that
section's version.

For metrics, a newer writer also stamps its own version on the commit record,
and compaction refuses a record stamped newer than this build writes before it
loads any input. Compaction then asks that input's reader as well. If the
reader refuses the object's version too, the hash decides as above. If the
reader accepts the object, or the hash does not match, the scan fails with
the refusal of the newer record.

Only a version refusal is checked against the hash. Any other decode error
fails the scan, but a held bucket can hide a corrupt input in the same
bucket. For logs and spans, compaction loads a bucket's inputs in their
listed order and stops at the first error, so an intact out-of-window input
listed before a corrupt one holds the bucket and that pass does not report
the corruption. For metrics, a newer commit record stops compaction before
any other input is loaded, so a corrupt input anywhere in the bucket goes
unread for as long as the hold lasts. Either way the corruption surfaces once
the held input no longer stops the load.

What an operator sees for a held bucket:

- `ravel_maintain_buckets_held_out_of_window_total` moves by one per held
  bucket per pass, summed over every signal. The counter is per process and
  resets to 0 on restart. Alert on an increase, not on a level.
- One `WARN` line per held bucket per pass, `compaction held a bucket`,
  carrying `object_key` (the first refused object's storage key) and
  `version`, with the bucket's signal, shard and hour.
- The unit is not counted as stalled. A held bucket is a completed scan, not a
  failed one.

A held bucket is retried on every pass. The scan's advisory cursor does not
move past it, and the memo never records it as finished. The hold ends in one
of two ways:

- **A build that reads the object runs here.** The bucket compacts on that
  build's first pass, once the upgrade finishes.
- **Retention tombstones the bucket.** Compaction skips a tombstoned bucket
  before it loads any input, so no later pass reads the held object for
  compaction. The retention sweep still refuses to delete the out-of-window
  object (see [The format-version hold](#the-format-version-hold)), so the
  data stays in the bucket. With retention off, only the first way ends the
  hold.

Rolling back the newer side does not clear the hold: the object stays in the
bucket, and only a build that reads it can compact it.

Because the memo never records a held bucket as finished, each pass plans it
again: the bucket listing and its commit-record GETs, the input loads up to
the refusal (for metrics, a footer read of the refused object), and, when
maintenance is coordinated, the claim's acquire, renewal and completion
writes under `sys/maintain/claims/`. On top of that, each pass costs a
whole-object GET and a blake3 hash of the held object. That GET is counted
under the `catalog_read` request phase, and the hash runs on the CPU read gate
under the `compaction` site. The data signals already visit every sealed
bucket of a shard on each pass, skipping the ones the memo records as
finished, so a hold adds no other bucket to that walk.
The query-audit shard's compaction pass resumes from its advisory cursor
instead, and the cursor stops before the first held hour. While a bucket is
held, every pass therefore walks again every later hour of that shard, one
bucket listing each, from the held hour to the newest sealed hour. Nothing
bounds that span except the end of the hold: the query-audit shard is never
tombstoned, so for it the hold ends when a build that reads the object runs
here, or when the query-audit age sweep deletes the held record.

`ravel-cli maintain compact-tenant` prints `outcome=HeldOutOfWindow
version=<n>` for a held bucket, with ` section=<name>` appended when `<n>` is
the version of an RLOG section the reader refused rather than the object's
trailer format version, counts it on the summary's
`held_out_of_window` line, and treats it as a success, not a failure.
`compact-bucket` prints `outcome: HeldOutOfWindow`. Neither moves a server
counter. A bucket held for unknown section kinds (below) prints
`outcome=HeldUnknownSection version=<n> unknown_section_kinds=[..]` and is
counted on the same `held_out_of_window` line.

### An input with section kinds this build does not know

A newer writer can add a section kind to an object whose version this build
still reads. The reader skips a section kind it does not know, so the object
decodes, but a rewrite of it would drop that section.
Compaction, the erasure rewrite and `migrate` therefore refuse such an input
before they write anything for its bucket:

- Compaction holds the bucket with outcome `HeldUnknownSection`, carrying
  the object's version and the unknown kinds, and writes no part and no
  compaction record. The version is the one in the object's trailer, the
  version it was written at, not the one its commit record names.
  `ravel_maintain_buckets_held_unknown_section_total`, rendered by a
  `--mode maintain` server, moves by one per held bucket per pass, apart
  from `ravel_maintain_buckets_held_out_of_window_total`. The server's
  per-scan log lines carry it as `held_unknown_section`, apart from
  `held_out_of_window`, as do `ScanReport` and `MaintainReport` in the
  library. One `WARN` line per held
  bucket names the object and the unknown kinds. The bucket is retried on
  every pass, as an out-of-window input is, and compacts once a build that
  knows the section kinds runs here.
- `migrate` holds the bucket under the `unknown_section` reason, with the
  object's key, its trailer version and the unknown kinds, and raises no
  floor while it holds it. A `--reencode-compaction-parts` run holds such a
  bucket the same way and goes on with the rest of its walk.
- The erasure rewrite fails with an `UnknownSectionKinds` error when it
  reads the input's catalog, before it builds or writes anything.

The check runs with or without a compat policy.

## Garbage collection and retention

Ravel deletes data through two independent triggers. The maintenance loop or
the matching one-shot command drives both. Objects are immutable throughout:
deletion removes whole objects and nothing is ever modified in place.

**Age-based retention.** If a sealed bucket's newest event is older than the
tenant's retention window, Ravel writes a durable retention tombstone for it.
The tombstone immediately excludes the whole bucket from new query snapshots.
Retention is off by default. See
[configuring it](configuration.md#age-based-retention) for the flags and the
floor that its window is validated against. Retention runs before compaction,
so an expired bucket is tombstoned and not compacted first.

**The sweeper** is the only component that issues a delete. Each of its three
rules re-verifies its precondition against a fresh listing immediately before
each delete, and every delete is idempotent:

1. **Orphan collection**: an L0 data object with no commit record, older than
   `grace + max_flush_lifetime`. The writer interlock guarantees that such an
   object can never gain a commit record later, so deleting it cannot orphan a
   future reader.
2. **Superseded-input sweep**: the L0 commit records and data objects that a
   compaction record names, once `now >= record.created_unix_ns +
   protection_horizon`. Records are deleted before data objects, so a crash
   mid-sweep never leaves a commit record pointing at a deleted object.
3. **Unreferenced L1 cleanup**: an L1 object that no compaction record in its
   bucket references, once a compaction record exists for that bucket and the
   object is older than `grace + max_compaction_lifetime`.

Retention's own physical sweep deletes everything in a tombstoned bucket: L0
records, compaction records, L0 data, L1 segments, and the tombstone last. It
does so once `now >= retired_at_ns + protection_horizon`, and only after a
verifying listing shows the bucket empty but for its tombstone.

On the logs signal, rule 3 and retention's physical sweep also list and
delete the count indexes under `cidx/`.

### A refused count-index listing

If the store refuses the LIST of a `cidx/` prefix with access denied,
retention and the unreferenced-part sweep delete everything else as usual.
Retention also keeps the bucket's tombstone until the grant is fixed, because
it cannot tell whether an index is left. Queries do not read a bucket that
holds a tombstone. In v0.39.0 the same refusal stopped both passes: every logs
retention pass failed before its first delete, so expired logs data stayed
past its window. Any other error on that LIST, such as a timeout
or a throttle, still fails the pass, and the next pass retries it.

The refusal is reported in four places:

- One `WARN` line per pass for each tenant, signal and shard, starting `the
  store refused the LIST of a count-index prefix`. Its `prefix` field is the
  first prefix refused and its `site` field is `retention` or `sweep`.
- `ravel_maintain_count_index_list_refused_total`, by `signal` and `site`, on
  `/metrics`. It rises by one for each such line.
- The shipped alert `RavelMaintainCountIndexListRefused`, by `signal` and
  `site`, severity warning. It fires when that counter increased in the last
  30 minutes, so one refused pass is enough.
- The panel "Refused count-index listings" in the Maintenance row of the
  shipped dashboard, which plots the increase the alert reads.

The alert means that the store refuses the maintain role the LIST. The usual
cause is a role copied before the `t/*/l/cidx/*` grants were added. The alert's
window is more than five times the longest pause between two passes at the
default `--maintain-interval-secs` of 300 <!-- pin: server:--maintain-interval-secs --> (330 s with jitter), so it stays
firing while every pass is refused, unless a pass takes more than about 20
minutes. If you raise the flag, widen the window to match. A logs shard with no
recent and no expired hours is listed only by the full sweep, every
`--maintain-interior-reverify` (6 h by default), so if only such shards are
refused, the alert clears and fires again on that cadence.

An access-denied answer can also come from a bad credential or an explicit
deny in a bucket or organisation policy; the line's `error` field carries the
store's error code. Each bucket held this way is revisited on every
retention pass until the LIST is allowed, so the requests a pass makes grow
by one bucket per logs shard-hour that expires meanwhile.

To fix it, give the maintain role list, read, write and delete on
`t/*/l/cidx/*`, beside the `l1/` entries of
[`deploy/iam/maintain.json`](../../../deploy/iam/maintain.json). No restart is
needed: the next pass lists again, and the counter stops rising. The next
retention pass over a held bucket finishes its sweep, and the alert clears
once the last refusal is more than 30 minutes old.

An index left behind while the LIST was refused is collected once the grant is
in place:

- In a bucket whose tombstone retention kept, the next retention pass over the
  bucket deletes the index and then the tombstone.
- In a bucket that is not retired, the next sweep that covers the hour deletes
  an unreferenced index under rule 3's conditions.

Until then, a bucket with a kept tombstone counts as retired, not as an error
or as compaction backlog. It still counts in
`ravel_maintain_retention_lag_seconds`, which keeps climbing until the grant
is fixed: a count index holds words taken from the log bodies, so an index in
that bucket is derived data past its retention window.

### The format-version hold

Before its first delete, the retention sweep reads the trailer of every data
object in the bucket, one 16-byte ranged GET per object. It checks the
format version against the running build's reader window for the bucket's own
format: metric segments for metrics, log segments for logs, span segments for
spans.

If any object carries a version that this build does not read, the sweep
holds the bucket:

- It deletes nothing in that bucket and leaves the tombstone in place.
- It logs a warning that names the versions.
- It counts the objects on
  `ravel_maintain_retention_held_out_of_window_objects_total`, once per
  object per pass. A rising total means retention is holding data past its
  window: finish the upgrade, complete `maintain migrate`, or roll back.

Such an object is usually not corrupt. The other side of a rolling upgrade, or
the build that a rollback returns to, reads it. A binary rollback across a
format bump therefore loses queryability and not data, for all three signals.
The rolled-back build cannot query the newer objects, but it does not delete
them. The bucket is retired normally once a build that reads them runs again.

An object at a retired version older than this build's window is held the
same way. Neither finishing a rollout nor rolling back clears that hold,
because no current build reads the object.

A trailer with a bad magic, signal, reserved field or footer length is
corruption and is swept as usual. The check reads the trailer only, not the
footer checksum. Damage confined to the version field therefore reads as an
unreadable version and holds the bucket.

The query-audit age sweep applies the same hold to the expired audit records
it would delete. It probes the trailer of every L0 and L1 data object those
records name, and one object outside this build's reader window holds the
whole ingest hour: no record or object in that hour is deleted that pass, and
later hours are still swept. Each held object is counted on the same
`ravel_maintain_retention_held_out_of_window_objects_total` counter. A corrupt
audit object is deleted as before.

Compaction holds a live bucket with such an input too, and checks the
object's content hash to tell an out-of-window object from a corrupt one. See
[An input outside this build's reader
window](#an-input-outside-this-builds-reader-window).

### The alerts shard

The same three rules sweep the alerts shard on every tick, for each tenant
whose alert unit the process owns, whatever `--alert-retention` is. The alert
evaluator can abandon a write under any window, and this sweep reclaims it.

A full sweep of that shard costs six listings, also when the shard is empty.
A tenant with nothing to sweep therefore pays two bounded listings instead:

- One of its whole alert keyspace (`t/<tenant_hash>/a/`), which holds every
  commit record, L0 data object and L1 segment that the rules look at.
- One of the quarantine copies taken from it.

When both come back empty, the sweep is skipped for that tick. When either
listing fails, the sweep runs, because a failed listing has not shown the
keyspace empty.

| Tenant | `--alert-retention` | Cost per tick |
|---|---|---|
| Runs alert rules | Nonzero | The sweep, without the two extra listings. The tenant has an alert state memo under that keyspace, so the memo read already shows that the keyspace is in use and the sweep runs without the two extra listings. |
| Runs alert rules | `0` | Seven listings. No memo is read, so the tenant pays the keyspace listing and then the sweep's six. |
| No alert rules | Default 90-day <!-- pin: server:--alert-retention --> window | One memo GET and three listings: the retention sweep's own check of the alert commit prefix, then the two above. |
| No alert rules | `0` | Two listings. |

For 1000 tenants with no alert rules on a 5-minute tick, that is about 3000
LIST requests per tick on the default window, and 2000 <!-- pin-allow: derived: 1000 tenants x 2 listings --> under
`--alert-retention 0`. Running the sweep costs about 7000 and 6000.

### The two timing values

- `grace`, default 24h<!-- pin: const:gc.grace -->, is the floor for the orphan and unreferenced-L1 age
  gates.
- `protection_horizon`, default 25 h 5 min<!-- pin: const:gc.default_protection_horizon -->, is the gap between a deletion
  anchor and physical deletion. The default is `max_query_duration` 1 h <!-- pin: const:gc.max_query_duration --> plus
  `grace` 24 h <!-- pin: const:gc.grace --> plus the 5 min <!-- pin: cli:gc-config set:--clock-skew-allowance --> clock-skew allowance. The anchor is a compaction
  record's creation time, or a tombstone's retirement time. A query resolved
  just before the anchor then still has time to read the inputs that it
  pinned.

Both are `ravel-server` flags, `--gc-grace` and `--gc-protection-horizon`, and
the compactor uses them. **In a process that runs the maintenance loop
(`--mode maintain`, and `--mode all` without `--disable-maintenance`) each
one must equal the value stored in the durable `sys/gc` object or the process
refuses to start.** The
query deadline must also be less than or equal to the stored maximum query
duration. A horizon change is therefore a two-step operation and not a rolling
configuration change. See
[the configuration page](configuration.md#retention-and-garbage-collection-configuration)
for the order to change them in.

`ravel-cli maintain sweep` reads the same `sys/gc` object:

- It sweeps on the stored protection horizon, grace and maximum flush
  lifetime.
- It refuses before it sweeps when the stored horizon does not cover its own
  5 min clock-skew allowance.
- It also refuses when the stored horizon is below its 1 h maximum compaction
  lifetime plus four times that allowance (1 h 20 min). The server's maintain
  mode runs the same checks at startup.
- On a bucket with no `sys/gc`, it bootstraps the object from the maintain
  defaults, as the server does. A `--dry-run` uses those defaults and does not
  write the object.
- The stored maximum query duration and HEAD cache TTL set its pinned-query
  window, as they do the server's.

`ravel-cli gc-config set` refuses, and writes nothing for, a protection
horizon below either of the two bounds that
[the configuration page](configuration.md#retention-and-garbage-collection-configuration)
gives. Both bounds use the 5 min default skew allowance unless
`--clock-skew-allowance` is given, and the second is checked against this
build's compiled 1 h maximum compaction lifetime. The second bound binds only
a deployment that shortens `max_query_duration` and `grace` far below their
defaults. The maintain process and `maintain sweep` re-check both bounds at
startup against their own values.

### The pinned-query window

The retention and superseded-input sweeps do not delete an object at the
moment that the live HEAD stops naming it:

1. The first pass that finds the object unnamed writes an unnamed-since marker
   under `t/<tenant_hash>/<signal>/maint/unn/` and holds the object.
2. A later pass deletes the object once `max_query_duration + head_cache_ttl
   + 4 * clock_skew_allowance` has passed on the sweeper's clock. That is
   1 h 20 min 30 s with defaults.

Expect every expired bucket and superseded object to report `pinned_window`
for at least one pass. The window delays each deletion as follows:

- **Retention.** Retention re-evaluates a tombstoned bucket on every maintain
  tick, so its physical deletion lands about one window after its horizon.
- **Superseded inputs in an interior hour.** The superseded-input sweep
  reaches an interior hour only on the full sweep
  (`maintain_interior_reverify`, default 6 h<!-- pin: server:--maintain-interior-reverify -->). One full sweep writes the
  marker and a later one deletes once the marker has aged. An interior
  superseded input therefore goes up to two full-sweep intervals after its
  horizon.
- **Erasure requests.** An erasure request's `.dreq`, which carries the
  subject identifier, is kept until every chain that it holds has a marker
  older than the window. It stays that much longer too.
- **One-shot sweeps.** A one-shot `ravel-cli maintain sweep` writes the marker
  and holds on its first run. A second run after the window has passed
  deletes. `--dry-run` writes no marker.

The maintain role needs delete and list on `t/*/*/maint/*`
(deploy/iam/maintain.json). A refused marker delete keeps a retention
bucket's tombstone on every pass. It also blocks, on every pass, a candidate
whose marker must be replaced.

The guarantee is complete only once every maintain process runs a build with
the gate and `sys/gc` has been moved to format version 2 (below). Until then an
older maintain process can still delete by the old rule, with no window, beside
a newer one.

### Upgrading `sys/gc` to format version 2

`sys/gc` format version 2 records the HEAD cache TTL that every query-mode
server process is held to. A fresh bucket is still bootstrapped at version 1,
which records none. Against version 1, a query-mode server process is held to
the compiled default of 30 s<!-- pin: const:catalog.head_cache_ttl -->.

The upgrade is one-way. A build that reads only version 1 refuses a version 2
object, and nothing writes version 1 back. In order:

1. Upgrade every `ravel-server` process in every mode (`gateway`, `query`,
   `maintain`, and the combined `all` mode) to a build that reads version 2.
   Each reads `sys/gc` at startup and refuses to start on a format version
   that it does not know.
2. Upgrade every `ravel-cli` binary that reads `sys/gc` (`gc-config show` and
   `set`, `parquet sweep`, `maintain sweep`) to a build that reads version 2.
   `ravel-cli gc-config show` prints the stored `format_version`.
3. Run `ravel-cli gc-config set` with the current values and
   `--head-cache-ttl <duration>`, for example `--head-cache-ttl 30s`. This
   writes version 2. The value must be at least 30 s, this build's own query
   HEAD cache TTL, which no server flag lowers. `set` refuses a smaller value,
   because every query process would then refuse to start.

After step 3:

- An older build refuses to start against the bucket.
- A query process whose catalog runs on a HEAD cache TTL above the recorded
  one also refuses to start.
- A later `gc-config set` without `--head-cache-ttl` keeps version 2 and the
  recorded TTL.

## The at-rest integrity scrubber

The scrubber re-verifies stored bytes on a schedule. Without it, the checksum
hierarchy (a whole-object hash at write time and per-section checksums on
read) is verified only when a query touches the covered bytes, and bytes that
nobody queries are never checked. The scrubber runs only in a maintaining
process (`--mode maintain`, or `--mode all` without
`--disable-maintenance`), spawned per process alongside the maintenance loop.

It detects and never repairs. An anomaly is reported. There is no redundant
copy to repair a corrupt segment from.

Each tick, the scrubber re-discovers tenants from storage. For every unit, it
verifies a bounded slice of that shard's committed data objects:

- The slice covers the L0 segments plus the compaction and rewrite output
  parts that the catalog still serves. It excludes a superseded generation's
  parts, an overlap loser's parts, and every part in a tombstoned bucket.
- The check is a section checksum re-check plus a whole-object rehash against
  the recorded content hash.
- The [observability guide](../observability.md) records the lineage filter
  and the `level` label that a mismatch is counted under.

A persisted per-shard cursor in object storage holds a start-after marker.
Each tick lists the shard's commit records strictly after the marker and
stops once the tick's budget is filled. Apart from the count that opens a
rotation, a tick's LIST and GET count therefore follows its budget and not
the corpus size. When the listing runs out past the marker, the rotation
rolls over and the next tick starts again from the head. Every object is
visited once per rotation.

The budget is recomputed every tick (hourly, or every `P` when `P` is shorter)
from what the rotation has observed:

- Every rotation opens with one LIST-only pass that counts the shard's listing
  entries. This pass lists the whole commit prefix, once per rotation.
- Every later tick recounts the rotation's tail window with another LIST-only
  pass, and adds the window's growth to the rotation's estimate. The tail
  window is the last two ingest hours that the previous count met, plus
  anything after them.
- A shard that keeps committing raises its own budget. A commit from any
  writer in those hours is counted. One that lands behind the marker is
  counted too, although it waits for the next rotation, so the estimate errs
  high.
- The rotation is allotted `min(P, retention / 2)` (see below). A tick can
  consume the entries still to cover divided by the ticks left before that
  deadline, never fewer than the sustained rate `ceil(estimate * tick /
  window)` and never more than four times it, and it can issue eight store
  requests per allowed entry.
- These count against the request cap: every listing page that the walk draws
  (an hour re-list included), every record GET attempt whether it succeeded or
  not, and four requests per object verified. The LIST-only count passes do
  not.
- A tick always attempts at least one unit, even one that alone exceeds the
  budget.
- When the entries that a tick would need exceed four times the sustained
  rate, the rotation cannot finish inside its window. The tick logs both
  numbers with the window and `--scrub-period`, and increments
  `ravel_scrub_behind_total`.

The scrubber handles a failed GET by its error:

| Failure | What the scrubber does |
|---|---|
| A retryable error (throttled, timeout, transient) on a commit record or on an object that it names | Stops the tick with the marker behind that unit. The next tick retries all of it. |
| Six consecutive held ticks on one unit | The next tick moves past the unit and counts each of its records and objects that still fails on `ravel_scrub_unreadable_total{reason="retry_exhausted"}`. |
| Any other GET error except not-found, or a record whose bytes do not decode | Counted once on `ravel_scrub_unreadable_total`, at the level of the object or record that failed, with `reason="access_denied"` or `reason="permanent"`. The marker moves past it, so one unreadable record cannot pin the rotation. |
| A record or object deleted after it was listed | Logged and skipped. |

Six held ticks are six hours of tick cadence at the default one-hour tick, and
less when a short `--scrub-period` shrinks the tick.
`ravel_scrub_marker_held_ticks` reads the current count for the signal's worst
shard. Unreadable records and objects are not counted on
`ravel_scrub_checksum_mismatch_total`, which counts only bytes that were read
and did not match.

### Sizing `--scrub-period`

The period `P` sets the scrubber's read budget and the worst-case staleness
before any given object is re-verified. The content tier must read each
object in full to rehash it:

```
sustained scrub read bandwidth = corpus_bytes / P
```

A larger corpus or a shorter `P` costs proportionally more read bandwidth.
The default is `7d`<!-- pin: server:--scrub-period -->. A zero or unparseable duration fails startup.

A tenant with a retention window gets a shorter rotation when half that window
is shorter than `P`: the rotation is allotted `min(P, retention / 2)`.

- The walk goes oldest hour first. A rotation as long as the retention window
  would reach each object at about the age at which retention deletes it. Half
  the window reaches every object by about half its retained life, while the
  rotation keeps pace.
- A 7-day retention with the default `P` therefore rotates every 3.5 days<!-- pin-allow: derived: half the 7-day retention -->, at
  twice the read bandwidth that the formula above gives for `P`.
- A retention window whose half fits in a single tick gives every tick the
  budget of a whole rotation. Every tick then normally walks a full rotation,
  including the LIST-only count of the whole commit prefix that opens it. That
  count's cost is not charged against the tick's budget.

The scrubber is the one scheduled task whose cost scales with data volume and
not with metadata volume. Size `P` against the corpus that you have, and watch
`ravel_scrub_cursor_position` to confirm that rotations keep pace.
[The observability guide](../observability.md) catalogues that gauge, the
held-ticks gauge, and the five scrubber counters. The alarms that matter are
in [troubleshooting](troubleshooting.md).

### Cursor compatibility across builds

A cursor written by an earlier release (0.18.0 or before) loads with defaults
for every field that it lacks, and its progress restarts. The next tick opens
a fresh rotation from the head of the shard.

During a mixed-version rolling upgrade, each version's cursor write drops the
fields that only the other version knows. The rotation therefore restarts
each time a shard's ownership flips between versions. Nothing is corrupted,
and the cursor stays in object storage throughout. Once every maintain process
runs one version, the rotation proceeds normally.

### No policy change needed

Enabling the scrubber requires no storage-policy change:

- Its reads, commit records and data objects, are covered by the Maintain
  role's existing read and list grants.
- Its one write, the per-shard cursor, is under the existing `maint/` control
  prefix, which the Maintain role's write grant already names.

## Writer versions under `sys/compat`

`sys/compat` records which format version each family is written at.
`ravel-maintain` reads it through a compat policy,
`CompactorConfig::compat_policy`. A `ravel-server` that runs the maintenance
loop (`--mode maintain`, and `--mode all` without `--disable-maintenance`)
installs one on a keyed bucket (one started with `--tenant-hash-key-file`) and
renders the counters below on `/metrics`. Of the `ravel-cli` maintenance
commands only two forms of `maintain migrate` install one.
`--reencode-compaction-parts --count-index-build` does for the buckets it
re-encodes, and only where it builds their count index
([Keeping the count index of re-encoded parts](#keeping-the-count-index-of-re-encoded-parts)).
`--body-paths` does for every bucket it rewrites
([Adding declared body paths to stored logs](#adding-declared-body-paths-to-stored-logs)).
With no policy,
every maintenance writer writes exactly the bytes it wrote before the policy
existed, except that an input with unknown section kinds is held (see
[An input with section kinds this build does not know](#an-input-with-section-kinds-this-build-does-not-know)).

Under a policy, each maintenance run takes its write versions once, at its
start, before its claim and before any PUT: compaction, the erasure rewrite,
`migrate` and its re-encode, and the query-audit, reshard-audit and
legal-hold writers. The run keeps those versions to its end, even if the family is
activated again while it runs. A run is refused at its start when:

- the process's last successful read of `sys/compat` is 10 minutes old or
  older, or no read has succeeded, unless the view is blind and the
  bucket's provisioning record carries no `compat_epoch` (`view_stale`).
  The view is blind while no read has succeeded, no GET of `sys/compat` has
  returned an object, and the latest failed read, if any, was an
  `AccessDenied`;
- `sys/compat` is missing while the bucket's provisioning record carries a
  fence (`compat_record_missing`);
- a family's active version is one this build cannot write
  (`active_version_not_writable`);
- the run's publish lifetime is longer than the `max_publish_lifetime`
  recorded in `sys/compat` (`publish_lifetime_above_compat`). The
  audit and legal-hold writers' lifetime is their 30 s write budget,
  and the build refuses to compile if that budget is not inside the default
  1 h<!-- pin: const:compat.publish_lifetime -->.

A refused run writes nothing. It counts once under
`ravel_compat_publish_refused_total{family,reason}`, with the reason in
parentheses above, and logs one `WARN` line, `refusing to publish under the
sys/compat write policy`. The maintenance loop counts a refused compaction
as no run and goes on with the rest of the pass. A refused erasure leaves
its request pending, so a later pass tries it again.

During the run, every PUT attempt, retries included, checks the view's age
first, under the same rule. A view that reaches 10 minutes refuses the PUT
and abandons the run (`view_stale`) once it has seen a record, or when the
bucket's provisioning record carried a `compat_epoch` at the run's start or
the run owes the bucket a fence. A store that was never activated keeps
writing at its baseline. A record PUT is also abandoned once the recorded
`max_publish_lifetime` has passed since the run started
(`publish_lifetime_expired`). Data objects already written by an abandoned
run are unreferenced, and garbage collection removes them as orphans.

When a run writes a version above the family's baseline and the bucket's
provisioning record is fenced below the epoch at which that family was
activated (its `activated_epoch` in `sys/compat`), the run raises the
bucket's fence to that epoch before its first PUT. When a run writes more
than one such family, the fence goes to the highest of their activation
epochs. The fence is one conditional write, not retried. If it fails, the
run is refused (`fence_failed`) and nothing is written.

The `compaction-record` family is a ceiling for compaction and `migrate`,
not a version they write. A compaction record is written at the version
its content needs: version 1 for a plain compaction, version 2 for a
`--reencode-compaction-parts` run, and version 3 for any of them whose
record names a count index (with `count_index_build` on and `didx`
active). Compaction and `migrate` are refused
(`active_version_not_writable`) when `compaction-record` is active at a
version this build cannot write. Activating `compaction-record` at 2 or 3
does not by itself make a plain compaction write version 2 or 3 records
(only a record that names a count index is version 3), and a plain
compaction owes the bucket no fence for it. A `--reencode-compaction-parts`
run started on its own writes `compaction-record` rather than taking it as
a ceiling, so it raises the bucket's fence as described above. The erasure
rewrite treats `rewrite-record` the same
way: it writes version 1 rewrite records, or version 2 when the record
names a count index (with `count_index_build` on and `didx` active), is
refused (`active_version_not_writable`) when `rewrite-record` is
active at a version this build cannot write (it writes 1 and 2), and owes
no fence when `rewrite-record` is activated.

Two more refusals apply to migration:

- `migrate --target-version` refuses a target that is not the family's
  active version (`target_not_active`), before it lists anything.
- `migrate --reencode-compaction-parts` writes version 2 compaction
  records, so it is refused unless the `compaction-record` family is active
  at 2 or 3 (`compaction_record_not_active`).

`ravel_maintain::background_migrate_unit` is the background form of
`migrate`: one budgeted walk toward the family's active version, for one
tenant, signal and family. It does nothing without a policy, reads only the
provisioning record once the family's floor has reached the active version,
and reports a refused run as an outcome rather than an error. While
`sys/compat` marks the family's certificate `contradicted`, it walks the
bucket even when the floor has reached the active version: a late write
landed below the floor, so the floor no longer proves the bucket clean. It
walks a contradicted family once per certificate and late-write watermark:
a walk that drains with no bucket held and whose re-audit finds no
straggler records the certificate version, certification time and
watermark it ran under at the
migrate cursor key, and later calls skip the family (a cursor GET, no LIST)
until one of the three changes. A walk that leaves a straggler, such as a
late write in an hour not yet sealed, records nothing, so the next call
walks again. A failed read of that record walks the family.

### Compat maintenance units

A maintaining process started with `--tenant-hash-key-file` runs one
`sys/compat` maintenance task beside the maintenance loop. The task waits
until the process is in the maintain live set, then ticks once an hour,
starting at once. Each tick reads
`sys/compat` and, for each of `rseg`, `rlog` and `rspan` whose entry
carries a certificate, runs two steps. One live maintain process owns each
family, through the unit key `compat-late-write/<family>`:

1. **The late-write pass**, when the watermark
   (`late_writes_verified_through_unix_ns`) is at or below the
   certificate's certified time, or is a day old. The pass
   (`ravel_maintain::late_write_pass`) lists the commit, compaction and
   rewrite records of every signal of the family, GETs those whose
   `LastModified` is after the watermark minus the clock-skew allowance,
   and on a clean result CAS-advances the watermark to its own start. A
   record below the
   certified version sets `contradicted` on the family entry and logs an
   `ERROR` line naming up to five record keys. The remedy: roll back to
   the release that reads both versions, `migrate`, and re-certify.
2. **Certify finalization**, on an uncontradicted family. A `certify` run
   whose certificate CAS landed but whose format-floor raises did not
   finish reports `FinalizationPending` until a late-write pass that
   started after the certificate has completed. The first tick after that
   pass finishes the raises. With no raises pending, the step is refused as
   already certified and writes nothing. It never starts a census.

The tick logs each step: one `INFO` line per completed pass (records
examined, new watermark) and per finished or pending finalization, and one
`WARN` line per failed step, which the next tick retries. The watermark,
`contradicted` and finalization-pending state of each certified family also
render on the maintain process's `/metrics` as
`ravel_compat_late_write_watermark_seconds`,
`ravel_compat_late_write_watermark_age_seconds` (scrape time minus the
watermark; above 25 hours, passes are not completing),
`ravel_compat_certificate_contradicted` and
`ravel_compat_certify_finalization_pending`
([observability guide](../observability.md#format-write-policy-ravel_compat_)).

With `--background-migrate`, each tick also runs `background_migrate_unit`
for each provisioned metrics, logs and spans signal of every discovered
tenant whose fold unit this process owns, with a budget of 10,000 L0
records per tenant and signal. A walk the budget stops resumes from its
cursor on the next tick. Each walk logs one `INFO` line, or a `WARN` line
naming the held buckets when some were held; a unit already at the active
version logs nothing. The flag is refused outside a maintaining process
and without `--tenant-hash-key-file`. It is off by default.

## Format migration

```sh
ravel-cli maintain migrate --tenant <t> --signal <metrics|logs|spans> \
  [--shards <n>] [--target-version <n>] [--family <name>] [--budget-records <n>] \
  [--no-claim] [--dry-run] \
  [--reencode-compaction-parts [--count-index-build]]

ravel-cli --tenant-hash-key-file <key> maintain migrate --tenant <t> \
  --signal logs --body-paths \
  [--shards <n>] [--budget-records <n>] [--no-claim] [--dry-run] \
  [--reencode-compaction-parts]
```

The second form is a job of its own, described under
[Adding declared body paths to stored logs](#adding-declared-body-paths-to-stored-logs).
The rest of this section is about the first form.

`migrate` raises a `(tenant, signal, format family)`'s recorded format floor to a
target on-object format version. One invocation:

1. Walks buckets in shard and ingest-hour order from a durable cursor. It
   rewrites every sealed, un-tombstoned bucket that still has an L0 commit
   record below the target version and served raw.
   - A bucket that already carries a compaction or rewrite record is visited
     too, because a record can leave an input served raw.
   - The rewrite reuses the compaction rewrite primitive. It is bucket-atomic
     and produces a compaction record as compaction does.
   - Some buckets serve nothing below the target raw, carry no rewrite
     record, and have compaction records that hold parts below the target.
     With `--reencode-compaction-parts`, the walk re-encodes such a bucket
     (see [re-encoding compaction parts](#re-encoding-compaction-parts)).
     Without the flag, it reports the bucket as `reencode_blocked`.
2. Stops early and persists the cursor once `--budget-records` is spent. `0`,
   the default, is unlimited. Run the command again to resume.
3. Once the walk drains, re-audits fresh. It raises the floor only if that
   re-audit finds zero records below the target.
   The raised floor records that re-audit as its basis: the live entries it
   counted (live L0 commit records plus every compaction and rewrite part),
   the newest creation time among its records, and the shard range it
   scanned.

Some buckets cannot be carried forward by this build. The walk holds such a
bucket: it writes nothing there, logs a warning, and goes on to the next
bucket. Each hold has one of three reasons:

- `input_out_of_window`: an input data object's format version, or the
  version of an RLOG section it carries, is outside this build's reader
  window. A part that `--reencode-compaction-parts` would re-encode is held
  under this reason only when its bytes match the content hash its record
  carries.
- `newer_than_writable`: a metrics input's commit record, or, for any
  signal, a part of the compaction record that `--reencode-compaction-parts`
  would re-encode, is recorded at a format version above the one this build
  writes.
- `corrupt_input`: an input data object fails to decode, or a part that
  `--reencode-compaction-parts` would re-encode fails its content hash
  check. The re-encode checks the hash of every metrics part, and of a logs
  or spans part when the reader refuses its version.

A run that held any bucket does not re-audit and does not raise the floor,
whatever the rest of the walk found. It prints its report, then one line per
held bucket, and exits nonzero:

```text
held: shard 0 hour 100 reason=newer_than_writable record_key="t/.../l1.d060aa3a8525ee29.cmt" version=6
```

The detail after the reason is `object_key=` and `version=` for
`input_out_of_window`, followed by `section=<name>` when the version is that
RLOG section's and not the object's trailer format version, `record_key=` and
`version=` for
`newer_than_writable`, and `detail=` for `corrupt_input`.

Every listing the walk and its re-audit plan from is strict, including the
per-bucket listing each L0 migration and each force 2 re-encode plans from. A
key under a listed prefix that the census cannot address fails the run with an
`UnaddressableKey` error naming the prefix, the first such key and how many
there are. Nothing is certified: the walk stops and no floor is raised. The one
exception is the pre-publish re-list a rewrite makes after its last claim
checkpoint: that listing is shared with compaction and the erasure rewrite,
both of which plan from non-strict listings, and it stays non-strict to match
them. It is not the listing a migration decision rests on, only a last check
that the record set did not change under the pass, so a short re-list cannot
certify a floor. An unaddressable key that lands after the strict planning
listing is caught by the walk's strict re-audit, which runs before any floor
is raised.

A cursor stored under a tag this build does not know, such as one written by
a newer build, is left in place. The run walks from the beginning, writes no
cursor at a budget stop, deletes none when the walk drains, and logs one
warning.

The budget counts records, not requests, so it does not bound how many
requests one invocation makes. The walk reads the compaction and rewrite
records of every sealed, un-tombstoned bucket that it passes, and a
`reencode_blocked` bucket spends none of the budget.

A clean migration converges and raises the floor in one invocation. You never
need to run `sweep` in between for it to converge. The re-audit excludes a
bucket's pre-rewrite L0 commit records once an authoritative compaction or
rewrite record supersedes them. Those records are dead, sweepable leftovers
of a rewrite, possibly one that this same invocation just
performed. The sweeper's
superseded-input rule still deletes them on its own schedule, which is
storage reclamation and not a correctness precondition.

### A refused raise

A run that held a bucket also refuses the raise, but it does not reach the
re-audit and prints no verification line. Its `held:` lines name each bucket
and reason (see [format migration](#format-migration)). Re-running does not
clear an `input_out_of_window` or `newer_than_writable` hold under the same
build: finish the upgrade or roll forward to a build that reads and writes
the version. A `corrupt_input` hold names a damaged object. A run that failed
with `UnaddressableKey` certified nothing either, and a re-run fails the same
way while the key it names is still listed.

A refused raise, reported as "FOUND STRAGGLERS", means that the fresh re-audit
found objects that still exist below the target, some of which queries still
read. It reports three counts, because they are blocked for different
reasons: `l0_commit_records`, `l1_compaction_parts`, and
`rewrite_record_parts`.

`l0_commit_records` is the one count that is entirely live. The two part
figures count the parts of every record that a bucket still LISTS. That
includes records that the resolver no longer serves and that a `sweep` deletes
(see `rewrite_parts` below).

What moves each count:

- **`l0_commit_records`** moves on a re-run for the part of it that was not
  yet sealed when the walk passed, or that landed after it. It also moves for
  any bucket listed as `not_migrated` (see below).
- **A below-target L0 input that only a losing compaction record names** is
  served raw, and the walk cannot migrate it (see `loser_only_inputs` below).
- **`l1_compaction_parts`**: a below-target compaction part is re-encoded only
  by a run with `--reencode-compaction-parts`, and only in a bucket whose one
  compaction record survives supersession (see
  [re-encoding compaction parts](#re-encoding-compaction-parts)). Without the
  flag, a re-run of `migrate` reports the same `l1_compaction_parts` figure
  and names the bucket on a `reencode_blocked` line.
- **`rewrite_record_parts`**: a below-target rewrite part is never migrated,
  by design (see `rewrite_parts` below).

Three more facts apply to `l1_compaction_parts`:

- **A target above the version that the running build writes.** With such a
  `--target-version`, a part recorded at the version that this build writes
  still counts in the figure. A bucket whose below-target parts are all at
  that version gets no `reencode_blocked` line, because a re-encode by this
  build cannot carry them further. Such a part needs a newer build, not the
  flag.
- **No `blocked_bucket` line.** No `blocked_bucket` line is printed for a
  below-target compaction part, with one exception: the bucket's authoritative
  compaction records are all at the target, and the below-target parts belong
  to records that lost their overlap (see `losing_record_parts` below).
- **The figure can fall without a `migrate` run.** The figure is over listed
  records. A compaction record that a later rewrite record or a re-encode
  superseded stays listed until a `sweep` deletes it and its parts, the same
  way a superseded predecessor rewrite does.

### Blocked buckets

`migrate` names on its own line each bucket that a rewrite part or a
loser-only input blocks. It also names each bucket held below the target only
by a losing compaction record's parts. A bucket that qualifies both as
`loser_only_inputs` and as `losing_record_parts` gets the
`losing_record_parts` line only, and the two clear the same way:

```
buckets_blocked: 3
blocked_bucket: shard=0 hour=100 reason=rewrite_parts below_target=2
blocked_bucket: shard=3 hour=47 reason=loser_only_inputs
blocked_bucket: shard=3 hour=52 reason=losing_record_parts below_target=1
# Re-running migrate does not clear any blocked bucket above; it reports the same list again. ...
# A loser_only_inputs bucket clears only when retention ages those inputs out: ...
# A losing_record_parts bucket's authoritative compaction records are at the target, ...
```

Every other line of the report is `key: value`. The explanatory prose is
prefixed with `# `, so a parser that reads those lines does not take a
sentence fragment for a key.

When `buckets_blocked` is non-zero, a re-run is not the remedy:

| Reason | What clears it |
|---|---|
| `loser_only_inputs` | No command. Retention clears it when it ages those inputs out. |
| `losing_record_parts` | No command. Retention clears it when it ages the bucket out, subject to the format-version hold. |
| `rewrite_parts` | Retention, subject to the format-version hold. A `sweep` clears it when the line lists only a superseded predecessor. |

`buckets_blocked` is the number of `blocked_bucket` lines, and it covers the
buckets THIS INVOCATION EXAMINED:

- The `rewrite_parts` and `losing_record_parts` lines come from the re-audit,
  which reads every shard, so they are complete.
- The loser-only lines come from the walk. An invocation that resumed from a
  cursor does not re-report the loser-only buckets that an earlier invocation
  found.

The walk reports a bucket as blocked only in those cases. The rewrite
primitive also refuses a bucket when a concurrent compaction or erasure lands
between the walk's listing and its own. That refusal is harmless and converges
on a later run. The refusal alone cannot tell the two apart, so the walk
re-reads the bucket after a refusal. It reports the bucket only when a
below-target record is still served raw.

**`loser_only_inputs`.** An L0 input that only a losing compaction record names
is served raw and the walk cannot migrate it. A new record over that subset
joins the same overlap component and loses to the existing winner. In this
build, only retention aging those inputs out clears it. A later authoritative
compaction that covers them would also clear it, but none is ever published:
compaction refuses a bucket that already carries a compaction record, so the
bucket's record set is closed.

**`losing_record_parts`.** The bucket's authoritative compaction records all
have their parts at or above the target. Compaction records that lost their
overlap to them carry `below_target` output parts below it, summed over those
losing records. `loser_only_inputs` is about the raw L0 inputs that only a
losing record names. This reason is about the losing record's own output
parts.

- Nothing serves those parts, but they still count in `l1_compaction_parts`,
  and the floor is still refused over them. A build older than the rule that
  picks one authoritative record per overlap can still serve them.
- Neither a re-run of `migrate` nor `sweep` clears it, because neither
  reclaims a losing record's parts.
- A bucket whose authoritative records are themselves below the target is not
  named this way.
- A bucket whose rewrite record parts are below the target is not named this
  way either. It gets its `rewrite_parts` line only.
- A bucket that lists a rewrite record whose parts are all at the target is
  named this way when its losing records carry below-target parts.

A compaction record that a live rewrite record supersedes counts on neither
side of this test:

- It is never a losing record here, even when it lost its overlap.
- A below-target one that won its overlap does not stop the bucket's losers
  from being named.
- `sweep` deletes it and its parts together with that rewrite. Until then its
  below-target parts count in `l1_compaction_parts` without a `blocked_bucket`
  line.

A `sweep` can therefore change the entry of a bucket that lists a rewrite
record. Once it deletes a winning record that the rewrite superseded, a losing
record that overlapped only that winner becomes authoritative. A bucket whose
authoritative records are below the target is not named this way. Its
`losing_record_parts` line therefore goes away, while those parts still count
in `l1_compaction_parts`.

**`rewrite_parts`.** The bucket holds a live selective-erasure rewrite record,
which is the durable steady state of a bucket that an erasure request touched.
`below_target` of the surviving parts were written at the erasure-time format
version, below the target. `migrate` never rewrites them, for two reasons:

- A migration output published over inputs that a rewrite already covers puts
  two record sets on one bucket. A snapshot that includes both resurrects the
  records that the rewrite dropped.
- An output that re-applies the same drops is an erasure rewrite, with all of
  selective erasure's request-binding obligations. This job does not have
  them.

The parts are therefore counted, the floor is never raised over them, and the
bucket is named.

`below_target` counts the parts of every rewrite record that the bucket still
LISTS, not only its live one. A superseding rewrite does not delete the record
that it supersedes. `sweep` does, on its own schedule, so a superseded
predecessor's parts keep counting until then.

A `rewrite_parts` block clears in one of two ways:

- Retention ages the bucket out, subject to the format-version hold that keeps
  an object that this build cannot read.
- The below-target parts stop being listed:
  1. An erasure request produces a superseding rewrite at the current output
     version. You do not trigger it. The erasure driver does it on its own
     schedule. This step is needed only when the live rewrite is itself still
     below the target.
  2. Run `ravel-cli maintain sweep` for that tenant, signal and shard. It
     deletes a superseded predecessor rewrite record once the superseding
     rewrite is past the protection horizon. The horizon is anchored on the
     superseding record's own `created_unix_ns`, not the predecessor's.

When a bucket is blocked only by a superseded predecessor whose successor is
already at the current output version, a `sweep` alone clears it.

Until the below-target parts are gone, the family's floor stays where it is.
That is the correct outcome and not a fault. A raise would claim a format
floor over objects that still exist below the target, some of which queries
still read. A superseded predecessor is not one of them, but the current
output version's own below-target parts are.

### Re-encoding compaction parts

`migrate --reencode-compaction-parts` converges a bucket whose one compaction
record holds parts below the target. It reads those parts, writes them again
at the current version, and publishes a version 2 compaction record that
supersedes the old one. Re-encoding takes the bucket's claim as a migration
does, and `--no-claim` takes none.

The flag is off by default. Turn it on as a rollout decision, and only when
these conditions hold:

- Every reader and maintainer in the fleet already runs a build that reads
  version 2 compaction records. A build that cannot read one fails every
  resolve of that bucket's records, for queries and maintenance alike.
- The release before the one that you run also reads version 2 compaction
  records, so that a one-release rollback stays safe.

**Once a version 2 record is written, there is no rollback past a build that
reads them.** The record is immutable. Leaving the flag off afterwards only
stops new ones.

The superseded record and its parts stay listed, and keep counting in
`l1_compaction_parts`, until `sweep` deletes them. That takes two sweep
passes:

1. The first pass that finds the superseded record past the protection
   horizon and unnamed by HEAD only writes its unnamed-since marker.
2. A pass at least the pinned-query window later deletes it. The window is
   1 h 20 min 30 s at the defaults. See
   [The pinned-query window](#the-pinned-query-window).

The run that re-encodes a bucket therefore still reports "FOUND STRAGGLERS"
for it. The format floor rises on the first `migrate` run after that second
pass.

The report counts the buckets that the walk did not re-encode and the buckets
whose rewrite published nothing. Each count has one line per bucket and a `# `
line that says what clears them:

```
records_migrated: 0
buckets_reencode_blocked: 2
reencode_blocked: shard=0 hour=100 reason=writer_disabled below_target=1
reencode_blocked: shard=2 hour=9 reason=contested_overlap largest_component=2
# A writer_disabled bucket's one compaction record holds below_target parts under the target. ...
# A contested_overlap or multiple_records bucket is not re-encoded by any run, ...
buckets_not_migrated: 1
not_migrated: shard=1 hour=100 path=reencode reason=claim_skipped claim_reason=held_by_another
# Each not_migrated bucket published nothing this run. This run drained the walk and cleared its cursor, ...
```

A `reencode_blocked` line has one of three reasons:

- `writer_disabled below_target=<n>`: the bucket can be re-encoded, and `<n>`
  of its record's parts are below the target, but the run did not have
  `--reencode-compaction-parts`.
- `contested_overlap largest_component=<n>`: an overlap component of the bucket
  holds `<n>` compaction records, so it is not re-encoded.
- `multiple_records records=<n>`: `<n>` compaction records survive
  supersession, each alone in its overlap, and a re-encode rewrites a bucket's
  one record only.

No run clears the last two. Retention clears them when it ages the bucket out,
subject to the format-version hold.

A `not_migrated` line names the path that the bucket was dispatched to
(`l0_migration` or `reencode`) and why its rewrite published nothing:

- `claim_skipped claim_reason=<reason>`: the run could not take the bucket's
  claim, with the same reasons `compact-bucket` prints (`held_by_another`,
  `steal_lost`, `unreadable_claim`, `vanished_twice`).
- `cancelled checkpoint=<point>`: the run took the claim, lost it, and stopped
  at `<point>` (`input_set`, `merge_loop`, `part_boundary` or `publish`) before
  publishing.
- `record_set_changed`: the bucket's records changed before the publish.
- `publish_abandoned`: the run passed its compaction deadline before the
  publish.
- `part_index_refusal refusal=<kind>`: the bucket's RLOG merge was refused
  because its parts do not fit the part index (`part_key_space` or
  `part_range_window`), so no record was published. A `part_range_window`
  refusal can leave parts that the same merge had already written, named by
  no record, as compaction does on the same refusal. The run
  completes the bucket's claim and the walk goes on to later buckets. The
  bucket's L0 inputs stay live, so the floor does not rise past it, and a
  retry with the same inputs is refused the same way. Re-running `migrate`
  is not the remedy: retention clears the bucket when it ages the bucket out,
  subject to the format-version hold. Unless the re-audit raised the floor, a
  `#` line under the list says so, and the straggler error names these
  buckets too.

When a `not_migrated` bucket is retried depends on how the run ended. The `# `
line under the list says which case applies:

| How the run ended | When the bucket is retried |
|---|---|
| The walk drained and the re-audit found stragglers | The run cleared its cursor, so the next `migrate` run starts over and retries every one. |
| The run stopped on its budget | Its cursor is saved past every bucket that it examined, so the next run resumes after them. The first run after the walk drains starts over from the beginning and retries the bucket. |
| The walk drained and the re-audit raised the floor | Another writer carried the bucket to the target after the walk passed it. Nothing is left to retry. |

The cursor is not held back for a `not_migrated` bucket. If it were, a bucket
that another process holds would stop the walk from reaching the buckets after
it.

The exit code follows how the run ended:

- A run that stops on its budget exits zero, whatever `blocked_bucket`,
  `reencode_blocked` and `not_migrated` lines it printed. A loop that re-runs
  `migrate` until the walk drains is therefore not stopped by a bucket that a
  later run retries or that only retention clears.
- The run that drains the walk exits nonzero while any bucket is left below
  the target. Every `blocked_bucket`, `reencode_blocked` and unresolved
  `not_migrated` bucket still holds parts or records below the target, and the
  fresh re-audit counts them as stragglers.
- The run that drains the walk exits zero when it raises the floor, even with
  `not_migrated` lines printed.
- A run that printed any `unwritable_skipped` line exits nonzero however it
  ended, a budget stop included. See [A log object an erasure rewrite cannot
  rewrite](#a-log-object-an-erasure-rewrite-cannot-rewrite).

`--dry-run` does not run the walk. It runs the read-only re-audit, prints the
three below-target figures and any `blocked_bucket` lines, takes no claim,
writes nothing (no part, record, cursor or floor), and exits zero:

```
claims: off (--dry-run)
dry_run: true
reencode_compaction_parts: true
...
l0_commit_records: 0
l1_compaction_parts: 1
rewrite_record_parts: 0
buckets_blocked: 0
# Dry run: the walk did not run and nothing was written. ...
```

#### Keeping the count index of re-encoded parts

A re-encoded logs output is a new output, so the index of the output it
replaces does not cover it. By default the re-encode writes no index, and
counts over that output are scanned. On a store with `didx` active, add
`--count-index-build`:

```sh
ravel-cli --tenant-hash-key-file <key> maintain migrate \
  --tenant <t> --signal logs --shards <n> \
  --reencode-compaction-parts --count-index-build
```

The switch is refused without `--reencode-compaction-parts`, and without
`--tenant-hash-key-file`: an index is published only under `sys/compat`,
which is signed under the deployment key. The run reads `sys/compat` when it
starts and prints one line. `count_index_build: on` means that `didx` is
active at 1 and `compaction-record` at 3, so the re-encodes build. `count
index build off: <reason>` means that they run as they do without the switch;
[Count index switches](configuration.md#count-index-switches) lists the
reasons.

A `sys/compat` that cannot be read refuses the run instead, before it
migrates anything, and the command exits 1 with the store's error. A run that
went on would re-encode the outputs without an index, and nothing re-encodes
them again until the next version bump. A transient store error or a
clock-skew refusal is retried first, with no attempt started more than 15 s
after the first. Any other error, such as access denied or a record that does
not verify, is refused at once.

Where the re-encodes build, they run under the store's compat policy (see
[Writer versions under `sys/compat`](#writer-versions-under-syscompat)):

- The whole run is refused, before it lists a bucket to rewrite, unless its
  target version is the family's active version in `sys/compat`. It exits 5.
- Each re-encode raises the bucket's fence as that section describes, so the
  credential must be able to write `t/<tenant>/l/prov`.
- The run re-reads `sys/compat` every 60 s while it walks. A read that fails
  keeps the last good one, which is good for 10 minutes.
- The policy can refuse a bucket after the walk began. The run then stops at
  that bucket (below).

`--dry-run` reads `sys/compat`, prints the same line and makes the same
target check, with the same exits, and writes nothing.

The credential also needs `s3:PutObject` and `s3:GetObject` on
`t/*/l/cidx/*`. The Maintain and Admin roles in `deploy/iam/` do not grant
that PUT, so add it to the role that runs this command. When the PUT is
denied, the re-encode still publishes its output, without an index, and the
report says `put_failed`.

The index builder may use up to 160 MiB beside the memory of the merge.

After the rest of the report, a run given the switch prints one line per logs
output that it re-encoded:

```
reencoded_logs_outputs: 2
reencoded_logs_output: shard=0 hour=100 count_index=published key="t/.../l/cidx/0000/19700105T04/....cidx" bytes=1234
reencoded_logs_output: shard=0 hour=101 count_index=not_published reason=put_failed
```

- `published`: the output's compaction record names the index at `key`.
- `not_published reason=<reason>`: the output has no index of this run's.
  With the build off, the reason is the short form of the printed line:
  `compat_absent`, `didx_inactive`, `didx_refused`, `record_ceiling` or
  `compaction_record_not_writable`. `build_off` means that the build was on
  and the re-encode left no index result to report. With `lost_race`,
  another process published the bucket's record first; the line adds
  `winner_key` and `winner_present` for the index that record names, or
  `winner_key=none`.
- `not_confirmed reason=<reason>`: the record names the index at `key`, and
  the check after the publish that the object is still there failed. If it is
  gone, counts over the output are scanned.

A bucket that the walk migrates from L0 gets no index from this switch, and
no line. A metrics or spans run prints a warning that it ignores the switch.

When the compat policy refuses a bucket during the walk, the run stops there.
It prints the report of what it did up to that bucket, the
`reencoded_logs_output` lines included, then one line, and exits 5:

```
compat_refused: shard=0 hour=101 reason=view_stale
```

The outputs already re-encoded stay published. The refused bucket got no new
record and serves what it served before. The floor is not raised, and the
stored cursor is the one the run started from, so the next run passes over
the finished buckets and retries this one.

| `reason` | What happened | What to do |
|---|---|---|
| `view_stale` | `sys/compat` was last read 10 minutes ago or more, as when every refresh since then failed. | Fix the read, then rerun. |
| `fence_failed` | The bucket's fence on `t/<tenant>/l/prov` was not raised: the write was denied, or lost to another writer's. | Check the grant, then rerun. |
| `target_not_active` | The part family was activated at another version during the run. | Rerun with that version as the target. |
| `active_version_not_writable` | A family was activated at a version this build does not write. | Run a release that writes it. |
| `publish_lifetime_above_compat` | `sys/compat` records a `max_publish_lifetime` below the run's compaction lifetime, 1 h. | No `ravel-cli` command changes the recorded value. A run without `--count-index-build` re-encodes without an index. |
| `compat_record_missing` | `sys/compat` was deleted during the run. | Restore it, then rerun. |

A `fence_failed` refusal, or a `view_stale` one raised at a part, index or
record PUT, comes after the bucket's compaction claim is taken, and the claim is kept
until its lease runs out. A rerun before then reports that bucket as
`claim_skipped` and retries it on a later run. The other refusals come
before the claim.

These refusals need `--count-index-build` or `--body-paths`: without either,
`ravel-cli maintain migrate` installs no compat policy, so none of them can
happen.

### Adding declared body paths to stored logs

`migrate --body-paths` gives log objects that are already stored a typed column
for each [declared body path](configuration.md#declared-log-body-paths). Ingest
fills the column only for what it writes after the declaration, and compaction
adds it only when one of the objects it merges has it. Run the job after
declaring a path over data you already hold. A query gives the same answer
before and after the job. Before it, the query reads the field from the body
text of each object without the column, which the `bodyPathFallback` figures of
the SQL response count; after it, the query reads the column of each object that
the job rewrote.

```sh
ravel-cli --tenant-hash-key-file <key> maintain migrate --tenant <t> \
  --signal logs --body-paths --reencode-compaction-parts --dry-run
```

Before you run it:

- Declare the paths, and activate `rlog` at version 6. The run reads
  `sys/compat` first and is refused with exit 5, before it lists anything,
  while another version is active. `--dry-run` is refused the same way.
- Decide on `--reencode-compaction-parts`. `--body-paths` does not turn it on,
  and without it the job rewrites only buckets that hold no compaction record.
  A maintenance loop compacts buckets after they seal, and the job reports a
  compacted bucket as `reencode_off`. The switch has the conditions under
  [Re-encoding compaction parts](#re-encoding-compaction-parts), and here it
  also needs `compaction-record` active at 2 or 3: a run that reaches such a
  bucket without that stops there with exit 5 and
  `compaction_record_not_active`. A dry run does not check it.
- The run writes under the store's compat policy, as a `--count-index-build`
  run does, so its credential needs `s3:GetObject` on `sys/compat` and
  `t/*/config`, and `s3:GetObject` and `s3:PutObject` on `t/*/l/prov`. The
  shipped Maintain role grants all of them.

The job reads the declaration once, when it starts. Then it walks every bucket
of every shard. It reads the footer of each object that the bucket serves, and
rewrites the bucket when one of them does not list a declared path under its
declared type, whatever the object's format version. A path that an object holds
under another type does not count as present: the rewrite keeps that column and
adds one for the declared type. Every row's value is read from its body text, as
ingest reads it. A tenant that declares no path gets one line that says so and
exit 0. A declaration that cannot be read is an error.

`--target-version`, `--family` and `--count-index-build` are refused with
`--body-paths`. So is every signal but logs.

**What a rewrite changes besides the columns:**

- A bucket with no compaction record comes out compacted, as after a plain
  `migrate`.
- The job builds no count index, so counts over the buckets it rewrites are
  scanned. The index of an output that a re-encode replaces does not cover the
  new one. A later `--count-index-build` run does not add one either: it
  re-encodes only parts below the version it writes, and the job's outputs are
  at the newest version this build has.
- The job adds no POSTINGS for a path that no input object indexes. It indexes a
  `str` path only when one of the objects it rewrites already has POSTINGS for
  that path. A bucket whose objects all predate the declaration gets the column
  without them, also when the tenant's indexed-field list names the path.
- An object has at most 1,000 dynamic columns. The declared paths take theirs
  first. When a bucket's objects list so many other paths that they do not all
  fit, the last of those lose their column, and their values stay in the body
  text. Attributes that find no column go to `attrs_raw`. Only this job puts
  the declaration first; compaction does not read it.
- Segments hold fewer rows, as in a compaction of objects that list declared
  paths ([L1 segment size](#l1-segment-size)).

**Repeated runs.** The job keeps no cursor and raises no floor, and does not
touch the ones the version walk keeps. `--budget-records` counts the L0 records
of the buckets that the run rewrote; a skipped bucket spends none. After a
budget stop the next run starts from the first bucket again and passes the
finished ones at the price of their footer reads. For each run that price is:

| What | Requests |
|---|---|
| The run | one GET each for `sys/tenancy`, `sys/compat`, the tenant's config record and its logs provisioning record, then one GET of `sys/compat` every 60 s |
| A shard | one delimited LIST, which the report counts once however many pages it takes |
| A finished bucket | one LIST, one GET for each compaction record it holds, one ranged GET for each part it serves |
| A bucket with no compaction record | one LIST, and for each object one GET of its commit record and one ranged GET of its footer |

A footer read asks for the last 16 KiB of the object. A footer that does not fit
costs a second ranged GET, and an object shorter than that comes whole. After a
re-encode the bucket holds two compaction records, and so costs two record GETs,
until a `sweep` deletes the superseded one. A rewrite itself reads and writes the
whole bucket, as a compaction does; those requests are not in the report.

**The report** follows the header lines. A dry run, which writes nothing and
takes no claim, prints the same report with `to_rewrite` in place of
`rewritten`:

```
tenant: acme
signal: Logs
rlog_version: 6
budget_records: 0
body_paths_declared: 1
body_path: type=i64 path=["user", "id"]
buckets_examined: 3
buckets_up_to_date: 1
buckets_rewritten: 1
rewritten: shard=0 hour=100 path=l0_migration objects=2 lacking=2 records=2 parts=1
buckets_at_column_cap: 0
skipped_lines: 1
skipped: shard=0 hour=101 lacking=1 reason=reencode_off
shard_list_requests: 1
bucket_list_requests: 3
record_get_requests: 4
footer_get_requests: 4
footer_get_bytes: <bytes>
walk_complete: true
```

`path` is `l0_migration` or `reencode`. `lacking` counts the objects that lack a
declared path, and `records` is what the rewrite spends of the budget. The
request lines count the job's own reads, without the GETs of the first table row.

An `at_column_cap` line names a bucket with objects that lack only declared paths
past the 1,000th. A rewrite would leave those paths without a column again, so
the job does not rewrite an object for them. `body-path declare` accepts 64
paths, so a declaration it wrote has none.

**What stays without the columns.** A `skipped` line names a bucket that the job
left, or left in part, and why. The values of these rows stay in the body text.
`lacking=unread` means that the job did not read every footer of the bucket.

| `reason` | Why the job left it | What clears it |
|---|---|---|
| `reencode_off` | Its objects are compaction parts. | Run again with `--reencode-compaction-parts`. |
| `not_sealed` | Its hour can still take writes. | Run again later. |
| `claim` (`claim_reason=`), `cancelled` (`checkpoint=`) | Another process holds the bucket, or took it during the rewrite. The claim of a finished rewrite also lasts until its lease ends, 5 minutes after it was last renewed, so a run straight after another one meets it. | Run again later. |
| `record_set_changed`, `converged_on_another_record` | Another process changed the bucket, or published its record first. The job does not assume that this output has the columns. | Run again. |
| `publish_abandoned` | The rewrite passed its deadline before its publish. | Run again. |
| `tombstone` | Retention is deleting it. | Nothing to do. |
| `rewrite_record` | An erasure rewrote it, and no migration rewrites such a bucket ([Blocked buckets](#blocked-buckets)). | Retention. |
| `contested_overlap` (`largest_component=`), `multiple_records` (`records=`) | It holds several compaction records, none of which supersedes the others, and a re-encode takes one. | Retention. |
| `raw_beside_compaction` | It holds a compaction record and also serves L0 objects that record does not cover. Those objects are what `lacking` counts. No rewrite takes them. | Retention. |
| `late_commit_records` | Those L0 records were stored after the bucket's late-commit cutoff, and no plan takes them. The job goes on with the rest of the bucket. | Retention. While the bucket holds no compaction record, also a run with `--late-commit-fence off`, under the procedure in [commit records that land after the seal](#commit-records-that-land-after-the-seal). |
| `part_index_refusal` (`refusal=`) | The merged output does not fit the part index. | Retention. |
| `unwritable_input` (`cause=`, `object_key=`) | The writer refuses one of its objects. | Retention. |
| `held` (`cause=`) | This build cannot read one of its objects, or writes a lower version than it has. | A build that reads it, or retention for a damaged one. |

**Exit codes.** 0 for a run that reached its end or its budget, whatever it
skipped for a reason other than the last two, and for a tenant that declares no
path. 1 after the whole report when a bucket was left as `unwritable_input` or
`held`, and for a flag that is refused, a declaration or a `sys/compat` that
cannot be read, a store error, and a damaged commit, compaction or rewrite
record. Such a record stops every run at its bucket, so the buckets after it are
not reached. 5 for a compat refusal: `compaction_record_not_active`,
or a reason in the table
[above](#keeping-the-count-index-of-re-encoded-parts). A run that stops
part way prints the report of what it did and a `stopped_at: shard=<n> hour=<n>`
line, and what it lists as rewritten is published.

### Auditing live versions

```sh
ravel-cli maintain audit-versions --tenant <t> [--shards <n>]
```

This command audits live on-object format versions across all three signals.
It reads the supported window from each reader's own source, so a version bump
cannot make the audit stale. It exits nonzero on any anomaly.

Beside each signal's histogram it prints every recorded format floor with its
basis and a classification against the records that it just read:

- `current`.
- `stale`: records newer than the basis, or a wider shard range.
- `contradicted`: a live record below the floor. The command also exits
  nonzero when any floor is `contradicted`.
- `unknown`: the floor records no basis, which is true of every floor raised
  by v0.23.0 or earlier, before `migrate` began recording one.

A floor that `migrate` just raised is `current` until a record newer than its
basis lands or the shard range grows. A `migrate` run at the version a floor
already holds appends no floor entry (it still rewrites any bucket below the
target and saves or clears its resume cursor), so an `unknown` floor stays `unknown` until a
later run raises that family to a higher version.

Each format supports one version and carries no reader for the previous one.
Any live object at another version is therefore an anomaly to re-ingest, not a
migration target:

| Format | Supported version | Anomalies |
|---|---|---|
| Metric segments | v7 | Every other version, including v6. |
| Log segments | v5 | Every other version, including v4. |
| Span segments | v5 | Every other version, including v4. |

### Rolling a format bump

A new format version is activated, never just deployed. Installing a build
that can write version N+1 of a family changes nothing it writes: every
writer takes its version from `sys/compat`, and the family stays at N until
you activate N+1. The procedure is activate, migrate, certify, retire, in
that order. The [compatibility contract](../../compatibility.md) states which
releases may run beside each other, which families follow which regime, and
which upgrade and downgrade paths are supported.

Two things run the procedure. Five `ravel-cli compat` subcommands make the
operator's steps: `init` adopts the store, `activate` raises a family's
version, `certify` writes the certificate a reader-retiring release needs,
`verify` runs the late-write pass on demand, and `status` prints
`sys/compat`. A maintaining `ravel-server` process (`--mode maintain`, or
`--mode all` without `--disable-maintenance`) does the rest: the
background migration, the daily late-write pass and certify finalization
(see [Compat maintenance units](#compat-maintenance-units)). No `compat`
subcommand migrates anything.

Every `compat` subcommand takes the global `--tenant-hash-key-file`, given
before the subcommand (`ravel-cli --tenant-hash-key-file <key> compat
status`), next to the usual store flags. `sys/compat` is MAC-signed under
that deployment key, so without it every subcommand refuses. Each one runs
under the Admin credential, the `ravel-cli` default. Every subcommand takes
`--json`, which prints its report as one JSON object; a refusal prints
`{"outcome": "refused", "reason": ...}`. They share these exit codes:

| Exit | Meaning |
|---|---|
| 0 | The command ran and nothing refused it. |
| 1 | An error, not a refusal: a store, listing or GET fault, a `sys/compat` MAC or decode fault, an unreadable key file, or an `activate` whose 8 conditional-write attempts all lost a race. The message goes to stderr as `Error: ...` and `--json` prints nothing. Rerun once the cause is fixed. |
| 2 | A command-line usage error (a missing `--family`, an unknown flag), from the argument parser before the command runs. No refusal exits 2. |
| 3 | Contradicted: `certify` found a member below the target version, or `verify` found a late write or a family whose certificate is `contradicted`. |
| 4 | Pending: resumable work is unfinished. `activate`'s fence walk stopped, or `certify` stopped on its budget or has a finalization waiting for a late-write pass. Rerun the same command. |
| 5 | Refused: a precondition the operator must fix, and `sys/compat` was not changed. The reason is printed. |

On this release five families have a writable version above their
baseline: `rseg` (8), `rlog` (6), `compaction-record` (2, for
`--reencode-compaction-parts`, and 3), `rewrite-record` (2) and `didx` (1).
Activating the last three follows the order in
[Activating the count index](#activating-the-count-index-didx). `rseg` at 8
needs no other family first. RSEG 8 adds the value kinds of delta-temporality
metrics, so activating it is what makes a server
[accept delta metrics](../ingest.md#delta-temporality-metrics). Activate it for
that reason only: it changes nothing for cumulative metrics, and once one RSEG 8
object exists a release that reads only RSEG 7 cannot read it. `rlog`
at 6 needs no other family first either. RLOG 6 adds typed columns for
[declared log body paths](configuration.md#declared-log-body-paths): once it is
active, the ingest log flush writes them for a tenant that declares a path, the
server's compaction carries them over, and `maintain migrate --body-paths` adds
them to stored objects. The
activation makes queries on those paths cheaper and changes no answer: without
the columns, a query reads the body text. It covers the logs,
alerts and audit signals together, and once one RLOG 6 object exists a release
that reads only RLOG 5 cannot read it. `rspan` writes one version, so `compat
activate` refuses it with `NotWritable` (exit 5).

The procedure, for family F from version N to N+1:

1. **Grant the read, before anything else.** Every role that runs a
   `ravel-server` mode needs `s3:GetObject` on `sys/compat`. The shipped
   roles in `deploy/iam/` grant it to the gateway, query and maintain
   roles. A process whose role lacks it never sees an activation: on a
   fenced bucket its writers refuse as stale, and the audit and legal-hold
   writers, which write to no provisioned bucket, keep writing version N.
   The Admin and maintain roles also grant `s3:PutObject` on
   `sys/compat`, because both write the record. The Admin role runs
   `compat init`, `activate`, `certify`, `verify` and `status`; it also
   writes the provisioning records the fence walk raises and puts and
   deletes the certify cursor under `sys/maintain/certify/`. An `rlog`
   activation's walk also writes each tenant's `t/<tenant>/a/alert-lease`,
   which the shipped Admin role grants. The maintain role runs the
   late-write pass, certify finalization and the background migration.
   Certify reads the provisioning records of every signal of the family,
   including `t/<tenant>/a/prov` and `t/<tenant>/u/prov`, which never
   exist, and the cursor under `sys/maintain/certify/`, which is absent
   once a run finishes. S3 answers a GET of an absent key with
   `AccessDenied`, not `NotFound`, unless the role may list that prefix, so
   the shipped maintain role grants `s3:ListBucket` on
   `t/<tenant>/a/prov`, `t/<tenant>/u/prov` and `sys/maintain/certify/*`
   beside its reads. The
   credential each `ravel-cli` command takes, and the `sys/compat` and
   `sys/maintain/certify/*` rows, are in
   [the IAM templates' README](../../../deploy/iam/README.md), sections
   "Which credential each `ravel-cli` command takes" and "Control-plane
   keys outside the data path". Every process also needs
   `--tenant-hash-key-file`: on an unkeyed bucket a process builds no view
   of `sys/compat` and every writer emits its built-in version. Step 6's
   `--writer-roles-can-read-compat` flag is the attestation that the read
   grant holds, and it must hold at every activation.
2. **Roll out the baseline release** with a plain rolling update. No
   activation is needed, and v0.33.x processes may run beside it until step
   5.
3. **Adopt the store**, once:

   ```sh
   ravel-cli --tenant-hash-key-file <key> compat init \
     --baseline-major 0 --baseline-minor 34 --max-publish-lifetime 1h --json
   ```

   `--baseline-major` and `--baseline-minor` name the baseline release
   recorded in `sys/compat` (defaults 0 <!-- pin: cli:compat init:--baseline-major --> and 34<!-- pin: cli:compat init:--baseline-minor -->), and
   `--max-publish-lifetime` is the publish lifetime `P` (default `1h`<!-- pin: cli:compat init:--max-publish-lifetime -->).
   The command runs a census of every tenant's config, provisioning
   records, catalog objects, bucket records and data trailers, and on a
   clean result creates `sys/compat` at this build's baseline versions
   (a family whose baseline is 0, `didx`, gets no entry) with
   `compat_epoch` 0, `P`, and the version histogram it found. It
   lists only `t/<tenant>/`, so objects under `quarantine/` are not
   checked. An identical existing record is a no-op.

   It exits 0 with `outcome` `created`, or `already-initialized` for the
   no-op. The JSON report carries `families` (each `family` with its
   `active_write_version`), `adopted` (`family`, `version`, `count` for
   every version the census found) and `census` (`tenants`,
   `objects_checked`, `objects_ignored`, `objects_vanished`; `null` when
   the record already existed). Check `adopted` against what you expect the
   store to hold. It exits 5, writing nothing, on these refusals:
   - `Unkeyed`: no `--tenant-hash-key-file`;
   - `InvalidPublishLifetime`: `--max-publish-lifetime` is not positive;
   - `NoBaselineVersion`: this build has no single baseline version for a
     family;
   - `Unreadable`, `UnknownBucketEntry` or `NoFamilyForSignal`: an object
     the census found cannot be read or classified;
   - `OutsideReadSet`: objects at a version this build does not read. The
     census groups them by tenant, signal, family and version, and the
     message gives the number of groups and the first group in full (its
     tenant, signal, family, version, object count and one sample key). Re-ingest or discard them; the
     retention version hold keeps them meanwhile;
   - `ProvisioningFenced`: a provisioning record already carries a
     `compat_epoch`, so `sys/compat` existed and was lost. Restore it from
     bucket versioning instead;
   - `RecordDiffers`: `sys/compat` exists and differs from the record
     `init` would write.

   A failed listing or GET, a key under a census prefix that cannot be
   addressed, or an entry under `t/` that is not a tenant, exits 1; rerun
   once the store is reachable, or remove the stray entry.
4. **Roll out the release that introduces N+1** everywhere, with a plain
   rolling update. It writes N until step 6, so rolling back to the
   baseline is still safe.
5. **Terminate every pre-baseline process.** Before the first activation
   above the baseline, stop every v0.33.x process that can reach the
   bucket, including pods outside the operator's Deployments and any
   `ravel-cli` run. Confirm it with the deployment's own inventory of
   everything holding the bucket's credentials: the operator's Deployment
   rollout status is necessary, not sufficient. The ravel-operator does
   not perform or verify this step.
   - What a missed process can do: write audit records at the older RLOG
     version, which the late-write pass finds later, marking the
     certificate contradicted and so blocking retirement; land a data
     object from its teardown flush, which the certify census and the
     late-write pass flag; and write metadata, idempotency markers,
     `t/<tenant>/enc` and `t/<tenant>/config` with no fence at all.
   - **What a missed process can do that nothing detects:** its maintain
     loop deletes alert history and audit objects by age with no version
     hold. No fence and no pass sees a deletion; this step is the only
     control over it.
   - What it cannot do: make a reader return a wrong answer from a data
     object it writes. Every data object it writes is at a version the
     baseline reads, and once the older reader is retired such an object
     fails closed with a typed error. Its unfenced rewrites of
     `t/<tenant>/config`, `t/<tenant>/m/meta` and `t/<tenant>/enc`, and
     its deletion of alert history, which changes the alert state a
     rebuild produces, are not covered by this.

   Step 6's `--pre-baseline-processes-terminated` flag is the attestation
   that this step is done.
6. **Activate N+1**:

   ```sh
   ravel-cli --tenant-hash-key-file <key> compat activate \
     --family <family> --version <N+1> \
     --pre-baseline-processes-terminated \
     --writer-roles-can-read-compat \
     --activated-by <operator> --clock-skew-allowance 1m --json
   ```

   Both attestation flags are required, and without either one the command
   exits 5 before reading anything; with neither, the refusal names both.
   `--pre-baseline-processes-terminated` attests step 5. The flag does not
   close the residual the contract's decision record names for step 5 (see
   [Residuals](../../compatibility.md#residuals)): "The irreversible
   residual is a pre-baseline maintain process deleting alert history,
   and audit objects, by age with no version hold after an activation; no
   fence and no pass detects a deletion, so the prerequisite is its only
   control."
   `--writer-roles-can-read-compat` attests step 1's read grant for every
   writer role; `--pre-baseline-processes-terminated` does not imply it.
   The CLI cannot check the grant, so the flag leaves a residual: a writer
   role not granted read on `sys/compat` keeps writing the baseline
   version to unprovisioned paths and to buckets it first touches after
   the activation. The record's `activated_by` keeps both attestations as
   `<operator>; attests: pre-baseline-processes-terminated,
   writer-roles-can-read-compat`, where `<operator>` is `--activated-by`
   (default `operator`); `sys/compat` has no other field for them. For `rlog`, give
   `--alert-rule-tenant <tenant-hash-hex>` once for every tenant the alert
   rules file names, so its lease is parked even before it holds an alert
   key.

   The command raises the family's active version and the store-wide
   `compat_epoch` together in one conditional write, making up to 8
   attempts in all (7 retries) when it loses the race or the store returns
   a retryable error. Then it walks every tenant: it fences each
   provisioning record at the family's activation epoch and, for `rlog`,
   parks every discoverable tenant's alert lease. It records
   `fence_complete_unix_ns` only after a walk with no failure. Exit codes:
   - 0, `fence_walk.complete` `true`: done. `outcome` is `activated`, or
     `resumed-pending-walk` when this run finished a walk an earlier run
     left pending.
   - 4, `fence_walk.complete` `false`: the version is active but the walk
     stopped; `fence_walk.failure` says where. Fix the cause and rerun the
     same command. A family whose walk is pending is resumed, not
     activated again (`outcome` `resumed-pending-walk`), and the rerun
     walks every tenant, counting the finished ones under
     `buckets_already_fenced` and `leases_already_parked`. Do not
     certify until a run exits 0: certify refuses `FenceWalkIncomplete`.
   - 5, refused before any write: `Unkeyed` (no `--tenant-hash-key-file`),
     a missing `--pre-baseline-processes-terminated` (the reason names the
     flag and its residual), `WriterRolesCannotReadCompat` (a missing
     `--writer-roles-can-read-compat`; the reason names the flag and its
     residual), `RecordAbsent` (run step 3 first),
     `FamilyNotInRecord` (`sys/compat` has no entry for the family, and the
     family is not a baseline-0 family this build knows, whose first
     activation inserts its entry), `ZeroTarget` (`--version 0`),
     `NotWritable` (this build does not write the requested version),
     `NotAboveActive` or `VersionJump` (the version is not exactly one
     above the active version; no step lowers a version), or
     `PrerequisiteNotActive` (another family must be activated first; the
     reason names the step, see
     [Activating the count index](#activating-the-count-index-didx)).
   - 1: a store or `sys/compat` fault, or `Contended`: all 8 attempts
     lost the conditional write or met a retryable store error. Rerun.

   The JSON report carries `family`, `active_write_version`,
   `stamp_ahead_of_clock_ns`, `binary_rollback_limit` (the text of what an
   activation of `compaction-record` at 3, `catalog-head` at 3 or `rollup`
   at 1 makes impossible, on the run that activates it and on a rerun that
   resumes its pending fence walk, also printed as a `binary rollback
   limit:` line, and `null` for every other run) and `fence_walk` (`tenants`,
   `buckets_raised`, `buckets_already_fenced`, `buckets_unprovisioned`,
   `leases_created`, `leases_replaced`, `leases_already_parked`,
   `complete`, `fence_complete_unix_ns`, `failure`). A non-null
   `stamp_ahead_of_clock_ns` means the activation was stamped further past
   this host's clock than `--clock-skew-allowance`, because the process
   that stamped the family's previous `fence_complete_unix_ns` ran on a
   clock that far ahead. Find that clock before certifying.

   Writers pick the activation up on their next `sys/compat` read, within
   60 seconds, and a writer whose last successful read is 10 minutes old
   refuses to publish. From the activation on, a build that cannot write
   N+1 refuses the family's publishes, so rolling back to it stops those
   writes; once an N+1 object exists, that rollback is a downgrade. See
   [Rollback versus downgrade](../../compatibility.md#rollback-versus-downgrade).
7. **Migrate** the objects still at N. Retention ages some out at no cost.
   Start the migration by restarting the maintain processes with the flag
   added, under the maintain credential:

   ```sh
   ravel-server --mode maintain --tenant-hash-key-file <key> --background-migrate ...
   ```

   The flag is off by default, has no environment variable, and the
   process refuses to start with it unless it runs the maintenance loop
   (`--mode maintain`, or `--mode all` without `--disable-maintenance`), and
   refuses it without `--tenant-hash-key-file`. Each hourly tick of the compat maintenance
   task, the first as soon as the process joins the maintain live set,
   walks every owned tenant's provisioned metrics, logs and spans signals
   toward the active version under the policy, 10,000 L0 records per
   tenant and signal per tick, resuming from a cursor (see
   [Compat maintenance units](#compat-maintenance-units)).
   Watch the maintain process's log:
   - `INFO` `background migrate: walked toward the active version`, with
     `tenant`, `signal`, `family`, `active_version`, `buckets_examined`,
     `buckets_migrated` and `records_migrated`: progress. A unit already
     at the active version logs nothing, so the lines stop once every
     unit is done.
   - `WARN` `background migrate: walked with held buckets; the floor stays
     unraised`, with `holds`: a held bucket blocks certification. The hold
     reasons are under [Format migration](#format-migration).
   - `WARN` `background migrate: refused by the compat policy`, with
     `reason`.
   - `WARN` `background migrate: unit failed; retried next tick` and
     `background migrate: no unit ran this tick; retried next tick`.

   Confirm the result per tenant with `ravel-cli maintain audit-versions
   --tenant <t>` (see [Auditing live versions](#auditing-live-versions)).
   Alternatively run `ravel-cli maintain migrate` under the Maintain
   credential; see [Format migration](#format-migration) for its holds and
   exit codes. Without `--count-index-build` that command installs no
   `sys/compat` policy and writes the family's baseline version, so it cannot
   carry `rseg` to 8: use the background migration for that. Do not give it
   `--target-version 8` before the activation. On a tenant with nothing below
   the target it raises the floor to 8, and every writer still at 7 is then
   refused.

   A bucket already compacted at version N needs a `--reencode-compaction-parts`
   run, which the background walk never does. For `rseg` that run writes 7, so
   metrics parts compacted at 7 stay until retention removes them, and
   `compat certify` for `rseg` 8 cannot succeed while any remain. On a store with `didx` active,
   give a logs run `--count-index-build` as well, so that the outputs it
   re-encodes keep a count index (see
   [Keeping the count index of re-encoded parts](#keeping-the-count-index-of-re-encoded-parts)).
8. **Certify**, for `rseg`, `rlog` or `rspan` only, once migration is
   done:

   ```sh
   ravel-cli --tenant-hash-key-file <key> compat certify \
     --family <family> --version <N+1> \
     --max-flush-lifetime 1h --t-req 30s --clock-skew-allowance 1m \
     [--budget-records <units>] --json
   ```

   It refuses to start its census before the activation plus
   `H + P + T_req` and before the newest fence time plus `G_pre`, each
   plus the clock-skew allowance; `H` is 10 minutes and `G_pre` is
   `3 h + 2 × max_flush_lifetime + P + T_req`. The newest fence time is
   taken over the provisioned buckets of the family's own signals only
   (metrics for `rseg`, logs for `rlog`, spans for `rspan`; alerts and
   audit are never provisioned), and a bucket born fenced, whose fence
   time is 0, is left out.
   `--max-flush-lifetime` (default `1h`<!-- pin: cli:compat certify:--max-flush-lifetime -->) is raised to the value `sys/gc`
   records when that is larger, and `--t-req` (default `30s`<!-- pin: cli:compat certify:--t-req -->) is the store
   request timeout. With the defaults and `P` of 1 hour<!-- pin-allow: example value: a --max-publish-lifetime P of 1 hour -->, `G_pre` is
   6 h 0 m 30 s, so the earliest certify is 6 h 1 m 30 s after the last
   bucket was fenced. The census reads every live member object's trailer
   and stops, writing no certificate, on any member below N+1, any member
   it cannot read, any trailer that disagrees with its record's stamp, and
   any incomplete listing. `--budget-records` caps the
   `(tenant, signal, shard)` units one run covers (unset is no cap); a run
   saves its progress to the cursor `sys/maintain/certify/<family>/cursor`
   when the budget stops it and when its census finishes, and the next run
   resumes from there. The census also fences, at the activation epoch,
   every provisioned bucket it reaches that is still unfenced, such as one
   a blind or lagging gateway provisioned after the activation's walk, so
   certify can write provisioning records. A bucket it fences that way has
   a fence time of now, and the recheck after the census then refuses
   with `BucketRecentlyFenced` until that time plus `G_pre` and the
   clock-skew allowance, about 6 hours with the defaults; rerun then. On a
   clean census it writes the
   certificate, sets the late-write watermark to the census start, raises
   the format floors, and deletes the cursor. Exit codes, by `outcome`:
   - 0, `certified`: the certificate is written. The report carries
     `version`, `member_count`, `buckets_scanned` and
     `newest_created_unix_ns`. Go to step 9.
   - 3, `contradicted`: `member_key` is a live member at `found_version`,
     below N+1. Migrate it (step 7) and certify again.
   - 5, `held-member`: `member_key` is at a `version` this build cannot
     read. Re-ingest or discard it.
   - 4, `incomplete`: `--budget-records` stopped the run after
     `units_examined` units. Rerun the same command.
   - 4, `finalization-pending`: an earlier run wrote the certificate
     (`version`, `certified_unix_ns`) but did not finish raising the
     floors, and no late-write pass has run since (`watermark_unix_ns`).
     The maintain process finishes the raises on its first tick after that
     pass (step 9); a rerun after that pass finishes them too and exits 0.
   - 5, refused: the reason is printed. The ones an operator meets are the
     time gate (`now` and `not_before`, in Unix nanoseconds; rerun after
     `not_before`), a bucket fenced too recently for its `G_pre`,
     `FenceWalkIncomplete` (rerun `compat activate`), a bucket fenced below
     the activation epoch, a tenant set that changed during the census, an
     incomplete shard listing, a member absent, corrupt or whose trailer
     disagrees with its stamp, `sys/compat` changed or replaced during the
     run (rerun), `ConcurrentCertify` (another certify run created or
     replaced the certify cursor first, so this run's conditional write on
     it failed; nothing holds the cursor, and a rerun resumes from whatever
     cursor is there), a
     family that is not class A, and a family already certified at or
     above the target.
   - 1: a store or decode fault, or an entry under `t/` that is not a
     tenant or that certify cannot address (remove it). Rerun; units examined since the last
     saved cursor are examined again, so a large store is cheaper to
     certify in `--budget-records` steps.
9. **Verify late writes.** A maintaining process (`--mode maintain`, or
   `--mode all` without `--disable-maintenance`) started with
   `--tenant-hash-key-file` runs the late-write pass for every certified
   family under the maintain credential: on its first tick after the
   certificate, and then once a day. It needs no `--background-migrate`.
   See [Compat maintenance units](#compat-maintenance-units) for the pass,
   its log lines and its gauges. To run the pass now, or to read the
   state:

   ```sh
   ravel-cli --tenant-hash-key-file <key> compat verify [--family <family>] \
     --clock-skew-allowance 1m --json
   ravel-cli --tenant-hash-key-file <key> compat status --json
   ```

   `verify` runs the pass for `--family`, or for every class-A family that
   carries a certificate; a `--family` that is not `rseg`, `rlog` or
   `rspan` runs no pass. It exits 3 when a pass found a late write or any
   family is `contradicted`, and 0 otherwise. A pass whose certificate was
   replaced while it ran (`certificate_replaced` `true`) marks nothing
   `contradicted`, so a late write it found exits 3 with that family's
   `contradicted` still `false`; rerun `verify` against the new
   certificate. Its JSON report adds `late_write_passes`, one per family
   the pass ran for (`family`, `examined`, `certified`,
   `certificate_replaced`, `watermark_unix_ns`, and `late_writes`, each a
   `record_key` and `version`). `status` runs no pass and exits 0. With
   `--json` both print, per family, `active_write_version`,
   `activated_epoch`, `activated_unix_ns`, `activated_by`,
   `fence_complete_unix_ns`, `contradicted`, `watermark_unix_ns`,
   `finalization_pending` and `certificate` (`version`,
   `certified_unix_ns`, `member_count`, `newest_created_unix_ns`,
   `buckets_scanned`, or `null`), beside the record's
   `baseline_release_major`, `baseline_release_minor`, `compat_epoch` and
   `max_publish_lifetime_ns`. The text output, without `--json`, omits
   `activated_unix_ns`, `activated_by`, `newest_created_unix_ns` and
   `late_write_passes`. A store with no `sys/compat` prints
   `outcome` `absent` and exits 0; an unkeyed run exits 5, and a fault
   exits 1. `finalization_pending` is `true` exactly when the family
   carries a certificate, is not `contradicted`, and its watermark is at or
   below `certificate.certified_unix_ns`: from the certify run, which sets
   the watermark to its census start, until a late-write pass moves it
   past the certified time. It is `false` for a contradicted certificate.
   The maintain process's `ravel_compat_certify_finalization_pending`
   gauge and the watermark refusal of the
   [retired-reader startup gate](#retired-reader-startup-gate) use the
   same predicate, so while it is `true` a release that retires the
   family's older reader refuses to start.

   A late write below N+1 marks the certificate contradicted: roll back to
   the release that reads both versions, migrate, and certify again.
10. **Retire** the N reader in a later release, once `compat status`
    shows the family with `contradicted` `false`, `certificate.version` at
    or above N+1 and `watermark_unix_ns` greater than
    `certificate.certified_unix_ns`. That release starts only on that
    state, and refuses a store that has `sys/tenancy` but no `sys/compat`
    (see [Retired-reader startup gate](#retired-reader-startup-gate)).
    Rolling back from it to the release that reads both versions is safe.

### Activating the count index (`didx`)

The `didx` family governs the logs count index's derived-index container. Its baseline
is 0, which means "write no index": `compat init` writes no entry for it,
so `compat status` lists no `didx` family on a store until it is
activated, and an existing store's `init` sees no difference. In this
release compaction, `maintain migrate`, the erasure rewrite and the force-2
re-encode write an index only when `didx` is active at 1 and their
`count_index_build` switch is on. In `ravel-server` the switch,
`--count-index-build` (`RAVEL_COUNT_INDEX_BUILD`), is on by default;
`--count-index-build=false` turns it off. It
acts only in a process that runs the maintenance loop (`--mode maintain`,
or `--mode all` without `--disable-maintenance`). In `ravel-cli` only
`maintain migrate --reencode-compaction-parts` has the switch, off by
default, and it acts on the re-encoded outputs alone: `compact-bucket`,
`compact-tenant` and `migrate`'s L0 migrations write no index.

The server decides at startup whether the build runs. It reads `sys/compat`
once and builds only when `didx` is active at 1 and `compaction-record` is
active at 3. Otherwise it logs one line, `count index build off: <reason>`,
runs no builder and deducts no memory
([Count index switches](configuration.md#count-index-switches) lists the
reasons). **So activating `didx` starts no index on a running server:
restart every process that runs the maintenance loop after the last step
below, and its compactions then publish indexes.** The
switch and these conditions are the same on every compaction route: an
output the [scatter route](#one-pass-scatter-route-on-by-default-in-ravel-server)
writes publishes its index as a single-level or two-level output does.

The build reserves memory for the index builders. While it is on, the
builder budget, 160 MiB per concurrent merge, is deducted from the merge
memory budget before the log part memory target is derived: 160 MiB times
`--maintain-unit-concurrency` (640 MiB at the default 4<!-- pin: server:--maintain-unit-concurrency -->), also for the
units the scatter route writes. An explicit
`--maintain-l1-part-memory-target-bytes` is not changed. Where the derived target
sits at its 256 MiB floor, the deduction does not lower it, so the builders'
memory adds to the process's there. The server's
startup line `performance default resolved` names the resolved switch as
`count_index_build` and the bytes taken from the budget as
`count_index_deduction_bytes`, 0 when the target is the flag's or the
fallback.

`compat activate --family didx --version 1` refuses with
`PrerequisiteNotActive` (exit 5) unless `compaction-record` is active at 3
or more and `rewrite-record` at 2 or more, because only those record
versions can name an index. `compat activate --family rewrite-record
--version 2` refuses the same way unless `compaction-record` is active at 3
or more: a build older than this release writes only `rewrite-record` 1,
so with `rewrite-record` active at 2 it would refuse every erasure rewrite,
and that must not happen before the rollback limit below. Each refusal
names the next step to run as a full `compat activate --family F --version
N` command. Each activation moves one version, so the order, with the
usual attestation flags on every command, is below. Read the binary
rollback limit after the table before you run the `compaction-record 3`
step.

| Step | What writers emit afterwards |
|---|---|
| Install this release on every role | version 1 and 2 records, no index |
| `compat activate --family compaction-record --version 2`, if it is at 1 | unchanged: a plain compaction writes version 1, a `--reencode-compaction-parts` run version 2 |
| `compat activate --family compaction-record --version 3` | unchanged: no record carries an index yet |
| `compat activate --family rewrite-record --version 2` | unchanged: an erasure rewrite still writes version 1 |
| `compat activate --family didx --version 1` | unchanged until a restart, from a server run with `--count-index-build=false`, and from any `ravel-cli` run but `maintain migrate --reencode-compaction-parts --count-index-build`, whose re-encodes write version 3 records with an index |
| Restart every `ravel-server` that runs the maintenance loop | its compaction writes version 3 compaction records with an index |

The first `didx` activation inserts the family's entry at version 1.
`compat activate` refuses `--version 0` for any family (`ZeroTarget`), and
an older build that activates another family keeps the `didx` entry.

**Binary rollback stops at `compaction-record` 3, before the first index.**
From `compat activate --family compaction-record --version 3` on, a build
older than this release cannot write the active version and refuses to
publish compaction records (`ActiveVersionNotWritable`); once a version 3
record exists it also refuses to read it. Activation cannot be lowered, so
no step undoes either. The command prints this limit when it activates 3,
and again when a rerun resumes that activation's pending fence walk
(`outcome` `resumed-pending-walk`), as text and as `binary_rollback_limit`
in `--json`. So:

1. Before that activation, rollback below this release is an ordinary
   binary rollback: nothing this release wrote is outside what the older
   build reads.
2. From that activation on, roll forward only. In a release with the
   writer wired, turn its `count_index_reads` and `count_index_build`
   switches off first (`--count-index-reads=false` and
   `--count-index-build=false`), which returns every statement to the scan and stops
   new indexes, then ship a release at or above this one that carries the
   fix.

A force 2 re-encode (`--reencode-compaction-parts`) runs with
`compaction-record` active at 2 or 3, so this activation order does not
stop the RLOG migration it exists for. It runs only through `ravel-cli
maintain migrate`. Once `didx` is active, run it with `--count-index-build`:
without that switch a logs output it re-encodes publishes without an index
and counts over it are scanned
([Keeping the count index of re-encoded parts](#keeping-the-count-index-of-re-encoded-parts)).

### A writer below a recorded format floor

A recorded floor says that a bucket holds no live object of its family below
the floor's version. A writer keeps that true. It refuses to publish an object
below the floor of the bucket it writes into. The usual cause is a
rollback: `migrate` raised a floor to N+1, and a build that writes N is
running again.

What you see:

- At startup, each ingest (`all`, `gateway`) and `maintain` process reads the
  provisioning record of every tenant named by `--tenant-token`,
  `--tenant-token-file` and `--maintain-tenant`, for metrics, logs and spans.
  That is one GET per tenant and signal. It logs one warning per tenant,
  signal and family whose floor is above the version this build writes, with
  both numbers, and sets `ravel_format_floor_above_writer{family}` to the
  count. The process starts either way. Queries, the fold and retention run
  as normal, and so does the retention version hold. A tenant that is not
  named by a flag is not checked at startup. Its writes are still checked.
- On ingest, the check runs when a write is admitted, before it is
  buffered. It uses the provisioning record the router already caches for
  routing, so it adds no store read. A refused write, strict or buffered, is
  answered with a retryable error naming the family, the floor and the
  version (HTTP 503), and nothing of it is buffered. A floor raised while a
  writer runs takes effect once the writer reads the record again. A write
  has it read again when the router's copy is more than 60 seconds old, and is
  checked against the older copy if that read fails, or has not answered 250 ms
  after it started, while the copy is inside its grace window. Rows buffered before that re-read are checked again when their flush
  opens: they are dropped and counted, the flush makes no PUT, and a strict
  write waiting on them gets the same error. A buffered write among them was
  already acknowledged, so those rows are lost.
- A provisioning record whose floor history fails validation, in any family,
  fails the ingest router's read of that record the way a corrupt generation
  history does. Writes for that tenant and signal are then refused with
  `StaleProvisioningView` (HTTP 503): at once for a tenant the router has no
  cached view of, and once the cached view's grace window ends otherwise. The
  same holds for a record the store cannot serve at all, such as one whose
  stored checksum no longer matches its body. After a failed read the router
  does not read that tenant's record again for 1 second, then 2, 4 and so on,
  doubling on each consecutive failure up to 30 seconds; a successful read
  resets it. A burst of writes shares one read, so one failure waits 1
  second. A write inside that window is refused, or routed on the cached
  view inside its grace window, without a store read. Each failed read logs
  one ERROR line naming the tenant hash, the signal, the cause and the delay
  before the next read, and counts once under
  `ravel_ingest_provisioning_read_failures_total{mode,signal,cause}`, where
  `cause` is `store` (the GET failed) or `decode` (the record did not decode
  or failed validation). That counter counts reads;
  `ravel_ingest_stale_provisioning_flushes_total` counts the refused writes,
  which outnumber the reads. The first-write provisioning check on every
  ingest request treats a store error as a pass, logs a WARN, and backs off
  the same way, so the request is answered by the router's decision. A
  record it reads but cannot accept (undecodable, an unsupported version,
  misfiled, a corrupt generation history) fails the request, and requests
  inside the same backoff window fail with the same error without reading
  the record again. A
  `maintain` compaction or erasure rewrite of the tenant's buckets fails its
  floor read and writes nothing.
- In a `maintain` process, a compaction or erasure rewrite reads the bucket's
  provisioning record before it claims the bucket or writes anything. That is
  one GET per run. A refused run builds and publishes nothing, and the
  maintenance loop moves on to the next bucket. An erasure request whose
  rewrite is refused stays pending, so its deletion waits too.
  `ravel-cli maintain migrate` and the `ravel-cli` compaction commands check
  each bucket the same way; `migrate` stops at the first refused one.
- Every refusal logs a warning. An ingest or `maintain` refusal counts under
  `ravel_format_floor_refused_total{family}`. `ravel-cli` renders no
  `/metrics`, so its refusal is the command's error, naming the family, the
  floor and the version, and a nonzero exit.

What to do. Pick one of two ways out:

1. Roll forward to a build that writes at or above the floor. The floor
   stays true, so nothing else is needed. If the rollback also wrote below
   the floor, run `migrate` as well (see the second way).
2. Keep writing on the rolled-back build with `--write-below-format-floor` on
   its ingest and `maintain` processes. Each publish below the floor then
   lands, logs a warning and counts under
   `ravel_format_floor_writes_below_total{family}`. The floor is never
   lowered, but it is no longer true: `audit-versions` reports it
   `contradicted` and exits nonzero, so the old reader cannot be retired on
   it. Once you roll forward, run `migrate` for the family. It rewrites the
   objects below the target. A floor already at the target is not raised
   again, so after the rewrite that floor reads `stale` rather than
   `current`. It reads `current` again only after a later version raise
   appends a new floor for the family.

### Format crossings at startup

A build whose reader window no longer covers a stored version refuses those
objects at query and compaction time. `ravel-server` can report such entries
when it starts, before any listener binds:

```sh
ravel-server ... --format-window-check off      # the default: no check
ravel-server ... --format-window-check warn
ravel-server ... --format-window-check refuse
```

The check is off by default because it is not free: `warn` and `refuse`
download every statically known tenant's folded catalog before any listener
binds, which can take up to `--format-window-check-timeout` (default `20s`<!-- pin: server:--format-window-check-timeout -->),
close to a liveness probe's budget. Turn on `warn` (or `refuse`) for the first
starts of a new release, when a format crossing is possible, and back off once
those starts have reported clean. Under `off` startup makes no request for the
check and logs nothing about it at info level.

For each statically known tenant and each of metrics, logs, spans, alerts and
audit, the check reads the catalog HEAD and every snapshot part that HEAD
names. It counts the entries whose recorded `segment_format_version` is
outside the reader window of that signal's format: RSEG for metrics, RLOG for
logs, alerts and audit, RSPAN for spans. The window comes from each reader's
own constant, the same source `audit-versions` reads.

The statically known tenants are those named by `--tenant-token`,
`--tenant-token-file`, `--maintain-tenant` and the rules in
`--alert-rules-file`. A deployment that authenticates every tenant through
OIDC or mTLS and names none of these checks nothing, and startup logs that
no tenant was checked.

- `warn` logs one `WARN` line per (signal, version) with the entry count, the
  number of tenants and the reader window, then starts.
- `refuse` exits non-zero before any listener binds. The error names each
  signal and version, for example
  `signal alerts version 4 (1 entries in 1 tenants; reader window RLOG 5..=6)`.
- A store error, a corrupt HEAD, or a snapshot part that does not match the
  blake3 its HEAD names is a check that could not run, not a clean result.
  `warn` logs it with the tenant and signal; `refuse` exits non-zero and says
  the check could not run.
- A HEAD or snapshot part whose format version is above the one this build
  reads was written by a newer build, and the message says so rather than
  calling it corrupt. It is still a check that could not run. The remedy is to
  upgrade this process to the build that wrote it, not to re-ingest.
- A snapshot part that is not found may have been swept by a fold that
  replaced the HEAD after the check read it. The check re-reads that HEAD and
  its parts once; a second not-found is a check that could not run.
- A HEAD GET denied with `AccessDenied` is a check that could not run, and
  its message names the cause: on S3, a role without an `s3:ListBucket` grant
  naming the HEAD key gets 403 for an absent HEAD, so it cannot tell absent
  from denied. The shipped roles in `deploy/iam/` carry that grant for all
  five signals; see "Bootstrap keys" in `deploy/iam/README.md`.

The check reads up to 8 (tenant, signal) pairs at once and stops at
`--format-window-check-timeout` (default `20s`<!-- pin: server:--format-window-check-timeout -->), so startup stays inside a
liveness probe's budget. The pairs not finished by then are reported as not
checked: `warn` logs each tenant and signal not checked and starts, and
`refuse` exits non-zero saying the check could not run to completion. Raise
the timeout for a deployment with many statically known tenants or large
catalogs.

Request cost, per tenant and per signal: one logical read (GET) of the HEAD,
plus one per snapshot part when a HEAD exists; the store may split a large
part into ranged requests, and retries add more. A (tenant, signal) never
folded costs the one read that finds no HEAD, so five reads per tenant is the
floor. The check issues no LIST, no HEAD request and no write. Byte cost: it
downloads every statically known tenant's folded catalog, each HEAD and every
part it names, on every start that runs the check.

Limits:

- Commit records above the HEAD watermark, the hours not yet folded, are not
  read. Finding them needs a LIST of the commit prefix. For metrics, logs
  and spans, `ravel-cli maintain audit-versions` lists the live records and
  covers them.
- Only metrics, logs and spans are ever folded: the server's fold loop and
  `ravel-cli catalog fold --signal` cover those three. No component folds
  alerts or audit, so those two signals have no catalog HEAD and the check
  reports nothing for them. The alert evaluator itself counts an alert
  object at a version this build cannot read: one older than this build
  reads is skipped (`ravel_alert_history_records_skipped_total`), and one
  newer refuses the evaluator's tick
  (`ravel_alert_history_newer_version_refusals_total`). No startup check
  covers audit objects.
- The version checked is the one the writer recorded in the catalog entry.
  The reader still checks each object's own trailer when it opens it.

On a pre-v1.0 build a crossing found here has one remedy, as described
above: re-ingest or discard the objects at the retired version. Start with
`warn` to see the counts, and use `refuse` on a deployment that must not
serve with part of its catalog unreadable.

### Retired-reader startup gate

A release that drops the reader for an older version of `rseg`, `rlog` or
`rspan` checks `sys/compat` before it resolves the tenancy marker, in every
mode. For each family whose reader it retired, it starts only when the
family entry carries a certificate at or above the
oldest version it reads, the certificate is not `contradicted`, and the
late-write watermark is past the certified time. Otherwise the process
exits before serving, with an error naming the family and the remedy. A
bucket with neither `sys/compat` nor `sys/tenancy` and nothing under `t/`
is a fresh store and starts. A bucket with `sys/tenancy` and no
`sys/compat`, or with data under `t/` and neither marker (a bucket written
before the tenancy marker existed), is refused with an error naming
`ravel-cli compat init`, which adopts the store from the release that reads
both versions. The gate checks for `t/` data with one LIST of its first
page; a failed LIST refuses, after the startup retries when the error is
transient.
`sys/compat` without a configured
`--tenant-hash-key-file` is refused too, because the certificates cannot be
authenticated. A watermark more than 7 days old logs a `WARN` line and
still starts.

No current release has retired a reader: the gate's reader set is empty,
and it returns without a request to the store.

## Legal hold

```sh
ravel-cli hold set --tenant <id> --scope <prefix> [--reason <text>]
ravel-cli hold clear --tenant <id> --scope <prefix>
ravel-cli hold list --tenant <id>
```

These commands write and read the audit records that both maintenance drivers
check before any destructive pass. Legal-hold records themselves are
undeletable by every role, Maintain included.

**A hold is honored by every delete batch that re-reads holds after the record
is durable.** A legal hold whose set record was durable before a delete batch
re-read the hold set is honored by that batch; every delete batch re-reads the
hold set immediately before its first delete, and a batch that cannot read it
deletes nothing.

- `hold set` returns once the record is durable, and prints
  `hold set: <scope>; honored by every delete batch that re-reads holds after
  now` for each scope.
- A delete batch is a superseded chain group, a retention bucket, a shard's
  orphan quarantine moves or quarantine purges, a signal's erasure-request,
  catalog object or idempotency-marker deletes, a shard's unreferenced part
  deletes, or an alert or query-audit retention batch
  ([deletion and GC](../../deletion-and-gc.md)). A running pass's later
  batches honor the hold; it does not wait for the next maintenance tick.
- The residual is a batch already deleting: a hold written after that batch's
  re-read and before its delete requests return is not honored by that batch.
  Run `ravel-cli hold list --tenant <id>` to confirm the scope is present.
- A batch whose re-read fails deletes nothing and counts on
  `ravel_maintain_legal_hold_refresh_failures_total`, the same counter a
  failed per-tick refresh moves.

### Hold scopes

To hold one shard, use the `--signal` and `--shard` form. One shard's objects
are under three sibling prefixes, `.../l0/<shard>/`, `.../c/<shard>/` and
`.../l1/<shard>/`, and each is checked independently. A hold that names only
one of them covers part of a shard and not the rest. The `--signal` and
`--shard` form writes all three in a single command.

| Scope | `hold set --scope` |
|---|---|
| Reaches into one or two of the three prefixes without covering all of them | Refused. The refusal names the `--signal` and `--shard` form. |
| A whole tenant (`t/<tenant_hex>/`) or a whole signal (`t/<tenant_hex>/<signal>/`) | Accepted. It covers all three prefixes of every shard that it spans, so it cannot be partial. |
| Reaches none of the three, such as one under `maint/` | Accepted. |

`hold clear` accepts any scope, partial ones included. The fold matches a
clear to a set by the exact scope string. A refused partial clear would
therefore leave a hold written before this rule with no way to release it.

### Retention under a hold

Under a hold the physical retention sweep is all-or-nothing. If any key that
it would delete is held, including a commit record or the retention tombstone,
the sweep:

- deletes nothing that pass,
- leaves the tombstone in place,
- counts the bucket,
- reports `SweptPartial`.

It does not delete around the hold. The commit records name the data objects
and the tombstone keeps the bucket excluded. Deleting those while the held
bytes stay would leave bytes that nothing can read and nothing can later
sweep.

The count is `ravel_maintain_retention_held_by_lease_buckets_total` on
`/metrics`, one per bucket per declining pass, summed over every signal.

A held bucket is a bucket kept past its retention window, so the count rises
for as long as the hold stands. That is expected. The count goes flat again
once the hold is cleared and the next pass retires the bucket. A total that
keeps rising after every hold is cleared means that some scope still matches,
and `hold list` shows which.

A bucket whose verifying listing finds a key the store cannot address under
its commit or `l1/` prefix also keeps its tombstone, and is counted in
`ravel_maintain_retention_unaddressable_held_buckets_total` once per pass.
Unlike the hold count, this one must not stay nonzero: inspect the keys under
the bucket's prefixes, which the sweep's warning names.

### Catalog objects under a hold

A hold whose scope covers `t/<tenant_hex>/catalog/`, which a whole-tenant
scope `t/<tenant_hex>/` also does, keeps the catalog objects that the current
catalog HEAD no longer names (`.csnap`, `.cstat`, `.kidx`, `.npost`) out of the
catalog sweep until it is cleared. A signal scope `t/<tenant_hex>/<signal>/`
and the `--signal`/`--shard` scopes do not reach catalog keys. Such an object
may hold statistics of rows an erasure request removed.

`ravel-cli erase status --tenant <name> --signal <signal>` reports this after
its request lines, in the list form and the `--request-id` form alike, with
one line for the tenant and signal:

```text
A legal hold keeps N unnamed catalog objects of this tenant and signal. They may hold statistics of erased rows.
```

- N counts the keys under `t/<tenant_hex>/catalog/<signal>/snap/` and `idx/`
  that the current HEAD does not name and that an active hold covers. When
  HEAD names a metrics rollup manifest, the parts that manifest lists count
  as named too. It
  applies no age gate, so it can include an object younger than the sweep's
  protection horizon, which the sweep keeps for its age as well.
- With N at 0 the line is absent. It is also absent when the signal has no
  catalog HEAD, because the sweep then keeps every catalog object whether or
  not a hold covers it.
- The line says nothing about any one request.
- When the count cannot be computed (the hold records, a catalog listing or
  the HEAD cannot be read, the HEAD does not decode, or the rollup manifest
  it names cannot be used), the command prints
  the request lines, then exits with an error saying the request states are
  complete and the legal-hold notice for that tenant and signal could not be
  computed, with the cause. It does not print the line as if N were 0.
- One run covers the one `--signal` given. Run it once per signal.
- Requests: after the request lines, the command lists the commit records of
  the tenant's legal-hold audit shard and GETs each one and its audit object,
  two GETs per record. That shard holds every hold set and clear ever written
  and the tenant's reshard audit records; with no record there, it is one
  LIST and no GET. Only when an active hold reaches a catalog prefix does it
  then list every page of `snap/` and `idx/` and GET the HEAD once, and the
  rollup manifest once when HEAD names one. It writes
  nothing.

A hold whose scope reaches only catalog keys (`t/<tenant_hex>/catalog/`) does
not hold up an erasure: the rewrite, the refold and the request's `.done` go
ahead, and only the catalog sweep keeps the objects. A hold that covers a
bucket's commit records, as a whole-tenant, signal or shard scope does, holds
up that bucket's rewrite, and the request stays pending with no `.done` until
the hold is cleared. On `/metrics`, the gauge
`ravel_maintain_catalog_objects_held_by_legal_hold`, by `mode` and `signal`,
counts the catalog objects the HEAD does not name, older than the sweep's
protection horizon, that the sweep kept because a hold covers them. It is
set once per maintenance cycle to the sum over the tenants the process swept
in its last completed cycle; sum it across maintain replicas. A tenant whose
sweep failed, or whose tick did not reach the sweep, adds nothing that cycle.
It does not count an object younger than the horizon, an object the HEAD
named when the sweep first read it, an object kept because the re-read of
the holds before a delete failed, or any object of a signal with no catalog
HEAD, so it can read below the `erase status` count above. It returns to 0
once the hold is cleared and the next sweep deletes the objects. It has no
tenant label: the sweep's INFO line, whose message contains
`unreferenced catalog object sweep pass complete`, carries the tenant and its
figure in the `held_by_legal_hold` field.

### Verifying a completed erasure

`ravel-cli erase verify` reports what the catalog HEAD and the served set
establish today for one request. It reads object storage and writes
nothing.

```sh
ravel-cli erase verify --tenant <name> --signal <signal> --request-id <id> [--shards <n>] [--json]
```

It runs three checks and gives each a verdict:

- **request**: the `.done` exists and decodes. A `.dreq` with no `.done` is
  `pending`, and the other two checks do not run. No record at all, or a
  record that does not decode, is `unknown`.
- **served set**: the command resolves every ingest hour from the first up to
  the hour of now plus the clock-skew allowance, the way the server's query
  path resolves a window, with provisioning enforced. A served object
  that one of the request's rewrites superseded fails the check, named by
  key. Any other served object is cleared only when it is an output of a
  rewrite chain that applied the request, when it was ingested after the
  request, or when its event range lies outside the request's window.
  Anything else, such as an L0 object in scope, is `unknown`: its rows
  cannot be ruled out without reading them.
- **head**: no entry in any snapshot part HEAD names is for an object the
  request's rewrites superseded. With HEAD absent there is no entry to
  check, but the check still carries an `unknown` finding for each named
  bucket with a gap in the superseded set, and for a completion that names
  no bucket (below), so an absent HEAD does not verify on its own.

The request's rewrites are the rewrite records, in the buckets the
completion names, whose applied request ids include this request. What they
superseded is their inputs and, down each superseded-record chain, every
older record's parts and inputs. That set can be short in a bucket in two
ways.

A bucket has a strict gap when:

- the completion names no bucket at all (below);
- the bucket is named but could not be listed, or no rewrite record listed
  there applied the request, which includes a named bucket whose rewrite
  records are gone;
- a rewrite record listed there is gone by the time it is read, could not be
  read, or does not decode;
- a record on an applying rewrite's chain could not be read or does not
  decode;
- a record is gone above an applying rewrite: the chains of two applying
  rewrites do not end at the same gone record, or an applying chain ends at a
  gone record while another listed rewrite record's chain does not reach an
  applying rewrite (a gone record above the newest applying rewrite with no
  listed record above it is not detected, and the bucket has no gap: its
  served outputs went through a rewrite that applied the request); or
- the completion does not name the bucket, so its rewrite records were never
  listed.

A bucket has a truncated gap when every rewrite record listed there was read
and decoded, at least one applied the request, and the one record gone is at
the old end of the applying rewrites' chains: a superseded-record key below an
applying rewrite whose read returns not-found. That is the normal state after
the protection horizon: once HEAD names none of a superseded generation's
objects, the superseded-input sweep deletes that generation's record, oldest
first, and the request still verifies. A read that fails other than
not-found is not taken for such a deletion: it makes the gap strict and is
reported as `could-not-read`.

For each named bucket with a strict gap, the head check carries one `unknown`
finding whether HEAD is present or not, and the served-set check carries one
when it serves an object in that bucket. A HEAD entry or served object in a
bucket with a strict gap, named or not, is cleared only when it was ingested
after the request or lies outside the window (both defined below); otherwise
it is `unknown`, named by key. A bucket with a truncated gap gets no finding
of its own. A HEAD entry there is cleared when it was ingested after the
request, lies outside the window, or is an output of an applying rewrite or
of a rewrite record whose chain reaches one; any other HEAD entry there is
`unknown`, named by key, such as an output of the swept generation that HEAD
still names, or an output of a compaction published over an applying
rewrite, since the check does not follow a compaction record's chain. A served output of a rewrite chain that applied the request is
counted as rewritten in a bucket with no gap or a truncated one, and is
`unknown` in a bucket with a strict gap. A failed read while collecting the
set is also reported as `could-not-read` by both checks.

A completion an older server wrote may name no bucket: that server left the
completion's per-bucket dropped counts empty. The current server names each
bucket its completion pass reached in which a rewrite record names the
request. The command does not search for the request's rewrites anywhere
else. On a completion that names no bucket,
nothing says what the request's rewrites superseded, so an empty superseded
set is not taken as evidence. The head check carries an `unknown` finding
whether HEAD is present or not, the served-set check carries one when it
serves any object, no served object is cleared as an output of a rewrite that
applied the request, and the overall verdict is never `verified`: it is
`unknown` (exit 3), or `could-not-read` (exit 6) when a read failed. The reason
reads `the completion names no bucket, so what its rewrites superseded
cannot be enumerated`, and the request line gives `0 completion bucket(s)`
(`completion_buckets` in `--json`).

The terms the checks use:

- **Applied the request**: a rewrite record's drops name the request id. The
  record holds no matchers, so the command takes the rewrite's word for which
  rows it dropped.
- **Ingested after the request**: the object's ingest hour, which the writer
  pins when it opens the flush and which its commit record and that record's
  key carry, opened after the
  acknowledgement time plus the clock-skew allowance. The allowance is the
  compactor's default (5 minutes<!-- pin: cli:gc-config set:--clock-skew-allowance -->), not one read from the deployment. The
  store's own timestamp plays no part, so a copied bucket or an edit to object
  metadata cannot move an object out of scope.
- **Outside the window**: the object's stored event range cannot overlap the
  window, by the rule the rewrite itself uses. A zero bound is no limit on
  that side: a request with only `--window-start-ns` covers every event at or
  after it, one with only `--window-end-ns` every event before it, and one
  with neither covers every event. An object whose stored event bounds are
  both 0, or whose minimum is above its maximum, is never cleared this way.

| Verdict | Exit code | Meaning |
| --- | --- | --- |
| `verified` | 0 | Every check verified. |
| `unknown` | 3 | No check failed, and at least one has no evidence either way. |
| `failed` | 4 | A superseded object is still served, or still named by HEAD. |
| `pending` | 5 | A `.dreq` exists and no `.done` does. |
| `could-not-read` | 6 | A store read failed other than not-found, and no check failed. |

An argument error (a missing or malformed flag) exits 2, as for every
`ravel-cli` command. Any other error before a check runs, such as a
`--request-id` that is not a UUID, exits 1. `--json` prints one JSON document with the same fields as the text
report.

- The event window comes from the `.dreq`, which the erasure-request sweep
  deletes some time after completion. Without it the window is unknown and
  every in-scope object counts as overlapping it, so an object outside the
  original window that no rewrite covered reads `unknown`.
- `--shards` defaults to the ceiling of the tenant's provisioning record. With
  both, they must agree. With neither, the served-set check is `unknown`. A
  resolve over too few shards never visits the rest, so the count it ran with
  is checked against what the command already read: HEAD's shard count, the
  shard of every HEAD entry, and the shards the completion names. If any is
  at or above the count, the served-set check is `unknown` with that reason.
- A failed read while collecting what the request's rewrites superseded (a
  LIST of a completion bucket, or a GET of a rewrite record) leaves the
  served-set check `could-not-read`, with or without a HEAD, because every
  served object is checked against that set first.
- Requests: a GET of the `.done` and of the `.dreq`. For a completed request
  it then reads every LIST page of each bucket the completion names, the
  rewrite records listed there and each older record down an applying
  rewrite's chain; the provisioning record and the resolve; the records a
  served L1 segment's chain passes through, and those of an L1 entry HEAD names
  in a bucket whose superseded set is incomplete; then HEAD and every
  snapshot part it names. It GETs each record at most once.

`verified` means the served set and HEAD agree with the completion. It does
not mean the bucket is clean:

- The inputs the request's rewrites superseded stay in the same bucket until
  the superseded-input sweep deletes them, and longer when a
  [legal hold](#legal-hold) keeps them. They are no longer served, but they
  still hold the erased rows.
- On a versioned bucket, noncurrent versions of deleted or replaced objects
  remain.
- A backup, a copied bucket or a restored one can still hold the erased rows.
  The command reads none of them.
- HEAD's postings and the other index and statistics objects (`.npost`,
  `.cstat`, `.kidx`) are not checked, and neither are a metrics rollup
  manifest and its parts (`.rroot`, `.rday`). A rollup part holds sample
  values.

## Reclaiming a pre-namespacing cache directory

`cache reclaim-legacy` deletes local read-cache files that a binary from
before cache namespacing left behind:

```sh
ravel-cli cache reclaim-legacy --cache-dir <dir>          # dry run: lists only
ravel-cli cache reclaim-legacy --cache-dir <dir> --apply  # deletes
```

It is a local filesystem tool. It takes no `--store` and never touches object
storage.

- **Dry run by default.** With no `--apply` it prints each legacy file that it
  would delete and their total bytes, and deletes nothing.
- **`--apply`** deletes the matching entry files, which are regular files at
  their own canonical legacy path. Then it removes a legacy shard directory
  only when that leaves the directory empty.
- **Never touched**: a current namespace directory, a foreign file (which
  keeps its shard directory in place), a symlink or directory that carries an
  entry-shaped name, and anything outside `--cache-dir`.
- **Safe to run while the node is live.** No live code path reads or writes
  the legacy `<cache-dir>/<shard>` layout, so the delete races no read, write,
  or eviction on the running cache.
- **After a downgrade.** A binary rolled back to the pre-namespacing layout
  reads `<cache-dir>/<shard>` again and finds whatever reclaim left behind.
  After `--apply` it finds nothing there and starts with an empty disk cache.
  That is a cold start, not data loss. The next reads refetch from object
  storage, the same as on any fresh node. The local cache is disposable.

The legacy files exist because the layout changed:

- A node's local read cache writes entry files under a per-instance namespace
  subdirectory, `<cache-dir>/<namespace>/<shard>/<file>`. Two caches over one
  directory therefore cannot evict or miscount each other's files.
- A directory warmed by a binary from before that layout still holds files at
  the rootless layout, `<cache-dir>/<shard>/<file>`.
- Those files are inert. Nothing seeds, evicts, or counts them.
- They occupy disk, up to the old cache budget, on top of the current
  per-namespace budgets. Nothing deletes them implicitly.

## Repairing a forged Parquet table version

A Parquet table's definition is its newest manifest version under
`t/<hash>/pq/t/<table>/v/`, and each `CREATE`, `CREATE OR REPLACE` or `DROP`
writes the next number. No statement writes either of these:

- A version above 4294967296 (2^32).
- A `.pqm` key under a table's `v/` prefix whose slot is not a version number:
  the wrong length, an extra path segment such as
  `t/<hash>/pq/t/<table>/v/q/v/<20 digits>.pqm`, 20 digits too large for a
  `u64`, twenty zeros, or not all digits.

Such a key was put straight into the bucket, for example with a stolen Query
credential, which can create manifest versions.

Ravel skips such a key:

- Queries and DDL use the newest version at or below the bound. The table
  keeps its last legitimate definition and DDL on it still works.
- `parquet ls` and `parquet sweep` skip it too. The sweep neither deletes it
  nor deletes the versions beneath it because of it.
- The first listing in each process that finds one logs a `warn` line. The
  line names the tenant hash, the table, the highest such key's version
  characters and the repair command. `parquet ls` prints a line for each table
  that has one.
- A process tracks at most 4096 such tables. Past that, only one in every 1024
  listings of a further table logs the line.
- Until the flagged keys are removed, every resolve of the table lists all of
  them. Many of them make every query and DDL statement on the table slower.

The bound removes the automatic wedge from versions above 2^32 and from keys
that name no version. A forged version at or below the bound still blocks DDL
or serves as the table until you remove it with `--delete-version` after you
check the audit log. See
[forged version within the bound](#forged-version-within-the-bound). The root
fix is to narrow the Query role's manifest grant so that it cannot put such a
version at all. That fix is not done yet.

To remove the flagged keys:

1. List the table's versions under a credential that can read manifests,
   such as the Query role, to see who wrote each one and with what
   statement. Nothing is deleted without `--delete`:

   ```sh
   ravel-cli parquet repair --tenant acme --table clicks
   ```

   Each key prints escaped, with `stored_unix_ms` (when the store wrote it,
   by the store's clock), `created_by` and `statement`. Versions above the
   bound are marked `FLAGGED: above the version bound`. Keys under the prefix
   whose slot names no version are marked `FLAGGED: names no version`.
2. Rotate the credential that the version was written with. The repair
   removes the version, not the access that wrote it.
3. Delete the flagged versions with the Maintain credential, the only role
   that can delete manifest versions:

   ```sh
   ravel-cli parquet repair --tenant acme --table clicks --delete
   ```

   It deletes only the flagged keys and refuses to delete any version at or
   below the bound. The Maintain role cannot read manifests, so this run
   reports `created_by` and `statement` as unreadable. That does not change
   which keys it deletes.

   A key whose characters the store's path encoding changes, such as `~`,
   is listed escaped and marked `undeletable by Ravel`, with the key a delete
   of it would reach instead. `--delete` never sends it a delete. When the
   key is flagged, `--delete` prints it as skipped and exits non-zero naming
   it; a key that is not flagged, such as one that is not a manifest key at
   all, is only listed and does not fail the run. Delete that exact key with
   the Maintain credential through an S3 tool.

### Forged version within the bound

A forged version at or below the bound looks like any other version and is
not flagged:

- As the table's highest version, it is the table's definition.
- One at the bound itself leaves no next version, so every `CREATE OR
  REPLACE` or `DROP` on the table is refused with a 422 that names the version
  bound.

**Act before the next `parquet sweep` runs.** That sweep also deletes the
legitimate versions beneath the forged one once it is past the grace. If the
sweep has run, restore the noncurrent object versions, if the bucket keeps
them.

The audit log decides whether a version is forged:

- Every DDL statement that the server runs writes an `attempted` audit record
  before it touches storage (see [the audit guide](../audit.md)). A manifest
  version with no `attempted` record for its table at or shortly before its
  `stored_unix_ms` was therefore not written by Ravel.
- This holds under `--audit-mode required`. Under `best-effort` a statement
  can run without its record, so
  also check `ravel_audit_write_failures_total` for that window. Under `off`,
  the default, the server writes no record at all, and the audit log cannot
  decide the question.
- A matching record does not prove the version legitimate, because the
  record's text cannot name the version number that it went on to write. Also
  compare its statement with the version's `statement`.

To check and remove a suspect version:

1. List the table under the Query role, as in step 1 above. Note the suspect
   version's number, `stored_unix_ms`, `created_by` and `statement`.
2. As the tenant, read its DDL records around that time:

   ```sql
   SELECT ts_ns,
          attrs['query.status'] AS status,
          attrs['query.text'] AS statement
   FROM audit
   WHERE attrs['kind'] = 'query'
     AND attrs['query.language'] = 'sql'
     AND ts_ns >= TIMESTAMP '2026-10-04T09:00:00'
     AND ts_ns <  TIMESTAMP '2026-10-04T10:00:00'
   ORDER BY ts_ns;
   ```

   No `attempted` row naming the table before the version's
   `stored_unix_ms` means that no statement the server ran wrote it.
3. Rotate the credential, as in step 2 above.
4. Delete that one version with the Maintain credential:

   ```sh
   ravel-cli parquet repair --tenant acme --table clicks --delete-version 4294967296
   ```

   It deletes only that version's key and prints it. Before it touches the
   store, it refuses zero and any version above the bound (those are what
   `--delete` removes). It also refuses a version that is not listed. The next
   statement on the table numbers from the newest version left beneath it.

## The maintenance and inspection commands

Every subcommand shares the same store flags as `ravel-server`. The full flag
list is in [the generated CLI reference](../../reference/ravel-cli-flags.md).

| Command | Does |
|---|---|
| `cluster status [--tenant <t>] [--json]` | Reads the maintain worker, query worker, gateway process and compaction claim records from the bucket and reports them, and with `--tenant` the owner of each of that tenant's units whose shard count the bucket records. Needs no running server. Read-only. See [who maintains a bucket](#who-maintains-a-bucket). |
| `maintain compact-bucket` | One compaction pass over a single sealed bucket, printing the outcome. `--dry-run` computes the same plan and writes nothing. |
| `maintain compact-tenant` | Compacts every sealed bucket of one tenant and signal across shards. See [compaction](#compaction). |
| `maintain sweep --tenant <t> --signal <s> --shard <n> [--dry-run]` | One sweep pass (orphan collection, superseded inputs, unreferenced L1) over a shard. It prints the orphans quarantined, the orphan copies to quarantine that were refused, the quarantined objects reaped, the superseded records and data deleted, the superseded deletes refused, the superseded objects held because HEAD names them or cannot be read, the chain groups a legal hold kept, the unreferenced parts deleted, whether the pass covered the whole shard, and a line when the orphan breaker tripped or was overridden. It also prints the superseded objects held on the pinned-query window, the unnamed-since markers written, reset and retired, and what the orphan-marker reap did. It sweeps on the protection horizon, grace and maximum flush lifetime stored in `sys/gc`, holds a candidate HEAD no longer names until its unnamed-since marker is older than the stored maximum query duration plus HEAD cache TTL plus four times its clock-skew allowance, and refuses when the stored horizon does not cover its clock-skew allowance or is below its maximum compaction lifetime plus four times that allowance. `--dry-run` reports the eligible set and deletes nothing, and writes no marker. |
| `maintain status --tenant <t> --signal <s> --shard <n> --hour <n>` | Reports one bucket's state: sealed, tombstoned, compacted, L0 record count, superseded-input count, L1 segments present, unreferenced count. Read-only. |
| `maintain backlog --tenant <t> [--signal <s>] [--json]` | Reports row-level compaction backlog per shard and hour: committed, late, superseded, eligible and unsealed rows, with the request cost. Read-only. See [measuring the compaction backlog](#measuring-the-compaction-backlog). |
| `maintain audit-versions --tenant <t> [--shards <n>]` | Audits live on-object format versions and classifies each format floor. Exits nonzero on any anomaly or contradicted floor. |
| `maintain migrate` | Raises a format floor. See [format migration](#format-migration). |
| `maintain verify-custody --tenant <t> [--shards <n>]` | Re-verifies the content-addressed chain at rest: every live data object's key-embedded hash against its actual content hash (the objects surviving commit records name, and the compacted parts surviving compaction and rewrite records name), and every surviving compaction record's referenced inputs. An input the sweeper already legitimately reclaimed past its protection horizon is reported separately, not as an anomaly. For a tenant with a recorded key epoch, each live object's write time (its record's `created_unix_ns`) must fall in a recorded epoch. Each count index a live compaction or rewrite record names is fetched from its `cidx/` key: bytes whose blake3 or length differ from the record's reference, or whose hash prefix differs from the key, are a content-hash anomaly (`CONTENT MISMATCH (cidx)`), and a present index gets the key-epoch check (`EPOCH INCONSISTENCY (cidx)`). A named index the store does not hold is printed (`INDEX ABSENT (cidx)`) and counted, not an anomaly: the reader scans that output, so only coverage is lost. Count-index keys under each logs shard's `cidx/` prefix that no live record names are counted as unreferenced, not an anomaly. A key there that is not a count-index key is printed (`NOT A COUNT INDEX KEY (cidx)`) and counted on its own line, since the unreferenced sweep never deletes it. Retention removes such a key, whatever its name, only when it retires the ingest hour the key is under: an hour that holds commit records, on a tenant with a retention window. Neither removes a key under no ingest hour. No other signal's `cidx/` prefix is listed. The summary prints the indexes verified, the named indexes absent, the unreferenced indexes, the keys under `cidx/` that are not count-index keys, and, for a tenant with a key epoch, the live data objects and the count indexes located in an epoch on separate lines. Read-only; exits nonzero on any anomaly. |
| `catalog list --tenant <t> [--hours <n>] [--shards <n>]` | Lists the commit records the catalog resolves for that tenant over the last N hours. `--shards` must match what the data was written with. |
| `catalog fold` | One-shot fold for one tenant and signal. See [catalog fold and verify](#catalog-fold-and-verify). |
| `catalog inspect --tenant <t> [--signal <s>]` | Decodes and prints that signal's HEAD and every referenced snapshot part: watermark, keys, hashes, entry counts. When HEAD names a metrics rollup manifest, it also prints that manifest's days and each rollup part's header. It names the signal both as a word and as the numeric value read off the object, so a HEAD stamped with a different signal than the one asked for is visible. It reports rather than errors when no HEAD exists yet. Under each part it prints a census of the declared-column stamps its entries carry (`stamps: entries= stamped= with_sum= with_sum_wide= with_zero_count=`); `--entries` adds each entry's identity, the data object key derived from it (`UNDERIVABLE(<reason>)` when the identity cannot form one) and its stamp lines, and cannot be combined with `--json`. |
| `catalog verify` | Diffs the sealed record history against the snapshot. See [routine verification](#routine-verification). |
| `commit reconstruct` | Rebuilds record-less L0 data objects' commit records from their own footers. Stop maintenance first; see [troubleshooting](troubleshooting.md#commit-records-were-deleted-out-of-band). |
| `parquet repair --tenant <t> --table <name> [--delete \| --delete-version N]` | Lists one Parquet table's manifest version keys and flags those above the version bound and those naming no version; `--delete` removes exactly the flagged ones, and `--delete-version N` removes exactly version N (1 to the bound). See [repairing a forged Parquet table version](#repairing-a-forged-parquet-table-version). |
| `cache reclaim-legacy --cache-dir <dir> [--apply]` | Reclaims pre-namespacing local read-cache files. See [reclaiming a pre-namespacing cache directory](#reclaiming-a-pre-namespacing-cache-directory). Local filesystem only; dry run without `--apply`. |
| `segment inspect <path-or-key>` | Parses one metric segment: trailer, footer fields, section list, decoded series count. |
| `commit decode <key>` | Decodes one commit record: identity, referenced data object key, size and hash, sample and series counts, timestamps, then its declared-column stamp: one line per entry as stored, with min, max, null count, sum, wide sum and zero count (`ABSENT` when not carried), and `stamp: entries=<n> kept=<k>`, where `kept` counts the entries the query reader keeps. |
| `commit decode-compaction <key>` | Decodes one compaction record: identity, input set hash, each input identity, and each output segment's summary, with that part's declared-column stamp lines indented under it. |
| `commit decode-tombstone <key>` | Decodes one retention tombstone: identity, retirement time, retention window, observed record count. |

`segment inspect` and `commit decode` accept either a local file path or an
object-store key. A path that exists on disk is read directly. Any other path
is fetched from the configured store.

Every command that walks tenant data opens its report with the store that it
resolved. It refuses a walk that reaches no data at all on a defaulted memory
store. See [choosing a credential source](configuration.md#choosing-a-credential-source).

## Background

Decision records behind this page:
[L0 to L1 compaction](../../adrs/0018-l0-l1-compaction.md),
[age-based retention](../../adrs/0019-age-based-retention.md),
[the metric index and catalog fold](../../adrs/0020-metric-index.md),
[maintenance safety and coverage](../../adrs/0048-maintenance-safety-and-coverage.md),
[leased distributed maintenance](../../adrs/0065-leased-distributed-maintenance.md),
[durability hardening](../../adrs/0059-durability-hardening.md),
[format migration machinery](../../adrs/0066-format-migration-machinery.md),
[bounded-memory log compaction merge](../../adrs/0979-bounded-memory-rlog-compaction-merge.md),
[advisory compaction claims](../../adrs/1029-advisory-compaction-claims.md),
[retained-data compatibility](../../adrs/4233-retained-data-compatibility-contract.md),
and [alerts and audit signals](../../adrs/0040-alerts-and-audit-signals.md).
