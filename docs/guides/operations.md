# Operations

Configure, deploy, run and repair a Ravel cluster with the four pages below,
and operate Ravel Agents with the fifth.
They are for the person who owns the deployment. That person chooses the
object store and its credentials, brings the cluster up, keeps it compacting
and reclaiming, and is paged when it stops. The pages use the vocabulary in
[Concepts](../concepts.md).

For the spelling, environment variable and default of a flag, use the
generated [server flag reference](../reference/ravel-server-flags.md) and
[CLI flag reference](../reference/ravel-cli-flags.md). The pages below explain
how to choose a value.

- **[Configuration (day 0)](operations/configuration.md)** is what to decide
  before you start anything. It covers the storage backend and its
  credentials, the four storage credential roles and their policies,
  encryption, admission limits, and tenancy. It also covers the read cache
  tiers, retention and garbage-collection configuration, the durable shard
  count, the logs fetch policy, and the per-tenant declarations that change
  query cost. Several of these choices are permanent for the life of a bucket.
- **[Deployment (day 1)](operations/deployment.md)** brings a cluster up for
  the first time, in the order that the steps must occur. It covers store
  qualification, the bucket protection contract, the first deployment against
  a fresh bucket, and the Admin credential. It also covers readiness and the
  store reachability probe, durable auth refresh, the dedicated fragment
  listener, and federation to a remote cluster.
- **[Maintenance (day 2)](operations/maintenance.md)** runs the cluster. It
  covers the catalog fold, compaction, garbage collection and retention, the
  at-rest integrity scrubber, format migration, legal hold, and the
  maintenance and inspection commands. Read its first paragraph before you
  decide that you do not need a maintenance process.
- **[Troubleshooting](operations/troubleshooting.md)** is what to do when
  something is wrong. Each entry gives the symptom, the likely cause, how to
  confirm it, and the corrective action. The procedures where the obvious
  first action makes things worse are at the top.
- **[Ravel Agents](operations/agents.md)** runs `ravel-server --agents`. It
  covers the budgets and quotas with their metrics, the agent lifetime limit,
  the three agents capabilities and their store grants, where projected
  history goes, the sweep's cost, the discovery delay with several server
  processes, the clock assumptions, and the runbook for reconciling an effect
  in doubt.

When you budget host memory, remember the catalog's two record caches. By
default one process-wide budget covers both caches of every tenant,
`--catalog-record-cache-max-bytes`, derived at 2% of the process memory budget
and never below 90,000,000 bytes (10% of a memory budget below 900,000,000
bytes). It is not carved from that budget like the read caches: the caches
charge the shared SQL and fetch memory budget for the bytes they hold, and
decline an entry it has no room for. Past it, the least recently used entries are evicted across tenants,
never below a floor of 9,000,000 bytes per cache per tenant, so with more
actively-queried tenants than the budget holds floors for, the caches hold up
to 18,000,000 bytes per tenant above it. Where the process has no
process-wide budget (its memory cannot be read, or `--disable-cache` is set),
the caches are bounded per tenant instead: they cost up to 45 MB per
actively-queried tenant on top of the carved read-cache shares. Both halves
are enforced in bytes, 22.5 MB each: neither a commit record nor a compaction
record has a bounded size (each carries a repeated field the format does not
cap), so each cache charges every entry an estimate of the live heap it holds
and evicts until the tenant's summed charge is inside its budget.
`--catalog-record-cache-max-bytes-per-tenant` sets that per-tenant bound, and
under the process-wide budget it becomes a ceiling beside it. Startup logs the
budgets in force on the `catalog record caches sized` line.
`ravel_catalog_record_cache_held_bytes{cache}` and
`ravel_catalog_record_cache_entries{cache}` report the bytes each cache
charges and the entries it holds, summed over tenants; their ratio is the
measured bytes per entry. `ravel_catalog_record_cache_misses_total{cache}`
shows a tail past the budget: per query it stays above the commits published
since the previous query. [Caching](caching.md) has the derivation and the
sizing.

Related guides:

- [Observability](observability.md) for the metric families and the label
  allowlist.
- [Caching](caching.md) for read-cache sizing.
- [Disaster recovery](disaster-recovery.md) for bucket-level backup and
  restore.
- [Kubernetes](kubernetes.md) for the operator.
- [Cost model](cost-model.md) for predicting the request bill.

<!-- These anchors are kept so deep links written against the single-page
     version of this guide keep resolving after the split. -->
<a id="the-admin-credential"></a>
<a id="storage-credential-roles-adr-0055"></a>
<a id="declared-typed-attribute-columns-adr-0090"></a>
