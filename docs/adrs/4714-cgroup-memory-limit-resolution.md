# ADR-4714: Resolve the process's own cgroup for the memory limit

Status: Accepted (2026-12-28); built, real-host acceptance run on 2026-12-28 (#5626).
Epic #4714. The number is
the epic issue number. This ADR changes no persistent format, no object byte and no flag.
It changes which files the server, the loader and `ravel-cli maintain` read
to learn a cgroup memory limit, and which cgroups the memory gate's headroom
term covers. When built it amends ADR-1170 (available-memory amendment) and
ADR-2633 (host available memory amendment, decisions 1 and 6). Code
references are to main at `cd4e22208`.

Amends: ADR-1170 (the available-memory amendment), ADR-2633 (the host available memory amendment, decisions 1 and 6)

Stage 0 (a profiled baseline) is skipped: the epic makes no performance
claim. The three evidence blocks on #4714 are the baseline, and "Acceptance
on a real host" below states the figures the fix has to reproduce.

## Context

### Three readers, one assumption

Every reader of the cgroup memory limit opens fixed paths at the root of
`/sys/fs/cgroup`:

| Reader | Code | Files |
|---|---|---|
| Server sizing, `HostProfile::detect_cgroup_memory_limit_bytes` | `services/ravel-server/src/config.rs:6436` | `/sys/fs/cgroup/memory.max`, else `/sys/fs/cgroup/memory/memory.limit_in_bytes` |
| Memory gate sampler, `HostMemoryFile::path` and `read_cgroup_available` | `services/ravel-server/src/memory_gate.rs:468` and `:547` | the same two, plus the usage and `memory.stat` files beside them |
| `detect_host_memory_total_bytes`, used by `ravel-cli load`, `ravel-cli maintain` and the server's `mem_total_bytes` | `crates/ravel-maintain/src/config.rs:1593` | the same two limit files |

Those files are this process's own only when `/sys/fs/cgroup` is the root of
a private cgroup namespace, which is what a container on cgroup v2 gets by
default from Docker and containerd. Anywhere else they belong to the root of
the hierarchy. The v2 root has no `memory.max`, so the limit reads as
unknown. On v1 the root's `memory.limit_in_bytes` holds the no-limit
sentinel, with the same result.

Even where the fixed path is the process's own cgroup, only that one cgroup
is read. A limit on an ancestor is never seen, and the ancestor's limit can
be the one that binds.

### What was measured (#4714)

1. **No namespace, limit ignored.** The server in a systemd user unit under
   a slice with `MemoryMax=1900M MemorySwapMax=0`, on a host with
   4,078,759,936 bytes of memory. Without a namespace the startup stamp
   reads `cgroup_memory_limit_known=false` and the budget is 1,889,129,472
   bytes (`derived-available`), which is 103,164,928 bytes below the cap.
   Started through `unshare -Urm --cgroup` it reads
   `cgroup_memory_limit_bytes=1992294400` and the budget is 1,186,988,032
   bytes (`derived-cgroup`).
2. **Ancestor limit, gate blind.** The unit and the slice above it both at
   `MemoryMax=1900M`, the slice also holding RustFS and a process that grows
   by 50 MB/s to 700 MB. `ravel_memory_gate_available_bytes` stayed between
   735 and 870 MB for the 13 s the slice took to fill, and the kernel's
   cgroup OOM killer took the server. Purges 0, gate refusals 0. With
   `ravel-cli load` as the co-tenant under 80 connections the server was
   killed in 3 of 3 runs. With the gate pointed by hand at the slice's
   files it survived both.
3. **The loader.** Under the same cap without a namespace `ravel-cli load`
   derived its budget from the host's 4,078,759,936 bytes.

### Who is exposed

- systemd deployments with `MemoryMax=` on the unit or on a slice. That is
  the usual way to cap a bare-metal or VM install.
- Containers started without a private cgroup namespace
  (`docker run --cgroupns=host`, and cgroup v1 hosts where the runtime does
  not bind-mount the container's own cgroup).
- Any limit on a parent cgroup shared with other processes.

Not exposed: a host with no cgroup limit, and a container whose own cgroup
carries the binding limit inside a private namespace.

### What a process can see

Two kernel facts bound what any fix can do. Both are from
`cgroup_namespaces(7)` and `proc(5)`.

- `/proc/self/cgroup` gives the process's cgroup path relative to the root
  of its cgroup namespace. `/proc/self/mountinfo` gives, for each cgroup
  mount, the mount point and the mount's root within the hierarchy (field
  4), also relative to the namespace root. The process's cgroup directory
  is the mount point joined to the cgroup path with the mount's root
  stripped from its front. Joining the path to the mount point without
  stripping the root is wrong whenever the mount is not of the hierarchy
  root, which is what Docker does on cgroup v1.
- A process in a private cgroup namespace cannot name any cgroup above the
  namespace root through a cgroup mount made inside that namespace. A limit
  set there is invisible from inside. This covers a Kubernetes pod-level
  limit seen from a container, and evidence 2 as it was set up (the server's
  unit had its own namespace and the binding limit was on the slice above).

So a walk up the hierarchy fixes the no-namespace cases completely and
cannot fix a limit above a namespace root. Nothing a process reads can.

## Decision

The server, the loader and `ravel-cli maintain` resolve the process's own
cgroup, walk from it to the top of the hierarchy they can see, and use every
finite memory limit on that chain. The fixed paths remain as the fallback.

```mermaid
flowchart TD
    A["/proc/self/cgroup"] --> R["resolve the chain<br/>(ravel-maintain, one resolver)"]
    B["/proc/self/mountinfo"] --> R
    R -->|"cannot resolve"| F["fixed paths under /sys/fs/cgroup<br/>(today's behaviour)"]
    R --> C["chain: own cgroup, parent, ..., mount point"]
    F --> C
    C --> L["limit = smallest finite limit on the chain"]
    C --> H["headroom = smallest<br/>limit - usage + inactive file<br/>over the limited cgroups"]
    L --> S1["server: HostProfile, budget (derived-cgroup),<br/>gate floors"]
    L --> S2["ravel-cli load and maintain:<br/>detect_host_memory_total_bytes"]
    H --> G["memory gate sampler:<br/>min(MemAvailable, headroom)"]
```

### 1. One resolver, in `ravel-maintain`

A new module in `ravel-maintain` owns the resolution. `ravel-server` and
`ravel-cli` already depend on that crate for
`detect_host_memory_total_bytes`, so no dependency is added. The resolver
reads through an injected filesystem root, so every case below is a fixture
directory in a test and none needs a real cgroup.

The server's startup detection, the gate sampler and
`detect_host_memory_total_bytes` all call it. The duplicate of the limit
read in `services/ravel-server/src/config.rs` and the path table in
`memory_gate.rs` are removed. One resolver is a correctness requirement, not
tidiness: the sampler warns when the terms it reads differ from the source
resolved at startup, and two resolvers that disagree on one host would fire
that warning on a healthy server.

### 2. Finding the chain

1. Read `/proc/self/cgroup`. If a line names the `memory` controller (v1,
   `<id>:<controllers>:<path>` with `memory` in the comma-separated list),
   the hierarchy is v1 and that line's path is used. Otherwise the `0::`
   line is used and the hierarchy is v2. A hybrid host, where the unified
   hierarchy is mounted and memory is still a v1 controller, takes the v1
   branch by this rule.
2. Find the matching mount in `/proc/self/mountinfo`: filesystem type
   `cgroup2` for v2, or type `cgroup` with `memory` among its super options
   for v1. Take its mount point and root. When several mounts match, the
   first one in the file whose root is a whole-component prefix of the
   cgroup path is used (changed: see the as-built amendment below).
3. Strip the mount's root from the front of the cgroup path. The leaf
   directory is the mount point joined to what remains.
4. The chain is the leaf and each parent directory up to and including the
   mount point.

The resolver falls back to the fixed paths, as a chain of one directory
(`/sys/fs/cgroup` for v2, then `/sys/fs/cgroup/memory` for v1, in today's
order), when any of these holds: either proc file cannot be read or parsed,
no matching mount exists, the cgroup path does not start with the mount's
root (which includes a path containing `..`, as a process outside its
namespace root reports), or the leaf directory does not exist. The fallback
keeps every deployment that works today working the same way.

### 3. The limit

The limit is the smallest finite value of the limit file over the chain:
`memory.max` on v2, `memory.limit_in_bytes` on v1. `max`, the v1 no-limit
sentinel and a missing file are not finite and are skipped. A missing file
is normal on v2: the root has none, and neither does a cgroup whose parent
has not enabled the memory controller for its children.

This limit replaces the fixed-path read in both
`HostProfile::cgroup_memory_limit_bytes` and
`detect_host_memory_total_bytes`. `mem_total_bytes` stays `MemTotal`
capped by the limit, and the gate's floors and the loader's and
`maintain`'s budgets derive from it as before. Those can only shrink: the
figure they start from was the host's `MemTotal` and is now at most that.

The server's budget needs one more rule, because its `derived-cgroup`
branch takes the limit minus the reserve and does not consult
`MemAvailable`. ADR-1170 justifies that by the limit being this process's
own share. That holds for a limit on the process's own cgroup. It does not
hold for a limit on an ancestor, which other processes may share: a 60 GiB
limit on a slice whose co-tenant leaves 22 GiB available would give a
58 GiB budget where today's `derived-available` gives about 20 GiB.

So the budget branch depends on where the limits are. `limit` is the
smallest finite limit on the chain. The top of the chain is the mount point
directory, the last one in it.

| Finite limits on the chain | Budget | Logged source |
|---|---|---|
| Only on the leaf, or one on the top of the chain (whatever else is limited) | `limit - RESERVE(limit)`, today's branch | `derived-cgroup` |
| On a directory that is not the leaf, and none on the top of the chain | `min(limit - RESERVE(limit), U)`, with `U` defined below | `derived-cgroup-shared` |

A finite limit on the top of the chain means the visible hierarchy is not
the real one: the real root carries no finite limit on either version. The
process is then inside a private namespace or a bind-mounted cgroup, the
top's limit is the container's own, and ADR-1170's rule against reading
the host's `MemAvailable` inside a container applies. That is also exactly
the set of deployments that read a finite limit through the fixed path
today, so none of them changes branch. Their `limit` can only fall, to a
smaller limit on a cgroup below the top (a server in `/init` inside a
container that limits `/init` below its own limit).

`U` is what the host derives today with no limit known, with one term
changed. (`limit` in the table is capped by `MemTotal`: see the as-built amendment
below.) `RESERVE(x)` is the overhead reserve computed on basis `x`
(ADR-1170, small-host reserve amendment: it scales with the basis below
8 GiB), and `FLOOR` is the available-memory amendment's floor:

- `MemAvailable` readable:
  `U = min(MemTotal - RESERVE(MemTotal), max(FLOOR, available + own RSS - RESERVE(MemTotal)))`,
  where `available` is the smaller of `MemAvailable` and the chain's
  headroom (decision 4) read at startup, or `MemAvailable` alone when the
  headroom cannot be read.
- `MemAvailable` unreadable, `MemTotal` readable: the same expression with
  `available` the headroom alone, or `U = MemTotal - RESERVE(MemTotal)`
  when the headroom cannot be read either.
- `MemTotal` unreadable: `U` is absent and the budget is
  `limit - RESERVE(limit)` under `derived-cgroup`.

The reserve in `U` is on the `MemTotal` basis on purpose. With the smaller
limit-based reserve in the available term, an 8 GiB host with a 4 GiB slice
limit would subtract 1 GiB where it subtracts 2 GiB today and its budget
would rise.

On the second row the budget is at most what the same host derives today.
Today such a host reads no limit through the fixed path, because the top
of its chain has none, and derives `U` with `available = MemAvailable`
(or `MemTotal - RESERVE(MemTotal)` without `MemAvailable`). The second row
takes the minimum of that expression, with a smaller or equal `available`,
and one more term. This holds where the cgroup mount is at the fixed path;
a host that mounts it elsewhere reads no limit today on either row.

On the first row a no-namespace host that reads no limit today (a systemd
unit with its own `MemoryMax=`) moves from today's `U` to
`limit - RESERVE(limit)`. That is smaller when the host has more free
memory than the limit, as in evidence 1, and larger when
`MemAvailable + own RSS - RESERVE(MemTotal)` is below it. The second case
is ADR-1170's existing position for a container with its own limit, now
applied to a unit with its own limit.

The `host profile detected` line gains `cgroup_memory_limit_path`, the
directory the limit came from, or empty when no limit is known. An operator
who sets a limit and sees `cgroup_memory_limit_known=false` can then tell
which cgroup was read.

`memory.high` and the swap limits are not read. `memory.high` throttles and
reclaims; it does not kill, and the budget is about the kill.

### 4. The gate's headroom

On each sample the cgroup term is the smallest
`limit - usage + inactive file`, saturating at zero, over the cgroups on the
chain that carry a finite limit on that sample. Usage and the inactive file
count are read from the same directory as the limit they are subtracted
from (v2 `memory.current` and `memory.stat`'s `inactive_file`; v1
`memory.usage_in_bytes` and `total_inactive_file`). A cgroup's usage
includes its descendants, so an ancestor's term counts every process that
shares its limit, which is what evidence 2 was missing.

A limited cgroup whose usage or stat file does not parse on a sample is
left out of that sample's minimum. If no limited cgroup yields a term, the
cgroup term is absent and `MemAvailable` stands alone, as today. The final
reading is still the smaller of `MemAvailable` and the cgroup term, and
`available_source` keeps its three values.

The sampler re-reads `/proc/self/cgroup` on every sample and resolves the
chain again only when the path differs from the last one. A process moved
to another cgroup is then followed on the next sample for the cost of one
small file read. The limit files are read on every sample, as today, so a
limit that changes is seen.

Cost per sample: one read of `/proc/self/cgroup`, one limit file per
directory on the chain, and a usage and a stat file per limited cgroup. A
systemd service is three to five directories deep with one or two limits.
The sampler's interval is unchanged.

### 5. What is not fixed, and what the docs say

A limit above the root of a private cgroup namespace stays invisible (see
"What a process can see"). The operations guide states the rule for that
case: give the server's own cgroup a memory limit, sized at or below any
limit above it, and keep other processes out of that cgroup. On Kubernetes
that is a memory limit on the server's container. The same section keeps
`--memory-budget-bytes` and `--load-memory-bytes` as the explicit override.

### 6. Tests

- Fixture trees for: v2 in a private namespace (`0::/`), v2 under systemd
  with no namespace (`0::/system.slice/ravel.service`, limit on the unit),
  the same with the only limit on the slice, limits on both with the
  ancestor smaller, v1 with the container's cgroup bind-mounted (mount root
  equals the cgroup path), v1 with no bind mount, hybrid, the root cgroup
  with no `memory.max`, a `..` path, a missing leaf directory, and
  unreadable proc files. Each asserts the exact chain and the exact limit.
- Budget: a loose ancestor limit with a busy co-tenant (60 GiB on the
  slice, 22 GiB available) resolves `derived-cgroup-shared` at the exact
  figure the formula gives, not the limit minus the reserve; an 8 GiB host
  with a 4 GiB slice limit resolves exactly the figure the same host
  derives with no limit, which pins the reserve's basis; a limit on the
  leaf alone resolves `derived-cgroup`; limits on the leaf and on a middle
  directory resolve the shared row; a process in `/init` with the only
  limit on the mount point, and one with limits on both, resolve
  `derived-cgroup` at the smallest limit.
- Gate fixtures: a co-tenant under a shared parent drives the parent's
  headroom below the close floor while the leaf's own headroom is above it,
  and the gate closes. This is evidence 2 with the namespace removed. The
  test is shown failing against the leaf-only read.
- Reachability: the server's startup path and the sampler are driven
  through the same entry points `main` uses, over a fixture root, so the
  resolver is proven wired and not only unit-tested. A Linux-only test
  resolves the real `/proc/self/cgroup` of the test process and asserts the
  leaf directory exists, which CI runners (no private namespace) exercise.
- Property test for the two proc parsers: arbitrary input gives a typed
  miss, never a panic.

### Acceptance on a real host

Evidence 1 is re-run with the no-namespace arm, with the cap on the
server's unit and no finite limit on the slice or anything above it, so
the budget is on the `derived-cgroup` row. Expected, each present exactly
once in the startup log:

| Figure | Expected |
|---|---|
| `cgroup_memory_limit_known` | `true` |
| `cgroup_memory_limit_bytes` | 1,992,294,400 |
| `memory_budget_bytes` | 1,186,988,032, `source="derived-cgroup"` |
| `host_memory_bytes` (gate) | 1,992,294,400 |
| `available_source` | `meminfo+cgroup` |

Evidence 2 is re-run without the server's private namespace: the gate's
available reading falls with the slice's headroom and the server is not
OOM-killed. Evidence 3 is re-run: `ravel-cli load` reports a host total of
1,992,294,400 bytes. The figures are posted to #4714 before the runs.

## Rejected alternatives

- **Resolve the process's own cgroup and read only that one.** Fixes
  evidence 1 and 3 and leaves evidence 2. The comment on #4714 offers this
  with a documentation note for the shared-parent case. It lost because the
  walk costs one more loop over directories the resolver already has, and
  the shared slice is not exotic: `ravel-cli load` beside the server under
  one slice killed the server 3 times in 3.
- **Documentation only.** Tell operators to pass `--memory-budget-bytes`
  and run in a namespace. Leaves a systemd `MemoryMax=` install sizing
  itself 103 MB below its cap with no warning, which is the first thing a
  bare-metal operator does.
- **Join the cgroup path to the mount point without the mount root**, as
  the issue sketches. Wrong under Docker on cgroup v1, where the mount's
  root is the container's own cgroup and the join would name a directory
  that does not exist.
- **Parse `/proc/self/cgroup` only and assume `/sys/fs/cgroup` as the mount
  point.** Breaks on v1 controller mounts and on any host that mounts
  cgroup2 elsewhere; mountinfo is one more file.
- **A `--cgroup-path` flag.** Moves the kernel's bookkeeping to the
  operator and is wrong after the first unit rename. The explicit budget
  flags already exist for the operator who wants to override.
- **Use PSI or `memory.events` instead of headroom.** A different signal
  with different floors; it would replace ADR-2633's gate, not fix what it
  reads.
- **Resolve the chain once at startup.** A process moved between cgroups
  (systemd does this for a unit that changes slices, and some supervisors
  start a child before placing it) would be sampled against a stale chain
  for its whole life.

## Consequences

- A server under systemd `MemoryMax=` on its own unit, with no namespace,
  now derives its budget from the limit. On upgrade the source changes
  from `derived-available` to `derived-cgroup` and `memory_budget_bytes`
  becomes the limit minus the reserve (in evidence 1 it drops from
  1,889,129,472 to 1,186,988,032). On a host short of free memory at
  startup the budget rises instead (decision 3, last paragraph). The
  CHANGELOG entry says both. An explicit `--memory-budget-bytes` is
  unaffected.
- A finite limit on a visible ancestor now caps the budget and feeds the
  gate, including one the operator did not think of as the server's. The
  budget is then logged as `derived-cgroup-shared`, a new value of the
  budget's source, and is at most what the same host derives today where
  the cgroup mount is at the fixed path (decision 3). A container whose
  server runs in a child cgroup below a smaller limit keeps
  `derived-cgroup` and sizes from that smaller limit. The new `cgroup_memory_limit_path` field names the cgroup.
- Between the two code tasks landing, a server under a no-namespace limit
  has its `mem_total_bytes` and gate floors from the resolved limit while
  its own limit field and the gate's cgroup term still use the fixed
  paths. No release is cut between them.
- On cgroup v1 an ancestor's limit is treated as binding. That holds under
  hierarchical accounting, which systemd and the container runtimes use and
  which current kernels no longer let a cgroup turn off. On an old kernel
  with `memory.use_hierarchy=0` the result is a budget smaller than needed,
  never larger.
- The gate reads more files per sample (decision 4). No new metric, flag or
  label.
- A limit above a private namespace root is still not seen. The operations
  guide states the deployment rule instead (decision 5).
- `ravel-bench`'s two callers of `detect_host_memory_total_bytes` pick up
  the same resolution with no change of their own.

## Other ADRs this changes

Both amendments are written in the commit that changes the server, not in
this one, so each ADR keeps describing the code as it stands.

- **ADR-1170, available-memory amendment.** "A cgroup memory limit is
  present" becomes the smallest finite limit on the resolved chain, and the
  budget table gains the `derived-cgroup-shared` row of decision 3.
- **ADR-2633, host available memory amendment.** Decision 1's cgroup term
  becomes the smallest headroom over the limited cgroups on the chain, and
  decision 6's `available_source` rule reads the resolved limit.

## Task decomposition

Two waves, because the server task builds on the resolver's API and both
tasks would otherwise meet in `ravel-maintain`.

| Task | Crates | Delivers |
|---|---|---|
| T1 | ravel-maintain | The resolver module, its fixtures and property test; `detect_host_memory_total_bytes` on the resolved limit, which also moves the server's `mem_total_bytes`; loader and maintain docs; its own changelog entry |
| T2 | ravel-server | `HostProfile` and the gate sampler on the resolver; the `derived-cgroup-shared` budget row; `cgroup_memory_limit_path`; the gate and reachability tests; configuration, flags, observability and troubleshooting docs; the ADR-1170 and ADR-2633 amendments; CHANGELOG |
| T3 | none (measurement) | The real-host acceptance runs above, pre-registered on #4714 |

## Amendment (2026-12-28, #5625): the as-built amendment

<!-- amendment-applies: sections="2. Finding the chain|3. The limit" pointer="as-built amendment" -->

Four things differ from the text above in the code that landed.

1. **Mount choice (decision 2, step 2).** Among the matching mounts whose
   root is a whole-component prefix of the cgroup path and under which the
   leaf directory exists, the one with the shortest root is used, the first
   in the file on a tie. Taking the first match let a bind mount of the
   process's own cgroup, listed before the full mount, hide the limits on
   its ancestors. Matching mounts with no existing leaf fall back with the
   leaf-missing reason.
2. **`limit` in the budget table (decision 3).** It is the smallest finite
   limit on the chain capped by `MemTotal` when that is readable, which is
   what the existing `derived-cgroup` arm already used. A 100 GiB limit on
   a 64 GiB host sizes from 64 GiB.
3. **A container that also mounts the whole hierarchy.** Decision 3 says no
   deployment that reads a limit through the fixed path changes branch.
   That holds with one cgroup mount. A container that also has the host's
   whole hierarchy mounted now resolves its chain through that mount, and
   a limit on an intermediate cgroup with none on that mount's top gives
   `derived-cgroup-shared` where the fixed path gave `derived-cgroup`.
4. **A fallback chain picks its version once.** When the chain cannot be
   resolved, the fixed v2 directory is used if it holds a finite limit at
   that moment and the v1 directory otherwise, until `/proc/self/cgroup`
   changes. A limit set on the fixed v2 path after startup is then not
   seen by the gate, where the old sampler tried both paths on every
   sample. Resolved chains read every limit file on every sample.

The reserve-basis test of decision 6 uses `--mode query`, an 8 GiB host, a
4 GiB limit on a middle cgroup, `MemAvailable` plus own RSS of 3.5 GiB and
headroom at or above `MemAvailable`: the budget is 1,610,612,736 bytes, and
2,684,354,560 with the reserve on the limit's basis.

The reachability tests drive `HostProfile::detect_at` and `read_available`
over a fixture root. No test starts the sampler thread or calls `detect()`
at `/`; the real-host acceptance (#5626) covers those two call sites.

## Amendment (2026-12-28, #5626): the real-host acceptance outcome

<!-- amendment-applies: none reason="records the outcome of the acceptance run the Decision asks for and one case the shared budget row was not registered for; the Decision's rows and the expected figures of 'Acceptance on a real host' stand as written" -->

The acceptance ran on 2026-12-28 on one host with 33,084,784,640 bytes of
`MemTotal`, cgroup v2, systemd as PID 1, with binaries built at `a0123666d`
and no private cgroup namespace. The figures, raw log lines and the sample
table are in the results comment on #5626, measured 2026-12-28.

- Evidence 1 (limit on the server's own cgroup): every figure of the table
  in "Acceptance on a real host" was present exactly once, with
  `cgroup_memory_limit_path` naming the server's own cgroup.
- Evidence 2 (limit on the parent, a co-tenant in a sibling cgroup): in
  all 34 samples of a 30 s hold the gate's available reading was below its
  close floor and within 4,096 bytes of the parent's headroom read in the
  same second, it was back above the floor on the first sample after the
  co-tenant exited, and the parent's `oom_kill` count stayed 0. The closed
  state is inferred, not observed: across the hold
  `ravel_memory_gate_samples_below_floor_total` rose by as much as
  `ravel_memory_gate_samples_total` between every pair of scrapes, an
  unbroken run far past the 3 samples that close the gate. No refused
  request was observed.
- Evidence 3: `ravel-cli load` reported a host total of 1,992,294,400
  bytes.
- The binary built at `f4e2aceda`, before the change, reported
  `cgroup_memory_limit_known=false` and a `derived-available` budget in
  the layout of evidence 1.

One registered figure missed, and the registration was wrong, not the
binary. Evidence 2 was registered with a budget of 1,186,988,032 bytes.
That is the own-limit row's figure from evidence 1, applied by mistake to
the shared row. The budget was 1,073,741,824 bytes with source
`derived-cgroup-shared`. Decision 3's second term takes its reserve on
`MemTotal`, 2 GiB on this host. Under a shared limit of 1,992,294,400
bytes the headroom less that reserve is below zero, so the term is the
1 GiB floor and the `min` picks it. The 4 GiB host of the original report
would give the same budget by the same arithmetic (predicted, not
measured): its reserve is a quarter of `MemTotal`, about 1,020,000,000
bytes, and a headroom of at most 1,992,294,400 less that is under the
floor. A second run with a 4 GiB shared limit, registered before it ran,
gave 2,158,419,968 bytes: the headroom plus the server's resident set
less 2 GiB, below the own-limit term of 3,221,225,472.

So a shared limit in a band holds the budget at the 1 GiB floor with no
co-tenant running. For `--mode all` at the defaults on a host of 8 GiB or
more the band is from about 1.75 GiB to about 3 GiB: above it the second
term clears the floor, and below it the limit less its own 768 MiB
reserve is under the floor and is the budget. The startup warning for the
floor names a co-resident process as the likely cause. Issue #5642 tracks
the warning's wording and whether the floor is the right budget there.
