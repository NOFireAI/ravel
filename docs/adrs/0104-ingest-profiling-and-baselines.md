# ADR-0104: per-stage ingest profiling and regression baselines

Status: Accepted

Amends: none

## Context

Nothing in this workspace can attribute ingest time to a stage. Every claim
about where ingest CPU goes is an argument from code shape rather than a
measurement — and this week produced two independent demonstrations that
such arguments are unreliable at exactly the moment they matter. A peer
epic's real-S3 measurement found that scan concurrency dominates the final
merge, redirecting effort away from an optimization that reasoning had
ranked first. Another found a memory-pool charge reporting roughly a quarter
of its real footprint, under tests that had passed review.

Issue #365 catalogued six gaps. Research against the tree before writing
this ADR found **two of its premises no longer hold**, and one of its
suggested mechanisms is unsound. Recording that here because the epic's
shape follows from it:

**Gap 1 (no profiler lane) is already closed.** A pprof CPU-flamegraph lane
exists — the `profiling` feature in `crates/ravel-bench/Cargo.toml`, with
`ProfileSession` in `crates/ravel-bench/src/profiling.rs` gating on
`RAVEL_BENCH_PROFILE_SVG`, off by default so the plain gates never link
pprof or inferno. It landed citing #365 itself. Nothing to do.

**Gap 5 (the weekly report path) is not a bug.** #365 states that
`.github/workflows/bench-s3.yml` writes to a `bench/reports/` directory
that does not exist. It does not exist *in the tree*, correctly — it is an
output path. `crates/ravel-bench/src/bin/bench_report.rs:123-126` calls
`create_dir_all(parent)` before writing, so the weekly job creates it at
runtime. The premise was that the job silently writes nowhere; it does not.
This item closes with evidence rather than a change.

**Gap 3 (allocation coverage) has moved.** `stats_alloc` now also covers
OTLP normalize (`crates/ravel-otlp/benches/normalize_alloc.rs`, landed
within the last two days), alongside the pre-existing OTAP decode and
`SegmentWriter::write` coverage. The end-to-end ingest path and the query
path remain uncovered, which is the part still worth doing.

So the live gaps are per-stage ingest timing, end-to-end allocation
coverage, decode throughput measured in the wrong unit, and a duplicated
object-store counting shim.

### The constraint that shapes this ADR, and why the obvious answer is wrong

`crates/ravel-ingest/src/clock.rs` is explicit: actor logic must never read
`SystemTime` or `Instant::now()` directly; every clock read goes through the
injected `Clock` so tests can pin, replay, and advance time across retries
and hour boundaries. Flush identity (ADR-0010 §1) depends on it.

#365 suggests stage timing therefore "must go through the injected `Clock`
or live outside the actor". The first option is unsound and the ADR has to
say so plainly, because it is the natural reading:

- `Clock::now_ns()` returns **wall-clock** unix nanoseconds, not a monotonic
  reading. Durations derived from it are subject to clock steps, and this is
  a measurement path where a negative or jumped interval is not a
  theoretical concern.
- More decisively, a deterministic test clock returns **pinned** values.
  Every stage duration measured through the injected clock is therefore
  *zero* under exactly the tests that would otherwise verify the
  instrumentation works. The measurement would be structurally untestable by
  the mechanism the repo uses for everything else.

Using the injected `Clock` for durations conflates two different jobs it was
never meant to serve at once: deciding *which* hour bucket a flush belongs
to, and measuring *how long* a stage took.

## Decision

### 1. Stage timing uses a separate, feature-gated monotonic seam

Not the injected `Clock`. A `stage-timing` cargo feature on
`crates/ravel-ingest`, off by default, compiles in an instrumentation seam
that reads `Instant::now()` at stage boundaries and accumulates per-stage
nanoseconds into a handle the bench harness owns. On the logs pipeline the
seam also reads the calling thread's CPU clock; see the thread-CPU stages
amendment below.

Three properties make this acceptable rather than a hole in the invariant:

- **Off by default**, so production and every existing gate compile the
  actor exactly as today. The `clock.rs` prohibition is about actor logic
  that ships; a measurement path compiled out of shipping builds does not
  weaken flush-identity determinism.
- **`Instant`, not `SystemTime`** — monotonic, so a duration cannot go
  backwards, and no relationship to the injected clock is implied.
- **Never feeds a decision.** The accumulated timings are read only by the
  bench reporter. No control flow, no flush trigger, no identity, reads a
  stage timing. This is the line that keeps it from becoming a second,
  competing notion of time inside the actor.

The `clock.rs` doc comment gains a sentence recording this exception and its
boundary, so a future reader does not have to reconstruct the reasoning from
a feature flag.

### 2. Both pipelines, logs first — and this is not what #365 implies

`ravel-ingest` has **two** pipelines, and the distinction decides whether
this epic measures the thing it exists to measure:

- **metrics** — `router.rs`, `shard.rs`, `SegmentWriter`. Every citation in
  #365 is metrics-side, and `crates/ravel-bench/src/ingest.rs:312` confirms
  `ingest_bench` constructs an `IngestRouter`.
- **logs** — `log_router.rs`, `log_shard.rs`, `RlogWriter`. This is the path
  `ravel-cli load --parquet` drives, so it is the path ClickBench **load
  time** goes through.

Instrumenting only what #365 cites would instrument the wrong half for the
question that motivated this epic. So: the seam covers both pipelines, with
**per-pipeline stage tables**, and **logs lands first**. The merge and encode
stages are genuinely different code (`SegmentWriter` versus `RlogWriter`),
not one parameterised path, so the stage names are verified against each
pipeline's own boundaries rather than transplanted by analogy from the other.

| Stage | Where | Measured by | Pipelines |
|---|---|---|---|
| decode | caller, before the router | harness, no seam | both |
| normalize | caller, before the router | harness, no seam | both |
| admit | router | seam | both, see caveat |
| route | router | seam | both |
| merge | shard actor | seam | both, different impls |
| encode | flush task | seam | both, different impls |
| bloom | flush task, nested inside `encode` | seam | logs only |
| PUT | flush task, object store | `InstrumentedStore` (decision 5) | both |

Decode and normalize need no seam: the bench drives them and can time them
directly. Five stages need instrumentation (six since the
declared-statistics fold amendment below): `admit`, `route`, `merge`,
`encode`, and, on the logs pipeline only, `bloom`. That keeps the seam's
surface small.

**These stages are not a partition, and summing them double-counts.** The
first four are measured over disjoint, consecutive code boundaries, so no
nanosecond is counted under two of `admit`, `route`, `merge`, and `encode`.
The declared-statistics fold amendment below adds `declared_stat_fold` to
that disjoint set, as a slice cut out of the `encode` window.
That does not make their sum wall-clock time: `route` and `admit` are
recorded per `LogIngestRouter::write` call, of which many can be in flight
concurrently across shards, and `encode` is recorded inside a flush task
spawned off the shard actor (`log_shard.rs:1660`, `self.flushes.spawn(...)`)
rather than on the actor itself, with up to `max_inflight_flushes` such tasks
running at once per shard (`log_shard.rs:6-14`). The four figures are
per-stage busy time summed across overlapping tasks, not samples of a single
timeline, so their sum can already exceed wall time before `bloom` enters
the picture. `bloom` is not a fifth slice alongside them either: it is
measured *inside* `encode`, with the enclosing `encode` timer still running
(issue #1516). The `RlogWriter` block-write loop times each block's
`BloomBuilder` insert-plus-`finish` window and reports the per-object sum
and block count through `WriteStats::bloom_total_ns` and
`WriteStats::bloom_blocks`, which `log_shard` folds into the `bloom`
accumulator as one batch of `bloom_blocks` samples; every one of those
nanoseconds is also counted in `encode`. So
`bloom` adds double-counting on top of the four stages' own lack of a
wall-clock relationship. Read `bloom` as a breakdown of `encode`, never as a
term in a total, and do not read the four disjoint-boundary stages as
summing to wall time either. The table lists `bloom` after `encode` because
it is contained by it, not because it runs after it.

The nesting is deliberate rather than an artefact. A disjoint `bloom` slice
would make `encode` mean something different from what it meant before this
stage existed: readers who compare an `encode` figure across a build with
`bloom` split out and one without would be comparing "encode minus bloom" to
"encode including bloom" without any signal that the basis changed. Nesting
keeps `encode` reporting the same thing it always has, with `bloom` as a
breakdown of part of it.

**Caveat on `admit` — CORRECTED after T1 (#504) measured it.** The original
text here said the bulk-load path bypasses the per-tenant
`AdmissionController` (ADR-0089, `ADMISSION_BYPASS_WARNING`), and therefore
that an `admit` figure describes OTLP ingest but not `load --parquet`. That
was wrong, and the error was in the premise rather than the conclusion.

`AdmissionController` is never invoked inside `LogIngestRouter::write` at
all. It is constructed and applied in the server, upstream of
`crates/ravel-ingest` — `services/ravel-server/src/otap_grpc.rs:467` and
`services/ravel-server/src/exemplars.rs:2035`. `log_router.rs` references it
only in a test comment.

So the `admit` stage measures the router's own ADR-0069 byte-budget
admission (`est_record_bytes` folded, then `IngestByteBudget::try_charge`),
which runs for **both** OTLP and `load --parquet`. The figure is comparable
across both paths, which is more useful than the ADR originally claimed, and
no `AdmissionController` cost is folded into it on either path.

One real property of the boundary, worth stating because it shapes how the
number reads: on a budget shed the `?` returns before the `record` call, so a
shed request contributes **no** admit sample. The stage therefore measures
the cost of admissions that succeeded, not the cost of deciding.

`encode` deserves its own number rather than being folded into the flush,
because #368 hypothesises that segment encoding on the tokio worker pool is
a throughput ceiling and there is currently no measurement to judge that
against. This epic owes #368 that number, not a fix.

### 2b. `ingest_bench` stays default-built; the breakdown field is optional

`ingest_bench` is a default-built `[[bin]]`. If its stage breakdown required
`ravel-ingest/stage-timing`, one of two things breaks: the bin moves behind a
feature and every existing default gate stops covering it, or the default
build fails on cfg-gated constructor parameters. Neither is acceptable for a
bin the plain gates build today.

So: `crates/ravel-bench` gains its own `stage-timing` feature that forwards
to `ravel-ingest/stage-timing`; `ingest_bench` compiles in **both** modes and
emits the stage-breakdown field only when built with the feature on. Every
consumer, including #51's `bench_compare`, must tolerate the field's absence
rather than requiring it.

The CI lane for that feature must **run** its smoke test, not merely compile
it — and it must compile the *consumers*, not only `ravel-ingest`, because
cfg-gated constructor parameters break at the call site. The `features` job
already exists for exactly this class and its own history is the argument.

### 3. Allocation coverage reaches the end-to-end paths

`stats_alloc` extends to the end-to-end ingest path and the query path,
reported alongside the stage timings. Per-datapoint and per-batch figures,
pinned to exact counts or bounded proportionally to input size — never
asserted merely non-zero, which holds just as well when a figure is a
fraction of the truth.

### 4. Decode throughput is measured in bytes and normalized per core

`codec_bakeoff` reports median values per second, single-threaded, with no
bytes figure and no core normalization. It gains `Throughput::Bytes` and
scales by `available_parallelism()`, which `bench_env.rs` already reads for
the provenance header. Values-per-second stays alongside it: the two answer
different questions and dropping either would lose information.

### 5. One object-store counting implementation

`InstrumentedStore` (`crates/ravel-object-store/src/instrument.rs`) already
has per-operation latency histograms and per-error-class counters, and is
wired only into the server. `crates/ravel-bench/src/report.rs` carries its
own `CountingStore`, and `e2e` carries a second one. The bench reporter
moves to `InstrumentedStore` and the duplicated shims are deleted.

This is the same class of fix as sharing one OTel unit-mapping table
(landed this week as #259): two implementations of one thing agree until the
day they do not, and the parity is asserted nowhere.

Two things this decision must not lose:

**It widens the epic to a third crate.** `InstrumentedStore` lives in
`crates/ravel-object-store`. `OpMetricsSnapshot` exists, so read-back is
programmatic rather than `/metrics`-only, but whatever accessors the reporter
needs land in that crate. The epic's scope is therefore ravel-bench,
ravel-ingest **and** ravel-object-store, and the wave plan treats
ravel-object-store as its own crate lane.

**`backend_bills_requests` survives the deletion.** `CountingStore` carries
it deliberately: it distinguishes a real backend from an in-memory one rather
than emitting a misleading zero, so a `MemoryStore` run is a valid
correctness substrate while only an S3 run yields a publishable request
count. That property is the difference between an honest number and a
flattering one, and it must be carried onto the `InstrumentedStore` path
rather than dropped with the shim.

### 5b. What "a shape `bench_compare` can consume" means

Concretely: the existing `crates/ravel-bench/src/report.rs` JSON schema,
extended with named per-stage fields — not a new file, not a new format, and
not a parallel emitter. Naming it here because a vague interface promise to
another epic is how two implementations of one contract come about.

### 6. This epic emits inputs; it does not build a comparator

Epic #51 owns baseline comparison and CI gating (#100 the comparator and
Tier A gates, #105 the advisory-to-enforcing decision). What this epic owes
#51 is stage timings and allocation counts **in a shape `bench_compare` can
consume** — not a second comparator, and not a threshold assertion. Scope
discipline here is deliberate: a measurement epic that grows its own gate
becomes two epics that both own regression policy.

## Diagram

```mermaid
flowchart LR
    subgraph harness["ravel-bench (times these directly)"]
        DEC[decode] --> NORM[normalize]
    end
    NORM --> ADM
    subgraph router["router (stage-timing seam)"]
        ADM[admit] --> RTE[route]
    end
    RTE --> MRG
    subgraph actor["shard actor (stage-timing seam)"]
        MRG[merge] --> ENCBOX
        subgraph ENCBOX["encode (one timer spans this whole box)"]
            BLM["bloom (logs only)<br/>inner timer, not a slice of encode"]
        end
    end
    ENCBOX --> PUT[PUT]
    PUT --> STORE[(object store)]
    PUT -.->|"latency, counts, bytes"| INST[InstrumentedStore]
    ADM -.-> ACC["per-stage ns accumulator<br/>(read only by the reporter)"]
    RTE -.-> ACC
    MRG -.-> ACC
    ENCBOX -.-> ACC
    BLM -.->|"also counted in encode"| ACC
    ACC --> REP[bench report JSON]
    INST --> REP
    ALLOC["stats_alloc: e2e ingest + query"] --> REP
    REP -->|"consumed by, not built here"| CMP["epic #51 bench_compare"]
```

The left-to-right arrows are pipeline order and the boxes they connect are
disjoint code boundaries, so no nanosecond is counted under two of them; that
is not the same as summing to wall time under concurrency (see decision 2).
`bloom` is drawn inside the `encode` box rather than on the chain because it
is contained by `encode`, not sequenced with it; see decision 2 on why
summing all five double-counts. The declared-statistics fold amendment
below redraws this diagram with the `declared_stat_fold` stage.

## Rejected alternatives

- **Stage timing through the injected `Clock`.** #365's own suggestion, and
  the reason this ADR exists in its current shape. `now_ns()` is wall-clock,
  so durations are exposed to clock steps; and a pinned test clock makes
  every measured stage zero, so the instrumentation could not be verified by
  the repo's own determinism mechanism. It also overloads a trait whose
  purpose is flush-identity determinism with a second, unrelated job.
- **Always-on stage timing.** Two `Instant::now()` reads per stage per batch
  is small but not free, and it puts a measurement concern permanently
  inside the actor's hot path where the `clock.rs` prohibition exists
  precisely to keep such things out. Feature-gating costs a CI lane and
  keeps the shipping path identical to today.
- **Deriving stage timings from the existing flamegraph.** The pprof lane
  already exists and is genuinely useful, but a sampled profile attributes
  CPU to symbols, not batches to pipeline stages, and it cannot report a
  per-run number that `bench_compare` can trend. The two are complements:
  the flamegraph says which function, the stage breakdown says which phase.
- **Fixing gap 5 (`bench/reports/`).** Nothing to fix; `bench_report`
  already creates the directory. Closed with evidence rather than a change,
  and recorded so the next reader does not re-derive it.
- **Building the baseline comparator here.** Epic #51 owns it. Two epics
  owning regression policy is worse than one epic waiting for inputs.

## Consequences

- A new off-by-default feature on `crates/ravel-ingest`, and a CI lane that
  compiles and runs it. An off-by-default feature no job builds is the
  failure mode this repo has already hit; the lane is not optional.
- The `clock.rs` invariant gains a documented, bounded exception. Anyone
  extending stage timing must keep the property that no decision reads a
  stage timing, or the exception stops being sound.
- `#368`'s three hypotheses (shard-count default, flush depth, encode
  placement) become measurable. This epic does not act on them, and its
  `encode` stage number is the input its third item needs.
- Deleting the duplicated counting shims changes what existing bench
  binaries report if `InstrumentedStore` counts differently from
  `CountingStore`. Any difference is a finding to report, not a number to
  quietly adopt.
- **The stage breakdown does not cover the loader's Parquet decode.** The
  bench times its own *synthetic* decode and normalize, so
  `load --parquet`'s Parquet-reading half stays aggregate-timed inside the
  loader. Stated because the breakdown will be read as a load-time
  attribution and it is not one for that stage: a real bulk load spends time
  in `parquet`/`arrow` that no figure here accounts for.
- **`crates/ravel-bench` is a collision horizon with epic #64.** That epic's
  T5 (differential test plus benchmark) lands in ravel-bench, and this epic
  runs several ravel-bench waves. #64 is at wave 1 of 5, so it is not
  imminent, but the same-crate rule applies: ping that epic's owner before
  this epic's first ravel-bench dispatch rather than after.
- No persistent format changes, no proto changes, no changes to any shipping
  code path with the feature off.

## Amendment (2026-12-07, issue #4957): the declared-statistics fold stage

<!-- amendment-applies: sections="2. Both pipelines, logs first — and this is not what #365 implies|Diagram" pointer="declared-statistics fold amendment" -->
<!-- amendment-supersedes: phrase="Five stages need instrumentation" pointer="declared-statistics fold amendment" -->
<!-- amendment-supersedes: phrase="summing all five double-counts" pointer="declared-statistics fold amendment" -->

Issue #4957 moved the logs flush's declared-statistics fold (ADR-0873 wave
5a) out of the shard actor's buffer append and into the flush's encode job,
and gave it a stage of its own. This amendment adds that stage to decision
2's stage table, to its count of instrumented stages and to its
disjointness invariant, and redraws the diagram. Decision 2 and the diagram
otherwise stand as written.

**The stage.** `declared_stat_fold` (`LogStage::DeclaredStatFold`), on the
logs pipeline only: `DeclaredStatAccum::observe_batch` over each columnar
batch the flush pushes into its `RlogWriter`, one sample per batch folded.
It records only for a flush whose tenant declares an `I64` or `BOOL` typed
attribute column, and, like `encode`, only for a flush whose encode
completed. Decision 2's stage table becomes:

| Stage | Where | Measured by | Pipelines |
|---|---|---|---|
| decode | caller, before the router | harness, no seam | both |
| normalize | caller, before the router | harness, no seam | both |
| admit | router | seam | both, see caveat |
| route | router | seam | both |
| merge | shard actor | seam | both, different impls |
| declared_stat_fold | flush task, a slice cut out of the `encode` window | seam | logs only |
| encode | flush task | seam | both, different impls |
| bloom | flush task, nested inside `encode` | seam | logs only |
| PUT | flush task, object store | `InstrumentedStore` (decision 5) | both |

Six stages need instrumentation: `admit`, `route`, `merge`, `encode`, and,
on the logs pipeline only, `bloom` and `declared_stat_fold`.

**How it relates to `encode`.** The fold runs inside the `encode` window,
on each batch just before its push, but it is a slice cut out of the
`encode` window, not nested in it like `bloom`. The `encode` figure is the
window minus every fold interval (`EncodeTimer::finish` in
`crates/ravel-ingest/src/stage_timing.rs`), so `encode` stays the RLOG
serialization figure whether or not the tenant declares such a column, and
`declared_stat_fold` and `encode` sum without double-counting. `bloom` is
unchanged: it is still nested inside `encode`, and every one of its
nanoseconds is still counted in `encode`.

**The disjointness invariant.** No nanosecond is counted under two of
`admit`, `route`, `merge`, `declared_stat_fold`, and `encode`. Decision 2's
other caveats hold unchanged: the figures are per-stage busy time summed
across overlapping tasks, not samples of one timeline, so their sum is not
wall time, and `bloom` still double-counts against `encode`.

**Comparing figures across builds.** Before issue #4957 the fold ran in the
shard actor's buffer append, over every attribute of every record a write
merged, for every tenant, so its time was counted in `merge` and not in
`encode`. Three comparisons follow:

- `encode` from this change excludes the fold, as it did before issue
  #4957, so the fold is not a difference between an `encode` figure from
  either side of the change.
- `merge` from this change excludes the fold. A `merge` figure from a build
  before issue #4957 is not comparable with one from this build, and adding
  `declared_stat_fold` back does not make it so: the earlier fold read every
  attribute of every merged record on each write, and this one reads only
  the `I64` and `BOOL` typed attribute columns' cells, once per flush.
- A build that timed the fold inside `encode` with no `declared_stat_fold`
  stage, as the first change under issue #4957 did before this stage was
  added, reports an `encode` figure for a tenant with an `I64` or `BOOL`
  typed attribute column that includes the fold. From this change that
  tenant's `encode` figure excludes the fold, so it is not comparable with
  such a build's unless `declared_stat_fold` is added back to it.

The redrawn diagram:

```mermaid
flowchart LR
    subgraph harness["ravel-bench (times these directly)"]
        DEC[decode] --> NORM[normalize]
    end
    NORM --> ADM
    subgraph router["router (stage-timing seam)"]
        ADM[admit] --> RTE[route]
    end
    RTE --> MRG
    subgraph actor["shard actor (stage-timing seam)"]
        MRG[merge] --> ENCBOX
        subgraph ENCBOX["encode (one window spans this whole box)"]
            FOLD["declared_stat_fold (logs only)<br/>a slice cut out of the encode window"]
            BLM["bloom (logs only)<br/>inner timer, not a slice of encode"]
        end
    end
    ENCBOX --> PUT[PUT]
    PUT --> STORE[(object store)]
    PUT -.->|"latency, counts, bytes"| INST[InstrumentedStore]
    ADM -.-> ACC["per-stage ns accumulator<br/>(read only by the reporter)"]
    RTE -.-> ACC
    MRG -.-> ACC
    ENCBOX -.->|"window minus declared_stat_fold"| ACC
    FOLD -.->|"not counted in encode"| ACC
    BLM -.->|"also counted in encode"| ACC
    ACC --> REP[bench report JSON]
    INST --> REP
    ALLOC["stats_alloc: e2e ingest + query"] --> REP
    REP -->|"consumed by, not built here"| CMP["epic #51 bench_compare"]
```

`declared_stat_fold` is drawn inside the `encode` box because it runs inside
the `encode` window, but the window's figure excludes it; `bloom` is drawn
there because the figure includes it. Summing all six stages double-counts
`bloom` and nothing else.

## Amendment (2026-12-15, issue #5195): thread-CPU stages on the logs pipeline

<!-- amendment-applies: sections="1. Stage timing uses a separate, feature-gated monotonic seam" pointer="thread-CPU stages amendment" -->

The `stage-timing` seam also reads the calling thread's CPU clock
(`ravel_logseg::stage_cpu::thread_cpu_ns`, `ClockId::ThreadCPUTime`) on the
logs pipeline, and accumulates the readings per `LogCpuStage` in the same
`LogStageTimings` handle. `LogStageTimings::cpu_snapshot` returns one entry
per CPU stage that recorded a sample. The wall-time `LogStage` table,
`snapshot`, and the definition of every figure decision 2 and the
declared-statistics fold amendment define are unchanged. Their values are
not: each CPU clock read is a system call on Linux, and some of them sit
inside existing wall-time windows. The read that opens each buffer merge's
CPU window is inside `merge`, both reads around each declared-statistics
fold are inside `declared_stat_fold`, and the reads around the row pivot
and the row sort are inside `encode`. A wall-time baseline taken with the
feature on includes those reads. Decision 1's `Instant` seam stands for the
wall-time stages; the CPU clock is a second reading beside it, behind the
same feature. The metrics pipeline (`shard.rs`,
`router.rs`) gets no CPU stage in this change.

**The task stages.** Four CPU stages divide the CPU the logs pipeline's
spawned work spends by task. No nanosecond is counted under two of them,
but they do not cover all of it (see "CPU in no stage" below):

| Stage | What it reads |
|---|---|
| `shard_actor` | every poll of the shard actor the router spawns, one sample per poll |
| `flush_task` | every poll of a spawned flush task, one sample per poll, minus the CPU of an encode job that ran inside that poll |
| `encode_job` | the flush's encode job from the top of its closure to after the content hash, on whichever thread ran it, one sample per flush whose encode completed |
| `page_tasks` | page encode jobs a gated flush handed to threads other than its encode job's (`EncodeStats::page_jobs_off_thread` and `page_jobs_off_thread_cpu_ns`), one sample per job |

A poll is timed by a wrapper (`PollCpu`) that reads the clock before and
after each poll of its future and records the difference, so a task that
never completes still reports. With no write gate, or below the gate's
inline floor, the encode job runs inside the flush task's poll; the job
then subtracts its own CPU from that poll through a thread-local counter
(`carve`), so it is counted under `encode_job` and not again under
`flush_task`. On the write gate the job runs on a blocking-pool thread,
whose CPU no flush-task poll reads.

**CPU in no stage.** The task stages leave out:

- A refused encode (a stream-id collision, a rejected batch). It records no
  `encode_job` sample, like `encode`, and with no gate its CPU is still
  carved out of the flush task's poll.
- A gated encode job whose result the flush task never records: one that is
  refused, one still running when the flush's deadline abandons it, or one
  whose gate call faults. Its CPU is on a blocking-pool thread that no
  poll reads.
- On the write gate, the blocking-pool thread's CPU outside the encode
  job's two clock reads: the gate's own code around the job.
- The page tasks' own code around each page job. `page_tasks` holds only
  the CPU each job measured inside its run (`PageEncodeJob::run`), not the
  task's permit wait, handoff or return.

**The nested stages.** Every other CPU stage is counted inside one task
stage as well, and is a breakdown of it, never a term in a sum with it:

| Stage | Nested in | What it reads |
|---|---|---|
| `buffer_merge` | `shard_actor` | `merge_rows` or `merge_columnar` in the actor's write handlers |
| `encode_row_sort` | `encode_job` | the writer-order sort of a row payload |
| `encode_pivot` | `encode_job` | a row payload's stream-attribute check, its conversion to one columnar batch and the drop of the records, excluding `encode_row_sort` |
| `declared_stats_fold` | `encode_job` | each declared-statistics fold, one sample per batch folded |
| `content_hash` | `encode_job` | the blake3 content hash |
| `enc_sort_group`, `enc_column_build`, `enc_page_encode`, `enc_group_layout`, `enc_section_zstd`, `enc_bloom`, `enc_postings`, `enc_skip_key_idx`, `enc_framing` | `encode_job` | the writer thread's CPU by section (`EncodeStats::sections_cpu`), one sample per flush each; a page job the encode job ran itself is inside `enc_page_encode` |
| `put` | `flush_task` | every poll of the data object PUT retry future |
| `commit_build` | `flush_task` | the commit record build |
| `commit_publish` | `flush_task` | every poll of the commit publish retry future |

Within `encode_job` the nested stages do not overlap one another; the
job's remainder (writer construction, the push of each batch) is in none
of them. Sample counts of the per-poll stages count polls, not flushes.

**No decision reads them.** Decision 1's boundary holds for the CPU
figures exactly as for the wall-time ones: no control flow, flush trigger,
flush identity or backpressure choice reads a CPU stage, and only the bench
reporter reads `cpu_snapshot`. Unit tests may replace the CPU clock
(`LogStageTimings::set_test_cpu_clock`) and install a hook called inside
the nested stage windows (`LogStageTimings::set_test_cpu_hook`), both
compiled only under `cfg(test)`.
