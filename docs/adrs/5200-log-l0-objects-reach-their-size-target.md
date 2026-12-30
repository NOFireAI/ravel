# ADR-5200: Log L0 objects reach their size target

Status: Accepted (2026-12-19); decision 1 shipped, decision 2 did not (client
sweep amendment, 2026-12-20). Issue #5200, under #5174. The number is the
issue number. This ADR changes no persistent format, no object key and no
default flag value. It changes two things in the logs ingest path: what a
columnar log buffer is charged against the ingest byte budget, and the
figure the logs size trigger compares against `target_bytes`. Metrics and
spans are unchanged. It amends ADR-0069, ADR-0109 and ADR-5213 where they
require the columnar charge to equal the row path's. Code references are to
main at `1ace227e8`.

Amends: ADR-0069 (the columnar charge), ADR-0109 (the columnar charge), ADR-2614 (the columnar charge), ADR-5213 (the columnar charge)

Stage 0 was measured in three passes, all reported on #5200: a cluster run
at default flags (comment 7869867927), a bench pass on the trigger and the
memory backstop (comment 7871231117) and a bench pass on stored bytes and
compaction (comment 7872624506).

## Context

A log shard buffer flushes on size when either of two estimates crosses a
line (`size_trigger_fires`, crates/ravel-ingest/src/config.rs:476):

- `flush_est_bytes`, the estimated bytes of the object the flush would
  write, reaches `target_bytes` (default 8 MiB);
- `est_bytes`, the memory the buffer is charged against the ADR-0069
  ceiling, reaches the per-buffer backstop
  (`buffer_memory_backstop_bytes`, config.rs:385: an eighth of the ceiling,
  capped at 64 MiB, never below `target_bytes`).

Both estimates are far from what they name, for logs:

| figure | value | source |
|---|---|---|
| object estimate over stored bytes, cluster record shape | 10.7 | docs/ingest.md, measured 2026-12-08 |
| object estimate over stored bytes, bench fixture | 8.8 | #5200 comment 7871231117, M4 |
| memory charge over stored bytes, bench fixture, both paths | 26.1 | #5200 comment 7871231117, M4 |
| memory charge over object estimate, bench fixture | 2.97 | #5200 comment 7871231117, M4 (25,843,822 / 8,699,231) |

The object estimate counts uncompressed value bytes; the writer
dictionary-encodes and compresses them. So the trigger cuts an object at
about 1 MB stored against an 8 MiB target. The memory charge adds
`size_of::<(String, AttrValue)>()`, 56 bytes, for every attribute cell
(`est_columnar_bytes`, crates/ravel-ingest/src/log_shard.rs:273). A row
buffer holds that struct. A columnar buffer does not, and since ADR-5213
the default OTLP/HTTP path buffers columnar pieces
(`--logs-direct-decode`, on by default). The charge is kept equal to the
row path's by ADR-0109 and ADR-5213, not by what the buffer holds.

What that costs, on one server at default flags writing to GCS under the
120,000 lines per second step of a public logs benchmark (#5200 comment
7869867927):

- 99 to 100% of flushes are cut by the size trigger at every rate step, at
  about 11,200 rows per object, 0.4 s apart, against a 2 s flush delay.
- Every flush is two PUTs: 183 PUTs per million lines before compaction.
  At that rate the object-store request bill is larger than the node's.
- Compaction reads about three GETs per input object, so the input count
  sets its request cost too.

What larger objects give, measured on the bench with the backstop cap
lifted by an uncommitted patch and a 4 GiB ceiling (#5200 comments
7871231117 and 7872624506):

| object-estimate target | rows per object | PUTs per million lines | stored bytes per row | compaction requests, same rows | source |
|---|---|---|---|---|---|
| 8 MiB (today) | 10,341 | 198 | 94.19 | 236 | #5200 comments 7871231117 (PUTs) and 7872624506 |
| 64 MiB | 79,664 | 26 | 87.42 | 48 | #5200 comments 7871231117 (PUTs) and 7872624506 |

Ingest CPU per line stayed within 5%. Compaction CPU per row and the
compacted bytes per row did not move. A 64 MiB estimate stores about 7 MB,
so that row is roughly what the default `target_bytes` already asks for.

Two things stop the server getting there today, in this order:

1. **The memory backstop fires first.** With the trigger out of the way,
   the 64 MiB backstop cut 73 of 73 objects at 25,974 rows, because the
   charge is 2.97 times the object estimate.
2. **The default ceiling cannot hold the charge.** The 79,664-row objects
   carried about 200 MB of charge per buffer. Four shards is about 800 MB
   against the 512 MiB default `--max-ingest-buffer-bytes`. A write past
   the ceiling is shed, and a buffered-mode shed is a dropped line for a
   client that does not retry (see the lost-lines amendment below).

So the accounting has to be right before the trigger moves.

## Decision

```mermaid
flowchart TD
    W[write arrives at a log shard buffer] --> C[charge what the buffer holds<br/>decision 1]
    C --> S{strict waiter<br/>in the buffer?}
    S -->|yes| T1[compare object estimate<br/>to target_bytes, as today<br/>decision 3]
    S -->|no| T2[compare object estimate<br/>to target_bytes x ratio<br/>decision 2]
    T1 --> F{crossed, or memory<br/>backstop crossed?}
    T2 --> F
    F -->|yes| FL[flush: encode, data PUT, commit PUT]
    F -->|no| A[wait for the age clock]
    FL --> R[record stored bytes over object estimate<br/>for this tenant and shard]
    R -.next buffer.-> T2
```

### 1. A columnar log buffer is charged what it holds

`est_columnar_bytes` stops charging the 56-byte pair header and the column
name per cell. It charges, per batch: the value bytes of every column, the
offset or slot width each cell occupies in the batch's own arrays, each
column's name once, the stream attribute blobs once per distinct stream
plus the per-row stream reference, and the fixed per-row term. The exact
formula is the implementation's, with one rule: every term names a buffer
the batch owns, and a test builds a batch and compares the charge to the
bytes those buffers hold.

The row path keeps `est_record_bytes` as it is: a row buffer does hold the
pair headers. A row write that is converted into a columnar buffer stays
charged at its row figure until the buffer flushes. For dense rows that
is above what the converted batch holds. For sparse rows it can be below:
T1 measured 200 rows carrying two keys each out of 200 distinct keys at
52,000 bytes charged against 55,170 held after conversion, and ADR-2467
records far larger gaps for that conversion at high key counts. That gap
exists today, because today's columnar charge equals the row figure too.
This ADR does not change it and does not close it.

The admission charge and the buffer's running `est_bytes` both come from
the same function (`log_router.rs:1107`, `log_shard.rs:994`), so they move
together.

This amends the requirement that the columnar charge equal the row sum
(the `est_columnar_bytes` doc comment, ADR-0109's buffered-charge
paragraph and ADR-5213's ADR-0069 amendment). The tests that pin the
equality are re-pinned to the new rule in the same change. The
byte-identical object requirement of ADR-0109 decision 7 is untouched:
block chunking reads the object estimate, not the memory charge. The
executor confirms that by grep before changing the function and reports
any reader of `est_columnar_bytes` that is not a budget charge.

One such reader exists today: the coalescer merges a run of small batches
at the end of a buffer until the run passes 4,096 rows or 4 MiB of this
estimate (`COALESCE_MARK_ROWS`, `COALESCE_MARK_BYTES`,
crates/ravel-ingest/src/log_coalesce.rs:46-51). The byte mark is a CPU
heuristic, not a budget. It keeps its value and reads the new charge, so
a run of the same rows reaches it later and the row mark binds more
often. A merge changes which batches the buffer holds, not the object the
flush writes. T1 shows that on the bench input: identical object bytes,
and ingest CPU per line inside its band. If either fails, T1 keeps the
mark on the old figure through a separate function and says so.

A second reader was found in review of T1: a log flush passes the
buffer's charge to the write gate as its input size, and the gate runs an
encode inline, without a CPU permit, when that is under its 1 MiB floor
(`DEFAULT_WRITE_INLINE_FLOOR_BYTES`, crates/ravel-ingest/src/write_gate.rs).
The floor keeps its value and reads the new charge, so a columnar flush
under the floor holds about three times the rows it did. T1 measures the
encode time of a floor-sized flush before and after and records both in
docs/ingest.md. Above 25 ms after, the floor's input goes back to the old
figure through a separate function.

The charge also counts the batch struct itself, once per buffered batch:
a buffer can hold thousands of one-row pieces below the coalesce marks,
and for those the struct is comparable to the payload.

The backstop rule itself does not change: an eighth of the ceiling, capped
at 64 MiB. `buffer_memory_backstop_bytes` and the server help text that is
asserted against it are untouched.

### 2. The logs size trigger compares against stored bytes

Not shipped: the client sweep amendment below records why. The text of this
decision and of decision 3 describes the build that was measured, not main.

Each (tenant, shard) log buffer keeps the ratio of its last completed
flush: object estimate over stored object bytes. The size trigger for a
buffer with no strict waiter fires when
`flush_est_bytes >= target_bytes * ratio`.

- **Principle.** `target_bytes` is documented as the size of the object a
  flush writes. The ratio makes that true for the record shape the tenant
  actually sends. No default changes and no constant is taken from a
  benchmark curve.
- **First flush.** With no completed flush the ratio is 1, which is
  today's behaviour. The state is in the shard actor's memory, is lost on
  restart or when the tenant's buffer state is dropped, and starts again
  at 1.
- **Bounds.** The ratio is never below 1, so an object is never cut
  earlier than today. It has no upper clamp of its own: the memory
  backstop of decision 1 bounds what a buffer holds whatever the ratio
  says, and the age clock bounds how long it holds it. A flush that wrote
  fewer rows than the last size-cut flush (an age cut on a trickle)
  updates the ratio like any other; small objects compress worse, so the
  error is toward a smaller ratio.
- **The object backstop scales with it.** `object_backstop_crossed`
  (config.rs:433, four times `target_bytes` in estimate terms) would
  otherwise sit below the new trigger and exempt every flush from the
  per-tenant share and the queued-flush cap. For logs it compares against
  four times the scaled target.
- **What does not scale.** `min_flush_bytes` and `idle_flush_byte_floor`
  stay in estimate terms. Scaling them would move small tenants from the
  2 s clock to the idle clock, which changes their buffered durability
  window; that is a separate decision.
- **Scope.** `log_shard.rs` only. The shared helpers take the comparison
  value from the caller, and the metrics and span actors pass
  `target_bytes` as today. The span estimate has never been measured
  against stored bytes (docs/ingest.md); metrics count label text once per
  series and have a different ratio.

At a high enough rate the buffer now reaches the memory backstop or the
2 s age clock before the scaled target. Both are correct cuts. The flush
trigger counters must say which one cut: the size counter is split into
object estimate and memory backstop, and the ratio in effect is exported.
A test scrapes the real exposition for both.

### 3. A buffer with a strict waiter keeps today's trigger

Moot while decision 2 is off: see the client sweep amendment below.

A strict request is acknowledged when every shard it touched has
committed. If its buffer waited for the scaled target, a client with few
requests in flight would stop filling the buffer and wait for the 2 s age
clock instead. Measured on the bench with 32 closed-loop strict clients:
2,000,000 lines took 8.9 s with size-cut objects and 71 s once the age
clock did the cutting (#5200 comment 7871231117, M1). On the cluster
benchmark's 32-request client that is a strict ceiling of about 30,000
lines per second against 86,000 today (predicted from the same model that
reproduced the 86,000).

So the scaled target applies only to a buffer that holds no strict waiter,
the same test `age_threshold_ns` already uses to give waiters the fast
clock (log_shard.rs:2848). Strict throughput, strict ack latency and
strict request cost stay where they are. Buffered ingest gets the whole
change. A tenant that mixes both modes on one shard gets strict behaviour
while a waiter is parked.

Flush on arrival does not become the default (ADR-2793 rejected it for up
to 32 times the PUTs).

### 4. What does not change

- The RLOG layout, the commit record, the key layout and every proto.
- `target_bytes`, `max_flush_delay`, `--max-ingest-buffer-bytes`, the
  shard count and every other default.
- The acknowledgement rules of docs/consistency-model.md. The buffered
  durability window is still bounded by the age clock plus one flush; the
  flush itself takes longer on a larger object (see Consequences).

## Rejected alternatives

- **Raise the default `target_bytes`.** It would fix one record shape and
  be wrong for the next: the ratio is 10.7 on one shape, 8.8 on another
  and near 1 for records with few attributes. A constant picked from a
  benchmark curve is also the kind of default this project does not ship.
- **Raise or remove the 64 MiB backstop cap.** That is the patch the
  measurement used. It lets one buffer hold several hundred megabytes of
  charge and needs a ceiling near 4 GiB to avoid shedding. The backstop is
  right; the charge it reads is wrong.
- **A better static object estimate.** Compression and dictionary gain
  depend on the data. Any static model is a guess the next record shape
  breaks, and the flush already knows the true answer one object later.
- **Scale the trigger for strict buffers too.** A threefold loss in strict
  throughput on a small client, in the default acknowledgement mode, for
  request savings a strict tenant did not ask for. A deployment that wants
  it can be given a switch later; nothing here depends on it.
- **Flush on arrival for strict buffers** to get strict latency back while
  scaling everything. Rejected by ADR-2793 on request cost.
- **Change the row path's charge too.** A row buffer holds the pair
  headers, so its charge is honest today.
- **One commit record per flush wave across shards.** A larger saving for
  small tenants, but it changes a frozen contract and is its own ADR.

## Consequences

- At rates where a buffer fills in under 2 s, buffered-mode L0 objects
  grow from about 1 MB to several megabytes stored, bounded by the memory
  backstop and the age clock. PUTs and commit records per line fall by the
  same factor, and compaction inputs with them.
- A single high-rate tenant holds more charged memory: up to four buffers
  near the backstop plus the flushes in flight. T3 measures the peak
  against the default ceiling. If it sheds at default flags before the
  rate at which it sheds today, the change does not ship as designed (see
  the kill rule under Expected figures); the
  lost-lines amendment below replaces that test for T3.
- A flush encodes and uploads a larger object. Today a flush takes about
  240 ms end to end at the 120,000 step (encode 105 ms, data PUT 74 ms,
  commit 61 ms). Encode time grows with rows. The time a buffered line
  waits to be durable is the age clock plus that flush, so it grows by the
  difference. T3 reports the flush phase histograms.
- Fresh data is queried from L0 until its hour compacts. Fewer, larger L0
  objects mean fewer requests per query and more bytes per object read.
  This is not measured. T4 measures it on real S3 with the ClickBench
  statements over uncompacted objects of both sizes, on today's binary,
  before T2 is enabled. The standard ClickBench pass cannot see this
  change on its own: its loader writes in strict mode, which decision 3
  leaves alone, and it compacts before it queries, and compacted objects
  do not change.
- L0 stored bytes per row fall by a few percent (7.2% on the bench
  fixture). Compacted bytes per row do not change.
- A columnar buffer is charged less than before, so the same ceiling
  admits more buffered log data. That is the intent: the old figure
  charged for memory the buffer does not hold. T1 compares the charge
  with allocator-resident bytes so the new figure is shown to be a bound.
- The object estimate over stored ratio becomes a per-tenant runtime
  value. An operator reading object sizes sees them depend on the ack
  mode and the rate; docs/ingest.md says so.

## Expected figures

All predicted. T1 and T2 run on the fleet bench (`logs_ingest_cpu`,
cluster shape, columnar path, default 512 MiB ceiling, client count
chosen so requests in flight fit the ceiling, stated in the report). T3
runs on the cluster, same node shape, flags and ramp as the 2026-12-19
run.

| task | figure | expected | source | miss means |
|---|---|---|---|---|
| T1 | columnar charge over object estimate at the trigger | 1.0 to 1.4 | predicted: value bytes plus offsets and slots; was 2.97, #5200 comment 7871231117 | above 1.4: a header term is still charged; below 1.0: a buffer is not counted |
| T1 | columnar charge over allocator-resident bytes of the buffered batches | 0.8 to 1.3 | predicted: capacity slack on one side, uncounted bitmaps on the other | below 0.8: the charge undercounts, stop |
| T1 | rows per object at default flags | 9,500 to 10,700 | measured 10,101, #5200 comment 7871231117, M1 | outside: the trigger moved in T1, which it must not |
| T1 | object count and stored bytes per object at default flags, T1 over its base commit | equal | predicted: nothing that decides object bytes reads the memory charge | any difference: the charge reaches the object; stop |
| T1 | ingest CPU per line at default flags, T1 over its base commit | 0.97 to 1.03 | predicted: the charge is arithmetic over lengths, and the coalescer's row mark still bounds a merge | above 1.03: the coalesce byte mark stays on the old figure |
| T2 | rows per object, buffered, default flags | 45,000 to 75,000 | predicted: backstop of 64 MiB over the T1 charge per row | below: the backstop or the cap binds earlier than modelled |
| T2 | data plus commit PUTs per million lines, buffered | 27 to 45 | predicted from the row above; was 198 | above 45: as above |
| T2 | sheds at the default ceiling | 0 | predicted, with no margin shown: four buffers at the 64 MiB backstop are 256 MiB, and a flush stays charged until its PUTs complete, so four buffers with one flush each in flight are 512 MiB, the default ceiling; it holds only if flushes complete faster than buffers refill | any: stop, see the kill rule |
| T2 | ingest CPU per line | 0.92 to 1.05 times T1 | measured 0.92 to 1.046, #5200 comment 7871231117, E5 | above 1.05: the encode of large objects costs more than measured |
| T2 | rows per object, strict, 32 clients | 9,500 to 10,700 | measured 10,101, #5200 comment 7871231117, M1; decision 3 leaves it unchanged | outside: a waiter buffer used the scaled target |
| T3 | PUTs per million lines before compaction, buffered, 120,000 step | 30 to 50 | predicted: about 60,000 rows per shard in 2 s; was 183 | above 50: read the trigger split |
| T3 | lines dropped, buffered, through the 170,000 step | 0 | measured 2026-12-19: 0, #5200 comment 7869867927 | any: the kill rule |
| T3 | buffered ceiling (highest step stored at 90% or better) | 170,000 or higher | measured 2026-12-19: 170k to 178k, #3853 comment 7865481497 run | lower: the kill rule |
| T3 | strict ceiling | 84,000 to 90,000 | measured 2026-12-19: 85.8k to 88.6k, same run | lower: decision 3 is not in effect |
| T3 | L0 stored bytes per line | 0.92 to 0.97 times the 2026-12-19 figure (69.8 MB per million) | predicted from the bench's 7.2% at larger objects | above 0.97: reported, not failed |
| T3 | compaction GETs per million lines | at most 0.3 times the 2026-12-19 figure | measured ratio 0.157 to 0.203 on the bench, #5200 comment 7872624506 | above: reported, not failed |
| T4 | L0 objects written, large arm over small arm | 0.10 to 0.20 | predicted: the loader's target groups about eight batches per object | outside: the arms do not have the intended shapes, rerun |
| T4 | rows returned, each of the 43 statements, both arms, before and after compaction | identical | predicted: the same rows are stored | any difference: stop |
| T4 | sum of cold times over uncompacted objects, large over small | at most 1.05 | predicted: fewer requests per statement, the same bytes | above: larger L0 objects cost fresh-data reads; decision 2 waits for the cause |
| T4 | sum of hot times over uncompacted objects, large over small | at most 1.10 | predicted: hot reads are held by decode CPU, not requests | above: as above |
| T4 | any one statement, cold, uncompacted, large over small | at most 1.5 | predicted: a selective statement may read more bytes per object | above: reported with its request and byte counts, judged by hand |
| T4 | sum of cold times after compaction, large over small | 0.90 to 1.10 | predicted: compacted bytes per row did not move, #5200 comment 7872624506 | outside: the compacted layout depends on L0 size, which Stage 0 did not see |

T4 runs both arms on one box against one S3 bucket in the box's region,
because two boxes of one type have differed by 1.6 to 2 times
(docs/internal/clickbench.md). The arms are two tenants loaded by the same
binary with two loader object targets: one that writes one object per
shard per batch, about the rows per object the cluster writes today, and
one about eight times larger. Each arm is queried after its fold and
before any compaction, then compacted and queried again.

**Kill rule.** If T2 or T3 sheds or drops at default flags where today's
code does not, decision 2 is not enabled as written. The fallback, decided
now: the scaled target is additionally capped so that one tenant's log
buffers on a server cannot hold more than a quarter of the ceiling in
total: each of the tenant's log buffers flushes at a quarter of the
ceiling divided by the tenant's shard count, 32 MiB at the defaults,
against the 64 MiB backstop of today. T2 is then re-run. If that also
sheds, decision 1 ships alone and this ADR records the result. The
re-run did shed; the lost-lines amendment below records it and replaces
this rule for T3.

## Task decomposition

T1 and T4 are done. T2 was built and measured but not merged, and T3 was
not run: see the client sweep amendment below.

| ID | title | crates | acceptance test | risk |
|---|---|---|---|---|
| T1 | charge a columnar log buffer what it holds | ravel-ingest, docs/ingest.md, amendments to ADR-0069, ADR-0109 and ADR-5213 | a batch's charge equals the bytes of the buffers it owns, per the stated formula; the admission charge and the buffer's `est_bytes` agree for a direct-decode write driven through the router; a row write converted into a columnar buffer keeps its row charge; the default-flag object bytes for a fixed input are identical before and after | medium |
| T2 | scale the logs size trigger by the stored ratio | ravel-ingest, ravel-server (exposition), docs/ingest.md | through the server's OTLP/HTTP logs entry point with default flags: after one flush, a buffered tenant's next object is cut at `target_bytes` times the recorded ratio or at the memory backstop, and the split counter says which; a buffer with a strict waiter is cut at `target_bytes`; the object backstop exemption fires at four times the scaled target and not before; the ratio starts at 1 after the tenant's state is dropped; the new counter and gauge appear on `/metrics` | medium |
| T3 | cluster run at default flags against the 2026-12-19 baseline | operator | the T3 rows above, pre-registered on #5200 before the nodes start | low |
| T4 | ClickBench statements over uncompacted L0 objects of two sizes, real S3 | operator | the T4 rows above, pre-registered on #5200 before the box starts; needs no code from T1 or T2 and runs beside T1 | low |

T1 and T2 are in one crate and run as two waves, T1 first. T2's
acceptance test must fail against a trigger that ignores the ratio,
against one that scales a buffer holding a strict waiter, and against one
that leaves the object backstop at four times the unscaled target.

T2 carries the reachability test: the trigger is driven through the
shipping server's log ingest handler, not through the shard actor alone.

## Outcome

### T1 (#5347), measured 2026-12-20

Fleet executor, x86_64, 16 vCPU, `logs_ingest_cpu` at default flags,
2,000,000 lines, three repetitions per arm. Reports are on #5347 (comment
7876576177 for the first commit, and the fix round's report after it).
The Expected figures table above is left as it was registered.

| figure | band | measured | |
|---|---|---|---|
| columnar charge over object estimate at the trigger | 1.0 to 1.4 | 0.859 (was 2.970), measured 2026-12-20 | miss, below the band |
| columnar charge over allocator-resident bytes | 0.8 to 1.3 | not measured, #5347 comment 7876576177: the bench cannot read the buffers' resident bytes | not evaluated; its stop rule was not applied |
| rows per object at default flags | 9,500 to 10,700 | 10,101, measured 2026-12-20 | hit |
| object count, T1 over base | equal | 198 on both, measured 2026-12-19 | hit |
| stored bytes per object, T1 over base | equal | not comparable on the bench, which is unseeded: two base runs share no object digest (#5347 comment 7876576177). A unit test pins the objects of a fixed input instead | shown by test |
| ingest CPU per line, T1 over base | 0.97 to 1.03 | 1.003, measured 2026-12-20 | hit |

The first miss is not an undercount of what the formula names. The object
estimate counts each column name per cell and the stream blob per row; a
batch holds each once, so a charge built from buffer lengths sits below
the object estimate.

The resident-bytes band is open. The charge counts lengths, not
capacities, and no run compared it with what the allocator holds. The
first report's "1.000 against the buffered batches' heap figure" compares
the charge with another sum of lengths and says nothing about capacity
slack or allocator overhead. So the Consequences sentence that T1 shows
the charge to be a bound was not carried out: the bound is unproven.
T2 takes it as a precondition. Before the scaled trigger is enabled, T2
measures the allocator-resident bytes of buffered columnar batches against
their charge, at the buffer sizes the scaled trigger reaches, with the
band and the stop rule of the registered row: 0.8 to 1.3, and below 0.8
the charge undercounts and T2 stops.

Two figures the table did not carry:

- The inline encode of a columnar flush just under the write gate's floor
  takes 14.85 ms at 1,435 rows, against 5.31 ms at 409 rows before
  (measured 2026-12-20, records modelled on the bench's cluster shape).
  Decision 1 set 25 ms as the bound before the measurement, so the floor
  keeps reading the charge.
- The budget peak fell to 0.64 of the base, against 0.30 to 0.50 in the
  task's own bands. At the peak 8 to 17% of the charge was held by shard
  buffers; the rest was request-side charge (inflate, projection, pieces
  in shard channels) that decision 1 does not touch. T2's zero-shed row
  was written without that term.

`DEFAULT_WRITE_INLINE_FLOOR_BYTES` is defined in
crates/ravel-cpu-gate/src/lib.rs:47, not in the file decision 1 names.

### T4, measured 2026-12-19 to 2026-12-20

Reported on #5200, comment 7879141815. ClickBench `hits`, 99,997,497
rows, one `c6a.4xlarge`, one S3 bucket in us-east-1, main at `1ace227e8`,
one binary for both arms. Arm S wrote 8,424 L0 objects and arm L 1,053.
The Expected figures table above is left as it was registered.

| figure | band | measured | |
|---|---|---|---|
| L0 objects written, L over S | 0.10 to 0.20 | 0.125, #5200 comment 7879141815 | hit |
| rows returned, 43 statements, both arms, before and after compaction | identical | identical, #5200 comment 7879141815 | hit |
| sum of cold times, uncompacted, L over S | at most 1.05 | 0.971, #5200 comment 7879141815 | hit |
| sum of hot times, uncompacted, L over S | at most 1.10 | 0.932, #5200 comment 7879141815 | hit |
| any one statement, cold, uncompacted, L over S | at most 1.5 | 3.42 and 2.34 on two `ORDER BY ts LIMIT 10` statements, at most 1.34 on the other 41, #5200 comment 7879141815 | miss |
| sum of cold times after compaction, L over S | 0.90 to 1.10 | 1.007, #5200 comment 7879141815 | hit |

The miss was judged by hand, as registered. A time-ordered TopK over
uncompacted data opens about the same number of L0 objects in both arms
(141 to 193) and reads each whole, so on larger objects it moves about
four times the bytes: 301 and 431 ms cold become 1,029 and 1,008 ms. Hot,
the same two statements are faster on larger objects. One `LIKE` TopK is
slower hot as well, 301 ms against 1,186 ms: arm S skips 31% of its
objects cold and more on later tries, arm L opens all of them. The cause
of that one is inferred, not traced.

The judgement: decision 2 goes ahead. Both sums are lower on larger
objects and 40 of 43 statements are faster. The cost falls on
time-ordered TopK over data that has not compacted yet, it is under a
second per statement on this data, and it comes from the L0 reader
fetching an object whole, which #5355 tracks with its levers.

Against the Consequences section: on this data L0 stored bytes rose with
object size, 9,707 MB on arm S against 10,127 MB on arm L (+4.3%), where
the logs bench measured a 7.2% fall. `hits` rows carry about 105
attributes. The cause was not investigated, so the "few percent smaller"
consequence holds for the log shapes measured and is not general.

The run deviated from its registration in four ways, none of which moved
a band: arm L's loader target was chosen in two steps, and the first full
load was replaced before any fold or statement ran; both tenants were
compacted with `--max-flush-lifetime 0s --late-commit-fence off`, since a
plain compaction right after a load finds no sealed hour; the two arms'
passes were interleaved; and arm S's pass after compaction ran in the
hour after its fold, which cost it 9 LISTs per try against 1.

## Amendment (2026-12-20): the lost-lines amendment, T2's result and what T3 is judged by

<!-- amendment-applies: sections="Context|Consequences|Expected figures" pointer="lost-lines amendment" -->

### T2 missed its shed test

Both T2 builds were measured on the fleet bench at default flags, buffered
mode (#5348 comments 7881737735 and 7883436891). The fallback cap of the
kill rule is in the second one. Neither is merged.

| figure, buffered mode | registered for the capped build | base `8f78ee582` | uncapped `45957d18b` | capped `6c51eaea0` | source |
|---|---|---|---|---|---|
| requests shed of 2,000, 8 clients | at most the base's median | 784, 912, 913 | 1,236, 1,415, 1,416 | 972, 1,059, 1,200: miss | #5348 comment 7883436891 |
| requests shed, 2 clients | 0 | 0 | 0 | 0: hit | #5348 comment 7883436891 |
| budget peak over the ceiling, 2 clients | at most 0.60 | 0.13 | 0.94 to 0.96 | 0.48 to 0.49: hit | #5348 comment 7883436891 |
| data plus commit PUTs per million lines | 36 to 53 | 196 | 25 | 46: hit | #5348 comment 7883436891 |

The memory precondition held: the columnar charge is 0.93 of the bytes the
allocator holds at 10,000, 40,000 and 80,000 rows (#5348 comment
7881737735). The 8-client miss is real. The bench client sends each request
once, so the shed fraction is the count over 2,000, and the capped runs do
not overlap the base's. At that setting clients offer 1.42 to 1.60 million
lines per second without pacing, and the base sheds too.

### A shed is not always a lost line

The Context section called a buffered-mode shed a dropped line. That is
true of a client that does not retry. The server answers a shed with 429
and `Retry-After: 1`. On the 2026-12-19 cluster run the writer retried:
instances with 103 sheds at the 100,000 step, and 12 and 19 at the 170,000
step, lost no line at those steps (read from the run's exported series).

### What T3 is judged by now

T3 was not run: the client sweep amendment below records why.

This loosens the kill rule, after T2's miss, by the project owner's
decision. Under the old rule a shed at T3 that the base does not have stops
decision 2. Under this one, only lost data, a lower ceiling or a client
sweep result does. Sheds are reported beside the verdict.

T3 runs three capped instances and three base instances in buffered mode
and one capped instance in strict mode, at the same time, with the ramp,
flags and node shape of the 2026-12-19 run. A lost line is one the writer
dropped at its full queue (`logbench_lines_dropped_total`) or gave up on
after its retries (`logbench_send_line_errors_total`).

| T3 figure | band | source | outside means |
|---|---|---|---|
| lines lost, each capped buffered instance, through the 170,000 step | 0 | measured 2026-12-19: 0 | decision 2 does not ship |
| buffered ceiling, each capped instance | 170,000 step stored at 90% or better | measured 2026-12-19: 170k to 178k | decision 2 does not ship |
| strict ceiling, capped instance | 84,000 to 90,000 | measured 2026-12-19: 85.8k to 88.6k | decision 2 does not ship |
| PUTs per million lines before compaction, capped buffered, 120,000 step | 30 to 50 | predicted, as registered above; 46 on the bench | above 50: the saving is not what the bench showed, read the trigger split before shipping |
| sheds per step, both arms | reported | predicted: the capped arm sheds more at 170,000 | no verdict |
| the 180,000 step | reported | measured 2026-12-19: identical builds lost 0.71M to 4.61M lines | no verdict |

The two T3 rows of the registered table that this one leaves out, L0
stored bytes per line and compaction GETs per million lines, are still
reported against their registered bands and still give no verdict.

The run gives no verdict if a base instance loses a line before the 180,000
step or misses the 170,000 step, if any instance restarts, or if the
writers start at another minute of the hour than the 2026-12-19 run did
(23 minutes past, within two minutes), since that decides which step a
compaction lands on. A run with no verdict does not ship decision 2.

Before T3, a sweep of 3 to 6 bench clients compares the two builds. If at
any count the base sheds in none of five repetitions and the capped build
in two or more, decision 2 does not ship and T3 is not run (registered on
#5348, comment 7884462371). Passing it proves nothing about safety.

## Amendment (2026-12-20): the client sweep amendment, decision 2 does not ship

<!-- amendment-applies: sections="2. The logs size trigger compares against stored bytes|3. A buffer with a strict waiter keeps today's trigger|Task decomposition" pointer="client sweep amendment" -->

The sweep registered before T3 stopped decision 2. Buffered mode, default
flags, `logs_ingest_cpu`, 4,000,000 lines, five repetitions per build and
count, builds alternating. The registered kill was a count at which the base
sheds in no repetition and the capped build in two or more.

| clients | base `8f78ee582`: repetitions that shed, median stored lines/s, median budget peak | capped `6c51eaea0`: the same | source |
|---|---|---|---|
| 3 | 0 of 5, 567,250, 91 MB | 0 of 5, 544,577, 338 MB | #5348 comment 7885173275 |
| 4 | 0 of 5, 690,316, 351 MB | 5 of 5, 663,180, 536 MB | #5348 comment 7885173275 |
| 5 | 0 of 5, 805,178, 493 MB | 5 of 5, 614,884, 536 MB | #5348 comment 7885173275 |
| 6 | 5 of 5, 761,643, 536 MB | 5 of 5, 582,588, 536 MB | #5348 comment 7885173275 |

The kill fired at 4 and at 5 clients. The extra sheds are not one fill of a
larger standing charge: at 6 clients both builds shed in waves until the
clients finish, and the capped build's waves are longer.

So decision 1 ships alone, T3 is not run, and main keeps the trigger that
compares the object estimate against `target_bytes`. Decision 3 is moot
while decision 2 is off. The request cost this ADR set out to cut stays at
about 196 data and commit PUTs per million buffered lines on the bench.

What the sweep does not show. Every setting stored at least 540,000 lines
per second, about three times the top step of the cluster ramp, with no
compaction running. It shows that the capped build gives up headroom the
base has, not that it fails at the ramp's rates. The capped build carries
the ratio scaling and the cap together, so the sweep does not say which of
the two costs the headroom.

A later attempt needs its own ADR. One candidate, not measured: size the
cap from the part of the ceiling that is free when the buffer is checked,
so objects are large while there is room and return to today's size under
pressure. This sweep is then its first test.
