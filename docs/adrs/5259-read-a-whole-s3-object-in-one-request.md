# ADR-5259: Read a whole S3 object in one request

Status: Accepted (2026-12-16). Epic #5259. The number is the epic issue
number. This ADR changes no persistent format and no query answer. It
changes how many HTTP requests the S3 adapter issues for a whole-object
read, adds a stall timeout to its HTTP clients, and lets a whole read
resume after a mid-body failure.

## Context

`S3Store::get_whole_object` (crates/ravel-object-store/src/s3.rs:2554)
reads a `GetRange::Full` above `max_request_body_bytes` as
`ceil(size / chunk)` requests: an unranged first request cut off at the
chunk, then ranged requests for the rest, up to four in flight
(`WHOLE_OBJECT_GET_CONCURRENCY`, s3.rs:237). The chunk is derived from
the total request timeout (s3.rs:810): 20 s, less a 6 s allowance for
connect, TLS and time to first byte, times a floor rate of 5 Mbps
(`FLOOR_TRANSFER_BYTES_PER_SEC`, s3.rs:247), capped at the 8 MiB
multipart part size. A compile-time assertion pins the arithmetic
(s3.rs:280). The reason, from commit a0ed6c717: an unbounded whole read
of a 256 MiB part at the floor rate needs about 410 s against a 20 s
timeout, so it could only time out and spend its retries.

Three facts make that protection costly and partial:

- **It multiplies billed requests.** On the 1B searchbench tenant (395 L1
  objects, 13,614,109,271 bytes) a full-scan statement issues 435 store
  GET calls and 1,584 HTTP GETs; 298 objects are split, adding 1,149
  requests. S3's own request metrics match the 1,584 exactly (issue
  #5164, comment 7716119445). Statement stats report both figures since
  ADR-5171.
- **It does not hold for the requests the query path sizes itself.** A
  caller-sized `GetRange::Range` is never split (s3.rs:2405-2413), and the
  logs fetcher issues single ranged GETs of up to 64 MiB
  (`DEFAULT_LOG_MAX_FETCH_RUN_BYTES`,
  crates/ravel-query/src/config.rs:401) under the same 20 s timeout. At
  the 5 Mbps floor such a request needs about 107 s.
- **The other backends do not split.** `GcsStore` and `AzureStore` read a
  full object in one unranged request under their own 20 s timeouts
  (docs/object-store-contract.md, the paragraph on bounding a full read).

The split also costs integrity checking: the adapter verifies a full
read against the object's stored checksum only when one response carried
the whole object (`verify_full_read`, s3.rs:2491). Every split read is
counted in `ravel_store_get_unverified_total` instead; 298 of them per
full scan.

What the total timeout guards against is a stalled connection holding a
request slot. `object_store` 0.14 exposes reqwest's read timeout
(`ClientOptions::with_read_timeout`): it fails a request when no body
bytes arrive for the given time, resets on every read, and is meant for
responses whose size is not known in advance. The adapter does not set
it today.

## Decision

```mermaid
flowchart LR
  F[GetRange::Full] --> C{object size at or<br/>under the whole-read cap?}
  C -->|yes| ONE[one unranged GET,<br/>body read whole,<br/>checksum verified]
  C -->|no| SPLIT[unranged GET cut at the cap,<br/>then ranged GETs of at most the cap]
  ONE --> T[stall timeout: no byte for 10 s fails the attempt;<br/>total timeout 20 s per request]
  SPLIT --> T
  T -->|body fails mid-read| R[resume: ranged GET from the<br/>first byte not received,<br/>pinned to the first ETag, at most 2]
```

### 1. A stall timeout on the S3 clients, and a resumed body

`S3HttpConfig` gains `read_timeout`, default 10 s, installed on all three
HTTP clients the adapter builds: with `ClientOptions::with_read_timeout`
on the data-plane client, and with reqwest's `read_timeout` on the
listing client (s3.rs:907) and on the bucket control-plane client
(`bucket_config::control_plane_http_client`, s3.rs:1073-1081). A
connection that delivers no byte for 10 s fails. The total
`request_timeout` stays 20 s.

Where it fails decides who retries it. A stall before the response
headers fails inside `object_store`'s `HttpService::call`, and its retry
loop retries it as it retries a timeout today. A stall after the headers
fails while the adapter reads the body (`get_one`, s3.rs:2440 onward:
`get_opts` resolves on the headers), outside that loop. Such a failure
reaches the caller as one of two retryable kinds: a stalled body as
`StoreError::Timeout` (reqwest's timeout, typed `HttpErrorKind::Timeout`
and classified at s3.rs:1838-1846), a connection reset or a cut body as
`StoreError::Transient`. Both kinds are retryable by the taxonomy, but no
caller on the query read path retries them today: the read and the
statement fail. One caller elsewhere does: the agents store's
`AgentStore::read_object_in` (crates/ravel-agents-store/src/publish.rs:502-527)
retries a whole read on any retryable error, up to 3 attempts
(`MAX_READ_ATTEMPTS`, publish.rs:87), each from byte 0. With this ADR each
of those attempts can resume up to 2 times, so an agents read issues at
most 3 x 3 = 9 requests for one object at or under the cap. That holds for an 8 MiB chunk today and would hold for a
64 MiB body, which spends more time on the wire per request.

So a whole-object read resumes. When the body of any request of a
`GetRange::Full` read fails with `StoreError::Timeout` or
`StoreError::Transient` after some bytes arrived, the adapter keeps the
bytes it has and issues a ranged GET for the first byte not received to
the end of that request's span. The resumed request carries exactly what
the read's continuation requests carry today (s3.rs:2596-2602,
docs/object-store-contract.md, the paragraph on pinned reads): a
caller-pinned read carries the caller's pin; an unpinned read carries the
first response's ETag as `If-Match` and never a version id, so an object
overwritten mid-read fails the `If-Match` as it does today, and no
`s3:GetObjectVersion` grant is needed. At most 2 resumptions per read;
the third failure is returned with its own kind, as today. Each resumption is one
more HTTP request, counted as one by the request tally (ADR-5171).

A resumed read is checksum-verified only when its reassembled bytes are
the whole object: an object at or under the cap whose one unranged
response was resumed is verified against the checksum that response
carried, when the adapter can recompute it, as for a read that did not
resume. A split read (an object above the cap) stays counted unverified,
as today, whether or not one of its requests resumed.

Caller-sized ranges (`GetRange::Range`, `Suffix`) do not resume in this
ADR; their callers keep today's behaviour.

### 2. The whole-read cap is a setting, defaulting to the fetch-run bound

`max_request_body_bytes` is no longer derived from the total timeout at
the 5 Mbps floor. It becomes `S3HttpConfig::max_whole_read_bytes`, set by
a new `ravel-server` flag `--s3-max-whole-read-bytes`. Its target default
is 64 MiB, the logs fetcher's run bound, so a whole read and a
caller-sized run share one largest request on the wire. An object at or
under the cap is one request; a larger one is split at the cap as today.

The timeout criterion is restated for that cap: 64 MiB in the 14 s left
after the 6 s allowance is 4.8 MB/s (38 Mbps) per connection. That is the
per-connection rate the default tolerates for whole reads, and the rate
the 64 MiB caller-sized runs already assume. A deployment on slower links
lowers the cap with the flag.

The setting is validated where the server resolves its configuration, and
the adapter clamps it to the same bounds as a second line. The derived
value's ceiling at `MULTIPART_PART_SIZE` (s3.rs:819-821) goes: the read
cap is bounded by the timeout rule below, not by the part size, which
stays 8 MiB with its own assertion.

- 0, and any value below `MIN_REQUEST_BODY_BYTES` (1 MiB, s3.rs:267), is
  refused at startup with an error naming the flag. A cap of 0 would loop
  forever in `get_whole_object`'s range loop (s3.rs:2578-2583), and a
  small one restores the request multiplication this ADR removes.
- A value above what fits the configured `request_timeout`, less the 6 s
  allowance, at 4.8 MB/s is refused at startup too: 64 MiB at the default
  20 s. Raising the cap past that needs a longer request timeout first.

Two compile-time assertions hold after T1. The existing one stays: the
multipart part size (`MULTIPART_PART_SIZE`, 8 MiB, unchanged by decision
4) fits the default timeout less the allowance at the 5 Mbps floor
(`FLOOR_TRANSFER_BYTES_PER_SEC`), which protects the write path. A second
one checks the default whole-read cap against the default timeout less
the allowance at the stated 4.8 MB/s.

### 3. The default moves only after a measured A/B

T1 ships the flag with the default at today's value (8 MiB), so it
changes nothing by itself. T2 measures the same binary with the flag at
8 MiB and at 64 MiB on the 1B tenant, against the bands below. T3 sets
the default to 64 MiB only if the bands hold.

### 4. What does not change

Caller-sized ranges and suffix reads (no resume), GCS, Azure, pinned
reads (each request still carries the pin), the multipart part size and
its compile-time check, PUT and LIST behaviour apart from the stall
timeout, and every per-query figure's meaning.

## Rejected alternatives

- **Have the logs fetcher read whole objects as one caller-sized range.**
  It moves a store-level request rule into the query crate, applies to one
  caller only, and loses checksum verification, which needs an unranged
  whole response.
- **Raise the total request timeout.** It lengthens every operation's
  worst case, PUT and conditional writes included, to make room for GETs.
  The stall timeout catches a dead connection sooner than today without
  doing that.
- **Try one request and fall back to the split on a timeout.** A timeout
  on a slow link would cost one wasted long request before the split, and
  the bytes already received would be thrown away. Resuming from the
  first byte not received keeps them.
- **Re-issue the whole request on a mid-body failure.** It re-reads bytes
  already received; on a 64 MiB body that can be most of the object.
- **Keep the split.** The requests it adds are 72% of a full scan's GETs
  on the measured tenant, and they buy a guarantee the query path's own
  64 MiB runs do not have.

## Consequences

- A full scan on the measured tenant issues about 435 HTTP GETs instead
  of 1,584: at S3 list prices 0.17 USD per 1,000 runs instead of 0.63.
- Every whole read at or under the cap is checksum-verified when the
  object has a stored checksum.
- A stalled connection fails after 10 s of silence instead of at the 20 s
  total timeout, and a whole read whose body fails mid-way resumes instead
  of failing its statement. Before this ADR nothing on the query read path
  retried a mid-body failure; the agents store retried a whole read from
  byte 0, and keeps doing so.
- ADR-1696 names `S3HttpConfig::max_request_body_bytes` in its rule for
  which reads are checksum-verified, and says a read whose object did not
  arrive in one response is counted unverified. T1 amends both: the
  setting's new name, and that a whole read resumed after a mid-body
  failure is verified over its reassembled bytes against the first
  response's checksum (the `observation.whole_object` guard in
  `verify_full_read`, s3.rs:2491, is relaxed for that case only).
- One object is read on one connection instead of up to four. Where a
  statement's wall time is held by per-object transfer and not by the
  box's total bandwidth, it can rise. T2 measures this.
- A compaction reading a 256 MiB part issues 4 requests of 64 MiB instead
  of 32 of 8 MiB, each still inside the timeout at 38 Mbps.

## Expected figures for T2

Same box type (m8gd.4xlarge, us-east-1), kept 1B tenant, adapter flags
plus `--mode query`, one binary, the flag at 8 MiB (A) against 64 MiB (B).
Each statement runs two cold tries and one hot try per setting.

| figure | expected (B) | source | miss means |
|---|---|---|---|
| Q16, HTTP GETs (`s3GetHttpRequests`) | 430 to 445 | predicted: 435 store calls, issue #5164 comment 7716119445, with no split | above 445: a whole read is still split |
| Q16, wire bytes | within 2% of A | predicted: the same bytes are read | wider: the read shape changed |
| Q16, cold wall | 0.9 to 1.1 times A | predicted: Q16 is held by CPU and total bandwidth (#5164) | above 1.1: per-connection transfer binds; raise fetch concurrency before T3 |
| Q74, cold wall | 0.9 to 1.1 times A | predicted: Q74 reads row-group units, mostly caller-sized (#5173) | above 1.1: as above |
| `ravel_store_get_unverified_total`, one Q16 try | A's figure less 250 to 298 | predicted: the 298 split reads become whole responses | smaller drop: objects lack a stored checksum; reported, not failed |
| rows, every statement | identical between A and B | predicted: the read returns the same bytes | any difference: stop |

T2 also runs Q01, Q27 and Q69, and reports their walls, HTTP GETs and
bytes with no band.

## Task decomposition

| ID | title | crates | acceptance test | risk |
|---|---|---|---|---|
| T1 | the stall timeout, the resumed whole read and the whole-read cap setting, default unchanged | ravel-object-store, ravel-server, docs/object-store-contract.md, ADR-1696 amendment | against the adapter's fake endpoint: a `Full` read at or under the cap is one request and its checksum is verified; above it, `ceil(size / cap)` requests; a body that stops for longer than the read timeout after N bytes is resumed by one ranged GET from byte N carrying `If-Match` with the first ETag and no version id, the bytes equal the object and the checksum is verified; the same for a connection reset; a third stall is returned as `StoreError::Timeout` and a third reset as `StoreError::Transient`; a caller-pinned read's resume carries the caller's pin; with the cap set to 64 MiB a 40 MiB object is one request; a stall before the headers is retried by `object_store`; each of the three clients fails a stalled response; with the flag unset every figure equals today's; the server flag reaches `S3HttpConfig`, and 0, a value below 1 MiB and a value above the timeout's bound are refused at startup | medium |
| T2 | the A/B re-measure on the 1B tenant | operator | the table above, pre-registered on this issue before the box starts | low |
| T3 | set the default cap to 64 MiB | ravel-object-store, ravel-server, docs | the default-config test of T1 re-pinned to 64 MiB; the compile-time assertion holds | low |

T1's acceptance test must fail against a cap that is ignored (every full
read still split at 8 MiB), against a read timeout set on fewer than the
three clients, against a resume that is not pinned (a body that changes
version between requests must fail, not mix versions), against a resume
that sends a version id on an unpinned read, against a cap still clamped
at 8 MiB, and against a resume that re-reads from byte 0.
