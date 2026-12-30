# ADR-5259: Read a whole S3 object in one request

Status: Accepted (2026-12-16). Epic #5259. The number is the epic issue
number. This ADR changes no persistent format and no query answer. It
changes how many HTTP requests the S3 adapter issues for a whole-object
read. It adds no timeout and no retry of its own.

Amends: ADR-1696 (the bound of a verified whole read), ADR-5171 (the whole-read bound)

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

What the split was for, a body that cannot finish inside one request
timeout, is already handled below the adapter. `object_store` 0.14.1
continues a GET whose body fails after the response headers: its
`retry_stream` (`object_store` src/client/get.rs:199-255) re-requests the
remaining byte range, refuses a response whose ETag differs from the
first one's, and draws on the same retry budget as every other request
(10 attempts with backoff). The adapter reads every body, whole and
caller-sized, through that stream (`get_one`, s3.rs:2440 onward). A body
still transferring when the 20 s request timeout ends is therefore
continued from the first byte not received, not restarted.

## Decision

```mermaid
flowchart LR
  F[GetRange::Full] --> C{object size at or<br/>under the whole-read cap?}
  C -->|yes| ONE[one unranged GET,<br/>body read whole,<br/>checksum verified]
  C -->|no| SPLIT[unranged GET cut at the cap,<br/>then ranged GETs of at most the cap]
  ONE --> T[total timeout 20 s per request, as today]
  SPLIT --> T
  T -->|body fails mid-read| R[object_store re-requests the rest,<br/>same ETag required, retry budget of 10]
```

### 1. A body that fails mid-read continues where it stopped, as today

The adapter adds no stall timeout and no resume of its own. A whole read
of up to 64 MiB relies on `object_store`'s continuation, described in
Context, which already covers every GET body the adapter reads. T1 pins
that with tests rather than adding code: a whole read whose body is cut
or still transferring when its request times out completes, its bytes
equal the object, it is checksum-verified when its first response carried
the whole object's checksum, and each continuation is counted as one
request by the request tally (ADR-5171).

Checksum verification needs no change. The first response of a read at
or under the cap declares the whole object, and a continuation only
supplies the rest of that same response's bytes from the same ETag, so
`verify_full_read` (s3.rs:2491) verifies the reassembled body as it
verifies an uninterrupted one. A split read (an object above the cap)
stays counted unverified, as today.

Two changes were considered and rejected, see Rejected alternatives: a
stall timeout (reqwest's `read_timeout`), and a resume implemented in the
adapter. An earlier revision of this ADR, in review, stated that nothing
retries a body that fails after the headers; that was wrong, and T1's
first attempt found `retry_stream`.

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

Every timeout, caller-sized ranges and suffix reads, GCS, Azure, pinned
reads (each request still carries the pin), the multipart part size and
its compile-time check, PUT and LIST behaviour, `object_store`'s retry
budget, and every per-query figure's meaning.

## Rejected alternatives

- **Have the logs fetcher read whole objects as one caller-sized range.**
  It moves a store-level request rule into the query crate, applies to one
  caller only, and loses checksum verification, which needs an unranged
  whole response.
- **Raise the total request timeout.** It lengthens every operation's
  worst case, PUT and conditional writes included, to make room for GETs,
  and `object_store`'s continuation already lets a whole read outlast one
  request timeout.
- **Add a stall timeout (`ClientOptions::with_read_timeout`).** In
  reqwest 0.13.4 that timer runs from sending the request until its
  response headers arrive, and upload progress does not reset it. On the
  data-plane client, which also issues every PUT, a 10 s value fails any
  upload that takes longer, and an 8 MiB part at the 5 Mbps floor takes
  13.4 s. T1's first attempt measured this (a 15 MiB PUT at about
  3 MiB/s failed with `Timeout` at a 1 s read timeout). A second client
  used only for GETs would avoid that, for a second connection pool and
  more code, to end a stalled read before the 20 s timeout does.
- **Resume a failed body in the adapter.** `object_store` already does
  it, with an ETag check and a budget of 10 attempts; an adapter resume
  would hide the body error from that loop and retry fewer times.
- **Keep the split.** The requests it adds are 72% of a full scan's GETs
  on the measured tenant, and they buy a guarantee the query path's own
  64 MiB runs do not have.

## Consequences

- A full scan on the measured tenant issues about 435 HTTP GETs instead
  of 1,584: at S3 list prices 0.17 USD per 1,000 runs instead of 0.63.
- Every whole read at or under the cap is checksum-verified when the
  object has a stored checksum.
- No timeout or retry changes. A whole read that outlasts one request
  timeout continues through `object_store`'s retry budget instead of
  being split in advance; on a slow link it costs one backoff per cut
  rather than more requests up front.
- ADR-1696 names `S3HttpConfig::max_request_body_bytes` in its rule for
  which reads are checksum-verified. T1 amends that text to the new
  setting's name, and notes that a whole read whose body `object_store`
  continued is verified like an uninterrupted one.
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
| T1 | the whole-read cap setting, default unchanged | ravel-object-store, ravel-server, docs/object-store-contract.md, ADR-1696 amendment | against the adapter's fake endpoint: a `Full` read at or under the cap is one request and its checksum is verified; above it, `ceil(size / cap)` requests; with the cap set to 64 MiB a 40 MiB object is one request; a whole read whose body is cut after N bytes completes through `object_store`'s continuation (one ranged request from byte N), its bytes equal the object, it is checksum-verified and the request tally counts the extra request; a continuation answered with a different ETag fails the read; with the flag unset every figure equals today's; the server flag reaches `S3HttpConfig`, and 0, a value below 1 MiB and a value above the timeout's bound are refused at startup | medium |
| T2 | the A/B re-measure on the 1B tenant | operator | the table above, pre-registered on this issue before the box starts | low |
| T3 | set the default cap to 64 MiB | ravel-object-store, ravel-server, docs | the default-config test of T1 re-pinned to 64 MiB; the compile-time assertion holds | low |

T1's acceptance test must fail against a cap that is ignored (every full
read still split at 8 MiB), against a cap still clamped at 8 MiB, and
against a whole read whose body errors are hidden from `object_store`'s
continuation (a cut body then fails the read).

## Outcome

T3 (issue #5331) set the default of `--s3-max-whole-read-bytes`
(`DEFAULT_MAX_WHOLE_READ_BYTES`, crates/ravel-object-store/src/s3.rs) to
64 MiB, 67,108,864 bytes, on the evidence of T2d, issue #5259 comment
7856828070, pre-registered in comment 7832567208. T2d ran on the 1B
searchbench tenant (395 objects, 13,614,109,271 bytes) on an m8gd.4xlarge in
us-east-1 with binary f15c609a6, eight cold tries per setting in alternating
order, A at 8 MiB and B at 64 MiB; each wall figure is the median over those
eight pooled with T2c's two, ten per setting. Every wall band held, rows were identical in every try, and
both compile-time assertions hold at the new default.

| figure | band | B/A or B against A | source |
|---|---|---|---|
| Q16, cold wall, pooled median | 0.9 to 1.1 | 0.974 | comment 7856828070 |
| Q27, cold wall, pooled median | 0.9 to 1.1 | 1.059 | comment 7856828070 |
| Q74, cold wall, pooled median | 0.9 to 1.1 | 0.991 | comment 7856828070 |
| Q16 and Q27, HTTP GETs per try | 430 to 445 (Q16) | 435 against 1,584 | comment 7856828070 |
| reads counted unverified per try | A's figure less 250 to 298 | 0 against 298 | comment 7856828070 |
| Q16, CPU core-seconds | none set | 0.957 | comment 7856828070 |
| Q27, CPU core-seconds | none set | 0.988 | comment 7856828070 |
| rows, every statement | identical | identical in every try | comment 7856828070 |

Two runs came before it. T2 (comment 7787897685) missed the Q16 wall band at
1.140, before checksum verification was moved to crc-fast (T2b, comment
7788354263; #5291). T2c (comment 7801062469) missed two
wall bands on the fast side at two tries per setting, which is why T2d
pooled ten.

A deployment on links slower than about 38 Mbps per connection sets
`--s3-max-whole-read-bytes` lower, as decision 2 states.
