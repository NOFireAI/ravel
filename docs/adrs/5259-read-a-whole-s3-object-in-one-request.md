# ADR-5259: Read a whole S3 object in one request

Status: Accepted (2026-12-16). Epic #5259. The number is the epic issue
number. This ADR changes no persistent format and no query answer. It
changes how many HTTP requests the S3 adapter issues for a whole-object
read, and adds a stall timeout to its HTTP client.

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
```

### 1. A stall timeout on the S3 client

`S3HttpConfig` gains `read_timeout`, default 10 s, installed with
`ClientOptions::with_read_timeout` on the data-plane client and with
reqwest's `read_timeout` on the client the adapter builds for listing
(s3.rs:882 and :907). A connection that delivers no byte for 10 s fails
that attempt, which `object_store`'s retry loop retries as it retries a
timeout today. The total `request_timeout` stays 20 s.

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
lowers the cap with the flag. The compile-time assertion is rewritten to
check the default cap against the default timeout at that stated rate.

### 3. The default moves only after a measured A/B

T1 ships the flag with the default at today's value (8 MiB), so it
changes nothing by itself. T2 measures the same binary with the flag at
8 MiB and at 64 MiB on the 1B tenant, against the bands below. T3 sets
the default to 64 MiB only if the bands hold.

### 4. What does not change

Caller-sized ranges, suffix reads, GCS, Azure, pinned reads (each request
still carries the pin), the multipart part size, PUT and LIST behaviour
apart from the stall timeout, and every per-query figure's meaning.

## Rejected alternatives

- **Have the logs fetcher read whole objects as one caller-sized range.**
  It moves a store-level request rule into the query crate, applies to one
  caller only, and loses checksum verification, which needs an unranged
  whole response.
- **Raise the total request timeout.** It lengthens every operation's
  worst case, PUT and conditional writes included, to make room for GETs.
  The stall timeout catches a dead connection sooner than today without
  doing that.
- **Try one request and fall back to the split on a timeout.** It needs a
  retry layer above `object_store`'s own, and a timeout on a slow link
  would then cost one wasted long request before the split.
- **Keep the split.** The requests it adds are 72% of a full scan's GETs
  on the measured tenant, and they buy a guarantee the query path's own
  64 MiB runs do not have.

## Consequences

- A full scan on the measured tenant issues about 435 HTTP GETs instead
  of 1,584: at S3 list prices 0.17 USD per 1,000 runs instead of 0.63.
- Every whole read at or under the cap is checksum-verified when the
  object has a stored checksum.
- A stalled connection fails after 10 s of silence instead of at the 20 s
  total timeout.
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
| T1 | the stall timeout and the whole-read cap setting, default unchanged | ravel-object-store, ravel-server, docs/object-store-contract.md | against the adapter's fake endpoint: a `Full` read at or under the cap is one request and its checksum is verified; above it, `ceil(size / cap)` requests; a body that stops for longer than the read timeout fails the attempt and the retry succeeds; with the flag unset every figure equals today's; the server flag reaches `S3HttpConfig` | medium |
| T2 | the A/B re-measure on the 1B tenant | operator | the table above, pre-registered on this issue before the box starts | low |
| T3 | set the default cap to 64 MiB | ravel-object-store, ravel-server, docs | the default-config test of T1 re-pinned to 64 MiB; the compile-time assertion holds | low |

T1's acceptance test must fail against a cap that is ignored (every full
read still split at 8 MiB) and against a read timeout that is set on one
of the two clients only.
