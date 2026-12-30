# ADR-1696: commit record integrity through store upload checksums verified on read

Status: Accepted (2026-09-16). Issue #1696. No frozen format changes; no
migration class applies.

Amends: none
Amended-by: ADR-0034, ADR-1686, ADR-5259

## Context

A commit record is a bare protobuf. `record::encode` is `encode_to_vec`
(`crates/ravel-commit/src/record.rs:221-223`) and `record::decode` is a prost
decode followed by `validate` (`record.rs:226-230`), which checks lengths, the
`format_version`, timestamp order and hour consistency (`record.rs:180-218`)
and nothing about the bytes themselves. `CommitRecord` has no checksum field
(`proto/ravel/commit.proto:16-45`; its `content_hash` at field 10 digests the
data object, not the record). Compaction records, tombstones and rewrite
records are encoded the same way (`record.rs:266-268`, `:296-298`,
`crates/ravel-commit/src/erasure.rs:501-503`).

Every data object carries its own crc hierarchy: the RSEG trailer crc32c
covers every trailer byte but itself (`docs/segment-format.md:108-121`,
verified at `crates/ravel-segment/src/reader.rs:208-212`), and RLOG and RSPAN
do the same (`crates/ravel-logseg/src/footer.rs:253`,
`crates/ravel-rspan/src/footer.rs:231-240`). The idempotency marker, a Class C
metadata object like the commit record, frames itself with magic, version and
a crc32c (`docs/catalog-and-mvcc.md:648-665`). The commit family is the one
read path whose bytes reach the reader unchecked.

So a flipped bit inside a stored commit record decodes as a valid record. A
flip in `max_event_ts_ns` moves the segment out of a query's range and the
answer is short and error-free. A flip in the first eight bytes of
`content_hash` points `reconstruct_data_key` at nothing. On the write path the
same flip turns a benign `AlreadyExists` retry into `PublishError::SplitBrain`
(`crates/ravel-commit/src/publish.rs:137-146`), which the log flush task
documents as a panic (`crates/ravel-ingest/src/log_shard.rs:874-877`).

The store adapter already has both halves of a transport checksum and uses
neither on the wire by default:

- `publish` computes a CRC32C over the encoded record and passes it in
  `PutOptions` (`publish.rs:94-96`). `S3Store::put` verifies that CRC32C
  against the local buffer only (`preflight_checksum`,
  `crates/ravel-object-store/src/s3.rs:1089-1107`, applied at `:1618`); the
  doc says it "is never itself put on the wire".
- `UploadIntegrity` (`s3.rs:277-294`) can attach a server-verified
  `x-amz-checksum-crc64nvme` or `x-amz-checksum-sha256` through
  `AmazonS3Builder::with_checksum_algorithm` (`s3.rs:805-812`), in which case
  S3 verifies-or-rejects the PUT and stores the checksum with the object. It
  defaults to `Off` (`s3.rs:280-284`, `:536`), no server flag sets it, and
  production always builds the store with `S3HttpConfig::default()` (see the
  2026-09-30 CLI amendment; `services/ravel-server/src/store.rs:409` via
  `with_metrics`, `s3.rs:638-639`).
  With integrity on, multipart is excluded and a payload above the single-PUT
  ceiling is refused loudly (`s3.rs:1628-1646`); for why, and what the
  multipart path could carry, see the 2026-09-30 multipart amendment below.
- The GET path passes `range` and `if_match` only (`get_one`,
  `s3.rs:1453-1470`), asks for no checksum and verifies none. `GetOutcome`
  carries `data`, `etag`, `version`, `total_size` and no checksum
  (`crates/ravel-object-store/src/lib.rs:113-119`).
- `docs/object-store-contract.md:387-442` records why `Off` is the default
  (an endpoint that does not support the header fails every write) and the
  two limits of `object_store` 0.14: no per-request checksum hook, and no way
  to see whether a PUT's checksum was honoured, because `PutResult` exposes
  no response headers. `docs/catalog-and-mvcc.md:989-994` still says wire-level
  verification "is pending".

Issue #1696 proposed framing the record (magic, u16 version, crc32c over the
payload). The commit record is a frozen Class C format (ADR-0066 decision 4):
its evolution is additive protobuf fields, and "a genuinely incompatible
change requires a new record kind under a new key suffix, dual-listed
alongside the old kind until retention tombstones the old records' hour
buckets". A framed record is not an additive field. Every one of the dozens
of production decode sites in `ravel-catalog`, `ravel-maintain`,
`ravel-server` and `ravel-cli` would dual-list two suffixes for as long as any
bucket holds an unframed record, which for a long-retention tenant is years.
The owner's decision is to try the no-format-change path first, and this ADR
records it together with what it does not cover.

## Decision

1. **Every commit-family PUT carries a server-verified checksum.** The
   server, the CLI and the operator build the S3 store with
   `UploadIntegrity::Crc64Nvme` by default, exposed as
   `--s3-upload-integrity {off,crc64nvme,sha256}` on `ravel-server` and the
   matching `ravel-cli` store selection. S3 verifies the digest on receipt and
   rejects a body that does not match, so a record corrupted between the
   adapter's buffer and the store never becomes visible. The local CRC32C
   pre-flight stays as it is; together the two cover caller to buffer and
   buffer to server, as the contract already describes. The setting is
   whole-client, so data objects and control objects get the same coverage;
   commit records are the reason, not the scope.

2. **Every full-object GET asks for the stored checksum and verifies the
   body against it before the bytes reach the caller.** The adapter sends
   `x-amz-checksum-mode: ENABLED` on a full-object GET and, when the response
   carries `x-amz-checksum-crc64nvme` (or `-sha256`), hashes the body it
   received and compares. A mismatch is `StoreError::Corrupted`
   (`lib.rs:401`), the variant the contract already reserves for "checksum or
   range mismatch" (`docs/object-store-contract.md:60`), so no reader needs a
   new error arm. This is the read-time check the ticket asked the record to
   carry, moved from the record's bytes to the transport that stores them.
   `object_store` 0.14 exposes neither the request header nor the response
   header, but the adapter already installs its own HTTP connector below
   `object_store`'s retry loop (`AttemptCountingConnector`, `s3.rs:630-669`),
   which sees both; the verification lives there, as a body wrapper that
   hashes bytes as they stream and fails the stream on mismatch.
   (Narrowed by the 2026-09-27 amendment below: a SHA-256 digest is counted
   unverified rather than verified, the header is sent through a
   configuration switch, and the check runs in the adapter over the body the
   connector's observation belongs to.)

3. **A GET that comes back with no checksum is served and counted, not
   refused.** An endpoint that stores no checksum, or ignores checksum mode,
   returns a body with no `x-amz-checksum-*` header. The adapter returns the
   bytes and increments `ravel_store_get_unverified_total`. Read-time
   integrity for data objects is the crc hierarchy regardless, so serving is
   never a regression; the counter makes an endpoint that silently drops the
   header visible, which the contract says the PUT side cannot detect.
   `ravel-cli store qualify` gains a check that PUTs with a checksum, GETs with
   checksum mode, and reports whether the endpoint echoed it, so the operator
   learns this at qualification rather than from a counter in production.

4. **Ranged GETs are not verified.** S3 returns the whole-object checksum,
   which a range cannot be checked against. Suffix and range reads of data
   objects keep the format's own crc hierarchy as their check, which is what
   they have today. Commit-family records are always read whole
   (`GetRange::Full` at every decode site), so every record read is covered.
   (Corrected by the 2026-09-27 amendment below: MinIO-style endpoints return
   no checksum on a ranged response at all, so the first request of a full
   read is unranged, and a record read is covered only where the endpoint
   stored a checksum this adapter can recompute.)

5. **The semantics oracle verifies on read too.** `MemoryStore` already
   verifies `PutOptions::checksum` on put (`crates/ravel-object-store/src/memory.rs:76-85`);
   it keeps the checksum beside the object and verifies it on a full-object
   get, returning `Corrupted` on mismatch. `FaultStore::CorruptRange`
   (`crates/ravel-object-store/src/fault.rs:125-127`) is the injected fault
   that proves it: the contract suite gains a case that corrupts a stored
   record and asserts the get is refused and the fault counter fired. The
   wrapper backends (`KmsRoutingStore`, `InstrumentedStore`,
   `ScheduledHandle`, `SharedKmsStore`) pass the outcome through. There is no
   filesystem backend to cover (`services/ravel-server/src/config.rs:44-50`
   lists `Memory` and `S3`).

6. **The record layout does not change.** `CommitRecord`, `CompactionRecord`,
   `RetentionTombstone` and `RewriteRecord` keep their bytes, field numbers,
   `format_version` values and key suffixes. No reader gains a second path.
   This is the checksum-coverage review the format-change skill's step 4
   asks for, applied to the commit family, and its answer is that the
   coverage comes from the transport.

```mermaid
flowchart LR
    subgraph writer [writer process]
        W[record::encode] --> PF[CRC32C pre-flight over the buffer]
        PF --> PUT[PUT with x-amz-checksum-crc64nvme]
    end
    PUT -->|verify or reject| S3[(S3: object plus stored checksum)]
    subgraph reader [reader process]
        GET[GET, x-amz-checksum-mode: ENABLED] --> V{body hash equals stored checksum?}
        V -->|yes| D[record::decode]
        V -->|no| C[StoreError::Corrupted]
        V -->|no header| U[serve, count unverified]
    end
    S3 -->|body plus x-amz-checksum-crc64nvme| GET
    PF -. caller to buffer .- PUT
    GET -. server to reader .- V
```

## Rejected alternatives

- **Frame the record: magic, u16 version, crc32c over the payload (the
  ticket's fix).** Not additive under ADR-0066 Class C, so it is a new record
  kind under a new suffix with dual listing at every decode site until the
  last unframed record ages out. It also verifies less than it seems: a crc
  computed over an already-corrupt buffer passes, exactly as the transport
  checksum would, and it covers only the commit family where the transport
  check covers every full-object read. It remains the fallback if a deployment
  must run on an endpoint that stores no checksum and cannot accept unverified
  reads; that is a future ADR with the class C justification this one avoids.

- **Verify the S3 ETag as an MD5 of the body.** Free on every GET, and wrong
  under SSE-KMS (ADR-0062 routes tenants through KMS keys, and a KMS-encrypted
  object's ETag is not its MD5) and for any multipart object. A check that is
  silently void for exactly the deployments that care about integrity is not
  a check.

- **Keep `UploadIntegrity::Off` as the default and make the read-side check
  opt-in.** Leaves the ticket unfixed for every deployment that does not opt
  in, which today is all of them. The reason `Off` was chosen, an endpoint
  that rejects the header, fails the first PUT loudly; the operator sets
  `off` and is where they are today. The default should be the one that
  covers the record.

- **Refuse a GET whose response carries no checksum.** Fails closed against
  every endpoint that stores no checksum, including any object written before
  this change under `Off`, which is every existing object in every existing
  bucket. Serving and counting is the only default that does not make an
  upgrade an outage; a strict mode can follow once the counter shows it would
  be quiet.

- **Have each reader re-hash and compare instead of the adapter.** Puts the
  same loop at forty call sites and needs the response header they cannot
  see. The adapter's connector is the one place that sees the header and the
  body together.

## Consequences

- A flipped bit inside a stored commit record, or in transit either way, is a
  typed `StoreError::Corrupted` at the GET, before decode, at every reader:
  catalog fold and resolve, maintenance, scrub, the publish-time
  `AlreadyExists` comparison, and `ravel-cli` inspection. The `SplitBrain`
  path in `publish.rs:137-146` no longer fires on a corrupt stored record; the
  flush sees a store error and retries or sheds instead of panicking.
- What is still not covered: a corruption of the buffer before either
  checksum is computed (memory corruption in the writer, invisible to framing
  too); ranged reads, which keep the format crc hierarchy; an endpoint that
  recomputes a checksum on read instead of returning the one stored at
  upload, which verifies nothing and cannot be distinguished from an honest
  echo; and semantic errors, since a wrong value the writer meant to write is
  not corruption. Objects written under `Off` before this change carry no
  stored checksum unless the endpoint computed one on its own; their reads
  count as unverified until retention or a rewrite replaces them, and
  `ravel_store_get_unverified_total` shows that tail draining.
- For an operator: the S3 store now attaches a CRC64-NVME checksum on every
  PUT. An endpoint that rejects the header fails at the first startup write;
  the remedy is `--s3-upload-integrity off`, with the consequence that
  commit records are again unverified. Compose files, the operator's
  rendered flags, and the metricsbench and ClickBench launchers are updated
  in the same change where their endpoints need `off`. With integrity on, an
  `Overwrite` larger than the single-PUT ceiling is refused rather than sent
  as multipart (`s3.rs:1641-1646`); no Ravel object approaches that size.
- `docs/object-store-contract.md` "Upload checksums" and
  `docs/catalog-and-mvcc.md:989-994` are updated: the default is on, GETs
  verify, and the "wire-level verification is pending" sentence goes.
- `crates/ravel-query/src/cache_correctness.rs:1456-1458` notes that the RSPAN
  read path verifies no content hash on read; that is a data-object
  observation outside this ADR and is reported, not changed.
- Follow-up tasks:
  1. `ravel-object-store`: read-side verification in the S3 connector, the
     unverified counter, `MemoryStore` get-side verification, and the
     contract-suite case with `FaultStore::CorruptRange` asserting the fault
     counter. The `s3_http_faults` harness gains a case that flips a byte in
     the mocked GET body and asserts `Corrupted`.
  2. `ravel-server`, `ravel-cli`, `ravel-operator`: the
     `--s3-upload-integrity` flag with `crc64nvme` as the default, and the
     `store qualify` echo check.
  3. `ravel-commit`: the acceptance test from the ticket, restated for this
     mechanism: publish a record on a `MemoryStore`, flip one byte of the
     stored object, and assert the read is `Corrupted`; assert that the
     current tree returns a decoded record with the wrong `max_event_ts_ns`.
  4. Scrub: count a `Corrupted` commit-record GET as a checksum mismatch
     (retired, see the scrub-counter amendment below) instead of "decode
     failed; skipping" (`services/ravel-server/src/scrub.rs`).
  5. Docs: the two contract documents above, the flags reference, and the
     operations guide's S3 endpoint section.

## Amendment (2026-09-27, #1696): checksums come only from unranged responses

<!-- amendment-applies: sections="Decision" pointer="2026-09-27 amendment" -->
<!-- amendment-supersedes: phrase="so every record read is covered" pointer="2026-09-27 amendment" -->

Decision 4's premise, that S3 returns the whole-object checksum on a range
read and only the comparison is impossible, does not hold for the endpoints
this repository runs against. MinIO's GET and HEAD handlers attach
`x-amz-checksum-*` only when checksum mode is enabled and no `Range` header is
present, and RustFS, which derives from MinIO, does the same. The first
implementation issued every `GetRange::Full` read as `Range: bytes=0-(chunk-1)`
to keep one request inside the request timeout, so on a real endpoint no read
was ever verified and every one was counted unverified. Decision 2 also names
SHA-256 as a verified digest, and no SHA-2 implementation is a workspace
dependency. What the adapter does instead:

- **Checksums are read only from unranged responses.** A ranged response
  carries none, and the adapter does not look for one.
- **The first request of a full-object read is unranged.** Its body is read up
  to `S3HttpConfig::max_request_body_bytes` (since replaced by a setting: see
  the 2026-12-16 amendment below) and the rest of the response is
  dropped unread, so the per-request memory and timeout bound is the one the
  ranged first request had. No HEAD precedes it, so a commit record read stays
  exactly one store request.
- **An object above one request body is counted unverified.** Its first body
  is cut at the bound and the remainder fetched with ranged requests, and no
  single response covers the object the stored checksum was computed over.
  Every commit-family record is far below the bound.
- **A SHA-256 stored checksum is counted unverified,** as a composite multipart
  digest already was. `--s3-upload-integrity sha256` (follow-up task 2) then
  gives server-side verification on PUT and none on read.
- **The checksum-mode header is sent on every request `object_store` signs
  default headers onto, with a configuration switch.** That is every request but
  a LIST; a LIST carries no such header, because `object_store` does not sign
  default headers onto it and an unsigned `x-amz-*` header is refused with 403.
  `S3HttpConfig::request_stored_checksum` (default on) stops sending it, and a
  store with it off counts every full-object read unverified. The server flag
  for it belongs to follow-up task 2.

Two smaller corrections to the same decisions. The verification is not a
streaming body wrapper in the connector: the connector records the response's
checksum header, and the adapter recomputes the digest over the body it read
before returning it. And the count decision 3 names
`ravel_store_get_unverified_total` is on `StoreMetricsSnapshot::get_unverified`
and `S3Store::get_unverified`; `ravel-server` does not export it at `/metrics`
until follow-up task 2 (it now does; see the 2026-09-30 export amendment).

The RustFS contract lane now asserts the premise directly: a `Crc64Nvme` PUT
read back whole moves the unverified count by exactly 0.

## Amendment (2026-09-30): the unverified-read counter is exported

<!-- amendment-applies: sections="Amendment (2026-09-27, #1696): checksums come only from unranged responses" pointer="2026-09-30 export amendment" -->
<!-- amendment-supersedes: phrase="does not export it at `/metrics`" pointer="2026-09-30 export amendment" -->

`ravel-server` now renders `ravel_store_get_unverified_total` at `/metrics`, a
counter labelled `mode` and nothing else, read from the same
`StoreMetricsSnapshot` as the per-operation `ravel_store_*` families. The
`/metrics` export the 2026-09-27 amendment assigned to follow-up task 2 is
done; the `S3HttpConfig::request_stored_checksum` flag it also assigned there
is not.
(It now is: see the 2026-09-30 flag amendment below.)

## Amendment (2026-09-30): the server flags for upload integrity and the checksum request

<!-- amendment-applies: sections="Amendment (2026-09-30): the unverified-read counter is exported" pointer="2026-09-30 flag amendment" -->
<!-- amendment-supersedes: phrase="flag it also assigned there is not" pointer="2026-09-30 flag amendment" -->

`ravel-server` now builds its S3 store from two flags instead of
`S3HttpConfig::default()`:

- `--s3-upload-integrity {off,crc64nvme,sha256}` (`RAVEL_S3_UPLOAD_INTEGRITY`),
  default `crc64nvme`, sets `S3HttpConfig::upload_integrity`. The library
  default stays `Off`; the server's flag carries the default decision 1 asks
  for.
- `--s3-request-stored-checksum` (`RAVEL_S3_REQUEST_STORED_CHECKSUM`), default
  `true`, written `--s3-request-stored-checksum=false` to turn it off, sets
  `S3HttpConfig::request_stored_checksum`. This is the flag the 2026-09-27
  amendment assigned to follow-up task 2.

Both are ignored under `--store memory`, as every other `--s3-*` flag is. The
operator exposes them as `spec.storage.s3.uploadIntegrity` and
`spec.storage.s3.requestStoredChecksum`, renders each only when it differs
from the server default, and builds its own S3 client from them. The
`ravel-cli` half of follow-up task 2 (its store selection and the
`store qualify` echo check) is not part of this change.

The compose, Kubernetes and demo launchers run RustFS or floci; the disaster
recovery scripts and the ClickBench runbook can target AWS S3, which accepts
CRC64-NVME. The RustFS contract
lane PUTs with `Crc64Nvme` and reads the stored checksum back, so the RustFS
launchers keep the default. No test in this repository PUTs to floci with an
upload checksum, so `scripts/kind-up.sh` sets `uploadIntegrity: off` for its
floci backend rather than run an untested default; it is the only launcher
that sets `off`. (No longer: see the RustFS-only fake S3 amendment below.) The store qualification Job the operator runs does not
exercise the upload checksum, so a passing qualification says nothing about
whether the endpoint accepts the header.
(It now does: see the 2026-09-30 CLI amendment below.)

## Amendment (2026-09-30): the CLI flags and the qualification Job carry the checksum settings

<!-- amendment-applies: sections="Context|Amendment (2026-09-30): the server flags for upload integrity and the checksum request" pointer="2026-09-30 CLI amendment" -->
<!-- amendment-supersedes: phrase="production always builds the store with" pointer="2026-09-30 CLI amendment" -->
<!-- amendment-supersedes: phrase="whether the endpoint accepts the header" pointer="2026-09-30 CLI amendment" -->

`ravel-cli` now takes the same two options as `ravel-server`, with the same
names, environment variables and defaults: `--s3-upload-integrity`
(`RAVEL_S3_UPLOAD_INTEGRITY`, default `crc64nvme`) and
`--s3-request-stored-checksum` (`RAVEL_S3_REQUEST_STORED_CHECKSUM`, default
`true`). Neither binary builds its primary production store with
`S3HttpConfig::default()` any more. Two kinds of S3 store still do: the
per-tenant stores `--tenant-kms-config` routes to
(`crates/ravel-object-store/src/kms_routing.rs`, through
`S3Store::with_metrics`; issue #2224; see the KMS-routed stores amendment
below, which changes this), and the read-only external Parquet
profile stores (`crates/ravel-object-store/src/external.rs`, through
`S3Store::new`), which `ravel-cli` reaches from `parquet_grant.rs` and
`ravel-sql` from its Parquet reads. The `request_stored_checksum` flag the
2026-09-27 amendment assigned to follow-up task 2 now exists on both.

`ravel-cli store qualify` builds its store with those options, so every
conformance-suite PUT carries the selected checksum, and under `crc64nvme`
with the stored checksum requested it runs decision 3's echo check: a probe
PUT under `sys/qualify/`, read back whole, then deleted. A rejected PUT fails
qualification. The operator's qualification Job always
sets both environment variables from `spec.storage.s3.uploadIntegrity` and
`spec.storage.s3.requestStoredChecksum`, unlike the server flags, which are
rendered only away from the default, and both fields are inputs to the
qualification hash, so editing either re-runs the Job. A passing
qualification now shows the endpoint accepted the configured upload checksum.

## Amendment (2026-09-30, #2227): why multipart stays excluded under upload integrity

<!-- amendment-applies: sections="Context" pointer="2026-09-30 multipart amendment" -->

The adapter's own comments gave the exclusion a reason that is false: that
multipart parts cannot carry a server-verified checksum. With a checksum
algorithm set on the client, `object_store` 0.14.1's `create_multipart`
sends `x-amz-checksum-algorithm`, and `put_part` sends each part through
`PutRequest::with_payload`, which attaches `x-amz-checksum-crc64nvme` or
`x-amz-checksum-sha256` whenever `config.checksum` is set. The algorithm is
set for the whole client, so the explicit `put_multipart` path already sends
those part checksums whenever integrity is on. `object_store` sends no
`x-amz-checksum-type`, so what the endpoint records for the completed object
is its default type for the algorithm: on AWS, a full-object checksum for
CRC64-NVME and a composite one for SHA-256.

The exclusion stands, with a true reason: a single PUT is one billed request
where multipart costs parts + 2, and the whole object gets one checksum over
its bytes as sent. No real endpoint has been checked to verify the part
checksums, so switching large overwrites to multipart under integrity is a
later change that needs that real-endpoint check first. The refusal of a
payload above the single-PUT ceiling is unchanged; its error text no longer
claims multipart carries no checksum. The Context's `s3.rs:1628-1646` cite
for the exclusion and the refusal is stale: the exclusion is now at
`s3.rs:2363-2368` and the refusal at `s3.rs:2377-2384`.

## Amendment (2026-10-01): KMS-routed stores carry the checksum settings

<!-- amendment-applies: sections="Amendment (2026-09-30): the CLI flags and the qualification Job carry the checksum settings" pointer="KMS-routed stores amendment" -->

The previous amendment listed the per-tenant stores `--tenant-kms-config`
routes to as still built with `S3HttpConfig::default()`. They no longer are:
`KmsRoutingStore::new` takes the `S3HttpConfig` the default store was built
with and builds each tenant store through
`S3Store::with_http_config_and_metrics`, so a routed tenant write attaches
the same upload checksum and sends the same stored-checksum request as every
other write. The read-only external Parquet profile stores are the one kind
of S3 store still built with the default config.

## Amendment (2026-10-03, #1696): the scrub-counter amendment retires follow-up task 4

<!-- amendment-applies: sections="Consequences" pointer="scrub-counter amendment" -->
<!-- amendment-supersedes: phrase="count a `Corrupted` commit-record GET as a checksum mismatch" pointer="scrub-counter amendment" -->

Follow-up task 4 is retired and will not be done. ADR-1686's 2026-09-26
amendment ("the tick is sized by entries and requests against a
retention-capped deadline", in
`docs/adrs/1686-scrub-resume-with-a-start-after-marker.md`) decided the
opposite on purpose: a commit-record GET that fails with an error retrying
cannot clear, `Corrupted` included, is counted once on
`ravel_scrub_unreadable_total{signal, level, reason}` with
`reason="permanent"` (`reason="access_denied"` for `AccessDenied`), and not
on `ravel_scrub_checksum_mismatch_total`, which counts only bytes that were
read and did not verify.

The code follows ADR-1686. `UnreadableReason::of` in
`crates/ravel-maintain/src/scrub.rs` maps `AccessDenied` to `AccessDenied`
and every other kind, `Corrupted` among them, to `Permanent`, and the module
documentation of `services/ravel-server/src/scrub.rs` states the same split.
A store-checksum failure therefore surfaces in scrub as an unreadable record,
not as a "decode failed; skipping" log line and not as a checksum mismatch.
ADR-1686's amendment is the governing text for how scrub counts it.

## Amendment (2026-12-16, #5259): the read bound is a setting, and a continued read is verified

<!-- amendment-applies: sections="Amendment (2026-09-27, #1696): checksums come only from unranged responses" pointer="2026-12-16 amendment" -->
<!-- amendment-supersedes: phrase="`S3HttpConfig::max_request_body_bytes`" pointer="2026-12-16 amendment" -->

ADR-5259 decision 2 renames the bound the 2026-09-27 amendment rests on and
makes it a setting. Decision 1 changes nothing in the adapter; the second
paragraph below records what it relies on.

**The bound.** `S3HttpConfig::max_request_body_bytes`, a value derived from
the request timeout, no longer exists. The body of a full-object read's
unranged first request is read up to the setting
`S3HttpConfig::max_whole_read_bytes`, as
`S3HttpConfig::effective_max_whole_read_bytes` clamps it: 8 MiB by default
(64 MiB since the 64 MiB default amendment below),
which is the value the derived bound had at the default timeout, and set on
`ravel-server` with `--s3-max-whole-read-bytes`. Wherever the 2026-09-27
amendment says "the bound", read that setting: an object at or under it is
served by one unranged response and verified, and an object above it is cut
there, finished with ranged requests and counted unverified. That amendment's
"the per-request memory and timeout bound is the one the ranged first request
had" described the derived bound and does not describe the setting, whose
relation to the request timeout is the upper limit `ravel-server` refuses a
value above (docs/object-store-contract.md, "HTTP client timeouts (S3
adapter)").

**A continued read.** `object_store` continues a GET body that fails after its
response headers: it re-requests the bytes not received with a ranged request
and splices them on (docs/object-store-contract.md, same section). So "a
commit record read stays exactly one store request" counts the requests the
adapter issues. A read whose body fails is that request plus one HTTP request
per continuation.

A whole read of an object at or under the setting whose body `object_store`
continued is verified like an uninterrupted one. The stored checksum is read
from the unranged first response, as before, and recomputed over the body
`object_store` reassembled; a mismatch is `Corrupted`. A continuation is a
ranged response and no checksum is looked for on it. A read split at the
setting is counted unverified, continued or not. The tests are
`a_whole_read_whose_body_is_cut_is_continued_by_object_store_and_verified`,
`a_continued_whole_read_with_a_corrupt_tail_is_refused` and
`a_split_read_continues_the_request_whose_body_was_cut` in
`crates/ravel-object-store/tests/s3_http_faults.rs`.

## Amendment (2026-12-16, #5287): the RustFS-only fake S3 amendment

<!-- amendment-applies: sections="Amendment (2026-09-30): the server flags for upload integrity and the checksum request" pointer="RustFS-only fake S3 amendment" -->

The kind environment no longer runs floci (ADR-0034, the RustFS-only fake S3
amendment). `scripts/kind-up.sh` deploys RustFS only and sets
`uploadIntegrity: "crc64nvme"`, the server default, so no launcher in this
repository sets `off`.

## Amendment (2026-12-19, #5331): the 64 MiB default amendment

<!-- amendment-applies: sections="Amendment (2026-12-16, #5259): the read bound is a setting, and a continued read is verified" pointer="64 MiB default amendment" -->
<!-- amendment-supersedes: phrase="8 MiB by default" pointer="64 MiB default amendment" -->

ADR-5259 task T3 sets the default of `S3HttpConfig::max_whole_read_bytes` to
64 MiB (67,108,864 bytes, `DEFAULT_MAX_WHOLE_READ_BYTES` in
`crates/ravel-object-store/src/s3.rs`), on the A/B ADR-5259's Outcome section
records. Where the 2026-12-16 amendment gives the default as 8 MiB, read
64 MiB: at the default, a full-object read of an object up to 64 MiB is served
by one unranged response and verified against its stored checksum, and only
an object above 64 MiB is split and counted unverified. 64 MiB is under the
67,200,000-byte upper limit at the default 20 s request timeout, so the
adapter uses it unclamped. A deployment that sets
`--s3-max-whole-read-bytes 8388608` keeps the earlier behaviour exactly.

