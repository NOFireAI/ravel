# Configuration (day 0)

Choose how a deployment stores, authenticates and limits its data before you
start a process for the first time. You can change some of these choices with
a restart (cache sizes, admission limits). Others are permanent for the
lifetime of a bucket (the tenant hash scheme, a tenant's shard count), and
each section says which.

This page tells you how to choose a value. For the name, the environment
variable and the default of every flag, see
[the generated server flag reference](../../reference/ravel-server-flags.md)
and [the generated CLI flag reference](../../reference/ravel-cli-flags.md).

| Task | Section |
|---|---|
| Choose which jobs a process runs | [Process modes](#process-modes) |
| Choose a store and its credentials | [Storage backend and credentials](#storage-backend-and-credentials), [Choosing a credential source](#choosing-a-credential-source), [Google Cloud Storage](#google-cloud-storage), [Azure Blob Storage](#azure-blob-storage) |
| Scope a credential to one job | [Storage credential roles](#storage-credential-roles) |
| Encrypt objects with a KMS key | [Encrypting objects with SSE-KMS](#encrypting-objects-with-sse-kms) |
| Add tenants and tokens | [Tenancy setup](#tenancy-setup), [Token file](#token-file), [Production authentication](#production-authentication) |
| Choose the tenant hash scheme (permanent) | [Tenant hash scheme](#tenant-hash-scheme) |
| Fix a tenant's shard count (permanent) | [Durable shard count](#durable-shard-count) |
| Set retention and audit retention | [Retention and garbage-collection configuration](#retention-and-garbage-collection-configuration), [Age-based retention](#age-based-retention), [audit guide](../audit.md) |
| Choose what an acknowledged write survives | [Acknowledgement mode](#acknowledgement-mode), [Limit what a crash loses](#limit-what-a-crash-loses) |
| Cap a tenant's ingest | [Admission limits](#admission-limits) |
| Size memory, caches and spill | [Read cache tiers](#read-cache-tiers), [SQL spill](#sql-spill), [Compaction scratch](#compaction-scratch), [Process memory budget](#process-memory-budget) |
| Tune log reads and query limits | [Logs fetch policy and store cost profile](#logs-fetch-policy-and-store-cost-profile), [Indexed fields and typed attribute columns](#indexed-fields-and-typed-attribute-columns), [Per-query budgets](#per-query-budgets) |

## Process modes

`--mode` decides which jobs a process runs. A deployment that lacks a mode
lacks the work of that mode, and nothing reports the gap.

| Mode | Runs |
|---|---|
| `all` | Ingest (OTLP and Remote Write), the query API, the catalog fold, alert evaluation, and the maintenance loop: compaction, retention, the sweeper and the at-rest scrubber. `--disable-maintenance` turns the maintenance loop off. While it runs, the process needs a backend that reports the `multipart` capability. |
| `gateway` | Ingest. No scheduled catalog fold. |
| `query` | The query API, alert evaluation, and the on-demand fold route. No scheduled catalog fold. |
| `maintain` | Compaction, retention, the sweeper, the at-rest scrubber, and the catalog fold over the tenants it owns. No ingest, no query API. It still binds `--listen-http` for liveness, and it needs a backend that reports the `multipart` capability. |

- The scheduled catalog fold runs in `maintain` and `all`. A `maintain` fleet
  divides it across replicas by ownership.
- The maintenance loop runs in `maintain`, and in `all` unless
  `--disable-maintenance` is set. `--maintain-key-file` is required in
  `maintain` and optional in `all`; without it an `all` process maintains
  every unit itself under a key it generates at startup (see
  [Maintenance](maintenance.md#running-the-maintenance-loop)).
- A deployment of `all --disable-maintenance` processes alone folds its
  catalog. It never compacts, never applies retention and deletes no durable
  data. Its one delete is the admission reconcile's reap of dead ingest
  processes' admission snapshots.
- A deployment of `gateway` and `query` processes alone folds nothing on a
  timer.

Every mode also accepts `--admin-listener <addr>`, unset by default. It binds
one more HTTP listener that serves the cluster status route and nothing else,
and it takes no credential. Read
[the admin listener](deployment.md#the-admin-listener) before you choose the
address.

Read [Maintenance](maintenance.md) before you decide that you do not need a
process that runs maintenance.

## Storage backend and credentials

`--store s3`, `--store gcs` and `--store azure` are the durable stores: an
S3-compatible bucket, a Google Cloud Storage bucket (see
[Google Cloud Storage](#google-cloud-storage)), or an Azure Blob Storage
container (see [Azure Blob Storage](#azure-blob-storage)). `--store memory` is an
in-process store for tests and local experiments, and nothing in it survives
process exit.

Ravel reads the `RAVEL_S3_*` environment variables and their matching flags,
and nothing else. It does not use the AWS credential chain (profiles,
`AWS_ACCESS_KEY_ID`, `~/.aws/config`). `force_path_style` is not configurable:
the client always uses path-style addressing.

RustFS, for local development (a loopback endpoint, so it needs no
`--s3-allow-http`):

```sh
--store s3 --s3-endpoint http://127.0.0.1:9000 --s3-bucket ravel-dev \
--s3-access-key ravel --s3-secret-key ravel-dev-secret
```

AWS S3, with a static key pair. Omit `--s3-endpoint` to select real S3:

```sh
--store s3 --s3-bucket my-ravel-bucket --s3-region us-west-2 \
--s3-access-key AKIA... --s3-secret-key ...
```

A `--store s3` process with no bucket or no credentials fails at startup with
an error that names the missing one.

### Plaintext endpoints

The client uses TLS for an `https://` endpoint and for real AWS S3 with no
endpoint. Those never fall back to plaintext, so a redirect or a misconfigured
proxy cannot downgrade the connection. The client speaks plaintext HTTP only
when `--s3-endpoint` itself says `http://`.

A plaintext endpoint puts every object that the process writes and reads on
the network in the clear, with the credentials that sign those requests. So
startup refuses an `http://` endpoint whose host is not loopback unless
`--s3-allow-http` (`RAVEL_S3_ALLOW_HTTP`) is set. The refusal names the flag.

| Endpoint | Result |
|---|---|
| `http://127.0.0.1:9000`, `http://localhost:9000`, `http://[::1]:9000` | Allowed with no flag. The traffic never leaves the host. |
| `http://rustfs:9000`, `http://rustfs.ravel-system.svc:9000`, or any other name or address on the network | Refused unless the flag is passed. |
| `https://...` | Unaffected. The flag does nothing. |
| `rustfs:9000`, or any endpoint written with no scheme | Refused at startup. `--s3-allow-http` does not accept it. |

- A container or a pod reaches its object store over the network, never over
  loopback. So a plaintext in-cluster RustFS needs the flag, although
  the traffic stays inside the cluster.
- An endpoint that begins with neither `https://` nor `http://` is not a
  usable URL. The refusal quotes the endpoint as it was written and asks for
  the scheme. The flag chooses between TLS and plaintext, and an endpoint with
  no scheme asked for neither.
- The scheme is matched without regard to case, so `HTTPS://rustfs:9000` is an
  `https` endpoint.

`ravel-cli` ships in the server image and applies the same rule, with the
same `--s3-allow-http` flag and `RAVEL_S3_ALLOW_HTTP` variable.

Under the Kubernetes operator, set `spec.storage.s3.allowHttp` on the
`RavelCluster` (default `false`). The operator renders the flag into the
arguments of every server container. It also renders
`RAVEL_S3_ALLOW_HTTP=true` into the store-qualification Job, which runs
`ravel-cli store qualify` before any server pod exists. So a cluster with a
plaintext in-cluster endpoint needs `allowHttp: true` for qualification to
run.

Terminate TLS at the object store in preference to the flag. The flag is for
a development backend that speaks no TLS. It is not for a production backend
whose certificate is inconvenient.

### Upload and read checksums

By default every PUT carries a CRC64-NVME checksum
(`x-amz-checksum-crc64nvme`), and every full-object read is verified against
the stored checksum.

On a write:

- The default also applies to PUTs from the per-tenant stores that
  `--tenant-kms-config` routes to.
- An object of any size up to S3's 5 GiB single-request limit is sent as one
  checksummed PUT, not in parts.
- The endpoint verifies the body against the checksum and rejects a PUT whose
  bytes changed on the way. So a corrupted object never becomes visible.
- The endpoint stores the checksum with the object.

On a read:

- Every request except a LIST asks the endpoint to return the stored checksum
  (`x-amz-checksum-mode: ENABLED`).
- A full-object read is verified against the stored checksum before the bytes
  are used. A mismatch is an error, not a wrong answer.
- This is the only check that a commit record gets. A commit record is a bare
  protobuf with no checksum of its own.

Two flags change the defaults:

| Flag | Environment variable | Values |
|---|---|---|
| `--s3-upload-integrity` | `RAVEL_S3_UPLOAD_INTEGRITY` | `crc64nvme` (the default), `sha256`, or `off` |
| `--s3-request-stored-checksum` | `RAVEL_S3_REQUEST_STORED_CHECKSUM` | `true` (the default) or `false`, written `--s3-request-stored-checksum=false` |

- With `sha256`, the endpoint verifies on upload only. Ravel cannot recompute
  it on read, so a read of an object stored with it counts as unverified.
- With `--s3-request-stored-checksum=false`, no request asks for the stored
  checksum. Every full-object read is served unverified and counted.
- Both flags are ignored under `--store memory`.
- The per-tenant stores that `--tenant-kms-config` routes to apply both flags
  as the default store does.

AWS S3 and RustFS accept both headers. For an endpoint that does not:

| The endpoint rejects | Result | Remedy |
|---|---|---|
| The upload checksum header | Every PUT fails with the endpoint's error. Startup writes nothing to an existing bucket, so the process can report ready first and fail at its first flush. | `--s3-upload-integrity off`. Every object that the process writes, commit records included, then has no transport checksum to verify against. |
| The checksum-mode request header | | `--s3-request-stored-checksum=false` |

A read that finds no stored checksum that it can check is served, never
refused. It is counted in `ravel_store_get_unverified_total` (see
[Observability](../observability.md)). The counter moves in three cases:

- Objects written before upload checksums were on carry none. The counter
  moves on an upgraded bucket until retention or a rewrite replaces them.
- An object larger than the whole-read cap (`--s3-max-whole-read-bytes`,
  64 MiB by default) is read in several responses, and none covers the whole
  object. So every whole read of such an object is counted. Scrub,
  compaction and quarantine read data objects whole, so on an honest endpoint
  the counter keeps growing with each read of an object above the cap.
- The endpoint returns no stored checksum. The counter does not separate this
  case from the large-object case. A count that grows while no scrub,
  compaction or quarantine pass is reading, on a bucket written with
  `crc64nvme`, points at the endpoint.

Under the Kubernetes operator the same two settings are
`spec.storage.s3.uploadIntegrity` and `spec.storage.s3.requestStoredChecksum`
on the `RavelCluster`. They also govern the operator's own S3 client.
`ravel-cli` takes the same two options with the same defaults. See
[Upload checksums](#upload-checksums).

### Choosing a credential source

`--s3-auth` selects where the credentials come from.

| Value | Source | Required |
|---|---|---|
| `static` (the default) | The access key and secret key from the flags or the environment. | Both keys. |
| `instance-role` | Short-lived credentials from the EC2 instance metadata service. Nothing static is stored on the instance, in the environment, or in logs. | Only `--s3-bucket`. |

Under `instance-role`:

- Any of `--s3-access-key`, `--s3-secret-key`, `--s3-session-token` or
  `--s3-credentials-file` is a startup error that names the conflict. No
  precedence rule applies. An exported `RAVEL_S3_ACCESS_KEY` counts.
- The first credential fetch happens at startup. So a misconfigured instance
  role fails to start, and does not fail on its first request.

On EC2, attach the instance role and start with no credential flags:

```sh
ravel-server --store s3 --s3-bucket my-bucket --s3-region us-east-1 \
  --s3-auth instance-role
```

Under `static`, two further sources serve credentials that rotate:

- `--s3-session-token` pairs a temporary token with the key and secret, for
  credentials that a token service issues.
- `--s3-credentials-file` names a JSON file of `access_key_id`,
  `secret_access_key` and an optional `session_token`. An external process
  rewrites the file on disk.
  - The file wins over the inline flags, including the session token.
  - It is read once at startup, so an unreadable or malformed file fails
    startup.
  - After startup it is re-read on the request path only when its
    modification time changes.
  - A parse failure during a rotation keeps serving the last good credential,
    with a rate-limited warning.

### Store options in ravel-cli

`ravel-cli` accepts the same store flags and environment variables, including
`--s3-auth`. It has one gap: it has no `--s3-kms-key` and never sets a key id
on its writes.

With `--store` unset, `ravel-cli` uses `memory` and reports it. Every
`ravel-cli` command that walks tenant data opens its report with the store
that it resolved:

```
store: memory (default)
store: memory
store: s3
```

On the defaulted memory store only, a walk that reaches no data is refused.
It is not reported as a healthy zero:

```
--store defaulted to memory, which holds no data for tenant "clickbench";
maintain compact-tenant found no objects there and would have reported a
healthy zero-work result. Pass --store s3 (with RAVEL_S3_BUCKET and its
credentials) to run against the real bucket, or load data first.
```

An explicit `--store memory` keeps the zero-count report.

### Upload checksums

`ravel-cli --store s3` takes `--s3-upload-integrity` and
`--s3-request-stored-checksum`, with the same environment variables, values,
defaults and remedies as the server (see
[Upload and read checksums](#upload-and-read-checksums)). `sha256` attaches
`x-amz-checksum-sha256`. Two details differ:

- With a checksum on, an overwrite above S3's 5 GiB single-request limit is
  refused, and the refusal names `off` as the remedy. No `ravel-cli` write
  comes near that size.
- A whole-object read is checked against a returned CRC-64/NVME or CRC-32C
  checksum before its bytes are used, and a mismatch is an error. A read that
  returns no checksum, or a SHA-256 one, is served unverified.

`ravel-cli store qualify` reports whether the endpoint returns the stored
checksum. See [qualify the store](deployment.md#qualify-the-store).

### Google Cloud Storage

`ravel-server --store gcs --gcs-bucket <bucket>` keeps every object in a GCS
bucket. `--gcs-bucket` (`RAVEL_GCS_BUCKET`) is required under
`--store gcs`, and refused under any other store.

```sh
ravel-server --store gcs --gcs-bucket my-ravel-bucket ...
```

Credentials are Application Default Credentials, and no Ravel flag carries
one:

- On GKE, use Workload Identity. Bind the server's Kubernetes service account
  to a Google service account that can read, write, list and delete objects in
  the bucket (for example `roles/storage.objectUser` on the bucket). The pod
  needs no key file and no secret.
- On a Compute Engine VM, the metadata server provides the VM's service
  account.
- Elsewhere, `GOOGLE_APPLICATION_CREDENTIALS` names a service-account key
  file, or the gcloud well-known file from
  `gcloud auth application-default login` is used.

The store uses the same request and connect timeouts as `--store s3`, and it
reports into the same store metrics (`ravel_store_calls_total`,
`ravel_store_attempts_total` and the rest), so a GCS deployment's dashboards
read the same series. The server refuses to start on a bucket that has not
been qualified, as on S3: qualify it first (see
[qualify the store](deployment.md#qualify-the-store)). Its backend identity
is `gs://<bucket>`.

Several flags configure S3 features that have no GCS implementation. Under
`--store gcs` each of them is refused at startup with an error naming the
flag, whether it was passed on the command line or set through its
environment variable. None is accepted and ignored:

- every `--s3-*` flag, including `--s3-upload-integrity` and
  `--s3-request-stored-checksum`;
- `--s3-kms-key` and `--tenant-kms-config`. Customer-managed encryption on GCS
  is the bucket's default key (CMEK), set on the bucket outside Ravel;
- `--require-bucket-protection`. The bucket-protection probes are S3 calls, so
  a server asked to require protection on GCS refuses to start rather than
  start unverified. Configure retention, versioning and soft delete on the
  bucket yourself.

A flag left at its default is not given: `--s3-request-stored-checksum`
defaults to on and is ignored under `--store gcs`, as it is under
`--store memory`. Unset any `RAVEL_S3_*` variable a shared environment
exports before starting a GCS server.

A Parquet credential profile that resolves to Ravel's own GCS bucket is
refused at config time, as one on Ravel's own S3 bucket is under
`--store s3`.

### Azure Blob Storage

`ravel-server --store azure --azure-account <account> --azure-container
<container>` keeps every object in one container of an Azure storage
account. `--azure-account` (`RAVEL_AZURE_ACCOUNT`) and `--azure-container`
(`RAVEL_AZURE_CONTAINER`) are both required under `--store azure`, and each
is refused under any other store. The account name is lowercase letters and
digits; the container name is lowercase letters, digits and `-`.

```sh
ravel-server --store azure --azure-account ravelprod --azure-container ravel-data ...
```

No Ravel flag carries an Azure credential. Of the standard `AZURE_*`
environment the store reads only these variables; the managed-identity path
also reads the platform's own `IDENTITY_HEADER` variable:

- On AKS, use workload identity. The AKS webhook injects
  `AZURE_FEDERATED_TOKEN_FILE`, `AZURE_CLIENT_ID` and `AZURE_TENANT_ID`. Give
  the identity a role that can read, write, list and delete blobs in the
  container (for example `Storage Blob Data Contributor` on the container),
  and a role holding the action
  `Microsoft.Storage/storageAccounts/blobServices/getInfo/action` on the
  storage account. The store reads the hierarchical-namespace flag with
  that action when it starts, no Storage Blob Data role holds it, and
  without it the process exits with
  `HTTP 403 AuthorizationPermissionMismatch`. The Kubernetes guide's Azure
  section has the role definition.
- On a VM or node with a managed identity and none of the variables above
  set, the identity is taken from the instance metadata service. This path
  sends the platform's `IDENTITY_HEADER` variable, when set, as the
  `x-identity-header` request header.
- `AZURE_STORAGE_ACCOUNT_KEY` signs with the account's shared key, where you
  choose one.

A SAS token and the Azure CLI login are not accepted for Ravel's own store: a
SAS expires under a running server, and the CLI credential is a developer
login.

The account must not have hierarchical namespace (Data Lake Storage Gen2)
enabled. Building the store sends Get Account Information and refuses to
start, naming the setting, when the answer says hierarchical namespace is on
or when it cannot be read. On such an account a key cannot be
written beneath an existing key, which Ravel's key layout does not rule out.

The store uses the same request and connect timeouts as `--store s3` and
reports into the same store metrics (`ravel_store_calls_total`,
`ravel_store_attempts_total` and the rest). Two differences show in them.
The account check above counts at each start as `get` attempts that belong to
no `get` call, under task `control`: one, or two when the first answer does not
carry the `x-ms-is-hns-enabled` header, and one more for each retry.
Azure also answers a suffix range with the whole blob, so a read of the last `n`
bytes of an object is two requests, a HEAD for the length and ETag and then a
ranged GET conditional on that ETag. It counts one `get` call and two
attempts, more only when the blob is replaced during the read, at most three
rounds, where S3 and GCS spend one request. The server refuses to start on a
container that has not been qualified, as on S3: qualify it first (see
[qualify the store](deployment.md#qualify-the-store)). Its backend identity is
`az://<account>/<container>`. On Kubernetes the operator runs the server on
a container and qualifies it; see
[Azure Blob Storage with workload identity](../kubernetes.md#azure-blob-storage-with-workload-identity).

Under `--store azure` each of these flags is refused at startup with an error
naming it, whether it was passed on the command line or set through its
environment variable:

- every `--s3-*` flag and every `--gcs-*` flag;
- `--s3-kms-key` and `--tenant-kms-config`. Customer-managed keys on Azure are
  an account or encryption-scope setting made outside Ravel;
- `--require-bucket-protection`. Ravel sends no bucket-protection probe to
  Azure, so a server asked to require protection refuses to start rather than
  start unverified. Configure the account and container yourself: blob
  versioning paired with a lifecycle management rule that deletes previous
  versions, soft delete with a bounded retention period, and an immutability
  policy only where it does not refuse the deletes that retention and erasure
  need. See
  [Required bucket configuration](../../object-store-contract.md#required-bucket-configuration-adr-0064-7-adr-0072-decision-3)
  in the store contract.

A flag left at its default is not given: `--s3-request-stored-checksum`
defaults to on and is ignored under `--store azure`. Unset any `RAVEL_S3_*` or
`RAVEL_GCS_*` variable a shared environment exports before starting an Azure
server.

A Parquet credential profile of kind `azure` whose account and container are
Ravel's own is refused, as one on Ravel's own S3 bucket is under
`--store s3`. The refusal fires when a statement or DDL opens the profile's
store for that container, not at startup. The account is compared without
regard to case, since it becomes a host name. A profile whose account is not
a valid storage account name (3 to 24 lowercase letters and digits, after
lowercasing) is refused for every container while Ravel runs on
`--store azure`, since such a name cannot be compared with Ravel's own.

## Storage credential roles

You can give each process an S3 credential that is scoped to its job. A
leaked scoped credential can do only what that job does, and only one of the
four storage credential roles can delete durable data.

Every Ravel process holds one S3 credential and uses it for every
object-store call. With a single bucket-wide credential, a leak from any one
process can read, overwrite or delete anything in the bucket.

The policy layer of the storage backend enforces the scope (AWS IAM, or the
policy layer that an S3-compatible store exposes). Ravel has no in-process
authorization check, and the `RAVEL_S3_*` contract does not change. You
provision a narrower credential for each storage credential role and attach
the policy.

One credential for everything is still supported. It is the right choice for
a development or single-operator deployment.

### The four roles

| Role | Process | What it does |
|---|---|---|
| Gateway | `--mode gateway`, and the ingest half of `--mode all` | Writes L0 segments and their commit records, idempotency markers, a tenant's provisioning record on adopt, and on a keyed bucket each tenant's recovery manifest under `sys/t/`. Runs no catalog fold: the scheduled fold runs in `--mode maintain` and `--mode all`, though `gateway.json` still carries the fold's catalog grants. On a keyed bucket, reads the durable token map `sys/auth`. Reads each tenant's config record `t/<hash>/config` for its admission-limit overrides, and reads and writes its metric metadata record `t/<hash>/m/meta`. A process that runs no maintenance loop also writes its own process record under `sys/gateway/workers/`. Deletes the admission snapshots of dead ingest processes under `t/<hash>/<signal>/admission/`, its one delete grant; it deletes no durable object. |
| Query | `--mode query`, and the query half of `--mode all` | Lists and reads commit records, catalog objects and segment data. Reads the logs count indexes under `t/<hash>/l/cidx/`. Runs the catalog fold only through the on-demand fold route, writing catalog snapshot parts, `HEAD` and index objects when it does, and appends query-audit records. On a keyed bucket, reads the durable token map `sys/auth`. Reads each tenant's config record `t/<hash>/config` for its declared typed-column overrides, and its metric metadata record `t/<hash>/m/meta`. Runs the alert evaluator, so it writes alert transitions under `t/<hash>/a/l0/` and `t/<hash>/a/c/` and reads and writes each tenant's alert lease `t/<hash>/a/alert-lease` and state memo `t/<hash>/a/state/latest`. For Parquet table queries, lists and reads the table manifests under `t/<hash>/pq/t/` and reads the location grants record `t/<hash>/pq/grants`. Runs `CREATE EXTERNAL TABLE` and `DROP TABLE` over `POST /api/v1/sql`, so it creates new table manifest versions under `t/<hash>/pq/t/` (create only: it cannot overwrite an existing version) and writes and deletes its own bucket-probe scratch objects under `sys/pq-probe/`. Deletes no data, catalog or control-plane object. |
| Maintain | `--mode maintain`, and the maintenance loop of `--mode all` unless `--disable-maintenance` is set | Compaction, retention and the sweeper. Writes the logs count indexes under `t/<hash>/l/cidx/`, and lists and deletes them in its sweeps. Runs the scheduled catalog fold, so it also writes catalog snapshot parts, `HEAD`, and index objects (name postings and column stats). The only role that deletes durable data: L0 and L1 segments, commit records, idempotency markers, the query-audit shard, erasure requests (`del/*.dreq`) and superseded Parquet table manifests under `t/<hash>/pq/t/`. It also deletes superseded catalog snapshot parts and index objects, quarantined copies and dead worker and gateway process records. `ravel-cli parquet sweep`, `ravel-cli parquet repair --delete` and `--delete-version`, `ravel-cli maintain compact-bucket` and `ravel-cli maintain compact-tenant` run under this credential. Reads each tenant's config record `t/<hash>/config` to resolve the retention window, and the alert state memo `t/<hash>/a/state/latest` for alert retention. |
| Admin | `ravel-cli` | One-off bootstrap and mutation commands. Invoked by an operator or a CI job, never by a long-running server. The broadest of the four. Writes each tenant's config record `t/<hash>/config` (`typed-attr-column`, `clustering-key` and `bloom-scope` set commands, `body-path declare` and `remove`) and Parquet location grants record `t/<hash>/pq/grants` (`tenant parquet-grant add` and `remove`; `add` also writes and deletes a probe object under `sys/pq-probe/`). See [the Admin credential](deployment.md#the-admin-credential). |

A `--mode all` process therefore needs the Gateway, Query and Maintain grants
together. Started with `--disable-maintenance`, it runs no maintenance loop
and needs the Gateway and Query grants only. Under a credential without the
Maintain grants, the store refuses the writes and deletes of a maintaining
`all` process's compaction, retention and sweeps.

Under `--tenant-kms-config`, Gateway, Query and Maintain also read and write
the key-epoch record `t/<hash>/enc` of each configured tenant at startup.

Maintain runs the scheduled catalog fold and Query runs the on-demand fold
route, so both hold the catalog write grants.

### The shipped policy documents

[`deploy/iam/`](../../../deploy/iam/) holds one policy document for each
storage credential role.

1. In each file, replace `my-ravel-bucket` with your bucket.
2. Set the KMS key ARNs, as described below.
3. Attach each document to the principal whose access key the deployment of
   that role uses.

**KMS key ARNs.** The `Resource` value of the KMS statement is a JSON array.
It ships with one entry, the placeholder
`arn:aws:kms:us-east-1:111122223333:key/REPLACE-WITH-TENANT-KEY-ID`. One entry
is correct only for a deployment with one KMS key.

Two independent flags put keys in play (see
[Encrypting objects with SSE-KMS](#encrypting-objects-with-sse-kms)). The
policy of each role must authorize every key that its own writes and reads
can reach. So the array needs an exact ARN for each of these keys:

- The key configured with `--s3-kms-key`, if the deployment sets it. This key
  is applied to the default store, so it encrypts every PUT that no
  per-tenant key overrides. If you omit it, Gateway, Query and Maintain PUTs
  fail with `AccessDenied`. Reads of objects already written under it fail
  KMS decryption for every role, including Admin.
- Every key configured in the `--tenant-kms-config` file, one entry each.

Add each ARN as its own entry. A configured key that is missing from the
array does not fail at startup. The process starts normally, and the first
request that uses that key fails with `AccessDenied` on that KMS call.

Know three facts before you edit the documents.

**Every role denies delete on the protected prefixes.**

| Role | Delete grants |
|---|---|
| Query | One: its own bucket-probe scratch objects under `sys/pq-probe/*`. |
| Gateway | One: the admission snapshots of its dead processes. |
| Admin | Two: the scratch prefixes `sys/qualify/*` and `sys/pq-probe/*`. |

All three still carry the same explicit `Deny` on `s3:DeleteObject` and
`s3:DeleteObjectVersion` over the protected control prefixes. An explicit
`Deny` overrides any `Allow`, so those prefixes are undeletable even by
Maintain.

**The audit prefix has two shards with different treatment.**

- The legal-hold shard (`t/*/u/*/0000/*`) is deny-delete for every role
  including Maintain, so a legal hold cannot be destroyed.
- The query-audit shard (`t/*/u/*/0001/*`) is compacted and age-swept on a
  90-day window by the Maintain process, so only Maintain grants delete on
  it.

The two shard paths are disjoint, but the level-based delete grants of
Maintain are not confined to them. An audit object is keyed
`t/<hash>/u/<level>/<shard>/...`, so `t/*/*/l0/*`, `t/*/*/c/*` and
`t/*/*/l1/*` match legal-hold keys too.

The explicit `Deny` keeps a legal hold safe. It names both `s3:DeleteObject`
and `s3:DeleteObjectVersion` on that shard, and a `Deny` overrides an `Allow`
only for the actions that it names. If you edit these policies, keep the
action list of the deny at least as wide as every delete action that an
`Allow` grants on those keys.

**Tenant discovery needs a bare prefix entry.** Discovery lists the bare,
delimited `t/` prefix and not a per-tenant subpath. Under AWS `StringLike`,
none of the `t/*/...` wildcards match the literal string `t/`. So every role
that performs discovery (Gateway, Query and Maintain) needs a separate `t/`
entry in its `ListBucket` condition, beside the per-key wildcards. This entry
does not widen what those roles can read: a prefix listing enumerates keys
and does not grant `GetObject` on them.

**Every write is `s3:PutObject`.** Create-if-absent, compare-and-set and
plain overwrite are all `s3:PutObject` at the policy layer. The difference
between them is a request precondition header, not a separate action. So the
write grant of a role is a `PutObject` allow on its write prefixes, and
Ravel's own request enforces the create-only and compare-and-set semantics.

[The catalog and MVCC contract](../../catalog-and-mvcc.md) is the normative
document for the key layout that the policies reference.

### Count-index grants

The [logs count index](#count-index-switches) is on by default and lives under
`t/<hash>/l/cidx/`.

| Role | Grants on `t/*/l/cidx/*` |
|---|---|
| Gateway | None. |
| Query | `GetObject`, and `ListBucket` so that a deleted index answers 404 and not 403. |
| Maintain | `ListBucket`, `GetObject`, `PutObject`, `DeleteObject` and `DeleteObjectVersion`. |
| Admin | `ListBucket` and `GetObject`, through its `t/*` grants. |

If you copied `query.json` or `maintain.json` before these grants were added,
add them. Query answers stay correct without them, but the index is built and
never stored, or stored and never read. Without the Maintain `ListBucket`
grant on it, the sweeps and retention of logs shards are refused that list,
with the index build on or off. Since 0.39.1 they still delete everything else,
keep each tombstone until the list is allowed, warn and count the refusal in
`ravel_maintain_count_index_list_refused_total` (in 0.39.0 the refusal stopped
retention, so storage was not reclaimed). [A refused count-index
listing](maintenance.md#a-refused-count-index-listing) says how to clear it.
[`deploy/iam/README.md`](../../../deploy/iam/README.md) lists each call and its
grant.

### Subject-erasure grants

Selective subject erasure adds one object prefix, `t/<hash>/<sig>/del/`. The
prefix holds two kinds of object:

- an erasure request (`<request_id>.dreq`), which contains the subject
  identifier
- its completion marker (`<request_id>.done`), which does not

The rewrite pass and the physical sweep that erasure drives touch only
prefixes that Maintain already has. So only the new prefix needs grants:

- Admin creates the request and deletes nothing.
- Query and Maintain read the prefix, to attach pending predicates at resolve
  time and to scope the rewrite pass.
- Maintain deletes the request only, after its completion marker exists and
  the protection horizon passes.
- No role, Maintain included, can delete a completion marker.

Add each statement to the same policy file as the other grants of that role.
The request and completion suffixes are disjoint key paths, so the Maintain
delete allow and the completion deny never overlap.

```json
{
  "Sid": "AdminErasureSubmit",
  "Effect": "Allow",
  "Action": "s3:PutObject",
  "Resource": "arn:aws:s3:::my-ravel-bucket/t/*/*/del/*"
}
```

```json
{
  "Sid": "ErasureRead",
  "Effect": "Allow",
  "Action": "s3:GetObject",
  "Resource": "arn:aws:s3:::my-ravel-bucket/t/*/*/del/*"
}
```

```json
{
  "Sid": "MaintainErasureDeleteRequest",
  "Effect": "Allow",
  "Action": "s3:DeleteObject",
  "Resource": "arn:aws:s3:::my-ravel-bucket/t/*/*/del/*.dreq"
}
```

```json
{
  "Sid": "DenyDeleteErasureCompletion",
  "Effect": "Deny",
  "Action": ["s3:DeleteObject", "s3:DeleteObjectVersion"],
  "Resource": "arn:aws:s3:::my-ravel-bucket/t/*/*/del/*.done"
}
```

Also add `t/*/*/del/*` to the Query and Maintain `ListBucket` prefix
conditions, and add the completion deny to all four policy documents.

### S3-compatible stores

A store that exposes an S3-compatible policy layer takes the four documents
under `deploy/iam/` unchanged. They are ordinary S3 policy JSON: the same
actions, the same `arn:aws:s3:::<bucket>/<prefix>` resources, the same
explicit `Deny` semantics. Load them with the administrative tooling of that
store, and attach one credential for each role.

The local development and CI object store in this repository is RustFS, with
one shared credential for every process. The per-role split is a production
hardening, and neither environment needs it. Ravel depends on no
store-specific admin API, so nothing in this repository drives one.

## Encrypting objects with SSE-KMS

Two independent flags encrypt objects with SSE-KMS. Both are off by default.

`--s3-kms-key <arn>` encrypts every PUT that the process makes with one key.
It adds no routing and no new object. The single store that every deployment
builds is constructed with that key id.

`--tenant-kms-config <path>` names a TOML file of per-tenant keys.

- Only this flag inserts the routing decorator into the store chain.
- It routes writes for the keyspace of a configured tenant to a lazily built
  store, which is constructed with the key of that tenant.
- Every other tenant, and every read, goes to the default store unchanged.
- It requires `--store s3` and refuses to start under `--store memory`,
  `--store gcs` or `--store azure`.

```toml
# --tenant-kms-config kms-tenants.toml
[tenants]
acme = "arn:aws:kms:us-east-1:111122223333:key/acme-key"
other = "arn:aws:kms:us-east-1:111122223333:key/other-key"
```

### Key epochs

Startup bootstraps the key-epoch history of a tenant at `t/<hash>/enc`. It
does so the first time the tenant's key is configured, and on every later
rotation to a different key.

- Epoch 0 records an empty key (the deployment-default convention) with an
  activation time at the start of Unix time. That time is at or before the
  earliest live object of any tenant, so the custody check never meets an
  object that predates epoch 0.
- Epoch 1 follows immediately, with the real key and the activation time of
  the moment of configuration.
- A restart with the same key is a no-op. A restart with a different key
  appends a rotation epoch.
- Startup writes the epoch record before it switches routing to the new key.
  So a crash between the two cannot leave data flowing through a key with no
  epoch record.

### Key grants

**Both halves of the grant are required.** The key policy grants usage to the
principal, and the principal's own policy must allow the action. If it does
not, the request is denied before it reaches the key policy.

Without both, the first encrypted PUT that a role makes for a configured
tenant fails closed with `AccessDenied`. After a tenant is named in the file,
its writes always route through that key, with no fallback to the default
key.

A minimal per-tenant key policy follows, scoped to the roles that the
deployment runs. Every principal that you add widens the blast radius that
the key policy narrows.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "RavelRolesMayUseThisKey",
      "Effect": "Allow",
      "Principal": {
        "AWS": [
          "arn:aws:iam::111122223333:role/ravel-gateway",
          "arn:aws:iam::111122223333:role/ravel-query",
          "arn:aws:iam::111122223333:role/ravel-maintain"
        ]
      },
      "Action": ["kms:Encrypt", "kms:Decrypt", "kms:GenerateDataKey*"],
      "Resource": "*"
    },
    {
      "Sid": "KeyAdministration",
      "Effect": "Allow",
      "Principal": { "AWS": "arn:aws:iam::111122223333:role/ravel-admin" },
      "Action": ["kms:*"],
      "Resource": "*"
    }
  ]
}
```

The matching role-side statement in each `deploy/iam/*.json` template holds a
placeholder tenant key ARN. Replace it with the exact ARNs of your real keys,
not with every key. [The shipped policy documents](#the-shipped-policy-documents)
lists which ARNs each array needs. With the keys in place:

- Gateway and Maintain write tenant data through the routing store and read
  some of what they write. They hold encrypt, generate-data-key and decrypt.
- Query reads tenant data and writes routed objects under `t/<hash>/`: the
  catalog snapshot, `HEAD` and index objects that its fold publishes,
  query-audit records under `u/`, the `enc` key-epoch record, and the lease,
  state memo and transition objects of the alert evaluator. It holds encrypt,
  generate-data-key and decrypt.
- Admin holds decrypt only, without generate-data-key. With that grant, a
  leaked Admin credential can mint ciphertext under tenant keys that it has
  no write role for.

The `t/<hash>/enc` epoch record has its own grant. Gateway, Query and
Maintain read and write it, because startup bootstraps it in every mode.
Admin reads it for `verify-custody`. Every template denies its deletion.

### SSE-KMS in ravel-cli

`ravel-cli` separates tenant data from control records.

**Commands that route.** The commands that write tenant data under the
Maintain credential take the same `--tenant-kms-config` flag, read the same
file, and route as the server does:

| Command | Writes |
|---|---|
| `maintain compact-bucket`, `maintain compact-tenant`, `maintain migrate` | L1 segments and compaction records. `migrate` also writes its cursor and the floor raise in `prov`. |
| `catalog fold` | Catalog snapshot parts, `HEAD` and index objects. |

Pass these commands the file that the servers use. The flag requires
`--store s3`.

- The command applies only the entry for its own `--tenant`.
- A tenant that the file does not name is written under the bucket's default
  encryption, as the server writes it.
- For a tenant that the file names, the command first reads the
  `t/<hash>/enc` key-epoch record of that tenant.

| Key-epoch record | Result |
|---|---|
| Its current key is the key in the file | The command leaves the record alone and writes its data under `t/<hash>/` under the tenant's key. |
| It is absent, or its current key differs | The command refuses before any write. Start the server with the file first, then run the command. |

The command refuses because only server startup records a configured or
changed key, and the record is append-only. No `ravel-cli` command creates
the record. The one write that a command makes to it completes a record that
holds only the bootstrap epoch 0, which a server began and did not finish.

The epoch record itself is a control record, written under the bucket's
default encryption.

A `--dry-run` validates the file, reads the key-epoch record, refuses as the
real run refuses, prints the same routing line, and writes nothing.

Maintain already holds encrypt and generate-data-key on the tenant keys, and
the `t/*/enc` write. So these commands need no new grant.

**Admin commands.** Admin stays decrypt-only, so no Admin command takes the
flag. What Admin writes under `t/<hash>/` stays under the bucket's default
encryption, whatever the file says:

- provisioning records
- legal holds
- reconstructed commit records
- erasure requests
- the tenant config record
- the Parquet location grants record

These are control records, not tenant data. The missing generate-data-key
grant refuses none of these writes, with one exception. If the bucket's
default encryption is itself a customer-managed KMS key, Admin needs
generate-data-key on that key.

`maintain verify-custody` checks write times against the key-epoch history,
not the key that each object is encrypted under. So it reports none of these
records. For a tenant with a recorded epoch, it prints a `control records:`
line that says so.

**Commands that do not route.** Two other `ravel-cli` writers under
`t/<hash>/` take no `--tenant-kms-config` and write under the bucket's
default encryption:

- `maintain sweep` runs under the Maintain credential and writes only
  unnamed-since markers there. The quarantine copies that it writes are
  outside `t/`, so the server does not route them either.
- `load`, the bulk loader, writes L0 segments, their commit records and,
  through `validate_or_adopt`, the provisioning record of the tenant. A
  deployment that needs bulk-loaded data under a tenant's own key cannot get
  that from `ravel-cli` today.

SSE-KMS does not cover bytes written to the local read cache. See
[read cache tiers](#read-cache-tiers).

## Acknowledgement mode

`--default-ingest-mode buffered|strict` (`RAVEL_DEFAULT_INGEST_MODE`) sets the
acknowledgement mode of an OTLP or OTAP request that sends no
`x-ravel-ingest-mode` header and no non-empty `x-ravel-idempotency-key`.
Change it with a restart. Clients override it per request with the header,
in both directions, unless a mode is [required](#requiring-strict). An acknowledged OTLP write names the mode it got in the
`x-ravel-effective-ingest-mode` response header, and
`ravel_ingest_acknowledgements_total` counts acknowledgements by `ack_mode`.

- `buffered`, the default, answers once a write is admitted to memory and
  returns no commit token. A crash can lose acknowledged rows, at the
  default flush settings (`--max-flush-delay` 2 s<!-- pin: server:--max-flush-delay -->,
  `--max-flush-delay-idle` 40 s<!-- pin: server:--max-flush-delay-idle -->,
  `--min-flush-bytes` 256 KiB<!-- pin: server:--min-flush-bytes -->)
  about 2 s plus the flush for a buffer with at least
  256 KiB of estimated object bytes, and about 40 s plus the flush for a
  smaller one. With `--idle-flush-byte-floor` set, a buffer below that floor
  can wait up to 1 h before its flush opens, so decide on `strict` before
  setting the floor. Acknowledged rows can also
  be lost without a crash, when a flush cannot complete within its time
  budget (the [consistency model](../../consistency-model.md), buffered
  mode). At the default flush settings a small write is not queryable for up
  to about 40 s.
- `strict` answers only once the data object and its commit record are in
  object storage and returns a commit token. Choose it when no client may lose
  an acknowledged write in a crash or a storage outage: audit trails, billing
  events, data someone must be able to prove was kept. Its guarantee is the one
  the [consistency model](../../consistency-model.md#acknowledgement-semantics)
  states. It costs client throughput: a client's rate is bounded by its requests
  in flight and the flush latency.

A header value Ravel does not know, an empty or unreadable one included, is
strict, as is the header sent more than once with values that are not all
the same, and so is a request with an idempotency key and no mode header.
Prometheus Remote Write ignores the flag and is always strict. The process
logs the mode it runs with once at startup, at `info`.

### Requiring strict

`--required-ingest-mode none|strict` (`RAVEL_REQUIRED_INGEST_MODE`, default
`none`) takes the choice away from clients. With `strict`, every OTLP and
OTAP request the process acknowledges is strict, whatever its header says:

- A request that would have been buffered, because it names `buffered` or
  because it sends no mode header and no idempotency key while
  `--default-ingest-mode` is `buffered`, is accepted and acknowledged as
  strict. It is not refused for naming `buffered`. It waits under
  `--strict-flush-policy`, returns a commit token, and its response says
  `x-ravel-effective-ingest-mode: strict`.
- A logs or traces request with an idempotency key writes the key's marker,
  also when it names `buffered`.
- `ravel_ingest_acknowledgements_total{source="required"}` counts those
  upgraded requests. A request that was strict without the requirement keeps
  its own `source`: `header`, `idempotency_key` or `unknown_value`, or
  `default` when `--default-ingest-mode` is `strict`.

The requirement overrides `--default-ingest-mode`, so
`--required-ingest-mode strict` with `--default-ingest-mode buffered` is
valid, and the startup line says `strict ingest mode is required` instead of
naming the default. Any other value, an empty
`RAVEL_REQUIRED_INGEST_MODE` included, refuses startup with exit code 2. The
setting is process-wide: set it on every process that takes ingest. On
Kubernetes, `spec.gateway.requiredIngestMode` sets it on the gateway
Deployment. Prometheus Remote Write is always strict and ignores it.

Set it when you need no acknowledged loss in a crash or a storage outage and do
not control what every sender puts in its header. A sender that hard-codes
`buffered` keeps working and waits for the flush on each request.

Those requests now count against `--max-pending-strict-acks` (default 8,192<!-- pin: server:--max-pending-strict-acks -->)
until their flush commits, where a buffered request does not. With many
concurrent senders, check that ceiling before you set the requirement: a
request over it is refused with HTTP 429 or gRPC `RESOURCE_EXHAUSTED`, and
nothing of it is buffered. See
[Transient decompression memory](#transient-decompression-memory).

### Limit what a crash loses

`--max-ingest-buffer-bytes` is the ceiling on the acknowledged rows that a crash
of one process loses in buffered mode. It counts estimated bytes, each replica
has its own, and `0` removes it. The
[consistency model](../../consistency-model.md#what-a-crash-loses-in-buffered-mode)
has the whole rule.

**Who can set it.** Only the operator who starts the server, with the flag and a
restart. It has no environment variable. It is one figure for all tenants and
signals of the process, and no request header changes it. On a cluster managed
by the Ravel operator, set `spec.gateway.maxIngestBufferBytes`
([Kubernetes guide](../kubernetes.md)). Left unset, both give the default of
512 MiB<!-- pin: server:--max-ingest-buffer-bytes -->.

**From seconds to a value.** To hold a given number of seconds of input at the
highest rate of the day:

1. Read the highest input rate of one process, in bytes a second, over a normal
   day:

   ```promql
   max_over_time(sum without (signal) (rate(ravel_ingest_buffered_bytes_total[1m]))[1d:1m])
   ```

2. Multiply it by the seconds. For example, 10 s at 90,000,000 bytes/s is
   `--max-ingest-buffer-bytes 900000000`.
3. Restart with that value, and check it with
   [the crash window in seconds](../../ingest.md#the-crash-window-in-seconds).

The value limits bytes, so at a lower rate it holds more seconds. The ceiling of
this example is 10 s at the highest rate and 100 s at a tenth of it, and a crash
then can lose up to 100 s of input. For a limit in seconds that holds at a lower
rate too, use that rate in step 2. The server then refuses writes sooner at the
highest rate.

A server that ingests metrics can hold fewer seconds than this gives, because
the rate can count metrics lower than the ceiling does.

**What the value costs.** The same bytes are what the server can take in while
the store fails:

- A smaller ceiling loses less in a crash and refuses writes sooner in a storage
  fault. Senders then have to queue more
  ([how much](../ingest.md#how-much-a-sender-has-to-queue)). It can also lower
  the memory limit of each shard buffer
  ([ingest buffer budget](../../ingest.md#process-wide-ingest-buffer-byte-budget-adr-0069)).
- A larger ceiling needs more memory. In `--mode all` the overhead reserve has to
  cover it, which can leave less for the
  [process memory budget](#process-memory-budget). A gateway reserves nothing for
  it, so its memory limit has to cover it ([Gateway mode memory](#gateway-mode-memory)).

To lose no acknowledged row in a crash, use strict mode and not a small ceiling.

## Admission limits

`--limits-file` names a TOML file with a `[defaults]` table and zero or more
`[tenants.<id>]` override tables. With no `--limits-file`, every tenant gets
the shipped defaults.

Every field is optional, and you can override each one independently. A
tenant table needs only the fields that differ from `[defaults]`. The
`[defaults]` table needs only the fields that differ from the shipped
defaults.

| Field | Meaning |
|---|---|
| `max_active_series` | Cap on concurrently active metric series for the tenant. |
| `max_active_streams` | Cap on concurrently active log streams for the tenant. |
| `ingest_bytes_per_sec` / `ingest_byte_burst` | Token-bucket rate and burst for ingested bytes. |
| `series_creation_rate_per_sec` / `series_creation_burst` | Token-bucket rate and burst for new series and stream creation. |

Each of the four count or rate fields accepts the literal string
`"unlimited"` in place of a number, to opt a tenant out of that cap. The two
burst-only fields do not.

Validation is fail-closed. The process refuses to start, and does not fall
back to the shipped defaults, on any of these:

- a file that is not valid TOML
- an unknown key in any table
- an empty tenant id
- a count or rate of zero or below
- a burst set without a rate to pair with
- a burst set alongside `unlimited` for the same rate

### Shipped defaults and memory cost

```
max_active_series            = 200000
max_active_streams           = 200000
ingest_bytes_per_sec         = 33554432   (32 MiB/s)
ingest_byte_burst            = 67108864   (64 MiB)
series_creation_rate_per_sec = 10000
series_creation_burst        = 100000
```

Size the two active-count caps with care, because each tracked identity costs
resident memory. The measured entry cost is 35 to 56 bytes. That figure
includes hash-table slot overhead, power-of-two table sizing at 7/8 load and
allocator headroom. A naive estimate gives approximately 16 bytes.

The admission controller tracks active series and active streams in a
two-epoch rotating set, so both epochs can be live at once:

```
cap x bytes_per_entry x 2 epochs x 2 signals (series + streams)
```

| Cap | One fully active tenant | Ten fully active tenants at once, worst case |
|---|---|---|
| 200,000 (shipped) | 27 to 43 MiB | 267 to 427 MiB |
| 1,000,000 | 134 to 214 MiB | 1.3 to 2.1 GiB |

When a tenant needs a higher ceiling, raise it in the table of that tenant
and size it against this formula.

### Transient decompression memory

Gzip on OTLP over HTTP adds a second, transient memory demand that the ingest
buffer budget does not account for. A gzip request is decompressed into a
fresh buffer, bounded by the 64 MiB decompressed cap. The buffer is held only
while the request holds an ingest concurrency permit:

```
max_inflight_ingest_requests x 64 MiB
```

At the default 1024 <!-- pin: server:--max-inflight-ingest-requests --> permits that is a 64 GiB worst case, far more than a
small host has. Lower `--max-inflight-ingest-requests` until this product
fits your headroom, beside the ingest buffer budget and the active-identity
memory above. The three are additive and none bounds the others.

The gRPC path is bounded at 16 MiB per in-flight request, so the same
arithmetic applies with a 16 MiB factor.

The permit is returned once the request's points are enqueued, before a strict
write waits for its durability acknowledgement, and the decompression buffer
is gone by then. So the ack wait is not bounded by
`--max-inflight-ingest-requests`. A separate process-wide ceiling,
`--max-pending-strict-acks` (default 8,192<!-- pin: server:--max-pending-strict-acks -->, 0 = unlimited), bounds how many
strict requests may be between admission and their ack at once, and refuses
one over it with HTTP 429 or gRPC `RESOURCE_EXHAUSTED` before anything is
buffered. On OTLP HTTP, OTLP gRPC and Remote Write a strict request takes its
slot at the request head, before its body is read, so the slot also covers the
body read and the decode: a value below `--max-inflight-ingest-requests`, or
any value while that ceiling is 0, also bounds strict requests still being
read or decoded, and can shed strict writes while fewer acks than the bound
are pending. A waiting
write holds no decompression buffer: the memory its enqueued points occupy is
counted by the ingest buffer budget, so this ceiling adds no term to the sum
above.

## Read cache tiers

The read cache has a RAM tier and an opt-in local-disk tier.

| Tier | State |
|---|---|
| RAM tier | On, unless `--disable-cache` is set or its ceiling resolves to `0`. A gateway resolves `0` when no ceiling flag is set. |
| Disk tier | Off, unless `--cache-dir <path>` is set. |

`--cache-dir <path>` attaches the disk tier at that directory to both the
query fetcher cache and the catalog byte cache. A RAM eviction is then served
from local disk and does not pay the object-store round trip again:

```sh
ravel-server --store s3 --s3-bucket my-bucket --cache-dir /var/cache/ravel
```

The disk tier has no separate capacity flag. Each tier is bounded by the
resolved RAM ceiling of its own cache, read once at startup with no live
resize.

### Cache ceilings

The fetcher cache, the catalog byte cache and the catalog's column-statistics
cache are three independent caches. Each flag bounds only its own cache.

| Cache | Flag | Unset, derives from the process memory budget |
|---|---|---|
| Fetcher cache | `--cache-max-bytes` | 25%, or 24% against a loopback `--s3-endpoint`. `7516192768` on the 30 GiB reference host at the 25% share, `7215545057` at the 24% share. |
| Catalog byte cache | `--catalog-cache-max-bytes` | Always a smaller 5%. `1503238553` on the 30 GiB reference host. |
| Column-statistics cache | `--column-stats-cache-max-bytes` | Always 2%, loopback or not. `601295421` on the 30 GiB reference host. 64 MiB when memory is unknown and `--memory-budget-bytes` is unset; `0` in `--mode gateway`. |
| Catalog record caches, process-wide | `--catalog-record-cache-max-bytes` | 2%, and never below `90000000`, except that on a budget below 900,000,000 bytes it is 10%. `601295421` on the 30 GiB reference host. None when memory is unknown and `--memory-budget-bytes` is unset, under `--disable-cache`, and in `--mode gateway`; the record caches are then bounded per tenant. |

[Per-query budgets](#per-query-budgets) describes the process memory budget.

- The fourth row is not a read cache. It is one byte budget over the
  catalog's commit-record and compaction-record caches of every tenant, and
  it is not carved from the budget like the three caches: the record caches
  charge the shared SQL and fetch memory budget for the bytes they hold, and
  decline an entry it has no room for; see
  [the catalog record caches](../caching.md#the-catalog-record-caches).
- Startup refuses to start, and does not clamp, if the three resolved hard
  caps together reach or exceed the process memory budget, or if an explicit
  `--catalog-record-cache-max-bytes` is above what they leave
  (`memory_remainder_bytes`). This never happens in `--mode gateway`, which
  derives no budget.
- The ceilings are caps, not reservations. No cache pre-allocates, and each
  holds only the bytes that it admitted.
- The sum of the cache ceilings and the SQL memory pools can exceed
  physical RAM by design. The SQL pools derive from raw host memory, not from
  the process memory budget. The caches fill only under a working set that
  large, and a SQL query aborts before it grows past its own pool.
- `--disable-cache` turns all three caches off and holds no read-cache memory.
  It also leaves the record caches without a process-wide budget, at their
  per-tenant floor.

### Disk tier behaviour

The disk tier is disposable. The directory is created lazily on first
admission and is never required to exist. A missing, full or corrupt cache
directory degrades to a store read, never to a query error. So a node whose
cache directory is deleted while it runs answers every query correctly, only
more slowly.

SQL spill under the same directory is the exception: it is checked at
startup. See [SQL spill](#sql-spill).

**Cache bytes are not encrypted by SSE-KMS.** Server-side encryption protects
object bytes at rest in the store, not the bytes that this process writes to
`--cache-dir`. To encrypt the cache directory at rest, use the filesystem or
volume layer, for example an encrypted volume mounted there.

With a disk tier configured, the counters of each cache gain a tier label
beside the cache label, so RAM and disk hit rates are reported separately.
With no `--cache-dir`, no tier label appears. See
[the caching guide](../caching.md) for the full metric list and sizing
advice.

## SQL spill

In a build with SQL, a query whose memory pool fills can spill its working
state to local disk and finish, when its plan qualifies. A query that does
not qualify fails with a resources-exhausted error.

- A plan qualifies when it is an aggregation built only from `COUNT`, `SUM`
  over integers and `AVG` over integers, with no float `GROUP BY` key.
- The aggregation can have an `ORDER BY` placed directly over it. See
  [sort order over an aggregation](#sort-order-over-an-aggregation).
- Any other aggregate (`MIN`, `MAX`, or `SUM` or `AVG` over floats) keeps the
  query on the refusal.

Spilled files belong to one query and are removed when it ends. Nothing reads
them afterwards.

### Spill settings

The server takes the spill settings from the first of these sources that is
configured:

1. `--sql-spill off` disables spill, whatever the other sources say. Use
   it on a node with no safe local scratch storage. The other value, `auto`,
   is the default.
2. `RAVEL_SQL_SPILL_DIR` and `RAVEL_SQL_SPILL_MAX_BYTES`, both set: spill
   goes under that directory. The queries of the process together can hold at
   most that many bytes of spill at once. The directory must already exist.
   The server does not create it.
3. `--cache-dir` set and `RAVEL_SQL_SPILL_DIR` unset: spill goes under
   `<cache-dir>/sql-spill/<instance-id>`, with a derived ceiling.
   `RAVEL_SQL_SPILL_MAX_BYTES` set alone replaces the derived ceiling.
4. None of the above: spill is on by default under the working directory of
   the process, in `<working-dir>/sql-spill/<instance-id>`, with a derived
   ceiling. See [Working-directory default](#working-directory-default).

Two combinations refuse startup with an error that names the missing
variable:

- `RAVEL_SQL_SPILL_DIR` without `RAVEL_SQL_SPILL_MAX_BYTES`
- `RAVEL_SQL_SPILL_MAX_BYTES` alone with no `--cache-dir`

### Working-directory default

With no `--sql-spill off`, neither spill variable set and no `--cache-dir`,
spill goes under the directory the server was started in:

```text
<working-dir>/sql-spill/<instance-id>/
```

It works as under `--cache-dir`, with the working directory in its place: the
same [derived ceiling](#derived-ceiling), [directory layout and
lock](#spill-directory) and [startup sweep](#startup-sweep). The ceiling
subtracts nothing for a read cache, because without `--cache-dir` the read
cache has no disk tier. Both startup lines read `source=cwd-default`.

This default never refuses startup. Spill is off instead, and a WARN line
names the source, in these cases:

| Case | `source` |
|---|---|
| `<working-dir>/sql-spill` when it exists, or else the working directory, is on tmpfs or ramfs, so spill would write to memory | `cwd-tmpfs` |
| The working directory cannot be read, `<working-dir>/sql-spill` cannot be created, its free space cannot be measured, or the lock of the process's own directory cannot be taken | `cwd-unavailable` |
| Half of the free space on the volume is below 1 GiB | `cwd-insufficient-space` |

On Linux the server reads the filesystem type with `statfs(2)`. On other
systems it does not check the type, and spill proceeds.

To turn the default off, pass `--sql-spill off`. To put spill somewhere
else, pass `--cache-dir` or set both spill variables.

**Containers.** The repository's container image sets no working directory
of its own, so the server starts in `/home/nonroot`, the working directory of
its distroless `nonroot` base image, and runs as that image's unprivileged
user.

- Under the operator, the root filesystem of every container is read-only, so
  `<working-dir>/sql-spill` cannot be created. Spill resolves off with
  `source=cwd-unavailable`, and the server logs the WARN line at each start.
  The operator does not yet render `--cache-dir` or `--sql-spill`; rendering
  them is a follow-up.
- Run on its own (`docker run`, no read-only root), the image's working
  directory is writable and lies on the image's overlay filesystem, so spill
  is on there. On Kubernetes those spill files count against the
  ephemeral-storage limit of the pod, and a large spill can get the pod
  evicted.

To get spill in a container, mount a writable volume that is not
memory-backed (not a tmpfs, nor an `emptyDir` with `medium: Memory`) and pass
`--cache-dir` on it, or set the `RAVEL_SQL_SPILL_DIR`/`RAVEL_SQL_SPILL_MAX_BYTES`
pair to a directory on it. Size the volume for spill. To run without spill and
silence the WARN line, pass `--sql-spill off`.

### Derived ceiling

The derived ceiling is computed once at startup:

1. Start from the free bytes on the volume that backs `<cache-dir>/sql-spill`.
2. Subtract the most that the read cache's disk tier in the same directory
   can hold. That is `cache_max_bytes` plus `catalog_cache_max_bytes` in the
   startup log, or nothing under `--disable-cache`.
3. Take half of the result.
4. Cap it at four times the process memory budget (`memory_budget_bytes` in
   the startup log).
5. If that cap is below 1 GiB, raise the ceiling to 1 GiB.

```text
min((free_bytes - read_cache_bytes) / 2, 4 * memory_budget_bytes), at least 1 GiB
```

When `(free_bytes - read_cache_bytes) / 2` is below 1 GiB, spill is off. Both
startup lines then read `value=none source=cache-dir-insufficient-space`, and
a WARN line says why. So a derived ceiling is never below 1 GiB and never
more than half of what the read cache leaves free. Under the
[working-directory default](#working-directory-default) the same outcome reads
`source=cwd-insufficient-space`, the free bytes come from
`<working-dir>/sql-spill` when it exists or else the working directory, and
`read_cache_bytes` is 0. The `sql_spill_max_bytes` line carries the two
figures that it was derived from, as `free_bytes` and `read_cache_bytes`.

For example, take a volume with 200 GiB free and the defaults of a 30 GiB <!-- pin-allow: example value: the size of the example host -->
host (a 30,064,771,072-byte budget, a 9,019,431,321-byte read cache). The
ceiling is 102,864,466,739 bytes. That is half of what the read cache leaves,
and it is below the 120,259,084,288-byte cap.

The ceiling is one budget for the whole process:

- A qualifying query reserves its own spill limit from the ceiling before it
  starts. The limit is the ceiling, or what is left of it if that is less.
- When less than 64 MiB is left, the query runs with spill off and a WARN
  line says why. Under a ceiling smaller than 64 MiB, the threshold is the
  whole ceiling.
- The reservation is returned when the query ends.
- A query that starts while no other holds a reservation takes the whole
  ceiling. So a second qualifying query that starts while it runs gets no
  spill.
- Spill has no per-tenant quota, and nothing adds up the ceilings of several
  processes that share one cache volume. Give each spilling process its own
  volume.

### Startup log

Startup logs the result on six `performance default resolved` lines, in the
same `setting=... value=... source=...` layout as `sql_max_query_bytes`:

| `setting` | `value` | `source` |
|---|---|---|
| `sql_spill_dir` | the spill directory, or `none` | `env`, `cache-dir`, `cache-dir-insufficient-space`, `cwd-default`, `cwd-tmpfs`, `cwd-unavailable`, `cwd-insufficient-space` or `flag-off` |
| `sql_spill_max_bytes` | the process spill ceiling in bytes, or `none` | `env`, `env-override` (the variable alone over a `--cache-dir` root), `derived`, `cache-dir-insufficient-space`, `cwd-default`, `cwd-tmpfs`, `cwd-unavailable`, `cwd-insufficient-space` or `flag-off` |
| `sql_spill_compression` | `lz4_frame`, the codec every spill file is written with, or `none` | `built-in` (no flag sets it), or the `sql_spill_dir` line's source when spill is off |
| `sql_spill_merge_fan_in` | the most spill files one merge pass reads (`--sql-spill-merge-fan-in`, `0` for unbounded), or `none` | `flag` when the flag was passed, whatever its value, `default` otherwise, or the `sql_spill_dir` line's source when spill is off |
| `sql_spill_retry_descriptor_budget` | the open files one spill retry may hold, the soft open-file limit divided by twice the spill share count and rounded down, or `none` | `nofile_soft`, or the `sql_spill_dir` line's source when spill is off |
| `sql_spill_retry_modes` | `bucket,sort_merge` when that budget is at least `3 x P`, the smallest bucketed retry's files at `P` exchange partitions (the `sql_first_attempt_partitions` value, which covers the aggregate partition count too, 16 or more unless `--sql-partition-count` or `--fetch-concurrency` set it), `sort_merge` when it is not, or `none` | `descriptor_budget`, or the `sql_spill_dir` line's source when spill is off |

Under `derived`, `cache-dir-insufficient-space`, `cwd-default` and
`cwd-insufficient-space`, the `sql_spill_max_bytes` line also carries
`free_bytes` and `read_cache_bytes`. Under the working-directory default,
`read_cache_bytes` is always 0<!-- pin-allow: derived: no read-cache share is reserved under the working-directory default -->. With spill on, the
`sql_spill_retry_descriptor_budget` line also carries `nofile_soft`, the soft
open-file limit after startup's raise, and `slots`, the spill share count, and
the `sql_spill_retry_modes` line carries `partitions`, that `P`, and
`least_descriptor_need`, `3 x P`.

### Spill directory

Under `--cache-dir` the layout is:

```text
<cache-dir>/sql-spill/<instance-id>/.owner.lock
<cache-dir>/sql-spill/<instance-id>/ravel-spill-<pid>-<nonce>-<n>/   one per spilling query
```

`<instance-id>` is the worker id of the process, a UUID drawn at each start
in every mode. A `maintain`-mode process also heartbeats under it. So every
process and every restart gets its own directory.

When spill resolves under `--cache-dir`, the process creates its directory
before it serves a query. It holds an exclusive lock on `.owner.lock` until
it shuts down. The operating system releases the lock however the process
exits.

The spill directory is checked at startup, unlike the read cache. With
`--cache-dir` set and spill resolving there, the server refuses to start if
it cannot create `<cache-dir>/sql-spill`, measure its free space, or take the
lock of its own directory. `--sql-spill off` starts without touching it.
Under the [working-directory default](#working-directory-default) the same
failures turn spill off with a WARN line instead.

### Startup sweep

A process that serves SQL sweeps `<cache-dir>/sql-spill` once at startup when
all of these hold:

- `--cache-dir` is set.
- `--sql-spill` is not `off`.
- `<cache-dir>/sql-spill` already exists.

A `maintain` or `gateway` process does not sweep. A process under
`--sql-spill off` does not sweep.

Under the working-directory default, the process sweeps
`<working-dir>/sql-spill` the same way, when that directory exists and is not
on tmpfs or ramfs. It does not sweep the working
directory when `--sql-spill off`, a spill variable or `--cache-dir` is set.

When the sweep runs:

- It runs before the free space is measured and before spill is resolved. So
  it also runs when spill resolves to the directory of the
  `RAVEL_SQL_SPILL_DIR` pair, or resolves off for lack of space.
- The free space measured afterwards includes what the sweep reclaimed.
  Consider a volume whose free space was below the 1 GiB floor of the derived
  ceiling only because of directories that a crashed process left behind.
  That volume gets spill back at that start.
- The sweep does not create `<cache-dir>/sql-spill`, and it runs before the
  process creates its own directory.

What the sweep deletes:

- It deletes a directory under `<cache-dir>/sql-spill` only when this process
  can take the lock of that directory itself, which means that its owner is
  gone.
- It leaves in place a directory whose lock is held, or that has no
  `.owner.lock`.
- It deletes a `.swept-` directory without a lock check. An earlier sweep
  moved such a directory aside and did not finish deleting it.
- It removes only what it lists under `<cache-dir>/sql-spill`. Do not make
  that directory a symbolic link, because the sweep follows it.

What the sweep logs:

- Nothing for a held lock.
- A WARN with the path for a directory whose ownership it cannot settle (no
  `.owner.lock`, or any other error taking the lock).
- After the sweep, an INFO line with the path and a reason for every
  directory still left there.
- For a `.swept-` directory that is still there afterwards, the INFO line
  says that its removal failed or is still in progress in another process.

Put `--cache-dir` on a local volume unless `--sql-spill off` is set, because
the sweep runs even when spill resolves elsewhere. The lock proves ownership
only between processes on the same host. On a network mount whose locks are
local to each client (NFS mounted with `nolock` or `local_lock`), a process
on one host can take the lock of a directory that a process on another host
still uses. Its sweep then deletes that live directory.

### Sort order over an aggregation

An `ORDER BY` gets the `GROUP BY` columns of an aggregation appended as
trailing tiebreak terms when both of these hold:

- The aggregation is built only from `COUNT`, `SUM` and `AVG`, with no float
  `GROUP BY` column.
- The `ORDER BY` is placed directly over the aggregation, or over the select
  list directly above it.

The terms are ascending with nulls last. They are appended whatever the spill
setting and whatever the types of the aggregated columns. The order is then
total. So a qualifying statement returns the same rows in the same order with
spill forced, with spill off, and in memory.

- A `GROUP BY` column that the select list renames is matched under its new
  name.
- A `GROUP BY` column that the select list leaves out is carried to the sort
  and dropped again.
- An alias that only shares the name of a `GROUP BY` column is not taken for
  it.

An `ORDER BY` is left as written, and the query does not spill, when it is
over any of these:

- any other aggregate (such as `MAX` or `MIN`)
- a float `GROUP BY` column
- grouping sets
- a `HAVING` filter
- a nested subquery

## Compaction scratch

A process that runs the maintenance loop (`--mode maintain`, and `--mode all`
without `--disable-maintenance`) compacts a log bucket in two levels when its
single-level merge would be a cursor merge that decodes more than 16 rows per
input record and more than 10 million rows in all. Every other bucket merges
in one level as before. Level 1
merges groups of inputs into sorted runs on local disk, and level 2 merges
the runs into the L1 segments. By default the one-pass scatter route tries
such a bucket first and builds the same segments from one decode per row,
falling back to the two levels when it refuses the unit (see
[One-pass scatter route](maintenance.md#one-pass-scatter-route-on-by-default-in-ravel-server)).
Both need a local directory. These flags configure it, the two levels'
worker counts and the runs' block size:

| Flag | Default | Effect |
|---|---|---|
| `--maintain-scratch-dir` | `ravel-maintain-scratch-<pid>-<suffix>` under the system temporary directory <!-- pin-allow: derived: ravel-maintain-scratch-<pid>-<suffix> under the system temporary directory --> | The directory the scatter route's extents and the level-1 runs are written under. Without it, the process uses `ravel-maintain-scratch-<pid>-<suffix>`, the suffix 16 random hex digits, under `TMPDIR`, or `/tmp`, when it can create it owner-only (`0700`) at a path where nothing existed, and otherwise logs one warning and runs without a scratch directory. Compaction does not create that directory again: a unit that finds it removed or replaced is refused under `reason="scratch_root_changed"`, and the process tries to create a fresh one before its next pass; see [The default scratch directory](maintenance.md#the-default-scratch-directory). A configured directory that cannot be created stops startup. |
| `--no-maintain-scratch-dir` | off <!-- pin-allow: no manifest key: server:--no-maintain-scratch-dir is a switch, which has no manifest row --> | Runs with no scratch directory, as earlier releases did without `--maintain-scratch-dir`: a unit that needs scratch is refused under `reason="geometry"`. With `--no-maintain-rlog-scatter` it restores the earlier releases' maintenance behaviour in full. It conflicts with `--maintain-scratch-dir`. |
| `--maintain-scratch-max-bytes` | unset <!-- pin-allow: derived: half the available bytes with the default scratch directory, no cap with --maintain-scratch-dir --> | A cap on the bytes the directory may hold. A unit is admitted against the smaller of the volume's free bytes and this cap less the bytes already under the directory. A running unit whose next run write would take the directory past the cap stops before that write and is refused under `reason="scratch_headroom"`. Without it, a configured directory has no cap and the volume's free bytes alone decide; the default directory is capped at half the bytes available on its filesystem at startup (`statvfs` `f_bavail` times `f_frsize`, divided by 2, rounded down), logged with the directory. |
| `--maintain-level1-workers` | derived <!-- pin-allow: derived: from the unit core share, merge concurrency and memory ceiling, per bucket --> | How many level-1 groups of one bucket merge at once, each under its share of the unit's memory ceiling. Without it, the count is derived per bucket from the unit's share of the usable cores, the usable cores divided by `--maintain-unit-concurrency` and at least 1, and the largest count whose groups still fit. |
| `--maintain-level2-workers` | derived <!-- pin-allow: derived: from the unit core share, merge concurrency and memory ceiling, per bucket --> | How many level-2 range workers one bucket's level 2 runs on. Level 2 cuts the merged stream order into ranges, each closed at the first stream end at which it holds 2,500,000 records (the last may hold fewer), and each worker merges its own contiguous share of them into its own parts. Without it, the count is derived jointly with the level-1 count from the same core share. No more workers run than the bucket has ranges, and a count whose level-2 read side does not fit the unit's memory ceiling is refused. The count does not change where parts are cut. |
| `--maintain-run-block-records` | `1024` <!-- pin: server:--maintain-run-block-records --> | Records per block of a level-1 run. It changes the runs' blocks, and so what level 2 reads and holds per run. Leave it unset outside a measurement of level 2's read cost. |

The scratch directory is a cache, not storage:

- Each unit writes its runs in its own subdirectory, and the subdirectory is
  wiped when the unit ends, whether it published or failed. A unit whose
  wipe fails keeps the bytes it wrote charged against the cap, counted once,
  until the process restarts; the next process removes the orphan when it
  locks the directory.
- Nothing durable is read from it, so an `emptyDir` serves.
- The first two-level merge locks `ravel-scratch.lock` in the directory for
  the life of the process. Give each process its own directory: a second
  process that finds the lock held refuses the bucket and counts it under
  `reason="scratch_locked"`.
- When it takes the lock, the process removes the unit subdirectories a
  dead process left there. It leaves any other file in place, and under
  `--maintain-scratch-max-bytes` those files count against the cap.

Size the directory at about 3 times the stored input bytes of the largest
bucket the process merges. The scatter route admits a unit only when 3 times
them is free, and the two-level merge when 1.3 times is, counting the cap
when one is set. A unit the route cannot admit falls back to the two-level
merge; one the two-level merge cannot admit either is refused before it
fetches a block and counted under `reason="scratch_headroom"`.

The cap also holds while a unit runs. Its runs can come out larger than the
1.3 times it was admitted for, and before each run write the process adds up
the bytes outside every unit's subdirectory at admission, each running unit's
reservation or its written bytes, whichever is larger, and the write. A write
that would take that total past the cap is not made: the unit stops there,
wipes its runs and is refused under `reason="scratch_headroom"`, so the
directory does not grow past an `emptyDir` size limit and get the pod
evicted. Without a cap, only a write that fails for want of space ends a
running unit this way.

- When the volume has the room and only this process's other two-level
  merges hold it, the next tick tries the bucket again.
- Otherwise the process does not plan the bucket again until it restarts,
  as for a geometry refusal.

Several units of one process merging at once each reserve their own share,
so a process at `--maintain-unit-concurrency` above 1 needs room for that
many of its largest buckets at once.

Startup refuses any of `--maintain-scratch-max-bytes`,
`--maintain-level1-workers`, `--maintain-level2-workers` or
`--maintain-run-block-records` set to `0`, and any of them,
`--maintain-rlog-scatter` or `--maintain-scatter-group-memory-bytes` given
with no directory to use (with `--no-maintain-scratch-dir`). A process that does not run the maintenance
loop (`--mode gateway`, `--mode query`, or `--mode all` with
`--disable-maintenance`) has no scratch directory and the scatter route off,
and refuses `--maintain-scratch-dir`, `--no-maintain-scratch-dir`,
`--maintain-scratch-max-bytes`, `--maintain-rlog-scatter`,
`--no-maintain-rlog-scatter` and `--maintain-scatter-group-memory-bytes` at
startup, as it refuses `--maintain-key-file`.

## Withholding stamp sums

Every logs commit record and every logs compaction part carries a stamp
per `I64` or `BOOL` typed attribute column: min, max, null count, and by
default, for an `I64` column, also the sum and the count of zero values. A
`BOOL` column's stamp carries neither; a record or part written by 0.37.0
can still carry its zero count. `--no-declared-stat-aggregates` makes a
process write the stamps it produces without the sum and the zero count.
The min, max and null count are still written.

The same flag exists on every process that writes stamps:

| Surface | Writes |
|---|---|
| `ravel-server` in `--mode all` or `gateway` (ingest role) | The commit records of each logs flush. |
| `ravel-server --mode maintain`, and `--mode all` without `--disable-maintenance` (maintain role) | The parts of each logs compaction, migrate and re-encode that the maintenance loop and the background migrate write. |
| `ravel-cli load` | The commit records of a logs load. |
| `ravel-cli maintain compact-bucket`, `compact-tenant` and `migrate` | The parts of the logs compactions, migrations and re-encodes the run writes. |

`ravel-server --mode query` runs none of these and refuses the flag at
startup. Without the flag every surface emits the sum and the zero count.
The `maintain` commands print a `declared_stat_aggregates: emitted` or
`declared_stat_aggregates: withheld` line on a logs run and, given the flag
on a metrics or spans run, a warning that the run ignores it; `load` prints
a `stamp aggregates` line.

What it changes: new records and parts omit the sum and the zero count. On
an unfolded catalog, `SUM`, `AVG` and a `<> 0` count where 0 lies inside a
segment's min and max then read those segments instead of answering from
the stamp. A folded catalog can still answer them from its `.cstat`
statistics.

What it does not change:

- Fields already written stay. A record under an Object Lock keeps them
  until its retain-until.
- `.cstat` statistics are untouched. A fold still writes each typed
  attribute column's min, max and `I64` sum there, and per-value counts
  where it keeps them. So on
  a folded tenant with a typed attribute column the flag is not enough under
  a compliance lock on the whole catalog keyspace (`t/*/catalog/*/*`) that
  outlasts an erasure deadline: the lock keeps a replaced `.cstat` past the
  deadline. Only a catalog lock scoped to `catalog/<signal>/HEAD` keeps
  those objects out of the lock. HEAD itself holds key-index range bounds,
  which can be index keys of values in the tenant's data (for logs, of
  indexed fields, see [Exact-key index fields](#exact-key-index-fields)), so keep the
  retain-until on HEAD inside the erasure deadline too
  ([The catalog HEAD holds indexed
  keys](deployment.md#the-catalog-head-holds-indexed-keys)).
- It is not persisted. It applies only to the process that was started
  with it, so every process that flushes or compacts logs must carry it.
  A compaction by a process without it recomputes the sum and the zero
  count from the rows and writes them back into its output.

A cluster run by the Kubernetes operator sets the flag with
`spec.noDeclaredStatAggregates: true`, which renders it on the gateway and
maintain pods ([Kubernetes guide](../kubernetes.md#withholding-stamp-sums)).

## Count index switches

The logs count index has one switch for its writer and one for its
reader. Both are on by default in `ravel-server`. `ravel-cli` has a writer
switch of its own for the parts it re-encodes, off by default
([below](#the-ravel-cli-switch-for-re-encoded-parts)).

| Flag | Env | Default | What it does |
|---|---|---|---|
| `--count-index-build` | `RAVEL_COUNT_INDEX_BUILD` | `true` <!-- pin: server:--count-index-build --> (on) | The maintenance loop builds a count index while it compacts a logs bucket and publishes it with the output, in a store where an index can be published (below). It does not act on `ravel-cli`. |
| `--count-index-reads` | `RAVEL_COUNT_INDEX_READS` | `true` <!-- pin: server:--count-index-reads --> (on) | `SELECT count(*) FROM logs WHERE has_word(body, '<word>')` is answered from the index for the outputs it covers ([query engine](../../query-engine.md#the-sql-shortcut---count-index-reads)). |

To turn one off, pass `--count-index-build=false` or
`--count-index-reads=false`, or set its variable to `false`. A flag with no
value means `true`. Each variable takes `true` or `false`; any other value,
`1` included, is refused at startup. With the build off, new outputs get no
index, and the indexes already published stay valid and leave with their
outputs. With the reads off, every such count scans.

**The build runs only where it can publish.** An index is published only
when `didx` is active at 1 and `compaction-record` is active at 3 in
`sys/compat` ([Activating the count
index](maintenance.md#activating-the-count-index-didx)). The server reads
`sys/compat` once at startup, and otherwise runs with the build off: no
builder runs, no memory is deducted, and each output publishes without an
index. One line then names the reason, `count index build off: <reason>`,
at WARN when `sys/compat` could not be read and at INFO otherwise:

| Reason | What to do |
|---|---|
| `didx is not active in sys/compat` | Activate `didx`, then restart the server. |
| `didx is active at version N, which this build does not write` | Run a release that writes that version. |
| `compaction-record is active at N in sys/compat, and a record naming an index needs 3` | Activate `compaction-record` up to 3, then restart the server. |
| `compaction-record is active at version N, which this build does not write` | Run a release that writes that version: this one's compactions are refused on that store. |
| `no compat policy: sys/compat is absent` | Run `compat init` and the activations, then restart the server. |
| `no compat policy: no deployment key (--tenant-hash-key-file) to read sys/compat with` | None on an unkeyed bucket: it has no compat policy, so it publishes no index. |
| `sys/compat could not be read: <error>` | The build stays off until the next restart, even where an index could be published. A transient store error or a clock-skew refusal is retried only while the startup deadline (`--startup-store-deadline`) has time left. That deadline runs from process start and the earlier startup checks share it, so a failure late in it gets no retry. Any other error ends the read at once, without a retry: access denied, a permanent store error, a record that does not verify, or one newer than this build reads. Fix the cause, then restart the server. |
| `this process does not run the maintenance loop` | None: `--mode gateway`, `--mode query` and `--disable-maintenance` compact nothing. |

The server decides this at startup only, because the part memory target is
derived from it. An activation made while the server runs starts
the build at the next restart. With `--count-index-build=false` the server
does not read `sys/compat` for this and logs no such line.

The scatter route
(`--maintain-rlog-scatter`, on by default in the maintenance loop) builds
and publishes the index of the outputs it writes on the same conditions. Its
range workers share one 160 MiB builder budget, which the route takes out of
the unit's memory ceiling before it sizes them, so with the build on a unit
can run fewer range workers, or fall back to the two-level merge as
`worker_memory`
([One-pass scatter route](maintenance.md#one-pass-scatter-route-on-by-default-in-ravel-server)).

The build takes memory from the part size. While it is on, 160 MiB
per concurrent merge (times `--maintain-unit-concurrency`, 640 MiB at the
default 4<!-- pin: server:--maintain-unit-concurrency -->) is deducted from the merge memory budget before the log part
memory target is derived. Where the memory share binds (budget / 8 /
merges), the target drops by 20 MiB at any concurrency. An explicit
`--maintain-l1-part-memory-target-bytes` is not changed, and a derived
target already at its 256 MiB floor stays there, so on such a host the
builders' memory adds to the process's. The startup line `performance
default resolved` carries `count_index_build`, as resolved against
`sys/compat`, and `count_index_deduction_bytes`.

#### The `ravel-cli` switch for re-encoded parts

A force-2 re-encode writes a logs output again, and the old output's index
does not cover the new one. `ravel-cli maintain migrate
--reencode-compaction-parts` is the only command that runs one.

| Flag | Env | Default | What it does |
|---|---|---|---|
| `--count-index-build` on `ravel-cli maintain migrate` | none | `false` <!-- pin: cli:maintain migrate:--count-index-build --> (off) | Builds the count index of each logs output the run re-encodes, and publishes it with the output. |

It takes `--count-index-build`, `--count-index-build=true` or
`--count-index-build=false`. It is refused without
`--reencode-compaction-parts`, and without `--tenant-hash-key-file`: an
unkeyed store has no `sys/compat` to activate the index in. The run reads
`sys/compat` when it starts and builds on the server's condition, `didx`
active at 1 and `compaction-record` active at 3. Otherwise it prints `count
index build off: <reason>`, with a reason from the table above, and
re-encodes without an index. A `sys/compat` that cannot be read is the
exception: it refuses the run before the walk, after up to about 15 s of
retries when the error is transient. With the switch off the run reads no
`sys/compat`, and counts over the outputs it re-encodes are scanned. The
answers are the same either way. [Keeping the count index of re-encoded
parts](maintenance.md#keeping-the-count-index-of-re-encoded-parts) has the
command, its report and the grants it needs.

## Retention and garbage-collection configuration

These values govern when the bytes of a deleted object go away. They must
agree with each other, or a reader can lose a segment while it reads. The
governing inequalities are:

```
protection_horizon >= max_query_duration + grace + clock_skew_allowance
protection_horizon >= max_compaction_lifetime + 4 * clock_skew_allowance
```

`max_compaction_lifetime` is compiled in (1h). The second bound keeps a late
compaction or erasure-rewrite run from changing which inputs a sweep can
delete after their horizon passed.

The first three values are recorded once, deployment-wide, in a durable
`sys/gc` object at the bucket root. Every mode validates itself against that
object at startup. So independently deployed process configurations cannot
drift apart unchecked.

`clock_skew_allowance` is not stored in `sys/gc`. It is an input to the check:

- At write time it comes from the `--clock-skew-allowance` of
  `gc-config set`.
- At maintain startup it comes from the allowance of the running sweeper
  (default 5m<!-- pin: cli:gc-config set:--clock-skew-allowance -->).

So a horizon that does not cover the sweeper's clock skew can neither be
written nor run against. [Deletion and garbage collection](../../deletion-and-gc.md)
has the argument.

### Bootstrap on a fresh bucket

**Bootstrap never blocks a fresh deployment under a credential that can
create the object.** The first such process to touch a fresh bucket writes
`sys/gc` from the maintain defaults, which satisfy the constraint by
construction. It then validates against the object that it wrote. If several
processes start together against one empty bucket, one wins the create. The
others read and validate against the object of the winner.

Under the per-role storage credentials, only the Maintain and Admin roles can
create the object. So on a fresh bucket, start the `maintain` process first,
or create the object with `ravel-cli gc-config set` under Admin. See
[the first deployment](deployment.md#the-first-deployment-against-a-fresh-bucket).

With per-role credential Secrets, the Kubernetes operator does this:

| Maintain | Operator behaviour on a fresh cluster |
|---|---|
| Enabled | It applies the maintain Deployment first. It holds the gateway and query Deployments until maintain reports a ready replica. No manual step is needed. |
| `maintain.enabled: false` | It still applies the gateway and query Deployments. Their pods restart until `sys/gc` exists, and the cluster reports `Degraded=True` until you create the object under Admin. |

The Kubernetes guide describes the conditions that the operator records while
it waits.

### What each mode validates

- `maintain`: its configured protection horizon and grace must **equal** the
  stored values. They are must-match values, not independent settings. A flag
  value that satisfies the inequality but differs from the durable value
  still refuses to start.
- Query-serving modes (`query`, `all`): the engine deadline must be less than
  or equal to the stored `max_query_duration`. The HEAD cache TTL that the
  catalog runs on must be less than or equal to the stored `head_cache_ttl`.
  - A format version 1 `sys/gc` records no `head_cache_ttl`, and the compiled
    default (30 s<!-- pin: const:catalog.head_cache_ttl -->) applies.
  - `gc-config set --head-cache-ttl` writes format version 2, which records
    one. The
    [maintenance guide](maintenance.md#upgrading-sysgc-to-format-version-2)
    gives the upgrade order.
- Flight SQL, in a build that has it: the ticket time-to-live ceiling must be
  less than or equal to `protection_horizon - grace`. The server reads that
  ceiling from `sys/gc` and not from a compiled-in default, so it tracks the
  durable object automatically.

### Flags and change order

Each value has a `ravel-server` flag. Each flag takes a humantime duration
and defaults to its shipped value.

- `--gc-protection-horizon` and `--gc-grace` feed the maintain compactor and
  must **equal** the durable values. Set them to what the last
  `gc-config set` wrote.
- `--gc-max-query-duration` sets the enforced deadline for every query engine
  that the process builds. It must stay at or below the durable
  `max_query_duration` (default 1h<!-- pin: const:gc.max_query_duration -->). A value above it is rejected at startup,
  never clamped down.
- `--gc-max-flush-lifetime` sets the flush lifetime of the compactor, which is
  the seal margin, the orphan age gate, and the retention floor. It is not in
  the must-match set, but it has its own floor.
  - The floor is the compiled-in `max_flush_lifetime` of the ingest pipeline.
    It is fixed at 1h, and no flag changes it.
  - The process refuses to start with a value below the floor, and
    `gc-config set` refuses to write one.
  - A lower value calls a bucket sealed before the flush interlock of a real
    writer has elapsed. The erasure completion gate can then report a pending
    erasure request complete while a flush that can still publish into that
    bucket is in flight.
  - With the late-commit fence on (`--late-commit-fence on`, the default), a
    process that runs the maintenance loop (`--mode maintain`, and `--mode
    all` without `--disable-maintenance`) also refuses to start with any value
    other than the default. The fence derives each hour's late-commit cutoff from this
    value, and every maintainer of a store must share it. See
    [commit records that land after the seal](maintenance.md#commit-records-that-land-after-the-seal)
    for how to run another value.

Each flag feeds both the startup validation and the real compactor or query
engine, so a value that passes validation is the value enforced.

Because of the must-match rule, a horizon change is not a rolling
configuration change:

1. Change the durable object.
2. Bring the flags of every process into line.

A process started against the old value refuses to start. It does not run
with the old value.

```sh
ravel-cli gc-config show
ravel-cli gc-config set --protection-horizon 25h5m --grace 24h \
  --max-query-duration 1h --max-flush-lifetime 1h
```

`gc-config set` is the single mutation path:

- It enforces the inequality at write time. It refuses a violating proposal
  and writes nothing.
- It swaps the object with a compare-and-set. So a concurrent `gc-config set`
  is a reported conflict, not a silent overwrite.
- Every value must be strictly positive. An all-zero configuration satisfies
  the inequality trivially and no mode can match it, so it is rejected.

The Kubernetes operator carries a `spec.gc` block with `protectionHorizon`
and `grace`:

| Bucket | What to do |
|---|---|
| Fresh bucket, shared credential | Nothing. The first pod bootstraps `sys/gc` from the shipped defaults and every pod validates trivially. |
| Fresh bucket, per-role credential Secrets | Nothing. The operator applies the maintain Deployment first and its pod creates the object. |
| Stored protection horizon or grace set to a non-default value with `gc-config set` | Set `spec.gc.protectionHorizon` and `spec.gc.grace` to the stored values. Read them with `ravel-cli gc-config show`. The operator renders `--gc-protection-horizon` and `--gc-grace` onto the maintain pods, so they satisfy the must-match rule and start. |

Leave the block, or either field, unset to keep the shipped default. The
other two stored values do not affect startup.

### Age-based retention

Age-based retention is off by default. It is a separate concept from the GC
safety horizons above.

| Flag | Sets |
|---|---|
| `--retention-default <duration>` | The window applied to every tenant with no override. |
| `--retention-tenant TENANT=DURATION` | The window for one tenant, which overrides the default. |

Both flags take a humantime duration (`30d`, `720h`). With neither set,
nothing is age-deleted.

- Startup validates a window against a floor of
  `max_ingest_lag + max_flush_lifetime + clock_skew_allowance` plus one
  bucket span. So a bucket can never be tombstoned before it is sealed.
- A window below the floor fails startup. It is not clamped up to the floor.
- Both flags are read only by the maintenance loop (`--mode maintain`, and
  `--mode all` without `--disable-maintenance`). On a process that runs no
  maintenance loop, they configure nothing.

Query-audit records have their own window, independent of tenant data
retention. `--audit-retention <duration>` sets the age past which the
maintenance loop deletes a query-audit record. The age is measured from the
newest event that the record logs. The default is `90d`<!-- pin: server:--audit-retention -->. Set it to your audit
retention obligation.

- `0` keeps every query-audit record forever.
- Any nonzero window is accepted. Every flush writes its own immutable
  record, and the sweep deletes a record only after every event in it is
  older than the window. So a short window never deletes an event younger
  than itself.
- A record is also kept until it is past the protection horizon. So a window
  shorter than the horizon behaves as the horizon.
- A legal hold that covers the query-audit shard blocks the delete, whatever
  the window.
- The flag takes effect only in a process that runs the maintenance loop,
  as the tenant retention flags do. An unparseable value fails startup in every mode.

## Tenancy setup

Repeated `--tenant-token TOKEN=TENANT` flags configure tenants completely.
Ravel has no tenant database and no admin API. To add, remove or rotate a
token, restart with a different flag set. Every process is stateless, so a
restart has no data migration to do.

With no `--tenant-token`, no `--tenant-token-file`, and no OIDC or mTLS
resolver configured, every request to a tenant-protected route is rejected.
The health and `/metrics` routes carry no tenant.
`--dev-insecure-tenant-header` on a loopback listener is the development
exception.

Tenant identity affects only key prefixing and authorization. It carries no
other per-tenant configuration.

### Token file

`--tenant-token-file PATH` is a file-based alternative to repeated
`--tenant-token` flags, so that a token never sits in argv or a process
listing. The environment variable `RAVEL_TENANT_TOKEN_FILE` carries the path
only, never a token value.

- The file has one `TOKEN=TENANT` pair per line.
- Blank lines and `#` comments are skipped.
- Each line is split on the first `=`, as `--tenant-token` is.
- A leading UTF-8 byte order mark is stripped before parsing.

`--tenant-token` and `--tenant-token-file` are mutually exclusive. Startup
refuses if both are set.

An empty or comment-only file parses to an empty map, the same as no
`--tenant-token` at all. That authenticates nothing. Unless
`--maintain-tenant` names tenants, background fold, compaction and retention
then widen to every tenant that storage discovers, and startup does not
refuse. A Secret mount that failed to populate produces this state, with no
error at startup.

### The ddl, ipcrypt and agents capabilities

A `TENANT` may end in `;` and a comma-separated capability list. The tenant
is the text before the LAST `;`. Each capability is absent by default.

- `ddl`: `CREATE EXTERNAL TABLE` and `DROP TABLE` over `POST /api/v1/sql`.
- `ipcrypt`: the `ipcrypt_encrypt` and `ipcrypt_prefix_encrypt` SQL functions
  over `POST /api/v1/sql`. The [query guide](../query.md#matching-pseudonymized-addresses) says when the
  server registers them.
- `agents`, `agents_worker` and `agents_admin`: the three Ravel Agents roles:
  client operations, worker registration and turn commits, and
  reconciliation. Each word grants only its own role;
  `agents_admin` does not imply `agents`. The
  [Ravel Agents guide](../agents.md#turning-it-on) says which routes require
  each one.

`acme;ddl`, `acme;ipcrypt`, `acme;ddl,ipcrypt`, `acme;ipcrypt,ddl` and
`acme;ddl,agents,agents_worker` all name tenant `acme`, each granting the
capabilities it lists.

The list may also hold one `subject=LABEL` entry, beside or instead of the
capability words. It names who, within the tenant, the token belongs to. The
label is 1 to 64 bytes drawn from `A-Z a-z 0-9 . _ @ + -`, and the entry
appears at most once. `acme;ddl,subject=alice` names tenant `acme`, grants
`ddl`, and carries subject `alice`; `acme;subject=alice` names tenant `acme`
with subject `alice` and no capability. A subject grants nothing. It is not a
secret: it is meant for audit records only. The query audit records carry
it as `query.principal.subject` ([audit guide](../audit.md)), and the agents
audit events carry it as `agents.principal.subject`.

- A name other than the five above and `subject=LABEL`, a name listed twice,
  a second `subject=` entry, a `subject` entry with no label or with a label
  outside the bound, an empty list or list entry, or an empty tenant before
  the `;` refuses startup. Matching is exact: `AGENTS`, `agent` and
  `agents-worker` are refused. The error names the flag position or the line
  number in the token file, never the text of the pair.
- A tenant whose own last `;` segment holds a capability word, `subject` or a
  `subject=` entry refuses startup: `acme;subject=x;ddl` is refused rather
  than naming tenant `acme;subject=x`.
- A tenant with no `;` is unchanged and carries no capability.
- [Background](#background) links the decisions behind this.

`ravel-ingest-router` accepts the same `--tenant-token` spelling and strips
the capability list, so it routes `acme;ddl,ipcrypt,agents` by the tenant
`acme`. It never grants a capability and never records a subject.

Tokens in the durable `sys/auth` map cannot carry a capability. The map is
read without suffix parsing, so an entry written as `acme;ddl` names a tenant
literally called `acme;ddl`, with no capability and no error. Grant `ddl` only
through `--tenant-token`, `--tenant-token-file` or `--oidc-ddl-claim`,
`ipcrypt` only through `--tenant-token`, `--tenant-token-file` or
`--oidc-ipcrypt-claim`, and each agents role only through `--tenant-token`,
`--tenant-token-file` or its own claim flag (`--oidc-agents-claim`,
`--oidc-agents-worker-claim`, `--oidc-agents-admin-claim`). Flight SQL grants
none of them.

Withholding `ipcrypt` does not stop a caller encrypting guesses if it can
also write: write access to a tenant is an encryption oracle, because a token
that can ingest can write chosen addresses under a ruled key and read the
ciphertext back with a query. A deployment that needs readers unable to
encrypt guesses must keep readers' tokens off ingest. Tokens carry no ingest
or query scope, so the line is drawn by which processes accept a token. Of
the bearer-token resolvers, only flag-configured tokens (`--tenant-token` or
`--tenant-token-file`) split by process mode: put readers' tokens on
`--mode query` processes only and exporters' tokens on `--mode gateway`
processes only. Durable `sys/auth` tokens cannot: on a keyed bucket, every
`--mode all`, `--mode gateway` and `--mode query` process reads the map, so
a token in it resolves for ingest and query alike. OIDC can only with a
separate `--oidc-audience` per process role, since an OIDC identity resolves
on every process configured with its issuer and audience.

### Production authentication

Two additive resolvers join the same first-success chain. They do not disable
the bearer resolver, which stays the local and development path.

**OIDC.**

- Set `--oidc-issuer` and `--oidc-jwks-url` together. One without the other
  refuses to start.
- Set at least one `--oidc-audience`. OIDC with none set fails startup.
  Without an audience, any correctly signed unexpired token from that issuer
  authenticates, whatever relying party it was minted for.
- The bearer token of every request is verified against the key set of the
  issuer: signature, issuer, expiry and audience.
- The signature algorithm is pinned from the key that verifies the token,
  never from the token's own header. So `alg: none` and algorithm-confusion
  tokens are rejected.
- A symmetric key in the key set is rejected. A key set is a public document,
  and a symmetric key inside one is a published verification secret.
- The tenant is read from `--oidc-tenant-claim` (default `tenant`) as a
  string, with no fallback to any other claim.
- `--oidc-ddl-claim <CLAIM>` names a second, optional claim that grants the
  same `ddl` capability as the `;ddl` tenant-token suffix. The capability is
  present only when the verified token carries that claim as the JSON boolean
  `true`. A string, a number, an array, or a missing claim never grants it.
  Unset (the default), OIDC never grants the capability.
- `--oidc-ipcrypt-claim <CLAIM>` grants the `ipcrypt` capability the same
  way: only a verified token carrying that claim as the JSON boolean `true`
  holds it. Unset (the default), OIDC never grants it.
- The key set is cached in memory and refreshed on
  `--oidc-jwks-refresh-interval-secs`, so the request path never makes a
  network call. A timeout bounds the fetch, so a stalled host cannot block
  the refresh loop or the readiness gate.
- The first fetch must succeed before the server reports ready.
- A plaintext `http://` key-set URL to a non-loopback host is refused at
  startup. That response is the whole trust root for verification, and a
  plaintext fetch lets anyone on the path substitute their own keys.

**mTLS, forwarded by a proxy.** Ravel does not terminate TLS or verify client
certificates itself. `--mtls-enabled` reads a header that a TLS-terminating
reverse proxy sets to the already-verified certificate CN or SAN. The header
is `x-ravel-client-cert-cn` by default, and `--mtls-header` overrides it.

This is a forwarded-header trust boundary. The header is authoritative only
because a trusted hop set it, and anyone can forge it if that hop is absent.

- The resolver is installed on its own dedicated listener and nowhere else.
  So `--mtls-enabled` requires `--mtls-listener <addr>` and refuses to start
  without it.
- The public HTTP and gRPC listeners never consult the header.
- The mTLS address must not equal or overlap another listener address:
  `0.0.0.0:8443` overlaps `127.0.0.1:8443`. Startup checks this. An overlap
  with a `--listen-grpc` address that the process does not bind is accepted.
- Put the verifying proxy in front of the mTLS listener only. Configure the
  proxy to strip or overwrite any client-supplied value of the header before
  it forwards.
- Startup also refuses a `--mtls-listener` that equals or overlaps a
  `--listen-http` that has `--dev-insecure-tenant-header` set. So the mTLS
  surface cannot inherit the development bypass.
- With mTLS enabled, startup logs a warning that names the trusted header.

`--mtls-listener` must bind a loopback address unless
`--mtls-trust-forwarded-header` is also passed.

- On loopback, the topology proves that only a local proxy can supply the
  header. On any other address, trust in the header depends on a proxy that
  Ravel cannot see.
- The flag turns nothing on and grants the resolver no trust that it did not
  already have. It records that you chose the non-loopback bind and have a
  verifying proxy in front of it.
- A proxy-fronted mTLS listener bound to anything other than loopback
  (`0.0.0.0:9443`, a pod IP, a host address) fails startup without the flag.
  The message names the address and the flag. Add
  `--mtls-trust-forwarded-header` to the argument vector to keep such a
  deployment starting. Nothing else about the deployment changes.
- A loopback-bound mTLS listener is unaffected.

`--mtls-subject-header <HEADER>` names a second header the proxy forwards:
who, within the tenant, the verified certificate belongs to. It has no
default; unset, the mTLS resolver sets no subject.

- The header is under the same trust rule as the tenant header. The proxy
  sets it from the certificate it verified and strips any client-supplied
  copy before it forwards.
- It is read on the mTLS listener only. The public HTTP and gRPC listeners
  never contain the mTLS resolver, so the header has no effect there,
  whatever a client sends.
- The value is recorded verbatim, never parsed, into the query audit record
  as `query.principal.subject`, with `query.principal.subject_source` set to
  `mtls`. It grants no capability.
- The value must be 1 to 255 bytes of printable ASCII with no space. A
  missing, empty, longer or otherwise out-of-bound value leaves the subject
  absent, still authenticates the request, and adds one to
  `ravel_auth_subject_dropped_total{source="mtls"}` with the reason.
- A space is outside that bound, so an RFC 4514 subject DN such as
  `CN=Alice Smith,O=Example Corp` is dropped with reason `charset`. Have the
  proxy forward a value without a space: a SAN such as an email address or a
  URI, or a single CN component that has none.
- The tenant reads the recorded value through the `audit` table, so choose
  a value you are content for the tenant to read.

Dependent flags fail fast. Each of these combinations refuses to start:

- `--oidc-tenant-claim`, `--oidc-ddl-claim`, `--oidc-ipcrypt-claim`,
  `--oidc-agents-claim`, `--oidc-agents-worker-claim`,
  `--oidc-agents-admin-claim`, or `--oidc-audience` without OIDC enabled
- `--mtls-header`, `--mtls-subject-header` or `--mtls-listener` without
  `--mtls-enabled`
- `--mtls-subject-header` empty, or naming the tenant header
  (`--mtls-header`, or its default)
- `--mtls-enabled` without `--mtls-listener`
- `--mtls-trust-forwarded-header` without `--mtls-listener`

### Tenant hash scheme

The tenant hash scheme is permanent for a bucket. The object-key prefix for a
tenant is a hash of the tenant id. A `sys/tenancy` marker pins the scheme for
the bucket when the bucket is first used. One binary carries both schemes and
selects one at startup:

- **v1 unkeyed**: a plain hash of the tenant id. Tenant names are not in
  keys, but anyone with list access can confirm a guessed tenant id offline.
- **v2 keyed**, the default for new buckets: the prefix is keyed by a 32-byte
  deployment key loaded from `--tenant-hash-key-file`. It is a file, never an
  inline value, so the secret never appears in a process listing. Without the
  key, prefixes reveal nothing about which tenants exist.

Startup pinning:

- A fresh bucket refuses to start with no key unless `--tenant-hash-unkeyed`
  is passed explicitly. Keyed is the default and the choice is permanent.
- An existing keyed bucket refuses to start when the fingerprint of the
  configured key disagrees with the marker. A wrong key is a failed deploy,
  and it does not create a parallel namespace.
  `ravel-cli tenancy show --tenant-hash-key-file <path>` verifies a key
  against a bucket offline.
- A bucket with data and no marker is adopted as v1 unkeyed once. The
  adoption is logged and counted at `/metrics` as
  `ravel_tenancy_v1_unkeyed_adoptions_total`. Its existing prefixes are
  unchanged.

**Key custody.** For a keyed bucket, the deployment key is durable state that
lives outside the object store. If you lose it, every tenant prefix is
unattributable. Bucket plus key is always enough to recover the full mapping
from tenant id to prefix, through the per-tenant recovery manifests under
`sys/t/`. The bucket alone reveals nothing.

No migration between the two schemes is possible. A move between them
relocates every object and is not built. To change schemes, start a new
bucket and drain into it.

## Durable shard count

`--shards` is the default shard count for tenants that are not yet
provisioned. You cannot change the shard count of existing data with it. The
shard count of generation 0 is fixed permanently after the data of a tenant
for a signal is written across it.

The flag sets both the shard count of the ingest router and the shard count
of the query-side catalog for new tenants. So the query side has no separate
flag.

The first write for a tenant and signal records its shard count as
generation 0 of a durable, append-only shard-generation history. The history
is in a provisioning record at `t/<tenant_hash>/<signal>/prov`. Every later
ingest, query, and maintenance touch reads that history. It routes each hour
over the shard count that is active for that hour, not over a single fixed
count.

`ravel-cli provision reshard` appends a new generation with a different shard
count. The generation takes effect at a future activation hour, and existing
data is not moved or re-keyed. Always route from the persisted generation
history: the count of generation 0 alone misses any later reshard.

| Tenant | Behaviour |
|---|---|
| Already provisioned | It keeps its own generation history. A change to the global `--shards` default (for example, lowering it for new tenants) does not affect it. Startup does not refuse, its queries do not fail, and its maintenance is not skipped. The drift between the generation-0 recorded count and the live default is expected. It is reported as an informational metric, not an error. |
| New, with no prior writes | It has no record yet, so a fresh deployment starts normally. This includes an operator-managed cluster that starts with zero data and configured tokens. The first write of the tenant creates the record and pins the live `--shards` default as the count of that tenant. |
| Its record has a shard count that hides existing data if adopted | Refused. It fails closed. |
| Its record is unreadable (corrupt or future-format), so its true shard count cannot be trusted | Refused. It fails closed. |

**Adopt data written before the record existed.** A tenant and signal that
already had data is adopted the first time a server ingests or maintains it.
You can also adopt it ahead of a rollout:

```sh
ravel-cli provision adopt --tenant <name> --shards <n>
```

Adoption writes the record only when every observed shard index is below
`--shards`. If any observed index is at or above it, adoption refuses and
writes nothing, because that value hides data.

Run `provision adopt` before you roll out a version that enforces the record.
A refusal then shows as a CLI error that you can act on, and not as a server
that does not start mid-rollout.

## Logs fetch policy and store cost profile

For each object, the logs read path either fetches the whole object in one
request or fetches only the projected byte ranges. Three flags size this
choice, and all three are read at startup only.

On an intra-region S3 deployment, transfer is free and the bill is requests.
A ranged read there spends a billed request to save bytes that cost nothing.
Elsewhere the reverse holds.

`--logs-fetch-policy` takes one of four values, spelled as in the table.
Unset, it resolves `latency-first` on a `--store s3` deployment against a
loopback `--s3-endpoint`, and `cost-based` on every other deployment.

| Value | Optimizes for | Pick it when |
|---|---|---|
| `request-minimal` | Fewest object-store requests. An object at or under the fetch bound is read whole in one covering request with no footer probe; a larger object is read as covering sub-range requests. | The backend bills requests and not transfer, so a saved request is a saved dollar and the bytes it costs are free. |
| `byte-minimal` | Fewest transferred bytes. Ranged reads wherever they save more bytes than a request is worth. | The backend bills egress, or the network is the constraint, so moved bytes are the cost that matters. |
| `cost-based` | Whichever of the two is cheaper under the active store cost profile, resolved at startup from the profile's prices and its measured request timings. | You want the shape the deployment's own prices and timings imply. At the reference intra-region profile, on every store including a loopback one, a request costs 6,300,000 bytes (its time term), so a projection that skips more than 18,900,000 bytes of an object reads ranged and every object of 18,900,000 bytes or less reads whole. The skipped bytes are estimated from column counts; without an explicit `--logs-request-cost-bytes`, a full scan on the whole-segment fast path reads whole every segment it takes after more than half of its first ranged opens turn out to cover their object. |
| `latency-first` | Fewest transferred bytes, as `byte-minimal`. It states an intent: spend requests to save wall time. The concurrency that you configure decides how. | The unset default on a loopback store. Elsewhere: cold wall-clock matters more than the request bill, and you will raise the object-store GET concurrency and the SQL scan width explicitly. See [the latency-first trade](#the-latency-first-trade). |

For any policy value a query returns the same rows. Only request counts and
timing differ.

The policy is an operator setting only. It is never derived from query text,
a header or a ticket, and the running engine never changes its own policy. If
a measurement shows that the default is wrong for a deployment, set
`--logs-fetch-policy` explicitly.

Startup logs the resolved policy and its source on the
`logs fetch policy resolved` line. The source is `flag` (explicit),
`default-loopback` (unset, on a loopback store, resolving `latency-first`) or
`default` (unset, on every other deployment, resolving `cost-based`). To keep
`cost-based` on a loopback store, pass `--logs-fetch-policy cost-based`.

### The latency-first trade

`latency-first` against `cost-based` on real S3, as measured:

| Item | Figure |
|---|---|
| Conditions | 3 reps on a 42-statement reference corpus, true cold in the warm-up-empty state, at GET concurrency 256 |
| GET requests | 5.30x (570,752 against 107,781) |
| Cold time | 52% less, with a per-rep range of 50.3% to 54.2% |

That ratio was measured on one build, and it is not a property of the policy.
The decision record for the fetch objective names the build that it was taken
on. Measure again on the build that you run.

- `latency-first` resolves `--store-get-concurrency`,
  `--sql-partition-count`, and `--promql-fetch-fanout` as every other policy
  does. It sets no default of its own.
- The measured trade pays off only after you raise the GET permits and the
  SQL scan width together to the concurrency that the measurement used.
  `--fetch-concurrency` raises all three at once.
- The policy alone is not inert. The byte quantities change immediately, so a
  logs read is routed as `byte-minimal` routes it. It takes ranged reads
  where they save more bytes than a request costs, and whole-object reads
  where they do not.
- On the reference corpus against real S3, that shape at the default
  concurrency measured slower than `cost-based`.
- On a loopback store the default concurrency measured the other way. On
  ClickBench over a RustFS loopback endpoint on c6a.4xlarge boxes, one run
  per arm, `latency-first` took 368.6 s cold against `cost-based`'s
  478.1 s, at about the same hot time (60.03 s against 59.90 s). That is
  why it is the unset default there.
- Treat the concurrency as a precondition of the real-S3 trade. The startup
  line says which side of it this process is on. It reports the precondition
  met only when both the GET permits and the scan width are raised. Below
  the precondition it is an info line either way. An explicit flag gets the
  intent text, which says the measurement found this routing slower than
  `cost-based` below that concurrency. The loopback default gets a line
  that names `cost-based` as the slower measured arm on a loopback store.
- A concurrency raise also raises in-flight fetch memory. Logs fetches
  reserve their bytes on the process memory budget, which refuses a fetch
  it cannot hold, so an under-provisioned raise shows up as refused
  fetches. A fallback budget (no host memory figure found) is unlimited and
  refuses nothing, so watch process memory there.

### The store cost profile

`--store-cost-profile <path>` names a TOML file with the object-store prices
of this deployment and, optionally, two request timings measured from its
hosts.

- The server reads the file only to resolve `cost-based`. No price reaches the
  fetch layer, which runs on byte quantities alone.
- [`ravel-cli store inventory`](../inspecting-data.md#store-inventory) reads
  the storage prices from the same file.
- [`ravel-cli cost ledger`](../inspecting-data.md#cost-ledger) prices requests,
  bytes read and stored bytes from it. The flag is required there.
- No other program reads the file. The `ravel-bench` binaries take no profile
  and price a run at the reference profile.
- Omitted, the server uses the reference profile `s3-intra-region-2026`, and the
  inventory prices nothing.

```toml
name = "s3-intra-region-2026"
put_class_nanodollars = 5000          # PUT/COPY/POST/LIST class, per request
get_class_nanodollars = 400           # GET/SELECT/HEAD class, per request
delete_class_nanodollars = 0          # optional; DELETE class, per request
transfer_nanodollars_per_gib = 0      # egress, per GiB
retrieval_nanodollars_per_gib = 0     # per-GiB retrieval on classes that bill it
request_latency_micros = 70000        # optional; one request's latency
per_connection_throughput_bytes_per_s = 90000000  # optional; set with the latency
timings_measured = "measured on the reference box of the reference suite, intra-region against the object store"

[storage_nanodollars_per_gib_month]   # optional; not in the reference profile
STANDARD = 23000000
STANDARD_IA = 12500000
```

**Prices.** Prices are integer nanodollars, never floats. The reference values model S3 standard
intra-region 2026 list prices: PUT class $5.00 per million requests, GET
class $0.40 per million, transfer and retrieval free. One PUT costs 12.5 GETs
at those prices. Every price is a modeled figure under a named profile, not a
billed amount. The same run under a different profile reprices to different
numbers.

**Storage prices.** `storage_nanodollars_per_gib_month` is an optional table of
storage prices by S3 storage class. The keys are `STANDARD`,
`REDUCED_REDUNDANCY`, `INTELLIGENT_TIERING`, `STANDARD_IA`, `ONEZONE_IA`,
`EXPRESS_ONEZONE`, `GLACIER_IR`, `GLACIER` and `DEEP_ARCHIVE`. A class that the
table leaves out is not priced, which is different from a price of zero. The
reference profile prices no class. A `ravel-server` from before this table
refuses to start with a file that has it, because an unknown key is an error. A
file without the table loads in both.

**Timings.** The two timings are measured constants, not prices: the latency
of one request from the hosts of the deployment, and the bytes that one
connection transfers per second. They are optional, and you set both or
neither.

`timings_measured` is a free-text note of their provenance, and nothing
derives a figure from it. The reference profile's note records no date.

**Validation.** Every field is required except `delete_class_nanodollars`, the
storage prices and the three timing fields. Loading is fail-closed. Each of
these refuses the startup of `ravel-server`, and a run of `ravel-cli store
inventory` or `ravel-cli cost ledger`, with an error that names the flag:

- an unreadable file
- invalid TOML
- an unknown or misspelled key, or an unknown storage class
- one timing without the other (the error names the missing one)
- a blank name

A file that is refused is not replaced by the reference prices.

**How `cost-based` resolves.** It converts the profile into the one byte
quantity that the fetch layer runs on: how many transferred bytes one saved
request is worth. Two terms can answer that, and the larger one is the rate.

- The price term is what a request costs in bytes at the prices of the
  profile.
- The time term is the bytes that one connection can move during the latency
  of the request.

```
price term = get_class_nanodollars x BYTES_PER_GIB
             / (transfer_nanodollars_per_gib + retrieval_nanodollars_per_gib)
time term  = request_latency_micros x per_connection_throughput_bytes_per_s / 1,000,000
request_cost_bytes = the larger of the two terms
```

- `BYTES_PER_GIB` is 2^30. A sub-nanodollar per-byte price does not
  truncate to zero.
- Retrieval is a per-byte charge, as transfer is, and enters the denominator
  the same way. So a profile with free transfer but priced retrieval still
  routes byte-minimally.
- The result is floor-rounded, held at a minimum of one byte, and clamped to
  the coalescing-gap and routing-threshold floors.
- Two cases saturate the price term: a zero denominator, where no per-byte
  cost exists, and quotient overflow from a near-free but nonzero per-byte
  price.
- A saturated price term yields to the time term. So the rate itself
  saturates, which means "read whole always", only on a profile with neither
  per-byte prices nor timings. Startup logs that case and names the profile.
- The `rate_term` field of the startup line says which term the rate came
  from: `price`, `time` or `saturated` (or `flag` when
  `--logs-request-cost-bytes` set it).

Two worked cases:

| Profile | Result |
|---|---|
| The reference profile | Both per-byte prices are zero, so the price term saturates and the rate is the time term: 70,000 microseconds at 90,000,000 bytes per second, 6,300,000 bytes. |
| Egress list prices (GET class $0.40 per million against $0.09 per GiB transfer plus $0.01 per GiB retrieval) and no timings | It resolves to 4,294 bytes, which the floors then clamp. |

**The projection break-even.** Under `cost-based`, and only there, a finite
rate derived from the profile also sets the projection break-even. That is
the number of bytes that a narrow projection must save before it is read
ranged and not whole. It is the larger of the routing threshold
(`--logs-block-range-threshold`, 524,288 bytes by default) and three request
costs. Three, because a ranged read of a narrow projection issues about four
GETs per object against one for a whole read, so it pays only when the bytes
it skips exceed the cost of the three extra requests.

At the reference profile the break-even is 18,900,000 bytes. So a one-column
read of a 35 MB object reads its column ranges, while every object of
18,900,000 bytes or less, such as a 3 MB flush object, still reads whole. The
same figure is the object size at or below which the ranged fetch reads the
whole object anyway.

The startup line reports the break-even in force as
`projection_break_even_bytes`:

| Case | `break_even_source` | Value |
|---|---|---|
| `cost-based` with a finite rate from the profile | `break_even_source="profile"` | The break-even above. |
| The other policies, and when `--logs-request-cost-bytes` is set. These keep the routing threshold as the break-even. | `break_even_source="routing-threshold"` | The routing threshold: 524,288 bytes by default. |
| `request-minimal`, and a `cost-based` resolution whose profile prices bytes at zero and records no timings | `break_even_source="routing-threshold"` | The threshold is saturated and the line prints 18446744073709551615. |

The coalescing gap is the largest hole between two wanted ranges that one
request reads through. It stays one request cost (at least 64 KiB) under
every policy, so at the reference profile it is 6,300,000 bytes.

### Range reads of small objects

`--logs-wanted-bytes-reads` (`RAVEL_LOGS_WANTED_BYTES_READS`) lets a SQL
`logs` scan range-read an object that `cost-based` would otherwise read whole.
It is off by default until its effect is measured.

- With it on, a scan measures how much of each object it wants. After eight
  objects it reads a later one in ranges when that takes less time than
  reading it whole.
- It acts only under `cost-based` with no explicit
  `--logs-request-cost-bytes`, and only on objects above
  `--logs-block-range-threshold`.
- The variable takes `true` or `false`. A flag with no value means `true`.
- The startup line reports it as `wanted_bytes_reads`.

The [query guide](../query.md) lists the response fields that show what a scan
did, and the [query engine spec](../../query-engine.md) has the rule.

### First opens of a query with a limit

A SQL `logs` query with a `LIMIT` can often stop after one or two objects. So
the scan opens a few objects first, and the rest of its partitions wait until
one of them has been read to its end. If that object did not fill the limit,
all the waiting partitions start at once.

| Flag | Variable | Default | Meaning |
|---|---|---|---|
| `--logs-speculative-open-requests` | `RAVEL_LOGS_SPECULATIVE_OPEN_REQUESTS` | 8 <!-- pin: server:--logs-speculative-open-requests --> | The objects a scan holds open at first. 0 turns the budget off, and every partition opens an object at the start. |
| `--logs-speculative-open-bytes` | `RAVEL_LOGS_SPECULATIVE_OPEN_BYTES` | 67108864 <!-- pin: server:--logs-speculative-open-bytes --> (64 MiB) | The summed catalog sizes of those objects. A larger object is opened when the scan holds no other. |

- The budget applies to each scan on its own, and does not follow
  `--sql-partition-count`.
- It covers objects the scan opens without a plan pass. It does not apply to a
  query with no `LIMIT`, to an `ORDER BY ts LIMIT`, or to a limit at or above
  the rows of the objects in the query's window.
- It delays opens. It does not refuse a query or shorten its result.
- A scan the budget applies to that needs no plan pass at all (`fastPathScans`
  in `stats.pruning` counts such scans) opens one wave of its smallest objects
  first, at most one in each partition, and then goes on in snapshot order. The
  wave is as wide as the smaller of `--sql-partition-count` and
  `--store-get-concurrency`. The scan uses it only when each of those objects
  is at most 4 MiB. With a larger one among them it starts in snapshot order.
  No setting turns it off directly, and it holds at 0 requests too.
  `--sql-partition-count` and `--store-get-concurrency` set its width, and with
  it whether that many of the smallest objects are all at most 4 MiB. One of
  those small objects that is read to its end before the limit is full starts
  the waiting partitions, as any object does. A query that one large object
  would have answered inside the first 8 opens then opens an object in every
  partition and reads them together. It can take as long, and move as many
  bytes, as it does at 0 requests, or more.
- When a filter runs above the scan, the scan cannot tell whether the limit is
  full, and the waiting partitions can start after the first object even when it
  is.
- Both flags are read at startup. `ravel-cli` has neither and uses the defaults.

`stats.pruning` in the SQL response reports `speculativeOpens`,
`speculativeOpenBytes`, `speculativeWaits` and `speculativeBudgetLifted`. It
also reports `firstWaveSegments`, the number of objects in the wave the scan
chose, or 0 when it used no wave. The [query engine spec](../../query-engine.md)
defines them.

### Covering-read bound and precedence

`--logs-max-fetch-run-bytes` caps the length of one covering request.

- Its default is 64 MiB<!-- pin: server:--logs-max-fetch-run-bytes -->, and it applies under every policy.
- Zero is refused with an error.
- An object at or under the bound is read in one covering request.
- An object above the bound is read as sequential block-aligned covering
  sub-ranges. So no single request moves more than the bound, however large
  an object grows.

`--logs-request-cost-bytes`, when set explicitly, wins over the
policy-derived rate. So a deployment can select `cost-based` and still pin
the one derived quantity when it has measured a better value.

A saturated rate also overrides an explicitly set
`--logs-block-range-threshold`. `request-minimal`, and `cost-based` on a
profile with neither per-byte prices nor timings, saturate both routing
thresholds whatever that flag says. Startup logs a set-but-overridden
threshold, so the override is visible. In every other case that flag keeps
its normal function, including under `cost-based` at the reference profile.

### What these flags cover

The fetch policy and the cost profile govern the logs read path only. Metrics
fetching consults neither. Its suffix probe window, coalescing gap,
whole-object threshold and concurrency limit are compiled-in constants, so
metrics fetch behavior has no setting to tune.

Any report that carries a request or modeled-cost figure stamps the active
profile, all its prices, and the resolved policy. The policy is split into
what was requested and what governed the run. A lane that cannot know what
governed its fetches stamps its effective value as `n/a`, and does not echo
the request as confirmed. Two request or dollar figures are comparable only
when both are known to have priced the run the same way.

## Indexed fields and typed attribute columns

Two per-tenant declarations change query cost, and one of them also changes
the SQL schema. Decide both on day 0, because a later change means a restart
or a durable record write.

### Indexed fields

An index over named fields drives block-level pruning for an attribute
equality predicate on logs.

| Flag | Effect |
|---|---|
| `--indexed-field FIELD`, repeated | Names the fields for every tenant with no override. |
| `--indexed-field-tenant TENANT=field1,field2` | Replaces that list for one tenant. An empty list for a tenant (`--indexed-field-tenant acme=`) turns the index off for it. |

The shipped default list is `service.name`, `k8s.namespace.name` and
`http.status_code`. **Any value that you pass replaces that list. It does not
add to it.**

Indexing is opt-in per field. An unindexed field still works through the
bloom filter and the exact scan. A missing index changes query cost, not
query correctness.

### Typed attribute columns

You can declare an attribute key to promote it to a native typed column. The
column is appended after `attrs` in declaration order. The value then reads
back as an `Int64`, `Boolean`, `Dictionary(Int32, Utf8)` or `Binary` Arrow
column.

Without a declaration, the `logs` SQL table exposes every attribute through
one merged `attrs: Map(Utf8, Utf8)` column. A numeric or boolean comparison
over an attribute is then a cast over a stringified value.

A promoted key still appears in `attrs`, so `SELECT attrs` and `SELECT *`
keep working. A promoted `str` column is dictionary-encoded, and a consumer
must expect two client-visible changes:

- The column stays a dictionary over the Flight SQL wire. The Arrow IPC
  schema and batch columns carry the dictionary type verbatim.
- HTTP JSON row values are unchanged, one string per row. But the column
  type in the JSON envelope reads `Dictionary(Int32, Utf8)` and not `Utf8`.

You can declare in two ways, with one resolution order:

- `--typed-attr-column KEY:TYPE` and
  `--typed-attr-column-tenant TENANT:KEY:TYPE` are the deployment default and
  its per-tenant override. A change to them needs a restart. `TYPE` is one of
  `str`, `i64`, `bool` or `bytes`, case-insensitive. They have no shipped
  default, because a promotion changes the SQL schema that the queries of a
  tenant see.
- The durable per-tenant record, written by `ravel-cli typed-attr-column set`,
  needs no restart. When present, it replaces the flag-derived declaration
  for that tenant completely, **including when it is present and empty**. An
  empty declaration means "this tenant promotes nothing". With no override
  at all, the flags apply.

```sh
ravel-cli typed-attr-column show <tenant>
ravel-cli typed-attr-column set <tenant> http.status_code:i64 user.id:str
```

`set` replaces the whole declaration of the tenant. It is not additive and
has no per-key remove, so pass the full intended list.

`set` validates on the same rules as the flags. It rejects an empty key, a
duplicate key, the same key with two types, and a key that collides with one
of the nine fixed logs columns (`ts`, `observed_ts`, `severity_num`,
`severity_text`, `body`, `trace_id`, `span_id`, `flags`, `attrs`). It also
rejects a key that starts with `__ravel_`, the prefix of Ravel's own
synthetic column names. The comparison is case-sensitive, so `__Ravel_x` is
accepted. A tenant record stored before that rule keeps any `__ravel_` key
it already declares: it still loads and is still served, and a command that
changes another field of that record carries the key through and is
accepted. The exception is a stored key that starts with `__ravel_body:`, the
prefix of body path columns: the record still loads, but that one declaration
resolves to no column and each read of the record logs a warning. `show` names
it and the next `set` drops it. If the tenant's clustering key names that
column, new log objects are written unclustered and `set` is refused until you
clear the key. A declaration `set` passes is new input, so `set` refuses a
`__ravel_` key even when the stored record already has it, and the flags
refuse one at startup. It then
swaps the record with a compare-and-set, so a concurrent write is a reported
conflict and not a silent overwrite.

**Staleness.** A query-serving process reads the durable override per tenant
on a 60-second staleness horizon.

- A `set` takes effect within 60 seconds. During that window two replicas can
  answer the same query against different declarations.
- A failed read never fails a query. The process serves the last declaration
  that it resolved, or the flag-derived one if it never resolved for that
  tenant.
- A failed read is not retried for one second. So a degraded config store
  costs at most one failed request per tenant per second.
- The fallback is a real degradation, and
  `ravel_typed_attr_columns_stale_fallback_total` counts it.

**Cost note.** A predicate on a promoted column prunes blocks before decode.
An `i64` or `bool` comparison prunes through the skip index. A `str` or
`bytes` equality prunes through the same POSTINGS index that
`attrs['k'] = 'v'` uses. Promote for typed comparisons and aggregates
(`k > 5`, `SUM(k)`), which are impossible over the map. An equality that
already prunes gains nothing from promotion.

A per-object budget also limits how many distinct attribute name and type
pairs get a real column at write time. Pairs beyond the budget go into an
overflow column and lose columnar access. Watch for that in
[the observability guide](../observability.md).

### Exact-key index fields

A tenant can name declared typed columns, and `trace_id`, for an exact-key
index. The logs flush then writes a KEY_IDX section into each log object
that lists, for every distinct value of each named field, the blocks that
hold it. Compaction and the erasure rewrite rebuild it. It targets
high-cardinality keys (a request id, a user id, a trace id) that the
POSTINGS index drops. A logs SQL equality on an indexed column or on
`trace_id` probes it with one read of the index's prefix and at most one
small bucket read per key: an object without the value is dropped after
those reads, and an object with it reads only the blocks holding it. That
reads fewer bytes, but possibly more requests, since every probed object
pays the index reads. A query probes only the fields the declaration names
when the query is planned, read the same way as the tenant's declared
columns, so an equality on a column it does not name issues no index read,
even against an object written while that column was indexed. See
[the query guide](../query.md#typed-attribute-columns) for the shapes that
probe.

```sh
ravel-cli typed-attr-column set <tenant> request.id:str user.id:i64 \
  --key-index request.id,user.id --index-trace-id true --readers-rolled-out
ravel-cli typed-attr-column show <tenant>
```

- `--key-index KEY`, repeated or comma-separated, replaces the indexed
  column list. Each key must be in the declaration that the same command
  writes, typed `str`, `i64` or `bytes`. A `bool` column is refused. At most
  63 columns, one KEY_IDX field being kept for `trace_id`, and each key at
  most 128 bytes.
- `--index-trace-id true|false` indexes the fixed `trace_id` column.
- `--no-key-index` turns the column index off.
- An omitted flag keeps the stored value. A new declaration that drops or
  retypes a kept key-index column is refused; pass `--key-index` with the
  columns to keep. A column kept under a new type is unindexed in compacted
  log objects whose inputs mix the two types. When the inputs of one
  compaction together name more than 64 fields, the output keeps
  `trace_id` and then the names that sort first, so an unchanged column can
  be the one left unindexed. Neither blocks compaction or erasure; a query
  on an unindexed column reads the object instead of probing its index.
- **Turning either index on needs `--readers-rolled-out`.** The setting
  needs tenant config record version 4. A process on a release that does not
  read version 4 refuses the record, and that tenant's ingest and lifecycle
  fail closed. Upgrade every process that reads the bucket first. Turning
  both off needs no opt-in.

Every refusal writes nothing. `show` and `set` print the indexed columns
(or `key_index: none`) and `index_trace_id`. A change reaches log objects
that the flush writes after the ingest process reads the new record. An
object written before keeps its own field list, and
[`rlog inspect`](../inspecting-data.md#rlog-inspect) prints it.

### Declared log body paths

A tenant can declare a field inside a JSON log body, with a type and a SQL
column name. The `logs` table then has a column of that name and type, in SQL,
ES|QL, Flight SQL and the MCP tools, and a query reads the field without a
regular expression over the body.

There are four steps:

1. [Choose the paths](#choosing-body-paths-to-declare) with `ravel-cli body-path
   suggest`, if you do not know them.
2. Declare each path, with the command below. A query can name the column
   within about 60 seconds.
3. Activate `rlog` at version 6
   ([rolling a format bump](maintenance.md#rolling-a-format-bump)). The ingest
   log flush then copies the field into a typed column of each log object it
   writes, which lowers the CPU time of the query. Until then nothing is
   extracted, and a query reads the field from the body text. Read what the
   activation means for a rollback first: an earlier release cannot read an
   RLOG 6 object.
4. Measure: run a query that names the column and read its three
   `bodyPathFallback` figures (see "See that cost" below). They show how much the
   query still read from body text. [What a declared path
   saves](#what-a-declared-path-saves) says what to expect.

```sh
ravel-cli body-path declare --tenant <tenant> --key user --key id \
  --type i64 --name user_id --readers-rolled-out
ravel-cli body-path declare --tenant <tenant> --path-json '["http.route"]' \
  --type str --name http.route --readers-rolled-out
ravel-cli body-path list --tenant <tenant>
ravel-cli body-path remove --tenant <tenant> --name user_id
```

- Give the path as one `--key` per object key, outermost first, or as one JSON
  array. A dotted string is not split, because a key may contain a dot:
  `--key user.id` is a single key. A path has no array index.
- `--type` is `str`, `i64` or `bool`. `bytes` is refused, because JSON has no
  bytes token.
- `--name` is the SQL column name. It is refused when it is empty, a fixed logs
  column, the name of another body path or of a typed attribute column in the
  tenant's record, or starts with `__ravel_`.
- **Do not use the name `message` or `@timestamp` if you query with ES|QL.** The
  command accepts both, and SQL has the column. In ES|QL, `message` is always the
  whole log body and `@timestamp` the record's time. For a body key `message`,
  choose another name, such as `body_message`. `declare` prints a note when it
  stores one of the two.
- **The command cannot see attribute columns declared with server flags.** When
  a `--typed-attr-column` or `--typed-attr-column-tenant` flag declares an
  attribute under the name of a body path, the body path has the name and the
  attribute has no column for that tenant. `attrs['<name>']` still reads the
  attribute. Each server process logs a warning with both, once per tenant and
  name.
- One path has one type. To change it, remove the path and declare it again.
- A tenant declares at most 64 paths. A path has at most 32 keys, and its keys
  are limited in total: each key counts its bytes, plus a colon and the digits
  of its length, and the sum is at most 115 bytes. One key alone can be 111.
- **`declare` needs `--readers-rolled-out`.** It writes tenant config record
  version 5. A process on a release that does not read version 5 refuses the
  record, and that tenant's ingest and lifecycle fail closed. Upgrade every
  process that reads the bucket first. `remove` needs no opt-in, and without its
  last body path the record returns to the version its other fields need.
- **Declaring a path over personal data makes a second copy of it.** The column
  holds the value again, beside the whole body text. By design, attribute
  pseudonymization does not change it and attribute erasure predicates do not
  match it. Erasing the record removes both copies.
- A changed declaration applies to the log objects that a flush writes from
  about 60 seconds later, longer while the tenant's config record cannot be
  read. Objects already stored are not changed by the declaration.
- **To give stored objects the columns**, run `ravel-cli maintain migrate
  --body-paths`
  ([adding declared body paths to stored logs](maintenance.md#adding-declared-body-paths-to-stored-logs)).
  It is the one maintenance command that reads the declaration, and it reports
  each bucket it has to leave.
- While `rlog` is active at version 6, the server's compaction, format migration
  and erasure rewrite write each column that one of their input objects has,
  filled for every row from the body text, also for rows stored before the
  declaration. They do not read the declaration: when none of the objects has the
  column, the output is written without it, and the values stay in the body text.
  A removed path stays in the objects that have it and in what they are compacted
  into.
- `ravel-cli maintain compact-bucket`, `compact-tenant` and `migrate` write logs
  at version 5, which has no such columns, whatever version is active. There are
  two exceptions. `migrate --body-paths` writes version 6. `migrate
  --reencode-compaction-parts --count-index-build` writes the active version for
  the parts it re-encodes, and only when the run prints `count_index_build: on`;
  the uncompacted objects that the same run migrates are written at version 5. Do
  not run the others over objects whose columns you want to keep.
- To index a `str` path, so that an equality on it drops the blocks without the
  value, add its reserved name to the tenant's
  [indexed fields](#indexed-fields): `__ravel_body:` followed by each key's
  length in bytes, a colon and the key, so `["http.route"]` is
  `__ravel_body:10:http.route`. A flag value replaces the shipped default list,
  so name the default fields too. `--indexed-field-tenant`
  splits its value on commas, so a path key that contains a comma can be listed
  only with `--indexed-field`. A log attribute stored under that same name
  gets an index of its own.

**Querying a body path.** The column comes after the typed attribute columns, in
declaration order. [The query guide](../query.md#log-body-path-columns) has an
example.

- Write a name with a dot or an upper case letter in double quotes:
  `"http.route"`.
- A row reads `NULL` when its body is not one JSON object, when the path is not
  in it, or when the value has another JSON type than the declaration. Nothing
  is cast.
- **The answer does not depend on when the path was declared.** An object
  written before the declaration has no column for it, so the query reads the
  value from the body text of each row. That is the same answer at a higher
  cost: the scan reads and parses the bodies.
- **See that cost** in `stats.pruning` of the SQL response.
  `bodyPathFallbackObjects`, `bodyPathFallbackRows` and
  `bodyPathFallbackBodyBytes` count the objects, the rows and the body bytes
  read that way. All three are 0 when each object the query scanned has the
  columns. `maintain migrate --body-paths` gives stored objects the columns.
- **A predicate on the column drops blocks only in an object that has the
  column.** There, a comparison, `BETWEEN` or `IN` on an `i64` column uses the
  skip index, and an equality on a `str` column uses the index of an indexed
  path. An equality on a `bool` column drops nothing. An object without the column
  keeps every block, and no object is dropped as a whole, so keep a time range on
  the query.
- **`SELECT *` with `ORDER BY ... LIMIT` reads all its columns in one pass** for a
  tenant with a declared path, because it selects the body columns. Name the
  columns you need on a wide statement.
- A server reads the declaration as it reads the
  [typed attribute columns](#typed-attribute-columns), in the same request and
  with the same staleness. A change takes effect within 60 seconds, and until
  then a SQL query on a new column can fail with an unknown-column error, and an
  ES|QL query reads the attribute of that name, which is usually null. When the
  record cannot be read, or its stored list is not valid, the server uses the
  last declaration it resolved, or its own flags when it has resolved none, and
  counts `ravel_typed_attr_columns_stale_fallback_total`.
- `ravel_ingest_body_json_parse_failures_total` counts the log records whose
  body starts with `{` and is not one valid JSON object, or nests more than 128
  deep. Their columns are null.
- Each declared path uses one of an object's 1,000 dynamic columns, before any
  attribute does.

**Upgrading when a path is already declared.** Release 0.42.0 accepted the
declaration and had no column for it. An upgrade turns the columns on, with no
other step:

- `SELECT *` and `ravel_search_logs` return the new columns.
- A statement that used a flag-declared attribute of the same name reads the body
  path, which can have another type. An ES|QL field of that name reads the body
  path and not the attribute.
- An open MCP logs cursor expires. Start the search again.
- While replicas of both releases serve queries, a query on a body column works
  only on an upgraded one. A Flight SQL statement of such a tenant can fail with
  `invalid_argument` ("malformed flight ticket") when an earlier replica redeems
  the ticket of an upgraded one, whether or not it reads `logs`. Run it again when
  every replica is upgraded.

#### What a declared path saves

Expect a saving of CPU, not of object storage reads, on recent logs. On S3, with
the default [fetch policy and store cost
profile](#logs-fetch-policy-and-store-cost-profile), Ravel reads a log object of
18.9 MB or less whole. A query on the column then moves the whole object,
including the added columns.

One measurement on S3 compared the column with a regular expression over the
body. It used 10 million records with 308-byte JSON bodies, three declared paths,
objects of about 1.5 MB, and no caches:

| Figure | Typed column against the regular expression |
|---|---|
| Server CPU time | 1.9 to 4.5 times less |
| Bytes read from S3, and log bytes stored | 8.7 % more |
| GET requests per object | the same |
| Wall time of one query on an idle 16-core server | about the same |

For log objects without the column, a query used 0.9 to 1.7 times the CPU of the
regular expression, by statement. Larger compacted objects were not measured.

#### Choosing body paths to declare

`ravel-cli body-path suggest` reads a sample of the tenant's stored logs and
prints the JSON paths that the most records have. It writes nothing to the
bucket.

```sh
ravel-cli body-path suggest --tenant <tenant>
```

```text
sampled: 8 record(s) from 2 of 2 log object(s) in the window
read: 1416 byte(s) in 2 request(s) from those objects, without the catalog and config reads
no limit stopped the sample
records whose body is a JSON object: 6
distinct paths: 5
  ["user","id"] records=5 share=62.5% str=1 i64=3 bool=0 other=1 type=i64 null=2
  ["level"] records=4 share=50.0% str=4 i64=0 bool=0 other=0 type=str null=0
```

These are some of the lines. When a path can be declared, the output ends with a
`declare` command for the first such path. The command has `--readers-rolled-out`,
so run it only when every process that reads the bucket runs a release that reads
tenant config record version 5.

There is no `declare` command when the tenant already declares 64 paths, when its
stored list is not valid (`ravel-cli body-path list` says why), or when no path of
the sample can be declared: each is declared already, is refused, or has no value
of a type that can be declared.

- **The output shows key names from the log bodies, and a key name can be
  personal data**, for example in a body that maps user names to counts. Treat
  the output as you treat the logs. It shows no value.
- `records` is how many sampled records have a value at the path, and `share` is
  that number over all sampled records, with the ones whose body is not JSON. A
  path whose value is an object is not in the list, its members are. The elements
  of an array are not read.
- `str`, `i64` and `bool` count the values a column of that type holds. `other`
  counts the ones no column holds: a number with a fraction or an exponent or
  outside the `i64` range, `null`, and an array. `1.0` is `other`.
- `type` is the most frequent type that can be declared. `null` is how many of
  the path's records read `NULL` in a column of that type.
- A path that is declared already, or that `declare` refuses, is marked with the
  name or the reason.
- Control characters, characters without a width and characters that reorder text
  are shown as `\u` escapes in paths and column names, here and in the output of
  `declare`, `list` and `remove`. A quote or a backslash in a column name has a
  backslash before it there, as in JSON.
- The sample covers the 24 hours before the command runs. `--start` and `--end`
  set another window, by event time. `--max-objects` (20) and `--max-records`
  (10,000) limit it, and the output says when a limit left something out. The same
  bucket, window and limits give the same sample.
- **The objects are spread over time**, not over their number: old hours are
  compacted into few objects, and the last hour has one for each flush and shard.
  An object counts at the time of its last record, or at the end of the window when
  that is earlier. The command takes the nearest objects to evenly spaced instants
  between the first and the last of those times. It splits `--max-records` evenly
  over them, and what a small object has no records for goes to larger ones. So
  `share` gives a record of a small object more weight than one of a large object.
- **What the limits do not bound.** `--max-objects` bounds how many log objects are
  read, not their size, and a compacted object can be hundreds of MB.
  `--max-records` bounds the bodies that are scanned, not the bytes that are read:
  the command reads a small object whole, and from a large one at least the body
  column of every block that the window overlaps, before it takes the first
  record. Only a `--max-records` below the number of objects to read makes it read
  fewer of them. To read less, lower `--max-objects` or set a shorter window. The `read:`
  line has the bytes and the requests that the log objects took. A request that the
  client sent again counts once, and the reads of the catalog and of the tenant's
  config record are not in it.
- When a compaction or retention removes an object after the command listed it, the
  command fails and says so. Run it again.
- The objects are the ones a query over the window reads, so a log that a
  compaction replaced, that retention expired or that a pending erasure covers
  does not count.
- At most 10,000 distinct paths are held (and 16 MiB of key names). When a sample
  has more, the output says so. Some paths first seen after that are left out: a
  short one can still fit when a long one does not. The counts of the paths that
  are held stay complete.
- `--top` (20) sets how many paths are printed, and `--json` prints one JSON
  document. There, `declare_command_requires` says what has to be true before
  `declare_command` is run.
- Give `--shards` and `--max-ingest-lag` the values of the deployment, as for
  `export`. Like `export`, the command does not look at the tenant's lifecycle
  state and needs no KMS flag: the store decrypts what the credential can read.

A high share is not enough to declare a path. Declare the ones your queries
filter, group or sort by, because each declared path stores its value again.

#### Changes to a declaration

`declare` and `remove` swap the record with a compare-and-set against the
version they read. A refused declaration, or a record another command changed in
between, writes nothing.

### Key-index leaf build budget

By default the fold builds per-part key-index leaves from the KEY_IDX
sections; `--no-fold-key-index-leaves` (ravel-server) and
`--no-key-index-leaves` (`ravel-cli catalog fold`) turn the build off. The tail part is re-encoded on every fold
that advances the watermark, and its build takes the entries the previous
tail's leaves already cover from those leaves, one GET per leaf, and reads
the sections of the new entries and of the entries those leaves left
uncovered, which are read again on every such fold while they stay
uncovered.

`--fold-key-index-build-max-pairs N` (ravel-server) and
`--key-index-build-max-pairs N` (`ravel-cli catalog fold`) bound the
(entry, key8) pairs the build holds for one part at once, the pairs read
and the pairs carried from previous parts' leaves together. A metrics fold
building the `label_value` leaf (the default with leaves on, unless
`--no-metrics-label-index` or `--no-fold-metrics-label-index`) also holds
up to N more: the LABEL_DICT pairs
of objects its postings build fetched whole, only for the parts it builds a
leaf for, each part's pairs released once its leaf is built. Every field the
build indexes gets a fixed share, `max(1, N / fields)`. Each flag is
refused beside its leaf build opt-out (`--no-fold-key-index-leaves`,
`--no-key-index-leaves`) and at 0; the CLI flag also sets the budget a
`--rebuild-key-index` repair builds under. The default is 8,000,000<!-- pin: server:--fold-key-index-build-max-pairs -->. A part over the
budget is built in passes over disjoint key8 ranges, each pass reading the
sections it needs again and closing its leaf slices before the next, so a
smaller budget trades memory for section reads and leaves. One key8's
pairs are never split, so a key8 over the share is held whole, and a key8
shared by several entries counts once per entry: a field's passes are the
greedy packing of its key8 runs into groups of at most its share, more
than `ceil(pairs / share)` when keys repeat across entries, and the part
takes as many passes as its slowest field. A pass holds at most
`max(share, largest key8 run) + 1` pairs per field; about 88 B a
one-block pair is an upper-bound estimate, not a measured figure. The
leaves depend on the budget: they equal a build from scratch at the same
budget, and lookups read them the same at any budget. A section read that
fails in some passes only leaves its entry uncovered. The budget
does not cover the previous leaf slices the carry holds (at most two per
field per source while the build's passes advance through a source's
slices, up to a sparse source's whole set for one pass), the one frame of a
previous leaf being decoded, the sections in flight or one pass's encoded
leaves; the
[catalog spec](../../catalog-and-mvcc.md#per-part-key-index-leaves-adr-2707)
states the pass rule and that list. `--mode gateway` refuses the server
flag, since it runs no fold. The fold report and `/metrics` count the work
in `key_index_sections_read`, `key_index_entries_carried`,
`key_index_build_passes` and `key_index_leaf_gets`.

`--fold-metrics-series-index-max-ratio-ppm PPM` (ravel-server) and
`--metrics-series-index-max-ratio-ppm PPM` (`ravel-cli catalog fold`,
also for `--rebuild-key-index`) set the byte cap on the three metrics
series fields of one part together, in parts per million of the part's
data bytes. The default is 10,000 <!-- pin: server:--fold-metrics-series-index-max-ratio-ppm --> (1%); values from 1 to 1,000,000 are
accepted. A part whose three fields would pass the cap gets none of them
and is counted in `metrics_series_index_parts_over_cap` by a fold and in
`series_index_parts_over_cap` by `--rebuild-key-index`. Each flag is
refused without its series-index switch (`--fold-metrics-series-index`,
`--metrics-series-index`), and `--mode gateway` refuses the server flag.
A later fold or rebuild at a lower cap leaves a part's series fields as
they are until a fold re-encodes that part, which applies its own cap.
Every process that folds a tenant (ravel-server in `--mode maintain` or
`--mode all`, any on-demand fold, `ravel-cli catalog fold`) therefore
needs the same value: a fold at a lower cap drops the series fields of
each part it re-encodes whose fields pass that cap, such as the tail
part on every fold that advances the watermark.

The leaf build is on by default. An advancing fold reads
the sections of the new entries and of the entries still uncovered, but it
reads them once per pass. It also reads every previous leaf with one GET
each, holds those bytes in memory outside the pair budget, and rewrites
the tail's whole leaf set.

The pass count follows the tail's total pairs, not the new hour's, so
every one of those costs grows with the tail's age. One measured advance,
on real S3, of a 25-hour tail of 20,000,000 traces with one new hour:

| signal | passes | section GETs | previous leaf GETs | leaf bytes rewritten | peak RSS |
|---|---|---|---|---|---|
| spans | 3 | 240 | 1 | 227,528,100 B | 1,079,029,760 B |
| logs | 27 | 1,188 | 6 | 1,365,715,342 B | 1,990,848,512 B |

At the same ingest rate, a 30-day tail projects to about these figures per
advance:
- spans: 75 passes, 6,000 section GETs and about 6.5 GB of leaf bytes;
- logs: 750 passes, 33,000 section GETs and about 39 GB of leaf bytes.

The previous leaf bytes held in memory are about the leaf bytes rewritten,
so peak memory grows by about that much over the 25-hour figure. These
are projections from the pass rule, not measurements. The day seal splits
the tail at each UTC day, so a tail holds at most the latest day's entries
once the history is sealed; the first fold with the build on pays the
whole history once (see "Turning the leaf build on" below). Size the fold's
memory for the tail's leaf bytes, and its request budget for the section
GETs.

### Turning the leaf build on

Upgrading to a version that builds key-index leaves by default turns the
build on for every folder that does not pass the opt-out. The first fold
with the build on re-partitions each tenant's whole retained history into
UTC-day parts and builds every day's leaves, a one-time rebuild; for a
30-day logs tenant that one fold writes about 39 GB of leaves. Later
folds build leaves only for the tail and for days a late record changed.

Every process that folds a tenant must run the new version before the
upgrade takes effect, and all of them must agree on the switch: every
`ravel-server --mode maintain` process, every `--mode query` or
`--mode all` process that serves on-demand folds, and any scheduled or
manual `ravel-cli catalog fold`. A folder with the build off re-partitions
the tenant again on each of its folds, drops the leaves of every part it
re-encodes, sets `key_index_switch_off_over_leaves` in its fold report and
logs a warning, and the next fold with the build on rebuilds those days.
To keep the build off, pass `--no-fold-key-index-leaves` to every server
and `--no-key-index-leaves` to every `ravel-cli catalog fold`. The
[catalog spec](../../catalog-and-mvcc.md#upgrading-to-the-default-leaf-build)
states the rule and the cost.

### Key-index repair cost and budget

`ravel-cli catalog fold --rebuild-key-index [--field <name>] [--batch-entries
<n>]` attaches key-index leaves to every part in HEAD that has no leaf for a
declared field. Run it after declaring a new key-index field, to repair the
retained sealed days the regular fold never re-encodes. On metrics it builds
nothing while the tenant has an erasure pending. It accepts
`--key-index-build-max-pairs` as its pair budget, the same flag and the same per-field share rule the fold's leaf
build uses (see "Key-index leaf build budget" above and
[the catalog spec's pair budget](../../catalog-and-mvcc.md#per-part-key-index-leaves-adr-2707)).

**What drives the cost.** Each build pass re-reads every entry's KEY_IDX
section that the repair does not hold (see "Section hold" below). A
field's share is the budget divided by the fields the repair
builds for that part: the declared fields the part has no leaf for, plus
any whose leaf version the reader refuses. `--field` narrows that to one
field. Fields that already have leaves on the part do not count, so one
new field on a part that already carries the other fields' leaves gets the
whole budget. A field takes at least `ceil(its pairs / its share)` passes,
more when key8s repeat across entries (see the pass rule above). A part's
passes, section reads and GETs follow its slowest field.

**Measured (real S3, c6a.4xlarge; source in [Background](#background)).** One sealed logs day, 548
entries, two missing fields (`request_id` 100,000,000 pairs, `trace_id`
20,000,000 pairs):

| `--key-index-build-max-pairs` | passes | ranged GETs | section reads | peak RSS | wall time |
|---|---|---|---|---|---|
| 8,000,000 (default) | 25 | 27,400 | 28.8 GB | 0.66 GB | 589 s |
| 16,000,000 | 13 | 14,248 | 15.0 GB | 1.24 GB | 426 s |

One sealed spans day, 800 entries, one missing field (`trace_id`):

| `--key-index-build-max-pairs` | passes | section reads | peak RSS | wall time |
|---|---|---|---|---|
| 8,000,000 (default) | 3 | 0.58 GB | 0.86 GB | 70 s |
| 16,000,000 | 2 | 0.39 GB | 1.69 GB | 53 s |

GET spend for the 8,000,000 logs repair: 27,400 x $0.0004 / 1,000, about one
cent; in-region bytes are not billed.

**Budget to run it at.** Run repairs at `--key-index-build-max-pairs
16000000`, on a host with about 1.7 GB of memory headroom for the repair
process. It halves the logs day's passes and section reads against the
default (25 <!-- pin-allow: historical: measured passes of one repair --> to 13 passes, 28.8 GB to 15.0 GB of section reads) and cuts its
wall time from 589 s to 426 s. The 1.7 GB is the highest peak measured at
16,000,000 (the spans day above), not the logs day's 1.24 GB. At that
budget both days hold about the same number of pairs at
once (two fields at 8,000,000 each for logs, one field at 16,000,000 for
spans), so the split of the budget does not explain the higher spans
peak, and the measurements do not show what does. Keep the default
8,000,000 <!-- pin: cli:catalog fold:--key-index-build-max-pairs --> on a host without that headroom.

**Section hold.** The figures and the advice above were measured before
the repair held sections across passes, which it now does by default:
each entry's KEY_IDX section is kept after its first read and decoded
from memory in the part's later passes, in part order while the part's
held bytes stay within `--key-index-repair-hold-bytes`. Each held section
is charged to the catalog's memory budget, which `ravel-cli` leaves
unlimited, so for the CLI the cap alone bounds what is held. An entry past
the cap and every later entry of the part are read in every pass as
before; a part's sections are released when its build ends.
The default cap is 2,000,000,000 bytes <!-- pin-allow: derived: 2,000,000,000 bytes less 88 bytes per pair of --key-index-build-max-pairs --> less 88 bytes for each pair of
`--key-index-build-max-pairs`: 1,296,000,000 at 8,000,000 and 592,000,000
at 16,000,000. One read of every section of the measured logs day is
1,152,815,088 bytes, under the 8,000,000 cap, so at the default budget
that day is predicted, not measured, to cost 1,096 ranged GETs and about
1.15 GB of section reads instead of 27,400 and 28.8 GB, with peak RSS
about 1.8 GB (the measured 0.66 GB plus the 1.15 GB held). At 16,000,000
the cap is about half of that day's section bytes, so about half its
sections are held and the rest are read in each of the 13 passes. On a
host without about 1.8 GB of headroom, pass
`--key-index-repair-hold-bytes 0` to repair exactly as measured above, or
a smaller cap. The report gives the cap (`section_hold_cap_bytes`), the
entries held (`section_hold_entries`) and the most bytes held at once
(`section_hold_peak_bytes`).

**Thirty retained days.** Derived from the one measured logs day above, not
separately measured, and only for days whose entries hold the field: 30
sealed logs days at the default budget cost about 30 <!-- pin-allow: derived: 30 days x the measured day --> x 589 s, about 4.9
hours; at 16,000,000, about 30 x 426 s, about 3.5 hours.

**Days that predate the field.** A KEY_IDX section whose header does not
name the field it is asked to index (the entry was written before the field
was declared, or after it was de-declared) reads as uncovered for that
field, and a field with no covered entry in a part writes no leaf
([catalog spec](../../catalog-and-mvcc.md#per-part-key-index-leaves-adr-2707),
which states that this uncovered-entry accounting is shared by the fold's
leaf build and the repair). When no field the repair builds for a day has a
covered entry, the build stops after one pass: it reads each entry's
section once, about two ranged GETs an entry (three when the footer is
larger than 8 KiB, one when the object has no KEY_IDX section), and
publishes no ref. For a 548-entry day that is up to about 1,096 GETs, derived from the pass rule rather than measured, against
27,400 for the measured logs day at the default budget. A day with no ref
is still missing the field, so every later run of the repair reads it again at the same cost.

### Metrics label-value leaves

With the leaf build on (the default; `--no-fold-key-index-leaves` for
ravel-server and `--no-key-index-leaves` for `ravel-cli catalog fold` turn
it off), every fold, scheduled and on-demand, also builds the metrics
`label_value` leaf from each metrics object's
LABEL_DICT by default. `--no-fold-metrics-label-index` (ravel-server) and
`--no-metrics-label-index` (`ravel-cli catalog fold`) turn it off. With
the leaf build off no leaf is built and the opt-out changes nothing; the
server refuses the opt-out in `--mode gateway`, which runs no fold. While a
tenant has a pending metrics erasure the fold writes no metrics leaf.

The leaf build is one switch per process, so a folder that builds logs or
spans leaves, by default or through `--fold-key-index-leaves`, also builds
metrics leaves. The first fold with the leaf on
reads each metrics object's footer and LABEL_DICT: the Stage 1 acceptance
measurement counted 202,931 GETs for 25,401 objects, about 8
per object, and leaf bytes of 0.77 % of the re-encoded parts' data bytes.
The per-advance cost after that first fold was not measured. Metrics days
sealed before the upgrade carry no leaf: each fold counts them in
`key_index_parts_missing_declared_leaves` and warns until `ravel-cli catalog
fold --rebuild-key-index --signal metrics` attaches it. Pass the opt-out to
keep the previous behavior.

Once a part carries the leaf, a PromQL selector's positive equality values
(`__name__` included) are routed through it before any object is opened,
one routing pass per distinct value, at most `promql_fetch_fanout` passes at
a time, and an object one of them is proven absent from is not read. The
leaf GETs count against `max_s3_requests` and `max_bytes_scanned`. While no
part carries the leaf, nothing is routed. Recent objects above the fold watermark are always read, and nothing
is routed while the snapshot has a pending erasure. `data.stats.segmentsPrunedByLabelIndex` counts the objects no
selector read; the leaf GETs are charged to the `keyIndex` phase and counted
under `signal="metrics"` in `ravel_query_key_index_parts_total` and
`ravel_query_key_index_leaf_gets_total`. The
[query engine spec](../../query-engine.md#the-label-value-route-adr-3694-decision-3)
states the routing rules.

## Per-query budgets

These flags bound what one query can spend. Unset, each resolves at startup:

| Flags | Unset, resolves from |
|---|---|
| `--store-get-concurrency`, `--sql-partition-count`, and `--promql-fetch-fanout` (or the legacy `--fetch-concurrency`, which sets all three) | The core count. |
| `--sql-aggregate-partition-count` | The core count and the store, or the SQL partition count when an operator set that. |
| The two SQL ceilings | Memory: shares of `MemTotal`, capped by the cgroup memory limit when one is known. |
| `--max-segments` | No host resource. It is a fixed 1,000,000 on every host. |
| `--max-series` and `--max-samples` | No host resource. They are a fixed 10,000 and 10,000,000 on every host. |

Set, the flag value is used verbatim, with one reconciliation. The per-query
SQL pool is clamped to an explicit per-tenant ceiling set below it, and the
startup log says so.

The reference-host column is a 16-core, 30 GiB host, the shape that the
published ClickBench run used.

| Flag | Default (unset) | Reference host | Choose against |
|---|---|---|---|
| `--fetch-concurrency` | derived: `max(8, 2 x cores)` <!-- pin-allow: derived: max(8, 2 x cores) --> | 32 | Legacy combined knob: sets `--store-get-concurrency`, `--sql-partition-count`, and `--promql-fetch-fanout` together (source `legacy-flag`). Combining it with any of the three is a startup error naming both flags. |
| `--store-get-concurrency` | derived: `max(8, 2 x cores)`, capped at 64 on a loopback store endpoint (source `derived-loopback-cap` when the cap lowers it) <!-- pin-allow: derived: max(8, 2 x cores), capped at 64 on a loopback store endpoint --> | 32 | Permit count for the one process-wide `GetLimiter` every fetcher (RSEG, RLOG, RSPAN) shares. Host cores and the store's request budget. |
| `--sql-partition-count` | derived: `max(8, 2 x cores)`, capped at 32 on a loopback store endpoint (source `derived-loopback-cap` when the cap lowers it) <!-- pin-allow: derived: max(8, 2 x cores), capped at 32 on a loopback store endpoint --> | 32 | DataFusion `target_partitions` for every SQL session the server builds. While it is derived, the hash exchange under a final grouped aggregate has at least 16 partitions (see below). Host cores and query parallelism vs. per-partition overhead. |
| `--sql-aggregate-partition-count` | derived: 64 on exactly 16 cores (source `derived-16-cores`), capped at 32 on a loopback store endpoint; the SQL partition count on any other core count <!-- pin-allow: derived: 64 on exactly 16 cores --> | 32 (that run reads a loopback store; 64 with a real object store) | Partition count of an exact-typed aggregate statement over `logs` on `/api/v1/sql` (see below). An explicit `--sql-partition-count` or `--fetch-concurrency` sets it to the same value (source `sql-partition-count`). |
| `--promql-fetch-fanout` | derived: `max(8, 2 x cores)` <!-- pin-allow: derived: max(8, 2 x cores) --> | 32 | PromQL/analytics per-query segment fetch fan-out, for metrics and for log selectors (`ravel_log_lines`, `ravel_log_bytes`). Host cores, the store's request budget and memory: a log query holds up to this many log objects at once. When the process memory budget refuses one of them, the query reads the refused object again alone and its remaining objects one at a time, so it fails with a fetch memory error only when one object alone does not fit beside what is reserved already, for example by other queries. It also reads an object again when it stopped reading it because the matches of all its objects together passed `--max-samples`; such a query is refused. A second read repeats requests and bytes, which count against `max_bytes_scanned` and `--max-s3-requests`. |
| `--max-segments` | fixed: 1,000,000 <!-- pin: server:--max-segments --> (host-independent) | 1,000,000 | How many sealed objects a wide scan touches. Only the recent set, roughly the last two hours, is exempt, so a tenant with a lot of sealed history hits this before you expect. Lower it to bound plan width on a host you share with something else. |
| `--max-series` | fixed: 10,000 <!-- pin: server:--max-series --> (host-independent) | 10,000 | Distinct series one PromQL query may materialize. A count that bounds plan width; the bytes behind it are bounded by the memory budget. Process-wide, with no limits-file key. |
| `--max-samples` | fixed: 10,000,000 <!-- pin: server:--max-samples --> (host-independent) | 10,000,000 | Total samples one PromQL query may materialize. Also sizes the range-query selector-cache cap (`2 x max_samples x 16` bytes). Process-wide, with no limits-file key. A distributed query's per-slice response caps do not follow it (see the Budgets section of [the query engine reference](../../query-engine.md)). |
| `--sql-max-query-bytes` | derived: 50% of MemTotal, 256 MiB if memory is unknown <!-- pin-allow: derived: 50% of MemTotal, 256 MiB if memory is unknown --> | 16,106,127,360 | Per-query SQL memory pool ceiling. Process-wide, not per-tenant. The derived value equals the tenant's whole SQL share, so a lone statement may use all of it; concurrent statements still share the per-tenant ceiling. To keep the earlier split, set this flag to half of `--sql-tenant-max-bytes`, 25% of MemTotal. Held at or below `--sql-tenant-max-bytes`: an explicit value here raises a non-explicit (derived or fallback) tenant ceiling to fit, but an explicit tenant ceiling clamps this down and warns. |
| `--sql-tenant-max-bytes` | derived: 50% of MemTotal, 1 GiB if memory is unknown <!-- pin-allow: derived: 50% of MemTotal, 1 GiB if memory is unknown --> | 16,106,127,360 | The multi-tenant isolation bound: SQL memory one tenant may hold across its concurrent queries. Columns a scan is served from the decoded column-block cache (`--decoded-cache-max-bytes`) count against the process memory budget only, not against this ceiling or `--sql-max-query-bytes`. Process-wide, and not itself per-tenant-overridable. |

`--sql-max-query-bytes` and `--sql-tenant-max-bytes` are meaningful only in a
build with the `sql` feature. See
[the query guide](../query.md#operator-configurable-budgets-server-flags) for
worked sizing.

A value of `0` in any of `--fetch-concurrency`, `--store-get-concurrency`,
`--sql-partition-count`, `--sql-aggregate-partition-count`, or
`--promql-fetch-fanout` is a startup error that names that flag. Startup raises
it before any fetcher, engine, or SQL session exists.

A statement sent to `/api/v1/sql` plans at the aggregate partition count when
it reads only `logs`, its aggregates are all exact-typed, and every scan feeds
an aggregate or a `DISTINCT` with no `LIMIT` in between, as in `SELECT body,
count(*) FROM logs GROUP BY body`. `SELECT ts, body FROM logs ORDER BY ts DESC
LIMIT 100` keeps the SQL partition count, and so does an aggregate grouped by
`ts` under an `ORDER BY ts LIMIT` (counting a sort led by keys a filter pins
to one value, or by literals, before `ts`), and every statement on Flight SQL, ES|QL and
MCP. The exact rule is in
[the query engine reference](../../query-engine.md#the-aggregate-partition-count).
The `stats.partitions` object of each `/api/v1/sql` JSON response gives the
count the statement planned at (`planned`) and the rule's outcome (`outcome`:
`aggregate`, `held` or `unclassified`). To plan every statement at one count,
set `--sql-partition-count`.

While the SQL partition count is derived, the hash exchange that feeds a
final grouped aggregate has at least 16 partitions. A high-cardinality
`GROUP BY` then builds smaller final hash tables and fits in less memory, so
on a small host it answers in memory more often instead of taking the spill
retry. Scans and the first partial aggregation keep the derived count, and so
does everything else in the plan below that exchange. A statement with no such
exchange is unchanged: one whose aggregates are not exact-typed, and the spill
retry, which plans without exchanges. So is a statement whose plan pairs the
partitions of two inputs, such as a `UNION` that DataFusion interleaves. `--sql-partition-count` or
`--fetch-concurrency` turns the floor off, so the exchange has the count you
set. There is no flag for the floor itself. Startup logs the widest that
exchange plans, the largest of the SQL partition count, the aggregate partition
count and the floor:

```
INFO performance default resolved setting="sql_first_attempt_partitions" value=16 source="derived-floor"
```

`source` is `derived-floor` when both counts were under 16 and the floor raised
the exchange to 16, `derived` when the larger count is derived, and `flag` when
you set the larger count. When the two counts are equal, the source is the one
`--sql-partition-count` resolved with.

`--sql-bucketed-final-aggregation` (off by default) runs one bucketed stream
per partition of that exchange, and each holds about 17 to 19 MB. On a host
under 8 cores with the count derived, that is 16 streams and about 290 MB per
statement, against about 150 MB at 8. If you turn it on there, size
`--sql-max-query-bytes` for that, or set `--sql-partition-count`.

### SQL ceilings

The two SQL ceilings derive to the same 50% share of `MemTotal`. The
per-query pool nests inside the per-tenant pool, so the per-query share does
not change the total of the tenant.

- Statements that run together share the tenant ceiling.
- A statement that arrives while another holds most of the ceiling gets what
  is left, not a reserved quarter.
- So the SQL memory of one tenant is still at most 50% of `MemTotal`.

The three caches carve the memory budget (`MemTotal` less the overhead
reserve: 2 GiB from 8 GiB of memory up, scaled down below it at the default
ingest ceiling, as described below), not `MemTotal`. The record-cache budget
carves nothing: the record caches charge the shared remainder for what they
hold. So the four ceilings (three carves and the SQL tenant ceiling)
together come to about 80% of `MemTotal` on the reference host
(25,726,854,102 of 32,212,254,720). They come to about 79% (25,426,206,391)
on a loopback store, where the fetcher cache derives at 24%.

### Catalog resolve concurrency

`--catalog-resolve-concurrency` bounds the process, not one query. It is the
ceiling on every object-store request that the catalog resolve path keeps in
flight across every concurrent query: prefix LISTs, commit-record GETs,
snapshot-part GETs, and the postings and column-stats reads that go with
them.

It derives from the same startup resolution, but from query concurrency and
not from cores or memory directly. Unset, it resolves to
`clamp(Q * 128, 128, 4096)` held at an interim 1,024.

- `Q` is `--max-concurrent-queries` when that flag bounds queries.
- `Q` is the same `max(8, 2 x cores)` that the flags above use when queries
  are unbounded.
- `--max-concurrent-queries` is the fleet-wide query ceiling, not a
  per-replica one. So with several replicas, each one sizes its resolve
  ceiling for the queries of the whole fleet and is correspondingly generous.
- 128 is what one shard-hour prefix sustains. So `Q` concurrent resolves over
  `Q` different shard-hours each get the worth of one prefix.

| Configuration | Resolves to |
|---|---|
| `--max-concurrent-queries 1` | 128 |
| `--max-concurrent-queries 4` | 512 |
| Unbounded, 8-core host | 1,024. Its `Q` of 16 derives 2,048, held at the interim cap. |

Set explicitly, the flag value is used verbatim and the interim cap does not
apply to it. `0` and any value above 4,096 are startup errors.

A second bound, which the flag does not reach, holds each individual key
prefix to 128 requests whatever this ceiling is. Every resolve-path request
is bounded this way, keyed by its own key prefix:

- a commit record by its shard-hour prefix
- the parts of a snapshot by the one directory that they share
- its postings and column stats by theirs
- a LIST by the prefix that it lists

So a higher ceiling adds breadth across prefixes and never depth within one.

### Other derived settings

Four more settings are derived the same way:

| Setting | Derived value |
|---|---|
| `--cache-max-bytes` (fetcher cache) | 25% normally, or 24% against a loopback `--s3-endpoint`. 256 MiB if memory is unknown and `--memory-budget-bytes` is unset. |
| `--catalog-cache-max-bytes` (catalog byte cache) | Always a separate 5% ceiling. 256 MiB if memory is unknown and `--memory-budget-bytes` is unset. |
| `--column-stats-cache-max-bytes` (column-statistics cache) | Always a separate 2% ceiling. 64 MiB if memory is unknown and `--memory-budget-bytes` is unset. |
| `--catalog-record-cache-max-bytes` (catalog record caches) | 2% of the budget, never below 90,000,000 bytes (10% on a budget below 900,000,000). None if memory is unknown and `--memory-budget-bytes` is unset. |
| `--gc-max-query-duration` | 11 minutes. |

- Memory is read from the `MemTotal` of `/proc/meminfo` on Linux and is
  "unknown" everywhere else.
- Cores come from the available parallelism of the process, floored at 1.
- Percentages truncate.

### Process memory budget

`--cache-max-bytes` does not derive from raw `MemTotal`, as the two SQL
ceilings do. It derives from a process-wide memory budget. Where possible,
the budget starts from available memory and not from raw total.

| Host | Budget | Logged source |
|---|---|---|
| No cgroup memory limit, and a readable `MemAvailable` | `min(MemTotal - RESERVE, max(FLOOR, MemAvailable + own RSS - RESERVE))`, every subtraction saturating at zero | `derived-available` |
| A cgroup memory limit of the process's own: the only limit is on its own cgroup, or the top cgroup it can see carries one | The smallest limit, capped by `MemTotal`, minus the reserve. `MemAvailable` is not consulted. | `derived-cgroup` |
| A cgroup memory limit that other processes may share: a cgroup above the process's own carries one, and the top cgroup it can see does not | The smaller of the row above and of the budget with no cgroup limit (rows one and four), where `MemAvailable` is replaced by the headroom left under the limits when that is lower or `MemAvailable` cannot be read | `derived-cgroup-shared` |
| No cgroup limit, a readable `MemTotal`, and no readable `MemAvailable` (an unusual Linux kernel or container runtime whose `/proc/meminfo` parses `MemTotal` but not `MemAvailable`) | `MemTotal` minus the reserve | `derived` |
| Neither a readable `MemTotal` nor a cgroup limit (every non-Linux build, or a Linux host with no cgroup limit whose `/proc/meminfo` cannot be read) | No budget is derived: the budget is unlimited | `fallback` |
| `/proc/meminfo` cannot be read but a cgroup limit is set | The limit is the memory figure | `derived-cgroup` |
| `--memory-budget-bytes` is set | The flag value. It overrides every branch above. | `flag` |

Terms in the first row:

- `MemAvailable` is the estimate in `/proc/meminfo` on Linux of the memory
  that a new allocation can claim without swapping.
- `RESERVE` is the overhead reserve: `max(min(2 GiB, memory / 4), held)` of
  the memory it is subtracted from (`MemTotal`, or the cgroup memory limit
  where the row subtracts it from the limit). `held` is what the process holds outside the budget: a
  provisional, uncalibrated 256 MiB baseline, plus the
  `--max-ingest-buffer-bytes` ceiling in `--mode all`, or 2 GiB when that flag
  is `0`, since an unbounded buffer cannot be accounted. `held` wins over the
  2 GiB cap, so the budget, the ingest ceiling and the baseline fit in memory
  at every bounded ceiling.
- At an ingest ceiling of 1.75 GiB or less, the reserve is a fixed 2 GiB from
  8 GiB of memory up. A larger ceiling makes the reserve the ceiling plus
  256 MiB at every size: at `--max-ingest-buffer-bytes 3221225472` it is
  3.25 GiB, so an 8 GiB host derives a budget of at most 4,864 MiB.
- Below 8 GiB, a t3a.small (`MemTotal` 1,912 MiB) reserves 768 MiB in
  `--mode all` at the default 512 MiB <!-- pin: server:--max-ingest-buffer-bytes --> ingest ceiling, for a budget of at most
  1,144 MiB. In `--mode query` and `--mode maintain` it reserves 478 MiB, a
  quarter, for a budget of at most 1,434 MiB.
- `FLOOR` is a 1 GiB floor under the `MemAvailable + own RSS - RESERVE` term
  only, not under the final budget. When the floor binds, startup logs at
  `WARN` with the `MemAvailable` reading that hit it, and names
  `--memory-budget-bytes` as the remedy.
- The outer `min` against `MemTotal - RESERVE` still applies after the floor,
  and keeps the final budget at or below that figure.
- A derived budget below 256 MiB refuses to start. The message names
  `MemTotal` (or the cgroup limit), the reserve, the budget and
  `--memory-budget-bytes`, and `--max-ingest-buffer-bytes` when the ingest
  ceiling set the reserve. A host or container needs 512 MiB of memory to
  clear it in `--mode query` or `--mode maintain`. In `--mode all` it needs a
  bounded ingest ceiling plus 512 MiB: 1 GiB at the default ingest ceiling.
- The resident set of the process counts as available. The kernel does not
  call the resident pages of a process "available", but this process can
  reuse them and does not compete with them.

The cgroup memory limit is the smallest finite limit on the process's own
cgroup or any ancestor up to the cgroup mount point, found from
`/proc/self/cgroup` and `/proc/self/mountinfo`. So a `MemoryMax=` on the
server's systemd unit counts, and so does one on the slice above it. When the
cgroup cannot be resolved, the limit is read at the fixed paths
`/sys/fs/cgroup/memory.max` and
`/sys/fs/cgroup/memory/memory.limit_in_bytes`. A limit above the root of a
private cgroup namespace, such as one on the pod or the slice around a
container, is not visible to the process and is not counted. The
`host profile detected` line at startup names the directory the limit came
from in `cgroup_memory_limit_path`, which is empty when no limit is known.

A limit of the process's own is already its whole share, so a whole-host
`MemAvailable` is the wrong figure to consult there. A shared limit is not:
other processes under it take memory this one then cannot use. The headroom
is the smallest limit minus usage plus inactive file cache over the limited
cgroups, read once at startup.

`--memory-budget-bytes` still goes through the same startup refusal as a
derived budget (below). Use it on a host where this process shares memory
with another process that it cannot see. The available-memory derivation
reads `MemAvailable` once at startup and cannot anticipate a sibling process
that claims memory afterward.

A flag budget subtracts no overhead reserve, and the resident set of the
process can exceed the flag value. The allocator keeps freed pages for
reuse, C libraries allocate outside the budget, and under concurrent query
load some allocations are not yet charged to it. Measured under a
ten-connection concurrent SQL load:

- Heap profiles found up to 12.7 GB of live SQL aggregation and scan state
  not charged to the budget.
- Pages the allocator retained for reuse ranged from 2.5 to 6.6 GB at peak
  (resident minus allocated), before C-library allocations, measured at an
  8 GB budget. Retention follows the allocator's free and reuse churn, not
  the budget value.
- On a 32 GB host shared with an object store, with the flag at 24 GiB
  (25.8 GB), the resident set peaked at 29.2 GB, 3.4 GB above the flag; the
  host's own memory, not the budget, capped that run.

The uncharged query state was measured at a 24 GiB budget at ten concurrent
connections, and it grows with the budget and the concurrency. At that size
and load, the resident set can exceed the flag by about 20 GB
when the charged allocations are near the budget, so leave about that much
between the flag and the memory the other processes leave free. On a host
too small to leave that much, lower the flag or the query concurrency
further, and re-measure on a different budget or load.

What the budget feeds:

- The part of the budget that the three resolved hard carves do not claim
  sizes a shared memory accountant. The per-tenant tracking of the SQL
  executor reserves against that accountant, and so do the catalog record
  caches, for the bytes they hold. So a higher `--cache-max-bytes`
  on a memory-constrained host leaves less headroom for concurrent SQL
  queries, although separate flags configure the two.
- A derived (not explicit-flag) `--sql-max-query-bytes` or
  `--sql-tenant-max-bytes` is also held at or below 90% of that remainder.
  The two SQL ceilings derive from raw `MemTotal`, so without the cap they
  can exceed what the budget leaves after the caches are carved out. An
  explicit flag on either is never capped this way.

The 90% cap binds in these cases:

- An S3 deployment whose effective memory is below about 10.9 GiB (about
  10.3 GiB against a loopback endpoint, whose 24% fetch-cache share leaves a
  slightly larger remainder), cgroup pods included.
- A host with co-resident processes where available memory is well below
  total.

The budget, its three carves, the SQL cap, and the remainder are computed
once at startup from the host profile observed at that moment. Nothing about
them changes while the process runs. A container whose cgroup limit or
available memory changes later is not noticed until the next restart.

Startup refuses when the three hard carves leave no strictly positive
remainder, and the error names each figure. It also refuses an explicit
`--catalog-record-cache-max-bytes` above that remainder, naming the flag and
the remainder; a derived record-cache budget is never refused, since the
record caches decline what the remainder has no room for. `--disable-cache` is exempt: a
process that builds none of the caches claims nothing against the budget, and
the remainder is all of it.

Every mode except gateway (`all`, `query`, `maintain`) needs a derived budget
of at least 256 MiB after the overhead reserve, plus room for what its three
cache ceilings claim.

### Gateway mode memory

`--mode gateway` derives no budget. It builds no query surface and runs no
fold, so nothing in it reads through either cache or reserves against the
accountant.

- No overhead reserve is subtracted for it. So it starts under any cgroup
  memory limit, including one of 2 GiB or less.
- Every mode that buffers ingest (`all` and `gateway`) holds its ingest
  buffers outside the memory budget, bounded by `--max-ingest-buffer-bytes`
  (512 MiB by default), plus allocator and runtime overhead. In `--mode all`
  the overhead reserve covers that bound. A gateway reserves nothing, so size
  its limit above it.
- On a small host, lowering `--max-ingest-buffer-bytes` is the lever in both
  modes: it lowers what a gateway's limit must hold, and in `--mode all` it
  lowers the reserve and leaves a larger budget.
- Its startup log prints one line that says the memory budget is not
  applicable in gateway mode, and its `ravel_memory_budget_bytes` reads
  `u64::MAX`.
- Unless `--catalog-cache-max-bytes` is set, a gateway builds no catalog byte
  cache. Its `/metrics` then carries no `cache="catalog"` series for
  `ravel_cache_hits_total`, `ravel_cache_misses_total`,
  `ravel_cache_resident_entries`, `ravel_cache_resident_bytes` or
  `ravel_cache_max_bytes`.
- Unless `--cache-max-bytes` is set, a gateway builds no fetcher cache, and
  under `--cache-dir` no disk tier for it. Its `/metrics` then carries no
  `cache="fetch"` series for any of those families.
- With neither flag set, no `ravel_cache_*` family renders at all.

In any mode, a `--cache-max-bytes` of `0` builds no fetcher cache.

### Memory metrics

The current state is visible live at `/metrics`:

| Metric | Meaning |
|---|---|
| `ravel_memory_budget_bytes` | The ceiling of the shared accountant. It is the `memory_remainder_bytes` of the startup log: the budget MINUS the three hard carves (the three cache ceilings; the record caches charge this ceiling for what they hold instead of carving their own). It is not the pre-carve `memory_budget_bytes` figure logged beside it. `u64::MAX` means unlimited, which is what any host with unreadable memory reports regardless of the caps set on it. |
| `ravel_memory_reserved_bytes` | The reserved total, split by a `component` label. `fetch` is the bytes held by fetch reservations on the PromQL and SQL paths, including distributed fragment slices and the startup cache warm pass, and by the catalog's snapshot-part and name-postings decodes, both while they are decoded and for as long as the catalog's decoded-output caches keep them (`ravel_catalog_decoded_cache_reserved_bytes` is that cached share). Where the budget is finite, those caches together hold at most 1% of it; a part or postings object larger than that is decoded for each query that needs it and not cached. `fetch` also holds the entries of the catalog's commit-record and compaction-record caches, which charge it for the bytes they hold up to `--catalog-record-cache-max-bytes`, above it only where the per-cache floors keep entries, and which no memory pressure evicts (`ravel_catalog_record_cache_held_bytes` is that share). `sql` is the rest of the reserved total: what the per-tenant accountants of the SQL executor hold. |
| `ravel_memory_handoff_overlap_bytes` | The part of the `fetch` share whose bytes went through the read cache, hit or miss, whether or not the cache kept them. `0` when no read cache is configured. |

`--cache-max-bytes` has a limited effect on how many times a logs statement
moves the bytes of a given object. The plan-phase whole-object read of a
query (the `has_word`/text and other skip-index-undecidable fallback) is
carried into the scan for a bounded number of segments, whatever the cache
size. Those objects cross the wire once. The bound is the SQL partition count
times object size, not the corpus. So an undersized `--cache-max-bytes` can
still turn the one wire GET of the remaining segments into two.

### Resolved values at startup

Every resolved value is logged once at startup with the source that it came
from:

| Source | Meaning |
|---|---|
| `flag` | The operator set it, and it is used verbatim. On `memory_budget_bytes`, it means that `--memory-budget-bytes` won over every derivation branch. A `flag` or `fallback` budget subtracts no overhead reserve, so the `memory_overhead_reserve_bytes` line is printed only on a derived source. |
| `legacy-flag` | No flag for this setting, but the legacy `--fetch-concurrency` was set and its value is used. |
| `derived` | Computed from the host profile, or from a host-independent rule. |
| `default` | `rlog_unit_cpu_low_priority`: no flag was set and the server's fixed default is used. The spill lines above use it too. |
| `unit-cpu-budget` | `rlog_unit_cpu_low_priority` only: `--maintain-unit-cpu-budget` was given without `--maintain-unit-cpu-low-priority`, which turns the setting off. |
| `derived-loopback-cap` | The store is a loopback endpoint and neither the knob's own flag nor `--fetch-concurrency` was set, so a derived value above the cap is lowered to it. On `store_get_concurrency` the cap is 64; on `sql_partition_count` and `sql_aggregate_partition_count` it is 32. |
| `derived-16-cores` | `sql_aggregate_partition_count` only: the host has exactly 16 cores and the SQL partition count is derived, so the value is 64. |
| `sql-partition-count` | `sql_aggregate_partition_count` only: `--sql-partition-count` or `--fetch-concurrency` was set, and this count has the same value. |
| `derived-available` | `memory_budget_bytes` only: no cgroup limit, derived from `MemAvailable`. |
| `derived-cgroup` | `memory_budget_bytes` only: a cgroup memory limit of the process's own is present, so the budget is that limit minus the reserve, ignoring `MemAvailable`. Also a shared limit on a host whose `MemTotal` cannot be read. |
| `derived-cgroup-shared` | `memory_budget_bytes` only: the cgroup memory limit is one other processes may share, so the budget is the smaller of that limit minus the reserve and the budget derived with no limit, with the headroom under the limits in place of `MemAvailable` when it is lower. |
| `budget-carve` | A fixed share of `memory_budget_bytes` and not of raw `MemTotal`. The three cache ceilings resolve to this on a host whose memory could be read or whose budget was set with `--memory-budget-bytes`; the record-cache budget, a share of the same budget that is charged rather than carved, resolves to `derived` there. |
| `budget-carve-loopback` | The 24% share of the fetcher cache. It is resolved in place of `budget-carve` when the store is `s3` against a loopback endpoint and `--cache-max-bytes` is unset. |
| `fallback` | No flag and no readable `MemTotal`, so the compiled-in constant is used. |

To see what a process runs with, without reading the unit file, run
`journalctl -u ravel-server | grep 'performance default resolved'`:

```
INFO performance default resolved setting="fetch_concurrency" value=32 source="derived"
INFO performance default resolved setting="store_get_concurrency" value=32 source="derived"
INFO performance default resolved setting="sql_partition_count" value=32 source="derived"
INFO performance default resolved setting="sql_aggregate_partition_count" value=64 source="derived-16-cores"
INFO performance default resolved setting="promql_fetch_fanout" value=32 source="derived"
INFO performance default resolved setting="max_segments" value=1000000 source="derived"
INFO performance default resolved setting="cache_max_bytes" value=7516192768 source="budget-carve"
INFO performance default resolved setting="catalog_cache_max_bytes" value=1503238553 source="budget-carve"
INFO performance default resolved setting="column_stats_cache_max_bytes" value=601295421 source="budget-carve"
INFO performance default resolved setting="catalog_record_cache_max_bytes" value=601295421 source="derived"
INFO performance default resolved setting="memory_budget_bytes" value=30064771072 source="derived"
INFO performance default resolved setting="memory_overhead_reserve_bytes" value=2147483648 source="derived"
INFO performance default resolved setting="memory_hard_caps_bytes" value=9620726742 source="derived"
INFO performance default resolved setting="memory_remainder_bytes" value=20444044330 source="derived"
INFO performance default resolved setting="sql_max_query_bytes" value=16106127360 source="derived" clamped=false remainder_capped=false
INFO performance default resolved setting="sql_tenant_max_bytes" value=16106127360 source="derived" raised=false remainder_capped=false
INFO performance default resolved setting="gc_max_query_duration" value_ms=660000 source="derived"
```

In this example, `source="derived"` on `memory_budget_bytes` means that
`MemTotal` was readable on this host but `MemAvailable` was not. The budget
is `MemTotal` minus the reserve.
[Process memory budget](#process-memory-budget) lists the other sources. A
`fallback` budget is unlimited, regardless of any cache or SQL caps set on
the host.

For the `derived-available` case,
[`docs/internal/clickbench.md`](../../internal/clickbench.md#deriving-the-reference-sizes)
has a worked example from a real measured host, including the SQL-pool cap at
90% of the remainder.

When `MemAvailable` plus the resident set of this process puts the budget
below the 1 GiB floor, one extra line appears inside the block above. It
comes after the `memory_remainder_bytes` line and before the two SQL pool
lines:

```
WARN memory_budget_bytes was held at MEMORY_BUDGET_FLOOR_BYTES: MemAvailable, or the headroom under a shared cgroup memory limit when that is lower, plus this process's own resident set left little or no room after the overhead reserve, most likely a co-resident process claiming most of the memory; the subsequent min against MemTotal, or a shared cgroup memory limit, less the overhead reserve can still clip memory_budget_bytes below this floor; set --memory-budget-bytes to size the budget explicitly memory_budget_bytes=1073741824 mem_available_bytes=2147483648 cgroup_headroom_bytes=0 own_rss_bytes=0
```

## Background

Decision records behind the choices on this page:
[credential scoping](../../adrs/0055-storage-credential-scoping.md),
[tenant-scoped credentials and control-plane protection](../../adrs/0072-tenant-scoped-credentials-and-control-plane-protection.md),
[encryption posture](../../adrs/0062-encryption-posture-and-evidential-audit.md),
[instance-role credentials](../../adrs/0106-s3-instance-role-credentials.md),
[selective subject erasure](../../adrs/0064-selective-subject-erasure.md),
[tenant admission control](../../adrs/0051-tenant-admission-control.md),
[fleet-global admission reconciliation](../../adrs/0057-fleet-global-admission-reconciliation.md),
[gzip ingest](../../adrs/0084-otlp-gzip-ingest.md),
[the read cache tier](../../adrs/0046-read-cache-tier.md),
[fail-closed isolation and startup invariants](../../adrs/0050-fail-closed-isolation-and-startup-invariants.md),
[age-based retention](../../adrs/0019-age-based-retention.md),
[compliance and custody](../../adrs/0042-compliance-custody.md),
[request-cost-aware fetching](../../adrs/0996-request-cost-aware-fetching.md),
[the request-cost latency knob](../../adrs/0904-request-cost-latency-knob.md),
[logs postings](../../adrs/0049-rlog-postings.md),
[typed attribute columns](../../adrs/0090-typed-attribute-columns-logs-sql.md),
[wide-schema load](../../adrs/0100-wide-schema-load-and-sql-latency.md),
[operator-configurable query budgets](../../adrs/0088-operator-configurable-query-budgets.md),
[who may run DDL](../../adrs/2040-parquet-tables-queried-in-place.md),
and [who may call the IPCrypt SQL functions](../../adrs/2993-ipcrypt-attribute-pseudonymization.md).

The key-index repair cost figures under "Key-index repair cost and budget"
are measured on issue #4347.
