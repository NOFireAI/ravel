# Cost ledger

## Inputs

- before: `before.prom`, the scrape carries no time
- after: `after.prom`, the scrape carries no time
- interval: not known, a scrape carries no time
- mode: `all`
- inventory: `inventory.json`, store `s3`, prefix "", taken at Unix ms 1798502400000. The command cannot check that the inventory and the scrapes are of the same bucket and the same time.
- store cost profile: `profile.toml`

## Price profile

```toml
name = "fixture-prices"
put_class_nanodollars = 5000
get_class_nanodollars = 400
delete_class_nanodollars = 100
transfer_nanodollars_per_gib = 0
retrieval_nanodollars_per_gib = 10000000
[storage_nanodollars_per_gib_month]
STANDARD = 23000000
STANDARD_IA = 12500000
```

The request cost of a row is its attempts times the profile's price for the class they bill in. Attempts and not calls: a retry is a request too. The request cost is an upper bound: an attempt is counted before it is sent, so one that got a 5xx or no answer is priced, and AWS does not bill a request that it answers with a 5xx, 503 Slow Down included. It bills most 4xx. The bound is loosest under throttling. A multipart abort is priced as a delete. The byte cost of a get is its payload bytes times the profile's transfer and retrieval prices; other operations have none.

Costs are summed and divided exactly. Each printed cost is rounded down once, from its exact value, to a whole nanodollar, so a printed sum can be higher than the sum of the printed rows.

## Store requests by task and operation

| Task | Operation | Calls | Cancelled calls | Attempts | Attempts by kind | Retries | Failed calls by class | Bytes | Wire bytes sent | Wire bytes received | Request cost | Byte cost | Cost |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| ingest | put | 1000 | 1 | 1025 | multipart_abort 1, multipart_complete 2, multipart_create 2, multipart_part 10, whole 1010 | 12 | already_exists 3, throttled 1 | 971500000 | 983000000 | 4096 | $0.005120100 | not priced | $0.005120100 |
| ingest | get | 50 | 0 | 50 | whole 50 | 0 | not_found 40 | 1024 | 0 | 9000 | $0.000020000 | $0.000000009 | $0.000020009 |
| compaction | put | 4 | 0 | 4 | whole 4 | 0 | - | 2147483648 | 2147483648 | 0 | $0.000020000 | not priced | $0.000020000 |
| compaction | get | 20 | 0 | 65 | range 60, whole 5 | 1 | - | 3221225472 | 0 | 3221225984 | $0.000026000 | $0.030000000 | $0.030026000 |
| maintenance | list | 6 | 0 | 7 | whole 7 | 1 | - | 0 | 0 | 60000 | $0.000035000 | not priced | $0.000035000 |
| maintenance | delete | 30 | 0 | 30 | whole 30 | 0 | - | 0 | 0 | 0 | $0.000003000 | not priced | $0.000003000 |
| fold | put | 3 | 0 | 3 | whole 3 | 0 | precondition_failed 1 | 30000 | 30000 | 200 | $0.000015000 | not priced | $0.000015000 |
| resolve | list | 10 | 0 | 10 | whole 10 | 0 | - | 0 | 0 | 100000 | $0.000050000 | not priced | $0.000050000 |
| plan | get | 8 | 0 | 8 | whole 8 | 0 | - | 8192 | 0 | 8192 | $0.000003200 | $0.000000076 | $0.000003276 |
| probe | get | 16 | 0 | 16 | range 16 | 0 | - | 65536 | 0 | 65536 | $0.000006400 | $0.000000610 | $0.000007010 |
| scan | get | 100 | 3 | 200 | range 180, whole 20 | 2 | timeout 1 | 1073741824 | 0 | 1073741831 | $0.000080000 | $0.010000000 | $0.010080000 |
| harness | get | 1 | 0 | 1 | whole 1 | 0 | - | 0 | 0 | 0 | $0.000000400 | $0.000000000 | $0.000000400 |
| control | head | 5 | 0 | 5 | whole 5 | 0 | - | 0 | 0 | 0 | $0.000002000 | not priced | $0.000002000 |
| control | list_delimited | 2 | 0 | 2 | whole 2 | 0 | - | 0 | 0 | 700 | $0.000010000 | not priced | $0.000010000 |
| all | all | 1255 | 4 | 1426 | multipart_abort 1, multipart_complete 2, multipart_create 2, multipart_part 10, range 256, whole 1155 | 16 | already_exists 3, not_found 40, precondition_failed 1, throttled 1, timeout 1 | 7414055696 | 3130513648 | 4295215539 | $0.005391100 | $0.040000696 | $0.045391796 |

52 more pairs of task and operation have no figure other than zero.

Idempotency probe GETs, in the `ingest` `get` row too: logs 26, spans 3.

Bucket-protection control plane, in no row and no total: 3 requests, $0.000001200 at the GET-class price.

## Ingest data PUTs by flush trigger

| Trigger | Signal | Data objects put | Body bytes |
|---|---|---|---|
| size | metrics | 100 | 800000000 |
| age | logs | 300 | 150000000 |
| age_adaptive | metrics | 50 | 20000000 |
| arrival | logs | 20 | 1000000 |
| manual | spans | 1 | 500 |
| all | all | 471 | 971000500 |

13 more pairs of trigger and signal are zero.

## Unit costs

- Per billion rows: $7.343013623. Tasks: ingest, $0.005140109. Rows admitted into shard buffers: 700000 (logs 250000, metrics 400000, spans 50000). The rows are those that the shard buffers took, not committed rows. A row whose flush later failed is counted, so the figure can read low. A row still buffered at the second scrape is counted while its PUTs are not yet issued, so the figure can read low. A row buffered before the first scrape and flushed after it is not counted while its PUTs are, so the figure can read high.
- Per 1,000 queries: $0.202805732. Tasks: resolve, plan, probe, scan, $0.010140286. Queries: 50 (background 10, interactive 40). The queries are those that completed and reported accounting. The cost includes the requests of queries that failed, timed out or were cancelled, so the figure can read high. A Flight SQL statement counts once when it is planned and once for each result stream, also one that failed, so with Flight SQL the figure can read low. The queries of alert rules are in the cost and not in the divisor. The figure is over all workload classes: store cost is not split by class.
- Per retained GiB-month: $0.020576923. No task: the storage table below.

Background cost, in no unit cost:

- compaction: $0.030046000, attempts 69
- maintenance: $0.000038000, attempts 37
- fold: $0.000015000, attempts 3
- control: $0.000012000, attempts 7
- total: $0.030111000

Apart, in no unit cost and not background:

- harness: $0.000000400, attempts 1
- unattributed: $0.000000000, attempts 0
- total: $0.000000400

## Storage at rest

| Storage class | Objects | Bytes | Cost per month |
|---|---|---|---|
| STANDARD | 120 | 10737418240 | $0.230000000 |
| STANDARD_IA | 4 | 3221225472 | $0.037500000 |
| all | 124 | 13958643712 | $0.267500000 |

Complete: yes.

## Not measured

- attempts the provider did not bill (5xx and unanswered): they are priced, because attempts are counted before they are sent, not by their answer.
- KMS requests: the object store sends them, not Ravel, and no family counts them.
- CPU and memory: the profile has no price for them.
- network path charges (transfer, NAT, cross-zone): a scrape does not say which path a byte took; the transfer price of the profile, when it has one, is applied to the payload of every get.
- bytes of error bodies nobody read: wire bytes are counted as they are read.
- requests of processes not scraped: the two scrapes are of one process.
- minimum billable sizes and durations of storage classes: the storage cost is the listed bytes times the price.

## Bill

- file: `bill.csv`, 31 rows
- bucket: `ravel-cost-fixture`
- window: from 2026-12-28T00:00:00Z to 2026-12-28T03:00:00Z, the end not included. The window was not checked against the scrapes, because a scrape carries no time.
- the Amazon S3 request rows of tier 1 or 2 in the files, of any bucket: the earliest starts at 2026-12-27T23:00:00Z, the latest ends at 2026-12-29T01:00:00Z
- rows used: 21. Rows left out: 2 of products other than Amazon S3, 3 of other buckets, 1 of no bucket, 2 of the bucket outside the window, and of the bucket with another line item type: Credit 1, Tax 1

### Requests of tier1

| Operation | Billed requests | Counted attempts | Billed minus counted | Billed cost |
|---|---|---|---|---|
| PutObject | 1009 | 1017 | -8 | $0.005448600 |
| InitiateMultipartUpload | 2 | 2 | 0 | $0.000010800 |
| UploadPart | 10 | 10 | 0 | $0.000054000 |
| CompleteMultipartUpload | 0 | 2 | -2 | $0.000000000 |
| ListBucket | 23 | 19 | 4 | $0.000124200 |
| ListMultipartUploads | 4 | no attempt maps to it | named by the bill | $0.000021600 |
| all | 1048 | 1050 | -2 | $0.005659200 |

- residual, billed minus counted: -2 requests
- named by the bill: 4 requests, $0.000021600
- named by the caller: 0 requests
- unexplained, the residual minus what is named: -6 requests, inside the band -10..0
- billed $0.005659200, the counted attempts at the prices of the profile $0.005250000, difference $0.000409200

### Requests of tier2

| Operation | Billed requests | Counted attempts | Billed minus counted | Billed cost |
|---|---|---|---|---|
| GetObject | 343 | 340 | 3 | $0.000147490 |
| HeadObject | 7 | 5 | 2 | $0.000003010 |
| ReadBucketPolicy | 8 | no attempt maps to it | named by the bill | $0.000003440 |
| ReadLocation | 16 | no attempt maps to it | named by the bill | $0.000006880 |
| all | 374 | 345 | 29 | $0.000160820 |

- residual, billed minus counted: 29 requests
- named by the bill: 24 requests, $0.000010320
- named by the caller: 2 requests
  - 2: store qualify, run from the operator's shell
- unexplained, the residual minus what is named: 3 requests, inside the band 0..5
- billed $0.000160820, the counted attempts at the prices of the profile $0.000138000, difference $0.000022820

Attempts in no tier, the deletes and multipart aborts, for which AWS bills no row: 31.

The costs of the bill are read as whole units of 10^-18 dollars and summed exactly. Each printed cost of this section is rounded down once, from its exact value, to a whole nanodollar, and a negative one to the next lower.

### Billed and not joined

Where a usage type has no reason of its own, the ledger has no count in that unit, or of that request tier, for that window. A row that covers a day is here when the day starts in the window, with the usage of the whole day.

| Usage type | Operation | Amount | Unit | Billed cost |
|---|---|---|---|---|
| EUC1-DataTransfer-In-Bytes | PutObject | 0.915 | GB | $0.000000000 |
| EUC1-DataTransfer-Out-Bytes | GetObject | 0.00000046 | GB | $0.000000041 |
| EUC1-Requests-SIA-Tier2 | GetObject | 6 | Requests | $0.000006000 |
| EUC1-TimedStorage-ByteHrs | StandardStorage | 0.0131506849 | GB-Mo | $0.000322191 |

- EUC1-Requests-SIA-Tier2: The server does not know the storage class of an object, so its attempts on objects of this class are counted in tier 1 or tier 2.

### How to read the residuals

- The bill is in whole hours and holds every billed request to the bucket in them, from any process, so a request of another process (the CLI that qualified or listed the bucket, a console, a scanner) is in billed and not in counted.
- Counted is attempts, so a request answered with a 5xx is in counted and not in billed, which pulls the residual below zero.
- Requests on objects of a storage class other than STANDARD are billed under usage types of their own, such as Requests-SIA-Tier1, which are listed as not joined, while the ledger counts their attempts in tier 1 or tier 2, which pulls the residual below zero.
- Requests that the server sent before the first scrape or after the second, inside the window, are in billed and not in counted.
- AWS can add rows for an hour after a delivery, so a residual read from a delivery inside the billing month is not final.
