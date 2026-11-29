# Antithesis workloads

Each directory here is one Antithesis workload: its compose config, driver,
images and launch scripts, with a README that states what it tests and how to
build, run and launch it. `reshard-ownership` is the exception: it is a
profile of `catalog-maintenance`, run by that workload's scripts and driver
crate, and holds only its compose config, its README and its weekly marker.

| Workload | Tests |
|---|---|
| [ingest-durability](ingest-durability/README.md) | the ingest acknowledgement and visibility contract (docs/consistency-model.md) under faults (the `commit` TLA+ area) |
| [store-contract](store-contract/README.md) | the object-store contract (docs/object-store-contract.md, the `common` TLA+ area) against RustFS under faults, through Ravel's own `S3Store` and no ravel-server |
| [catalog-maintenance](catalog-maintenance/README.md) | fold, compaction and the sweep running concurrently against live ingest under faults, on one shared bucket (the `catalog` and `maintenance` TLA+ areas; its `maintenance` mutants run in both profiles) |
| [lifecycle-gc](lifecycle-gc/README.md) | selective subject erasure (ADR-0064), legal holds (ADR-0042) and the GC of superseded and retired objects against live ingest under faults (the `lifecycle` TLA+ area) |
| [reshard-ownership](reshard-ownership/README.md) | the catalog-maintenance workload with its tenant resharded from 4 to 6 shards and back while it runs (the `resharding` and `maintenance` TLA+ areas, plus the `catalog` area of the workload it runs whole) |

Ravel's own binaries report Antithesis assertions through `crates/ravel-invariant`
(ADR-4326, docs/adrs/4326-tla-invariants-as-antithesis-properties.md). Its
`antithesis` feature links the SDK and its `antithesis-mutants` feature compiles
the mutant switches in; ravel-server and ravel-cli forward both. No published
build enables either (scripts/guards/check-release-profile.sh). A binary built
with `antithesis-mutants` reads `RAVEL_ANTITHESIS_MUTANT` once at start and
refuses to start on a name outside `ravel_invariant::mutant::MUTANTS`.
