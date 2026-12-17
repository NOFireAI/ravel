#!/usr/bin/env bash
# Run one MetricsBench profile end to end against this directory's compose
# stack (the comparators plus the ravel.yml overlay), stamp what ran, and fail
# loudly (ADR-0927, epic #2821).
#
# Usage:
#   run.sh --profile NAME
#     (--ravel-image REF@sha256:DIGEST | --ravel-image REF --ravel-image-id sha256:ID)
#     --ravel-source-commit SHA --bin-dir DIR --out-dir DIR
#     [--anchor-ms N] [--passes N] [--reps N] [--keep] [--ravel-only]
#     [--rss-band CONTAINER:MIN_BYTES:MAX_BYTES]...
#     [--ravel-objects-band MIN:MAX]
#     [--diagnostic-prometheus-max-samples N] [--folded-catalog-get-max-fraction F]
#     [--folded-catalog-get-floor N]
#     [--real-s3-bucket-prefix PREFIX --real-s3-region REGION]
#     [--resume-l1-from DIR --resume-source-run RUN_ID]
#   run.sh --readback-kept --ravel-image REF@sha256:DIGEST --ravel-source-commit SHA
#     --out-dir DIR --real-s3-bucket-prefix PREFIX --real-s3-region REGION
#     --readback-source DIR --statements FILE [--statements FILE]... [--bin-dir DIR]
#     [--collector] [--keep]
#
# The Ravel image comes in one of two forms, and stamps.json says which ran
# (ravel_image.kind):
#
#   published    --ravel-image REF@sha256:DIGEST, a registry image pinned by
#                its digest. The only form a comparable run may use.
#   local-build  --ravel-image REF --ravel-image-id sha256:ID, an image built
#                on this host (it has no registry digest), named by a local
#                tag and identified by its content: `docker image inspect
#                REF` must report Id equal to ID. Accepted with --profile ci
#                only, the nightly's non-comparable profile; a local-build
#                run is never publishable.
#
# Steps, in order; the first failure stops the run, except a failed ingest
# verification (see ingest):
#
#   (refusals)  a --ravel-image without an @sha256: digest and no
#               --ravel-image-id, a --ravel-image-id that is not sha256:<64
#               hex>, given with a profile other than ci, or not the Id
#               `docker image inspect` reports for --ravel-image, a bin
#               missing from --bin-dir, an out-dir that already holds a run's output, a
#               profile the workload does not declare, an off-grid anchor, or
#               a metricsbench compose project (containers or volumes) left
#               from an earlier run, a Docker engine arch (docker version
#               Server.Arch, else uname -m when the engine does not answer)
#               other than amd64/x86_64 or arm64/aarch64, or neither
#               sha256sum nor shasum on PATH; nothing is started
#   stamps      <out>/stamps.json, written before the first step and completed
#               at the end, whatever the outcome
#   fetch-s3s-fs  the s3s-fs binary the s3s service runs (ADR-0927 amendment
#               2026-10-29): the cached copy for the engine's arch if its
#               sha256 equals the pinned constant below, else the release asset
#               downloaded and checked against it; any other sha256 is
#               refused with exit 65 before anything starts. Its path is
#               exported as S3S_FS_BIN and stamped (object_store)
#   fold-flags  the main image's ravel-cli catalog fold --help, read with
#               docker run --rm --network none into <out>/fold-flags.help.txt
#               (no stack needed). An image built after issue #4200 builds
#               key-index leaves by default and lists --no-key-index-leaves
#               as an option; then that flag is the leaf-off flag. One that
#               does not list it builds no leaf unless asked, and the
#               leaf-off flag is empty. The folds meant to build no leaf
#               (fold, stage1-fold, stage1-extra-hour-fold-off) pass it; the
#               folds that pass --key-index-leaves or --rebuild-key-index
#               are unchanged. Stamped as key_index_leaves_flag: the flag,
#               the spelling (opt-out or opt-in), which of the two leaf flags
#               the help lists, the image, command and help file. A probe
#               that exits non-zero fails the step before up. Not run in a
#               diagnostic run, which stamps it not applicable
#   up          docker compose up -d of docker-compose.yml plus ravel.yml,
#               RAVEL_IMAGE and S3S_FS_BIN set
#   qualify     the one-shots createbuckets and ravel-qualify exited 0
#   image       the Ravel image as docker image inspect resolves it: a
#               published image must list the digest the reference names, a
#               local build must still have the Id --ravel-image-id names
#   ready       every engine answers its readiness URL
#   sampler     a background loop appends each compose container's memory use
#               (docker stats --no-stream) to <out>/memory.jsonl, one sample
#               every SAMPLE_INTERVAL seconds after the previous one ends
#   ingest      metricsbench_ingest into all four portable endpoints, read back
#               through their query URLs, into <out>/ingest.json; Ravel's
#               bearer token goes through --ravel-bearer-token-env. When
#               the bin exits non-zero and ingest.json still holds a row
#               whose read-back failed or that stalled, ingest is stamped
#               failed (failed_step) and the run goes on through every later
#               step as a diagnostic: query gets
#               --diagnostic-after-failed-ingest, validate must refuse the
#               report it writes, and the run exits 70 naming ingest. A
#               later step that fails is listed in failed_after_ingest and
#               ends the run there, with the same exit; that includes query
#               itself, which refuses when the failed row is the Prometheus
#               oracle's (no report.json, no validate or memory step).
#               Any other ingest failure stops the run
#   mimir-readiness  the ingest row for mimir read back what it accepted
#               (after a failed ingest verification, stamped and not checked)
#   objects     Ravel's bucket (ravel-metricsbench through http://s3s:9000, or
#               <PREFIX>-ravel on the regional AWS endpoint in the real-S3
#               lane) listed by aws s3api list-objects-v2 in the createbuckets
#               service with its entrypoint overridden, every page; the keys
#               counted and summed by kind into <out>/ravel-objects.json and
#               stamped (ravel_objects): data (t/*/m/l0/*.rseg), l1
#               (t/*/m/l1/*.rseg), commit (t/*/m/c/), qualify (sys/qualify/), other, and total. A
#               failed or truncated listing fails the step. With
#               --ravel-objects-band MIN:MAX the data count, and only it,
#               must lie in [MIN, MAX]; otherwise the step fails
#   capture    capture-effective-config.sh into <out>/effective-config.json
#   provenance  metricsbench_report provenance into <out>/provenance.json
#   fold-state  ravel_catalog_fold_last_success_timestamp_seconds from Ravel's
#               /metrics, stamped. The same scrape is kept as
#               <out>/ravel-metrics-at-query.txt, and Mimir's /metrics is
#               scraped beside it into <out>/mimir-metrics-at-query.txt
#   query       metricsbench_query against all four engines into
#               <out>/report.json, with the per-entry ULP gaps and oracle
#               retries in <out>/diagnostics.json. Once it has written the
#               report, Ravel's and Mimir's /metrics are scraped again into
#               <out>/ravel-metrics-after-query.txt and
#               <out>/mimir-metrics-after-query.txt. The four scrapes are
#               ADR-0927's 2026-11-04 cache-state disclosure (each engine's
#               after scrape less its before scrape). Their outcomes are
#               stamped as query_scrapes, each "ok" or why not; a failed
#               scrape never fails the run, and a failed new scrape leaves
#               no file
#   validate    metricsbench_report validate <out>/report.json
#   memory      the sampler stopped, <out>/memory-summary.json written (peak
#               and final bytes per container, OOMKilled from docker inspect),
#               every --rss-band checked. In a full run a failure here is
#               stamped in deferred_failures and the run goes on to the four
#               steps below before it exits (see after the list)
#   stop        docker compose stop ravel-server: the fold below runs with
#               --writers-stopped, which ADR-2677 decision 1 makes safe only
#               once the writer has exited. Stamped as ravel_restart
#   fold        ravel-cli catalog fold --signal metrics --writers-stopped and
#               the leaf-off flag (see fold-flags), run through `docker
#               compose run` on the ravel-qualify service (so it reads the
#               same store as the server in either lane), into
#               <out>/fold.out. Fails unless key_index_leaves_written is 0
#               (a report without that line predates key-index leaves and
#               passes), seal_through_hour is Some(N) and watermark_hour is
#               at or after the hour the ingest step ended in. Stamped as ravel_catalog_fold_writers_stopped. A failed
#               fold ends the run with the server still stopped
#   start       docker compose up -d --no-deps --no-recreate ravel-server:
#               the stopped container alone, since compose start would also
#               rerun the one-shot createbuckets and ravel-qualify. Then its
#               readiness URL answers 200 as in ready. Stamped as
#               ravel_restart
#   readback-folded  Ravel's /metrics scraped into
#               <out>/ravel-metrics-before-folded-readback.txt,
#               metricsbench_ingest --readback-only for the Ravel row into
#               <out>/readback-folded.json, /metrics scraped again into
#               <out>/ravel-metrics-after-folded-readback.txt. Fails on a
#               non-zero exit or a missing scrape. Stamped as readback_folded
#               with the GET and commit-record cache deltas between the scrapes.
#               Also fails when the GETs the fetch cache did not cause
#               (catalog_get_delta) exceed --folded-catalog-get-floor
#               (default 64) plus --folded-catalog-get-max-fraction
#               (default 0.05) times the data objects the objects step listed
#               (data_objects_listed, data.count in <out>/ravel-objects.json),
#               or when either figure cannot be read. A limit at or above
#               data_objects_listed cannot tell a folded read from an
#               unfolded one; that is stamped not discriminating and passes.
#               The flush counters' sum in <out>/ravel-metrics-at-query.txt
#               is stamped beside it as data_objects_flushed, a cross-check
#               the limit does not use
#
# stop, fold, start and readback-folded also run after a failed ingest
# verification, when the Ravel row itself has no row_failure and did not
# stall; a failure there is listed in failed_after_ingest. Otherwise the four
# are skipped and their stamps say why.
#
# A failed memory step (an --rss-band breach or an OOM-killed container) does
# not stop them: it is listed in stamps.json as deferred_failures, the four run
# as above, and the run then exits for the memory failure (75 naming memory, or
# 70 naming ingest with memory in failed_after_ingest after a failed ingest
# verification). A folded step that fails after it exits 70 naming that step
# instead, as without the memory failure.
#
# With MB_STAGE1=1 in the environment (ADR-3694 Stage 1, issue #3968; ci and
# cardinality, and history when MB_STAGE1_ARMS is exactly l1 and the control
# arm is off; any other profile is refused with exit 65, and a diagnostic run
# is a usage error) ravel-server runs with
# --fold-key-index-leaves and the metrics label index off from up onward:
# RAVEL_SERVER_EXTRA_FLAGS, which ravel.yml appends to the server's
# entrypoint, is set to it (it is empty otherwise, so the default command line
# is unchanged).
#
# The label index's flag spelling depends on the image. An image built before
# issue #4145 builds no metrics label_value leaf unless asked
# (ravel-server --fold-metrics-label-index, ravel-cli catalog fold
# --metrics-label-index); one built after builds it by default wherever leaves
# are built and takes an opt-out (--no-fold-metrics-label-index,
# --no-metrics-label-index). Before up, step stage1-flags reads each binary's
# --help (docker run --rm --network none on the main image's ravel-server and
# ravel-cli catalog fold, and on the control image's ravel-server when the
# control arm is on) and picks the spelling it lists; one that lists neither
# or both fails the step, since the label index's state on that binary is
# then unknown. "Label index on" below means the opt-in on an old binary and
# no flag on a new one; "off" means no flag on an old binary and the opt-out
# on a new one. The resolved flags are stamped as stage1.label_index_flags and
# stage1.server_flags_up, _unrouted, _routed and _control.
#
# The main report.json's provenance then carries
# comparable=false and a comparability_reason naming those flags. After
# readback-folded, and only when it ran, these steps follow, each failure
# ending the run with exit 70 naming it. Every ravel-server recreate below is
# compose up -d --no-deps --force-recreate ravel-server with
# RAVEL_SERVER_EXTRA_FLAGS set as named, then its readiness URL answering 200;
# each passes --disable-fold, so from stage1-fold onward only stage1-fold and
# stage1-leaves change the snapshot (stamped as stage1.background_fold):
#
#   stage1-fold  ravel-server recreated with --disable-fold
#               --fold-key-index-leaves and the label index off (the unrouted
#               flags, stamped as stage1.fold_restart), then
#               ravel-cli catalog fold --signal metrics --json on
#               ravel-qualify, with the leaf-off flag (see fold-flags) and no
#               --writers-stopped, into
#               <out>/stage1-fold.json; stamped as stage1.fold with its wall time
#   stage1-unrouted  refused unless stage1.fold reports
#               key_index_leaves_written 0. Then ravel-server recreated with
#               the same flags (stamped as stage1.unrouted_restart). Then ravel-cli catalog inspect
#               --signal metrics into <out>/stage1-unrouted.inspect.txt,
#               stamped as stage1.unrouted_catalog: the HEAD's watermark_hour,
#               its part count and the parts carrying a label_value key-index
#               leaf ref, with the source named; the step is refused when that
#               text cannot be read, the stamp cannot be written or its
#               leaf part count read back as a whole number, or any part
#               carries such a leaf. Then
#               metricsbench_query against Prometheus and Ravel with the full
#               corpus and --passes/--reps, --pass-label folded-unrouted and a
#               fold_state naming those figures and the server flags, into
#               <out>/stage1-unrouted/ (report.json, diagnostics.json,
#               provenance.json), then the cold pass's selection (see
#               cold_ravel_diagnostic) the same way into
#               <out>/stage1-unrouted/cold.json (a cold failure is stamped,
#               never fatal), its records with a ravel_cost counted against
#               the selected entries x repetitions as
#               stage1.unrouted_cold_records (0 of 0 when no entry applies)
#   stage1-leaves  ravel-cli catalog fold --rebuild-key-index --signal metrics
#               --json with the label index on into <out>/stage1-leaves.json;
#               stamped as stage1.leaves: the report's leaf, part and byte
#               counts, wall_ms, and under requests every request count the
#               report gives, each by its own name (data object ranged GETs,
#               leaf prefix GETs, erasure LISTs and GETs, and the per-attempt
#               part object GETs, leaf PUTs and HEAD CAS PUTs summed); the
#               report counts no HEAD GET, and the stamp says so
#   stage1-restart  ravel-server recreated with --disable-fold
#               --fold-key-index-leaves and the label index on (the routed
#               flags)
#   stage1-routed  the inspect again, into <out>/stage1-routed.inspect.txt and
#               stage1.routed_catalog, refused when fewer parts carry a
#               label_value leaf than stage1-leaves rebuilt (parts_rebuilt);
#               then the passes as stage1-unrouted, --pass-label
#               folded-routed, into <out>/stage1-routed/. Then
#               <out>/stage1-compare.json: per entry, the steady passes'
#               result_hash sets compared (an entry whose two passes carry
#               the same set of two or more hashes counted as multi-hash, not
#               as differing) and status sets compared (ADR-3694
#               row 9: the entries whose set of statuses differs between the
#               passes), and per pass the records with a status other than ok
#               or incorrect, the ok or incorrect records with a null
#               result_hash, the ok or incorrect records with no
#               segmentsPrunedByLabelIndex figure (counted apart, never as 0)
#               and the records with one above 0;
#               stamped as stage1.compare. A difference
#               is recorded, not fatal: stage1-check.sh's band file is the
#               verdict
#   stage1-holders  ravel-cli catalog list --json (the L0 and L1 data objects
#               the folded snapshot resolves) into <out>/stage1-objects.jsonl;
#               the bucket's L0 and L1 data objects downloaded by aws s3 sync
#               on the createbuckets service into <out>/stage1-objects/;
#               metricsbench_holders over the listed ones into
#               <out>/holders.json, the download deleted. Stamped as
#               stage1.holders: per statement segments_in_window,
#               named_in_window, token_only_fetched,
#               unrouted_fetched_expected, holders (a series-level index's
#               bound), value_holders (the label-value router's bound),
#               expected_routed_prunes, the routed records'
#               segmentsPrunedByLabelIndex values, route_bound, and ADR-3694
#               row 3's figures (value_holders less the resolved set, the
#               routed records' segmentsFetched less value_holders plus
#               token_only_fetched, and their median probe-phase
#               s3GetWireBytes per object fetched); the method;
#               the statements an unrouted record of which has a
#               segmentsFetched other than unrouted_fetched_expected, and the
#               route-bound statements a routed record of which has a
#               segmentsPrunedByLabelIndex other than expected_routed_prunes
#               (each with those that could not be checked, and apart from
#               them those whose every record of the pass timed out); only
#               ok or incorrect records are compared; the answered routed
#               records of route-bound statements whose keyIndex phase shows
#               no leaf read; and the statements that are not route-bound
#
# MB_SERIES_INDEX=1 (ADR-4146 step M1; needs MB_STAGE1=1, else a usage error,
# exit 64; 0 or unset is off, anything else a usage error) puts the metrics
# series index on wherever the label index is on: step stage1-flags refuses
# (exit 70, stamped as stage1.series_index "refused: ...", nothing up) unless
# the saved ravel-server --help lists --fold-metrics-series-index and the
# ravel-cli catalog fold --help lists --metrics-series-index as options, and
# unless the routed server flags and the leaf-on fold flags put the label
# index on (the series index is built and read only alongside it, and
# ravel-server accepts its switch without it and does nothing with it). The
# routed flags (and the Ravel-only shape's up flags taken from them) then
# carry --fold-metrics-series-index, and every catalog fold run with the label
# index on (stage1-leaves and the arms' leaf-on folds) --metrics-series-index;
# unrouted, control and the leaf-off folds carry neither. stage1.series_index
# stamps both flags and their help files. After stage1-leaves, step
# stage1-leaves-series stamps the rebuild report's
# series_index_parts_over_cap and the three series fields' field_pairs as
# stage1.leaves.series_index. stage1-holders then reads each answered routed
# record's seriesIndex: one the series route answered in full has its
# prunes under segmentsPrunedBySeriesIndex alone, which must equal the
# statement's expected_series_prunes (series_prune_mismatches, naming the
# statement, expected_series_prunes, series_holders and the routed figures);
# the routed prune check reads the statement's other records. Per statement
# the stamp adds series_holders, expected_series_prunes, the routed records'
# segmentsPrunedBySeriesIndex values, series_opened_minus_expected, and per
# record its series route, prune counters, seriesIndex and seriesIndexPasses.
# With the switch off none of this runs and no stamp changes.
#
# Four arms (issue #3969) add steps, each only when its switch is on;
# stamps.json says which under stage1.arms, and an arm that is off stamps
# each of its keys "skipped: arm off (...)". MB_CONTROL_IMAGE (with
# MB_CONTROL_SOURCE_COMMIT) turns on the control arm, which runs between
# stage1-unrouted and stage1-leaves; MB_STAGE1_ARMS, a comma list of
# extra-hour, l1 and erasure, turns on the arms that change the tenant, which
# run after stage1-holders in that order:
#
#   stage1-control  (ADR-3694 row 12) refused with exit 65 unless
#               MB_CONTROL_IMAGE carries an @sha256: digest and
#               MB_CONTROL_SOURCE_COMMIT is 40 hex digits. ravel-server
#               recreated from the control image with the unrouted flags
#               in the control binary's spelling (stamped as
#               stage1.server_flags_control and stage1.control_restart), docker image inspect required to
#               report that digest, both images' digests and source commits
#               stamped as stage1.control_image, then the inspect and the
#               passes as stage1-unrouted, --pass-label folded-control, into
#               <out>/stage1-control/
#   stage1-control-restore  ravel-server recreated from the main image with
#               the unrouted flags. Then <out>/stage1-control-compare.json:
#               per statement the median latency_ms ratio (unrouted over
#               control) and the median GETs and wire bytes, in total and per
#               phase, of each pass, and the statements whose unrouted
#               median latency exceeds the control's by more than 5% and by
#               more than either pass's spread; stamped as
#               stage1.control_compare.
#               With the extra-hour arm, the metrics catalog HEAD is saved
#               with aws s3 cp on createbuckets before stage1-leaves (the
#               leafless HEAD) and after it (the routed HEAD)
#   stage1-extra-hour-ingest  (row 7) once the wall clock passes the routed
#               snapshot's watermark hour (METRICSBENCH_SLEEP waits),
#               metricsbench_ingest writes the profile's next hour, Ravel
#               only, into <out>/stage1-extra-hour/
#   stage1-extra-hour-fold-on  ravel-server stopped, the routed HEAD put
#               back and read back (its sha256 must match), then catalog
#               fold --writers-stopped --key-index-leaves with the label
#               index on timed (stage1.extra_hour_fold_on) and
#               its HEAD saved
#   stage1-extra-hour-fold-off  the leafless HEAD put back and read back,
#               then catalog fold --writers-stopped with the leaf-off flag
#               (see fold-flags) timed
#               (stage1.extra_hour_fold_off), refused unless it reports
#               key_index_switch_off_over_leaves false and
#               key_index_leaves_written 0
#   stage1-extra-hour  the leaf-on fold's HEAD put back and read back,
#               inspect and listing into
#               <out>/stage1-extra-hour.inspect.txt and .objects.jsonl;
#               stamped as stage1.extra_hour: both wall times and their
#               ratio, the leaf bytes over the bytes of the listed objects
#               the tail parts cover, the tail parts with no label_value
#               leaf or an uncovered entry; ravel-server recreated with the
#               routed flags
#   stage1-l1-compact  (row 6) once the newest ingest hour is sealed,
#               ravel-server stopped and ravel-cli maintain compact-tenant
#               --signal metrics --max-flush-lifetime 0s --late-commit-fence off into
#               <out>/stage1-l1-compact.txt (stage1.l1_compact), with
#               --max-l1-part-bytes N when MB_L1_MAX_PART_BYTES=N is set
#               (stage1.l1_max_part_bytes: N, or default when it is not);
#               fails after the stamp when held_reader_bound is above 0,
#               since the run then compacted fewer buckets than planned
#   stage1-l1-fold  catalog fold --writers-stopped --key-index-leaves with
#               the label index on (stage1.l1_fold)
#   stage1-l1   ravel-server recreated with the routed flags, the listing's
#               L0 and L1 objects stamped as stage1.l1_objects, the passes
#               as stage1-routed with --pass-label folded-l1 (steady only),
#               and <out>/stage1-l1-compare.json comparing their hashes with
#               stage1-routed's and counting the statuses other than ok
#               and incorrect
#   stage1-erasure-reference  (row 8) the corpus with
#               instance!="metricsbench-instance-0" added to every selector,
#               into <out>/stage1-erasure-reference.corpus.json, an entry
#               every selector of which pins instance="metricsbench-instance-0"
#               marked expected intended_empty with the reason and listed as
#               intended_empty_ids in stage1.erasure_corpus, and a negative
#               or regex matcher on the subject label refused (exit 3 naming
#               the entry) before any pass runs; run routed;
#               <out>/stage1-erasure-subject.json names the statements whose
#               answer the subject changes; stage1.erasure_reference_snapshot
#               says routed when no extra-hour or l1 arm changed the snapshot
#               since the routed pass, else changed: and the arms
#   stage1-erasure-submit  ravel-cli erase submit --signal metrics
#               --matcher instance=metricsbench-instance-0
#   stage1-erasure-pending  the corpus as written, run routed; then
#               <out>/stage1-erasure-compare.json compares it with the
#               reference and counts label-index prunes
#   stage1-erasure-rewrite  a one-off ravel-server --mode maintain
#               container (stage1.erasure_maintain) with a throwaway record
#               key from mktemp outside the out dir starts, is checked alive
#               60 s later, and runs through METRICSBENCH_SLEEP until the
#               last ingest hour in scope seals (its end + max_flush_lifetime
#               1 h + clock skew 5 min, stage1.erasure_seal_wait) and on
#               until erase status says COMPLETED
#               (METRICSBENCH_ERASURE_TRIES x METRICSBENCH_ERASURE_INTERVAL),
#               then is removed, and the key with it
#   stage1-erasure-fold  ravel-server stopped, catalog fold --writers-stopped
#               --key-index-leaves with the label index on
#   stage1-erasure  the inspect into <out>/stage1-erasure.inspect.txt;
#               stage1.erasure_leaves diffs it with the reference pass's
#               inspect: the parts rewritten (key and blake3 gone) and the
#               leaves of those parts the snapshot still references;
#               stage1.erasure_sweep says the physical sweep was not checked
#
# With --ravel-only (MB_STAGE1=1 and MB_STAGE1_ARMS=l1 required, else a usage
# error) the run is a Ravel-only diagnostic that times the read-back's series
# listing on the L0 catalog and again on the L1 one (issue #4392). It is
# refused with exit 65 for a profile other than history and ci, and with
# --diagnostic-prometheus-max-samples, --passes, --reps, --rss-band,
# --folded-catalog-get-max-fraction, --folded-catalog-get-floor or
# MB_CONTROL_IMAGE, which act on steps it does not run. It takes
# --real-s3-bucket-prefix and --real-s3-region (issue #4481): Ravel's store
# moves onto <PREFIX>-ravel as on the real-S3 lane below, createbuckets checks
# that bucket alone, no Mimir bucket is checked or touched, and
# ravel_only.store stamps the lane, the bucket and the region (portable:
# ravel-metricsbench on s3s); each ravel_only.STATE.readback carries the
# bucket too. Only metricsbench_ingest is required in --bin-dir. Steps:
# fetch-s3s-fs (not on the real-S3 lane), fold-flags, stage1-flags, up
# (docker compose up -d ravel-server, which starts its object store and
# one-shots and no comparator; ravel-server runs with the label index on, stamped as
# stage1.server_flags_up), qualify, image, ready (Ravel alone), then
#
#   ingest      metricsbench_ingest with the Ravel row alone
#               (--no-in-process-row) into <out>/ingest.json. A Ravel row
#               whose series listing answered 422 is stamped refused (budget) as
#               ravel_only.ingest_readback, one whose series listing answered
#               504 with the server's query-deadline message is stamped
#               deadline there, each with series_query_ms as a read-back
#               stamp grades it, and the run goes on; any other failure
#               fails the step
#   stage1-l0-fold  ravel-server stopped, METRICSBENCH_SLEEP until the last
#               ingest hour seals (as stage1-l1-compact waits), then the
#               fold stage1-l1-fold runs, into <out>/stage1-l0-fold.json
#               (stage1.l0_fold)
#   stage1-l0   ravel-server recreated with the routed flags
#               (stage1.l0_restart), the snapshot state read
#               (stage1.l0_catalog) and stamped as ravel_only.l0.catalog;
#               a snapshot that does not reach the hour the ingest ended
#               refuses the read-back (ravel_only.l0.catalog.uncovered)
#   objects-l0  as objects, into <out>/ravel-objects-l0.json
#               (ravel_only.l0.objects; --ravel-objects-band applies here
#               only), and ravel-cli catalog list into
#               <out>/ravel-only-l0.objects.jsonl, its L0 and L1 counts
#               stamped as ravel_only.l0.catalog_objects
#   readback-l0  as readback-folded, on that L0 catalog:
#               /metrics into <out>/ravel-metrics-before-readback-l0.txt,
#               metricsbench_ingest --readback-only --readback-system ravel
#               into <out>/readback-l0.json, /metrics again into
#               <out>/ravel-metrics-after-readback-l0.txt; stamped as
#               ravel_only.l0.readback
#   stage1-l1-compact, stage1-l1-fold, stage1-l1  as above, except that
#               stage1-l1 reads the snapshot state (stage1.l1_catalog),
#               stamps and checks it as stage1-l0 does
#               (ravel_only.l1.catalog) and runs no pass: stage1.l1 and
#               stage1.l1_compare say skipped. ravel_only.differences then
#               names each condition other than catalog level that could
#               differ between the two read-backs, same or differs,
#               postings_built among them: ravel_only.STATE.postings_built
#               is stamped from <out>/stage1-STATE-fold.json, null when
#               that report is missing or unreadable or its postings_built
#               is absent or not a boolean, and null differs
#   objects-l1  as objects-l0, into <out>/ravel-objects-l1.json and
#               <out>/ravel-only-l1.objects.jsonl (ravel_only.l1.objects,
#               the L1 parts under its l1 kind, and .catalog_objects)
#   readback-l1  as readback-l0 on the L1 catalog, with -l1 in each file
#               name (ravel_only.l1.readback)
#
# Each ravel_only.STATE.readback carries verdict (matched, mismatch, error,
# refused (budget) when the error names the series query ("query series
# failed") and it answered 422, or deadline when it answered 504 with the
# server's "query exceeded its deadline of D"; a failure of any other query
# is error, and so is every read-back that carries readback_partial),
# series_query_ms (the read-back's or readback_partial's query_ms.series,
# else from the error's "query series failed after N ms" on a 422 or a
# deadline, else the deadline D it names), series_store_get_calls and
# series_store_get_bytes (process_store_get_delta and
# process_store_get_bytes_delta from query_cost.series: the change in Ravel's
# process-wide GET counters between the scrapes taken right before and right
# after the listing), series_figures_from (readback, or readback_partial
# when a later query failed after the listing answered, or readback_error),
# and Ravel's ravel_store_calls_total and ravel_store_bytes_total for
# op="get" before and after the whole read-back with their deltas;
# ravel_only.l0.series_query_ms, .verdict and the same under l1 repeat the
# two headline figures. A mismatch or error fails the read-back step, and so
# does a miss: series_query_ms null, a before or after of the whole
# read-back's counters null, or, when series_figures_from is readback or
# readback_partial, series_store_get_calls or series_store_get_bytes null.
# refused (budget) and deadline go on to the next step. The
# sampler, mimir-readiness, objects, query, capture, provenance, validate,
# memory, object-spans and folded steps do not run, so
# no report.json, memory.jsonl or memory-summary.json is written; the query,
# query_scrapes, mimir_readiness, ravel_objects, object_spans and
# readback_folded stamps say skipped or not applicable with the reason.
# comparability is non-comparable with comparability_reason "Ravel-only
# diagnostic".
#
# --resume-l1-from DIR --resume-source-run RUN_ID (both or neither, with
# --ravel-only, RUN_ID mb- then letters, digits, dots and hyphens; else 64)
# resumes the Ravel-only shape at stage1-l1-compact on the real-S3 bucket an
# earlier run RUN_ID left, DIR holding that run's stamps.json, ingest.json,
# stage1-l0-fold.json and stage1-l0.inspect.txt. Refused (65, naming the
# check) without the real-S3 flags or --ravel-objects-band, when a file is
# missing, when the source's stamps are not this --profile, Ravel-only, on
# lane real-s3 and bucket <PREFIX>-ravel, past stage1-l0 and not
# stage1-l1-fold, with a whole ravel_only.l0.catalog.ingest_end_hour, when its
# ingest.json is not the ravel row alone with a non-empty
# commit_tokens_by_shard at the stamps' anchor_ms, or when --anchor-ms
# differs from that anchor. Without --anchor-ms the anchor is the source's
# (anchor_source says so). Steps: stage1-flags, qualify (ravel-qualify's
# default command; createbuckets never runs, since the bucket holds
# objects), objects-resume (the data count against the band, into
# ravel_only.l0.objects), resume-verify (catalog inspect into
# <out>/resume-l0.inspect.txt, equal to DIR/stage1-l0.inspect.txt on
# watermark_hour, folder_id, created_unix_ns, parts and every part's range,
# key, blake3 and size; DIR/stage1-l0-fold.json with postings_built true at
# that watermark; the HEAD covering the source's ingest_end_hour), up
# (ravel-server alone, --no-deps, with the routed flags and --disable-fold),
# image, ready, then stage1-l1-compact, stage1-l1-fold, stage1-l1,
# objects-l1 and readback-l1 as above, readback-l1 replaying DIR/ingest.json.
# No ingest.json is written. A verify failure exits 70 naming
# ravel_only.resume.verify.CHECK (objects, head_identity,
# fold_postings_built, fold_watermark or head_covers_ingest) and stamps it
# as failed_check. ravel_only.resume carries source_run, source_dir, bucket,
# source_stamps_sha256, source_ingest_sha256, source_ravel_image,
# source_ravel_source_commit, ravel_image, same_image (said when false),
# anchor_ms, anchor_source, ingest_end_hour, source_l0 (the source's L0
# readback, series_query_ms and verdict, which this run's ravel_only.l0 says
# are inherited: not measured in this run) and verify, with
# inherited_l1_objects, the m/l1 keys objects-resume counted. stage1.l0_fold
# and stage1.l0_restart are the source's. objects-l1 stamps
# ravel_only.l1.l1_parts: published (the catalog's L1 rows),
# bucket_objects (the m/l1 keys), unpublished and inherited_bucket_objects,
# and fails when unpublished is negative or above inherited_bucket_objects.
# ravel_only.differences adds run (always differs) and image, so
# attributable_to_compaction is false; comparability_reason is "Ravel-only
# diagnostic, L0 state inherited from RUN_ID on <PREFIX>-ravel".
#
# With or without MB_STAGE1, the query step's ravel_cost records carry
# pass_label unfolded while ravel-server has published no fold gauge, else
# background-folded, and fold_state names the gauge stamped as
# ravel_catalog_fold. When the /metrics scrape before the query step fails,
# the records carry pass_label unknown and the fold state, like the
# ravel_catalog_fold stamp, says unknown with the scrape error.
# stage1-check.sh BANDS OUT-DIR checks a run's figures against a band file.
#
# With --diagnostic-prometheus-max-samples N the run is the falsification run
# pre-registered on #2821 instead: steps override (a compose override in the
# out-dir setting Prometheus' --query.max-samples=N), up (Prometheus alone),
# ready, sampler, ingest (Prometheus only), falsification (mb_long_range_7d_avg
# once as an instant query at the newest sample, into
# <out>/falsification.json) and memory. It writes no report.json, and
# stamps.json says diagnostic: true. --ravel-image and --ravel-source-commit
# are optional there, since no Ravel is started; objects does not run
# (ravel_objects is stamped not applicable), no scrape is taken around a query
# step (query_scrapes is stamped not applicable) and --ravel-objects-band is a
# usage error.
#
# With --real-s3-bucket-prefix and --real-s3-region the run is the real-S3 lane
# (ADR-0927 decision 10): the overlay real-s3.yml moves Ravel and Mimir onto the
# operator's <PREFIX>-ravel, <PREFIX>-mimir-blocks, <PREFIX>-mimir-ruler and
# <PREFIX>-mimir-alertmanager buckets with the instance role's credentials.
# fetch-s3s-fs does not run and s3s does not start; createbuckets instead fails
# the qualify step when a bucket is missing or holds an object (a resumed
# Ravel-only run, above, reads a bucket that holds objects and runs
# ravel-qualify without createbuckets instead). stamps.json and
# the provenance name real S3. It takes a published image only. With
# --ravel-only the overlay is the same, but METRICSBENCH_S3_BUCKET_SUFFIXES=ravel
# narrows createbuckets' check to <PREFIX>-ravel, Mimir never starts, and
# object_store lists that bucket alone.
#
# With --readback-kept the run is the read-only kept-bucket mode (#4802): it
# starts only query processes (ravel.yml's ravel-server command item for item,
# --mode all replaced by --mode query) against <PREFIX>-ravel, a bucket an
# earlier run kept, and sends the statement lists of each --statements file in
# order. --readback-source names that earlier run's out-dir: stamps.json gives
# the anchor, profile and bucket, readback-l1.json the read-back's windows and
# counts. It refuses with 65, before anything starts, every ingest, fold,
# compaction, erasure and Stage 1 switch (MB_STAGE1, MB_STAGE1_ARMS,
# MB_SERIES_INDEX, MB_CONTROL_IMAGE, MB_CONTROL_SOURCE_COMMIT,
# MB_L1_MAX_PART_BYTES, --ravel-only, --resume-l1-from, the diagnostic,
# --passes, --reps, --rss-band, the folded-catalog and objects bands,
# --anchor-ms, --profile). RAVEL_SERVER_EXTRA_FLAGS and
# RAVEL_SERVER_B_EXTRA_FLAGS take only --otlp-trace-endpoint URL and
# --gc-max-query-duration DURATION, each as `flag value` or `flag=value`, and
# anything else in them is refused 65 naming the word; the overlay writes them
# into the command, replacing ravel.yml's value. A pair list's
# server_b_read_permits N sets --cpu-gate-read-permits N on that list's server
# b alone. A list that does not
# parse is 64. Steps: image,
# readonly-before, then per list (tls for the first fanout list, collector
# once; the list's services recreated with --no-deps and waited for unless it
# says recreate false; sampler once; list-LABEL), stop, memory,
# readonly-after. At each list's end, before list-LABEL, the list's
# containers (compose ps -a -q per service) are inspected, the output kept
# whole at <out>/containers/LABEL.inspect.json and each service's id, status,
# exit code, OOM kill and restart count stamped at
# readback_kept.lists.LABEL.containers; a service with no container, an
# inspect that exits non-zero or does not parse, or a row with no State fails
# step containers-LABEL. Step memory reads every list's inspect beside the
# final one and tells containers apart by Id, so a kill in a list whose
# containers a later recreate removed still counts. An OOM kill or restart of
# a pair list's ravel-server-b is said in one line, recorded apart in
# memory-summary.json's server_b_apart and fails nothing; any other OOM kill
# exits 75. A server that does not become ready fails step ready.
# readonly-before and readonly-after list the whole bucket, no prefix and
# every page, with each key's size and ETag, and read the metrics HEAD with
# ravel-cli catalog inspect, through compose run --rm --no-deps with the
# entrypoint replaced, so createbuckets' and ravel-qualify's own commands
# never run. The one tolerated difference is a key added under
# sys/query/workers/ (stamped in readonly.exceptions.sys_query_workers); any
# other difference, a pre-existing worker key changed or removed among them,
# fails readonly-after with 70. A listing that exits non-zero, does not parse
# or carries a continuation token fails, and readonly-before fails when no key
# is under t/. With sys/tenancy or sys/gc absent the run exits 67 before any
# server starts. Once readonly-before completed, readonly-after runs on
# success, after a failed step, and on INT or TERM (from on_exit, before
# teardown); it exits 71 when it could not run or complete. The harness
# issues no put, copy, sync, rm or delete
# toward the bucket in this mode. A list's shape is single (ravel-server),
# pair (adds ravel-server-b on host port 4319, on RAVEL_IMAGE_B or, with
# image_b same, on --ravel-image) or fanout (ravel-server, ravel-worker-1 and
# ravel-worker-2 with --distributed-query; the key files and fragment TLS
# material are made with openssl in a mktemp directory outside the out-dir
# and removed on exit). A list with passes N above 1 runs as LABEL-p1 to
# LABEL-pN on the first pass's processes. A droppable list that would start
# after its file's time_limit_s since readonly-before started is recorded
# not-run, one record per statement, and starts nothing. A file with
# retry_timeout_s ends with GROUP-<retry_timeout_s>s lists, each sending once,
# at that deadline, the statements of a list group that timed out in any of
# its passes. Each list's results go
# to <out>/LABEL.results.jsonl and readback_kept.lists.LABEL.results.records.ID
# in stamps.json; each query service's log to <out>/logs/SERVICE.log. Each
# promql-instant and promql-range statement is sent a query id derived from
# METRICSBENCH_QUERY_ID_SEED (or a random seed), its answer's timing block is
# kept whole in <out>/LABEL.diagnostics.jsonl and projected into its record,
# and a timed-out one on an instrumented target has its server record
# fetched by GET /api/v1/query_diagnostics/ID, up to 10 tries 1 s apart; step
# diagnostics checks them after the last list. Ids are distinct because plan
# labels are unique and statement ids are unique within a list; plan exits 3
# (a 65 refusal) if two were ever equal, which no input can cause. Each
# flight-sql statement is sent its query id too, through
# metricsbench_flight_sql from --bin-dir (default this directory; a plan
# holding one refuses 65 without it, or when ravel.yml's ravel-server command
# does not carry --audit-mode off exactly once). Its list's overlay adds
# --listen-grpc 0.0.0.0:4317 to ravel-server and publishes 127.0.0.1:4317
# when the list's processes are created, so plan refuses 64 a recreate-false
# list holding one when the head of its chain, the last list before it whose
# recreate is true, holds none. The bin reads the bearer token
# from METRICSBENCH_RAVEL_TOKEN, named on its argv, never the token itself.
# After it exits the coordinator's "flight sql statement figures" line for
# that id is read from ravel-server's compose log (up to 10 tries 1 s apart
# after a DoGet, else once) and kept in the record and the sidecar; a
# non-zero bin exit, or an exit 0 with no out file, fails step
# statements-LABEL, and a line that is missing, duplicated, malformed or
# unexpected, or a last read whose compose logs exited non-zero (source
# unread), fails step diagnostics. So does a list whose flight-sql statements
# that ran all ended before a DoGet was sent (do_get_sent in the out file;
# readback_kept.diagnostics.flight_lists has each list's two counts), since
# such a list measured nothing. Each list's results summary reaches
# stamps.json through standard input, never as one argument, which Linux caps
# at 131,072 bytes.
# README.md, "Read-only kept-bucket runs", has the list format.
#
# The stack is always torn down with `docker compose ... down -v` (after its
# logs, s3s-fs's among them when it ran, are saved to <out>/compose.log) unless
# --keep is given. That removes no real-S3 bucket or object.
#
# Exit codes:
#   0   every step passed
#   64  usage error, including --ravel-image-id with a digest-pinned
#       --ravel-image (both forms) or with no --ravel-image, and no Ravel
#       image at all on a run that starts Ravel (neither form), and with
#       --readback-kept a recreate-false list holding a flight-sql
#       statement when the head of its chain holds none
#   65  a refused input (see refusals above, and with --readback-kept a
#       METRICSBENCH_QUERY_ID_SEED that is not 32 lowercase hex digits, or
#       a flight-sql statement with no executable metricsbench_flight_sql
#       in --bin-dir or no single --audit-mode off in ravel.yml's
#       ravel-server command), or an s3s-fs binary whose sha256 is not the pinned one (step
#       fetch-s3s-fs); nothing was started
#   67  --readback-kept: sys/tenancy or sys/gc is absent from the kept
#       bucket, which a query server would create at start-up; nothing
#       was started
#   70  a step failed; its name is in the message and in stamps.json
#       (failed_step). After a failed ingest verification this is ingest,
#       even when a later step failed or the memory bands were violated.
#       In a resumed run a failed inherited-state check also names
#       ravel_only.resume.verify.CHECK. With --readback-kept, a bucket
#       that differs after the run is readonly-after, replacing an earlier
#       failure, and both are stamped in readback_kept.readonly.failures;
#       and step diagnostics, after the last list, for a timed-out
#       statement with no record, an instrumented answer with no timing
#       block, a query id that differs, a flight-sql statement with no
#       single parsable figures line or whose last figures read failed
#       (unread), a list whose flight-sql statements all ended before a
#       DoGet, or a sidecar that disagrees with the records; a list
#       whose Flight SQL client exited non-zero, or exited 0 with no out
#       file, as statements-LABEL; a list's containers that could not be
#       named, inspected or read, as containers-LABEL; and a results,
#       retry, probe-check, diagnostics or containers stamp that could not
#       be written, as that step
#   71  --readback-kept: readonly-after could not run or complete (a
#       listing or HEAD read failed, did not parse or was cut short); the
#       verdict is stamped "not checked: REASON"
#   75  a --rss-band was violated or a container was OOM-killed, and no
#       later step failed. With --readback-kept, a kill any list's inspect
#       or the final one shows counts, except one of a pair list's
#       ravel-server-b, which is recorded apart (server_b_apart)
#   130, 143  --readback-kept interrupted by INT or TERM, with the bucket
#       found unchanged afterwards
#
# Environment, for tests: METRICSBENCH_DOCKER (default docker),
# METRICSBENCH_CAPTURE (default capture-effective-config.sh beside this
# script), METRICSBENCH_SAMPLE_INTERVAL (default 5), METRICSBENCH_READY_TRIES
# and METRICSBENCH_READY_INTERVAL (default 300 tries 2 s apart; a try that
# reaches a port which does not answer also spends up to 5 s in curl, so the
# bound per engine is tries x (interval + 5) s),
# METRICSBENCH_IMDS (default http://169.254.169.254),
# METRICSBENCH_S3S_FS_CACHE (default ${XDG_CACHE_HOME:-~/.cache}/ravel-metricsbench,
# where fetch-s3s-fs keeps the verified binary between runs),
# METRICSBENCH_CORPUS (default benchmarks/metrics/metrics.corpus.json; the
# path used is stamped as corpus). MB_STAGE1 (1, or 0 or unset for off) adds
# the Stage 1 steps above; MB_STAGE1_ARMS, MB_CONTROL_IMAGE and
# MB_CONTROL_SOURCE_COMMIT add its arms, and MB_L1_MAX_PART_BYTES (a positive
# integer; the l1 arm only) sets compact-tenant's --max-l1-part-bytes.
# MB_SERIES_INDEX (1, or 0 or unset for off; needs MB_STAGE1=1) puts the
# metrics series index on wherever Stage 1 puts the label index on.
# METRICSBENCH_SLEEP (default sleep)
# waits for an hour to pass or seal; METRICSBENCH_ERASURE_TRIES and
# METRICSBENCH_ERASURE_INTERVAL (default 120 tries 15 s apart) bound the
# erasure rewrite. METRICSBENCH_COLLECTOR_DIGEST replaces COLLECTOR_IMAGE_DIGEST
# below and is checked the same way. RAVEL_IMAGE_B (default the --ravel-image)
# and RAVEL_SERVER_B_EXTRA_FLAGS are the pair shape's server b.
# METRICSBENCH_QUERY_ID_SEED (32 lowercase hex digits; default 16 random
# bytes) is the seed --readback-kept derives its query ids from. Its
# flight-sql statements need metricsbench_flight_sql in --bin-dir, built at
# the run's pin with `cargo build --release --locked -p ravel-bench
# --features flight-lane --bin metricsbench_flight_sql`.
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${here}/../.." && pwd)"

DOCKER="${METRICSBENCH_DOCKER:-docker}"
CAPTURE="${METRICSBENCH_CAPTURE:-${here}/capture-effective-config.sh}"
SAMPLE_INTERVAL="${METRICSBENCH_SAMPLE_INTERVAL:-5}"
READY_TRIES="${METRICSBENCH_READY_TRIES:-300}"
READY_INTERVAL="${METRICSBENCH_READY_INTERVAL:-2}"
IMDS="${METRICSBENCH_IMDS:-http://169.254.169.254}"
PROJECT="${COMPOSE_PROJECT_NAME:-metricsbench}"
S3S_FS_CACHE="${METRICSBENCH_S3S_FS_CACHE:-${XDG_CACHE_HOME:-${HOME}/.cache}/ravel-metricsbench}"

# The s3s-fs build the s3s service runs, pinned by the sha256 of each arch's
# release asset. fetch_s3s_fs refuses any binary, cached or downloaded, whose
# sha256 differs; tests/every_comparator_pins_an_image_digest.sh (category 7)
# fails if a constant or that comparison goes.
S3S_FS_RELEASE="s3s-fs-0.17.0-ravel.3"
S3S_FS_URL_BASE="https://github.com/NOFireAI/s3s/releases/download/${S3S_FS_RELEASE}"
S3S_FS_SHA256_X86_64="99592a8a64cbb773c34aee9966537eb4d1091d9a91b70699220f1f34dd4b384e"
S3S_FS_SHA256_AARCH64="92d7bbbb29bd4c5aee00b5f1c280c1402e799ed8a28f497e5ba813f1ebc3eecc"

WORKLOAD="${repo_root}/benchmarks/metrics/workload.json"
CORPUS="${METRICSBENCH_CORPUS:-${repo_root}/benchmarks/metrics/metrics.corpus.json}"

# The fixed local-development token ravel.yml's --tenant-token sets. It
# reaches the bins through this variable's name, never through argv.
RAVEL_TOKEN_ENV="METRICSBENCH_RAVEL_TOKEN"
RAVEL_TOKEN_VALUE="metricsbench-token"
RAVEL_TENANT="metricsbench"
# ravel.yml's --shards; the fold must name the same count.
RAVEL_SHARDS=4
# metricsbench_ingest's --readback-settle-secs default, which the ingest step
# runs with; the folded read-back passes it so both reads settle alike.
READBACK_SETTLE_SECS=60

PROM_BASE="http://127.0.0.1:9090"
VM_BASE="http://127.0.0.1:8428"
MIMIR_BASE="http://127.0.0.1:9009"
RAVEL_BASE="http://127.0.0.1:4318"

FALSIFICATION_ENTRY="mb_long_range_7d_avg"

STAGE1="${MB_STAGE1:-}"
# ravel-server's extra flags in each Stage 1 phase, through ravel.yml's
# RAVEL_SERVER_EXTRA_FLAGS: from up through readback-folded the background
# fold runs; from stage1-fold onward it is off, so only the run's own folds
# change the snapshot the passes read. Up, unrouted and control run with the
# label index off, routed with it on; stage1_label_index_flags sets all four
# (and STAGE1_CLI_LABEL_INDEX_ON, ravel-cli catalog fold's flag for a leaf
# build with the label index on) in the spelling each binary takes, before up.
STAGE1_UP_FLAGS=""
STAGE1_UNROUTED_FLAGS=""
STAGE1_ROUTED_FLAGS=""
STAGE1_CONTROL_FLAGS=""
STAGE1_CLI_LABEL_INDEX_ON=""
# MB_SERIES_INDEX=1 routes the Stage 1 label-index-on passes through the
# metrics series index too (ADR-4146): stage1_label_index_flags adds
# --fold-metrics-series-index to STAGE1_ROUTED_FLAGS and sets
# STAGE1_CLI_SERIES_INDEX_ON, which every label-on catalog fold carries.
SERIES_INDEX="${MB_SERIES_INDEX:-}"
STAGE1_CLI_SERIES_INDEX_ON=""
# Every stage1.* stamp a step writes: null until it runs, "skipped: why" when
# the steps do not run.
STAGE1_KEYS="background_fold fold_restart fold unrouted_restart unrouted_catalog unrouted unrouted_cold unrouted_cold_records leaves restart routed_catalog routed routed_cold routed_cold_records compare holders"
# Each arm's stage1.* stamps: null when the arm is on, "skipped: arm off"
# when it is not.
STAGE1_ARMS="control extra_hour l1 erasure"
STAGE1_CONTROL_KEYS="control_restart control_image control_catalog control control_cold control_cold_records control_restore control_compare"
STAGE1_EXTRA_HOUR_KEYS="extra_hour_ingest extra_hour_fold_off extra_hour_fold_on extra_hour extra_hour_restart"
STAGE1_L1_KEYS="l1_compact l1_fold l1_restart l1_objects l1_catalog l1 l1_compare l1_not_measured"
STAGE1_ERASURE_KEYS="erasure_corpus erasure_reference_catalog erasure_reference erasure_subject erasure_reference_snapshot erasure_submit erasure_pending_catalog erasure_pending erasure_compare erasure_seal_wait erasure_maintain erasure_rewrite erasure_fold erasure_catalog erasure_leaves erasure_sweep"
# The erasure arm's subject: one value of the workload's scaling label.
STAGE1_ERASURE_LABEL="instance"
STAGE1_ERASURE_VALUE="metricsbench-instance-0"
# ravel.yml's --max-ingest-lag, which the one-off maintain process repeats.
RAVEL_MAX_INGEST_LAG="45d"
# The one-off maintain process's flags; its record key file is mounted at
# /maintain.key.
STAGE1_MAINTAIN_FLAGS="--mode maintain --store s3 --tenant-hash-unkeyed --shards ${RAVEL_SHARDS} --max-ingest-lag ${RAVEL_MAX_INGEST_LAG} --maintain-tenant ${RAVEL_TENANT} --maintain-key-file /maintain.key --maintain-interval-secs 10 --disable-fold"
# The seal margin the rewrite waits out for the hour open at the erasure's
# acknowledgement, in seconds: DEFAULT_MAX_FLUSH_LIFETIME_NS (1 h) and
# DEFAULT_CLOCK_SKEW_ALLOWANCE_NS (300 s) in crates/ravel-maintain/src/config.rs,
# which the maintain process runs with (no --gc-max-flush-lifetime above).
ERASURE_MAX_FLUSH_LIFETIME_S=3600
ERASURE_CLOCK_SKEW_S=300
# The maintain record key file while the erasure rewrite runs, removed on exit.
STAGE1_KEY_FILE=""
ERASURE_TRIES="${METRICSBENCH_ERASURE_TRIES:-120}"
ERASURE_INTERVAL="${METRICSBENCH_ERASURE_INTERVAL:-15}"
SLEEP="${METRICSBENCH_SLEEP:-sleep}"

# The OpenTelemetry collector --readback-kept --collector starts
# (collector.yml), pinned by its manifest digest; --collector refuses an empty
# or malformed one. METRICSBENCH_COLLECTOR_DIGEST replaces it for tests, and
# stamps.json says which was used.
COLLECTOR_IMAGE_TAG="otel/opentelemetry-collector-contrib:0.130.0"
# MEASUREMENT OPERATOR: fill with the sha256 manifest digest and verify with docker buildx imagetools inspect before Run A
COLLECTOR_IMAGE_DIGEST=""
COLLECTOR_IMAGE_DIGEST_SOURCE="run.sh COLLECTOR_IMAGE_DIGEST"
if [ -n "${METRICSBENCH_COLLECTOR_DIGEST+set}" ]; then
  COLLECTOR_IMAGE_DIGEST="$METRICSBENCH_COLLECTOR_DIGEST"
  COLLECTOR_IMAGE_DIGEST_SOURCE="METRICSBENCH_COLLECTOR_DIGEST"
fi

EXIT_USAGE=64
EXIT_REFUSED=65
EXIT_STARTUP_RECORDS=67
EXIT_STEP=70
EXIT_NOT_CHECKED=71
EXIT_MEMORY=75

say() {
  echo "metricsbench-run: $*" >&2
}

usage() {
  sed -n '7,19p' "$0" >&2
}

usage_error() {
  say "$*"
  usage
  exit "$EXIT_USAGE"
}

refuse() {
  say "refused: $*"
  exit "$EXIT_REFUSED"
}

utc_now() { date -u +%Y-%m-%dT%H:%M:%SZ; }

json_bool() { if [ "$1" -eq 1 ]; then echo true; else echo false; fi; }

stage1_arm_keys() {
  case "$1" in
    control) echo "$STAGE1_CONTROL_KEYS" ;;
    extra_hour) echo "$STAGE1_EXTRA_HOUR_KEYS" ;;
    l1) echo "$STAGE1_L1_KEYS" ;;
    erasure) echo "$STAGE1_ERASURE_KEYS" ;;
  esac
}

stage1_arm_on() {
  local v="arm_$1"
  [ "${!v}" -eq 1 ]
}

stage1_arm_switch() {
  case "$1" in
    control) echo "MB_CONTROL_IMAGE is not set" ;;
    *) echo "MB_STAGE1_ARMS does not name ${1//_/-}" ;;
  esac
}

# The JSON work, in one place: python3 -I with the op as its first argument.
read -r -d '' PYLIB <<'PY'
import json, os, re, sys, time

def load(path):
    with open(path) as f:
        return json.load(f)

def dump(path, doc):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(doc, f, indent=2)
        f.write("\n")
    os.replace(tmp, path)

def set_path(doc, dotted, value):
    keys = dotted.split(".")
    cur = doc
    for k in keys[:-1]:
        if not isinstance(cur.get(k), dict):
            cur[k] = {}
        cur = cur[k]
    cur[keys[-1]] = value

UNITS = {"b": 1, "kib": 1024, "mib": 1024**2, "gib": 1024**3, "tib": 1024**4,
         "kb": 1000, "mb": 1000**2, "gb": 1000**3, "tb": 1000**4}

def parse_bytes(text):
    m = re.fullmatch(r"\s*([0-9.]+)\s*([A-Za-z]+)\s*", text)
    if not m or m.group(2).lower() not in UNITS:
        return None
    return int(float(m.group(1)) * UNITS[m.group(2).lower()])

def inspect_rows(path):
    try:
        rows = load(path)
    except (OSError, ValueError):
        return []
    return rows if isinstance(rows, list) else []

def whole(v):
    return isinstance(v, int) and not isinstance(v, bool) and v >= 0

def median(xs):
    xs = sorted(xs)
    n = len(xs)
    if n == 0:
        return None
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2

def grade_readback_error(err):
    # A read-back error's verdict and the series listing's elapsed ms. Only
    # an error that names the series query ("query series failed") grades as
    # the listing's: refused (budget) for a 422; deadline for a 504 whose
    # body carries QueryError::DeadlineExceeded's message, the deadline in
    # Duration's Debug form ("120s", "2.5s", "500ms"). Any other error,
    # including a 422 from a later query, is error. The ms is the error's
    # "query series failed after N ms", else the deadline it names.
    deadline = re.search(r"\bquery series failed\b.*\banswered 504\b.*\bquery exceeded its deadline of "
                         r"(\d+(?:\.\d+)?)" "(ns|\N{MICRO SIGN}s|us|ms|s)" r"\b", err, re.S)
    if re.search(r"\bquery series failed\b.*\banswered 422\b", err, re.S):
        verdict = "refused (budget)"
    elif deadline:
        verdict = "deadline"
    else:
        verdict = "error"
    m = re.search(r"\bquery series failed after (\d+) ms\b", err)
    if m:
        ms = int(m.group(1))
    elif deadline:
        scale = {"ns": 1e-6, "\N{MICRO SIGN}s": 1e-3, "us": 1e-3, "ms": 1, "s": 1000}[deadline.group(2)]
        ms = round(float(deadline.group(1)) * scale)
    else:
        ms = None
    return verdict, ms

def cost_rows(path):
    rows = load(path)["ravel_cost"]
    if not isinstance(rows, list):
        raise TypeError("ravel_cost is not a list")
    return rows

def record_cost(rec):
    # {phase: [s3GetRequests, s3GetWireBytes]} summed over a record's
    # phases; None when a phase lacks either figure.
    phases = rec.get("phases")
    if not isinstance(phases, list):
        return None
    out = {}
    for p in phases:
        if not isinstance(p, dict) or not isinstance(p.get("phase"), str) or \
                not whole(p.get("s3GetRequests")) or not whole(p.get("s3GetWireBytes")):
            return None
        cur = out.setdefault(p["phase"], [0, 0])
        cur[0] += p["s3GetRequests"]
        cur[1] += p["s3GetWireBytes"]
    return out

def hash_sets(rows):
    by = {}
    for r in rows:
        by.setdefault(r.get("entry"), set())
        if r.get("result_hash"):
            by[r["entry"]].add(r["result_hash"])
    return by

def inspect_parts(path):
    # `catalog inspect` text: per part its hour range, key, blake3 and size,
    # and its key-index leaf refs.
    parts = []
    with open(path) as f:
        for l in f.read().splitlines():
            m = re.match(r"^  part\[[0-9]+\] range=([0-9]+)\.\.=([0-9]+) key=(\S+) blake3=(\S+) size=([0-9]+)", l)
            if m:
                parts.append({"lo": int(m.group(1)), "hi": int(m.group(2)), "key": m.group(3),
                              "blake3": m.group(4), "size": int(m.group(5)), "leaves": []})
                continue
            m = re.match(r"^      field=(\S+) slice=\S+ entry_count=([0-9]+) uncovered_count=([0-9]+) key=(\S+)$", l)
            if m and parts:
                parts[-1]["leaves"].append({"field": m.group(1), "entry_count": int(m.group(2)),
                                            "uncovered": int(m.group(3)), "key": m.group(4)})
    return parts

def listed_objects(path):
    rows = []
    with open(path) as f:
        for l in f:
            if l.startswith("{"):
                rows.append(json.loads(l))
    return rows

FOLD_CYCLES_METRIC = 'ravel_catalog_fold_cycles_total{signal="metrics"}'
FOLD_CYCLES_NOTE = ("the counter is process-local and the cold pass restarts ravel-server before every repetition, "
                    "so each figure counts the metrics folds since the last restart, not since the run began")

def fold_cycles(path, missing):
    # (count, None) from one /metrics scrape, or (None, why).
    if not path:
        return None, missing
    try:
        with open(path) as f:
            samples = [l.split() for l in f
                       if l.startswith("ravel_catalog_fold_cycles_total{") and 'signal="metrics"' in l]
    except OSError as e:
        return None, f"the /metrics scrape {os.path.basename(path)} is not readable ({type(e).__name__})"
    if len(samples) != 1:
        return None, f"{len(samples)} {FOLD_CYCLES_METRIC} samples in {os.path.basename(path)}, want exactly 1"
    try:
        v = float(samples[0][-1])
    except ValueError:
        v = None
    if v is None or not v.is_integer() or v < 0:
        return None, f"the {FOLD_CYCLES_METRIC} sample {samples[0][-1]!r} is not a count"
    return int(v), None

def cold_catalog_state(cost, failed, query_ran, metrics_path):
    # One cold run's catalog state as measured: its resolve-phase GETs and
    # io.unfoldedSegmentsResolved from its ravel_cost, and the metrics fold
    # cycles since its restart. A figure that was not measured is null, with
    # why under why_null.
    state = {"resolve_s3_get_requests": None, "unfolded_segments_resolved": None, "fold_cycles_since_restart": None}
    why = {}
    if cost is None:
        for k in ("resolve_s3_get_requests", "unfolded_segments_resolved"):
            why[k] = f"the run recorded no ravel_cost ({failed})" if failed else "the run recorded no ravel_cost"
    else:
        phases = cost.get("phases")
        resolve = [p for p in phases if isinstance(p, dict) and p.get("phase") == "resolve"] \
            if isinstance(phases, list) else []
        gets = resolve[0].get("s3GetRequests") if len(resolve) == 1 else None
        if isinstance(gets, int) and not isinstance(gets, bool):
            state["resolve_s3_get_requests"] = gets
        else:
            why["resolve_s3_get_requests"] = (f"the ravel_cost carries {len(resolve)} resolve phases, want exactly 1"
                                              if len(resolve) != 1 else "the resolve phase carries no s3GetRequests")
        io = cost.get("io")
        unfolded = io.get("unfoldedSegmentsResolved") if isinstance(io, dict) else None
        if isinstance(unfolded, int) and not isinstance(unfolded, bool):
            state["unfolded_segments_resolved"] = unfolded
        else:
            why["unfolded_segments_resolved"] = "the ravel_cost carries no io.unfoldedSegmentsResolved"
    missing = "Ravel's /metrics did not answer 200 with a body after this run's query" if query_ran \
        else f"no /metrics scrape is recorded for this run ({failed})"
    state["fold_cycles_since_restart"], cycles_why = fold_cycles(metrics_path, missing)
    if cycles_why:
        why["fold_cycles_since_restart"] = cycles_why
    state["why_null"] = why
    return state

op, args = sys.argv[1], sys.argv[2:]

if op == "set":
    path, dotted, raw = args
    doc = load(path)
    set_path(doc, dotted, json.loads(raw))
    dump(path, doc)
elif op == "setstr":
    path, dotted, raw = args
    doc = load(path)
    set_path(doc, dotted, raw)
    dump(path, doc)
elif op == "setstdin":
    # The JSON value on stdin: a document of any size, where an argument is
    # capped at 131,072 bytes on Linux.
    path, dotted = args
    value = json.loads(sys.stdin.read())
    doc = load(path)
    set_path(doc, dotted, value)
    dump(path, doc)
elif op == "append":
    path, dotted, raw = args
    doc = load(path)
    cur = doc
    for k in dotted.split("."):
        cur = cur[k]
    cur.append(raw)
    dump(path, doc)
elif op == "get":
    path, dotted = args
    cur = load(path)
    for k in dotted.split("."):
        cur = cur[k]
    print(cur)
elif op == "profile-grid":
    workload, name = args
    for p in load(workload).get("profiles", []):
        if p.get("name") == name:
            print(p["scrape_interval_secs"], p["duration_secs"])
            sys.exit(0)
    sys.exit(3)
elif op == "image-inspect":
    ref = args[0]
    rows = json.load(sys.stdin)
    row = rows[0] if isinstance(rows, list) and rows else {}
    digests = row.get("RepoDigests") or []
    want = ref.split("@", 1)[1] if "@" in ref else None
    out = {"reference": ref, "image_id": row.get("Id"), "repo_digests": digests,
           "digest_matches_reference": bool(want) and any(d.endswith("@" + want) for d in digests)}
    print(json.dumps(out))
    sys.exit(0 if out["digest_matches_reference"] else 3)
elif op == "image-inspect-local":
    ref, want = args
    rows = json.load(sys.stdin)
    row = rows[0] if isinstance(rows, list) and rows else {}
    out = {"reference": ref, "image_id": row.get("Id"), "repo_digests": row.get("RepoDigests") or [],
           "id_matches": row.get("Id") == want}
    print(json.dumps(out))
    sys.exit(0 if out["id_matches"] else 3)
elif op == "one-shot-exit":
    # docker inspect rows on stdin; prints "<status> <exit code>".
    rows = json.load(sys.stdin)
    if not rows:
        sys.exit(3)
    state = rows[0].get("State", {})
    print(state.get("Status"), state.get("ExitCode"))
elif op == "mem-parse":
    # docker stats --format '{{json .}}' lines on stdin, one JSONL line out each.
    ts = args[0]
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except ValueError:
            continue
        used = (row.get("MemUsage") or "").split("/")[0]
        print(json.dumps({"ts": ts, "container": row.get("Name"),
                          "mem_bytes": parse_bytes(used), "mem_usage": row.get("MemUsage")}))
elif op == "summary":
    # memory.jsonl, docker inspect JSON of every compose container, the
    # summary path, the sample interval, then each band as NAME:MIN:MAX.
    # Exit 0 clean, 3 when a band is violated or a container was OOM-killed.
    # The read-only mode puts --readback-kept PLAN DIR before the bands: each
    # list's own inspect (DIR/LABEL.inspect.json) is read too, since a later
    # recreate removes the list's containers before the final inspect, and a
    # pair list's server b is recorded apart in server_b_apart.
    samples_path, inspect_path, out_path, interval = args[:4]
    bands = args[4:]
    kept = None
    if bands[:1] == ["--readback-kept"]:
        kept, bands = bands[1:3], bands[3:]
    containers = {}
    count = 0
    if os.path.exists(samples_path):
        with open(samples_path) as f:
            for line in f:
                try:
                    s = json.loads(line)
                except ValueError:
                    continue
                if s.get("mem_bytes") is None or not s.get("container"):
                    continue
                count += 1
                c = containers.setdefault(s["container"], {"service": None, "samples": 0,
                                                           "peak_bytes": 0, "final_bytes": None,
                                                           "oom_killed": None})
                c["samples"] += 1
                c["peak_bytes"] = max(c["peak_bytes"], s["mem_bytes"])
                c["final_bytes"] = s["mem_bytes"]
    oom = []
    for row in inspect_rows(inspect_path):
        name = (row.get("Name") or "").lstrip("/")
        c = containers.setdefault(name, {"service": None, "samples": 0, "peak_bytes": None,
                                         "final_bytes": None, "oom_killed": None})
        c["service"] = ((row.get("Config") or {}).get("Labels") or {}).get("com.docker.compose.service")
        c["oom_killed"] = bool((row.get("State") or {}).get("OOMKilled"))
        if c["oom_killed"] and kept is None:
            oom.append(name)
    apart = []
    if kept is not None:
        try:
            plan_lists = load(kept[0])["lists"]
        except (OSError, ValueError, KeyError, TypeError):
            plan_lists = []
        records = [(lst["label"], lst.get("shape"), inspect_rows(os.path.join(kept[1], f"{lst['label']}.inspect.json")))
                   for lst in plan_lists]
        records.append((None, None, inspect_rows(inspect_path)))
        by_id, apart_ids = {}, set()
        for label, shape, rows in records:
            for row in rows:
                if not isinstance(row, dict) or not row.get("Id"):
                    continue
                st = row.get("State") or {}
                service = ((row.get("Config") or {}).get("Labels") or {}).get("com.docker.compose.service")
                if shape == "pair" and service == "ravel-server-b":
                    apart_ids.add(row["Id"])
                e = by_id.setdefault(row["Id"], {"id": row["Id"], "container": (row.get("Name") or "").lstrip("/"),
                                                 "lists": [], "oom_killed": False, "restart_count": 0})
                killed = bool(st.get("OOMKilled"))
                restarts = row.get("RestartCount") if whole(row.get("RestartCount")) else 0
                e["oom_killed"] = e["oom_killed"] or killed
                e["restart_count"] = max(e["restart_count"], restarts)
                if label is not None and (killed or restarts > 0) and label not in e["lists"]:
                    e["lists"].append(label)
        for e in by_id.values():
            if e["oom_killed"]:
                containers.setdefault(e["container"], {"service": None, "samples": 0, "peak_bytes": None,
                                                       "final_bytes": None, "oom_killed": None})["oom_killed"] = True
        apart = [e for i, e in by_id.items() if i in apart_ids and (e["oom_killed"] or e["restart_count"] > 0)]
        oom = [e["container"] for i, e in by_id.items() if i not in apart_ids and e["oom_killed"]]
    band_rows = []
    for spec in bands:
        name, lo, hi = spec.rsplit(":", 2)
        lo, hi = int(lo), int(hi)
        match = [k for k, c in containers.items() if k == name or c["service"] == name]
        peaks = [containers[k]["peak_bytes"] for k in match if containers[k]["samples"]]
        if len(peaks) != 1:
            verdict = "no_samples" if not peaks else "ambiguous"
            peak = None
        else:
            peak = peaks[0]
            verdict = "above" if peak > hi else "below" if peak < lo else "ok"
        band_rows.append({"container": name, "min_bytes": lo, "max_bytes": hi,
                          "peak_bytes": peak, "verdict": verdict})
    violated = [b for b in band_rows if b["verdict"] != "ok"]
    verdict = "ok"
    if oom:
        verdict = "oom_killed"
    elif violated:
        verdict = "band_violated"
    doc = {"sample_interval_secs": float(interval), "samples": count,
           "containers": containers, "oom_killed": oom, "bands": band_rows,
           "verdict": verdict}
    if kept is not None:
        doc["server_b_apart"] = apart
    dump(out_path, doc)
    for b in violated:
        print(f"--rss-band {b['container']}:{b['min_bytes']}:{b['max_bytes']} {b['verdict']} "
              f"(peak {b['peak_bytes']})")
    for name in oom:
        print(f"container {name} was OOM-killed")
    sys.exit(3 if verdict != "ok" else 0)
elif op == "mimir-readiness":
    for row in load(args[0]).get("systems", []):
        if row.get("system") != "mimir":
            continue
        rb = row.get("readback") or {}
        if rb.get("matches_expected") is True:
            print(f"ingest read-back for mimir matched (series_count {rb.get('series_count')}, "
                  f"sample_count {rb.get('sample_count')}): the replayed window is visible "
                  f"before the first statement")
            sys.exit(0)
        print(f"ingest read-back for mimir did not match: {rb.get('mismatches')}")
        sys.exit(3)
    print("the ingest report has no mimir row")
    sys.exit(3)
elif op == "ingest-verification-failed":
    # One line naming every row of an ingest report whose read-back failed or
    # that stalled; exit 3 when the file is not such a report. metricsbench_ingest
    # prints a report on a failed exit only for those two failures.
    try:
        doc = load(args[0])
    except (OSError, ValueError):
        sys.exit(3)
    if not isinstance(doc, dict):
        sys.exit(3)
    failed = []
    for row in doc.get("systems") or []:
        rb = row.get("readback")
        if row.get("readback_error"):
            failed.append(f"{row.get('system')}: read-back failed ({row['readback_error']})")
        elif isinstance(rb, dict) and rb.get("matches_expected") is False:
            failed.append(f"{row.get('system')}: read-back did not match ({'; '.join(rb.get('mismatches') or [])})")
    for st in doc.get("stalled") or []:
        failed.append(f"{st.get('system')}: stalled ({st.get('error')})")
    if not failed:
        sys.exit(3)
    print("; ".join(failed))
elif op == "capture-images":
    # Each comparator's image block as the capture recorded it.
    comps = load(args[0]).get("comparators", {})
    print(json.dumps({name: c.get("image") if isinstance(c, dict) else c
                      for name, c in comps.items()}))
elif op == "capture-pins":
    # One name=version=sha256:... line per comparator other than Ravel.
    comps = load(args[0]).get("comparators", {})
    bad = []
    for name in ("prometheus", "victoriametrics", "mimir"):
        c = comps.get(name) or {}
        version = c.get("version")
        image = c.get("image")
        digests = image.get("repo_digests") if isinstance(image, dict) else None
        digest = None
        for d in digests or []:
            if "@sha256:" in d:
                digest = d.split("@", 1)[1]
                break
        if not isinstance(version, str) or not version or not digest:
            bad.append(name)
            continue
        print(f"{name}={version}={digest}")
    if bad:
        print("no version or image digest captured for " + ", ".join(bad), file=sys.stderr)
        sys.exit(3)
elif op == "fold-gauge":
    gauge = "ravel_catalog_fold_last_success_timestamp_seconds"
    with open(args[0]) as f:
        for line in f:
            parts = line.split()
            if len(parts) >= 2 and (parts[0] == gauge or parts[0].startswith(gauge + "{")):
                print(parts[1])
                sys.exit(0)
    sys.exit(3)
elif op == "ravel-row-state":
    # Exit 0 when the ingest report's Ravel row replayed: present, no
    # row_failure, not stalled, not a failed replay. Otherwise exit 3 with why.
    try:
        doc = load(args[0])
    except (OSError, ValueError):
        print("ingest.json is not readable")
        sys.exit(3)
    rows = [r for r in doc.get("systems") or [] if r.get("system") == "ravel"]
    if not rows:
        print("the ingest report has no ravel row")
        sys.exit(3)
    rf = rows[0].get("row_failure")
    if rf:
        print(f"the ravel row has a row_failure ({rf.get('error') if isinstance(rf, dict) else rf})")
        sys.exit(3)
    for st in doc.get("stalled") or []:
        if st.get("system") == "ravel":
            print(f"the ravel row stalled ({st.get('error')})")
            sys.exit(3)
    for fr in doc.get("failed_replays") or []:
        if fr.get("system") == "ravel":
            print(f"the ravel row's replay failed ({fr.get('error')})")
            sys.exit(3)
elif op == "fold-stamp":
    seal, watermark, entries, buckets, no_op, leaves, end_hour, precondition = args
    def hour(v):
        m = re.fullmatch(r"Some\((\d+)\)", v)
        return int(m.group(1)) if m else v
    def num(v):
        return int(v) if re.fullmatch(r"\d+", v) else v
    print(json.dumps({"seal_through_hour": hour(seal), "watermark_hour": hour(watermark),
                      "entry_count": num(entries), "buckets_folded": num(buckets),
                      "no_op": {"true": True, "false": False}.get(no_op, no_op or None),
                      "key_index_leaves_written": num(leaves),
                      "ingest_end_hour": int(end_hour), "precondition": precondition}))
elif op == "readback-folded":
    # The bin's stdout, its exit code, the two /metrics scrapes ("" when one
    # failed), the at-query scrape, ravel-objects.json, the catalog GET
    # fraction and floor. Prints the stamp; exit 3 when stdout is not its
    # report.
    out_path, code, before, after, at_query, objects_path, fraction, floor = args
    def metric(path, name, labels):
        if not path or not os.path.isfile(path):
            return None
        total, seen = 0, False
        with open(path) as f:
            for line in f:
                m = re.match(r"^([A-Za-z_:][A-Za-z0-9_:]*)(\{([^}]*)\})?\s+(\S+)", line)
                if not m or m.group(1) != name:
                    continue
                got = dict(re.findall(r'([A-Za-z_][A-Za-z0-9_]*)="([^"]*)"', m.group(3) or ""))
                if all(got.get(k) == v for k, v in labels.items()):
                    total += float(m.group(4))
                    seen = True
        return total if seen else None
    def delta(name, labels):
        a, b = metric(before, name, labels), metric(after, name, labels)
        return None if a is None or b is None else int(b - a)
    stamp = {"exit_code": int(code), "matches_expected": None, "error": None, "series_query_ms": None,
             "store_get_calls_delta": delta("ravel_store_calls_total", {"op": "get"}),
             "commit_record_cache_entries_delta": delta("ravel_catalog_record_cache_entries", {"cache": "commit"})}
    # Store GETs the fetch cache did not cause: on an unfolded read-back these
    # are about one commit-record GET per data object (#2821).
    fetch_misses = delta("ravel_cache_misses_total", {"cache": "fetch"})
    gets = stamp["store_get_calls_delta"]
    stamp["fetch_cache_misses_delta"] = fetch_misses
    stamp["catalog_get_delta"] = None if gets is None or fetch_misses is None else gets - fetch_misses
    # The denominator: the .rseg data objects the objects step listed, the
    # count the fraction was calibrated on.
    listed, listed_error = None, None
    try:
        data = load(objects_path).get("data")
        n = data.get("count") if isinstance(data, dict) else None
        if isinstance(n, int) and not isinstance(n, bool) and n >= 0:
            listed = n
        else:
            listed_error = "no data.count in ravel-objects.json"
    except (OSError, ValueError, AttributeError) as e:
        listed_error = f"ravel-objects.json could not be read ({type(e).__name__})"
    stamp["data_objects_listed"] = listed
    # A cross-check only, not the denominator.
    # One data object per flush: shard.rs flush_tenant calls record_flush once
    # per flush it opens (crates/ravel-ingest/src/shard.rs:2662), and
    # record_flush bumps exactly one of these by its FlushTrigger
    # (crates/ravel-ingest/src/metrics.rs:957-963), so the five are disjoint.
    # Sub-counts of them (ravel_ingest_rerouted_flushes_total,
    # ravel_ingest_grace_extended_stale_flushes_total) are not added.
    # flushes_manual (FlushNow and the shutdown drains, metrics.rs module
    # docs) is left out; the at-query scrape precedes the stop. These are
    # attempt-time, so an abandoned flush counts too.
    flushed, absent = 0, []
    for reason in ("size", "age", "age_adaptive", "age_floor", "arrival"):
        name = f"ravel_ingest_flushes_by_{reason}_total"
        v = metric(at_query, name, {"signal": "metrics"})
        if v is None:
            absent.append(name)
        else:
            flushed += int(v)
    stamp["data_objects_flushed"] = None if absent else flushed
    stamp["folded_catalog_get_max_fraction"] = fraction
    stamp["folded_catalog_get_floor"] = int(floor)
    stamp["folded_catalog_get_limit"] = None
    cat = stamp["catalog_get_delta"]
    if cat is None:
        missing = [n for n, v in (("ravel_store_calls_total{op=\"get\"}", gets),
                                  ("ravel_cache_misses_total{cache=\"fetch\"}", fetch_misses)) if v is None]
        stamp["catalog_get_verdict"] = ("could not measure: no " + " or ".join(missing)
                                        + " delta between the folded read-back's scrapes")
    elif listed is None:
        stamp["catalog_get_verdict"] = f"could not measure: {listed_error}"
    else:
        from fractions import Fraction
        # The floor is the read's fixed catalog cost (HEAD, snapshot parts,
        # commit-token keys, the server's own background GETs in the window).
        limit = int(floor) + Fraction(fraction) * listed
        shown = int(limit) if limit.denominator == 1 else float(limit)
        stamp["folded_catalog_get_limit"] = shown
        # An unfolded read costs about one catalog GET per data object.
        if limit >= listed:
            stamp["catalog_get_verdict"] = (f"not discriminating: limit {shown} is at or above the {listed} "
                                            "data objects listed, so a folded and an unfolded read cannot "
                                            "be told apart at this profile")
        elif cat > limit:
            stamp["catalog_get_verdict"] = (f"breach: catalog_get_delta {cat} exceeds {floor} + {fraction} x "
                                            f"data_objects_listed {listed} = {shown}")
        else:
            stamp["catalog_get_verdict"] = "within"
    try:
        doc = load(out_path)
    except (OSError, ValueError) as e:
        stamp["error"] = f"readback-folded.json is not JSON: {type(e).__name__}"
        print(json.dumps(stamp))
        sys.exit(3)
    rb = doc.get("readback") if isinstance(doc, dict) else None
    if isinstance(rb, dict):
        stamp["matches_expected"] = rb.get("matches_expected")
        if rb.get("matches_expected") is not True:
            stamp["error"] = "; ".join(rb.get("mismatches") or []) or None
        qms = rb.get("query_ms")
        if isinstance(qms, dict):
            stamp["series_query_ms"] = qms.get("series")
    elif isinstance(doc, dict) and doc.get("readback_error"):
        stamp["error"] = doc["readback_error"]
    else:
        stamp["error"] = "readback-folded.json carries neither readback nor readback_error"
        print(json.dumps(stamp))
        sys.exit(3)
    print(json.dumps(stamp))
elif op == "ravel-only-ingest":
    # The Ravel-only ingest report and the bin's exit code. Prints the
    # ingest read-back's stamp and exits 0 when it matched, or when the bin
    # failed only because the Ravel row's read-back was refused (budget) or
    # reached the server's query deadline, as grade_readback_error grades
    # it; otherwise exit 3 with why.
    path, code = args
    try:
        doc = load(path)
    except (OSError, ValueError) as e:
        print(f"ingest.json is not readable ({type(e).__name__})")
        sys.exit(3)
    systems = doc.get("systems") if isinstance(doc, dict) else None
    systems = systems if isinstance(systems, list) else []
    names = [r.get("system") for r in systems]
    if names != ["ravel"]:
        print(f"the ingest report's rows are {names}, want the ravel row alone")
        sys.exit(3)
    row = systems[0]
    rb = row.get("readback")
    err = row.get("readback_error")
    not_replayed = (doc.get("stalled") or []) + (doc.get("failed_replays") or [])
    if not_replayed or row.get("row_failure"):
        print(f"the ravel row did not replay ({row.get('row_failure') or not_replayed})")
        sys.exit(3)
    verdict, ms = grade_readback_error(err) if int(code) != 0 and isinstance(err, str) else ("error", None)
    if int(code) == 0 and isinstance(rb, dict) and rb.get("matches_expected") is True:
        print(json.dumps({"exit_code": 0, "verdict": "matched", "error": None, "series_query_ms": None}))
    elif verdict in ("refused (budget)", "deadline"):
        print(json.dumps({"exit_code": int(code), "verdict": verdict, "error": err, "series_query_ms": ms}))
    else:
        why = err or (("; ".join(rb.get("mismatches") or []) or "matches_expected not true")
                      if isinstance(rb, dict) else "no read-back in the ravel row")
        print(f"metricsbench_ingest exited {code}: {why}")
        sys.exit(3)
elif op == "ravel-only-readback":
    # One Ravel-only read-back: the bin's stdout, its exit code, the two
    # /metrics scrapes ("" when one failed). Prints the stamp; exit 3 when an
    # expected figure is missing (the stamp's missing names each one).
    out_path, code, before, after = args
    def metric(path, name, labels):
        if not path or not os.path.isfile(path):
            return None
        total, seen = 0, False
        with open(path) as f:
            for line in f:
                m = re.match(r"^([A-Za-z_:][A-Za-z0-9_:]*)(\{([^}]*)\})?\s+(\S+)", line)
                if not m or m.group(1) != name:
                    continue
                got = dict(re.findall(r'([A-Za-z_][A-Za-z0-9_]*)="([^"]*)"', m.group(3) or ""))
                if all(got.get(k) == v for k, v in labels.items()):
                    total += float(m.group(4))
                    seen = True
        return int(total) if seen else None
    stamp = {"file": os.path.basename(out_path), "exit_code": int(code), "verdict": None,
             "error": None, "series_query_ms": None, "series_figures_from": None,
             "series_store_get_calls": None, "series_store_get_bytes": None}
    for key, name in (("store_get_calls", "ravel_store_calls_total"),
                      ("store_get_bytes", "ravel_store_bytes_total")):
        a, b = metric(before, name, {"op": "get"}), metric(after, name, {"op": "get"})
        stamp[key] = {"metric": f'{name}{{op="get"}}', "before": a, "after": b,
                      "delta": None if a is None or b is None else b - a}
    try:
        doc = load(out_path)
    except (OSError, ValueError) as e:
        doc = None
        stamp["verdict"] = "error"
        stamp["error"] = f"{os.path.basename(out_path)} is not JSON ({type(e).__name__})"
    rb = doc.get("readback") if isinstance(doc, dict) else None
    # The series listing's own figures: from the read-back, else from the
    # queries that answered before a later one failed (readback_partial).
    listing = None
    if isinstance(rb, dict):
        stamp["verdict"] = "matched" if rb.get("matches_expected") is True else "mismatch"
        if stamp["verdict"] == "mismatch":
            stamp["error"] = "; ".join(rb.get("mismatches") or []) or "matches_expected not true"
        listing = ("readback", rb)
    elif isinstance(doc, dict) and isinstance(doc.get("readback_error"), str):
        stamp["error"] = doc["readback_error"]
        stamp["verdict"], stamp["series_query_ms"] = grade_readback_error(doc["readback_error"])
        if stamp["series_query_ms"] is not None:
            stamp["series_figures_from"] = "readback_error"
        if isinstance(doc.get("readback_partial"), dict):
            # The listing answered and a later query failed.
            stamp["verdict"] = "error"
            listing = ("readback_partial", doc["readback_partial"])
    if listing is not None:
        source, part = listing
        stamp["series_figures_from"] = source
        qms = part.get("query_ms")
        v = qms.get("series") if isinstance(qms, dict) else None
        stamp["series_query_ms"] = v if whole(v) else None
        qc = part.get("query_cost")
        cost = qc.get("series") if isinstance(qc, dict) else None
        cost = cost if isinstance(cost, dict) else {}
        for key, cost_key in (("series_store_get_calls", "process_store_get_delta"),
                           ("series_store_get_bytes", "process_store_get_bytes_delta")):
            stamp[key] = cost.get(cost_key) if whole(cost.get(cost_key)) else None
    elif stamp["verdict"] is None:
        stamp["verdict"] = "error"
        stamp["error"] = f"{os.path.basename(out_path)} carries neither readback nor readback_error"
    missing = [k for k in ("series_query_ms",) if stamp[k] is None]
    if stamp["series_figures_from"] in ("readback", "readback_partial"):
        missing += [k for k in ("series_store_get_calls", "series_store_get_bytes") if stamp[k] is None]
    for key in ("store_get_calls", "store_get_bytes"):
        missing += [f"{key}.{w}" for w in ("before", "after") if stamp[key][w] is None]
    stamp["missing"] = missing
    print(json.dumps(stamp))
    if missing:
        sys.exit(3)
elif op == "ravel-only-catalog":
    # stamps.json, the state (l0 or l1), the hour the ingest step ended and
    # the inspect text stage1_catalog_state read for that state. Prints the
    # catalog state the read-back is about to run on: the HEAD's watermark
    # hour, parts, entries summed over the parts, key-index leaf refs, the
    # fold that built it and how ravel-server was restarted after. Exit 3
    # with the stamp when the snapshot does not cover the ingest (its
    # uncovered names what is missing), 4 and why when an input cannot be
    # read.
    stamps_path, state, end_hour, inspect_path = args
    try:
        stamps = load(stamps_path)
        stage1 = stamps.get("stage1") or {}
        head, fold = stage1.get(f"{state}_catalog"), stage1.get(f"{state}_fold")
        restart = stage1.get(f"{state}_restart")
        assert isinstance(head, dict) and isinstance(fold, dict) and isinstance(restart, str)
        with open(inspect_path) as f:
            lines = f.read().splitlines()
        end_hour = int(end_hour)
    except (OSError, ValueError, AssertionError) as e:
        print(f"the {state} catalog state could not be read: stage1.{state}_catalog, stage1.{state}_fold, "
              f"stage1.{state}_restart or {os.path.basename(inspect_path)} ({type(e).__name__})")
        sys.exit(4)
    part_entries = [int(m.group(1)) for m in (re.match(r"^  part\[[0-9]+\] .* entry_count=([0-9]+)$", l)
                                              for l in lines) if m]
    leaf_refs = sum(1 for l in lines if re.match(r"^      field=\S+ slice=", l))
    if len(part_entries) != head.get("parts"):
        print(f"{os.path.basename(inspect_path)} carries {len(part_entries)} part lines with an entry_count, "
              f"stage1.{state}_catalog.parts is {head.get('parts')}")
        sys.exit(4)
    uncovered = []
    w = head.get("watermark_hour")
    if not whole(w) or w < end_hour:
        uncovered.append(f"watermark_hour {w} is before hour {end_hour}, in which the ingest step ended, "
                         f"so ingest hours {w + 1 if whole(w) else '?'}..={end_hour} are not in the snapshot")
    if head.get("parts") == 0 or sum(part_entries) == 0:
        uncovered.append(f"the snapshot holds {head.get('parts')} parts and {sum(part_entries)} entries")
    stamp = {"state": state, "inspect": head.get("file"), "fold": f"stage1.{state}_fold",
             "watermark_hour": w, "parts": head.get("parts"), "entry_count": sum(part_entries),
             "key_index_leaf_refs": leaf_refs,
             "label_value_leaf_parts": head.get("label_value_leaf_parts"),
             "label_value_leaf_refs": head.get("label_value_leaf_refs"),
             "fold_watermark_hour": fold.get("watermark_hour"),
             "fold_key_index_leaves_written": fold.get("key_index_leaves_written"),
             "server": restart, "ingest_end_hour": end_hour,
             "covers_ingest": not uncovered, "uncovered": "; ".join(uncovered) or None}
    print(json.dumps(stamp))
    if uncovered:
        sys.exit(3)
elif op == "ravel-only-postings":
    # A catalog fold --json report: its postings_built as JSON, null when the
    # report is missing, unreadable or carries no boolean postings_built.
    (report_path,) = args
    try:
        v = load(report_path).get("postings_built")
    except (OSError, ValueError, AttributeError):
        v = None
    print(json.dumps(v if isinstance(v, bool) else None))
elif op == "ravel-only-differences":
    # stamps.json after both catalog states are stamped: every condition
    # other than catalog level that could differ between readback-l0 and
    # readback-l1, each named and marked same or differs. Exit 4 when a
    # state's stamp cannot be read.
    (stamps_path,) = args
    try:
        ro = load(stamps_path)["ravel_only"]
        a, b = ro["l0"]["catalog"], ro["l1"]["catalog"]
        assert isinstance(a, dict) and isinstance(b, dict)
        pa, pb = ro["l0"].get("postings_built"), ro["l1"].get("postings_built")
    except (OSError, ValueError, KeyError, TypeError, AssertionError) as e:
        print(f"ravel_only.l0.catalog or ravel_only.l1.catalog could not be read ({type(e).__name__})")
        sys.exit(4)
    def every_part_labelled(c):
        return whole(c.get("parts")) and c["parts"] > 0 and c.get("label_value_leaf_parts") == c["parts"]
    def field(l0, l1, same):
        return {"l0": l0, "l1": l1, "verdict": "same" if same else "differs"}
    label = lambda c: f"{c.get('label_value_leaf_parts')} of {c.get('parts')} parts carry a label_value leaf"
    doc = {
        "catalog_level": "the variable measured: readback-l0 reads the L0 catalog, readback-l1 the catalog after maintain compact-tenant",
        "label_index": field(label(a), label(b), every_part_labelled(a) and every_part_labelled(b)),
        "server": field(a.get("server"), b.get("server"), a.get("server") == b.get("server")),
        "covers_ingest": field(a.get("covers_ingest"), b.get("covers_ingest"),
                               a.get("covers_ingest") is True and b.get("covers_ingest") is True),
        "postings_built": field(pa, pb, isinstance(pa, bool) and pa == pb),
        "fold": "the same in both states by construction: ravel-server stopped, then ravel-cli catalog fold --writers-stopped --key-index-leaves with the label index on (stage1.l0_fold, stage1.l1_fold)",
    }
    doc["server"]["basis"] = "the ravel-server recreate before each read-back (stage1.STATE_restart); its flags carry --disable-fold, so no background fold runs during either read-back"
    doc["label_index"]["basis"] = "same when every snapshot part carries a label_value leaf in both states, as the series route reads it"
    doc["postings_built"]["basis"] = "the fold report's postings_built (ravel_only.STATE.postings_built, from stage1-STATE-fold.json); same only when both are true or both false, so an unreadable report differs"
    names = ["label_index", "server", "covers_ingest", "postings_built"]
    resume = ro.get("resume")
    if isinstance(resume, dict):
        doc["run"] = field(resume.get("source_run"), "this run", False)
        doc["run"]["basis"] = "a resumed run: readback-l0 ran in the source run, on its host and at its time, and readback-l1 in this one"
        doc["image"] = field(resume.get("source_ravel_image"), resume.get("ravel_image"), resume.get("same_image") is True)
        doc["image"]["basis"] = "the Ravel image reference each run stamped (ravel_image.reference); a digest-pinned reference names one build"
        names += ["run", "image"]
    differs = [k for k in names if doc[k]["verdict"] != "same"]
    doc["differs"] = differs
    doc["attributable_to_compaction"] = not differs
    print(json.dumps(doc))
elif op == "resume-source":
    # --resume-l1-from DIR, --profile, the bucket this run reads, --anchor-ms
    # ("" when not given) and this run's image reference: the source run's
    # out-dir checked as one that stopped after stage1-l0 on that bucket.
    # Prints what the resumed run inherits; exit 3 and "check NAME failed:
    # why" on the first check that fails.
    import hashlib
    src, profile, bucket, anchor_flag, image = args
    def refuse(name, why):
        print(f"check {name} failed: {why}")
        sys.exit(3)
    files = ("stamps.json", "ingest.json", "stage1-l0-fold.json", "stage1-l0.inspect.txt")
    missing = [f for f in files if not os.path.isfile(os.path.join(src, f))]
    if missing:
        refuse("source-files", f"{src} lacks {', '.join(missing)}")
    def digest(name):
        with open(os.path.join(src, name), "rb") as f:
            return hashlib.sha256(f.read()).hexdigest()
    try:
        stamps, ingest = load(os.path.join(src, "stamps.json")), load(os.path.join(src, "ingest.json"))
        assert isinstance(stamps, dict) and isinstance(ingest, dict)
    except (OSError, ValueError, AssertionError) as e:
        refuse("source-files", f"stamps.json or ingest.json in {src} is not a JSON object ({type(e).__name__})")
    if stamps.get("profile") != profile:
        refuse("source-profile", f"the source ran profile {stamps.get('profile')!r}, this run --profile {profile}")
    ro = stamps.get("ravel_only") if isinstance(stamps.get("ravel_only"), dict) else {}
    if ro.get("enabled") is not True:
        refuse("source-ravel-only", "the source's ravel_only.enabled is not true")
    store = ro.get("store") if isinstance(ro.get("store"), dict) else {}
    if store.get("lane") != "real-s3" or store.get("bucket") != bucket:
        refuse("source-store", f"the source's ravel_only.store is lane {store.get('lane')!r} on bucket {store.get('bucket')!r}, "
                               f"this run reads real-s3 bucket {bucket}")
    steps = stamps.get("steps_completed") if isinstance(stamps.get("steps_completed"), list) else []
    if "stage1-l0" not in steps or "stage1-l1-fold" in steps:
        refuse("source-steps", f"the source's steps_completed {steps} must hold stage1-l0 and not stage1-l1-fold")
    l0 = ro.get("l0") if isinstance(ro.get("l0"), dict) else {}
    l0_catalog = l0.get("catalog") if isinstance(l0.get("catalog"), dict) else {}
    end_hour = l0_catalog.get("ingest_end_hour")
    if not whole(end_hour):
        refuse("source-ingest-end-hour", f"the source's ravel_only.l0.catalog.ingest_end_hour is {end_hour!r}, not a whole number")
    systems = ingest.get("systems") if isinstance(ingest.get("systems"), list) else []
    names = [r.get("system") if isinstance(r, dict) else None for r in systems]
    if names != ["ravel"]:
        refuse("ingest-rows", f"ingest.json's rows are {names}, want the ravel row alone")
    tokens = systems[0].get("commit_tokens_by_shard")
    if not (isinstance(tokens, dict) and tokens
            and all(isinstance(t, str) and t.strip() for t in tokens.values())):
        refuse("ingest-commit-tokens", f"the ravel row's commit_tokens_by_shard is {tokens!r}, want a token for each shard it wrote")
    anchor = stamps.get("anchor_ms")
    run = (ingest.get("profile") or {}).get("run") if isinstance(ingest.get("profile"), dict) else None
    ingest_anchor = run.get("anchor_ms") if isinstance(run, dict) else None
    if not whole(anchor) or ingest_anchor != anchor:
        refuse("ingest-anchor", f"ingest.json's profile.run.anchor_ms is {ingest_anchor!r}, the source's stamps.json anchor_ms {anchor!r}")
    if anchor_flag and int(anchor_flag) != anchor:
        refuse("anchor", f"--anchor-ms {anchor_flag} is not the source's anchor_ms {anchor}")
    stage1 = stamps.get("stage1") if isinstance(stamps.get("stage1"), dict) else {}
    source_image = (stamps.get("ravel_image") or {}).get("reference") if isinstance(stamps.get("ravel_image"), dict) else None
    print(json.dumps({
        "anchor_ms": anchor, "ingest_end_hour": end_hour,
        "source_stamps_sha256": digest("stamps.json"), "source_ingest_sha256": digest("ingest.json"),
        "source_ravel_image": source_image, "source_ravel_source_commit": stamps.get("ravel_source_commit"),
        "ravel_image": image, "same_image": source_image == image,
        "source_l0": {k: l0.get(k) for k in ("readback", "series_query_ms", "verdict")},
        "l0_fold": stage1.get("l0_fold"), "l0_restart": stage1.get("l0_restart"),
    }))
elif op == "resume-verify":
    # The source's stage1-l0.inspect.txt, this run's inspect of the HEAD it
    # inherited, and the source's stage1-l0-fold.json: the HEAD must be the
    # one the source left (header and every part the same) and the fold that
    # wrote it must have built postings at that watermark. Prints
    # "CHECK<TAB>passed: ..." per check; exit 3 and "CHECK<TAB>why" on the
    # first that fails.
    source_path, now_path, fold_path = args
    def fail(check, why):
        print(f"{check}\t{why}")
        sys.exit(3)
    def head(path):
        with open(path) as f:
            lines = f.read().splitlines()
        h = {}
        for key in ("watermark_hour", "folder_id", "created_unix_ns", "parts"):
            hits = [m.group(1) for m in (re.match(rf"^{key}: (\S+)$", l) for l in lines) if m]
            if len(hits) != 1:
                fail("head_identity", f"{os.path.basename(path)} carries {len(hits)} '{key}:' lines, want 1")
            h[key] = hits[0]
        h["part_list"] = [{k: p[k] for k in ("lo", "hi", "key", "blake3", "size")} for p in inspect_parts(path)]
        return h
    try:
        was, now = head(source_path), head(now_path)
    except OSError as e:
        fail("head_identity", f"an inspect could not be read ({type(e).__name__})")
    for key in ("watermark_hour", "folder_id", "created_unix_ns", "parts"):
        if was[key] != now[key]:
            fail("head_identity", f"{key} is {now[key]}, the source's stage1-l0.inspect.txt says {was[key]}")
    if len(was["part_list"]) != len(now["part_list"]):
        fail("head_identity", f"{len(now['part_list'])} part lines, the source's {len(was['part_list'])}")
    for i, (a, b) in enumerate(zip(was["part_list"], now["part_list"])):
        for k in ("lo", "hi", "key", "blake3", "size"):
            if a[k] != b[k]:
                fail("head_identity", f"part[{i}] {k} is {b[k]}, the source's {a[k]}")
    try:
        fold = load(fold_path)
        assert isinstance(fold, dict)
    except (OSError, ValueError, AssertionError) as e:
        fail("fold_postings_built", f"stage1-l0-fold.json is not a JSON object ({type(e).__name__})")
    if fold.get("postings_built") is not True:
        fail("fold_postings_built", f"the source's stage1-l0-fold.json says postings_built {fold.get('postings_built')!r}")
    if str(fold.get("watermark_hour")) != now["watermark_hour"]:
        fail("fold_watermark", f"the source's stage1-l0-fold.json watermark_hour is {fold.get('watermark_hour')!r}, "
                               f"the inherited HEAD's {now['watermark_hour']}")
    print(f"head_identity\tpassed: watermark_hour {now['watermark_hour']}, folder_id, created_unix_ns and "
          f"{len(now['part_list'])} parts (range, key, blake3, size) as the source's stage1-l0.inspect.txt")
    print("fold_postings_built\tpassed: the source's stage1-l0-fold.json says postings_built true")
    print(f"fold_watermark\tpassed: the source's stage1-l0-fold.json watermark_hour {fold.get('watermark_hour')} is the inherited HEAD's")
elif op == "resume-l1-parts":
    # stamps.json after objects-l1 of a resumed run: the L1 parts the folded
    # catalog publishes against the m/l1 keys in the bucket. Keys left by the
    # source run's compaction that no HEAD references may stay unpublished;
    # more unpublished keys than the bucket held before stage1-l1-compact, or
    # fewer keys than published parts, fail (exit 3).
    (stamps_path,) = args
    try:
        ro = load(stamps_path)["ravel_only"]
        published = ro["l1"]["catalog_objects"]["l1_objects"]
        bucket_objects = ro["l1"]["objects"]["l1"]["count"]
        inherited = ro["resume"]["verify"]["inherited_l1_objects"]
        assert whole(published) and whole(bucket_objects) and whole(inherited)
    except (OSError, ValueError, KeyError, TypeError, AssertionError) as e:
        print(f"ravel_only.l1.catalog_objects.l1_objects, ravel_only.l1.objects.l1.count or "
              f"ravel_only.resume.verify.inherited_l1_objects could not be read ({type(e).__name__})")
        sys.exit(4)
    unpublished = bucket_objects - published
    doc = {"published": published, "bucket_objects": bucket_objects, "unpublished": unpublished,
           "inherited_bucket_objects": inherited,
           "basis": "published is the folded catalog's L1 rows (catalog list), bucket_objects the m/l1 keys in the bucket; "
                    "the source run's compaction may have written keys no HEAD references, at most the m/l1 keys "
                    "the bucket held before stage1-l1-compact (inherited_bucket_objects)"}
    print(json.dumps(doc))
    if unpublished < 0 or unpublished > inherited:
        sys.exit(3)
elif op == "override":
    # docker compose config --format json on stdin; Prometheus' command with
    # --query.max-samples replaced by N, as a compose override document.
    n = args[0]
    cmd = json.load(sys.stdin)["services"]["prometheus"]["command"]
    hits = [i for i, a in enumerate(cmd) if a.startswith("--query.max-samples=")]
    if len(hits) != 1:
        print(f"expected one --query.max-samples in Prometheus' command, found {len(hits)}",
              file=sys.stderr)
        sys.exit(3)
    cmd = list(cmd)
    cmd[hits[0]] = f"--query.max-samples={n}"
    print(json.dumps({"services": {"prometheus": {"command": cmd}}}, indent=2))
elif op == "ravel-objects":
    # aws s3api list-objects-v2 JSON (every page merged), the output path, the
    # bucket, the endpoint, then MIN:MAX or "". Exit 0 clean, 3 when the data
    # count is outside the band, 4 when the listing cannot be counted.
    listing_path, out_path, bucket, endpoint, band = args
    try:
        listing = load(listing_path)
    except (OSError, ValueError) as e:
        print(f"the listing is not JSON: {type(e).__name__}")
        sys.exit(4)
    if not isinstance(listing, dict):
        print("the listing is not a list-objects-v2 document")
        sys.exit(4)
    if listing.get("NextToken") or listing.get("NextContinuationToken") or listing.get("IsTruncated"):
        print("the listing is truncated: it carries a continuation token")
        sys.exit(4)
    rows = listing.get("Contents") or []
    # data is the L0 data objects (the band counts them), l1 the L1 parts a
    # compaction wrote under t/<tenant>/m/l1/.
    kinds = {k: {"count": 0, "bytes": 0} for k in ("data", "l1", "commit", "qualify", "other")}
    total = {"count": 0, "bytes": 0}
    for row in rows:
        key, size = (row.get("Key"), row.get("Size")) if isinstance(row, dict) else (None, None)
        if not isinstance(key, str) or not isinstance(size, int):
            print(f"a listing row has no Key or integer Size: {row!r}")
            sys.exit(4)
        total["count"] += 1
        total["bytes"] += size
        if re.match(r"t/[^/]+/m/l0/", key) and key.endswith(".rseg"):
            kind = "data"
        elif re.match(r"t/[^/]+/m/l1/", key) and key.endswith(".rseg"):
            kind = "l1"
        elif re.match(r"t/[^/]+/m/c/", key):
            kind = "commit"
        elif key.startswith("sys/qualify/"):
            kind = "qualify"
        else:
            kind = "other"
        kinds[kind]["count"] += 1
        kinds[kind]["bytes"] += size
    for field in ("count", "bytes"):
        summed = sum(k[field] for k in kinds.values())
        if summed != total[field]:
            print(f"the kinds' {field} sum to {summed}, the listing's total is {total[field]}")
            sys.exit(4)
    doc = {"bucket": bucket, "endpoint": endpoint, **kinds, "total": total}
    verdict = None
    if band:
        lo, hi = (int(x) for x in band.split(":"))
        n = kinds["data"]["count"]
        verdict = "above" if n > hi else "below" if n < lo else "ok"
        doc["band"] = {"min": lo, "max": hi, "counts": "data", "verdict": verdict}
    else:
        doc["band"] = "not set: no --ravel-objects-band given"
    dump(out_path, doc)
    line = (f"data {kinds['data']['count']} ({kinds['data']['bytes']} B), "
            f"l1 {kinds['l1']['count']} ({kinds['l1']['bytes']} B), "
            f"commit {kinds['commit']['count']}, qualify {kinds['qualify']['count']}, "
            f"other {kinds['other']['count']}, total {total['count']} ({total['bytes']} B) in {bucket}")
    if verdict is None:
        print(line + "; no --ravel-objects-band set, counts stamped only")
    elif verdict == "ok":
        print(line + f"; data count inside --ravel-objects-band {band}")
    else:
        print(line + f"; data count {kinds['data']['count']} {verdict} --ravel-objects-band {band}")
        sys.exit(3)
elif op == "newest-time":
    # The newest generated sample, in seconds, as metricsbench_query evaluates
    # an instant entry: anchor_ms + (steps - 1) * scrape_interval_secs * 1000.
    p = load(args[0])["profile"]
    ms = p["run"]["anchor_ms"] + (p["run"]["steps"] - 1) * p["scrape_interval_secs"] * 1000
    print(f"{ms // 1000}.{ms % 1000:03d}")
elif op == "corpus-query":
    corpus, entry = args
    for e in load(corpus).get("entries", []):
        if e.get("id") == entry:
            print(e["promql"])
            sys.exit(0)
    sys.exit(3)
elif op == "corpus-entry-profiles":
    corpus, entry = args
    for e in load(corpus).get("entries", []):
        if e.get("id") == entry:
            print(" ".join(e.get("profiles", [])))
            sys.exit(0)
    sys.exit(3)
elif op == "falsification":
    body_path, code, out_path, entry, query, at, max_samples, profile = args
    doc = {"entry": entry, "query": query, "time": at, "profile": profile,
           "query_max_samples": int(max_samples), "http_status": int(code),
           "status": None, "errorType": None, "error": None, "result_series_count": None}
    try:
        body = load(body_path)
    except (OSError, ValueError) as e:
        doc["error"] = f"response body is not JSON: {type(e).__name__}"
        dump(out_path, doc)
        sys.exit(3)
    doc["status"] = body.get("status")
    doc["errorType"] = body.get("errorType")
    doc["error"] = body.get("error")
    result = (body.get("data") or {}).get("result")
    if isinstance(result, list):
        doc["result_series_count"] = len(result)
    dump(out_path, doc)
elif op == "object-spans":
    # `catalog list --json` stdout (one JSON document per line and per
    # segment; the store header goes to stderr), `catalog inspect` text,
    # ravel-objects.json, the output path, the tenant, then the two commands
    # as run. Exit 0 and the stamp as JSON on stdout, or 4 and why not on
    # stdout, writing nothing. SPANS_SEGMENT_FIELDS is the key list ravel-cli's
    # catalog_list_json_line test pins.
    SPANS_SEGMENT_FIELDS = ("level", "object_size", "ingest_hour_bucket", "min_event_ts_ns", "max_event_ts_ns")
    list_path, inspect_path, objects_path, out_path, tenant, list_cmd, inspect_cmd = args
    try:
        with open(list_path) as f:
            lines = [l for l in f.read().splitlines() if l.strip()]
    except OSError as e:
        print(f"the catalog listing could not be read ({type(e).__name__})")
        sys.exit(4)
    segments = []
    for n, l in enumerate(lines, 1):
        try:
            seg = json.loads(l)
        except ValueError:
            print(f"line {n} of the catalog listing is not a JSON document")
            sys.exit(4)
        if not isinstance(seg, dict) or any(k not in seg for k in SPANS_SEGMENT_FIELDS):
            print(f"line {n} of the catalog listing lacks one of {', '.join(SPANS_SEGMENT_FIELDS)}")
            sys.exit(4)
        segments.append(seg)
    if not segments:
        print("the catalog listing printed no segment line")
        sys.exit(4)
    try:
        with open(inspect_path) as f:
            m = re.search(r"^parts: ([0-9]+)$", f.read(), re.M)
    except OSError:
        m = None
    if not m:
        print("no snapshot HEAD: catalog inspect printed no parts line, so the fold published none")
        sys.exit(4)
    parts = int(m.group(1))
    if parts < 1:
        print("the snapshot HEAD covers no part")
        sys.exit(4)
    NS_H = 3600 * 10**9
    # Lower bound inclusive, upper bound exclusive, except the last two:
    # "6 to 24 h" includes 24 h and "over 24 h" is strictly above it.
    edges = [("under 1 h", lambda s: s < NS_H), ("1 to 2 h", lambda s: NS_H <= s < 2 * NS_H),
             ("2 to 6 h", lambda s: 2 * NS_H <= s < 6 * NS_H), ("6 to 24 h", lambda s: 6 * NS_H <= s <= 24 * NS_H),
             ("over 24 h", lambda s: s > 24 * NS_H)]
    hist = [{"bucket": name, "objects": 0, "bytes": 0} for name, _ in edges]
    hours = set()
    total_bytes = 0
    for seg in segments:
        try:
            span = seg["max_event_ts_ns"] - seg["min_event_ts_ns"]
            size, hour, level = seg["object_size"], seg["ingest_hour_bucket"], seg["level"]
            assert span >= 0 and isinstance(size, int) and level in ("L0", "L1")
        except (KeyError, TypeError, AssertionError):
            print(f"a listed segment has no usable event bounds, size, ingest hour or level: {seg!r}")
            sys.exit(4)
        hits = [i for i, (_, test) in enumerate(edges) if test(span)]
        assert len(hits) == 1
        hist[hits[0]]["objects"] += 1
        hist[hits[0]]["bytes"] += size
        hours.add(hour)
        total_bytes += size
    doc = {"tenant": tenant, "signal": "metrics",
           "inspector": {"entries": list_cmd, "snapshot_parts": inspect_cmd},
           "object_count": len(segments), "object_bytes": total_bytes,
           "distinct_ingest_hours": len(hours), "snapshot_parts": parts,
           "span_unit": "hours of event time (max event ts minus min event ts) per data object",
           "histogram": hist}
    try:
        data_count = load(objects_path)["data"]["count"]
    except (OSError, ValueError, KeyError, TypeError):
        data_count = None
    doc["ravel_objects_data_count"] = data_count
    # null, not false, when there is no count to compare against.
    doc["matches_ravel_objects"] = None if data_count is None else data_count == len(segments)
    dump(out_path, doc)
    print(json.dumps({"status": "ok", "file": "ravel-object-spans.json", "inspector": doc["inspector"],
                      "object_count": len(segments), "matches_ravel_objects": doc["matches_ravel_objects"]}))
elif op == "cold-select":
    # The corpus, the profile, a directory: one single-entry corpus file per
    # selected entry (class long_range, plus the named full-range entry,
    # declared for the profile), the ids one per line. Exit 3 when none is
    # selected; exit 4 and why on stdout when the corpus cannot be read or a
    # file cannot be written.
    corpus_path, prof, dest, extra_id = args
    try:
        corpus = load(corpus_path)
        entries = corpus["entries"]
        assert isinstance(entries, list)
    except (OSError, ValueError, KeyError, TypeError, AssertionError) as e:
        print(f"the corpus {corpus_path} could not be loaded ({type(e).__name__})")
        sys.exit(4)
    ids = []
    try:
        for e in entries:
            if e.get("class") != "long_range" and e.get("id") != extra_id:
                continue
            if "profiles" in e and prof not in e["profiles"]:
                continue
            dump(os.path.join(dest, f"corpus-{e['id']}.json"), {**corpus, "entries": [e]})
            ids.append(e["id"])
    except (OSError, KeyError, TypeError, AttributeError) as e:
        print(f"the single-entry corpus files could not be written from {corpus_path} ({type(e).__name__})")
        sys.exit(4)
    if not ids:
        sys.exit(3)
    print("\n".join(ids))
elif op == "cold-record":
    # runs file, entry, repetition, the query's exit code, its diagnostics
    # file, Ravel's /metrics scraped after the query ("" when not scraped):
    # append the one run's record.
    runs_path, entry, rep, code, diag_path, metrics_path = args
    runs = load(runs_path) if os.path.exists(runs_path) else []
    rec = {"entry": entry, "repetition": int(rep), "status": None, "latency_ms": None, "ravel_cost": None}
    why = None
    if not code.isdigit():
        why = f"failed: {code}"
    elif code != "0":
        why = f"failed: metricsbench_query exited {code}"
    else:
        try:
            cost = [c for c in load(diag_path)["ravel_cost"] if c.get("entry") == entry]
        except (OSError, ValueError, KeyError, TypeError):
            cost = []
            why = "failed: the diagnostics file carries no ravel_cost"
        if why is None and len(cost) != 1:
            why = f"failed: {len(cost)} ravel_cost records for the entry, want exactly 1"
        elif why is None:
            rec["ravel_cost"] = cost[0]
            rec["status"] = cost[0].get("status")
            rec["latency_ms"] = cost[0].get("latency_ms")
    if why:
        rec["status"] = why
    rec["catalog_state"] = cold_catalog_state(rec["ravel_cost"], why, code.isdigit(), metrics_path)
    runs.append(rec)
    dump(runs_path, runs)
elif op == "cold-final":
    # Every (entry, repetition) has exactly one record: a run whose
    # cold-record never landed gets a failed one here, naming it. Exit 4 and
    # why on stdout for an unreadable runs file or a duplicate or unexpected
    # record, writing nothing. BEFORE and AFTER are Ravel's /metrics scraped
    # around the pass, "" when not scraped.
    runs_path, out_path, prof, regime, reps, before_path, after_path, corpus_path, *ids = args
    reps = int(reps)
    if os.path.exists(runs_path):
        try:
            recorded = load(runs_path)
        except (OSError, ValueError) as e:
            print(f"runs.json is not readable ({type(e).__name__})")
            sys.exit(4)
        if not isinstance(recorded, list):
            print(f"runs.json holds a {type(recorded).__name__}, not a list of run records")
            sys.exit(4)
    else:
        recorded = []
    want = [(i, r) for i in ids for r in range(1, reps + 1)]
    by_run = {}
    for rec in recorded:
        k = (rec.get("entry"), rec.get("repetition")) if isinstance(rec, dict) else None
        if k not in want or k in by_run:
            print(f"runs.json holds a duplicate or unexpected record: {rec!r}")
            sys.exit(4)
        by_run[k] = rec
    missing = [{"entry": i, "repetition": r} for i, r in want if (i, r) not in by_run]
    lost = "failed: no record was written for this run"
    runs = [by_run.get((i, r)) or {"entry": i, "repetition": r, "status": lost, "latency_ms": None, "ravel_cost": None,
                                   "catalog_state": cold_catalog_state(None, lost, False, "")} for i, r in want]
    cycles = {}
    for side, path in (("before_pass", before_path), ("after_pass", after_path)):
        n, why = fold_cycles(path, f"Ravel's /metrics was not scraped {side.replace('_', ' ')}")
        cycles[side] = n
        if why:
            cycles[f"{side}_why_null"] = why
    doc = {"regime": regime, "comparable": False,
           "note": "diagnostic, not comparable: Ravel only, one restart per repetition, never in report.json's timed denominators; each repetition also queries the Prometheus oracle that metricsbench_query requires, and only Ravel's cost is recorded here; the cross-engine cold and warm procedure is issue #3794 (M9)",
           "profile": prof, "corpus": corpus_path, "repetitions_per_entry": reps, "entries": ids,
           "fold_cycles": {"metric": FOLD_CYCLES_METRIC, **cycles, "note": FOLD_CYCLES_NOTE}, "runs": runs}
    dump(out_path, doc)
    bad = [r for r in runs if r["ravel_cost"] is None]
    print(json.dumps({"regime": regime, "comparable": False, "file": os.path.basename(out_path),
                      "corpus": corpus_path, "entries": ids, "repetitions_per_entry": reps, "runs": len(runs),
                      "failed_runs": len(bad), "missing_runs": missing}))
elif op == "cold-count":
    # The stamps file and a cold pass's stamp key: how many cold records with
    # a ravel_cost the pass produced against the entries x repetitions it
    # selected, or 0 of 0 when the stamp says no entry applies. Exit 3 and why
    # on stdout when the stamp is neither, so the count is absent rather
    # than 0.
    stamps_path, key = args
    cur = load(stamps_path)
    for k in key.split("."):
        cur = cur.get(k) if isinstance(cur, dict) else None
    if isinstance(cur, str) and cur.startswith("not applicable:"):
        print(json.dumps({"applicable": False, "expected_records": 0, "records": 0, "records_short": 0,
                          "basis": f"{key} is {cur!r}"}))
        sys.exit(0)
    try:
        assert isinstance(cur, dict)
        entries, reps, runs, bad = cur["entries"], cur["repetitions_per_entry"], cur["runs"], cur["failed_runs"]
        assert isinstance(entries, list) and all(isinstance(v, int) and not isinstance(v, bool) for v in (reps, runs, bad))
    except (AssertionError, KeyError):
        print(f"{key} is {json.dumps(cur)[:200]}, not a cold pass stamp")
        sys.exit(3)
    expected = len(entries) * reps
    print(json.dumps({"applicable": True, "expected_records": expected, "records": runs - bad,
                      "records_short": expected - (runs - bad),
                      "basis": f"{key}: records with a ravel_cost (runs - failed_runs) against entries x repetitions_per_entry"}))
elif op in ("stage1-fold", "stage1-leaves"):
    # ravel-cli catalog fold --json's report, the step's wall time in ms:
    # print the stamp. Exit 3 and why on stdout when the report is not JSON
    # or lacks a field the stamp reads.
    report_path, wall_ms = args
    try:
        rep = load(report_path)
        assert isinstance(rep, dict)
    except (OSError, ValueError, AssertionError) as e:
        print(f"{os.path.basename(report_path)} is not a JSON report ({type(e).__name__})")
        sys.exit(3)
    if op == "stage1-fold":
        want = ["watermark_hour", "previous_watermark_hour", "no_op", "entry_count", "buckets_folded",
                "list_requests", "get_requests", "put_requests", "key_index_leaves_written",
                "key_index_leaf_bytes_written", "key_index_switch_off_over_leaves"]
    else:
        want = ["leaves_written", "leaf_bytes_written", "ranged_gets", "leaf_prefix_gets",
                "erasure_get_requests", "erasure_list_requests", "leaf_prefix_bytes_read",
                "section_bytes_read", "parts_unindexed", "parts_rebuilt", "parts_deferred",
                "parts_over_cap", "parts_erasure_gated", "uncovered_entries", "attempt_count"]
    missing = [k for k in want if k not in rep]
    if missing:
        print(f"{os.path.basename(report_path)} lacks " + ", ".join(missing))
        sys.exit(3)
    stamp = {"file": os.path.basename(report_path), "wall_ms": int(wall_ms)}
    stamp.update({k: rep[k] for k in want})
    if op == "stage1-leaves":
        # Every request count the rebuild report carries, each under its own
        # name: the top-level counts and the per-batch ones summed over
        # attempts. The report counts no GET of the HEAD itself.
        def whole(v):
            return isinstance(v, int) and not isinstance(v, bool) and v >= 0
        attempts = rep.get("attempts")
        if not isinstance(attempts, list) or not all(isinstance(a, dict) for a in attempts):
            print(f"{os.path.basename(report_path)} has no attempts list")
            sys.exit(3)
        per_batch = {"part_object_gets": "part_gets", "leaf_puts": "leaf_puts", "head_cas_puts": "head_cas_tries"}
        top = {"data_object_ranged_gets": "ranged_gets", "leaf_prefix_gets": "leaf_prefix_gets",
               "erasure_list_requests": "erasure_list_requests", "erasure_get_requests": "erasure_get_requests"}
        if not all(whole(rep[k]) for k in top.values()) or \
                not all(whole(a.get(k)) for a in attempts for k in per_batch.values()):
            print("a request count in the rebuild report is not a whole number")
            sys.exit(3)
        requests = {name: rep[k] for name, k in top.items()}
        requests.update({name: sum(a[k] for a in attempts) for name, k in per_batch.items()})
        requests["not_reported"] = "GETs of the snapshot HEAD (the rebuild report does not count them)"
        stamp["requests"] = requests
    print(json.dumps(stamp))
elif op == "stage1-leaves-series":
    # The stage1-leaves rebuild report, run with the series index on: print
    # the stage1.leaves.series_index stamp. Exit 3 and why on stdout when
    # series_index_parts_over_cap is missing or not a whole number, or
    # field_pairs is not an object.
    (report_path,) = args
    name = os.path.basename(report_path)
    try:
        rep = load(report_path)
        assert isinstance(rep, dict)
    except (OSError, ValueError, AssertionError) as e:
        print(f"{name} is not a JSON report ({type(e).__name__})")
        sys.exit(3)
    over = rep.get("series_index_parts_over_cap")
    if not isinstance(over, int) or isinstance(over, bool) or over < 0:
        print(f"{name} has no whole series_index_parts_over_cap")
        sys.exit(3)
    pairs = rep.get("field_pairs")
    if not isinstance(pairs, dict):
        print(f"{name} has no field_pairs object")
        sys.exit(3)
    fields = ("series_label", "series_class", "class_objects")
    print(json.dumps({"file": name, "series_index_parts_over_cap": over,
                      "field_pairs": {f: pairs.get(f) for f in fields},
                      "method": "the rebuild report's series_index_parts_over_cap (metrics parts given none of the series-index fields, ADR-4146) and its field_pairs for the three series fields, null for a field no part built; the leaf bytes the series fields add are not reported apart from leaf_bytes_written"}))
elif op == "stage1-compare":
    # The two passes' diagnostics files and the output path. Per entry, the
    # set of result_hash values each pass's records carry; equal when both are
    # present and the same single hash, multi-hash when both are the same set
    # of two or more (the passes agree, but a pass did not repeat its own
    # answer), differing when the sets differ. Prints the summary; exit 3 and
    # why on stdout when a diagnostics file cannot be read.
    unrouted_path, routed_path, out_path = args
    def records(path):
        doc = load(path)
        rows = doc["ravel_cost"]
        if not isinstance(rows, list):
            raise TypeError("ravel_cost is not a list")
        return rows
    try:
        unrouted, routed = records(unrouted_path), records(routed_path)
    except (OSError, ValueError, KeyError, TypeError) as e:
        print(f"the stage1 diagnostics could not be read ({type(e).__name__}: {e})")
        sys.exit(3)
    def hashes(rows):
        by = {}
        for r in rows:
            by.setdefault(r.get("entry"), set())
            if r.get("result_hash"):
                by[r["entry"]].add(r["result_hash"])
        return by
    u, r = hashes(unrouted), hashes(routed)
    equal, multi, differing, without = [], [], [], []
    for entry in sorted(set(u) | set(r), key=str):
        a, b = u.get(entry, set()), r.get(entry, set())
        if not a or not b:
            without.append(entry)
        elif a == b and len(a) == 1:
            equal.append(entry)
        elif a == b:
            multi.append({"entry": entry, "hashes": sorted(a)})
        else:
            differing.append({"entry": entry, "unrouted": sorted(a), "routed": sorted(b)})
    def pruned(rec):
        # None when the record carries no whole-number figure: counted apart,
        # never as 0.
        v = rec.get("segmentsPrunedByLabelIndex")
        return v if isinstance(v, int) and not isinstance(v, bool) else None
    # ADR-3694 row 9: the oracle's verdict on a statement is the set of
    # statuses its records carry, and routing must not change it. ok and
    # incorrect are the two answered statuses (a statement known to differ
    # from Prometheus stays incorrect in both passes); any other status is a
    # record that did not answer.
    ANSWERED = ("ok", "incorrect")
    def statuses(rows):
        by = {}
        for x in rows:
            by.setdefault(x.get("entry"), set()).add(str(x.get("status")))
        return by
    us, rs = statuses(unrouted), statuses(routed)
    status_differing = [{"entry": e, "unrouted": sorted(us.get(e, set())), "routed": sorted(rs.get(e, set()))}
                        for e in sorted(set(us) | set(rs), key=str) if us.get(e) != rs.get(e)]
    def tally(rows):
        # A record that did not answer (a timeout) carries no prune figure,
        # so records_label_index_null counts answered records only; the
        # others are records_status_unexpected.
        figures = [pruned(x) for x in rows]
        answered = [x for x in rows if x.get("status") in ANSWERED]
        return {"records": len(rows),
                "records_answered": len(answered),
                "records_answered_null_hash": sum(1 for x in answered if not x.get("result_hash")),
                "records_status_unexpected": len(rows) - len(answered),
                "records_label_index_null": sum(1 for x in answered if pruned(x) is None),
                "records_pruned_by_label_index": sum(1 for v in figures if v is not None and v > 0),
                "segments_pruned_by_label_index": sum(v for v in figures if v is not None)}
    # ADR-3694's per-value routing amendment: each distinct positive equality
    # value is its own routing pass, so a statement with n values may issue
    # up to n passes' leaf GETs. Per routed record, the passes' figures
    # summed; covering parts is the most any pass covered (every pass routes
    # the same snapshot).
    VALUE_FIELDS = ("leafGetRequests", "leafCacheHits", "partsCovered", "partsBeyondCeiling", "segmentsPrunedAlone")
    route_values, values_null, values_unreadable, over_bound = [], 0, [], set()
    for x in routed:
        vals = x.get("labelIndexValues")
        if vals is None:
            values_null += 1
            continue
        if not isinstance(vals, list) or not all(
                isinstance(v, dict) and isinstance(v.get("labels"), list)
                and all(isinstance(v.get(k), int) and not isinstance(v.get(k), bool) and v[k] >= 0 for k in VALUE_FIELDS)
                for v in vals):
            values_unreadable.append({"entry": x.get("entry"), "rep": x.get("rep")})
            continue
        n = len(vals)
        covering = max((v["partsCovered"] for v in vals), default=0)
        leaf_gets = sum(v["leafGetRequests"] for v in vals)
        named = [v for v in vals if "__name__" in v["labels"]]
        row = {"entry": x.get("entry"), "rep": x.get("rep"), "n": n, "leaf_gets": leaf_gets,
               "leaf_cache_hits": sum(v["leafCacheHits"] for v in vals),
               "covering_parts": covering, "leaf_gets_bound": (1 + n) * covering,
               "parts_beyond_ceiling": sum(v["partsBeyondCeiling"] for v in vals),
               "name_pruned_alone": any(v["segmentsPrunedAlone"] > 0 for v in named) if named else None}
        if leaf_gets > row["leaf_gets_bound"]:
            over_bound.add(x.get("entry"))
        route_values.append(row)
    doc = {"schema": "metricsbench-stage1-compare/5",
           "unrouted": os.path.basename(os.path.dirname(unrouted_path)) + "/" + os.path.basename(unrouted_path),
           "routed": os.path.basename(os.path.dirname(routed_path)) + "/" + os.path.basename(routed_path),
           "entries_compared": len(equal) + len(multi) + len(differing), "entries_equal": len(equal),
           "entries_multi_hash_count": len(multi), "entries_multi_hash": multi,
           "entries_differing_count": len(differing), "entries_differing": differing,
           "entries_without_hash_count": len(without), "entries_without_hash": without,
           "status_check": "per entry, the set of statuses its stage1-unrouted records carry == the set its stage1-routed records carry (ADR-3694 row 9); records_status_unexpected counts records whose status is neither ok nor incorrect; records_answered_null_hash counts ok or incorrect records with no result_hash, and records_label_index_null those with no whole-number segmentsPrunedByLabelIndex",
           "statements_status_differing_count": len(status_differing),
           "statements_status_differing": status_differing,
           "passes": {"unrouted": tally(unrouted), "routed": tally(routed)},
           "route_values_check": "per stage1-routed record whose labelIndexValues is a list (one element per routing pass, ADR-3694's per-value routing amendment): n distinct values, leaf_gets the passes' leafGetRequests summed, leaf_cache_hits their leafCacheHits summed, covering_parts the most partsCovered of any pass, leaf_gets_bound (1 + n) x covering_parts, parts_beyond_ceiling the passes' partsBeyondCeiling summed, and name_pruned_alone whether the __name__ pass pruned a segment no other value of a plan pruned (null when no pass carries __name__); a record with a null labelIndexValues (the route did not run) is counted in routed_records_without_values, one whose passes lack a whole-number figure in routed_records_values_unreadable",
           "routed_values": route_values,
           "routed_records_with_values": len(route_values),
           "routed_records_without_values": values_null,
           "routed_records_values_unreadable_count": len(values_unreadable),
           "routed_records_values_unreadable": values_unreadable,
           "statements_leaf_gets_over_bound_count": len(over_bound),
           "statements_leaf_gets_over_bound": sorted(over_bound, key=str),
           "parts_beyond_ceiling_total": sum(v["parts_beyond_ceiling"] for v in route_values)}
    dump(out_path, doc)
    print(json.dumps({**{k: v for k, v in doc.items() if k != "routed_values"},
                      "routed_records_values_unreadable": [d["entry"] for d in values_unreadable],
                      "entries_multi_hash": [d["entry"] for d in multi],
                      "entries_differing": [d["entry"] for d in differing],
                      "statements_status_differing": [d["entry"] for d in status_differing]}))
elif op == "stage1-inspect":
    # `catalog inspect --signal metrics` text, its file name for the stamp,
    # the command as run: the snapshot HEAD's watermark hour, its part count,
    # and how many parts carry at least one label_value key-index leaf ref.
    # Exit 3 and why on stdout when there is no HEAD or the text does not
    # read as one HEAD with that many parts, each with its key_index line.
    inspect_path, name, cmd = args
    try:
        with open(inspect_path) as f:
            lines = f.read().splitlines()
    except OSError as e:
        print(f"{name} could not be read ({type(e).__name__})")
        sys.exit(3)
    absent = [l for l in lines if re.match(r"^HEAD at \S+ is absent or unreadable: ", l)]
    if absent:
        print(f"no snapshot HEAD: {absent[0]}")
        sys.exit(3)
    def header(key):
        hits = [m.group(1) for m in (re.match(rf"^{key}: ([0-9]+)$", l) for l in lines) if m]
        if len(hits) != 1:
            print(f"{name} carries {len(hits)} '{key}:' lines, want 1")
            sys.exit(3)
        return int(hits[0])
    watermark, parts = header("watermark_hour"), header("parts")
    per_part = []
    for l in lines:
        if re.match(r"^  part\[[0-9]+\] ", l):
            per_part.append({"refs": None, "leaves": 0, "label_value": 0})
            continue
        m = re.match(r"^    key_index \(field 8\): (ABSENT|[0-9]+)$", l)
        if m and per_part and per_part[-1]["refs"] is None:
            per_part[-1]["refs"] = 0 if m.group(1) == "ABSENT" else int(m.group(1))
            continue
        m = re.match(r"^      field=(\S+) slice=", l)
        if m and per_part:
            per_part[-1]["leaves"] += 1
            per_part[-1]["label_value"] += m.group(1) == "label_value"
    if len(per_part) != parts:
        print(f"{name} lists {len(per_part)} parts, its parts line says {parts}")
        sys.exit(3)
    if any(p["refs"] is None or p["refs"] != p["leaves"] for p in per_part):
        print(f"{name}: a part's key_index line is missing or does not match its leaf lines")
        sys.exit(3)
    print(json.dumps({"source": f"{cmd}: the snapshot HEAD's watermark_hour, parts and per-part key_index (field 8) leaf refs, all fields of the HEAD object itself (the command also GETs every part object, whose figures are not used here)",
                      "file": name, "watermark_hour": watermark, "parts": parts,
                      "label_value_leaf_parts": sum(1 for p in per_part if p["label_value"] > 0),
                      "label_value_leaf_refs": sum(p["label_value"] for p in per_part)}))
elif op == "stage1-control-image":
    # The control image's image-inspect line and source commit, the main
    # image's reference and source commit; the main image's resolved figures
    # come from stamps.json.
    stamps_path, control_resolved, control_commit, main_ref, main_commit = args
    main = load(stamps_path).get("ravel_image")
    print(json.dumps({"control": {**json.loads(control_resolved), "source_commit": control_commit},
                      "main": {"reference": main_ref,
                               "resolved": main.get("resolved") if isinstance(main, dict) else None,
                               "source_commit": main_commit}}))
elif op == "stage1-control-compare":
    # The unrouted and the control pass's diagnostics and the output path.
    # Per entry and per pass, over the records whose status is ok or
    # incorrect and whose every phase carries s3GetRequests and
    # s3GetWireBytes: the median latency_ms, the median per-record GETs and
    # wire bytes summed over phases, and each phase's medians. Prints the
    # summary; exit 3 and why on stdout when a diagnostics file cannot be
    # read.
    unrouted_path, control_path, out_path = args
    try:
        passes = {"unrouted": cost_rows(unrouted_path), "control": cost_rows(control_path)}
    except (OSError, ValueError, KeyError, TypeError) as e:
        print(f"the control diagnostics could not be read ({type(e).__name__}: {e})")
        sys.exit(3)
    def summarise(rows):
        by, unreadable = {}, 0
        for r in rows:
            cost, lat = record_cost(r), r.get("latency_ms")
            if r.get("status") not in ("ok", "incorrect") or cost is None or \
                    isinstance(lat, bool) or not isinstance(lat, (int, float)):
                unreadable += 1
                continue
            e = by.setdefault(r.get("entry"), {"latency": [], "gets": [], "bytes": [], "phases": {}})
            e["latency"].append(lat)
            e["gets"].append(sum(v[0] for v in cost.values()))
            e["bytes"].append(sum(v[1] for v in cost.values()))
            for name, (g, b) in cost.items():
                ph = e["phases"].setdefault(name, {"gets": [], "bytes": []})
                ph["gets"].append(g)
                ph["bytes"].append(b)
        return {k: {"records": len(v["latency"]), "latency_ms_median": median(v["latency"]),
                    "latency_ms_spread": max(v["latency"]) - min(v["latency"]),
                    "s3_get_requests_median": median(v["gets"]), "s3_get_wire_bytes_median": median(v["bytes"]),
                    "phases": {n: {"s3_get_requests_median": median(p["gets"]),
                                   "s3_get_wire_bytes_median": median(p["bytes"])}
                               for n, p in sorted(v["phases"].items())}}
                for k, v in by.items()}, unreadable
    u, u_bad = summarise(passes["unrouted"])
    c, c_bad = summarise(passes["control"])
    entries, more_gets, more_bytes, unchecked, ratios, slower = [], [], [], [], [], []
    for entry in sorted(set(u) | set(c) | {r.get("entry") for rows in passes.values() for r in rows}, key=str):
        a, b = u.get(entry), c.get(entry)
        if a is None or b is None:
            unchecked.append(entry)
            entries.append({"entry": entry, "unrouted": a, "control": b, "latency_ratio": None})
            continue
        ratio = a["latency_ms_median"] / b["latency_ms_median"] if b["latency_ms_median"] > 0 else None
        if ratio is None:
            unchecked.append(entry)
        else:
            ratios.append(ratio)
        if a["s3_get_requests_median"] > b["s3_get_requests_median"]:
            more_gets.append(entry)
        if a["s3_get_wire_bytes_median"] > b["s3_get_wire_bytes_median"]:
            more_bytes.append(entry)
        excess = a["latency_ms_median"] - b["latency_ms_median"]
        if excess > 0.05 * b["latency_ms_median"] and \
                excess > max(a["latency_ms_spread"], b["latency_ms_spread"]):
            slower.append(entry)
        entries.append({"entry": entry, "unrouted": a, "control": b, "latency_ratio": ratio})
    doc = {"schema": "metricsbench-stage1-control-compare/1",
           "method": "per entry, the median over its answered (ok or incorrect) records of each pass; GETs and wire bytes are each record's s3GetRequests and s3GetWireBytes summed over its phases; latency_ratio is the unrouted median latency_ms over the control's; latency_ms_spread is the max minus the min of a pass's latency_ms; an entry is slower when its unrouted median latency_ms exceeds the control's by more than 5% of the control's and by more than the larger of the two passes' spreads; an entry with no readable record in either pass, or a control median of 0 ms, is unchecked",
           "statements_compared": len(entries) - len(unchecked),
           "statements_more_gets_count": len(more_gets), "statements_more_gets": more_gets,
           "statements_more_bytes_count": len(more_bytes), "statements_more_bytes": more_bytes,
           "statements_unchecked_count": len(unchecked), "statements_unchecked": unchecked,
           "statements_slower_count": len(slower), "statements_slower": slower,
           "records_unreadable": {"unrouted": u_bad, "control": c_bad},
           "latency_ratio_median": median(ratios), "latency_ratio_max": max(ratios) if ratios else None,
           "entries": entries}
    dump(out_path, doc)
    print(json.dumps({k: v for k, v in doc.items() if k != "entries"}))
elif op == "stage1-answered":
    # A pass's diagnostics file. Prints how many of its ravel_cost records
    # carry status ok or incorrect; exit 3 and why when it cannot be read.
    try:
        rows = load(args[0])["ravel_cost"]
        if not isinstance(rows, list):
            raise TypeError("ravel_cost is not a list")
    except (OSError, ValueError, KeyError, TypeError) as e:
        print(f"the stage1 diagnostics could not be read ({type(e).__name__}: {e})")
        sys.exit(3)
    print(sum(1 for r in rows if isinstance(r, dict) and r.get("status") in ("ok", "incorrect")))
elif op == "stage1-hash-compare":
    # A base and an other pass's diagnostics, the output path and the two
    # passes' names. Per entry, the two passes' result_hash sets compared as
    # stage1-compare does; the other pass's records counted by status and
    # by label-index prunes; and the entries both passes answered whose
    # segmentsPrunedByLabelIndex figures differ between them. Prints the
    # summary; exit 3 and why on stdout when a diagnostics file cannot be
    # read.
    base_path, other_path, out_path, base_name, other_name = args
    try:
        base, other = cost_rows(base_path), cost_rows(other_path)
    except (OSError, ValueError, KeyError, TypeError) as e:
        print(f"the {base_name} or {other_name} diagnostics could not be read ({type(e).__name__}: {e})")
        sys.exit(3)
    a, b = hash_sets(base), hash_sets(other)
    equal, differing, without = [], [], []
    for entry in sorted(set(a) | set(b), key=str):
        x, y = a.get(entry, set()), b.get(entry, set())
        if not x or not y:
            without.append(entry)
        elif x == y:
            equal.append(entry)
        else:
            differing.append({"entry": entry, base_name: sorted(x), other_name: sorted(y)})
    def pruned(rec):
        v = rec.get("segmentsPrunedByLabelIndex")
        return v if whole(v) else None
    # Only an answered record carries a prune figure: a timeout is counted
    # in other_records_status_unexpected and nowhere below.
    answered_other = [r for r in other if r.get("status") in ("ok", "incorrect")]
    figures = [pruned(r) for r in answered_other]
    def prunes(rows, entry):
        # A record with no whole figure sorts as -1, so it never equals one.
        return sorted(-1 if pruned(r) is None else pruned(r) for r in rows
                      if r.get("entry") == entry and r.get("status") in ("ok", "incorrect"))
    answered = [e for e in sorted(set(a) | set(b), key=str) if a.get(e) and b.get(e)]
    prune_mismatch = [{"entry": e, base_name: prunes(base, e), other_name: prunes(other, e)}
                      for e in answered if prunes(base, e) != prunes(other, e)]
    doc = {"schema": "metricsbench-stage1-hash-compare/1", "base": base_name, "other": other_name,
           "entries_compared": len(equal) + len(differing), "entries_equal": len(equal),
           "entries_differing_count": len(differing), "entries_differing": differing,
           "entries_without_hash_count": len(without), "entries_without_hash": without,
           "other_records": len(other),
           "other_records_status_unexpected": sum(1 for r in other if r.get("status") not in ("ok", "incorrect")),
           "other_records_label_index_null": sum(1 for v in figures if v is None),
           "other_records_pruned_by_label_index": sum(1 for v in figures if v is not None and v > 0),
           "label_index_prune_mismatch_count": len(prune_mismatch), "label_index_prune_mismatch": prune_mismatch,
           "label_index_prune_basis": "per entry with a result_hash in both passes, the sorted segmentsPrunedByLabelIndex of its answered (ok or incorrect) records in each pass, an answered record with no whole figure as -1; an entry whose two lists differ is a mismatch; other_records_label_index_null and other_records_pruned_by_label_index count answered records only"}
    dump(out_path, doc)
    print(json.dumps({**doc, "entries_differing": [d["entry"] for d in differing]}))
elif op == "stage1-extra-hour":
    # The leaf-off and leaf-on fold reports, their wall times, the sha256 of
    # the HEAD each fold started from and of the leaf-on fold's HEAD put back
    # after both, the inspect text and catalog listing taken after that, and
    # the inspect text of the routed HEAD the leaf-on fold started from.
    # Prints the stamp; exit 3 and why on stdout when an input cannot be
    # read or lacks a field.
    off_path, on_path, off_ms, on_ms, off_head, on_head, end_head, inspect_path, list_path, base_inspect_path = args
    want = ["watermark_hour", "previous_watermark_hour", "buckets_folded", "entry_count", "put_requests",
            "key_index_leaves_written", "key_index_leaf_bytes_written", "key_index_uncovered_entries",
            "key_index_switch_off_over_leaves"]
    try:
        off, on = load(off_path), load(on_path)
        assert isinstance(off, dict) and isinstance(on, dict)
        listed = listed_objects(list_path)
        parts = inspect_parts(inspect_path)
        base_parts = inspect_parts(base_inspect_path)
    except (OSError, ValueError, AssertionError) as e:
        print(f"an extra-hour input could not be read ({type(e).__name__}: {e})")
        sys.exit(3)
    missing = [f"{n}.{k}" for n, rep in (("off", off), ("on", on)) for k in want if k not in rep]
    if missing:
        print("the extra-hour fold reports lack " + ", ".join(missing))
        sys.exit(3)
    prev = on["previous_watermark_hour"]
    if not whole(prev) or not whole(on["watermark_hour"]):
        print(f"the leaf-on fold's watermark_hour {on['watermark_hour']!r} or previous_watermark_hour {prev!r} is not a whole number")
        sys.exit(3)
    def in_hours(o, lo, hi):
        return whole(o.get("ingest_hour_bucket")) and lo <= o["ingest_hour_bucket"] <= hi
    def data_bytes(objs):
        return sum(o["object_size"] for o in objs if whole(o.get("object_size")))
    tail_objects = [o for o in listed if in_hours(o, prev + 1, on["watermark_hour"])]
    # The parts the leaf-on fold wrote: every part its HEAD carries that the
    # routed HEAD it started from does not, by key and blake3. A re-encoded
    # part whose hours all lie at or below prev is one of them.
    base_ids = {(p["key"], p["blake3"]) for p in base_parts}
    tail_parts = [p for p in parts if (p["key"], p["blake3"]) not in base_ids]
    repartitioned = [p for p in tail_parts if p["hi"] <= prev]
    # Each listed object once, however many tail parts' ranges hold its hour.
    covered = [o for o in listed if any(in_hours(o, p["lo"], p["hi"]) for p in tail_parts)]
    covered_bytes = data_bytes(covered)
    uncovered = [p["key"] for p in tail_parts
                 if not any(l["field"] == "label_value" for l in p["leaves"]) or any(l["uncovered"] > 0 for l in p["leaves"])]
    leaf_bytes = on["key_index_leaf_bytes_written"]
    off_ms, on_ms = int(off_ms), int(on_ms)
    print(json.dumps({
        "method": "ravel-server stopped; the routed HEAD saved after stage1-leaves put back and read back, catalog fold --writers-stopped --key-index-leaves with the label index on (stage1.label_index_flags.cli names its flag, if any) timed from it, its HEAD saved; the HEAD saved before stage1-leaves (no leaf ever built on it) put back and read back, catalog fold --writers-stopped with the leaf-off flag (key_index_leaves_flag.flag, empty on an image that builds no leaf unless asked) timed from it; the leaf-on fold's HEAD put back and read back. The catalog HEAD is the one mutable catalog object; parts, leaves and data objects are immutable and content-keyed. The leaf-on fold runs first, so an object it wrote that the leaf-off fold would write with the same content is already there for the leaf-off fold, which can only make the leaf-off fold cheaper: wall_ratio_on_off errs high",
        "start_mismatches": int(off["previous_watermark_hour"] != prev),
        "head_sha256": {"fold_off_start": off_head, "fold_on_start": on_head, "after": end_head},
        "previous_watermark_hour": prev, "watermark_hour": on["watermark_hour"],
        "fold_off": {"wall_ms": off_ms, **{k: off[k] for k in want}},
        "fold_on": {"wall_ms": on_ms, **{k: on[k] for k in want}},
        "wall_ratio_on_off": on_ms / off_ms if off_ms > 0 else None,
        "tail_objects": len(tail_objects), "tail_data_bytes": data_bytes(tail_objects),
        "leaf_bytes": leaf_bytes,
        "leaf_bytes_denominator_objects": len(covered), "leaf_bytes_denominator": covered_bytes,
        "leaf_bytes_ratio": leaf_bytes / covered_bytes if covered_bytes > 0 else None,
        "leaf_bytes_basis": "fold_on.key_index_leaf_bytes_written (leaf_bytes) over the object_size of the listed objects whose ingest_hour_bucket lies in the lo..=hi range of some tail part, each object counted once (leaf_bytes_denominator); a tail part is a part of the leaf-on fold's HEAD whose key and blake3 the routed HEAD it started from (stage1-routed.inspect.txt) does not carry, so every part that fold wrote, a re-encoded part over older hours included, and a part's leaves index all its hours, not only the new one",
        "tail_parts": len(tail_parts), "repartitioned_parts": len(repartitioned),
        "repartitioned_parts_keys": [p["key"] for p in repartitioned],
        "uncovered_tail_parts_count": len(uncovered),
        "uncovered_tail_parts": uncovered,
        "uncovered_basis": "tail parts (as for leaf_bytes_basis) that carry no label_value leaf or a leaf with uncovered_count above 0; repartitioned_parts counts the tail parts whose range ends at or below previous_watermark_hour"}))
elif op == "stage1-compact":
    # `maintain compact-tenant` text output, its wall time, the command:
    # every counter it prints once at the start of a line. Exit 3 and why on
    # stdout when a counter is absent or repeated.
    out_path, wall_ms, cmd = args
    keys = ["compacted", "already", "rewrite_present", "not_sealed", "below_min", "tombstoned",
            "claim_skipped", "claim_cancelled", "held_out_of_window", "geometry_unsupported",
            "held_reader_bound", "parts (wrote)", "wall_time_ms", "failed"]
    try:
        with open(out_path) as f:
            lines = f.read().splitlines()
    except OSError as e:
        print(f"{os.path.basename(out_path)} could not be read ({type(e).__name__})")
        sys.exit(3)
    stamp = {"command": cmd, "wall_ms": int(wall_ms)}
    for k in keys:
        hits = [l[len(k) + 2:] for l in lines if l.startswith(k + ": ")]
        if len(hits) != 1 or not hits[0].isdigit():
            print(f"{os.path.basename(out_path)} carries {len(hits)} '{k}:' lines, want 1 whole number")
            sys.exit(3)
        stamp[k.replace(" (wrote)", "_written")] = int(hits[0])
    print(json.dumps(stamp))
elif op == "stage1-l1":
    # The catalog listing after the L1 fold: data objects per level.
    (list_path,) = args
    try:
        listed = listed_objects(list_path)
    except (OSError, ValueError) as e:
        print(f"{os.path.basename(list_path)} could not be read ({type(e).__name__})")
        sys.exit(3)
    print(json.dumps({"file": os.path.basename(list_path),
                      "l0_objects": sum(1 for o in listed if o.get("level") == "L0"),
                      "l1_objects": sum(1 for o in listed if o.get("level") == "L1"),
                      "l1_bytes": sum(o.get("object_size", 0) for o in listed
                                      if o.get("level") == "L1" and whole(o.get("object_size")))}))
elif op == "stage1-erasure-corpus":
    # The corpus, the output path, a label and a value: every vector
    # selector in each entry's promql gains LABEL!="VALUE", so the pass
    # answers what the tenant holds without that subject's series. An entry
    # whose every selector already carries LABEL="VALUE" can only answer
    # empty after that, so it is marked expected.intended_empty with a
    # reason; an entry with any other matcher on LABEL (a negative or regex
    # one, or the equality on some selectors only) is refused, since the
    # rewrite would contradict it in a way no mark describes. Prints the
    # rewritten and intended-empty entry ids; exit 3 and why on stdout on
    # text the lexer cannot follow or on such an entry.
    import ast
    corpus_path, out_path, label, value = args
    KEYWORDS = {"by", "without", "on", "ignoring", "group_left", "group_right", "offset", "bool",
                "and", "or", "unless", "atan2", "inf", "nan", "start", "end"}
    LIST_OPENERS = {"by", "without", "on", "ignoring", "group_left", "group_right"}
    matcher = f'{label}!="{value}"'
    STRING = r'''"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|`[^`]*`'''
    MATCHER = re.compile(r"\s*([A-Za-z_][A-Za-z0-9_]*|" + STRING + r")\s*(=~|!~|!=|=)\s*(" + STRING + r")\s*$")
    def unquote(t):
        return t[1:-1] if t.startswith("`") else ast.literal_eval(t)
    def subject_matchers(inner):
        # The (op, value) of each matcher on LABEL in a selector's braces;
        # a bare string is a metric name and carries no label.
        parts, cur, quote, k = [], "", None, 0
        while k < len(inner):
            c = inner[k]
            if quote:
                cur += c
                if c == "\\" and quote != "`" and k + 1 < len(inner):
                    cur += inner[k + 1]
                    k += 1
                elif c == quote:
                    quote = None
            elif c in "\"'`":
                quote, cur = c, cur + c
            elif c == ",":
                parts, cur = parts + [cur], ""
            else:
                cur += c
            k += 1
        found = []
        for part in parts + [cur]:
            if not part.strip() or re.fullmatch(r"\s*(?:" + STRING + r")\s*", part):
                continue
            m = MATCHER.match(part)
            if not m:
                raise ValueError(f"matcher {part.strip()!r} cannot be read")
            name = unquote(m.group(1)) if m.group(1)[0] in "\"'`" else m.group(1)
            if name == label:
                found.append((m.group(2), unquote(m.group(3))))
        return found
    def rewrite(q):
        # The rewritten text and, per vector selector, the matchers on LABEL
        # it carried before the rewrite.
        selectors = []
        out, i, n, list_next = [], 0, len(q), False
        def skip_ws(j):
            while j < n and q[j].isspace():
                j += 1
            return j
        while i < n:
            ch = q[i]
            if ch in "\"'`":
                j = i + 1
                while j < n and q[j] != ch:
                    j += 2 if q[j] == "\\" and ch != "`" else 1
                if j >= n:
                    raise ValueError(f"unterminated string at {i}")
                out.append(q[i:j + 1])
                i = j + 1
            elif ch == "[":
                j = q.find("]", i)
                if j < 0:
                    raise ValueError(f"unterminated range at {i}")
                out.append(q[i:j + 1])
                i = j + 1
            elif ch == "(" and list_next:
                j = q.find(")", i)
                if j < 0:
                    raise ValueError(f"unterminated label list at {i}")
                out.append(q[i:j + 1])
                i, list_next = j + 1, False
            elif ch == "{":
                j = skip_ws(i + 1)
                out.append("{" + matcher + ("" if j < n and q[j] == "}" else ","))
                i += 1
                start = i
                depth_str = None
                while i < n and (q[i] != "}" or depth_str):
                    if depth_str:
                        if q[i] == "\\":
                            out.append(q[i:i + 2])
                            i += 2
                            continue
                        if q[i] == depth_str:
                            depth_str = None
                    elif q[i] in "\"'`":
                        depth_str = q[i]
                    out.append(q[i])
                    i += 1
                if i >= n:
                    raise ValueError("unterminated selector")
                selectors.append(subject_matchers(q[start:i]))
                out.append("}")
                i += 1
            elif ch.isalpha() or ch in "_:":
                j = i
                while j < n and (q[j].isalnum() or q[j] in "_:"):
                    j += 1
                word = q[i:j]
                out.append(word)
                k = skip_ws(j)
                m = re.match(r"[A-Za-z_]+", q[k:])
                # Every word decides whether a following ( is a label list,
                # so a bare group_left or group_right (its list is optional)
                # leaves the next word's ( to be read as a call.
                list_next = word in LIST_OPENERS
                if word.lower() in KEYWORDS:
                    pass
                elif k < n and q[k] in "({":
                    # A function or aggregation call, or a name the next
                    # branch gives its matcher inside the braces.
                    pass
                elif m and m.group(0) in ("by", "without"):
                    # An aggregation whose grouping comes before its argument.
                    pass
                else:
                    out.append("{" + matcher + "}")
                    selectors.append([])
                i = j
            elif ch.isdigit() or ch == ".":
                j = i
                while j < n and (q[j].isalnum() or q[j] == "." or (q[j] in "+-" and q[j - 1] in "eE")):
                    j += 1
                out.append(q[i:j])
                i = j
            else:
                if not ch.isspace():
                    list_next = False
                out.append(ch)
                i += 1
        return "".join(out), selectors
    reason = (f"the erasure reference and pending passes exclude {label}=\"{value}\" from every selector, "
              f"and every selector of this entry selects {label}=\"{value}\"")
    try:
        doc = load(corpus_path)
        rewritten, intended_empty, refused = [], [], []
        for e in doc["entries"]:
            q, selectors = rewrite(e["promql"])
            on_label = [m for sel in selectors for m in sel]
            if any(op != "=" for op, _ in on_label):
                refused.append(f"{e['id']} ({', '.join(label + op + json.dumps(v) for op, v in on_label)})")
            elif on_label and all(sel == [("=", value)] for sel in selectors):
                intended_empty.append(e["id"])
                e["expected"] = {**(e.get("expected") or {}), "intended_empty": True, "reason": reason}
            elif ("=", value) in on_label:
                refused.append(f"{e['id']} ({label}={json.dumps(value)} on some selectors only)")
            if q != e["promql"]:
                rewritten.append(e["id"])
            e["promql"] = q
    except (OSError, ValueError, KeyError, TypeError, SyntaxError) as e:
        print(f"the corpus could not be rewritten ({type(e).__name__}: {e})")
        sys.exit(3)
    if refused:
        print(f"the rewrite would contradict a matcher on {label} in: {'; '.join(refused)}")
        sys.exit(3)
    dump(out_path, doc)
    print(json.dumps({"matcher": matcher, "entries": len(doc["entries"]), "rewritten": rewritten,
                      "intended_empty_ids": intended_empty}))
elif op == "stage1-erasure-status":
    # `erase status` text (services/ravel-cli/src/erase.rs print_state) and
    # the request id: its state, deferral cause and the acknowledgement and
    # completion instants. Exit 3 and why on stdout unless the request's
    # state line is there exactly once.
    status_path, request_id = args
    try:
        with open(status_path) as f:
            lines = f.read().splitlines()
    except OSError as e:
        print(f"{os.path.basename(status_path)} could not be read ({type(e).__name__})")
        sys.exit(3)
    states = [m.group(1) for m in (re.match(rf"^{re.escape(request_id)}: (PENDING|COMPLETED|UNKNOWN)", l) for l in lines) if m]
    if len(states) != 1:
        print(f"{os.path.basename(status_path)} carries {len(states)} state lines for {request_id}, want 1")
        sys.exit(3)
    def field(name):
        hits = [l.split(":", 1)[1].strip() for l in lines if l.startswith(f"  {name}:")]
        return hits[0] if len(hits) == 1 else None
    def ns(name):
        v = field(name)
        return int(v) if v is not None and v.isdigit() else None
    print(json.dumps({"request_id": request_id, "state": states[0],
                      "deferral_cause": field("deferral cause"),
                      "requested_unix_ns": ns("requested_unix_ns"),
                      "completed_unix_ns": ns("completed_unix_ns")}))
elif op == "stage1-erasure-leaves":
    # The inspect text and the catalog listing before the erasure and after
    # its fold. erase status prints no per-bucket figure and the completion
    # record's bucket drops are empty, so the erased hours are read from the
    # listings: the rewrite writes each output under a new content-keyed L1
    # key (crates/ravel-maintain/src/erasure_rewrite.rs:1474-1482,
    # keys::l1_part_key) whose rewrite record supersedes its inputs, so an
    # erased hour is an ingest hour holding a data-object key before that
    # the listing after no longer resolves. A completed windowless erasure
    # rewrites every listed (shard, hour) bucket
    # (services/ravel-server/src/maintain.rs:3614-3626), copying the series
    # it does not erase into the new part (erasure_rewrite.rs:1180-1192), so
    # a key listed both before and after is a bucket the rewrite missed
    # (keys_surviving). Every pre-erasure part whose
    # lo..=hi range holds an erased hour must be gone after the fold (no part
    # after carries its key and blake3), and no leaf such a part referenced
    # may be referenced after.
    pre_path, post_path, pre_list_path, post_list_path = args
    try:
        pre, post = inspect_parts(pre_path), inspect_parts(post_path)
        pre_list, post_list = listed_objects(pre_list_path), listed_objects(post_list_path)
    except (OSError, ValueError) as e:
        print(f"an erasure-leaves input could not be read ({type(e).__name__}: {e})")
        sys.exit(3)
    if not pre or not post:
        print(f"the inspect text lists {len(pre)} parts before the erasure and {len(post)} after, want at least 1 each")
        sys.exit(3)
    bad = [n for n, rows in (("before", pre_list), ("after", post_list)) for o in rows
           if not isinstance(o.get("key"), str) or not whole(o.get("ingest_hour_bucket"))]
    if bad:
        print(f"the catalog listing {bad[0]} the erasure has a line without a key or a whole ingest_hour_bucket")
        sys.exit(3)
    keys_after = {o["key"] for o in post_list}
    keys_before = {o["key"] for o in pre_list}
    by_hour = {}
    for o in pre_list:
        by_hour.setdefault(o["ingest_hour_bucket"], set()).add(o["key"])
    surviving = sorted(keys_before & keys_after)
    erased = [{"hour": h, "keys_before": len(ks), "keys_gone": len(ks - keys_after),
               "keys_new": len({o["key"] for o in post_list if o["ingest_hour_bucket"] == h} - keys_before)}
              for h, ks in sorted(by_hour.items()) if ks - keys_after]
    hours = [e["hour"] for e in erased]
    def over(p):
        return [h for h in hours if p["lo"] <= h <= p["hi"]]
    overlapping = [p for p in pre if over(p)]
    after = {(p["key"], p["blake3"]) for p in post}
    carried = [{"key": p["key"], "blake3": p["blake3"], "range": [p["lo"], p["hi"]], "erased_hours": over(p)}
               for p in overlapping if (p["key"], p["blake3"]) in after]
    post_leaves = {l["key"]: p["key"] for p in post for l in p["leaves"]}
    stale = [{"part_before": p["key"], "part_after": post_leaves[l["key"]], "leaf": l["key"], "field": l["field"]}
             for p in overlapping for l in p["leaves"] if l["key"] in post_leaves]
    print(json.dumps({"parts_before": len(pre), "parts_after": len(post),
                      "objects_before": len(pre_list), "objects_after": len(post_list),
                      "hours_before_count": len(by_hour),
                      "keys_surviving_count": len(surviving), "keys_surviving": surviving[:20],
                      "erased_hours_count": len(erased), "erased_hours": erased,
                      "overlapping_parts_count": len(overlapping),
                      "carried_over_parts_count": len(carried), "carried_over_parts": carried,
                      "leaves_after": sum(len(p["leaves"]) for p in post),
                      "stale_leaves_count": len(stale), "stale_leaves": stale,
                      "basis": "catalog list --json before the erasure (stage1-erasure-reference.objects.jsonl) and after its fold (stage1-erasure.objects.jsonl): an erased hour is an ingest_hour_bucket holding a key before that is not listed after, since the rewrite's output is a new content-keyed L1 key that supersedes its inputs; a surviving key is a key listed both before and after (keys_surviving names at most 20 of them), which a completed windowless erasure leaves none of, since it rewrites every listed (shard, hour) bucket; hours_before_count is the ingest hours listed before; a compaction the maintain container ran in the same window replaces keys the same way and also reads as an erased hour. catalog inspect before (stage1-erasure-reference.inspect.txt) and after (stage1-erasure.inspect.txt): an overlapping part is a part before whose lo..=hi range holds an erased hour; a carried-over part is an overlapping part whose key and blake3 a part after still carries; a stale leaf is a leaf key an overlapping part referenced that a part after still references"}))
elif op == "stage1-head-sha":
    # A directory `aws s3 cp --recursive` filled with the metrics catalog
    # HEADs: the sha256 of the one HEAD. Exit 3 and why on stdout unless
    # exactly one */catalog/m/HEAD is there.
    import hashlib
    (root,) = args
    heads = sorted(os.path.join(d, f) for d, _, files in os.walk(root) for f in files
                   if f == "HEAD" and d.endswith(os.path.join("catalog", "m")))
    if len(heads) != 1:
        print(f"{root} holds {len(heads)} metrics catalog HEADs, want 1")
        sys.exit(3)
    with open(heads[0], "rb") as f:
        print(hashlib.sha256(f.read()).hexdigest())
elif op == "stage1-holders":
    # holders.json, the unrouted and the routed pass's diagnostics, the
    # catalog listing the count read, the watermark hour of the snapshot the
    # listing was taken in, the bucket, and that snapshot's name. Per statement, every unrouted record's
    # segmentsFetched must equal unrouted_fetched_expected (the objects the
    # resolve returns plus those only a min_commit_token adds), and, for a
    # route_bound statement, every routed record's segmentsPrunedByLabelIndex
    # must equal expected_routed_prunes and its keyIndex phase must show a
    # leaf read when the resolve returns an object; prints the stamp. With
    # an eighth argument, series-index (MB_SERIES_INDEX=1), a routed record
    # the series route answered in full is checked against
    # expected_series_prunes with segmentsPrunedBySeriesIndex instead. Exit 3
    # and why on stdout when an input cannot be read.
    holders_path, diag_path, routed_path, list_path, watermark, bucket, listing_state, *mode = args
    series_mode = mode == ["series-index"]
    if mode and not series_mode:
        print(f"stage1-holders takes series-index or nothing after the listing state, got {mode}")
        sys.exit(3)
    try:
        doc = load(holders_path)
        rows = load(diag_path)["ravel_cost"]
        routed_rows = load(routed_path)["ravel_cost"]
        with open(list_path) as f:
            listed = [json.loads(l) for l in f.read().splitlines() if l.strip()]
        statements = doc["statements"]
        assert isinstance(rows, list) and isinstance(routed_rows, list) and isinstance(statements, list)
        above = sum(1 for o in listed if o["ingest_hour_bucket"] > int(watermark))
    except (OSError, ValueError, KeyError, TypeError, AssertionError) as e:
        print(f"the holders inputs could not be read ({type(e).__name__}: {e})")
        sys.exit(3)
    def whole(v):
        return isinstance(v, int) and not isinstance(v, bool)
    def by_entry(records, field):
        out = {}
        for r in records:
            v = r.get(field)
            out.setdefault(r.get("entry"), []).append(v if whole(v) else None)
        return out
    def leaf_read(r):
        phases = r.get("phases")
        key_index = [p for p in phases if isinstance(p, dict) and p.get("phase") == "keyIndex"] \
            if isinstance(phases, list) else []
        return any((whole(p.get("s3GetRequests")) and p["s3GetRequests"] > 0)
                   or (whole(p.get("cacheHits")) and p["cacheHits"] > 0) for p in key_index)
    def probe_wire_bytes(r):
        # The record's probe-phase s3GetWireBytes alone; None when it has no
        # probe phase or one lacks the figure.
        phases = r.get("phases")
        probe = [p for p in phases if isinstance(p, dict) and p.get("phase") == "probe"] \
            if isinstance(phases, list) else []
        if not probe or not all(whole(p.get("s3GetWireBytes")) and p["s3GetWireBytes"] >= 0 for p in probe):
            return None
        return sum(p["s3GetWireBytes"] for p in probe)
    # Only an answered (ok or incorrect) record carries the figures checked
    # below. A statement whose every record of a pass timed out is counted
    # apart from one whose answered record lacks a figure.
    def answered(records):
        return [r for r in records if r.get("status") in ("ok", "incorrect")]
    def timed_out(records, sid):
        mine = [r for r in records if r.get("entry") == sid]
        return bool(mine) and all(r.get("status") == "timeout" for r in mine)
    def series_route(r):
        # The series route's outcome on one record, from its seriesIndex:
        # answered when it answered every (plan, part) pair, so its prunes
        # count under segmentsPrunedBySeriesIndex alone; declined when it
        # answered none and none when it routed no plan, so they count under
        # segmentsPrunedByLabelIndex; mixed when both, which splits them;
        # absent when the route did not run.
        si = r.get("seriesIndex")
        if si is None:
            return "absent"
        parts = si.get("planPartsAnswered") if isinstance(si, dict) else None
        declines = si.get("declines") if isinstance(si, dict) else None
        if not whole(parts) or not isinstance(declines, dict) or not all(whole(v) for v in declines.values()):
            return "malformed"
        declined = sum(declines.values())
        if parts > 0:
            return "answered" if declined == 0 else "mixed"
        return "declined" if declined > 0 else "none"
    fetched = by_entry(answered(rows), "segmentsFetched")
    routed_pruned = by_entry(answered(routed_rows), "segmentsPrunedByLabelIndex")
    mismatches, unchecked, unchecked_timed_out, per, unbound = [], [], [], [], []
    prune_mismatches, prune_unchecked, prune_unchecked_timed_out, leaf_unread = [], [], [], []
    series_mismatches, series_unchecked, series_records_checked, series_route_counts = [], [], 0, {}
    label_routes = ("absent", "none", "declined")
    for s in statements:
        sid, want = s.get("id"), s.get("unrouted_fetched_expected")
        resolved = s.get("named_in_window") if s.get("name_pruned") else s.get("segments_in_window")
        seen_pruned = routed_pruned.get(sid, [])
        row = {k: s.get(k) for k in ("id", "segments_in_window", "named_in_window", "name_pruned",
                                     "token_only_fetched", "unrouted_fetched_expected", "holders",
                                     "value_holders", "expected_routed_prunes", "route_bound",
                                     "route_bound_reason")}
        row["routed_pruned_by_label_index"] = sorted(set(v for v in seen_pruned if v is not None))
        # ADR-3694 row 3, restated: the routed pass opens value_holders plus
        # token_only_fetched objects. Objects opened is each routed record's
        # segmentsFetched, the post-pruning snapshot size
        # (QueryStats::segments_fetched, crates/ravel-query/src/engine.rs).
        vh, tok = s.get("value_holders"), s.get("token_only_fetched")
        row["value_holders_beyond_resolved"] = vh - resolved if whole(vh) and whole(resolved) else None
        mine = [r for r in answered(routed_rows) if r.get("entry") == sid]
        opened = [r.get("segmentsFetched") for r in mine]
        diffs = [o - (vh + tok) for o in opened if whole(o)] if whole(vh) and whole(tok) else []
        row["routed_opened_minus_expected"] = max(diffs, key=abs) if mine and len(diffs) == len(mine) else None
        per_object = [w / o for w, o in ((probe_wire_bytes(r), r.get("segmentsFetched")) for r in mine)
                      if w is not None and whole(o) and o > 0]
        row["routed_probe_wire_bytes_per_opened_object"] = \
            median(per_object) if mine and len(per_object) == len(mine) else None
        if series_mode:
            # The series route's bound, as the routed open check reads
            # value_holders: series-answered records open series_holders plus
            # token_only_fetched objects.
            sh = s.get("series_holders")
            series_mine = [r for r in mine if series_route(r) == "answered"]
            row["series_holders"] = sh
            row["expected_series_prunes"] = s.get("expected_series_prunes")
            row["routed_pruned_by_series_index"] = sorted(set(
                r["segmentsPrunedBySeriesIndex"] for r in mine if whole(r.get("segmentsPrunedBySeriesIndex"))))
            sdiffs = [r.get("segmentsFetched") - (sh + tok) for r in series_mine
                      if whole(r.get("segmentsFetched"))] if whole(sh) and whole(tok) else []
            row["series_opened_minus_expected"] = \
                max(sdiffs, key=abs) if series_mine and len(sdiffs) == len(series_mine) else None
            row["series_index_records"] = [
                {"pass": r.get("pass"), "rep": r.get("rep"), "series_route": series_route(r),
                 "segmentsFetched": r.get("segmentsFetched"),
                 "segmentsPrunedBySeriesIndex": r.get("segmentsPrunedBySeriesIndex"),
                 "segmentsPrunedByLabelIndex": r.get("segmentsPrunedByLabelIndex"),
                 "seriesIndex": r.get("seriesIndex"), "seriesIndexPasses": r.get("seriesIndexPasses")}
                for r in mine]
        per.append(row)
        if s.get("route_bound") is not True:
            unbound.append({"id": sid, "reason": s.get("route_bound_reason")})
        seen = fetched.get(sid, [])
        if not seen and whole(want) and timed_out(rows, sid):
            unchecked_timed_out.append(sid)
        elif not seen or None in seen or not whole(want):
            unchecked.append(sid)
        elif any(v != want for v in seen):
            mismatches.append({"id": sid, "unrouted_fetched_expected": want,
                               "named_in_window": s.get("named_in_window"),
                               "segments_in_window": s.get("segments_in_window"),
                               "token_only_fetched": s.get("token_only_fetched"),
                               "unrouted_fetched": sorted(set(seen))})
        if s.get("route_bound") is not True:
            continue
        expected_prunes = s.get("expected_routed_prunes")
        label_pruned, check_label = seen_pruned, True
        if series_mode:
            routes = [series_route(r) for r in mine]
            for c in routes:
                series_route_counts[c] = series_route_counts.get(c, 0) + 1
            label_pruned = [v if whole(v) else None for v, c in
                            ((r.get("segmentsPrunedByLabelIndex"), c) for r, c in zip(mine, routes))
                            if c in label_routes]
            series_seen = [v if whole(v) else None for v, c in
                           ((r.get("segmentsPrunedBySeriesIndex"), c) for r, c in zip(mine, routes))
                           if c == "answered"]
            # A record the series route answered in full carries its prunes
            # under the series counter alone; the label check reads the
            # others, and runs as before when no record was answered.
            check_label = bool(label_pruned) or not mine
            odd = sorted(set(c for c in routes if c in ("mixed", "malformed")))
            if odd:
                series_unchecked.append({"id": sid, "why": "series_route " + " and ".join(odd)})
            want_series = s.get("expected_series_prunes")
            if series_seen and (None in series_seen or not whole(want_series)):
                series_unchecked.append({"id": sid, "why": "no whole-number segmentsPrunedBySeriesIndex or expected_series_prunes"})
            elif series_seen:
                series_records_checked += len(series_seen)
                if any(v != want_series for v in series_seen):
                    series_mismatches.append({"id": sid, "expected_series_prunes": want_series,
                                              "series_holders": s.get("series_holders"),
                                              "routed_pruned_by_series_index": sorted(set(series_seen))})
        if check_label and not label_pruned and whole(expected_prunes) and timed_out(routed_rows, sid):
            prune_unchecked_timed_out.append(sid)
        elif check_label and (not label_pruned or None in label_pruned or not whole(expected_prunes)):
            prune_unchecked.append(sid)
        elif check_label and any(v != expected_prunes for v in label_pruned):
            prune_mismatches.append({"id": sid, "expected_routed_prunes": expected_prunes,
                                     "value_holders": s.get("value_holders"),
                                     "routed_pruned_by_label_index": sorted(set(label_pruned))})
        if whole(resolved) and resolved > 0:
            unread = sum(1 for r in answered(routed_rows) if r.get("entry") == sid and not leaf_read(r))
            if unread:
                leaf_unread.append({"id": sid, "records": unread})
    out = {"file": "holders.json", "bucket": bucket, "method": doc.get("method"),
                      "listing_state": listing_state, "listing_watermark_hour": int(watermark),
                      "objects_listed": len(listed), "objects_above_watermark": above,
                      "objects_l0": doc.get("objects_l0"), "objects_l1": doc.get("objects_l1"),
                      "series_total": doc.get("series_total"),
                      "min_commit_tokens": doc.get("min_commit_tokens"),
                      "token_objects": len(doc.get("token_objects") or []),
                      "tokens_unmatched": doc.get("tokens_unmatched"),
                      "statements": per, "skipped": len(doc.get("skipped") or []),
                      "window_check": "segmentsFetched of every stage1-unrouted record of the statement == unrouted_fetched_expected, which is the resolved set plus token_only_fetched: the resolved set is named_in_window (the objects in the window holding a series of the statement's metric) when every selector names one metric, since the unrouted resolve prunes by that name's postings, and segments_in_window (every object in the window) when the selectors name different metrics, which the resolve does not prune by name; token_only_fetched is the listed L0 objects outside that set that a min_commit_token the query lane passed names, which the resolve adds whatever their metrics and event time; only answered (ok or incorrect) records are compared; a statement whose every unrouted record timed out is counted as window_unchecked_timed_out, and one with no answered record otherwise, an answered record with no whole-number segmentsFetched, or a null unrouted_fetched_expected (a token naming no listed object) as window_unchecked",
                      "window_mismatches_count": len(mismatches), "window_mismatches": mismatches,
                      "window_unchecked_count": len(unchecked), "window_unchecked": unchecked,
                      "window_unchecked_timed_out_count": len(unchecked_timed_out),
                      "window_unchecked_timed_out": unchecked_timed_out,
                      "bound_check": "holders (objects in the window with a series matching a qualifying selector in full) is the bound a series-level index could reach, not the label-value router's; value_holders (objects of the resolved set whose LABEL_DICT holds, for at least one selector, its metric name and every label=\"value\" value) is the router's bound, and expected_routed_prunes is the resolved set less value_holders",
                      "routed_prune_check": "for each route_bound statement, segmentsPrunedByLabelIndex of every answered (ok or incorrect) stage1-routed record of the statement == expected_routed_prunes; a route_bound statement whose every routed record timed out is counted as routed_prune_unchecked_timed_out, and one with no answered routed record otherwise, an answered record with no whole-number segmentsPrunedByLabelIndex, or a null expected_routed_prunes as routed_prune_unchecked; statements that are not route_bound are not compared",
                      "routed_prune_mismatches_count": len(prune_mismatches),
                      "routed_prune_mismatches": prune_mismatches,
                      "routed_prune_unchecked_count": len(prune_unchecked),
                      "routed_prune_unchecked": prune_unchecked,
                      "routed_prune_unchecked_timed_out_count": len(prune_unchecked_timed_out),
                      "routed_prune_unchecked_timed_out": prune_unchecked_timed_out,
                      "routed_leaf_check": "for each route_bound statement whose resolved set holds at least one object, the answered (ok or incorrect) stage1-routed records whose keyIndex phase shows no leaf read (no s3GetRequests and no cacheHits, or no keyIndex phase at all); a statement whose resolved set is empty is not counted, since its snapshot holds only token objects, which carry no part and so no leaf to read",
                      "routed_leaf_unread_count": sum(u["records"] for u in leaf_unread),
                      "routed_leaf_unread": leaf_unread,
                      "routed_open_check": "per statement, ADR-3694 row 3 restated: value_holders_beyond_resolved is value_holders minus the resolved set (named_in_window or segments_in_window, as the window check reads it), at most 0 when every value holder lies in that set; routed_opened_minus_expected is, over the answered (ok or incorrect) stage1-routed records of the statement, the segmentsFetched (objects opened, the post-pruning snapshot size) minus value_holders plus token_only_fetched of largest magnitude; routed_probe_wire_bytes_per_opened_object is the median over those records of the probe phase's s3GetWireBytes (wire bytes as transferred, retries and range reads as the server counts them) over that record's segmentsFetched; each is null when an input is not a whole number, a record has no probe phase or opened no object, or the statement has no answered routed record",
                      "route_bound_check": "a statement whose selectors each carry a label=\"value\" matcher with a non-empty value is route_bound; for any other the router probes only that selector's metric name and keeps every object holding it, so it carries no value_holders and is left out of every comparison with the routed pass",
                      "route_unbound_count": len(unbound), "route_unbound": unbound}
    if series_mode:
        out.update({
            "series_index": True,
            "series_prune_check": "MB_SERIES_INDEX=1: for each route_bound statement, segmentsPrunedBySeriesIndex of every answered (ok or incorrect) stage1-routed record the series route answered in full (its seriesIndex shows planPartsAnswered above 0 and no decline) == expected_series_prunes, the resolved set less series_holders (the resolved set's objects holding a series that carries, for at least one selector, its metric name and every label=\"value\" pair); such a record's prunes count under the series counter alone, so the routed prune check reads only the statement's other records (seriesIndex absent, routing no plan, or declining every pair) and skips the statement when it has none; a statement with a record the route answered in part (mixed) or whose seriesIndex is malformed, or with a series-answered record lacking a whole-number segmentsPrunedBySeriesIndex, or a null expected_series_prunes, is counted as series_prune_unchecked; series_opened_minus_expected is, over the series-answered records, the segmentsFetched minus series_holders plus token_only_fetched of largest magnitude; series_route_records counts the route_bound statements' answered routed records by series_route",
            "series_prune_mismatches_count": len(series_mismatches),
            "series_prune_mismatches": series_mismatches,
            "series_prune_unchecked_count": len(series_unchecked),
            "series_prune_unchecked": series_unchecked,
            "series_prune_records_checked": series_records_checked,
            "series_route_records": series_route_counts,
        })
    print(json.dumps(out))
else:
    print(f"unknown op {op}", file=sys.stderr)
    sys.exit(2)
PY

# PYLIB is imported as a module from a private directory, so its bytecode is
# compiled once per run instead of once per call.
PYLIB_DIR="$(mktemp -d "${TMPDIR:-/tmp}/metricsbench-pylib.XXXXXX")" || {
  echo "metricsbench-run: cannot create a directory for the python helpers" >&2
  exit 70
}
trap 'rm -rf "$PYLIB_DIR"' EXIT
printf '%s\n' "$PYLIB" >"${PYLIB_DIR}/mbpylib.py" || {
  echo "metricsbench-run: cannot write ${PYLIB_DIR}/mbpylib.py" >&2
  exit 70
}

py() {
  MB_PYLIB_DIR="$PYLIB_DIR" python3 -I -c 'import os, sys; sys.path.insert(0, os.environ["MB_PYLIB_DIR"]); import mbpylib' "$@"
}

# The --readback-kept mode's JSON work: the statement lists, the compose
# overlay, the read-only listings and the result records. Exit 64 is a list
# that does not parse, 65 a refused input, 3 a failed check (the message on
# stdout or stderr names it), 4 a listing that was cut short.
read -r -d '' RKPY <<'PY'
import datetime, hashlib, json, os, re, sys

DAY_MS = 86_400_000
ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
KINDS = ("promql-instant", "promql-range", "promql-series", "sql-http", "flight-sql")
SHAPES = {"single": ["ravel-server"], "pair": ["ravel-server", "ravel-server-b"],
          "fanout": ["ravel-server", "ravel-worker-1", "ravel-worker-2"]}
STATEMENT_FIELDS = {"id", "kind", "target", "query", "end_offset_ms", "range_ms", "step_ms",
                    "client_timeout_s", "scrape_metrics"}
LIST_FIELDS = {"label", "description", "shape", "server_deadline_s", "collector", "recreate",
               "time_base", "probe_check", "statements", "passes", "image_b", "droppable", "uninstrumented",
               "server_b_read_permits"}
# ADR-4802 decision 1: only the query and query_range handlers read and echo
# X-Ravel-Query-Id and render data.stats.timings.
QUERY_ID_KINDS = ("promql-instant", "promql-range")
# The Flight SQL step sends the id as x-ravel-query-id metadata and reads it
# back from the coordinator's figures line, not from a response.
ID_KINDS = QUERY_ID_KINDS + ("flight-sql",)
FLIGHT_LISTEN = "0.0.0.0:4317"
FLIGHT_PORTS = ["127.0.0.1:4317:4317"]
FLIGHT_FIGURES = "flight sql statement figures"
FLIGHT_REFUSED = ("InvalidArgument", "FailedPrecondition", "ResourceExhausted", "Unauthenticated",
                  "PermissionDenied")
ANSI_RE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
QUERY_ID_DOMAIN = "ravel-metricsbench-query-id/1"
QUERY_ID_DERIVATION = (f"the first 32 hex digits of sha256 over the UTF-8 of {QUERY_ID_DOMAIN}, the seed, the plan "
                       "list's label and the statement id, joined by newlines")
SLICE_FIELDS = ("index", "worker", "status", "reported", "wallMs", "firstFrameMs", "reduceMs",
                "workerPeakReservedBytes")
# The block's fields the track rules of ADR-4802 decision 2 read, as paths;
# fanout.slices is a list whose entries are projected onto SLICE_FIELDS.
TIMING_FIELDS = (("queryId",), ("route",), ("wallMs",), ("otherMs",), ("seriesFolded",), ("samplesFolded",),
                 ("stages", "foldMs"), ("stages", "evaluateMs"),
                 ("phases", "probe", "busyMs"), ("phases", "probe", "unionMs"), ("phases", "probe", "waitMs"),
                 ("phases", "probe", "computeMs"),
                 ("fanout", "wireUnionMs"), ("fanout", "slicesOmitted"), ("fanout", "slices"))
UNGRADED_COUNTS = ["samplesFolded", "seriesFolded"]
UNGRADED_REASON = ("a record that did not end ok has no gradable seriesFolded or samplesFolded (#4843): builds "
                   "before the fix read 0 for them, builds after it read null unless the fold completed; they are "
                   "left out of this projection either way and kept as returned in the sidecar's record")
FILE_FIELDS = {"description", "bucket", "probes", "lists", "time_limit_s", "retry_timeout_s"}
EXPAND_COMMON = {"client_timeout_s", "scrape_metrics", "expected_count"}
EXPANSIONS = {
    "readback-windows": {"keys", "first", "targets", "alternate", "id_prefix"} | EXPAND_COMMON,
    "readback-series-listing": {"id"} | EXPAND_COMMON,
    "readback-multistep": {"id_prefix"} | EXPAND_COMMON,
    "readback-utc-days": {"id_prefix"} | EXPAND_COMMON,
    "readback-30d": {"id_prefix", "aligned", "targets"} | EXPAND_COMMON,
}
MAX_PASSES = 5
NOT_RUN = "not run, time limit"
FRAGMENT_DIR = "/etc/ravel/fragment"
QUERY_RUST_LOG = "info,ravel_query=debug,ravel_catalog=debug"
COLLECTOR_ENDPOINT = "http://otel-collector:4317"
LIST_PAGE_KEYS = 1000
WORKERS_PREFIX = "sys/query/workers/"
# A query server creates these at start-up when they are absent (tenancy.rs,
# gc_config.rs through startup_retry.rs).
STARTUP_RECORDS = ("sys/tenancy", "sys/gc")


class Bad(Exception):
    def __init__(self, code, msg):
        super().__init__(msg)
        self.code = code


def usage(msg):
    raise Bad(64, msg)


def refused(msg):
    raise Bad(65, msg)


def load(path):
    with open(path) as f:
        return json.load(f)


def dump(path, doc):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(doc, f, indent=2)
        f.write("\n")
    os.replace(tmp, path)


def is_int(v):
    return isinstance(v, int) and not isinstance(v, bool)


def seconds(ms):
    # metrics_ingest.rs seconds(): Prometheus API time as S.mmm.
    sign = "-" if ms < 0 else ""
    a = abs(ms)
    return f"{sign}{a // 1000}.{a % 1000:03d}"


def sql_ts(ms):
    t = datetime.datetime.fromtimestamp(ms // 1000, tz=datetime.timezone.utc)
    return t.strftime("%Y-%m-%d %H:%M:%S") + f".{ms % 1000:03d}"


def slug(key):
    return key.replace(".", "-").replace("_", "-")


class Source:
    """The kept run the lists replay: its stamps, workload profile and read-back."""

    def __init__(self, d, workload):
        self.dir = d
        path = os.path.join(d, "stamps.json")
        try:
            st = load(path)
        except (OSError, ValueError) as e:
            refused(f"--readback-source: {path} is unreadable ({type(e).__name__})")
        anchor, profile = st.get("anchor_ms"), st.get("profile")
        if not is_int(anchor) or not isinstance(profile, str):
            refused(f"--readback-source: {path} carries no anchor_ms and profile")
        self.anchor_ms, self.profile = anchor, profile
        self.buckets = set()
        ro = st.get("ravel_only")
        if isinstance(ro, dict) and isinstance(ro.get("store"), dict) and isinstance(ro["store"].get("bucket"), str):
            self.buckets.add(ro["store"]["bucket"])
        store = st.get("object_store")
        if isinstance(store, dict) and isinstance(store.get("buckets"), list):
            self.buckets.update(b for b in store["buckets"] if isinstance(b, str))
        prof = next((p for p in load(workload).get("profiles", []) if p.get("name") == profile), None)
        if prof is None:
            refused(f"--readback-source: the workload declares no profile {profile!r}")
        interval_ms = prof["scrape_interval_secs"] * 1000
        # metrics_workload.rs:153-155: samples at anchor + n * interval for n
        # in 0..samples_per_series, so the newest is the last of them.
        self.newest_ms = anchor + (prof["samples_per_series"] - 1) * interval_ms
        self.newest_basis = (f"anchor_ms + (samples_per_series - 1) * scrape_interval_secs * 1000 of profile "
                             f"{profile} (crates/ravel-bench/src/metrics_workload.rs:153-155)")
        self._readback = None

    def readback(self):
        if self._readback is None:
            path = os.path.join(self.dir, "readback-l1.json")
            try:
                doc = load(path)
            except (OSError, ValueError) as e:
                refused(f"--readback-source: {path} is unreadable ({type(e).__name__})")
            rb = doc.get("readback") if isinstance(doc, dict) else None
            if not isinstance(rb, dict):
                refused(f"--readback-source: {path} holds no complete read-back")
            self._readback = rb
        return self._readback

    def windows(self, key):
        stats = self.readback().get("query_stats", {}).get(key)
        calls = stats.get("calls") if isinstance(stats, dict) and stats.get("stats") == "per_call" else None
        if not isinstance(calls, list) or not calls:
            refused(f"--readback-source: readback-l1.json's query_stats[{key!r}] records no per-call windows")
        out = []
        for c in calls:
            w = c.get("window") if isinstance(c, dict) else None
            if not isinstance(w, dict) or not is_int(w.get("end_ms")) or not is_int(w.get("range_ms")) or w["range_ms"] <= 0:
                refused(f"--readback-source: a call of query_stats[{key!r}] has no window end_ms and range_ms")
            out.append((w["end_ms"], w["range_ms"]))
        return out

    def span(self, keys):
        # readback_count_windows (metrics_ingest.rs:4717): the newest window
        # ends at max_ts and the oldest reaches back to min_ts exactly.
        ws = [w for k in keys for w in self.windows(k)]
        return min(e - r + 1 for e, r in ws), max(e for e, _ in ws)


def load_probes(path):
    try:
        doc = load(path)
    except OSError as e:
        refused(f"{path} is unreadable ({type(e).__name__})")
    except ValueError as e:
        usage(f"{path} does not parse: {e}")
    probes = doc.get("probes") if isinstance(doc, dict) else None
    if not isinstance(probes, dict) or not probes:
        usage(f"{path}: probes is not a non-empty object")
    for key, p in probes.items():
        if not isinstance(p, dict) or not isinstance(p.get("selector"), str) or \
                p.get("sums_into") not in ("sample_count", "histogram_sample_count"):
            usage(f"{path}: probe {key!r} needs a selector and sums_into sample_count or histogram_sample_count")
        if "FILL" in p["selector"]:
            refused(f"FINDING: history probe selectors: {path} still holds FILL for {key!r}; "
                    "derive the selector from the read-back's ReadbackPlan::observe before a history list runs")
    names = doc.get("series_listing_metrics")
    if not isinstance(names, list) or not names or not all(isinstance(n, str) for n in names):
        usage(f"{path}: series_listing_metrics is not a non-empty list of metric names")
    return probes, names


def expand(e, ctx, where):
    kind = e["expand"]
    allowed = EXPANSIONS.get(kind)
    if allowed is None:
        usage(f"{where}: unknown expand {kind!r}")
    extra = set(e) - allowed - {"expand"}
    if extra:
        usage(f"{where}: expand {kind} takes no {sorted(extra)}")
    want = e.get("expected_count")
    if want is not None and (not is_int(want) or want < 1):
        usage(f"{where}: expected_count is a positive integer")
    scrape = e.get("scrape_metrics", False)
    if scrape not in (True, False, "first"):
        usage(f"{where}: an expand's scrape_metrics is true, false or \"first\"")
    out = expand_kind(e, kind, ctx, where)
    if want is not None and len(out) != want:
        refused(f"{where}: expand {kind} gives {len(out)} statements against this source, not its expected_count {want}")
    if scrape == "first" and out:
        out[0]["scrape_metrics"] = True
    return out


def expand_targets(e, where):
    targets = e.get("targets", ["a"])
    if not isinstance(targets, list) or not targets or any(t not in ("a", "b") for t in targets) \
            or len(set(targets)) != len(targets):
        usage(f"{where}: targets is a list of distinct a and b")
    return targets


def expand_kind(e, kind, ctx, where):
    probes, names = ctx["probes"]()
    src, base = ctx["source"], ctx["base"]
    keys = list(probes)
    common = {"client_timeout_s": e["client_timeout_s"]} if "client_timeout_s" in e else {}
    if e.get("scrape_metrics") is True:
        common["scrape_metrics"] = True
    out = []
    if kind == "readback-windows":
        keys = e.get("keys", keys)
        if not isinstance(keys, list) or not keys or any(k not in probes for k in keys):
            usage(f"{where}: keys must name probes of the probe file ({sorted(probes)})")
        first = e.get("first")
        if first is not None and (not is_int(first) or first < 1):
            usage(f"{where}: first is a positive integer")
        targets = expand_targets(e, where)
        prefix = e.get("id_prefix", "w")
        for key in keys:
            sel = probes[key]["selector"]
            ws = src.windows(key)
            if first is not None:
                ws = ws[:first]
            for i, (end, rng) in enumerate(ws):
                order = targets if not e.get("alternate") or i % 2 == 0 else targets[::-1]
                for t in order:
                    sid = f"{prefix}-{slug(key)}-{i:02d}" + (f"-{t}" if len(targets) > 1 else "")
                    out.append(dict(common, id=sid, kind="promql-instant", target=t,
                                    query=f"count_over_time({sel}[{rng}ms])",
                                    end_offset_ms=end - base, probe_key=key))
        return out
    lo, hi = src.span(keys)
    if kind == "readback-series-listing":
        # metrics_ingest.rs:4836-4843: match[] {__name__=~"<names>"} over
        # start=min_ts, end=max_ts, the names a BTreeSet, so sorted.
        alt = "|".join(re.sub(r"([\\.+*?()|\[\]{}^$])", r"\\\1", n) for n in sorted(set(names)))
        return [dict(common, id=e.get("id", "series"), kind="promql-series", target="a",
                     query='{__name__=~"' + alt.replace("\\", "\\\\").replace('"', '\\"') + '"}',
                     end_offset_ms=hi - base, range_ms=hi - lo)]
    prefix = e.get("id_prefix", kind.split("-", 1)[1])
    targets = expand_targets(e, where) if kind == "readback-30d" else ["a"]
    for key in keys:
        sel = probes[key]["selector"]
        if kind == "readback-multistep":
            ends = sorted(end for end, _ in src.windows(key))
            if any(b - a != DAY_MS for a, b in zip(ends, ends[1:])):
                refused(f"{where}: query_stats[{key!r}]'s window ends are not one day apart")
            # One range query whose 30 daily steps land on the newest 30 window ends.
            steps = min(30, len(ends))
            out.append(dict(common, id=f"{prefix}-{slug(key)}", kind="promql-range", target="a",
                            query=f"count_over_time({sel}[{DAY_MS}ms])",
                            end_offset_ms=ends[-1] - base, range_ms=(steps - 1) * DAY_MS, step_ms=DAY_MS))
        elif kind == "readback-utc-days":
            m = -(-lo // DAY_MS) * DAY_MS
            while m <= hi:
                day = datetime.datetime.fromtimestamp(m // 1000, tz=datetime.timezone.utc).strftime("%Y%m%d")
                out.append(dict(common, id=f"{prefix}-{slug(key)}-{day}", kind="promql-instant", target="a",
                                query=f"count_over_time({sel}[{DAY_MS}ms])", end_offset_ms=m - base))
                m += DAY_MS
        else:
            aligned = e.get("aligned")
            if not isinstance(aligned, bool):
                usage(f"{where}: readback-30d needs aligned true or false")
            end = hi // DAY_MS * DAY_MS if aligned else hi
            for t in targets:
                sid = f"{prefix}-{slug(key)}" + (f"-{t}" if len(targets) > 1 else "")
                out.append(dict(common, id=sid, kind="promql-instant", target=t,
                                query=f"count_over_time({sel}[{30 * DAY_MS}ms])", end_offset_ms=end - base))
    return out


def normalize(s, shape, where):
    extra = set(s) - STATEMENT_FIELDS - {"probe_key"}
    if extra:
        usage(f"{where}: unknown statement fields {sorted(extra)}")
    sid = s.get("id")
    if not isinstance(sid, str) or not ID_RE.match(sid):
        usage(f"{where}: id {sid!r} is not [a-z0-9][a-z0-9_-]*")
    where = f"{where} ({sid})"
    kind, target, query = s.get("kind"), s.get("target", "a"), s.get("query")
    if kind not in KINDS:
        usage(f"{where}: kind is one of {', '.join(KINDS)}")
    if target not in ("a", "b"):
        usage(f"{where}: target is a or b")
    if target == "b" and shape != "pair":
        usage(f"{where}: target b needs shape pair")
    if target == "b" and kind == "flight-sql":
        usage(f"{where}: a flight-sql statement runs against target a: the overlay publishes the Flight SQL "
              "listener on ravel-server alone")
    if not isinstance(query, str) or not query:
        usage(f"{where}: query is a non-empty string")
    st = {"id": sid, "kind": kind, "target": target, "query": query}
    for f, default in (("client_timeout_s", 120), ("end_offset_ms", 0)):
        v = s.get(f, default)
        if not is_int(v) or (f == "client_timeout_s" and v < 1):
            usage(f"{where}: {f} is an integer" + (" of at least 1" if f == "client_timeout_s" else ""))
        st[f] = v
    if kind == "flight-sql" and not 1 <= st["client_timeout_s"] <= 86400:
        usage(f"{where}: a flight-sql statement's client_timeout_s is 1 to 86400")
    sm = s.get("scrape_metrics", False)
    if not isinstance(sm, bool):
        usage(f"{where}: scrape_metrics is true or false")
    st["scrape_metrics"] = sm
    templated = "{{START}}" in query or "{{END}}" in query
    needs_range = kind in ("promql-range", "promql-series") or templated
    for f, needed in (("range_ms", needs_range), ("step_ms", kind == "promql-range")):
        if f in s:
            if not needed and f == "step_ms" or kind == "promql-instant":
                usage(f"{where}: a {kind} statement takes no {f}")
            if not is_int(s[f]) or s[f] < (0 if f == "range_ms" and kind == "promql-series" else 1):
                usage(f"{where}: {f} is a positive integer")
            st[f] = s[f]
        elif needed:
            usage(f"{where}: a {kind} statement{' with START/END' if templated else ''} needs {f}")
    if "probe_key" in s:
        st["probe_key"] = s["probe_key"]
    return st


def request(st, base):
    at = base + st["end_offset_ms"]
    start = at - st.get("range_ms", 0)
    q, kind = st["query"], st["kind"]
    if kind == "promql-instant":
        return {"method": "GET", "path": "/api/v1/query", "params": [["query", q], ["time", seconds(at)]]}
    if kind == "promql-range":
        return {"method": "GET", "path": "/api/v1/query_range",
                "params": [["query", q], ["start", seconds(start)], ["end", seconds(at)], ["step", seconds(st["step_ms"])]]}
    if kind == "promql-series":
        return {"method": "GET", "path": "/api/v1/series",
                "params": [["match[]", q], ["start", seconds(start)], ["end", seconds(at)]]}
    text = q.replace("{{START}}", sql_ts(start)).replace("{{END}}", sql_ts(at))
    if kind == "flight-sql":
        # metricsbench_flight_sql --start/--end: the same window sql-http names.
        ranged = "range_ms" in st
        return {"method": "FLIGHT", "sql": text, "start": seconds(start) if ranged else None,
                "end": seconds(at) if ranged else None}
    body = {"query": text}
    if "range_ms" in st:
        # services/ravel-server/src/sql.rs SqlBody: the window defaults to the
        # hour before now, so a replayed statement names its own.
        body["start"], body["end"] = start / 1000, at / 1000
    return {"method": "POST", "path": "/api/v1/sql", "body": body}


def derive_query_id(seed, label, statement_id):
    text = "\n".join([QUERY_ID_DOMAIN, seed, label, statement_id])
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:32]


def plan(args):
    out_path, source_dir, workload, bucket, collector_flag, seed = args[:6]
    files = args[6:]
    if not re.fullmatch(r"[0-9a-f]{32}", seed):
        refused(f"the query id seed {seed!r} is not 32 lowercase hex digits")
    src = Source(source_dir, workload)
    if bucket not in src.buckets:
        refused(f"--readback-source names buckets {sorted(src.buckets) or 'none'}, not {bucket}: "
                "the lists would replay another run's read-back against this bucket")
    doc = {"schema": "metricsbench-readback-kept-plan/1", "bucket": bucket,
           "source": {"dir": source_dir, "anchor_ms": src.anchor_ms, "profile": src.profile,
                      "newest_ms": src.newest_ms, "newest_basis": src.newest_basis},
           "files": [], "probes": {}, "lists": []}
    labels = set()
    prev = None
    for path in files:
        try:
            with open(path, "rb") as f:
                raw = f.read()
        except OSError as e:
            refused(f"--statements {path} is unreadable ({type(e).__name__})")
        try:
            top = json.loads(raw)
        except ValueError as e:
            usage(f"--statements {path} does not parse: {e}")
        if not isinstance(top, dict) or not isinstance(top.get("lists"), list) or not top["lists"]:
            usage(f"--statements {path}: the top level is an object with a non-empty lists array")
        if top.get("bucket") != bucket:
            refused(f"--statements {path} is written for bucket {top.get('bucket')!r}, not {bucket}")
        cache = {}

        def probes(path=path, top=top, cache=cache):
            if "p" not in cache:
                name = top.get("probes", "history-probes.json")
                cache["p"] = load_probes(os.path.join(os.path.dirname(os.path.abspath(path)), name))
                for k, p in cache["p"][0].items():
                    doc["probes"][k] = {"selector": p["selector"], "sums_into": p["sums_into"]}
            return cache["p"]

        extra = set(top) - FILE_FIELDS
        if extra:
            usage(f"--statements {path}: unknown top-level fields {sorted(extra)}")
        limits = {}
        for f in ("time_limit_s", "retry_timeout_s"):
            limits[f] = top.get(f)
            if limits[f] is not None and (not is_int(limits[f]) or limits[f] < 1):
                usage(f"--statements {path}: {f} is a positive integer of seconds")
        doc["files"].append({"path": path, "sha256": hashlib.sha256(raw).hexdigest(), "description": top.get("description"),
                             **limits})
        file_lists = []
        for n, lst in enumerate(top["lists"]):
            where = f"--statements {path} list {n}"
            if not isinstance(lst, dict):
                usage(f"{where}: a list is an object")
            extra = set(lst) - LIST_FIELDS
            if extra:
                usage(f"{where}: unknown list fields {sorted(extra)}")
            label = lst.get("label")
            if not isinstance(label, str) or not ID_RE.match(label):
                usage(f"{where}: label {label!r} is not [a-z0-9][a-z0-9_-]*")
            where = f"--statements {path} list {label}"
            shape = lst.get("shape")
            if shape not in SHAPES:
                usage(f"{where}: shape is single, pair or fanout")
            deadline = lst.get("server_deadline_s")
            if deadline is not None and (not is_int(deadline) or deadline < 1):
                usage(f"{where}: server_deadline_s is null or a positive integer of seconds")
            flags = {}
            for f, default in (("collector", False), ("recreate", True), ("probe_check", False), ("droppable", False)):
                flags[f] = lst.get(f, default)
                if not isinstance(flags[f], bool):
                    usage(f"{where}: {f} is true or false")
            if flags["collector"] and collector_flag != "1":
                refused(f"{where} asks for the collector; pass --collector")
            if flags["droppable"] and limits["time_limit_s"] is None:
                usage(f"{where}: droppable needs the file's time_limit_s")
            passes = lst.get("passes", 1)
            if not is_int(passes) or not 1 <= passes <= MAX_PASSES:
                usage(f"{where}: passes is an integer from 1 to {MAX_PASSES}")
            image_b = lst.get("image_b")
            if image_b is not None and shape != "pair":
                usage(f"{where}: image_b belongs to the pair shape")
            if shape == "pair":
                image_b = "b" if image_b is None else image_b
                if image_b not in ("same", "b"):
                    usage(f"{where}: image_b is same (server b on --ravel-image) or b (on RAVEL_IMAGE_B)")
            read_permits = lst.get("server_b_read_permits")
            if read_permits is not None:
                if shape != "pair":
                    usage(f"{where}: server_b_read_permits belongs to the pair shape")
                if not is_int(read_permits) or read_permits < 1:
                    usage(f"{where}: server_b_read_permits is a positive integer, server b's --cpu-gate-read-permits")
            uninstrumented = lst.get("uninstrumented", [])
            if not isinstance(uninstrumented, list) or any(t not in ("a", "b") for t in uninstrumented) \
                    or len(set(uninstrumented)) != len(uninstrumented):
                usage(f"{where}: uninstrumented is a list of distinct targets a and b")
            if "b" in uninstrumented and shape != "pair":
                usage(f"{where}: uninstrumented b needs shape pair")
            time_base = lst.get("time_base", "anchor")
            if time_base not in ("anchor", "newest"):
                usage(f"{where}: time_base is anchor or newest")
            base = src.anchor_ms if time_base == "anchor" else src.newest_ms
            ctx = {"probes": probes, "source": src, "base": base}
            raw_statements = lst.get("statements")
            if not isinstance(raw_statements, list) or not raw_statements:
                usage(f"{where}: statements is a non-empty array")
            statements, ids = [], set()
            for s in raw_statements:
                if not isinstance(s, dict):
                    usage(f"{where}: a statement is an object")
                for one in (expand(s, ctx, where) if "expand" in s else [s]):
                    st = normalize(one, shape, where)
                    if "FILL" in st["query"]:
                        refused(f"FINDING: history probe selectors: {where} ({st['id']}) still holds FILL")
                    if st["id"] in ids:
                        usage(f"{where}: id {st['id']} is used twice")
                    ids.add(st["id"])
                    st["request"] = request(st, base)
                    statements.append(st)
            if flags["probe_check"]:
                if not any("probe_key" in st for st in statements):
                    usage(f"{where}: probe_check needs readback-windows statements")
                rb = src.readback()
                doc["source"]["readback_expected"] = {k: rb.get(k) for k in ("sample_count", "histogram_sample_count")}
            # Pass 2 onwards keeps pass 1's processes; only pass 1 is probe-checked.
            for p in range(1, passes + 1):
                entry = {"label": label if passes == 1 else f"{label}-p{p}", "group": label,
                         "pass": p if passes > 1 else None, "file": path, "description": lst.get("description"),
                         "shape": shape, "services": SHAPES[shape], "server_deadline_s": deadline,
                         "time_base": time_base, "base_ms": base, "image_b": image_b,
                         "server_b_read_permits": read_permits, "uninstrumented": list(uninstrumented),
                         **dict(flags, recreate=flags["recreate"] if p == 1 else False,
                                probe_check=flags["probe_check"] and p == 1),
                         "time_limit_s": limits["time_limit_s"] if flags["droppable"] else None,
                         "retry_of": None, "statements": [dict(st) for st in statements]}
                add_list(doc, labels, entry, prev, where)
                file_lists.append(entry)
                prev = entry
        retry = limits["retry_timeout_s"]
        if retry is not None:
            for entry in retry_lists(file_lists, retry):
                add_list(doc, labels, entry, prev, f"--statements {path} retry list {entry['label']}")
                prev = entry
    # After every list, retry lists included: a retry list's statements are its
    # candidates, each with an id of its own label.
    seen = {}
    for lst in doc["lists"]:
        for st in lst["statements"]:
            if st["kind"] not in ID_KINDS:
                continue
            qid = derive_query_id(seed, lst["label"], st["id"])
            if qid in seen:
                raise Bad(3, f"the query id of {lst['label']}/{st['id']} repeats {seen[qid]}'s")
            seen[qid] = f"{lst['label']}/{st['id']}"
            st["query_id"] = qid
    doc["query_id"] = {"seed": seed, "derivation": QUERY_ID_DERIVATION, "kinds": list(ID_KINDS)}
    dump(out_path, doc)


def add_list(doc, labels, entry, prev, where):
    if entry["label"] in labels:
        usage(f"{where}: label {entry['label']} is used twice")
    labels.add(entry["label"])
    if not entry["recreate"]:
        same = prev is not None and prev["retry_of"] is None and (entry["droppable"] or not prev["droppable"]) and \
            all(prev[k] == entry[k] for k in ("shape", "server_deadline_s", "collector", "image_b",
                                              "server_b_read_permits"))
        if not same:
            usage(f"{where}: recreate false keeps the previous list's processes, so it needs the same shape, "
                  "server_deadline_s, collector and image_b as the list before it and the same "
                  "server_b_read_permits, and that list may be neither a retry pass nor droppable unless this "
                  "one is too")
        # The kept processes, and so the listener, are the chain head's: the
        # last list before this one that created its processes.
        head = next(x for x in reversed(doc["lists"]) if x["recreate"])
        flight = [any(st["kind"] == "flight-sql" for st in x["statements"]) for x in (head, entry)]
        if flight == [False, True]:
            usage(f"{where}: recreate false keeps the processes list {head['label']} created, and {entry['label']} "
                  f"holds a flight-sql statement while {head['label']} holds none: the kept ravel-server has no "
                  "Flight SQL listener, because the overlay adds it only when a list's processes are created")
    doc["lists"].append(entry)


def retry_lists(file_lists, retry):
    # Decision 2, rule 2: a statement that times out at 120 s gets one pass at
    # RETRY s, after the file's lists. A statement the file already sends at
    # RETRY s on the same shape (leg C's diagnostic-deadline) has that pass.
    long = [e for e in file_lists if (e["server_deadline_s"] or 0) >= retry]
    out, seen = [], set()
    for first in file_lists:
        group = first["group"]
        if group in seen or (first["server_deadline_s"] or 0) >= retry:
            seen.add(group)
            continue
        seen.add(group)
        candidates, covered = [], {}
        for st in first["statements"]:
            by = next((e["label"] for e in long if e["shape"] == first["shape"] for s in e["statements"]
                       if s["client_timeout_s"] >= retry and all(s[k] == st[k] for k in ("target", "kind", "request"))),
                      None)
            if by is not None:
                covered[st["id"]] = by
            else:
                candidates.append(dict(st, client_timeout_s=retry, scrape_metrics=False))
        out.append({**first, "label": f"{group}-{retry}s", "pass": None,
                    "description": f"One {retry} s pass of each statement of {group} that timed out at 120 s",
                    "server_deadline_s": retry, "recreate": True, "probe_check": False,
                    "retry_of": [e["label"] for e in file_lists if e["group"] == group],
                    "retry_covered": covered, "candidates": candidates, "statements": candidates})
    return out


def find_list(doc, label):
    for lst in doc["lists"]:
        if lst["label"] == label:
            return lst
    raise Bad(2, f"no list {label}")


def service_block(text, service):
    lines = text.splitlines()
    starts = [i for i, l in enumerate(lines) if l.rstrip() == f"  {service}:"]
    if len(starts) != 1:
        raise Bad(3, f"expected exactly one `  {service}:` service, found {len(starts)}")
    block = []
    for l in lines[starts[0] + 1:]:
        if l.startswith("  ") and not l.startswith("   ") and l.strip():
            break
        block.append(l)
    return lines, starts[0], block


def server_command(text):
    # As services/ravel-server/tests/metricsbench_request_budget.rs
    # server_command reads it: the quoted items under `    command:`.
    lines, start, _ = service_block(text, "ravel-server")
    command = None
    for at in range(start + 1, len(lines)):
        line = lines[at]
        if line.startswith("  ") and not line.startswith("   ") and line.strip():
            break
        if line.rstrip() == "    command:":
            command = at
            break
    if command is None:
        raise Bad(3, "the ravel-server service has no `    command:` list")
    items = []
    for line in lines[command + 1:]:
        t = line.strip()
        if not t or t.startswith("#"):
            continue
        if not line.startswith("      - "):
            break
        item = line[len("      - "):]
        if len(item) < 2 or not item.startswith('"') or not item.endswith('"'):
            raise Bad(3, f"command item is not one quoted string: {line}")
        items.append(item[1:-1])
    if not items:
        raise Bad(3, "the ravel-server command list is empty")
    return items


def replace_value(cmd, flag, old, new):
    at = [i for i, v in enumerate(cmd) if v == flag]
    if len(at) != 1 or at[0] + 1 >= len(cmd) or (old is not None and cmd[at[0] + 1] != old):
        raise Bad(3, f"ravel.yml's ravel-server command does not carry {flag} {old or 'VALUE'} exactly once")
    cmd[at[0] + 1] = new


def extra_pairs(words):
    # Checked by run.sh's rk_allow_extra_flags: `flag value` or `flag=value`.
    out, ws, i = [], words.split(), 0
    while i < len(ws):
        if "=" in ws[i]:
            out.append(tuple(ws[i].split("=", 1)))
            i += 1
        else:
            out.append((ws[i], ws[i + 1]))
            i += 2
    return out


def set_flag(cmd, flag, value):
    # Replaced where the command carries the flag, so the server never sees
    # it twice; appended otherwise.
    at = [i for i, v in enumerate(cmd) if v == flag]
    if len(at) > 1 or (at and at[0] + 1 >= len(cmd)):
        raise Bad(3, f"ravel.yml's ravel-server command carries {flag} more than once or with no value")
    if at:
        cmd[at[0] + 1] = value
    else:
        cmd += [flag, value]


def overlay(args):
    (out_path, ravel_yml, plan_path, label, tls_dir, here, bucket, region, collector, image_a, image_b,
     extra, extra_b) = args
    lst = find_list(load(plan_path), label)
    with open(ravel_yml) as f:
        text = f.read()
    base = server_command(text)
    replace_value(base, "--mode", "all", "query")
    _, _, block = service_block(text, "ravel-server")
    body = "\n".join(l for l in block if not l.strip().startswith("#"))
    def one(pattern, what):
        m = re.findall(pattern, body, re.M)
        if len(m) != 1:
            raise Bad(3, f"ravel.yml's ravel-server carries no single {what}")
        return m[0]
    cpus = one(r'^ {10}cpus: "?([^"\s]+)"?\s*$', "deploy.resources.limits.cpus")
    memory = one(r"^ {10}memory: (\S+)\s*$", "deploy.resources.limits.memory")
    soft = int(one(r"^ {8}soft: ([0-9]+)\s*$", "ulimits.nofile.soft"))
    hard = int(one(r"^ {8}hard: ([0-9]+)\s*$", "ulimits.nofile.hard"))
    volume = one(r"^ {6}- (\./config/ravel-limits\.toml:\S+)\s*$", "limits-file volume")
    volumes = [os.path.join(here, volume[2:])]
    env = {"RAVEL_S3_AUTH": "instance-role", "RAVEL_S3_BUCKET": bucket, "RAVEL_S3_REGION": region}
    use_collector = collector == "1" and lst["collector"]
    fanout = lst["shape"] == "fanout"
    flight = any(st["kind"] == "flight-sql" for st in lst["statements"])
    if fanout:
        volumes.append(f"{tls_dir}:{FRAGMENT_DIR}:ro")
    services = {}
    for name in lst["services"]:
        cmd = list(base)
        # The caller's flags first, so the list's deadline and the collector
        # endpoint win over them.
        for flag, value in extra_pairs(extra_b if name == "ravel-server-b" else extra):
            set_flag(cmd, flag, value)
        if name == "ravel-server-b" and lst["server_b_read_permits"] is not None:
            set_flag(cmd, "--cpu-gate-read-permits", str(lst["server_b_read_permits"]))
        if lst["server_deadline_s"] is not None:
            set_flag(cmd, "--gc-max-query-duration", f"{lst['server_deadline_s']}s")
        if name == "ravel-server" and use_collector:
            set_flag(cmd, "--otlp-trace-endpoint", COLLECTOR_ENDPOINT)
        if fanout:
            cmd += ["--distributed-query",
                    "--fragment-key-file", f"{FRAGMENT_DIR}/fragment.keys",
                    "--sql-ticket-key-file", f"{FRAGMENT_DIR}/sql-ticket.keys",
                    "--fragment-listener", "0.0.0.0:4319",
                    "--advertise-fragment-endpoint", f"{name}:4319",
                    "--fragment-tls-cert", f"{FRAGMENT_DIR}/fragment.crt",
                    "--fragment-tls-key", f"{FRAGMENT_DIR}/fragment.key",
                    "--fragment-tls-ca", f"{FRAGMENT_DIR}/ca.crt"]
        if name == "ravel-server" and flight:
            # The default --listen-grpc is 127.0.0.1:4317 inside the
            # container, which the host cannot reach.
            set_flag(cmd, "--listen-grpc", FLIGHT_LISTEN)
            at = [i for i, v in enumerate(cmd) if v == "--audit-mode"]
            if len(at) != 1 or at[0] + 1 >= len(cmd) or cmd[at[0] + 1] != "off":
                raise Bad(3, "the overlay's ravel-server command carries no single --audit-mode off, and the query "
                             "audit record is the one store write the Flight SQL path can make")
        svc = {"command": cmd, "environment": dict(env), "volumes": list(volumes)}
        if name == "ravel-server" and flight:
            svc["ports"] = list(FLIGHT_PORTS)
        if name == "ravel-server" and use_collector:
            # Only the server whose spans are exported logs at debug.
            svc["environment"]["RUST_LOG"] = QUERY_RUST_LOG
        if name != "ravel-server":
            on_b = lst["image_b"] != "same"
            svc.update({"image": (image_b if on_b else image_a) if name == "ravel-server-b" else "${RAVEL_IMAGE}",
                        "entrypoint": "/usr/local/bin/ravel-server",
                        "ulimits": {"nofile": {"soft": soft, "hard": hard}},
                        "deploy": {"resources": {"limits": {"cpus": cpus, "memory": memory}}}})
            if name == "ravel-server-b":
                svc["ports"] = ["127.0.0.1:4319:4318"]
        services[name] = svc
    dump(out_path, {"services": services})


def classify(st, curl_exit, http, body_path):
    doc = None
    if body_path and os.path.isfile(body_path):
        try:
            with open(body_path) as f:
                doc = json.load(f)
        except (OSError, ValueError):
            doc = None
    err_type = doc.get("errorType") if isinstance(doc, dict) else None
    err = doc.get("error") if isinstance(doc, dict) else None
    rec = {"error_type": err_type, "error": err[:500] if isinstance(err, str) else None, "timeout_by": None}
    if curl_exit == 28:
        rec.update({"class": "timeout", "timeout_by": "client"})
    elif curl_exit != 0:
        rec["class"] = "error"
        rec["error"] = f"curl exited {curl_exit}"
    elif 200 <= http < 300 and not (isinstance(doc, dict) and doc.get("status") == "error"):
        rec["class"] = "ok"
        data = doc.get("data") if isinstance(doc, dict) else None
        result = data.get("result") if isinstance(data, dict) else data
        rec["result_count"] = len(result) if isinstance(result, list) else None
    elif http == 504 or err_type == "timeout":
        # services/ravel-server/src/service/error.rs: a query deadline is 504
        # with errorType timeout.
        rec.update({"class": "timeout", "timeout_by": "server"})
    elif 400 <= http < 500:
        rec["class"] = "refused"
    else:
        rec["class"] = "error"
    return rec


def read_json(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def last_header(path, name):
    # curl -D writes one block per response it read (a 100 Continue or a
    # redirect before the answer); the last block is the answer's.
    try:
        with open(path, encoding="latin-1") as f:
            lines = f.read().splitlines()
    except OSError:
        return None
    block = []
    for line in lines:
        if line.startswith("HTTP/"):
            block = []
        block.append(line)
    for line in block[1:]:
        key, sep, value = line.partition(":")
        if sep and key.strip().lower() == name:
            return value.strip()
    return None


def timings_block(doc):
    data = doc.get("data") if isinstance(doc, dict) else None
    stats = data.get("stats") if isinstance(data, dict) else None
    block = stats.get("timings") if isinstance(stats, dict) else None
    return block if isinstance(block, dict) else None


def project(block):
    """TIMING_FIELDS of a timings block, nested as in the block. A value is
    copied as returned, null included; a path the block lacks, or whose parent
    or slice entry is not an object, is left out and named in the second list."""
    out, absent = {}, []
    for path in TIMING_FIELDS:
        node = block
        for key in path[:-1]:
            node = node.get(key) if isinstance(node, dict) else None
        dotted = ".".join(path)
        if not isinstance(node, dict) or path[-1] not in node:
            absent.append(dotted)
            continue
        value = node[path[-1]]
        if path == ("fanout", "slices") and value is not None:
            if not isinstance(value, list):
                absent.append(dotted)
                continue
            slices = []
            for i, entry in enumerate(value):
                if not isinstance(entry, dict):
                    absent.append(f"{dotted}[{i}]")
                    continue
                absent.extend(f"{dotted}[{i}].{k}" for k in SLICE_FIELDS if k not in entry)
                slices.append({k: entry[k] for k in SLICE_FIELDS if k in entry})
            value = slices
        target = out
        for key in path[:-1]:
            target = target.setdefault(key, {})
        target[path[-1]] = value
    return out, absent


def fetch_result(tries_path, body_path, qid):
    """The record fetch's tries ("TRY HTTP CURL_EXIT" lines) and the body the
    last try left: (fetch, the RECORD when found, a queryId a 200 named)."""
    tries = []
    try:
        with open(tries_path) as f:
            for line in f:
                parts = line.split()
                if len(parts) == 3 and all(p.isdigit() for p in parts):
                    tries.append({"try": int(parts[0]),
                                  "http_status": int(parts[1]) if int(parts[1]) > 0 else None,
                                  "curl_exit": int(parts[2]), "error_type": None})
    except OSError:
        pass
    if not tries:
        return {"outcome": "other", "tries": []}, None, None
    body = read_json(body_path)
    last = tries[-1]
    s = last["http_status"]
    if isinstance(body, dict) and s is not None and s != 200 and isinstance(body.get("errorType"), str):
        last["error_type"] = body["errorType"]
    data = body.get("data") if isinstance(body, dict) and body.get("status") == "success" else None
    found, named = None, None
    if s is None:
        outcome = "transport_error" if last["curl_exit"] != 0 else "other"
    elif s == 200:
        named = data.get("queryId") if isinstance(data, dict) and isinstance(data.get("queryId"), str) else None
        if named == qid:
            outcome, found = "found", data
        else:
            outcome = "malformed"
    else:
        outcome = {404: "not_found", 401: "unauthorized", 400: "bad_request"}.get(s, "other")
    return {"outcome": outcome, "tries": tries}, found, named


def id_check(qid, responded, header, block, record_qid, found):
    if qid is None:
        return None
    block_qid = block.get("queryId") if block is not None else None
    found_qid = found["timings"].get("queryId") if found is not None and isinstance(found.get("timings"), dict) else None
    if any(v is not None and v != qid for v in (header, block_qid, record_qid, found_qid)):
        return "mismatch"
    if not responded:
        return "no-response"
    return "equal" if header is not None else "not-echoed"


def diagnostic(source, fetch=None, record_status=None, ungraded=(), reason=None):
    return {"source": source, "fetch": fetch, "record_status": record_status, "ungraded": list(ungraded),
            "ungraded_reason": reason}


def sidecar_line(rec, timings, found):
    return {"id": rec["id"], "query_id": rec["query_id"], "source": rec["diagnostic"]["source"],
            "timings": timings, "record": found, "query_id_header": rec["query_id_header"]}


def flight_sidecar_line(rec, line):
    return {"id": rec["id"], "query_id": rec["query_id"], "source": rec["diagnostic"]["source"],
            "flight": rec.get("flight"), "figures_line": line, "figures": rec.get("flight_figures")}


def figures_lines(path, qid):
    """The lines of a compose log naming the figures message and query_id=QID,
    their ANSI escapes stripped (the formatter colours between key and =)."""
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            text = f.read()
    except OSError:
        return []
    found = []
    for raw in text.splitlines():
        line = ANSI_RE.sub("", raw).rstrip("\r")
        if FLIGHT_FIGURES in line and f"query_id={qid}" in line:
            found.append(line)
    return found


def figures_parse(line):
    """stream.rs's figures fields (query_id, outcome, wall_ms, slices,
    operators, each Display-rendered, the last two compact JSON); None when
    the line does not parse."""
    head, sep, operators = line.partition(" operators=")
    head, sep2, slices = head.partition(" slices=")
    if not sep or not sep2:
        return None

    def word(key):
        m = re.search(r"(?:^|\s)" + key + r"=(\S+)", head)
        return m.group(1) if m else None

    qid, outcome, wall = word("query_id"), word("outcome"), word("wall_ms")
    if qid is None or outcome is None or wall is None or not wall.isdigit():
        return None
    try:
        slices, operators = json.loads(slices), json.loads(operators)
    except ValueError:
        return None
    if not isinstance(slices, list) or not isinstance(operators, list):
        return None
    return {"query_id": qid, "outcome": outcome, "wall_ms": int(wall), "slices": slices, "operators": operators}


def flight_class(flight):
    # The bin's out file: outcome ok or timeout is the client's own reading;
    # otherwise the gRPC status the server answered with decides.
    msg = flight.get("message") if flight else None
    code = flight.get("grpc_code") if flight else None
    rows = flight.get("rows") if flight else None
    rec = {"error_type": code, "error": msg, "timeout_by": None, "rows": rows}
    outcome = flight.get("outcome") if flight else None
    if outcome == "ok":
        rec.update({"class": "ok", "result_count": rows})
    elif outcome == "timeout":
        rec.update({"class": "timeout", "timeout_by": "client"})
    elif code == "DeadlineExceeded":
        rec.update({"class": "timeout", "timeout_by": "server"})
    elif code in FLIGHT_REFUSED:
        rec["class"] = "refused"
    else:
        rec["class"] = "error"
    return rec


def flight_source(flight, found, qid):
    # A DoGet that drained or broke off in decode must have left exactly one
    # line; one that failed in do_get may not, and a GetFlightInfo failure
    # never planned the statement.
    phase = flight.get("phase") if flight else None
    if len(found) > 1:
        return "duplicated", None
    if found:
        figures = figures_parse(found[0])
        if figures is None or figures["query_id"] != qid:
            return "malformed", None
        if phase == "get_flight_info":
            return "unexpected", None
        return "figures-line", figures
    if flight is None or phase in ("do_get", "get_flight_info"):
        return "not-applicable", None
    return "missing", None


def figures_unread(path):
    # True when the last figures read's compose logs exited non-zero (any
    # content but 0 counts as that); an absent file means no read ran.
    try:
        with open(path) as f:
            return f.read().strip() != "0"
    except FileNotFoundError:
        return False


def flight_sent(args):
    # 1 when the out file says a DoGet was sent, else 0 (no file included).
    doc = read_json(args[0])
    print("1" if isinstance(doc, dict) and doc.get("do_get_sent") is True else "0")


def figures_count(args):
    print(len(figures_lines(args[0], args[1])))


def has_flight(args):
    print("1" if any(st["kind"] == "flight-sql" for lst in load(args[0])["lists"] for st in lst["statements"])
          else "0")


def containers(args):
    # A list's containers as its end-of-list inspect read them: the stamp
    # goes to OUT_JSON, and a pair list's server b that was OOM-killed or
    # restarted gets one line on stdout.
    inspect_path, out_path, label, shape = args[:4]
    ids = dict(a.split("=", 1) for a in args[4:])
    rows = read_json(inspect_path)
    if not isinstance(rows, list):
        raise Bad(3, f"the inspect of {' and '.join(ids)} did not parse as a list ({inspect_path})")
    stamp, line = {}, ""
    for svc, cid in ids.items():
        row = next((r for r in rows if isinstance(r, dict) and isinstance(r.get("Id"), str)
                    and (r["Id"] == cid or r["Id"].startswith(cid))), None)
        st = row.get("State") if row is not None else None
        if not isinstance(st, dict):
            raise Bad(3, f"the inspect of {svc}'s container {cid} holds no "
                         + ("row" if row is None else "State") + f" ({inspect_path})")
        stamp[svc] = {"id": row["Id"], "status": st.get("Status"), "exit_code": st.get("ExitCode"),
                      "oom_killed": st.get("OOMKilled") is True, "restart_count": row.get("RestartCount") or 0}
        c = stamp[svc]
        if shape == "pair" and svc == "ravel-server-b" and (c["oom_killed"] or c["restart_count"] > 0):
            what = " and ".join(([("OOM-killed")] if c["oom_killed"] else [])
                                + ([f"restarted {c['restart_count']} times"] if c["restart_count"] > 0 else []))
            name = str(row.get("Name") or cid).lstrip("/")
            line = f"list {label}: server b {name} was {what}, recorded apart in memory-summary.json"
    with open(out_path, "w") as f:
        json.dump(stamp, f)
    if line:
        print(line)


def audit_off(args):
    with open(args[0]) as f:
        cmd = server_command(f.read())
    at = [i for i, v in enumerate(cmd) if v == "--audit-mode"]
    if len(at) != 1 or at[0] + 1 >= len(cmd) or cmd[at[0] + 1] != "off":
        refused(f"{args[0]}'s ravel-server command carries no single --audit-mode off; the query audit record is "
                "the one store write the Flight SQL path can make, and the read-only mode allows none")


def instrumented(lst, st):
    return st["kind"] in QUERY_ID_KINDS and st["target"] not in lst.get("uninstrumented", [])


def needs_record(args):
    # Exit 0: the statement timed out on an instrumented target, so the
    # server's record is fetched; 1: it is not; 2: could not tell.
    plan_path, label, idx, curl_exit, http, body_path = args
    try:
        lst = find_list(load(plan_path), label)
        st = lst["statements"][int(idx)]
        due = instrumented(lst, st) and \
            classify(st, int(curl_exit), int(http) if http.isdigit() else 0, body_path)["class"] == "timeout"
    except Exception as e:
        print(f"needs-record: {type(e).__name__}: {e}")
        sys.exit(2)
    sys.exit(0 if due else 1)


def record(args):
    (plan_path, label, idx, curl_exit, http, send_ns, recv_ns, body_rel, out_dir, results,
     headers_rel, tries_rel, sidecar) = args
    lst = find_list(load(plan_path), label)
    st = lst["statements"][int(idx)]
    rec = {"id": st["id"], "kind": st["kind"], "target": st["target"], "query_id": None, "query_id_header": None,
           "query_id_check": None, "diagnostic": diagnostic("not-instrumented"), "timings": None,
           "timings_absent": None}
    block = found = None
    body_path = os.path.join(out_dir, body_rel)
    rec.update({"send_ns": int(send_ns), "recv_ns": int(recv_ns),
                "elapsed_ms": round((int(recv_ns) - int(send_ns)) / 1e6, 3),
                "http_status": int(http) if http.isdigit() and int(http) > 0 else None,
                "body": body_rel if os.path.isfile(body_path) else None})
    if st["kind"] == "flight-sql":
        # TRIES_REL is the compose log the figures line was read from, and
        # PREFIX.figures.exit beside it the exit of the read that wrote it.
        flight = read_json(body_path)
        flight = flight if isinstance(flight, dict) else None
        rec.update(flight_class(flight))
        qid = st["query_id"]
        if tries_rel != "-" and figures_unread(os.path.join(out_dir, tries_rel[:-len(".log")] + ".exit")):
            lines, source, figures = [], "unread", None
        else:
            lines = figures_lines(os.path.join(out_dir, tries_rel), qid) if tries_rel != "-" else []
            source, figures = flight_source(flight, lines, qid)
        rec.update({"query_id": qid, "query_id_check": "equal" if source == "figures-line" else None,
                    "flight_figures": figures, "flight": flight, "diagnostic": diagnostic(source)})
        with open(sidecar, "a") as f:
            line = flight_sidecar_line(rec, lines[0] if len(lines) == 1 else None)
            f.write(json.dumps(line, sort_keys=True) + "\n")
    else:
        rec["curl_exit"] = int(curl_exit)
        rec.update(classify(st, int(curl_exit), int(http) if http.isdigit() else 0, body_path))
    if st["kind"] in QUERY_ID_KINDS:
        qid = st["query_id"]
        header = last_header(os.path.join(out_dir, headers_rel), "x-ravel-query-id") if headers_rel != "-" else None
        if rec["class"] == "ok":
            block = timings_block(read_json(body_path))
        fetch = record_qid = None
        if tries_rel != "-":
            diag_body = os.path.join(out_dir, tries_rel[:-len(".tries")] + ".json")
            fetch, found, record_qid = fetch_result(os.path.join(out_dir, tries_rel), diag_body, qid)
        if not instrumented(lst, st):
            source = "not-instrumented"
        elif rec["class"] == "ok":
            source = "response" if block is not None else "absent"
        elif rec["class"] == "timeout":
            source = "server-record" if found is not None else "missing"
        elif rec["class"] == "error" and rec["http_status"] is None:
            # curl failed with no HTTP response (not a timeout): nothing answered.
            source = "no-response"
        else:
            source = "error-response"
        whole = block if block is not None else (
            found["timings"] if found is not None and isinstance(found.get("timings"), dict) else None)
        proj, absent = project(whole) if whole is not None else (None, None)
        record_status = found.get("status") if found is not None else None
        ungraded, reason = [], None
        if source == "server-record" and record_status != "ok":
            ungraded, reason = UNGRADED_COUNTS, UNGRADED_REASON
            for k in ungraded:
                (proj or {}).pop(k, None)
        rec.update({"query_id": qid, "query_id_header": header,
                    "query_id_check": id_check(qid, rec["http_status"] is not None, header, block, record_qid, found),
                    "diagnostic": diagnostic(source, fetch, record_status, ungraded, reason),
                    "timings": proj, "timings_absent": absent})
        with open(sidecar, "a") as f:
            f.write(json.dumps(sidecar_line(rec, whole, found), sort_keys=True) + "\n")
    if "probe_key" in st:
        rec["probe_key"] = st["probe_key"]
    with open(results, "a") as f:
        f.write(json.dumps(rec, sort_keys=True) + "\n")


def read_records(results):
    recs = []
    if os.path.exists(results):
        with open(results) as f:
            for line in f:
                if line.strip():
                    recs.append(json.loads(line))
    return recs


def results_check(args):
    plan_path, label, results = args
    want = [st["id"] for st in find_list(load(plan_path), label)["statements"]]
    recs = read_records(results)
    got = [r.get("id") for r in recs]
    missing = [i for i in want if got.count(i) == 0]
    twice = sorted({i for i in got if got.count(i) > 1})
    unknown = sorted({i for i in got if i not in want})
    if missing or twice or unknown:
        print(f"{results}: {len(recs)} records for {len(want)} statements; "
              f"missing {missing[:5]}, more than once {twice[:5]}, not in the list {unknown[:5]}")
        sys.exit(3)
    classes, by_source, by_check = {}, {}, {}
    for r in recs:
        classes[r["class"]] = classes.get(r["class"], 0) + 1
        src = (r.get("diagnostic") or {}).get("source")
        by_source[src] = by_source.get(src, 0) + 1
        if r.get("query_id") is not None:
            by_check[r.get("query_id_check")] = by_check.get(r.get("query_id_check"), 0) + 1
    keep = ("class", "http_status", "send_ns", "recv_ns", "elapsed_ms", "timeout_by", "reason", "body",
            "query_id", "query_id_check", "timings", "flight_figures", "rows")

    def short(r):
        # The fetch's tries and the ungraded reason stay in results.jsonl and
        # the sidecar, so stamps.json keeps one short entry per record.
        d = r.get("diagnostic") or {}
        fetch = d.get("fetch")
        return {"source": d.get("source"), "fetch_outcome": fetch.get("outcome") if fetch else None,
                "fetch_tries": len(fetch.get("tries") or []) if fetch else None,
                "record_status": d.get("record_status"), "ungraded": d.get("ungraded")}

    print(json.dumps({"statements": len(want), "record_count": len(recs), "classes": classes,
                      "diagnostics": {"by_source": by_source, "by_query_id_check": by_check},
                      "records": {r["id"]: dict({k: r.get(k) for k in keep}, diagnostic=short(r)) for r in recs}},
                     separators=(",", ":")))


def diagnostics_check(args):
    # Every record of ID_KINDS has exactly one sidecar line, every sidecar
    # line a record; no source missing or absent, no id mismatch, every
    # flight-sql statement that needed a figures line has exactly one that
    # parses, and none's last figures read failed (source unread). A list
    # whose run flight-sql statements all ended before a DoGet fails too: its
    # figures lines were never due, so the checks above cannot see it.
    plan_path, out_dir = args
    by_source, missing, absent, mismatch, problems, flight = {}, [], [], [], [], {}
    flight_lists = {}
    count = lines = 0
    for lst in load(plan_path)["lists"]:
        label = lst["label"]
        recs = read_records(os.path.join(out_dir, f"{label}.results.jsonl"))
        side = [s.get("id") for s in read_records(os.path.join(out_dir, f"{label}.diagnostics.jsonl"))]
        lines += len(side)
        kinds = {r.get("id") for r in recs if r.get("kind") in ID_KINDS}
        for r in recs:
            name = f"{label}/{r.get('id')}"
            src = (r.get("diagnostic") or {}).get("source")
            by_source[src] = by_source.get(src, 0) + 1
            if r.get("kind") in ID_KINDS:
                n = side.count(r.get("id"))
                if n != 1:
                    problems.append((name, f"{name} has {n} sidecar lines"))
                count += src != "not-instrumented"
            if r.get("kind") == "flight-sql":
                if src in ("missing", "duplicated", "malformed", "unexpected", "unread"):
                    flight[name] = src
            elif src == "missing":
                missing.append(name)
            elif src == "absent":
                absent.append(name)
            if r.get("query_id_check") == "mismatch":
                mismatch.append(name)
        for sid in sorted(set(side) - kinds, key=str):
            problems.append((f"{label}/{sid}", f"{label}'s sidecar line {sid} names no record"))
        ran = [r for r in recs if r.get("kind") == "flight-sql" and r.get("class") != "not-run"]
        if ran:
            flight_lists[label] = {"statements": len(ran), "do_get_sent": sum(
                isinstance(r.get("flight"), dict) and r["flight"].get("do_get_sent") is True for r in ran)}
    no_doget = [label for label, v in flight_lists.items() if v["do_get_sent"] == 0]
    parts = [f"{n} {what}" for n, what in (
        (len(missing), "timed-out statements with no server record (source missing)"),
        (len(absent), "instrumented answers with no timing block (source absent)"),
        (len(mismatch), "query ids that differ (query_id_check mismatch)"),
        (len(flight), "flight-sql statements with no single parsable figures line (source missing, duplicated, "
                      "malformed, unexpected or unread)"),
        (len(problems), "sidecar problems")) if n]
    if no_doget:
        parts.append(f"{len(no_doget)} lists whose flight-sql statements all ended before a DoGet (" + "; ".join(
            f"{label}: {flight_lists[label]['statements']} statements, 0 sent a DoGet" for label in no_doget) + ")")
    first = (missing + absent + mismatch + list(flight) + [p[0] for p in problems] + no_doget)[:5]
    verdict = "passed" if not parts else \
        f"failed: {'; '.join(parts)}; first: {', '.join(first)}" + \
        (f"; {problems[0][1]}" if problems else "")
    print(json.dumps({"verdict": verdict, "instrumented_records": count, "sidecar_lines": lines,
                      "by_source": by_source, "missing": missing, "absent": absent, "mismatch": mismatch,
                      "flight": flight, "flight_lists": flight_lists}))
    if parts:
        sys.exit(3)


def probe_check(args):
    plan_path, label, results, out_dir = args
    doc = load(plan_path)
    expected = doc["source"].get("readback_expected", {})
    sums, problems = {}, []
    for r in read_records(results):
        key = r.get("probe_key")
        if key is None:
            continue
        if r.get("class") != "ok" or not r.get("body"):
            problems.append(f"{r['id']} is {r.get('class')}")
            continue
        try:
            body = load(os.path.join(out_dir, r["body"]))
            # metrics_ingest.rs instant_count: value[1] as f64, cast to u64, summed.
            n = sum(int(float(s["value"][1])) for s in body["data"]["result"])
        except (OSError, ValueError, KeyError, TypeError, IndexError):
            problems.append(f"{r['id']}'s body is not an instant vector")
            continue
        sums[key] = sums.get(key, 0) + n
    observed = {}
    for key, p in doc["probes"].items():
        observed[p["sums_into"]] = observed.get(p["sums_into"], 0) + sums.get(key, 0)
    diffs = [f"{k} {observed.get(k, 0)} against the source's {v}" for k, v in sorted(expected.items())
             if v is not None and observed.get(k, 0) != v]
    stamp = {"verdict": "matched" if not (diffs or problems) else "mismatch", "per_key": sums,
             "observed": observed, "expected": expected, "unanswered": problems,
             "basis": "the read-back's count_over_time windows summed per call key, against readback-l1.json's "
                      "sample_count (samples.*) and histogram_sample_count (histogram_samples); a match is "
                      "necessary, not proof, that the replayed windows read what the read-back read"}
    print(json.dumps(stamp))
    if diffs or problems:
        sys.exit(3)


def listing(args):
    # The whole bucket, as one document the AWS CLI assembled from every page.
    raw_path, out_path = args
    try:
        with open(raw_path) as f:
            text = f.read()
        doc = json.loads(text) if text.strip() else {}
    except (OSError, ValueError) as e:
        print(f"the listing does not parse ({type(e).__name__})")
        sys.exit(3)
    if not isinstance(doc, dict):
        print("the listing is not a JSON object")
        sys.exit(3)
    if any(doc.get(k) for k in ("NextToken", "NextContinuationToken", "IsTruncated")):
        print("the listing carries a continuation token: a page was not fetched")
        sys.exit(4)
    contents = doc.get("Contents") or []
    if not isinstance(contents, list) or not all(
            isinstance(o, dict) and isinstance(o.get("Key"), str) and is_int(o.get("Size"))
            and isinstance(o.get("ETag"), str) for o in contents):
        print("the listing holds an entry without a Key, Size and ETag")
        sys.exit(3)
    objects = sorted(({"key": o["Key"], "size": o["Size"], "etag": o["ETag"]} for o in contents),
                     key=lambda o: o["key"])
    keys = {o["key"] for o in objects}
    if len(keys) != len(objects):
        print("the listing names a key twice")
        sys.exit(3)
    summary = {"scope": "whole bucket", "keys": len(objects), "bytes": sum(o["size"] for o in objects),
               "pages": max(1, -(-len(objects) // LIST_PAGE_KEYS)),
               "page_basis": f"--page-size {LIST_PAGE_KEYS}: the CLI asks for {LIST_PAGE_KEYS} keys a page, "
                             "so the pages are the keys over that, rounded up, and at least one",
               "t_keys": sum(1 for k in keys if k.startswith("t/")),
               "startup_records": {k: k in keys for k in STARTUP_RECORDS}}
    dump(out_path, dict(summary, objects=objects))
    print(json.dumps(summary))


def compare(args):
    # Keys added under sys/query/workers/ are the one tolerated difference.
    before_path, after_path, exceptions_path = args
    before = {o["key"]: o for o in load(before_path)["objects"]}
    after = {o["key"]: o for o in load(after_path)["objects"]}
    added = sorted(set(after) - set(before))
    tolerated = [k for k in added if k.startswith(WORKERS_PREFIX)]
    added = [k for k in added if not k.startswith(WORKERS_PREFIX)]
    removed = sorted(set(before) - set(after))
    changed = sorted(k for k in set(before) & set(after)
                     if (before[k]["size"], before[k]["etag"]) != (after[k]["size"], after[k]["etag"]))
    dump(exceptions_path, {"added_keys": tolerated, "count": len(tolerated)})
    if added or removed or changed:
        first = [f"added {k}" for k in added[:3]] + [f"removed {k}" for k in removed[:3]] + \
                [f"changed {k}" for k in changed[:3]]
        print(f"readonly: {len(added)} added, {len(removed)} removed, {len(changed)} changed in the bucket "
              f"(keys added under {WORKERS_PREFIX} left out); first keys: {', '.join(first)}")
        sys.exit(3)
    print(json.dumps({"keys_before": len(before), "keys_after": len(after), "added": 0, "removed": 0,
                      "changed": 0, "tolerated_added": len(tolerated)}))


def inspect(args):
    # services/ravel-cli/src/catalog.rs prints "HEAD at KEY is absent or
    # unreadable: ERR" and exits 0 on any failed HEAD GET, so the bucket
    # listing taken just before decides which: a listed HEAD is unreadable.
    text_path, out_path, listing_path = args
    head, parts = {}, []
    absent = None
    with open(text_path) as f:
        for line in f:
            m = re.match(r"^(watermark_hour|folder_id|created_unix_ns): (\S+)\s*$", line)
            if m:
                head[m.group(1)] = m.group(2)
            m = re.match(r"^HEAD at (\S+) is absent or unreadable: (.*)$", line)
            if m:
                absent = (m.group(1), m.group(2).strip())
            m = re.match(r"^  part\[[0-9]+\] range=\S+ key=(\S+) blake3=(\S+) ", line)
            if m:
                parts.append({"key": m.group(1), "blake3": m.group(2)})
    if absent is not None:
        try:
            listed = {o["key"] for o in load(listing_path)["objects"]}
        except (OSError, ValueError, KeyError, TypeError) as e:
            print(f"catalog inspect found no HEAD at {absent[0]}, and the listing to confirm it could not be read "
                  f"({type(e).__name__})")
            sys.exit(3)
        if absent[0] in listed:
            print(f"catalog inspect could not read HEAD at {absent[0]}, which the listing holds: {absent[1]}")
            sys.exit(3)
    if not absent and set(head) != {"watermark_hour", "folder_id", "created_unix_ns"}:
        print(f"catalog inspect printed no watermark_hour, folder_id and created_unix_ns (got {sorted(head)})")
        sys.exit(3)
    doc = {"head": None if absent else head, "parts": parts}
    dump(out_path, doc)
    print(json.dumps({"head": doc["head"], "parts": len(parts)}))


def head_compare(args):
    before, after = load(args[0]), load(args[1])
    diffs = []
    if (before["head"] is None) != (after["head"] is None):
        diffs.append(f"HEAD {'absent' if before['head'] is None else 'present'} before, "
                     f"{'absent' if after['head'] is None else 'present'} after")
    elif before["head"] is not None:
        diffs += [f"{k} {before['head'][k]} -> {after['head'][k]}" for k in sorted(before["head"])
                  if before["head"][k] != after["head"].get(k)]
    if before["parts"] != after["parts"]:
        b = {p["key"]: p["blake3"] for p in before["parts"]}
        a = {p["key"]: p["blake3"] for p in after["parts"]}
        keys = sorted(k for k in set(a) | set(b) if a.get(k) != b.get(k))
        diffs.append(f"parts differ at {keys[:3] or 'their order'}")
    if diffs:
        print("readonly: the metrics catalog HEAD changed: " + "; ".join(diffs))
        sys.exit(3)
    print(json.dumps({"head": after["head"], "parts": len(after["parts"])}))


def lists(args):
    for lst in load(args[0])["lists"]:
        print("\t".join([lst["label"], lst["shape"], str(lst["server_deadline_s"] or "-"),
                         "1" if lst["collector"] else "0", "1" if lst["recreate"] else "0",
                         "1" if lst["probe_check"] else "0", str(len(lst["statements"])),
                         str(lst["time_limit_s"] or "-"), "1" if lst["retry_of"] else "0",
                         " ".join(lst["services"])]))


def retry_select(args):
    # Keeps the candidates of a retry list that timed out in any list it
    # retries, in list order, and rewrites the plan with them.
    plan_path, label, out_dir = args
    doc = load(plan_path)
    lst = find_list(doc, label)
    timed_out = set()
    for of in lst["retry_of"]:
        for r in read_records(os.path.join(out_dir, f"{of}.results.jsonl")):
            if r.get("class") == "timeout":
                timed_out.add(r["id"])
    lst["statements"] = [st for st in lst["candidates"] if st["id"] in timed_out]
    dump(plan_path, doc)
    print(json.dumps({"of": lst["retry_of"], "timed_out": sorted(timed_out),
                      "selected": [st["id"] for st in lst["statements"]], "covered": lst["retry_covered"]}))


def not_run(args):
    plan_path, label, results = args
    sidecar = os.path.join(os.path.dirname(results), f"{label}.diagnostics.jsonl")
    with open(results, "w") as f, open(sidecar, "w") as side:
        for st in find_list(load(plan_path), label)["statements"]:
            rec = {"id": st["id"], "kind": st["kind"], "target": st["target"], "class": "not-run",
                   "reason": NOT_RUN, "send_ns": None, "recv_ns": None, "http_status": None, "body": None,
                   "query_id": None, "query_id_header": None, "query_id_check": None,
                   "diagnostic": diagnostic("not-instrumented"), "timings": None, "timings_absent": None}
            if st["kind"] == "flight-sql":
                rec.update({"flight_figures": None, "flight": None, "rows": None})
            f.write(json.dumps(rec, sort_keys=True) + "\n")
            if st["kind"] == "flight-sql":
                side.write(json.dumps(flight_sidecar_line(rec, None), sort_keys=True) + "\n")
            elif st["kind"] in QUERY_ID_KINDS:
                side.write(json.dumps(sidecar_line(rec, None, None), sort_keys=True) + "\n")


def requests(args):
    plan_path, label, req_dir = args
    for i, st in enumerate(find_list(load(plan_path), label)["statements"]):
        r = st["request"]
        argv = []
        if r["method"] == "FLIGHT":
            # IDX.sql for --query-file, IDX.args the bin's window flags.
            with open(os.path.join(req_dir, f"{i}.sql"), "w") as f:
                f.write(r["sql"])
            if r["start"] is not None:
                argv += ["--start", r["start"], "--end", r["end"]]
        elif r["method"] == "GET":
            argv.append("-G")
            for k, v in r["params"]:
                argv += ["--data-urlencode", f"{k}={v}"]
        else:
            body = os.path.join(req_dir, f"{i}.body.json")
            with open(body, "w") as f:
                json.dump(r["body"], f)
            argv += ["-H", "Content-Type: application/json", "--data-binary", f"@{body}"]
        with open(os.path.join(req_dir, f"{i}.args"), "wb") as f:
            f.write(b"".join(a.encode() + b"\0" for a in argv))
        print("\t".join([str(i), st["id"], st["kind"], st["target"], str(st["client_timeout_s"]),
                         "1" if st["scrape_metrics"] else "0", r.get("path", "-"), st.get("query_id") or "-"]))


def void(args):
    plan_path, label = args
    doc = load(plan_path)
    file = find_list(doc, label)["file"]
    print(json.dumps([l["label"] for l in doc["lists"] if l["file"] == file]))


OPS = {"plan": plan, "lists": lists, "requests": requests, "record": record, "results-check": results_check,
       "probe-check": probe_check, "listing": listing, "compare": compare, "inspect": inspect,
       "head-compare": head_compare, "overlay": overlay, "void": void, "retry-select": retry_select,
       "not-run": not_run, "needs-record": needs_record, "diagnostics-check": diagnostics_check,
       "flight-sent": flight_sent, "figures-count": figures_count, "has-flight": has_flight,
       "audit-off": audit_off, "containers": containers}

op, args = sys.argv[1], sys.argv[2:]
if op not in OPS:
    print(f"unknown op {op}", file=sys.stderr)
    sys.exit(2)
try:
    OPS[op](args)
except Bad as e:
    print(str(e))
    sys.exit(e.code)
PY
printf '%s\n' "$RKPY" >"${PYLIB_DIR}/mbrk.py" || {
  echo "metricsbench-run: cannot write ${PYLIB_DIR}/mbrk.py" >&2
  exit 70
}

rkpy() {
  MB_PYLIB_DIR="$PYLIB_DIR" python3 -I -c 'import os, sys; sys.path.insert(0, os.environ["MB_PYLIB_DIR"]); import mbrk' "$@"
}

stamp_set() { py set "$STAMPS" "$1" "$2"; }
stamp_str() { py setstr "$STAMPS" "$1" "$2"; }
# stamp_stdin KEY <<<"$json" (or <FILE): stamp_set for a document that can
# outgrow one command-line argument.
stamp_stdin() { py setstdin "$STAMPS" "$1"; }

# --- arguments ---------------------------------------------------------------

profile=""
ravel_image=""
ravel_image_id=""
ravel_source_commit=""
bin_dir=""
out_dir=""
anchor_ms=""
passes=""
reps=""
keep=0
diag_max_samples=""
folded_catalog_get_max_fraction="0.05"
folded_catalog_get_floor="64"
# Set when the flag is given: --ravel-only refuses them, defaults or not.
folded_catalog_get_flags=""
ravel_only=0
real_s3_prefix=""
real_s3_region=""
objects_band=""
resume_dir=""
resume_run=""
bands=()
readback_kept=0
# 1 when the read-only plan holds a flight-sql statement, sent to the
# listener RKPY overlay publishes on the host (RKPY FLIGHT_PORTS).
rk_flight=0
RK_FLIGHT_ENDPOINT="http://127.0.0.1:4317"
collector=0
readback_source=""
statement_files=()
# The caller's values, before the stamps section resets the first for the
# Stage 1 steps: --readback-kept allows only two query flags in each
# (rk_allow_extra_flags).
caller_extra_flags="${RAVEL_SERVER_EXTRA_FLAGS:-}"
caller_b_extra_flags="${RAVEL_SERVER_B_EXTRA_FLAGS:-}"

is_uint() { [[ "$1" =~ ^[0-9]+$ ]]; }

# rk_allow_extra_flags VAR VALUE: --readback-kept lets a query process take
# --otlp-trace-endpoint URL and --gc-max-query-duration DURATION, each with one
# value as `flag value` or `flag=value`, and refuses every other word. The
# read-gate pair's --cpu-gate-read-permits comes from its list's
# server_b_read_permits, so it reaches no other list's server b.
rk_allow_extra_flags() {
  local var="$1" words=() i=0 w f v why
  read -r -a words <<<"$2"
  while [ "$i" -lt "${#words[@]}" ]; do
    w="${words[$i]}"
    f="${w%%=*}"
    case "$f" in
      --otlp-trace-endpoint | --gc-max-query-duration) ;;
      --cpu-gate-read-permits)
        why="and the read-gate pair sets its permits in its statement file, as a pair list's server_b_read_permits"
        f=""
        ;;
      *)
        why="so nothing else can make it write to, or point it away from, the kept bucket"
        f=""
        ;;
    esac
    [ -n "$f" ] ||
      refuse "--readback-kept with ${w} in ${var}: a query process there takes only --otlp-trace-endpoint URL and --gc-max-query-duration DURATION, ${why}"
    if [ "$f" = "$w" ]; then
      v="${words[$((i + 1))]:-}"
      i=$((i + 2))
    else
      v="${w#*=}"
      i=$((i + 1))
    fi
    case "$v" in
      "" | -*) refuse "--readback-kept with ${f} in ${var} and no value: it takes exactly one" ;;
      *[\"\'\\\$]*) refuse "--readback-kept with ${f} ${v} in ${var}: a quote, backslash or dollar sign would let compose split or substitute the value" ;;
    esac
  done
}

while [ $# -gt 0 ]; do
  case "$1" in
    --keep)
      keep=1
      shift
      continue
      ;;
    --ravel-only)
      ravel_only=1
      shift
      continue
      ;;
    --readback-kept)
      readback_kept=1
      shift
      continue
      ;;
    --collector)
      collector=1
      shift
      continue
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    --profile | --ravel-image | --ravel-image-id | --ravel-source-commit | --bin-dir | --out-dir | \
      --anchor-ms | --passes | --reps | --rss-band | --diagnostic-prometheus-max-samples | \
      --real-s3-bucket-prefix | --real-s3-region | --ravel-objects-band | \
      --folded-catalog-get-max-fraction | --folded-catalog-get-floor | \
      --resume-l1-from | --resume-source-run | --readback-source | --statements)
      [ $# -ge 2 ] || usage_error "$1 needs a value"
      ;;
    *)
      usage_error "unknown argument: $1"
      ;;
  esac
  case "$1" in
    --profile) profile="$2" ;;
    --ravel-image) ravel_image="$2" ;;
    --ravel-image-id) ravel_image_id="$2" ;;
    --ravel-source-commit) ravel_source_commit="$2" ;;
    --bin-dir) bin_dir="$2" ;;
    --out-dir) out_dir="$2" ;;
    --anchor-ms) anchor_ms="$2" ;;
    --passes) passes="$2" ;;
    --reps) reps="$2" ;;
    --rss-band) bands+=("$2") ;;
    --diagnostic-prometheus-max-samples) diag_max_samples="$2" ;;
    --real-s3-bucket-prefix) real_s3_prefix="$2" ;;
    --real-s3-region) real_s3_region="$2" ;;
    --folded-catalog-get-max-fraction)
      folded_catalog_get_max_fraction="$2"
      folded_catalog_get_flags="${folded_catalog_get_flags} $1"
      ;;
    --folded-catalog-get-floor)
      folded_catalog_get_floor="$2"
      folded_catalog_get_flags="${folded_catalog_get_flags} $1"
      ;;
    --ravel-objects-band) objects_band="$2" ;;
    --resume-l1-from) resume_dir="$2" ;;
    --resume-source-run) resume_run="$2" ;;
    --readback-source) readback_source="$2" ;;
    --statements) statement_files+=("$2") ;;
  esac
  shift 2
done

diagnostic=0
[ -n "$diag_max_samples" ] && diagnostic=1
# The read-only mode is checked first, against everything that could make
# it write: it reads a bucket an earlier run kept and must leave it as found.
if [ "$readback_kept" -eq 0 ]; then
  [ "$collector" -eq 0 ] && [ -z "$readback_source" ] && [ "${#statement_files[@]}" -eq 0 ] ||
    usage_error "--collector, --readback-source and --statements belong to --readback-kept"
else
  rk_why="the mode only reads a kept bucket, and this flag drives an ingest, fold, compaction, erasure or a step the mode does not run"
  for v in MB_STAGE1 MB_SERIES_INDEX; do
    case "${!v:-}" in
      "" | 0) ;;
      *) refuse "--readback-kept with ${v}=${!v}: ${rk_why}" ;;
    esac
  done
  for v in MB_STAGE1_ARMS MB_CONTROL_IMAGE MB_CONTROL_SOURCE_COMMIT MB_L1_MAX_PART_BYTES; do
    [ -z "${!v:-}" ] || refuse "--readback-kept with ${v}: ${rk_why}"
  done
  [ "$ravel_only" -eq 0 ] || refuse "--readback-kept with --ravel-only: ${rk_why}"
  [ -z "$resume_dir" ] && [ -z "$resume_run" ] ||
    refuse "--readback-kept with --resume-l1-from: ${rk_why}"
  [ "$diagnostic" -eq 0 ] || refuse "--readback-kept with --diagnostic-prometheus-max-samples: ${rk_why}"
  [ -z "$passes" ] || refuse "--readback-kept with --passes: ${rk_why}"
  [ -z "$reps" ] || refuse "--readback-kept with --reps: ${rk_why}"
  [ "${#bands[@]}" -eq 0 ] || refuse "--readback-kept with --rss-band: ${rk_why}"
  [ -z "$folded_catalog_get_flags" ] || refuse "--readback-kept with${folded_catalog_get_flags}: ${rk_why}"
  [ -z "$objects_band" ] || refuse "--readback-kept with --ravel-objects-band: ${rk_why}"
  [ -z "$anchor_ms" ] && [ -z "$profile" ] ||
    refuse "--readback-kept with --anchor-ms or --profile: both come from --readback-source's stamps.json, so the statements replay the windows the kept run wrote"
  rk_allow_extra_flags RAVEL_SERVER_EXTRA_FLAGS "$caller_extra_flags"
  rk_allow_extra_flags RAVEL_SERVER_B_EXTRA_FLAGS "$caller_b_extra_flags"
  [ -n "$real_s3_prefix" ] && [ -n "$real_s3_region" ] ||
    usage_error "--readback-kept reads a kept real-S3 bucket and needs --real-s3-bucket-prefix and --real-s3-region"
  [ -n "$readback_source" ] || usage_error "--readback-kept needs --readback-source DIR, the kept run's output"
  [ "${#statement_files[@]}" -gt 0 ] || usage_error "--readback-kept needs at least one --statements FILE"
  if [ "$collector" -eq 1 ]; then
    [ -n "$COLLECTOR_IMAGE_DIGEST" ] ||
      refuse "--collector with COLLECTOR_IMAGE_DIGEST empty (${COLLECTOR_IMAGE_DIGEST_SOURCE}): the operator fills it with the sha256 manifest digest of ${COLLECTOR_IMAGE_TAG}, checked with docker buildx imagetools inspect, before a run"
    [[ "$COLLECTOR_IMAGE_DIGEST" =~ ^sha256:[0-9a-f]{64}$ ]] ||
      refuse "--collector with COLLECTOR_IMAGE_DIGEST '${COLLECTOR_IMAGE_DIGEST}' (${COLLECTOR_IMAGE_DIGEST_SOURCE}), not sha256: and 64 hex digits"
  fi
  # The profile and anchor are the kept run's, from its stamps.
  if [ -f "${readback_source}/stamps.json" ]; then
    profile="$(python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1])).get("profile") or "")' "${readback_source}/stamps.json" 2>/dev/null)" || profile=""
    anchor_ms="$(python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1])).get("anchor_ms") or "")' "${readback_source}/stamps.json" 2>/dev/null)" || anchor_ms=""
  fi
  [ -n "$profile" ] && is_uint "$anchor_ms" ||
    refuse "--readback-source ${readback_source}: stamps.json names no profile and anchor_ms"
  [ -n "$bin_dir" ] || bin_dir="$here"
fi
# The Ravel-only shape is checked first: each refusal below names a flag that
# acts on a step it does not run, which the generic checks would misreport.
if [ "$ravel_only" -eq 1 ]; then
  case "$profile" in
    history | ci | "") ;;
    *) refuse "--ravel-only with --profile ${profile}: the Ravel-only diagnostic runs on history (the #3941 series-listing measurement) and ci (its rehearsal) only" ;;
  esac
  [ "$diagnostic" -eq 0 ] ||
    refuse "--ravel-only with --diagnostic-prometheus-max-samples: the falsification run measures Prometheus, which the Ravel-only shape does not start"
  [ -z "$passes" ] && [ -z "$reps" ] ||
    refuse "--ravel-only with --passes or --reps: they size the query step's passes against the comparators, and the Ravel-only shape runs no query step"
  [ "${#bands[@]}" -eq 0 ] ||
    refuse "--ravel-only with --rss-band: the bands are checked by the memory step over the comparator stack, which the Ravel-only shape does not run"
  [ -z "$folded_catalog_get_flags" ] ||
    refuse "--ravel-only with${folded_catalog_get_flags}: the limit is checked by step readback-folded, which the Ravel-only shape does not run"
  [ -z "${MB_CONTROL_IMAGE:-}" ] && [ -z "${MB_CONTROL_SOURCE_COMMIT:-}" ] ||
    refuse "--ravel-only with MB_CONTROL_IMAGE: the control arm compares two Ravel builds over passes the Ravel-only shape does not run"
fi
case "$STAGE1" in
  "" | 0) stage1=0 ;;
  1) stage1=1 ;;
  *) usage_error "MB_STAGE1 takes 1 (on) or 0 (off), got '$STAGE1'" ;;
esac
if [ "$stage1" -eq 1 ] && [ "$diagnostic" -eq 1 ]; then
  usage_error "MB_STAGE1=1 measures the folded Ravel passes; --diagnostic-prometheus-max-samples starts no Ravel"
fi
case "$SERIES_INDEX" in
  "" | 0) series_index=0 ;;
  1) series_index=1 ;;
  *) usage_error "MB_SERIES_INDEX takes 1 (on) or 0 (off), got '$SERIES_INDEX'" ;;
esac
if [ "$series_index" -eq 1 ] && [ "$stage1" -eq 0 ]; then
  usage_error "MB_SERIES_INDEX=1 routes the Stage 1 passes through the metrics series index and needs MB_STAGE1=1"
fi
arm_control=0 arm_extra_hour=0 arm_l1=0 arm_erasure=0
if [ -n "${MB_STAGE1_ARMS:-}" ]; then
  [ "$stage1" -eq 1 ] || usage_error "MB_STAGE1_ARMS adds Stage 1 arms and needs MB_STAGE1=1"
  IFS=',' read -r -a stage1_arm_list <<<"$MB_STAGE1_ARMS"
  for arm in "${stage1_arm_list[@]}"; do
    case "$arm" in
      extra-hour) arm_extra_hour=1 ;;
      l1) arm_l1=1 ;;
      erasure) arm_erasure=1 ;;
      *) usage_error "MB_STAGE1_ARMS takes a comma list of extra-hour, l1 and erasure, got '${arm}'" ;;
    esac
  done
fi
control_image="${MB_CONTROL_IMAGE:-}"
control_source_commit="${MB_CONTROL_SOURCE_COMMIT:-}"
if [ -n "$control_image" ] || [ -n "$control_source_commit" ]; then
  [ "$stage1" -eq 1 ] || usage_error "MB_CONTROL_IMAGE adds the Stage 1 control arm and needs MB_STAGE1=1"
  [ -n "$control_image" ] && [ -n "$control_source_commit" ] ||
    usage_error "MB_CONTROL_IMAGE and MB_CONTROL_SOURCE_COMMIT are given together or not at all"
  arm_control=1
fi
if [ "$ravel_only" -eq 1 ]; then
  [ "$stage1" -eq 1 ] && [ "${MB_STAGE1_ARMS:-}" = "l1" ] ||
    usage_error "--ravel-only runs the Stage 1 l1 arm alone and needs MB_STAGE1=1 MB_STAGE1_ARMS=l1"
fi
resume=0
if [ -n "$resume_dir" ] || [ -n "$resume_run" ]; then
  resume=1
  [ -n "$resume_dir" ] && [ -n "$resume_run" ] ||
    usage_error "--resume-l1-from and --resume-source-run go together"
  [ "$ravel_only" -eq 1 ] ||
    usage_error "--resume-l1-from resumes the Ravel-only shape at stage1-l1-compact and needs --ravel-only"
  [[ "$resume_run" =~ ^mb-[A-Za-z0-9.-]+$ ]] ||
    usage_error "--resume-source-run takes the source run's id, mb- followed by letters, digits, dots and hyphens, got '$resume_run'"
fi
l1_max_part_bytes="${MB_L1_MAX_PART_BYTES:-}"
if [ -n "$l1_max_part_bytes" ]; then
  [ "$arm_l1" -eq 1 ] || usage_error "MB_L1_MAX_PART_BYTES sets the l1 arm's compaction and needs MB_STAGE1=1 with l1 in MB_STAGE1_ARMS"
  [[ "$l1_max_part_bytes" =~ ^[1-9][0-9]*$ ]] ||
    usage_error "MB_L1_MAX_PART_BYTES takes a positive integer, got '$l1_max_part_bytes'"
fi

[ -n "$profile" ] || usage_error "--profile is required"
[ -n "$bin_dir" ] || usage_error "--bin-dir is required"
[ -n "$out_dir" ] || usage_error "--out-dir is required"
real_s3=0
if [ -n "$real_s3_prefix" ] || [ -n "$real_s3_region" ]; then
  real_s3=1
  [ -n "$real_s3_prefix" ] && [ -n "$real_s3_region" ] ||
    usage_error "--real-s3-bucket-prefix and --real-s3-region go together"
  [ "$diagnostic" -eq 0 ] ||
    usage_error "--diagnostic-prometheus-max-samples starts Prometheus alone, which uses no object store; it takes no --real-s3 flags"
  # 44 leaves room for the longest suffix inside S3's 63-character bucket name.
  [[ "$real_s3_prefix" =~ ^[a-z0-9][a-z0-9-]{0,43}$ ]] ||
    usage_error "--real-s3-bucket-prefix takes lowercase letters, digits and hyphens, at most 44 characters, got '$real_s3_prefix'"
  [[ "$real_s3_region" =~ ^[a-z]{2}(-[a-z]+)+-[0-9]+$ ]] ||
    usage_error "--real-s3-region takes an AWS region name, got '$real_s3_region'"
fi
if [ -n "$ravel_image_id" ]; then
  [ -n "$ravel_image" ] ||
    usage_error "--ravel-image-id needs --ravel-image REF naming the local tag it identifies"
  [[ "$ravel_image" != *@sha256:* ]] ||
    usage_error "give either --ravel-image REF@sha256:DIGEST (published) or --ravel-image REF --ravel-image-id sha256:ID (local build), not both"
fi
if [ "$diagnostic" -eq 0 ]; then
  [ -n "$ravel_image" ] ||
    usage_error "a Ravel image is required: --ravel-image REF@sha256:DIGEST (published) or --ravel-image REF --ravel-image-id sha256:ID (local build)"
  [ -n "$ravel_source_commit" ] || usage_error "--ravel-source-commit is required"
fi
for pair in "--anchor-ms:$anchor_ms" "--passes:$passes" "--reps:$reps" \
  "--diagnostic-prometheus-max-samples:$diag_max_samples"; do
  flag="${pair%%:*}"
  value="${pair#*:}"
  [ -z "$value" ] || is_uint "$value" || usage_error "$flag takes a non-negative integer, got '$value'"
done
for band in ${bands[@]+"${bands[@]}"}; do
  [[ "$band" =~ ^[A-Za-z0-9_.-]+:[0-9]+:[0-9]+$ ]] ||
    usage_error "--rss-band takes CONTAINER:MIN_BYTES:MAX_BYTES, got '$band'"
  lo="${band#*:}"
  lo="${lo%%:*}"
  hi="${band##*:}"
  [ "$lo" -le "$hi" ] || usage_error "--rss-band $band has its minimum above its maximum"
done
[[ "$folded_catalog_get_max_fraction" =~ ^(0(\.[0-9]+)?|\.[0-9]+|1(\.0+)?)$ ]] ||
  usage_error "--folded-catalog-get-max-fraction takes a decimal from 0 to 1, got '$folded_catalog_get_max_fraction'"
is_uint "$folded_catalog_get_floor" ||
  usage_error "--folded-catalog-get-floor takes a whole number, got '$folded_catalog_get_floor'"
if [ -n "$objects_band" ]; then
  [ "$diagnostic" -eq 0 ] ||
    usage_error "--diagnostic-prometheus-max-samples starts no Ravel, so there are no Ravel objects to count; it takes no --ravel-objects-band"
  [[ "$objects_band" =~ ^[0-9]+:[0-9]+$ ]] ||
    usage_error "--ravel-objects-band takes MIN:MAX, got '$objects_band'"
  [ "${objects_band%%:*}" -le "${objects_band##*:}" ] ||
    usage_error "--ravel-objects-band $objects_band has its minimum above its maximum"
fi
if [ "$diagnostic" -eq 1 ] && [ "$diag_max_samples" -eq 0 ]; then
  usage_error "--diagnostic-prometheus-max-samples must be at least 1"
fi

command -v python3 >/dev/null 2>&1 || {
  say "python3 is required"
  exit "$EXIT_STEP"
}

# --- refusals ----------------------------------------------------------------

ravel_image_kind=""
if [ -n "$ravel_image_id" ]; then
  ravel_image_kind="local-build"
  [ "$real_s3" -eq 0 ] ||
    refuse "--ravel-image-id with --real-s3-bucket-prefix: the real-S3 lane produces publishable figures, and a local build is never publishable"
  [[ "$ravel_image_id" =~ ^sha256:[0-9a-f]{64}$ ]] ||
    refuse "--ravel-image-id '$ravel_image_id' is not sha256:<64 hex>"
  [ "$profile" = "ci" ] ||
    refuse "--ravel-image-id with --profile $profile: a local build is for the nightly only (--profile ci); a comparable run needs a published --ravel-image REF@sha256:DIGEST"
elif [ -n "$ravel_image" ]; then
  ravel_image_kind="published"
fi
if [ "$ravel_image_kind" = "published" ] && ! [[ "$ravel_image" =~ @sha256:[0-9a-f]{64}$ ]]; then
  refuse "--ravel-image '$ravel_image' carries no @sha256: digest; a tag is a moving reference and the run could not say what it measured (a local build is named by --ravel-image-id sha256:ID instead)"
fi
if [ -n "$ravel_source_commit" ] && ! [[ "$ravel_source_commit" =~ ^[0-9a-f]{40}$ ]]; then
  refuse "--ravel-source-commit '$ravel_source_commit' is not a full 40-character commit id"
fi
if [ "$stage1" -eq 1 ]; then
  case "$profile" in
    ci | cardinality) ;;
    # The l1 arm alone carries the #3941 series-listing measurement to
    # history; the other lanes' figures are pre-registered on cardinality.
    history)
      [ "${MB_STAGE1_ARMS:-}" = "l1" ] && [ "$arm_control" -eq 0 ] ||
        refuse "MB_STAGE1=1 with --profile history and MB_STAGE1_ARMS='${MB_STAGE1_ARMS:-}'${control_image:+ and MB_CONTROL_IMAGE}: history runs the l1 arm alone (MB_STAGE1_ARMS=l1, no control arm)"
      ;;
    *) refuse "MB_STAGE1=1 with --profile ${profile}: the Stage 1 lanes run on cardinality (the pre-registered run) and ci (its rehearsal) only; history runs the l1 arm alone (MB_STAGE1_ARMS=l1)" ;;
  esac
fi
if [ "$arm_control" -eq 1 ]; then
  [[ "$control_image" =~ @sha256:[0-9a-f]{64}$ ]] ||
    refuse "MB_CONTROL_IMAGE '$control_image' carries no @sha256: digest; the control arm compares against one fixed build, and a tag could move under it"
  [[ "$control_source_commit" =~ ^[0-9a-f]{40}$ ]] ||
    refuse "MB_CONTROL_SOURCE_COMMIT '$control_source_commit' is not a full 40-character commit id"
fi
required_bins="metricsbench_ingest metricsbench_query metricsbench_report"
[ "$stage1" -eq 0 ] || required_bins="${required_bins} metricsbench_holders"
[ "$ravel_only" -eq 0 ] || required_bins="metricsbench_ingest"
# The read-only mode sends its HTTP statements with curl; its flight-sql
# statements run metricsbench_flight_sql, checked once the plan is read.
[ "$readback_kept" -eq 0 ] || required_bins=""
for bin in $required_bins; do
  [ -x "${bin_dir}/${bin}" ] || refuse "${bin_dir}/${bin} is missing or not executable"
done
for f in stamps.json report.json falsification.json ingest.json; do
  [ ! -e "${out_dir}/${f}" ] || refuse "${out_dir} already holds ${f} from an earlier run; pass a fresh --out-dir"
done
grid="$(py profile-grid "$WORKLOAD" "$profile")" ||
  refuse "the workload ${WORKLOAD} declares no profile '$profile'"
# Each HTTP row stops once its projected ingest wall time passes this ceiling
# (ADR-0927, 2026-10-28 amendment, decision 7), so a stalled receiver fails
# the run in minutes instead of holding the host for days.
case "$profile" in
  ci) max_ingest_secs=600 ;;
  cardinality) max_ingest_secs=14400 ;;
  history) max_ingest_secs=72000 ;;
  churn) max_ingest_secs=18000 ;;
  *) refuse "no ingest wall-time ceiling is set for profile '$profile'; add one to run.sh" ;;
esac
# Per-request timeout of every read-back query, the same for every engine.
# The read-back's first query lists every series of the profile, which on
# cardinality is 1,000,000 of them; the write timeout does not fit it.
case "$profile" in
  ci) readback_timeout_secs=30 ;;
  cardinality) readback_timeout_secs=900 ;;
  history) readback_timeout_secs=300 ;;
  churn) readback_timeout_secs=900 ;;
  *) refuse "no read-back timeout is set for profile '$profile'; add one to run.sh" ;;
esac
if [ "$diagnostic" -eq 1 ]; then
  # The falsification query only tests --query.max-samples on a profile whose
  # window the entry declares; elsewhere it loads a few samples, cannot reach
  # the limit, and a "success" would falsify nothing.
  entry_profiles="$(py corpus-entry-profiles "$CORPUS" "$FALSIFICATION_ENTRY")" ||
    refuse "the corpus has no entry ${FALSIFICATION_ENTRY}"
  # An empty list means every profile, as promql_corpus::CorpusEntry reads it.
  case " ${entry_profiles} " in
    "  ") ;;
    *" ${profile} "*) ;;
    *) refuse "--diagnostic-prometheus-max-samples sends ${FALSIFICATION_ENTRY}, which the corpus declares for '${entry_profiles}', not '${profile}'; on this profile it cannot reach the limit and falsifies nothing" ;;
  esac
fi
# The erasure arm's reference corpus is built hours into the run; a corpus
# it would refuse is refused here, before anything starts.
if [ "$arm_erasure" -eq 1 ]; then
  line="$(py stage1-erasure-corpus "$CORPUS" "${PYLIB_DIR}/erasure-corpus-check.json" "$STAGE1_ERASURE_LABEL" "$STAGE1_ERASURE_VALUE")" ||
    refuse "MB_STAGE1_ARMS=erasure: $line"
fi
interval_secs="${grid%% *}"
duration_secs="${grid##* }"
interval_ms=$((interval_secs * 1000))
# The resumed run reads the bucket and the ingest report an earlier run left,
# so every check on them runs here, before anything starts.
resume_source=""
if [ "$resume" -eq 1 ]; then
  [ "$real_s3" -eq 1 ] ||
    refuse "check real-s3 failed: --resume-l1-from resumes on the real-S3 bucket the source run left; give --real-s3-bucket-prefix and --real-s3-region"
  [ -n "$objects_band" ] ||
    refuse "check objects-band failed: --resume-l1-from checks the inherited L0 data objects against --ravel-objects-band; give one"
  resume_source="$(py resume-source "$resume_dir" "$profile" "${real_s3_prefix}-ravel" "$anchor_ms" "$ravel_image")" ||
    refuse "--resume-l1-from ${resume_dir}: ${resume_source:-resume-source could not read the source}"
  resume_dir="$(cd "$resume_dir" && pwd)"
fi
anchor_source="flag"
if [ "$resume" -eq 1 ] && [ -z "$anchor_ms" ]; then
  anchor_ms="$(printf '%s' "$resume_source" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["anchor_ms"])')"
  anchor_source="resumed: the anchor of ${resume_run}'s stamps.json"
elif [ -n "$anchor_ms" ]; then
  [ $((anchor_ms % interval_ms)) -eq 0 ] ||
    refuse "--anchor-ms $anchor_ms is not on profile '$profile''s ${interval_ms} ms scrape grid (remainder $((anchor_ms % interval_ms)))"
  [ "$readback_kept" -eq 0 ] || anchor_source="readback-source: the anchor_ms of ${readback_source}/stamps.json"
else
  # Ravel drops a sample older than its --max-ingest-lag (45d) and refuses
  # one more than 10m in the future, so the default window ends 10 minutes
  # before now, on the scrape grid. The stream digest then differs per run;
  # pass --anchor-ms to replay a fixed one.
  now_ms=$(($(date +%s) * 1000))
  anchor_ms=$(((now_ms - duration_secs * 1000 - 600000) / interval_ms * interval_ms))
  anchor_source="clock: the profile's window ending at least 10 minutes before the run started, on the scrape grid"
fi
# Every list is read, expanded and checked before anything starts: one that
# does not parse exits 64, one that cannot run here 65.
if [ "$readback_kept" -eq 1 ]; then
  rk_bucket="${real_s3_prefix}-ravel"
  rk_plan="${PYLIB_DIR}/readback-kept.plan.json"
  # The seed every query id is derived from (RKPY derive_query_id).
  if [ -n "${METRICSBENCH_QUERY_ID_SEED+set}" ]; then
    [[ "$METRICSBENCH_QUERY_ID_SEED" =~ ^[0-9a-f]{32}$ ]] ||
      refuse "METRICSBENCH_QUERY_ID_SEED '${METRICSBENCH_QUERY_ID_SEED}' is not 32 lowercase hex digits"
    rk_seed="$METRICSBENCH_QUERY_ID_SEED"
    rk_seed_source=METRICSBENCH_QUERY_ID_SEED
  else
    rk_seed="$(python3 -I -c 'import secrets; print(secrets.token_hex(16))')" ||
      refuse "the query id seed could not be drawn"
    rk_seed_source=random
  fi
  code=0
  line="$(rkpy plan "$rk_plan" "$readback_source" "$WORKLOAD" "$rk_bucket" "$collector" "$rk_seed" "${statement_files[@]}")" || code=$?
  case "$code" in
    0) ;;
    64) usage_error "$line" ;;
    *) refuse "${line:-the statement lists could not be read (exit ${code})}" ;;
  esac
  # Server b of the pair shape; its image is pinned like the main one.
  ravel_image_b="${RAVEL_IMAGE_B:-$ravel_image}"
  [[ "$ravel_image_b" =~ @sha256:[0-9a-f]{64}$ ]] ||
    refuse "RAVEL_IMAGE_B '${ravel_image_b}' carries no @sha256: digest"
  # A flight-sql statement runs through metricsbench_flight_sql against a
  # server that writes no query audit record.
  code=0
  rk_flight="$(rkpy has-flight "$rk_plan")" || code=$?
  [ "$code" -eq 0 ] || refuse "whether the plan holds a flight-sql statement could not be told (exit ${code})"
  if [ "$rk_flight" = 1 ]; then
    [ -f "${bin_dir}/metricsbench_flight_sql" ] && [ -x "${bin_dir}/metricsbench_flight_sql" ] ||
      refuse "${bin_dir}/metricsbench_flight_sql is missing or not executable; the flight-sql statements run through it. Build it at the run's pin with cargo build --release --locked -p ravel-bench --features flight-lane --bin metricsbench_flight_sql"
    code=0
    line="$(rkpy audit-off "${here}/ravel.yml")" || code=$?
    [ "$code" -eq 0 ] || refuse "${line:-the --audit-mode of the ravel-server command could not be read (exit ${code})}"
  fi
fi

host_arch="$(uname -m)"
if [ "$diagnostic" -eq 0 ] && [ "$real_s3" -eq 0 ]; then
  # The binary runs inside the engine's Linux containers, so the engine's arch
  # picks the asset, not the host's (macOS reports arm64 for linux/aarch64).
  engine_arch="$("$DOCKER" version --format '{{.Server.Arch}}' 2>/dev/null)" || engine_arch=""
  if [ -n "$engine_arch" ]; then
    engine_arch_source="docker version (Server.Arch)"
  else
    engine_arch="$host_arch"
    engine_arch_source="uname -m (the Docker engine did not answer docker version)"
  fi
  case "$engine_arch" in
    amd64 | x86_64) s3s_fs_arch="x86_64" ;;
    arm64 | aarch64) s3s_fs_arch="aarch64" ;;
    *) refuse "no s3s-fs release asset is pinned for engine arch '$engine_arch' (from ${engine_arch_source}); only amd64/x86_64 and arm64/aarch64 are" ;;
  esac
  case "$s3s_fs_arch" in
    x86_64) s3s_fs_sha256="$S3S_FS_SHA256_X86_64" ;;
    aarch64) s3s_fs_sha256="$S3S_FS_SHA256_AARCH64" ;;
  esac
  s3s_fs_asset="s3s-fs-linux-${s3s_fs_arch}"
  # macOS ships shasum, not sha256sum.
  if command -v sha256sum >/dev/null 2>&1; then
    sha256_cmd=(sha256sum)
  elif command -v shasum >/dev/null 2>&1; then
    sha256_cmd=(shasum -a 256)
  else
    refuse "neither sha256sum nor shasum is on PATH; the s3s-fs binary cannot be checked against its pin"
  fi
fi

if [ "$ravel_image_kind" = "local-build" ]; then
  local_id="$("$DOCKER" image inspect "$ravel_image" 2>/dev/null | py image-inspect-local "$ravel_image" "$ravel_image_id")" ||
    refuse "docker image inspect $ravel_image does not report Id $ravel_image_id (got: ${local_id:-no such image}); the tag no longer names the build the run was given"
fi

if [ "$diagnostic" -eq 1 ]; then
  compose_files=(-f "${here}/docker-compose.yml" -f "${out_dir}/prometheus-max-samples.override.yml")
else
  compose_files=(-f "${here}/docker-compose.yml" -f "${here}/ravel.yml")
  if [ "$real_s3" -eq 1 ]; then
    compose_files+=(-f "${here}/real-s3.yml")
    export METRICSBENCH_S3_BUCKET_PREFIX="$real_s3_prefix" METRICSBENCH_S3_REGION="$real_s3_region"
  fi
fi
# The buckets real-s3.yml's createbuckets checks, as suffixes after the
# prefix. Unset, it checks all four; the Ravel-only shape starts no Mimir, so
# it checks the Ravel bucket alone.
if [ "$real_s3" -eq 1 ] && [ "$ravel_only" -eq 1 ]; then
  real_s3_bucket_suffixes="ravel"
  export METRICSBENCH_S3_BUCKET_SUFFIXES="$real_s3_bucket_suffixes"
else
  real_s3_bucket_suffixes="ravel mimir-blocks mimir-ruler mimir-alertmanager"
  unset METRICSBENCH_S3_BUCKET_SUFFIXES
fi
# compose interpolates ravel.yml on every command, `ps` and `down` included.
export RAVEL_IMAGE="${ravel_image:-unset-diagnostic-run-starts-no-ravel}"
# The same for docker-compose.yml's S3S_FS_BIN, which fetch-s3s-fs replaces
# with the verified binary before `up`; this path is never started.
export S3S_FS_BIN="/nonexistent/s3s-fs-not-fetched"
# ravel.yml appends this to ravel-server's entrypoint; under MB_STAGE1 step
# stage1-flags sets it to STAGE1_UP_FLAGS before up, and the Stage 1 steps
# replace it with STAGE1_UNROUTED_FLAGS, then STAGE1_ROUTED_FLAGS.
export RAVEL_SERVER_EXTRA_FLAGS=""
if [ "$readback_kept" -eq 1 ]; then
  # The overlay writes the caller's allowed flags into each query process's
  # command, replacing the value where ravel.yml already carries the flag, so
  # the entrypoint appends nothing.
  export RAVEL_SERVER_B_EXTRA_FLAGS=""
  if [ "$collector" -eq 1 ]; then
    compose_files+=(-f "${here}/collector.yml")
    export MB_COLLECTOR_IMAGE="${COLLECTOR_IMAGE_TAG}@${COLLECTOR_IMAGE_DIGEST}"
    MB_COLLECTOR_USER="$(id -u):$(id -g)"
    export MB_COLLECTOR_USER
  fi
fi

compose() {
  "$DOCKER" compose "${compose_files[@]}" "$@"
}

leftover_containers="$("$DOCKER" compose -f "${here}/docker-compose.yml" -f "${here}/ravel.yml" ps -a -q 2>/dev/null)"
[ -z "$leftover_containers" ] ||
  refuse "compose project '$PROJECT' already has containers; tear it down with docker compose -f docker-compose.yml -f ravel.yml down -v"
leftover_volumes="$("$DOCKER" volume ls -q --filter "label=com.docker.compose.project=${PROJECT}" 2>/dev/null)"
[ -z "$leftover_volumes" ] ||
  refuse "compose project '$PROJECT' left volumes (${leftover_volumes//$'\n'/ }); an earlier run's data would be measured. Remove them with docker volume rm"

# --- stamps ------------------------------------------------------------------

mkdir -p "$out_dir" || refuse "cannot create --out-dir $out_dir"
out_dir="$(cd "$out_dir" && pwd)"
bin_dir="$(cd "$bin_dir" && pwd)"
STAMPS="${out_dir}/stamps.json"
if [ "$readback_kept" -eq 1 ]; then
  # collector.yml's file exporter writes here; compose reads it on every
  # command, so it is set before the first.
  export MB_COLLECTOR_OUT_DIR="${out_dir}/collector"
  cp "$rk_plan" "${out_dir}/readback-kept.plan.json" || refuse "cannot write ${out_dir}/readback-kept.plan.json"
  rk_plan="${out_dir}/readback-kept.plan.json"
fi

instance_type() {
  # The IMDS session token and the answer stay outside the out-dir, which a
  # caller may upload as an artifact.
  local token="" code scratch
  scratch="$(mktemp -d)" || { echo "unknown"; return 0; }
  code="$(curl -sS --max-time 2 -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' \
    -o "${scratch}/token" -w '%{http_code}' "${IMDS}/latest/api/token" 2>/dev/null)" || code=""
  if [ "$code" = "200" ]; then
    token="$(cat "${scratch}/token")"
  fi
  if [ -n "$token" ]; then
    code="$(curl -sS --max-time 2 -H "X-aws-ec2-metadata-token: ${token}" \
      -o "${scratch}/type" -w '%{http_code}' "${IMDS}/latest/meta-data/instance-type" 2>/dev/null)" || code=""
    if [ "$code" = "200" ] && [ -s "${scratch}/type" ]; then
      cat "${scratch}/type"
      rm -rf "$scratch"
      return 0
    fi
  fi
  rm -rf "$scratch"
  echo "unknown"
}

git_head() {
  git -C "$1" rev-parse HEAD 2>/dev/null || echo "unavailable: $1 is not inside a git checkout"
}

host_instance_type="$(instance_type)"
printf '{}\n' >"$STAMPS" || refuse "cannot write $STAMPS"
stamp_str schema "metricsbench-run-stamps/1"
stamp_str status running
stamp_set diagnostic "$([ "$diagnostic" -eq 1 ] && echo true || echo false)"
stamp_str profile "$profile"
stamp_str corpus "$CORPUS"
stamp_set anchor_ms "$anchor_ms"
stamp_str anchor_source "$anchor_source"
stamp_str started_at "$(utc_now)"
stamp_set ended_at null
stamp_str ravel_image.kind "${ravel_image_kind:-not given: diagnostic run}"
stamp_str ravel_image.reference "${ravel_image:-not given: diagnostic run}"
if [ "$ravel_image_kind" = "local-build" ]; then
  stamp_str ravel_image.image_id "$ravel_image_id"
fi
stamp_set ravel_image.resolved null
stamp_str ravel_source_commit "${ravel_source_commit:-not given: diagnostic run}"
stamp_str harness_commit "$(git_head "$bin_dir")"
stamp_str run_script_commit "$(git_head "$here")"
stamp_str bin_dir "$bin_dir"
if [ "$real_s3" -eq 1 ]; then
  stamp_str store_kind s3
else
  stamp_str store_kind s3s-fs
fi
stamp_str instance_type "$host_instance_type"
stamp_str host.arch "$host_arch"
stamp_str host.kernel "$(uname -sr)"
stamp_str passes "${passes:-default}"
stamp_str reps_per_pass "${reps:-default}"
stamp_set rss_bands "$(printf '%s\n' ${bands[@]+"${bands[@]}"} | python3 -I -c 'import json,sys; print(json.dumps([l.strip() for l in sys.stdin if l.strip()]))')"
if [ "$diagnostic" -eq 1 ]; then
  stamp_set prometheus_query_max_samples "$diag_max_samples"
fi
stamp_set comparator_images null
stamp_set ravel_catalog_fold null
stamp_set mimir_readiness null
stamp_set ravel_catalog_fold_writers_stopped null
stamp_set key_index_leaves_flag null
stamp_set ravel_restart null
stamp_set readback_folded null
stamp_set ravel_objects null
stamp_set object_store null
stamp_set in_process_row null
stamp_set query_scrapes null
stamp_set object_spans null
stamp_set cold_ravel_diagnostic null
if [ "$stage1" -eq 1 ]; then
  stamp_set stage1.enabled true
  # Set by step stage1-flags, which reads each binary's --help.
  stamp_set stage1.label_index_flags null
  stamp_set stage1.server_flags_up null
  stamp_set stage1.server_flags_unrouted null
  stamp_set stage1.server_flags_routed null
  [ "$series_index" -eq 0 ] || stamp_set stage1.series_index null
  if [ "$arm_control" -eq 1 ]; then
    stamp_set stage1.server_flags_control null
  else
    stamp_str stage1.server_flags_control "skipped: arm off ($(stage1_arm_switch control))"
  fi
  for key in $STAGE1_KEYS; do
    stamp_set "stage1.${key}" null
  done
  stamp_set stage1.arms "{\"control\": $(json_bool "$arm_control"), \"extra_hour\": $(json_bool "$arm_extra_hour"), \"l1\": $(json_bool "$arm_l1"), \"erasure\": $(json_bool "$arm_erasure")}"
  for arm in $STAGE1_ARMS; do
    for key in $(stage1_arm_keys "$arm"); do
      if stage1_arm_on "$arm"; then
        stamp_set "stage1.${key}" null
      else
        stamp_str "stage1.${key}" "skipped: arm off ($(stage1_arm_switch "$arm"))"
      fi
    done
  done
  [ "$arm_l1" -eq 0 ] || stamp_str stage1.l1_max_part_bytes "${l1_max_part_bytes:-default}"
else
  stamp_set stage1.enabled false
fi
if [ "$ravel_only" -eq 1 ]; then
  stamp_set ravel_only.enabled true
  stamp_str comparability non-comparable
  if [ "$resume" -eq 1 ]; then
    stamp_str comparability_reason "Ravel-only diagnostic, L0 state inherited from ${resume_run} on ${real_s3_prefix}-ravel"
  else
    stamp_str comparability_reason "Ravel-only diagnostic"
  fi
  if [ "$real_s3" -eq 1 ]; then
    stamp_set ravel_only.store "$(python3 -I -c 'import json,sys; print(json.dumps({"lane":"real-s3","bucket":sys.argv[1]+"-ravel","region":sys.argv[2],"endpoint":"regional AWS endpoint"}))' \
      "$real_s3_prefix" "$real_s3_region")"
  else
    stamp_set ravel_only.store '{"lane": "portable", "bucket": "ravel-metricsbench", "region": null, "endpoint": "http://s3s:9000"}'
  fi
  stamp_set ravel_only.ingest_readback null
  for key in l0 l1; do
    stamp_set "ravel_only.${key}" '{"catalog": null, "objects": null, "catalog_objects": null, "readback": null, "series_query_ms": null, "verdict": null}'
  done
  stamp_set ravel_only.differences null
  if [ "$resume" -eq 1 ]; then
    stamp_set ravel_only.resume "$(printf '%s' "$resume_source" | python3 -I -c '
import json, sys
src = json.load(sys.stdin)
run, d, bucket, anchor_source = sys.argv[1:5]
print(json.dumps({
    "source_run": run, "source_dir": d, "bucket": bucket,
    "source_stamps_sha256": src["source_stamps_sha256"], "source_ingest_sha256": src["source_ingest_sha256"],
    "source_ravel_image": src["source_ravel_image"], "source_ravel_source_commit": src["source_ravel_source_commit"],
    "ravel_image": src["ravel_image"], "same_image": src["same_image"],
    "anchor_ms": src["anchor_ms"], "anchor_source": anchor_source, "ingest_end_hour": src["ingest_end_hour"],
    "source_l0": src["source_l0"],
    "verify": {"objects": None, "head_identity": None, "fold_postings_built": None, "fold_watermark": None,
               "head_covers_ingest": None, "inherited_l1_objects": None, "failed_check": None,
               "basis": "postings are checked through head_identity (the inherited HEAD is the one the source inspected after its stage1-l0-fold) plus fold_postings_built and fold_watermark (that fold built postings, at that HEAD'"'"'s watermark)"},
}))' "$resume_run" "$resume_dir" "${real_s3_prefix}-ravel" "$anchor_source")"
    for key in l0_fold l0_restart; do
      stamp_set "stage1.${key}" "$(printf '%s' "$resume_source" | python3 -I -c 'import json,sys; print(json.dumps(json.load(sys.stdin)[sys.argv[1]]))' "$key")"
    done
  fi
fi
if [ "$readback_kept" -eq 1 ]; then
  stamp_str comparability non-comparable
  stamp_str comparability_reason "read-only query lists over the bucket ${readback_source} kept"
  rk_stamp_code=0
  python3 -I -c '
import json, sys
plan_path, bucket, region, source, collector, image_tag, digest, digest_source, image_b, extra, extra_b, seed_source = sys.argv[1:13]
plan = json.load(open(plan_path))
qid = plan["query_id"]
print(json.dumps({
    "enabled": True, "bucket": bucket, "region": region, "endpoint": "regional AWS endpoint",
    "source": plan["source"], "files": plan["files"], "plan": "readback-kept.plan.json",
    "image_b": image_b, "server_extra_flags": extra, "server_b_extra_flags": extra_b,
    "collector": {"enabled": collector == "1", "image_tag": image_tag,
                  "image_digest": digest if collector == "1" else None, "digest_source": digest_source},
    "readonly": {"before": None, "after": None, "listing": {"before": None, "after": None},
                 "head_before": None, "head_after": None, "verdict": None, "failures": None,
                 "exceptions": {"sys_query_workers": None,
                                "query_audit": "none written: ravel.yml passes --audit-mode off to every query process, "
                                               "and the Flight SQL path writes no other object"}},
    "lists": {l["label"]: {"shape": l["shape"], "services": l["services"], "server_deadline_s": l["server_deadline_s"],
                           "collector": l["collector"], "uninstrumented": l["uninstrumented"],
                           "server_b_read_permits": l["server_b_read_permits"],
                           "statements": len(l["statements"]), "results": None}
              for l in plan["lists"]},
    "probe_check": None, "void_lists": [], "tls": None, "memory_sample_interval_s": None,
    "query_id": {"seed": qid["seed"], "seed_source": seed_source, "derivation": qid["derivation"],
                 "kinds": qid["kinds"]},
    "diagnostics": None,
}))' "$rk_plan" "$rk_bucket" "$real_s3_region" "$readback_source" "$collector" "$COLLECTOR_IMAGE_TAG" \
    "$COLLECTOR_IMAGE_DIGEST" "$COLLECTOR_IMAGE_DIGEST_SOURCE" "$ravel_image_b" "$caller_extra_flags" "$caller_b_extra_flags" \
    "$rk_seed_source" >"${PYLIB_DIR}/readback-kept.stamp.json" || rk_stamp_code=$?
  [ "$rk_stamp_code" -ne 0 ] || stamp_stdin readback_kept <"${PYLIB_DIR}/readback-kept.stamp.json" || rk_stamp_code=$?
  [ "$rk_stamp_code" -eq 0 ] || refuse "cannot stamp readback_kept"
  if [ "$rk_flight" = 1 ]; then
    python3 -I -c '
import hashlib, json, sys
with open(sys.argv[1], "rb") as f:
    digest = hashlib.sha256(f.read()).hexdigest()
print(json.dumps({"bin": sys.argv[1], "sha256": digest, "endpoint": sys.argv[2], "audit_mode": "off"}))' \
      "${bin_dir}/metricsbench_flight_sql" "$RK_FLIGHT_ENDPOINT" >"${PYLIB_DIR}/readback-kept.flight.json" || rk_stamp_code=$?
    [ "$rk_stamp_code" -ne 0 ] || stamp_stdin readback_kept.flight_sql <"${PYLIB_DIR}/readback-kept.flight.json" || rk_stamp_code=$?
    [ "$rk_stamp_code" -eq 0 ] || refuse "cannot stamp readback_kept.flight_sql"
  fi
fi
stamp_set steps_completed '[]'
stamp_set failed_after_ingest '[]'
stamp_set deferred_failures '[]'
stamp_set failed_step null
stamp_set exit_code null
stamp_set teardown null

# --- teardown ----------------------------------------------------------------

STACK_UP=0
# The read-only mode's fanout key and TLS directory, outside the out-dir and
# removed on exit; the query services the current list started; the time it
# started them, for the per-service logs.
RK_TLS_DIR=""
RK_SERVICES=""
RK_LIST_LABEL=""
RK_LIST_SINCE=""
# Set once readonly-before completed and once readonly-after started: from
# the first on, on_exit runs readonly-after if the run has not.
RK_BEFORE_DONE=0
RK_AFTER_RAN=0
RK_FINAL_CODE=0
# When readonly-before started, in epoch seconds: a droppable list's time
# limit counts from here.
RK_BEFORE_AT=0
# Set while a resumed run checks what it inherited: the
# ravel_only.resume.verify check a failed step stamps as failed_check.
RESUME_VERIFY_CHECK=""
# Set by folded_readback: why its steps were skipped, or that they ran.
FOLDED_SKIPPED=""
FOLDED_RAN=0
SAMPLER_PID=""
MEMORY_DONE=0
FAILED_STEP=""
FAILED_MESSAGE=""
# Set by run_ingest in a full run whose ingest verification failed (a row's
# read-back failed or a row stalled): the run goes on to query as a
# diagnostic and exits 70 naming ingest at the end.
INGEST_FAILED=0
INGEST_FAILURE=""
# The wall-clock hour the main ingest ended in: the newest ingest hour a
# Stage 1 compaction waits to see sealed.
INGEST_END_HOUR=0
STAGE1_LAST_INGEST_HOUR=0
# The ingest report the Ravel-only read-backs replay: this run's, or in a
# resumed run the source run's.
RAVEL_ONLY_INGEST_REPORT="${out_dir}/ingest.json"
[ "$resume" -eq 0 ] || RAVEL_ONLY_INGEST_REPORT="${resume_dir}/ingest.json"
# The sha256 of the HEADs stage1_steps saves for the extra-hour arm.
STAGE1_LEAFLESS_HEAD=""
STAGE1_ROUTED_HEAD=""
CONTINUE_AFTER_FAILED_VERIFICATION=0
# Set by memory_step --defer in a full run whose memory step failed: the
# folded steps still run, and the run exits for the memory failure after them.
MEMORY_FAILED=0
MEMORY_FAILURE=""
# The ingest hour (Unix seconds / 3600, the catalog's hour bucket) in which
# the ingest step ended; the fold must have folded through it.
INGEST_END_HOUR=""

# project_ids [-a]: the compose project's container ids by label, whichever
# overlay started them (the read-only mode's workers included).
project_ids() {
  "$DOCKER" ps -q "$@" --filter "label=com.docker.compose.project=${PROJECT}" 2>/dev/null
}

sample_once() {
  local ids ts
  if [ "$readback_kept" -eq 1 ]; then
    ids="$(project_ids)" || return 0
  else
    ids="$(compose ps -q 2>/dev/null)" || return 0
  fi
  [ -n "$ids" ] || return 0
  ts="$(utc_now)"
  # shellcheck disable=SC2086 # one container id per word
  "$DOCKER" stats --no-stream --format '{{json .}}' $ids 2>/dev/null |
    py mem-parse "$ts" >>"${out_dir}/memory.jsonl"
}

sampler_loop() {
  trap - EXIT
  while [ ! -e "${out_dir}/.sampler-stop" ]; do
    sample_once
    sleep "$SAMPLE_INTERVAL"
  done
}

stop_sampler() {
  [ -n "$SAMPLER_PID" ] || return 0
  : >"${out_dir}/.sampler-stop"
  wait "$SAMPLER_PID" 2>/dev/null
  SAMPLER_PID=""
  rm -f "${out_dir}/.sampler-stop"
  sample_once
}

# memory_summary: stop the sampler, inspect every compose container, write
# memory-summary.json and each violation's line to memory-verdict.txt. It runs
# in the main shell, never in $(...), so the sampler state it clears sticks.
# Returns 3 on a band violation or an OOM kill.
memory_summary() {
  local ids code=0
  stop_sampler
  MEMORY_DONE=1
  if [ "$readback_kept" -eq 1 ]; then
    ids="$(project_ids -a)"
  else
    ids="$(compose ps -a -q 2>/dev/null)"
  fi
  if [ -n "$ids" ]; then
    # shellcheck disable=SC2086 # one container id per word
    "$DOCKER" inspect $ids >"${out_dir}/containers-inspect.json" 2>/dev/null ||
      printf '[]\n' >"${out_dir}/containers-inspect.json"
  else
    printf '[]\n' >"${out_dir}/containers-inspect.json"
  fi
  local kept=()
  [ "$readback_kept" -eq 0 ] || kept=(--readback-kept "${rk_plan:-}" "${out_dir}/containers")
  py summary "${out_dir}/memory.jsonl" "${out_dir}/containers-inspect.json" \
    "${out_dir}/memory-summary.json" "$SAMPLE_INTERVAL" ${kept[@]+"${kept[@]}"} ${bands[@]+"${bands[@]}"} \
    >"${out_dir}/memory-verdict.txt" || code=$?
  return "$code"
}

on_exit() {
  local code=$? down_code=0
  trap - EXIT
  if [ "$readback_kept" -eq 1 ]; then
    # The after-check and the teardown finish once started.
    trap '' INT TERM
    if [ "$RK_BEFORE_DONE" -eq 1 ] && [ "$RK_AFTER_RAN" -eq 0 ]; then
      rk_final_check "$code"
      code="$RK_FINAL_CODE"
    fi
  fi
  if [ "$STACK_UP" -eq 1 ]; then
    if [ "$MEMORY_DONE" -eq 0 ] && [ -n "$SAMPLER_PID" ]; then
      # Best effort on a failed run: the summary is evidence, the exit code
      # stays the failed step's.
      memory_summary >/dev/null 2>&1
    fi
    stop_sampler
    [ "$readback_kept" -eq 0 ] || [ "$code" -eq 0 ] || rk_service_logs "failure"
    compose logs --no-color >"${out_dir}/compose.log" 2>&1
    if [ "$keep" -eq 1 ]; then
      stamp_str teardown "kept (--keep)"
      say "--keep: the stack is still up"
    else
      compose down -v >"${out_dir}/compose-down.log" 2>&1 || down_code=$?
      if [ "$down_code" -eq 0 ]; then
        stamp_str teardown "docker compose down -v"
      else
        stamp_str teardown "docker compose down -v failed (exit ${down_code}), see compose-down.log"
        say "teardown failed (exit ${down_code}); see ${out_dir}/compose-down.log"
        if [ "$code" -eq 0 ]; then
          FAILED_STEP="teardown"
          code="$EXIT_STEP"
        fi
      fi
    fi
  else
    stamp_str teardown "nothing to tear down"
  fi
  [ -z "$STAGE1_KEY_FILE" ] || rm -f "$STAGE1_KEY_FILE"
  if [ -n "$RK_TLS_DIR" ]; then
    rm -rf "$RK_TLS_DIR"
    stamp_str readback_kept.tls.removed "$(utc_now)"
  fi
  [ -z "$FAILED_STEP" ] || stamp_str failed_step "$FAILED_STEP"
  stamp_set exit_code "$code"
  stamp_str ended_at "$(utc_now)"
  if [ "$code" -eq 0 ]; then
    stamp_str status passed
  else
    stamp_str status failed
  fi
  rm -rf "$PYLIB_DIR"
  exit "$code"
}
trap on_exit EXIT
if [ "$readback_kept" -eq 1 ]; then
  # An interrupted read-only run still reaches on_exit's readonly-after.
  trap 'exit 130' INT
  trap 'exit 143' TERM
fi

fail_step() {
  local also=""
  [ "$MEMORY_FAILED" -eq 0 ] || also="; step memory had failed before it: ${MEMORY_FAILURE}"
  if [ "$INGEST_FAILED" -eq 1 ]; then
    say "step $1 failed: ${*:2}${also}"
    py append "$STAMPS" failed_after_ingest "$1"
    fail_after_ingest
  fi
  FAILED_STEP="$1"
  shift
  FAILED_MESSAGE="$*"
  if [ -n "$RESUME_VERIFY_CHECK" ]; then
    stamp_str ravel_only.resume.verify.failed_check "$RESUME_VERIFY_CHECK"
    stamp_str "ravel_only.resume.verify.${RESUME_VERIFY_CHECK}" "failed: $*"
    say "step $FAILED_STEP failed: check ravel_only.resume.verify.${RESUME_VERIFY_CHECK} failed: $*"
    exit "$EXIT_STEP"
  fi
  say "step $FAILED_STEP failed: $*${also}"
  exit "$EXIT_STEP"
}

# fail_after_ingest: end a run whose ingest verification failed. The exit
# code and failed_step name ingest whatever later step failed or passed;
# failed_after_ingest lists the later ones that failed.
fail_after_ingest() {
  FAILED_STEP="ingest"
  if [ -s "${out_dir}/report.json" ]; then
    say "step ingest failed: ${INGEST_FAILURE}; the run went on as a diagnostic, report.json is not a result"
  else
    say "step ingest failed: ${INGEST_FAILURE}; the run went on as a diagnostic and wrote no report.json"
  fi
  exit "$EXIT_STEP"
}

step_done() {
  py append "$STAMPS" steps_completed "$1"
  say "step $1 done"
}

# show_log FILE: the last lines of a step's log on stderr, so the failure is
# readable without opening the out-dir.
show_log() {
  [ -s "$1" ] || return 0
  echo "--- last lines of $1 ---" >&2
  tail -n 20 "$1" >&2
}

# --- steps -------------------------------------------------------------------

wait_ready() {
  local name="$1" url="$2" step="${3:-ready}" i code
  for ((i = 1; i <= READY_TRIES; i++)); do
    code="$(curl -sS --max-time 5 -o /dev/null -w '%{http_code}' "$url" 2>/dev/null)" || code=""
    if [ "$code" = "200" ]; then
      return 0
    fi
    sleep "$READY_INTERVAL"
  done
  fail_step "$step" "$name did not answer 200 on $url after $READY_TRIES tries ${READY_INTERVAL}s apart (last status '${code}')"
}

check_one_shot() {
  local service="$1" id state
  id="$(compose ps -a -q "$service" 2>/dev/null)"
  [ -n "$id" ] || fail_step qualify "no container for the one-shot $service"
  state="$("$DOCKER" inspect "$id" 2>/dev/null | py one-shot-exit)" ||
    fail_step qualify "docker inspect of $service failed"
  [ "$state" = "exited 0" ] || fail_step qualify "$service did not exit 0 (state: $state)"
}

start_sampler() {
  rm -f "${out_dir}/.sampler-stop"
  : >>"${out_dir}/memory.jsonl"
  sampler_loop &
  SAMPLER_PID=$!
  step_done sampler
}

run_ingest() {
  local code=0
  "${bin_dir}/metricsbench_ingest" "$@" >"${out_dir}/ingest.json" 2>"${out_dir}/ingest.log" || code=$?
  INGEST_END_HOUR=$(($(date -u +%s) / 3600))
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/ingest.log"
    local failed=""
    if [ "$CONTINUE_AFTER_FAILED_VERIFICATION" -eq 1 ] &&
      failed="$(py ingest-verification-failed "${out_dir}/ingest.json")"; then
      INGEST_FAILED=1
      INGEST_FAILURE="metricsbench_ingest exited $code: ${failed}"
      FAILED_STEP="ingest"
      stamp_str failed_step ingest
      say "step ingest failed: ${INGEST_FAILURE}; going on to query as a diagnostic"
      return 0
    fi
    fail_step ingest "metricsbench_ingest exited $code; see ${out_dir}/ingest.log"
  fi
  step_done ingest
}

# memory_step [--defer]: with --defer a failure is listed in deferred_failures
# and the run goes on; end_deferred_memory exits for it later.
memory_step() {
  local code=0 verdict
  memory_summary || code=$?
  if [ "$code" -ne 0 ]; then
    verdict="$(cat "${out_dir}/memory-verdict.txt" 2>/dev/null)"
    verdict="${verdict//$'\n'/; }"
    if [ "${1:-}" = "--defer" ]; then
      say "step memory failed: ${verdict}; going on to the folded steps first"
      py append "$STAMPS" deferred_failures memory
      MEMORY_FAILED=1
      MEMORY_FAILURE="$verdict"
      return 0
    fi
    say "step memory failed: ${verdict}"
    if [ "$INGEST_FAILED" -eq 1 ]; then
      py append "$STAMPS" failed_after_ingest memory
      fail_after_ingest
    fi
    FAILED_STEP="memory"
    exit "$EXIT_MEMORY"
  fi
  step_done memory
}

# end_deferred_memory: after the folded steps, end a run whose memory step
# failed the way memory_step would have.
end_deferred_memory() {
  [ "$MEMORY_FAILED" -eq 1 ] || return 0
  say "step memory failed: ${MEMORY_FAILURE}; the folded steps ran after it"
  if [ "$INGEST_FAILED" -eq 1 ]; then
    py append "$STAMPS" failed_after_ingest memory
    fail_after_ingest
  fi
  FAILED_STEP="memory"
  exit "$EXIT_MEMORY"
}

# fold_field KEY: KEY's value in <out>/fold.out, which must carry it exactly
# once.
fold_field() {
  local n
  n="$(grep -c "^[[:space:]]*$1[[:space:]]*:" "${out_dir}/fold.out" 2>/dev/null)"
  [ "$n" = 1 ] || { say "fold.out carries $1 ${n:-0} times, not once"; return 1; }
  sed -n "s/^[[:space:]]*$1[[:space:]]*:[[:space:]]*//p" "${out_dir}/fold.out"
}

# KEY_INDEX_LEAVES_OFF: the flag that keeps ravel-cli catalog fold from
# building key-index leaves on the main image, set by fold_flags_step:
# --no-key-index-leaves on a binary that builds them by default, empty on one
# that builds them only when asked.
KEY_INDEX_LEAVES_OFF=""

# fold_flags_step: step fold-flags, before up. The main image's ravel-cli
# catalog fold --help read with no network into <out>/fold-flags.help.txt;
# KEY_INDEX_LEAVES_OFF set to --no-key-index-leaves when that text lists it on
# an option line (clap indents those by at most six spaces and their
# descriptions by more), empty otherwise, and stamped as
# key_index_leaves_flag. Only the opt-out decides: a binary built after issue
# #4200 lists both --key-index-leaves and --no-key-index-leaves.
fold_flags_step() {
  local file="${out_dir}/fold-flags.help.txt" log="${out_dir}/fold-flags.help.log" code=0 has_in=0 has_out=0
  local option='^ {0,6}(-[[:alnum:]], )?'
  local probe=("$DOCKER" run --rm --network none --entrypoint /usr/local/bin/ravel-cli "$ravel_image" catalog fold --help)
  "${probe[@]}" >"$file" 2>"$log" || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "$log"
    stamp_str key_index_leaves_flag "failed: docker run --rm --network none --entrypoint /usr/local/bin/ravel-cli ${ravel_image} catalog fold --help exited ${code}"
    fail_step fold-flags "docker run --rm --network none --entrypoint /usr/local/bin/ravel-cli ${ravel_image} catalog fold --help exited ${code}; see ${log}"
  fi
  if grep -Eq -- "${option}--key-index-leaves([ =]|\$)" "$file"; then has_in=1; fi
  if grep -Eq -- "${option}--no-key-index-leaves([ =]|\$)" "$file"; then has_out=1; fi
  KEY_INDEX_LEAVES_OFF=""
  [ "$has_out" -eq 0 ] || KEY_INDEX_LEAVES_OFF="--no-key-index-leaves"
  stamp_set key_index_leaves_flag "$(python3 -I -c '
import json, sys
image, flag, has_in, has_out = sys.argv[1:5]
print(json.dumps({
    "flag": flag,
    "spelling": "opt-out" if flag else "opt-in",
    "lists": [f for f, has in (("--key-index-leaves", has_in), ("--no-key-index-leaves", has_out)) if has == "1"],
    "image": image,
    "command": "ravel-cli catalog fold --help",
    "help": "fold-flags.help.txt",
    "folds": ["fold", "stage1-fold", "stage1-extra-hour-fold-off"],
    "method": "the main image'"'"'s ravel-cli run with docker run --rm --network none --entrypoint /usr/local/bin/ravel-cli IMAGE catalog fold --help; flag is --no-key-index-leaves when an option line of that text lists it (an image built after issue #4200, which builds key-index leaves unless told not to), empty otherwise (built before it: no leaf unless asked); the folds named in folds, each meant to build no leaf, pass it, and the folds that pass --key-index-leaves or --rebuild-key-index are unchanged",
}))' "$ravel_image" "$KEY_INDEX_LEAVES_OFF" "$has_in" "$has_out")"
  say "fold-flags: leaf-off flag ${KEY_INDEX_LEAVES_OFF:-<none>}"
}

fold_step() {
  local code=0 seal watermark entries buckets no_op n leaves precondition="met"
  compose run --rm --no-deps -T ravel-qualify \
    --store s3 --tenant-hash-unkeyed catalog fold \
    --tenant "$RAVEL_TENANT" --shards "$RAVEL_SHARDS" --signal metrics --writers-stopped \
    ${KEY_INDEX_LEAVES_OFF:+"$KEY_INDEX_LEAVES_OFF"} \
    >"${out_dir}/fold.out" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/fold.out"
    fail_step fold "ravel-cli catalog fold exited $code; see ${out_dir}/fold.out"
  fi
  seal="$(fold_field seal_through_hour)" || fail_step fold "no single seal_through_hour in fold.out"
  watermark="$(fold_field watermark_hour)" || fail_step fold "no single watermark_hour in fold.out"
  entries="$(fold_field entry_count)" || fail_step fold "no single entry_count in fold.out"
  buckets="$(fold_field buckets_folded)" || fail_step fold "no single buckets_folded in fold.out"
  no_op="$(fold_field no_op)" || no_op=""
  # A report with no key_index_leaves_written line comes from a ravel-cli
  # built before key-index leaves, whose fold builds none.
  n="$(grep -c "^[[:space:]]*key_index_leaves_written[[:space:]]*:" "${out_dir}/fold.out" 2>/dev/null)" || true
  if [ "${n:-0}" = 0 ]; then
    leaves="absent: fold.out carries no key_index_leaves_written line, so this ravel-cli predates key-index leaves and its fold builds none"
  else
    leaves="$(fold_field key_index_leaves_written)" || fail_step fold "no single key_index_leaves_written in fold.out"
  fi
  if [ "${n:-0}" != 0 ] && [ "$leaves" != 0 ]; then
    precondition="fold wrote key-index leaves: key_index_leaves_written=${leaves}, want 0, with the leaf-off flag (key_index_leaves_flag.flag) ${KEY_INDEX_LEAVES_OFF:-empty}"
  elif ! [[ "$seal" =~ ^Some\(([0-9]+)\)$ ]]; then
    precondition="fold sealed nothing: seal_through_hour=$seal"
  elif ! [[ "$watermark" =~ ^Some\(([0-9]+)\)$ ]] || [ "${BASH_REMATCH[1]}" -lt "$INGEST_END_HOUR" ]; then
    precondition="watermark_hour=$watermark is before hour $INGEST_END_HOUR, in which the ingest step ended"
  elif ! [[ "$entries" =~ ^[0-9]+$ ]] || ! [[ "$buckets" =~ ^[0-9]+$ ]]; then
    precondition="entry_count '$entries' or buckets_folded '$buckets' is not a whole number"
  fi
  stamp_set ravel_catalog_fold_writers_stopped \
    "$(py fold-stamp "$seal" "$watermark" "$entries" "$buckets" "$no_op" "$leaves" "$INGEST_END_HOUR" "$precondition")"
  [ "$precondition" = "met" ] || fail_step fold "$precondition"
  step_done fold
}

# stop_step: the --writers-stopped fold is safe only once the writer has
# exited (ADR-2677 decision 1), so ravel-server is down for the whole fold.
stop_step() {
  local code=0
  compose stop ravel-server >"${out_dir}/ravel-stop.log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/ravel-stop.log"
    stamp_str ravel_restart "not stopped: docker compose stop ravel-server exited $code; no fold ran"
    fail_step stop "docker compose stop ravel-server exited $code"
  fi
  stamp_str ravel_restart "stopped: docker compose stop ravel-server before the fold; not started again"
  step_done stop
}

# start_step: compose start also starts a service's dependencies, which reruns
# the one-shot createbuckets (it refuses a non-empty real-S3 bucket) and
# ravel-qualify. --no-deps starts the stopped container alone, and
# --no-recreate keeps it the container the run measured before the fold.
start_step() {
  local code=0 stopped="stopped: docker compose stop ravel-server before the fold"
  compose up -d --no-deps --no-recreate ravel-server >"${out_dir}/ravel-start.log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/ravel-start.log"
    stamp_str ravel_restart "${stopped}; docker compose up -d --no-deps --no-recreate ravel-server after it exited $code"
    fail_step start "docker compose up -d --no-deps --no-recreate ravel-server exited $code"
  fi
  wait_ready ravel "${RAVEL_BASE}/api/v1/status/buildinfo" start
  stamp_str ravel_restart "${stopped}; started: docker compose up -d --no-deps --no-recreate ravel-server after it, then ravel answered 200 on /api/v1/status/buildinfo"
  step_done start
}

# scrape_reason CURL_EXIT HTTP FILE: "ok" for a scrape that answered 200 with
# a body, else why not.
scrape_reason() {
  if [ "$1" -ne 0 ]; then
    echo "failed: curl exit $1"
  elif [ "$2" != "200" ]; then
    echo "failed: HTTP $2"
  elif [ ! -s "$3" ]; then
    echo "failed: empty body"
  else
    echo ok
  fi
}

# scrape_query_metrics URL FILE KEY: one of the scrapes around the query step
# into FILE, its outcome stamped as query_scrapes.KEY. A failure is stamped,
# never fatal (ADR-0927's 2026-11-04 amendment), and leaves no FILE.
scrape_query_metrics() {
  local code=0 http reason
  http="$(curl -sS --max-time 10 -o "$2" -w '%{http_code}' "$1" 2>/dev/null)" || code=$?
  reason="$(scrape_reason "$code" "$http" "$2")"
  [ "$reason" = ok ] || { rm -f "$2"; say "query scrape $3: $reason"; }
  stamp_str "query_scrapes.$3" "$reason"
}

# scrape_ravel_metrics FILE: Ravel's /metrics into FILE; non-zero unless it
# answered 200 with a body.
scrape_ravel_metrics() {
  local code=0 http
  http="$(curl -sS --max-time 10 -o "$1" -w '%{http_code}' "${RAVEL_BASE}/metrics" 2>/dev/null)" || code=$?
  [ "$code" -eq 0 ] && [ "$http" = "200" ] && [ -s "$1" ]
}

readback_folded_step() {
  local code=0 stamp_code=0 stamp before="${out_dir}/ravel-metrics-before-folded-readback.txt"
  local after="${out_dir}/ravel-metrics-after-folded-readback.txt" before_arg after_arg missing="" verdict
  before_arg="$before"
  scrape_ravel_metrics "$before" || { before_arg=""; missing="before"; }
  "${bin_dir}/metricsbench_ingest" --readback-only --ingest-report "${out_dir}/ingest.json" \
    --readback-system ravel --workload "$WORKLOAD" --profile "$profile" --anchor-ms "$anchor_ms" \
    --ravel-query-url "$RAVEL_BASE" --ravel-bearer-token-env "$RAVEL_TOKEN_ENV" \
    --readback-timeout-secs "$readback_timeout_secs" --readback-settle-secs "$READBACK_SETTLE_SECS" \
    --ravel-metrics-url "${RAVEL_BASE}/metrics" \
    >"${out_dir}/readback-folded.json" 2>"${out_dir}/readback-folded.log" || code=$?
  after_arg="$after"
  scrape_ravel_metrics "$after" || { after_arg=""; missing="${missing:+$missing and }after"; }
  stamp="$(py readback-folded "${out_dir}/readback-folded.json" "$code" "$before_arg" "$after_arg" \
    "${out_dir}/ravel-metrics-at-query.txt" "${out_dir}/ravel-objects.json" "$folded_catalog_get_max_fraction" \
    "$folded_catalog_get_floor")" || stamp_code=$?
  [ -z "$stamp" ] || stamp_set readback_folded "$stamp"
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/readback-folded.log"
    fail_step readback-folded "metricsbench_ingest --readback-only exited $code: $(py get "$STAMPS" readback_folded.error 2>/dev/null)"
  fi
  [ "$stamp_code" -eq 0 ] ||
    fail_step readback-folded "metricsbench_ingest --readback-only exited 0 without a read-back report"
  [ "$(py get "$STAMPS" readback_folded.matches_expected)" = "True" ] ||
    fail_step readback-folded "metricsbench_ingest --readback-only exited 0 without matches_expected true"
  [ -z "$missing" ] || fail_step readback-folded "the ${missing} scrape of ${RAVEL_BASE}/metrics failed"
  verdict="$(py get "$STAMPS" readback_folded.catalog_get_verdict 2>/dev/null)" || verdict=""
  [ "$verdict" = "within" ] || [[ "$verdict" == "not discriminating:"* ]] ||
    fail_step readback-folded "folded read-back catalog GETs: ${verdict:-no verdict stamped}"
  step_done readback-folded
}

# folded_readback: stop, fold, start and readback-folded, or their stamps
# saying why they were skipped when the Ravel row did not replay. A failed
# fold ends the run with ravel-server still stopped; teardown removes the
# stack either way, and nothing after the fold would read it.
folded_readback() {
  local why k
  if ! why="$(py ravel-row-state "${out_dir}/ingest.json")"; then
    for k in ravel_catalog_fold_writers_stopped ravel_restart readback_folded; do
      stamp_str "$k" "skipped: $why"
    done
    stamp_str object_spans "failed: no fold ran: $why"
    say "steps stop, fold, start and readback-folded skipped: $why"
    FOLDED_SKIPPED="$why"
    return 0
  fi
  stop_step
  fold_step
  start_step
  readback_folded_step
  object_spans_step
  FOLDED_RAN=1
}

# stamp_real_s3_object_store: object_store on the real-S3 lane, naming the
# buckets createbuckets checks (real_s3_bucket_suffixes after the prefix).
stamp_real_s3_object_store() {
  # shellcheck disable=SC2086 # the suffixes are one word each
  stamp_set object_store "$(python3 -I -c 'import json,sys; print(json.dumps({"implementation":"s3","region":sys.argv[1],"credentials":"instance-role","buckets":[sys.argv[2]+"-"+b for b in sys.argv[3:]]}))' \
    "$real_s3_region" "$real_s3_prefix" $real_s3_bucket_suffixes)"
}

# sha256_of FILE: the file's sha256 as 64 lowercase hex characters.
sha256_of() {
  local out
  out="$("${sha256_cmd[@]}" "$1")" || return 1
  printf '%s\n' "${out%% *}"
}

# fetch_s3s_fs: S3S_FS_BIN for the s3s service. A cached binary is used only
# if its sha256 is the pinned one; otherwise none is cached, and the release
# asset is downloaded beside the cache entry, compared, and moved into it
# only on a match. A mismatch on either path exits 65 and starts nothing.
fetch_s3s_fs() {
  local dir="${S3S_FS_CACHE}/${S3S_FS_RELEASE}" bin got from tmp code=0
  local url="${S3S_FS_URL_BASE}/${s3s_fs_asset}"
  bin="${dir}/${s3s_fs_asset}"
  if [ -e "$bin" ]; then
    got="$(sha256_of "$bin")" || fail_step fetch-s3s-fs "cannot hash the cached $bin"
    if [ "$got" != "$s3s_fs_sha256" ]; then
      FAILED_STEP="fetch-s3s-fs"
      say "refused: the cached $bin has sha256 $got, not the pinned $s3s_fs_sha256 for $S3S_FS_RELEASE; delete it to download again"
      exit "$EXIT_REFUSED"
    fi
    from="cache"
  else
    mkdir -p "$dir" || fail_step fetch-s3s-fs "cannot create the cache directory $dir"
    tmp="${bin}.download.$$"
    curl -fsSL --max-time 600 -o "$tmp" "$url" >"${out_dir}/s3s-fs-fetch.log" 2>&1 || code=$?
    if [ "$code" -ne 0 ]; then
      rm -f "$tmp"
      show_log "${out_dir}/s3s-fs-fetch.log"
      fail_step fetch-s3s-fs "downloading $url failed (curl exit $code)"
    fi
    got="$(sha256_of "$tmp")" || { rm -f "$tmp"; fail_step fetch-s3s-fs "cannot hash the download of $url"; }
    if [ "$got" != "$s3s_fs_sha256" ]; then
      rm -f "$tmp"
      FAILED_STEP="fetch-s3s-fs"
      say "refused: $url has sha256 $got, not the pinned $s3s_fs_sha256; nothing was cached"
      exit "$EXIT_REFUSED"
    fi
    chmod 0755 "$tmp" && mv -f "$tmp" "$bin" ||
      { rm -f "$tmp"; fail_step fetch-s3s-fs "cannot move the verified download into $bin"; }
    from="download"
  fi
  export S3S_FS_BIN="$bin"
  stamp_set object_store "$(python3 -I -c 'import json,sys; print(json.dumps(dict(zip(["implementation","release","arch","engine_arch","engine_arch_source","sha256","url","path","source"], sys.argv[1:]))))' \
    s3s-fs "$S3S_FS_RELEASE" "$s3s_fs_arch" "$engine_arch" "$engine_arch_source" "$got" "$url" "$bin" "$from")"
  step_done fetch-s3s-fs
}

# count_ravel_objects [STEP SUFFIX STAMP_KEY BAND]: list Ravel's bucket
# through the createbuckets service, so each lane uses its own endpoint and
# credentials, and split the keys by kind into ravel-objects.json. The aws CLI
# follows every continuation token itself unless told not to. The Ravel-only
# shape counts twice: STEP names the step, SUFFIX goes after ravel-objects in
# both file names, STAMP_KEY takes the stamp and BAND replaces
# --ravel-objects-band. THEN, a function, runs once the counts are stamped,
# before STEP is done.
count_ravel_objects() {
  local step="${1:-objects}" suffix="${2:-}" key="${3:-ravel_objects}" band="${4-$objects_band}"
  local bucket endpoint code=0 line
  local listing="${out_dir}/ravel-objects${suffix}-listing.json" counted="${out_dir}/ravel-objects${suffix}.json"
  local list_args=(s3api list-objects-v2 --output json)
  if [ "$real_s3" -eq 1 ]; then
    bucket="${real_s3_prefix}-ravel"
    endpoint="regional AWS endpoint"
  else
    bucket="ravel-metricsbench"
    endpoint="http://s3s:9000"
    list_args=(--endpoint-url "$endpoint" "${list_args[@]}")
  fi
  compose run --rm --no-deps -T --entrypoint aws createbuckets "${list_args[@]}" --bucket "$bucket" \
    >"$listing" 2>"${out_dir}/objects${suffix}.log" || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/objects${suffix}.log"
    fail_step "$step" "listing bucket $bucket exited $code; see ${out_dir}/objects${suffix}.log"
  fi
  code=0
  line="$(py ravel-objects "$listing" "$counted" "$bucket" "$endpoint" "$band")" || code=$?
  if [ "$code" -eq 0 ] || [ "$code" -eq 3 ]; then
    stamp_set "$key" "$(cat "$counted")"
  fi
  [ "$code" -eq 0 ] || fail_step "$step" "$line"
  say "${step}: $line"
  [ -z "${5:-}" ] || "$5"
  step_done "$step"
}

# object_spans_step: <out>/ravel-object-spans.json from the entries the
# catalog inspector prints (`catalog list --json`, one record per data object
# with its level, ingest hour, size and event bounds; `catalog inspect` for
# the covering snapshot parts), read after the fold. Like query_scrapes, a
# failure is stamped as object_spans, never fatal, and leaves no file.
object_spans_step() {
  local code=0 hours line list_log="${out_dir}/ravel-object-spans.list.txt"
  local inspect_log="${out_dir}/ravel-object-spans.inspect.txt"
  local list_cmd inspect_cmd
  list_cmd="ravel-cli catalog list --tenant ${RAVEL_TENANT} --shards ${RAVEL_SHARDS} --hours HOURS --json"
  inspect_cmd="ravel-cli catalog inspect --tenant ${RAVEL_TENANT} --signal metrics"
  hours=$((($(date -u +%s) - anchor_ms / 1000) / 3600 + 2))
  list_cmd="${list_cmd/HOURS/$hours}"
  compose run --rm --no-deps -T ravel-qualify \
    --store s3 --tenant-hash-unkeyed catalog list \
    --tenant "$RAVEL_TENANT" --shards "$RAVEL_SHARDS" --hours "$hours" --json \
    >"$list_log" 2>"${out_dir}/ravel-object-spans.list.log" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str object_spans "failed: ${list_cmd} exited ${code}"
    say "object spans: ${list_cmd} exited ${code}"
    return 0
  fi
  code=0
  compose run --rm --no-deps -T ravel-qualify \
    --store s3 --tenant-hash-unkeyed catalog inspect \
    --tenant "$RAVEL_TENANT" --signal metrics \
    >"$inspect_log" 2>"${out_dir}/ravel-object-spans.inspect.log" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str object_spans "failed: ${inspect_cmd} exited ${code}"
    say "object spans: ${inspect_cmd} exited ${code}"
    return 0
  fi
  code=0
  line="$(py object-spans "$list_log" "$inspect_log" "${out_dir}/ravel-objects.json" \
    "${out_dir}/ravel-object-spans.json" "$RAVEL_TENANT" "$list_cmd" "$inspect_cmd")" || code=$?
  if [ "$code" -ne 0 ]; then
    rm -f "${out_dir}/ravel-object-spans.json"
    stamp_str object_spans "failed: ${line:-object-spans exited $code}"
    say "object spans: ${line:-object-spans exited $code}"
    return 0
  fi
  stamp_set object_spans "$line"
}

# ravel_ready_nonfatal: wait_ready's loop for ravel, returning 1 instead of
# failing the step.
ravel_ready_nonfatal() {
  local i code
  for ((i = 1; i <= READY_TRIES; i++)); do
    code="$(curl -sS --max-time 5 -o /dev/null -w '%{http_code}' "${RAVEL_BASE}/api/v1/status/buildinfo" 2>/dev/null)" || code=""
    [ "$code" = "200" ] && return 0
    sleep "$READY_INTERVAL"
  done
  return 1
}

COLD_REGIME="cold-ravel-diagnostic"
COLD_REPS=5
# The one full-range entry the pass adds to the long_range class; every other
# id comes from the corpus.
COLD_EXTRA_ENTRY="mb_full_range_avg_over_time"

# cold_ravel_diagnostic: after the memory step, the corpus entries of
# class long_range plus COLD_EXTRA_ENTRY declared for the profile, each run
# COLD_REPS times through metricsbench_query, ravel-server restarted before
# every run. Reports go under <out>/cold-ravel-diagnostic/, never to
# report.json, so no row joins the timed set. A failure of any run, restart
# or write is recorded (in the file, and stamped cold_ravel_diagnostic),
# never fatal. Reads run_full's it_env, store_args and prov_tail.
cold_ravel_diagnostic() {
  cold_pass "${out_dir}/cold-ravel-diagnostic" "${out_dir}/cold-ravel-diagnostic.json" \
    cold_ravel_diagnostic "cold ravel diagnostic" "$COLD_REGIME"
}

# cold_pass DIR FINAL STAMP_KEY LABEL REGIME [QUERY_ARG ...]: the cold
# diagnostic's selection and procedure, with its runs under DIR, its result
# in FINAL, its outcome stamped as STAMP_KEY, its messages prefixed with
# LABEL, and each QUERY_ARG appended to every metricsbench_query run.
cold_pass() {
  local dir="$1" final="$2" key="$3" label="$4" regime="$5" ids id r code why line dead=""
  local runs="${1}/runs.json"
  local query_extra=("${@:6}")
  mkdir -p "$dir" || { stamp_str "$key" "failed: cannot create $dir"; return 0; }
  # cold-record appends to runs.json; a reused out-dir would otherwise carry a
  # previous pass's records into cold-final, which refuses duplicates.
  rm -f "$runs"
  code=0
  ids="$(py cold-select "$CORPUS" "$profile" "$dir" "$COLD_EXTRA_ENTRY")" || code=$?
  if [ "$code" -eq 3 ]; then
    stamp_str "$key" "not applicable: no entry of class long_range or ${COLD_EXTRA_ENTRY} in the corpus ${CORPUS} is declared for profile ${profile}"
    say "${label}: no entry selected for profile ${profile}"
    return 0
  elif [ "$code" -ne 0 ]; then
    stamp_str "$key" "failed: ${ids:-cold-select exited ${code} on the corpus ${CORPUS}}"
    say "${label}: ${ids:-cold-select exited ${code}}"
    return 0
  fi
  local before="${dir}/ravel-metrics-before.txt" after="${dir}/ravel-metrics-after.txt" scraped
  scrape_ravel_metrics "$before" || before=""
  for id in $ids; do
    code=0
    "${it_env[@]}" GITHUB_SHA="$ravel_source_commit" "${bin_dir}/metricsbench_report" provenance \
      --workload "$WORKLOAD" --corpus "${dir}/corpus-${id}.json" "${prov_tail[@]}" \
      --config "diagnostic_regime=${regime}" --config "comparable=false" \
      >"${dir}/provenance-${id}.json" 2>>"${dir}/provenance.log" || code=$?
    for ((r = 1; r <= COLD_REPS; r++)); do
      why=""
      if [ "$code" -ne 0 ]; then
        why="metricsbench_report provenance exited ${code}"
      elif [ -n "$dead" ]; then
        # One readiness wait is READY_TRIES x READY_INTERVAL; repeating it
        # for every remaining repetition of a server that does not come back
        # would hold the fold and the folded read-back for hours.
        why="skipped after ravel did not answer 200 following ${dead}"
      elif ! compose restart --no-deps ravel-server >>"${dir}/restart.log" 2>&1; then
        # Without --no-deps, compose restart also bounces ravel-server's
        # dependency chain (ravel-qualify, createbuckets, s3s), and the cold
        # figure would include an object-store restart.
        why="docker compose restart --no-deps ravel-server failed"
      elif ! ravel_ready_nonfatal; then
        why="ravel did not answer 200 after the restart"
        dead="${id} repetition ${r}"
      fi
      if [ -z "$why" ]; then
        local qcode=0
        "${bin_dir}/metricsbench_query" --ingest-report "${out_dir}/ingest.json" --workload "$WORKLOAD" \
          --corpus "${dir}/corpus-${id}.json" --provenance "${dir}/provenance-${id}.json" \
          --engine "name=prometheus,url=${PROM_BASE}" \
          --engine "name=ravel,url=${RAVEL_BASE},bearer_env=${RAVEL_TOKEN_ENV}" \
          --warmup-passes 0 --passes 1 --reps-per-pass 1 \
          --diagnostics "${dir}/${id}.${r}.diagnostics.json" --out "${dir}/${id}.${r}.report.json" \
          ${query_extra[@]+"${query_extra[@]}"} \
          >"${dir}/${id}.${r}.query.log" 2>&1 || qcode=$?
        scraped="${dir}/${id}.${r}.ravel-metrics.txt"
        scrape_ravel_metrics "$scraped" || scraped=""
        py cold-record "$runs" "$id" "$r" "$qcode" "${dir}/${id}.${r}.diagnostics.json" "$scraped" ||
          say "${label}: could not record ${id} repetition ${r}"
      else
        say "${label}: ${id} repetition ${r}: ${why}"
        py cold-record "$runs" "$id" "$r" "${why}" "${dir}/none" "" ||
          say "${label}: could not record ${id} repetition ${r}"
      fi
    done
  done
  scrape_ravel_metrics "$after" || after=""
  code=0
  # shellcheck disable=SC2086
  line="$(py cold-final "$runs" "$final" "$profile" "$regime" "$COLD_REPS" \
    "$before" "$after" "$CORPUS" $ids)" || code=$?
  if [ "$code" -ne 0 ]; then
    rm -f "$final"
    stamp_str "$key" "failed: ${final##*/} not written: ${line:-cold-final exited ${code}}"
    say "${label}: ${line:-cold-final exited ${code}}"
    return 0
  fi
  stamp_set "$key" "$line"
}

# --- Stage 1 (MB_STAGE1=1) ---------------------------------------------------

now_ms() {
  python3 -I -c 'import time; print(int(time.time() * 1000))'
}

# stage1_spelling WHAT IMAGE BINARY OPT_IN OPT_OUT ARG...: BINARY run from
# IMAGE with ARGs (ending in --help), no network, into
# <out>/stage1-flags.WHAT.help.txt; STAGE1_SPELLING set to opt-in when that
# text lists OPT_IN as an option and not OPT_OUT, opt-out for the reverse.
# Only an option line counts (clap indents those by at most six spaces and
# their descriptions by more), so a description naming the other spelling
# does not. Neither or both fails step stage1-flags: the label index's
# default on that binary is then unknown, and no flag set can be trusted to
# reach the state each pass intends.
stage1_spelling() {
  local what="$1" image="$2" binary="$3" opt_in="$4" opt_out="$5" code=0 has_in=0 has_out=0 why
  local file="${out_dir}/stage1-flags.${what}.help.txt" log="${out_dir}/stage1-flags.${what}.help.log"
  local option='^ {0,6}(-[[:alnum:]], )?'
  shift 5
  "$DOCKER" run --rm --network none --entrypoint "$binary" "$image" "$@" >"$file" 2>"$log" || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "$log"
    stamp_str stage1.label_index_flags "failed: docker run --rm --network none --entrypoint ${binary} ${image} $* exited ${code}"
    fail_step stage1-flags "docker run --rm --network none --entrypoint ${binary} ${image} $* exited ${code}; see ${log}"
  fi
  if grep -Eq -- "${option}${opt_in}([ =]|\$)" "$file"; then has_in=1; fi
  if grep -Eq -- "${option}${opt_out}([ =]|\$)" "$file"; then has_out=1; fi
  if [ "$has_in" -eq 1 ] && [ "$has_out" -eq 0 ]; then
    STAGE1_SPELLING=opt-in
  elif [ "$has_in" -eq 0 ] && [ "$has_out" -eq 1 ]; then
    STAGE1_SPELLING=opt-out
  else
    why="neither ${opt_in} nor ${opt_out}"
    [ "$has_in" -eq 0 ] || why="both ${opt_in} and ${opt_out}"
    stamp_str stage1.label_index_flags "refused: ${binary} $* in ${image} lists ${why}"
    fail_step stage1-flags "refused: ${binary} $* in ${image} lists ${why}, so the metrics label index cannot be set to the state each pass intends; see ${file}"
  fi
}

# stage1_label_flag SPELLING OPT_IN OPT_OUT on|off: the flag that puts the
# label index in that state on a binary of SPELLING; nothing when the
# binary's default already does.
stage1_label_flag() {
  case "$1:$4" in
    opt-in:on) echo "$2" ;;
    opt-out:off) echo "$3" ;;
  esac
}

# stage1_series_refuse WHY: stage1.series_index stamped refused and step
# stage1-flags failed, before anything is up.
stage1_series_refuse() {
  stamp_str stage1.series_index "refused: $1"
  fail_step stage1-flags "refused: $1"
}

# stage1_series_label_on SPELLING ON OFF FLAGS: whether FLAGS put the label
# index on for a binary of SPELLING: the opt-in flag present on an opt-in
# binary, the opt-out flag absent on either.
stage1_series_label_on() {
  case " $4 " in *" $3 "*) return 1 ;; esac
  [ "$1" = opt-out ] && return 0
  case " $4 " in *" $2 "*) return 0 ;; esac
  return 1
}

# stage1_series_index_flags SERVER_SPELLING CLI_SPELLING CLI_ON: MB_SERIES_INDEX=1
# within step stage1-flags. The help texts stage1_spelling saved must list the
# series switch as an option (--fold-metrics-series-index for ravel-server,
# --metrics-series-index for ravel-cli catalog fold), and the routed server
# flags and the leaf-on fold flags must put the label index on, because the
# series index is built and read only alongside it and ravel-server takes the
# switch without the label index and silently does nothing with it. Then the
# routed flags gain the server switch, STAGE1_CLI_SERIES_INDEX_ON the fold
# switch, and stage1.series_index records both.
stage1_series_index_flags() {
  local server="$1" cli="$2" cli_on="$3" option='^ {0,6}(-[[:alnum:]], )?'
  local server_flag="--fold-metrics-series-index" cli_flag="--metrics-series-index"
  local server_help="stage1-flags.server.help.txt" cli_help="stage1-flags.cli.help.txt"
  grep -Eq -- "${option}${server_flag}([ =]|\$)" "${out_dir}/${server_help}" ||
    stage1_series_refuse "MB_SERIES_INDEX=1 needs ${server_flag}, and ravel-server --help in ${ravel_image} does not list it; see ${out_dir}/${server_help}"
  grep -Eq -- "${option}${cli_flag}([ =]|\$)" "${out_dir}/${cli_help}" ||
    stage1_series_refuse "MB_SERIES_INDEX=1 needs ${cli_flag}, and ravel-cli catalog fold --help in ${ravel_image} does not list it; see ${out_dir}/${cli_help}"
  stage1_series_label_on "$server" --fold-metrics-label-index --no-fold-metrics-label-index "$STAGE1_ROUTED_FLAGS" ||
    stage1_series_refuse "MB_SERIES_INDEX=1 needs the metrics label index on in the routed passes, and the routed ravel-server flags '${STAGE1_ROUTED_FLAGS}' leave it off"
  stage1_series_label_on "$cli" --metrics-label-index --no-metrics-label-index "$cli_on" ||
    stage1_series_refuse "MB_SERIES_INDEX=1 needs the metrics label index on in the leaf-on folds, and their ravel-cli catalog fold flags '${cli_on}' leave it off"
  STAGE1_ROUTED_FLAGS="${STAGE1_ROUTED_FLAGS} ${server_flag}"
  STAGE1_CLI_SERIES_INDEX_ON="$cli_flag"
  stamp_set stage1.series_index "{\"enabled\": true, \"switch\": \"MB_SERIES_INDEX=1\", \"server_flag\": \"${server_flag}\", \"server_help\": \"${server_help}\", \"cli_flag\": \"${cli_flag}\", \"cli_help\": \"${cli_help}\", \"method\": \"each flag found as an option line in the help text step stage1-flags saved, and the label index on in the same flag sets (the series index is built and read only alongside it); the server flag rides on server_flags_routed (and the Ravel-only shape's up flags taken from it), the fold flag on every ravel-cli catalog fold run with the label index on (stage1-leaves and the extra-hour, l1 and erasure arms' leaf-on folds); unrouted, control and the leaf-off folds run without either\"}"
}

# stage1_label_index_flags: step stage1-flags, before up. The label-index
# spelling of the main image's ravel-server and ravel-cli catalog fold, and of
# the control image's ravel-server when the control arm is on, read from
# their --help; every Stage 1 flag set built from it and stamped
# (stage1.label_index_flags, stage1.server_flags_*). Up, unrouted and control
# run with the label index off, routed with it on, and ravel-cli's leaf builds
# (stage1-leaves and the arms' leaf-on folds) with it on.
stage1_label_index_flags() {
  local server cli control="" server_on server_off cli_on cli_off control_on="" control_off=""
  local leaves="--fold-key-index-leaves"
  stage1_spelling server "$ravel_image" /usr/local/bin/ravel-server \
    --fold-metrics-label-index --no-fold-metrics-label-index --help
  server="$STAGE1_SPELLING"
  stage1_spelling cli "$ravel_image" /usr/local/bin/ravel-cli \
    --metrics-label-index --no-metrics-label-index catalog fold --help
  cli="$STAGE1_SPELLING"
  server_on="$(stage1_label_flag "$server" --fold-metrics-label-index --no-fold-metrics-label-index on)"
  server_off="$(stage1_label_flag "$server" --fold-metrics-label-index --no-fold-metrics-label-index off)"
  cli_on="$(stage1_label_flag "$cli" --metrics-label-index --no-metrics-label-index on)"
  cli_off="$(stage1_label_flag "$cli" --metrics-label-index --no-metrics-label-index off)"
  STAGE1_UP_FLAGS="${leaves}${server_off:+ ${server_off}}"
  STAGE1_UNROUTED_FLAGS="--disable-fold ${STAGE1_UP_FLAGS}"
  STAGE1_ROUTED_FLAGS="--disable-fold ${leaves}${server_on:+ ${server_on}}"
  STAGE1_CLI_LABEL_INDEX_ON="$cli_on"
  if [ "$arm_control" -eq 1 ]; then
    stage1_spelling control_server "$control_image" /usr/local/bin/ravel-server \
      --fold-metrics-label-index --no-fold-metrics-label-index --help
    control="$STAGE1_SPELLING"
    control_on="$(stage1_label_flag "$control" --fold-metrics-label-index --no-fold-metrics-label-index on)"
    control_off="$(stage1_label_flag "$control" --fold-metrics-label-index --no-fold-metrics-label-index off)"
    STAGE1_CONTROL_FLAGS="--disable-fold ${leaves}${control_off:+ ${control_off}}"
  fi
  export RAVEL_SERVER_EXTRA_FLAGS="$STAGE1_UP_FLAGS"
  stamp_set stage1.label_index_flags "$(python3 -I -c '
import json, sys
a = sys.argv[1:]
d = {"method": "each binary run with docker run --rm --network none --entrypoint BINARY IMAGE ARGS --help, its output in stage1-flags.WHAT.help.txt; opt-in when it lists only the opt-in (an image built before issue #4145: no metrics label_value leaf unless asked), opt-out when it lists only the opt-out (built after: the leaf by default wherever leaves are built); on and off are the flags that put the label index in that state, empty where the default does"}
for i in range(0, len(a), 6):
    what, image, command, spelling, on, off = a[i:i + 6]
    if spelling:
        d[what] = {"image": image, "command": command, "spelling": spelling, "on": on, "off": off,
                   "help": f"stage1-flags.{what}.help.txt"}
print(json.dumps(d))' \
    server "$ravel_image" "ravel-server --help" "$server" "$server_on" "$server_off" \
    cli "$ravel_image" "ravel-cli catalog fold --help" "$cli" "$cli_on" "$cli_off" \
    control_server "$control_image" "ravel-server --help" "$control" "$control_on" "$control_off")"
  [ "$arm_control" -eq 1 ] ||
    stamp_str stage1.label_index_flags.control_server "skipped: arm off ($(stage1_arm_switch control))"
  [ "$series_index" -eq 0 ] || stage1_series_index_flags "$server" "$cli" "$cli_on"
  stamp_str stage1.server_flags_up "$STAGE1_UP_FLAGS"
  stamp_str stage1.server_flags_unrouted "$STAGE1_UNROUTED_FLAGS"
  stamp_str stage1.server_flags_routed "$STAGE1_ROUTED_FLAGS"
  [ "$arm_control" -eq 0 ] || stamp_str stage1.server_flags_control "$STAGE1_CONTROL_FLAGS"
  step_done stage1-flags
}

# stage1_catalog_fold STEP STAMP_KEY OP FILE FOLD_ARG ...: ravel-cli catalog
# fold --json with FOLD_ARGs on ravel-qualify into <out>/FILE.json, its
# report read by the py op OP and stamped as STAMP_KEY with its wall time.
stage1_catalog_fold() {
  local step="$1" key="$2" op="$3" file="$4" code=0 t0 t1 line
  shift 4
  t0="$(now_ms)"
  compose run --rm --no-deps -T ravel-qualify \
    --store s3 --tenant-hash-unkeyed catalog fold \
    --tenant "$RAVEL_TENANT" --shards "$RAVEL_SHARDS" "$@" --json \
    >"${out_dir}/${file}.json" 2>"${out_dir}/${file}.log" || code=$?
  t1="$(now_ms)"
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/${file}.log"
    stamp_str "$key" "failed: ravel-cli catalog fold $* --json exited $code"
    fail_step "$step" "ravel-cli catalog fold $* --json exited $code; see ${out_dir}/${file}.log"
  fi
  code=0
  line="$(py "$op" "${out_dir}/${file}.json" "$((t1 - t0))")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str "$key" "failed: $line"
    fail_step "$step" "$line"
  fi
  stamp_set "$key" "$line"
  step_done "$step"
}

# stage1_leaves_series_stamp: with MB_SERIES_INDEX=1, the stage1-leaves
# rebuild report's series-index figures stamped as stage1.leaves.series_index
# (step stage1-leaves-series, which fails when the report lacks them).
stage1_leaves_series_stamp() {
  local code=0 line
  line="$(py stage1-leaves-series "${out_dir}/stage1-leaves.json")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str stage1.leaves.series_index "failed: $line"
    fail_step stage1-leaves-series "$line"
  fi
  stamp_set stage1.leaves.series_index "$line"
  step_done stage1-leaves-series
}

# stage1_no_leaves_written STEP KEY REFUSAL_KEY: the fold stamped as KEY, run
# with the leaf-off flag, must report key_index_leaves_written 0; otherwise
# REFUSAL_KEY is stamped refused and STEP fails. The inspect guards count
# label_value leaves only, so this is what catches a leaf of any field, or a
# ravel-cli whose leaf opt-out the fold-flags probe did not find.
stage1_no_leaves_written() {
  local step="$1" key="$2" refusal="$3" leaves
  leaves="$(py get "$STAMPS" "${key}.key_index_leaves_written")" ||
    fail_step "$step" "${key}.key_index_leaves_written could not be read"
  if [ "$leaves" != 0 ]; then
    stamp_str "$refusal" "refused: ${key} reports key_index_leaves_written ${leaves}, want 0, with the leaf-off flag (key_index_leaves_flag.flag) ${KEY_INDEX_LEAVES_OFF:-empty}"
    fail_step "$step" "${key} reports key_index_leaves_written ${leaves}, want 0, with the leaf-off flag (key_index_leaves_flag.flag) ${KEY_INDEX_LEAVES_OFF:-empty}"
  fi
}

# stage1_recreate STEP STAMP_KEY FLAGS: ravel-server recreated alone with
# RAVEL_SERVER_EXTRA_FLAGS=FLAGS (compose recreates the container when its
# entrypoint changes, --force-recreate also when it does not; --no-deps keeps
# the one-shots and the object store as they are), then its readiness URL
# answers 200. Stamped as STAMP_KEY; a failure is STEP's.
stage1_recreate() {
  local step="$1" key="$2" code=0 log="${out_dir}/stage1-${2#stage1.}.log"
  export RAVEL_SERVER_EXTRA_FLAGS="$3"
  compose up -d --no-deps --force-recreate ravel-server >"$log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "$log"
    stamp_str "$key" "failed: docker compose up -d --no-deps --force-recreate ravel-server exited $code"
    fail_step "$step" "docker compose up -d --no-deps --force-recreate ravel-server exited $code"
  fi
  wait_ready ravel "${RAVEL_BASE}/api/v1/status/buildinfo" "$step"
  stamp_str "$key" "recreated: docker compose up -d --no-deps --force-recreate ravel-server with RAVEL_SERVER_EXTRA_FLAGS='$3', then ravel answered 200 on /api/v1/status/buildinfo"
}

# stage1_whole_figure WHICH PATH: the stamp at PATH read back into
# STAGE1_FIGURE. When it cannot be read, or is not a whole number, the stamp
# stage1.WHICH says so and step stage1-WHICH (underscores as dashes) fails,
# since the pass it gates cannot check its snapshot.
stage1_whole_figure() {
  local which="$1" path="$2" code=0
  STAGE1_FIGURE="$(py get "$STAMPS" "$path")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str "stage1.${which}" "refused: ${path} could not be read (py get exited ${code})"
    fail_step "stage1-${which//_/-}" "refused: ${path} could not be read (py get exited ${code}), so the ${which} pass's snapshot cannot be checked"
  fi
  if ! [[ "$STAGE1_FIGURE" =~ ^[0-9]+$ ]]; then
    stamp_str "stage1.${which}" "refused: ${path} is '${STAGE1_FIGURE}', not a whole number"
    fail_step "stage1-${which//_/-}" "refused: ${path} is '${STAGE1_FIGURE}', not a whole number, so the ${which} pass's snapshot cannot be checked"
  fi
}

# stage1_inspect STEP FILE: ravel-cli catalog inspect --signal metrics on
# ravel-qualify into <out>/FILE, with the main image's CLI whichever image
# ravel-server runs; a failure is STEP's.
stage1_inspect() {
  local code=0
  RAVEL_IMAGE="$ravel_image" compose run --rm --no-deps -T ravel-qualify \
    --store s3 --tenant-hash-unkeyed catalog inspect \
    --tenant "$RAVEL_TENANT" --signal metrics \
    >"${out_dir}/$2" 2>"${out_dir}/$2.log" || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/$2.log"
    fail_step "$1" "ravel-cli catalog inspect --tenant ${RAVEL_TENANT} --signal metrics exited ${code}; see ${out_dir}/$2.log"
  fi
}

# stage1_list STEP FILE: ravel-cli catalog list --json (the data objects the
# folded snapshot resolves, L0 and L1) into <out>/FILE; a failure is STEP's.
stage1_list() {
  local code=0 hours
  hours=$((($(date -u +%s) - anchor_ms / 1000) / 3600 + 2))
  RAVEL_IMAGE="$ravel_image" compose run --rm --no-deps -T ravel-qualify \
    --store s3 --tenant-hash-unkeyed catalog list \
    --tenant "$RAVEL_TENANT" --shards "$RAVEL_SHARDS" --hours "$hours" --json \
    >"${out_dir}/$2" 2>"${out_dir}/$2.log" || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/$2.log"
    fail_step "$1" "ravel-cli catalog list --tenant ${RAVEL_TENANT} --hours ${hours} --json exited ${code}; see ${out_dir}/$2.log"
  fi
}

# stage1_catalog_state WHICH: the snapshot the pass WHICH (unrouted, routed,
# control, l1, erasure_reference or erasure_pending) is about to read, from
# ravel-cli catalog inspect on ravel-qualify (the main image's CLI), stamped
# as stage1.WHICH_catalog. The pass is refused (its step fails) when the text
# cannot be read, when the stamp cannot be written or its
# label_value_leaf_parts, watermark_hour or parts read back as a whole
# number, when the unrouted or control pass would run with any part carrying
# a label_value leaf, or when the routed pass would run with fewer such parts
# than stage1-leaves reported rebuilt (parts_rebuilt).
stage1_catalog_state() {
  local which="$1" step="stage1-${1//_/-}" key="stage1.$1_catalog" code=0 line want
  local file="stage1-${1//_/-}.inspect.txt"
  local cmd="ravel-cli catalog inspect --tenant ${RAVEL_TENANT} --signal metrics"
  RAVEL_IMAGE="$ravel_image" compose run --rm --no-deps -T ravel-qualify \
    --store s3 --tenant-hash-unkeyed catalog inspect \
    --tenant "$RAVEL_TENANT" --signal metrics \
    >"${out_dir}/${file}" 2>"${out_dir}/stage1-${1//_/-}.inspect.log" || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/stage1-${1//_/-}.inspect.log"
    stamp_str "$key" "failed: ${cmd} exited ${code}"
    fail_step "$step" "refused: the snapshot state could not be read: ${cmd} exited ${code}"
  fi
  code=0
  line="$(py stage1-inspect "${out_dir}/${file}" "$file" "$cmd")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str "$key" "failed: ${line:-stage1-inspect exited $code}"
    fail_step "$step" "refused: the snapshot state could not be read: ${line:-stage1-inspect exited $code}"
  fi
  code=0
  stamp_set "$key" "$line" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str "stage1.${which}" "refused: ${key} could not be stamped (py set exited ${code})"
    fail_step "$step" "refused: the snapshot state could not be stamped as ${key} (py set exited ${code})"
  fi
  stage1_whole_figure "$which" "${key}.label_value_leaf_parts"
  STAGE1_LEAF_PARTS="$STAGE1_FIGURE"
  stage1_whole_figure "$which" "${key}.watermark_hour"
  STAGE1_WATERMARK="$STAGE1_FIGURE"
  stage1_whole_figure "$which" "${key}.parts"
  STAGE1_PARTS="$STAGE1_FIGURE"
  if [ "$which" = unrouted ] || [ "$which" = control ]; then
    if [ "$STAGE1_LEAF_PARTS" -ne 0 ]; then
      stamp_str "stage1.${which}" "refused: ${STAGE1_LEAF_PARTS} snapshot parts carry a label_value leaf before the ${which} pass"
      fail_step "$step" "refused: ${STAGE1_LEAF_PARTS} snapshot parts carry a label_value leaf before the ${which} pass, which must run with none"
    fi
  elif [ "$which" = routed ]; then
    stage1_whole_figure "$which" stage1.leaves.parts_rebuilt
    want="$STAGE1_FIGURE"
    if [ "$STAGE1_LEAF_PARTS" -lt "$want" ]; then
      stamp_str "stage1.${which}" "refused: ${STAGE1_LEAF_PARTS} snapshot parts carry a label_value leaf, stage1-leaves rebuilt ${want}"
      fail_step "$step" "refused: ${STAGE1_LEAF_PARTS} snapshot parts carry a label_value leaf before the routed pass, fewer than the ${want} stage1-leaves rebuilt"
    fi
  fi
}

# stage1_server_capture DIR: docker inspect of the ravel-server container
# and the last 20000 lines of its log into DIR/ravel-server.inspect.json and
# DIR/ravel-server.log, for a pass that failed or answered nothing. Never
# fails the run: a missing container is written into both files instead.
stage1_server_capture() {
  local id
  id="$(compose ps -a -q ravel-server 2>/dev/null)" || id=""
  if [ -z "$id" ]; then
    echo "no ravel-server container" >"${1}/ravel-server.inspect.json"
    echo "no ravel-server container" >"${1}/ravel-server.log"
    return 0
  fi
  "$DOCKER" inspect "$id" >"${1}/ravel-server.inspect.json" 2>&1 || true
  "$DOCKER" logs --tail 20000 "$id" >"${1}/ravel-server.log" 2>&1 || true
}

# stage1_pass WHICH: the corpus (STAGE1_PASS_CORPUS when set) against
# Prometheus and Ravel, as the query step runs it, into <out>/stage1-WHICH/
# (underscores as dashes throughout). For unrouted, routed and control, then
# the cold pass's selection into <out>/stage1-WHICH/cold.json, and the cold
# records with a ravel_cost counted against the selected entries x
# repetitions as stage1.WHICH_cold_records (0 of 0 when the cold stamp says
# not applicable; a string naming why when there is no cold stamp to count).
# Every ravel_cost record is labelled pass_label folded-WHICH with the fold
# state stage1_catalog_state read just before it. When metricsbench_query
# exits non-zero, or the pass answers no record, stage1_server_capture writes
# ravel-server's inspect and log beside query.log first.
stage1_pass() {
  local which="$1" name="${1//_/-}" code=0 state flags line corpus="${STAGE1_PASS_CORPUS:-$CORPUS}"
  local label="folded-${name}" step="stage1-${name}" dir="${out_dir}/stage1-${name}"
  stage1_catalog_state "$which"
  case "$which" in
    unrouted) flags="$STAGE1_UNROUTED_FLAGS" ;;
    control) flags="$STAGE1_CONTROL_FLAGS" ;;
    *) flags="$STAGE1_ROUTED_FLAGS" ;;
  esac
  state="folded: watermark_hour=${STAGE1_WATERMARK}; parts=${STAGE1_PARTS}; label_value leaf parts=${STAGE1_LEAF_PARTS}; ravel-server ${flags}"
  [ "$which" != control ] || state="${state}; image ${control_image}"
  mkdir -p "$dir" || fail_step "$step" "cannot create $dir"
  "${it_env[@]}" GITHUB_SHA="$ravel_source_commit" "${bin_dir}/metricsbench_report" provenance \
    --workload "$WORKLOAD" --corpus "$corpus" "${prov_tail[@]}" \
    --config "diagnostic_regime=stage1-${label}" --config "comparable=false" \
    >"${dir}/provenance.json" 2>"${dir}/provenance.log" || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${dir}/provenance.log"
    fail_step "$step" "metricsbench_report provenance exited $code"
  fi
  local query_args=(--ingest-report "${out_dir}/ingest.json" --workload "$WORKLOAD" --corpus "$corpus"
    --provenance "${dir}/provenance.json"
    --engine "name=prometheus,url=${PROM_BASE}"
    --engine "name=ravel,url=${RAVEL_BASE},bearer_env=${RAVEL_TOKEN_ENV}"
    --pass-label "$label" --fold-state "$state"
    --diagnostics "${dir}/diagnostics.json"
    --out "${dir}/report.json")
  [ -z "$passes" ] || query_args+=(--passes "$passes")
  [ -z "$reps" ] || query_args+=(--reps-per-pass "$reps")
  code=0
  "${bin_dir}/metricsbench_query" "${query_args[@]}" >"${dir}/query.log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${dir}/query.log"
    stage1_server_capture "$dir"
    fail_step "$step" "metricsbench_query exited $code"
  fi
  [ -s "${dir}/diagnostics.json" ] || fail_step "$step" "metricsbench_query exited 0 and wrote no diagnostics.json"
  code=0
  line="$(py stage1-answered "${dir}/diagnostics.json")" || code=$?
  if [ "$code" -ne 0 ] || [ "$line" = 0 ]; then
    stage1_server_capture "$dir"
    say "stage1 ${which}: ${line} answered records; ravel-server state in ${dir}/ravel-server.inspect.json and ravel-server.log"
  fi
  stamp_set "stage1.${which}" "$(python3 -I -c 'import json,sys; print(json.dumps(dict(zip(["pass_label","fold_state","diagnostics","report"], sys.argv[1:]))))' \
    "$label" "$state" "stage1-${name}/diagnostics.json" "stage1-${name}/report.json")"
  case "$which" in
    unrouted | routed | control) ;;
    *)
      step_done "$step"
      return 0
      ;;
  esac
  cold_pass "${dir}/cold" "${dir}/cold.json" "stage1.${which}_cold" "stage1 ${which} cold" \
    "stage1-${label}-cold" --pass-label "$label" --fold-state "$state"
  code=0
  line="$(py cold-count "$STAMPS" "stage1.${which}_cold")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str "stage1.${which}_cold_records" "failed: ${line:-cold-count exited $code}"
    say "stage1 ${which} cold records: ${line:-cold-count exited $code}"
  else
    stamp_set "stage1.${which}_cold_records" "$line"
  fi
  step_done "$step"
}

# stage1_compare: <out>/stage1-compare.json from the two steady passes'
# diagnostics; stamped, never fatal (the band file is the verdict).
stage1_compare() {
  local code=0 line
  line="$(py stage1-compare "${out_dir}/stage1-unrouted/diagnostics.json" \
    "${out_dir}/stage1-routed/diagnostics.json" "${out_dir}/stage1-compare.json")" || code=$?
  if [ "$code" -ne 0 ]; then
    rm -f "${out_dir}/stage1-compare.json"
    stamp_str stage1.compare "failed: ${line:-stage1-compare exited $code}"
    say "stage1 compare: ${line:-stage1-compare exited $code}"
    return 0
  fi
  stamp_set stage1.compare "$line"
}

# stage1_holders_step: the data objects the catalog resolves for the folded
# snapshot (`catalog list --json`, L0 and L1) listed into
# <out>/stage1-objects.jsonl; the bucket's L0 and L1 data objects downloaded
# through the createbuckets service (each lane's own endpoint and
# credentials), as the invoking user so the files can be deleted; the listed
# ones counted by metricsbench_holders without the router, per statement over
# the objects its fetch window overlaps and the commit tokens the query lane
# passed. The download is removed after. The stamp checks each unrouted
# record's segmentsFetched against the statement's unrouted_fetched_expected,
# each routed record of a route-bound statement's segmentsPrunedByLabelIndex
# against its expected_routed_prunes and its keyIndex phase for a leaf read,
# and lists the statements that are not route-bound. With MB_SERIES_INDEX=1 a
# routed record the series route answered in full is checked by its
# segmentsPrunedBySeriesIndex against expected_series_prunes instead.
stage1_holders_step() {
  local bucket code=0 dest="${out_dir}/stage1-objects" hours line
  local list_file="${out_dir}/stage1-objects.jsonl"
  local list_cmd="ravel-cli catalog list --tenant ${RAVEL_TENANT} --shards ${RAVEL_SHARDS} --hours HOURS --json"
  local sync_args=(s3 sync)
  hours=$((($(date -u +%s) - anchor_ms / 1000) / 3600 + 2))
  list_cmd="${list_cmd/HOURS/$hours}"
  compose run --rm --no-deps -T ravel-qualify \
    --store s3 --tenant-hash-unkeyed catalog list \
    --tenant "$RAVEL_TENANT" --shards "$RAVEL_SHARDS" --hours "$hours" --json \
    >"$list_file" 2>"${out_dir}/stage1-holders.list.log" || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/stage1-holders.list.log"
    stamp_str stage1.holders "failed: ${list_cmd} exited $code"
    fail_step stage1-holders "${list_cmd} exited $code; see ${out_dir}/stage1-holders.list.log"
  fi
  code=0
  if [ "$real_s3" -eq 1 ]; then
    bucket="${real_s3_prefix}-ravel"
  else
    bucket="ravel-metricsbench"
    sync_args=(--endpoint-url http://s3s:9000 "${sync_args[@]}")
  fi
  rm -rf "$dest"
  mkdir -p "$dest" || fail_step stage1-holders "cannot create $dest"
  compose run --rm --no-deps -T --user "$(id -u):$(id -g)" -e HOME=/tmp -v "${dest}:/stage1-objects" \
    --entrypoint aws createbuckets "${sync_args[@]}" "s3://${bucket}/t/" /stage1-objects/t/ \
    --exclude '*' --include '*/m/l0/*.rseg' --include '*/m/l1/*.rseg' --only-show-errors \
    >"${out_dir}/stage1-holders.download.log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    rm -rf "$dest"
    show_log "${out_dir}/stage1-holders.download.log"
    stamp_str stage1.holders "failed: aws s3 sync of s3://${bucket}/t/ exited $code"
    fail_step stage1-holders "aws s3 sync of s3://${bucket}/t/ exited $code; see ${out_dir}/stage1-holders.download.log"
  fi
  code=0
  "${bin_dir}/metricsbench_holders" --corpus "$CORPUS" --ingest-report "${out_dir}/ingest.json" \
    --workload "$WORKLOAD" --objects-list "$list_file" --objects-dir "$dest" \
    --out "${out_dir}/holders.json" >"${out_dir}/stage1-holders.log" 2>&1 || code=$?
  rm -rf "$dest"
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/stage1-holders.log"
    stamp_str stage1.holders "failed: metricsbench_holders exited $code"
    fail_step stage1-holders "metricsbench_holders exited $code; see ${out_dir}/stage1-holders.log"
  fi
  code=0
  # The listing is taken after stage1-routed, so it is the routed snapshot's
  # objects and is compared against that snapshot's watermark.
  stage1_whole_figure holders stage1.routed_catalog.watermark_hour
  line="$(py stage1-holders "${out_dir}/holders.json" "${out_dir}/stage1-unrouted/diagnostics.json" \
    "${out_dir}/stage1-routed/diagnostics.json" "$list_file" "$STAGE1_FIGURE" "$bucket" \
    "routed: listed after stage1-routed, objects_above_watermark against stage1.routed_catalog.watermark_hour" \
    ${STAGE1_CLI_SERIES_INDEX_ON:+"series-index"})" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str stage1.holders "failed: ${line:-stage1-holders exited $code}"
    fail_step stage1-holders "${line:-stage1-holders exited $code}"
  fi
  stamp_set stage1.holders "$line"
  step_done stage1-holders
}

# stage1_note KEY OP ARG...: the py op's line stamped as KEY, or why it failed;
# never fatal (the band file is the verdict).
stage1_note() {
  local key="$1" op="$2" code=0 line
  shift 2
  line="$(py "$op" "$@")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str "$key" "failed: ${line:-${op} exited $code}"
    say "${key}: ${line:-${op} exited $code}"
    return 0
  fi
  stamp_set "$key" "$line"
}

# stage1_wait_until STEP EPOCH_S WHY: METRICSBENCH_SLEEP (sleep) until the
# wall clock reaches EPOCH_S.
stage1_wait_until() {
  local now
  now="$(date -u +%s)"
  [ "$now" -lt "$2" ] || return 0
  say "$1: waiting $(($2 - now))s: $3"
  "$SLEEP" "$(($2 - now))" || fail_step "$1" "${SLEEP} $(($2 - now)) failed"
}

# stage1_seal_wait STEP WHY: stage1_wait_until the hour after
# STAGE1_LAST_INGEST_HOUR plus the 5 minute clock-skew allowance and a
# minute's margin, by when that hour is sealed.
stage1_seal_wait() {
  stage1_wait_until "$1" $(((STAGE1_LAST_INGEST_HOUR + 1) * 3600 + 360)) "$2"
}

# stage1_stop STEP: ravel-server stopped, so a --writers-stopped fold or a
# compaction runs with no writer.
stage1_stop() {
  local code=0 log="${out_dir}/${1}.stop.log"
  compose stop ravel-server >"$log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "$log"
    fail_step "$1" "docker compose stop ravel-server exited $code"
  fi
}

# stage1_s3 STEP LOG ARG...: aws ARGs on the createbuckets service (each
# lane's own endpoint and credentials), as the invoking user, with
# <out>/stage1-s3 mounted at /stage1-s3; a failure is STEP's.
stage1_s3() {
  local step="$1" log="$2" code=0 endpoint=()
  shift 2
  [ "$real_s3" -eq 1 ] || endpoint=(--endpoint-url http://s3s:9000)
  mkdir -p "${out_dir}/stage1-s3" || fail_step "$step" "cannot create ${out_dir}/stage1-s3"
  compose run --rm --no-deps -T --user "$(id -u):$(id -g)" -e HOME=/tmp -v "${out_dir}/stage1-s3:/stage1-s3" \
    --entrypoint aws createbuckets ${endpoint[@]+"${endpoint[@]}"} "$@" >"$log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "$log"
    fail_step "$step" "aws $1 $2 exited $code; see $log"
  fi
}

stage1_bucket() {
  if [ "$real_s3" -eq 1 ]; then echo "${real_s3_prefix}-ravel"; else echo ravel-metricsbench; fi
}

# stage1_head_fetch STEP NAME: the tenant's metrics catalog HEAD downloaded
# under <out>/stage1-s3/NAME/ and its sha256 printed into STAGE1_HEAD_SHA.
stage1_head_fetch() {
  local code=0 bucket
  bucket="$(stage1_bucket)"
  rm -rf "${out_dir}/stage1-s3/$2"
  stage1_s3 "$1" "${out_dir}/${1}.$2.log" s3 cp --recursive "s3://${bucket}/t/" "/stage1-s3/$2/t/" \
    --exclude '*' --include '*/catalog/m/HEAD' --only-show-errors
  STAGE1_HEAD_SHA="$(py stage1-head-sha "${out_dir}/stage1-s3/$2")" || code=$?
  [ "$code" -eq 0 ] || fail_step "$1" "${STAGE1_HEAD_SHA:-stage1-head-sha exited $code}"
}

# stage1_head_restore STEP NAME SHA: the HEAD stage1_head_fetch saved under
# NAME put back with `aws s3 cp`, then read back; a read-back whose sha256 is
# not SHA (the saved one) refuses STEP and stamps stage1.extra_hour.
stage1_head_restore() {
  local bucket
  bucket="$(stage1_bucket)"
  stage1_s3 "$1" "${out_dir}/${1}.restore-$2.log" \
    s3 cp --recursive "/stage1-s3/$2/t/" "s3://${bucket}/t/" --only-show-errors
  stage1_head_fetch "$1" "$2-readback"
  if [ "$STAGE1_HEAD_SHA" != "$3" ]; then
    stamp_str stage1.extra_hour "refused: the restored ${2} HEAD reads back as sha256 ${STAGE1_HEAD_SHA}, the saved one is ${3}"
    fail_step "$1" "the restored ${2} HEAD reads back as sha256 ${STAGE1_HEAD_SHA}, not the saved ${3}"
  fi
}

# stage1_control_step: ADR-3694 row 12. ravel-server recreated from
# MB_CONTROL_IMAGE with the unrouted flags on the snapshot the unrouted pass
# read; both images' digests and source commits stamped; the corpus run as
# stage1-control, steady and cold; ravel-server recreated from the main
# image; <out>/stage1-control-compare.json compares the unrouted pass with
# the control per statement (latency ratio, GETs and wire bytes per phase).
stage1_control_step() {
  local code=0 resolved
  export RAVEL_IMAGE="$control_image"
  stage1_recreate stage1-control stage1.control_restart "$STAGE1_CONTROL_FLAGS"
  resolved="$("$DOCKER" image inspect "$control_image" 2>/dev/null | py image-inspect "$control_image")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str stage1.control_image "failed: docker image inspect does not report the digest of ${control_image} (got: ${resolved:-no such image})"
    fail_step stage1-control "docker image inspect does not report the digest of ${control_image}"
  fi
  stamp_set stage1.control_image "$(py stage1-control-image "$STAMPS" "$resolved" "$control_source_commit" \
    "$ravel_image" "$ravel_source_commit")"
  stage1_pass control
  export RAVEL_IMAGE="$ravel_image"
  stage1_recreate stage1-control-restore stage1.control_restore "$STAGE1_UNROUTED_FLAGS"
  step_done stage1-control-restore
  stage1_note stage1.control_compare stage1-control-compare "${out_dir}/stage1-unrouted/diagnostics.json" \
    "${out_dir}/stage1-control/diagnostics.json" "${out_dir}/stage1-control-compare.json"
}

# stage1_extra_hour_step: ADR-3694 row 7. Once the wall clock is past the
# routed snapshot's watermark hour (and the next hour of the profile's scrape
# grid is no more than 5 minutes ahead of it), metricsbench_ingest writes
# that hour to Ravel alone. ravel-server is stopped. The routed HEAD
# stage1_steps saved is put back and read back, and a --writers-stopped fold
# with --key-index-leaves and the label index on is timed from it; its HEAD is
# saved. The leafless HEAD stage1_steps saved before stage1-leaves is put
# back and read back, and the same fold with the leaf-off flag
# (KEY_INDEX_LEAVES_OFF) instead of the leaf switch is timed from it,
# refused unless it reports no key-index switch-off over leaves and no
# key-index leaf written. The leaf-on
# fold's HEAD is then put back and read back, so the later steps read the
# snapshot the leaf-on fold published.
stage1_extra_hour_step() {
  local dir="${out_dir}/stage1-extra-hour" code=0 line watermark target extra_anchor steps end_s
  local fold_on_head off_ms on_ms switch_off
  mkdir -p "$dir" || fail_step stage1-extra-hour-ingest "cannot create $dir"
  stage1_whole_figure extra_hour stage1.routed_catalog.watermark_hour
  watermark="$STAGE1_FIGURE"
  extra_anchor=$((anchor_ms + duration_secs * 1000))
  steps=$((3600 / interval_secs))
  end_s=$(((extra_anchor + (steps - 1) * interval_secs * 1000) / 1000))
  target=$(((watermark + 1) * 3600 + 60))
  [ $((end_s - 300)) -le "$target" ] || target=$((end_s - 300))
  stage1_wait_until stage1-extra-hour-ingest "$target" \
    "the extra hour must land in an ingest hour above watermark_hour ${watermark}, and its last sample no more than 5 minutes ahead"
  "${bin_dir}/metricsbench_ingest" --workload "$WORKLOAD" --profile "$profile" \
    --anchor-ms "$extra_anchor" --steps "$steps" --no-in-process-row --tenant "$RAVEL_TENANT" \
    --max-ingest-secs "$max_ingest_secs" --readback-timeout-secs "$readback_timeout_secs" \
    --ravel-endpoint "${RAVEL_BASE}/api/v1/write" --ravel-tenant "$RAVEL_TENANT" \
    --ravel-query-url "$RAVEL_BASE" --ravel-bearer-token-env "$RAVEL_TOKEN_ENV" \
    >"${dir}/ingest.json" 2>"${dir}/ingest.log" || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${dir}/ingest.log"
    stamp_str stage1.extra_hour_ingest "failed: metricsbench_ingest exited $code"
    fail_step stage1-extra-hour-ingest "metricsbench_ingest exited $code; see ${dir}/ingest.log"
  fi
  STAGE1_LAST_INGEST_HOUR=$(($(date -u +%s) / 3600))
  stamp_set stage1.extra_hour_ingest "{\"report\": \"stage1-extra-hour/ingest.json\", \"system\": \"ravel\", \"anchor_ms\": ${extra_anchor}, \"steps\": ${steps}, \"waited_until\": ${target}, \"ingest_end_hour\": ${STAGE1_LAST_INGEST_HOUR}, \"method\": \"metricsbench_ingest --no-in-process-row with --ravel-endpoint only, the profile's next hour on its scrape grid (anchor_ms + duration_secs)\"}"
  step_done stage1-extra-hour-ingest
  stage1_stop stage1-extra-hour-fold-on
  stage1_head_restore stage1-extra-hour-fold-on head-routed "$STAGE1_ROUTED_HEAD"
  # shellcheck disable=SC2086 # each STAGE1_CLI_*_INDEX_ON is empty or one flag
  stage1_catalog_fold stage1-extra-hour-fold-on stage1.extra_hour_fold_on stage1-fold stage1-extra-hour-fold-on \
    --signal metrics --writers-stopped --key-index-leaves $STAGE1_CLI_LABEL_INDEX_ON $STAGE1_CLI_SERIES_INDEX_ON
  stage1_head_fetch stage1-extra-hour-fold-off head-fold-on
  fold_on_head="$STAGE1_HEAD_SHA"
  stage1_head_restore stage1-extra-hour-fold-off head-leafless "$STAGE1_LEAFLESS_HEAD"
  stage1_catalog_fold stage1-extra-hour-fold-off stage1.extra_hour_fold_off stage1-fold stage1-extra-hour-fold-off \
    --signal metrics --writers-stopped ${KEY_INDEX_LEAVES_OFF:+"$KEY_INDEX_LEAVES_OFF"}
  switch_off="$(py get "$STAMPS" stage1.extra_hour_fold_off.key_index_switch_off_over_leaves)" ||
    fail_step stage1-extra-hour "stage1.extra_hour_fold_off.key_index_switch_off_over_leaves could not be read"
  if [ "$switch_off" != False ]; then
    stamp_str stage1.extra_hour "refused: the leaf-off fold reports key_index_switch_off_over_leaves ${switch_off}, so it did not start from a leafless lineage"
    fail_step stage1-extra-hour "the leaf-off fold reports key_index_switch_off_over_leaves ${switch_off}, want false"
  fi
  stage1_no_leaves_written stage1-extra-hour stage1.extra_hour_fold_off stage1.extra_hour
  stage1_head_restore stage1-extra-hour head-fold-on "$fold_on_head"
  rm -rf "${out_dir}/stage1-s3"
  stage1_inspect stage1-extra-hour stage1-extra-hour.inspect.txt
  stage1_list stage1-extra-hour stage1-extra-hour.objects.jsonl
  off_ms="$(py get "$STAMPS" stage1.extra_hour_fold_off.wall_ms)" || fail_step stage1-extra-hour "stage1.extra_hour_fold_off.wall_ms could not be read"
  on_ms="$(py get "$STAMPS" stage1.extra_hour_fold_on.wall_ms)" || fail_step stage1-extra-hour "stage1.extra_hour_fold_on.wall_ms could not be read"
  code=0
  line="$(py stage1-extra-hour "${out_dir}/stage1-extra-hour-fold-off.json" "${out_dir}/stage1-extra-hour-fold-on.json" \
    "$off_ms" "$on_ms" "$STAGE1_LEAFLESS_HEAD" "$STAGE1_ROUTED_HEAD" "$fold_on_head" \
    "${out_dir}/stage1-extra-hour.inspect.txt" "${out_dir}/stage1-extra-hour.objects.jsonl" \
    "${out_dir}/stage1-routed.inspect.txt")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str stage1.extra_hour "failed: ${line:-stage1-extra-hour exited $code}"
    fail_step stage1-extra-hour "${line:-stage1-extra-hour exited $code}"
  fi
  stamp_set stage1.extra_hour "$line"
  stage1_recreate stage1-extra-hour stage1.extra_hour_restart "$STAGE1_ROUTED_FLAGS"
  step_done stage1-extra-hour
}

# stage1_l1_step: ADR-3694 row 6. Once the last ingest hour is sealed,
# ravel-server stopped, `maintain compact-tenant` compacts the tenant's
# sealed metrics hours to L1, a --writers-stopped fold with the label index
# publishes them, the listing stamps the L0 and L1 objects, and the corpus
# runs routed as stage1-l1; <out>/stage1-l1-compare.json compares its hashes
# with stage1-routed's.
stage1_l1_step() {
  local code=0 t0 t1 line held
  local cmd="ravel-cli maintain compact-tenant --tenant ${RAVEL_TENANT} --signal metrics --shards ${RAVEL_SHARDS} --max-flush-lifetime 0s --late-commit-fence off${l1_max_part_bytes:+ --max-l1-part-bytes ${l1_max_part_bytes}}"
  stage1_seal_wait stage1-l1-compact "compaction takes only hours sealed past the 5 minute clock-skew allowance"
  stage1_stop stage1-l1-compact
  t0="$(now_ms)"
  RAVEL_IMAGE="$ravel_image" compose run --rm --no-deps -T ravel-qualify \
    --store s3 --tenant-hash-unkeyed maintain compact-tenant \
    --tenant "$RAVEL_TENANT" --signal metrics --shards "$RAVEL_SHARDS" --max-flush-lifetime 0s --late-commit-fence off \
    ${l1_max_part_bytes:+--max-l1-part-bytes "$l1_max_part_bytes"} \
    >"${out_dir}/stage1-l1-compact.txt" 2>"${out_dir}/stage1-l1-compact.log" || code=$?
  t1="$(now_ms)"
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/stage1-l1-compact.log"
    stamp_str stage1.l1_compact "failed: ${cmd} exited $code"
    fail_step stage1-l1-compact "${cmd} exited $code; see ${out_dir}/stage1-l1-compact.log"
  fi
  code=0
  line="$(py stage1-compact "${out_dir}/stage1-l1-compact.txt" "$((t1 - t0))" "$cmd")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str stage1.l1_compact "failed: $line"
    fail_step stage1-l1-compact "$line"
  fi
  stamp_set stage1.l1_compact "$line"
  held="$(py get "$STAMPS" stage1.l1_compact.held_reader_bound)" ||
    fail_step stage1-l1-compact "stage1.l1_compact.held_reader_bound could not be read"
  if [ "$held" -gt 0 ]; then
    fail_step stage1-l1-compact "compact-tenant held ${held} bucket(s) (held_reader_bound: ${held}): the run compacted fewer buckets than planned"
  fi
  step_done stage1-l1-compact
  # shellcheck disable=SC2086 # each STAGE1_CLI_*_INDEX_ON is empty or one flag
  stage1_catalog_fold stage1-l1-fold stage1.l1_fold stage1-fold stage1-l1-fold \
    --signal metrics --writers-stopped --key-index-leaves $STAGE1_CLI_LABEL_INDEX_ON $STAGE1_CLI_SERIES_INDEX_ON
  stage1_recreate stage1-l1 stage1.l1_restart "$STAGE1_ROUTED_FLAGS"
  stage1_list stage1-l1 stage1-l1.objects.jsonl
  code=0
  line="$(py stage1-l1 "${out_dir}/stage1-l1.objects.jsonl")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str stage1.l1_objects "failed: $line"
    fail_step stage1-l1 "$line"
  fi
  stamp_set stage1.l1_objects "$line"
  if [ "$ravel_only" -eq 1 ]; then
    stage1_catalog_state l1
    ravel_only_catalog l1 stage1-l1
    stamp_str stage1.l1 "skipped: Ravel-only diagnostic: no Prometheus oracle to pass against; readback-l1 times the listing instead"
    stamp_str stage1.l1_compare "skipped: Ravel-only diagnostic: there is no routed pass to compare with"
    step_done stage1-l1
    stamp_str stage1.l1_not_measured "ADR-3694 row 6 bounds this run does not check: peak container memory under 8 GiB, scan GETs and scan wire bytes against the unbatched call's (the Ravel-only diagnostic runs no pass)"
    return 0
  fi
  stage1_pass l1
  stage1_note stage1.l1_compare stage1-hash-compare "${out_dir}/stage1-routed/diagnostics.json" \
    "${out_dir}/stage1-l1/diagnostics.json" "${out_dir}/stage1-l1-compare.json" routed l1
  stamp_str stage1.l1_not_measured "ADR-3694 row 6 bounds this run does not check: peak container memory under 8 GiB (no memory sample covers the L1 pass), scan GETs at most the unbatched call's plus one per split run and scan wire bytes at most the unbatched call's (no unbatched reference runs; each L1 record's phases are recorded)"
}

# stage1_maintain_alive NAME KEY_FILE REQUEST_ID WHEN: returns while the
# maintain container NAME is running; otherwise copies its log, removes it
# and the record key, and fails stage1-erasure-rewrite naming WHEN.
stage1_maintain_alive() {
  local name="$1" key_file="$2" request_id="$3" when="$4" code=0 cstate
  cstate="$("$DOCKER" inspect --format '{{.State.Status}}' "$name" 2>/dev/null)" || code=$?
  [ "$code" -ne 0 ] || [ "$cstate" != running ] || return 0
  "$DOCKER" logs "$name" >"${out_dir}/stage1-erasure-maintain.log" 2>&1 || true
  "$DOCKER" rm -f "$name" >>"${out_dir}/stage1-erasure-maintain.rm.log" 2>&1 || true
  rm -f "$key_file"
  STAGE1_KEY_FILE=""
  stamp_str stage1.erasure_rewrite "failed: the maintain container is ${cstate:-not inspectable (docker inspect exited $code)} ${when}, before erase status said COMPLETED"
  fail_step stage1-erasure-rewrite "the maintain container ${name} is ${cstate:-not inspectable (docker inspect exited $code)} ${when} and erasure ${request_id} is not COMPLETED; see ${out_dir}/stage1-erasure-maintain.log"
}

# stage1_erasure_step: ADR-3694 row 8, last, since it removes a subject's
# series from the tenant. A reference pass runs the corpus with every
# selector excluding the subject, and the data objects are listed; the
# erasure is submitted; the pending pass runs the corpus as written and must
# answer as the reference with no label-index prune; a one-off `ravel-server
# --mode maintain` container starts and runs the rewrite until `erase status`
# says COMPLETED, polled from the seal deadline on; a fold, an inspect and a
# second listing then show which hours the rewrite replaced and whether any
# part or leaf from before the erasure is still referenced over one.
stage1_erasure_step() {
  local code=0 line request_id key_file i state="" submit_s deadline_s wait_from_s maintain_s
  local matcher="${STAGE1_ERASURE_LABEL}=${STAGE1_ERASURE_VALUE}" name="metricsbench-stage1-maintain"
  local corpus="${out_dir}/stage1-erasure-reference.corpus.json" status_file="${out_dir}/stage1-erasure-status.txt"
  line="$(py stage1-erasure-corpus "$CORPUS" "$corpus" "$STAGE1_ERASURE_LABEL" "$STAGE1_ERASURE_VALUE")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str stage1.erasure_corpus "failed: $line"
    fail_step stage1-erasure-reference "$line"
  fi
  stamp_set stage1.erasure_corpus "$line"
  STAGE1_PASS_CORPUS="$corpus" stage1_pass erasure_reference
  stage1_note stage1.erasure_subject stage1-hash-compare "${out_dir}/stage1-routed/diagnostics.json" \
    "${out_dir}/stage1-erasure-reference/diagnostics.json" "${out_dir}/stage1-erasure-subject.json" \
    routed erasure_reference
  # The extra-hour and l1 arms change the snapshot after the routed pass, so
  # the reference then routes over different parts and its prunes may differ.
  local changed="" arm
  for arm in extra_hour l1; do
    if stage1_arm_on "$arm"; then changed="${changed:+${changed}, }${arm//_/-}"; fi
  done
  if [ -z "$changed" ]; then
    stamp_str stage1.erasure_reference_snapshot routed
  else
    stamp_str stage1.erasure_reference_snapshot "changed: ${changed} (run after the routed pass, so the reference pass reads a snapshot the routed pass did not)"
  fi
  stage1_list stage1-erasure-submit stage1-erasure-reference.objects.jsonl
  request_id="$(python3 -I -c 'import uuid; print(uuid.uuid4())')"
  code=0
  RAVEL_IMAGE="$ravel_image" compose run --rm --no-deps -T ravel-qualify \
    --store s3 --tenant-hash-unkeyed erase submit --tenant "$RAVEL_TENANT" --signal metrics \
    --matcher "$matcher" --request-id "$request_id" --reason "metricsbench stage1 erasure arm" \
    >"${out_dir}/stage1-erasure-submit.txt" 2>"${out_dir}/stage1-erasure-submit.log" || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/stage1-erasure-submit.log"
    stamp_str stage1.erasure_submit "failed: ravel-cli erase submit --matcher ${matcher} exited $code"
    fail_step stage1-erasure-submit "ravel-cli erase submit --matcher ${matcher} exited $code"
  fi
  submit_s="$(date -u +%s)"
  stamp_set stage1.erasure_submit "{\"request_id\": \"${request_id}\", \"signal\": \"metrics\", \"matcher\": \"${STAGE1_ERASURE_LABEL}=\\\"${STAGE1_ERASURE_VALUE}\\\"\", \"submitted_at\": \"$(utc_now)\", \"submitted_unix_s\": ${submit_s}, \"file\": \"stage1-erasure-submit.txt\"}"
  step_done stage1-erasure-submit
  stage1_pass erasure_pending
  stage1_note stage1.erasure_compare stage1-hash-compare "${out_dir}/stage1-erasure-reference/diagnostics.json" \
    "${out_dir}/stage1-erasure-pending/diagnostics.json" "${out_dir}/stage1-erasure-compare.json" \
    erasure_reference erasure_pending

  # mktemp creates the key file 0600; the container runs as the invoking
  # user, as stage1_s3 does, so it can read the file through the mount.
  key_file="$(mktemp "${TMPDIR:-/tmp}/metricsbench-maintain.key.XXXXXX")" ||
    fail_step stage1-erasure-rewrite "cannot create the maintain record key file"
  STAGE1_KEY_FILE="$key_file"
  python3 -I -c 'import secrets; print(secrets.token_hex(32))' >"$key_file" || {
    rm -f "$key_file"
    fail_step stage1-erasure-rewrite "cannot write the maintain record key"
  }
  code=0
  # shellcheck disable=SC2086 # STAGE1_MAINTAIN_FLAGS is a word list
  compose run -d --no-deps --user "$(id -u):$(id -g)" --name "$name" --entrypoint /usr/local/bin/ravel-server \
    -v "${key_file}:/maintain.key:ro" ravel-server \
    $STAGE1_MAINTAIN_FLAGS \
    >"${out_dir}/stage1-erasure-maintain.log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    rm -f "$key_file"
    show_log "${out_dir}/stage1-erasure-maintain.log"
    stamp_str stage1.erasure_rewrite "failed: the maintain container did not start (docker compose run -d exited $code)"
    fail_step stage1-erasure-rewrite "docker compose run -d ... ravel-server --mode maintain exited $code"
  fi
  maintain_s="$(date -u +%s)"
  stamp_set stage1.erasure_maintain "{\"command\": \"ravel-server ${STAGE1_MAINTAIN_FLAGS}\", \"user\": \"$(id -u):$(id -g)\", \"started_unix_s\": ${maintain_s}, \"note\": \"/maintain.key is a throwaway record key, created 0600, mounted read-only and removed when the step ends; the container starts right after the pending pass, is checked running 60 s later, before the seal wait, and at every erase status poll, and runs through the seal wait; no ravel-server flag turns compaction off, so each maintain tick (services/ravel-server/src/maintain.rs run_tick) also runs retention, compaction, the GC sweep and the catalog-object sweeps over the tenant\"}"
  "$SLEEP" 60 || fail_step stage1-erasure-rewrite "${SLEEP} 60 failed"
  stage1_maintain_alive "$name" "$key_file" "$request_id" "60 s after it started"

  # The rewrite cannot complete before every hour in the request's scope
  # seals: its end plus max_flush_lifetime plus the clock-skew allowance
  # (crates/ravel-maintain/src/erasure_rewrite.rs ack_open_ingest_hours,
  # seal_margin_ns). bucket_in_scope_at_ack (erasure_rewrite.rs:2747-2756)
  # also puts the next hour in scope when it starts within the clock-skew
  # allowance of the acknowledgement, so the last hour in scope is the one
  # holding submit_s + 300. Reading the clock after the submit returns can
  # only name that hour or a later one.
  deadline_s=$((((submit_s + ERASURE_CLOCK_SKEW_S) / 3600 + 1) * 3600 + ERASURE_MAX_FLUSH_LIFETIME_S + ERASURE_CLOCK_SKEW_S))
  wait_from_s="$(date -u +%s)"
  stage1_wait_until stage1-erasure-rewrite "$deadline_s" \
    "the last hour in the erasure's scope at acknowledgement seals at its end plus max_flush_lifetime plus the clock-skew allowance"
  stamp_set stage1.erasure_seal_wait "{\"submitted_unix_s\": ${submit_s}, \"deadline_unix_s\": ${deadline_s}, \"sleep_s\": $((deadline_s > wait_from_s ? deadline_s - wait_from_s : 0)), \"waited_s\": $(($(date -u +%s) - wait_from_s)), \"basis\": \"deadline = the end of the ingest hour holding submit + clock_skew_allowance (bucket_in_scope_at_ack, crates/ravel-maintain/src/erasure_rewrite.rs:2747-2756) + max_flush_lifetime ${ERASURE_MAX_FLUSH_LIFETIME_S}s (crates/ravel-maintain/src/config.rs DEFAULT_MAX_FLUSH_LIFETIME_NS) + clock_skew_allowance ${ERASURE_CLOCK_SKEW_S}s (DEFAULT_CLOCK_SKEW_ALLOWANCE_NS); the pending pass ran first, then the maintain container started, then METRICSBENCH_SLEEP until the deadline, then the first erase status\"}"

  for ((i = 1; i <= ERASURE_TRIES; i++)); do
    code=0
    RAVEL_IMAGE="$ravel_image" compose run --rm --no-deps -T ravel-qualify \
      --store s3 --tenant-hash-unkeyed erase status --tenant "$RAVEL_TENANT" --signal metrics \
      --request-id "$request_id" >"$status_file" 2>"${out_dir}/stage1-erasure-status.log" || code=$?
    if [ "$code" -eq 0 ] && grep -q "^${request_id}: COMPLETED" "$status_file"; then
      state=COMPLETED
      break
    fi
    stage1_maintain_alive "$name" "$key_file" "$request_id" "at poll ${i}"
    "$SLEEP" "$ERASURE_INTERVAL"
  done
  "$DOCKER" logs "$name" >"${out_dir}/stage1-erasure-maintain.log" 2>&1 || true
  "$DOCKER" rm -f "$name" >>"${out_dir}/stage1-erasure-maintain.rm.log" 2>&1 || true
  rm -f "$key_file"
  STAGE1_KEY_FILE=""
  if [ "$state" != COMPLETED ]; then
    stamp_str stage1.erasure_rewrite "failed: erase status did not say COMPLETED after ${ERASURE_TRIES} tries ${ERASURE_INTERVAL}s apart"
    fail_step stage1-erasure-rewrite "erasure ${request_id} not COMPLETED after ${ERASURE_TRIES} tries ${ERASURE_INTERVAL}s apart; see ${status_file}"
  fi
  code=0
  line="$(py stage1-erasure-status "$status_file" "$request_id")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str stage1.erasure_rewrite "failed: ${line:-stage1-erasure-status exited $code}"
    fail_step stage1-erasure-rewrite "${line:-stage1-erasure-status exited $code}"
  fi
  stamp_set stage1.erasure_rewrite "$line"
  stamp_str stage1.erasure_rewrite.path "a one-off ravel-server --mode maintain container (${name}, --maintain-tenant ${RAVEL_TENANT} --disable-fold), removed once erase status said COMPLETED"
  step_done stage1-erasure-rewrite
  stage1_stop stage1-erasure-fold
  # shellcheck disable=SC2086 # each STAGE1_CLI_*_INDEX_ON is empty or one flag
  stage1_catalog_fold stage1-erasure-fold stage1.erasure_fold stage1-fold stage1-erasure-fold \
    --signal metrics --writers-stopped --key-index-leaves $STAGE1_CLI_LABEL_INDEX_ON $STAGE1_CLI_SERIES_INDEX_ON
  stage1_catalog_state erasure
  stage1_list stage1-erasure stage1-erasure.objects.jsonl
  code=0
  line="$(py stage1-erasure-leaves "${out_dir}/stage1-erasure-reference.inspect.txt" \
    "${out_dir}/stage1-erasure.inspect.txt" "${out_dir}/stage1-erasure-reference.objects.jsonl" \
    "${out_dir}/stage1-erasure.objects.jsonl")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str stage1.erasure_leaves "failed: $line"
    fail_step stage1-erasure "$line"
  fi
  stamp_set stage1.erasure_leaves "$line"
  stamp_str stage1.erasure_sweep "not checked: the erasure's physical sweep waits out the protection horizon, which is longer than a run"
  step_done stage1-erasure
}

# stage1_steps: after readback-folded, the Stage 1 steps in their order.
stage1_steps() {
  local k arm
  if [ "$INGEST_FAILED" -eq 1 ] || [ "$FOLDED_RAN" -eq 0 ]; then
    local why="the ingest verification failed, so the run is a diagnostic already"
    [ "$INGEST_FAILED" -eq 1 ] || why="the folded steps were skipped: ${FOLDED_SKIPPED}"
    for k in $STAGE1_KEYS; do
      stamp_str "stage1.${k}" "skipped: $why"
    done
    for arm in $STAGE1_ARMS; do
      if stage1_arm_on "$arm"; then
        for k in $(stage1_arm_keys "$arm"); do
          stamp_str "stage1.${k}" "skipped: $why"
        done
      fi
    done
    say "stage1 steps skipped: $why"
    return 0
  fi
  # The background fold goes off before the run's own fold and stays off: each
  # later recreate keeps --disable-fold.
  stage1_recreate stage1-fold stage1.fold_restart "$STAGE1_UNROUTED_FLAGS"
  stamp_str stage1.background_fold "off from stage1-fold onward: ravel-server was recreated with --disable-fold before stage1-fold, and every later Stage 1 recreate (stage1.unrouted_restart, stage1.restart) passes it too, so only stage1-fold and stage1-leaves change the snapshot the passes read"
  stage1_catalog_fold stage1-fold stage1.fold stage1-fold stage1-fold --signal metrics \
    ${KEY_INDEX_LEAVES_OFF:+"$KEY_INDEX_LEAVES_OFF"}
  stage1_no_leaves_written stage1-unrouted stage1.fold stage1.unrouted
  stage1_recreate stage1-unrouted stage1.unrouted_restart "$STAGE1_UNROUTED_FLAGS"
  stage1_pass unrouted
  # The arms that change the tenant (a new hour, L1 rewrites, an erasure) run
  # after every pass that reads the original snapshot.
  [ "$arm_control" -eq 0 ] || stage1_control_step
  # The extra-hour arm times its leaf-off fold from the HEAD no leaf was ever
  # built on, and its leaf-on fold from the routed one; both are kept under
  # <out>/stage1-s3 until that arm ends.
  if [ "$arm_extra_hour" -eq 1 ]; then
    stage1_head_fetch stage1-leaves head-leafless
    STAGE1_LEAFLESS_HEAD="$STAGE1_HEAD_SHA"
  fi
  # shellcheck disable=SC2086 # each STAGE1_CLI_*_INDEX_ON is empty or one flag
  stage1_catalog_fold stage1-leaves stage1.leaves stage1-leaves stage1-leaves \
    --rebuild-key-index --signal metrics $STAGE1_CLI_LABEL_INDEX_ON $STAGE1_CLI_SERIES_INDEX_ON
  [ "$series_index" -eq 0 ] || stage1_leaves_series_stamp
  if [ "$arm_extra_hour" -eq 1 ]; then
    stage1_head_fetch stage1-restart head-routed
    STAGE1_ROUTED_HEAD="$STAGE1_HEAD_SHA"
  fi
  stage1_recreate stage1-restart stage1.restart "$STAGE1_ROUTED_FLAGS"
  step_done stage1-restart
  stage1_pass routed
  stage1_compare
  stage1_holders_step
  STAGE1_LAST_INGEST_HOUR="$INGEST_END_HOUR"
  [ "$arm_extra_hour" -eq 0 ] || stage1_extra_hour_step
  [ "$arm_l1" -eq 0 ] || stage1_l1_step
  [ "$arm_erasure" -eq 0 ] || stage1_erasure_step
}

# image_step: the Ravel image as docker image inspect resolves it, stamped as
# ravel_image.resolved.
image_step() {
  local code=0 resolved
  if [ "$ravel_image_kind" = "local-build" ]; then
    resolved="$("$DOCKER" image inspect "$ravel_image" 2>/dev/null |
      py image-inspect-local "$ravel_image" "$ravel_image_id")" || code=$?
    [ -n "$resolved" ] && stamp_set ravel_image.resolved "$resolved"
    [ "$code" -eq 0 ] ||
      fail_step image "docker image inspect of $ravel_image no longer reports Id $ravel_image_id"
  else
    resolved="$("$DOCKER" image inspect "$ravel_image" 2>/dev/null | py image-inspect "$ravel_image")" || code=$?
    [ -n "$resolved" ] && stamp_set ravel_image.resolved "$resolved"
    [ "$code" -eq 0 ] ||
      fail_step image "docker image inspect of $ravel_image did not list the digest the reference names"
  fi
  step_done image
}

# ravel_only_ingest: step ingest of the Ravel-only shape, the Ravel row
# alone. A read-back the server refused with 422, or whose listing reached its
# query deadline, is stamped and the run goes on, since the read-back steps
# after it time that same listing.
ravel_only_ingest() {
  local code=0 line verdict ms
  "${bin_dir}/metricsbench_ingest" --workload "$WORKLOAD" --profile "$profile" --anchor-ms "$anchor_ms" \
    --no-in-process-row --tenant "$RAVEL_TENANT" \
    --max-ingest-secs "$max_ingest_secs" --readback-timeout-secs "$readback_timeout_secs" \
    --ravel-endpoint "${RAVEL_BASE}/api/v1/write" --ravel-tenant "$RAVEL_TENANT" \
    --ravel-query-url "$RAVEL_BASE" --ravel-bearer-token-env "$RAVEL_TOKEN_ENV" \
    >"${out_dir}/ingest.json" 2>"${out_dir}/ingest.log" || code=$?
  INGEST_END_HOUR=$(($(date -u +%s) / 3600))
  line="$(py ravel-only-ingest "${out_dir}/ingest.json" "$code")" || {
    show_log "${out_dir}/ingest.log"
    stamp_str ravel_only.ingest_readback "failed: ${line}"
    fail_step ingest "$line"
  }
  stamp_set ravel_only.ingest_readback "$line"
  verdict="$(py get "$STAMPS" ravel_only.ingest_readback.verdict)"
  ms="$(py get "$STAMPS" ravel_only.ingest_readback.series_query_ms)"
  case "$verdict" in
    "refused (budget)") say "ingest: the Ravel read-back's series listing was refused (budget) after ${ms} ms" ;;
    deadline) say "ingest: the Ravel read-back's series listing reached the server's query deadline after ${ms} ms" ;;
  esac
  step_done ingest
}

# ravel_only_readback STATE: step readback-STATE (l0 or l1), the Ravel row
# read back alone between two scrapes of Ravel's /metrics, stamped as
# ravel_only.STATE.readback with its verdict and series_query_ms repeated
# beside it. Fails on a mismatch, an error, or a figure it did not produce;
# a listing refused (budget) or past the server's query deadline goes on.
ravel_only_readback() {
  local state="$1" step="readback-$1" code=0 stamp_code=0 stamp verdict ms
  local before="${out_dir}/ravel-metrics-before-readback-${1}.txt" before_arg
  local after="${out_dir}/ravel-metrics-after-readback-${1}.txt" after_arg
  before_arg="$before"
  scrape_ravel_metrics "$before" || before_arg=""
  "${bin_dir}/metricsbench_ingest" --readback-only --ingest-report "$RAVEL_ONLY_INGEST_REPORT" \
    --readback-system ravel --workload "$WORKLOAD" --profile "$profile" --anchor-ms "$anchor_ms" \
    --ravel-query-url "$RAVEL_BASE" --ravel-bearer-token-env "$RAVEL_TOKEN_ENV" \
    --readback-timeout-secs "$readback_timeout_secs" --readback-settle-secs "$READBACK_SETTLE_SECS" \
    --ravel-metrics-url "${RAVEL_BASE}/metrics" \
    >"${out_dir}/readback-${state}.json" 2>"${out_dir}/readback-${state}.log" || code=$?
  after_arg="$after"
  scrape_ravel_metrics "$after" || after_arg=""
  stamp="$(py ravel-only-readback "${out_dir}/readback-${state}.json" "$code" "$before_arg" "$after_arg")" ||
    stamp_code=$?
  [ -n "$stamp" ] || fail_step "$step" "the read-back on the ${state} catalog could not be stamped (ravel-only-readback exited ${stamp_code})"
  stamp_set "ravel_only.${state}.readback" "$stamp"
  # The bucket ravel-server read, so each GET delta names the store it counts.
  stamp_str "ravel_only.${state}.readback.bucket" "$(stage1_bucket)"
  verdict="$(py get "$STAMPS" "ravel_only.${state}.readback.verdict")"
  stamp_str "ravel_only.${state}.verdict" "$verdict"
  ms="$(py get "$STAMPS" "ravel_only.${state}.readback.series_query_ms")"
  [ "$ms" != None ] || ms=null
  stamp_set "ravel_only.${state}.series_query_ms" "$ms"
  case "$verdict" in
    matched)
      [ "$code" -eq 0 ] ||
        fail_step "$step" "metricsbench_ingest --readback-only exited $code with a matching read-back"
      ;;
    "refused (budget)") say "${step}: the series listing was refused (budget) after ${ms} ms" ;;
    deadline) say "${step}: the series listing reached the server's query deadline after ${ms} ms" ;;
    *)
      show_log "${out_dir}/readback-${state}.log"
      fail_step "$step" "metricsbench_ingest --readback-only exited $code, verdict ${verdict}: $(py get "$STAMPS" "ravel_only.${state}.readback.error")"
      ;;
  esac
  [ "$stamp_code" -eq 0 ] ||
    fail_step "$step" "miss: the read-back on the ${state} catalog produced no $(py get "$STAMPS" "ravel_only.${state}.readback.missing")"
  step_done "$step"
}

# ravel_only_objects STATE: step objects-STATE, the catalog listing's L0 and
# L1 data objects (ravel_only.STATE.catalog_objects), then the bucket counted
# by kind (ravel_only.STATE.objects). --ravel-objects-band bounds the L0
# count, before any compaction.
ravel_only_objects() {
  local state="$1" step="objects-$1" band="" code=0 line then=""
  [ "$state" != l0 ] || band="$objects_band"
  [ "$resume" -eq 0 ] || [ "$state" != l1 ] || then=resume_l1_parts
  stage1_list "$step" "ravel-only-${state}.objects.jsonl"
  line="$(py stage1-l1 "${out_dir}/ravel-only-${state}.objects.jsonl")" || code=$?
  [ "$code" -eq 0 ] || fail_step "$step" "$line"
  stamp_set "ravel_only.${state}.catalog_objects" "$line"
  count_ravel_objects "$step" "-${state}" "ravel_only.${state}.objects" "$band" "$then"
}

# resume_l1_parts: in a resumed run, the L1 parts the folded catalog publishes
# against the m/l1 keys objects-l1 counted, stamped as ravel_only.l1.l1_parts.
resume_l1_parts() {
  local code=0 line
  line="$(py resume-l1-parts "$STAMPS")" || code=$?
  case "$code" in
    0 | 3) stamp_set ravel_only.l1.l1_parts "$line" ;;
    *) stamp_str ravel_only.l1.l1_parts "failed: $line" ;;
  esac
  [ "$code" -eq 0 ] ||
    fail_step objects-l1 "the bucket's m/l1 keys do not account for the published L1 parts: ${line}"
}

# ravel_only_catalog STATE STEP [INSPECT FOLD_REPORT]: the catalog state
# readback-STATE is about to read, from the inspect stage1_catalog_state STATE
# wrote (or INSPECT) and the fold and restart stamps before it, stamped as
# ravel_only.STATE.catalog, with postings_built from the fold's report (or
# FOLD_REPORT). A snapshot that does not cover the ingest refuses the
# read-back: STEP fails (exit 70) and ravel_only.STATE.readback names what is
# missing.
ravel_only_catalog() {
  local state="$1" step="$2" code=0 line uncovered postings
  local inspect="${3:-${out_dir}/stage1-${1}.inspect.txt}" report="${4:-${out_dir}/stage1-${1}-fold.json}"
  postings="$(py ravel-only-postings "$report")" || postings=null
  stamp_set "ravel_only.${state}.postings_built" "${postings:-null}"
  line="$(py ravel-only-catalog "$STAMPS" "$state" "$INGEST_END_HOUR" "$inspect")" ||
    code=$?
  case "$code" in
    0) stamp_set "ravel_only.${state}.catalog" "$line" ;;
    3)
      stamp_set "ravel_only.${state}.catalog" "$line"
      uncovered="$(py get "$STAMPS" "ravel_only.${state}.catalog.uncovered")"
      # A resumed run's readback-l0 ran in the source run, not here.
      [ "$resume" -eq 1 ] && [ "$state" = l0 ] ||
        stamp_str "ravel_only.${state}.readback" "refused: the ${state} catalog does not cover the ingest: ${uncovered}"
      fail_step "$step" "refused: readback-${state} would read a catalog that does not cover the ingest: ${uncovered}"
      ;;
    *)
      stamp_str "ravel_only.${state}.catalog" "failed: ${line:-ravel-only-catalog exited ${code}}"
      fail_step "$step" "refused: ${line:-ravel-only-catalog exited ${code}}"
      ;;
  esac
}

# ravel_only_l0_catalog: steps stage1-l0-fold and stage1-l0, the L0 catalog
# brought to the state stage1-l1-fold and stage1-l1 bring the L1 one to:
# ravel-server stopped, the last ingest hour sealed, the same writers-stopped
# fold with the label index on, ravel-server recreated with the same flags,
# then the snapshot stamped and checked against the ingest.
ravel_only_l0_catalog() {
  stage1_stop stage1-l0-fold
  stage1_seal_wait stage1-l0-fold "the fold seals the last ingest hour only past the 5 minute clock-skew allowance"
  # shellcheck disable=SC2086 # each STAGE1_CLI_*_INDEX_ON is empty or one flag
  stage1_catalog_fold stage1-l0-fold stage1.l0_fold stage1-fold stage1-l0-fold \
    --signal metrics --writers-stopped --key-index-leaves $STAGE1_CLI_LABEL_INDEX_ON $STAGE1_CLI_SERIES_INDEX_ON
  stage1_recreate stage1-l0 stage1.l0_restart "$STAGE1_ROUTED_FLAGS"
  stage1_catalog_state l0
  ravel_only_catalog l0 stage1-l0
  step_done stage1-l0
}

# run_ravel_only: the Ravel-only shape (--ravel-only). ravel-server and what
# it depends on come up, never a comparator; the listing is timed on the L0
# catalog, the tenant compacted to L1 and folded, and timed again.
ravel_only_skip_stamps() {
  local key why="not applicable: Ravel-only diagnostic"
  local skip="skipped: Ravel-only diagnostic: the query step needs the Prometheus oracle"
  stamp_str in_process_row skipped
  stamp_str comparator_images "${why}: no comparator starts"
  stamp_str mimir_readiness "${why}: no Mimir starts"
  stamp_str ravel_catalog_fold "${why}: no query step reads the fold gauge"
  stamp_str object_spans "${why}: the object spans step runs after the query step"
  stamp_str cold_ravel_diagnostic "${why}: the cold pass runs the query corpus"
  stamp_str query "$skip"
  stamp_str query_scrapes "$skip"
  for key in $STAGE1_KEYS; do
    stamp_str "stage1.${key}" "skipped: Ravel-only diagnostic: the l1 arm runs alone"
  done
}

run_ravel_only() {
  local code=0 line why="not applicable: Ravel-only diagnostic"
  ravel_only_skip_stamps
  stamp_str ravel_catalog_fold_writers_stopped "${why}: stage1-l0-fold and stage1-l1-fold are the run's writers-stopped folds (stage1.l0_fold, stage1.l1_fold)"
  stamp_str ravel_restart "${why}: stage1-l0-fold and stage1-l1-compact stop ravel-server, stage1-l0 and stage1-l1 recreate it (stage1.l0_restart, stage1.l1_restart)"
  stamp_str readback_folded "${why}: readback-l0 and readback-l1 read back instead (ravel_only.l0.readback, ravel_only.l1.readback)"
  stamp_str ravel_objects "${why}: objects-l0 and objects-l1 count instead (ravel_only.l0.objects, ravel_only.l1.objects)"
  stamp_str stage1.background_fold "on, with the label index, from up until stage1-l0-fold stops ravel-server; stage1-l0 and stage1-l1 recreate ravel-server with --disable-fold, so only stage1-l0-fold changes the snapshot readback-l0 reads and only stage1-l1-fold the one readback-l1 reads"

  if [ "$real_s3" -eq 1 ]; then
    stamp_real_s3_object_store
  else
    fetch_s3s_fs
  fi
  fold_flags_step
  stage1_label_index_flags
  # Every fold of the run builds the metrics label index, the background one
  # included, so the L0 parts carry it as the L1 parts do.
  STAGE1_UP_FLAGS="${STAGE1_ROUTED_FLAGS#--disable-fold }"
  export RAVEL_SERVER_EXTRA_FLAGS="$STAGE1_UP_FLAGS"
  stamp_str stage1.server_flags_up "$STAGE1_UP_FLAGS"

  STACK_UP=1
  compose up -d ravel-server >"${out_dir}/compose-up.log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/compose-up.log"
    fail_step up "docker compose up -d ravel-server exited $code"
  fi
  step_done up

  check_one_shot createbuckets
  check_one_shot ravel-qualify
  step_done qualify

  image_step

  wait_ready ravel "${RAVEL_BASE}/api/v1/status/buildinfo"
  step_done ready

  export "${RAVEL_TOKEN_ENV}=${RAVEL_TOKEN_VALUE}"
  ravel_only_ingest
  STAGE1_LAST_INGEST_HOUR="$INGEST_END_HOUR"
  ravel_only_l0_catalog
  ravel_only_objects l0
  ravel_only_readback l0
  stage1_l1_step
  ravel_only_differences
  ravel_only_objects l1
  ravel_only_readback l1
}

# ravel_only_differences: ravel_only.differences, after stage1-l1.
ravel_only_differences() {
  local code=0 line
  line="$(py ravel-only-differences "$STAMPS")" || code=$?
  [ "$code" -eq 0 ] || fail_step stage1-l1 "$line"
  stamp_set ravel_only.differences "$line"
  [ "$(py get "$STAMPS" ravel_only.differences.attributable_to_compaction)" = True ] ||
    say "stage1-l1: readback-l0 and readback-l1 differ in more than catalog level: $(py get "$STAMPS" ravel_only.differences.differs)"
}

# run_ravel_only_resume: the Ravel-only shape resumed at stage1-l1-compact
# (--resume-l1-from DIR --resume-source-run RUN_ID) on the bucket a source run
# left. createbuckets never runs, since it refuses a bucket that holds an
# object; the inherited L0 state is checked against the source's out-dir
# before ravel-server starts, and ravel-server starts with --disable-fold, so
# the HEAD stage1-l1-compact reads is the one checked.
run_ravel_only_resume() {
  local code=0 line why="not applicable: Ravel-only diagnostic"
  local inherited="inherited: not measured in this run"
  ravel_only_skip_stamps
  stamp_str ravel_catalog_fold_writers_stopped "${why}: stage1-l1-fold is the run's writers-stopped fold (stage1.l1_fold); stage1.l0_fold is the source run's"
  stamp_str ravel_restart "${why}: stage1-l1-compact stops ravel-server and stage1-l1 recreates it (stage1.l1_restart); stage1.l0_restart is the source run's"
  stamp_str readback_folded "${why}: readback-l1 reads back instead (ravel_only.l1.readback); readback-l0 ran in the source run (ravel_only.resume.source_l0)"
  stamp_str ravel_objects "${why}: objects-resume and objects-l1 count instead (ravel_only.l0.objects, ravel_only.l1.objects)"
  stamp_str stage1.background_fold "off from up onward: ravel-server starts with --disable-fold and stage1-l1 recreates it with the same, so only stage1-l1-fold changes the snapshot readback-l1 reads"
  stamp_str ravel_only.ingest_readback "${inherited}: the source run's ingest step wrote the tenant"
  stamp_str ravel_only.l0.readback "$inherited"
  stamp_str ravel_only.l0.series_query_ms "$inherited"
  stamp_str ravel_only.l0.verdict "$inherited"
  stamp_real_s3_object_store
  fold_flags_step
  stage1_label_index_flags
  STAGE1_UP_FLAGS="$STAGE1_ROUTED_FLAGS"
  stamp_str stage1.server_flags_up "$STAGE1_UP_FLAGS"

  STACK_UP=1
  compose run --rm --no-deps -T ravel-qualify >"${out_dir}/qualify.log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/qualify.log"
    fail_step qualify "docker compose run --rm --no-deps -T ravel-qualify (ravel-cli --store s3 store qualify) exited $code"
  fi
  step_done qualify

  RESUME_VERIFY_CHECK=objects
  count_ravel_objects objects-resume -resume ravel_only.l0.objects "$objects_band"
  stamp_str ravel_only.resume.verify.objects "passed: $(py get "$STAMPS" ravel_only.l0.objects.data.count) data objects inside --ravel-objects-band ${objects_band}"
  stamp_set ravel_only.resume.verify.inherited_l1_objects "$(py get "$STAMPS" ravel_only.l0.objects.l1.count)"

  RESUME_VERIFY_CHECK=head_identity
  stage1_inspect resume-verify resume-l0.inspect.txt
  code=0
  line="$(py resume-verify "${resume_dir}/stage1-l0.inspect.txt" "${out_dir}/resume-l0.inspect.txt" "${resume_dir}/stage1-l0-fold.json")" ||
    code=$?
  if [ "$code" -ne 0 ]; then
    RESUME_VERIFY_CHECK="${line%%$'\t'*}"
    fail_step resume-verify "${line#*$'\t'}"
  fi
  while IFS=$'\t' read -r check result; do
    stamp_str "ravel_only.resume.verify.${check}" "$result"
  done <<<"$line"
  code=0
  line="$(py stage1-inspect "${out_dir}/resume-l0.inspect.txt" resume-l0.inspect.txt "ravel-cli catalog inspect --tenant ${RAVEL_TENANT} --signal metrics")" ||
    code=$?
  [ "$code" -eq 0 ] || fail_step resume-verify "$line"
  stamp_set stage1.l0_catalog "$line"
  RESUME_VERIFY_CHECK=head_covers_ingest
  INGEST_END_HOUR="$(py get "$STAMPS" ravel_only.resume.ingest_end_hour)"
  ravel_only_catalog l0 resume-verify "${out_dir}/resume-l0.inspect.txt" "${resume_dir}/stage1-l0-fold.json"
  stamp_str ravel_only.resume.verify.head_covers_ingest "passed: watermark_hour $(py get "$STAMPS" ravel_only.l0.catalog.watermark_hour) reaches ingest_end_hour ${INGEST_END_HOUR} with $(py get "$STAMPS" ravel_only.l0.catalog.entry_count) entries"
  RESUME_VERIFY_CHECK=""
  step_done resume-verify

  export RAVEL_SERVER_EXTRA_FLAGS="$STAGE1_UP_FLAGS"
  code=0
  compose up -d --no-deps ravel-server >"${out_dir}/compose-up.log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/compose-up.log"
    fail_step up "docker compose up -d --no-deps ravel-server exited $code"
  fi
  step_done up

  image_step
  wait_ready ravel "${RAVEL_BASE}/api/v1/status/buildinfo"
  step_done ready
  [ "$(py get "$STAMPS" ravel_only.resume.same_image)" = True ] ||
    say "the source run ${resume_run} ran $(py get "$STAMPS" ravel_only.resume.source_ravel_image), this run ${ravel_image}: readback-l0 and readback-l1 differ in image as well as catalog level"

  export "${RAVEL_TOKEN_ENV}=${RAVEL_TOKEN_VALUE}"
  STAGE1_LAST_INGEST_HOUR="$INGEST_END_HOUR"
  stage1_l1_step
  ravel_only_differences
  ravel_only_objects l1
  ravel_only_readback l1
}

run_diagnostic() {
  local code=0 query at http
  compose_config="$("$DOCKER" compose -f "${here}/docker-compose.yml" config --format json 2>"${out_dir}/override.log")" ||
    fail_step override "docker compose config failed; see ${out_dir}/override.log"
  printf '%s' "$compose_config" | py override "$diag_max_samples" \
    >"${out_dir}/prometheus-max-samples.override.yml" 2>>"${out_dir}/override.log" ||
    fail_step override "could not write the Prometheus override; see ${out_dir}/override.log"
  step_done override

  STACK_UP=1
  compose up -d prometheus >"${out_dir}/compose-up.log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/compose-up.log"
    fail_step up "docker compose up -d prometheus exited $code"
  fi
  step_done up
  local pid
  pid="$(compose ps -a -q prometheus 2>/dev/null)"
  if [ -n "$pid" ]; then
    stamp_set comparator_images "{\"prometheus\": $("$DOCKER" inspect "$pid" 2>/dev/null |
      python3 -I -c 'import json,sys; r=json.load(sys.stdin); print(json.dumps({"container_image": (r[0].get("Config") or {}).get("Image"), "image_id": r[0].get("Image")}))' 2>/dev/null || echo null)}"
  fi
  stamp_str object_store "not applicable: diagnostic run starts no object store"
  stamp_str ravel_catalog_fold "not applicable: diagnostic run starts no Ravel"
  stamp_str mimir_readiness "not applicable: diagnostic run starts no Mimir"
  stamp_str ravel_catalog_fold_writers_stopped "not applicable: diagnostic run starts no Ravel"
  stamp_str ravel_restart "not applicable: diagnostic run starts no Ravel"
  stamp_str readback_folded "not applicable: diagnostic run starts no Ravel"
  stamp_str ravel_objects "not applicable: diagnostic run starts no Ravel"
  stamp_str key_index_leaves_flag "not applicable: diagnostic run starts no Ravel and runs no fold"
  stamp_str query_scrapes "not applicable: diagnostic run starts no Ravel or Mimir and runs no query step"
  stamp_str object_spans "not applicable: diagnostic run starts no Ravel"
  stamp_str cold_ravel_diagnostic "not applicable: diagnostic run starts no Ravel"

  wait_ready prometheus "${PROM_BASE}/-/ready"
  step_done ready
  start_sampler

  # Prometheus is the only row this run needs; an in-process row of the
  # history profile would not fit in memory.
  stamp_str in_process_row skipped
  run_ingest --workload "$WORKLOAD" --profile "$profile" --anchor-ms "$anchor_ms" --no-in-process-row \
    --max-ingest-secs "$max_ingest_secs" --readback-timeout-secs "$readback_timeout_secs" \
    --prometheus-endpoint "${PROM_BASE}/api/v1/write" --prometheus-query-url "$PROM_BASE"

  query="$(py corpus-query "$CORPUS" "$FALSIFICATION_ENTRY")" ||
    fail_step falsification "the corpus has no entry $FALSIFICATION_ENTRY"
  at="$(py newest-time "${out_dir}/ingest.json")" ||
    fail_step falsification "cannot read the newest sample time from ingest.json"
  code=0
  http="$(curl -sS --max-time 300 -o "${out_dir}/falsification-body.json" -w '%{http_code}' \
    --data-urlencode "query=${query}" --data-urlencode "time=${at}" \
    "${PROM_BASE}/api/v1/query" 2>"${out_dir}/falsification.log")" || code=$?
  if [ "$code" -ne 0 ] || [ -z "$http" ] || [ "$http" = "000" ]; then
    fail_step falsification "the instant query to Prometheus failed in transport (curl exit $code)"
  fi
  py falsification "${out_dir}/falsification-body.json" "$http" "${out_dir}/falsification.json" \
    "$FALSIFICATION_ENTRY" "$query" "$at" "$diag_max_samples" "$profile" ||
    fail_step falsification "Prometheus answered HTTP $http with a body that is not JSON"
  step_done falsification

  memory_step
}

run_full() {
  local code=0 line fold
  # Replaced when each capture runs, so a run that ends before one carries
  # why it is missing, never null.
  stamp_str object_spans "not taken: the run ended before the object spans step"
  stamp_str cold_ravel_diagnostic "not taken: the run ended before the cold pass"
  if [ "$real_s3" -eq 1 ]; then
    stamp_real_s3_object_store
  else
    fetch_s3s_fs
  fi
  fold_flags_step
  [ "$stage1" -eq 0 ] || stage1_label_index_flags

  STACK_UP=1
  compose up -d >"${out_dir}/compose-up.log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/compose-up.log"
    fail_step up "docker compose up -d exited $code"
  fi
  step_done up

  check_one_shot createbuckets
  check_one_shot ravel-qualify
  step_done qualify

  image_step

  wait_ready prometheus "${PROM_BASE}/-/ready"
  wait_ready victoriametrics "${VM_BASE}/health"
  wait_ready mimir "${MIMIR_BASE}/ready"
  wait_ready ravel "${RAVEL_BASE}/api/v1/status/buildinfo"
  step_done ready

  start_sampler

  export "${RAVEL_TOKEN_ENV}=${RAVEL_TOKEN_VALUE}"
  # The in-process diagnostic row holds the whole stream in a memory store.
  # That fits ci's 120,000 samples; cardinality and history do not fit beside
  # four engine containers, and the stack's s3s-fs is the engines' own store,
  # so every other profile runs on its portable rows alone. Those runs lose
  # one check: the portable rows' scalar digests are no longer compared with
  # the in-process row's; they are still compared with each other.
  # --tenant is passed either way so --ravel-tenant always has its match.
  if [ "$profile" = "ci" ]; then
    in_process=(--store memory --tenant "$RAVEL_TENANT")
    stamp_str in_process_row present
  else
    in_process=(--no-in-process-row --tenant "$RAVEL_TENANT")
    stamp_str in_process_row skipped
  fi
  CONTINUE_AFTER_FAILED_VERIFICATION=1
  run_ingest --workload "$WORKLOAD" --profile "$profile" --anchor-ms "$anchor_ms" "${in_process[@]}" \
    --max-ingest-secs "$max_ingest_secs" --readback-timeout-secs "$readback_timeout_secs" \
    --ravel-endpoint "${RAVEL_BASE}/api/v1/write" --ravel-tenant "$RAVEL_TENANT" \
    --ravel-query-url "$RAVEL_BASE" --ravel-bearer-token-env "$RAVEL_TOKEN_ENV" \
    --prometheus-endpoint "${PROM_BASE}/api/v1/write" --prometheus-query-url "$PROM_BASE" \
    --victoriametrics-endpoint "${VM_BASE}/api/v1/write" --victoriametrics-query-url "${VM_BASE}/prometheus" \
    --mimir-endpoint "${MIMIR_BASE}/api/v1/push" --mimir-query-url "${MIMIR_BASE}/prometheus"
  INGEST_END_HOUR=$(($(date -u +%s) / 3600))

  code=0
  line="$(py mimir-readiness "${out_dir}/ingest.json")" || code=$?
  if [ "$code" -ne 0 ] && [ "$INGEST_FAILED" -eq 1 ]; then
    # Already part of the ingest failure; the diagnostic queries regardless.
    stamp_str mimir_readiness "$line"
    say "mimir-readiness: $line"
  else
    [ "$code" -eq 0 ] || fail_step mimir-readiness "$line"
    stamp_str mimir_readiness "$line"
    step_done mimir-readiness
  fi

  count_ravel_objects

  code=0
  "$CAPTURE" --out "${out_dir}/effective-config.json" >"${out_dir}/capture.log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/capture.log"
    fail_step capture "capture-effective-config.sh exited $code (1 is a partial capture: a comparator's version is unavailable)"
  fi
  stamp_set comparator_images "$(py capture-images "${out_dir}/effective-config.json")" ||
    fail_step capture "effective-config.json is not readable"
  step_done capture

  local pins=() pin
  while IFS= read -r pin; do
    [ -n "$pin" ] && pins+=(--comparator "$pin")
  done < <(py capture-pins "${out_dir}/effective-config.json" 2>"${out_dir}/provenance.log")
  [ "${#pins[@]}" -eq 6 ] ||
    fail_step provenance "$(cat "${out_dir}/provenance.log")"
  local store_args
  if [ "$real_s3" -eq 1 ]; then
    store_args=(--store-backend s3 --region "$real_s3_region" --endpoint n/a --bills-requests
      --config "store_kind=s3"
      --config "store_bucket_prefix=${real_s3_prefix}")
  else
    store_args=(--store-backend s3s-fs --region us-east-1 --endpoint http://s3s:9000
      --config "store_kind=s3s-fs"
      --config "store_release=${S3S_FS_RELEASE}"
      --config "store_sha256=${s3s_fs_sha256}")
  fi
  local prov_tail=("${store_args[@]}" "${pins[@]}"
    --config "ravel_image=${ravel_image}"
    --config "ravel_image_kind=${ravel_image_kind}"
    ${ravel_image_id:+--config "ravel_image_id=${ravel_image_id}"}
    --config "ravel_source_commit=${ravel_source_commit}"
    --config "harness_commit=$(py get "$STAMPS" harness_commit)")
  local it_env=(env -u RAVEL_INSTANCE_TYPE)
  [ "$host_instance_type" = "unknown" ] || it_env=(env "RAVEL_INSTANCE_TYPE=${host_instance_type}")
  # Only the main report's provenance: the Stage 1 passes carry their own
  # regime and comparable=false.
  local main_prov=()
  [ "$stage1" -eq 0 ] || main_prov=(--config "comparable=false"
    --config "comparability_reason=MB_STAGE1=1: ravel-server ran with ${STAGE1_UP_FLAGS} (not the default command line) through this report's passes")
  # ravel_git_commit names the source of the image under test, not this
  # checkout: GITHUB_SHA wins over git in metricsbench_report.
  code=0
  "${it_env[@]}" GITHUB_SHA="$ravel_source_commit" "${bin_dir}/metricsbench_report" provenance \
    --workload "$WORKLOAD" --corpus "$CORPUS" \
    "${prov_tail[@]}" ${main_prov[@]+"${main_prov[@]}"} \
    >"${out_dir}/provenance.json" 2>>"${out_dir}/provenance.log" || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/provenance.log"
    fail_step provenance "metricsbench_report provenance exited $code"
  fi
  step_done provenance

  code=0
  http="$(curl -sS --max-time 10 -o "${out_dir}/ravel-metrics-at-query.txt" -w '%{http_code}' \
    "${RAVEL_BASE}/metrics" 2>/dev/null)" || code=$?
  local scrape
  scrape="$(scrape_reason "$code" "$http" "${out_dir}/ravel-metrics-at-query.txt")"
  fold=""
  if [ "$scrape" = ok ]; then
    fold="$(py fold-gauge "${out_dir}/ravel-metrics-at-query.txt")" || fold=""
    stamp_str ravel_catalog_fold "${fold:-absent}"
  else
    stamp_str ravel_catalog_fold "unknown: the /metrics scrape before the query step ${scrape}"
  fi
  stamp_str query_scrapes.ravel_before "$scrape"
  scrape_query_metrics "${MIMIR_BASE}/metrics" "${out_dir}/mimir-metrics-at-query.txt" mimir_before
  stamp_str query_scrapes.ravel_after "not taken: the query step did not complete"
  stamp_str query_scrapes.mimir_after "not taken: the query step did not complete"
  step_done fold-state

  local query_args=(--ingest-report "${out_dir}/ingest.json" --workload "$WORKLOAD" --corpus "$CORPUS"
    --provenance "${out_dir}/provenance.json"
    --engine "name=prometheus,url=${PROM_BASE}"
    --engine "name=ravel,url=${RAVEL_BASE},bearer_env=${RAVEL_TOKEN_ENV}"
    --engine "name=victoriametrics,url=${VM_BASE}/prometheus"
    --engine "name=mimir,url=${MIMIR_BASE}/prometheus"
    --diagnostics "${out_dir}/diagnostics.json"
    --out "${out_dir}/report.json")
  # The ravel_cost records say which fold state they ran against: unknown when
  # the scrape failed, unfolded while ravel-server has published no fold, else
  # the gauge stamped above.
  if [ "$scrape" != ok ]; then
    query_args+=(--pass-label unknown --fold-state "unknown: the /metrics scrape before the query step ${scrape}")
  elif [ -z "$fold" ]; then
    query_args+=(--pass-label unfolded --fold-state "absent: no ravel_catalog_fold_last_success_timestamp_seconds")
  else
    query_args+=(--pass-label background-folded
      --fold-state "ravel_catalog_fold_last_success_timestamp_seconds=${fold}")
  fi
  [ -z "$passes" ] || query_args+=(--passes "$passes")
  [ -z "$reps" ] || query_args+=(--reps-per-pass "$reps")
  [ "$INGEST_FAILED" -eq 0 ] || query_args+=(--diagnostic-after-failed-ingest)
  code=0
  "${bin_dir}/metricsbench_query" "${query_args[@]}" >"${out_dir}/query.log" 2>&1 || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/query.log"
    fail_step query "metricsbench_query exited $code"
  fi
  [ -s "${out_dir}/report.json" ] || fail_step query "metricsbench_query exited 0 and wrote no report.json"
  scrape_query_metrics "${RAVEL_BASE}/metrics" "${out_dir}/ravel-metrics-after-query.txt" ravel_after
  scrape_query_metrics "${MIMIR_BASE}/metrics" "${out_dir}/mimir-metrics-after-query.txt" mimir_after
  step_done query

  code=0
  "${bin_dir}/metricsbench_report" validate "${out_dir}/report.json" >"${out_dir}/validate.log" 2>&1 || code=$?
  if [ "$INGEST_FAILED" -eq 1 ]; then
    # The diagnostic report says run_verdict: failed, which validate refuses.
    if [ "$code" -eq 0 ]; then
      fail_step validate "metricsbench_report validate accepted a report written after a failed ingest"
    fi
    grep -qF "diagnostic of a failed run" "${out_dir}/validate.log" || {
      show_log "${out_dir}/validate.log"
      fail_step validate "metricsbench_report validate exited $code without naming the failed run"
    }
    say "step validate refused the diagnostic report, as it must"
  elif [ "$code" -ne 0 ]; then
    show_log "${out_dir}/validate.log"
    fail_step validate "metricsbench_report validate exited $code"
  fi
  step_done validate

  # The memory verdict is written before the cold pass restarts anything, so
  # its restarts and queries never enter the rss bands or final_bytes.
  memory_step --defer
  if [ "$INGEST_FAILED" -eq 1 ]; then
    stamp_str cold_ravel_diagnostic "not applicable: the ingest verification failed, so the run is a diagnostic already"
  else
    cold_ravel_diagnostic
  fi
  folded_readback
  [ "$stage1" -eq 0 ] || stage1_steps
  end_deferred_memory
  [ "$INGEST_FAILED" -eq 0 ] || fail_after_ingest
}

# --- read-only kept-bucket mode (--readback-kept) ------------------------------

RK_B_BASE="http://127.0.0.1:4319"
RK_LINE=""

# rk_list_bucket NAME: every key, size and ETag in the kept bucket, no
# prefix, through createbuckets with its entrypoint replaced (its default
# command checks that buckets are empty and never runs here). The AWS CLI
# follows every continuation token and prints one document; <out>/NAME.json
# holds the objects. Returns 1 when the listing exited non-zero, did not
# parse or was cut short; the summary or the reason is left in RK_LINE.
rk_list_bucket() {
  local name="$1" code=0
  compose run --rm --no-deps -T --entrypoint aws createbuckets \
    s3api list-objects-v2 --output json --page-size 1000 --bucket "$rk_bucket" \
    >"${out_dir}/${name}.listing.json" 2>"${out_dir}/${name}.log" || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/${name}.log"
    RK_LINE="readonly: listing s3://${rk_bucket} exited ${code}; see ${out_dir}/${name}.log"
    return 1
  fi
  RK_LINE="$(rkpy listing "${out_dir}/${name}.listing.json" "${out_dir}/${name}.json")" || {
    RK_LINE="readonly: listing s3://${rk_bucket}: ${RK_LINE}"
    return 1
  }
}

# rk_inspect NAME: ravel-cli catalog inspect --signal metrics through
# ravel-qualify with its entrypoint named (its default command, store
# qualify, writes under sys/ and never runs here); the HEAD fields and parts
# into <out>/NAME.head.json. The CLI prints "absent or unreadable" and exits 0
# when its HEAD GET fails for any reason, so a HEAD the listing <out>/NAME.json
# holds counts as unreadable. Returns 1 when the read failed; the summary or
# the reason is left in RK_LINE.
rk_inspect() {
  local name="$1" code=0
  compose run --rm --no-deps -T --entrypoint /usr/local/bin/ravel-cli ravel-qualify \
    --store s3 --tenant-hash-unkeyed catalog inspect --tenant "$RAVEL_TENANT" --signal metrics \
    >"${out_dir}/${name}.inspect.txt" 2>"${out_dir}/${name}.inspect.log" || code=$?
  if [ "$code" -ne 0 ]; then
    show_log "${out_dir}/${name}.inspect.log"
    RK_LINE="readonly: ravel-cli catalog inspect --tenant ${RAVEL_TENANT} --signal metrics exited ${code}; see ${out_dir}/${name}.inspect.log"
    return 1
  fi
  RK_LINE="$(rkpy inspect "${out_dir}/${name}.inspect.txt" "${out_dir}/${name}.head.json" "${out_dir}/${name}.json")" || {
    RK_LINE="readonly: ${RK_LINE}"
    return 1
  }
}

# rk_stamp_listing WHEN: the listing summary in RK_LINE as readonly.WHEN, and
# its pages, keys and bytes as readonly.listing.WHEN.
rk_stamp_listing() {
  stamp_set "readback_kept.readonly.$1" "$RK_LINE"
  stamp_set "readback_kept.readonly.listing.$1" \
    "$(python3 -I -c 'import json, sys; s = json.loads(sys.argv[1]); print(json.dumps({k: s[k] for k in ("pages", "keys", "bytes", "page_basis")}))' "$RK_LINE")"
}

# rk_readonly_before: step readonly-before. The bucket must hold a key under
# t/ (an empty listing would compare equal to an empty one after the lists)
# and both start-up records, which a query server would otherwise create.
rk_readonly_before() {
  local step=readonly-before key missing
  RK_BEFORE_AT="$(date -u +%s)"
  rk_list_bucket readonly-before || fail_step "$step" "$RK_LINE"
  rk_stamp_listing before
  if ! python3 -I -c 'import json, sys; sys.exit(0 if json.loads(sys.argv[1])["t_keys"] > 0 else 1)' "$RK_LINE"; then
    fail_step "$step" "readonly: s3://${rk_bucket} lists no key under t/, so the check would compare nothing; the kept bucket's tenant data is not there"
  fi
  missing="$(python3 -I -c 'import json, sys; print(" ".join(k for k, v in json.loads(sys.argv[1])["startup_records"].items() if not v))' "$RK_LINE")" ||
    fail_step "$step" "readonly: the listing summary names no start-up records"
  for key in $missing; do
    FAILED_STEP="$step"
    FAILED_MESSAGE="s3://${rk_bucket}/${key} is absent: a query server creates it at start-up when it is missing, a write this mode may not make"
    say "step ${step} failed: ${FAILED_MESSAGE}"
    exit "$EXIT_STARTUP_RECORDS"
  done
  rk_inspect readonly-before || fail_step "$step" "$RK_LINE"
  stamp_set readback_kept.readonly.head_before "$RK_LINE"
  RK_BEFORE_DONE=1
  step_done "$step"
}

# rk_after_check: readonly-after's listing, HEAD read and comparison, once
# per run, from the run's end or from on_exit. Every difference from
# readonly-before fails it but a key added under sys/query/workers/ (with
# whatever happened to that key), which is stamped as the exception. Returns
# 0 when the bucket is as found, EXIT_STEP when it differs and
# EXIT_NOT_CHECKED when the check could not run or complete; the verdict is
# stamped and the message left in RK_LINE.
rk_after_check() {
  local line code=0
  RK_AFTER_RAN=1
  if ! rk_list_bucket readonly-after; then
    stamp_str readback_kept.readonly.verdict "not checked: ${RK_LINE}"
    return "$EXIT_NOT_CHECKED"
  fi
  rk_stamp_listing after
  if ! rk_inspect readonly-after; then
    stamp_str readback_kept.readonly.verdict "not checked: ${RK_LINE}"
    return "$EXIT_NOT_CHECKED"
  fi
  stamp_set readback_kept.readonly.head_after "$RK_LINE"
  line="$(rkpy compare "${out_dir}/readonly-before.json" "${out_dir}/readonly-after.json" \
    "${out_dir}/readonly-exceptions.json")" || code=$?
  [ ! -f "${out_dir}/readonly-exceptions.json" ] ||
    stamp_set readback_kept.readonly.exceptions.sys_query_workers "$(cat "${out_dir}/readonly-exceptions.json")"
  if [ "$code" -eq 0 ]; then
    line="$(rkpy head-compare "${out_dir}/readonly-before.head.json" "${out_dir}/readonly-after.head.json")" || code=$?
  fi
  case "$code" in
    0)
      stamp_str readback_kept.readonly.verdict "unchanged: every key, size and ETag in the bucket but the keys added under sys/query/workers/, and the metrics HEAD"
      return 0
      ;;
    3)
      RK_LINE="$line"
      stamp_str readback_kept.readonly.verdict "failed: ${line}"
      return "$EXIT_STEP"
      ;;
  esac
  RK_LINE="readonly: the comparison did not complete (exit ${code}): ${line}"
  stamp_str readback_kept.readonly.verdict "not checked: ${RK_LINE}"
  return "$EXIT_NOT_CHECKED"
}

# rk_readonly_after: step readonly-after at the run's end. Once started it
# finishes: INT and TERM are ignored from here on, as in on_exit.
rk_readonly_after() {
  local code=0
  trap '' INT TERM
  rk_after_check || code=$?
  [ "$code" -ne 0 ] || {
    step_done readonly-after
    return 0
  }
  [ "$code" -ne "$EXIT_STEP" ] || fail_step readonly-after "$RK_LINE"
  FAILED_STEP=readonly-after
  FAILED_MESSAGE="$RK_LINE"
  say "step readonly-after failed: ${RK_LINE}"
  exit "$EXIT_NOT_CHECKED"
}

# rk_final_check CODE: on_exit's readonly-after for a run that ended with
# CODE before its own (a failed list, statement, probe or results check, INT
# or TERM), after stopping the query services. RK_FINAL_CODE is CODE when
# the bucket is as found; otherwise the check's code, with failed_step
# readonly-after and both failures stamped.
rk_final_check() {
  local code=0
  RK_FINAL_CODE="$1"
  if [ -n "$RK_SERVICES" ]; then
    # shellcheck disable=SC2086 # one service per word
    compose stop $RK_SERVICES >>"${out_dir}/compose-stop.log" 2>&1 ||
      say "readonly-after: compose stop of ${RK_SERVICES} failed; the check runs on"
  fi
  rk_after_check || code=$?
  if [ "$code" -eq 0 ]; then
    step_done readonly-after
    return 0
  fi
  say "step readonly-after failed: ${RK_LINE}"
  stamp_set readback_kept.readonly.failures "$(python3 -I -c '
import json, sys
step, rc, msg, rc2, msg2 = sys.argv[1:6]
print(json.dumps([{"step": step or None, "exit_code": int(rc), "message": msg or None},
                  {"step": "readonly-after", "exit_code": int(rc2), "message": msg2}]))' \
    "$FAILED_STEP" "$1" "$FAILED_MESSAGE" "$code" "$RK_LINE")"
  FAILED_STEP=readonly-after
  FAILED_MESSAGE="$RK_LINE"
  RK_FINAL_CODE="$code"
}

# rk_service_logs WHY: each query service's log since the current list
# started, appended to <out>/logs/SERVICE.log under a marker line.
rk_service_logs() {
  local svc
  [ -n "$RK_SERVICES" ] || return 0
  mkdir -p "${out_dir}/logs"
  for svc in $RK_SERVICES; do
    printf '=== list %s, %s, since %s ===\n' "${RK_LIST_LABEL:-none}" "$1" "${RK_LIST_SINCE:-start}" \
      >>"${out_dir}/logs/${svc}.log"
    compose logs --timestamps --no-color ${RK_LIST_SINCE:+--since "$RK_LIST_SINCE"} "$svc" \
      >>"${out_dir}/logs/${svc}.log" 2>&1
  done
}

# rk_make_tls: the fanout shape's key files and fragment TLS material, in a
# mktemp directory outside the out-dir that on_exit removes. Its content is
# never stamped or logged.
rk_make_tls() {
  local dir code=0
  [ -z "$RK_TLS_DIR" ] || return 0
  dir="$(mktemp -d "${TMPDIR:-/tmp}/metricsbench-fragment.XXXXXX")" || fail_step tls "mktemp -d failed"
  RK_TLS_DIR="$dir"
  {
    openssl rand -hex 32 >"${dir}/fragment.keys" &&
      openssl rand -hex 32 >"${dir}/sql-ticket.keys" &&
      openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 7 \
        -subj /CN=metricsbench-fragment-ca -keyout "${dir}/ca.key" -out "${dir}/ca.crt" \
        -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign &&
      openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 7 \
        -CA "${dir}/ca.crt" -CAkey "${dir}/ca.key" \
        -subj /CN=ravel-fragment -keyout "${dir}/fragment.key" -out "${dir}/fragment.crt" \
        -addext subjectAltName=DNS:ravel-fragment -addext extendedKeyUsage=serverAuth,clientAuth \
        -addext basicConstraints=critical,CA:FALSE
  } >"${out_dir}/tls.log" 2>&1 || code=$?
  [ "$code" -eq 0 ] || fail_step tls "openssl exited ${code}; see ${out_dir}/tls.log"
  # The CA key signs nothing more; the containers read the rest as another uid.
  rm -f "${dir}/ca.key"
  chmod 0755 "$dir" && chmod 0644 "${dir}"/* || fail_step tls "chmod of the TLS directory failed"
  stamp_set readback_kept.tls '{"made": true, "method": "openssl rand -hex 32 for the fragment and SQL ticket key files; an EC P-256 CA; one fragment certificate signed by it, SAN DNS:ravel-fragment (FRAGMENT_TLS_SERVER_NAME, services/ravel-server/src/distrib.rs), extendedKeyUsage serverAuth and clientAuth", "location": "a mktemp directory outside the out-dir, mounted read-only, removed on exit; its content is not stamped", "removed": null}'
  step_done tls
}

# rk_wait_http URL: 200 within READY_TRIES tries; the last status in RK_LINE.
rk_wait_http() {
  local i http
  for ((i = 1; i <= READY_TRIES; i++)); do
    http="$(curl -sS --max-time 5 -o /dev/null -w '%{http_code}' "$1" 2>/dev/null)" || http=""
    [ "$http" != "200" ] || return 0
    sleep "$READY_INTERVAL"
  done
  RK_LINE="$http"
  return 1
}

# rk_wait_running SERVICE: its container running after READY_TRIES tries.
rk_wait_running() {
  local i id state=""
  for ((i = 1; i <= READY_TRIES; i++)); do
    id="$(compose ps -q "$1" 2>/dev/null)" || id=""
    if [ -n "$id" ]; then
      state="$("$DOCKER" inspect --format '{{.State.Status}}' "$id" 2>/dev/null)" || state=""
      [ "$state" != running ] || return 0
    fi
    sleep "$READY_INTERVAL"
  done
  RK_LINE="${state:-no container}"
  return 1
}

# rk_not_ready SERVICE: fail step ready, naming store qualify only when the
# service's log holds startup_retry.rs's refusal line.
rk_not_ready() {
  local svc="$1" log="${out_dir}/logs/$1.ready.log"
  mkdir -p "${out_dir}/logs"
  compose logs --timestamps --no-color "$svc" >"$log" 2>&1
  if grep -qF 'store backend is not qualified (sys/qualification); refusing to start' "$log"; then
    fail_step ready "${svc} refused to start on the bucket's sys/qualification record (see ${log}). Store qualify writes sys/qualification, a write outside the one tolerated difference (keys added under sys/query/workers/), so this mode never runs it; it runs only as an operator's explicit step"
  fi
  fail_step ready "${svc} did not become ready after ${READY_TRIES} tries ${READY_INTERVAL}s apart (last: '${RK_LINE}'); see ${log}"
}

rk_ready() {
  local svc
  for svc in $RK_SERVICES; do
    case "$svc" in
      ravel-server) rk_wait_http "${RAVEL_BASE}/api/v1/status/buildinfo" || rk_not_ready "$svc" ;;
      ravel-server-b) rk_wait_http "${RK_B_BASE}/api/v1/status/buildinfo" || rk_not_ready "$svc" ;;
    esac
  done
  # The workers bind no host port; they are checked after the coordinator
  # answered, by then past their own start-up checks.
  for svc in $RK_SERVICES; do
    case "$svc" in
      ravel-worker-*) rk_wait_running "$svc" || rk_not_ready "$svc" ;;
    esac
  done
}

# rk_spans: spans.jsonl's line and byte counts, "0 0" before the first line.
rk_spans() {
  local f="${MB_COLLECTOR_OUT_DIR}/spans.jsonl"
  if [ -f "$f" ]; then
    printf '%s %s\n' "$(wc -l <"$f" | tr -d ' ')" "$(wc -c <"$f" | tr -d ' ')"
  else
    printf '0 0\n'
  fi
}

# rk_send LABEL: the list's statements in order, one at a time, a second
# apart. Each answer body is kept under <out>/bodies/LABEL/, and one record
# per statement goes to <out>/LABEL.results.jsonl. A statement with a query
# id sends it in X-Ravel-Query-Id and keeps its response headers in
# bodies/LABEL/ID.headers; one that timed out on an instrumented target has
# its server record fetched (rk_fetch_record) after recv_ns, before the next
# statement's wait. A flight-sql statement runs metricsbench_flight_sql with
# its id instead, its out file kept as bodies/LABEL/ID.json and its figures
# line read by rk_flight_figures. Each record of RKPY ID_KINDS adds one line
# to <out>/LABEL.diagnostics.jsonl.
rk_send() {
  local label="$1" reqdir="${PYLIB_DIR}/requests-$1" bodies="bodies/$1"
  local results="${out_dir}/$1.results.jsonl" sidecar="${out_dir}/$1.diagnostics.jsonl" code=0 first=1
  local idx id kind target timeout scrape api_path qid base cexit http send_ns recv_ns a headers_rel tries_rel
  local req_args=() qid_args=()
  mkdir -p "$reqdir" "${out_dir}/${bodies}"
  : >"$results"
  : >"$sidecar"
  rkpy requests "$rk_plan" "$label" "$reqdir" >"${reqdir}/index.tsv" || code=$?
  [ "$code" -eq 0 ] || fail_step "statements-${label}" "the list's requests could not be written (exit ${code})"
  while IFS=$'\t' read -r -u 3 idx id kind target timeout scrape api_path qid; do
    [ "$first" -eq 1 ] || "$SLEEP" 1
    first=0
    base="$RAVEL_BASE"
    [ "$target" = a ] || base="$RK_B_BASE"
    req_args=()
    while IFS= read -r -d '' a; do req_args+=("$a"); done <"${reqdir}/${idx}.args"
    qid_args=()
    headers_rel="-"
    if [ "$qid" != "-" ]; then
      headers_rel="${bodies}/${id}.headers"
      qid_args=(-H "X-Ravel-Query-Id: ${qid}" -D "${out_dir}/${headers_rel}")
    fi
    if [ "$scrape" = 1 ]; then
      curl -sS --max-time 10 -o "${out_dir}/${bodies}/${id}.metrics-before.txt" "${base}/metrics" 2>/dev/null ||
        say "statements ${label}: /metrics before ${id} was not read"
    fi
    cexit=0
    if [ "$kind" = flight-sql ]; then
      # IDX.args holds the window flags; target a only (RKPY normalize).
      send_ns="$(date +%s%N)"
      "${bin_dir}/metricsbench_flight_sql" --endpoint "$RK_FLIGHT_ENDPOINT" --bearer-token-env "$RAVEL_TOKEN_ENV" \
        --query-file "${reqdir}/${idx}.sql" --query-id "$qid" --timeout-secs "$timeout" ${req_args[@]+"${req_args[@]}"} \
        --out "${out_dir}/${bodies}/${id}.json" 2>"${out_dir}/${bodies}/${id}.flight.log" || cexit=$?
      recv_ns="$(date +%s%N)"
      [ "$cexit" -eq 0 ] ||
        fail_step "statements-${label}" "the Flight SQL client exited ${cexit} for ${id}; see ${out_dir}/${bodies}/${id}.flight.log"
      # Exit 0 is the bin's promise that its out file was written.
      [ -f "${out_dir}/${bodies}/${id}.json" ] ||
        fail_step "statements-${label}" "the Flight SQL client exited 0 for ${id} but wrote no out file ${out_dir}/${bodies}/${id}.json; see ${out_dir}/${bodies}/${id}.flight.log"
      http=0
    else
      send_ns="$(date +%s%N)"
      http="$(curl -sS --max-time "$timeout" -H "@${RK_AUTH_FILE}" ${qid_args[@]+"${qid_args[@]}"} -o "${out_dir}/${bodies}/${id}.json" \
        -w '%{http_code}' "${req_args[@]}" "${base}${api_path}" 2>"${out_dir}/${bodies}/${id}.curl.log")" || cexit=$?
      recv_ns="$(date +%s%N)"
    fi
    if [ "$scrape" = 1 ]; then
      curl -sS --max-time 10 -o "${out_dir}/${bodies}/${id}.metrics-after.txt" "${base}/metrics" 2>/dev/null ||
        say "statements ${label}: /metrics after ${id} was not read"
    fi
    if [ "$kind" = flight-sql ]; then
      rk_flight_figures "$label" "$qid" "${bodies}/${id}"
      rkpy record "$rk_plan" "$label" "$idx" 0 0 "$send_ns" "$recv_ns" "${bodies}/${id}.json" \
        "$out_dir" "$results" - "${bodies}/${id}.figures.log" "$sidecar" || fail_step "statements-${label}" "recording ${id} failed"
      continue
    fi
    tries_rel="-"
    code=0
    rkpy needs-record "$rk_plan" "$label" "$idx" "$cexit" "${http:-0}" "${out_dir}/${bodies}/${id}.json" >/dev/null || code=$?
    case "$code" in
      0)
        tries_rel="${bodies}/${id}.diagnostic.tries"
        rk_fetch_record "$base" "$qid" "${out_dir}/${bodies}/${id}"
        ;;
      1) ;;
      *) fail_step "statements-${label}" "whether ${id} needs its server record could not be told (exit ${code})" ;;
    esac
    rkpy record "$rk_plan" "$label" "$idx" "$cexit" "${http:-0}" "$send_ns" "$recv_ns" "${bodies}/${id}.json" \
      "$out_dir" "$results" "$headers_rel" "$tries_rel" "$sidecar" || fail_step "statements-${label}" "recording ${id} failed"
  done 3<"${reqdir}/index.tsv"
}

# rk_fetch_record BASE QUERY_ID PREFIX: GET /api/v1/query_diagnostics/QUERY_ID
# from the server that was sent the statement, up to RK_RECORD_TRIES tries one
# second apart (ADR-4802 decision 1), stopping at 200, 400 or 401. Each try
# appends "TRY HTTP CURL_EXIT" to PREFIX.diagnostic.tries and leaves its body
# in PREFIX.diagnostic.json; at most RK_RECORD_TRIES x RK_RECORD_MAX_TIME s
# plus RK_RECORD_TRIES - 1 waits, outside the timed region.
RK_RECORD_TRIES=10
RK_RECORD_MAX_TIME=5
rk_fetch_record() {
  local base="$1" qid="$2" prefix="$3" try http cexit
  : >"${prefix}.diagnostic.tries"
  for ((try = 1; try <= RK_RECORD_TRIES; try++)); do
    [ "$try" -eq 1 ] || "$SLEEP" 1
    rm -f "${prefix}.diagnostic.json"
    cexit=0
    http="$(curl -sS --max-time "$RK_RECORD_MAX_TIME" -H "@${RK_AUTH_FILE}" -o "${prefix}.diagnostic.json" \
      -w '%{http_code}' "${base}/api/v1/query_diagnostics/${qid}" 2>>"${prefix}.diagnostic.curl.log")" || cexit=$?
    printf '%s %s %s\n' "$try" "${http:-000}" "$cexit" >>"${prefix}.diagnostic.tries"
    case "$http" in 200 | 400 | 401) return 0 ;; esac
  done
  return 0
}

# rk_flight_figures LABEL QUERY_ID PREFIX: ravel-server's compose log since the
# list started, into <out>/PREFIX.figures.log, until it holds the coordinator's
# "flight sql statement figures" line for QUERY_ID (RKPY figures_count). After
# a DoGet the bin sent (do_get_sent in <out>/PREFIX.json) that is up to
# RK_RECORD_TRIES reads one second apart, since the line follows the stream's
# end; otherwise one read, with no wait. A read whose compose logs exits
# non-zero counts as no line and is not searched. Each read's exit replaces
# <out>/PREFIX.figures.exit, so it holds the last one's. RKPY record
# classifies what it found, as unread when that exit is not 0.
rk_flight_figures() {
  local label="$1" qid="$2" prefix="${out_dir}/$3" try tries=1 sent n code=0
  sent="$(rkpy flight-sent "${prefix}.json")" || code=$?
  [ "$code" -eq 0 ] || fail_step "statements-${label}" "whether the Flight SQL client sent a DoGet for ${qid} could not be told (exit ${code})"
  [ "$sent" != 1 ] || tries="$RK_RECORD_TRIES"
  for ((try = 1; try <= tries; try++)); do
    [ "$try" -eq 1 ] || "$SLEEP" 1
    code=0
    compose logs --timestamps --no-color --since "$RK_LIST_SINCE" ravel-server >"${prefix}.figures.log" 2>&1 || code=$?
    printf '%s\n' "$code" >"${prefix}.figures.exit" ||
      fail_step "statements-${label}" "the figures read's exit for ${qid} could not be written to ${prefix}.figures.exit"
    if [ "$code" -ne 0 ]; then
      say "statements ${label}: reading ravel-server's log for ${qid} exited ${code}; that read counts as no line"
      continue
    fi
    n="$(rkpy figures-count "${prefix}.figures.log" "$qid")" || code=$?
    [ "$code" -eq 0 ] || fail_step "statements-${label}" "the figures lines for ${qid} could not be counted (exit ${code})"
    [ "$n" -eq 0 ] || return 0
  done
  return 0
}

# rk_diagnostics: after the last list, every list's records against its
# sidecar (RKPY diagnostics_check), stamped at readback_kept.diagnostics. A
# timed-out statement with no record, an instrumented answer with no timing
# block or a query id that differs fails step diagnostics here, once every
# list and retry has run, never mid-list.
rk_diagnostics() {
  local line code=0 scode=0
  line="$(rkpy diagnostics-check "$rk_plan" "$out_dir")" || code=$?
  case "$code" in
    0 | 3)
      stamp_stdin readback_kept.diagnostics <<<"$line" || scode=$?
      [ "$scode" -eq 0 ] ||
        fail_step diagnostics "the diagnostics check could not be stamped at readback_kept.diagnostics (exit ${scode})"
      [ "$code" -eq 3 ] || say "diagnostics: $(py get "$STAMPS" readback_kept.diagnostics.by_source)"
      [ "$code" -eq 0 ] || fail_step diagnostics "$(py get "$STAMPS" readback_kept.diagnostics.verdict)"
      ;;
    *)
      stamp_str readback_kept.diagnostics "not checked: exit ${code}: ${line}"
      fail_step diagnostics "the diagnostics check could not run (exit ${code}): ${line}"
      ;;
  esac
}

# rk_containers LABEL SHAPE: inspect the list's containers at its end, before
# a later list's recreate removes them. The inspect is kept whole at
# <out>/containers/LABEL.inspect.json, each service's state stamped at
# readback_kept.lists.LABEL.containers; the memory step reads every one.
rk_containers() {
  local label="$1" shape="$2" svc cid ids="" pairs=() line code=0 file="${out_dir}/containers/$1.inspect.json"
  [ -n "$RK_SERVICES" ] || return 0
  mkdir -p "${out_dir}/containers"
  for svc in $RK_SERVICES; do
    cid="$(compose ps -a -q "$svc" 2>/dev/null)" || cid=""
    [ -n "$cid" ] || fail_step "containers-${label}" "compose ps -a -q ${svc} named no container"
    case "$cid" in
      *[[:space:]]*) fail_step "containers-${label}" "compose ps -a -q ${svc} named more than one container" ;;
    esac
    ids="${ids} ${cid}"
    pairs+=("${svc}=${cid}")
  done
  # shellcheck disable=SC2086 # one container id per word
  "$DOCKER" inspect $ids >"$file" 2>>"${out_dir}/containers/inspect.log" || code=$?
  if [ "$code" -ne 0 ]; then
    if [ "${#pairs[@]}" -eq 1 ]; then
      line="${pairs[0]%%=*}'s container"
    else
      line="${pairs[*]%%=*}"
      line="${line% *} and ${line##* }'s containers"
    fi
    fail_step "containers-${label}" "docker inspect of ${line} exited ${code}"
  fi
  line="$(rkpy containers "$file" "${PYLIB_DIR}/containers.json" "$label" "$shape" "${pairs[@]}")" || code=$?
  [ "$code" -eq 0 ] || fail_step "containers-${label}" "${line:-the inspect could not be read (exit ${code})}"
  stamp_stdin "readback_kept.lists.${label}.containers" <"${PYLIB_DIR}/containers.json" || code=$?
  [ "$code" -eq 0 ] ||
    fail_step "containers-${label}" "the containers could not be stamped at readback_kept.lists.${label}.containers (exit ${code})"
  [ -z "$line" ] || say "$line"
}

# rk_list LABEL SHAPE DEADLINE COLLECTOR RECREATE PROBE_CHECK COUNT SERVICES
rk_list() {
  local label="$1" shape="$2" deadline="$3" list_collector="$4" recreate="$5" probe_check="$6"
  local count="$7" services="$8" overlay="${out_dir}/$1.overlay.yml" code=0 scode=0 line spans_before spans_after i
  if [ "$recreate" -eq 1 ]; then
    if [ -n "$RK_SERVICES" ]; then
      # shellcheck disable=SC2086 # one service per word
      compose rm -s -f $RK_SERVICES >>"${out_dir}/compose-recreate.log" 2>&1 ||
        fail_step "up-${label}" "removing the previous list's services failed; see ${out_dir}/compose-recreate.log"
    fi
    RK_SERVICES=""
    [ "$shape" != fanout ] || rk_make_tls
    line="$(rkpy overlay "$overlay" "${here}/ravel.yml" "$rk_plan" "$label" "${RK_TLS_DIR:--}" "$here" \
      "$rk_bucket" "$real_s3_region" "$collector" "$ravel_image" "$ravel_image_b" \
      "$caller_extra_flags" "$caller_b_extra_flags")" || code=$?
    [ "$code" -eq 0 ] || fail_step "overlay-${label}" "${line:-the overlay could not be written (exit ${code})}"
    compose_files=("${RK_BASE_FILES[@]}" -f "$overlay")
    if [ "$list_collector" -eq 1 ] && [ "$RK_COLLECTOR_UP" -eq 0 ]; then
      mkdir -p "$MB_COLLECTOR_OUT_DIR"
      compose up -d --no-deps otel-collector >>"${out_dir}/compose-up.log" 2>&1 ||
        fail_step collector "compose up otel-collector failed; see ${out_dir}/compose-up.log"
      RK_COLLECTOR_UP=1
      STACK_UP=1
      step_done collector
    fi
    RK_LIST_SINCE="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    RK_LIST_LABEL="$label"
    RK_SERVICES="$services"
    STACK_UP=1
    # shellcheck disable=SC2086 # one service per word
    compose up -d --no-deps --force-recreate $services >>"${out_dir}/compose-up.log" 2>&1 ||
      fail_step "up-${label}" "compose up of ${services} failed; see ${out_dir}/compose-up.log"
    stamp_set "readback_kept.lists.${label}.recreated" \
      "$(python3 -I -c 'import json, sys; print(json.dumps({"at": sys.argv[1], "services": sys.argv[2].split(), "overlay": sys.argv[3]}))' \
        "$RK_LIST_SINCE" "$services" "${label}.overlay.yml")"
    rk_ready
    stamp_str "readback_kept.lists.${label}.ready_at" "$(utc_now)"
  else
    RK_LIST_SINCE="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    RK_LIST_LABEL="$label"
    stamp_str "readback_kept.lists.${label}.recreated" "no: recreate false keeps the previous list's processes"
  fi
  if [ -z "$SAMPLER_PID" ]; then
    stamp_set readback_kept.memory_sample_interval_s "$SAMPLE_INTERVAL"
    start_sampler
  fi
  spans_before="$(rk_spans)"
  rk_send "$label"
  code=0
  line="$(rkpy results-check "$rk_plan" "$label" "${out_dir}/${label}.results.jsonl")" || code=$?
  if [ "$code" -ne 0 ]; then
    stamp_str "readback_kept.lists.${label}.results" "failed: ${line}"
    fail_step "results-${label}" "$line"
  fi
  # Through stdin: a fan-out list's summary can pass the argument cap.
  stamp_stdin "readback_kept.lists.${label}.results" <<<"$line" || code=$?
  [ "$code" -eq 0 ] ||
    fail_step "results-${label}" "the results summary could not be stamped at readback_kept.lists.${label}.results (exit ${code})"
  if [ "$probe_check" -eq 1 ]; then
    code=0
    line="$(rkpy probe-check "$rk_plan" "$label" "${out_dir}/${label}.results.jsonl" "$out_dir")" || code=$?
    scode=0
    [ -z "$line" ] || stamp_stdin readback_kept.probe_check <<<"$line" || scode=$?
    [ "$scode" -eq 0 ] ||
      fail_step probe-check "the probe check could not be stamped at readback_kept.probe_check (exit ${scode}): ${line}"
    if [ "$code" -ne 0 ]; then
      rkpy void "$rk_plan" "$label" >"${PYLIB_DIR}/void-lists.json" || scode=$?
      [ "$scode" -ne 0 ] || stamp_stdin readback_kept.void_lists <"${PYLIB_DIR}/void-lists.json" || scode=$?
      [ "$scode" -eq 0 ] ||
        fail_step probe-check "probe-mismatch, and the void lists could not be stamped at readback_kept.void_lists (exit ${scode})"
      fail_step probe-check "probe-mismatch: the first pass of ${label}'s windows, summed per call key, does not equal the source's sample_count and histogram_sample_count; this file's lists are void (readback_kept.probe_check, readback_kept.void_lists)"
    fi
  fi
  if [ "$list_collector" -eq 1 ]; then
    # The server's exporter and the collector's batch both hold spans a
    # moment; the list's spans are counted once the file grows or 30 s pass.
    spans_after="$(rk_spans)"
    for ((i = 0; i < 30; i++)); do
      [ "${spans_after%% *}" -le "${spans_before%% *}" ] || break
      "$SLEEP" 1
      spans_after="$(rk_spans)"
    done
    stamp_set "readback_kept.lists.${label}.spans" \
      "{\"lines_before\": ${spans_before%% *}, \"bytes_before\": ${spans_before##* }, \"lines_after\": ${spans_after%% *}, \"bytes_after\": ${spans_after##* }, \"file\": \"collector/spans.jsonl\"}"
    [ "${spans_after%% *}" -gt "${spans_before%% *}" ] ||
      fail_step "spans-${label}" "the collector list ${label} ended with no new line in collector/spans.jsonl"
  fi
  rk_containers "$label" "$shape"
  rk_service_logs "end"
  step_done "list-${label}"
  say "list ${label}: ${count} statements, $(py get "$STAMPS" "readback_kept.lists.${label}.results.classes"), diagnostics $(py get "$STAMPS" "readback_kept.lists.${label}.results.diagnostics")"
}

# rk_retry_select LABEL: a retry list narrowed to the statements that timed
# out in the lists it retries, their count in RK_COUNT. Returns 1, the list
# stamped as not needed, when none did.
rk_retry_select() {
  local label="$1" line code=0
  line="$(rkpy retry-select "$rk_plan" "$label" "$out_dir")" || code=$?
  [ "$code" -eq 0 ] || fail_step "retry-${label}" "the retry list could not be selected (exit ${code}): ${line}"
  stamp_stdin "readback_kept.lists.${label}.retry" <<<"$line" || code=$?
  [ "$code" -eq 0 ] ||
    fail_step "retry-${label}" "the retry selection could not be stamped at readback_kept.lists.${label}.retry (exit ${code})"
  RK_COUNT="$(python3 -I -c 'import json, sys; print(len(json.load(sys.stdin)["selected"]))' <<<"$line")" ||
    fail_step "retry-${label}" "the retry selection did not parse: ${line}"
  stamp_set "readback_kept.lists.${label}.statements" "$RK_COUNT"
  [ "$RK_COUNT" -eq 0 ] || return 0
  stamp_set "readback_kept.lists.${label}.results" \
    '{"statements": 0, "record_count": 0, "classes": {}, "records": {}, "not_needed": "no statement of the lists it retries timed out"}'
  say "list ${label}: no statement of the lists it retries timed out; not run"
  return 1
}

# rk_not_run LABEL LIMIT: a droppable list once LIMIT seconds since
# readonly-before have passed. One not-run record per statement, and no
# process is started, stopped or sent anything.
rk_not_run() {
  local label="$1" results="${out_dir}/$1.results.jsonl" line code=0
  rkpy not-run "$rk_plan" "$label" "$results" || fail_step "results-${label}" "the not-run records could not be written"
  line="$(rkpy results-check "$rk_plan" "$label" "$results")" || code=$?
  [ "$code" -eq 0 ] || fail_step "results-${label}" "$line"
  stamp_stdin "readback_kept.lists.${label}.results" <<<"$line" || code=$?
  [ "$code" -eq 0 ] ||
    fail_step "results-${label}" "the results summary could not be stamped at readback_kept.lists.${label}.results (exit ${code})"
  stamp_str "readback_kept.lists.${label}.recreated" "no: not run, time limit (${2} s since readonly-before started had passed)"
  say "list ${label}: not run, time limit: ${2} s since readonly-before started had passed"
}

run_readback_kept() {
  local lists label shape deadline list_collector recreate probe_check count time_limit retry services code=0 resolved
  RK_BASE_FILES=("${compose_files[@]}")
  RK_COLLECTOR_UP=0
  image_step
  if [ "$ravel_image_b" != "$ravel_image" ]; then
    resolved="$("$DOCKER" image inspect "$ravel_image_b" 2>/dev/null | py image-inspect "$ravel_image_b")" || code=$?
    [ -z "$resolved" ] || stamp_set readback_kept.image_b_resolved "$resolved"
    [ "$code" -eq 0 ] || fail_step image "docker image inspect of RAVEL_IMAGE_B ${ravel_image_b} did not list the digest the reference names"
  fi
  RK_AUTH_FILE="${PYLIB_DIR}/authorization.header"
  (umask 077 && printf 'Authorization: Bearer %s\n' "$RAVEL_TOKEN_VALUE" >"$RK_AUTH_FILE") ||
    fail_step setup "cannot write the Authorization header file"
  # metricsbench_flight_sql reads the token from the variable it is named by,
  # so the token is on no process's argv.
  [ "$rk_flight" != 1 ] || export "${RAVEL_TOKEN_ENV}=${RAVEL_TOKEN_VALUE}"
  rk_readonly_before
  lists="$(rkpy lists "$rk_plan")" || fail_step setup "the plan's lists could not be read"
  while IFS=$'\t' read -r -u 3 label shape deadline list_collector recreate probe_check count time_limit retry services; do
    if [ "$retry" -eq 1 ]; then
      rk_retry_select "$label" || continue
      count="$RK_COUNT"
    fi
    if [ "$time_limit" != "-" ] && [ "$(($(date -u +%s) - RK_BEFORE_AT))" -gt "$time_limit" ]; then
      rk_not_run "$label" "$time_limit"
      continue
    fi
    rk_list "$label" "$shape" "$deadline" "$list_collector" "$recreate" "$probe_check" "$count" "$services"
  done 3<<<"$lists"
  rk_diagnostics
  code=0
  # shellcheck disable=SC2086 # one service per word
  compose stop $RK_SERVICES >>"${out_dir}/compose-stop.log" 2>&1 ||
    fail_step stop "compose stop of ${RK_SERVICES} failed; see ${out_dir}/compose-stop.log"
  step_done stop
  memory_summary || code=$?
  if [ "$code" -ne 0 ]; then
    FAILED_STEP=memory
    say "step memory failed: $(head -n 1 "${out_dir}/memory-verdict.txt")"
    exit "$EXIT_MEMORY"
  fi
  step_done memory
  rk_readonly_after
}

if [ "$readback_kept" -eq 1 ]; then
  run_readback_kept
elif [ "$diagnostic" -eq 1 ]; then
  run_diagnostic
elif [ "$resume" -eq 1 ]; then
  run_ravel_only_resume
elif [ "$ravel_only" -eq 1 ]; then
  run_ravel_only
else
  run_full
fi
say "done: ${out_dir}"
exit 0
