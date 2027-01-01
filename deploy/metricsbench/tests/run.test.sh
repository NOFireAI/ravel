#!/usr/bin/env bash
# Cases for run.sh, the MetricsBench end-to-end driver, with docker, curl,
# uname, sha256sum, shasum, the three metricsbench bins and
# capture-effective-config.sh replaced by stubs that log every call. Nothing
# here starts a container or downloads anything. The sha256sum and shasum
# stubs answer run.sh's pinned s3s-fs constant for the bytes the curl stub
# serves as that arch's asset, and the real hash for anything else, so the
# comparison under test is run.sh's own.
#
#   a  success run                   -> exit 0; stamps, ingest, effective-config,
#                                       provenance, report and memory-summary
#                                       written; every step recorded; image
#                                       digest resolved; fold gauge and Mimir
#                                       readiness stamped; Ravel's token never
#                                       on a command line; torn down with
#                                       down -v
#   b  ingest fails, no report       -> exit 70, the message and stamps.json
#                                       name step ingest, no report.json, no
#                                       query run, still torn down
#   q  a row's read-back fails       -> exit 70 naming ingest; every later step
#                                       still runs, query with
#                                       --diagnostic-after-failed-ingest, validate
#                                       refuses the report; mimir-readiness is
#                                       stamped, not checked
#   q2 a row stalls                  -> the same, exit 70 naming ingest
#   q3 q plus an --rss-band breach   -> exit 70 naming ingest, memory listed in
#                                       failed_after_ingest and
#                                       deferred_failures, after stop, fold,
#                                       start and readback-folded ran
#   q4 the oracle's read-back fails, -> exit 70 naming ingest at query: query
#      plus an --rss-band breach        refuses, no report.json, no validate;
#                                       only query in failed_after_ingest, the
#                                       breach recorded in memory-summary.json
#   r  ingest exits non-zero, every  -> exit 70 naming ingest at once, no
#      row verified                     capture, no query
#   c  --ravel-image without digest  -> exit 65, nothing started, no stamps
#   d  --rss-band breach             -> exit 75 naming memory, memory-summary.json
#                                       records the band as above, memory in
#                                       deferred_failures, stop, fold, start
#                                       and readback-folded ran first, torn
#                                       down
#   e  OOM-killed container          -> the same, memory-summary.json names it
#   e2 d plus a failed folded        -> exit 70 naming readback-folded, memory
#      read-back                        in deferred_failures, the message names
#                                       both
#   e3 diagnostic mode plus an       -> exit 75 at once, nothing deferred
#      --rss-band breach
#   e4 u7 plus an --rss-band breach  -> the four skipped, then exit 70 naming
#                                       ingest, memory in failed_after_ingest
#   f  diagnostic mode               -> exit 0, falsification.json carries the
#                                       HTTP status, errorType, error and
#                                       series count; no report.json; stamps
#                                       say diagnostic: true; Prometheus alone
#                                       started with the override; ingest into
#                                       Prometheus only
#   f2 diagnostic on a profile the   -> exit 65, nothing started, no stamps
#      entry is not declared for
#   g  --keep, --passes, --reps      -> exit 0, no down -v, stamps say kept;
#                                       --passes and --reps reach the query run
#   h  usage and refusals            -> 64 on an unknown flag, 65 on a missing
#                                       bin, an off-grid anchor, an out-dir
#                                       holding a report, leftover volumes
#   i  qualify fails                 -> exit 70, step qualify, torn down
#   j  no fold gauge on /metrics     -> stamps ravel_catalog_fold "absent"
#   k  capture exits 1 (partial)     -> exit 70, step capture, no query run,
#                                       torn down
#   l  a profile other than ci       -> exit 0, ingest runs without the
#                                       in-process row; stamps say skipped
#   m  ingest wall-time ceilings     -> each profile passes its
#                                       --max-ingest-secs (ci 600, cardinality
#                                       14400, history 72000, churn 18000), in
#                                       diagnostic mode too; no shard or batch
#                                       flag, so the bin's defaults of 50
#                                       shards and 2000 points apply; and its
#                                       --readback-timeout-secs (ci 30,
#                                       cardinality 900, history 300, churn
#                                       900)
#   n  s3s-fs fetch                  -> a (empty cache): the x86_64 asset is
#                                       downloaded, cached executable, stamped
#                                       (object_store) and its path reaches
#                                       compose up as S3S_FS_BIN; n1: a cached
#                                       binary with the pinned sha256 is
#                                       reused, no download; n2: a download
#                                       with another sha256 exits 65, step
#                                       fetch-s3s-fs, nothing cached or
#                                       started; n3: a cached binary with
#                                       another sha256 exits 65, no download,
#                                       nothing started; n4: an engine arch
#                                       other than amd64/arm64 exits 65 before
#                                       stamps; n5: with the engine silent,
#                                       uname -m aarch64 fetches the aarch64
#                                       asset; n6: a failed download exits 70;
#                                       n7: an arm64 engine on a host whose
#                                       uname -m says arm64 (macOS) fetches
#                                       aarch64; n8: an amd64 engine fetches
#                                       x86_64 whatever uname -m says; n9: no
#                                       sha256sum, shasum -a 256 hashes; n10:
#                                       the same refuses a mismatch with 65;
#                                       n11: neither tool exits 65 before
#                                       stamps; f: a diagnostic run fetches
#                                       nothing
#   p  local-build image           -> --ravel-image REF --ravel-image-id ID passes
#                                       when docker image inspect reports Id ID;
#                                       stamps and provenance say local-build
#                                       with the Id; refused 65 before anything
#                                       starts when the Id differs, and with a
#                                       profile other than ci; both forms, or
#                                       neither, or an id without
#                                       --ravel-image, exit 64
#   o  descriptor limits             -> prometheus, victoriametrics, s3s,
#                                       mimir (docker-compose.yml) and
#                                       ravel-server (ravel.yml) each carry
#                                       ulimits nofile soft and hard 524288,
#                                       read from the files' text
#
#   s  the real-S3 lane              -> s: exit 0; compose takes real-s3.yml with
#                                       the prefix and region exported, no
#                                       s3s-fs download, stamps and provenance
#                                       name real S3 and billed requests; s1:
#                                       without the flags none of that happens;
#                                       s2-s7: a lone flag, a prefix S3 cannot
#                                       name or past 44 characters, a malformed
#                                       region and the falsification run exit 64,
#                                       and the usage names the flags; s8: an
#                                       engine arch with no s3s-fs asset passes;
#                                       s9: a full run unsets a caller's
#                                       METRICSBENCH_S3_BUCKET_SUFFIXES and
#                                       keeps all four buckets
#   t  real S3 with a local build    -> exit 65, nothing started
#   u  stop, fold, start, folded     -> u (case a's output): fold.out,
#      read-back                        readback-folded.json and both /metrics
#                                       scrapes written, the three stamps, the
#                                       calls in order memory, stop, fold,
#                                       start, readiness, scrape, read-back,
#                                       scrape, the fold run while ravel-server
#                                       was stopped; u1: a fold that sealed
#                                       nothing and u2: a watermark before the
#                                       ingest end hour exit 70 naming fold,
#                                       with no start; u2a: a failed stop and
#                                       u2b: a failed start exit 70 naming
#                                       their step; u3: a read-back-only exit
#                                       1 and u4: a failed scrape exit 70 naming
#                                       readback-folded; u5: Ravel's ingest
#                                       read-back failed, the four still run,
#                                       exit 70 naming ingest; u6: the same with
#                                       readback-folded listed after ingest; u7:
#                                       a Ravel row_failure and u8: a Ravel
#                                       stall skip them, stamped why; u9: the
#                                       diagnostic mode runs none; u10: the
#                                       real-S3 lane folds with its overlay;
#                                       u11: large fetch misses leave few
#                                       catalog GETs, a pass; u12: one catalog
#                                       GET per listed data object exits 70
#                                       naming readback-folded where the flush
#                                       counters would not, u13: listed after a
#                                       failed ingest; u14: no fetch-miss
#                                       counter, u15a: no ravel-objects.json
#                                       and u15b: no data.count in it exit 70
#                                       as could not measure; u15: no flush
#                                       counter stamps the cross-check null
#                                       and passes; u16: --folded-catalog-get-
#                                       max-fraction 1 passes u13's figures as
#                                       not discriminating; u17-u19: a
#                                       malformed or out-of-range fraction
#                                       exits 64; u20: a ci-sized run whose
#                                       limit is above its listed object count
#                                       passes as not discriminating; u21: a
#                                       cardinality-sized run within the floor
#                                       plus fraction passes, u22: above it
#                                       exits 70; u23: --folded-catalog-get-
#                                       floor 0 is stamped; u24-u27: a floor
#                                       that is not a whole number exits 64
#   w  scrapes around the query    -> w (case a's output): Ravel's and Mimir's
#      step                             /metrics before and after the query
#                                       step written, query_scrapes stamps ok
#                                       for all four, the before pair ahead of
#                                       the query run and the after pair
#                                       after it and ahead of validate and the
#                                       stop step; w1: Mimir refusing the
#                                       connection, w2: answering 503 and w3:
#                                       an empty body exit 0, stamped why,
#                                       with no Mimir files; w4: the same with
#                                       an --rss-band breach exits 75 as d;
#                                       q4: a refused query takes no after
#                                       pair, stamped not taken; f: the
#                                       diagnostic mode scrapes neither,
#                                       stamped not applicable
#   v  Ravel's objects               -> v: a listing of every kind splits into
#                                       data, commit, qualify and other with
#                                       their sum as total, stamped the same,
#                                       no band; the portable stack lists
#                                       ravel-metricsbench through
#                                       http://s3s:9000; the step sits
#                                       between mimir-readiness and capture;
#                                       v1: a band holding the data count
#                                       passes; v2: one holding the total and
#                                       the m/ count but not the data count
#                                       exits 70 naming objects; v3: a
#                                       malformed or inverted band exits 64;
#                                       v4: a band in the diagnostic mode
#                                       exits 64; v5: after a failed ingest
#                                       verification a band breach is listed
#                                       in failed_after_ingest; v6: a failed
#                                       listing and v7: a truncated one exit
#                                       70; v8: the real-S3 lane lists
#                                       PREFIX-ravel with no endpoint
#                                       override; f: the diagnostic mode runs
#                                       no objects step
#
#   x  object event-time spread     -> x (case a's output): ravel-object-spans.json
#                                       written after the fold, its five buckets
#                                       summing exactly to ravel-objects.json's
#                                       data count, distinct ingest hours and
#                                       snapshot parts, the stamp naming the
#                                       inspector commands, catalog list called
#                                       with --json and run.sh's field list
#                                       equal to ravel-cli's test's; x0: a
#                                       second count;
#                                       x1: no snapshot HEAD, x2: a failed
#                                       catalog list, x3: no fold, x4: a failed
#                                       catalog inspect and x6: a non-JSON
#                                       listing line are stamped failures, no
#                                       file; x5: L1 lines are read; x7: no
#                                       ravel-objects.json is null, not false;
#                                       b, u1, u2b, u3: an earlier end is
#                                       stamped not taken; f: not applicable
#   y  Ravel-only cold pass         -> y: --profile history on a corpus with
#                                       ids the real one lacks; the selection is
#                                       exactly its long_range class plus
#                                       mb_full_range_avg_over_time for the
#                                       profile, five repetitions each, a
#                                       restart before every cold query, the
#                                       order validate, memory, cold pass,
#                                       stop, the regime
#                                       cold-ravel-diagnostic marked non-
#                                       comparable, the five phases per record,
#                                       report.json's timed rows unchanged and
#                                       only the standard run writing it, each
#                                       run's resolve GETs,
#                                       unfoldedSegmentsResolved and fold
#                                       cycles, and the fold cycles before and
#                                       after the pass; y1: failing cold runs
#                                       are recorded, exit 0; y2: a failed
#                                       ingest runs none; y3: the real corpus's
#                                       four history entries; y4: a failed
#                                       restart and y5: a failed readiness wait
#                                       are recorded runs; y6: a missing record
#                                       is a named failed run; y7: an
#                                       unloadable corpus is a stamped failure;
#                                       y8: no fold-cycles sample is null with
#                                       why; y9: a duplicate record and y10: an
#                                       unreadable runs file are stamped
#                                       failures, no file; b: not taken
#   z  MB_STAGE1 (issue #3968)      -> z0: ravel.yml's entrypoint is the
#                                       image's ENTRYPOINT plus an empty
#                                       RAVEL_SERVER_EXTRA_FLAGS (rendered by
#                                       compose where the host has it), and a:
#                                       compose up gets it empty, no Stage 1
#                                       step, no comparable=false; z:
#                                       cardinality runs stage1-fold,
#                                       -unrouted, -leaves, -restart, -routed
#                                       and -holders after readback-folded in
#                                       that order, the folds pass exactly
#                                       their listed flags, three recreates
#                                       with --disable-fold (two unrouted, one
#                                       routed) each followed by readiness, a
#                                       catalog inspect stamped before each
#                                       pass, every record its pass label and
#                                       the inspected fold state, the leaves
#                                       requests by name, the compare counts
#                                       per pass, the holders listing,
#                                       download and window check, and
#                                       comparable=false on every provenance;
#                                       a and j: the query step's labels; z1:
#                                       ci (cold not applicable); z2: a
#                                       differing hash is recorded, exit 0;
#                                       z2b: the same two hashes in both
#                                       passes are multi-hash, not differing;
#                                       z3: history without the l1 arm and
#                                       z3b: churn refused 65; z4: a bad
#                                       value and z5: the diagnostic mode are
#                                       usage errors; z6: 0 is off; z7: a
#                                       failed rebuild, z8a, z8b, z8: no
#                                       readiness after each recreate, z10: a
#                                       failed download, z12: a leaf part
#                                       before the unrouted pass, z13: fewer
#                                       leaf parts than rebuilt before the
#                                       routed pass and z14: an inspect that
#                                       does not add up exit 70 naming the
#                                       step; z9: a failed ingest skips them;
#                                       z11: real S3 reads PREFIX-ravel; z15:
#                                       a failed routed record, z16: an
#                                       unrouted record pruned by the label
#                                       index, z17: a window mismatch and
#                                       z18: an unchecked window are counted,
#                                       exit 0; z19: a failed scrape before
#                                       the query step labels its records
#                                       unknown; z20: an in-window object
#                                       outside the name's postings and an
#                                       absent metric match the window check;
#                                       z21: incorrect in both passes and
#                                       z22: a routed status change (row 9);
#                                       z23: a statement not route-bound is
#                                       listed; z24: a parts_rebuilt that is
#                                       not a whole number refuses the routed
#                                       pass; z25: a routed prune count that
#                                       is not the expected one is a
#                                       mismatch; z26: a route-bound routed
#                                       record that read no leaf is counted,
#                                       z26u: one not route-bound is not;
#                                       z27: the figures of nightly run
#                                       42495422937 check clean; z28a-f: an
#                                       inspect stamp not written, a leaf part
#                                       count not read back or not a whole
#                                       number refuses each pass; z29a-d: a
#                                       watermark or parts figure not read
#                                       back or not a whole number refuses
#                                       the pass; z30: per-value route
#                                       figures over their bound counted.
#                                       Arms (issue #3969): za: every arm
#                                       on, their steps in order, seven
#                                       recreates (the control's alone on
#                                       the control image), the arm folds'
#                                       flags, the leaf-on extra-hour fold
#                                       from the routed HEAD and the
#                                       leaf-off one from the leafless HEAD,
#                                       the seal wait before compact-tenant,
#                                       the erasure's submit, pending pass,
#                                       maintain container (its key outside
#                                       the out dir) and status in order;
#                                       za1 (z1's run): no arm step, each arm
#                                       stamped skipped; zb (control), zc
#                                       (extra hour), zd (l1), ze (erasure):
#                                       each arm alone, with figures out of
#                                       its bands; zd2: zd with one bucket
#                                       held over a reader bound, stamped,
#                                       then stage1-l1-compact fails (70);
#                                       zd3: zd with no held_reader_bound
#                                       line (70), and the stage1-compact
#                                       op alone on such a text (3);
#                                       zb2: a 6% excess inside
#                                       the spread is not slower; zc2: the
#                                       leaf bytes over every object a tail
#                                       part covers; zf1: a control image
#                                       with no digest 65, zf2: no source
#                                       commit, zf3: arms without MB_STAGE1
#                                       and zf4: an unknown arm 64; zg: a
#                                       routed HEAD that does not read back
#                                       refuses the leaf-on fold (70); zg2:
#                                       a leaf-off fold switching off over
#                                       leaves is refused (70); zh: an
#                                       erasure never COMPLETED ends the run
#                                       at stage1-erasure-rewrite (70), its
#                                       key removed; zi: the erasure sleeps
#                                       to its seal deadline, from the submit
#                                       time, before the first poll; zi2: a
#                                       submit within the skew allowance of
#                                       the next hour waits for it too; zj:
#                                       an erasure that rewrote no part; zc3:
#                                       a re-encoded old part is a tail part;
#                                       zk: parts carried over the erased
#                                       hours; zl: an unrelated re-encode is
#                                       not an erased hour; zm: a maintain
#                                       container dead 60 s after it starts
#                                       ends the run (70) before the seal
#                                       wait; zn: the erasure alone, its
#                                       reference snapshot stamped routed;
#                                       zo: a rewrite that left hour
#                                       490001's keys listed.
#                                       Label index flag spelling (issue
#                                       #4145; the stub's main image takes
#                                       the opt-outs, its control the
#                                       opt-in, and refuses the other):
#                                       zs1: opt-in images, every arm on,
#                                       the opt-ins only where the index is
#                                       wanted on; zs2: opt-out images, the
#                                       opt-out only where it is wanted off,
#                                       the stage1.label_index_flags stamp
#                                       and the probes before up; zs3: a
#                                       help listing neither or both, zs4: a
#                                       control image listing neither and
#                                       zs5: a failed probe exit 70 at
#                                       stage1-flags with nothing up; zs6
#                                       (z6's run): no label index probe
#                                       without MB_STAGE1, only fold-flags'.
#                                       Leaf-off fold flag (issue #4202):
#                                       kl1: an image whose fold builds
#                                       leaves by default, every arm on,
#                                       --no-key-index-leaves on fold,
#                                       stage1-fold and
#                                       stage1-extra-hour-fold-off only;
#                                       kl2: an opt-in image, no leaf flag
#                                       there; kl3: the folded step's fold
#                                       without MB_STAGE1, the probe before
#                                       up; kl4: a failed probe exit 70 at
#                                       fold-flags with nothing up; each
#                                       stamps key_index_leaves_flag.
#                                       A leaf-off fold that reports
#                                       key_index_leaves_written 3 exits
#                                       70: kl5 the extra-hour leaf-off
#                                       fold at stage1-extra-hour, kl6 the
#                                       folded step's fold at fold, kl7
#                                       the stage1-fold baseline at
#                                       stage1-unrouted; kl8: a text report
#                                       with no such line passes, stamped
#                                       absent.
#                                       Series route (MB_SERIES_INDEX,
#                                       issue #4146): si1: an opt-out image,
#                                       --fold-metrics-series-index on the
#                                       routed recreate alone,
#                                       --metrics-series-index on the leaf
#                                       rebuild alone, stage1.series_index,
#                                       stage1.leaves.series_index and every
#                                       series-answered record checked
#                                       against expected_series_prunes;
#                                       si2: an opt-in image, every arm on,
#                                       the flags beside the label index's;
#                                       si3: a series prune mismatch names
#                                       the statement; si4: a declined
#                                       statement held to the label check, a
#                                       mixed one series_prune_unchecked;
#                                       si5: no MB_STAGE1 and si6: a value
#                                       other than 1 or 0 exit 64;
#                                       si-help-*: a help lacking either
#                                       flag exit 70 at stage1-flags with
#                                       nothing up; si7: the Ravel-only
#                                       shape's up and folds; si8: the
#                                       switch off, no series flag or stamp,
#                                       the holders stamp and
#                                       stage1-compare.json equal z's; si10:
#                                       a rebuild report without the series
#                                       figures exit 70 at
#                                       stage1-leaves-series.
#                                       History l1 and the Ravel-only shape
#                                       (issue #4392): hl1: history with
#                                       MB_STAGE1_ARMS=l1 runs; hl2: history
#                                       with another arm or the control arm
#                                       refused 65; ro1: --ravel-only on
#                                       history, its steps in order, Ravel
#                                       alone, no query step, the L0
#                                       catalog stopped, sealed and folded
#                                       as the L1 one before readback-l0,
#                                       each catalog state stamped once,
#                                       the L1 parts counted; mp1:
#                                       MB_L1_MAX_PART_BYTES on the
#                                       compact-tenant argv, 0 and no l1 arm
#                                       64; ro2: --ravel-only on cardinality
#                                       and churn, with --passes, --rss-band,
#                                       a folded-catalog flag, the
#                                       control arm or the diagnostic
#                                       refused 65, without
#                                       the l1 arm 64, with real S3 exit 0
#                                       (issue #4481); ro3: no l1 listing
#                                       time and ro3b: no GET byte counter
#                                       are misses (70); ro4: a 422 stamped
#                                       refused (budget), exit 0; ro4b: a
#                                       504 query deadline on the ingest
#                                       read-back stamped deadline, exit 0;
#                                       ro4c: a 504 there without the
#                                       deadline message exit 70; ro5: a
#                                       mismatch and ro5b: an error other
#                                       than a 422 exit 70; ro6: an L0
#                                       catalog that does not cover the
#                                       ingest refused 70; ro7: --ravel-only
#                                       on real S3: real-s3.yml, createbuckets
#                                       told to check PREFIX-ravel alone, no
#                                       Mimir, objects and read-backs naming
#                                       PREFIX-ravel, ravel_only.store and
#                                       object_store stamped; ro1's portable
#                                       ravel_only.store; ro8: a 504 query
#                                       deadline on L0 stamped deadline with
#                                       its elapsed ms, L1 matched, exit 0;
#                                       ro8b: the same on L1, the deadline
#                                       as the ms; ro8c: a 504 without the
#                                       deadline message and ro8d: the
#                                       message on a 500 exit 70; ro9: a
#                                       samples query failing after the L1
#                                       listing answered stamps the
#                                       listing's time and GETs from
#                                       readback_partial, exit 70; ro9b:
#                                       the same with the samples query
#                                       answering 422, error, exit 70; ro10:
#                                       ravel-only-differences on
#                                       postings_built (L0 true and L1
#                                       false, both true, one report
#                                       unreadable or unstamped) and
#                                       ravel-only-postings on fold reports;
#                                       ro11: the read-back ops on a series
#                                       422 (refused), a samples 422
#                                       (error, also at ingest) and null
#                                       listing GET deltas (a miss).
#                                       --resume-l1-from (issue #4748): re0
#                                       a ro7-shaped source stopped at
#                                       stage1-l1-compact; re1 resumed from
#                                       its out-dir: the resumed steps, no
#                                       ingest, createbuckets or fold before
#                                       compact-tenant, up --no-deps with
#                                       the fold off, one read-back of the
#                                       source's ingest.json at its anchor,
#                                       every ravel_only.resume key, the
#                                       run difference and the published
#                                       L1 parts (5 published, 8 m/l1 keys,
#                                       300 catalog rows); re-i1 a source
#                                       on another image (same_image false,
#                                       said); re-u1 to re-u4 usage 64;
#                                       re-r1 to re-r14 and re-r-FILE each
#                                       refusal 65 naming its check, nothing
#                                       brought up; re-v1 to re-v6 each
#                                       verify check failing alone, 70, no
#                                       compact-tenant; re-p1 more
#                                       unpublished m/l1 keys than inherited
#                                       70; re-p2 more published L1 parts
#                                       than m/l1 keys 70; re-d ro7
#                                       unchanged.
#                                       stage1-check.sh: the ci band file
#                                       clean on z1 (arm figures n/a), za
#                                       (the reference prune band n/a),
#                                       zn, zb2, zc2, zc3, z20 and z21, out
#                                       of band on z2, z2b, z15, z16, z17,
#                                       z22, zb, zc, zd, ze, zj, zk, zl, zo
#                                       and an
#                                       edited copy of
#                                       za, a
#                                       missing cold count, missing,
#                                       duplicated, not finite (a NaN figure
#                                       out of band, a NaN bound 65), a
#                                       profile mismatch (65) and usage (64).
#                                       The cardinality file's ADR-3694 row 3
#                                       figures on T8-shaped runs: in band
#                                       at T8, out of band at 435,000 probe
#                                       wire bytes per opened object, one
#                                       object opened beyond holders plus
#                                       tokens, value holders beyond the
#                                       resolved set and no probe phase;
#                                       missing without the figure.
#                                       The series file (ADR-4146 A1, A6):
#                                       every figure in band on si9 (A1's
#                                       141 holders, 4 tokens, 145 opened),
#                                       the prune mismatch out of band on
#                                       si3, missing on si8.
#                                       The Ravel-only history file (#3941):
#                                       every figure in band on ro8 with
#                                       history's object counts, the L1
#                                       listing at 40000 ms out of band.
#                                       Resumed (re1), stub-scale copies:
#                                       the history file fails on
#                                       ravel_only_l0_series_query_ms alone,
#                                       the resume file passes; the resume
#                                       file's shipped bands.
#                                       box-run.sh, sourced: the band file
#                                       per profile (refused for cardinality
#                                       without MB_STAGE1_BANDS) and
#                                       stage1_check's status and kept output;
#                                       ci_smoke's and measured_run's run.sh
#                                       argv and MB_L1_MAX_PART_BYTES with
#                                       RAVEL_ONLY and L1_MAX_PART_BYTES set,
#                                       0 and unset; SERIES_INDEX reaching
#                                       the measured run alone
#                                       launch.sh with an aws stub: each
#                                       MB_RAVEL_ONLY, MB_L1_MAX_PART_BYTES
#                                       and MB_SERIES_INDEX refusal exits 64
#                                       before any aws call;
#                                       the history Ravel-only launch's user
#                                       data, with and without a
#                                       real-s3-prefix; the env block's keys
#                                       unchanged without them.
#                                       make-buckets.sh with the aws stub:
#                                       four buckets per prefix, --ravel-only
#                                       PREFIX-ravel alone, no prefix 64;
#                                       box-run.sh's measured_bucket_suffixes
#   readback_kept_changes_no_object  --readback-kept, single shape, equal
#                                       listings -> exit 0; one record per
#                                       statement, each id once; no put, cp,
#                                       sync, rm or delete toward the bucket;
#                                       up names ravel-server alone with
#                                       --no-deps; the overlay command is
#                                       ravel.yml's item for item but
#                                       --mode query plus the Flight SQL
#                                       listener; createbuckets and
#                                       ravel-qualify only with their
#                                       entrypoint replaced; the
#                                       Authorization header from a 0600 file;
#                                       flight-sql through the bin, ok
#                                       the whole bucket listed twice, no
#                                       prefix, pages, keys and bytes stamped
#   readback_kept_key_added          a key added under a catalog path after
#                                       the lists -> 70 naming readonly-after
#                                       and the key
#   readback_kept_etag_changed       one key's ETag changed -> 70
#   readback_kept_head_changed       HEAD created_unix_ns changed -> 70
#   readback_kept_head_unreadable_*  catalog inspect prints "absent or
#                                       unreadable" for a HEAD the listing
#                                       holds -> 70 before, 71 after
#   readback_kept_head_absent        no HEAD in the listing or from inspect
#                                       on either side -> 0, HEAD null
#   readback_kept_sys_key_added,     a key added under sys/ (not under
#   readback_kept_admission_key_added,  sys/query/workers/) or under
#   readback_kept_tenancy_changed       admission/, sys/tenancy's ETag
#                                       changed -> 70 naming the key
#   readback_kept_worker_*           keys added under sys/query/workers/
#                                       (changed or not) -> 0, stamped with
#                                       their count; a pre-existing one
#                                       changed or removed -> 70
#   readback_kept_list_*_before,     a listing that exits non-zero, does not
#   readback_kept_list_*_after          parse or carries a NextToken -> 70 at
#                                       readonly-before, nothing up; 71 "not
#                                       checked" at readonly-after
#   readback_kept_inspect_fail_after the after HEAD read fails -> 71
#   readback_kept_failed_list_*      a failed list plus an added key -> 70
#                                       readonly-after, both stamped; plus a
#                                       failed after-listing -> 71
#   readback_kept_term, _int_key_added, _term_during_check
#                                       TERM during a list -> 143, checked
#                                       before compose down; INT plus an
#                                       added key -> 70; TERM during the
#                                       after-check is ignored -> 0
#   readback_kept_absent_tenancy,    sys/tenancy or sys/gc absent -> 67,
#   readback_kept_absent_gc             nothing up
#   readback_kept_extra_*            --frobnicate and a flag with no value
#                                       -> 65; both allowed flags in both
#                                       forms reach each server's command
#                                       once, the entrypoints append nothing
#   readback_kept_writer_*           each writer switch (MB_STAGE1,
#                                       MB_STAGE1_ARMS, MB_SERIES_INDEX,
#                                       MB_CONTROL_IMAGE, --ravel-only,
#                                       --resume-l1-from, the diagnostic,
#                                       --passes, --reps, --rss-band, a
#                                       writer flag in either extra-flags
#                                       variable) -> 65, nothing started
#   readback_kept_list_unparsable    a statement file that does not parse
#                                       -> 64, nothing started
#   readback_kept_collector_*        --collector with an empty and with a
#                                       malformed digest -> 65; with a
#                                       well-formed one the collector is up,
#                                       server a alone exports and has
#                                       RUST_LOG (the A/A pair differs by
#                                       exactly those), spans stamped
#   readback_kept_fanout             three query services with
#                                       --distributed-query and the key and
#                                       TLS mount, the real-S3 environment on
#                                       each, openssl with the SAN and both
#                                       EKUs, the TLS directory gone and
#                                       never stamped, memory.jsonl naming
#                                       both workers, the added
#                                       sys/query/workers/ keys stamped
#   readback_kept_pair               server b on RAVEL_IMAGE_B, port 4319,
#                                       the same environment; both containers
#                                       inspected at the list's end, kept
#                                       whole and stamped; nothing apart
#   readback_kept_pair_b_oom, _pair_a_oom
#                                       server b OOM-killed: said, stamped,
#                                       in server_b_apart, not oom_killed ->
#                                       0; server a killed -> 75 memory
#   readback_kept_oom_before_recreate
#                                       a kill in list one, whose container
#                                       list two's recreate removed: one's
#                                       inspect shows it, the final one does
#                                       not -> 75 memory naming server a
#   readback_kept_containers_unread  a list's inspect exits 1 -> 70
#                                       containers-LABEL naming the service,
#                                       nothing stamped, after-check run
#   readback_kept_dropped_record     one id recorded twice, one never -> 70
#   readback_kept_probe_check        the windows' counts sum to the source's
#                                       -> 0; four per window -> 70
#                                       probe-mismatch, the lists void
#   readback_kept_deadline           server_deadline_s changes only that
#                                       list's --gc-max-query-duration
#   readback_kept_not_ready          a server refusing the bucket's
#                                       qualification -> 70 naming store
#                                       qualify; a warning naming
#                                       qualification beside another failure
#                                       -> 70 not ready, not that refusal
#   readback_kept_bucket_*           a statements file written for another
#                                       bucket, and a bucket the source does
#                                       not name -> 65, nothing started
#   readback_kept_recreate_*         recreate false on the first list, or
#                                       after a list of another shape,
#                                       deadline or collector setting -> 64,
#                                       nothing started
#   readback_kept_fill_*             a probe selector or a query holding
#                                       FILL -> 65, nothing started
#   readback_kept_empty_bucket       no key under t/ before the lists
#                                       -> 70 at readonly-before, no list run
#   readback_kept_shipped_*          statements/run-a-history.json,
#                                       run-b-leg-h.json and run-b-leg-c.json
#                                       each run against a source naming its
#                                       bucket -> 0; their deadlines, grids
#                                       and SQL window; which lists are
#                                       uninstrumented
#   readback_kept_query_id_*         METRICSBENCH_QUERY_ID_SEED fixed: ids
#                                       sent for instant, range and flight-sql
#                                       statements alone, each the derivation from seed,
#                                       label and id; each block kept whole in
#                                       the sidecar, projected exactly, stamped;
#                                       the same seed the same ids; a malformed
#                                       seed -> 65; no seed: random, other ids
#   a_timeout_records_the_server_diagnostic*
#                                       a client timeout's record found on try
#                                       1, kept whole, #4843's counts left out
#                                       of the projection, requests on an
#                                       allow-list; found on try 3 after two
#                                       waits; 404 ten tries, nine waits -> 70
#                                       diagnostics, after-check run; 401 one
#                                       try -> 70; transport errors -> 70; a
#                                       504 naming the id -> server-record
#   readback_kept_query_id_mismatch, a header or a block naming another id
#   readback_kept_query_id_block_mismatch  -> 70 naming the statements
#   readback_kept_timings_nulls      null kept as null, absent paths left out
#                                       and named, neither written as 0
#   readback_kept_uninstrumented*    uninstrumented b: ids sent, no echo, no
#                                       block, no fetch -> 0; undeclared ->
#                                       70 absent and missing; b on a single
#                                       list or a target c -> 64
#   readback_kept_diagnostics_flag_refused
#                                       --query-diagnostics-max-bytes 0 -> 65
#   readback_kept_diagnostics_flag_refused_b
#                                       the same in RAVEL_SERVER_B_EXTRA_FLAGS
#                                       -> 65, nothing started
#   readback_kept_listen_grpc_refused   --listen-grpc ADDR -> 65, nothing
#                                       started
#   readback_kept_b_read_permits     a pair list with server_b_read_permits
#                                       2 -> 0; server b's command is
#                                       ravel.yml's, --mode query, then
#                                       --cpu-gate-read-permits 2 once;
#                                       server a's carries none; stamped
#   readback_kept_read_permits_other_pair
#                                       a second pair list without the field
#                                       -> 0, its server b carries none
#   readback_kept_read_permits_bad_single, _bad_zero, _bad_true, _bad_string
#                                       the field on a single list, or 0,
#                                       true or "2" -> 64 naming the list and
#                                       the field, nothing started
#   readback_kept_read_permits_recreate, _recreate_same
#                                       recreate false after a list with
#                                       other permits -> 64 naming the field;
#                                       the same permits -> 0, processes kept
#   readback_kept_read_permits_variable_a, _variable_b
#                                       --cpu-gate-read-permits 2 in
#                                       RAVEL_SERVER_EXTRA_FLAGS or
#                                       RAVEL_SERVER_B_EXTRA_FLAGS -> 65
#                                       naming the variable and the two
#                                       flags, nothing started
#   readback_kept_30d_targets, _single
#                                       readback-30d targets a and b on a
#                                       pair -> 0, a then b per probe with
#                                       one request; targets b on a single
#                                       list -> 64, nothing started
#   readback_kept_shipped_gate       diagnostic-gate.json -> 0: every label
#                                       and id in order, 106 records, no
#                                       variable, every list's permits 2 and
#                                       the pair on server b alone
#   readback_kept_sidecar_dup, _drop, _ghost
#                                       a record with two sidecar lines or
#                                       none, a line naming no record -> 70
#                                       diagnostics, after-check run
#   a_timeout_records_the_server_diagnostic_bad_request, _record_other_id,
#   _record_timings_other_id,
#   _record_not_envelope, _server_error a 400 one try; a 200 naming another
#                                       id malformed and a mismatch; a found
#                                       record whose timings name another id
#                                       a mismatch -> 70; a 200
#                                       outside the envelope malformed and
#                                       no-response; 500 ten tries, nine
#                                       waits, other; each missing -> 70
#   readback_kept_error_response     a 422: refused, error-response, no
#                                       fetch -> 0
#   readback_kept_no_response        curl exit 7, no status: error,
#                                       no-response, no fetch, counted by
#                                       source -> 0
#   readback_kept_retry_ids          the ids sent derive from each sent
#                                       list's label; the 600 s retry's own
#   readback_kept_fanout_copied      64 slice entries projected in order,
#                                       abandoned and unknown statuses as
#                                       returned; a record's five entries
#   readback_kept_stamp_over_the_cap a list summary above 131,072 bytes
#                                       stamped whole through stdin -> 0
#   readback_kept_stamp_fails        a results stamp not written -> 70
#                                       results-LABEL, after-check run
#   readback_kept_stamp_fails_diagnostics
#                                       the diagnostics stamp not written
#                                       -> 70 diagnostics, after-check run
#   readback_kept_flight_sql_step    two flight-sql statements through the
#                                       bin: exact argv, window on one, the
#                                       query file the plan's SQL, the token
#                                       by variable only, ok rows 16, the
#                                       figures line parsed by id, the
#                                       listener and 4317 port in the
#                                       overlay, the bin stamped,
#                                       flight_lists fl 2 of 2 -> 0
#   readback_kept_flight_sql_list_no_doget, _list_one_early, _list_not_run
#                                       both statements end in GetFlightInfo
#                                       -> 70 diagnostics naming the list
#                                       and its counts; only the first does
#                                       -> 0, 2 of 1; a droppable flight list
#                                       recorded not-run counts nothing -> 0
#   readback_kept_flight_sql_figures_missing_none, _twice, _garbled,
#   _decode_error                    no figures line (ten reads, nine waits),
#                                       two, one that does not parse, none
#                                       after a decode error: missing,
#                                       duplicated, malformed -> 70
#                                       diagnostics naming ft/f-one
#   readback_kept_flight_sql_outcome_timeout, _error_DeadlineExceeded,
#   _error_FailedPrecondition, _admission, _admission_always, _gfi_error,
#   _gfi_error_line                  client timeout, server timeout,
#                                       refused, an admission refusal with
#                                       and without a line, each with a DoGet
#                                       sent (flight_lists 1 of 1) -> 0; a
#                                       GetFlightInfo error alone in its list
#                                       (one read, no wait) -> 70 diagnostics,
#                                       1 of 0; a line after that error
#                                       unexpected -> 70
#   readback_kept_flight_sql_no_bin, _target_b, _listen_grpc,
#   _timeout_range, _exit2, _none_no_bin
#                                       no bin -> 65 naming the build line;
#                                       target b -> 64; --listen-grpc in the
#                                       extra flags -> 65; client_timeout_s
#                                       86401 -> 64; bin exit 2 -> 70
#                                       statements-LABEL, after-check run; a
#                                       list with no flight-sql statement
#                                       needs no bin, overlay unchanged -> 0
#   readback_kept_flight_sql_audit_mode_on, _audit_mode_absent,
#   _audit_mode_twice                run.sh copied, its ravel.yml's
#                                       --audit-mode on, absent or twice -> 65
#                                       naming the audit write, nothing
#                                       started
#   readback_kept_flight_sql_recreate_false, _recreate_passes,
#   _recreate_after_flight              a recreate-false flight list after a
#                                       head with none -> 64 naming it, the
#                                       head and the listener; passes 2 of a
#                                       flight list
#                                       -> 0, both figures-line, one compose up;
#                                       a recreate-false list with none after a
#                                       flight list -> 0, one compose up
#   readback_kept_flight_sql_recreate_two_back, _recreate_head_plain
#                                       flight, plain, flight chained on the
#                                       first's processes -> 0, one compose
#                                       up, the third figures-line; flight,
#                                       then a plain head, then a kept flight
#                                       list -> 64 naming it and the head
#   readback_kept_flight_sql_figures_unread_gfi, _figures_unread_ok,
#   _figures_read_retried            every figures read exits 1 after a
#                                       GetFlightInfo error (one read) or a
#                                       DoGet (ten reads, nine waits): source
#                                       unread, exit file 1 -> 70 diagnostics;
#                                       only the first read exits 1: two
#                                       reads, figures-line, exit file 0 -> 0
#   readback_kept_flight_sql_noout   the bin exits 0 with no out file -> 70
#                                       statements-LABEL, tail not sent,
#                                       after-check run
#
# Every JSON field is asserted by parsing it with python3 -I, not by grep.
#
# Run: bash deploy/metricsbench/tests/run.test.sh [PART]
#
# No PART runs every case. PART 1 runs the cases before the seam, PART 2 the
# cases from the seam on (grep "the seam"); CI runs each on its own runner.
# Anything else exits 64 and runs nothing. The last line names the part that
# ran and its counts.
set -uo pipefail

case "$#:${1-}" in
  0:) part=all ;;
  1:1 | 1:2) part="$1" ;;
  *)
    echo "usage: run.test.sh [1|2]" >&2
    exit 64
    ;;
esac

HERE="$(cd "$(dirname "$0")" && pwd)"
SCRIPT="${HERE}/../run.sh"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/metricsbench-run-test.XXXXXX")"
trap 'rm -rf "${TMP}"' EXIT

fails=0
passes=0

pass() {
  passes=$((passes + 1))
  echo "PASS: $1"
}
fail() {
  fails=$((fails + 1))
  echo "FAIL: $1"
}
# finish: the last line, and the exit code.
finish() {
  echo
  echo "part ${part}: ${passes} passed, ${fails} failed"
  [ "${fails}" -eq 0 ]
  exit
}

DIGEST="42116db1a8b2b0da52b5bc71219678d9b32d42aefb61ba46152ba9f9968d5ca7"
IMAGE="ghcr.io/nofireai/ravel-server:manual-0bf5fed@sha256:${DIGEST}"
COMMIT="0bf5fedb2834df7dc87f8086701dd289b049efb0"
ANCHOR=1760000010000

BIN="${TMP}/bin"
mkdir -p "${BIN}"
REAL_UNAME="$(command -v uname)"
REAL_DATE="$(command -v date)"

S3S_RELEASE="s3s-fs-0.17.0-ravel.3"
S3S_SHA_X86_64="99592a8a64cbb773c34aee9966537eb4d1091d9a91b70699220f1f34dd4b384e"
S3S_SHA_AARCH64="92d7bbbb29bd4c5aee00b5f1c280c1402e799ed8a28f497e5ba813f1ebc3eecc"

# --- stubs -------------------------------------------------------------------

# docker: version (Server.Arch is STUB_ENGINE_ARCH, default amd64; exit 1
# with STUB_ENGINE_DOWN), compose up/ps/config/down/logs/stop/start (each up
# and start also logged as a docker-compose-up/-start line), stats,
# inspect (with --format, the maintain container's State.Status), logs,
# run (a binary's --help), image inspect and volume ls, with the stack's up/down state in
# $STUB_STATE and ravel-server's stopped/running state in $STUB_STATE.ravel.
cat >"${BIN}/docker" <<'STUB'
#!/usr/bin/env bash
printf 'docker %s\n' "$*" >>"${STUB_LOG}"
running_services() {
  if [ -f "${STUB_STATE}.services" ]; then cat "${STUB_STATE}.services"; fi
}
# help_style IMAGE: the metrics label index's flag spelling of IMAGE's
# binaries, STUB_CONTROL_HELP_STYLE (default opt-in, an image built before
# issue #4145) for the control image, STUB_HELP_STYLE (default opt-out) for
# any other: opt-in, opt-out, neither or both.
help_style() {
  case "$1" in
    *ravel-control*) echo "${STUB_CONTROL_HELP_STYLE:-opt-in}" ;;
    *) echo "${STUB_HELP_STYLE:-opt-out}" ;;
  esac
}
# leaf_style: ravel-cli catalog fold's key-index leaf flags,
# STUB_LEAF_HELP_STYLE: opt-in (the default, an image built before issue
# #4200: --key-index-leaves only, no leaf unless asked) or opt-out (built
# after: --key-index-leaves and --no-key-index-leaves, leaves by default).
leaf_style() {
  echo "${STUB_LEAF_HELP_STYLE:-opt-in}"
}
# series_help: which binaries list the metrics series index switch,
# STUB_SERIES_HELP: none (the default, an image built before ADR-4146 step
# M1), both, server (ravel-server only) or cli (ravel-cli only).
series_help() {
  echo "${STUB_SERIES_HELP:-none}"
}
# series_flag BINARY: the series switch of BINARY.
series_flag() {
  case "$1" in
    */ravel-server) echo --fold-metrics-series-index ;;
    *) echo --metrics-series-index ;;
  esac
}
# reject_flags IMAGE WORDS...: exit 2 as clap does on a label index flag
# IMAGE's binaries do not take, on a series index switch series_help does not
# list, or on --no-key-index-leaves where leaf_style is opt-in.
reject_flags() {
  local style w
  style="$(help_style "$1")"
  shift
  for w in "$@"; do
    case "$(series_help):${w}" in
      both:*) ;;
      server:--fold-metrics-series-index | cli:--metrics-series-index) ;;
      *:--fold-metrics-series-index | *:--metrics-series-index)
        printf 'docker-reject %s %s\n' "${RAVEL_IMAGE-}" "$w" >>"${STUB_LOG}"
        echo "error: unexpected argument '${w}' found" >&2
        exit 2
        ;;
    esac
    if [ "$(leaf_style):${w}" = "opt-in:--no-key-index-leaves" ]; then
      printf 'docker-reject %s %s\n' "${RAVEL_IMAGE-}" "$w" >>"${STUB_LOG}"
      echo "error: unexpected argument '${w}' found" >&2
      exit 2
    fi
    case "${style}:${w}" in
      opt-out:--fold-metrics-label-index | opt-out:--metrics-label-index | \
        opt-in:--no-fold-metrics-label-index | opt-in:--no-metrics-label-index | \
        neither:*-metrics-label-index)
        printf 'docker-reject %s %s\n' "$1" "$w" >>"${STUB_LOG}"
        echo "error: unexpected argument '${w}' found" >&2
        exit 2
        ;;
    esac
  done
}
case "$1" in
  version)
    if [ -n "${STUB_ENGINE_DOWN:-}" ]; then
      echo "Cannot connect to the Docker daemon" >&2
      exit 1
    fi
    echo "${STUB_ENGINE_ARCH:-amd64}"
    ;;
  compose)
    shift
    while [ "$1" = "-f" ]; do shift 2; done
    sub="$1"
    shift
    case "$sub" in
      up | start)
        printf 'docker-compose-%s %s\n' "$sub" "$*" >>"${STUB_LOG}"
        ;;
    esac
    # Once ravel-server has been stopped, a start or up of it reruns its
    # one-shot dependencies unless the up carries --no-deps, and on the
    # real-S3 lane createbuckets refuses the bucket it already filled: the
    # stub fails that call the way compose did there. --no-deps alone starts
    # the stopped container, exit STUB_START_EXIT.
    if [ "$(cat "${STUB_STATE}.ravel" 2>/dev/null)" = stopped ] &&
      { [ "$sub" = start ] || [ "$sub" = up ]; } && [ "${!#}" = ravel-server ]; then
      case " $* " in
        *" --no-deps "*) ;;
        *)
          printf 'docker-oneshot started %s\n' createbuckets ravel-qualify >>"${STUB_LOG}"
          echo 'service "createbuckets" didn'"'"'t complete successfully: exit 1' >&2
          exit 1
          ;;
      esac
      # A recreate of the stopped container is logged as any other recreate.
      case " $* " in
        *" --force-recreate "*) echo running >"${STUB_STATE}.ravel" ;;
        *)
          [ "${STUB_START_EXIT:-0}" -eq 0 ] || exit "${STUB_START_EXIT}"
          echo running >"${STUB_STATE}.ravel"
          rm -f "${STUB_STATE}.notready"
          exit 0
          ;;
      esac
    fi
    case "$sub" in
      # The Stage 1 recreates of ravel-server: each logs the flags ravel.yml
      # appends to its entrypoint, exit STUB_RECREATE_EXIT; after recreate
      # number STUB_RECREATE_NOT_READY (1-based) ravel's buildinfo answers 503.
      up)
        case " $* " in
          *" --force-recreate "*)
            printf 'docker-env recreate RAVEL_SERVER_EXTRA_FLAGS=%s\n' "${RAVEL_SERVER_EXTRA_FLAGS-<unset>}" >>"${STUB_LOG}"
            printf 'docker-image recreate RAVEL_IMAGE=%s\n' "${RAVEL_IMAGE-<unset>}" >>"${STUB_LOG}"
            # shellcheck disable=SC2086
            reject_flags "${RAVEL_IMAGE-}" ${RAVEL_SERVER_EXTRA_FLAGS-}
            [ "${STUB_RECREATE_EXIT:-0}" -eq 0 ] || exit "${STUB_RECREATE_EXIT}"
            n=$(($(cat "${STUB_STATE}.recreates" 2>/dev/null || echo 0) + 1))
            echo "$n" >"${STUB_STATE}.recreates"
            rm -f "${STUB_STATE}.notready"
            [ "${STUB_RECREATE_NOT_READY:-0}" != "$n" ] || : >"${STUB_STATE}.notready"
            exit 0
            ;;
        esac
        [ "${STUB_UP_EXIT:-0}" -eq 0 ] || exit "${STUB_UP_EXIT}"
        printf 'docker-env up S3S_FS_BIN=%s\n' "${S3S_FS_BIN-<unset>}" >>"${STUB_LOG}"
        printf 'docker-env up RAVEL_SERVER_EXTRA_FLAGS=%s\n' "${RAVEL_SERVER_EXTRA_FLAGS-<unset>}" >>"${STUB_LOG}"
        printf 'docker-env up S3_PREFIX=%s S3_REGION=%s\n' "${METRICSBENCH_S3_BUCKET_PREFIX-<unset>}" "${METRICSBENCH_S3_REGION-<unset>}" >>"${STUB_LOG}"
        printf 'docker-env up S3_BUCKET_SUFFIXES=%s\n' "${METRICSBENCH_S3_BUCKET_SUFFIXES-<unset>}" >>"${STUB_LOG}"
        # shellcheck disable=SC2086
        reject_flags "${RAVEL_IMAGE-}" ${RAVEL_SERVER_EXTRA_FLAGS-}
        # The background fold builds key-index leaves under
        # --fold-key-index-leaves, with a label_value leaf in every part when
        # the image builds the label index by default and is not told not to;
        # catalog inspect then reports every part as leafy.
        case "$(help_style "${RAVEL_IMAGE-}"): ${RAVEL_SERVER_EXTRA_FLAGS-} " in
          opt-out:*" --no-fold-metrics-label-index "*) ;;
          opt-out:*" --fold-key-index-leaves "*) : >"${STUB_STATE}.labelled" ;;
        esac
        echo up >"${STUB_STATE}"
        if [ "$#" -gt 1 ]; then
          shift
          for s in "$@"; do
            case "$s" in -*) ;; *) printf '%s\n' "$s" ;; esac
          done >"${STUB_STATE}.services"
        else
          printf '%s\n' s3s prometheus victoriametrics mimir ravel-server >"${STUB_STATE}.services"
          printf '%s\n' createbuckets ravel-qualify >"${STUB_STATE}.oneshots"
        fi
        ;;
      ps)
        [ "$(cat "${STUB_STATE}" 2>/dev/null)" = up ] || exit 0
        all=0
        [ "$1" = "-a" ] && all=1 && shift
        [ "$1" = "-q" ] && shift
        if [ -n "${1:-}" ]; then
          echo "id-$1"
          exit 0
        fi
        for s in $(running_services); do echo "id-$s"; done
        if [ "$all" -eq 1 ] && [ -f "${STUB_STATE}.oneshots" ]; then
          for s in $(cat "${STUB_STATE}.oneshots"); do echo "id-$s"; done
        fi
        ;;
      config)
        cat <<'JSON'
{"services": {"prometheus": {"image": "prom/prometheus@sha256:aaaa", "command": ["--config.file=/etc/prometheus/prometheus.yml", "--query.max-samples=50000000", "--web.enable-remote-write-receiver"]}}}
JSON
        ;;
      down)
        echo down >"${STUB_STATE}"
        ;;
      logs)
        echo "stub compose logs"
        ;;
      # stop and start: ravel-server's state for the fold to log, exit
      # STUB_STOP_EXIT / STUB_START_EXIT (a start of a stopped ravel-server
      # is handled above). On stop, STUB_OBJECTS_DOC_AT (a
      # ravel-objects.json path) is replaced by STUB_OBJECTS_DOC, or removed
      # when that is empty, after the objects step wrote it.
      stop)
        [ "${STUB_STOP_EXIT:-0}" -eq 0 ] || exit "${STUB_STOP_EXIT}"
        [ "$1" = ravel-server ] && echo stopped >"${STUB_STATE}.ravel"
        if [ -n "${STUB_OBJECTS_DOC_AT:-}" ]; then
          if [ -n "${STUB_OBJECTS_DOC:-}" ]; then
            printf '%s\n' "${STUB_OBJECTS_DOC}" >"${STUB_OBJECTS_DOC_AT}"
          else
            rm -f "${STUB_OBJECTS_DOC_AT}"
          fi
        fi
        ;;
      start)
        [ "${STUB_START_EXIT:-0}" -eq 0 ] || exit "${STUB_START_EXIT}"
        ;;
      # restart (the cold pass): exit STUB_RESTART_EXIT; with
      # STUB_RESTART_NOT_READY, ravel's buildinfo answers 503 until the
      # folded steps start the stopped container again.
      restart)
        [ "${STUB_RESTART_EXIT:-0}" -eq 0 ] || exit "${STUB_RESTART_EXIT}"
        [ -z "${STUB_RESTART_NOT_READY:-}" ] || : >"${STUB_STATE}.notready"
        ;;
      run)
        printf 'docker-image run RAVEL_IMAGE=%s\n' "${RAVEL_IMAGE-<unset>}" >>"${STUB_LOG}"
        case " $* " in
          # ravel-qualify with its default command (ravel.yml: --store s3
          # store qualify), as the resumed shape runs it in place of the
          # one-shots up starts; exit STUB_QUALIFY_RUN_EXIT.
          " --rm --no-deps -T ravel-qualify ")
            echo 'docker-qualify default-command' >>"${STUB_LOG}"
            [ "${STUB_QUALIFY_RUN_EXIT:-0}" -eq 0 ] || exit "${STUB_QUALIFY_RUN_EXIT}"
            echo 'store qualify: ok'
            ;;
          # The Stage 1 arms' HEAD save and restore (aws s3 cp on
          # createbuckets): a download to /stage1-s3/NAME/ writes the HEAD
          # $STUB_STATE.head holds (default head-0) under the host directory
          # mounted at /stage1-s3; an upload from there puts it back, or
          # "broken" with STUB_HEAD_RESTORE_BROKEN.
          *" s3 cp "*)
            argv_=("$@")
            host="" src="" dst=""
            for ((i = 0; i < ${#argv_[@]}; i++)); do
              case "${argv_[$i]}" in
                -v) [ "${argv_[$((i + 1))]#*:}" != /stage1-s3 ] || host="${argv_[$((i + 1))]%%:*}" ;;
                cp) src="${argv_[$((i + 2))]}" dst="${argv_[$((i + 3))]}" ;;
              esac
            done
            case "$dst" in
              /stage1-s3/*)
                head="${host}${dst#/stage1-s3}h1/catalog/m"
                mkdir -p "$head"
                if [ -s "${STUB_STATE}.head" ]; then cp "${STUB_STATE}.head" "${head}/HEAD"; else echo head-0 >"${head}/HEAD"; fi
                ;;
              *)
                if [ -n "${STUB_HEAD_RESTORE_BROKEN:-}" ]; then
                  echo broken >"${STUB_STATE}.head"
                else
                  cp "${host}${src#/stage1-s3}h1/catalog/m/HEAD" "${STUB_STATE}.head"
                fi
                ;;
            esac
            ;;
          # maintain compact-tenant (services/ravel-cli/src/maintain.rs):
          # the header, 2 hours compacted on shard 0 and 2 parts written;
          # exit STUB_COMPACT_EXIT. STUB_COMPACT_HELD=1 adds one bucket held
          # over a reader bound and prints held_reader_bound: 1; =absent
          # prints no held_reader_bound line.
          *" compact-tenant "*)
            [ "${STUB_COMPACT_EXIT:-0}" -eq 0 ] || exit "${STUB_COMPACT_EXIT}"
            echo 'store: s3'                                      # maintain.rs:1134 (store.rs:90-96)
            echo 'tenant: metricsbench'                           # maintain.rs:1153
            echo 'signal: Metrics'                                # maintain.rs:1154
            echo 'shards: 4'                                      # maintain.rs:1155
            echo 'hour_range: [0, 490002]'                        # maintain.rs:1156
            echo 'max_flush_lifetime_ns: 0'                       # maintain.rs:1157-1161
            # maintain.rs:438 (crates/ravel-maintain/src/config.rs:1441-1465)
            echo 'rlog_l1_part_memory_target_bytes: 268435456 (resolved from a memory budget of 1073741824 over 1 concurrent merge; bound by the 268435456-byte floor)'
            echo 'rlog_max_l1_part_bytes: 268435456'              # maintain.rs:439-443
            echo 'rspan_l1_part_memory_target_bytes: 268435456'   # maintain.rs:444-448
            echo 'max_l1_part_bytes: 268435456'                   # maintain.rs:449
            echo 'input_read_concurrency: 32'                     # maintain.rs:1162-1166
            echo 'dry_run: false'                                 # maintain.rs:1168
            echo 'claims: on process_id=stub min_input_bytes=67108864 lease_ms=300000' # maintain.rs:171-176, 1169
            echo 'shard=0 hour=490000 outcome=Compacted parts=1 publish=Published' # maintain.rs:1463-1466
            echo 'shard=0 hour=490001 outcome=Compacted parts=1 publish=Published' # maintain.rs:1463-1466
            [ "${STUB_COMPACT_HELD:-}" != 1 ] ||
              echo 'shard=1 hour=490000 outcome=HeldReaderBound series_id=7 quantity="runs" count=4473925 bound=4473924'
            printf 'compacted: 2\nalready: 0\nrewrite_present: 0\nnot_sealed: 0\nbelow_min: 0\ntombstoned: 0\nclaim_skipped: 0\nclaim_cancelled: 0\nheld_out_of_window: 0\ngeometry_unsupported: 0\n' # maintain.rs:1232-1241
            case "${STUB_COMPACT_HELD:-}" in
              1) echo 'held_reader_bound: 1' ;;
              absent) ;;
              *) echo 'held_reader_bound: 0' ;;
            esac
            printf 'parts (wrote): 2\nwall_time_ms: 40\n'        # maintain.rs:1242-1243
            printf 'failed: 0\nbucket_concurrency: 4\n'           # maintain.rs:1258-1259
            : >"${STUB_STATE}.compacted"
            ;;
          # erase submit (services/ravel-cli/src/erase.rs): with
          # STUB_CLOCK_AT_SUBMIT, the stubbed date reads that instant from
          # here on.
          *" erase submit "*)
            [ "${STUB_ERASE_SUBMIT_EXIT:-0}" -eq 0 ] || exit "${STUB_ERASE_SUBMIT_EXIT}"
            argv_=("$@")
            for ((i = 0; i < ${#argv_[@]}; i++)); do
              [ "${argv_[$i]}" != --request-id ] || id="${argv_[$((i + 1))]}"
            done
            echo "submitted erasure request ${id}"               # erase.rs:138
            echo "  key: t/h1/m/del/${id}.dreq"                  # erase.rs:139 (crates/ravel-commit/src/keys.rs:824-847)
            [ -z "${STUB_CLOCK_AT_SUBMIT:-}" ] || echo "${STUB_CLOCK_AT_SUBMIT}" >"${STUB_STATE}.clock"
            ;;
          # erase status (services/ravel-cli/src/erase.rs print_state):
          # COMPLETED once the maintain container has started, PENDING before
          # it or with STUB_ERASE_PENDING. A completion record's bucket drops
          # are empty (services/ravel-server/src/maintain.rs:3799-3819), so
          # COMPLETED lists no bucket line.
          *" erase status "*)
            argv_=("$@")
            for ((i = 0; i < ${#argv_[@]}; i++)); do
              [ "${argv_[$i]}" != --request-id ] || id="${argv_[$((i + 1))]}"
            done
            if [ -z "${STUB_ERASE_PENDING:-}" ] && [ -e "${STUB_STATE}.maintain" ]; then
              echo "${id}: COMPLETED"                             # erase.rs:764
              echo '  requested_unix_ns: 1764001800000000000'     # erase.rs:765
              echo '  completed_unix_ns: 1764007560000000000'     # erase.rs:766
              echo '  deferral cause: none (completed cleanly)'   # erase.rs:767-770, 729
              echo '  per-bucket dropped counts (0 bucket(s), 0 record(s) total):' # erase.rs:776-779
              : >"${STUB_STATE}.erased"
            else
              echo "${id}: PENDING"                               # erase.rs:742
              echo '  created_unix_ns: 1764001800000000000'       # erase.rs:743
              echo '  predicate: instance=metricsbench-instance-0' # erase.rs:744-750
              echo '  event-time window: none (whole retained history)' # erase.rs:757
              echo '  reason: metricsbench stage1 erasure arm'    # erase.rs:759-761
            fi
            ;;
          *" --mode maintain "*)
            [ "${STUB_MAINTAIN_EXIT:-0}" -eq 0 ] || exit "${STUB_MAINTAIN_EXIT}"
            : >"${STUB_STATE}.maintain"
            echo "id-maintain"
            ;;
          *" list-objects-v2 "*)
            # The objects step's listing of Ravel's bucket: STUB_LISTING's
            # file, else STUB_LIST_DATA (default 300) data objects and one
            # key of every other kind, and once compact-tenant ran the two L1
            # parts it wrote (STUB_L1_PUBLISHED instead, the L1 rows catalog
            # list then reports), 400 bytes each; STUB_L1_UNPUBLISHED more
            # m/l1 keys no catalog row names, from the start, and
            # STUB_L1_UNPUBLISHED_NEW more once compact-tenant ran; exit
            # STUB_LIST_EXIT.
            [ "${STUB_LIST_EXIT:-0}" -eq 0 ] || exit "${STUB_LIST_EXIT}"
            if [ -n "${STUB_LISTING:-}" ]; then
              cat "${STUB_LISTING}"
            else
              l1=0 stray="${STUB_L1_UNPUBLISHED:-0}"
              if [ -e "${STUB_STATE}.compacted" ]; then
                l1="${STUB_L1_PUBLISHED:-2}"
                stray=$((stray + ${STUB_L1_UNPUBLISHED_NEW:-0}))
              fi
              python3 -I -c 'import json,sys; n=int(sys.argv[1]); l1=int(sys.argv[2]); k=int(sys.argv[3]); print(json.dumps({"Contents": [{"Key": f"t/h1/m/l0/{i:06d}.rseg", "Size": 100} for i in range(n)] + [{"Key": f"t/h1/m/l1/0000/{490000+h}/{0xe0+h:016x}.0000.{0xe1+h:016x}.rseg", "Size": 400} for h in range(l1)] + [{"Key": f"t/h1/m/l1/0001/490000/{0xf0+s:016x}.0000.{0xf1+s:016x}.rseg", "Size": 400} for s in range(k)] + [{"Key": "t/h1/m/c/a", "Size": 10}, {"Key": "sys/qualify/p", "Size": 1}, {"Key": "t/h1/catalog/x", "Size": 5}]}))' "${STUB_LIST_DATA:-300}" "$l1" "$stray"
            fi
            ;;
          # stage1-holders' download: the STUB_LIST_DATA (default 300) data
          # objects catalog list names, written under the host directory
          # mounted at /stage1-objects; exit STUB_SYNC_EXIT.
          *" s3 sync "*)
            [ "${STUB_SYNC_EXIT:-0}" -eq 0 ] || exit "${STUB_SYNC_EXIT}"
            host=""
            while [ $# -gt 0 ]; do
              [ "$1" = -v ] && [ "${2#*:}" = /stage1-objects ] && host="${2%%:*}"
              shift
            done
            mkdir -p "${host}/t/h1/m/l0"
            for ((i = 0; i < ${STUB_LIST_DATA:-300}; i++)); do
              printf 'rseg' >"$(printf '%s/t/h1/m/l0/%06d.rseg' "$host" "$i")"
            done
            ;;
          # ravel-cli catalog list --json and catalog inspect (the spans
          # capture): STUB_LIST_DATA segments (default 300), one JSON
          # document per line, cycling through spans of 0.5, 1.5, 3, 12 and
          # 30 hours over two ingest hours, 100 bytes each, the store header
          # line on stderr as the CLI prints it under --json (on stdout with
          # STUB_SPANS_HEADER_STDOUT); STUB_SPANS_L1 makes every third
          # segment an L1 part, as compact-tenant does (the first
          # STUB_L1_PUBLISHED instead); exit STUB_SPANS_LIST_EXIT /
          # STUB_SPANS_INSPECT_EXIT. Once the erasure completed (and without
          # STUB_ERASURE_UNCHANGED) every listed object is gone, in every
          # hour the extra hour 490002 included, since a windowless erasure
          # rewrites every listed (shard, hour) bucket
          # (services/ravel-server/src/maintain.rs:3614-3626), and one rewrite
          # output per (shard, hour) is listed in their place, an L1 key in
          # the same hour whose input-set and content hashes are new
          # (erasure_rewrite.rs:1474-1482 build_rewrite_part, keys.rs:520-542
          # l1_part_key, the line as main.rs:5139-5153 catalog_list_json_line
          # prints it); STUB_ERASURE_PARTIAL replaces only the hour-490000
          # objects (the even ones, shards 0 and 2), a rewrite that missed
          # buckets. Inspect prints a HEAD at watermark hour
          # 490001 with three parts; the first STUB_INSPECT_LEAF_PARTS
          # (default 0) of them carry a label_value leaf, and once a
          # --rebuild-key-index fold has run the first
          # STUB_INSPECT_REBUILT_LEAF_PARTS (default 3). After the extra hour
          # folds, a fourth part over 490002..=490002 (490000..=490002 with
          # STUB_TAIL_SPAN) carries a leaf with STUB_EXTRA_UNCOVERED
          # uncovered entries.
          # STUB_INSPECT_HEAD_ABSENT prints the line the CLI prints for a
          # tenant with no snapshot HEAD; STUB_INSPECT_PARTS_LINE replaces the
          # parts count the header states.
          *" catalog list "*)
            printf 'docker-state catalog-list ravel-server=%s\n' "$(cat "${STUB_STATE}.ravel" 2>/dev/null || echo running)" >>"${STUB_LOG}"
            [ "${STUB_SPANS_LIST_EXIT:-0}" -eq 0 ] || exit "${STUB_SPANS_LIST_EXIT}"
            [ -z "${STUB_SPANS_OBJECTS_GONE:-}" ] || rm -f "${STUB_SPANS_OBJECTS_GONE}"
            if [ -n "${STUB_SPANS_HEADER_STDOUT:-}" ]; then echo 'store: s3'; else echo 'store: s3' >&2; fi
            l1="${STUB_SPANS_L1:-0}" extra=0 erased=0 pub=""
            [ ! -e "${STUB_STATE}.compacted" ] || { l1=1 pub="${STUB_L1_PUBLISHED:-}"; }
            [ ! -e "${STUB_STATE}.extra" ] || extra=1
            [ ! -e "${STUB_STATE}.erased" ] || [ -n "${STUB_ERASURE_UNCHANGED:-}" ] || erased=1
            python3 -I -c 'import json,sys; n=int(sys.argv[1]); l1=sys.argv[2]=="1"; x=sys.argv[3]=="1"; e=sys.argv[4]=="1"; part=sys.argv[5]!=""; pub=sys.argv[6]; H=3600*10**9; spans=[H//2,3*H//2,3*H,12*H,30*H]; rows=[{"key":f"t/h1/m/l0/{i:06d}.rseg","level":"L1" if l1 and (i<int(pub) if pub else i%3==0) else "L0","shard":i%4,"ingest_hour_bucket":490002 if x and i%10==9 else 490000+i%2,"object_size":100,"min_event_ts_ns":10**18,"max_event_ts_ns":10**18+spans[i%5]} for i in range(n)]; gone=lambda r: e and (not part or r["ingest_hour_bucket"]==490000); print("\n".join([json.dumps(r) for r in rows if not gone(r)] + [json.dumps({"key":f"t/h1/m/l1/{s:04d}/{h}/{0xe0+s+16*(h-490000):016x}.0000.{0xe1+s+16*(h-490000):016x}.rseg","level":"L1","shard":s,"ingest_hour_bucket":h,"object_size":100,"min_event_ts_ns":10**18,"max_event_ts_ns":10**18+H//2}) for s, h in sorted({(r["shard"], r["ingest_hour_bucket"]) for r in rows if gone(r)})]))' "${STUB_LIST_DATA:-300}" "$l1" "$extra" "$erased" "${STUB_ERASURE_PARTIAL:-}" "$pub"
            ;;
          *" catalog inspect "*)
            [ "${STUB_SPANS_INSPECT_EXIT:-0}" -eq 0 ] || exit "${STUB_SPANS_INSPECT_EXIT}"
            # services/ravel-cli/src/catalog.rs render_inspect, line by line.
            echo 'store: s3'                                      # catalog.rs:849 (store.rs:90-96)
            if [ -n "${STUB_INSPECT_HEAD_ABSENT:-}" ]; then
              echo 'HEAD at t/h1/m/head is absent or unreadable: not found' # catalog.rs:863
            else
              wm=490001 parts="0 1 2" tail_uncovered="${STUB_EXTRA_UNCOVERED:-0}" tail_lo=490002
              [ ! -e "${STUB_STATE}.extra" ] || { wm=490002 parts="0 1 2 3"; }
              [ -z "${STUB_TAIL_SPAN:-}" ] || tail_lo=490000
              # STUB_UNRELATED_PART adds a part 4 over 490005..=490005, an
              # hour the listing never holds, re-encoded (new key and blake3)
              # once the erasure completed. Once the erasure completed, every
              # part whose range holds an erased hour (490000 to 490002, the
              # hours the listing above replaces; 490000 alone with
              # STUB_ERASURE_PARTIAL) is rewritten (the parts
              # STUB_ERASURE_REWRITTEN names instead when it is set; set
              # and empty rewrites none): a new key and blake3, and a new
              # label_value leaf unless STUB_ERASURE_STALE keeps the old one;
              # STUB_ERASURE_UNCHANGED rewrites nothing. STUB_EXTRA_REENCODE
              # re-encodes part 2 once the extra hour folds.
              # STUB_INSPECT_CREATED_NS replaces created_unix_ns and
              # STUB_INSPECT_BLAKE3_PART changes that part's blake3.
              [ -z "${STUB_UNRELATED_PART:-}" ] || parts="${parts} 4"
              erased=""
              [ ! -e "${STUB_STATE}.erased" ] || [ -n "${STUB_ERASURE_UNCHANGED:-}" ] || erased=1
              erased_hours="490000 490001 490002"
              [ -z "${STUB_ERASURE_PARTIAL:-}" ] || erased_hours=490000
              printf 'format_version: 1\n'                        # catalog.rs:870
              printf 'tenant_hash: %064x\n' 7                     # catalog.rs:871-874
              printf 'signal: metrics (1)\n'                      # catalog.rs:878-882, 971-992
              printf 'shard_count: 4\n'                           # catalog.rs:883
              printf 'watermark_hour: %s\n' "$wm"                 # catalog.rs:884
              printf 'folder_id: 0b5e2c1a-4d6f-4e3a-9b7c-1f2e3d4c5b6a\n' # catalog.rs:885-888, 1005-1009
              printf 'created_unix_ns: %s\n' "${STUB_INSPECT_CREATED_NS:-1764000000000000000}" # catalog.rs:889
              printf 'parts: %s\n' "${STUB_INSPECT_PARTS_LINE:-$(echo $parts | wc -w)}" # catalog.rs:890
              leaf_parts="${STUB_INSPECT_LEAF_PARTS:-0}"
              [ ! -e "${STUB_STATE}.labelled" ] || leaf_parts="${STUB_INSPECT_LEAF_PARTS:-3}"
              [ ! -e "${STUB_STATE}.rebuilt" ] || leaf_parts="${STUB_INSPECT_REBUILT_LEAF_PARTS:-3}"
              for i in $parts; do
                refs=0 lo=490000 hi=490001 unc=0 key="t/h1/m/catalog/part-${i}" b3=$((i + 1)) leaf="t/h1/m/ki/${i}-v"
                [ "$i" -ge "$leaf_parts" ] || refs=1
                [ "$i" -ne 3 ] || { refs=1 lo="$tail_lo" hi=490002 unc="$tail_uncovered"; }
                [ "$i" -ne 4 ] || { lo=490005 hi=490005; }
                if [ -n "${STUB_EXTRA_REENCODE:-}" ] && [ "$i" -eq 2 ] && [ -e "${STUB_STATE}.extra" ]; then
                  key="${key}-x" b3=$((b3 + 112))
                fi
                rewrite=""
                if [ -n "$erased" ]; then
                  if [ "$i" -eq 4 ]; then
                    rewrite=1
                  elif [ -n "${STUB_ERASURE_REWRITTEN+set}" ]; then
                    case " ${STUB_ERASURE_REWRITTEN} " in *" $i "*) rewrite=1 ;; esac
                  else
                    for h in $erased_hours; do
                      if [ "$lo" -le "$h" ] && [ "$hi" -ge "$h" ]; then rewrite=1; fi
                    done
                  fi
                fi
                [ "${STUB_INSPECT_BLAKE3_PART:-}" != "$i" ] || b3=$((b3 + 336))
                if [ -n "$rewrite" ]; then
                  key="${key}-e" b3=$((b3 + 224))
                  [ -n "${STUB_ERASURE_STALE:-}" ] || [ "$i" -eq 4 ] || leaf="${leaf}-e"
                fi
                # catalog.rs:897-904
                printf '  part[%s] range=%s..=%s key=%s blake3=%064x size=1000 entry_count=10\n' "$i" "$lo" "$hi" "$key" "$b3"
                printf '    column_stats (field 7): ABSENT\n'     # catalog.rs:913-916
                if [ "$refs" -eq 0 ]; then
                  printf '    key_index (field 8): ABSENT\n'      # catalog.rs:957
                else
                  printf '    key_index (field 8): 1\n'           # catalog.rs:960
                  # catalog.rs:961-965; a metrics part's only key-index field
                  # is label_value (crates/ravel-catalog/src/fold.rs:1341).
                  printf '      field=label_value slice=0x0000000000000000..=0xffffffffffffffff entry_count=10 uncovered_count=%s key=%s\n' "$unc" "$leaf"
                fi
                # catalog.rs:924-932
                printf '    header: format_version=1 min_hour=%s watermark_hour=%s shard_count=4 entry_count=10 entries_uncompressed_len=640\n' "$lo" "$hi"
                printf '    entries (decoded): 10\n'              # catalog.rs:933-936
              done
            fi
            ;;
          # ravel-cli catalog fold on the ravel-qualify service, its report
          # written by foldreport below: the text report, the hours in the
          # clock's current hour bucket. It logs ravel-server's state as it
          # runs. With --json (the Stage 1 folds) the JSON report, nothing on
          # stderr: with --rebuild-key-index the rebuild's, STUB_STAGE1_LEAVES
          # (default 12) leaves and parts_rebuilt STUB_STAGE1_PARTS_REBUILT
          # (default 3, as JSON text), exit STUB_STAGE1_LEAVES_EXIT; otherwise
          # the fold's, exit STUB_STAGE1_FOLD_EXIT. Each publishes a HEAD into
          # $STUB_STATE.head, named "-leaves" when it carries leaf refs; a
          # fold with no --key-index-leaves over such a HEAD reports
          # key_index_switch_off_over_leaves true (fold.rs:401-410), as does
          # every fold with STUB_SWITCH_OFF_OVER_LEAVES. STUB_LEAKED_LEAVES_FOLD
          # names one leaf-off fold (fold, stage1-fold or extra-off) that
          # reports key_index_leaves_written STUB_LEAKED_LEAVES (default 3)
          # all the same; STUB_FOLD_NO_LEAF_LINE leaves that line out of the
          # text report.
          *" catalog fold "*)
            printf 'docker-state fold ravel-server=%s\n' "$(cat "${STUB_STATE}.ravel" 2>/dev/null || echo running)" >>"${STUB_LOG}"
            reject_flags "${RAVEL_IMAGE-}" "$@"
            [ "${STUB_FOLD_EXIT:-0}" -eq 0 ] || exit "${STUB_FOLD_EXIT}"
            case " $* " in
              *" --rebuild-key-index "*)
                [ "${STUB_STAGE1_LEAVES_EXIT:-0}" -eq 0 ] || exit "${STUB_STAGE1_LEAVES_EXIT}"
                : >"${STUB_STATE}.rebuilt"
                echo head-rebuilt-leaves >"${STUB_STATE}.head"
                series=""
                case " $* " in
                  *" --metrics-series-index "*)
                    series=", \"series_index_parts_over_cap\": ${STUB_SERIES_PARTS_OVER_CAP:-0}, \"field_pairs\": {\"label_value\": 9, \"series_label\": 7, \"series_class\": 5, \"class_objects\": 4}"
                    ;;
                esac
                foldreport rebuild "{\"leaves_written\": ${STUB_STAGE1_LEAVES:-12}, \"parts_rebuilt\": ${STUB_STAGE1_PARTS_REBUILT:-3}${series}}"
                exit 0
                ;;
              *" --json "*)
                [ "${STUB_STAGE1_FOLD_EXIT:-0}" -eq 0 ] || exit "${STUB_STAGE1_FOLD_EXIT}"
                n=$(($(cat "${STUB_STATE}.folds" 2>/dev/null || echo 0) + 1))
                echo "$n" >"${STUB_STATE}.folds"
                prev_head="$(cat "${STUB_STATE}.head" 2>/dev/null || echo head-0)"
                switch_off=false leafy=""
                # A fold builds leaves when asked, or on an opt-out leaf_style
                # binary unless told not to; with a label index default of
                # opt-out and no --no-metrics-label-index, every part then
                # carries a label_value leaf, which inspect reports.
                case "$(leaf_style): $* " in
                  *" --key-index-leaves "*) leafy=-leaves ;;
                  opt-out:*" --no-key-index-leaves "*) ;;
                  opt-out:*) leafy=-leaves ;;
                esac
                if [ -z "$leafy" ]; then
                  case "$prev_head" in *leaves*) switch_off=true ;; esac
                elif [ "$(help_style "${RAVEL_IMAGE-}")" = opt-out ]; then
                  case " $* " in *" --no-metrics-label-index "*) ;; *) : >"${STUB_STATE}.labelled" ;; esac
                fi
                [ -z "${STUB_SWITCH_OFF_OVER_LEAVES:-}" ] || switch_off=true
                echo "head-${n}${leafy}" >"${STUB_STATE}.head"
                if [ ! -e "${STUB_STATE}.extra" ]; then
                  leaves=0
                  [ "${STUB_LEAKED_LEAVES_FOLD:-}" != stage1-fold ] || [ "$n" -ne 1 ] || leaves="${STUB_LEAKED_LEAVES:-3}"
                  foldreport json "{\"watermark_hour\": 490001, \"previous_watermark_hour\": 490001, \"no_op\": true, \"list_requests\": 4, \"get_requests\": 6, \"key_index_leaves_written\": ${leaves}, \"key_index_switch_off_over_leaves\": ${switch_off}, \"postings_built\": ${STUB_FOLD_POSTINGS_BUILT:-false}}"
                else
                  leaves=0 bytes=0
                  [ -z "$leafy" ] || { leaves=2 bytes="${STUB_EXTRA_LEAF_BYTES:-10}"; }
                  [ -n "$leafy" ] || [ "${STUB_LEAKED_LEAVES_FOLD:-}" != extra-off ] || { leaves="${STUB_LEAKED_LEAVES:-3}" bytes=30; }
                  foldreport json "{\"watermark_hour\": 490002, \"previous_watermark_hour\": 490001, \"entry_count\": 30, \"buckets_folded\": 4, \"list_requests\": 4, \"get_requests\": 6, \"put_requests\": 3, \"key_index_leaves_written\": ${leaves}, \"key_index_leaf_bytes_written\": ${bytes}, \"key_index_switch_off_over_leaves\": ${switch_off}}"
                fi
                exit 0
                ;;
            esac
            hour=$(($(date -u +%s) / 3600))
            seal="${STUB_FOLD_SEAL:-Some(${hour})}"
            case "$seal" in Some\(*\)) seal="${seal#Some(}" seal="${seal%)}" ;; *) seal=null ;; esac
            leaves=0
            [ "${STUB_LEAKED_LEAVES_FOLD:-}" != fold ] || leaves="${STUB_LEAKED_LEAVES:-3}"
            omit=""
            [ -z "${STUB_FOLD_NO_LEAF_LINE:-}" ] || omit=key_index_leaves_written
            foldreport text "{\"watermark_hour\": $((hour - ${STUB_FOLD_WATERMARK_LAG:-0})), \"buckets_folded\": 2, \"entry_count\": 420, \"part_bytes\": 9000, \"seal_through_hour\": ${seal}, \"key_index_leaves_written\": ${leaves}, \"_omit\": \"${omit}\"}"
            ;;
        esac
        ;;
    esac
    ;;
  # docker run --rm --network none --entrypoint BINARY IMAGE ARGS (run.sh
  # steps fold-flags and stage1-flags, ARGS ending in --help): BINARY's
  # option lines with the label index flags help_style gives IMAGE and, for
  # ravel-cli, the leaf flags leaf_style gives, each option's description on
  # the lines below it, one of which opens with the other spelling's flag
  # (only an option line counts); exit STUB_HELP_EXIT for ravel-server and
  # STUB_FOLD_HELP_EXIT for ravel-cli.
  run)
    shift
    entry="" image=""
    while [ $# -gt 0 ]; do
      case "$1" in
        --rm) shift ;;
        --network) shift 2 ;;
        --entrypoint) entry="$2" && shift 2 ;;
        *) image="$1" && shift && break ;;
      esac
    done
    help_exit="${STUB_HELP_EXIT:-0}"
    [ "${entry##*/}" != ravel-cli ] || help_exit="${STUB_FOLD_HELP_EXIT:-0}"
    if [ "$help_exit" -ne 0 ]; then
      echo "stub: cannot run ${entry} in ${image}" >&2
      exit "$help_exit"
    fi
    case "$entry" in
      */ravel-server) leaves=--fold-key-index-leaves in=--fold-metrics-label-index out=--no-fold-metrics-label-index ;;
      *) leaves=--key-index-leaves in=--metrics-label-index out=--no-metrics-label-index ;;
    esac
    printf 'Usage: %s [OPTIONS]\n\nOptions:\n' "${entry##*/}"
    if [ "$leaves" = --key-index-leaves ] && [ "$(leaf_style)" = opt-out ]; then
      printf '      %s\n          Build key-index leaves (the default)\n' "$leaves"
      printf '      --no-key-index-leaves\n          Build no key-index leaves\n'
    elif [ "$leaves" = --key-index-leaves ]; then
      printf '      %s\n          Build key-index leaves;\n          --no-key-index-leaves is the opt-out of later images\n' "$leaves"
    else
      printf '      %s\n          Build key-index leaves\n' "$leaves"
    fi
    case "$(help_style "$image")" in
      opt-in | both) printf '      %s\n          Build the metrics label index;\n          %s is the opt-out of later images\n' "$in" "$out" ;;
    esac
    case "$(help_style "$image")" in
      opt-out | both) printf '      %s\n          Skip the metrics label index;\n          %s was the opt-in of earlier images\n' "$out" "$in" ;;
    esac
    case "${entry##*/}:$(series_help)" in
      ravel-server:both | ravel-server:server | ravel-cli:both | ravel-cli:cli)
        printf '      %s\n          Build the metrics series index with the label index\n' "$(series_flag "$entry")"
        ;;
      *) printf '          (no %s in this image)\n' "$(series_flag "$entry")" ;;
    esac
    printf '  -h, --help\n          Print help\n'
    ;;
  stats)
    shift 4
    for id in "$@"; do
      s="${id#id-}"
      var="STUB_MEM_${s//-/_}"
      printf '{"Name":"metricsbench-%s-1","MemUsage":"%s / 7.6GiB"}\n' "$s" "${!var:-100MiB}"
    done
    ;;
  inspect)
    shift
    # run.sh's liveness check on the maintain container, 60 s after it
    # starts and at every poll (stage1_maintain_alive, docker inspect
    # --format '{{.State.Status}}').
    if [ "$1" = --format ]; then
      if [ -n "${STUB_MAINTAIN_EXITED:-}" ]; then echo exited; else echo running; fi
      exit 0
    fi
    printf '['
    sep=""
    for id in "$@"; do
      s="${id#id-}"
      oom=false
      [ "${STUB_OOM_SERVICE:-}" = "$s" ] && oom=true
      st=running
      code=0
      case "$s" in createbuckets | ravel-qualify)
        st=exited
        [ "${STUB_QUALIFY_FAIL:-}" = "$s" ] && code=1
        ;;
      esac
      printf '%s{"Name":"/metricsbench-%s-1","Image":"sha256:%s","State":{"Status":"%s","ExitCode":%s,"OOMKilled":%s},"Config":{"Image":"stub/%s","Labels":{"com.docker.compose.service":"%s"}}}' \
        "$sep" "$s" "$s" "$st" "$code" "$oom" "$s" "$s"
      sep=","
    done
    printf ']\n'
    ;;
  # docker logs on the maintain container (run.sh stage1_maintain_alive,
  # "$DOCKER" logs "$name") and on ravel-server (stage1_server_capture,
  # "$DOCKER" logs --tail 20000 "$id"): the container is the last argument.
  logs)
    [ "$2" != --tail ] || echo "stub logs --tail $3"
    echo "stub maintain log for ${!#}"
    ;;
  image)
    ref="$3"
    if [[ "$ref" == *@* ]]; then
      printf '[{"Id":"sha256:imageid","RepoDigests":["%s@%s"]}]\n' "${ref%%[:@]*}" "${ref#*@}"
    else
      # A locally built image: no registry digest, only its content Id.
      printf '[{"Id":"%s","RepoDigests":[]}]\n' "${STUB_LOCAL_IMAGE_ID:-sha256:imageid}"
    fi
    ;;
  volume)
    [ -z "${STUB_LEFTOVER_VOLUME:-}" ] || echo "${STUB_LEFTOVER_VOLUME}"
    ;;
esac
exit 0
STUB

# foldreport MODE OVERRIDES: a catalog fold report as ravel-cli prints it,
# every field at its zero value but the JSON object OVERRIDES. MODE json is
# `catalog fold --json`, text the plain fold, rebuild `catalog fold
# --rebuild-key-index --json`; all on stdout, nothing on stderr.
cat >"${BIN}/foldreport" <<'STUB'
#!/usr/bin/env python3
import json
import sys

mode, overrides = sys.argv[1], json.loads(sys.argv[2])
# _omit: a text report field left out, as a ravel-cli that predates it prints.
omit = overrides.pop("_omit", "")
if mode == "rebuild":
    # crates/ravel-catalog/src/key_index_rebuild.rs:83-138, every field.
    leaves = overrides.get("leaves_written", 0)
    doc = {"largest_unindexed_part_entries": 10, "fields": ["label_value"], "parts_unindexed": 3,
           "parts_with_refused_leaves": 0, "leaf_prefix_gets": 2, "leaf_prefix_bytes_read": 512,
           "parts_rebuilt": 0, "parts_deferred": 0, "leaves_written": 0, "leaf_bytes_written": 4096,
           "section_bytes_read": 2048, "ranged_gets": 7, "uncovered_entries": 0, "parts_over_cap": 0,
           "parts_erasure_gated": 0, "erasure_list_requests": 1, "erasure_get_requests": 1,
           "attempt_count": 2, "series_index_parts_over_cap": 0, "field_pairs": {"label_value": 9},
           # key_index_rebuild.rs:65-80, every field.
           "attempts": [{"parts": 2, "part_gets": 2, "ranged_gets": 3, "leaf_puts": 8, "head_cas_tries": 2, "parts_published": 0},
                        {"parts": 3, "part_gets": 3, "ranged_gets": 4, "leaf_puts": leaves, "head_cas_tries": 1, "parts_published": 3}]}
    doc.update(overrides)
    # services/ravel-cli/src/catalog.rs:722-746: the report plus store and
    # signal, serde_json pretty (no preserve_order, so keys sorted).
    doc.update({"store": "s3", "signal": "metrics"})
    print(json.dumps(doc, indent=2, sort_keys=True))
    sys.exit(0)

# crates/ravel-catalog/src/fold.rs:179-442 FoldReport, every field in
# declaration order.
doc = {"watermark_hour": None, "previous_watermark_hour": None, "no_op": False, "rebuilt": False,
       "buckets_folded": 0, "entry_count": 0, "part_bytes": 0, "parts_total": 0, "parts_reused": 0,
       "list_requests": 0, "get_requests": 0, "put_requests": 0, "postings_built": False,
       "postings_bytes": 0, "column_stats_part_objects_built": 0, "column_stats_dictionaries_dropped": 0,
       "layout_drift_count": 0, "frontier_hours_reconciled": 0, "frontier_hours_deferred": 0,
       "refold_hours_reconciled": 0, "stamped_records": 0, "stamped_entries": 0,
       "seal_through_hour": None, "key_index_ranged_gets": 0, "key_index_bytes_read": 0,
       "key_index_leaves_written": 0, "key_index_leaf_bytes_written": 0, "key_index_uncovered_entries": 0,
       "key_index_sections_read": 0, "key_index_entries_carried": 0, "key_index_build_passes": 0,
       "key_index_pair_budget": 0, "key_index_field_pairs": {}, "key_index_switch_off_over_leaves": False,
       "key_index_parts_missing_declared_leaves": 0, "key_index_leaf_gets": 0,
       "metrics_label_index_parts_over_cap": 0, "metrics_label_index_parts_erasure_gated": 0,
       "metrics_label_index_erasure_list_requests": 0}
doc.update(overrides)
if mode == "json":
    # catalog.rs:428-489: the report plus store, signal, seal_margin and
    # snapshot_part_max_entries, serde_json pretty with keys sorted.
    doc.update({"store": "s3", "signal": "metrics", "seal_margin": "1h 20m",
                "snapshot_part_max_entries": 250000})
    print(json.dumps(doc, indent=2, sort_keys=True))
    sys.exit(0)

# catalog.rs:494-617, the text report line by line: Option as {:?}, bools
# lowercase, key_index_field_pairs as compact JSON.
def show(v):
    if isinstance(v, bool):
        return str(v).lower()
    return str(v)
def opt(v):
    return "None" if v is None else f"Some({v})"
print("store: s3")
print("signal: metrics")
print(f"no_op: {show(doc['no_op'])}")
print(f"rebuilt: {show(doc['rebuilt'])}")
print(f"previous_watermark_hour: {opt(doc['previous_watermark_hour'])}")
print(f"watermark_hour: {opt(doc['watermark_hour'])}")
print("seal_margin: 1h 20m")
print(f"seal_through_hour: {opt(doc['seal_through_hour'])}")
print("snapshot_part_max_entries: 250000")
for k in ["buckets_folded", "entry_count", "part_bytes", "parts_total", "parts_reused", "list_requests",
          "get_requests", "put_requests", "postings_built", "postings_bytes",
          "column_stats_part_objects_built", "column_stats_dictionaries_dropped", "layout_drift_count",
          "frontier_hours_reconciled", "frontier_hours_deferred", "refold_hours_reconciled",
          "stamped_records", "stamped_entries", "key_index_ranged_gets", "key_index_bytes_read",
          "key_index_leaves_written", "key_index_leaf_bytes_written", "key_index_uncovered_entries",
          "key_index_sections_read", "key_index_entries_carried", "key_index_build_passes",
          "key_index_pair_budget"]:
    if k != omit:
        print(f"{k}: {show(doc[k])}")
print("key_index_field_pairs: " + json.dumps(doc["key_index_field_pairs"], separators=(",", ":"), sort_keys=True))
for k in ["key_index_switch_off_over_leaves", "key_index_parts_missing_declared_leaves", "key_index_leaf_gets",
          "metrics_label_index_parts_over_cap", "metrics_label_index_parts_erasure_gated",
          "metrics_label_index_erasure_list_requests"]:
    print(f"{k}: {show(doc[k])}")
STUB

# date: the host's own, except `date -u +%s` once $STUB_STATE.clock exists
# (the erase submit stub writes STUB_CLOCK_AT_SUBMIT there, the
# metricsbench_query stub STUB_CLOCK_AFTER_PENDING), which prints that
# instant, or STUB_CLOCK when it is set and the file is not.
cat >"${BIN}/date" <<'STUB'
#!/usr/bin/env bash
if [ "$*" = "-u +%s" ] && [ -s "${STUB_STATE}.clock" ]; then
  cat "${STUB_STATE}.clock"
  exit 0
fi
if [ "$*" = "-u +%s" ] && [ -n "${STUB_CLOCK:-}" ]; then
  echo "${STUB_CLOCK}"
  exit 0
fi
exec "${STUB_REAL_DATE}" "$@"
STUB

# curl: readiness 200, IMDS unreachable, Ravel's /metrics with or without the
# fold gauge, Mimir's /metrics (STUB_MIMIR_METRICS refused, 503 or empty makes
# it fail that way), Prometheus' refusal of the falsification query, and the s3s-fs
# release asset as stub bytes (STUB_S3S_BYTES replaces them).
cat >"${BIN}/curl" <<'STUB'
#!/usr/bin/env bash
printf 'curl %s\n' "$*" >>"${STUB_LOG}"
out=/dev/null
url=""
while [ $# -gt 0 ]; do
  case "$1" in
    -o) out="$2"; shift 2 ;;
    -w | -X | -H | --max-time | --data-urlencode) shift 2 ;;
    -*) shift ;;
    *) url="$1"; shift ;;
  esac
done
case "$url" in
  *imds.invalid*) exit 7 ;;
  *:9009/metrics)
    case "${STUB_MIMIR_METRICS:-}" in
      refused) exit 7 ;;
      503) printf 'unavailable' >"$out"; printf 503 ;;
      empty) : >"$out"; printf 200 ;;
      *) printf 'thanos_objstore_bucket_operations_total{bucket="blocks",component="store-gateway",operation="get_range"} 25037\n' >"$out"; printf 200 ;;
    esac
    ;;
  */releases/download/s3s-fs-0.17.0-ravel.3/s3s-fs-linux-*)
    [ -z "${STUB_S3S_CURL_EXIT:-}" ] || exit "${STUB_S3S_CURL_EXIT}"
    printf '%s' "${STUB_S3S_BYTES:-stub-s3s-fs-${url##*-linux-}}" >"$out"
    ;;
  */metrics)
    # Scrape k (1-based) reports k*STUB_GETS_PER_SCRAPE (default 100) store
    # GETs, k*STUB_FETCH_MISSES_PER_SCRAPE (default 95) fetch-cache misses and
    # k*3 commit-record cache entries and k*2 metrics fold cycles (beside a
    # logs fold-cycle count; STUB_NO_FOLD_CYCLES drops both), so consecutive
    # scrapes differ by those.
    # Every scrape reports metrics flushes by size 40, age 100, age_adaptive
    # 20, age_floor 30 and arrival 10 (200 disjoint), beside a logs flush
    # count and the rerouted and grace-extended sub-counts
    # (STUB_FLUSH_SUBCOUNT each, default 2000). STUB_NO_FETCH_MISSES and
    # STUB_NO_FLUSH_COUNTERS drop those families. From scrape
    # STUB_METRICS_DOWN_FROM on, and at scrape STUB_METRICS_DOWN_AT alone, it
    # answers 503.
    k=$(($(cat "${STUB_STATE}.scrapes" 2>/dev/null || echo 0) + 1))
    echo "$k" >"${STUB_STATE}.scrapes"
    if { [ -n "${STUB_METRICS_DOWN_FROM:-}" ] && [ "$k" -ge "${STUB_METRICS_DOWN_FROM}" ]; } ||
      [ "${STUB_METRICS_DOWN_AT:-0}" = "$k" ]; then
      printf 'unavailable' >"$out"
      printf 503
      exit 0
    fi
    if [ -n "${STUB_NO_FOLD:-}" ]; then
      printf '# no fold yet\nravel_up 1\n' >"$out"
    else
      printf '# TYPE ravel_catalog_fold_last_success_timestamp_seconds gauge\nravel_catalog_fold_last_success_timestamp_seconds 1761000000\n' >"$out"
    fi
    if [ -z "${STUB_NO_FOLD_CYCLES:-}" ]; then
      printf 'ravel_catalog_fold_cycles_total{mode="all",signal="metrics"} %s\nravel_catalog_fold_cycles_total{mode="all",signal="logs"} 7777\n' "$((k * 2))" >>"$out"
    fi
    printf 'ravel_store_calls_total{mode="all",op="get"} %s\nravel_store_calls_total{mode="all",op="put"} 7\n' "$((k * ${STUB_GETS_PER_SCRAPE:-100}))" >>"$out"
    # k*4096 bytes returned by GETs; STUB_NO_GET_BYTES drops the line.
    if [ -z "${STUB_NO_GET_BYTES:-}" ]; then
      printf 'ravel_store_bytes_total{mode="all",op="get"} %s\nravel_store_bytes_total{mode="all",op="put"} 9\n' "$((k * 4096))" >>"$out"
    fi
    if [ -z "${STUB_NO_FETCH_MISSES:-}" ]; then
      printf 'ravel_cache_misses_total{mode="all",cache="fetch"} %s\n' "$((k * ${STUB_FETCH_MISSES_PER_SCRAPE:-95}))" >>"$out"
    fi
    printf 'ravel_cache_misses_total{mode="all",cache="catalog"} %s\n' "$((k * 1000))" >>"$out"
    if [ -z "${STUB_NO_FLUSH_COUNTERS:-}" ]; then
      for pair in ${STUB_FLUSH_PAIRS:-size:40 age:100 age_adaptive:20 age_floor:30 arrival:10}; do
        printf 'ravel_ingest_flushes_by_%s_total{mode="all",signal="metrics"} %s\n' "${pair%%:*}" "${pair#*:}" >>"$out"
      done
    fi
    printf 'ravel_ingest_flushes_by_age_total{mode="all",signal="logs"} 5000\n' >>"$out"
    printf 'ravel_ingest_flushes_manual_total{mode="all",signal="metrics"} 0\n' >>"$out"
    printf 'ravel_ingest_rerouted_flushes_total{mode="all",signal="metrics",reason="retired_index"} %s\n' "${STUB_FLUSH_SUBCOUNT:-2000}" >>"$out"
    printf 'ravel_ingest_grace_extended_stale_flushes_total{mode="all",signal="metrics"} %s\n' "${STUB_FLUSH_SUBCOUNT:-2000}" >>"$out"
    printf 'ravel_catalog_record_cache_entries{mode="all",cache="commit"} %s\nravel_catalog_record_cache_entries{mode="all",cache="compaction"} 1\n' "$((k * 3))" >>"$out"
    printf 200
    ;;
  */api/v1/query)
    printf '{"status":"error","errorType":"execution","error":"query processing would load too many samples into memory in query execution"}' >"$out"
    printf 422
    ;;
  *:4318/api/v1/status/buildinfo)
    if [ -e "${STUB_STATE}.notready" ]; then printf 503; else printf 200; fi
    ;;
  *) printf 200 ;;
esac
STUB

# uname: -m answers STUB_ARCH (default x86_64); anything else is the real one.
cat >"${BIN}/uname" <<'STUB'
#!/usr/bin/env bash
if [ "$*" = "-m" ]; then
  echo "${STUB_ARCH:-x86_64}"
else
  exec "${STUB_REAL_UNAME}" "$@"
fi
STUB

# sha256sum (in SHA256SUM_DIR) and shasum (in SHASUM_DIR, answering only
# -a 256): the pinned constant for the curl stub's bytes for that arch, the
# real sha256 for any other content. NOHASH_DIR links every other tool on
# PATH, so a case can run with either or neither hash tool.
SHA256SUM_DIR="${TMP}/hash-sha256sum"
SHASUM_DIR="${TMP}/hash-shasum"
NOHASH_DIR="${TMP}/nohash"
mkdir -p "${SHA256SUM_DIR}" "${SHASUM_DIR}" "${NOHASH_DIR}"
# write_hash_stub PATH NAME SHIFT: a hash stub whose file argument follows
# SHIFT leading arguments.
write_hash_stub() {
  cat >"$1" <<STUB
#!/usr/bin/env bash
printf '$2 %s\n' "\$*" >>"\${STUB_LOG}"
if [ "$3" -eq 2 ]; then
  [ "\$1 \$2" = "-a 256" ] || exit 2
  shift 2
fi
[ -f "\$1" ] || exit 1
case "\$(cat "\$1")" in
  stub-s3s-fs-x86_64) h=${S3S_SHA_X86_64} ;;
  stub-s3s-fs-aarch64) h=${S3S_SHA_AARCH64} ;;
  *) h="\$(python3 -I -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "\$1")" ;;
esac
printf '%s  %s\n' "\$h" "\$1"
STUB
  chmod +x "$1"
}
write_hash_stub "${SHA256SUM_DIR}/sha256sum" sha256sum 0
write_hash_stub "${SHASUM_DIR}/shasum" shasum 2
IFS=: read -ra path_dirs <<<"${PATH}"
for d in "${path_dirs[@]}"; do
  [ -d "$d" ] || continue
  for t in "$d"/*; do
    n="${t##*/}"
    case "$n" in sha256sum | shasum) continue ;; esac
    [ -x "$t" ] && [ ! -e "${NOHASH_DIR}/${n}" ] && ln -s "$t" "${NOHASH_DIR}/${n}"
  done
done

# python3 (in PYFAIL_DIR, ahead of everything on PATH only while STUB_PY_OP is
# set): run.sh's py OP STAMPS KEY ... call whose OP is STUB_PY_OP and KEY is
# STUB_PY_KEY exits 1 writing and printing nothing, as a py set or py get that
# failed would, or with STUB_PY_PRINT set prints that and exits 0; every other
# call runs the real python3.
PYFAIL_DIR="${TMP}/pyfail"
mkdir -p "${PYFAIL_DIR}"
cat >"${PYFAIL_DIR}/python3" <<STUB
#!/usr/bin/env bash
if [ "\$1 \$2" = "-I -c" ] && [ "\${4:-}" = "\${STUB_PY_OP}" ] && [ "\${6:-}" = "\${STUB_PY_KEY}" ]; then
  printf 'python3 %s %s %s: stub\n' "\$4" "\$5" "\$6" >>"\${STUB_LOG}"
  if [ -n "\${STUB_PY_PRINT:-}" ]; then
    printf '%s\n' "\${STUB_PY_PRINT}"
    exit 0
  fi
  exit 1
fi
exec $(command -v python3) "\$@"
STUB
chmod +x "${PYFAIL_DIR}/python3"

# metricsbench_ingest: an ingest report with a row per endpoint flag given.
cat >"${BIN}/metricsbench_ingest" <<'STUB'
#!/usr/bin/env bash
printf 'metricsbench_ingest %s\n' "$*" >>"${STUB_LOG}"
printf 'metricsbench_ingest env token=%s\n' "${METRICSBENCH_RAVEL_TOKEN:+set}" >>"${STUB_LOG}"
# --readback-only: one row's read-back against an existing ingest report;
# STUB_READBACK_ONLY_EXIT 1 is a read error, as the bin reports one.
# STUB_READBACK_ONLY_SEQ, a word per call (the last repeats), overrides it:
# 0 or 1 as above, 422 the series listing refused for its budget (exit 1),
# mismatch a read-back that did not match (exit 1), noms a matching
# read-back without the series listing's time (exit 0). 504 the series
# listing past the server's query deadline (exit 1), 504noms the same
# without the elapsed time, naming only the deadline; 504other a 504
# without the deadline message and 500deadline the deadline message on a
# 500 (exit 1 each); partial a samples query failing after the series
# listing answered, with the listing's figures in readback_partial (exit 1),
# partial422 the same with the samples query answering 422 (exit 1).
if [ "${1:-}" = "--readback-only" ]; then
  mode="${STUB_READBACK_ONLY_EXIT:-0}"
  if [ -n "${STUB_READBACK_ONLY_SEQ:-}" ]; then
    n=$(($(cat "${STUB_STATE}.readbacks" 2>/dev/null || echo 0) + 1))
    echo "$n" >"${STUB_STATE}.readbacks"
    read -r -a seq_ <<<"${STUB_READBACK_ONLY_SEQ}"
    mode="${seq_[$((n <= ${#seq_[@]} ? n - 1 : ${#seq_[@]} - 1))]}"
  fi
  case "$mode" in
    0) echo '{"system":"ravel","plan_series_count":1000,"readback":{"series_count":1000,"sample_count":120000,"matches_expected":true,"mismatches":[],"query_ms":{"series":12,"samples.0":5},"query_cost":{"series":{"process_store_get_delta":40,"process_store_get_bytes_delta":2048}}}}' ;;
    1) echo '{"system":"ravel","plan_series_count":1000,"readback_error":"query series failed: 503"}' ;;
    422) echo '{"system":"ravel","plan_series_count":1000,"readback_error":"query series failed after 4321 ms: GET /api/v1/series answered 422 Unprocessable Entity: series budget exceeded"}' ;;
    504) echo '{"system":"ravel","plan_series_count":1000,"readback_error":"query series failed after 120013 ms: GET /api/v1/series answered 504 Gateway Timeout: query exceeded its deadline of 120s"}' ;;
    504noms) echo '{"system":"ravel","plan_series_count":1000,"readback_error":"query series failed: GET /api/v1/series answered 504 Gateway Timeout: {\"status\":\"error\",\"errorType\":\"timeout\",\"error\":\"query exceeded its deadline of 120s\"}"}' ;;
    504other) echo '{"system":"ravel","plan_series_count":1000,"readback_error":"query series failed after 60004 ms: GET /api/v1/series answered 504 Gateway Timeout: upstream request timeout"}' ;;
    500deadline) echo '{"system":"ravel","plan_series_count":1000,"readback_error":"query series failed after 120013 ms: GET /api/v1/series answered 500 Internal Server Error: query exceeded its deadline of 120s"}' ;;
    mismatch) echo '{"system":"ravel","plan_series_count":1000,"readback":{"series_count":999,"sample_count":120000,"matches_expected":false,"mismatches":["series_count 999, want 1000"],"query_ms":{"series":14,"samples.0":5},"query_cost":{"series":{"process_store_get_delta":40,"process_store_get_bytes_delta":2048}}}}' ;;
    partial) echo '{"system":"ravel","plan_series_count":1000,"readback_error":"the read-back over ravel'"'"'s query API failed: query samples.0 failed after 9 ms: GET /api/v1/query answered 500 Internal Server Error: query refused","readback_partial":{"failed_query":"samples.0","attempt":1,"series_count":1000,"query_ms":{"series":37},"query_windows":{},"query_cost":{"series":{"process_store_get_delta":41,"process_store_get_bytes_delta":999}}}}' ;;
    partial422) echo '{"system":"ravel","plan_series_count":1000,"readback_error":"the read-back over ravel'"'"'s query API failed: query samples.0 failed after 9 ms: GET /api/v1/query answered 422 Unprocessable Entity: query memory budget exceeded","readback_partial":{"failed_query":"samples.0","attempt":1,"series_count":1000,"query_ms":{"series":37},"query_windows":{},"query_cost":{"series":{"process_store_get_delta":41,"process_store_get_bytes_delta":999}}}}' ;;
    noms) echo '{"system":"ravel","plan_series_count":1000,"readback":{"series_count":1000,"sample_count":120000,"matches_expected":true,"mismatches":[],"query_ms":{"samples.0":5},"query_cost":{"series":{"process_store_get_delta":40,"process_store_get_bytes_delta":2048}}}}' ;;
  esac
  case "$mode" in
    0 | noms) exit 0 ;;
    *) exit 1 ;;
  esac
fi
# --steps: the Stage 1 extra hour, after which the catalog stub lists and
# folds an ingest hour 490002; exit STUB_EXTRA_INGEST_EXIT.
case " $* " in
  *" --steps "*)
    [ "${STUB_EXTRA_INGEST_EXIT:-0}" -eq 0 ] || exit "${STUB_EXTRA_INGEST_EXIT}"
    : >"${STUB_STATE}.extra"
    ;;
esac
if [ -n "${STUB_INGEST_EXIT:-}" ]; then
  echo "stub ingest: remote write refused" >&2
  exit "${STUB_INGEST_EXIT}"
fi
# STUB_INGEST_COMMIT_TOKENS (a JSON object) becomes the ravel row's
# commit_tokens_by_shard.
anchor=""
rows=""
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do
  case "${args[$i]}" in
    --anchor-ms) anchor="${args[$((i + 1))]}" ;;
    --*-endpoint)
      sys="${args[$i]#--}"
      sys="${sys%-endpoint}"
      if [ "${STUB_INGEST_ROW_FAILURE:-}" = "$sys" ]; then
        rows="${rows}${rows:+,}{\"system\":\"${sys}\",\"row_failure\":{\"band\":null,\"error\":\"skipped after an earlier failure\"}}"
      elif [ "${STUB_INGEST_READBACK_FAIL:-}" = "$sys" ]; then
        rows="${rows}${rows:+,}{\"system\":\"${sys}\",\"readback_error\":\"query samples.0 failed: 422\"}"
      elif [ "${STUB_INGEST_READBACK_422:-}" = "$sys" ]; then
        rows="${rows}${rows:+,}{\"system\":\"${sys}\",\"readback_error\":\"query series failed after 4321 ms: GET /api/v1/series answered 422 Unprocessable Entity: series budget exceeded\"}"
      elif [ "${STUB_INGEST_READBACK_504:-}" = "$sys" ]; then
        rows="${rows}${rows:+,}{\"system\":\"${sys}\",\"readback_error\":\"query series failed after 120013 ms: GET /api/v1/series answered 504 Gateway Timeout: query exceeded its deadline of 120s\"}"
      elif [ "${STUB_INGEST_READBACK_504OTHER:-}" = "$sys" ]; then
        rows="${rows}${rows:+,}{\"system\":\"${sys}\",\"readback_error\":\"query series failed after 60004 ms: GET /api/v1/series answered 504 Gateway Timeout: upstream request timeout\"}"
      else
        tokens=""
        [ "$sys" != ravel ] || [ -z "${STUB_INGEST_COMMIT_TOKENS:-}" ] || tokens=",\"commit_tokens_by_shard\":${STUB_INGEST_COMMIT_TOKENS}"
        rows="${rows}${rows:+,}{\"system\":\"${sys}\"${tokens},\"readback\":{\"series_count\":1000,\"sample_count\":120000,\"matches_expected\":true,\"mismatches\":[]}}"
      fi
      ;;
  esac
done
stalled=""
[ -z "${STUB_INGEST_STALL:-}" ] ||
  stalled=",\"stalled\":[{\"system\":\"${STUB_INGEST_STALL}\",\"error\":\"projected 9000 s past the 600 s ceiling\"}]"
printf '{"profile":{"name":"ci","scrape_interval_secs":15,"run":{"steps":120,"anchor_ms":%s}},"systems":[%s]%s}\n' "$anchor" "$rows" "$stalled"
if [ -n "${STUB_INGEST_READBACK_FAIL:-}${STUB_INGEST_READBACK_422:-}${STUB_INGEST_READBACK_504:-}${STUB_INGEST_READBACK_504OTHER:-}${STUB_INGEST_STALL:-}${STUB_INGEST_EXIT_AFTER_REPORT:-}" ]; then
  echo "stub ingest: a row failed its verification" >&2
  exit 1
fi
STUB

cat >"${BIN}/metricsbench_query" <<'STUB'
#!/usr/bin/env bash
printf 'metricsbench_query %s\n' "$*" >>"${STUB_LOG}"
printf 'metricsbench_query env token=%s\n' "${METRICSBENCH_RAVEL_TOKEN:+set}" >>"${STUB_LOG}"
args=("$@")
verdict=""
for a in "$@"; do
  [ "$a" = "--diagnostic-after-failed-ingest" ] && verdict=',"run_verdict":"failed"'
done
# As the real bin does: a diagnostic whose failed row is the Prometheus
# oracle's is refused, and nothing is written.
if [ -n "$verdict" ] && [ "${STUB_INGEST_READBACK_FAIL:-}" = prometheus ]; then
  echo "stub query: the oracle prometheus failed its read-back" >&2
  exit 65
fi
# The report carries timed_rows, the entries of the --corpus it was given, as
# the stand-in for the timed denominators; --diagnostics gets one ravel_cost
# record per entry, with the five phases, as the real sidecar does. A call
# whose --out is under cold-ravel-diagnostic/ exits STUB_COLD_QUERY_EXIT.
corpus=""; diag=""; out=""
for ((i = 0; i < ${#args[@]}; i++)); do
  case "${args[$i]}" in
    --corpus) corpus="${args[$((i + 1))]}" ;;
    --diagnostics) diag="${args[$((i + 1))]}" ;;
    --out) out="${args[$((i + 1))]}" ;;
  esac
done
case "$out" in */cold-ravel-diagnostic/*) [ "${STUB_COLD_QUERY_EXIT:-0}" -eq 0 ] || exit "${STUB_COLD_QUERY_EXIT}" ;; esac
# STUB_QUERY_FAIL_LABEL: the pass with that --pass-label exits 70 and writes
# nothing, as a query bin whose engine went away mid-pass.
case " $* " in
  *" --pass-label ${STUB_QUERY_FAIL_LABEL:-unset} "*)
    echo "stub query: ravel request failed: connection refused" >&2
    exit 70
    ;;
esac
# STUB_CLOCK_AFTER_PENDING: from the erasure-pending pass on, the stubbed
# date reads that instant, as a clock that crossed an hour boundary while
# the pass ran.
case " $* " in
  *" --pass-label folded-erasure-pending "*)
    [ -z "${STUB_CLOCK_AFTER_PENDING:-}" ] || echo "${STUB_CLOCK_AFTER_PENDING}" >"${STUB_STATE}.clock"
    ;;
esac
# STUB_COLD_DROP_RECORD=ID.R: the cold run of entry ID, repetition R, blocks
# the runs file's temporary path so the record after it cannot be written;
# the next cold run clears it, so exactly that one record goes missing.
case "$out" in
  */cold-ravel-diagnostic/*)
    if [ -n "${STUB_COLD_DROP_RECORD:-}" ] && [ "${out##*/}" = "${STUB_COLD_DROP_RECORD}.report.json" ]; then
      mkdir -p "${out%/*}/runs.json.tmp"
    else
      rmdir "${out%/*}/runs.json.tmp" 2>/dev/null
    fi
    # STUB_COLD_DUP_RECORD=ID.R: that run's record is already in the runs
    # file before its own lands, so the file ends with a duplicate.
    # STUB_COLD_CLOBBER_RUNS=ID.R: that run leaves the runs file unreadable.
    if [ "${out##*/}" = "${STUB_COLD_DUP_RECORD:-unset}.report.json" ]; then
      python3 -I -c 'import json, sys; p, i, r = sys.argv[1:]; d = json.load(open(p)); d.append({"entry": i, "repetition": int(r)}); json.dump(d, open(p, "w"))' \
        "${out%/*}/runs.json" "${STUB_COLD_DUP_RECORD%.*}" "${STUB_COLD_DUP_RECORD##*.}"
    fi
    if [ "${out##*/}" = "${STUB_COLD_CLOBBER_RUNS:-unset}.report.json" ]; then
      printf 'not json\n' >"${out%/*}/runs.json"
    fi
    ;;
esac
# Each record also carries the Stage 1 fields: --pass-label and --fold-state
# as given (null without), result_hash blake3:<entry> (blake3:<entry>-routed
# for entry STUB_ROUTED_HASH_DIFF under folded-routed),
# segmentsFetched 4 and segmentsPruned 6, and segmentsPrunedByLabelIndex 3
# under folded-routed, else 0. Under folded-routed, entry
# STUB_ROUTED_FAILED_ENTRY's record failed: no result_hash, no segment
# figures, status "failed: stub". Under folded-unrouted, entry
# STUB_UNROUTED_PRUNED_ENTRY's record says segmentsPrunedByLabelIndex 2.
# Entry STUB_INCORRECT_ENTRY's records say status incorrect in every pass,
# and entry STUB_ROUTED_STATUS_ENTRY's under folded-routed only, each with its
# result_hash. Entry STUB_ABSENT_ENTRY's records say segmentsFetched 0 and
# segmentsPruned 10, a metric no object holds, and under folded-routed
# segmentsPrunedByLabelIndex 0. Under folded-routed, each
# record's phases end with a keyIndex phase in the server's shape, 0 GETs and
# STUB_ROUTED_KEYINDEX_HITS (default 2) cache hits; entry
# STUB_ROUTED_LEAF_UNREAD_ENTRY's shows 0 of both, and with
# STUB_ROUTED_PRUNES set every record's segmentsPrunedByLabelIndex is that.
# A folded-routed record's labelIndexValues holds one __name__ pass: no leaf
# GET, the keyIndex phase's cache hits, 3 parts covered, every prune its own;
# any other record's is null.
# STUB_RUN_FIGURES names a JSON file whose "records" object maps a pass label
# to entry ids ("*" for every entry) to the fields that replace the record's;
# a "keyIndex" field there replaces the routed keyIndex phase's figures. Its
# "rep2" object, keyed the same way, adds a rep-2 record per entry to that
# pass with those fields replaced.
# Every phase also carries the per-phase cost the server reports: 1 GET of
# 100 wire bytes. A cold-ravel-diagnostic/ run of repetition R reports R
# resolve-phase GETs and io.unfoldedSegmentsResolved 10*R.
# Entry STUB_TWO_HASH_ENTRY gets a second record in every pass, rep 2, with
# result_hash blake3:<entry>-rep2. A folded-routed record run while
# RAVEL_SERVER_EXTRA_FLAGS holds --fold-metrics-series-index carries the
# series members series_figures below gives it.
python3 -I - "$corpus" "$diag" "$out" "$verdict" "$@" <<'PY'
import json, os, re, sys
corpus, diag, out, verdict = sys.argv[1:5]
rest = sys.argv[5:]
cold_m = re.search(r"/cold-ravel-diagnostic/[^/]*\.(\d+)\.report\.json$", out)
cold_rep = int(cold_m.group(1)) if cold_m else None
def flag(name):
    return rest[rest.index(name) + 1] if name in rest else None
label, state = flag("--pass-label"), flag("--fold-state")
routed = label == "folded-routed"
differ = os.environ.get("STUB_ROUTED_HASH_DIFF", "")
failed = os.environ.get("STUB_ROUTED_FAILED_ENTRY", "") if routed else ""
unrouted_pruned = os.environ.get("STUB_UNROUTED_PRUNED_ENTRY", "") if label == "folded-unrouted" else ""
ids = [e["id"] for e in json.load(open(corpus))["entries"]]
phases = [{"name": n, "requests": 1, "phase": n, "s3GetRequests": 1, "s3GetWireBytes": 100}
          for n in ("resolve", "plan", "probe", "scan", "decode")]
routed_prunes = int(os.environ.get("STUB_ROUTED_PRUNES") or 3)
series = routed and "--fold-metrics-series-index" in os.environ.get("RAVEL_SERVER_EXTRA_FLAGS", "").split()
series_reasons = ("no_series_refs", "rejected", "over_tier_one", "beyond_ceiling", "over_q_a",
                  "over_s_max", "over_q_bc", "over_budget", "reservation_refused")
def series_figures(i):
    # The series members a routed record carries with the series route on:
    # every (plan, part) pair answered, so the prunes count under
    # segmentsPrunedBySeriesIndex (STUB_SERIES_PRUNES, default 3) and the
    # label counter says 0; entry STUB_SERIES_DECLINED_ENTRY's pairs all
    # declined over_budget, its prunes under the label counter, and entry
    # STUB_SERIES_MIXED_ENTRY's split, one pair answered and two declined.
    declines = dict.fromkeys(series_reasons, 0)
    if i == os.environ.get("STUB_SERIES_DECLINED_ENTRY"):
        declines["over_budget"] = 3
        return {"segmentsPrunedBySeriesIndex": 0, "segmentsPrunedByLabelIndex": routed_prunes,
                "seriesIndex": {"plansRouted": 1, "planPartsAnswered": 0, "declines": declines}}
    answered, label_prunes, series_prunes = 3, 0, int(os.environ.get("STUB_SERIES_PRUNES") or 3)
    if i == os.environ.get("STUB_SERIES_MIXED_ENTRY"):
        declines["over_q_a"] = 2
        answered, label_prunes, series_prunes = 1, routed_prunes, 0
    # crates/ravel-query/src/http/json.rs SeriesIndexPassJson, every field.
    passes = [{"pass": p, "partsProbed": 3, "plansOffered": 1, "plansAdmitted": 1, "keysOffered": 2,
               "keysProbed": 2, "distinctBuckets": 2, "bridgedBytes": 0, "prefixBytes": 64,
               "bytesPastPrefix": 0, "leafGetRequests": 0, "leafWireBytes": 0, "leafCacheHits": 2}
              for p in "ABC"]
    return {"segmentsPrunedBySeriesIndex": series_prunes, "segmentsPrunedByLabelIndex": label_prunes,
            "seriesIndex": {"plansRouted": 1, "planPartsAnswered": answered, "declines": declines},
            "seriesIndexPasses": passes}
def key_index(i):
    hits = 0 if i == os.environ.get("STUB_ROUTED_LEAF_UNREAD_ENTRY") else int(os.environ.get("STUB_ROUTED_KEYINDEX_HITS") or 2)
    return [{"phase": "keyIndex", "s3GetRequests": 0, "cacheHits": hits}]
def values(i):
    hits = key_index(i)[0]["cacheHits"]
    return [{"labels": ["__name__"], "valueKey8": "00112233445566ff", "leafGetRequests": 0,
             "leafWireBytes": 0, "leafCacheHits": hits, "partsCovered": 3, "partsUncovered": 0,
             "partsBeyondCeiling": 0, "leavesRejected": 0, "reservationsRefused": 0,
             "skippedByBudget": 0, "segmentsPruned": routed_prunes,
             "segmentsPrunedAlone": routed_prunes}]
def record(i):
    r = {"entry": i, "pass": 1, "rep": 1, "status": "ok", "latency_ms": 12.5,
         "accounting": {"requests": 5}, "phases": phases + key_index(i) if routed else phases,
         "segmentsFetched": 4, "segmentsPruned": 6, "segmentsPrunedByDictionary": 3,
         "segmentsPrunedByLabelIndex": routed_prunes if routed else (2 if i == unrouted_pruned else 0),
         "labelIndexValues": values(i) if routed else None,
         "estimate": None, "io": None, "pass_label": label, "fold_state": state,
         "result_hash": f"blake3:{i}-routed" if routed and i == differ else f"blake3:{i}"}
    if series:
        r.update(series_figures(i))
    if i == os.environ.get("STUB_INCORRECT_ENTRY") or (routed and i == os.environ.get("STUB_ROUTED_STATUS_ENTRY")):
        r["status"] = "incorrect"
    if i == os.environ.get("STUB_ABSENT_ENTRY"):
        r.update({"segmentsFetched": 0, "segmentsPruned": 10})
        if routed:
            r["segmentsPrunedByLabelIndex"] = 0
    if i == failed:
        r.update({"status": "failed: stub", "result_hash": None, "segmentsFetched": None,
                  "segmentsPruned": None, "segmentsPrunedByLabelIndex": None, "labelIndexValues": None})
    if cold_rep is not None:
        r["phases"] = [dict(p, s3GetRequests=cold_rep) if p["phase"] == "resolve" else p for p in r["phases"]]
        r["io"] = {"unfoldedSegmentsResolved": 10 * cold_rep}
    if os.environ.get("STUB_RUN_FIGURES"):
        figs = json.load(open(os.environ["STUB_RUN_FIGURES"]))["records"].get(label) or {}
        over = {**figs.get("*", {}), **figs.get(i, {})}
        key_figs = over.pop("keyIndex", None)
        r.update(over)
        if routed and key_figs is not None:
            r["phases"] = phases + [{"phase": "keyIndex", **key_figs}]
    return r
if diag:
    rows = [record(i) for i in ids]
    two = os.environ.get("STUB_TWO_HASH_ENTRY")
    if two in ids:
        rows.append({**record(two), "rep": 2, "result_hash": f"blake3:{two}-rep2"})
    if os.environ.get("STUB_RUN_FIGURES"):
        rep2 = (json.load(open(os.environ["STUB_RUN_FIGURES"])).get("rep2") or {}).get(label) or {}
        rows += [{**record(i), "rep": 2, **rep2.get("*", {}), **rep2.get(i, {})}
                 for i in ids if rep2]
    json.dump({"ravel_cost": rows}, open(diag, "w"))
if out:
    report = {"stub": "report", "timed_rows": len(ids)}
    if verdict:
        report["run_verdict"] = "failed"
    json.dump(report, open(out, "w"))
PY
# STUB_CORPUS_CLOBBER: the standard run leaves its corpus file unreadable for
# the cold pass after it.
case "$out" in
  */cold-ravel-diagnostic/*) ;;
  *) [ -z "${STUB_CORPUS_CLOBBER:-}" ] || printf 'not json\n' >"$corpus" ;;
esac
exit 0
STUB

# metricsbench_holders: logs how many of the keys --objects-list names are
# present under --objects-dir, then writes --out with one statement per corpus
# entry: 10 segments in its window, 4 of them holding its one metric (so
# unrouted_fetched_expected 4, the stub query records' segmentsFetched; their
# fetched + pruned is 10), no token-only object, two holders, route-bound,
# one value holder, so expected_routed_prunes 3, the stub routed records'
# segmentsPrunedByLabelIndex, and one series holder, so expected_series_prunes
# 3, the stub's series-answered records' segmentsPrunedBySeriesIndex. It
# reports one commit token naming one object.
# Entry STUB_HOLDERS_NAMED_SPLIT gets 7 in its window, 4 named, so fetched +
# pruned is not segments_in_window; entry STUB_ABSENT_ENTRY 7 in its window, 0
# named, 0 holders and 0 value holders; STUB_HOLDERS_WINDOW_OFF 5 named and
# expected; STUB_HOLDERS_WINDOW_NULL null counts; STUB_HOLDERS_UNBOUND is not
# route-bound and carries no value holders; STUB_HOLDERS_PRUNES_OFF expects 2
# routed prunes; STUB_HOLDERS_SERIES_OFF 2 series holders and 2 series
# prunes. STUB_RUN_FIGURES names a JSON file whose "holders" object
# holds "report", the top-level fields to replace, and "statements", entry ids
# ("*" for every entry) to the fields to replace. Exit STUB_HOLDERS_EXIT
# writes nothing.
cat >"${BIN}/metricsbench_holders" <<'STUB'
#!/usr/bin/env bash
printf 'metricsbench_holders %s\n' "$*" >>"${STUB_LOG}"
[ "${STUB_HOLDERS_EXIT:-0}" -eq 0 ] || exit "${STUB_HOLDERS_EXIT}"
args=("$@")
corpus=""; objects=""; out=""; listing=""; ingest=""
for ((i = 0; i < ${#args[@]}; i++)); do
  case "${args[$i]}" in
    --corpus) corpus="${args[$((i + 1))]}" ;;
    --objects-dir) objects="${args[$((i + 1))]}" ;;
    --objects-list) listing="${args[$((i + 1))]}" ;;
    --ingest-report) ingest="${args[$((i + 1))]}" ;;
    --out) out="${args[$((i + 1))]}" ;;
  esac
done
python3 -I - "$corpus" "$out" "$ingest" "$listing" "$objects" <<'PY'
import json, os, sys
corpus, out, ingest, listing, objects = sys.argv[1:]
listed = [json.loads(l) for l in open(listing).read().splitlines() if l.strip()]
present = sum(1 for o in listed if os.path.isfile(os.path.join(objects, o["key"])))
with open(os.environ["STUB_LOG"], "a") as log:
    log.write(f"metricsbench_holders saw {present} of {len(listed)} listed objects\n")
env = lambda k: os.environ.get(k, "")
ids = [e["id"] for e in json.load(open(corpus))["entries"]]
def statement(i):
    s = {"id": i, "promql": "up", "selectors": [], "positive_equalities": [], "metrics": ["up"],
         "name_pruned": True, "segments_in_window": 10, "named_in_window": 4, "token_only_fetched": 0,
         "unrouted_fetched_expected": 4, "holders": 2, "value_holders": 1, "expected_routed_prunes": 3,
         "series_holders": 1, "expected_series_prunes": 3, "route_bound": True, "route_bound_reason": None}
    if i == env("STUB_HOLDERS_NAMED_SPLIT"):
        s["segments_in_window"] = 7
    if i == env("STUB_ABSENT_ENTRY"):
        s.update({"segments_in_window": 7, "named_in_window": 0, "unrouted_fetched_expected": 0, "holders": 0,
                  "value_holders": 0, "expected_routed_prunes": 0, "series_holders": 0,
                  "expected_series_prunes": 0})
    if i == env("STUB_HOLDERS_WINDOW_OFF"):
        s.update({"named_in_window": 5, "unrouted_fetched_expected": 5})
    if i == env("STUB_HOLDERS_WINDOW_NULL"):
        s.update({"segments_in_window": None, "named_in_window": None, "unrouted_fetched_expected": None})
    if i == env("STUB_HOLDERS_UNBOUND"):
        s.update({"route_bound": False, "route_bound_reason": "stub: no qualifying matcher",
                  "value_holders": None, "expected_routed_prunes": None, "series_holders": None,
                  "expected_series_prunes": None})
    if i == env("STUB_HOLDERS_PRUNES_OFF"):
        s.update({"value_holders": 2, "expected_routed_prunes": 2})
    if i == env("STUB_HOLDERS_SERIES_OFF"):
        s.update({"series_holders": 2, "expected_series_prunes": 2})
    if figs:
        s.update(figs["statements"].get("*", {}))
        s.update(figs["statements"].get(i, {}))
    return s
figs = json.load(open(env("STUB_RUN_FIGURES")))["holders"] if env("STUB_RUN_FIGURES") else None
report = {"method": "stub method", "profile": json.load(open(ingest))["profile"]["name"],
          "objects_l0": sum(1 for o in listed if o["level"] == "L0"),
          "objects_l1": sum(1 for o in listed if o["level"] == "L1"), "series_total": 40,
          "min_commit_tokens": 1, "token_objects": ["t/stub/token-object"], "tokens_unmatched": [],
          "statements": [statement(i) for i in ids],
          "skipped": [{"id": "skipped_one", "reason": "no positive equality"}]}
if figs:
    report.update(figs["report"])
json.dump(report, open(out, "w"))
PY
STUB

cat >"${BIN}/metricsbench_report" <<'STUB'
#!/usr/bin/env bash
printf 'metricsbench_report %s\n' "$*" >>"${STUB_LOG}"
case "$1" in
  provenance) printf '{"ravel_git_commit":"%s"}\n' "${GITHUB_SHA}" ;;
  validate)
    [ -s "$2" ] || exit 1
    if grep -qF run_verdict "$2"; then
      echo "report $2 does not stand: report is a diagnostic of a failed run, never a result" >&2
      exit 1
    fi
    ;;
esac
exit 0
STUB

cat >"${BIN}/capture" <<'STUB'
#!/usr/bin/env bash
printf 'capture %s\n' "$*" >>"${STUB_LOG}"
[ -z "${STUB_CAPTURE_EXIT:-}" ] || exit "${STUB_CAPTURE_EXIT}"
cat >"$2" <<'JSON'
{"comparators": {
  "prometheus": {"version": "3.5.0", "image": {"container": "metricsbench-prometheus-1", "repo_digests": ["prom/prometheus@sha256:1111111111111111111111111111111111111111111111111111111111111111"]}},
  "victoriametrics": {"version": "v1.120.0", "image": {"container": "metricsbench-victoriametrics-1", "repo_digests": ["victoriametrics/victoria-metrics@sha256:2222222222222222222222222222222222222222222222222222222222222222"]}},
  "mimir": {"version": "2.16.0", "image": {"container": "metricsbench-mimir-1", "repo_digests": ["grafana/mimir@sha256:3333333333333333333333333333333333333333333333333333333333333333"]}},
  "ravel": {"version": "0.1.0", "image": {"container": "metricsbench-ravel-server-1", "repo_digests": ["ghcr.io/nofireai/ravel-server@sha256:42116db1a8b2b0da52b5bc71219678d9b32d42aefb61ba46152ba9f9968d5ca7"]}}
}}
JSON
STUB

chmod +x "${BIN}"/*

# run_case NAME [run.sh args...]: run with a fresh stub state and log; sets
# rc, OUT (the out-dir), LOG (every stub call) and ERR (run.sh's stderr).
# HASH_TOOLS picks the hash stubs on PATH: sha256sum (default), shasum, or
# none; the latter two drop the host's own from PATH as well.
# METRICSBENCH_SLEEP: the Stage 1 arms' waits, logged and not slept.
cat >"${BIN}/stubsleep" <<'STUB'
#!/usr/bin/env bash
printf 'stubsleep %s\n' "$*" >>"${STUB_LOG}"
STUB
chmod +x "${BIN}/stubsleep"

run_case() {
  local name="$1"
  shift
  OUT="${TMP}/${name}/out"
  LOG="${TMP}/${name}/calls.log"
  ERR="${TMP}/${name}/stderr.log"
  mkdir -p "${TMP}/${name}"
  : >"${LOG}"
  rc=0
  local run_path
  case "${HASH_TOOLS:-sha256sum}" in
    sha256sum) run_path="${BIN}:${SHA256SUM_DIR}:${PATH}" ;;
    shasum) run_path="${BIN}:${SHASUM_DIR}:${NOHASH_DIR}" ;;
    none) run_path="${BIN}:${NOHASH_DIR}" ;;
  esac
  [ -z "${STUB_PY_OP:-}" ] || run_path="${PYFAIL_DIR}:${run_path}"
  PATH="${run_path}" \
    STUB_LOG="${LOG}" STUB_STATE="${TMP}/${name}/state" STUB_REAL_UNAME="${REAL_UNAME}" STUB_REAL_DATE="${REAL_DATE}" \
    METRICSBENCH_S3S_FS_CACHE="${TMP}/${name}/cache" \
    METRICSBENCH_CAPTURE="${BIN}/capture" \
    METRICSBENCH_SAMPLE_INTERVAL=0.1 \
    METRICSBENCH_READY_TRIES=3 METRICSBENCH_READY_INTERVAL=0 \
    METRICSBENCH_IMDS="http://imds.invalid" METRICSBENCH_SLEEP="${BIN}/stubsleep" \
    bash "${SCRIPT}" "$@" 2>"${ERR}" >/dev/null || rc=$?
}

full_args() {
  printf '%s\n' --profile ci --ravel-image "${IMAGE}" --ravel-source-commit "${COMMIT}" \
    --bin-dir "${BIN}" --out-dir "$1" --anchor-ms "${ANCHOR}"
}

# check NAME PYTHON-EXPR: evaluate a boolean over the parsed JSON files of
# $OUT (stamps, summary, falsification as available).
check() {
  local label="$1" expr="$2"
  if python3 -I - "${OUT}" "${expr}" <<'PY'; then
import json, os, sys
out, expr = sys.argv[1], sys.argv[2]
def j(name):
    with open(os.path.join(out, name)) as f:
        return json.load(f)
sys.exit(0 if eval(expr) else 1)
PY
    pass "${label}"
  else
    fail "${label}"
  fi
}

expect_rc() {
  if [ "${rc}" -eq "$2" ]; then
    pass "$1: exit $2"
  else
    fail "$1: exit ${rc}, want $2 (stderr: $(cat "${ERR}"))"
  fi
}

expect_file() {
  if [ -s "${OUT}/$2" ]; then pass "$1: $2 written"; else fail "$1: $2 missing"; fi
}

expect_no_file() {
  if [ ! -e "${OUT}/$2" ]; then pass "$1: no $2"; else fail "$1: $2 written"; fi
}

expect_log() {
  if grep -qF -- "$2" "${LOG}"; then pass "$1"; else fail "$1 (no '$2' in calls.log)"; fi
}

expect_no_log() {
  if grep -qF -- "$2" "${LOG}"; then fail "$1 ('$2' in calls.log)"; else pass "$1"; fi
}

expect_err() {
  if grep -qF -- "$2" "${ERR}"; then pass "$1"; else fail "$1 (no '$2' in stderr: $(cat "${ERR}"))"; fi
}

# What the Stage 1 cases of both parts use.
ROUTED_FLAGS="--disable-fold --fold-key-index-leaves"
run_stage1() {
  local name="$1" prof="$2"
  shift 2
  OUT="${TMP}/${name}/out"
  run_case "$name" --profile "$prof" --ravel-image "${IMAGE}" --ravel-source-commit "${COMMIT}" \
    --bin-dir "${BIN}" --out-dir "${OUT}" --anchor-ms "${ANCHOR}" "$@"
}

CONTROL_IMAGE="stub/ravel-control@sha256:$(printf 'c%.0s' {1..64})"
# RO_CLOCK puts the run in hour 490001, the watermark hour the stub's catalog
# inspect prints, so the ingest ends in an hour that snapshot covers.
RO_CLOCK=$((490001 * 3600 + 600))

# Everything above runs in both parts, so no case goes above this line. The
# if ends at the seam; its body is not indented.
if [ "${part}" != 2 ]; then
# --- a: success --------------------------------------------------------------
mapfile -t args < <(full_args "${TMP}/a/out")
run_case a "${args[@]}" --rss-band ravel-server:1:1000000000
expect_rc a 0
for f in stamps.json ingest.json effective-config.json provenance.json report.json memory-summary.json memory.jsonl compose.log; do
  expect_file a "$f"
done
check "a: stamps status passed, exit 0" 'j("stamps.json")["status"] == "passed" and j("stamps.json")["exit_code"] == 0'
check "a: every step recorded in order" 'j("stamps.json")["steps_completed"] == ["fetch-s3s-fs","up","qualify","image","ready","sampler","ingest","mimir-readiness","objects","capture","provenance","fold-state","query","validate","memory","stop","fold","start","readback-folded"]'
check "a: published image kind stamped, no image_id" 'j("stamps.json")["ravel_image"]["kind"] == "published" and "image_id" not in j("stamps.json")["ravel_image"]'
expect_log "a: provenance says the image is published" "--config ravel_image_kind=published"
expect_no_log "a: provenance carries no local image id" "ravel_image_id="
check "a: image reference and resolved digest stamped" 'j("stamps.json")["ravel_image"]["reference"] == "'"${IMAGE}"'" and j("stamps.json")["ravel_image"]["resolved"]["digest_matches_reference"] is True'
check "a: source commit, store kind, profile, anchor stamped" 'j("stamps.json")["ravel_source_commit"] == "'"${COMMIT}"'" and j("stamps.json")["store_kind"] == "s3s-fs" and j("stamps.json")["profile"] == "ci" and j("stamps.json")["anchor_ms"] == '"${ANCHOR}"' and j("stamps.json")["anchor_source"] == "flag"'
check "a: harness commit stamped (unavailable outside git)" 'j("stamps.json")["harness_commit"].startswith("unavailable")'
check "a: start and end times stamped" 'j("stamps.json")["started_at"].endswith("Z") and j("stamps.json")["ended_at"].endswith("Z")'
check "a: instance type unknown without IMDS" 'j("stamps.json")["instance_type"] == "unknown"'
check "a: comparator image digests from the capture" 'j("stamps.json")["comparator_images"]["mimir"]["repo_digests"][0].endswith("3333333333333333333333333333333333333333333333333333333333333333")'
check "a: fold gauge stamped" 'j("stamps.json")["ravel_catalog_fold"] == "1761000000"'
check "a: Mimir readiness line stamped" 'j("stamps.json")["mimir_readiness"].startswith("ingest read-back for mimir matched")'
check "a: memory summary has peak and final bytes, band ok" 'j("memory-summary.json")["containers"]["metricsbench-ravel-server-1"]["peak_bytes"] == 100*1024*1024 and j("memory-summary.json")["containers"]["metricsbench-ravel-server-1"]["final_bytes"] == 100*1024*1024 and j("memory-summary.json")["bands"][0]["verdict"] == "ok" and j("memory-summary.json")["oom_killed"] == []'
check "a: teardown stamped" 'j("stamps.json")["teardown"] == "docker compose down -v"'
expect_log "a: compose brought up with both files" "ravel.yml up -d"
expect_log "a: torn down with down -v" " down -v"
expect_log "a: ingest given all four endpoints" "--mimir-endpoint http://127.0.0.1:9009/api/v1/push"
expect_log "a: ingest gets Ravel's token by env var name" "--ravel-bearer-token-env METRICSBENCH_RAVEL_TOKEN"
expect_log "a: the token reached ingest's environment" "metricsbench_ingest env token=set"
expect_log "a: query given all four engines" "--engine name=mimir,url=http://127.0.0.1:9009/prometheus"
expect_log "a: query writes the diagnostics sidecar" "--diagnostics ${OUT}/diagnostics.json"
expect_log "a: report validated by path" "metricsbench_report validate ${OUT}/report.json"
expect_log "a: provenance pins the comparators from the capture" "--comparator mimir=2.16.0=sha256:3333"
expect_no_log "a: the token never on a command line" "metricsbench-token"
expect_log "a: ci keeps the in-process row on a memory store" "--store memory --tenant metricsbench"
check "a: stamps say the in-process row is present" 'j("stamps.json")["in_process_row"] == "present"'
A_BIN="${TMP}/a/cache/${S3S_RELEASE}/s3s-fs-linux-x86_64"
expect_log "a: the x86_64 asset downloaded" "https://github.com/NOFireAI/s3s/releases/download/${S3S_RELEASE}/s3s-fs-linux-x86_64"
check "a: object_store stamped from the download" 'j("stamps.json")["object_store"] == {"implementation": "s3s-fs", "release": "'"${S3S_RELEASE}"'", "arch": "x86_64", "engine_arch": "amd64", "engine_arch_source": "docker version (Server.Arch)", "sha256": "'"${S3S_SHA_X86_64}"'", "url": "https://github.com/NOFireAI/s3s/releases/download/'"${S3S_RELEASE}"'/s3s-fs-linux-x86_64", "path": "'"${A_BIN}"'", "source": "download"}'
if [ -x "${A_BIN}" ] && [ "$(cat "${A_BIN}")" = "stub-s3s-fs-x86_64" ]; then
  pass "a: the verified download is cached executable"
else
  fail "a: no executable verified binary at ${A_BIN}"
fi
expect_log "a: compose up gets the binary path" "docker-env up S3S_FS_BIN=${A_BIN}"
expect_log "a: provenance records the store" "--store-backend s3s-fs --region us-east-1 --endpoint http://s3s:9000"
expect_log "a: provenance records the store's release" "--config store_release=${S3S_RELEASE}"
expect_log "a: provenance records the store's sha256" "--config store_sha256=${S3S_SHA_X86_64}"
expect_no_log "a: query is not run as a diagnostic" "--diagnostic-after-failed-ingest"
check "a: nothing failed after ingest" 'j("stamps.json")["failed_after_ingest"] == []'
# Without MB_STAGE1, ravel.yml's entrypoint gets an empty RAVEL_SERVER_EXTRA_FLAGS
# (see case z0 for the rendered command line) and no Stage 1 step runs.
if grep -qx 'docker-env up RAVEL_SERVER_EXTRA_FLAGS=' "${LOG}"; then
  pass "a: compose up gets an empty RAVEL_SERVER_EXTRA_FLAGS"
else
  fail "a: compose up's RAVEL_SERVER_EXTRA_FLAGS is not empty: $(grep 'RAVEL_SERVER_EXTRA_FLAGS' "${LOG}")"
fi
check "a: stage1 stamped off" 'j("stamps.json")["stage1"] == {"enabled": False}'
expect_no_log "a: no ravel-server recreate" "--force-recreate"
expect_no_log "a: no Stage 1 fold" "--signal metrics --json"
expect_no_log "a: no leaf rebuild" "--rebuild-key-index"
expect_no_log "a: no holders count" "metricsbench_holders"
expect_no_log "a: the provenance is not marked non-comparable" "--config comparable=false"
expect_log "a: the query step's records are labelled with the fold gauge it ran against" "--pass-label background-folded --fold-state ravel_catalog_fold_last_success_timestamp_seconds=1761000000"
check "a: the query step's ravel_cost records carry that label" 'all(r["pass_label"] == "background-folded" and r["fold_state"] == "ravel_catalog_fold_last_success_timestamp_seconds=1761000000" for r in j("diagnostics.json")["ravel_cost"])'

# --- b: ingest fails ---------------------------------------------------------
mapfile -t args < <(full_args "${TMP}/b/out")
STUB_INGEST_EXIT=1 run_case b "${args[@]}"
expect_rc b 70
expect_err "b: message names step ingest" "step ingest failed"
check "b: stamps name step ingest, status failed" 'j("stamps.json")["failed_step"] == "ingest" and j("stamps.json")["status"] == "failed" and j("stamps.json")["exit_code"] == 70'
expect_no_file b report.json
expect_no_log "b: no query run" "metricsbench_query"
expect_log "b: still torn down" " down -v"
expect_file b memory-summary.json

# --- q: a row's read-back fails ------------------------------------------------
mapfile -t args < <(full_args "${TMP}/q/out")
STUB_INGEST_READBACK_FAIL=mimir run_case q "${args[@]}"
expect_rc q 70
expect_err "q: message names step ingest and the row" "step ingest failed: metricsbench_ingest exited 1: mimir: read-back failed"
expect_err "q: message says the run went on as a diagnostic" "the run went on as a diagnostic"
check "q: stamps name step ingest, status failed, exit 70" 'j("stamps.json")["failed_step"] == "ingest" and j("stamps.json")["status"] == "failed" and j("stamps.json")["exit_code"] == 70'
check "q: every later step ran, ingest and mimir-readiness not done" 'j("stamps.json")["steps_completed"] == ["fetch-s3s-fs","up","qualify","image","ready","sampler","objects","capture","provenance","fold-state","query","validate","memory","stop","fold","start","readback-folded"]'
check "q: nothing failed after ingest" 'j("stamps.json")["failed_after_ingest"] == []'
check "q: Mimir readiness line stamped as not matching" 'j("stamps.json")["mimir_readiness"].startswith("ingest read-back for mimir did not match")'
expect_log "q: query run as a diagnostic" "--diagnostic-after-failed-ingest"
check "q: the report says run_verdict failed" 'j("report.json")["run_verdict"] == "failed"'
expect_log "q: report validated by path" "metricsbench_report validate ${OUT}/report.json"
expect_err "q: validate refused the diagnostic" "step validate refused the diagnostic report"
expect_file q memory-summary.json
expect_log "q: torn down" " down -v"

# --- q2: a row stalls --------------------------------------------------------------
mapfile -t args < <(full_args "${TMP}/q2/out")
STUB_INGEST_STALL=victoriametrics run_case q2 "${args[@]}"
expect_rc q2 70
expect_err "q2: message names the stalled row" "victoriametrics: stalled"
check "q2: stamps name step ingest" 'j("stamps.json")["failed_step"] == "ingest" and j("stamps.json")["exit_code"] == 70'
expect_log "q2: query run as a diagnostic" "--diagnostic-after-failed-ingest"
check "q2: Mimir readiness still checked" '"mimir-readiness" in j("stamps.json")["steps_completed"]'

# --- q3: a failed read-back and an --rss-band breach ------------------------------
mapfile -t args < <(full_args "${TMP}/q3/out")
STUB_INGEST_READBACK_FAIL=victoriametrics STUB_MEM_ravel_server=2GiB run_case q3 "${args[@]}" \
  --rss-band ravel-server:0:1073741824
expect_rc q3 70
check "q3: stamps name ingest and list memory as failed after it" 'j("stamps.json")["failed_step"] == "ingest" and j("stamps.json")["failed_after_ingest"] == ["memory"] and j("stamps.json")["deferred_failures"] == ["memory"]'
expect_err "q3: the band is still said" "--rss-band ravel-server:0:1073741824 above"
check "q3: the breach does not stop the folded steps, memory not done" 'j("stamps.json")["steps_completed"][-5:] == ["validate","stop","fold","start","readback-folded"] and "memory" not in j("stamps.json")["steps_completed"]'
expect_log "q3: the fold ran after the breach" "--tenant-hash-unkeyed catalog fold"
expect_log "q3: the folded read-back ran after the breach" "--readback-only"
expect_err "q3: the exit still names ingest" "step ingest failed:"

# --- q4: the oracle's read-back fails ----------------------------------------------
# query refuses a diagnostic whose failed row is Prometheus's, so the run ends at
# query: no report, no validate, no memory step. The --rss-band breach is still
# checked on the way out and recorded in memory-summary.json, but it is not
# listed in failed_after_ingest.
mapfile -t args < <(full_args "${TMP}/q4/out")
STUB_INGEST_READBACK_FAIL=prometheus STUB_MEM_ravel_server=2GiB run_case q4 "${args[@]}" \
  --rss-band ravel-server:0:1073741824
expect_rc q4 70
check "q4: stamps name ingest and list only query as failed after it" 'j("stamps.json")["failed_step"] == "ingest" and j("stamps.json")["failed_after_ingest"] == ["query"]'
check "q4: query, validate and memory not done" 'not {"query","validate","memory"} & set(j("stamps.json")["steps_completed"]) and "fold-state" in j("stamps.json")["steps_completed"]'
expect_log "q4: query run as a diagnostic" "--diagnostic-after-failed-ingest"
expect_err "q4: message names step query" "step query failed: metricsbench_query exited 65"
expect_err "q4: message says no report was written" "the run went on as a diagnostic and wrote no report.json"
expect_no_file q4 report.json
expect_no_log "q4: validate not run" "metricsbench_report validate"
expect_file q4 memory-summary.json
check "q4: the breach is recorded in memory-summary.json" 'j("memory-summary.json")["verdict"] == "band_violated" and [b["verdict"] for b in j("memory-summary.json")["bands"]] == ["above"]'
expect_log "q4: torn down" " down -v"
expect_no_log "q4: the run ends before the fold" "--tenant-hash-unkeyed catalog fold"

# --- r: ingest fails with every row verified ---------------------------------------
mapfile -t args < <(full_args "${TMP}/r/out")
STUB_INGEST_EXIT_AFTER_REPORT=1 run_case r "${args[@]}"
expect_rc r 70
check "r: stamps name step ingest" 'j("stamps.json")["failed_step"] == "ingest"'
expect_no_log "r: no query run" "metricsbench_query"
expect_no_log "r: capture not run" "capture --out"

# --- c: image without a digest -----------------------------------------------
run_case c --profile ci --ravel-image ghcr.io/nofireai/ravel-server:latest --ravel-source-commit "${COMMIT}" \
  --bin-dir "${BIN}" --out-dir "${TMP}/c/out"
expect_rc c 65
expect_err "c: refusal names the digest" "no @sha256: digest"
expect_no_log "c: nothing started" "compose -f"
expect_no_file c stamps.json

# --- d: rss band breach ------------------------------------------------------
mapfile -t args < <(full_args "${TMP}/d/out")
STUB_MEM_ravel_server=2GiB run_case d "${args[@]}" --rss-band ravel-server:0:1073741824
expect_rc d 75
expect_err "d: message names the band" "--rss-band ravel-server:0:1073741824 above"
check "d: summary records the band above" 'j("memory-summary.json")["bands"][0]["verdict"] == "above" and j("memory-summary.json")["bands"][0]["peak_bytes"] == 2*1024**3 and j("memory-summary.json")["verdict"] == "band_violated"'
check "d: stamps name step memory, exit 75" 'j("stamps.json")["failed_step"] == "memory" and j("stamps.json")["exit_code"] == 75'
check "d: memory listed in deferred_failures" 'j("stamps.json")["deferred_failures"] == ["memory"] and j("stamps.json")["failed_after_ingest"] == []'
check "d: stop, fold, start and readback-folded ran after validate, memory not done" 'j("stamps.json")["steps_completed"][-5:] == ["validate","stop","fold","start","readback-folded"] and "memory" not in j("stamps.json")["steps_completed"]'
check "d: the folded read-back stamped" 'j("stamps.json")["readback_folded"]["exit_code"] == 0 and j("stamps.json")["ravel_catalog_fold_writers_stopped"]["precondition"] == "met"'
expect_file d readback-folded.json
expect_err "d: message says the folded steps run first" "going on to the folded steps first"
expect_err "d: closing message names memory after the folded steps" "the folded steps ran after it"
expect_log "d: torn down" " down -v"

# --- e: OOM kill -------------------------------------------------------------
mapfile -t args < <(full_args "${TMP}/e/out")
STUB_OOM_SERVICE=mimir run_case e "${args[@]}"
expect_rc e 75
expect_err "e: message names the container" "metricsbench-mimir-1 was OOM-killed"
check "e: summary names the OOM-killed container" 'j("memory-summary.json")["oom_killed"] == ["metricsbench-mimir-1"] and j("memory-summary.json")["containers"]["metricsbench-mimir-1"]["oom_killed"] is True and j("memory-summary.json")["verdict"] == "oom_killed"'
check "e: stamps name step memory, memory in deferred_failures" 'j("stamps.json")["failed_step"] == "memory" and j("stamps.json")["exit_code"] == 75 and j("stamps.json")["deferred_failures"] == ["memory"]'
check "e: stop, fold, start and readback-folded ran after the OOM kill" 'j("stamps.json")["steps_completed"][-4:] == ["stop","fold","start","readback-folded"] and "memory" not in j("stamps.json")["steps_completed"]'
expect_log "e: the folded read-back ran" "--readback-only"

# --- e2: a memory failure, then a failed folded read-back -------------------------
mapfile -t args < <(full_args "${TMP}/e2/out")
STUB_MEM_ravel_server=2GiB STUB_READBACK_ONLY_EXIT=1 run_case e2 "${args[@]}" --rss-band ravel-server:0:1073741824
expect_rc e2 70
check "e2: stamps name step readback-folded, memory in deferred_failures" 'j("stamps.json")["failed_step"] == "readback-folded" and j("stamps.json")["exit_code"] == 70 and j("stamps.json")["deferred_failures"] == ["memory"]'
expect_err "e2: message names both failures" "step readback-folded failed: metricsbench_ingest --readback-only exited 1: query series failed: 503; step memory had failed before it: "
expect_err "e2: the band named in the same message" "step memory had failed before it: --rss-band ravel-server:0:1073741824 above"

# --- e3: the diagnostic mode still ends at a memory failure at once ---------------
run_case e3 --profile history --bin-dir "${BIN}" --out-dir "${TMP}/e3/out" --anchor-ms "${ANCHOR}" \
  --diagnostic-prometheus-max-samples 1000 --rss-band prometheus:0:1
expect_rc e3 75
check "e3: stamps name step memory, nothing deferred" 'j("stamps.json")["failed_step"] == "memory" and j("stamps.json")["deferred_failures"] == [] and j("stamps.json")["steps_completed"][-1] == "falsification"'
expect_err "e3: message names the band" "--rss-band prometheus:0:1 above"
expect_no_log "e3: no folded step" "--readback-only"
if grep -qF "going on to the folded steps" "${ERR}"; then fail "e3: diagnostic deferred the memory failure"; else pass "e3: diagnostic did not defer the memory failure"; fi

# --- e4: a memory failure when the folded steps are skipped -----------------------
mapfile -t args < <(full_args "${TMP}/e4/out")
STUB_INGEST_READBACK_FAIL=victoriametrics STUB_INGEST_ROW_FAILURE=ravel STUB_MEM_ravel_server=2GiB run_case e4 "${args[@]}" \
  --rss-band ravel-server:0:1073741824
expect_rc e4 70
check "e4: stamps name ingest, memory in failed_after_ingest and deferred_failures, the four skipped" 'j("stamps.json")["failed_step"] == "ingest" and j("stamps.json")["failed_after_ingest"] == ["memory"] and j("stamps.json")["deferred_failures"] == ["memory"] and not {"stop","fold","start","readback-folded"} & set(j("stamps.json")["steps_completed"]) and j("stamps.json")["readback_folded"].startswith("skipped: the ravel row has a row_failure")'

# --- f: diagnostic -----------------------------------------------------------
run_case f --profile history --bin-dir "${BIN}" --out-dir "${TMP}/f/out" --anchor-ms "${ANCHOR}" \
  --diagnostic-prometheus-max-samples 1000
expect_rc f 0
expect_file f falsification.json
expect_file f memory-summary.json
expect_no_file f report.json
check "f: falsification records status, errorType, error, series count" 'j("falsification.json")["http_status"] == 422 and j("falsification.json")["errorType"] == "execution" and "too many samples" in j("falsification.json")["error"] and j("falsification.json")["result_series_count"] is None and j("falsification.json")["entry"] == "mb_long_range_7d_avg" and j("falsification.json")["query_max_samples"] == 1000'
check "f: queried at the newest sample" 'j("falsification.json")["time"] == "%d.000" % ((1760000010000 + 119*15000)//1000)'
check "f: stamps say diagnostic" 'j("stamps.json")["diagnostic"] is True and j("stamps.json")["status"] == "passed" and j("stamps.json")["prometheus_query_max_samples"] == 1000'
check "f: override sets --query.max-samples" '"--query.max-samples=1000" in j("prometheus-max-samples.override.yml")["services"]["prometheus"]["command"] and "--query.max-samples=50000000" not in j("prometheus-max-samples.override.yml")["services"]["prometheus"]["command"]'
expect_log "f: Prometheus started alone with the override" "prometheus-max-samples.override.yml up -d prometheus"
expect_log "f: ingest into Prometheus" "--prometheus-endpoint http://127.0.0.1:9090/api/v1/write"
expect_no_log "f: no other endpoint" "--ravel-endpoint"
expect_log "f: no in-process row" "--no-in-process-row"
expect_no_log "f: no memory store" "--store memory"
check "f: stamps say the in-process row is skipped" 'j("stamps.json")["in_process_row"] == "skipped"'
expect_no_log "f: no query run" "metricsbench_query"
expect_log "f: torn down" " down -v"
expect_no_log "f: no s3s-fs download" "s3s-fs-linux"
check "f: stamps say the object store does not apply" 'j("stamps.json")["object_store"].startswith("not applicable")'
check "f: no objects step, stamped not applicable" '"objects" not in j("stamps.json")["steps_completed"] and j("stamps.json")["ravel_objects"].startswith("not applicable")'
expect_no_log "f: Ravel's bucket not listed" "list-objects-v2"
expect_no_file f ravel-objects.json

# --- f2: diagnostic on a profile the entry is not declared for ---------------
run_case f2 --profile ci --bin-dir "${BIN}" --out-dir "${TMP}/f2/out" --anchor-ms "${ANCHOR}" \
  --diagnostic-prometheus-max-samples 1000
expect_rc f2 65
expect_err "f2: refusal says it falsifies nothing" "falsifies nothing"
expect_no_log "f2: nothing started" "compose -f"
expect_no_file f2 stamps.json

# --- g: --keep ---------------------------------------------------------------
mapfile -t args < <(full_args "${TMP}/g/out")
run_case g "${args[@]}" --keep --passes 2 --reps 1
expect_rc g 0
expect_log "g: --passes and --reps reach the query run" "--passes 2 --reps-per-pass 1"
check "g: stamps record passes and reps" 'j("stamps.json")["passes"] == "2" and j("stamps.json")["reps_per_pass"] == "1"'
expect_no_log "g: no down -v" " down -v"
check "g: stamps say kept" 'j("stamps.json")["teardown"] == "kept (--keep)"'

# --- h: usage and refusals ---------------------------------------------------
run_case h1 --profile ci --bogus
expect_rc "h unknown flag" 64
run_case h2 --profile ci --ravel-image "${IMAGE}" --ravel-source-commit "${COMMIT}" \
  --bin-dir "${TMP}/nowhere" --out-dir "${TMP}/h2/out"
expect_rc "h missing bin" 65
mapfile -t args < <(full_args "${TMP}/h3/out")
run_case h3 "${args[@]}" --anchor-ms 1760000010001
expect_rc "h off-grid anchor" 65
mkdir -p "${TMP}/h4/out"
echo '{}' >"${TMP}/h4/out/report.json"
mapfile -t args < <(full_args "${TMP}/h4/out")
run_case h4 "${args[@]}"
expect_rc "h out-dir holds a report" 65
mapfile -t args < <(full_args "${TMP}/h5/out")
STUB_LEFTOVER_VOLUME=metricsbench_s3s-data run_case h5 "${args[@]}"
expect_rc "h leftover volume" 65
expect_no_log "h leftover volume: nothing started" " up -d"

# --- i: qualify fails --------------------------------------------------------
mapfile -t args < <(full_args "${TMP}/i/out")
STUB_QUALIFY_FAIL=ravel-qualify run_case i "${args[@]}"
expect_rc i 70
check "i: stamps name step qualify" 'j("stamps.json")["failed_step"] == "qualify"'
expect_log "i: torn down" " down -v"

# --- j: no fold gauge --------------------------------------------------------
mapfile -t args < <(full_args "${TMP}/j/out")
STUB_NO_FOLD=1 run_case j "${args[@]}"
expect_rc j 0
check "j: fold stamped absent" 'j("stamps.json")["ravel_catalog_fold"] == "absent"'
expect_log "j: with no fold gauge the query step's records are labelled unfolded" "--pass-label unfolded --fold-state absent: no ravel_catalog_fold_last_success_timestamp_seconds"

# --- k: partial capture ------------------------------------------------------
mapfile -t args < <(full_args "${TMP}/k/out")
STUB_CAPTURE_EXIT=1 run_case k "${args[@]}"
expect_rc k 70
check "k: stamps name step capture" 'j("stamps.json")["failed_step"] == "capture"'
expect_no_log "k: no query run" "metricsbench_query"
expect_log "k: torn down" " down -v"

# --- l: a profile other than ci ----------------------------------------------
run_case l --profile history --ravel-image "${IMAGE}" --ravel-source-commit "${COMMIT}" \
  --bin-dir "${BIN}" --out-dir "${TMP}/l/out" --anchor-ms "${ANCHOR}"
expect_rc l 0
expect_log "l: ingest skips the in-process row" "--no-in-process-row"
expect_no_log "l: no memory store" "--store memory"
check "l: stamps say the in-process row is skipped" 'j("stamps.json")["in_process_row"] == "skipped"'

# --- m: ingest wall-time ceilings ----------------------------------------------
for triple in ci:600:30 cardinality:14400:900 history:72000:300 churn:18000:900; do
  name="${triple%%:*}"
  ceiling="${triple#*:}"
  readback="${ceiling#*:}"
  ceiling="${ceiling%%:*}"
  run_case "m-${name}" --profile "${name}" --ravel-image "${IMAGE}" \
    --ravel-source-commit "${COMMIT}" --bin-dir "${BIN}" --out-dir "${TMP}/m-${name}/out" \
    --anchor-ms "${ANCHOR}"
  expect_rc "m-${name}" 0
  expect_log "m-${name}: ingest gets the ${ceiling} s ceiling" "--max-ingest-secs ${ceiling} "
  expect_log "m-${name}: read-back gets the ${readback} s timeout" "--readback-timeout-secs ${readback} "
  expect_no_log "m-${name}: no shard count passed" "--http-shards"
  expect_no_log "m-${name}: no batch size passed" "--http-batch-size"
done
run_case m-diagnostic --profile history --bin-dir "${BIN}" --out-dir "${TMP}/m-diagnostic/out" \
  --anchor-ms "${ANCHOR}" --diagnostic-prometheus-max-samples 1000
expect_rc m-diagnostic 0
expect_log "m-diagnostic: the diagnostic ingest gets the history ceiling" "--max-ingest-secs 72000 "
expect_log "m-diagnostic: the diagnostic read-back gets the history timeout" "--readback-timeout-secs 300 "
# The defaults run.sh relies on by passing neither flag.
INGEST_SRC="${HERE}/../../../crates/ravel-bench/src/metrics_ingest.rs"
if grep -qF 'pub const DEFAULT_HTTP_SHARDS: usize = 50;' "${INGEST_SRC}"; then
  pass "m: the bin defaults to 50 shards"
else
  fail "m: DEFAULT_HTTP_SHARDS is not 50 in ${INGEST_SRC}"
fi
if grep -qF 'pub const DEFAULT_HTTP_BATCH_SIZE: usize = 2000;' "${INGEST_SRC}"; then
  pass "m: the bin defaults to 2000 points per request"
else
  fail "m: DEFAULT_HTTP_BATCH_SIZE is not 2000 in ${INGEST_SRC}"
fi

# --- n: s3s-fs fetch ------------------------------------------------------------
# seed_cache CASE ARCH BYTES: a cached s3s-fs binary for CASE's run.
seed_cache() {
  mkdir -p "${TMP}/$1/cache/${S3S_RELEASE}"
  printf '%s' "$3" >"${TMP}/$1/cache/${S3S_RELEASE}/s3s-fs-linux-$2"
  chmod 0755 "${TMP}/$1/cache/${S3S_RELEASE}/s3s-fs-linux-$2"
}

N1_BIN="${TMP}/n1/cache/${S3S_RELEASE}/s3s-fs-linux-x86_64"
seed_cache n1 x86_64 stub-s3s-fs-x86_64
mapfile -t args < <(full_args "${TMP}/n1/out")
run_case n1 "${args[@]}"
expect_rc "n1 cached match" 0
expect_no_log "n1 cached match: no download" "releases/download"
expect_log "n1 cached match: the cached binary was hashed" "sha256sum ${N1_BIN}"
check "n1 cached match: stamped from the cache with the pinned sha256" 'j("stamps.json")["object_store"]["source"] == "cache" and j("stamps.json")["object_store"]["sha256"] == "'"${S3S_SHA_X86_64}"'" and j("stamps.json")["object_store"]["path"] == "'"${N1_BIN}"'"'
expect_log "n1 cached match: compose up gets the cached path" "docker-env up S3S_FS_BIN=${N1_BIN}"

mapfile -t args < <(full_args "${TMP}/n2/out")
STUB_S3S_BYTES=tampered run_case n2 "${args[@]}"
expect_rc "n2 download mismatch" 65
expect_err "n2 download mismatch: refusal names the pinned sha256" "not the pinned ${S3S_SHA_X86_64}"
check "n2 download mismatch: stamps name step fetch-s3s-fs, exit 65" 'j("stamps.json")["failed_step"] == "fetch-s3s-fs" and j("stamps.json")["exit_code"] == 65 and j("stamps.json")["steps_completed"] == [] and j("stamps.json")["object_store"] is None'
expect_no_log "n2 download mismatch: nothing started" " up -d"
if [ -z "$(ls -A "${TMP}/n2/cache/${S3S_RELEASE}" 2>/dev/null)" ]; then
  pass "n2 download mismatch: nothing cached"
else
  fail "n2 download mismatch: the cache holds $(ls -A "${TMP}/n2/cache/${S3S_RELEASE}")"
fi

seed_cache n3 x86_64 tampered
mapfile -t args < <(full_args "${TMP}/n3/out")
run_case n3 "${args[@]}"
expect_rc "n3 cached mismatch" 65
expect_err "n3 cached mismatch: refusal names the cached file" "the cached ${TMP}/n3/cache/${S3S_RELEASE}/s3s-fs-linux-x86_64 has sha256"
check "n3 cached mismatch: stamps name step fetch-s3s-fs" 'j("stamps.json")["failed_step"] == "fetch-s3s-fs" and j("stamps.json")["exit_code"] == 65'
expect_no_log "n3 cached mismatch: no download" "releases/download"
expect_no_log "n3 cached mismatch: nothing started" " up -d"

mapfile -t args < <(full_args "${TMP}/n4/out")
STUB_ENGINE_ARCH=s390x run_case n4 "${args[@]}"
expect_rc "n4 unknown arch" 65
expect_err "n4 unknown arch: refusal names the engine arch and its source" "no s3s-fs release asset is pinned for engine arch 's390x' (from docker version (Server.Arch))"
expect_no_log "n4 unknown arch: no download" "releases/download"
expect_no_log "n4 unknown arch: nothing started" "compose -f"
expect_no_file n4 stamps.json

mapfile -t args < <(full_args "${TMP}/n5/out")
STUB_ENGINE_DOWN=1 STUB_ARCH=aarch64 run_case n5 "${args[@]}"
expect_rc "n5 aarch64" 0
expect_log "n5 aarch64: the aarch64 asset downloaded" "/releases/download/${S3S_RELEASE}/s3s-fs-linux-aarch64"
check "n5 aarch64: stamped with the aarch64 sha256" 'j("stamps.json")["object_store"]["arch"] == "aarch64" and j("stamps.json")["object_store"]["sha256"] == "'"${S3S_SHA_AARCH64}"'" and j("stamps.json")["host"]["arch"] == "aarch64"'
check "n5 aarch64: stamped as read from uname -m" 'j("stamps.json")["object_store"]["engine_arch"] == "aarch64" and j("stamps.json")["object_store"]["engine_arch_source"].startswith("uname -m")'
expect_log "n5 aarch64: provenance records the aarch64 sha256" "--config store_sha256=${S3S_SHA_AARCH64}"

mapfile -t args < <(full_args "${TMP}/n6/out")
STUB_S3S_CURL_EXIT=22 run_case n6 "${args[@]}"
expect_rc "n6 download fails" 70
check "n6 download fails: stamps name step fetch-s3s-fs" 'j("stamps.json")["failed_step"] == "fetch-s3s-fs" and j("stamps.json")["exit_code"] == 70'
expect_no_log "n6 download fails: nothing started" " up -d"

mapfile -t args < <(full_args "${TMP}/n7/out")
STUB_ENGINE_ARCH=arm64 STUB_ARCH=arm64 run_case n7 "${args[@]}"
expect_rc "n7 arm64 engine, arm64 host" 0
expect_log "n7 arm64 engine: the aarch64 asset downloaded" "/releases/download/${S3S_RELEASE}/s3s-fs-linux-aarch64"
check "n7 arm64 engine: stamped aarch64 from docker version" 'j("stamps.json")["object_store"]["arch"] == "aarch64" and j("stamps.json")["object_store"]["sha256"] == "'"${S3S_SHA_AARCH64}"'" and j("stamps.json")["object_store"]["engine_arch"] == "arm64" and j("stamps.json")["object_store"]["engine_arch_source"] == "docker version (Server.Arch)" and j("stamps.json")["host"]["arch"] == "arm64"'

mapfile -t args < <(full_args "${TMP}/n8/out")
STUB_ENGINE_ARCH=amd64 STUB_ARCH=aarch64 run_case n8 "${args[@]}"
expect_rc "n8 amd64 engine, aarch64 host" 0
expect_log "n8 amd64 engine: the x86_64 asset downloaded" "/releases/download/${S3S_RELEASE}/s3s-fs-linux-x86_64"
expect_no_log "n8 amd64 engine: no aarch64 asset" "s3s-fs-linux-aarch64"
check "n8 amd64 engine: stamped x86_64 with its sha256" 'j("stamps.json")["object_store"]["arch"] == "x86_64" and j("stamps.json")["object_store"]["sha256"] == "'"${S3S_SHA_X86_64}"'" and j("stamps.json")["object_store"]["engine_arch"] == "amd64"'

mapfile -t args < <(full_args "${TMP}/n9/out")
HASH_TOOLS=shasum run_case n9 "${args[@]}"
expect_rc "n9 shasum only" 0
expect_log "n9 shasum only: the download hashed with shasum -a 256" "shasum -a 256 ${TMP}/n9/cache/${S3S_RELEASE}/s3s-fs-linux-x86_64.download."
check "n9 shasum only: stamped with the pinned sha256" 'j("stamps.json")["object_store"]["sha256"] == "'"${S3S_SHA_X86_64}"'"'

mapfile -t args < <(full_args "${TMP}/n10/out")
HASH_TOOLS=shasum STUB_S3S_BYTES=tampered run_case n10 "${args[@]}"
expect_rc "n10 shasum only, download mismatch" 65
expect_log "n10 shasum only: the download hashed with shasum -a 256" "shasum -a 256 "
expect_err "n10 shasum only: refusal names the pinned sha256" "not the pinned ${S3S_SHA_X86_64}"
expect_no_log "n10 shasum only: nothing started" " up -d"

mapfile -t args < <(full_args "${TMP}/n11/out")
HASH_TOOLS=none run_case n11 "${args[@]}"
expect_rc "n11 no hash tool" 65
expect_err "n11 no hash tool: refusal names both tools" "neither sha256sum nor shasum is on PATH"
expect_no_log "n11 no hash tool: no download" "releases/download"
expect_no_log "n11 no hash tool: nothing started" "compose -f"
expect_no_file n11 stamps.json

# --- p: local-build image ------------------------------------------------------
LOCAL_REF="ravel-server:nightly-${COMMIT}"
LOCAL_ID="sha256:$(printf 'b%.0s' $(seq 64))"
OTHER_ID="sha256:$(printf 'c%.0s' $(seq 64))"
local_args() {
  printf '%s\n' --profile "${2:-ci}" --ravel-image "${LOCAL_REF}" --ravel-image-id "${LOCAL_ID}" \
    --ravel-source-commit "${COMMIT}" --bin-dir "${BIN}" --out-dir "$1" --anchor-ms "${ANCHOR}"
}
mapfile -t args < <(local_args "${TMP}/p1/out")
STUB_LOCAL_IMAGE_ID="${LOCAL_ID}" run_case p1 "${args[@]}"
expect_rc "p local build" 0
check "p local build: stamps say local-build with the Id, reference and source commit" 'j("stamps.json")["ravel_image"]["kind"] == "local-build" and j("stamps.json")["ravel_image"]["image_id"] == "'"${LOCAL_ID}"'" and j("stamps.json")["ravel_image"]["reference"] == "'"${LOCAL_REF}"'" and j("stamps.json")["ravel_source_commit"] == "'"${COMMIT}"'"'
check "p local build: image step resolved the same Id, no registry digest" 'j("stamps.json")["ravel_image"]["resolved"]["id_matches"] is True and j("stamps.json")["ravel_image"]["resolved"]["image_id"] == "'"${LOCAL_ID}"'" and j("stamps.json")["ravel_image"]["resolved"]["repo_digests"] == [] and "image" in j("stamps.json")["steps_completed"]'
expect_log "p local build: provenance says local-build" "--config ravel_image_kind=local-build"
expect_log "p local build: provenance carries the Id" "--config ravel_image_id=${LOCAL_ID}"
expect_log "p local build: compose brought up" "ravel.yml up -d"

mapfile -t args < <(local_args "${TMP}/p2/out")
STUB_LOCAL_IMAGE_ID="${OTHER_ID}" run_case p2 "${args[@]}"
expect_rc "p Id differs" 65
expect_err "p Id differs: refusal names the Id" "does not report Id ${LOCAL_ID}"
expect_no_log "p Id differs: nothing started" " up -d"
expect_no_file p2 stamps.json

mapfile -t args < <(local_args "${TMP}/p3/out" history)
STUB_LOCAL_IMAGE_ID="${LOCAL_ID}" run_case p3 "${args[@]}"
expect_rc "p local build on history" 65
expect_err "p local build on history: refusal says nightly only" "a local build is for the nightly only"
expect_no_log "p local build on history: nothing started" "compose -f"
expect_no_file p3 stamps.json

run_case p4 --profile ci --ravel-image "${IMAGE}" --ravel-image-id "${LOCAL_ID}" \
  --ravel-source-commit "${COMMIT}" --bin-dir "${BIN}" --out-dir "${TMP}/p4/out" --anchor-ms "${ANCHOR}"
expect_rc "p both forms" 64
expect_err "p both forms: message says not both" "not both"
expect_no_log "p both forms: nothing started" "compose -f"

run_case p5 --profile ci --ravel-source-commit "${COMMIT}" --bin-dir "${BIN}" \
  --out-dir "${TMP}/p5/out" --anchor-ms "${ANCHOR}"
expect_rc "p neither form" 64
expect_err "p neither form: message says an image is required" "a Ravel image is required"
expect_no_log "p neither form: nothing started" "compose -f"

run_case p6 --profile ci --ravel-image-id "${LOCAL_ID}" --ravel-source-commit "${COMMIT}" \
  --bin-dir "${BIN}" --out-dir "${TMP}/p6/out" --anchor-ms "${ANCHOR}"
expect_rc "p id without --ravel-image" 64
expect_no_log "p id without --ravel-image: nothing started" "compose -f"

# --- o: descriptor limits --------------------------------------------------------
# A service's block runs from its two-space key to the next key at two spaces
# or less; the four ulimits lines must appear in it, in order.
for pair in docker-compose.yml:prometheus docker-compose.yml:victoriametrics \
  docker-compose.yml:s3s docker-compose.yml:mimir ravel.yml:ravel-server; do
  file="${pair%%:*}"
  svc="${pair#*:}"
  if python3 -I - "${HERE}/../${file}" "${svc}" <<'PY'; then
import re, sys
path, svc = sys.argv[1], sys.argv[2]
lines = open(path).read().splitlines()
start = next((i for i, l in enumerate(lines) if l == "  " + svc + ":"), None)
if start is None:
    sys.exit(1)
block = []
for l in lines[start + 1:]:
    if re.match(r"^ {0,2}[A-Za-z0-9_.-]+:", l):
        break
    block.append(l)
want = ["    ulimits:", "      nofile:", "        soft: 524288", "        hard: 524288"]
sys.exit(0 if any(block[i:i + 4] == want for i in range(len(block))) else 1)
PY
    pass "o: ${svc} in ${file} carries nofile 524288 soft and hard"
  else
    fail "o: ${svc} in ${file} lacks ulimits nofile soft and hard 524288"
  fi
done

# --- o2: the Go comparators' memory limit (ADR-0927 amendment 2026-11-05) -----
# Same block rule as o: the service's environment mapping must carry
# GOMEMLIMIT: 7GiB, and nowhere in the block may GOGC be set.
for svc in prometheus victoriametrics mimir; do
  if python3 -I - "${HERE}/../docker-compose.yml" "${svc}" <<'PY'; then
import re, sys
path, svc = sys.argv[1], sys.argv[2]
lines = open(path).read().splitlines()
start = next((i for i, l in enumerate(lines) if l == "  " + svc + ":"), None)
if start is None:
    sys.exit(1)
block = []
for l in lines[start + 1:]:
    if re.match(r"^ {0,2}[A-Za-z0-9_.-]+:", l):
        break
    block.append(l)
env = next((i for i, l in enumerate(block) if l == "    environment:"), None)
if env is None:
    sys.exit(1)
entries = []
for l in block[env + 1:]:
    if not l.startswith("      ") or l.strip().startswith("#"):
        if l.strip().startswith("#"):
            continue
        break
    entries.append(l.strip())
ok = "GOMEMLIMIT: 7GiB" in entries and not any(e.startswith("GOGC") for e in entries)
sys.exit(0 if ok else 1)
PY
    pass "o2: ${svc} in docker-compose.yml carries GOMEMLIMIT 7GiB and no GOGC"
  else
    fail "o2: ${svc} in docker-compose.yml lacks environment GOMEMLIMIT: 7GiB, or sets GOGC"
  fi
done

# --- s: the real-S3 lane --------------------------------------------------------
mapfile -t args < <(full_args "${TMP}/s/out")
run_case s "${args[@]}" --real-s3-bucket-prefix mb-run1 --real-s3-region us-east-1
expect_rc s 0
expect_log "s: compose takes the real-S3 overlay" "real-s3.yml"
expect_log "s: compose up gets the prefix and region" "docker-env up S3_PREFIX=mb-run1 S3_REGION=us-east-1"
expect_log "s: provenance records real S3, billing requests" "--store-backend s3 --region us-east-1 --endpoint n/a --bills-requests"
expect_no_log "s: provenance does not name s3s-fs" "--store-backend s3s-fs"
expect_no_log "s: provenance carries no s3s-fs release" "store_release="
expect_no_log "s: nothing downloads s3s-fs" "s3s-fs-linux"
check "s: stamps name real S3 and every bucket" 'j("stamps.json")["store_kind"] == "s3" and j("stamps.json")["object_store"] == {"implementation": "s3", "region": "us-east-1", "credentials": "instance-role", "buckets": ["mb-run1-ravel", "mb-run1-mimir-blocks", "mb-run1-mimir-ruler", "mb-run1-mimir-alertmanager"]}'
check "s: fetch-s3s-fs did not run" '"fetch-s3s-fs" not in j("stamps.json")["steps_completed"] and "query" in j("stamps.json")["steps_completed"]'
# A full run leaves the bucket suffixes unset, so createbuckets checks all four
# buckets real-s3.yml names by default, and compose brings up the whole stack.
# An operator's stray METRICSBENCH_S3_BUCKET_SUFFIXES does not narrow it.
expect_log "s: createbuckets keeps its four-bucket default" "docker-env up S3_BUCKET_SUFFIXES=<unset>"
mapfile -t args < <(full_args "${TMP}/s9/out")
METRICSBENCH_S3_BUCKET_SUFFIXES=ravel run_case s9 "${args[@]}" --real-s3-bucket-prefix mb-run1 --real-s3-region us-east-1
expect_rc s9 0
expect_log "s9: a full run unsets a caller's bucket suffixes" "docker-env up S3_BUCKET_SUFFIXES=<unset>"
if [ "$(grep '^docker-compose-up -d' "${LOG}" | head -1)" = "docker-compose-up -d" ]; then
  pass "s9: the full real-S3 run brings up the whole stack, Mimir included"
else
  fail "s9: the first compose up is $(grep '^docker-compose-up ' "${LOG}" | head -1)"
fi
check "s9: the stamps list all four buckets and no ravel_only key" 'j("stamps.json")["object_store"]["buckets"] == ["mb-run1-ravel", "mb-run1-mimir-blocks", "mb-run1-mimir-ruler", "mb-run1-mimir-alertmanager"] and "ravel_only" not in j("stamps.json") and "comparability" not in j("stamps.json")'

# An engine arch with no s3s-fs asset does not matter when no asset is fetched.
mapfile -t args < <(full_args "${TMP}/s8/out")
STUB_ENGINE_ARCH=riscv64 run_case s8 "${args[@]}" --real-s3-bucket-prefix mb-run1 --real-s3-region us-east-1
expect_rc s8 0

# The default lane stays on s3s-fs and never reads the overlay.
mapfile -t args < <(full_args "${TMP}/s1/out")
run_case s1 "${args[@]}"
expect_rc s1 0
expect_no_log "s1: no real-S3 overlay by default" "real-s3.yml"
expect_no_log "s1: no billing flag by default" "--bills-requests"
expect_log "s1: no bucket prefix by default" "docker-env up S3_PREFIX=<unset> S3_REGION=<unset>"
check "s1: stamps say s3s-fs" 'j("stamps.json")["store_kind"] == "s3s-fs" and j("stamps.json")["object_store"]["implementation"] == "s3s-fs"'

mapfile -t args < <(full_args "${TMP}/s2/out")
run_case s2 "${args[@]}" --real-s3-bucket-prefix mb-run1
expect_rc s2 64
expect_err "s2: a prefix needs a region" "go together"
expect_err "s2: the usage it prints names both flags" "--real-s3-bucket-prefix PREFIX --real-s3-region REGION"

mapfile -t args < <(full_args "${TMP}/s3/out")
run_case s3 "${args[@]}" --real-s3-region us-east-1
expect_rc s3 64
expect_err "s3: a region needs a prefix" "go together"

mapfile -t args < <(full_args "${TMP}/s4/out")
run_case s4 "${args[@]}" --real-s3-bucket-prefix MB_Run --real-s3-region us-east-1
expect_rc s4 64
expect_err "s4: a prefix S3 cannot name is refused" "--real-s3-bucket-prefix takes"

mapfile -t args < <(full_args "${TMP}/s5/out")
run_case s5 "${args[@]}" --real-s3-bucket-prefix "$(printf 'a%.0s' {1..45})" --real-s3-region us-east-1
expect_rc s5 64
expect_err "s5: a prefix past 44 characters is refused" "at most 44 characters"

mapfile -t args < <(full_args "${TMP}/s6/out")
run_case s6 "${args[@]}" --real-s3-bucket-prefix mb-run1 --real-s3-region useast1
expect_rc s6 64
expect_err "s6: a malformed region is refused" "--real-s3-region takes"

run_case s7 --profile history --bin-dir "${BIN}" --out-dir "${TMP}/s7/out" --diagnostic-prometheus-max-samples 100000 \
  --real-s3-bucket-prefix mb-run1 --real-s3-region us-east-1
expect_rc s7 64
expect_err "s7: the falsification run takes no real-S3 flags" "takes no --real-s3 flags"

# --- t: real S3 with a local build -----------------------------------------------
STUB_LOCAL_IMAGE_ID="${LOCAL_ID}" run_case t --profile ci --ravel-image "${LOCAL_REF}" --ravel-image-id "${LOCAL_ID}" \
  --ravel-source-commit "${COMMIT}" --bin-dir "${BIN}" --out-dir "${TMP}/t/out" --anchor-ms "${ANCHOR}" \
  --real-s3-bucket-prefix mb-run1 --real-s3-region us-east-1
expect_rc t 65
expect_err "t: a local build is refused in the real-S3 lane" "a local build is never publishable"
expect_no_log "t: nothing started" "docker-env up"

# --- u: stop, fold, start and the folded read-back -------------------------------
# u reads case a's output; a's step list above pins stop, fold, start and
# readback-folded after memory, in that order.
OUT="${TMP}/a/out"
LOG="${TMP}/a/calls.log"
for f in fold.out readback-folded.json ravel-metrics-before-folded-readback.txt ravel-metrics-after-folded-readback.txt; do
  expect_file u "$f"
done
expect_log "u: the fold runs ravel-cli on the ravel-qualify service with the server's flags" "ravel.yml run --rm --no-deps -T ravel-qualify --store s3 --tenant-hash-unkeyed catalog fold --tenant metricsbench --shards 4 --signal metrics --writers-stopped"
if grep -A1 -xF '      - "--shards"' "${HERE}/../ravel.yml" | grep -qxF '      - "4"'; then
  pass "u: ravel.yml's server runs --shards 4, the count the fold names"
else
  fail "u: ravel.yml's ravel-server does not run --shards 4"
fi
if [ "$(grep -cE '^docker compose .* stop ravel-server$' "${LOG}")" -eq 1 ] &&
  [ "$(grep -cE '^docker compose .* (stop|start|restart) ' "${LOG}")" -eq 1 ]; then
  pass "u: only ravel-server is stopped, once, and nothing started or restarted by compose start/restart"
else
  fail "u: stop, start and restart calls in ${LOG}: $(grep -E ' (stop|start|restart) ' "${LOG}")"
fi
# The start step: every compose start or up after the fold is exactly the
# no-deps, no-recreate up of ravel-server, and no one-shot service ran again.
if python3 -I - "${LOG}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
fold = next(i for i, l in enumerate(lines) if "--tenant-hash-unkeyed catalog fold" in l)
after = lines[fold + 1:]
calls = [l for l in after if l.startswith(("docker-compose-up ", "docker-compose-start "))]
oneshots = [l for l in after if l.startswith("docker-oneshot ")
            or (l.startswith(("docker-compose-up ", "docker-compose-start "))
                and any(s in l.split() for s in ("createbuckets", "ravel-qualify")))]
sys.exit(0 if calls == ["docker-compose-up -d --no-deps --no-recreate ravel-server"] and not oneshots else 1)
PY
  pass "u: the start step ran exactly docker compose up -d --no-deps --no-recreate ravel-server"
else
  fail "u: compose start/up calls after the fold in ${LOG}: $(grep -E '^docker-(compose-up|compose-start|oneshot) ' "${LOG}")"
fi
expect_no_log "u: no one-shot service started after the fold" "docker-oneshot started"
expect_log "u: the fold ran while ravel-server was stopped" "docker-state fold ravel-server=stopped"
expect_log "u: the folded read-back reads the Ravel row of ingest.json" "metricsbench_ingest --readback-only --ingest-report ${OUT}/ingest.json --readback-system ravel --workload "
expect_log "u: the folded read-back uses the ingest step's workload, profile, anchor, URL and token env" "--profile ci --anchor-ms ${ANCHOR} --ravel-query-url http://127.0.0.1:4318 --ravel-bearer-token-env METRICSBENCH_RAVEL_TOKEN --readback-timeout-secs 30 --readback-settle-secs 60"
expect_log "u: the folded read-back records each query's cost from Ravel's /metrics" "--readback-settle-secs 60 --ravel-metrics-url http://127.0.0.1:4318/metrics"
expect_no_log "u: the ingest step passes no settle flag" "--max-ingest-secs 600 --readback-timeout-secs 30 --readback-settle-secs"
INGEST_BIN_SRC="${HERE}/../../../crates/ravel-bench/src/bin/metricsbench_ingest.rs"
if grep -A1 -F '#[arg(long, default_value_t = 60)]' "${INGEST_BIN_SRC}" | grep -qF 'readback_settle_secs: u64,'; then
  pass "u: 60 s is the bin's --readback-settle-secs default the ingest step runs with"
else
  fail "u: readback_settle_secs does not default to 60 in ${INGEST_BIN_SRC}"
fi
# The order of the calls themselves: the stop, the fold, the start and its
# readiness probe, then the scrape, read-back and scrape, all after the
# memory summary's inspect.
if python3 -I - "${LOG}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
def first(s, after=-1):
    return next(i for i, l in enumerate(lines) if i > after and s in l)
mem = max(i for i, l in enumerate(lines) if l.startswith("docker inspect id-"))
stop = first(" stop ravel-server")
fold = first("--tenant-hash-unkeyed catalog fold")
start = first("docker-compose-up -d --no-deps --no-recreate ravel-server")
ready = first("/api/v1/status/buildinfo", start)
before = first("/metrics", start)
rb = first("--readback-only")
after = first("/metrics", rb)
sys.exit(0 if mem < stop < fold < start < ready < before < rb < after else 1)
PY
  pass "u: calls ran memory, stop, fold, start, readiness, scrape, read-back, scrape"
else
  fail "u: calls out of order in ${LOG}"
fi
HOUR_NOW=$(($(date -u +%s) / 3600))
check "u: fold stamped with its report's figures" 'j("stamps.json")["ravel_catalog_fold_writers_stopped"]["entry_count"] == 420 and j("stamps.json")["ravel_catalog_fold_writers_stopped"]["buckets_folded"] == 2 and j("stamps.json")["ravel_catalog_fold_writers_stopped"]["no_op"] is False and j("stamps.json")["ravel_catalog_fold_writers_stopped"]["precondition"] == "met"'
check "u: fold stamped with sealed and watermark hours at the ingest end hour" 'abs(j("stamps.json")["ravel_catalog_fold_writers_stopped"]["seal_through_hour"] - '"${HOUR_NOW}"') <= 1 and j("stamps.json")["ravel_catalog_fold_writers_stopped"]["watermark_hour"] >= j("stamps.json")["ravel_catalog_fold_writers_stopped"]["ingest_end_hour"]'
check "u: stop and start stamped" 'j("stamps.json")["ravel_restart"] == "stopped: docker compose stop ravel-server before the fold; started: docker compose up -d --no-deps --no-recreate ravel-server after it, then ravel answered 200 on /api/v1/status/buildinfo"'
check "u: folded read-back stamped with exit, match, series query_ms, deltas and the catalog GET verdict" 'j("stamps.json")["readback_folded"] == {"exit_code": 0, "matches_expected": True, "error": None, "series_query_ms": 12, "store_get_calls_delta": 100, "commit_record_cache_entries_delta": 3, "fetch_cache_misses_delta": 95, "catalog_get_delta": 5, "data_objects_listed": 300, "data_objects_flushed": 200, "folded_catalog_get_max_fraction": "0.05", "folded_catalog_get_floor": 64, "folded_catalog_get_limit": 79, "catalog_get_verdict": "within"}'
check "u: data_objects_listed is ravel-objects.json's data count, the limit 64 + 0.05 x 300 = 79" 'j("stamps.json")["readback_folded"]["data_objects_listed"] == j("ravel-objects.json")["data"]["count"] == 300 and j("stamps.json")["readback_folded"]["folded_catalog_get_limit"] == 79'
check "u: data_objects_flushed sums the five disjoint metrics reasons only" 'j("stamps.json")["readback_folded"]["data_objects_flushed"] == 40 + 100 + 20 + 30 + 10'
check "u: readback-folded.json is the bin's report" 'j("readback-folded.json")["system"] == "ravel"'

# u1: a fold that sealed nothing.
mapfile -t args < <(full_args "${TMP}/u1/out")
STUB_FOLD_SEAL=None run_case u1 "${args[@]}"
expect_rc u1 70
expect_err "u1: message names step fold" "step fold failed: fold sealed nothing: seal_through_hour=None"
check "u1: stamps name step fold, fold stamped failed" 'j("stamps.json")["failed_step"] == "fold" and j("stamps.json")["ravel_catalog_fold_writers_stopped"]["precondition"].startswith("fold sealed nothing")'
check "u1: stop done, start not, the server stamped stopped and not started again" 'j("stamps.json")["steps_completed"][-2:] == ["memory","stop"] and j("stamps.json")["ravel_restart"] == "stopped: docker compose stop ravel-server before the fold; not started again"'
expect_log "u1: the fold ran while ravel-server was stopped" "docker-state fold ravel-server=stopped"
expect_no_log "u1: no start" "up -d --no-deps --no-recreate ravel-server"
expect_no_log "u1: no compose start" "docker-compose-start "
expect_no_log "u1: no folded read-back" "--readback-only"

# u2: a fold whose watermark is before the hour ingest ended in.
mapfile -t args < <(full_args "${TMP}/u2/out")
STUB_FOLD_WATERMARK_LAG=2 run_case u2 "${args[@]}"
expect_rc u2 70
expect_err "u2: message names step fold and the watermark" "step fold failed: watermark_hour=Some("
check "u2: stamps name step fold, watermark before the ingest end hour" 'j("stamps.json")["failed_step"] == "fold" and j("stamps.json")["ravel_catalog_fold_writers_stopped"]["watermark_hour"] < j("stamps.json")["ravel_catalog_fold_writers_stopped"]["ingest_end_hour"]'
expect_no_log "u2: no start" "up -d --no-deps --no-recreate ravel-server"
expect_no_log "u2: no compose start" "docker-compose-start "

# u2a: docker compose stop fails: no fold, no start.
mapfile -t args < <(full_args "${TMP}/u2a/out")
STUB_STOP_EXIT=1 run_case u2a "${args[@]}"
expect_rc u2a 70
expect_err "u2a: message names step stop" "step stop failed: docker compose stop ravel-server exited 1"
check "u2a: stamps name step stop, the failed stop stamped" 'j("stamps.json")["failed_step"] == "stop" and j("stamps.json")["ravel_restart"] == "not stopped: docker compose stop ravel-server exited 1; no fold ran" and j("stamps.json")["steps_completed"][-1] == "memory"'
expect_no_log "u2a: no fold" "--tenant-hash-unkeyed catalog fold"

# u2b: starting ravel-server fails after the fold: no read-back.
mapfile -t args < <(full_args "${TMP}/u2b/out")
STUB_START_EXIT=1 run_case u2b "${args[@]}"
expect_rc u2b 70
expect_err "u2b: message names step start" "step start failed: docker compose up -d --no-deps --no-recreate ravel-server exited 1"
check "u2b: stamps name step start after stop and fold, the failed start stamped" 'j("stamps.json")["failed_step"] == "start" and j("stamps.json")["steps_completed"][-3:] == ["memory","stop","fold"] and j("stamps.json")["ravel_restart"] == "stopped: docker compose stop ravel-server before the fold; docker compose up -d --no-deps --no-recreate ravel-server after it exited 1"'
expect_no_log "u2b: no folded read-back" "--readback-only"

# u3: the folded read-back fails.
mapfile -t args < <(full_args "${TMP}/u3/out")
STUB_READBACK_ONLY_EXIT=1 run_case u3 "${args[@]}"
expect_rc u3 70
expect_err "u3: message names step readback-folded and the error" "step readback-folded failed: metricsbench_ingest --readback-only exited 1: query series failed: 503"
check "u3: stamps name step readback-folded, exit 1 and the error stamped" 'j("stamps.json")["failed_step"] == "readback-folded" and j("stamps.json")["readback_folded"]["exit_code"] == 1 and j("stamps.json")["readback_folded"]["error"] == "query series failed: 503" and "start" in j("stamps.json")["steps_completed"]'
expect_file u3 ravel-metrics-after-folded-readback.txt

# u4: the scrape after the folded read-back fails (scrape 1 is fold-state's,
# scrape 2 the one after the query step).
mapfile -t args < <(full_args "${TMP}/u4/out")
STUB_METRICS_DOWN_FROM=4 run_case u4 "${args[@]}"
expect_rc u4 70
expect_err "u4: message names step readback-folded and the scrape" "step readback-folded failed: the after scrape"
check "u4: no delta without the second scrape" 'j("stamps.json")["failed_step"] == "readback-folded" and j("stamps.json")["readback_folded"]["store_get_calls_delta"] is None'

# u5: Ravel's own read-back failed at ingest: the four steps still run.
mapfile -t args < <(full_args "${TMP}/u5/out")
STUB_INGEST_READBACK_FAIL=ravel run_case u5 "${args[@]}"
expect_rc u5 70
check "u5: stamps name ingest, the four steps done after memory" 'j("stamps.json")["failed_step"] == "ingest" and j("stamps.json")["steps_completed"][-5:] == ["memory","stop","fold","start","readback-folded"] and j("stamps.json")["failed_after_ingest"] == []'
check "u5: the folded read-back matched" 'j("stamps.json")["readback_folded"]["matches_expected"] is True'
expect_err "u5: message names step ingest" "step ingest failed: metricsbench_ingest exited 1: ravel: read-back failed"

# u6: the same, and the folded read-back fails too: listed after ingest.
mapfile -t args < <(full_args "${TMP}/u6/out")
STUB_INGEST_READBACK_FAIL=ravel STUB_READBACK_ONLY_EXIT=1 run_case u6 "${args[@]}"
expect_rc u6 70
check "u6: stamps name ingest, readback-folded failed after it" 'j("stamps.json")["failed_step"] == "ingest" and j("stamps.json")["failed_after_ingest"] == ["readback-folded"]'

# u7: the Ravel row has a row_failure: the four steps are skipped and say why.
mapfile -t args < <(full_args "${TMP}/u7/out")
STUB_INGEST_READBACK_FAIL=victoriametrics STUB_INGEST_ROW_FAILURE=ravel run_case u7 "${args[@]}"
expect_rc u7 70
check "u7: stamps name ingest, no stop, fold, start or readback-folded" 'j("stamps.json")["failed_step"] == "ingest" and not {"stop","fold","start","readback-folded"} & set(j("stamps.json")["steps_completed"]) and "memory" in j("stamps.json")["steps_completed"]'
check "u7: each of the three stamps skipped for the row_failure" 'all(j("stamps.json")[k].startswith("skipped: the ravel row has a row_failure") for k in ("ravel_catalog_fold_writers_stopped","ravel_restart","readback_folded"))'
expect_no_log "u7: no fold" "--tenant-hash-unkeyed catalog fold"
expect_no_log "u7: no folded read-back" "--readback-only"

# u8: the Ravel row stalled: skipped the same way.
mapfile -t args < <(full_args "${TMP}/u8/out")
STUB_INGEST_STALL=ravel run_case u8 "${args[@]}"
expect_rc u8 70
check "u8: each of the three stamps skipped for the stall" 'all(j("stamps.json")[k].startswith("skipped: the ravel row stalled") for k in ("ravel_catalog_fold_writers_stopped","ravel_restart","readback_folded"))'
expect_no_log "u8: no fold" "--tenant-hash-unkeyed catalog fold"

# u9: the diagnostic mode (case f) runs none of them.
OUT="${TMP}/f/out"
LOG="${TMP}/f/calls.log"
check "u9: diagnostic stamps the three not applicable" 'all(j("stamps.json")[k] == "not applicable: diagnostic run starts no Ravel" for k in ("ravel_catalog_fold_writers_stopped","ravel_restart","readback_folded")) and not {"stop","fold","start","readback-folded"} & set(j("stamps.json")["steps_completed"])'
expect_no_log "u9: diagnostic runs no fold" "catalog fold"
check "u9: diagnostic stamps key_index_leaves_flag not applicable and probes nothing" 'j("stamps.json")["key_index_leaves_flag"] == "not applicable: diagnostic run starts no Ravel and runs no fold"'
expect_no_log "u9: diagnostic runs no help probe" "docker run --rm --network none"
expect_no_log "u9: diagnostic stops nothing" "stop ravel-server"
expect_no_log "u9: diagnostic starts no ravel-server" "up -d --no-deps --no-recreate ravel-server"
expect_no_log "u9: diagnostic runs no compose start" "docker-compose-start "
expect_no_log "u9: diagnostic runs no folded read-back" "--readback-only"

# u10: the real-S3 lane (case s) folds through the same service, with its overlay.
LOG="${TMP}/s/calls.log"
expect_log "u10: the real-S3 fold runs on ravel-qualify with real-s3.yml" "real-s3.yml run --rm --no-deps -T ravel-qualify --store s3 --tenant-hash-unkeyed catalog fold"

# u11: many store GETs, nearly all fetch-cache misses: 2000 GETs less 1995
# misses leaves 5 catalog GETs against 0.05 x 300 listed data objects, a pass.
mapfile -t args < <(full_args "${TMP}/u11/out")
STUB_GETS_PER_SCRAPE=2000 STUB_FETCH_MISSES_PER_SCRAPE=1995 run_case u11 "${args[@]}"
expect_rc u11 0
check "u11: catalog_get_delta is the GET delta less the fetch misses, within the fraction" 'j("stamps.json")["readback_folded"]["store_get_calls_delta"] == 2000 and j("stamps.json")["readback_folded"]["catalog_get_delta"] == 5 and j("stamps.json")["readback_folded"]["data_objects_listed"] == 300 and j("stamps.json")["readback_folded"]["catalog_get_verdict"] == "within" and "readback-folded" in j("stamps.json")["steps_completed"]'

# u12: about one catalog GET per data object (2200 less 2000 = 200 against
# 200 listed objects), as an unfolded read resolves commit records: a breach
# of 64 + 0.05 x 200 = 74. The flush counters sum to 20 here, so a limit
# taken from them (64 + 0.05 x 20 = 65, at or above 20) would pass this read
# as not discriminating.
mapfile -t args < <(full_args "${TMP}/u12/out")
STUB_LIST_DATA=200 STUB_FLUSH_PAIRS="size:4 age:10 age_adaptive:2 age_floor:3 arrival:1" \
  STUB_GETS_PER_SCRAPE=2200 STUB_FETCH_MISSES_PER_SCRAPE=2000 run_case u12 "${args[@]}"
expect_rc u12 70
expect_err "u12: message names step readback-folded and the breach" "step readback-folded failed: folded read-back catalog GETs: breach: catalog_get_delta 200 exceeds 64 + 0.05 x data_objects_listed 200 = 74"
check "u12: stamps name readback-folded and keep the figures and the verdict" 'j("stamps.json")["failed_step"] == "readback-folded" and j("stamps.json")["readback_folded"]["catalog_get_delta"] == 200 and j("stamps.json")["readback_folded"]["data_objects_listed"] == 200 and j("stamps.json")["readback_folded"]["data_objects_flushed"] == 20 and j("stamps.json")["readback_folded"]["catalog_get_verdict"].startswith("breach:") and "readback-folded" not in j("stamps.json")["steps_completed"]'

# u13: a breach after a failed ingest verification: listed after ingest.
mapfile -t args < <(full_args "${TMP}/u13/out")
STUB_INGEST_READBACK_FAIL=ravel STUB_GETS_PER_SCRAPE=2200 STUB_FETCH_MISSES_PER_SCRAPE=2000 run_case u13 "${args[@]}"
expect_rc u13 70
check "u13: stamps name ingest, readback-folded failed after it with its figures" 'j("stamps.json")["failed_step"] == "ingest" and j("stamps.json")["failed_after_ingest"] == ["readback-folded"] and j("stamps.json")["readback_folded"]["catalog_get_delta"] == 200 and j("stamps.json")["readback_folded"]["catalog_get_verdict"].startswith("breach:")'

# u14: no fetch-miss counter in the scrapes: could not measure, a failure.
mapfile -t args < <(full_args "${TMP}/u14/out")
STUB_NO_FETCH_MISSES=1 run_case u14 "${args[@]}"
expect_rc u14 70
expect_err "u14: message names step readback-folded and the absent counter" 'step readback-folded failed: folded read-back catalog GETs: could not measure: no ravel_cache_misses_total{cache="fetch"} delta'
check "u14: catalog_get_delta null, both object counts still stamped" 'j("stamps.json")["failed_step"] == "readback-folded" and j("stamps.json")["readback_folded"]["catalog_get_delta"] is None and j("stamps.json")["readback_folded"]["data_objects_listed"] == 300 and j("stamps.json")["readback_folded"]["data_objects_flushed"] == 200 and j("stamps.json")["readback_folded"]["catalog_get_verdict"].startswith("could not measure")'

# u15: no metrics flush counters in the at-query scrape: the cross-check is
# stamped null and the check, which does not use it, still passes.
mapfile -t args < <(full_args "${TMP}/u15/out")
STUB_NO_FLUSH_COUNTERS=1 run_case u15 "${args[@]}"
expect_rc u15 0
check "u15: data_objects_flushed null, the verdict from the listed count" 'j("stamps.json")["readback_folded"]["data_objects_flushed"] is None and j("stamps.json")["readback_folded"]["data_objects_listed"] == 300 and j("stamps.json")["readback_folded"]["catalog_get_delta"] == 5 and j("stamps.json")["readback_folded"]["catalog_get_verdict"] == "within"'

# u15a: ravel-objects.json gone by the read-back: could not measure, a failure.
mapfile -t args < <(full_args "${TMP}/u15a/out")
STUB_OBJECTS_DOC_AT="${TMP}/u15a/out/ravel-objects.json" run_case u15a "${args[@]}"
expect_rc u15a 70
expect_err "u15a: message names step readback-folded and the unreadable listing" "step readback-folded failed: folded read-back catalog GETs: could not measure: ravel-objects.json could not be read (FileNotFoundError)"
check "u15a: data_objects_listed null, no limit, the cross-check still stamped" 'j("stamps.json")["failed_step"] == "readback-folded" and j("stamps.json")["readback_folded"]["data_objects_listed"] is None and j("stamps.json")["readback_folded"]["folded_catalog_get_limit"] is None and j("stamps.json")["readback_folded"]["data_objects_flushed"] == 200'

# u15b: ravel-objects.json without data.count: could not measure, a failure.
mapfile -t args < <(full_args "${TMP}/u15b/out")
STUB_OBJECTS_DOC_AT="${TMP}/u15b/out/ravel-objects.json" STUB_OBJECTS_DOC='{"data": {"bytes": 1}}' \
  run_case u15b "${args[@]}"
expect_rc u15b 70
expect_err "u15b: message names step readback-folded and the missing count" "step readback-folded failed: folded read-back catalog GETs: could not measure: no data.count in ravel-objects.json"
check "u15b: data_objects_listed null" 'j("stamps.json")["failed_step"] == "readback-folded" and j("stamps.json")["readback_folded"]["data_objects_listed"] is None'

# u16: a looser fraction is passed through and stamped; with u13's figures
# its limit 64 + 1 x 300 = 364 is above the 300 objects: not discriminating.
mapfile -t args < <(full_args "${TMP}/u16/out")
STUB_GETS_PER_SCRAPE=2200 STUB_FETCH_MISSES_PER_SCRAPE=2000 run_case u16 "${args[@]}" --folded-catalog-get-max-fraction 1
expect_rc u16 0
check "u16: the fraction stamped as given, limit 364 not discriminating against 300 objects" 'j("stamps.json")["readback_folded"]["folded_catalog_get_max_fraction"] == "1" and j("stamps.json")["readback_folded"]["folded_catalog_get_limit"] == 364 and j("stamps.json")["readback_folded"]["catalog_get_verdict"].startswith("not discriminating: limit 364 is at or above the 300 data objects listed")'

# u17-u19: a malformed or out-of-range fraction is a usage error.
for bad in u17:abc u18:1.5 u19:-0.1; do
  name="${bad%%:*}"
  mapfile -t args < <(full_args "${TMP}/${name}/out")
  run_case "${name}" "${args[@]}" --folded-catalog-get-max-fraction "${bad#*:}"
  expect_rc "${name}" 64
  expect_err "${name}: message names the flag and the value" "--folded-catalog-get-max-fraction takes a decimal from 0 to 1, got '${bad#*:}'"
  expect_no_log "${name}: nothing started" "compose"
done

# u20: a ci-sized run, 20 listed data objects. 35 catalog GETs exceed
# 0.05 x 20 and even the 20 objects, but the limit 64 + 0.05 x 20 = 65 is
# above 20: not discriminating, a pass. The flush counters say 200 here, which
# would make the limit 74 and the verdict within.
mapfile -t args < <(full_args "${TMP}/u20/out")
STUB_LIST_DATA=20 STUB_GETS_PER_SCRAPE=130 run_case u20 "${args[@]}"
expect_rc u20 0
check "u20: the floor default 64 and the limit 65 stamped against 20 listed data objects" 'j("stamps.json")["readback_folded"]["folded_catalog_get_floor"] == 64 and j("stamps.json")["readback_folded"]["folded_catalog_get_limit"] == 65 and j("stamps.json")["readback_folded"]["data_objects_listed"] == 20 and j("stamps.json")["readback_folded"]["data_objects_flushed"] == 200 and j("stamps.json")["readback_folded"]["catalog_get_delta"] == 35'
check "u20: verdict not discriminating, readback-folded done" 'j("stamps.json")["readback_folded"]["catalog_get_verdict"] == "not discriminating: limit 65 is at or above the 20 data objects listed, so a folded and an unfolded read cannot be told apart at this profile" and "readback-folded" in j("stamps.json")["steps_completed"] and j("stamps.json")["failed_step"] is None'

# u21, u22: a cardinality-sized run, 15,248 listed data objects, limit
# 64 + 0.05 x 15248 = 826.4: 826 catalog GETs are within, 827 a breach. The
# flush counters stay at 200, which would put the limit at 74.
mapfile -t args < <(full_args "${TMP}/u21/out")
STUB_LIST_DATA=15248 STUB_GETS_PER_SCRAPE=2826 STUB_FETCH_MISSES_PER_SCRAPE=2000 run_case u21 "${args[@]}"
expect_rc u21 0
check "u21: 826 catalog GETs within the limit 826.4 for 15248 listed data objects" 'j("stamps.json")["readback_folded"]["data_objects_listed"] == 15248 and j("stamps.json")["readback_folded"]["catalog_get_delta"] == 826 and j("stamps.json")["readback_folded"]["folded_catalog_get_limit"] == 826.4 and j("stamps.json")["readback_folded"]["catalog_get_verdict"] == "within" and "readback-folded" in j("stamps.json")["steps_completed"]'
mapfile -t args < <(full_args "${TMP}/u22/out")
STUB_LIST_DATA=15248 STUB_GETS_PER_SCRAPE=2827 STUB_FETCH_MISSES_PER_SCRAPE=2000 run_case u22 "${args[@]}"
expect_rc u22 70
expect_err "u22: message names the breach with floor, fraction and limit" "step readback-folded failed: folded read-back catalog GETs: breach: catalog_get_delta 827 exceeds 64 + 0.05 x data_objects_listed 15248 = 826.4"
check "u22: stamps name readback-folded with the breach" 'j("stamps.json")["failed_step"] == "readback-folded" and j("stamps.json")["readback_folded"]["catalog_get_delta"] == 827 and j("stamps.json")["readback_folded"]["catalog_get_verdict"].startswith("breach:")'

# u23: the floor is passed through and stamped: floor 0 on case u's figures
# gives the limit 0.05 x 300 = 15, and 5 catalog GETs are within it.
mapfile -t args < <(full_args "${TMP}/u23/out")
run_case u23 "${args[@]}" --folded-catalog-get-floor 0
expect_rc u23 0
check "u23: floor 0 and limit 15 stamped, within" 'j("stamps.json")["readback_folded"]["folded_catalog_get_floor"] == 0 and j("stamps.json")["readback_folded"]["folded_catalog_get_limit"] == 15 and j("stamps.json")["readback_folded"]["catalog_get_verdict"] == "within"'

# u24-u27: a floor that is not a whole number is a usage error.
for bad in u24:abc u25:-1 u26:1.5 u27:; do
  name="${bad%%:*}"
  mapfile -t args < <(full_args "${TMP}/${name}/out")
  run_case "${name}" "${args[@]}" --folded-catalog-get-floor "${bad#*:}"
  expect_rc "${name}" 64
  expect_err "${name}: message names the flag and the value" "--folded-catalog-get-floor takes a whole number, got '${bad#*:}'"
  expect_no_log "${name}: nothing started" "compose"
done
# --- v: Ravel's objects -------------------------------------------------------------
# Three data objects, three commit records, two qualify probes and four other
# keys, two of those under m/: 12 keys, 8 under t/*/m/. A band of 3:3 holds
# only the data count; 8:12 holds the m/ count and the total but not it.
V_LISTING="${TMP}/v-listing.json"
cat >"${V_LISTING}" <<'JSON'
{"Contents": [
  {"Key": "t/h1/m/l0/0001.rseg", "Size": 1000},
  {"Key": "t/h1/m/l0/0002.rseg", "Size": 2000},
  {"Key": "t/h2/m/l0/0003.rseg", "Size": 3000},
  {"Key": "t/h1/m/c/0001", "Size": 10},
  {"Key": "t/h1/m/c/0002", "Size": 20},
  {"Key": "t/h2/m/c/0003", "Size": 30},
  {"Key": "sys/qualify/run-1/probe-a", "Size": 1},
  {"Key": "sys/qualify/run-1/probe-b", "Size": 2},
  {"Key": "t/h1/catalog/manifest-1", "Size": 300},
  {"Key": "t/h1/m/admission", "Size": 40},
  {"Key": "t/h1/m/prov", "Size": 50},
  {"Key": "sys/tenancy", "Size": 60}
]}
JSON
V_SPLIT='j("ravel-objects.json")["data"] == {"count": 3, "bytes": 6000} and j("ravel-objects.json")["commit"] == {"count": 3, "bytes": 60} and j("ravel-objects.json")["qualify"] == {"count": 2, "bytes": 3} and j("ravel-objects.json")["other"] == {"count": 4, "bytes": 450} and j("ravel-objects.json")["total"] == {"count": 12, "bytes": 6513}'

mapfile -t args < <(full_args "${TMP}/v/out")
STUB_LISTING="${V_LISTING}" run_case v "${args[@]}"
expect_rc v 0
expect_file v ravel-objects.json
expect_file v ravel-objects-listing.json
check "v: every kind split, total is the sum" "${V_SPLIT}"
check "v: the same figures stamped" 'j("stamps.json")["ravel_objects"] == j("ravel-objects.json") and j("stamps.json")["ravel_objects"]["bucket"] == "ravel-metricsbench"'
check "v: no band, stamped as not set" 'j("ravel-objects.json")["band"].startswith("not set")'
expect_err "v: message says no band was set" "no --ravel-objects-band set, counts stamped only"
expect_log "v: the portable stack lists ravel-metricsbench through s3s" "run --rm --no-deps -T --entrypoint aws createbuckets --endpoint-url http://s3s:9000 s3api list-objects-v2 --output json --bucket ravel-metricsbench"
check "v: objects runs between mimir-readiness and capture" 'j("stamps.json")["steps_completed"][7:10] == ["mimir-readiness","objects","capture"]'

mapfile -t args < <(full_args "${TMP}/v1/out")
STUB_LISTING="${V_LISTING}" run_case v1 "${args[@]}" --ravel-objects-band 3:3
expect_rc "v1 band holds the data count" 0
check "v1: band verdict ok on the data count" 'j("ravel-objects.json")["band"] == {"min": 3, "max": 3, "counts": "data", "verdict": "ok"}'

mapfile -t args < <(full_args "${TMP}/v2/out")
STUB_LISTING="${V_LISTING}" run_case v2 "${args[@]}" --ravel-objects-band 8:12
expect_rc "v2 band excludes the data count" 70
expect_err "v2: message names step objects and the count" "step objects failed: data 3 (6000 B)"
expect_err "v2: message says below the band" "data count 3 below --ravel-objects-band 8:12"
check "v2: stamps name step objects, figures still stamped" 'j("stamps.json")["failed_step"] == "objects" and j("stamps.json")["ravel_objects"]["band"]["verdict"] == "below" and j("stamps.json")["ravel_objects"]["data"]["count"] == 3'
expect_no_log "v2: capture not run" "capture --out"
expect_log "v2: torn down" " down -v"

for bad in 3 a:b 3:2 -1:4 3:4:5; do
  mapfile -t args < <(full_args "${TMP}/v3-${bad//:/_}/out")
  run_case "v3-${bad//:/_}" "${args[@]}" --ravel-objects-band "${bad}"
  expect_rc "v3 band '${bad}'" 64
  expect_no_log "v3 band '${bad}': nothing started" "compose -f"
done

run_case v4 --profile history --bin-dir "${BIN}" --out-dir "${TMP}/v4/out" --anchor-ms "${ANCHOR}" \
  --diagnostic-prometheus-max-samples 1000 --ravel-objects-band 1:2
expect_rc "v4 band in the diagnostic mode" 64

# A failed ingest verification: the step still runs; a band it fails is
# listed after ingest and the run ends there naming ingest.
mapfile -t args < <(full_args "${TMP}/v5/out")
STUB_LISTING="${V_LISTING}" STUB_INGEST_READBACK_FAIL=mimir run_case v5 "${args[@]}" --ravel-objects-band 8:12
expect_rc "v5 failed ingest, band excludes" 70
check "v5: ingest named, objects failed after it" 'j("stamps.json")["failed_step"] == "ingest" and j("stamps.json")["failed_after_ingest"] == ["objects"]'
expect_no_log "v5: capture not run" "capture --out"

mapfile -t args < <(full_args "${TMP}/v6/out")
STUB_LIST_EXIT=254 run_case v6 "${args[@]}"
expect_rc "v6 listing fails" 70
check "v6: stamps name step objects" 'j("stamps.json")["failed_step"] == "objects" and j("stamps.json")["ravel_objects"] is None'

printf '%s\n' '{"Contents": [{"Key": "t/h1/m/l0/a.rseg", "Size": 1}], "NextToken": "abc"}' >"${TMP}/v7-listing.json"
mapfile -t args < <(full_args "${TMP}/v7/out")
STUB_LISTING="${TMP}/v7-listing.json" run_case v7 "${args[@]}"
expect_rc "v7 truncated listing" 70
expect_err "v7: message says truncated" "the listing is truncated"

mapfile -t args < <(full_args "${TMP}/v8/out")
STUB_LISTING="${V_LISTING}" run_case v8 "${args[@]}" --real-s3-bucket-prefix mb-run1 --real-s3-region us-east-1
expect_rc "v8 real-S3 lane" 0
expect_log "v8: the real-S3 lane lists PREFIX-ravel" "run --rm --no-deps -T --entrypoint aws createbuckets s3api list-objects-v2 --output json --bucket mb-run1-ravel"
expect_no_log "v8: no endpoint override" "--endpoint-url"
check "v8: stamped bucket mb-run1-ravel" 'j("stamps.json")["ravel_objects"]["bucket"] == "mb-run1-ravel"'

# --- w: the scrapes around the query step --------------------------------------
OUT="${TMP}/a/out"
LOG="${TMP}/a/calls.log"
for f in ravel-metrics-at-query.txt mimir-metrics-at-query.txt ravel-metrics-after-query.txt mimir-metrics-after-query.txt; do
  expect_file w "$f"
done
check "w: query_scrapes stamps ok for all four" 'j("stamps.json")["query_scrapes"] == {"ravel_before": "ok", "mimir_before": "ok", "ravel_after": "ok", "mimir_after": "ok"}'
if python3 -I - "${LOG}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
def idx(s):
    return [i for i, l in enumerate(lines) if l.startswith("curl ") and s in l]
ravel, mimir = idx("127.0.0.1:4318/metrics"), idx("127.0.0.1:9009/metrics")
query = next(i for i, l in enumerate(lines) if l.startswith("metricsbench_query --"))
validate = next(i for i, l in enumerate(lines) if l.startswith("metricsbench_report validate"))
stop = next(i for i, l in enumerate(lines) if " stop ravel-server" in l)
ok = (len(mimir) == 2 and len(ravel) == 4
      and ravel[0] < query and mimir[0] < query
      and query < ravel[1] < validate and query < mimir[1] < validate and validate < stop)
sys.exit(0 if ok else 1)
PY
  pass "w: before pair ahead of the query run, after pair after it and ahead of validate and stop"
else
  fail "w: scrapes around the query step out of order in ${LOG}"
fi

for mode in "refused:1:failed: curl exit 7" "503:2:failed: HTTP 503" "empty:3:failed: empty body"; do
  how="${mode%%:*}"
  rest="${mode#*:}"
  n="w${rest%%:*}"
  reason="${rest#*:}"
  mapfile -t args < <(full_args "${TMP}/${n}/out")
  STUB_MIMIR_METRICS="${how}" run_case "${n}" "${args[@]}"
  expect_rc "${n} Mimir scrape ${how}" 0
  check "${n}: both Mimir scrapes stamped ${reason}, Ravel's ok, the run passed" 'j("stamps.json")["query_scrapes"] == {"ravel_before": "ok", "mimir_before": "'"${reason}"'", "ravel_after": "ok", "mimir_after": "'"${reason}"'"} and j("stamps.json")["status"] == "passed"'
  expect_no_file "${n}" mimir-metrics-at-query.txt
  expect_no_file "${n}" mimir-metrics-after-query.txt
  expect_file "${n}" ravel-metrics-after-query.txt
done

mapfile -t args < <(full_args "${TMP}/w4/out")
STUB_MIMIR_METRICS=refused STUB_MEM_ravel_server=2GiB run_case w4 "${args[@]}" --rss-band ravel-server:0:1073741824
expect_rc "w4 Mimir refused plus an --rss-band breach" 75
check "w4: stamps name memory, the Mimir scrapes stamped" 'j("stamps.json")["failed_step"] == "memory" and j("stamps.json")["query_scrapes"]["mimir_after"] == "failed: curl exit 7"'

OUT="${TMP}/q4/out"
check "q4: a refused query takes no after pair, stamped not taken" 'j("stamps.json")["query_scrapes"] == {"ravel_before": "ok", "mimir_before": "ok", "ravel_after": "not taken: the query step did not complete", "mimir_after": "not taken: the query step did not complete"}'
expect_no_file q4 ravel-metrics-after-query.txt
expect_no_file q4 mimir-metrics-after-query.txt

OUT="${TMP}/f/out"
LOG="${TMP}/f/calls.log"
check "f: query_scrapes stamped not applicable" 'j("stamps.json")["query_scrapes"] == "not applicable: diagnostic run starts no Ravel or Mimir and runs no query step"'
expect_no_log "f: no scrape of Ravel's /metrics" "127.0.0.1:4318/metrics"
expect_no_log "f: no scrape of Mimir's /metrics" "127.0.0.1:9009/metrics"
expect_no_file f mimir-metrics-at-query.txt

# --- x: the object event-time spread file -----------------------------------------
OUT="${TMP}/a/out"
LOG="${TMP}/a/calls.log"
expect_file x ravel-object-spans.json
check "x: the five buckets in order, 60 objects and 6000 bytes each" '[(b["bucket"], b["objects"], b["bytes"]) for b in j("ravel-object-spans.json")["histogram"]] == [("under 1 h",60,6000),("1 to 2 h",60,6000),("2 to 6 h",60,6000),("6 to 24 h",60,6000),("over 24 h",60,6000)]'
check "x: the buckets sum exactly to ravel-objects.json's data count" 'sum(b["objects"] for b in j("ravel-object-spans.json")["histogram"]) == j("ravel-objects.json")["data"]["count"] == j("ravel-object-spans.json")["object_count"] == 300 and sum(b["bytes"] for b in j("ravel-object-spans.json")["histogram"]) == j("ravel-objects.json")["data"]["bytes"]'
check "x: distinct ingest hours and covering snapshot parts" 'j("ravel-object-spans.json")["distinct_ingest_hours"] == 2 and j("ravel-object-spans.json")["snapshot_parts"] == 3 and j("ravel-object-spans.json")["matches_ravel_objects"] is True'
check "x: the stamp names both inspector commands and the file" 'j("stamps.json")["object_spans"]["status"] == "ok" and j("stamps.json")["object_spans"]["file"] == "ravel-object-spans.json" and "ravel-cli catalog list --tenant metricsbench" in j("stamps.json")["object_spans"]["inspector"]["entries"] and j("stamps.json")["object_spans"]["inspector"]["snapshot_parts"] == "ravel-cli catalog inspect --tenant metricsbench --signal metrics" and j("stamps.json")["object_spans"]["matches_ravel_objects"] is True'
if python3 -I - "${LOG}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
fold = next(i for i, l in enumerate(lines) if l.startswith("docker-state fold "))
listed = next(i for i, l in enumerate(lines) if l.startswith("docker-state catalog-list "))
sys.exit(0 if fold < listed else 1)
PY
  pass "x: the entries are read after the fold"
else
  fail "x: the entries are not read after the fold"
fi
expect_log "x: the entries listing names the tenant and shards" "catalog list --tenant metricsbench --shards 4 --hours"
# The compose call the stub answers with the spans listing is the last
# `catalog list` command before the stub's catalog-list state line.
if python3 -I - "${LOG}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
listed = next(i for i, l in enumerate(lines) if l.startswith("docker-state catalog-list "))
calls = [l for l in lines[:listed] if l.startswith("docker compose ") and " catalog list " in l]
sys.exit(0 if calls and calls[-1].split()[-1] == "--json" and calls[-1].split().count("--json") == 1 else 1)
PY
  pass "x: the spans capture calls catalog list with --json"
else
  fail "x: the spans capture does not call catalog list with --json"
fi
# run.sh's SPANS_SEGMENT_FIELDS and the ravel-cli test that pins catalog list
# --json's keys each spell the list; a key added to one alone fails here.
if python3 -I - "${HERE}/../run.sh" "${HERE}/../../../services/ravel-cli/src/main.rs" <<'PY'; then
import ast, re, sys
sh = re.findall(r"^\s*SPANS_SEGMENT_FIELDS = (\(.*\))$", open(sys.argv[1]).read(), re.M)
rs = re.findall(r"const SPANS_SEGMENT_FIELDS: \[&str; (\d+)\] = \[([^\]]*)\];", open(sys.argv[2]).read())
if len(sh) != 1 or len(rs) != 1:
    sys.exit(1)
cli = re.findall(r'"([^"]+)"', rs[0][1])
sys.exit(0 if list(ast.literal_eval(sh[0])) == cli and len(cli) == int(rs[0][0]) > 0 else 1)
PY
  pass "x: run.sh's SPANS_SEGMENT_FIELDS is the list ravel-cli's catalog_list_json_line test pins"
else
  fail "x: run.sh's SPANS_SEGMENT_FIELDS and ravel-cli's catalog_list_json_line test list differ, or either is not found once"
fi
check "x: a ci run selects no cold entry, stamped with the corpus path" 'j("stamps.json")["cold_ravel_diagnostic"] == "not applicable: no entry of class long_range or mb_full_range_avg_over_time in the corpus " + j("stamps.json")["corpus"] + " is declared for profile ci" and j("stamps.json")["corpus"].endswith("benchmarks/metrics/metrics.corpus.json")'
expect_no_file x cold-ravel-diagnostic.json
expect_no_log "x: a ci run restarts nothing for a cold pass" " restart --no-deps ravel-server"

mapfile -t args < <(full_args "${TMP}/x0/out")
STUB_LIST_DATA=7 run_case x0 "${args[@]}"
expect_rc x0 0
check "x0: 7 listed objects give 7 in the buckets and in ravel-objects.json, not 300" 'sum(b["objects"] for b in j("ravel-object-spans.json")["histogram"]) == 7 == j("ravel-objects.json")["data"]["count"] and [b["objects"] for b in j("ravel-object-spans.json")["histogram"]] == [2,2,1,1,1]'

mapfile -t args < <(full_args "${TMP}/x1/out")
STUB_INSPECT_HEAD_ABSENT=1 run_case x1 "${args[@]}"
expect_rc x1 0
expect_no_file x1 ravel-object-spans.json
check "x1: no snapshot HEAD is a stamped failure with its reason" 'j("stamps.json")["object_spans"].startswith("failed: no snapshot HEAD") and j("stamps.json")["status"] == "passed"'

mapfile -t args < <(full_args "${TMP}/x2/out")
STUB_SPANS_LIST_EXIT=3 run_case x2 "${args[@]}"
expect_rc x2 0
expect_no_file x2 ravel-object-spans.json
check "x2: a failed catalog list is stamped with its command, the run passes" 'j("stamps.json")["object_spans"].startswith("failed: ravel-cli catalog list --tenant metricsbench") and j("stamps.json")["object_spans"].endswith("exited 3") and j("stamps.json")["status"] == "passed"'

mapfile -t args < <(full_args "${TMP}/x3/out")
STUB_INGEST_ROW_FAILURE=ravel run_case x3 "${args[@]}"
expect_no_file x3 ravel-object-spans.json
check "x3: no fold ran, so the capture is stamped failed with the reason" 'j("stamps.json")["object_spans"].startswith("failed: no fold ran: ")'

mapfile -t args < <(full_args "${TMP}/x4/out")
STUB_SPANS_INSPECT_EXIT=2 run_case x4 "${args[@]}"
expect_rc x4 0
expect_no_file x4 ravel-object-spans.json
check "x4: a failed catalog inspect is stamped with its command, the run passes" 'j("stamps.json")["object_spans"] == "failed: ravel-cli catalog inspect --tenant metricsbench --signal metrics exited 2" and j("stamps.json")["status"] == "passed"'

mapfile -t args < <(full_args "${TMP}/x5/out")
STUB_SPANS_L1=1 run_case x5 "${args[@]}"
expect_rc x5 0
if [ "$(grep -c '"level": "L1"' "${OUT}/ravel-object-spans.list.txt")" -eq 100 ]; then pass "x5: the listing carries 100 L1 lines"; else fail "x5: the listing does not carry 100 L1 lines"; fi
check "x5: L1 records are read, the capture succeeds over all 300" 'j("stamps.json")["object_spans"]["status"] == "ok" and j("ravel-object-spans.json")["object_count"] == 300 and sum(b["objects"] for b in j("ravel-object-spans.json")["histogram"]) == 300'

mapfile -t args < <(full_args "${TMP}/x6/out")
STUB_SPANS_HEADER_STDOUT=1 run_case x6 "${args[@]}"
expect_rc x6 0
expect_no_file x6 ravel-object-spans.json
check "x6: a non-JSON line on the listing stdout is a stamped failure" 'j("stamps.json")["object_spans"] == "failed: line 1 of the catalog listing is not a JSON document" and j("stamps.json")["status"] == "passed"'

mapfile -t args < <(full_args "${TMP}/x7/out")
STUB_SPANS_OBJECTS_GONE="${TMP}/x7/out/ravel-objects.json" run_case x7 "${args[@]}"
expect_rc x7 0
check "x7: no ravel-objects.json to compare against is null, not false" 'j("ravel-object-spans.json")["ravel_objects_data_count"] is None and j("ravel-object-spans.json")["matches_ravel_objects"] is None and j("stamps.json")["object_spans"]["matches_ravel_objects"] is None'

OUT="${TMP}/f/out"
check "f: the diagnostic mode stamps both captures not applicable" 'j("stamps.json")["object_spans"] == "not applicable: diagnostic run starts no Ravel" and j("stamps.json")["cold_ravel_diagnostic"] == "not applicable: diagnostic run starts no Ravel"'

# --- y: the Ravel-only cold diagnostic pass ------------------------------------------
# A corpus whose ids are not the real corpus's: the selection must follow the
# file. Expected for history: both long_range entries declared for it (one with
# no profiles list) and the named full-range entry; not the long_range entry
# declared for churn only, not the other full-range entry, not the rest.
python3 -I - "${TMP}/corpus.json" <<'PY'
import json, sys
def e(i, cls, profiles=None):
    d = {"id": i, "class": cls, "promql": "up", "eval": "range"}
    if profiles is not None:
        d["profiles"] = profiles
    return d
json.dump({"version": 1, "entries": [
    e("zz_long_history", "long_range", ["history"]),
    e("zz_long_any", "long_range"),
    e("zz_long_churn_only", "long_range", ["churn"]),
    e("mb_full_range_avg_over_time", "full_range", ["cardinality", "history", "churn"]),
    e("zz_other_full_range", "full_range", ["history"]),
    e("zz_single", "single_series", ["history"]),
]}, open(sys.argv[1], "w"))
PY
COLD_WANT='["zz_long_history", "zz_long_any", "mb_full_range_avg_over_time"]'
run_cold() {
  local name="$1"
  shift
  OUT="${TMP}/${name}/out"
  run_case "$name" --profile history --ravel-image "${IMAGE}" --ravel-source-commit "${COMMIT}" \
    --bin-dir "${BIN}" --out-dir "${OUT}" --anchor-ms "${ANCHOR}" "$@"
}
METRICSBENCH_CORPUS="${TMP}/corpus.json" run_cold y
expect_rc y 0
expect_file y cold-ravel-diagnostic.json
check "y: the selected entries are exactly the corpus's long_range class plus the full-range entry for the profile" 'j("cold-ravel-diagnostic.json")["entries"] == '"${COLD_WANT}"' and sorted({r["entry"] for r in j("cold-ravel-diagnostic.json")["runs"]}) == sorted('"${COLD_WANT}"')'
check "y: five repetitions per selected entry, numbered 1 to 5" 'all(sorted(r["repetition"] for r in j("cold-ravel-diagnostic.json")["runs"] if r["entry"] == i) == [1,2,3,4,5] for i in '"${COLD_WANT}"') and len(j("cold-ravel-diagnostic.json")["runs"]) == 15'
check "y: every run carries status, latency and the ravel_cost record with exactly the five phases" 'all(r["status"] == "ok" and r["latency_ms"] == 12.5 and [p["name"] for p in r["ravel_cost"]["phases"]] == ["resolve","plan","probe","scan","decode"] and r["ravel_cost"]["accounting"] == {"requests": 5} for r in j("cold-ravel-diagnostic.json")["runs"])'
check "y: the file names the regime and marks it non-comparable" 'j("cold-ravel-diagnostic.json")["regime"] == "cold-ravel-diagnostic" and j("cold-ravel-diagnostic.json")["comparable"] is False and "not comparable" in j("cold-ravel-diagnostic.json")["note"] and "#3794" in j("cold-ravel-diagnostic.json")["note"]'
check "y: the stamp names the regime, non-comparable, with no failed run" 'j("stamps.json")["cold_ravel_diagnostic"]["regime"] == "cold-ravel-diagnostic" and j("stamps.json")["cold_ravel_diagnostic"]["comparable"] is False and j("stamps.json")["cold_ravel_diagnostic"]["failed_runs"] == 0 and j("stamps.json")["cold_ravel_diagnostic"]["runs"] == 15 and j("stamps.json")["status"] == "passed"'
check "y: report.json's timed rows are the standard run's (the whole corpus), not touched by the pass" 'j("report.json") == {"stub": "report", "timed_rows": 6}'
if [ "$(grep -c ' restart --no-deps ravel-server$' "${LOG}")" -eq 15 ]; then pass "y: ravel-server restarted once per run"; else fail "y: restarts $(grep -c ' restart --no-deps ravel-server$' "${LOG}"), want 15"; fi
if [ "$(grep -c '^metricsbench_query --ingest-report' "${LOG}")" -eq 16 ] &&
  [ "$(grep '^metricsbench_query --ingest-report' "${LOG}" | grep -c -- "--out ${OUT}/report.json")" -eq 1 ] &&
  [ "$(grep '^metricsbench_query --ingest-report' "${LOG}" | grep -c -- "--out ${OUT}/cold-ravel-diagnostic/")" -eq 15 ]; then
  pass "y: one standard query run writes report.json, the 15 cold runs write only under cold-ravel-diagnostic/"
else
  fail "y: the query calls do not split into 1 report.json and 15 cold-ravel-diagnostic/ runs"
fi
if grep '^metricsbench_query --ingest-report' "${LOG}" | sed -n '2,$p' | grep -qF -- "--engine name=ravel,url=http://127.0.0.1:4318,bearer_env=METRICSBENCH_RAVEL_TOKEN" &&
  ! grep '^metricsbench_query --ingest-report' "${LOG}" | sed -n '2,$p' | grep -qE -- 'name=(victoriametrics|mimir)'; then
  pass "y: a cold run queries Ravel and the oracle only, one pass of one repetition"
else
  fail "y: a cold run's engines are not Ravel and the oracle"
fi
expect_log "y: a cold run is one untimed-warmup-free pass" "--warmup-passes 0 --passes 1 --reps-per-pass 1"
if python3 -I - "${LOG}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
validate = next(i for i, l in enumerate(lines) if l.startswith("metricsbench_report validate "))
restart = next(i for i, l in enumerate(lines) if l.endswith(" restart --no-deps ravel-server"))
stop = next(i for i, l in enumerate(lines) if l.endswith(" stop ravel-server"))
# The memory step's docker inspect of the stack's containers, after validate.
memory = [i for i, l in enumerate(lines) if l.startswith("docker inspect id-") and i > validate]
# The sampler's last docker stats, which memory_summary takes as it stops it.
stats = [i for i, l in enumerate(lines) if l.startswith("docker stats ")]
sys.exit(0 if memory and validate < memory[0] < restart < stop and stats and stats[-1] < restart else 1)
PY
  pass "y: validate, memory (sampler stopped, containers inspected), then the cold pass, then the fold's stop"
else
  fail "y: the step order is not validate, memory, cold pass, stop"
fi
if python3 -I - "${LOG}" "${OUT}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
cold = "--out " + sys.argv[2] + "/cold-ravel-diagnostic/"
seq = [("restart" if l.endswith(" restart --no-deps ravel-server") else "query")
       for l in lines
       if l.endswith(" restart --no-deps ravel-server") or (l.startswith("metricsbench_query --ingest-report") and cold in l)]
sys.exit(0 if seq == ["restart", "query"] * 15 else 1)
PY
  pass "y: every cold query is preceded by its own restart"
else
  fail "y: the restarts and cold queries do not alternate restart, query, 15 times"
fi
expect_log "y: the cold provenance is built over the single-entry corpus" "--corpus ${OUT}/cold-ravel-diagnostic/corpus-zz_long_any.json"
check "y: the standard steps are unchanged" 'j("stamps.json")["steps_completed"] == ["fetch-s3s-fs","up","qualify","image","ready","sampler","ingest","mimir-readiness","objects","capture","provenance","fold-state","query","validate","memory","stop","fold","start","readback-folded"]'

check "y: the corpus path used is stamped, and named in the file and the stamp" 'j("stamps.json")["corpus"] == "'"${TMP}"'/corpus.json" == j("cold-ravel-diagnostic.json")["corpus"] == j("stamps.json")["cold_ravel_diagnostic"]["corpus"] and j("stamps.json")["cold_ravel_diagnostic"]["missing_runs"] == []'
check "y: the note says each repetition also queries the Prometheus oracle" '"Prometheus oracle" in j("cold-ravel-diagnostic.json")["note"]'
check "y: each run records its resolve-phase GETs and unfoldedSegmentsResolved as its ravel_cost measured them" 'all(r["catalog_state"]["resolve_s3_get_requests"] == r["repetition"] and r["catalog_state"]["unfolded_segments_resolved"] == 10 * r["repetition"] and r["catalog_state"]["why_null"] == {} for r in j("cold-ravel-diagnostic.json")["runs"])'
check "y: each run records the metrics fold cycles of the scrape after its query, between the scrapes before and after the pass" 'isinstance(j("cold-ravel-diagnostic.json")["fold_cycles"]["before_pass"], int) and [r["catalog_state"]["fold_cycles_since_restart"] for r in j("cold-ravel-diagnostic.json")["runs"]] == [j("cold-ravel-diagnostic.json")["fold_cycles"]["before_pass"] + 2 * n for n in range(1, 16)] and j("cold-ravel-diagnostic.json")["fold_cycles"]["after_pass"] == j("cold-ravel-diagnostic.json")["fold_cycles"]["before_pass"] + 32'
check "y: the fold cycles name the metric and say the counter restarts with the server" 'j("cold-ravel-diagnostic.json")["fold_cycles"]["metric"] == "ravel_catalog_fold_cycles_total{signal=\"metrics\"}" and "process-local" in j("cold-ravel-diagnostic.json")["fold_cycles"]["note"] and "restarts ravel-server before every repetition" in j("cold-ravel-diagnostic.json")["fold_cycles"]["note"] and set(j("cold-ravel-diagnostic.json")["fold_cycles"]) == {"metric", "before_pass", "after_pass", "note"}'

METRICSBENCH_CORPUS="${TMP}/corpus.json" STUB_COLD_QUERY_EXIT=1 run_cold y1
expect_rc y1 0
check "y1: failed cold runs are recorded and stamped, the run passes, report.json untouched" 'j("stamps.json")["status"] == "passed" and j("stamps.json")["cold_ravel_diagnostic"]["failed_runs"] == 15 and all(r["status"] == "failed: metricsbench_query exited 1" and r["ravel_cost"] is None for r in j("cold-ravel-diagnostic.json")["runs"]) and j("report.json") == {"stub": "report", "timed_rows": 6}'
check "y1: a failed query's catalog state is null with why for its cost figures, its fold cycles still measured" 'all(r["catalog_state"]["resolve_s3_get_requests"] is None and r["catalog_state"]["unfolded_segments_resolved"] is None and r["catalog_state"]["why_null"] == {"resolve_s3_get_requests": "the run recorded no ravel_cost (failed: metricsbench_query exited 1)", "unfolded_segments_resolved": "the run recorded no ravel_cost (failed: metricsbench_query exited 1)"} and isinstance(r["catalog_state"]["fold_cycles_since_restart"], int) for r in j("cold-ravel-diagnostic.json")["runs"])'

STUB_INGEST_READBACK_FAIL=mimir METRICSBENCH_CORPUS="${TMP}/corpus.json" run_cold y2
expect_rc y2 70
expect_no_file y2 cold-ravel-diagnostic.json
check "y2: after a failed ingest the pass is stamped not applicable" 'j("stamps.json")["cold_ravel_diagnostic"].startswith("not applicable: the ingest verification failed")'
expect_no_log "y2: nothing restarted for it" " restart --no-deps ravel-server"

run_cold y3
expect_rc y3 0
check "y3: the real corpus selects the four history entries it declares, in corpus order" 'j("cold-ravel-diagnostic.json")["entries"] == ["mb_full_range_avg_over_time","mb_long_range_7d_avg","mb_long_range_subquery_max","mb_long_range_predict_linear"]'
OUT="${TMP}/y3/out"
check "y3: the selection matches a fresh read of the real corpus file" 'j("cold-ravel-diagnostic.json")["entries"] == [e["id"] for e in json.load(open("'"${HERE}"'/../../../benchmarks/metrics/metrics.corpus.json"))["entries"] if (e["class"] == "long_range" or e["id"] == "mb_full_range_avg_over_time") and "history" in e.get("profiles", ["history"])]'

METRICSBENCH_CORPUS="${TMP}/corpus.json" STUB_RESTART_EXIT=1 run_cold y4
expect_rc y4 0
check "y4: every failed restart is a recorded run, stamped, the run passes" 'j("stamps.json")["status"] == "passed" and j("stamps.json")["cold_ravel_diagnostic"]["failed_runs"] == 15 and all(r["status"] == "failed: docker compose restart --no-deps ravel-server failed" for r in j("cold-ravel-diagnostic.json")["runs"])'
expect_no_log "y4: no cold query after a failed restart" "--out ${OUT}/cold-ravel-diagnostic/"
check "y4: a run with no query records its fold cycles null with why, the pass's own scrapes still measured" 'all(r["catalog_state"]["fold_cycles_since_restart"] is None and r["catalog_state"]["why_null"]["fold_cycles_since_restart"] == "no /metrics scrape is recorded for this run (failed: docker compose restart --no-deps ravel-server failed)" for r in j("cold-ravel-diagnostic.json")["runs"]) and j("cold-ravel-diagnostic.json")["fold_cycles"]["after_pass"] == j("cold-ravel-diagnostic.json")["fold_cycles"]["before_pass"] + 2'

METRICSBENCH_CORPUS="${TMP}/corpus.json" STUB_RESTART_NOT_READY=1 run_cold y5
expect_rc y5 0
check "y5: a failed readiness wait is a recorded run, stamped, the run passes, and the remaining runs are skipped without another wait" 'j("stamps.json")["status"] == "passed" and j("stamps.json")["cold_ravel_diagnostic"]["failed_runs"] == 15 and [r["status"] for r in j("cold-ravel-diagnostic.json")["runs"]].count("failed: ravel did not answer 200 after the restart") == 1 and sum(1 for r in j("cold-ravel-diagnostic.json")["runs"] if r["status"].startswith("failed: skipped after ravel did not answer 200 following ")) == 14 and "readback-folded" in j("stamps.json")["steps_completed"]'
expect_no_log "y5: no cold query after a failed readiness wait" "--out ${OUT}/cold-ravel-diagnostic/"
if [ "$(grep -c ' restart --no-deps ravel-server$' "${LOG}")" -eq 1 ]; then pass "y5: one restart, none for the skipped runs"; else fail "y5: restarts $(grep -c ' restart --no-deps ravel-server$' "${LOG}"), want 1"; fi

METRICSBENCH_CORPUS="${TMP}/corpus.json" STUB_COLD_DROP_RECORD=zz_long_any.3 run_cold y6
expect_rc y6 0
expect_err "y6: the lost record is reported" "could not record zz_long_any repetition 3"
check "y6: a missing record is a failed run naming its entry and repetition, the count still 3 x 5" 'len(j("cold-ravel-diagnostic.json")["runs"]) == 15 and [(r["entry"], r["repetition"]) for r in j("cold-ravel-diagnostic.json")["runs"] if r["ravel_cost"] is None] == [("zz_long_any", 3)] and [r["status"] for r in j("cold-ravel-diagnostic.json")["runs"] if r["ravel_cost"] is None] == ["failed: no record was written for this run"] and j("stamps.json")["cold_ravel_diagnostic"]["failed_runs"] == 1 and j("stamps.json")["cold_ravel_diagnostic"]["missing_runs"] == [{"entry": "zz_long_any", "repetition": 3}] and j("stamps.json")["status"] == "passed"'
check "y6: the missing record's catalog state is all null, each with why" '[r["catalog_state"] for r in j("cold-ravel-diagnostic.json")["runs"] if r["ravel_cost"] is None] == [{"resolve_s3_get_requests": None, "unfolded_segments_resolved": None, "fold_cycles_since_restart": None, "why_null": {"resolve_s3_get_requests": "the run recorded no ravel_cost (failed: no record was written for this run)", "unfolded_segments_resolved": "the run recorded no ravel_cost (failed: no record was written for this run)", "fold_cycles_since_restart": "no /metrics scrape is recorded for this run (failed: no record was written for this run)"}}]'

cp "${TMP}/corpus.json" "${TMP}/corpus-y7.json"
METRICSBENCH_CORPUS="${TMP}/corpus-y7.json" STUB_CORPUS_CLOBBER=1 run_cold y7
expect_rc y7 0
expect_no_file y7 cold-ravel-diagnostic.json
check "y7: a corpus that cannot be loaded is a stamped failure, not not applicable" 'j("stamps.json")["cold_ravel_diagnostic"] == "failed: the corpus '"${TMP}"'/corpus-y7.json could not be loaded (JSONDecodeError)" and j("stamps.json")["status"] == "passed"'
expect_no_log "y7: nothing restarted for it" " restart --no-deps ravel-server"

METRICSBENCH_CORPUS="${TMP}/corpus.json" STUB_NO_FOLD_CYCLES=1 run_cold y8
expect_rc y8 0
check "y8: with no fold-cycles sample every fold-cycles figure is null with why, the run passes" 'all(r["catalog_state"]["fold_cycles_since_restart"] is None and r["catalog_state"]["why_null"]["fold_cycles_since_restart"].startswith("0 ravel_catalog_fold_cycles_total{signal=\"metrics\"} samples in ") for r in j("cold-ravel-diagnostic.json")["runs"]) and j("cold-ravel-diagnostic.json")["fold_cycles"]["before_pass"] is None and j("cold-ravel-diagnostic.json")["fold_cycles"]["before_pass_why_null"] == "0 ravel_catalog_fold_cycles_total{signal=\"metrics\"} samples in ravel-metrics-before.txt, want exactly 1" and j("cold-ravel-diagnostic.json")["fold_cycles"]["after_pass"] is None and j("stamps.json")["status"] == "passed"'

METRICSBENCH_CORPUS="${TMP}/corpus.json" STUB_COLD_DUP_RECORD=zz_long_any.2 run_cold y9
expect_rc y9 0
expect_no_file y9 cold-ravel-diagnostic.json
check "y9: a duplicate record is a stamped failure naming it, nothing written, the run passes" 'j("stamps.json")["cold_ravel_diagnostic"].startswith("failed: cold-ravel-diagnostic.json not written: runs.json holds a duplicate or unexpected record: {'"'"'entry'"'"': '"'"'zz_long_any'"'"', '"'"'repetition'"'"': 2, ") and j("stamps.json")["status"] == "passed"'
expect_err "y9: the duplicate is reported" "cold ravel diagnostic: runs.json holds a duplicate or unexpected record"

METRICSBENCH_CORPUS="${TMP}/corpus.json" STUB_COLD_CLOBBER_RUNS=mb_full_range_avg_over_time.5 run_cold y10
expect_rc y10 0
expect_no_file y10 cold-ravel-diagnostic.json
check "y10: an unreadable runs file is its own stamped failure, not fifteen missing records" 'j("stamps.json")["cold_ravel_diagnostic"] == "failed: cold-ravel-diagnostic.json not written: runs.json is not readable (JSONDecodeError)" and j("stamps.json")["status"] == "passed"'
expect_err "y10: the record that could not land is reported" "could not record mb_full_range_avg_over_time repetition 5"

# --- z: MB_STAGE1 (ADR-3694 Stage 1, issue #3968) ------------------------------------
# z0: the rendered default command line. ravel.yml's entrypoint with an empty
# RAVEL_SERVER_EXTRA_FLAGS must be exactly the image's ENTRYPOINT, so the
# server's argv is what it was before the variable existed.
RAVEL_YML="${HERE}/../ravel.yml"
DOCKERFILE="${HERE}/../../../Dockerfile"
if grep -qxF '    entrypoint: /usr/local/bin/ravel-server ${RAVEL_SERVER_EXTRA_FLAGS:-}' "${RAVEL_YML}" &&
  [ "$(grep -v '^ *#' "${RAVEL_YML}" | grep -c 'RAVEL_SERVER_EXTRA_FLAGS')" -eq 1 ] &&
  grep -qxF 'ENTRYPOINT ["/usr/local/bin/ravel-server"]' "${DOCKERFILE}"; then
  pass "z0: ravel.yml's entrypoint is the image's ENTRYPOINT followed only by RAVEL_SERVER_EXTRA_FLAGS, empty by default"
else
  fail "z0: ravel.yml's entrypoint line or the Dockerfile's ENTRYPOINT is not the expected text"
fi
# Rendered by compose itself where the host has it (not under the stubs).
if docker compose version >/dev/null 2>&1; then
  for flags in "" "--fold-key-index-leaves --no-fold-metrics-label-index"; do
    if RAVEL_SERVER_EXTRA_FLAGS="${flags}" RAVEL_IMAGE=stub S3S_FS_BIN=/stub \
      docker compose -f "${HERE}/../docker-compose.yml" -f "${RAVEL_YML}" config --format json >"${TMP}/z0-config.json" 2>"${TMP}/z0-config.err" &&
      python3 -I - "${TMP}/z0-config.json" "${flags}" <<'PY'; then
import json, sys
s = json.load(open(sys.argv[1]))["services"]["ravel-server"]
want = ["/usr/local/bin/ravel-server"] + sys.argv[2].split()
sys.exit(0 if s["entrypoint"] == want and s["command"][:2] == ["--mode", "all"] else 1)
PY
      pass "z0: compose renders the entrypoint as the image's plus '${flags}'"
    else
      fail "z0: compose's rendered entrypoint with RAVEL_SERVER_EXTRA_FLAGS='${flags}' is not the image's plus those flags ($(cat "${TMP}/z0-config.err"))"
    fi
  done
fi

CORPUS_IDS="$(python3 -I -c 'import json,sys; print(json.dumps([e["id"] for e in json.load(open(sys.argv[1]))["entries"]]))' "${HERE}/../../../benchmarks/metrics/metrics.corpus.json")"
# The stub's main image takes the label index opt-outs (an image built after
# issue #4145): up and unrouted turn the index off, routed passes nothing.
UP_FLAGS="--fold-key-index-leaves --no-fold-metrics-label-index"
UNROUTED_FLAGS="--disable-fold ${UP_FLAGS}"
UNROUTED_STATE="folded: watermark_hour=490001; parts=3; label_value leaf parts=0; ravel-server ${UNROUTED_FLAGS}"
ROUTED_STATE="folded: watermark_hour=490001; parts=3; label_value leaf parts=3; ravel-server ${ROUTED_FLAGS}"
INSPECT_SOURCE="ravel-cli catalog inspect --tenant metricsbench --signal metrics: the snapshot HEAD's watermark_hour, parts and per-part key_index (field 8) leaf refs, all fields of the HEAD object itself (the command also GETs every part object, whose figures are not used here)"
MB_STAGE1=1 run_stage1 z cardinality
expect_rc z 0
check "z: the Stage 1 steps follow readback-folded in order" 'j("stamps.json")["steps_completed"][j("stamps.json")["steps_completed"].index("readback-folded"):] == ["readback-folded","stage1-fold","stage1-unrouted","stage1-leaves","stage1-restart","stage1-routed","stage1-holders"] and j("stamps.json")["status"] == "passed"'
if grep -qx "docker-env up RAVEL_SERVER_EXTRA_FLAGS=${UP_FLAGS}" "${LOG}"; then
  pass "z: compose up runs ravel-server with --fold-key-index-leaves and the label index off"
else
  fail "z: compose up's RAVEL_SERVER_EXTRA_FLAGS is not ${UP_FLAGS}: $(grep 'RAVEL_SERVER_EXTRA_FLAGS' "${LOG}")"
fi
if [ "$(grep '^docker-env recreate ' "${LOG}")" = "docker-env recreate RAVEL_SERVER_EXTRA_FLAGS=${UNROUTED_FLAGS}
docker-env recreate RAVEL_SERVER_EXTRA_FLAGS=${UNROUTED_FLAGS}
docker-env recreate RAVEL_SERVER_EXTRA_FLAGS=${ROUTED_FLAGS}" ] &&
  [ "$(grep -cE '^docker compose .* up -d --no-deps --force-recreate ravel-server$' "${LOG}")" -eq 3 ]; then
  pass "z: three recreates of ravel-server alone, every one with --disable-fold: stage1-fold's and stage1-unrouted's unrouted, stage1-restart's with the label index"
else
  fail "z: the recreates are not the three listed: $(grep '^docker-env recreate ' "${LOG}")"
fi
if python3 -I - "${LOG}" <<'PY'; then
import re, sys
lines = open(sys.argv[1]).read().splitlines()
folds = [re.search(r" catalog fold --tenant \S+ --shards \S+ (.*)$", l).group(1)
         for l in lines if l.startswith("docker compose ") and " catalog fold " in l]
sys.exit(0 if folds == ["--signal metrics --writers-stopped",
                        "--signal metrics --json",
                        "--rebuild-key-index --signal metrics --json"] else 1)
PY
  pass "z: the three folds pass exactly their listed flags: the folded step's, stage1-fold's, stage1-leaves' (no label index flag, on by default)"
else
  fail "z: the catalog fold calls do not carry exactly the listed flags"
fi
if python3 -I - "${LOG}" "${OUT}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
out = sys.argv[2]
def first(pred):
    return next(i for i, l in enumerate(lines) if pred(l))
def every(pred):
    return [i for i, l in enumerate(lines) if pred(l)]
readback = first(lambda l: l.startswith("metricsbench_ingest --readback-only"))
fold = first(lambda l: " catalog fold " in l and l.endswith("--signal metrics --json"))
unrouted = every(lambda l: l.startswith("metricsbench_query ") and "--pass-label folded-unrouted" in l)
leaves = first(lambda l: " --rebuild-key-index " in l)
recreate = every(lambda l: l.startswith("docker-env recreate "))
ready = every(lambda l: l.startswith("curl ") and l.endswith(":4318/api/v1/status/buildinfo"))
# The object spans capture also lists and inspects, before the first recreate.
start = recreate[0] if recreate else len(lines)
inspect = [i for i in every(lambda l: l.startswith("docker compose ") and " catalog inspect " in l) if i > start]
routed = every(lambda l: l.startswith("metricsbench_query ") and "--pass-label folded-routed" in l)
listing = [i for i in every(lambda l: l.startswith("docker compose ") and " catalog list " in l) if i > start]
listing = listing[0] if len(listing) == 1 else -1
sync = first(lambda l: " s3 sync " in l)
holders = first(lambda l: l.startswith("metricsbench_holders "))
down = first(lambda l: l.endswith(" down -v"))
def ready_between(a, b):
    return any(a < r < b for r in ready)
ok = (len(recreate) == 3 and len(inspect) == 2 and len(unrouted) == 6 and len(routed) == 6
      and readback < recreate[0] and ready_between(recreate[0], fold)
      and fold < recreate[1] and ready_between(recreate[1], inspect[0]) and inspect[0] < unrouted[0]
      and unrouted[-1] < leaves < recreate[2] and ready_between(recreate[2], inspect[1])
      and inspect[1] < routed[0] and routed[-1] < listing < sync < holders < down)
if not ok:
    print(dict(readback=readback, recreate=recreate, ready=ready, fold=fold, inspect=inspect,
               unrouted=unrouted, leaves=leaves, routed=routed, listing=listing, sync=sync,
               holders=holders, down=down))
sys.exit(0 if ok else 1)
PY
  pass "z: readback-folded, recreate, stage1-fold, recreate, inspect, unrouted (1 steady + 5 cold), leaves, recreate, inspect, routed (1 + 5), list, holders, teardown, each recreate followed by readiness"
else
  fail "z: the Stage 1 calls are not in their order"
fi
if [ "$(grep '^metricsbench_query ' "${LOG}" | grep -- '--pass-label folded-' | grep -cE -- 'name=(victoriametrics|mimir)')" -eq 0 ] &&
  [ "$(grep '^metricsbench_query ' "${LOG}" | grep -- "--out ${OUT}/stage1-unrouted/report.json" | grep -c -- '--engine name=prometheus,url=http://127.0.0.1:9090 --engine name=ravel,url=http://127.0.0.1:4318,bearer_env=METRICSBENCH_RAVEL_TOKEN')" -eq 1 ]; then
  pass "z: the Stage 1 passes query Prometheus and Ravel only"
else
  fail "z: a Stage 1 pass queries an engine other than Prometheus and Ravel"
fi
expect_log "z: the unrouted pass names its fold state" "--pass-label folded-unrouted --fold-state ${UNROUTED_STATE}"
expect_log "z: the routed pass names its fold state" "--pass-label folded-routed --fold-state ${ROUTED_STATE}"
expect_log "z: the Stage 1 provenance is marked a non-comparable regime" "--config diagnostic_regime=stage1-folded-routed --config comparable=false"
for f in stage1-fold.json stage1-leaves.json stage1-unrouted/report.json stage1-unrouted/diagnostics.json stage1-unrouted/cold.json \
  stage1-routed/report.json stage1-routed/diagnostics.json stage1-routed/cold.json stage1-compare.json holders.json; do
  expect_file z "$f"
done
check "z: stage1 stamped on with every flag set" 'j("stamps.json")["stage1"]["enabled"] is True and j("stamps.json")["stage1"]["server_flags_up"] == "'"${UP_FLAGS}"'" and j("stamps.json")["stage1"]["server_flags_unrouted"] == "'"${UNROUTED_FLAGS}"'" and j("stamps.json")["stage1"]["server_flags_routed"] == "'"${ROUTED_FLAGS}"'" and j("stamps.json")["stage1"]["server_flags_control"].startswith("skipped: arm off")'
check "z: the background fold is stamped off from stage1-fold onward" 'j("stamps.json")["stage1"]["background_fold"].startswith("off from stage1-fold onward: ravel-server was recreated with --disable-fold before stage1-fold")'
check "z: stage1-fold's and stage1-unrouted's recreates are stamped with their flags" 'all(j("stamps.json")["stage1"][k] == "recreated: docker compose up -d --no-deps --force-recreate ravel-server with RAVEL_SERVER_EXTRA_FLAGS='"'${UNROUTED_FLAGS}'"', then ravel answered 200 on /api/v1/status/buildinfo" for k in ("fold_restart", "unrouted_restart"))'
check "z: stage1.unrouted_catalog stamps the HEAD watermark, the part count and no label_value leaf part, naming its source" 'j("stamps.json")["stage1"]["unrouted_catalog"] == {"source": "'"${INSPECT_SOURCE}"'", "file": "stage1-unrouted.inspect.txt", "watermark_hour": 490001, "parts": 3, "label_value_leaf_parts": 0, "label_value_leaf_refs": 0}'
check "z: stage1.routed_catalog stamps every part carrying a label_value leaf" 'j("stamps.json")["stage1"]["routed_catalog"] == {"source": "'"${INSPECT_SOURCE}"'", "file": "stage1-routed.inspect.txt", "watermark_hour": 490001, "parts": 3, "label_value_leaf_parts": 3, "label_value_leaf_refs": 3}'
expect_file z stage1-unrouted.inspect.txt
expect_file z stage1-routed.inspect.txt
check "z: stage1.fold is the fold report with its wall time" 'j("stamps.json")["stage1"]["fold"]["file"] == "stage1-fold.json" and isinstance(j("stamps.json")["stage1"]["fold"]["wall_ms"], int) and {k: j("stamps.json")["stage1"]["fold"][k] for k in ("watermark_hour","no_op","get_requests","key_index_leaves_written")} == {"watermark_hour": 490001, "no_op": True, "get_requests": 6, "key_index_leaves_written": 0}'
check "z: stage1.leaves records the rebuild's leaf, part and byte figures and wall time" '{k: j("stamps.json")["stage1"]["leaves"][k] for k in ("leaves_written","leaf_bytes_written","parts_rebuilt","parts_over_cap","uncovered_entries","attempt_count","file")} == {"leaves_written": 12, "leaf_bytes_written": 4096, "parts_rebuilt": 3, "parts_over_cap": 0, "uncovered_entries": 0, "attempt_count": 2, "file": "stage1-leaves.json"} and isinstance(j("stamps.json")["stage1"]["leaves"]["wall_ms"], int)'
check "z: stage1.leaves records every rebuild request under its own name, the per-batch ones summed over attempts" 'j("stamps.json")["stage1"]["leaves"]["requests"] == {"data_object_ranged_gets": 7, "leaf_prefix_gets": 2, "erasure_list_requests": 1, "erasure_get_requests": 1, "part_object_gets": 5, "leaf_puts": 20, "head_cas_puts": 3, "not_reported": "GETs of the snapshot HEAD (the rebuild report does not count them)"}'
check "z: stage1.unrouted and stage1.routed name their label, state and files" 'j("stamps.json")["stage1"]["unrouted"] == {"pass_label": "folded-unrouted", "fold_state": "'"${UNROUTED_STATE}"'", "diagnostics": "stage1-unrouted/diagnostics.json", "report": "stage1-unrouted/report.json"} and j("stamps.json")["stage1"]["routed"] == {"pass_label": "folded-routed", "fold_state": "'"${ROUTED_STATE}"'", "diagnostics": "stage1-routed/diagnostics.json", "report": "stage1-routed/report.json"}'
check "z: stage1.restart says what was recreated" 'j("stamps.json")["stage1"]["restart"].startswith("recreated: docker compose up -d --no-deps --force-recreate ravel-server with RAVEL_SERVER_EXTRA_FLAGS='"'${ROUTED_FLAGS}'"'")'
check "z: every steady record carries its pass label and fold state" 'all(r["pass_label"] == "folded-unrouted" and r["fold_state"] == "'"${UNROUTED_STATE}"'" for r in j("stage1-unrouted/diagnostics.json")["ravel_cost"]) and all(r["pass_label"] == "folded-routed" and r["fold_state"] == "'"${ROUTED_STATE}"'" for r in j("stage1-routed/diagnostics.json")["ravel_cost"])'
check "z: the cold selection runs in both passes, labelled, in its own regime" 'all(j(f"stage1-{w}/cold.json")["regime"] == f"stage1-folded-{w}-cold" and j(f"stage1-{w}/cold.json")["entries"] == ["mb_full_range_avg_over_time"] and len(j(f"stage1-{w}/cold.json")["runs"]) == 5 and all(r["ravel_cost"]["pass_label"] == f"folded-{w}" for r in j(f"stage1-{w}/cold.json")["runs"]) for w in ("unrouted", "routed")) and j("stamps.json")["stage1"]["routed_cold"]["file"] == "cold.json" and j("stamps.json")["stage1"]["routed_cold"]["failed_runs"] == 0'
check "z: stage1-compare.json compares every entry's hashes and statuses and counts each pass's records" 'j("stage1-compare.json")["schema"] == "metricsbench-stage1-compare/5" and j("stage1-compare.json")["entries_compared"] == len('"${CORPUS_IDS}"') == j("stage1-compare.json")["entries_equal"] and j("stage1-compare.json")["entries_multi_hash_count"] == 0 and j("stage1-compare.json")["entries_differing_count"] == 0 and j("stage1-compare.json")["entries_without_hash_count"] == 0 and j("stage1-compare.json")["statements_status_differing_count"] == 0 and j("stage1-compare.json")["statements_status_differing"] == [] and j("stage1-compare.json")["status_check"].startswith("per entry, the set of statuses its stage1-unrouted records carry == the set its stage1-routed records carry (ADR-3694 row 9)") and j("stage1-compare.json")["passes"] == {"unrouted": {"records": len('"${CORPUS_IDS}"'), "records_answered": len('"${CORPUS_IDS}"'), "records_answered_null_hash": 0, "records_status_unexpected": 0, "records_label_index_null": 0, "records_pruned_by_label_index": 0, "segments_pruned_by_label_index": 0}, "routed": {"records": len('"${CORPUS_IDS}"'), "records_answered": len('"${CORPUS_IDS}"'), "records_answered_null_hash": 0, "records_status_unexpected": 0, "records_label_index_null": 0, "records_pruned_by_label_index": len('"${CORPUS_IDS}"'), "segments_pruned_by_label_index": 3 * len('"${CORPUS_IDS}"')}} and j("stamps.json")["stage1"]["compare"]["entries_differing"] == [] and j("stamps.json")["stage1"]["compare"]["statements_status_differing"] == []'
expect_log "z: the holders listing is catalog list --json" "catalog list --tenant metricsbench --shards 4 --hours"
expect_log "z: the holders download takes the L0 and L1 data objects of Ravel's bucket through the s3s endpoint" "--entrypoint aws createbuckets --endpoint-url http://s3s:9000 s3 sync s3://ravel-metricsbench/t/ /stage1-objects/t/ --exclude * --include */m/l0/*.rseg --include */m/l1/*.rseg --only-show-errors"
expect_log "z: the download lands in the run's out dir" "-v ${OUT}/stage1-objects:/stage1-objects"
expect_log "z: every object the listing names was downloaded for metricsbench_holders" "metricsbench_holders saw 300 of 300 listed objects"
expect_log "z: metricsbench_holders gets the corpus, ingest report, workload, listing and objects" "/benchmarks/metrics/metrics.corpus.json --ingest-report ${OUT}/ingest.json --workload "
expect_log "z: metricsbench_holders reads the listing beside the objects" "--objects-list ${OUT}/stage1-objects.jsonl --objects-dir ${OUT}/stage1-objects --out ${OUT}/holders.json"
expect_no_file z stage1-objects
expect_file z stage1-objects.jsonl
check "z: stage1.holders stamps the method, the counts and the window, holder and value-holder figures per statement, every window checked against segmentsFetched and every routed prune against expected_routed_prunes" '{k: v for k, v in j("stamps.json")["stage1"]["holders"].items() if not k.endswith("_check")} == {"file": "holders.json", "bucket": "ravel-metricsbench", "method": "stub method", "listing_state": "routed: listed after stage1-routed, objects_above_watermark against stage1.routed_catalog.watermark_hour", "listing_watermark_hour": 490001, "objects_listed": 300, "objects_above_watermark": 0, "objects_l0": 300, "objects_l1": 0, "series_total": 40, "min_commit_tokens": 1, "token_objects": 1, "tokens_unmatched": [], "statements": [{"id": i, "segments_in_window": 10, "named_in_window": 4, "name_pruned": True, "token_only_fetched": 0, "unrouted_fetched_expected": 4, "holders": 2, "value_holders": 1, "expected_routed_prunes": 3, "route_bound": True, "route_bound_reason": None, "routed_pruned_by_label_index": [3], "value_holders_beyond_resolved": -3, "routed_opened_minus_expected": 3, "routed_probe_wire_bytes_per_opened_object": 25.0} for i in '"${CORPUS_IDS}"'], "skipped": 1, "window_mismatches_count": 0, "window_mismatches": [], "window_unchecked_count": 0, "window_unchecked": [], "window_unchecked_timed_out_count": 0, "window_unchecked_timed_out": [], "routed_prune_mismatches_count": 0, "routed_prune_mismatches": [], "routed_prune_unchecked_count": 0, "routed_prune_unchecked": [], "routed_prune_unchecked_timed_out_count": 0, "routed_prune_unchecked_timed_out": [], "routed_leaf_unread_count": 0, "routed_leaf_unread": [], "route_unbound_count": 0, "route_unbound": []}'
check "z: each check sentence names what it compares" 'sorted(k for k in j("stamps.json")["stage1"]["holders"] if k.endswith("_check")) == ["bound_check", "route_bound_check", "routed_leaf_check", "routed_open_check", "routed_prune_check", "window_check"] and all(w in j("stamps.json")["stage1"]["holders"]["routed_open_check"] for w in ("value_holders minus the resolved set", "segmentsFetched (objects opened", "value_holders plus token_only_fetched", "median", "probe phase'"'"'s s3GetWireBytes")) and all(w in j("stamps.json")["stage1"]["holders"]["window_check"] for w in ("segmentsFetched of every stage1-unrouted record", "== unrouted_fetched_expected", "token_only_fetched", "min_commit_token", "only answered (ok or incorrect) records are compared", "window_unchecked_timed_out")) and all(w in j("stamps.json")["stage1"]["holders"]["routed_prune_check"] for w in ("segmentsPrunedByLabelIndex of every answered (ok or incorrect) stage1-routed record", "== expected_routed_prunes", "routed_prune_unchecked_timed_out")) and all(w in j("stamps.json")["stage1"]["holders"]["routed_leaf_check"] for w in ("keyIndex phase", "s3GetRequests", "cacheHits")) and all(w in j("stamps.json")["stage1"]["holders"]["bound_check"] for w in ("series-level index", "not the label-value router", "value_holders", "LABEL_DICT", "the router'"'"'s bound"))'
check "z: the cold records are counted against the selected entries x repetitions in both passes" 'all(j("stamps.json")["stage1"][f"{w}_cold_records"] == {"applicable": True, "expected_records": 5, "records": 5, "records_short": 0, "basis": f"stage1.{w}_cold: records with a ravel_cost (runs - failed_runs) against entries x repetitions_per_entry"} for w in ("unrouted", "routed"))'
check "z: the query step's records keep their own label" 'all(r["pass_label"] == "background-folded" for r in j("diagnostics.json")["ravel_cost"])'
expect_log "z: the main report's provenance is marked non-comparable with its reason" "--config comparable=false --config comparability_reason=MB_STAGE1=1: ravel-server ran with ${UP_FLAGS} (not the default command line) through this report's passes"
if [ "$(grep '^metricsbench_report provenance ' "${LOG}" | grep -vc -- '--config diagnostic_regime=')" -eq 1 ] &&
  [ "$(grep '^metricsbench_report provenance ' "${LOG}" | grep -cE -- '--config diagnostic_regime=stage1-folded-(unrouted|routed) ')" -eq 2 ] &&
  [ "$(grep '^metricsbench_report provenance ' "${LOG}" | grep -vc -- '--config comparable=false')" -eq 0 ]; then
  pass "z: every provenance of the run carries comparable=false: the main one, both Stage 1 passes' and the cold passes'"
else
  fail "z: a provenance call lacks comparable=false: $(grep '^metricsbench_report provenance ' "${LOG}")"
fi

# z1: on ci the cold selection is empty, stamped not applicable in both passes.
MB_STAGE1=1 run_stage1 z1 ci
expect_rc z1 0
check "z1: ci runs every Stage 1 step" 'j("stamps.json")["steps_completed"][-6:] == ["stage1-fold","stage1-unrouted","stage1-leaves","stage1-restart","stage1-routed","stage1-holders"]'
check "z1: each routed record's per-value route figures: one __name__ pass, its cache hits, 3 parts covered, the (1 + n) x covering bound, nothing over it or beyond the ceiling" 'j("stage1-compare.json")["routed_values"] == [{"entry": i, "rep": 1, "n": 1, "leaf_gets": 0, "leaf_cache_hits": 2, "covering_parts": 3, "leaf_gets_bound": 6, "parts_beyond_ceiling": 0, "name_pruned_alone": True} for i in '"${CORPUS_IDS}"'] and {k: j("stage1-compare.json")[k] for k in ("routed_records_with_values", "routed_records_without_values", "routed_records_values_unreadable_count", "statements_leaf_gets_over_bound_count", "statements_leaf_gets_over_bound", "parts_beyond_ceiling_total")} == {"routed_records_with_values": len('"${CORPUS_IDS}"'), "routed_records_without_values": 0, "routed_records_values_unreadable_count": 0, "statements_leaf_gets_over_bound_count": 0, "statements_leaf_gets_over_bound": [], "parts_beyond_ceiling_total": 0} and "(1 + n) x covering_parts" in j("stage1-compare.json")["route_values_check"] and "routed_values" not in j("stamps.json")["stage1"]["compare"] and j("stamps.json")["stage1"]["compare"]["routed_records_with_values"] == len('"${CORPUS_IDS}"')'
check "z1: ci's cold passes are not applicable" 'j("stamps.json")["stage1"]["unrouted_cold"].startswith("not applicable: ") and j("stamps.json")["stage1"]["routed_cold"].startswith("not applicable: ")'
check "z1: ci's cold record counts are 0 of 0, naming the not-applicable stamp" 'all({k: v for k, v in j("stamps.json")["stage1"][f"{w}_cold_records"].items() if k != "basis"} == {"applicable": False, "expected_records": 0, "records": 0, "records_short": 0} and j("stamps.json")["stage1"][f"{w}_cold_records"]["basis"].startswith(f"stage1.{w}_cold is '"'"'not applicable: ") for w in ("unrouted", "routed"))'

# z2: a routed hash that differs is recorded, not fatal.
MB_STAGE1=1 STUB_ROUTED_HASH_DIFF=mb_selective_job_rate_sum run_stage1 z2 ci
expect_rc z2 0
check "z2: the differing entry is named with both hashes, the run passes" 'j("stage1-compare.json")["entries_differing"] == [{"entry": "mb_selective_job_rate_sum", "unrouted": ["blake3:mb_selective_job_rate_sum"], "routed": ["blake3:mb_selective_job_rate_sum-routed"]}] and j("stamps.json")["stage1"]["compare"]["entries_differing"] == ["mb_selective_job_rate_sum"] and j("stamps.json")["status"] == "passed"'

# z2b: an entry whose two passes carry the same two hashes is multi-hash, not differing.
MB_STAGE1=1 STUB_TWO_HASH_ENTRY=mb_selective_job_rate_sum run_stage1 z2b ci
expect_rc z2b 0
check "z2b: the two-hash entry is listed as multi-hash with its hashes, not as differing or equal" 'j("stage1-compare.json")["entries_multi_hash_count"] == 1 and j("stage1-compare.json")["entries_multi_hash"] == [{"entry": "mb_selective_job_rate_sum", "hashes": ["blake3:mb_selective_job_rate_sum", "blake3:mb_selective_job_rate_sum-rep2"]}] and j("stamps.json")["stage1"]["compare"]["entries_multi_hash"] == ["mb_selective_job_rate_sum"] and j("stage1-compare.json")["entries_differing_count"] == 0 and j("stage1-compare.json")["entries_differing"] == [] and j("stage1-compare.json")["entries_equal"] == len('"${CORPUS_IDS}"') - 1 and j("stage1-compare.json")["entries_compared"] == len('"${CORPUS_IDS}"')'

# z3: history without MB_STAGE1_ARMS=l1, and z3b: churn, are refused before
# anything starts.
MB_STAGE1=1 run_stage1 z3 history
expect_rc z3 65
expect_err "z3: the refusal names the profile and the arm it takes" "MB_STAGE1=1 with --profile history and MB_STAGE1_ARMS='': history runs the l1 arm alone (MB_STAGE1_ARMS=l1, no control arm)"
MB_STAGE1=1 run_stage1 z3b churn
expect_rc z3b 65
expect_err "z3b: the refusal names the profile and the ones it allows" "MB_STAGE1=1 with --profile churn: the Stage 1 lanes run on cardinality (the pre-registered run) and ci (its rehearsal) only; history runs the l1 arm alone (MB_STAGE1_ARMS=l1)"
expect_no_log "z3b: nothing brought up" "ravel.yml up -d"
expect_no_log "z3: nothing brought up" "ravel.yml up -d"

MB_STAGE1=yes run_stage1 z4 ci
expect_rc z4 64
expect_err "z4: a value other than 1 or 0 is a usage error" "MB_STAGE1 takes 1 (on) or 0 (off), got 'yes'"
run_case z5-off --profile history --bin-dir "${BIN}" --out-dir "${TMP}/z5-off/out" --anchor-ms "${ANCHOR}" --diagnostic-prometheus-max-samples 1000
rc_unset=$rc
MB_STAGE1=1 run_case z5 --profile history --bin-dir "${BIN}" --out-dir "${TMP}/z5/out" --anchor-ms "${ANCHOR}" --diagnostic-prometheus-max-samples 1000
expect_rc z5 64
if [ "${rc_unset}" -eq 0 ]; then pass "z5: the same diagnostic run without MB_STAGE1 exits 0"; else fail "z5: the diagnostic run without MB_STAGE1 exited ${rc_unset}"; fi
expect_err "z5: the diagnostic mode refuses MB_STAGE1" "MB_STAGE1=1 measures the folded Ravel passes"

MB_STAGE1=0 run_stage1 z6 ci
expect_rc z6 0
check "z6: MB_STAGE1=0 is off" 'j("stamps.json")["stage1"] == {"enabled": False} and j("stamps.json")["steps_completed"][-1] == "readback-folded"'

# z15: a routed record that failed is counted, not fatal; the band check catches it.
MB_STAGE1=1 STUB_ROUTED_FAILED_ENTRY=mb_selective_job_rate_sum run_stage1 z15 ci
expect_rc z15 0
check "z15: the failed record is counted in the routed pass, not as a missing segmentsPrunedByLabelIndex, its status differs from the unrouted pass and the entry has no hash" 'j("stage1-compare.json")["passes"]["routed"]["records_status_unexpected"] == 1 and j("stage1-compare.json")["passes"]["routed"]["records_answered_null_hash"] == 0 and j("stage1-compare.json")["passes"]["routed"]["records_label_index_null"] == 0 and j("stage1-compare.json")["passes"]["unrouted"]["records_status_unexpected"] == 0 and j("stage1-compare.json")["statements_status_differing"] == [{"entry": "mb_selective_job_rate_sum", "unrouted": ["ok"], "routed": ["failed: stub"]}] and "mb_selective_job_rate_sum" in j("stage1-compare.json")["entries_without_hash"]'

# z16: an unrouted record the label index pruned is counted.
MB_STAGE1=1 STUB_UNROUTED_PRUNED_ENTRY=mb_selective_job_rate_sum run_stage1 z16 ci
expect_rc z16 0
check "z16: one unrouted record pruned by the label index" 'j("stage1-compare.json")["passes"]["unrouted"]["records_pruned_by_label_index"] == 1 and j("stage1-compare.json")["passes"]["unrouted"]["segments_pruned_by_label_index"] == 2'

# z17: an unrouted segmentsFetched that is not unrouted_fetched_expected is a mismatch.
MB_STAGE1=1 STUB_HOLDERS_WINDOW_OFF=mb_selective_job_rate_sum run_stage1 z17 ci
expect_rc z17 0
check "z17: the statement named with its expected, named and window counts and the fetched figures" 'j("stamps.json")["stage1"]["holders"]["window_mismatches_count"] == 1 and j("stamps.json")["stage1"]["holders"]["window_mismatches"] == [{"id": "mb_selective_job_rate_sum", "unrouted_fetched_expected": 5, "named_in_window": 5, "segments_in_window": 10, "token_only_fetched": 0, "unrouted_fetched": [4]}] and j("stamps.json")["stage1"]["holders"]["window_unchecked_count"] == 0'

# z18: a statement with no count is unchecked, never a match.
MB_STAGE1=1 STUB_HOLDERS_WINDOW_NULL=mb_selective_job_rate_sum run_stage1 z18 ci
expect_rc z18 0
check "z18: the statement unchecked, none mismatched" 'j("stamps.json")["stage1"]["holders"]["window_unchecked_count"] == 1 and j("stamps.json")["stage1"]["holders"]["window_mismatches_count"] == 0'

# z20: an in-window object outside the name's postings (7 in the window, 4
# named, the unrouted pass fetching 4 and pruning 6) and a statement naming an
# absent metric (7 in the window, 0 named, fetching 0 and pruning 10) are both
# matches: segmentsFetched is compared with unrouted_fetched_expected, not
# fetched + pruned with segments_in_window.
MB_STAGE1=1 STUB_HOLDERS_NAMED_SPLIT=mb_single_gauge_instant STUB_ABSENT_ENTRY=mb_absent_instant run_stage1 z20 ci
expect_rc z20 0
check "z20: both statements carry their split figures, none mismatched or unchecked" '[{k: s[k] for k in ("segments_in_window", "named_in_window", "unrouted_fetched_expected")} for s in j("stamps.json")["stage1"]["holders"]["statements"] if s["id"] in ("mb_absent_instant", "mb_single_gauge_instant")] == [{"segments_in_window": 7, "named_in_window": 0, "unrouted_fetched_expected": 0}, {"segments_in_window": 7, "named_in_window": 4, "unrouted_fetched_expected": 4}] and j("stamps.json")["stage1"]["holders"]["window_mismatches_count"] == 0 and j("stamps.json")["stage1"]["holders"]["window_unchecked_count"] == 0'

# z21: a statement incorrect in both passes (a 1-ULP gap the oracle reads as
# incorrect) is an answered status that routing did not change.
MB_STAGE1=1 STUB_INCORRECT_ENTRY=mb_single_counter_rate run_stage1 z21 ci
expect_rc z21 0
check "z21: incorrect in both passes is no status difference and no unexpected status" 'j("stage1-compare.json")["statements_status_differing_count"] == 0 and all(j("stage1-compare.json")["passes"][w]["records_status_unexpected"] == 0 and j("stage1-compare.json")["passes"][w]["records_answered"] == len('"${CORPUS_IDS}"') for w in ("unrouted", "routed")) and j("stage1-compare.json")["entries_differing_count"] == 0'

# z22: a status the routed pass changes is a row 9 difference, though both are answered.
MB_STAGE1=1 STUB_ROUTED_STATUS_ENTRY=mb_single_counter_rate run_stage1 z22 ci
expect_rc z22 0
check "z22: the entry named with both status sets" 'j("stage1-compare.json")["statements_status_differing"] == [{"entry": "mb_single_counter_rate", "unrouted": ["ok"], "routed": ["incorrect"]}] and j("stamps.json")["stage1"]["compare"]["statements_status_differing"] == ["mb_single_counter_rate"] and j("stage1-compare.json")["passes"]["routed"]["records_status_unexpected"] == 0'

# z25: a routed segmentsPrunedByLabelIndex that is not expected_routed_prunes is a mismatch.
MB_STAGE1=1 STUB_HOLDERS_PRUNES_OFF=mb_selective_job_rate_sum run_stage1 z25 ci
expect_rc z25 0
check "z25: the statement named with its expected prunes, value holders and the routed figures" 'j("stamps.json")["stage1"]["holders"]["routed_prune_mismatches_count"] == 1 and j("stamps.json")["stage1"]["holders"]["routed_prune_mismatches"] == [{"id": "mb_selective_job_rate_sum", "expected_routed_prunes": 2, "value_holders": 2, "routed_pruned_by_label_index": [3]}] and j("stamps.json")["stage1"]["holders"]["routed_prune_unchecked_count"] == 0'

# z26: a routed record of a route_bound statement whose keyIndex phase read no
# leaf is counted; a statement that is not route_bound is not.
MB_STAGE1=1 STUB_ROUTED_LEAF_UNREAD_ENTRY=mb_single_counter_rate run_stage1 z26 ci
expect_rc z26 0
check "z26: the statement named with its unread record count" 'j("stamps.json")["stage1"]["holders"]["routed_leaf_unread_count"] == 1 and j("stamps.json")["stage1"]["holders"]["routed_leaf_unread"] == [{"id": "mb_single_counter_rate", "records": 1}]'
MB_STAGE1=1 STUB_ROUTED_LEAF_UNREAD_ENTRY=mb_selective_error_ratio STUB_HOLDERS_UNBOUND=mb_selective_error_ratio run_stage1 z26u ci
expect_rc z26u 0
check "z26u: no unread record counted for a statement that is not route_bound" 'j("stamps.json")["stage1"]["holders"]["routed_leaf_unread_count"] == 0 and j("stamps.json")["stage1"]["holders"]["routed_prune_unchecked_count"] == 0'

# z27: the figures of metricsbench-nightly run 42495422937 (ci, stage1=true),
# copied from its out-dir as issue #3968's fix round 3 quotes them: 8 L0
# objects; mb_absent_selective_labels names a metric no object holds (0 named,
# 0 holders), and both passes' records fetched 4 and pruned 8, the 4 L0 objects
# its 4 shards' min_commit_tokens name, which the resolve adds whatever their
# metric; every routed record says segmentsPrunedByLabelIndex 0, since every
# ci object's LABEL_DICT holds every probed value (value holders = named);
# mb_single_counter_rate's routed keyIndex phase shows 10 cache hits and
# mb_selective_job_rate_sum's 4, both with 0 GETs; three statements name 8
# objects with 2 holders. The run quoted no keyIndex figure for the other
# routed records; they are given mb_selective_job_rate_sum's. The absent
# statement's routed record reads no leaf: its snapshot holds only the token
# objects, which carry no part, so the engine does not route it.
cat >"${TMP}/run-42495422937.json" <<'JSON'
{"holders": {
   "report": {"objects_l0": 8, "objects_l1": 0, "min_commit_tokens": 4,
              "token_objects": ["t/h1/m/l0/s0", "t/h1/m/l0/s1", "t/h1/m/l0/s2", "t/h1/m/l0/s3"],
              "tokens_unmatched": []},
   "statements": {
     "*": {"segments_in_window": 8, "named_in_window": 8, "name_pruned": true, "token_only_fetched": 0,
           "unrouted_fetched_expected": 8, "value_holders": 8, "expected_routed_prunes": 0},
     "mb_absent_selective_labels": {"named_in_window": 0, "token_only_fetched": 4, "unrouted_fetched_expected": 4,
                                    "holders": 0, "value_holders": 0, "expected_routed_prunes": 0},
     "mb_single_counter_rate": {"holders": 2},
     "mb_single_gauge_instant": {"holders": 2},
     "mb_selective_job_rate_sum": {"holders": 2}}},
 "records": {
   "folded-unrouted": {
     "*": {"segmentsFetched": 8, "segmentsPruned": 0, "segmentsPrunedByLabelIndex": 0},
     "mb_absent_selective_labels": {"segmentsFetched": 4, "segmentsPruned": 8}},
   "folded-routed": {
     "*": {"segmentsFetched": 8, "segmentsPruned": 0, "segmentsPrunedByLabelIndex": 0,
           "keyIndex": {"s3GetRequests": 0, "cacheHits": 4}},
     "mb_absent_selective_labels": {"segmentsFetched": 4, "segmentsPruned": 8,
                                    "keyIndex": {"s3GetRequests": 0, "cacheHits": 0}},
     "mb_single_counter_rate": {"keyIndex": {"s3GetRequests": 0, "cacheHits": 10}}}}}
JSON
MB_STAGE1=1 STUB_RUN_FIGURES="${TMP}/run-42495422937.json" run_stage1 z27 ci
expect_rc z27 0
check "z27: the absent statement expects its 4 token objects and fetched them" '[{k: s[k] for k in ("named_in_window", "token_only_fetched", "unrouted_fetched_expected", "value_holders", "expected_routed_prunes", "routed_pruned_by_label_index")} for s in j("stamps.json")["stage1"]["holders"]["statements"] if s["id"] == "mb_absent_selective_labels"] == [{"named_in_window": 0, "token_only_fetched": 4, "unrouted_fetched_expected": 4, "value_holders": 0, "expected_routed_prunes": 0, "routed_pruned_by_label_index": [0]}]'
check "z27: no window or prune mismatch, nothing unchecked, no unread leaf, 4 token objects" 'all(j("stamps.json")["stage1"]["holders"][k] == 0 for k in ("window_mismatches_count", "window_unchecked_count", "routed_prune_mismatches_count", "routed_prune_unchecked_count", "routed_leaf_unread_count")) and j("stamps.json")["stage1"]["holders"]["token_objects"] == 4 and j("stamps.json")["stage1"]["holders"]["min_commit_tokens"] == 4'
check "z27: the routed pass pruned nothing by the label index" 'j("stage1-compare.json")["passes"]["routed"]["records_pruned_by_label_index"] == 0'

# z30: a routed record whose two passes issued 7 leaf GETs over 2 covered
# parts (bound (1 + 2) x 2 = 6) with a part beyond the ceiling, and one whose
# labelIndexValues carries no whole-number figure.
cat >"${TMP}/run-values.json" <<'JSON'
{"holders": {"report": {}, "statements": {}},
 "records": {"folded-routed": {
   "mb_selective_job_rate_sum": {"labelIndexValues": [
     {"labels": ["__name__"], "valueKey8": "00112233445566aa", "leafGetRequests": 5, "leafWireBytes": 900,
      "leafCacheHits": 0, "partsCovered": 2, "partsUncovered": 0, "partsBeyondCeiling": 0, "leavesRejected": 0,
      "reservationsRefused": 0, "skippedByBudget": 0, "segmentsPruned": 1, "segmentsPrunedAlone": 0},
     {"labels": ["job"], "valueKey8": "00112233445566bb", "leafGetRequests": 2, "leafWireBytes": 300,
      "leafCacheHits": 1, "partsCovered": 2, "partsUncovered": 0, "partsBeyondCeiling": 1, "leavesRejected": 0,
      "reservationsRefused": 0, "skippedByBudget": 0, "segmentsPruned": 3, "segmentsPrunedAlone": 2}]},
   "mb_single_counter_rate": {"labelIndexValues": [{"labels": ["__name__"], "leafGetRequests": "1"}]}}}}
JSON
MB_STAGE1=1 STUB_RUN_FIGURES="${TMP}/run-values.json" run_stage1 z30 ci
expect_rc z30 0
check "z30: the over-bound record's figures, its __name__ pass pruned nothing alone" '[v for v in j("stage1-compare.json")["routed_values"] if v["entry"] == "mb_selective_job_rate_sum"] == [{"entry": "mb_selective_job_rate_sum", "rep": 1, "n": 2, "leaf_gets": 7, "leaf_cache_hits": 1, "covering_parts": 2, "leaf_gets_bound": 6, "parts_beyond_ceiling": 1, "name_pruned_alone": False}]'
check "z30: the statement over its bound, the part beyond the ceiling and the unreadable record are counted" '{k: j("stage1-compare.json")[k] for k in ("routed_records_with_values", "routed_records_values_unreadable_count", "routed_records_values_unreadable", "statements_leaf_gets_over_bound_count", "statements_leaf_gets_over_bound", "parts_beyond_ceiling_total")} == {"routed_records_with_values": len('"${CORPUS_IDS}"') - 1, "routed_records_values_unreadable_count": 1, "routed_records_values_unreadable": [{"entry": "mb_single_counter_rate", "rep": 1}], "statements_leaf_gets_over_bound_count": 1, "statements_leaf_gets_over_bound": ["mb_selective_job_rate_sum"], "parts_beyond_ceiling_total": 1} and j("stamps.json")["stage1"]["compare"]["routed_records_values_unreadable"] == ["mb_single_counter_rate"]'

# --- za: the Stage 1 arms (issue #3969) -----------------------------------------------
CONTROL_COMMIT="$(printf 'd%.0s' {1..40})"
# za: every arm on: each arm's steps after stage1-holders, in order. The
# erasure reference pass (the corpus without the subject's series, routed)
# is pruned by the label index and answers one entry differently from the
# routed pass, and the pending pass answers as the reference does.
cat >"${TMP}/run-arms.json" <<'JSON'
{"holders": {"report": {}, "statements": {}},
 "records": {"folded-erasure-reference": {"*": {"segmentsPrunedByLabelIndex": 3},
                                          "mb_selective_job_rate_sum": {"result_hash": "blake3:mb_selective_job_rate_sum-erased"}},
             "folded-erasure-pending": {"mb_selective_job_rate_sum": {"result_hash": "blake3:mb_selective_job_rate_sum-erased"}}}}
JSON
MB_STAGE1=1 MB_STAGE1_ARMS=extra-hour,l1,erasure MB_CONTROL_IMAGE="${CONTROL_IMAGE}" MB_CONTROL_SOURCE_COMMIT="${CONTROL_COMMIT}" \
  STUB_RUN_FIGURES="${TMP}/run-arms.json" run_stage1 za ci
expect_rc za 0

check "za: the arm steps follow stage1-holders in order, the control's between stage1-unrouted and stage1-leaves" 'j("stamps.json")["steps_completed"][j("stamps.json")["steps_completed"].index("stage1-fold"):] == ["stage1-fold","stage1-unrouted","stage1-control","stage1-control-restore","stage1-leaves","stage1-restart","stage1-routed","stage1-holders","stage1-extra-hour-ingest","stage1-extra-hour-fold-on","stage1-extra-hour-fold-off","stage1-extra-hour","stage1-l1-compact","stage1-l1-fold","stage1-l1","stage1-erasure-reference","stage1-erasure-submit","stage1-erasure-pending","stage1-erasure-rewrite","stage1-erasure-fold","stage1-erasure"] and j("stamps.json")["status"] == "passed"'
check "za: every arm stamped on" 'j("stamps.json")["stage1"]["arms"] == {"control": True, "extra_hour": True, "l1": True, "erasure": True}'
# The stub's control image takes the opt-in (an image built before issue
# #4145), so its unrouted flags carry no label index flag.
if python3 -I - "${LOG}" "${IMAGE}" "${CONTROL_IMAGE}" "${UNROUTED_FLAGS}" "${ROUTED_FLAGS}" <<'PY'; then
import re, sys
lines = open(sys.argv[1]).read().splitlines()
main, control, unrouted, routed = sys.argv[2:6]
want = [(unrouted, main), (unrouted, main), ("--disable-fold --fold-key-index-leaves", control), (unrouted, main),
        (routed, main), (routed, main), (routed, main)]
flags = [l.split("=", 1)[1] for l in lines if l.startswith("docker-env recreate ")]
images = [l.split("=", 1)[1] for l in lines if l.startswith("docker-image recreate ")]
folds = [re.search(r" catalog fold --tenant \S+ --shards \S+ (.*)$", l).group(1)
         for l in lines if l.startswith("docker compose ") and " catalog fold " in l]
leafy = "--signal metrics --writers-stopped --key-index-leaves --json"
ok = (list(zip(flags, images)) == want
      and folds[3:] == [leafy, "--signal metrics --writers-stopped --json", leafy, leafy])
if not ok:
    print(list(zip(flags, images)), folds)
sys.exit(0 if ok else 1)
PY
  pass "za: seven recreates, the control's alone on the control image, and the arm folds with their listed flags, the leaf-on extra-hour fold first"
else
  fail "za: the recreates or the arm folds are not the listed ones"
fi
if python3 -I - "${LOG}" <<'PY'; then
import re, sys
lines = open(sys.argv[1]).read().splitlines()
def first(pred):
    return next((i for i, l in enumerate(lines) if pred(l)), -1)
ingest = first(lambda l: l.startswith("metricsbench_ingest ") and " --steps " in l)
def cp(l):
    m = re.search(r" s3 cp (?:--recursive )?(\S+) (\S+)", l)
    return (m.group(1), m.group(2)) if m else ("", "")
def save(name):
    return first(lambda l: cp(l)[0].startswith("s3://") and cp(l)[1].startswith(f"/stage1-s3/{name}/"))
def restore(name):
    return first(lambda l: cp(l)[0].startswith(f"/stage1-s3/{name}/") and cp(l)[1].startswith("s3://"))
def fold(leafy, after):
    return next((i for i, l in enumerate(lines) if i > after and " catalog fold " in l and " --writers-stopped " in l
                 and (" --key-index-leaves " in l) == leafy), -1)
rebuild = first(lambda l: " --rebuild-key-index " in l)
fold_on = fold(True, ingest)
fold_off = fold(False, ingest)
sleep = next((i for i, l in enumerate(lines) if i > fold_off and l.startswith("stubsleep ")), -1)
compact = first(lambda l: " compact-tenant " in l)
l1 = first(lambda l: "--pass-label folded-l1" in l)
submit = first(lambda l: " erase submit " in l and "--matcher instance=metricsbench-instance-0" in l)
pending = first(lambda l: "--pass-label folded-erasure-pending" in l)
maintain = first(lambda l: " --mode maintain " in l)
seal_wait = next((i for i, l in enumerate(lines) if i > maintain and l.startswith("stubsleep ")), -1)
status_ = first(lambda l: " erase status " in l)
order = dict(save_leafless=save("head-leafless"), rebuild=rebuild, save_routed=save("head-routed"), ingest=ingest,
             restore_routed=restore("head-routed"), fold_on=fold_on, save_fold_on=save("head-fold-on"),
             restore_leafless=restore("head-leafless"), fold_off=fold_off, restore_fold_on=restore("head-fold-on"),
             sleep=sleep, compact=compact, l1=l1, submit=submit, pending=pending, maintain=maintain,
             seal_wait=seal_wait, status=status_)
ok = list(order.values()) == sorted(order.values()) and min(order.values()) >= 0
if not ok:
    print(order)
sys.exit(0 if ok else 1)
PY
  pass "za: leafless HEAD saved, the leaf rebuild, routed HEAD saved, extra-hour ingest, routed HEAD put back, the leaf-on fold, its HEAD saved, leafless HEAD put back, the leaf-off fold, the leaf-on HEAD put back, the wait for the seal, compact-tenant, the l1 pass, erase submit, the pending pass, the maintain container, the wait for the erasure's seal, erase status"
else
  fail "za: the arm calls are not in their order"
fi
check "za: the leaf-on fold started from the routed HEAD, the leaf-off fold from the leafless one with no switch-off over leaves, both from the same watermark, the leaf build only in the leaf-on fold" 'j("stamps.json")["stage1"]["extra_hour"]["start_mismatches"] == 0 and set(j("stamps.json")["stage1"]["extra_hour"]["head_sha256"]) == {"fold_off_start", "fold_on_start", "after"} and len(set(j("stamps.json")["stage1"]["extra_hour"]["head_sha256"].values())) == 3 and j("stamps.json")["stage1"]["extra_hour"]["fold_off"]["key_index_switch_off_over_leaves"] is False and j("stamps.json")["stage1"]["extra_hour"]["fold_off"]["put_requests"] == 3 == j("stamps.json")["stage1"]["extra_hour"]["fold_on"]["put_requests"] and j("stamps.json")["stage1"]["extra_hour_fold_off"]["key_index_leaves_written"] == 0 and j("stamps.json")["stage1"]["extra_hour_fold_on"]["key_index_leaves_written"] == 2 and j("stamps.json")["stage1"]["extra_hour"]["watermark_hour"] == 490002 and "wall_ratio_on_off errs high" in j("stamps.json")["stage1"]["extra_hour"]["method"]'
check "za: the extra hour's tail objects, leaf bytes over the bytes of the objects its tail parts cover and its one covered tail part" '{k: j("stamps.json")["stage1"]["extra_hour"][k] for k in ("tail_objects", "tail_data_bytes", "leaf_bytes", "leaf_bytes_denominator_objects", "leaf_bytes_denominator", "leaf_bytes_ratio", "tail_parts", "repartitioned_parts", "uncovered_tail_parts_count")} == {"tail_objects": 30, "tail_data_bytes": 3000, "leaf_bytes": 10, "leaf_bytes_denominator_objects": 30, "leaf_bytes_denominator": 3000, "tail_parts": 1, "repartitioned_parts": 0, "leaf_bytes_ratio": 10 / 3000, "uncovered_tail_parts_count": 0}'
check "za: the control pass ran on the control image and compares GETs, bytes and latency per statement" 'j("stamps.json")["stage1"]["control"]["fold_state"].endswith("; image '"${CONTROL_IMAGE}"'") and j("stamps.json")["stage1"]["control_image"]["control"]["source_commit"] == "'"${CONTROL_COMMIT}"'" and {k: j("stage1-control-compare.json")[k] for k in ("statements_compared", "statements_more_gets_count", "statements_more_bytes_count", "statements_unchecked_count", "statements_slower_count", "latency_ratio_max")} == {"statements_compared": len('"${CORPUS_IDS}"'), "statements_more_gets_count": 0, "statements_more_bytes_count": 0, "statements_unchecked_count": 0, "statements_slower_count": 0, "latency_ratio_max": 1.0}'
check "za: compact-tenant's counters, the L1 objects listed and the l1 pass equal to the routed one" 'j("stamps.json")["stage1"]["l1_compact"]["compacted"] == 2 and j("stamps.json")["stage1"]["l1_compact"]["failed"] == 0 and j("stamps.json")["stage1"]["l1_compact"]["held_reader_bound"] == 0 and j("stamps.json")["stage1"]["l1_objects"]["l1_objects"] == 100 and j("stage1-l1-compare.json")["entries_compared"] == len('"${CORPUS_IDS}"') == j("stage1-l1-compare.json")["entries_equal"]'
check "za: the erasure names its subject, the rewrite's state and path, every listed key replaced in all three hours (one rewrite output per shard and hour), the four overlapping parts all gone with no stale leaf, and leaves the sweep unchecked" 'j("stamps.json")["stage1"]["erasure_submit"]["matcher"] == "instance=\"metricsbench-instance-0\"" and j("stamps.json")["stage1"]["erasure_rewrite"]["state"] == "COMPLETED" and j("stamps.json")["stage1"]["erasure_rewrite"]["deferral_cause"] == "none (completed cleanly)" and "dropped_total" not in j("stamps.json")["stage1"]["erasure_rewrite"] and j("stamps.json")["stage1"]["erasure_rewrite"]["path"].startswith("a one-off ravel-server --mode maintain container") and {k: j("stamps.json")["stage1"]["erasure_leaves"][k] for k in ("parts_before", "parts_after", "objects_before", "objects_after", "hours_before_count", "keys_surviving_count", "keys_surviving", "erased_hours_count", "erased_hours", "overlapping_parts_count", "carried_over_parts_count", "stale_leaves_count")} == {"parts_before": 4, "parts_after": 4, "objects_before": 300, "objects_after": 6, "hours_before_count": 3, "keys_surviving_count": 0, "keys_surviving": [], "erased_hours_count": 3, "erased_hours": [{"hour": 490000, "keys_before": 150, "keys_gone": 150, "keys_new": 2}, {"hour": 490001, "keys_before": 120, "keys_gone": 120, "keys_new": 2}, {"hour": 490002, "keys_before": 30, "keys_gone": 30, "keys_new": 2}], "overlapping_parts_count": 4, "carried_over_parts_count": 0, "stale_leaves_count": 0} and j("stamps.json")["stage1"]["erasure_sweep"].startswith("not checked: ") and j("stage1-erasure-compare.json")["base"] == "erasure_reference" and j("stage1-erasure-compare.json")["other"] == "erasure_pending" and j("stage1-erasure-compare.json")["entries_differing_count"] == 0'
check "za: the subject compare: the reference pass pruned by the label index as the routed pass did, one entry answered without the subject's series, and the reference snapshot stamped changed by the extra-hour and l1 arms" 'j("stamps.json")["stage1"]["erasure_reference_snapshot"].startswith("changed: extra-hour, l1 (") and j("stage1-erasure-subject.json")["base"] == "routed" and j("stage1-erasure-subject.json")["other"] == "erasure_reference" and j("stage1-erasure-subject.json")["other_records_pruned_by_label_index"] == len('"${CORPUS_IDS}"') and j("stage1-erasure-subject.json")["label_index_prune_mismatch_count"] == 0 and j("stage1-erasure-subject.json")["entries_differing_count"] == 1'
check "za: the seal wait, from the hour holding submit + 300 s, and the maintain container's flags, user and start time are stamped" 'set(j("stamps.json")["stage1"]["erasure_seal_wait"]) == {"submitted_unix_s", "deadline_unix_s", "sleep_s", "waited_s", "basis"} and j("stamps.json")["stage1"]["erasure_seal_wait"]["deadline_unix_s"] == ((j("stamps.json")["stage1"]["erasure_seal_wait"]["submitted_unix_s"] + 300) // 3600 + 1) * 3600 + 3900 and set(j("stamps.json")["stage1"]["erasure_maintain"]) == {"command", "user", "started_unix_s", "note"} and j("stamps.json")["stage1"]["erasure_maintain"]["command"].startswith("ravel-server --mode maintain --store s3 ") and "--maintain-key-file /maintain.key" in j("stamps.json")["stage1"]["erasure_maintain"]["command"] and j("stamps.json")["stage1"]["erasure_maintain"]["user"] == "'"$(id -u):$(id -g)"'" and j("stamps.json")["stage1"]["erasure_maintain"]["started_unix_s"] >= j("stamps.json")["stage1"]["erasure_seal_wait"]["submitted_unix_s"] and "no ravel-server flag turns compaction off" in j("stamps.json")["stage1"]["erasure_maintain"]["note"]'
expect_log "za: the maintain container runs as the invoking user, so it can read the 0600 key file" "run -d --no-deps --user $(id -u):$(id -g) --name metricsbench-stage1-maintain --entrypoint /usr/local/bin/ravel-server"
check "za: l1 is stamped not measured" 'isinstance(j("stamps.json")["stage1"]["l1_not_measured"], str) and j("stamps.json")["stage1"]["l1_not_measured"] != ""'
if key_mount="$(grep '^docker compose .* --mode maintain ' "${LOG}" | grep -oE -- '-v [^ ]+:/maintain.key:ro' | sed -e 's/^-v //' -e 's/:\/maintain.key:ro$//')" &&
  [ -n "${key_mount}" ] && [ "${key_mount#"${OUT}"}" = "${key_mount}" ] && [ ! -e "${key_mount}" ]; then
  pass "za: the maintain record key lives outside the out dir and is gone once the step ends"
else
  fail "za: the maintain record key mount '${key_mount:-}' is under ${OUT} or still exists"
fi

# zb-ze: each arm alone runs its own steps only, with figures its bands
# reject (the band checks are under stage1-check.sh below). zb: a control
# image whose records issue fewer GETs and bytes and answer in 1 ms.
cat >"${TMP}/run-control.json" <<'JSON'
{"holders": {"report": {}, "statements": {}},
 "records": {"folded-control": {"*": {"latency_ms": 1, "phases": [
   {"name": "scan", "requests": 1, "phase": "scan", "s3GetRequests": 0, "s3GetWireBytes": 50}]}}}}
JSON
MB_STAGE1=1 MB_CONTROL_IMAGE="${CONTROL_IMAGE}" MB_CONTROL_SOURCE_COMMIT="${CONTROL_COMMIT}" \
  STUB_RUN_FIGURES="${TMP}/run-control.json" run_stage1 zb ci
expect_rc zb 0
check "zb: the control's steps alone, between stage1-unrouted and stage1-leaves" 'j("stamps.json")["steps_completed"][-7:] == ["stage1-unrouted","stage1-control","stage1-control-restore","stage1-leaves","stage1-restart","stage1-routed","stage1-holders"] and j("stamps.json")["stage1"]["arms"] == {"control": True, "extra_hour": False, "l1": False, "erasure": False}'
check "zb: every statement 12.5x the control's latency with no spread is slower" 'j("stage1-control-compare.json")["statements_slower_count"] == len('"${CORPUS_IDS}"') and j("stage1-control-compare.json")["latency_ratio_max"] == 12.5 and j("stage1-control-compare.json")["entries"][0]["control"]["latency_ms_spread"] == 0'
# zb2: the unrouted median 12.5 ms is about 6% above the control's 11.8 ms,
# whose two reps (11.0 and 12.6 ms) spread wider than that excess.
cat >"${TMP}/run-control-spread.json" <<'JSON'
{"holders": {"report": {}, "statements": {}},
 "records": {"folded-control": {"*": {"latency_ms": 11.0}}},
 "rep2": {"folded-control": {"*": {"latency_ms": 12.6}}}}
JSON
MB_STAGE1=1 MB_CONTROL_IMAGE="${CONTROL_IMAGE}" MB_CONTROL_SOURCE_COMMIT="${CONTROL_COMMIT}" \
  STUB_RUN_FIGURES="${TMP}/run-control-spread.json" run_stage1 zb2 ci
expect_rc zb2 0
check "zb2: a 6% excess inside the control's spread is not slower" 'j("stage1-control-compare.json")["statements_slower_count"] == 0 and abs(j("stage1-control-compare.json")["entries"][0]["control"]["latency_ms_spread"] - 1.6) < 1e-9 and abs(j("stage1-control-compare.json")["latency_ratio_max"] - 12.5 / 11.8) < 1e-9'
# zc: an extra hour whose leaves are a third of its data bytes, on a tail
# part whose leaf leaves an entry uncovered.
MB_STAGE1=1 MB_STAGE1_ARMS=extra-hour STUB_EXTRA_LEAF_BYTES=1000 STUB_EXTRA_UNCOVERED=1 run_stage1 zc ci
expect_rc zc 0
check "zc: the extra hour's steps alone, after stage1-holders" 'j("stamps.json")["steps_completed"][-5:] == ["stage1-holders","stage1-extra-hour-ingest","stage1-extra-hour-fold-on","stage1-extra-hour-fold-off","stage1-extra-hour"] and j("stamps.json")["stage1"]["arms"] == {"control": False, "extra_hour": True, "l1": False, "erasure": False}'
check "zc: the uncovered tail part is named" 'j("stamps.json")["stage1"]["extra_hour"]["uncovered_tail_parts_count"] == 1 and j("stamps.json")["stage1"]["extra_hour"]["leaf_bytes_ratio"] == 1000 / 3000'
# zc2: a tail part whose range reaches back over every ingest hour: the
# leaves index all 300 objects (30000 bytes), not only the 30 new ones.
MB_STAGE1=1 MB_STAGE1_ARMS=extra-hour STUB_TAIL_SPAN=1 STUB_EXTRA_LEAF_BYTES=200 run_stage1 zc2 ci
expect_rc zc2 0
check "zc2: the leaf bytes ratio is over the union of the objects the tail part covers" '{k: j("stamps.json")["stage1"]["extra_hour"][k] for k in ("tail_objects", "tail_data_bytes", "leaf_bytes", "leaf_bytes_denominator_objects", "leaf_bytes_denominator", "leaf_bytes_ratio")} == {"tail_objects": 30, "tail_data_bytes": 3000, "leaf_bytes": 200, "leaf_bytes_denominator_objects": 300, "leaf_bytes_denominator": 30000, "leaf_bytes_ratio": 200 / 30000}'
# zc3: the leaf-on fold also re-encodes part 2, over the routed hours
# 490000..=490001: both new parts are tail parts, the re-encoded one counted
# as repartitioned, and the denominator covers every hour they span.
MB_STAGE1=1 MB_STAGE1_ARMS=extra-hour STUB_EXTRA_REENCODE=1 run_stage1 zc3 ci
expect_rc zc3 0
check "zc3: a re-encoded old part is a tail part, repartitioned, and its hours are in the denominator" '{k: j("stamps.json")["stage1"]["extra_hour"][k] for k in ("tail_parts", "repartitioned_parts", "repartitioned_parts_keys", "leaf_bytes_denominator_objects", "leaf_bytes_denominator", "uncovered_tail_parts_count")} == {"tail_parts": 2, "repartitioned_parts": 1, "repartitioned_parts_keys": ["t/h1/m/catalog/part-2-x"], "leaf_bytes_denominator_objects": 300, "leaf_bytes_denominator": 30000, "uncovered_tail_parts_count": 0}'
# zd: an L1 pass whose hash differs on one entry and that failed on another.
cat >"${TMP}/run-l1.json" <<'JSON'
{"holders": {"report": {}, "statements": {}},
 "records": {"folded-l1": {
   "mb_selective_job_rate_sum": {"result_hash": "blake3:mb_selective_job_rate_sum-l1"},
   "mb_single_counter_rate": {"status": "failed: stub", "result_hash": null}}}}
JSON
MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_RUN_FIGURES="${TMP}/run-l1.json" run_stage1 zd ci
expect_rc zd 0
check "zd: the l1 steps alone, after stage1-holders, with compact-tenant waiting for the seal" 'j("stamps.json")["steps_completed"][-4:] == ["stage1-holders","stage1-l1-compact","stage1-l1-fold","stage1-l1"] and j("stamps.json")["stage1"]["arms"] == {"control": False, "extra_hour": False, "l1": True, "erasure": False}'
expect_log "zd: the wait before compact-tenant goes through the sleep" "stubsleep "
# zd2: zd with one bucket held over a reader bound: the stamp records the
# hold, then the step fails, since the run compacted fewer buckets than
# planned.
MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_COMPACT_HELD=1 STUB_RUN_FIGURES="${TMP}/run-l1.json" run_stage1 zd2 ci
expect_rc zd2 70
expect_err "zd2: the held bucket fails the step" "step stage1-l1-compact failed: compact-tenant held 1 bucket(s) (held_reader_bound: 1): the run compacted fewer buckets than planned"
check "zd2: stage1-l1-compact named, the hold and the compacted count stamped, no fold after it" 'j("stamps.json")["failed_step"] == "stage1-l1-compact" and j("stamps.json")["stage1"]["l1_compact"]["held_reader_bound"] == 1 and j("stamps.json")["stage1"]["l1_compact"]["compacted"] == 2 and "stage1-l1-fold" not in j("stamps.json")["steps_completed"]'
# zd3: zd on an image whose compact-tenant prints no held_reader_bound line:
# the parser exits 3 naming the line and the run exits 70.
MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_COMPACT_HELD=absent STUB_RUN_FIGURES="${TMP}/run-l1.json" run_stage1 zd3 ci
expect_rc zd3 70
expect_err "zd3: the missing counter fails the step" "step stage1-l1-compact failed: stage1-l1-compact.txt carries 0 'held_reader_bound:' lines, want 1 whole number"
check "zd3: the stamp is the parser's line" 'j("stamps.json")["stage1"]["l1_compact"] == "failed: stage1-l1-compact.txt carries 0 '"'"'held_reader_bound:'"'"' lines, want 1 whole number"'
# ze: an erasure-pending pass the label index pruned, with one record
# carrying no prune figure, a reference pass pruning fewer segments than the
# routed pass, and a post-erasure snapshot whose rewritten parts still
# reference the pre-erasure leaves.
cat >"${TMP}/run-erasure.json" <<'JSON'
{"holders": {"report": {}, "statements": {}},
 "records": {"folded-erasure-reference": {"*": {"segmentsPrunedByLabelIndex": 2}},
             "folded-erasure-pending": {"*": {"segmentsPrunedByLabelIndex": 2},
                                        "mb_single_counter_rate": {"segmentsPrunedByLabelIndex": null}}}}
JSON
MB_STAGE1=1 MB_STAGE1_ARMS=erasure STUB_ERASURE_STALE=1 STUB_RUN_FIGURES="${TMP}/run-erasure.json" run_stage1 ze ci
expect_rc ze 0
check "ze: the erasure steps alone, after stage1-holders" 'j("stamps.json")["steps_completed"][-7:] == ["stage1-holders","stage1-erasure-reference","stage1-erasure-submit","stage1-erasure-pending","stage1-erasure-rewrite","stage1-erasure-fold","stage1-erasure"] and j("stamps.json")["stage1"]["arms"] == {"control": False, "extra_hour": False, "l1": False, "erasure": True}'
check "ze: each rewritten part still referencing its pre-erasure leaf is named" 'j("stamps.json")["stage1"]["erasure_leaves"]["carried_over_parts_count"] == 0 and j("stamps.json")["stage1"]["erasure_leaves"]["stale_leaves"] == [{"part_before": f"t/h1/m/catalog/part-{i}", "part_after": f"t/h1/m/catalog/part-{i}-e", "leaf": f"t/h1/m/ki/{i}-v", "field": "label_value"} for i in range(3)]'
check "ze: the reference's prunes against the routed pass's, per entry, on a reference snapshot stamped routed, and the pending record with no prune figure" 'j("stamps.json")["stage1"]["erasure_reference_snapshot"] == "routed" and j("stage1-erasure-subject.json")["label_index_prune_mismatch_count"] == len('"${CORPUS_IDS}"') and j("stage1-erasure-subject.json")["label_index_prune_mismatch"][0] == {"entry": j("stage1-erasure-subject.json")["label_index_prune_mismatch"][0]["entry"], "routed": [3], "erasure_reference": [2]} and j("stage1-erasure-compare.json")["other_records_label_index_null"] == 1 and j("stage1-erasure-compare.json")["other_records_pruned_by_label_index"] == len('"${CORPUS_IDS}"') - 1'

# zf: the switches are refused before anything starts.
MB_STAGE1=1 MB_CONTROL_IMAGE="stub/ravel-control:latest" MB_CONTROL_SOURCE_COMMIT="${CONTROL_COMMIT}" run_stage1 zf1 ci
expect_rc zf1 65
expect_err "zf1: a control image with no digest is refused" "refused: MB_CONTROL_IMAGE 'stub/ravel-control:latest' carries no @sha256: digest"
expect_no_log "zf1: nothing brought up" "ravel.yml up -d"
MB_STAGE1=1 MB_CONTROL_IMAGE="${CONTROL_IMAGE}" run_stage1 zf2 ci
expect_rc zf2 64
expect_err "zf2: the control image needs its source commit" "MB_CONTROL_IMAGE and MB_CONTROL_SOURCE_COMMIT are given together or not at all"
MB_STAGE1_ARMS=l1 run_stage1 zf3 ci
expect_rc zf3 64
expect_err "zf3: the arms need MB_STAGE1=1" "MB_STAGE1_ARMS adds Stage 1 arms and needs MB_STAGE1=1"
MB_STAGE1=1 MB_STAGE1_ARMS=l1,compaction run_stage1 zf4 ci
expect_rc zf4 64
expect_err "zf4: an unknown arm is named" "MB_STAGE1_ARMS takes a comma list of extra-hour, l1 and erasure, got 'compaction'"
expect_no_log "zf4: nothing brought up" "ravel.yml up -d"

# hl1: history runs the l1 arm alone.
MB_STAGE1=1 MB_STAGE1_ARMS=l1 run_stage1 hl1 history
expect_rc hl1 0
check "hl1: history with MB_STAGE1_ARMS=l1 runs the l1 steps to a pass" 'j("stamps.json")["profile"] == "history" and j("stamps.json")["steps_completed"][-3:] == ["stage1-l1-compact","stage1-l1-fold","stage1-l1"] and j("stamps.json")["stage1"]["arms"] == {"control": False, "extra_hour": False, "l1": True, "erasure": False} and j("stamps.json")["status"] == "passed"'
# hl2: history with any other arm set is refused before anything starts.
for arms in extra-hour l1,erasure; do
  MB_STAGE1=1 MB_STAGE1_ARMS="$arms" run_stage1 "hl2-${arms}" history
  expect_rc "hl2-${arms}" 65
  expect_err "hl2-${arms}: the refusal names the arms and the one history takes" "MB_STAGE1=1 with --profile history and MB_STAGE1_ARMS='${arms}': history runs the l1 arm alone (MB_STAGE1_ARMS=l1, no control arm)"
  expect_no_log "hl2-${arms}: nothing brought up" "ravel.yml up -d"
done
MB_STAGE1=1 MB_STAGE1_ARMS=l1 MB_CONTROL_IMAGE="${CONTROL_IMAGE}" MB_CONTROL_SOURCE_COMMIT="${COMMIT}" run_stage1 hl2-control history
expect_rc hl2-control 65
expect_err "hl2-control: the control arm is refused on history" "MB_STAGE1=1 with --profile history and MB_STAGE1_ARMS='l1' and MB_CONTROL_IMAGE: history runs the l1 arm alone"

# ro1: the Ravel-only shape on history: Ravel alone, its steps in order, the
# listing read back on the L0 catalog and again on the L1 one, no query step.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 run_stage1 ro1 history --ravel-only
expect_rc ro1 0
check "ro1: the Ravel-only steps in order" 'j("stamps.json")["steps_completed"] == ["fetch-s3s-fs","stage1-flags","up","qualify","image","ready","ingest","stage1-l0-fold","stage1-l0","objects-l0","readback-l0","stage1-l1-compact","stage1-l1-fold","stage1-l1","objects-l1","readback-l1"] and j("stamps.json")["status"] == "passed"'
# The L0 catalog is brought to the state the L1 one is read in before
# readback-l0: ravel-server stopped, the wait until the last ingest hour
# (490001) seals at 490002h + 6 min (3360 s after RO_CLOCK), the same
# writers-stopped fold with the label index on as stage1-l1-fold, and the
# same recreate with --disable-fold.
if python3 -I - "${LOG}" "${OUT}" <<'PY'; then
import sys
lines, out = open(sys.argv[1]).read().splitlines(), sys.argv[2]
def at(pred):
    return [i for i, l in enumerate(lines) if pred(l)]
ingest = at(lambda l: l.startswith("metricsbench_ingest --workload "))
readback = at(lambda l: l.startswith(f"metricsbench_ingest --readback-only --ingest-report {out}/ingest.json --readback-system ravel "))
stop = at(lambda l: l.startswith("docker compose ") and l.endswith(" stop ravel-server"))
sleep = at(lambda l: l.startswith("stubsleep "))
fold = at(lambda l: l.startswith("docker compose ") and " catalog fold " in l)
recreate = at(lambda l: l == "docker-compose-up -d --no-deps --force-recreate ravel-server")
compact = at(lambda l: l.startswith("docker compose ") and " compact-tenant " in l)
flags = [l.split(" catalog fold ", 1)[1] for l in (lines[i] for i in fold)]
ok = (len(ingest) == 1 and len(readback) == 2 and len(stop) == 2 and len(fold) == 2 and len(recreate) == 2
      and len(compact) == 1 and lines[sleep[0]] == "stubsleep 3360"
      and ingest[0] < stop[0] < sleep[0] < fold[0] < recreate[0] < readback[0]
      and readback[0] < stop[1] < compact[0] < fold[1] < recreate[1] < readback[1]
      and flags[0] == flags[1] and " --writers-stopped --key-index-leaves " in flags[0]
      and " --no-metrics-label-index" not in flags[0])
sys.exit(0 if ok else 1)
PY
  pass "ro1: readback-l0 follows the stop, the seal wait, the writers-stopped fold stage1-l1-fold runs and the recreate, in order"
else
  fail "ro1: readback-l0 is not preceded by the stop, the seal wait and the fold in order ($(grep -nE ' stop ravel-server$|^stubsleep |catalog fold|force-recreate|--readback-only' "${LOG}" | tr '\n' '|'))"
fi
check "ro1: each read-back's server and fold stamped, the same flags, --disable-fold in both" 'j("stamps.json")["stage1"]["l0_restart"] == j("stamps.json")["stage1"]["l1_restart"] == "recreated: docker compose up -d --no-deps --force-recreate ravel-server with RAVEL_SERVER_EXTRA_FLAGS='"'${ROUTED_FLAGS}'"', then ravel answered 200 on /api/v1/status/buildinfo" and j("stamps.json")["stage1"]["l0_fold"]["file"] == "stage1-l0-fold.json" and j("stamps.json")["stage1"]["l1_fold"]["file"] == "stage1-l1-fold.json"'
if grep -qx "docker-env up RAVEL_SERVER_EXTRA_FLAGS=--fold-key-index-leaves" "${LOG}"; then
  pass "ro1: compose up runs ravel-server with the label index on, so the background fold builds it too"
else
  fail "ro1: compose up's RAVEL_SERVER_EXTRA_FLAGS is $(grep '^docker-env up RAVEL_SERVER_EXTRA_FLAGS=' "${LOG}")"
fi
check "ro1: stage1.server_flags_up stamps the label-index-on up flags" 'j("stamps.json")["stage1"]["server_flags_up"] == "--fold-key-index-leaves"'
# Both catalog states are read once each, after their fold and before their
# read-back, and stamped with the same fields.
RO_CATALOG='{"state": S, "inspect": f"stage1-{S}.inspect.txt", "fold": f"stage1.{S}_fold", "watermark_hour": 490001, "parts": 3, "entry_count": 30, "key_index_leaf_refs": 3, "label_value_leaf_parts": 3, "label_value_leaf_refs": 3, "fold_watermark_hour": 490001, "fold_key_index_leaves_written": 0, "server": j("stamps.json")["stage1"]["l1_restart"], "ingest_end_hour": 490001, "covers_ingest": True, "uncovered": None}'
check "ro1: ravel_only.l0.catalog and ravel_only.l1.catalog stamp each state" 'all(j("stamps.json")["ravel_only"][S]["catalog"] == '"${RO_CATALOG}"' for S in ("l0", "l1"))'
if python3 -I - "${LOG}" "${OUT}" <<'PY'; then
import sys
lines, out = open(sys.argv[1]).read().splitlines(), sys.argv[2]
inspect = [i for i, l in enumerate(lines) if l.startswith("docker compose ") and " catalog inspect " in l]
readback = [i for i, l in enumerate(lines) if l.startswith(f"metricsbench_ingest --readback-only --ingest-report {out}/ingest.json ")]
sys.exit(0 if len(inspect) == 2 and len(readback) == 2 and inspect[0] < readback[0] < inspect[1] < readback[1] else 1)
PY
  pass "ro1: one catalog inspect per state, each before its read-back"
else
  fail "ro1: the catalog inspects are not one per state before its read-back ($(grep -cE 'catalog inspect' "${LOG}"))"
fi
check "ro1: stage1.l0_catalog and stage1.l1_catalog each name their own inspect file, both written" 'all(j("stamps.json")["stage1"][f"{S}_catalog"]["file"] == f"stage1-{S}.inspect.txt" and os.path.getsize(os.path.join(out, f"stage1-{S}.inspect.txt")) > 0 for S in ("l0", "l1"))'
check "ro1: ravel_only.differences names every condition, all the same, the delta attributable to compaction" 'j("stamps.json")["ravel_only"]["differences"]["differs"] == [] and j("stamps.json")["ravel_only"]["differences"]["attributable_to_compaction"] is True and all(j("stamps.json")["ravel_only"]["differences"][k]["verdict"] == "same" for k in ("label_index", "server", "covers_ingest", "postings_built")) and j("stamps.json")["ravel_only"]["l0"]["postings_built"] is False and j("stamps.json")["ravel_only"]["l1"]["postings_built"] is False and j("stamps.json")["ravel_only"]["differences"]["postings_built"]["l0"] is False and j("stamps.json")["ravel_only"]["differences"]["label_index"]["l0"] == "3 of 3 parts carry a label_value leaf"'
check "ro1: the L1 bucket count holds the two L1 parts compact-tenant wrote, the L0 one none" 'j("stamps.json")["ravel_only"]["l1"]["objects"]["l1"] == {"count": 2, "bytes": 800} and j("stamps.json")["ravel_only"]["l0"]["objects"]["l1"] == {"count": 0, "bytes": 0} and j("stamps.json")["ravel_only"]["l1"]["objects"]["data"]["count"] == 300 and j("stamps.json")["ravel_only"]["l1"]["objects"]["other"] == {"count": 1, "bytes": 5} and j("stamps.json")["ravel_only"]["l1"]["objects"]["total"]["count"] == 305'
expect_no_log "ro1: no query step" "metricsbench_query"
expect_no_log "ro1: no Prometheus call" "127.0.0.1:9090"
expect_no_log "ro1: no VictoriaMetrics call" "127.0.0.1:8428"
expect_no_log "ro1: no Mimir call" "127.0.0.1:9009"
if python3 -I - "${LOG}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
ups = [l for l in lines if l.startswith("docker-compose-up ")]
want = ["docker-compose-up -d ravel-server"] + ["docker-compose-up -d --no-deps --force-recreate ravel-server"] * 2
sys.exit(0 if ups == want else 1)
PY
  pass "ro1: compose brings up ravel-server alone, and recreates it once for stage1-l0 and once for stage1-l1"
else
  fail "ro1: compose up lines are $(grep '^docker-compose-up ' "${LOG}" | tr '\n' '|')"
fi
if python3 -I - "${LOG}" "${OUT}" <<'PY'; then
import sys
lines, out = open(sys.argv[1]).read().splitlines(), sys.argv[2]
def at(pred):
    return [i for i, l in enumerate(lines) if pred(l)]
ingest = at(lambda l: l.startswith("metricsbench_ingest --workload "))
readback = at(lambda l: l.startswith(f"metricsbench_ingest --readback-only --ingest-report {out}/ingest.json --readback-system ravel "))
listing = at(lambda l: l.startswith("docker compose ") and " list-objects-v2 " in l)
compact = at(lambda l: l.startswith("docker compose ") and " compact-tenant " in l)
ok = (len(ingest) == 1 and len(readback) == 2 and len(listing) == 2 and len(compact) == 1
      and ingest[0] < listing[0] < readback[0] < compact[0] < listing[1] < readback[1]
      and " --ravel-endpoint " in lines[ingest[0]] and " --no-in-process-row " in lines[ingest[0]]
      and not any(f" --{s}-endpoint " in lines[ingest[0]] for s in ("prometheus", "victoriametrics", "mimir")))
sys.exit(0 if ok else 1)
PY
  pass "ro1: ingest of the Ravel row alone, objects, read-back, compact-tenant, objects, read-back"
else
  fail "ro1: the calls are out of order or the ingest names another row"
fi
check "ro1: a matched ingest read-back stamps series_query_ms as null" 'j("stamps.json")["ravel_only"]["ingest_readback"] == {"exit_code": 0, "verdict": "matched", "error": None, "series_query_ms": None}'
if grep -qF Traceback "${ERR}"; then fail "ro1: no traceback in stderr ($(grep -m1 -A3 Traceback "${ERR}"))"; else pass "ro1: no traceback in stderr"; fi
check "ro1: stamped non-comparable, a Ravel-only diagnostic, the query step skipped" 'j("stamps.json")["comparability"] == "non-comparable" and j("stamps.json")["comparability_reason"] == "Ravel-only diagnostic" and j("stamps.json")["query"].startswith("skipped: Ravel-only diagnostic") and j("stamps.json")["query_scrapes"].startswith("skipped: Ravel-only diagnostic") and j("stamps.json")["ravel_only"]["enabled"] is True and j("stamps.json")["ravel_only"]["ingest_readback"]["verdict"] == "matched"'
check "ro1: each catalog state stamps its objects, listing time, verdict and GET counters" 'all(j("stamps.json")["ravel_only"][s]["verdict"] == "matched" and j("stamps.json")["ravel_only"][s]["series_query_ms"] == 12 and j("stamps.json")["ravel_only"][s]["readback"]["store_get_calls"]["delta"] == 100 and j("stamps.json")["ravel_only"][s]["readback"]["store_get_bytes"]["delta"] == 4096 and j("stamps.json")["ravel_only"][s]["readback"]["store_get_bytes"]["before"] + 4096 == j("stamps.json")["ravel_only"][s]["readback"]["store_get_bytes"]["after"] and j("stamps.json")["ravel_only"][s]["readback"]["missing"] == [] and j("stamps.json")["ravel_only"][s]["readback"]["series_store_get_calls"] == 40 and j("stamps.json")["ravel_only"][s]["readback"]["series_store_get_bytes"] == 2048 and j("stamps.json")["ravel_only"][s]["readback"]["series_figures_from"] == "readback" and isinstance(j("stamps.json")["ravel_only"][s]["objects"]["data"]["count"], int) and isinstance(j("stamps.json")["ravel_only"][s]["catalog_objects"]["l1_objects"], int) for s in ("l0", "l1"))'
check "ro1: the l1 arm reads the snapshot and runs no pass" 'j("stamps.json")["stage1"]["l1"].startswith("skipped: Ravel-only diagnostic") and j("stamps.json")["stage1"]["l1_compare"].startswith("skipped: Ravel-only diagnostic") and isinstance(j("stamps.json")["stage1"]["l1_catalog"]["parts"], int) and j("stamps.json")["stage1"]["l1_max_part_bytes"] == "default"'
expect_no_log "ro1: without MB_L1_MAX_PART_BYTES compact-tenant gets no --max-l1-part-bytes" "--max-l1-part-bytes"
for f in fold-flags.help.txt readback-l0.json readback-l1.json ravel-metrics-before-readback-l0.txt ravel-metrics-after-readback-l1.txt ravel-objects-l0.json ravel-objects-l1.json ravel-only-l0.objects.jsonl ravel-only-l1.objects.jsonl; do
  expect_file ro1 "$f"
done
for f in report.json memory.jsonl memory-summary.json; do
  expect_no_file ro1 "$f"
done
expect_no_log "ro1: capture not run" "capture --out"
expect_no_log "ro1: no report validated" "metricsbench_report"
check "ro1: the steps it does not run say why" 'all(j("stamps.json")[k].startswith(("skipped: Ravel-only diagnostic", "not applicable: Ravel-only diagnostic")) for k in ("query", "query_scrapes", "mimir_readiness", "ravel_objects", "object_spans", "readback_folded"))'

# mp1: MB_L1_MAX_PART_BYTES reaches compact-tenant's argv and the stamps.
MB_STAGE1=1 MB_STAGE1_ARMS=l1 MB_L1_MAX_PART_BYTES=134217728 run_stage1 mp1 ci
expect_rc mp1 0
expect_log "mp1: compact-tenant gets --max-l1-part-bytes" "compact-tenant --tenant metricsbench --signal metrics --shards 4 --max-flush-lifetime 0s --late-commit-fence off --max-l1-part-bytes 134217728"
check "mp1: the value is stamped, and named in the compaction command" 'j("stamps.json")["stage1"]["l1_max_part_bytes"] == "134217728" and j("stamps.json")["stage1"]["l1_compact"]["command"].endswith(" --max-l1-part-bytes 134217728")'
MB_STAGE1=1 MB_STAGE1_ARMS=l1 MB_L1_MAX_PART_BYTES=0 run_stage1 mp1-zero ci
expect_rc mp1-zero 64
expect_err "mp1-zero: zero is a usage error" "MB_L1_MAX_PART_BYTES takes a positive integer, got '0'"
MB_STAGE1=1 MB_L1_MAX_PART_BYTES=134217728 run_stage1 mp1-noarm ci
expect_rc mp1-noarm 64
expect_err "mp1-noarm: without the l1 arm it is a usage error" "MB_L1_MAX_PART_BYTES sets the l1 arm's compaction and needs MB_STAGE1=1 with l1 in MB_STAGE1_ARMS"

# ro8: a series listing that answered 504 with the server's query deadline
# message on the L0 catalog is stamped deadline with the elapsed time the
# error names, and the run goes on to a matched L1 read-back.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_READBACK_ONLY_SEQ="504 0" run_stage1 ro8 history --ravel-only
expect_rc ro8 0
check "ro8: deadline on L0 with its listing time and error, matched on L1, the run passed" 'j("stamps.json")["ravel_only"]["l0"]["verdict"] == "deadline" and j("stamps.json")["ravel_only"]["l0"]["readback"]["verdict"] == "deadline" and j("stamps.json")["ravel_only"]["l0"]["series_query_ms"] == 120013 and j("stamps.json")["ravel_only"]["l0"]["readback"]["error"] == "query series failed after 120013 ms: GET /api/v1/series answered 504 Gateway Timeout: query exceeded its deadline of 120s" and j("stamps.json")["ravel_only"]["l1"]["verdict"] == "matched" and j("stamps.json")["steps_completed"][-2:] == ["objects-l1", "readback-l1"] and j("stamps.json")["status"] == "passed"'
expect_err "ro8: the deadline is said with its listing time" "readback-l0: the series listing reached the server's query deadline after 120013 ms"
# ro8b: the same on the L1 catalog, from an error that names the deadline
# but no elapsed time: series_query_ms is the deadline, 120 s.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_READBACK_ONLY_SEQ="0 504noms" run_stage1 ro8b history --ravel-only
expect_rc ro8b 0
check "ro8b: deadline on L1 with the deadline it names as its listing time" 'j("stamps.json")["ravel_only"]["l0"]["verdict"] == "matched" and j("stamps.json")["ravel_only"]["l1"]["verdict"] == "deadline" and j("stamps.json")["ravel_only"]["l1"]["series_query_ms"] == 120000 and "query exceeded its deadline of 120s" in j("stamps.json")["ravel_only"]["l1"]["readback"]["error"] and j("stamps.json")["status"] == "passed"'
# ro8c: a 504 without the deadline message fails readback-l0.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_READBACK_ONLY_SEQ="504other" run_stage1 ro8c history --ravel-only
expect_rc ro8c 70
check "ro8c: a 504 without the deadline message is stamped error and fails readback-l0" 'j("stamps.json")["ravel_only"]["l0"]["verdict"] == "error" and j("stamps.json")["failed_step"] == "readback-l0" and j("stamps.json")["status"] == "failed"'
expect_no_log "ro8c: no compaction after the failed read-back" "compact-tenant"
# ro8d: the deadline message on a status other than 504 fails readback-l0.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_READBACK_ONLY_SEQ="500deadline" run_stage1 ro8d history --ravel-only
expect_rc ro8d 70
check "ro8d: a 500 naming the deadline is stamped error and fails readback-l0" 'j("stamps.json")["ravel_only"]["l0"]["verdict"] == "error" and j("stamps.json")["failed_step"] == "readback-l0" and j("stamps.json")["status"] == "failed"'
# ro9: a samples query that fails after the L1 series listing answered keeps
# the listing's time and GETs from readback_partial; the step still fails.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_READBACK_ONLY_SEQ="0 partial" run_stage1 ro9 history --ravel-only
expect_rc ro9 70
check "ro9: the l1 stamp carries the listing's figures from readback_partial, verdict error" 'j("stamps.json")["ravel_only"]["l1"]["readback"]["series_figures_from"] == "readback_partial" and j("stamps.json")["ravel_only"]["l1"]["readback"]["series_query_ms"] == 37 and j("stamps.json")["ravel_only"]["l1"]["series_query_ms"] == 37 and j("stamps.json")["ravel_only"]["l1"]["readback"]["series_store_get_calls"] == 41 and j("stamps.json")["ravel_only"]["l1"]["readback"]["series_store_get_bytes"] == 999 and j("stamps.json")["ravel_only"]["l1"]["verdict"] == "error" and j("stamps.json")["ravel_only"]["l1"]["readback"]["error"].endswith("query samples.0 failed after 9 ms: GET /api/v1/query answered 500 Internal Server Error: query refused") and j("stamps.json")["ravel_only"]["l1"]["readback"]["missing"] == []'
check "ro9: the partial read-back fails readback-l1, the l0 stamp from its read-back" 'j("stamps.json")["failed_step"] == "readback-l1" and j("stamps.json")["status"] == "failed" and j("stamps.json")["ravel_only"]["l0"]["readback"]["series_figures_from"] == "readback" and j("stamps.json")["ravel_only"]["l0"]["readback"]["series_store_get_calls"] == 40'
expect_err "ro9: the failure names the step and the verdict" "step readback-l1 failed: metricsbench_ingest --readback-only exited 1, verdict error: "
# ro9b: the same with the samples query answering 422. The listing answered,
# so the 422 is not the listing's refusal: verdict error, the step fails.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_READBACK_ONLY_SEQ="0 partial422" run_stage1 ro9b history --ravel-only
expect_rc ro9b 70
check "ro9b: a samples 422 after the listing answered is error, the listing's time from readback_partial" 'j("stamps.json")["ravel_only"]["l1"]["readback"]["verdict"] == "error" and j("stamps.json")["ravel_only"]["l1"]["verdict"] == "error" and j("stamps.json")["ravel_only"]["l1"]["readback"]["series_figures_from"] == "readback_partial" and j("stamps.json")["ravel_only"]["l1"]["series_query_ms"] == 37 and j("stamps.json")["ravel_only"]["l1"]["readback"]["series_store_get_calls"] == 41 and j("stamps.json")["ravel_only"]["l1"]["readback"]["series_store_get_bytes"] == 999 and j("stamps.json")["failed_step"] == "readback-l1" and j("stamps.json")["status"] == "failed"'
expect_err "ro9b: the failure names the step and verdict error" "step readback-l1 failed: metricsbench_ingest --readback-only exited 1, verdict error: "
if grep -qF -- "series listing was refused" "${ERR}"; then
  fail "ro9b: a listing refusal was said for a samples 422"
else
  pass "ro9b: no listing refusal is said"
fi

# ro10: ravel-only-differences on postings_built, run as an op on stamps
# that differ in it alone, and ravel-only-postings on fold reports.
RD="${TMP}/ro10"
mkdir -p "${RD}"
sed -n "/^read -r -d '' PYLIB <<'PY'\$/,/^PY\$/p" "${SCRIPT}" | sed '1d;$d' >"${RD}/mbpylib.py"
ro10_diff() {
  local name="$1" l0="$2" l1="$3"
  python3 -I -c 'import json,sys; c={"parts":3,"label_value_leaf_parts":3,"server":"recreated","covers_ingest":True}; ro={"l0":{"catalog":c},"l1":{"catalog":c}}
for s,v in (("l0",sys.argv[2]),("l1",sys.argv[3])):
    if v != "absent": ro[s]["postings_built"]=json.loads(v)
json.dump({"ravel_only":ro},open(sys.argv[1],"w"))' "${RD}/${name}.stamps.json" "$l0" "$l1"
  rc=0
  (cd "${RD}" && python3 -I -c 'import sys; sys.path.insert(0, "."); import mbpylib' ravel-only-differences "${name}.stamps.json" >"${name}.out" 2>&1) || rc=$?
}
ro10_check() {
  local label="$1" name="$2" expr="$3"
  if [ "${rc}" -eq 0 ] && python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); sys.exit(0 if eval(sys.argv[2]) else 1)' "${RD}/${name}.out" "$expr"; then
    pass "$label"
  else
    fail "$label (exit ${rc}: $(cat "${RD}/${name}.out"))"
  fi
}
ro10_diff split true false
ro10_check "ro10: postings_built true on L0 and false on L1 differs, not attributable" split 'd["postings_built"]["verdict"] == "differs" and d["postings_built"]["l0"] is True and d["postings_built"]["l1"] is False and d["differs"] == ["postings_built"] and d["attributable_to_compaction"] is False'
ro10_diff both true true
ro10_check "ro10: postings_built true in both is the same, attributable" both 'd["postings_built"]["verdict"] == "same" and d["differs"] == [] and d["attributable_to_compaction"] is True'
ro10_diff missing true null
ro10_check "ro10: an L1 report that could not be read (null) differs" missing 'd["postings_built"]["verdict"] == "differs" and d["postings_built"]["l1"] is None and d["differs"] == ["postings_built"] and d["attributable_to_compaction"] is False'
ro10_diff absent true absent
ro10_check "ro10: an L1 state with no postings_built stamp differs" absent 'd["postings_built"]["l1"] is None and d["differs"] == ["postings_built"]'
printf '{"postings_built": true}\n' >"${RD}/fold-true.json"
printf 'not json\n' >"${RD}/fold-bad.json"
printf '{"postings_built": "yes"}\n' >"${RD}/fold-str.json"
for pair in fold-true.json:true fold-bad.json:null fold-str.json:null fold-absent.json:null; do
  got="$(cd "${RD}" && python3 -I -c 'import sys; sys.path.insert(0, "."); import mbpylib' ravel-only-postings "${pair%%:*}" 2>&1)" || got="exit $?: ${got}"
  if [ "${got}" = "${pair#*:}" ]; then
    pass "ro10: ravel-only-postings ${pair%%:*} prints ${pair#*:}"
  else
    fail "ro10: ravel-only-postings ${pair%%:*} printed ${got}, want ${pair#*:}"
  fi
done

# ro11: ravel-only-readback and ravel-only-ingest run as ops on read-back
# documents: a 422 grades refused (budget) only when the series listing
# answered it, and a matched read-back without the listing's GET figures is
# a miss.
RD11="${TMP}/ro11"
mkdir -p "${RD11}"
cp "${RD}/mbpylib.py" "${RD11}/mbpylib.py"
printf 'ravel_store_calls_total{mode="all",op="get"} 100\nravel_store_bytes_total{mode="all",op="get"} 5000\n' >"${RD11}/before.txt"
printf 'ravel_store_calls_total{mode="all",op="get"} 150\nravel_store_bytes_total{mode="all",op="get"} 9000\n' >"${RD11}/after.txt"
printf '%s\n' '{"system":"ravel","readback_error":"the read-back over ravel'"'"'s query API failed: query series failed after 4321 ms: GET /api/v1/series answered 422 Unprocessable Entity: series budget exceeded"}' >"${RD11}/series422.json"
printf '%s\n' '{"system":"ravel","readback_error":"the read-back over ravel'"'"'s query API failed: query samples.0 failed after 9 ms: GET /api/v1/query answered 422 Unprocessable Entity: query memory budget exceeded"}' >"${RD11}/samples422.json"
printf '%s\n' '{"system":"ravel","readback":{"series_count":1000,"sample_count":120000,"matches_expected":true,"mismatches":[],"query_ms":{"series":12},"query_cost":{"series":{"process_store_get_delta":null,"process_store_get_bytes_delta":null}}}}' >"${RD11}/nullcost.json"
printf '%s\n' '{"systems":[{"system":"ravel","readback_error":"query samples.0 failed after 9 ms: GET /api/v1/query answered 422 Unprocessable Entity: query memory budget exceeded"}]}' >"${RD11}/ingest-samples422.json"
ro11_op() {
  local name="$1"
  shift
  rc=0
  (cd "${RD11}" && python3 -I -c 'import sys; sys.path.insert(0, "."); import mbpylib' "$@" >"${name}.out" 2>&1) || rc=$?
}
ro11_check() {
  local label="$1" name="$2" want_rc="$3" expr="$4"
  if [ "${rc}" -eq "${want_rc}" ] && python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); sys.exit(0 if eval(sys.argv[2]) else 1)' "${RD11}/${name}.out" "$expr" 2>/dev/null; then
    pass "$label"
  else
    fail "$label (exit ${rc}, want ${want_rc}: $(cat "${RD11}/${name}.out"))"
  fi
}
ro11_op series422 ravel-only-readback series422.json 1 before.txt after.txt
ro11_check "ro11: the series listing answering 422 with no partial is refused (budget) with the error's ms" series422 0 'd["verdict"] == "refused (budget)" and d["series_query_ms"] == 4321 and d["series_figures_from"] == "readback_error" and d["missing"] == []'
ro11_op samples422 ravel-only-readback samples422.json 1 before.txt after.txt
ro11_check "ro11: a samples query answering 422 with no partial is error, not refused" samples422 3 'd["verdict"] == "error" and d["series_query_ms"] is None and d["series_figures_from"] is None and d["missing"] == ["series_query_ms"]'
ro11_op nullcost ravel-only-readback nullcost.json 0 before.txt after.txt
ro11_check "ro11: a matched read-back with null listing GET deltas misses both figures, exit 3" nullcost 3 'd["verdict"] == "matched" and d["series_query_ms"] == 12 and d["series_figures_from"] == "readback" and d["missing"] == ["series_store_get_calls", "series_store_get_bytes"]'
ro11_op ingest-samples422 ravel-only-ingest ingest-samples422.json 1
if [ "${rc}" -eq 3 ] && grep -qF "metricsbench_ingest exited 1: query samples.0 failed after 9 ms" "${RD11}/ingest-samples422.out"; then
  pass "ro11: ravel-only-ingest fails an ingest read-back whose samples query answered 422"
else
  fail "ro11: ravel-only-ingest on a samples 422 (exit ${rc}, want 3: $(cat "${RD11}/ingest-samples422.out"))"
fi

# ro7: the Ravel-only shape on the real-S3 lane (issue #4481): Ravel's store
# on PREFIX-ravel, createbuckets checking that bucket alone, no Mimir, the
# objects and read-back steps naming the bucket, and the lane stamped.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 run_stage1 ro7 history --ravel-only --real-s3-bucket-prefix mb-run1 --real-s3-region us-east-1
expect_rc ro7 0
check "ro7: the Ravel-only steps in order, without fetch-s3s-fs" 'j("stamps.json")["steps_completed"] == ["stage1-flags","up","qualify","image","ready","ingest","stage1-l0-fold","stage1-l0","objects-l0","readback-l0","stage1-l1-compact","stage1-l1-fold","stage1-l1","objects-l1","readback-l1"] and j("stamps.json")["status"] == "passed"'
expect_no_log "ro7: nothing downloads s3s-fs" "s3s-fs-linux"
expect_log "ro7: compose up layers real-s3.yml and starts ravel-server" "/real-s3.yml up -d ravel-server"
expect_log "ro7: compose up gets the prefix and region" "docker-env up S3_PREFIX=mb-run1 S3_REGION=us-east-1"
# No Mimir: the one full up names ravel-server alone, createbuckets is told to
# check the Ravel bucket alone, and no call names a Mimir service, port or
# bucket.
if python3 -I - "${LOG}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
ups = [l for l in lines if l.startswith("docker-compose-up ")]
want = ["docker-compose-up -d ravel-server"] + ["docker-compose-up -d --no-deps --force-recreate ravel-server"] * 2
ok = (ups == want and "docker-env up S3_BUCKET_SUFFIXES=ravel" in lines
      and not any("mimir" in l for l in lines))
sys.exit(0 if ok else 1)
PY
  pass "ro7: no Mimir container or bucket: ravel-server alone comes up, createbuckets checks PREFIX-ravel alone, no call names mimir"
else
  fail "ro7: compose up lines $(grep '^docker-compose-up ' "${LOG}" | tr '\n' '|'), suffixes $(grep '^docker-env up S3_BUCKET_SUFFIXES=' "${LOG}"), mimir lines $(grep -c mimir "${LOG}")"
fi
for s in l0 l1; do
  expect_log "ro7: objects-${s} lists PREFIX-ravel on the regional endpoint" "real-s3.yml run --rm --no-deps -T --entrypoint aws createbuckets s3api list-objects-v2 --output json --bucket mb-run1-ravel"
done
expect_no_log "ro7: no call goes to s3s" "http://s3s:9000"
expect_log "ro7: the catalog inspect reads through real-s3.yml" "real-s3.yml run --rm --no-deps -T ravel-qualify --store s3 --tenant-hash-unkeyed catalog inspect"
check "ro7: each state's objects and read-back name PREFIX-ravel" 'all(j("stamps.json")["ravel_only"][s]["objects"]["bucket"] == "mb-run1-ravel" and j("stamps.json")["ravel_only"][s]["objects"]["endpoint"] == "regional AWS endpoint" and j("stamps.json")["ravel_only"][s]["readback"]["bucket"] == "mb-run1-ravel" and j("stamps.json")["ravel_only"][s]["verdict"] == "matched" for s in ("l0", "l1"))'
check "ro7: the stamps carry the lane, the bucket and the region" 'j("stamps.json")["ravel_only"]["store"] == {"lane": "real-s3", "bucket": "mb-run1-ravel", "region": "us-east-1", "endpoint": "regional AWS endpoint"} and j("stamps.json")["store_kind"] == "s3" and j("stamps.json")["object_store"] == {"implementation": "s3", "region": "us-east-1", "credentials": "instance-role", "buckets": ["mb-run1-ravel"]}'
check "ro7: still a non-comparable Ravel-only diagnostic" 'j("stamps.json")["comparability"] == "non-comparable" and j("stamps.json")["comparability_reason"] == "Ravel-only diagnostic" and j("stamps.json")["ravel_only"]["enabled"] is True and j("stamps.json")["mimir_readiness"] == "not applicable: Ravel-only diagnostic: no Mimir starts"'
# ro1 ran on the portable lane: its store stamp says so.
OUT="${TMP}/ro1/out"
check "ro1: the portable lane's store is stamped" 'j("stamps.json")["ravel_only"]["store"] == {"lane": "portable", "bucket": "ravel-metricsbench", "region": None, "endpoint": "http://s3s:9000"} and all(j("stamps.json")["ravel_only"][s]["readback"]["bucket"] == "ravel-metricsbench" for s in ("l0", "l1"))'

# --- re: the Ravel-only shape resumed at stage1-l1-compact (issue #4748) ------
# re0: the source run, ro7-shaped on mb-re-ravel, its fold reporting postings
# built and its ingest report carrying commit tokens, stops at
# stage1-l1-compact; its out-dir is the DIR every resumed case reads.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_COMPACT_EXIT=1 STUB_FOLD_POSTINGS_BUILT=true \
  STUB_INGEST_COMMIT_TOKENS='{"0":"tok-0","1":"tok-1","2":"tok-2","3":"tok-3"}' \
  run_stage1 re0 history --ravel-only --real-s3-bucket-prefix mb-re --real-s3-region us-east-1
expect_rc re0 70
expect_err "re0: the source stops at stage1-l1-compact" "step stage1-l1-compact failed"
check "re0: the source's steps end at readback-l0, its ingest_end_hour 490001" 'j("stamps.json")["steps_completed"][-3:] == ["stage1-l0","objects-l0","readback-l0"] and j("stamps.json")["ravel_only"]["l0"]["catalog"]["ingest_end_hour"] == 490001 and j("ingest.json")["systems"][0]["commit_tokens_by_shard"]["0"] == "tok-0" and j("stage1-l0-fold.json")["postings_built"] is True'
RE_SRC="${TMP}/re0/out"
RE_BAND="200:400"

# re_src NAME: a copy of re0's out-dir under NAME, for a case that edits it.
re_src() {
  rm -rf "${TMP}/$1" && cp -R "${RE_SRC}" "${TMP}/$1"
}
# re_edit FILE PYTHON: run PYTHON over the JSON document d in FILE and write it back.
re_edit() {
  python3 -I -c 'import json,sys; p=sys.argv[1]; d=json.load(open(p)); exec(sys.argv[2]); json.dump(d,open(p,"w"))' "$1" "$2"
}
# run_resume NAME DIR [ARGS]: a resumed run of DIR on mb-re's bucket, with no
# --anchor-ms, the bucket's HEAD carrying the source's label_value leaves
# (re0's state.labelled) and every fold building postings. The bucket keeps
# 3 m/l1 keys no catalog row references (STUB_L1_UNPUBLISHED) and the
# compaction publishes 5 L1 parts (STUB_L1_PUBLISHED) of the catalog's 300
# rows, so published, the bucket's m/l1 count and the row count all differ.
run_resume() {
  local name="$1" dir="$2"
  shift 2
  OUT="${TMP}/${name}/out"
  mkdir -p "${TMP}/${name}"
  cp "${TMP}/re0/state.labelled" "${TMP}/${name}/state.labelled"
  STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_FOLD_POSTINGS_BUILT=true STUB_L1_PUBLISHED="${STUB_L1_PUBLISHED:-5}" \
    STUB_L1_UNPUBLISHED="${STUB_L1_UNPUBLISHED:-3}" \
    run_case "$name" --profile history --ravel-image "${IMAGE}" --ravel-source-commit "${COMMIT}" \
    --bin-dir "${BIN}" --out-dir "${OUT}" --ravel-only --real-s3-bucket-prefix mb-re --real-s3-region us-east-1 \
    --ravel-objects-band "${RE_BAND}" --resume-l1-from "${dir}" --resume-source-run mb-re0 "$@"
}

# re1: the happy path.
run_resume re1 "${RE_SRC}"
expect_rc re1 0
check "re1: the resumed steps in order, status passed" 'j("stamps.json")["steps_completed"] == ["stage1-flags","qualify","objects-resume","resume-verify","up","image","ready","stage1-l1-compact","stage1-l1-fold","stage1-l1","objects-l1","readback-l1"] and j("stamps.json")["status"] == "passed"'
expect_no_log "re1: no ingest" "metricsbench_ingest --workload"
expect_log "re1: ravel-qualify runs its default command" "docker-qualify default-command"
if [ ! -e "${TMP}/re1/state.oneshots" ] && ! grep -q '^docker-compose-up -d ravel-server' "${LOG}" &&
  [ "$(grep -c '^docker-compose-up ' "${LOG}")" -eq 2 ] && grep -qx 'docker-compose-up -d --no-deps ravel-server' "${LOG}"; then
  pass "re1: no createbuckets one-shot: up names ravel-server alone with --no-deps"
else
  fail "re1: compose up lines $(grep '^docker-compose-up ' "${LOG}" | tr '\n' '|'), oneshots $(cat "${TMP}/re1/state.oneshots" 2>&1)"
fi
expect_log "re1: up starts ravel-server with the fold off" "docker-env up RAVEL_SERVER_EXTRA_FLAGS=${ROUTED_FLAGS}"
if python3 -I - "${LOG}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
first = lambda s: next((i for i, l in enumerate(lines) if s in l), None)
compact, fold = first(" compact-tenant "), first("--tenant-hash-unkeyed catalog fold ")
sys.exit(0 if compact is not None and fold is not None and fold > compact else 1)
PY
  pass "re1: no catalog fold before compact-tenant"
else
  fail "re1: a catalog fold ran before compact-tenant, or neither ran"
fi
if [ "$(grep -c '^metricsbench_ingest --readback-only ' "${LOG}")" -eq 1 ] &&
  grep -q "^metricsbench_ingest --readback-only --ingest-report ${RE_SRC}/ingest.json .* --anchor-ms ${ANCHOR} " "${LOG}"; then
  pass "re1: one read-back, of the source's ingest.json at the source's anchor"
else
  fail "re1: read-back lines $(grep '^metricsbench_ingest --readback-only' "${LOG}" | tr '\n' '|')"
fi
expect_no_file re1 ingest.json
expect_file re1 resume-l0.inspect.txt
check "re1: the anchor is the source's and says so" 'j("stamps.json")["anchor_ms"] == '"${ANCHOR}"' and j("stamps.json")["anchor_source"] == "resumed: the anchor of mb-re0'"'"'s stamps.json"'
check "re1: comparability_reason names the source run and bucket" 'j("stamps.json")["comparability"] == "non-comparable" and j("stamps.json")["comparability_reason"] == "Ravel-only diagnostic, L0 state inherited from mb-re0 on mb-re-ravel"'
check "re1: ravel_only.resume names the source, its digests, image and anchor" 'all(j("stamps.json")["ravel_only"]["resume"][k] == v for k, v in {"source_run": "mb-re0", "source_dir": "'"${RE_SRC}"'", "bucket": "mb-re-ravel", "source_ravel_image": j("stamps.json")["ravel_image"]["reference"], "source_ravel_source_commit": "'"${COMMIT}"'", "ravel_image": "'"${IMAGE}"'", "same_image": True, "anchor_ms": '"${ANCHOR}"', "anchor_source": j("stamps.json")["anchor_source"], "ingest_end_hour": 490001}.items())'
if [ "$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["ravel_only"]["resume"]["source_stamps_sha256"])' "${OUT}/stamps.json")" = "$(sha256sum "${RE_SRC}/stamps.json" | cut -d' ' -f1)" ] &&
  [ "$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["ravel_only"]["resume"]["source_ingest_sha256"])' "${OUT}/stamps.json")" = "$(sha256sum "${RE_SRC}/ingest.json" | cut -d' ' -f1)" ]; then
  pass "re1: source_stamps_sha256 and source_ingest_sha256 are the source files' sha256"
else
  fail "re1: the source digests are not the files' sha256"
fi
check "re1: source_l0 carries the source's L0 read-back, this run's l0 says inherited" 'j("stamps.json")["ravel_only"]["resume"]["source_l0"] == {k: j("../../re0/out/stamps.json")["ravel_only"]["l0"][k] for k in ("readback", "series_query_ms", "verdict")} and j("stamps.json")["ravel_only"]["resume"]["source_l0"]["verdict"] == "matched" and all(j("stamps.json")["ravel_only"]["l0"][k] == "inherited: not measured in this run" for k in ("readback", "series_query_ms", "verdict"))'
check "re1: every verify check passed, the basis names the postings checks" 'all(j("stamps.json")["ravel_only"]["resume"]["verify"][k].startswith("passed: ") for k in ("objects", "head_identity", "fold_postings_built", "fold_watermark", "head_covers_ingest")) and j("stamps.json")["ravel_only"]["resume"]["verify"]["failed_check"] is None and j("stamps.json")["ravel_only"]["resume"]["verify"]["basis"].startswith("postings are checked through head_identity") and "fold_postings_built and fold_watermark" in j("stamps.json")["ravel_only"]["resume"]["verify"]["basis"]'
check "re1: inherited_l1_objects is the bucket's m/l1 count before compact, 3" 'j("stamps.json")["ravel_only"]["resume"]["verify"]["inherited_l1_objects"] == 3 == j("stamps.json")["ravel_only"]["l0"]["objects"]["l1"]["count"]'
check "re1: the inherited L0 objects, catalog and postings stamped" 'j("stamps.json")["ravel_only"]["l0"]["objects"]["bucket"] == "mb-re-ravel" and j("stamps.json")["ravel_only"]["l0"]["catalog"]["watermark_hour"] == 490001 and j("stamps.json")["ravel_only"]["l0"]["catalog"]["ingest_end_hour"] == 490001 and j("stamps.json")["ravel_only"]["l0"]["postings_built"] is True and j("stamps.json")["stage1"]["l0_catalog"]["watermark_hour"] == 490001'
check "re1: stage1.l0_fold and l0_restart are the source's" 'j("stamps.json")["stage1"]["l0_fold"] == j("../../re0/out/stamps.json")["stage1"]["l0_fold"] and j("stamps.json")["stage1"]["l0_restart"] == j("../../re0/out/stamps.json")["stage1"]["l0_restart"] and isinstance(j("stamps.json")["stage1"]["l0_fold"], dict)'
check "re1: the background fold off from up onward" 'j("stamps.json")["stage1"]["background_fold"].startswith("off from up onward: ")'
check "re1: differences: run differs, image same, so not attributable to compaction" 'j("stamps.json")["ravel_only"]["differences"]["run"] == {"l0": "mb-re0", "l1": "this run", "verdict": "differs", "basis": j("stamps.json")["ravel_only"]["differences"]["run"]["basis"]} and j("stamps.json")["ravel_only"]["differences"]["image"]["verdict"] == "same" and j("stamps.json")["ravel_only"]["differences"]["image"]["l0"] == "'"${IMAGE}"'" and j("stamps.json")["ravel_only"]["differences"]["differs"] == ["run"] and j("stamps.json")["ravel_only"]["differences"]["attributable_to_compaction"] is False'
check "re1: published L1 parts against the bucket's m/l1 keys" 'j("stamps.json")["ravel_only"]["l1"]["l1_parts"] == {"published": 5, "bucket_objects": 8, "unpublished": 3, "inherited_bucket_objects": 3, "basis": j("stamps.json")["ravel_only"]["l1"]["l1_parts"]["basis"]} and j("stamps.json")["ravel_only"]["l1"]["catalog_objects"]["l1_objects"] == 5 and j("stamps.json")["ravel_only"]["l1"]["verdict"] == "matched"'

# re-i: a source run on another image: same_image false, said, and the image
# among the differences.
re_src src-i1 && re_edit "${TMP}/src-i1/stamps.json" 'd["ravel_image"]["reference"]="ghcr.io/nofireai/ravel-server:older@sha256:'"$(printf '%064d' 1)"'"'
run_resume re-i1 "${TMP}/src-i1"
expect_rc re-i1 0
expect_err "re-i1: the image change is said" "the source run mb-re0 ran ghcr.io/nofireai/ravel-server:older@sha256:$(printf '%064d' 1), this run ${IMAGE}: readback-l0 and readback-l1 differ in image as well as catalog level"
check "re-i1: same_image false, the image differs" 'j("stamps.json")["ravel_only"]["resume"]["same_image"] is False and j("stamps.json")["ravel_only"]["differences"]["image"]["verdict"] == "differs" and j("stamps.json")["ravel_only"]["differences"]["differs"] == ["run", "image"]'

# re_refused NAME CODE MESSAGE: the run exited CODE before anything came up,
# its stderr naming MESSAGE.
re_refused() {
  expect_rc "$1" "$2"
  expect_err "$1: the refusal names the failed check" "$3"
  expect_no_log "$1: nothing brought up" "docker-compose-up "
  expect_no_log "$1: ravel-qualify never ran" "docker-qualify "
}
# re-u: the switch's usage errors (64).
run_resume re-u1 "${RE_SRC}" --resume-source-run ""
re_refused re-u1 64 "--resume-l1-from and --resume-source-run go together"
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 run_stage1 re-u2 history --ravel-only --real-s3-bucket-prefix mb-re \
  --real-s3-region us-east-1 --ravel-objects-band "${RE_BAND}" --resume-source-run mb-re0
re_refused re-u2 64 "--resume-l1-from and --resume-source-run go together"
STUB_CLOCK="${RO_CLOCK}" run_stage1 re-u3 history --real-s3-bucket-prefix mb-re --real-s3-region us-east-1 \
  --ravel-objects-band "${RE_BAND}" --resume-l1-from "${RE_SRC}" --resume-source-run mb-re0
re_refused re-u3 64 "--resume-l1-from resumes the Ravel-only shape at stage1-l1-compact and needs --ravel-only"
run_resume re-u4 "${RE_SRC}" --resume-source-run "re0"
re_refused re-u4 64 "--resume-source-run takes the source run's id, mb- followed by letters, digits, dots and hyphens, got 're0'"

# re-r: the refusals before anything starts (65), each naming its check.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 run_stage1 re-r1 history --ravel-only \
  --ravel-objects-band "${RE_BAND}" --resume-l1-from "${RE_SRC}" --resume-source-run mb-re0
re_refused re-r1 65 "refused: check real-s3 failed: "
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 run_stage1 re-r2 history --ravel-only --real-s3-bucket-prefix mb-re \
  --real-s3-region us-east-1 --resume-l1-from "${RE_SRC}" --resume-source-run mb-re0
re_refused re-r2 65 "refused: check objects-band failed: "
for f in stamps.json ingest.json stage1-l0-fold.json stage1-l0.inspect.txt; do
  re_src "src-${f}" && rm "${TMP}/src-${f}/${f}"
  run_resume "re-r-${f}" "${TMP}/src-${f}"
  re_refused "re-r-${f}" 65 "check source-files failed: ${TMP}/src-${f} lacks ${f}"
done
# re_refuse_edit NAME FILE PYTHON CHECK: a copy of re0's out-dir with FILE
# edited by PYTHON is refused, 65, naming CHECK.
re_refuse_edit() {
  re_src "src-$1" && re_edit "${TMP}/src-$1/$2" "$3"
  run_resume "$1" "${TMP}/src-$1"
  re_refused "$1" 65 "refused: --resume-l1-from ${TMP}/src-$1: check $4 failed: "
}
re_refuse_edit re-r3 stamps.json 'd["profile"]="ci"' source-profile
re_refuse_edit re-r4 stamps.json 'd["ravel_only"]["enabled"]=False' source-ravel-only
re_refuse_edit re-r5 stamps.json 'd["ravel_only"]["store"]["lane"]="portable"' source-store
re_refuse_edit re-r6 stamps.json 'd["ravel_only"]["store"]["bucket"]="mb-other-ravel"' source-store
re_refuse_edit re-r7 stamps.json 'd["steps_completed"].remove("stage1-l0")' source-steps
re_refuse_edit re-r8 stamps.json 'd["steps_completed"].append("stage1-l1-fold")' source-steps
re_refuse_edit re-r9 stamps.json 'd["ravel_only"]["l0"]["catalog"]["ingest_end_hour"]=490001.5' source-ingest-end-hour
re_refuse_edit re-r10 ingest.json 'd["systems"].append({"system": "mimir"})' ingest-rows
re_refuse_edit re-r11 ingest.json 'd["systems"][0]["commit_tokens_by_shard"]={}' ingest-commit-tokens
re_refuse_edit re-r12 ingest.json 'd["profile"]["run"]["anchor_ms"]+=1' ingest-anchor
run_resume re-r13 "${RE_SRC}" --anchor-ms $((ANCHOR + 1))
re_refused re-r13 65 "check anchor failed: --anchor-ms $((ANCHOR + 1)) is not the source's anchor_ms ${ANCHOR}"
run_resume re-r14 "${RE_SRC}" --anchor-ms "${ANCHOR}"
expect_rc re-r14 0
check "re-r14: an --anchor-ms equal to the source's is taken as given" 'j("stamps.json")["anchor_ms"] == '"${ANCHOR}"' and j("stamps.json")["ravel_only"]["resume"]["anchor_source"] == j("stamps.json")["anchor_source"] and not j("stamps.json")["anchor_source"].startswith("resumed")'

# re-v: each verify check failing alone exits 70, names the check and never
# reaches stage1-l1-compact.
# re_verify_failed NAME STEP CHECK MESSAGE
re_verify_failed() {
  expect_rc "$1" 70
  expect_err "$1: the failure names ravel_only.resume.verify.$3" "step $2 failed: check ravel_only.resume.verify.$3 failed: "
  expect_err "$1: the failure says why" "$4"
  check "$1: verify.failed_check is $3, its entry failed" 'j("stamps.json")["ravel_only"]["resume"]["verify"]["failed_check"] == "'"$3"'" and j("stamps.json")["ravel_only"]["resume"]["verify"]["'"$3"'"].startswith("failed: ") and j("stamps.json")["failed_step"] == "'"$2"'"'
  expect_no_log "$1: no compact-tenant" " compact-tenant "
  expect_no_log "$1: ravel-server never came up" "docker-compose-up "
}
RE_BAND="1:2" run_resume re-v1 "${RE_SRC}"
re_verify_failed re-v1 objects-resume objects "data count 300 above --ravel-objects-band 1:2"
STUB_INSPECT_CREATED_NS=1764000000000000001 run_resume re-v2 "${RE_SRC}"
re_verify_failed re-v2 resume-verify head_identity "created_unix_ns is 1764000000000000001, the source's stage1-l0.inspect.txt says 1764000000000000000"
STUB_INSPECT_BLAKE3_PART=1 run_resume re-v3 "${RE_SRC}"
re_verify_failed re-v3 resume-verify head_identity "part[1] blake3 is "
re_src src-v4 && re_edit "${TMP}/src-v4/stage1-l0-fold.json" 'd["postings_built"]=False'
run_resume re-v4 "${TMP}/src-v4"
re_verify_failed re-v4 resume-verify fold_postings_built "the source's stage1-l0-fold.json says postings_built False"
re_src src-v5 && re_edit "${TMP}/src-v5/stage1-l0-fold.json" 'd["watermark_hour"]=490000'
run_resume re-v5 "${TMP}/src-v5"
re_verify_failed re-v5 resume-verify fold_watermark "the source's stage1-l0-fold.json watermark_hour is 490000, the inherited HEAD's 490001"
re_src src-v6 && re_edit "${TMP}/src-v6/stamps.json" 'd["ravel_only"]["l0"]["catalog"]["ingest_end_hour"]=490002'
run_resume re-v6 "${TMP}/src-v6"
re_verify_failed re-v6 resume-verify head_covers_ingest "490002"
check "re-v6: the uncovered HEAD's identity and postings passed first" 'all(j("stamps.json")["ravel_only"]["resume"]["verify"][k].startswith("passed: ") for k in ("objects", "head_identity", "fold_postings_built", "fold_watermark"))'

# re-p: a resumed compaction that leaves one more unpublished m/l1 key than
# the bucket held before it fails objects-l1 with the parts stamped.
STUB_L1_UNPUBLISHED_NEW=1 run_resume re-p1 "${RE_SRC}"
expect_rc re-p1 70
expect_err "re-p1: objects-l1 fails on the unpublished keys" "step objects-l1 failed: the bucket's m/l1 keys do not account for the published L1 parts: "
check "re-p1: the parts stamped, 4 unpublished against 3 inherited" '{k: v for k, v in j("stamps.json")["ravel_only"]["l1"]["l1_parts"].items() if k != "basis"} == {"published": 5, "bucket_objects": 9, "unpublished": 4, "inherited_bucket_objects": 3} and j("stamps.json")["failed_step"] == "objects-l1" and j("stamps.json")["steps_completed"][-1] == "stage1-l1"'
expect_no_log "re-p1: no read-back of L1" "metricsbench_ingest --readback-only "
# re-p2: a bucket listing with no m/l1 keys (STUB_LISTING) under a catalog
# that publishes 5 L1 parts: unpublished is negative and fails objects-l1.
python3 -I -c 'import json; print(json.dumps({"Contents": [{"Key": f"t/h1/m/l0/{i:06d}.rseg", "Size": 100} for i in range(300)] + [{"Key": "t/h1/m/c/a", "Size": 10}, {"Key": "sys/qualify/p", "Size": 1}, {"Key": "t/h1/catalog/x", "Size": 5}]}))' >"${TMP}/re-p2-listing.json"
STUB_LISTING="${TMP}/re-p2-listing.json" run_resume re-p2 "${RE_SRC}"
expect_rc re-p2 70
expect_err "re-p2: objects-l1 fails on more published parts than m/l1 keys" "step objects-l1 failed: the bucket's m/l1 keys do not account for the published L1 parts: "
check "re-p2: the parts stamped, 5 published against 0 m/l1 keys" '{k: v for k, v in j("stamps.json")["ravel_only"]["l1"]["l1_parts"].items() if k != "basis"} == {"published": 5, "bucket_objects": 0, "unpublished": -5, "inherited_bucket_objects": 0} and j("stamps.json")["failed_step"] == "objects-l1"'

# re-d: without the switch nothing changes: ro7's full real-S3 up carries no
# --no-deps, and its stamps carry no resume and no run or image difference.
OUT="${TMP}/ro7/out"
LOG="${TMP}/ro7/calls.log"
expect_no_log "re-d: ro7's compose up carries no --no-deps on the first up" "docker-compose-up -d --no-deps ravel-server"
expect_no_log "re-d: ro7 never runs ravel-qualify on its own" "docker-qualify "
check "re-d: ro7's stamps carry no resume, its differences no run or image" '"resume" not in j("stamps.json")["ravel_only"] and not {"run", "image"} & set(j("stamps.json")["ravel_only"]["differences"]) and j("stamps.json")["anchor_source"] != "" and not j("stamps.json")["anchor_source"].startswith("resumed")'

# zj: an erasure whose fold leaves every object and part as it was erased no
# hour.
MB_STAGE1=1 MB_STAGE1_ARMS=erasure STUB_ERASURE_UNCHANGED=1 STUB_RUN_FIGURES="${TMP}/run-arms.json" run_stage1 zj ci
expect_rc zj 0
check "zj: no erased hour, so no overlapping part, carried part or stale leaf either" '{k: j("stamps.json")["stage1"]["erasure_leaves"][k] for k in ("erased_hours_count", "overlapping_parts_count", "carried_over_parts_count", "stale_leaves_count")} == {"erased_hours_count": 0, "overlapping_parts_count": 0, "carried_over_parts_count": 0, "stale_leaves_count": 0}'

# zk: the rewrite replaced every object (hours 490000 and 490001) but the
# fold kept parts 1 and 2, whose ranges hold both hours, with their keys,
# blake3 and leaves.
MB_STAGE1=1 MB_STAGE1_ARMS=erasure STUB_ERASURE_REWRITTEN=0 STUB_RUN_FIGURES="${TMP}/run-arms.json" run_stage1 zk ci
expect_rc zk 0
check "zk: the two carried parts over the erased hours and their leaves are named" 'j("stamps.json")["stage1"]["erasure_leaves"]["erased_hours_count"] == 2 and j("stamps.json")["stage1"]["erasure_leaves"]["keys_surviving_count"] == 0 and j("stamps.json")["stage1"]["erasure_leaves"]["carried_over_parts"] == [{"key": f"t/h1/m/catalog/part-{i}", "blake3": f"{i + 1:064x}", "range": [490000, 490001], "erased_hours": [490000, 490001]} for i in (1, 2)] and [l["leaf"] for l in j("stamps.json")["stage1"]["erasure_leaves"]["stale_leaves"]] == ["t/h1/m/ki/1-v", "t/h1/m/ki/2-v"]'

# zl: no part over the erased hours is rewritten; a part over an hour no
# listed object holds (490005) is re-encoded, and does not count.
MB_STAGE1=1 MB_STAGE1_ARMS=erasure STUB_ERASURE_REWRITTEN="" STUB_UNRELATED_PART=1 STUB_RUN_FIGURES="${TMP}/run-arms.json" run_stage1 zl ci
expect_rc zl 0
check "zl: the re-encode outside the erased hours is neither overlapping nor carried; the three parts over 490000 and 490001 are carried" '{k: j("stamps.json")["stage1"]["erasure_leaves"][k] for k in ("parts_before", "erased_hours_count", "overlapping_parts_count", "carried_over_parts_count", "stale_leaves_count")} == {"parts_before": 4, "erased_hours_count": 2, "overlapping_parts_count": 3, "carried_over_parts_count": 3, "stale_leaves_count": 3} and "t/h1/m/catalog/part-4" not in [p["key"] for p in j("stamps.json")["stage1"]["erasure_leaves"]["carried_over_parts"]]'

# zn: the erasure alone, every figure in band: the reference reads the
# routed pass's snapshot and is stamped routed, every listed key in both
# hours is replaced.
MB_STAGE1=1 MB_STAGE1_ARMS=erasure STUB_RUN_FIGURES="${TMP}/run-arms.json" run_stage1 zn ci
expect_rc zn 0
check "zn: the reference snapshot stamped routed, no key surviving, both hours erased" 'j("stamps.json")["stage1"]["erasure_reference_snapshot"] == "routed" and {k: j("stamps.json")["stage1"]["erasure_leaves"][k] for k in ("objects_before", "objects_after", "hours_before_count", "keys_surviving_count", "keys_surviving", "erased_hours_count")} == {"objects_before": 300, "objects_after": 4, "hours_before_count": 2, "keys_surviving_count": 0, "keys_surviving": [], "erased_hours_count": 2}'
check "zn: stage1.erasure_corpus lists the corpus's three pinned entries as intended_empty_ids, and the reference corpus marks each with the reason" 'j("stamps.json")["stage1"]["erasure_corpus"]["intended_empty_ids"] == ["mb_single_gauge_instant", "mb_single_counter_rate", "mb_single_gauge_delta"] and sorted(e["id"] for e in j("stage1-erasure-reference.corpus.json")["entries"] if (e.get("expected") or {}).get("intended_empty") is True) == sorted(j("stamps.json")["stage1"]["erasure_corpus"]["intended_empty_ids"]) and all("selects instance=\"metricsbench-instance-0\"" in e["expected"]["reason"] for e in j("stage1-erasure-reference.corpus.json")["entries"] if e["id"] in j("stamps.json")["stage1"]["erasure_corpus"]["intended_empty_ids"])'

# zo: a rewrite that replaced hour 490000's objects only, leaving hour
# 490001's listed as they were: the surviving keys are counted and named.
MB_STAGE1=1 MB_STAGE1_ARMS=erasure STUB_ERASURE_PARTIAL=1 STUB_RUN_FIGURES="${TMP}/run-arms.json" run_stage1 zo ci
expect_rc zo 0
check "zo: 150 surviving keys, the first 20 named, one erased hour of two" '{k: j("stamps.json")["stage1"]["erasure_leaves"][k] for k in ("objects_before", "objects_after", "hours_before_count", "keys_surviving_count", "keys_surviving", "erased_hours_count", "erased_hours")} == {"objects_before": 300, "objects_after": 152, "hours_before_count": 2, "keys_surviving_count": 150, "keys_surviving": [f"t/h1/m/l0/{i:06d}.rseg" for i in range(1, 40, 2)], "erased_hours_count": 1, "erased_hours": [{"hour": 490000, "keys_before": 150, "keys_gone": 150, "keys_new": 2}]}'

# za1: no arm switch: the arm steps do not run and each arm's stamps say so.
OUT="${TMP}/z1/out"
check "za1 (z1's run): no arm step ran, every arm stamped off" 'not any(s.startswith(("stage1-control", "stage1-extra-hour", "stage1-l1", "stage1-erasure")) for s in j("stamps.json")["steps_completed"]) and j("stamps.json")["stage1"]["arms"] == {"control": False, "extra_hour": False, "l1": False, "erasure": False} and all(j("stamps.json")["stage1"][k].startswith("skipped: ") for k in ("control_compare", "extra_hour", "l1_compare", "erasure_compare"))'

# z19: the scrape before the query step fails: the records say unknown and why.
mapfile -t args < <(full_args "${TMP}/z19/out")
STUB_METRICS_DOWN_AT=1 run_case z19 "${args[@]}"
expect_rc z19 0
OUT="${TMP}/z19/out"
expect_log "z19: the query step is told the state is unknown" "--pass-label unknown --fold-state unknown: the /metrics scrape before the query step"
check "z19: every record says unknown" 'all(r["pass_label"] == "unknown" and r["fold_state"].startswith("unknown: the /metrics scrape before the query step") for r in j("diagnostics.json")["ravel_cost"])'

# --- zs: the label index flag spelling (issue #4145) -------------------------------
# stage1_flags_check CASE LOG WANT_UP WANT_UNROUTED WANT_ROUTED WANT_CONTROL
# CLI_ON [ARMS [LEAF_OFF]]: ravel-server's flags at up and at each recreate,
# and every catalog fold's flags, against the listed sets; CLI_ON is the label
# index flag a leaf-building fold passes ("" when the image builds it by
# default), LEAF_OFF the leaf-off flag the folds meant to build no leaf pass.
# With WANT_CONTROL set the control arm ran, and with arms the extra-hour, l1
# and erasure folds are checked too.
stage1_flags_check() {
  python3 -I - "$@" <<'PY'
import re, sys
case, log, up, unrouted, routed, control, cli_on, arms = sys.argv[1:9]
off = f" {sys.argv[9]}" if len(sys.argv) > 9 and sys.argv[9] else ""
lines = open(log).read().splitlines()
ups = [l.split("=", 1)[1] for l in lines if l.startswith("docker-env up RAVEL_SERVER_EXTRA_FLAGS=")]
recreates = [l.split("=", 1)[1] for l in lines if l.startswith("docker-env recreate ")]
folds = [re.search(r" catalog fold --tenant \S+ --shards \S+ (.*)$", l).group(1)
         for l in lines if l.startswith("docker compose ") and " catalog fold " in l]
on = f" {cli_on}" if cli_on else ""
want_recreates = [unrouted, unrouted] + ([control, unrouted] if control else []) + [routed]
want_folds = [f"--signal metrics --writers-stopped{off}", f"--signal metrics{off} --json",
              f"--rebuild-key-index --signal metrics{on} --json"]
if arms == "arms":
    want_recreates += [routed, routed]
    leafy = f"--signal metrics --writers-stopped --key-index-leaves{on} --json"
    want_folds += [leafy, f"--signal metrics --writers-stopped{off} --json", leafy, leafy]
problems = []
if ups != [up]:
    problems.append(f"up flags {ups}, want [{up!r}]")
if recreates != want_recreates:
    problems.append(f"recreate flags {recreates}, want {want_recreates}")
if folds != want_folds:
    problems.append(f"fold flags {folds}, want {want_folds}")
for p in problems:
    print(f"{case}: {p}")
sys.exit(1 if problems else 0)
PY
}

# zs1: an image built before #4145 (opt-ins only) for the main image and the
# control: the label index flag passed only where it is wanted on, every arm
# on so every flag site runs.
MB_STAGE1=1 MB_STAGE1_ARMS=extra-hour,l1,erasure MB_CONTROL_IMAGE="${CONTROL_IMAGE}" MB_CONTROL_SOURCE_COMMIT="${CONTROL_COMMIT}" \
  STUB_HELP_STYLE=opt-in STUB_RUN_FIGURES="${TMP}/run-arms.json" run_stage1 zs1 ci
expect_rc zs1 0
if stage1_flags_check zs1 "${LOG}" "--fold-key-index-leaves" "--disable-fold --fold-key-index-leaves" \
  "--disable-fold --fold-key-index-leaves --fold-metrics-label-index" "--disable-fold --fold-key-index-leaves" \
  "--metrics-label-index" arms; then
  pass "zs1: opt-in images: up, unrouted and control pass no label index flag, routed --fold-metrics-label-index, every leaf-building fold --metrics-label-index"
else
  fail "zs1: the flags on opt-in images are not the listed ones"
fi
check "zs1: the stamps carry the opt-in flags" '{k: j("stamps.json")["stage1"][f"server_flags_{k}"] for k in ("up", "unrouted", "routed", "control")} == {"up": "--fold-key-index-leaves", "unrouted": "--disable-fold --fold-key-index-leaves", "routed": "--disable-fold --fold-key-index-leaves --fold-metrics-label-index", "control": "--disable-fold --fold-key-index-leaves"} and {k: (v["spelling"], v["on"], v["off"]) for k, v in j("stamps.json")["stage1"]["label_index_flags"].items() if k != "method"} == {"server": ("opt-in", "--fold-metrics-label-index", ""), "cli": ("opt-in", "--metrics-label-index", ""), "control_server": ("opt-in", "--fold-metrics-label-index", "")}'
check "zs1: each pass's fold state names the flags it ran with" 'j("stamps.json")["stage1"]["unrouted"]["fold_state"].endswith("; ravel-server --disable-fold --fold-key-index-leaves") and j("stamps.json")["stage1"]["routed"]["fold_state"].endswith("; ravel-server --disable-fold --fold-key-index-leaves --fold-metrics-label-index") and j("stamps.json")["stage1"]["control"]["fold_state"].endswith("; ravel-server --disable-fold --fold-key-index-leaves; image '"${CONTROL_IMAGE}"'")'
check "zs1: the unrouted snapshot holds no label_value leaf" 'j("stamps.json")["stage1"]["unrouted_catalog"]["label_value_leaf_parts"] == 0'
expect_no_log "zs1: no flag refused" "docker-reject "

# zs2: images built after #4145 (opt-outs only) for the main image and the
# control: the opt-out passed wherever the index is wanted off, nothing where
# it is wanted on. The probes run before up, without a network. The arms'
# folds on an opt-out image are case za's.
MB_STAGE1=1 MB_CONTROL_IMAGE="${CONTROL_IMAGE}" MB_CONTROL_SOURCE_COMMIT="${CONTROL_COMMIT}" \
  STUB_HELP_STYLE=opt-out STUB_CONTROL_HELP_STYLE=opt-out run_stage1 zs2 ci
expect_rc zs2 0
if stage1_flags_check zs2 "${LOG}" "${UP_FLAGS}" "${UNROUTED_FLAGS}" "${ROUTED_FLAGS}" "${UNROUTED_FLAGS}" "" ""; then
  pass "zs2: opt-out images: up, unrouted and control pass --no-fold-metrics-label-index, routed and the leaf rebuild no label index flag"
else
  fail "zs2: the flags on opt-out images are not the listed ones"
fi
check "zs2: stage1.label_index_flags names each binary's image, spelling, help file and resolved flags" '{k: v for k, v in j("stamps.json")["stage1"]["label_index_flags"].items() if k != "method"} == {"server": {"image": "'"${IMAGE}"'", "command": "ravel-server --help", "spelling": "opt-out", "on": "", "off": "--no-fold-metrics-label-index", "help": "stage1-flags.server.help.txt"}, "cli": {"image": "'"${IMAGE}"'", "command": "ravel-cli catalog fold --help", "spelling": "opt-out", "on": "", "off": "--no-metrics-label-index", "help": "stage1-flags.cli.help.txt"}, "control_server": {"image": "'"${CONTROL_IMAGE}"'", "command": "ravel-server --help", "spelling": "opt-out", "on": "", "off": "--no-fold-metrics-label-index", "help": "stage1-flags.control_server.help.txt"}} and j("stamps.json")["stage1"]["server_flags_control"] == "'"${UNROUTED_FLAGS}"'" and "stage1-flags" in j("stamps.json")["steps_completed"]'
check "zs2: the unrouted snapshot holds no label_value leaf (the background fold ran with the opt-out)" 'j("stamps.json")["stage1"]["unrouted_catalog"]["label_value_leaf_parts"] == 0'
for f in stage1-flags.server.help.txt stage1-flags.cli.help.txt stage1-flags.control_server.help.txt; do
  expect_file zs2 "$f"
done
if python3 -I - "${LOG}" "${IMAGE}" "${CONTROL_IMAGE}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
main, control = sys.argv[2:4]
probes = [l for l in lines if l.startswith("docker run ")]
up = next(i for i, l in enumerate(lines) if l.startswith("docker-env up "))
want = [f"docker run --rm --network none --entrypoint /usr/local/bin/ravel-cli {main} catalog fold --help",
        f"docker run --rm --network none --entrypoint /usr/local/bin/ravel-server {main} --help",
        f"docker run --rm --network none --entrypoint /usr/local/bin/ravel-cli {main} catalog fold --help",
        f"docker run --rm --network none --entrypoint /usr/local/bin/ravel-server {control} --help"]
sys.exit(0 if probes == want and all(lines.index(p) < up for p in probes) else 1)
PY
  pass "zs2: fold-flags' probe and the three label index probes run before up, each binary's --help with no network"
else
  fail "zs2: the probes are not the four listed, before up"
fi

# zs3: a binary listing neither spelling, or both, fails stage1-flags before
# anything is brought up: the label index's state on it is unknown.
for style in neither both; do
  MB_STAGE1=1 STUB_HELP_STYLE="${style}" run_stage1 "zs3-${style}" ci
  expect_rc "zs3-${style}" 70
  check "zs3-${style}: stage1-flags named, the stamp says what the help listed" 'j("stamps.json")["failed_step"] == "stage1-flags" and j("stamps.json")["stage1"]["label_index_flags"].startswith("refused: /usr/local/bin/ravel-server --help in '"${IMAGE}"' lists '"${style}"' --fold-metrics-label-index ") and j("stamps.json")["stage1"]["server_flags_up"] is None'
  expect_err "zs3-${style}: the refusal names the binary and the spelling" "refused: /usr/local/bin/ravel-server --help in ${IMAGE} lists ${style} --fold-metrics-label-index "
  expect_no_log "zs3-${style}: nothing brought up" "docker-env up "
done
# zs4: the main image probes clean, the control image lists neither.
MB_STAGE1=1 MB_CONTROL_IMAGE="${CONTROL_IMAGE}" MB_CONTROL_SOURCE_COMMIT="${CONTROL_COMMIT}" STUB_CONTROL_HELP_STYLE=neither run_stage1 zs4 ci
expect_rc zs4 70
expect_err "zs4: the refusal names the control image" "refused: /usr/local/bin/ravel-server --help in ${CONTROL_IMAGE} lists neither --fold-metrics-label-index nor --no-fold-metrics-label-index"
expect_no_log "zs4: nothing brought up" "docker-env up "
# zs5: the probe itself fails.
MB_STAGE1=1 STUB_HELP_EXIT=125 run_stage1 zs5 ci
expect_rc zs5 70
check "zs5: stage1-flags named, the stamp names the failed docker run" 'j("stamps.json")["failed_step"] == "stage1-flags" and j("stamps.json")["stage1"]["label_index_flags"] == "failed: docker run --rm --network none --entrypoint /usr/local/bin/ravel-server '"${IMAGE}"' --help exited 125"'
expect_no_log "zs5: nothing brought up" "docker-env up "
# zs6: without MB_STAGE1 no label index probe runs; fold-flags' probe runs
# in every full run.
if [ "$(grep '^docker run ' "${TMP}/z6/calls.log")" = "docker run --rm --network none --entrypoint /usr/local/bin/ravel-cli ${IMAGE} catalog fold --help" ]; then
  pass "zs6 (z6's run): MB_STAGE1=0 probes only ravel-cli catalog fold --help, for fold-flags"
else
  fail "zs6 (z6's run): MB_STAGE1=0 probes other than fold-flags' one: $(grep '^docker run ' "${TMP}/z6/calls.log")"
fi

# --- kl: the leaf-off fold flag (issue #4202) ------------------------------------
# An image built after issue #4200 builds key-index leaves in every catalog
# fold unless given --no-key-index-leaves, and its help lists both leaf
# flags; one built before builds them only with --key-index-leaves and
# refuses the opt-out (the stub exits 2 and logs docker-reject). The folds
# meant to build no leaf (fold, stage1-fold, stage1-extra-hour-fold-off)
# carry the opt-out exactly on the first; every other fold is unchanged.
# kl_stamp_check CASE SPELLING: stamps.json's key_index_leaves_flag for that
# spelling, and the help file it names.
kl_stamp_check() {
  local flag="" lists='["--key-index-leaves"]'
  if [ "$2" = opt-out ]; then
    flag="--no-key-index-leaves" lists='["--key-index-leaves", "--no-key-index-leaves"]'
  fi
  check "$1: key_index_leaves_flag stamps the ${2} reading" '{k: v for k, v in j("stamps.json")["key_index_leaves_flag"].items() if k != "method"} == {"flag": "'"${flag}"'", "spelling": "'"$2"'", "lists": '"${lists}"', "image": "'"${IMAGE}"'", "command": "ravel-cli catalog fold --help", "help": "fold-flags.help.txt", "folds": ["fold", "stage1-fold", "stage1-extra-hour-fold-off"]}'
  expect_file "$1" fold-flags.help.txt
}
# kl1: an opt-out leaf image with every arm on: the opt-out on the three
# leaf-off folds, nowhere else, and no flag refused.
MB_STAGE1=1 MB_STAGE1_ARMS=extra-hour,l1,erasure STUB_LEAF_HELP_STYLE=opt-out \
  STUB_RUN_FIGURES="${TMP}/run-arms.json" run_stage1 kl1 ci
expect_rc kl1 0
if stage1_flags_check kl1 "${LOG}" "${UP_FLAGS}" "${UNROUTED_FLAGS}" "${ROUTED_FLAGS}" "" "" arms --no-key-index-leaves; then
  pass "kl1: an opt-out leaf image: --no-key-index-leaves on fold, stage1-fold and stage1-extra-hour-fold-off only"
else
  fail "kl1: the folds on an opt-out leaf image do not carry exactly the listed flags"
fi
expect_no_log "kl1: no flag refused" "docker-reject "
kl_stamp_check kl1 opt-out
check "kl1: the stage1-fold baseline built no label_value leaf" 'j("stamps.json")["stage1"]["unrouted_catalog"]["label_value_leaf_parts"] == 0'
check "kl1: the extra-hour leaf-off fold wrote no leaf" 'j("stamps.json")["stage1"]["extra_hour_fold_off"]["key_index_leaves_written"] == 0'
# kl2: the same run on an opt-in leaf image: no leaf flag on those folds.
MB_STAGE1=1 MB_STAGE1_ARMS=extra-hour,l1,erasure STUB_LEAF_HELP_STYLE=opt-in \
  STUB_RUN_FIGURES="${TMP}/run-arms.json" run_stage1 kl2 ci
expect_rc kl2 0
if stage1_flags_check kl2 "${LOG}" "${UP_FLAGS}" "${UNROUTED_FLAGS}" "${ROUTED_FLAGS}" "" "" arms ""; then
  pass "kl2: an opt-in leaf image: no leaf-off flag on any fold"
else
  fail "kl2: the folds on an opt-in leaf image do not carry exactly the listed flags"
fi
expect_no_log "kl2: no flag refused" "docker-reject "
kl_stamp_check kl2 opt-in
# kl3: without MB_STAGE1, the folded step's fold carries the opt-out on an
# opt-out leaf image, and the probe runs before up.
STUB_LEAF_HELP_STYLE=opt-out run_stage1 kl3 ci
expect_rc kl3 0
expect_log "kl3: the folded step's fold passes --no-key-index-leaves" "ravel.yml run --rm --no-deps -T ravel-qualify --store s3 --tenant-hash-unkeyed catalog fold --tenant metricsbench --shards 4 --signal metrics --writers-stopped --no-key-index-leaves"
expect_no_log "kl3: no flag refused" "docker-reject "
kl_stamp_check kl3 opt-out
check "kl3: the fold stamp carries the report's key_index_leaves_written 0" 'j("stamps.json")["ravel_catalog_fold_writers_stopped"]["key_index_leaves_written"] == 0'
if python3 -I - "${LOG}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
probe = next(i for i, l in enumerate(lines) if l.startswith("docker run ") and l.endswith(" catalog fold --help"))
up = next(i for i, l in enumerate(lines) if l.startswith("docker-env up "))
sys.exit(0 if probe < up else 1)
PY
  pass "kl3: fold-flags' probe runs before up"
else
  fail "kl3: fold-flags' probe does not run before up"
fi
# kl4: the probe fails: exit 70 at fold-flags with nothing up.
STUB_FOLD_HELP_EXIT=125 run_stage1 kl4 ci
expect_rc kl4 70
check "kl4: fold-flags named, the stamp names the failed docker run" 'j("stamps.json")["failed_step"] == "fold-flags" and j("stamps.json")["key_index_leaves_flag"] == "failed: docker run --rm --network none --entrypoint /usr/local/bin/ravel-cli '"${IMAGE}"' catalog fold --help exited 125"'
expect_no_log "kl4: nothing brought up" "docker-env up "
# kl5 to kl8: a leaf-off fold must report key_index_leaves_written 0. The
# help lists the opt-out and each fold passes it, but the stubbed fold
# reports 3 leaves written all the same, as a ravel-cli that renamed or
# moved its opt-out would.
# kl5: the extra-hour leaf-off fold, which starts from the leafless HEAD
# (no switch-off over leaves) and leaves the snapshot's label_value parts
# alone.
MB_STAGE1=1 MB_STAGE1_ARMS=extra-hour STUB_LEAF_HELP_STYLE=opt-out STUB_LEAKED_LEAVES_FOLD=extra-off \
  run_stage1 kl5 ci
expect_rc kl5 70
expect_err "kl5: the refusal names the step, the figure and the flag" "step stage1-extra-hour failed: stage1.extra_hour_fold_off reports key_index_leaves_written 3, want 0, with the leaf-off flag (key_index_leaves_flag.flag) --no-key-index-leaves"
check "kl5: the extra hour is stamped refused after both folds, the leaf-off fold with no switch-off over leaves" 'j("stamps.json")["failed_step"] == "stage1-extra-hour" and j("stamps.json")["stage1"]["extra_hour"] == "refused: stage1.extra_hour_fold_off reports key_index_leaves_written 3, want 0, with the leaf-off flag (key_index_leaves_flag.flag) --no-key-index-leaves" and j("stamps.json")["stage1"]["extra_hour_fold_off"]["key_index_switch_off_over_leaves"] is False and j("stamps.json")["steps_completed"][-2:] == ["stage1-extra-hour-fold-on", "stage1-extra-hour-fold-off"]'
check "kl5: the label_value guards passed: the unrouted snapshot carried no label_value leaf" 'j("stamps.json")["stage1"]["unrouted_catalog"]["label_value_leaf_parts"] == 0'
# kl6: the folded step's fold.
STUB_LEAF_HELP_STYLE=opt-out STUB_LEAKED_LEAVES_FOLD=fold run_stage1 kl6 ci
expect_rc kl6 70
expect_err "kl6: the refusal names step fold and the figure" "step fold failed: fold wrote key-index leaves: key_index_leaves_written=3, want 0, with the leaf-off flag (key_index_leaves_flag.flag) --no-key-index-leaves"
check "kl6: fold named, its stamp carries the figure and the refusal" 'j("stamps.json")["failed_step"] == "fold" and j("stamps.json")["ravel_catalog_fold_writers_stopped"]["key_index_leaves_written"] == 3 and j("stamps.json")["ravel_catalog_fold_writers_stopped"]["precondition"] == "fold wrote key-index leaves: key_index_leaves_written=3, want 0, with the leaf-off flag (key_index_leaves_flag.flag) --no-key-index-leaves"'
expect_no_log "kl6: ravel-server not started after the refused fold" "ravel.yml up -d --no-deps --no-recreate ravel-server"
# kl7: the stage1-fold baseline. Its leaves carry no label_value ref, so the
# unrouted pass's label_value guard alone would let them through.
MB_STAGE1=1 STUB_LEAF_HELP_STYLE=opt-out STUB_LEAKED_LEAVES_FOLD=stage1-fold run_stage1 kl7 ci
expect_rc kl7 70
expect_err "kl7: the refusal names the unrouted step and the figure" "step stage1-unrouted failed: stage1.fold reports key_index_leaves_written 3, want 0, with the leaf-off flag (key_index_leaves_flag.flag) --no-key-index-leaves"
check "kl7: stage1.unrouted stamped refused before any unrouted pass" 'j("stamps.json")["failed_step"] == "stage1-unrouted" and j("stamps.json")["stage1"]["unrouted"] == "refused: stage1.fold reports key_index_leaves_written 3, want 0, with the leaf-off flag (key_index_leaves_flag.flag) --no-key-index-leaves" and j("stamps.json")["stage1"]["unrouted_catalog"] is None and j("stamps.json")["steps_completed"][-1] == "stage1-fold"'
# kl8: a fold report from a ravel-cli that predates key-index leaves has no
# key_index_leaves_written line: the fold step passes and says so.
STUB_FOLD_NO_LEAF_LINE=1 run_stage1 kl8 ci
expect_rc kl8 0
check "kl8: the fold stamp says the report has no leaf line" 'j("stamps.json")["ravel_catalog_fold_writers_stopped"]["key_index_leaves_written"].startswith("absent: fold.out carries no key_index_leaves_written line") and j("stamps.json")["ravel_catalog_fold_writers_stopped"]["precondition"] == "met"'

# --- si: the series route (ADR-4146 step M1, issue #4146) ---------------------------
# STUB_SERIES_HELP=both lists --fold-metrics-series-index in ravel-server's
# help and --metrics-series-index in ravel-cli catalog fold's; the stubbed
# routed records carry the series members once ravel-server runs with the
# server flag, every pair answered and 3 segments pruned by the series index.
SERIES_ROUTED_FLAGS="${ROUTED_FLAGS} --fold-metrics-series-index"
# si1: the switch on, an opt-out image: the server flag on the routed passes
# only, the fold flag on the leaf rebuild only, each stamped, and every
# series-answered record checked against expected_series_prunes.
MB_STAGE1=1 MB_SERIES_INDEX=1 STUB_SERIES_HELP=both run_stage1 si1 cardinality
expect_rc si1 0
if stage1_flags_check si1 "${LOG}" "${UP_FLAGS}" "${UNROUTED_FLAGS}" "${SERIES_ROUTED_FLAGS}" "" "--metrics-series-index" ""; then
  pass "si1: --fold-metrics-series-index on the routed recreate alone, --metrics-series-index on the stage1-leaves rebuild alone"
else
  fail "si1: the series flags are not on exactly the routed recreate and the leaf rebuild"
fi
expect_no_log "si1: no flag refused" "docker-reject "
check "si1: stage1.series_index names both flags and the help files they were found in" '{k: v for k, v in j("stamps.json")["stage1"]["series_index"].items() if k != "method"} == {"enabled": True, "switch": "MB_SERIES_INDEX=1", "server_flag": "--fold-metrics-series-index", "server_help": "stage1-flags.server.help.txt", "cli_flag": "--metrics-series-index", "cli_help": "stage1-flags.cli.help.txt"} and all(w in j("stamps.json")["stage1"]["series_index"]["method"] for w in ("option line", "label index on", "server_flags_routed", "stage1-leaves"))'
check "si1: server_flags_routed and the restart stamp carry the server flag, up and unrouted do not" 'j("stamps.json")["stage1"]["server_flags_routed"] == "'"${SERIES_ROUTED_FLAGS}"'" and j("stamps.json")["stage1"]["restart"].startswith("recreated: docker compose up -d --no-deps --force-recreate ravel-server with RAVEL_SERVER_EXTRA_FLAGS='"'${SERIES_ROUTED_FLAGS}'"'") and j("stamps.json")["stage1"]["server_flags_up"] == "'"${UP_FLAGS}"'" and j("stamps.json")["stage1"]["server_flags_unrouted"] == "'"${UNROUTED_FLAGS}"'"'
check "si1: stage1-leaves-series follows stage1-leaves and stamps the rebuild report's series figures" 'j("stamps.json")["steps_completed"][j("stamps.json")["steps_completed"].index("readback-folded"):] == ["readback-folded","stage1-fold","stage1-unrouted","stage1-leaves","stage1-leaves-series","stage1-restart","stage1-routed","stage1-holders"] and {k: v for k, v in j("stamps.json")["stage1"]["leaves"]["series_index"].items() if k != "method"} == {"file": "stage1-leaves.json", "series_index_parts_over_cap": 0, "field_pairs": {"series_label": 7, "series_class": 5, "class_objects": 4}}'
check "si1: every route_bound statement's series-answered record checked, none mismatching, none unchecked" 'j("stamps.json")["stage1"]["holders"]["series_index"] is True and j("stamps.json")["stage1"]["holders"]["series_prune_mismatches_count"] == 0 and j("stamps.json")["stage1"]["holders"]["series_prune_mismatches"] == [] and j("stamps.json")["stage1"]["holders"]["series_prune_unchecked_count"] == 0 and j("stamps.json")["stage1"]["holders"]["series_prune_records_checked"] == len('"${CORPUS_IDS}"') and j("stamps.json")["stage1"]["holders"]["series_route_records"] == {"answered": len('"${CORPUS_IDS}"')}'
check "si1: the label prune check skips statements whose records the series route answered" 'j("stamps.json")["stage1"]["holders"]["routed_prune_mismatches_count"] == 0 and j("stamps.json")["stage1"]["holders"]["routed_prune_unchecked_count"] == 0'
check "si1: each statement carries its series figures and its records' series members, seriesIndexPasses included" 'all({k: s[k] for k in ("series_holders", "expected_series_prunes", "routed_pruned_by_series_index", "series_opened_minus_expected")} == {"series_holders": 1, "expected_series_prunes": 3, "routed_pruned_by_series_index": [3], "series_opened_minus_expected": 3} and [{k: v for k, v in r.items() if k not in ("seriesIndex", "seriesIndexPasses")} for r in s["series_index_records"]] == [{"pass": 1, "rep": 1, "series_route": "answered", "segmentsFetched": 4, "segmentsPrunedBySeriesIndex": 3, "segmentsPrunedByLabelIndex": 0}] and s["series_index_records"][0]["seriesIndex"]["planPartsAnswered"] == 3 and [p["pass"] for p in s["series_index_records"][0]["seriesIndexPasses"]] == ["A", "B", "C"] and all(len(p) == 13 for p in s["series_index_records"][0]["seriesIndexPasses"]) for s in j("stamps.json")["stage1"]["holders"]["statements"])'
check "si1: the series check sentence names what it compares" 'all(w in j("stamps.json")["stage1"]["holders"]["series_prune_check"] for w in ("segmentsPrunedBySeriesIndex", "== expected_series_prunes", "the resolved set less series_holders", "planPartsAnswered", "mixed"))'

# si2: an opt-in image (built before #4145) with every arm on: the server
# flag beside --fold-metrics-label-index wherever the routed flags run, the
# fold flag after --metrics-label-index on every leaf-on fold.
MB_STAGE1=1 MB_SERIES_INDEX=1 MB_STAGE1_ARMS=extra-hour,l1,erasure STUB_HELP_STYLE=opt-in STUB_SERIES_HELP=both \
  STUB_RUN_FIGURES="${TMP}/run-arms.json" run_stage1 si2 ci
expect_rc si2 0
if stage1_flags_check si2 "${LOG}" "--fold-key-index-leaves" "--disable-fold --fold-key-index-leaves" \
  "--disable-fold --fold-key-index-leaves --fold-metrics-label-index --fold-metrics-series-index" "" \
  "--metrics-label-index --metrics-series-index" arms; then
  pass "si2: opt-in image, every arm: the series flags ride beside the label index's opt-in on the routed recreates and every leaf-on fold"
else
  fail "si2: the series flags on an opt-in image are not on exactly the routed recreates and the leaf-on folds"
fi
expect_no_log "si2: no flag refused" "docker-reject "

# si3: a series-answered record whose segmentsPrunedBySeriesIndex is not
# expected_series_prunes: the statement named with both figures.
MB_STAGE1=1 MB_SERIES_INDEX=1 STUB_SERIES_HELP=both STUB_HOLDERS_SERIES_OFF=mb_selective_job_rate_sum run_stage1 si3 cardinality
expect_rc si3 0
check "si3: the statement named with its expected series prunes, series holders and the routed figures" 'j("stamps.json")["stage1"]["holders"]["series_prune_mismatches_count"] == 1 and j("stamps.json")["stage1"]["holders"]["series_prune_mismatches"] == [{"id": "mb_selective_job_rate_sum", "expected_series_prunes": 2, "series_holders": 2, "routed_pruned_by_series_index": [3]}] and j("stamps.json")["stage1"]["holders"]["series_prune_unchecked_count"] == 0'

# si4: a statement whose pairs the route declined is held to the label prune
# check (its expected_routed_prunes off by one here, so it mismatches there);
# one it answered in part is series_prune_unchecked and in neither check.
MB_STAGE1=1 MB_SERIES_INDEX=1 STUB_SERIES_HELP=both STUB_SERIES_DECLINED_ENTRY=mb_selective_job_rate_sum \
  STUB_HOLDERS_PRUNES_OFF=mb_selective_job_rate_sum STUB_SERIES_MIXED_ENTRY=mb_single_counter_rate run_stage1 si4 cardinality
expect_rc si4 0
check "si4: the declined statement mismatches the label check, the mixed one is series_prune_unchecked, the rest are series-checked" 'j("stamps.json")["stage1"]["holders"]["routed_prune_mismatches"] == [{"id": "mb_selective_job_rate_sum", "expected_routed_prunes": 2, "value_holders": 2, "routed_pruned_by_label_index": [3]}] and j("stamps.json")["stage1"]["holders"]["routed_prune_unchecked_count"] == 0 and j("stamps.json")["stage1"]["holders"]["series_prune_unchecked"] == [{"id": "mb_single_counter_rate", "why": "series_route mixed"}] and j("stamps.json")["stage1"]["holders"]["series_prune_mismatches_count"] == 0 and j("stamps.json")["stage1"]["holders"]["series_prune_records_checked"] == len('"${CORPUS_IDS}"') - 2 and j("stamps.json")["stage1"]["holders"]["series_route_records"] == {"answered": len('"${CORPUS_IDS}"') - 2, "declined": 1, "mixed": 1}'

# si5 to si9: refusals. Without MB_STAGE1, or with a value other than 1 or 0,
# the usage is refused before anything runs.
MB_SERIES_INDEX=1 STUB_SERIES_HELP=both run_stage1 si5 ci
expect_rc si5 64
expect_err "si5: the refusal names MB_STAGE1=1" "MB_SERIES_INDEX=1 routes the Stage 1 passes through the metrics series index and needs MB_STAGE1=1"
expect_no_log "si5: nothing brought up" "docker-env up "
MB_STAGE1=1 MB_SERIES_INDEX=yes STUB_SERIES_HELP=both run_stage1 si6 ci
expect_rc si6 64
expect_err "si6: the refusal names the value" "MB_SERIES_INDEX takes 1 (on) or 0 (off), got 'yes'"
expect_no_log "si6: nothing brought up" "docker-env up "
# A binary whose help lacks its series flag fails stage1-flags before up.
for help in none:server cli:server server:cli; do
  case_name="si-help-${help%%:*}"
  missing="${help##*:}"
  if [ "${missing}" = server ]; then
    want="refused: MB_SERIES_INDEX=1 needs --fold-metrics-series-index, and ravel-server --help in ${IMAGE} does not list it; see ${TMP}/${case_name}/out/stage1-flags.server.help.txt"
  else
    want="refused: MB_SERIES_INDEX=1 needs --metrics-series-index, and ravel-cli catalog fold --help in ${IMAGE} does not list it; see ${TMP}/${case_name}/out/stage1-flags.cli.help.txt"
  fi
  MB_STAGE1=1 MB_SERIES_INDEX=1 STUB_SERIES_HELP="${help%%:*}" run_stage1 "${case_name}" ci
  expect_rc "${case_name}" 70
  check "${case_name}: stage1-flags named, stage1.series_index says which flag the ${missing} help lacks" 'j("stamps.json")["failed_step"] == "stage1-flags" and j("stamps.json")["stage1"]["series_index"] == "'"${want}"'" and "stage1-flags" not in j("stamps.json")["steps_completed"]'
  expect_err "${case_name}: the refusal names the flag and the help file" "${want}"
  expect_no_log "${case_name}: nothing brought up" "docker-env up "
done

# si7: the Ravel-only shape: up takes the routed flags, the series flag
# included, and both of its folds pass --metrics-series-index.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 MB_SERIES_INDEX=1 STUB_SERIES_HELP=both run_stage1 si7 history --ravel-only
expect_rc si7 0
expect_log "si7: up runs ravel-server with the series flag" "docker-env up RAVEL_SERVER_EXTRA_FLAGS=--fold-key-index-leaves --fold-metrics-series-index"
if [ "$(grep -c '^docker compose .* catalog fold .* --writers-stopped --key-index-leaves --metrics-series-index --json$' "${LOG}")" -eq 2 ] &&
  [ "$(grep -c '^docker compose .* catalog fold ' "${LOG}")" -eq 2 ]; then
  pass "si7: both Ravel-only folds pass --metrics-series-index"
else
  fail "si7: the Ravel-only folds are not the two with --metrics-series-index: $(grep '^docker compose .* catalog fold ' "${LOG}")"
fi

# si8: the switch off on an image that lists the series flags: no series flag
# anywhere, no series stamp, and the holders stamp and stage1-compare.json
# equal case z's (the same profile and stubs, the switch unset there too).
MB_STAGE1=1 MB_SERIES_INDEX=0 STUB_SERIES_HELP=both run_stage1 si8 cardinality
expect_rc si8 0
expect_no_log "si8: no server series flag" "--fold-metrics-series-index"
expect_no_log "si8: no fold series flag" "--metrics-series-index"
check "si8: no series stamp, step or holders field" '"series_index" not in j("stamps.json")["stage1"] and "series_index" not in j("stamps.json")["stage1"]["leaves"] and "stage1-leaves-series" not in j("stamps.json")["steps_completed"] and not any(k.startswith("series") and k != "series_total" for k in j("stamps.json")["stage1"]["holders"]) and not any(k.startswith("series") for s in j("stamps.json")["stage1"]["holders"]["statements"] for k in s)'
check "si8: the holders stamp and stage1-compare.json equal case z's" 'j("stamps.json")["stage1"]["holders"] == j("'"${TMP}/z/out/stamps.json"'")["stage1"]["holders"] and j("stage1-compare.json") == j("'"${TMP}/z/out/stage1-compare.json"'")'
OUT="${TMP}/z/out"
LOG="${TMP}/z/calls.log"
expect_no_log "si8 (z's run): the switch unset passes no series flag" "series-index"

# si10: a rebuild report without a whole series_index_parts_over_cap fails
# stage1-leaves-series before the routed pass.
MB_STAGE1=1 MB_SERIES_INDEX=1 STUB_SERIES_HELP=both STUB_SERIES_PARTS_OVER_CAP=null run_stage1 si10 ci
expect_rc si10 70
check "si10: stage1-leaves-series named, its stamp says what the report lacks, no routed pass" 'j("stamps.json")["failed_step"] == "stage1-leaves-series" and j("stamps.json")["stage1"]["leaves"]["series_index"] == "failed: stage1-leaves.json has no whole series_index_parts_over_cap" and "stage1-leaves" in j("stamps.json")["steps_completed"] and "stage1-routed" not in j("stamps.json")["steps_completed"]'

# --- z: stage1-check.sh ------------------------------------------------------------------
CHECK="${HERE}/../stage1-check.sh"
CI_BANDS="${HERE}/../stage1-bands.ci.json"
# run_check NAME BANDS DIR: rc, CHECK_OUT and CHECK_ERR.
run_check() {
  CHECK_OUT="${TMP}/$1.check.out"
  CHECK_ERR="${TMP}/$1.check.err"
  rc=0
  bash "${CHECK}" "$2" "$3" >"${CHECK_OUT}" 2>"${CHECK_ERR}" || rc=$?
}
expect_check_err() {
  if grep -qxF -- "$2" "${CHECK_ERR}"; then pass "$1"; else fail "$1 (no line '$2' in stderr: $(cat "${CHECK_ERR}"))"; fi
}
FIGURES="$(python3 -I -c 'import json,sys; print(len(json.load(open(sys.argv[1]))["figures"]))' "${CI_BANDS}")"
ARM_FIGURES="$(python3 -I -c 'import json,sys; print(sum("when" in f for f in json.load(open(sys.argv[1]))["figures"]))' "${CI_BANDS}")"

# Clean: the shipped ci band file against case z1's run, every arm's figure n/a.
run_check clean "${CI_BANDS}" "${TMP}/z1/out"
if [ "${rc}" -eq 0 ] && [ "$(wc -l <"${CHECK_OUT}")" -eq "${FIGURES}" ] && [ "$(grep -c '^ok ' "${CHECK_OUT}")" -eq $((FIGURES - ARM_FIGURES)) ] &&
  [ "$(grep -c '^n/a ' "${CHECK_OUT}")" -eq "${ARM_FIGURES}" ] && [ "${ARM_FIGURES}" -eq 26 ] &&
  grep -qxF 'n/a l1_objects: stage1.arms.l1 is false, not true (stamps.json stage1.l1_objects.l1_objects)' "${CHECK_OUT}" &&
  grep -qxF 'n/a erasure_keys_surviving: stage1.arms.erasure is false, not true (stamps.json stage1.erasure_leaves.keys_surviving_count)' "${CHECK_OUT}" &&
  grep -q '^n/a erasure_reference_prune_mismatch: stage1.erasure_reference_snapshot is "skipped: ' "${CHECK_OUT}" &&
  grep -qxF 'ok leaves_parts_rebuilt = 3 in [1, null] (stamps.json stage1.leaves.parts_rebuilt)' "${CHECK_OUT}" &&
  grep -qxF 'ok unrouted_records_pruned_by_label_index = 0 in [0, 0] (stage1-compare.json passes.unrouted.records_pruned_by_label_index)' "${CHECK_OUT}" &&
  grep -qxF 'ok holders_selective_job_rate_sum = 2 in [1, null] (holders.json statements[id=mb_selective_job_rate_sum].holders)' "${CHECK_OUT}"; then
  pass "check clean: exit 0, one ok line per figure (${FIGURES}) but the ${ARM_FIGURES} arm figures, n/a with every arm off"
else
  fail "check clean: exit ${rc}, stdout $(cat "${CHECK_OUT}"), stderr $(cat "${CHECK_ERR}")"
fi

# The cardinality band file (issue #3868's pre-registration) against cases za
# and zn, re-stamped as cardinality runs: the file is not refused
# (exit 64 or 65), and every figure's file, path and when resolve, so no line
# reads missing or duplicated. Its bounds are the cardinality tenant's, so some
# of the stub's figures fall outside them; that is not what this checks.
CARD_BANDS="${HERE}/../stage1-bands.cardinality.json"
CARD_FIGURES="$(python3 -I -c 'import json,sys; print(len(json.load(open(sys.argv[1]))["figures"]))' "${CARD_BANDS}")"
# za runs every arm; zn runs the erasure arm alone, so every figure of the
# other arms must read n/a there rather than missing.
for c in za zn; do
  rm -rf "${TMP}/check-card-${c}" && cp -R "${TMP}/${c}/out" "${TMP}/check-card-${c}"
  python3 -I -c 'import json,sys; p=sys.argv[1]; d=json.load(open(p)); d["profile"]="cardinality"; json.dump(d,open(p,"w"))' "${TMP}/check-card-${c}/stamps.json"
  run_check "card-${c}" "${CARD_BANDS}" "${TMP}/check-card-${c}"
  card_failed="$(sed -n 's/^stage1-check: \([0-9]*\) of [0-9]* figures failed$/\1/p' "${CHECK_ERR}")"
  if { [ "${rc}" -eq 0 ] || [ "${rc}" -eq 1 ]; } && ! grep -qE '^(missing|duplicated) ' "${CHECK_ERR}" &&
    { { [ "${rc}" -eq 0 ] && [ "$(wc -l <"${CHECK_OUT}")" -eq "${CARD_FIGURES}" ]; } || { [ "${rc}" -eq 1 ] && [ -n "${card_failed}" ]; }; } &&
    [ "${CARD_FIGURES}" -eq 67 ]; then
    pass "check cardinality ${c}: the pre-registered file resolves every one of its ${CARD_FIGURES} figures (exit ${rc}, ${card_failed:-0} outside the cardinality bounds)"
  else
    fail "check cardinality ${c}: exit ${rc}, stderr $(cat "${CHECK_ERR}")"
  fi
done

# The series band file (ADR-4146 A1 and A6, predicted). si9 is si1 with
# mb_single_counter_rate given A1's figures: 141 series holders, 4 token-only
# objects and 145 objects opened, so every figure is in band.
SERIES_BANDS="${HERE}/../stage1-bands.series.cardinality.json"
SERIES_FIGURES="$(python3 -I -c 'import json,sys; print(len(json.load(open(sys.argv[1]))["figures"]))' "${SERIES_BANDS}")"
cat >"${TMP}/run-series-a1.json" <<'JSON'
{"holders": {"report": {},
             "statements": {"mb_single_counter_rate": {"series_holders": 141, "token_only_fetched": 4}}},
 "records": {"folded-routed": {"mb_single_counter_rate": {"segmentsFetched": 145}}}}
JSON
MB_STAGE1=1 MB_SERIES_INDEX=1 STUB_SERIES_HELP=both STUB_RUN_FIGURES="${TMP}/run-series-a1.json" run_stage1 si9 cardinality
expect_rc si9 0
run_check series-clean "${SERIES_BANDS}" "${TMP}/si9/out"
if [ "${rc}" -eq 0 ] && [ "${SERIES_FIGURES}" -eq 9 ] && [ "$(grep -c '^ok ' "${CHECK_OUT}")" -eq "${SERIES_FIGURES}" ] &&
  grep -qxF 'ok holders_series_prune_mismatches = 0 in [0, 0] (stamps.json stage1.holders.series_prune_mismatches_count)' "${CHECK_OUT}" &&
  grep -qxF 'ok holders_series_single_counter_rate_series_holders = 141 in [139, 143] (holders.json statements[id=mb_single_counter_rate].series_holders)' "${CHECK_OUT}" &&
  grep -qxF 'ok holders_series_single_counter_rate_opened_minus_expected = 0 in [0, 0] (stamps.json stage1.holders.statements[id=mb_single_counter_rate].series_opened_minus_expected)' "${CHECK_OUT}" &&
  grep -qxF 'ok leaves_series_index_parts_over_cap = 0 in [0, 0] (stamps.json stage1.leaves.series_index.series_index_parts_over_cap)' "${CHECK_OUT}"; then
  pass "check series: every one of the ${SERIES_FIGURES} figures in band on a run with A1's figures"
else
  fail "check series: exit ${rc}, stdout $(cat "${CHECK_OUT}"), stderr $(cat "${CHECK_ERR}")"
fi
# si3's mismatching statement fails the exact prune band.
run_check series-mismatch "${SERIES_BANDS}" "${TMP}/si3/out"
expect_rc series-mismatch 1
expect_check_err "check series si3: the series prune mismatch is out of band" 'out of band holders_series_prune_mismatches = 1 not in [0, 0] (stamps.json stage1.holders.series_prune_mismatches_count)'
# A run with the switch off carries none of the figures.
run_check series-off "${SERIES_BANDS}" "${TMP}/si8/out"
expect_rc series-off 1
expect_check_err "check series si8: the switch off leaves the series figures missing" 'missing holders_series_prune_mismatches: no series_prune_mismatches_count in stage1.holders (stamps.json stage1.holders.series_prune_mismatches_count)'

# The Ravel-only history band file (issue #3941's pre-registration) against
# case ro8's run: its L0 listing reached the deadline at 120013 ms, its L1
# read-back matched in 12 ms. The case sets the counts to history's after
# #4645: 87,608 L0 data objects, 120 L1 parts and 300 GETs on the series
# listing (ro8 itself has 40). A copy with the L1 listing at 40000 ms is
# out of band, and so is one with 25 L1 parts and 40 listing GETs, below
# both lower bounds.
RO_BANDS="${HERE}/../stage1-bands.ravel-only.history.json"
RO_FIGURES="$(python3 -I -c 'import json,sys; print(len(json.load(open(sys.argv[1]))["figures"]))' "${RO_BANDS}")"
rm -rf "${TMP}/check-ro" && cp -R "${TMP}/ro8/out" "${TMP}/check-ro"
python3 -I -c 'import json,sys; p=sys.argv[1]; d=json.load(open(p)); ro=d["ravel_only"]; ro["l0"]["objects"]["data"]["count"]=87608; ro["l1"]["objects"]["l1"]["count"]=120; ro["l1"]["readback"]["series_store_get_calls"]=300; json.dump(d,open(p,"w"))' "${TMP}/check-ro/stamps.json"
run_check ro-clean "${RO_BANDS}" "${TMP}/check-ro"
if [ "${rc}" -eq 0 ] && [ "${RO_FIGURES}" -eq 5 ] && [ "$(grep -c '^ok ' "${CHECK_OUT}")" -eq "${RO_FIGURES}" ] &&
  grep -qxF 'ok ravel_only_l0_data_objects = 87608 in [79000, 96000] (stamps.json ravel_only.l0.objects.data.count)' "${CHECK_OUT}" &&
  grep -qxF 'ok ravel_only_l0_series_query_ms = 120013 in [100000, 130000] (stamps.json ravel_only.l0.series_query_ms)' "${CHECK_OUT}" &&
  grep -qxF 'ok ravel_only_l1_parts = 120 in [76, 260] (stamps.json ravel_only.l1.objects.l1.count)' "${CHECK_OUT}" &&
  grep -qxF 'ok ravel_only_l1_series_query_ms = 12 in [0, 30000] (stamps.json ravel_only.l1.series_query_ms)' "${CHECK_OUT}" &&
  grep -qxF 'ok ravel_only_l1_series_store_get_calls = 300 in [150, 800] (stamps.json ravel_only.l1.readback.series_store_get_calls)' "${CHECK_OUT}"; then
  pass "check ravel-only: every one of the ${RO_FIGURES} figures in band on a history-shaped Ravel-only run"
else
  fail "check ravel-only: exit ${rc}, stdout $(cat "${CHECK_OUT}"), stderr $(cat "${CHECK_ERR}")"
fi
python3 -I -c 'import json,sys; p=sys.argv[1]; d=json.load(open(p)); d["ravel_only"]["l1"]["series_query_ms"]=40000; json.dump(d,open(p,"w"))' "${TMP}/check-ro/stamps.json"
run_check ro-slow-l1 "${RO_BANDS}" "${TMP}/check-ro"
expect_rc "check ravel-only L1 listing at 40000 ms" 1
expect_check_err "check ravel-only: the L1 listing at 40000 ms is out of band" 'out of band ravel_only_l1_series_query_ms = 40000 not in [0, 30000] (stamps.json ravel_only.l1.series_query_ms)'
expect_check_err "check ravel-only: one failure counted" "stage1-check: 1 of ${RO_FIGURES} figures failed"
python3 -I -c 'import json,sys; p=sys.argv[1]; d=json.load(open(p)); l1=d["ravel_only"]["l1"]; l1["series_query_ms"]=12; l1["objects"]["l1"]["count"]=25; l1["readback"]["series_store_get_calls"]=40; json.dump(d,open(p,"w"))' "${TMP}/check-ro/stamps.json"
run_check ro-low-l1 "${RO_BANDS}" "${TMP}/check-ro"
expect_rc "check ravel-only L1 parts and listing GETs below their lower bounds" 1
expect_check_err "check ravel-only: 25 L1 parts is below the band" 'out of band ravel_only_l1_parts = 25 not in [76, 260] (stamps.json ravel_only.l1.objects.l1.count)'
expect_check_err "check ravel-only: 40 listing GETs is below the band" 'out of band ravel_only_l1_series_store_get_calls = 40 not in [150, 800] (stamps.json ravel_only.l1.readback.series_store_get_calls)'
expect_check_err "check ravel-only: two failures counted" "stage1-check: 2 of ${RO_FIGURES} figures failed"

# The resumed shape (issue #4748) against both history files, at stub scale:
# copies of each band file with the object, part and GET bands moved to case
# re1's figures (300 data objects, 5 published L1 parts of 8 m/l1 keys, 40
# listing GETs, compacted: 2 and already: 0). The shipped file fails on
# ravel_only_l0_series_query_ms alone, which a resumed run stamps as
# inherited; the resume file has no such figure and passes.
re_scale() {
  python3 -I -c '
import json, sys
src, dst, bands = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
d = json.load(open(src))
for f in d["figures"]:
    if f["name"] in bands:
        f["min"], f["max"] = bands[f["name"]]
json.dump(d, open(dst, "w"))' "$1" "$2" "$3"
}
re_scale "${HERE}/../stage1-bands.ravel-only.history.json" "${TMP}/re-history-bands.json" \
  '{"ravel_only_l0_data_objects": [200, 400], "ravel_only_l1_parts": [5, 10], "ravel_only_l1_series_store_get_calls": [20, 80]}'
run_check re-history "${TMP}/re-history-bands.json" "${TMP}/re1/out"
expect_rc "check resumed run against the shipped history file" 1
expect_check_err "check resumed: the L0 listing is inherited, not a number" 'out of band ravel_only_l0_series_query_ms = "inherited: not measured in this run": not a number, band [100000, 130000] (stamps.json ravel_only.l0.series_query_ms)'
expect_check_err "check resumed: that is the one failure" "stage1-check: 1 of 5 figures failed"
RE_BANDS="${HERE}/../stage1-bands.ravel-only.history.resume.json"
re_scale "${RE_BANDS}" "${TMP}/re-resume-bands.json" \
  '{"ravel_only_l0_data_objects": [200, 400], "ravel_only_l1_compact_already": [0, 0], "ravel_only_l1_parts_published": [5, 5], "ravel_only_l1_series_store_get_calls": [20, 80]}'
run_check re-resume "${TMP}/re-resume-bands.json" "${TMP}/re1/out"
if [ "${rc}" -eq 0 ] && [ "$(grep -c '^ok ' "${CHECK_OUT}")" -eq 5 ] &&
  grep -qxF 'ok ravel_only_l1_parts_published = 5 in [5, 5] (stamps.json ravel_only.l1.l1_parts.published)' "${CHECK_OUT}" &&
  grep -qxF 'ok ravel_only_l1_compact_already = 0 in [0, 0] (stamps.json stage1.l1_compact.already)' "${CHECK_OUT}" &&
  grep -qxF 'ok ravel_only_l0_data_objects = 300 in [200, 400] (stamps.json ravel_only.l0.objects.data.count)' "${CHECK_OUT}"; then
  pass "check resumed: every figure of a stub-scale copy of the resume file in band on re1"
else
  fail "check resumed: exit ${rc}, stdout $(cat "${CHECK_OUT}"), stderr $(cat "${CHECK_ERR}")"
fi
if python3 -I - "${RE_BANDS}" <<'PY'; then
import json, sys
d = json.load(open(sys.argv[1]))
want = {"ravel_only_l0_data_objects": (79000, 96000), "ravel_only_l1_compact_already": (8, 8),
        "ravel_only_l1_parts_published": (76, 260), "ravel_only_l1_series_query_ms": (0, 30000),
        "ravel_only_l1_series_store_get_calls": (150, 800)}
ok = (d["schema"] == "metricsbench-stage1-bands/1" and d["profile"] == "history"
      and d["status"].startswith("predicted: draft for resuming mb-3941l1d's bucket")
      and {f["name"]: (f["min"], f["max"]) for f in d["figures"]} == want
      and all(f["basis"] for f in d["figures"]))
sys.exit(0 if ok else 1)
PY
  pass "check resumed: the shipped resume file's bands, each with a basis"
else
  fail "check resumed: the resume file's figures or bands are not the predicted ones"
fi

# The arms' bands: every figure in band on case za's run, every arm on, but
# the reference prune band, n/a since the extra-hour and l1 arms changed the
# snapshot the reference pass reads.
run_check arms "${CI_BANDS}" "${TMP}/za/out"
if [ "${rc}" -eq 0 ] && [ "$(grep -c '^ok ' "${CHECK_OUT}")" -eq $((FIGURES - 1)) ] && [ "$(grep -c '^n/a ' "${CHECK_OUT}")" -eq 1 ] &&
  grep -qxF 'ok extra_hour_leaf_bytes_ratio = 0.0033333333333333335 in [0, 0.01] (stamps.json stage1.extra_hour.leaf_bytes_ratio)' "${CHECK_OUT}" &&
  grep -qxF 'ok extra_hour_tail_parts = 1 in [1, null] (stamps.json stage1.extra_hour.tail_parts)' "${CHECK_OUT}" &&
  grep -qxF 'ok control_statements_slower = 0 in [0, 0] (stage1-control-compare.json statements_slower_count)' "${CHECK_OUT}" &&
  grep -qxF 'n/a erasure_reference_prune_mismatch: stage1.erasure_reference_snapshot is "changed: extra-hour, l1 (run after the routed pass, so the reference pass reads a snapshot the routed pass did not)", not "routed" (stage1-erasure-subject.json label_index_prune_mismatch_count)' "${CHECK_OUT}" &&
  grep -qxF 'ok erasure_pending_label_index_null = 0 in [0, 0] (stage1-erasure-compare.json other_records_label_index_null)' "${CHECK_OUT}" &&
  grep -qxF 'ok erasure_subject_entries_differing = 1 in [1, null] (stage1-erasure-subject.json entries_differing_count)' "${CHECK_OUT}" &&
  grep -qxF 'ok erasure_pending_status_unexpected = 0 in [0, 0] (stage1-erasure-compare.json other_records_status_unexpected)' "${CHECK_OUT}" &&
  grep -qxF 'ok erasure_pending_entries_without_hash = 0 in [0, 0] (stage1-erasure-compare.json entries_without_hash_count)' "${CHECK_OUT}" &&
  grep -qxF 'ok erasure_erased_hours = 3 in [1, null] (stamps.json stage1.erasure_leaves.erased_hours_count)' "${CHECK_OUT}" &&
  grep -qxF 'ok erasure_keys_surviving = 0 in [0, 0] (stamps.json stage1.erasure_leaves.keys_surviving_count)' "${CHECK_OUT}" &&
  grep -qxF 'ok erasure_carried_over_erased_hours = 0 in [0, 0] (stamps.json stage1.erasure_leaves.carried_over_parts_count)' "${CHECK_OUT}" &&
  grep -qxF 'ok erasure_stale_leaves = 0 in [0, 0] (stamps.json stage1.erasure_leaves.stale_leaves_count)' "${CHECK_OUT}" &&
  ! grep -q 'dropped_total\|fetch_memory' "${CHECK_OUT}"; then
  pass "check arms: exit 0, every figure ok on za's run but the reference prune band, n/a on a changed snapshot"
else
  fail "check arms: exit ${rc}, stdout $(cat "${CHECK_OUT}"), stderr $(cat "${CHECK_ERR}")"
fi
# Each arm's failing case: zb's control, zc's extra hour, zd's l1, ze's erasure.
run_check arm-control "${CI_BANDS}" "${TMP}/zb/out"
expect_rc "check control" 1
expect_check_err "check control: more GETs than the control" "out of band control_statements_more_gets = 24 not in [0, 0] (stage1-control-compare.json statements_more_gets_count)"
expect_check_err "check control: more bytes than the control" "out of band control_statements_more_bytes = 24 not in [0, 0] (stage1-control-compare.json statements_more_bytes_count)"
expect_check_err "check control: every statement slower" "out of band control_statements_slower = 24 not in [0, 0] (stage1-control-compare.json statements_slower_count)"
expect_check_err "check control: three failures counted" "stage1-check: 3 of ${FIGURES} figures failed"
run_check arm-control-spread "${CI_BANDS}" "${TMP}/zb2/out"
if [ "${rc}" -eq 0 ] &&
  grep -qxF 'ok control_statements_slower = 0 in [0, 0] (stage1-control-compare.json statements_slower_count)' "${CHECK_OUT}"; then
  pass "check control spread: zb2's 6% excess inside the spread passes"
else
  fail "check control spread: exit ${rc}, stderr $(cat "${CHECK_ERR}")"
fi
run_check arm-extra-hour-span "${CI_BANDS}" "${TMP}/zc2/out"
if [ "${rc}" -eq 0 ] &&
  grep -qxF 'ok extra_hour_leaf_bytes_ratio = 0.006666666666666667 in [0, 0.01] (stamps.json stage1.extra_hour.leaf_bytes_ratio)' "${CHECK_OUT}"; then
  pass "check extra hour span: zc2's 200 leaf bytes over the 30000 bytes the tail part covers pass"
else
  fail "check extra hour span: exit ${rc}, stderr $(cat "${CHECK_ERR}")"
fi
run_check arm-extra-hour "${CI_BANDS}" "${TMP}/zc/out"
expect_rc "check extra hour" 1
expect_check_err "check extra hour: the leaf bytes ratio" "out of band extra_hour_leaf_bytes_ratio = 0.3333333333333333 not in [0, 0.01] (stamps.json stage1.extra_hour.leaf_bytes_ratio)"
expect_check_err "check extra hour: the uncovered tail part" "out of band extra_hour_uncovered_tail_parts = 1 not in [0, 0] (stamps.json stage1.extra_hour.uncovered_tail_parts_count)"
expect_check_err "check extra hour: two failures counted" "stage1-check: 2 of ${FIGURES} figures failed"
run_check arm-l1 "${CI_BANDS}" "${TMP}/zd/out"
expect_rc "check l1" 1
expect_check_err "check l1: the differing hash" "out of band l1_entries_differing = 1 not in [0, 0] (stage1-l1-compare.json entries_differing_count)"
expect_check_err "check l1: the failed status" "out of band l1_records_status_unexpected = 1 not in [0, 0] (stage1-l1-compare.json other_records_status_unexpected)"
expect_check_err "check l1: two failures counted" "stage1-check: 2 of ${FIGURES} figures failed"
run_check arm-erasure "${CI_BANDS}" "${TMP}/ze/out"
expect_rc "check erasure" 1
expect_check_err "check erasure: a pending record the label index pruned" "out of band erasure_pending_pruned_by_label_index = 23 not in [0, 0] (stage1-erasure-compare.json other_records_pruned_by_label_index)"
expect_check_err "check erasure: the stale leaves" "out of band erasure_stale_leaves = 3 not in [0, 0] (stamps.json stage1.erasure_leaves.stale_leaves_count)"
expect_check_err "check erasure: a reference pass on the routed snapshot pruning fewer segments than the routed one" "out of band erasure_reference_prune_mismatch = 24 not in [0, 0] (stage1-erasure-subject.json label_index_prune_mismatch_count)"
expect_check_err "check erasure: a reference pass answering as the routed one" "out of band erasure_subject_entries_differing = 0 not in [1, null] (stage1-erasure-subject.json entries_differing_count)"
expect_check_err "check erasure: a pending record with no prune figure" "out of band erasure_pending_label_index_null = 1 not in [0, 0] (stage1-erasure-compare.json other_records_label_index_null)"
expect_check_err "check erasure: five failures counted" "stage1-check: 5 of ${FIGURES} figures failed"
run_check arm-erasure-unchanged "${CI_BANDS}" "${TMP}/zj/out"
expect_rc "check erasure unchanged" 1
expect_check_err "check erasure unchanged: no erased hour" "out of band erasure_erased_hours = 0 not in [1, null] (stamps.json stage1.erasure_leaves.erased_hours_count)"
expect_check_err "check erasure unchanged: every key surviving" "out of band erasure_keys_surviving = 300 not in [0, 0] (stamps.json stage1.erasure_leaves.keys_surviving_count)"
expect_check_err "check erasure unchanged: two failures counted" "stage1-check: 2 of ${FIGURES} figures failed"
run_check arm-erasure-routed "${CI_BANDS}" "${TMP}/zn/out"
if [ "${rc}" -eq 0 ] &&
  grep -qxF 'ok erasure_reference_prune_mismatch = 0 in [0, 0] (stage1-erasure-subject.json label_index_prune_mismatch_count)' "${CHECK_OUT}" &&
  grep -qxF 'ok erasure_keys_surviving = 0 in [0, 0] (stamps.json stage1.erasure_leaves.keys_surviving_count)' "${CHECK_OUT}"; then
  pass "check erasure routed: zn's reference snapshot is routed, so the prune band is checked, and passes"
else
  fail "check erasure routed: exit ${rc}, stdout $(cat "${CHECK_OUT}"), stderr $(cat "${CHECK_ERR}")"
fi
run_check arm-erasure-partial "${CI_BANDS}" "${TMP}/zo/out"
expect_rc "check erasure partial" 1
expect_check_err "check erasure partial: hour 490001's keys surviving the rewrite" "out of band erasure_keys_surviving = 150 not in [0, 0] (stamps.json stage1.erasure_leaves.keys_surviving_count)"
expect_check_err "check erasure partial: one failure counted" "stage1-check: 1 of ${FIGURES} figures failed"
run_check arm-erasure-carried "${CI_BANDS}" "${TMP}/zk/out"
expect_rc "check erasure carried" 1
expect_check_err "check erasure carried: parts 1 and 2 still over the erased hours" "out of band erasure_carried_over_erased_hours = 2 not in [0, 0] (stamps.json stage1.erasure_leaves.carried_over_parts_count)"
expect_check_err "check erasure carried: their leaves" "out of band erasure_stale_leaves = 2 not in [0, 0] (stamps.json stage1.erasure_leaves.stale_leaves_count)"
expect_check_err "check erasure carried: two failures counted" "stage1-check: 2 of ${FIGURES} figures failed"
run_check arm-erasure-unrelated "${CI_BANDS}" "${TMP}/zl/out"
expect_rc "check erasure unrelated" 1
expect_check_err "check erasure unrelated: a re-encode outside the erased hours does not pass for the rewrite" "out of band erasure_carried_over_erased_hours = 3 not in [0, 0] (stamps.json stage1.erasure_leaves.carried_over_parts_count)"
expect_check_err "check erasure unrelated: the carried parts' leaves" "out of band erasure_stale_leaves = 3 not in [0, 0] (stamps.json stage1.erasure_leaves.stale_leaves_count)"
expect_check_err "check erasure unrelated: two failures counted" "stage1-check: 2 of ${FIGURES} figures failed"
run_check arm-extra-hour-reencode "${CI_BANDS}" "${TMP}/zc3/out"
if [ "${rc}" -eq 0 ] &&
  grep -qxF 'ok extra_hour_tail_parts = 2 in [1, null] (stamps.json stage1.extra_hour.tail_parts)' "${CHECK_OUT}"; then
  pass "check extra hour re-encode: zc3's two tail parts pass"
else
  fail "check extra hour re-encode: exit ${rc}, stderr $(cat "${CHECK_ERR}")"
fi
# The arm figures no stub case moves out of band, set out of band in a copy of za's run.
cp -R "${TMP}/za/out" "${TMP}/check-arms"
python3 -I - "${TMP}/check-arms" <<'PY'
import json, os, sys
d = sys.argv[1]
def edit(name, fn):
    p = os.path.join(d, name)
    doc = json.load(open(p))
    fn(doc)
    json.dump(doc, open(p, "w"))
def stamps(doc):
    s = doc["stage1"]
    s["extra_hour"].update(tail_objects=0, start_mismatches=1, wall_ratio_on_off=11, tail_parts=0)
    s["l1_objects"]["l1_objects"] = 0
    s["erasure_leaves"]["erased_hours_count"] = 0
edit("stamps.json", stamps)
edit("stage1-control-compare.json", lambda c: c.update(statements_unchecked_count=1))
edit("stage1-l1-compare.json", lambda c: c.update(entries_compared=0))
edit("stage1-erasure-compare.json", lambda c: c.update(entries_compared=0, entries_differing_count=1,
                                                       other_records_status_unexpected=1, entries_without_hash_count=1))
PY
run_check arms-edited "${CI_BANDS}" "${TMP}/check-arms"
expect_rc "check arm figures" 1
expect_check_err "check arm figures: an unchecked control statement" "out of band control_statements_unchecked = 1 not in [0, 0] (stage1-control-compare.json statements_unchecked_count)"
expect_check_err "check arm figures: no tail object" "out of band extra_hour_tail_objects = 0 not in [1, null] (stamps.json stage1.extra_hour.tail_objects)"
expect_check_err "check arm figures: the folds' start HEADs differ" "out of band extra_hour_start_mismatches = 1 not in [0, 0] (stamps.json stage1.extra_hour.start_mismatches)"
expect_check_err "check arm figures: the leaf build's wall ratio" "out of band extra_hour_wall_ratio_on_off = 11 not in [0, 10] (stamps.json stage1.extra_hour.wall_ratio_on_off)"
expect_check_err "check arm figures: no L1 object" "out of band l1_objects = 0 not in [1, null] (stamps.json stage1.l1_objects.l1_objects)"
expect_check_err "check arm figures: no l1 entry compared" "out of band l1_entries_compared = 0 not in [1, null] (stage1-l1-compare.json entries_compared)"
expect_check_err "check arm figures: a pending hash differing" "out of band erasure_pending_entries_differing = 1 not in [0, 0] (stage1-erasure-compare.json entries_differing_count)"
expect_check_err "check arm figures: no pending entry compared" "out of band erasure_pending_entries_compared = 0 not in [1, null] (stage1-erasure-compare.json entries_compared)"
expect_check_err "check arm figures: no tail part" "out of band extra_hour_tail_parts = 0 not in [1, null] (stamps.json stage1.extra_hour.tail_parts)"
expect_check_err "check arm figures: a pending status other than ok or incorrect" "out of band erasure_pending_status_unexpected = 1 not in [0, 0] (stage1-erasure-compare.json other_records_status_unexpected)"
expect_check_err "check arm figures: a pending entry without a hash" "out of band erasure_pending_entries_without_hash = 1 not in [0, 0] (stage1-erasure-compare.json entries_without_hash_count)"
expect_check_err "check arm figures: no erased hour" "out of band erasure_erased_hours = 0 not in [1, null] (stamps.json stage1.erasure_leaves.erased_hours_count)"
expect_check_err "check arm figures: twelve failures counted" "stage1-check: 12 of ${FIGURES} figures failed"

# Out of band: case z2's differing hash.
run_check oob "${CI_BANDS}" "${TMP}/z2/out"
expect_rc "check out-of-band" 1
expect_check_err "check out-of-band: the figure, value and band named" "out of band entries_differing = 1 not in [0, 0] (stage1-compare.json entries_differing_count)"
expect_check_err "check out-of-band: one failure counted" "stage1-check: 1 of ${FIGURES} figures failed"

# Out of band: case z2b's multi-hash entry fails its own band, not entries_differing's.
run_check oob-multi "${CI_BANDS}" "${TMP}/z2b/out"
expect_rc "check out-of-band multi-hash" 1
expect_check_err "check out-of-band multi-hash: the figure, value and band named" "out of band entries_multi_hash = 1 not in [0, 0] (stage1-compare.json entries_multi_hash_count)"
expect_check_err "check out-of-band multi-hash: one failure counted" "stage1-check: 1 of ${FIGURES} figures failed"

# Missing: z1's run without holders.json, and with a stage1 stamp that is a failure string.
cp -R "${TMP}/z1/out" "${TMP}/check-missing"
rm "${TMP}/check-missing/holders.json"
python3 -I - "${TMP}/check-missing/stamps.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
d["stage1"]["leaves"] = "failed: ravel-cli catalog fold exited 1"
json.dump(d, open(sys.argv[1], "w"))
PY
run_check missing "${CI_BANDS}" "${TMP}/check-missing"
expect_rc "check missing" 1
expect_check_err "check missing: an absent file names the figure" "missing holders_selective_job_rate_sum: holders.json does not exist (holders.json statements[id=mb_selective_job_rate_sum].holders)"
expect_check_err "check missing: a failed stamp is not a figure" 'missing leaves_parts_rebuilt: stage1.leaves is str "failed: ravel-cli catalog fold exited 1", not an object (stamps.json stage1.leaves.parts_rebuilt)'
expect_check_err "check missing: six failures counted, holders.json's and the five leaves figures" "stage1-check: 6 of ${FIGURES} figures failed"

# Duplicated: a selector matching two elements, a key twice in one object, a figure named twice.
cp -R "${TMP}/z1/out" "${TMP}/check-dup"
python3 -I - "${TMP}/check-dup" "${CI_BANDS}" "${TMP}/check-dup-bands.json" <<'PY'
import json, os, sys
d, bands_in, bands_out = sys.argv[1:]
h = json.load(open(os.path.join(d, "holders.json")))
h["statements"].append({"id": "mb_selective_job_rate_sum", "holders": 5})
json.dump(h, open(os.path.join(d, "holders.json"), "w"))
text = open(os.path.join(d, "stage1-compare.json")).read()
open(os.path.join(d, "stage1-compare.json"), "w").write(text.replace('"entries_compared":', '"entries_compared": 99, "entries_compared":', 1))
b = json.load(open(bands_in))
b["figures"].append(dict(b["figures"][0]))
json.dump(b, open(bands_out, "w"))
PY
run_check dup "${TMP}/check-dup-bands.json" "${TMP}/check-dup"
expect_rc "check duplicated" 1
expect_check_err "check duplicated: a selector matching two elements" "duplicated holders_selective_job_rate_sum: 2 elements of statements have id=mb_selective_job_rate_sum (holders.json statements[id=mb_selective_job_rate_sum].holders)"
expect_check_err "check duplicated: a key twice in its object" "duplicated entries_compared: entries_compared occurs more than once in the top level (stage1-compare.json entries_compared)"
expect_check_err "check duplicated: a figure the band file names twice" "duplicated leaves_parts_rebuilt: the band file names it 2 times (stamps.json stage1.leaves.parts_rebuilt)"
if [ "$(grep -c '^duplicated leaves_parts_rebuilt: ' "${CHECK_ERR}")" -eq 1 ]; then pass "check duplicated: the figure reported once, not once per copy"; else fail "check duplicated: leaves_parts_rebuilt reported $(grep -c '^duplicated leaves_parts_rebuilt: ' "${CHECK_ERR}") times"; fi

# Not finite: a NaN figure is out of band, a NaN bound refuses the band file.
cp -R "${TMP}/z1/out" "${TMP}/check-nan"
python3 -I - "${TMP}/check-nan/stamps.json" "${CI_BANDS}" "${TMP}/check-nan-bands.json" <<'PY'
import json, sys
stamps, bands_in, bands_out = sys.argv[1:]
d = json.load(open(stamps))
d["stage1"]["leaves"]["parts_rebuilt"] = float("nan")
d["stage1"]["leaves"]["parts_over_cap"] = float("inf")
json.dump(d, open(stamps, "w"))
b = json.load(open(bands_in))
b["figures"][0]["min"] = float("nan")
json.dump(b, open(bands_out, "w"))
PY
run_check nan "${CI_BANDS}" "${TMP}/check-nan"
expect_rc "check not finite" 1
expect_check_err "check not finite: NaN is not a number" "out of band leaves_parts_rebuilt = NaN: not a number, band [1, null] (stamps.json stage1.leaves.parts_rebuilt)"
expect_check_err "check not finite: Infinity is not a number" "out of band leaves_parts_over_cap = Infinity: not a number, band [0, 0] (stamps.json stage1.leaves.parts_over_cap)"
expect_check_err "check not finite: two failures counted" "stage1-check: 2 of ${FIGURES} figures failed"
run_check nan-bands "${TMP}/check-nan-bands.json" "${TMP}/z1/out"
expect_rc "check not-finite bound" 65
expect_check_err "check not-finite bound: refused, the bound named" "stage1-check: ${TMP}/check-nan-bands.json: figure leaves_parts_rebuilt: min is not a number or null"

# z15's failed routed record and z16's pruned unrouted record fail the ci bands.
run_check failed-record "${CI_BANDS}" "${TMP}/z15/out"
expect_rc "check failed record" 1
expect_check_err "check failed record: the status difference named" "out of band statements_status_differing = 1 not in [0, 0] (stage1-compare.json statements_status_differing_count)"
expect_check_err "check failed record: the failed status named" "out of band routed_records_status_unexpected = 1 not in [0, 0] (stage1-compare.json passes.routed.records_status_unexpected)"
expect_check_err "check failed record: the entry without a hash named" "out of band entries_without_hash = 1 not in [0, 0] (stage1-compare.json entries_without_hash_count)"
expect_check_err "check failed record: its routed prune unchecked" "out of band holders_routed_prune_unchecked = 1 not in [0, 0] (stamps.json stage1.holders.routed_prune_unchecked_count)"
expect_check_err "check failed record: four failures counted, its missing segmentsPrunedByLabelIndex in the holders check only" "stage1-check: 4 of ${FIGURES} figures failed"
run_check incorrect-both "${CI_BANDS}" "${TMP}/z21/out"
expect_rc "check incorrect in both passes" 0
run_check routed-status "${CI_BANDS}" "${TMP}/z22/out"
expect_rc "check routed status" 1
expect_check_err "check routed status: the status difference named" "out of band statements_status_differing = 1 not in [0, 0] (stage1-compare.json statements_status_differing_count)"
expect_check_err "check routed status: one failure counted" "stage1-check: 1 of ${FIGURES} figures failed"
run_check named-split "${CI_BANDS}" "${TMP}/z20/out"
expect_rc "check an object outside the name's postings and an absent metric" 0
# A cold count that is absent fails as missing, never as 0.
cp -R "${TMP}/z1/out" "${TMP}/check-cold"
python3 -I - "${TMP}/check-cold/stamps.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
d["stage1"]["routed_cold_records"] = "failed: stage1.routed_cold is 'failed: cold.json not written', not a cold pass stamp"
json.dump(d, open(sys.argv[1], "w"))
PY
run_check cold "${CI_BANDS}" "${TMP}/check-cold"
expect_rc "check cold count missing" 1
expect_check_err "check cold count missing: named" "missing routed_cold_records: stage1.routed_cold_records is str \"failed: stage1.routed_cold is 'failed: cold.json not written', not a cold pass stamp\", not an object (stamps.json stage1.routed_cold_records.records)"
expect_check_err "check cold count missing: both figures counted" "stage1-check: 2 of ${FIGURES} figures failed"
run_check unrouted-pruned "${CI_BANDS}" "${TMP}/z16/out"
expect_rc "check unrouted pruned" 1
expect_check_err "check unrouted pruned: named" "out of band unrouted_records_pruned_by_label_index = 1 not in [0, 0] (stage1-compare.json passes.unrouted.records_pruned_by_label_index)"
run_check window "${CI_BANDS}" "${TMP}/z17/out"
expect_rc "check window mismatch" 1
if grep -qE '^out of band holders_window_mismatches = [0-9]+ not in \[0, 0\] ' "${CHECK_ERR}"; then pass "check window mismatch: named"; else fail "check window mismatch: stderr $(cat "${CHECK_ERR}")"; fi
run_check routed-prunes "${CI_BANDS}" "${TMP}/z25/out"
expect_rc "check routed prune mismatch" 1
expect_check_err "check routed prune mismatch: named" "out of band holders_routed_prune_mismatches = 1 not in [0, 0] (stamps.json stage1.holders.routed_prune_mismatches_count)"
expect_check_err "check routed prune mismatch: one failure counted" "stage1-check: 1 of ${FIGURES} figures failed"
run_check leaf-unread "${CI_BANDS}" "${TMP}/z26/out"
expect_rc "check routed leaf unread" 1
expect_check_err "check routed leaf unread: named" "out of band holders_routed_leaf_unread = 1 not in [0, 0] (stamps.json stage1.holders.routed_leaf_unread_count)"
expect_check_err "check routed leaf unread: one failure counted" "stage1-check: 1 of ${FIGURES} figures failed"
run_check leaf-unread-unbound "${CI_BANDS}" "${TMP}/z26u/out"
expect_rc "check routed leaf unread on a statement that is not route_bound" 0
# when: a figure is checked only while its condition holds; a condition that
# cannot be read fails like a figure, and a malformed one refuses the file.
python3 -I - "${TMP}/check-when" <<'PY'
import json, sys
base = {"schema": "metricsbench-stage1-bands/1", "profile": "ci"}
fig = {"file": "stamps.json", "path": "stage1.leaves.parts_rebuilt", "min": 1, "max": None, "basis": "b"}
def write(name, figures):
    json.dump({**base, "figures": figures}, open(f"{sys.argv[1]}-{name}.json", "w"))
write("holds", [{**fig, "name": "held", "when": {"file": "stamps.json", "path": "profile", "equals": "ci"}},
                {**fig, "name": "not_held", "min": 99, "when": {"file": "stamps.json", "path": "profile", "equals": "box"}}])
write("unread", [{**fig, "name": "unread", "when": {"file": "stamps.json", "path": "stage1.no_such_switch", "equals": True}}])
write("shape", [{**fig, "name": "shape", "when": {"file": "stamps.json", "path": "profile"}}])
write("scalar", [{**fig, "name": "scalar", "when": {"file": "stamps.json", "path": "profile", "equals": ["ci"]}}])
PY
run_check when-holds "${TMP}/check-when-holds.json" "${TMP}/z1/out"
expect_rc "check when" 0
if [ "$(cat "${CHECK_OUT}")" = 'ok held = 3 in [1, null] (stamps.json stage1.leaves.parts_rebuilt)
n/a not_held: profile is "ci", not "box" (stamps.json stage1.leaves.parts_rebuilt)' ]; then
  pass "check when: the held figure checked, the other reported not applicable instead of out of band"
else
  fail "check when: stdout $(cat "${CHECK_OUT}"), stderr $(cat "${CHECK_ERR}")"
fi
run_check when-unread "${TMP}/check-when-unread.json" "${TMP}/z1/out"
expect_rc "check when unread" 1
expect_check_err "check when unread: the condition's missing value named" "missing unread: when stamps.json stage1.no_such_switch: no no_such_switch in stage1 (stamps.json stage1.leaves.parts_rebuilt)"
run_check when-shape "${TMP}/check-when-shape.json" "${TMP}/z1/out"
expect_rc "check when without equals" 65
expect_check_err "check when without equals: refused" "stage1-check: ${TMP}/check-when-shape.json: figure shape: when is not an object of exactly file, path and equals"
run_check when-scalar "${TMP}/check-when-scalar.json" "${TMP}/z1/out"
expect_rc "check when equals a list" 65
expect_check_err "check when equals a list: refused" "stage1-check: ${TMP}/check-when-scalar.json: figure scalar: when.equals is not a JSON scalar"

run_check route-values "${CI_BANDS}" "${TMP}/z30/out"
expect_rc "check per-value route" 1
expect_check_err "check per-value route: the statement over its leaf GET bound named" "out of band route_values_leaf_gets_over_bound = 1 not in [0, 0] (stage1-compare.json statements_leaf_gets_over_bound_count)"
expect_check_err "check per-value route: the part beyond the ceiling named" "out of band route_values_parts_beyond_ceiling = 1 not in [0, 0] (stage1-compare.json parts_beyond_ceiling_total)"
expect_check_err "check per-value route: the unreadable record named" "out of band route_values_unreadable = 1 not in [0, 0] (stage1-compare.json routed_records_values_unreadable_count)"
expect_check_err "check per-value route: three failures counted" "stage1-check: 3 of ${FIGURES} figures failed"
cp -R "${TMP}/z1/out" "${TMP}/check-no-values"
python3 -I - "${TMP}/check-no-values/stage1-compare.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
d["routed_records_without_values"] += d["routed_records_with_values"]
d["routed_records_with_values"] = 0
json.dump(d, open(sys.argv[1], "w"))
PY
run_check no-values "${CI_BANDS}" "${TMP}/check-no-values"
expect_rc "check per-value route not measured" 1
expect_check_err "check per-value route not measured: named" "out of band route_values_records = 0 not in [1, null] (stage1-compare.json routed_records_with_values)"
# Run 42495422937's figures hold every ci band; that run failed 2 of 27 figures
# against the band file before this one.
run_check run-42495422937 "${CI_BANDS}" "${TMP}/z27/out"
expect_rc "check run 42495422937" 0
if grep -qxF 'ok holders_window_mismatches = 0 in [0, 0] (stamps.json stage1.holders.window_mismatches_count)' "${CHECK_OUT}" &&
  grep -qxF 'ok holders_routed_prune_mismatches = 0 in [0, 0] (stamps.json stage1.holders.routed_prune_mismatches_count)' "${CHECK_OUT}" &&
  grep -qxF 'ok holders_routed_leaf_unread = 0 in [0, 0] (stamps.json stage1.holders.routed_leaf_unread_count)' "${CHECK_OUT}" &&
  ! grep -qF ' routed_records_pruned_by_label_index ' "${CHECK_OUT}"; then
  pass "check run 42495422937: the window, routed prune and leaf figures are 0, and no band asks the routed pass to prune"
else
  fail "check run 42495422937: stdout $(cat "${CHECK_OUT}"), stderr $(cat "${CHECK_ERR}")"
fi

# ADR-3694 row 3, restated (issue #4149): the cardinality band file's four
# row-3 figures against cardinality runs shaped as T8 measured
# mb_single_counter_rate: a resolved set of 2,899 objects, 1,597 value
# holders, 4 token-only objects, 1,601 objects opened by the routed pass.
# Each routed record carries 5,000,000,000 scan-phase wire bytes beside its
# probe phase, so a figure summing every phase lands outside the band where
# the probe phase alone is inside it; and the 435,000-byte run is outside the
# band per opened object while inside it per object of the resolved set.
# t8_run NAME PROBE_BYTES_PER_OBJECT OPENED VALUE_HOLDERS: the run, then rc,
# CHECK_OUT and CHECK_ERR from the row-3 figures of the shipped file.
python3 -I - "${CARD_BANDS}" "${TMP}/row3-bands.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
d["figures"] = [f for f in d["figures"] if f["name"].startswith("holders_single_counter_rate_")]
json.dump(d, open(sys.argv[2], "w"))
PY
ROW3_FIGURES="$(python3 -I -c 'import json,sys; print(len(json.load(open(sys.argv[1]))["figures"]))' "${TMP}/row3-bands.json")"
if [ "${ROW3_FIGURES}" -eq 4 ]; then pass "row 3: the cardinality band file carries the four row-3 figures"; else fail "row 3: ${ROW3_FIGURES} row-3 figures"; fi
t8_run() {
  local name="$1" per="$2" opened="$3" vh="$4"
  python3 -I - "${TMP}/run-${name}.json" "${per}" "${opened}" "${vh}" <<'PY'
import json, sys
path, per, opened, vh = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
phase = lambda n, b: {"name": n, "requests": 1, "phase": n, "s3GetRequests": 1, "s3GetWireBytes": b}
phases = [phase("resolve", 1000), phase("plan", 1000), phase("probe", per * opened),
          phase("scan", 5000000000), phase("decode", 0),
          {"phase": "keyIndex", "s3GetRequests": 3, "cacheHits": 0}]
json.dump({"holders": {"report": {}, "statements": {"mb_single_counter_rate": {
               "segments_in_window": 2899, "named_in_window": 2899, "name_pruned": True,
               "token_only_fetched": 4, "unrouted_fetched_expected": 2903,
               "value_holders": vh, "expected_routed_prunes": 2899 - vh}}},
           "records": {"folded-unrouted": {"mb_single_counter_rate": {"segmentsFetched": 2903}},
                       "folded-routed": {"mb_single_counter_rate": {
                           "segmentsFetched": opened, "segmentsPrunedByLabelIndex": 2899 - vh,
                           "phases": phases}}}}, open(path, "w"))
PY
  MB_STAGE1=1 STUB_RUN_FIGURES="${TMP}/run-${name}.json" run_stage1 "${name}" cardinality
  expect_rc "${name}" 0
  run_check "${name}" "${TMP}/row3-bands.json" "${TMP}/${name}/out"
}
ROW3_PATH="stamps.json stage1.holders.statements[id=mb_single_counter_rate]"
t8_run row3-t8 394000 1601 1597
expect_rc "row 3 at T8" 0
if [ "$(cat "${CHECK_OUT}")" = "ok holders_single_counter_rate_value_holders = 1597 in [1, null] (holders.json statements[id=mb_single_counter_rate].value_holders)
ok holders_single_counter_rate_value_holders_beyond_resolved = -1302 in [null, 0] (${ROW3_PATH}.value_holders_beyond_resolved)
ok holders_single_counter_rate_opened_minus_expected = 0 in [0, 0] (${ROW3_PATH}.routed_opened_minus_expected)
ok holders_single_counter_rate_probe_wire_bytes_per_opened_object = 394000.0 in [0, 434000] (${ROW3_PATH}.routed_probe_wire_bytes_per_opened_object)" ]; then
  pass "row 3 at T8: 1,597 value holders, opened = holders + 4 token objects, 394,000 probe wire bytes per opened object, every figure in band"
else
  fail "row 3 at T8: exit ${rc}, stdout $(cat "${CHECK_OUT}"), stderr $(cat "${CHECK_ERR}")"
fi
t8_run row3-over 435000 1601 1597
expect_rc "row 3 over the miss line" 1
expect_check_err "row 3 over the miss line: the per-object figure named" "out of band holders_single_counter_rate_probe_wire_bytes_per_opened_object = 435000.0 not in [0, 434000] (${ROW3_PATH}.routed_probe_wire_bytes_per_opened_object)"
expect_check_err "row 3 over the miss line: one failure counted" "stage1-check: 1 of ${ROW3_FIGURES} figures failed"
t8_run row3-opened 394000 1602 1597
expect_rc "row 3 one object opened beyond holders plus tokens" 1
expect_check_err "row 3 one object opened beyond holders plus tokens: the difference named" "out of band holders_single_counter_rate_opened_minus_expected = 1 not in [0, 0] (${ROW3_PATH}.routed_opened_minus_expected)"
expect_check_err "row 3 one object opened beyond holders plus tokens: one failure counted" "stage1-check: 1 of ${ROW3_FIGURES} figures failed"
t8_run row3-beyond 394000 2904 2900
expect_rc "row 3 value holders beyond the resolved set" 1
expect_check_err "row 3 value holders beyond the resolved set: named" "out of band holders_single_counter_rate_value_holders_beyond_resolved = 1 not in [null, 0] (${ROW3_PATH}.value_holders_beyond_resolved)"
expect_check_err "row 3 value holders beyond the resolved set: one failure counted" "stage1-check: 1 of ${ROW3_FIGURES} figures failed"
rm -rf "${TMP}/check-row3-missing" && cp -R "${TMP}/row3-t8/out" "${TMP}/check-row3-missing"
python3 -I - "${TMP}/check-row3-missing/stamps.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
for s in d["stage1"]["holders"]["statements"]:
    if s["id"] == "mb_single_counter_rate":
        del s["routed_probe_wire_bytes_per_opened_object"]
json.dump(d, open(sys.argv[1], "w"))
PY
run_check row3-missing "${TMP}/row3-bands.json" "${TMP}/check-row3-missing"
expect_rc "row 3 without the per-object figure" 1
expect_check_err "row 3 without the per-object figure: missing, not passed" "missing holders_single_counter_rate_probe_wire_bytes_per_opened_object: no routed_probe_wire_bytes_per_opened_object in stage1.holders.statements[id=mb_single_counter_rate] (${ROW3_PATH}.routed_probe_wire_bytes_per_opened_object)"
expect_check_err "row 3 without the per-object figure: one failure counted" "stage1-check: 1 of ${ROW3_FIGURES} figures failed"
# A routed record with no probe phase stamps null, out of band rather than 0.
python3 -I - "${TMP}/run-row3-t8.json" "${TMP}/run-row3-noprobe.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
rec = d["records"]["folded-routed"]["mb_single_counter_rate"]
rec["phases"] = [p for p in rec["phases"] if p["phase"] != "probe"]
json.dump(d, open(sys.argv[2], "w"))
PY
MB_STAGE1=1 STUB_RUN_FIGURES="${TMP}/run-row3-noprobe.json" run_stage1 row3-noprobe cardinality
expect_rc row3-noprobe 0
run_check row3-noprobe "${TMP}/row3-bands.json" "${TMP}/row3-noprobe/out"
expect_rc "row 3 with no probe phase" 1
expect_check_err "row 3 with no probe phase: null is not a number" "out of band holders_single_counter_rate_probe_wire_bytes_per_opened_object = null: not a number, band [0, 434000] (${ROW3_PATH}.routed_probe_wire_bytes_per_opened_object)"

# --- box-run.sh's band selection and check ----------------------------------------
BOXRUN="${HERE}/../aws/box-run.sh"
# Sourcing box-run.sh without its return guard would run the box itself
# (apt-get, the build, shutdown), so the cases below need the guard first.
if grep -qxF '[ "${BASH_SOURCE[0]}" = "$0" ] || return 0' "${BOXRUN}"; then
  pass "box-run: sourcing it defines its functions and returns before the box steps"
else
  fail "box-run: no source guard; its band cases are not run"
  BOXRUN=/dev/null
fi
# box_bands NAME PROFILE [VAR=VALUE ...]: stage1_bands PROFILE in a subshell with
# the box-run functions sourced; rc, BOX_OUT and BOX_ERR.
box_bands() {
  local name="$1" prof="$2"
  shift 2
  BOX_OUT="${TMP}/box-${name}.out"
  BOX_ERR="${TMP}/box-${name}.err"
  rc=0
  (unset MB_STAGE1 MB_STAGE1_BANDS; export "$@"; . "${BOXRUN}"; stage1_bands "${prof}") >"${BOX_OUT}" 2>"${BOX_ERR}" || rc=$?
}
box_bands off cardinality MB_STAGE1=
if [ "${rc}" -eq 0 ] && [ ! -s "${BOX_OUT}" ]; then pass "box-run: no band file without MB_STAGE1=1"; else fail "box-run off: rc ${rc}, out $(cat "${BOX_OUT}")"; fi
box_bands ci ci MB_STAGE1=1
if [ "${rc}" -eq 0 ] && [ "$(cat "${BOX_OUT}")" = "deploy/metricsbench/stage1-bands.ci.json" ]; then pass "box-run: ci reads the shipped ci bands"; else fail "box-run ci: rc ${rc}, out $(cat "${BOX_OUT}")"; fi
box_bands card cardinality MB_STAGE1=1
if [ "${rc}" -eq 1 ] && [ ! -s "${BOX_OUT}" ] &&
  grep -qxF "MB_STAGE1=1 with profile cardinality needs MB_STAGE1_BANDS, a band file pre-registered for that profile" "${BOX_ERR}"; then
  pass "box-run: cardinality without MB_STAGE1_BANDS is refused"
else
  fail "box-run cardinality: rc ${rc}, out $(cat "${BOX_OUT}"), err $(cat "${BOX_ERR}")"
fi
box_bands set ci MB_STAGE1=1 MB_STAGE1_BANDS=bands/x.json
if [ "${rc}" -eq 0 ] && [ "$(cat "${BOX_OUT}")" = "bands/x.json" ]; then pass "box-run: MB_STAGE1_BANDS wins"; else fail "box-run set: rc ${rc}, out $(cat "${BOX_OUT}")"; fi
# stage1_check runs from the source tree's root, as the box does.
for c in clean oob; do
  src="${TMP}/z1/out"
  [ "$c" = clean ] || src="${TMP}/z2/out"
  cp -R "${src}" "${TMP}/box-check-${c}"
  rc=0
  (cd "${HERE}/../../.." && . "${BOXRUN}" && stage1_check "${TMP}/box-check-${c}" deploy/metricsbench/stage1-bands.ci.json) >/dev/null 2>&1 || rc=$?
  want=0
  [ "$c" = clean ] || want=1
  if [ "${rc}" -eq "${want}" ] && [ -s "${TMP}/box-check-${c}/stage1-check.txt" ]; then
    pass "box-run: stage1_check on the ${c} run returns ${want} and keeps its output in stage1-check.txt"
  else
    fail "box-run: stage1_check on the ${c} run returned ${rc}, want ${want}"
  fi
done
if grep -qxF "out of band entries_differing = 1 not in [0, 0] (stage1-compare.json entries_differing_count)" "${TMP}/box-check-oob/stage1-check.txt"; then
  pass "box-run: stage1-check.txt carries the failure"
else
  fail "box-run: stage1-check.txt is $(cat "${TMP}/box-check-oob/stage1-check.txt")"
fi
# The measured run's band check: a failure ends the box non-zero (23) once the
# run itself passed, after uploading the outputs.
if grep -qxF '  stage1_check /mb/out-run "$run_bands" || check=$?' "${BOXRUN}" &&
  grep -qxF '    finish 23 30' "${BOXRUN}" &&
  grep -qxF 'run_bands="$(stage1_bands "$PROFILE")" || finish 21' "${BOXRUN}"; then
  pass "box-run: the measured run is checked against its bands, and a band failure or a missing band file ends the box non-zero"
else
  fail "box-run: the measured run's band check or its exits are not wired"
fi

# --- box-run.sh's two run.sh invocations (issue #4476) -----------------------------
# box_runs NAME [VAR=VALUE ...]: ci_smoke and measured_run from a scratch tree
# whose deploy/metricsbench/run.sh is a stub writing its argv, one per line, to
# NAME-ci.argv and NAME-measured.argv, and its MB_L1_MAX_PART_BYTES to .env.
box_runs() {
  local name="$1"
  shift
  BOX_RUNS="${TMP}/box-runs-${name}"
  mkdir -p "${BOX_RUNS}/deploy/metricsbench"
  cat >"${BOX_RUNS}/deploy/metricsbench/run.sh" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$@" >"${BOX_RUN_LOG}.argv"
printf 'MB_L1_MAX_PART_BYTES=%s\n' "${MB_L1_MAX_PART_BYTES-<unset>}" >"${BOX_RUN_LOG}.env"
printf 'MB_SERIES_INDEX=%s\n' "${MB_SERIES_INDEX-<unset>}" >>"${BOX_RUN_LOG}.env"
STUB
  chmod +x "${BOX_RUNS}/deploy/metricsbench/run.sh"
  (
    cd "${BOX_RUNS}" || exit 1
    unset RAVEL_ONLY L1_MAX_PART_BYTES STAGE1_ARMS CONTROL_IMAGE CONTROL_SOURCE_COMMIT MB_L1_MAX_PART_BYTES \
      SERIES_INDEX MB_SERIES_INDEX
    export RAVEL_IMAGE=img RAVEL_SOURCE_COMMIT=src PROFILE=history ANCHOR_MS=1 RSS_BAND=rss OBJECTS_BAND=1:2
    [ "$#" -eq 0 ] || export "$@"
    . "${BOXRUN}"
    BOX_RUN_LOG="${BOX_RUNS}/ci" ci_smoke --real-s3-bucket-prefix p-ci --real-s3-region r
    BOX_RUN_LOG="${BOX_RUNS}/measured" measured_run --real-s3-bucket-prefix p --real-s3-region r
  ) >"${BOX_RUNS}.out" 2>&1
}
box_argv() { tr '\n' ' ' <"${BOX_RUNS}/$1.argv" 2>/dev/null; }
BOX_CI_ARGV="--profile ci --ravel-image img --ravel-source-commit src --bin-dir target/release --out-dir /mb/out-ci --real-s3-bucket-prefix p-ci --real-s3-region r "
BOX_MEASURED_HEAD="--profile history --ravel-image img --ravel-source-commit src --bin-dir target/release --out-dir /mb/out-run --anchor-ms 1"
box_runs ro RAVEL_ONLY=1 L1_MAX_PART_BYTES=1048576
if [ "$(box_argv measured)" = "${BOX_MEASURED_HEAD} --ravel-only --ravel-objects-band 1:2 --real-s3-bucket-prefix p --real-s3-region r " ] &&
  grep -qxF 'MB_L1_MAX_PART_BYTES=1048576' "${BOX_RUNS}/measured.env"; then
  pass "box-run: RAVEL_ONLY=1 runs the measured profile with --ravel-only in place of --rss-band, and L1_MAX_PART_BYTES reaches it as MB_L1_MAX_PART_BYTES"
else
  fail "box-run ro measured: argv '$(box_argv measured)', env $(cat "${BOX_RUNS}/measured.env" 2>&1), out $(cat "${BOX_RUNS}.out")"
fi
if [ "$(box_argv ci)" = "${BOX_CI_ARGV}" ] && grep -qxF 'MB_L1_MAX_PART_BYTES=<unset>' "${BOX_RUNS}/ci.env"; then
  pass "box-run: with RAVEL_ONLY=1 the ci smoke still runs without --ravel-only or MB_L1_MAX_PART_BYTES"
else
  fail "box-run ro ci: argv '$(box_argv ci)', env $(cat "${BOX_RUNS}/ci.env" 2>&1)"
fi
for c in unset zero; do
  if [ "$c" = unset ]; then box_runs "${c}"; else box_runs "${c}" RAVEL_ONLY=0; fi
  if [ "$(box_argv measured)" = "${BOX_MEASURED_HEAD} --rss-band rss --ravel-objects-band 1:2 --real-s3-bucket-prefix p --real-s3-region r " ] &&
    grep -qxF 'MB_L1_MAX_PART_BYTES=' "${BOX_RUNS}/measured.env" &&
    [ "$(box_argv ci)" = "${BOX_CI_ARGV}" ] && grep -qxF 'MB_L1_MAX_PART_BYTES=<unset>' "${BOX_RUNS}/ci.env"; then
    pass "box-run: RAVEL_ONLY ${c} leaves both argvs as before, --rss-band on the measured run and MB_L1_MAX_PART_BYTES empty"
  else
    fail "box-run ${c}: measured '$(box_argv measured)', ci '$(box_argv ci)', out $(cat "${BOX_RUNS}.out")"
  fi
done
# SERIES_INDEX=1 reaches the measured run alone; unset, the measured run gets
# MB_SERIES_INDEX empty, which run.sh reads as off.
box_runs si SERIES_INDEX=1
if grep -qxF 'MB_SERIES_INDEX=1' "${BOX_RUNS}/measured.env" && grep -qxF 'MB_SERIES_INDEX=<unset>' "${BOX_RUNS}/ci.env" &&
  [ "$(box_argv ci)" = "${BOX_CI_ARGV}" ]; then
  pass "box-run: SERIES_INDEX=1 reaches the measured run as MB_SERIES_INDEX=1 and not the ci smoke"
else
  fail "box-run si: measured env $(cat "${BOX_RUNS}/measured.env" 2>&1), ci env $(cat "${BOX_RUNS}/ci.env" 2>&1), out $(cat "${BOX_RUNS}.out")"
fi
box_runs si-unset
if grep -qxF 'MB_SERIES_INDEX=' "${BOX_RUNS}/measured.env" && grep -qxF 'MB_SERIES_INDEX=<unset>' "${BOX_RUNS}/ci.env"; then
  pass "box-run: without SERIES_INDEX the measured run gets MB_SERIES_INDEX empty"
else
  fail "box-run si-unset: measured env $(cat "${BOX_RUNS}/measured.env" 2>&1)"
fi
if grep -qxF 'ci_smoke ${ci_args[@]+"${ci_args[@]}"} || code=$?' "${BOXRUN}" &&
  grep -qxF 'measured_run ${store_args[@]+"${store_args[@]}"} || code=$?' "${BOXRUN}"; then
  pass "box-run: the box runs ci_smoke and measured_run"
else
  fail "box-run: the box does not run ci_smoke and measured_run"
fi

# --- launch.sh's MB_RAVEL_ONLY and MB_L1_MAX_PART_BYTES (issue #4476) --------------
# An aws stub logs every call and keeps the user data run-instances is given,
# so a refusal is proved to come before any aws call by an absent log.
LAUNCH="${HERE}/../aws/launch.sh"
LAUNCH_BIN="${TMP}/launch-bin"
mkdir -p "${LAUNCH_BIN}"
cat >"${LAUNCH_BIN}/aws" <<'STUB'
#!/usr/bin/env bash
printf 'aws %s\n' "$*" >>"${LAUNCH_AWS_LOG}"
prev=""
for a in "$@"; do
  [ "${prev}" != --user-data ] || cp "${a#file://}" "${LAUNCH_USER_DATA}"
  prev="${a}"
done
case "$1 $2" in
  "ssm get-parameter") echo ami-stub ;;
  "ec2 run-instances") echo i-stub ;;
esac
STUB
chmod +x "${LAUNCH_BIN}/aws"
# launch NAME [VAR=VALUE ...] [-- real-s3-prefix]: launch.sh with the required
# variables and no other MB_ one; rc, LAUNCH_ERR, LAUNCH_AWS_LOG and
# LAUNCH_USER_DATA.
launch() {
  local name="$1" prefix=()
  shift
  local vars=()
  while [ "$#" -gt 0 ]; do
    if [ "$1" = -- ]; then
      prefix=("$2")
      break
    fi
    vars+=("$1")
    shift
  done
  LAUNCH_ERR="${TMP}/launch-${name}.err"
  LAUNCH_AWS_LOG="${TMP}/launch-${name}.aws"
  LAUNCH_USER_DATA="${TMP}/launch-${name}.user-data"
  rc=0
  (
    unset MB_PROFILE MB_STAGE1 MB_STAGE1_BANDS MB_STAGE1_ARMS MB_CONTROL_IMAGE MB_CONTROL_SOURCE_COMMIT \
      MB_RAVEL_ONLY MB_L1_MAX_PART_BYTES MB_SERIES_INDEX MB_RSS_BAND MB_OBJECTS_BAND MB_REPO AWS_DEFAULT_REGION AWS_PROFILE
    export LAUNCH_AWS_LOG LAUNCH_USER_DATA PATH="${LAUNCH_BIN}:${PATH}" AWS_REGION=eu-west-1 \
      MB_RESULTS_BUCKET=results MB_SUBNET_ID=subnet MB_SECURITY_GROUP_ID=sg MB_INSTANCE_PROFILE=role
    [ "${#vars[@]}" -eq 0 ] || export "${vars[@]}"
    bash "${LAUNCH}" HEAD "${IMAGE}" "${COMMIT}" "${ANCHOR}" t ${prefix[@]+"${prefix[@]}"}
  ) >/dev/null 2>"${LAUNCH_ERR}" || rc=$?
}
# expect_launch_refused NAME MESSAGE: exit 64, MESSAGE on stderr, no aws call.
expect_launch_refused() {
  if [ "${rc}" -eq 64 ] && grep -qxF "$2" "${LAUNCH_ERR}" && [ ! -e "${LAUNCH_AWS_LOG}" ]; then
    pass "launch $1: refused with 64 before any aws call"
  else
    fail "launch $1: rc ${rc}, stderr $(cat "${LAUNCH_ERR}"), aws calls $(cat "${LAUNCH_AWS_LOG}" 2>/dev/null)"
  fi
}
# The history bands are set throughout, so no refusal below is the missing
# band one.
HIST=(MB_PROFILE=history MB_RSS_BAND=x:1:2 MB_OBJECTS_BAND=1:2 MB_STAGE1_BANDS=deploy/metricsbench/stage1-bands.ci.json)
RO_HIST=(MB_PROFILE=history MB_OBJECTS_BAND=1:2 MB_STAGE1_BANDS=deploy/metricsbench/stage1-bands.ci.json MB_RAVEL_ONLY=1 MB_STAGE1=1 MB_STAGE1_ARMS=l1)
RO_NEEDS="MB_RAVEL_ONLY=1 runs the Stage 1 l1 arm alone and needs MB_STAGE1=1 MB_STAGE1_ARMS=l1"
launch ro-no-stage1 "${HIST[@]}" MB_RAVEL_ONLY=1
expect_launch_refused "MB_RAVEL_ONLY=1 without MB_STAGE1" "${RO_NEEDS}"
launch ro-no-arms "${HIST[@]}" MB_RAVEL_ONLY=1 MB_STAGE1=1
expect_launch_refused "MB_RAVEL_ONLY=1 without MB_STAGE1_ARMS" "${RO_NEEDS}"
launch ro-two-arms "${HIST[@]}" MB_RAVEL_ONLY=1 MB_STAGE1=1 MB_STAGE1_ARMS=l1,erasure
expect_launch_refused "MB_RAVEL_ONLY=1 with MB_STAGE1_ARMS=l1,erasure" "${RO_NEEDS}"
launch ro-cardinality MB_RAVEL_ONLY=1 MB_STAGE1=1 MB_STAGE1_ARMS=l1 MB_STAGE1_BANDS=deploy/metricsbench/stage1-bands.cardinality.json
expect_launch_refused "MB_RAVEL_ONLY=1 on cardinality" "MB_RAVEL_ONLY=1 runs on the history and ci profiles only, not MB_PROFILE=cardinality"
launch ro-control "${RO_HIST[@]}" "MB_CONTROL_IMAGE=${IMAGE}" "MB_CONTROL_SOURCE_COMMIT=${COMMIT}"
expect_launch_refused "MB_RAVEL_ONLY=1 with MB_CONTROL_IMAGE" "MB_RAVEL_ONLY=1 with MB_CONTROL_IMAGE: the control arm compares two Ravel builds over passes the Ravel-only shape does not run"
launch ro-rss "${RO_HIST[@]}" MB_RSS_BAND=x:1:2
expect_launch_refused "MB_RAVEL_ONLY=1 with MB_RSS_BAND" "MB_RAVEL_ONLY=1 with MB_RSS_BAND: run.sh --ravel-only refuses --rss-band"
launch ro-no-objects "${RO_HIST[@]}" MB_OBJECTS_BAND=
expect_launch_refused "MB_RAVEL_ONLY=1 without MB_OBJECTS_BAND" "MB_RAVEL_ONLY=1 with MB_PROFILE=history needs MB_OBJECTS_BAND set for it; the default is cardinality's"
launch ro-two MB_RAVEL_ONLY=2
expect_launch_refused "MB_RAVEL_ONLY=2" "MB_RAVEL_ONLY must be 1, 0 or unset, not '2'"
# ci exempts MB_STAGE1_BANDS for a four-engine run, whose band file a
# Ravel-only run cannot satisfy, so a Ravel-only launch names its own.
launch ro-ci-no-bands MB_PROFILE=ci MB_OBJECTS_BAND=1:2 MB_RAVEL_ONLY=1 MB_STAGE1=1 MB_STAGE1_ARMS=l1
expect_launch_refused "MB_RAVEL_ONLY=1 on ci without MB_STAGE1_BANDS" "MB_RAVEL_ONLY=1 needs MB_STAGE1_BANDS, a band file pre-registered for the Ravel-only shape; the ci default is for a four-engine run"
launch history-stage1 "${HIST[@]}" MB_STAGE1=1 MB_STAGE1_ARMS=l1
expect_launch_refused "MB_STAGE1=1 on history without MB_RAVEL_ONLY" "MB_STAGE1=1 with MB_PROFILE=history needs MB_RAVEL_ONLY=1 MB_STAGE1_ARMS=l1"
CI_L1=(MB_PROFILE=ci MB_RSS_BAND=x:1:2 MB_OBJECTS_BAND=1:2 MB_STAGE1=1 MB_STAGE1_ARMS=extra-hour,l1)
for v in 0 -1 abc 01 1.5; do
  launch "l1-bytes-${v}" "${CI_L1[@]}" "MB_L1_MAX_PART_BYTES=${v}"
  expect_launch_refused "MB_L1_MAX_PART_BYTES=${v}" "MB_L1_MAX_PART_BYTES must be a positive integer, not '${v}'"
done
L1_NEEDS="MB_L1_MAX_PART_BYTES sets the l1 arm's compaction and needs MB_STAGE1=1 with l1 in MB_STAGE1_ARMS"
launch l1-bytes-no-arm MB_PROFILE=ci MB_RSS_BAND=x:1:2 MB_OBJECTS_BAND=1:2 MB_STAGE1=1 MB_STAGE1_ARMS=extra-hour MB_L1_MAX_PART_BYTES=1048576
expect_launch_refused "MB_L1_MAX_PART_BYTES without the l1 arm" "${L1_NEEDS}"
launch l1-bytes-no-stage1 MB_PROFILE=ci MB_RSS_BAND=x:1:2 MB_OBJECTS_BAND=1:2 MB_L1_MAX_PART_BYTES=1048576
expect_launch_refused "MB_L1_MAX_PART_BYTES without MB_STAGE1" "${L1_NEEDS}"
# launch_env: the keys and values of the user data's /mb/env block, one per line.
launch_env() { sed -n "/^cat >\/mb\/env <<'ENV'\$/,/^ENV\$/p" "${LAUNCH_USER_DATA}" | sed '1d;$d'; }
launch ro-history "${RO_HIST[@]}" MB_L1_MAX_PART_BYTES=1048576
if [ "${rc}" -eq 0 ] && grep -qF 'ec2 run-instances' "${LAUNCH_AWS_LOG}" &&
  launch_env | grep -qxF 'RAVEL_ONLY=1' && launch_env | grep -qxF 'L1_MAX_PART_BYTES=1048576' &&
  launch_env | grep -qxF 'PROFILE=history' && launch_env | grep -qxF 'STAGE1_ARMS=l1' && launch_env | grep -qxF "RSS_BAND=''"; then
  pass "launch: the history Ravel-only launch is accepted and its user data carries RAVEL_ONLY=1, L1_MAX_PART_BYTES and no RSS band"
else
  fail "launch ro-history: rc ${rc}, stderr $(cat "${LAUNCH_ERR}"), env $(launch_env 2>&1)"
fi
# A real-s3-prefix with MB_RAVEL_ONLY=1 launches (issue #4481): the box runs
# the measured Ravel-only run on PREFIX-ravel.
launch ro-real-s3 "${RO_HIST[@]}" -- mbprefix
if [ "${rc}" -eq 0 ] && grep -qF 'ec2 run-instances' "${LAUNCH_AWS_LOG}" &&
  launch_env | grep -qxF 'RAVEL_ONLY=1' && launch_env | grep -qxF 'REAL_S3_PREFIX=mbprefix' &&
  launch_env | grep -qxF 'PROFILE=history' && launch_env | grep -qxF "RSS_BAND=''"; then
  pass "launch: MB_RAVEL_ONLY=1 with a real-s3-prefix is accepted and its user data carries RAVEL_ONLY=1 and REAL_S3_PREFIX"
else
  fail "launch ro-real-s3: rc ${rc}, stderr $(cat "${LAUNCH_ERR}"), env $(launch_env 2>&1)"
fi
LAUNCH_KEYS="BUCKET PREFIX SRC_SHA256 BOXRUN_SHA256 HARNESS_COMMIT RAVEL_IMAGE RAVEL_SOURCE_COMMIT ANCHOR_MS PROFILE RSS_BAND OBJECTS_BAND REAL_S3_PREFIX STAGE1 STAGE1_BANDS STAGE1_ARMS CONTROL_IMAGE CONTROL_SOURCE_COMMIT AWS_DEFAULT_REGION "
launch l1-ci "${CI_L1[@]}" MB_L1_MAX_PART_BYTES=4096
if [ "${rc}" -eq 0 ] && [ "$(launch_env | cut -d= -f1 | tr '\n' ' ')" = "${LAUNCH_KEYS}L1_MAX_PART_BYTES " ] &&
  launch_env | grep -qxF 'L1_MAX_PART_BYTES=4096'; then
  pass "launch: MB_L1_MAX_PART_BYTES on ci reaches the user data alone, with no RAVEL_ONLY"
else
  fail "launch l1-ci: rc ${rc}, stderr $(cat "${LAUNCH_ERR}"), env $(launch_env 2>&1)"
fi
# MB_SERIES_INDEX: refused before any aws call unless 1, 0 or unset, and 1
# needs MB_STAGE1=1; 1 on a Stage 1 cardinality launch reaches the user data
# as SERIES_INDEX=1 alone.
SI_CARD=(MB_STAGE1=1 MB_STAGE1_BANDS=deploy/metricsbench/stage1-bands.series.cardinality.json)
for v in 2 yes; do
  launch "si-${v}" "${SI_CARD[@]}" "MB_SERIES_INDEX=${v}"
  expect_launch_refused "MB_SERIES_INDEX=${v}" "MB_SERIES_INDEX must be 1, 0 or unset, not '${v}'"
done
launch si-no-stage1 MB_SERIES_INDEX=1
expect_launch_refused "MB_SERIES_INDEX=1 without MB_STAGE1" "MB_SERIES_INDEX=1 puts the series index on in the Stage 1 passes and needs MB_STAGE1=1"
launch si-ci-no-bands MB_PROFILE=ci MB_RSS_BAND=x:1:2 MB_OBJECTS_BAND=1:2 MB_STAGE1=1 MB_SERIES_INDEX=1
expect_launch_refused "MB_SERIES_INDEX=1 on ci without MB_STAGE1_BANDS" "MB_SERIES_INDEX=1 needs MB_STAGE1_BANDS, a band file pre-registered for the series index; the ci default describes the label-value route"
launch si-ci-bands MB_PROFILE=ci MB_RSS_BAND=x:1:2 MB_OBJECTS_BAND=1:2 MB_STAGE1=1 MB_SERIES_INDEX=1 MB_STAGE1_BANDS=deploy/metricsbench/stage1-bands.ci.json
if [ "${rc}" -eq 0 ] && launch_env | grep -qxF 'SERIES_INDEX=1'; then
  pass "launch: MB_SERIES_INDEX=1 on ci with its own MB_STAGE1_BANDS is accepted"
else
  fail "launch si-ci-bands: rc ${rc}, stderr $(cat "${LAUNCH_ERR}")"
fi
launch si-card "${SI_CARD[@]}" MB_SERIES_INDEX=1 -- mbprefix
if [ "${rc}" -eq 0 ] && grep -qF 'ec2 run-instances' "${LAUNCH_AWS_LOG}" &&
  [ "$(launch_env | cut -d= -f1 | tr '\n' ' ')" = "${LAUNCH_KEYS}SERIES_INDEX " ] &&
  launch_env | grep -qxF 'SERIES_INDEX=1' && launch_env | grep -qxF 'STAGE1=1' && launch_env | grep -qxF 'PROFILE=cardinality'; then
  pass "launch: MB_SERIES_INDEX=1 on a Stage 1 cardinality launch reaches the user data as SERIES_INDEX=1"
else
  fail "launch si-card: rc ${rc}, stderr $(cat "${LAUNCH_ERR}"), env $(launch_env 2>&1)"
fi
launch si-zero "${SI_CARD[@]}" MB_SERIES_INDEX=0 -- mbprefix
if [ "${rc}" -eq 0 ] && [ "$(launch_env | cut -d= -f1 | tr '\n' ' ')" = "${LAUNCH_KEYS}" ]; then
  pass "launch: MB_SERIES_INDEX=0 writes no SERIES_INDEX key"
else
  fail "launch si-zero: rc ${rc}, stderr $(cat "${LAUNCH_ERR}"), env $(launch_env 2>&1)"
fi
# Unset or 0, the env block holds the keys it held before these variables.
for c in unset zero; do
  if [ "$c" = unset ]; then launch "${c}" MB_PROFILE=ci MB_RSS_BAND=x:1:2 MB_OBJECTS_BAND=1:2 -- mbprefix; else launch "${c}" MB_PROFILE=ci MB_RSS_BAND=x:1:2 MB_OBJECTS_BAND=1:2 MB_RAVEL_ONLY=0 -- mbprefix; fi
  if [ "${rc}" -eq 0 ] && [ "$(launch_env | cut -d= -f1 | tr '\n' ' ')" = "${LAUNCH_KEYS}" ] &&
    launch_env | grep -qxF 'RSS_BAND=x:1:2' && launch_env | grep -qxF 'REAL_S3_PREFIX=mbprefix'; then
    pass "launch: MB_RAVEL_ONLY ${c} renders the env block as before, RSS band and real-s3-prefix kept"
  else
    fail "launch ${c}: rc ${rc}, stderr $(cat "${LAUNCH_ERR}"), env $(launch_env 2>&1)"
  fi
done

# --- make-buckets.sh and box-run.sh's bucket set (issue #4481) --------------------
# make_buckets NAME ARG...: make-buckets.sh ARGs with the aws stub; rc and
# LAUNCH_AWS_LOG, whose create-bucket calls name the buckets made.
make_buckets() {
  local name="$1"
  shift
  LAUNCH_AWS_LOG="${TMP}/make-buckets-${name}.aws"
  LAUNCH_USER_DATA=/dev/null
  rc=0
  (
    export LAUNCH_AWS_LOG LAUNCH_USER_DATA PATH="${LAUNCH_BIN}:${PATH}" AWS_REGION=eu-west-1 \
      MB_INSTANCE_ROLE_ARN=arn:aws:iam::1:role/r
    bash "${HERE}/../aws/make-buckets.sh" "$@"
  ) >/dev/null 2>"${TMP}/make-buckets-${name}.err" || rc=$?
}
made_buckets() { sed -n 's/^aws s3api create-bucket --bucket \([^ ]*\) .*/\1/p' "${LAUNCH_AWS_LOG}" | tr '\n' ' '; }
make_buckets full p p-ci
if [ "${rc}" -eq 0 ] && [ "$(made_buckets)" = "p-ravel p-mimir-blocks p-mimir-ruler p-mimir-alertmanager p-ci-ravel p-ci-mimir-blocks p-ci-mimir-ruler p-ci-mimir-alertmanager " ]; then
  pass "make-buckets: a prefix gets the four buckets of a full run, as before"
else
  fail "make-buckets full: rc ${rc}, made $(made_buckets)"
fi
make_buckets ro --ravel-only p
if [ "${rc}" -eq 0 ] && [ "$(made_buckets)" = "p-ravel " ] && [ "$(grep -c 'put-bucket-policy --bucket p-ravel ' "${LAUNCH_AWS_LOG}")" -eq 1 ]; then
  pass "make-buckets: --ravel-only makes PREFIX-ravel alone, with its policy"
else
  fail "make-buckets ro: rc ${rc}, made $(made_buckets)"
fi
make_buckets ro-noprefix --ravel-only
if [ "${rc}" -eq 64 ] && [ ! -e "${LAUNCH_AWS_LOG}" ]; then
  pass "make-buckets: --ravel-only with no prefix is a usage error before any aws call"
else
  fail "make-buckets ro-noprefix: rc ${rc}"
fi
# The box's bucket summary after the measured run lists the buckets it used.
for c in full ro; do
  want="ravel mimir-blocks mimir-ruler mimir-alertmanager"
  [ "$c" = full ] || want="ravel"
  got="$( (unset RAVEL_ONLY; [ "$c" = full ] || export RAVEL_ONLY=1; . "${BOXRUN}"; measured_bucket_suffixes) 2>&1)"
  if [ "${got}" = "${want}" ]; then
    pass "box-run: the ${c} measured run's bucket summary covers ${want}"
  else
    fail "box-run ${c}: measured_bucket_suffixes printed '${got}', want '${want}'"
  fi
done
if grep -qxF '  for s in $(measured_bucket_suffixes); do' "${BOXRUN}"; then
  pass "box-run: the bucket summary loop reads measured_bucket_suffixes"
else
  fail "box-run: the bucket summary loop does not read measured_bucket_suffixes"
fi

# The band file's profile must be the run's; bad usage is 64.
run_check profile "${CI_BANDS}" "${TMP}/z/out"
expect_rc "check profile" 65
if grep -qF "the band file is for profile 'ci', the run is 'cardinality'" "${CHECK_ERR}"; then pass "check profile: the mismatch named"; else fail "check profile: stderr $(cat "${CHECK_ERR}")"; fi
rc=0
bash "${CHECK}" "${CI_BANDS}" >/dev/null 2>&1 || rc=$?
expect_rc "check usage" 64

# The captures a run ends before are stamped not taken, never null.
OUT="${TMP}/b/out"
check "b: an ingest failure leaves both captures stamped not taken" 'j("stamps.json")["object_spans"] == "not taken: the run ended before the object spans step" and j("stamps.json")["cold_ravel_diagnostic"] == "not taken: the run ended before the cold pass"'
for c in u1 u2b u3; do
  OUT="${TMP}/${c}/out"
  check "${c}: a failed folded step leaves object_spans stamped not taken" 'j("stamps.json")["object_spans"] == "not taken: the run ended before the object spans step" and j("stamps.json")["cold_ravel_diagnostic"].startswith("not applicable: no entry of class long_range")'
done

# stage1-erasure-corpus on its own: the label list after by, without, on,
# ignoring, group_left and group_right is copied as written, and a bare
# group_left or group_right (its list is optional) leaves the next ( to the
# call it opens, so the selectors inside it gain the matcher too.
EC="${TMP}/erasure-corpus"
mkdir -p "${EC}"
sed -n "/^read -r -d '' PYLIB <<'PY'\$/,/^PY\$/p" "${SCRIPT}" | sed '1d;$d' >"${EC}/mbpylib.py"
python3 -I -c 'import json, sys; json.dump({"entries": [{"id": "bare", "promql": "a * on (job) group_left max(b)"}, {"id": "listed", "promql": "a * on (job) group_left (v) max(b)"}, {"id": "right", "promql": "a * ignoring (x) group_right sum by (job) (rate(b[5m]))"}]}, open(sys.argv[1], "w"))' "${EC}/corpus.json"
rc=0
(cd "${EC}" && python3 -I -c 'import sys; sys.path.insert(0, "."); import mbpylib' stage1-erasure-corpus corpus.json out.json instance metricsbench-instance-0 >stdout.txt 2>&1) || rc=$?
expect_rc "erasure corpus: the rewrite exits 0" 0
OUT="${EC}"
check "erasure corpus: a bare group_left or group_right leaves the next call's selectors rewritten; a listed one copies its list" '{e["id"]: e["promql"] for e in j("out.json")["entries"]} == {"bare": "a{instance!=\"metricsbench-instance-0\"} * on (job) group_left max(b{instance!=\"metricsbench-instance-0\"})", "listed": "a{instance!=\"metricsbench-instance-0\"} * on (job) group_left (v) max(b{instance!=\"metricsbench-instance-0\"})", "right": "a{instance!=\"metricsbench-instance-0\"} * ignoring (x) group_right sum by (job) (rate(b{instance!=\"metricsbench-instance-0\"}[5m]))"}'

# stage1-compact on its own: a compact-tenant text with no held_reader_bound
# line exits 3 naming the line; the run turns that into exit 70 (zd3).
SC="${TMP}/stage1-compact-absent"
mkdir -p "${SC}"
cp "${TMP}/erasure-corpus/mbpylib.py" "${SC}/mbpylib.py"
printf 'compacted: 2\nalready: 0\nrewrite_present: 0\nnot_sealed: 0\nbelow_min: 0\ntombstoned: 0\nclaim_skipped: 0\nclaim_cancelled: 0\nheld_out_of_window: 0\ngeometry_unsupported: 0\nparts (wrote): 2\nwall_time_ms: 40\nfailed: 0\n' >"${SC}/stage1-l1-compact.txt"
rc=0
(cd "${SC}" && python3 -I -c 'import sys; sys.path.insert(0, "."); import mbpylib' stage1-compact stage1-l1-compact.txt 5 cmd >stdout.txt 2>&1) || rc=$?
expect_rc "stage1-compact absent: the op" 3
if [ "$(cat "${SC}/stdout.txt")" = "stage1-l1-compact.txt carries 0 'held_reader_bound:' lines, want 1 whole number" ]; then
  pass "stage1-compact absent: the missing held_reader_bound line named"
else
  fail "stage1-compact absent: stdout $(cat "${SC}/stdout.txt")"
fi

# stage1-erasure-corpus with entries pinned to the subject: an entry every
# selector of which carries instance="metricsbench-instance-0" is marked
# intended_empty with the reason and listed; the same value under another
# label, or a longer value under instance, is not a pin and is rewritten as
# any other entry.
EC="${TMP}/erasure-corpus-pinned"
mkdir -p "${EC}"
cp "${TMP}/erasure-corpus/mbpylib.py" "${EC}/mbpylib.py"
python3 -I -c 'import json, sys; json.dump({"entries": [
  {"id": "pinned", "promql": "rate(m{job=\"a\",instance=\"metricsbench-instance-0\"}[5m])"},
  {"id": "pinned_both", "promql": "m{instance=\"metricsbench-instance-0\"} / n{\"instance\"=\"metricsbench-instance-0\"}", "expected": {"note": "kept"}},
  {"id": "other_label", "promql": "m{job=\"metricsbench-instance-0\"}"},
  {"id": "longer_value", "promql": "m{instance=\"metricsbench-instance-01\"}"},
  {"id": "plain", "promql": "sum by (job) (m{job=\"a\"})"}]}, open(sys.argv[1], "w"))' "${EC}/corpus.json"
rc=0
(cd "${EC}" && python3 -I -c 'import sys; sys.path.insert(0, "."); import mbpylib' stage1-erasure-corpus corpus.json out.json instance metricsbench-instance-0 >stdout.json 2>stderr.txt) || rc=$?
expect_rc "erasure corpus pinned: the rewrite exits 0" 0
OUT="${EC}"
EC_REASON='the erasure reference and pending passes exclude instance="metricsbench-instance-0" from every selector, and every selector of this entry selects instance="metricsbench-instance-0"'
check "erasure corpus pinned: the printed line lists the two pinned entries as intended_empty_ids and every entry as rewritten" 'j("stdout.json")["intended_empty_ids"] == ["pinned", "pinned_both"] and j("stdout.json")["rewritten"] == ["pinned", "pinned_both", "other_label", "longer_value", "plain"] and j("stdout.json")["entries"] == 5'
check "erasure corpus pinned: each pinned entry is expected intended_empty with the reason naming the label and value, an existing expected kept" '{e["id"]: e.get("expected") for e in j("out.json")["entries"]} == {"pinned": {"intended_empty": True, "reason": '"'${EC_REASON}'"'}, "pinned_both": {"note": "kept", "intended_empty": True, "reason": '"'${EC_REASON}'"'}, "other_label": None, "longer_value": None, "plain": None}'
check "erasure corpus pinned: the value under another label or a longer value is rewritten, not marked" '{e["id"]: e["promql"] for e in j("out.json")["entries"] if e["id"] in ("other_label", "longer_value", "plain")} == {"other_label": "m{instance!=\"metricsbench-instance-0\",job=\"metricsbench-instance-0\"}", "longer_value": "m{instance!=\"metricsbench-instance-0\",instance=\"metricsbench-instance-01\"}", "plain": "sum by (job) (m{instance!=\"metricsbench-instance-0\",job=\"a\"})"}'

# A negative or regex matcher on the subject label, or a pin on some
# selectors only, cannot be rewritten without contradicting it: the op exits
# 3 naming each entry, and a run with the erasure arm refuses before any
# query step.
EC="${TMP}/erasure-corpus-refused"
mkdir -p "${EC}"
cp "${TMP}/erasure-corpus/mbpylib.py" "${EC}/mbpylib.py"
python3 -I -c 'import json, sys; json.dump({"entries": [
  {"id": "mb_negative", "promql": "m{instance!=\"metricsbench-instance-0\"}"},
  {"id": "mb_regex", "promql": "rate(m{instance=~\"metricsbench-instance-.*\"}[5m])"},
  {"id": "mb_some", "promql": "m{instance=\"metricsbench-instance-0\"} / n"},
  {"id": "mb_fine", "promql": "m"}]}, open(sys.argv[1], "w"))' "${EC}/corpus.json"
rc=0
(cd "${EC}" && python3 -I -c 'import sys; sys.path.insert(0, "."); import mbpylib' stage1-erasure-corpus corpus.json out.json instance metricsbench-instance-0 >stdout.txt 2>&1) || rc=$?
expect_rc "erasure corpus refused: the op" 3
if grep -qxF 'the rewrite would contradict a matcher on instance in: mb_negative (instance!="metricsbench-instance-0"); mb_regex (instance=~"metricsbench-instance-.*"); mb_some (instance="metricsbench-instance-0" on some selectors only)' "${EC}/stdout.txt" &&
  [ ! -e "${EC}/out.json" ]; then
  pass "erasure corpus refused: each entry named with its matcher, nothing written"
else
  fail "erasure corpus refused: stdout $(cat "${EC}/stdout.txt")"
fi
METRICSBENCH_CORPUS="${EC}/corpus.json" MB_STAGE1=1 MB_STAGE1_ARMS=erasure run_stage1 zq ci
expect_rc zq 65
expect_err "zq: the refusal names the arm and the entries" "refused: MB_STAGE1_ARMS=erasure: the rewrite would contradict a matcher on instance in: mb_negative"
expect_no_log "zq: no query step ran" "metricsbench_query"
expect_no_log "zq: no ingest ran" "metricsbench_ingest"

# zt: a statement whose every record of a pass timed out (status timeout, no
# phases, no figures). The compare and hash-compare count it in
# records_status_unexpected and not as a missing segmentsPrunedByLabelIndex;
# holders counts it as window_unchecked_timed_out and
# routed_prune_unchecked_timed_out, not as unchecked or as an unread leaf.
cat >"${TMP}/run-timeout.json" <<'JSON'
{"holders": {"report": {}, "statements": {}},
 "records": {"folded-unrouted": {"mb_selective_error_ratio": {"status": "timeout", "phases": [], "result_hash": null, "segmentsFetched": null, "segmentsPruned": null, "segmentsPrunedByLabelIndex": null, "labelIndexValues": null}},
             "folded-routed": {"mb_selective_error_ratio": {"status": "timeout", "phases": [], "result_hash": null, "segmentsFetched": null, "segmentsPruned": null, "segmentsPrunedByLabelIndex": null, "labelIndexValues": null}},
             "folded-erasure-pending": {"mb_selective_error_ratio": {"status": "timeout", "phases": [], "result_hash": null, "segmentsFetched": null, "segmentsPruned": null, "segmentsPrunedByLabelIndex": null, "labelIndexValues": null}}}}
JSON
MB_STAGE1=1 MB_STAGE1_ARMS=erasure STUB_RUN_FIGURES="${TMP}/run-timeout.json" run_stage1 zt ci
expect_rc zt 0
check "zt: tally: the timed-out records are status_unexpected, not label_index_null, in both passes" '[{k: j("stage1-compare.json")["passes"][p][k] for k in ("records_status_unexpected", "records_label_index_null")} for p in ("unrouted", "routed")] == [{"records_status_unexpected": 1, "records_label_index_null": 0}] * 2'
check "zt: hash-compare: the timed-out pending record is status_unexpected, not label_index_null" 'j("stage1-erasure-compare.json")["other_records_status_unexpected"] == 1 and j("stage1-erasure-compare.json")["other_records_label_index_null"] == 0'
check "zt: holders: the statement is window_unchecked_timed_out and routed_prune_unchecked_timed_out, not unchecked, and no leaf counted unread" '{k: j("stamps.json")["stage1"]["holders"][k] for k in ("window_unchecked_count", "window_unchecked_timed_out_count", "window_unchecked_timed_out", "routed_prune_unchecked_count", "routed_prune_unchecked_timed_out_count", "routed_prune_unchecked_timed_out", "routed_leaf_unread_count")} == {"window_unchecked_count": 0, "window_unchecked_timed_out_count": 1, "window_unchecked_timed_out": ["mb_selective_error_ratio"], "routed_prune_unchecked_count": 0, "routed_prune_unchecked_timed_out_count": 1, "routed_prune_unchecked_timed_out": ["mb_selective_error_ratio"], "routed_leaf_unread_count": 0}'
run_check timeout "${CI_BANDS}" "${TMP}/zt/out"
expect_check_err "check timeout: the ci band catches the timed-out window" "out of band holders_window_unchecked_timed_out = 1 not in [0, 0] (stamps.json stage1.holders.window_unchecked_timed_out_count)"
expect_check_err "check timeout: the ci band catches the timed-out routed prune" "out of band holders_routed_prune_unchecked_timed_out = 1 not in [0, 0] (stamps.json stage1.holders.routed_prune_unchecked_timed_out_count)"

# zt2: zt's timeouts beside answered records with a null figure, which still
# count: a routed and a pending record answered with no
# segmentsPrunedByLabelIndex, and a statement one unrouted record of which
# timed out and the other answered with no segmentsFetched.
cat >"${TMP}/run-timeout-null.json" <<'JSON'
{"holders": {"report": {}, "statements": {}},
 "records": {"folded-unrouted": {"mb_selective_error_ratio": {"status": "timeout", "phases": [], "result_hash": null, "segmentsFetched": null, "segmentsPruned": null, "segmentsPrunedByLabelIndex": null, "labelIndexValues": null},
                                 "mb_full_range_avg_over_time": {"status": "timeout", "phases": [], "result_hash": null, "segmentsFetched": null, "segmentsPruned": null, "segmentsPrunedByLabelIndex": null, "labelIndexValues": null}},
             "folded-routed": {"mb_selective_error_ratio": {"status": "timeout", "phases": [], "result_hash": null, "segmentsFetched": null, "segmentsPruned": null, "segmentsPrunedByLabelIndex": null, "labelIndexValues": null},
                               "mb_selective_region_avg": {"segmentsPrunedByLabelIndex": null}},
             "folded-erasure-pending": {"mb_selective_error_ratio": {"status": "timeout", "phases": [], "result_hash": null, "segmentsFetched": null, "segmentsPruned": null, "segmentsPrunedByLabelIndex": null, "labelIndexValues": null},
                                        "mb_selective_region_avg": {"segmentsPrunedByLabelIndex": null}}},
 "rep2": {"folded-unrouted": {"mb_full_range_avg_over_time": {"status": "ok", "segmentsFetched": null}}}}
JSON
MB_STAGE1=1 MB_STAGE1_ARMS=erasure STUB_RUN_FIGURES="${TMP}/run-timeout-null.json" run_stage1 zt2 ci
expect_rc zt2 0
check "zt2: tally: the answered routed record with no segmentsPrunedByLabelIndex still counts 1 beside the timeout" '{k: j("stage1-compare.json")["passes"]["routed"][k] for k in ("records_status_unexpected", "records_label_index_null")} == {"records_status_unexpected": 1, "records_label_index_null": 1}'
check "zt2: hash-compare: the answered pending record with no segmentsPrunedByLabelIndex still counts 1 beside the timeout" 'j("stage1-erasure-compare.json")["other_records_status_unexpected"] == 1 and j("stage1-erasure-compare.json")["other_records_label_index_null"] == 1'
check "zt2: holders: a statement with an answered record and no figure is unchecked, not timed out; the routed null is unchecked" '{k: j("stamps.json")["stage1"]["holders"][k] for k in ("window_unchecked", "window_unchecked_timed_out", "routed_prune_unchecked", "routed_prune_unchecked_timed_out")} == {"window_unchecked": ["mb_full_range_avg_over_time"], "window_unchecked_timed_out": ["mb_selective_error_ratio"], "routed_prune_unchecked": ["mb_selective_region_avg"], "routed_prune_unchecked_timed_out": ["mb_selective_error_ratio"]}'

# zf: a stage1 pass whose metricsbench_query exits non-zero: ravel-server's
# inspect and its bounded log are written beside the pass's query.log before
# the step fails.
MB_STAGE1=1 STUB_QUERY_FAIL_LABEL=folded-unrouted run_stage1 zf ci
expect_rc zf 70
expect_err "zf: the step named" "step stage1-unrouted failed: metricsbench_query exited 70"
expect_file zf stage1-unrouted/query.log
check "zf: ravel-server.inspect.json beside query.log is the container's docker inspect" 'j("stage1-unrouted/ravel-server.inspect.json")[0]["Name"] == "/metricsbench-ravel-server-1"'
if grep -qxF 'stub logs --tail 20000' "${OUT}/stage1-unrouted/ravel-server.log" &&
  grep -qxF 'stub maintain log for id-ravel-server' "${OUT}/stage1-unrouted/ravel-server.log"; then
  pass "zf: ravel-server.log beside query.log is the container's docker logs --tail 20000"
else
  fail "zf: ravel-server.log is $(cat "${OUT}/stage1-unrouted/ravel-server.log" 2>&1)"
fi
expect_no_log "zf: no routed pass after the failure" "--pass-label folded-routed"

# zf2: a pass that exits 0 and answers no record: the same capture, and the
# run goes on.
cat >"${TMP}/run-unanswered.json" <<'JSON'
{"holders": {"report": {}, "statements": {}},
 "records": {"folded-unrouted": {"*": {"status": "timeout", "phases": [], "result_hash": null, "segmentsFetched": null, "segmentsPruned": null, "segmentsPrunedByLabelIndex": null, "labelIndexValues": null}}}}
JSON
MB_STAGE1=1 STUB_RUN_FIGURES="${TMP}/run-unanswered.json" run_stage1 zf2 ci
expect_rc zf2 0
expect_err "zf2: the empty pass said with where the capture is" "stage1 unrouted: 0 answered records; ravel-server state in ${OUT}/stage1-unrouted/ravel-server.inspect.json and ravel-server.log"
check "zf2: ravel-server.inspect.json beside the empty pass's query.log" 'j("stage1-unrouted/ravel-server.inspect.json")[0]["Name"] == "/metricsbench-ravel-server-1"'
expect_file zf2 stage1-unrouted/ravel-server.log
expect_no_file zf2 stage1-routed/ravel-server.inspect.json

fi
# --- the seam: part 1 ends here, part 2 starts ---------------------------------
# A case below may not read what a case above made: part 2 runs without it.
if [ "${part}" = 1 ]; then finish; fi

# --- z, ro, zg: Stage 1 cases that no other case reads -------------------------
# z7: a failed leaf rebuild ends the run before the restart.
MB_STAGE1=1 STUB_STAGE1_LEAVES_EXIT=1 run_stage1 z7 ci
expect_rc z7 70
check "z7: stage1-leaves named, its stamp says which fold failed" 'j("stamps.json")["failed_step"] == "stage1-leaves" and j("stamps.json")["stage1"]["leaves"] == "failed: ravel-cli catalog fold --rebuild-key-index --signal metrics --json exited 1" and j("stamps.json")["stage1"]["restart"] is None'
if [ "$(grep -cx "docker-env recreate RAVEL_SERVER_EXTRA_FLAGS=${ROUTED_FLAGS}" "${LOG}")" -eq 0 ]; then
  pass "z7: no recreate with the label index"
else
  fail "z7: ravel-server was recreated with the routed flags after the failed rebuild"
fi
expect_no_log "z7: no routed pass" "--pass-label folded-routed"
expect_log "z7: torn down" " down -v"

# z8: ravel-server not ready after each of the three recreates in turn.
MB_STAGE1=1 STUB_RECREATE_NOT_READY=1 run_stage1 z8a ci
expect_rc z8a 70
check "z8a: stage1-fold named, nothing after it ran" 'j("stamps.json")["failed_step"] == "stage1-fold" and "stage1-fold" not in j("stamps.json")["steps_completed"]'
expect_no_log "z8a: no Stage 1 fold" "--signal metrics --json"
MB_STAGE1=1 STUB_RECREATE_NOT_READY=2 run_stage1 z8b ci
expect_rc z8b 70
check "z8b: stage1-unrouted named" 'j("stamps.json")["failed_step"] == "stage1-unrouted" and j("stamps.json")["steps_completed"][-1] == "stage1-fold"'
expect_no_log "z8b: no unrouted pass" "--pass-label folded-unrouted"
MB_STAGE1=1 STUB_RECREATE_NOT_READY=3 run_stage1 z8 ci
expect_rc z8 70
check "z8: stage1-restart named" 'j("stamps.json")["failed_step"] == "stage1-restart" and "stage1-routed" not in j("stamps.json")["steps_completed"]'
expect_no_log "z8: no routed pass" "--pass-label folded-routed"

# z9: after a failed ingest verification the Stage 1 steps are skipped and say why.
MB_STAGE1=1 STUB_INGEST_READBACK_FAIL=mimir run_stage1 z9 ci
expect_rc z9 70
check "z9: every Stage 1 stamp says skipped and why" 'all(j("stamps.json")["stage1"][k].startswith("skipped: the ingest verification failed") for k in ("fold","unrouted","unrouted_cold","unrouted_cold_records","leaves","restart","routed","routed_cold","routed_cold_records","compare","holders"))'
expect_no_log "z9: no Stage 1 fold" "--signal metrics --json"

# z10: a failed download is stage1-holders' failure, and leaves nothing behind.
MB_STAGE1=1 STUB_SYNC_EXIT=1 run_stage1 z10 ci
expect_rc z10 70
check "z10: stage1-holders named, the sync named in its stamp" 'j("stamps.json")["failed_step"] == "stage1-holders" and j("stamps.json")["stage1"]["holders"] == "failed: aws s3 sync of s3://ravel-metricsbench/t/ exited 1"'
expect_no_file z10 stage1-objects
expect_no_log "z10: no count without the objects" "metricsbench_holders --corpus"

# z11: on the real-S3 lane the download reads PREFIX-ravel with no endpoint override.
MB_STAGE1=1 run_stage1 z11 ci --real-s3-bucket-prefix mb-run1 --real-s3-region us-east-1
expect_rc z11 0
expect_log "z11: the real-S3 download reads PREFIX-ravel" "--entrypoint aws createbuckets s3 sync s3://mb-run1-ravel/t/ /stage1-objects/t/"
check "z11: the bucket is stamped" 'j("stamps.json")["stage1"]["holders"]["bucket"] == "mb-run1-ravel"'

# z12: a label_value leaf already in the snapshot refuses the unrouted pass.
MB_STAGE1=1 STUB_INSPECT_LEAF_PARTS=1 run_stage1 z12 ci
expect_rc z12 70
check "z12: stage1-unrouted named, the refusal stamped with the inspected state" 'j("stamps.json")["failed_step"] == "stage1-unrouted" and j("stamps.json")["stage1"]["unrouted"] == "refused: 1 snapshot parts carry a label_value leaf before the unrouted pass" and j("stamps.json")["stage1"]["unrouted_catalog"]["label_value_leaf_parts"] == 1'
expect_no_log "z12: no unrouted pass" "--pass-label folded-unrouted"

# z13: fewer label_value leaf parts than stage1-leaves rebuilt refuses the routed pass.
MB_STAGE1=1 STUB_INSPECT_REBUILT_LEAF_PARTS=2 run_stage1 z13 ci
expect_rc z13 70
check "z13: stage1-routed named, the refusal names both counts" 'j("stamps.json")["failed_step"] == "stage1-routed" and j("stamps.json")["stage1"]["routed"] == "refused: 2 snapshot parts carry a label_value leaf, stage1-leaves rebuilt 3"'
expect_no_log "z13: no routed pass" "--pass-label folded-routed"

# z14: an inspect whose part blocks disagree with its parts line is unreadable.
MB_STAGE1=1 STUB_INSPECT_PARTS_LINE=4 run_stage1 z14 ci
expect_rc z14 70
check "z14: stage1-unrouted named, the stamp says what did not add up" 'j("stamps.json")["failed_step"] == "stage1-unrouted" and j("stamps.json")["stage1"]["unrouted_catalog"] == "failed: stage1-unrouted.inspect.txt lists 3 parts, its parts line says 4"'
expect_no_log "z14: no unrouted pass" "--pass-label folded-unrouted"

# z23: a statement with a selector lacking a qualifying matcher is listed as not route-bound.
MB_STAGE1=1 STUB_HOLDERS_UNBOUND=mb_selective_error_ratio run_stage1 z23 ci
expect_rc z23 0
check "z23: the statement listed with its reason" 'j("stamps.json")["stage1"]["holders"]["route_unbound_count"] == 1 and j("stamps.json")["stage1"]["holders"]["route_unbound"] == [{"id": "mb_selective_error_ratio", "reason": "stub: no qualifying matcher"}] and [s["route_bound"] for s in j("stamps.json")["stage1"]["holders"]["statements"] if s["id"] == "mb_selective_error_ratio"] == [False]'

# z24: a parts_rebuilt that is not a whole number refuses the routed pass.
MB_STAGE1=1 STUB_STAGE1_PARTS_REBUILT=null run_stage1 z24 ci
expect_rc z24 70
check "z24: stage1-routed named, the refusal names the figure" 'j("stamps.json")["failed_step"] == "stage1-routed" and j("stamps.json")["stage1"]["routed"] == "refused: stage1.leaves.parts_rebuilt is '"'"'None'"'"', not a whole number"'
expect_no_log "z24: no routed pass" "--pass-label folded-routed"

# z28: an inspect stamp that was not written, or whose label_value leaf part
# count cannot be read back as a whole number, refuses the pass it gates.
MB_STAGE1=1 STUB_PY_OP=set STUB_PY_KEY=stage1.unrouted_catalog run_stage1 z28a ci
expect_rc z28a 70
check "z28a: stage1-unrouted named, the refusal names the unwritten stamp" 'j("stamps.json")["failed_step"] == "stage1-unrouted" and j("stamps.json")["stage1"]["unrouted"] == "refused: stage1.unrouted_catalog could not be stamped (py set exited 1)"'
expect_no_log "z28a: no unrouted pass" "--pass-label folded-unrouted"
MB_STAGE1=1 STUB_PY_OP=set STUB_PY_KEY=stage1.routed_catalog run_stage1 z28b ci
expect_rc z28b 70
check "z28b: stage1-routed named, the refusal names the unwritten stamp" 'j("stamps.json")["failed_step"] == "stage1-routed" and j("stamps.json")["stage1"]["routed"] == "refused: stage1.routed_catalog could not be stamped (py set exited 1)"'
expect_no_log "z28b: no routed pass" "--pass-label folded-routed"
MB_STAGE1=1 STUB_PY_OP=get STUB_PY_KEY=stage1.unrouted_catalog.label_value_leaf_parts run_stage1 z28c ci
expect_rc z28c 70
check "z28c: stage1-unrouted named, the refusal names the unread figure" 'j("stamps.json")["failed_step"] == "stage1-unrouted" and j("stamps.json")["stage1"]["unrouted"] == "refused: stage1.unrouted_catalog.label_value_leaf_parts could not be read (py get exited 1)"'
expect_no_log "z28c: no unrouted pass" "--pass-label folded-unrouted"
MB_STAGE1=1 STUB_PY_OP=get STUB_PY_KEY=stage1.routed_catalog.label_value_leaf_parts run_stage1 z28d ci
expect_rc z28d 70
check "z28d: stage1-routed named, the refusal names the unread figure" 'j("stamps.json")["failed_step"] == "stage1-routed" and j("stamps.json")["stage1"]["routed"] == "refused: stage1.routed_catalog.label_value_leaf_parts could not be read (py get exited 1)"'
expect_no_log "z28d: no routed pass" "--pass-label folded-routed"
MB_STAGE1=1 STUB_PY_OP=get STUB_PY_KEY=stage1.unrouted_catalog.label_value_leaf_parts STUB_PY_PRINT=None run_stage1 z28e ci
expect_rc z28e 70
check "z28e: stage1-unrouted named, the refusal names the figure that is not a whole number" 'j("stamps.json")["failed_step"] == "stage1-unrouted" and j("stamps.json")["stage1"]["unrouted"] == "refused: stage1.unrouted_catalog.label_value_leaf_parts is '"'"'None'"'"', not a whole number"'
expect_no_log "z28e: no unrouted pass" "--pass-label folded-unrouted"
MB_STAGE1=1 STUB_PY_OP=get STUB_PY_KEY=stage1.routed_catalog.label_value_leaf_parts STUB_PY_PRINT=None run_stage1 z28f ci
expect_rc z28f 70
check "z28f: stage1-routed named, the refusal names the figure that is not a whole number" 'j("stamps.json")["failed_step"] == "stage1-routed" and j("stamps.json")["stage1"]["routed"] == "refused: stage1.routed_catalog.label_value_leaf_parts is '"'"'None'"'"', not a whole number"'
expect_no_log "z28f: no routed pass" "--pass-label folded-routed"

# z29: a watermark or parts figure the fold state names that cannot be read
# back as a whole number refuses the pass, as the leaf part count does.
MB_STAGE1=1 STUB_PY_OP=get STUB_PY_KEY=stage1.unrouted_catalog.watermark_hour run_stage1 z29a ci
expect_rc z29a 70
check "z29a: stage1-unrouted named, the refusal names the unread watermark" 'j("stamps.json")["failed_step"] == "stage1-unrouted" and j("stamps.json")["stage1"]["unrouted"] == "refused: stage1.unrouted_catalog.watermark_hour could not be read (py get exited 1)"'
expect_no_log "z29a: no unrouted pass" "--pass-label folded-unrouted"
MB_STAGE1=1 STUB_PY_OP=get STUB_PY_KEY=stage1.routed_catalog.parts run_stage1 z29b ci
expect_rc z29b 70
check "z29b: stage1-routed named, the refusal names the unread parts count" 'j("stamps.json")["failed_step"] == "stage1-routed" and j("stamps.json")["stage1"]["routed"] == "refused: stage1.routed_catalog.parts could not be read (py get exited 1)"'
expect_no_log "z29b: no routed pass" "--pass-label folded-routed"
MB_STAGE1=1 STUB_PY_OP=get STUB_PY_KEY=stage1.routed_catalog.watermark_hour STUB_PY_PRINT=None run_stage1 z29c ci
expect_rc z29c 70
check "z29c: stage1-routed named, the watermark is not a whole number" 'j("stamps.json")["failed_step"] == "stage1-routed" and j("stamps.json")["stage1"]["routed"] == "refused: stage1.routed_catalog.watermark_hour is '"'"'None'"'"', not a whole number"'
expect_no_log "z29c: no routed pass" "--pass-label folded-routed"
MB_STAGE1=1 STUB_PY_OP=get STUB_PY_KEY=stage1.unrouted_catalog.parts STUB_PY_PRINT=None run_stage1 z29d ci
expect_rc z29d 70
check "z29d: stage1-unrouted named, the parts count is not a whole number" 'j("stamps.json")["failed_step"] == "stage1-unrouted" and j("stamps.json")["stage1"]["unrouted"] == "refused: stage1.unrouted_catalog.parts is '"'"'None'"'"', not a whole number"'
expect_no_log "z29d: no unrouted pass" "--pass-label folded-unrouted"

# ro2: the Ravel-only shape on another profile, or with a flag for a step it
# does not run, is refused before anything starts; without the l1 arm it is
# a usage error.
for prof in cardinality churn; do
  MB_STAGE1=1 MB_STAGE1_ARMS=l1 run_stage1 "ro2-${prof}" "$prof" --ravel-only
  expect_rc "ro2-${prof}" 65
  expect_err "ro2-${prof}: the refusal names the profile and the two it allows" "--ravel-only with --profile ${prof}: the Ravel-only diagnostic runs on history (the #3941 series-listing measurement) and ci (its rehearsal) only"
  expect_no_log "ro2-${prof}: nothing brought up" "ravel.yml up -d"
done
MB_STAGE1=1 MB_STAGE1_ARMS=l1 run_stage1 ro2-passes history --ravel-only --passes 3
expect_rc ro2-passes 65
expect_err "ro2-passes: --passes needs the query step" "--ravel-only with --passes or --reps: "
MB_STAGE1=1 MB_STAGE1_ARMS=l1 run_stage1 ro2-band history --ravel-only --rss-band ravel-server:1:2
expect_rc ro2-band 65
expect_err "ro2-band: --rss-band needs the memory step" "--ravel-only with --rss-band: "
MB_STAGE1=1 MB_STAGE1_ARMS=l1 run_stage1 ro2-floor history --ravel-only --folded-catalog-get-floor 64
expect_rc ro2-floor 65
expect_err "ro2-floor: a folded-catalog flag is refused even at its default" "--ravel-only with --folded-catalog-get-floor: "
# The real-S3 lane is not one of them (issue #4481): ro7 runs it.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 run_stage1 ro2-s3 history --ravel-only --real-s3-bucket-prefix mb --real-s3-region us-east-1
expect_rc ro2-s3 0
if grep -qF -- "--ravel-only with --real-s3" "${ERR}"; then fail "ro2-s3: the real-S3 lane is still refused"; else pass "ro2-s3: the real-S3 lane is not refused"; fi
MB_STAGE1=1 MB_STAGE1_ARMS=l1 run_stage1 ro2-diag history --ravel-only --diagnostic-prometheus-max-samples 1000
expect_rc ro2-diag 65
expect_err "ro2-diag: the falsification run is refused" "--ravel-only with --diagnostic-prometheus-max-samples: "
MB_STAGE1=1 MB_STAGE1_ARMS=l1 MB_CONTROL_IMAGE="${CONTROL_IMAGE}" MB_CONTROL_SOURCE_COMMIT="${COMMIT}" run_stage1 ro2-control history --ravel-only
expect_rc ro2-control 65
expect_err "ro2-control: the control arm is refused" "--ravel-only with MB_CONTROL_IMAGE: "
run_stage1 ro2-nostage1 history --ravel-only
expect_rc ro2-nostage1 64
expect_err "ro2-nostage1: --ravel-only names what it needs" "--ravel-only runs the Stage 1 l1 arm alone and needs MB_STAGE1=1 MB_STAGE1_ARMS=l1"

# ro3: a read-back that produced no listing time on the L1 catalog is a miss.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_READBACK_ONLY_SEQ="0 noms" run_stage1 ro3 history --ravel-only
expect_rc ro3 70
expect_err "ro3: the miss names the step and the figure" "step readback-l1 failed: miss: the read-back on the l1 catalog produced no ['series_query_ms']"
check "ro3: the l1 listing stamp is null, the run failed at readback-l1" 'j("stamps.json")["ravel_only"]["l1"]["series_query_ms"] is None and j("stamps.json")["ravel_only"]["l0"]["series_query_ms"] == 12 and j("stamps.json")["failed_step"] == "readback-l1" and j("stamps.json")["status"] == "failed"'
# ro3b: a scrape without the GET byte counter is a miss on the first read-back.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_NO_GET_BYTES=1 run_stage1 ro3b history --ravel-only
expect_rc ro3b 70
expect_err "ro3b: the miss names both byte figures" "step readback-l0 failed: miss: the read-back on the l0 catalog produced no ['store_get_bytes.before', 'store_get_bytes.after']"
expect_no_log "ro3b: no compaction after the miss" "compact-tenant"

# ro4: a 422 on the ingest read-back and on the L1 listing is stamped refused
# (budget) with the time the error names, and the run passes.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_INGEST_READBACK_422=ravel STUB_READBACK_ONLY_SEQ="0 422" run_stage1 ro4 history --ravel-only
expect_rc ro4 0
check "ro4: refused (budget) at ingest and on L1, matched on L0" 'j("stamps.json")["ravel_only"]["ingest_readback"]["verdict"] == "refused (budget)" and j("stamps.json")["ravel_only"]["ingest_readback"]["series_query_ms"] == 4321 and j("stamps.json")["ravel_only"]["l0"]["verdict"] == "matched" and j("stamps.json")["ravel_only"]["l1"]["verdict"] == "refused (budget)" and j("stamps.json")["ravel_only"]["l1"]["series_query_ms"] == 4321 and j("stamps.json")["status"] == "passed"'
# ro4b: a 504 query deadline on the ingest read-back is stamped deadline with
# its elapsed ms and the run goes on through readback-l0.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_INGEST_READBACK_504=ravel STUB_READBACK_ONLY_SEQ="0" run_stage1 ro4b history --ravel-only
expect_rc ro4b 0
check "ro4b: deadline at ingest with its listing time and error, the run reached readback-l0 and passed" 'j("stamps.json")["ravel_only"]["ingest_readback"]["verdict"] == "deadline" and j("stamps.json")["ravel_only"]["ingest_readback"]["series_query_ms"] == 120013 and j("stamps.json")["ravel_only"]["ingest_readback"]["error"] == "query series failed after 120013 ms: GET /api/v1/series answered 504 Gateway Timeout: query exceeded its deadline of 120s" and "readback-l0" in j("stamps.json")["steps_completed"] and j("stamps.json")["ravel_only"]["l0"]["verdict"] == "matched" and j("stamps.json")["status"] == "passed"'
expect_err "ro4b: the deadline is said with its listing time" "ingest: the Ravel read-back's series listing reached the server's query deadline after 120013 ms"
# ro4c: a 504 on the ingest read-back without the deadline message fails the
# ingest step.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_INGEST_READBACK_504OTHER=ravel STUB_READBACK_ONLY_SEQ="0" run_stage1 ro4c history --ravel-only
expect_rc ro4c 70
check "ro4c: a 504 without the deadline message fails ingest" 'j("stamps.json")["ravel_only"]["ingest_readback"].startswith("failed: metricsbench_ingest exited 1: query series failed after 60004 ms") and j("stamps.json")["failed_step"] == "ingest" and j("stamps.json")["status"] == "failed"'
# ro5: a read-back that does not match fails its step.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_READBACK_ONLY_SEQ="mismatch" run_stage1 ro5 ci --ravel-only
expect_rc ro5 70
expect_err "ro5: the mismatch names the step and the verdict" "step readback-l0 failed: metricsbench_ingest --readback-only exited 1, verdict mismatch: series_count 999, want 1000"
check "ro5: the mismatch is stamped with its listing time" 'j("stamps.json")["ravel_only"]["l0"]["verdict"] == "mismatch" and j("stamps.json")["ravel_only"]["l0"]["series_query_ms"] == 14'
# ro5b: a read-back error that is not a 422 fails its step.
STUB_CLOCK="${RO_CLOCK}" MB_STAGE1=1 MB_STAGE1_ARMS=l1 STUB_READBACK_ONLY_SEQ="1" run_stage1 ro5b ci --ravel-only
expect_rc ro5b 70
check "ro5b: a read-back error other than a 422 is stamped error and fails readback-l0" 'j("stamps.json")["ravel_only"]["l0"]["verdict"] == "error" and j("stamps.json")["failed_step"] == "readback-l0"'
# ro6: an ingest that ends in hour 490002, past the folded L0 snapshot's
# watermark 490001, refuses readback-l0 with the stamp naming the hour.
STUB_CLOCK=$((490002 * 3600 + 600)) MB_STAGE1=1 MB_STAGE1_ARMS=l1 run_stage1 ro6 history --ravel-only
expect_rc ro6 70
expect_err "ro6: the refusal names the step, the watermark and the uncovered hour" "step stage1-l0 failed: refused: readback-l0 would read a catalog that does not cover the ingest: watermark_hour 490001 is before hour 490002, in which the ingest step ended, so ingest hours 490002..=490002 are not in the snapshot"
check "ro6: the L0 catalog is stamped as not covering the ingest, the read-back refused" 'j("stamps.json")["failed_step"] == "stage1-l0" and j("stamps.json")["ravel_only"]["l0"]["catalog"]["covers_ingest"] is False and j("stamps.json")["ravel_only"]["l0"]["catalog"]["watermark_hour"] == 490001 and j("stamps.json")["ravel_only"]["l0"]["catalog"]["ingest_end_hour"] == 490002 and j("stamps.json")["ravel_only"]["l0"]["readback"].startswith("refused: the l0 catalog does not cover the ingest: watermark_hour 490001 ") and j("stamps.json")["ravel_only"]["l0"]["series_query_ms"] is None'
expect_no_log "ro6: no read-back on the uncovered catalog" "--readback-only"

# zg: a routed HEAD that does not read back as saved refuses the leaf-on fold.
MB_STAGE1=1 MB_STAGE1_ARMS=extra-hour STUB_HEAD_RESTORE_BROKEN=1 run_stage1 zg ci
expect_rc zg 70
expect_err "zg: the refusal names the step, the HEAD and both digests" "step stage1-extra-hour-fold-on failed: the restored head-routed HEAD reads back as sha256 "
check "zg: the extra hour is stamped refused, neither fold ran" 'j("stamps.json")["stage1"]["extra_hour"].startswith("refused: the restored head-routed HEAD ") and not any(s.startswith("stage1-extra-hour-fold") for s in j("stamps.json")["steps_completed"])'
expect_no_log "zg: no extra-hour fold ran" "--writers-stopped --key-index-leaves"

# zg2: a leaf-off fold that reports a switch-off over leaves did not start
# from a leafless lineage and is refused.
MB_STAGE1=1 MB_STAGE1_ARMS=extra-hour STUB_SWITCH_OFF_OVER_LEAVES=1 run_stage1 zg2 ci
expect_rc zg2 70
expect_err "zg2: the refusal names the step and the flag" "step stage1-extra-hour failed: the leaf-off fold reports key_index_switch_off_over_leaves True, want false"
check "zg2: the extra hour is stamped refused after both folds" 'j("stamps.json")["stage1"]["extra_hour"] == "refused: the leaf-off fold reports key_index_switch_off_over_leaves True, so it did not start from a leafless lineage" and j("stamps.json")["steps_completed"][-2:] == ["stage1-extra-hour-fold-on", "stage1-extra-hour-fold-off"]'

# zh: an erasure still pending after every status poll ends the run at the rewrite.
MB_STAGE1=1 MB_STAGE1_ARMS=erasure STUB_ERASE_PENDING=1 METRICSBENCH_ERASURE_TRIES=2 run_stage1 zh ci
expect_rc zh 70
expect_err "zh: the failure names the step and the tries" "step stage1-erasure-rewrite failed: erasure "
expect_err "zh: the tries are counted" " not COMPLETED after 2 tries 15s apart"
check "zh: the steps stop before the rewrite" 'j("stamps.json")["steps_completed"][-1] == "stage1-erasure-pending"'
if key_mount="$(grep '^docker compose .* --mode maintain ' "${LOG}" | grep -oE -- '-v [^ ]+:/maintain.key:ro' | sed -e 's/^-v //' -e 's/:\/maintain.key:ro$//')" &&
  [ -n "${key_mount}" ] && [ "${key_mount#"${OUT}"}" = "${key_mount}" ] && [ ! -e "${key_mount}" ]; then
  pass "zh: the maintain record key lives outside the out dir and is gone on the failure path too"
else
  fail "zh: the maintain record key mount '${key_mount:-}' is under ${OUT} or still exists"
fi

# zm: a maintain container already exited 60 s after it started ends the run
# there, its log captured, before the seal wait and the first poll.
MB_STAGE1=1 MB_STAGE1_ARMS=erasure STUB_ERASE_PENDING=1 STUB_MAINTAIN_EXITED=1 METRICSBENCH_ERASURE_TRIES=3 run_stage1 zm ci
expect_rc zm 70
expect_err "zm: the failure names the step, the container state and the 60 s check" "step stage1-erasure-rewrite failed: the maintain container metricsbench-stage1-maintain is exited 60 s after it started and erasure "
check "zm: the rewrite is stamped failed and the steps stop before it" 'j("stamps.json")["stage1"]["erasure_rewrite"] == "failed: the maintain container is exited 60 s after it started, before erase status said COMPLETED" and j("stamps.json")["steps_completed"][-1] == "stage1-erasure-pending"'
if [ "$(grep -c ' erase status ' "${LOG}")" -eq 0 ] && [ "$(sed -n '/ --mode maintain /,$p' "${LOG}" | grep -c '^stubsleep ')" -eq 1 ] &&
  [ "$(sed -n '/ --mode maintain /,$p' "${LOG}" | grep -m1 '^stubsleep ')" = 'stubsleep 60' ] &&
  grep -qxF 'stub maintain log for metricsbench-stage1-maintain' "${OUT}/stage1-erasure-maintain.log"; then
  pass "zm: after the maintain container starts, one 60 s sleep, no seal sleep, no erase status, and the container's log in stage1-erasure-maintain.log"
else
  fail "zm: $(grep -c ' erase status ' "${LOG}") erase status calls, sleeps after the maintain start: $(sed -n '/ --mode maintain /,$p' "${LOG}" | grep '^stubsleep ' | tr '\n' ' '), or no captured log"
fi
if key_mount="$(grep '^docker compose .* --mode maintain ' "${LOG}" | grep -oE -- '-v [^ ]+:/maintain.key:ro' | sed -e 's/^-v //' -e 's/:\/maintain.key:ro$//')" &&
  [ -n "${key_mount}" ] && [ ! -e "${key_mount}" ]; then
  pass "zm: the maintain record key is gone on the dead-container path"
else
  fail "zm: the maintain record key '${key_mount:-}' still exists"
fi

# zi: an erasure submitted mid-hour (the stubbed clock reads 1764001800,
# half past hour 490000) whose pending pass ends past the hour boundary
# (1764004000, in hour 490001): the deadline is still the submit's hour's
# end plus max_flush_lifetime plus the clock-skew allowance, and the sleep
# runs from the clock after the pending pass.
MB_STAGE1=1 MB_STAGE1_ARMS=erasure STUB_CLOCK_AT_SUBMIT=1764001800 STUB_CLOCK_AFTER_PENDING=1764004000 run_stage1 zi ci
expect_rc zi 0
check "zi: the seal wait is stamped: deadline 490001 * 3600 + 3600 + 300 from the submit, 3500 s slept from the later clock" '{k: v for k, v in j("stamps.json")["stage1"]["erasure_seal_wait"].items() if k != "basis"} == {"submitted_unix_s": 1764001800, "deadline_unix_s": 1764007500, "sleep_s": 3500, "waited_s": 0} and j("stamps.json")["stage1"]["erasure_maintain"]["started_unix_s"] == 1764004000'
if python3 -I - "${LOG}" <<'PY'; then
import sys
lines = open(sys.argv[1]).read().splitlines()
def first(pred):
    return next((i for i, l in enumerate(lines) if pred(l)), -1)
pending = first(lambda l: "--pass-label folded-erasure-pending" in l)
sleep = first(lambda l: l == "stubsleep 3500")
maintain = first(lambda l: " --mode maintain " in l)
status_ = first(lambda l: " erase status " in l)
ok = 0 <= pending < maintain < sleep < status_
if not ok:
    print(dict(pending=pending, maintain=maintain, sleep=sleep, status=status_))
sys.exit(0 if ok else 1)
PY
  pass "zi: the pending pass, then the maintain container, then the 3500 s sleep and the first erase status"
else
  fail "zi: the seal wait is not between the pending pass and the first poll"
fi

# zi2: an erasure submitted 100 s before an hour ends (1764003500): the next
# hour starts within the 300 s clock-skew allowance of the acknowledgement
# and is in scope too (bucket_in_scope_at_ack), so the deadline is that
# hour's end plus 3900 s.
MB_STAGE1=1 MB_STAGE1_ARMS=erasure STUB_CLOCK_AT_SUBMIT=1764003500 run_stage1 zi2 ci
expect_rc zi2 0
check "zi2: deadline 490002 * 3600 + 3900, not the submit hour's" '{k: v for k, v in j("stamps.json")["stage1"]["erasure_seal_wait"].items() if k != "basis"} == {"submitted_unix_s": 1764003500, "deadline_unix_s": 1764011100, "sleep_s": 7600, "waited_s": 0}'

# --- readback_kept: the read-only kept-bucket mode ---------------------------
#
# Its own docker, curl and openssl stubs in RK_BIN, ahead of BIN on PATH.

RK_BIN="${TMP}/rk-bin"
RK_DROP_DIR="${TMP}/rk-drop"
mkdir -p "${RK_BIN}" "${RK_DROP_DIR}"
RK_TH="t/2f7a"

# docker: the compose project's running services in $STUB_STATE.services and
# its stopped state in $STUB_STATE.stopped; the phase is before until compose
# stop, after from then on. compose run answers the whole-bucket listing (aws
# s3api list-objects-v2: $STUB_RK_T_LISTING less STUB_RK_DROP_KEY, plus
# STUB_RK_WORKER_KEYS keys under sys/query/workers/, STUB_RK_WORKER_KEYS_AFTER
# in the after phase, each with the same ETag; in the after phase
# STUB_RK_AFTER_ADD adds a key and STUB_RK_AFTER_ETAG changes one key's ETag).
# STUB_RK_LIST_FAIL=PHASE makes that phase's listing exit 254,
# STUB_RK_LIST_GARBLED=PHASE print half a document, STUB_RK_LIST_TOKEN=PHASE
# carry a NextToken. It answers ravel-cli catalog inspect too
# (created_unix_ns STUB_RK_AFTER_CREATED in the after phase;
# STUB_RK_INSPECT_FAIL=PHASE exits 1; STUB_RK_INSPECT_ABSENT="PHASE ..."
# prints the CLI's "absent or unreadable" line and exits 0 in each phase
# named). STUB_RK_SIGNAL_AT=up or list-PHASE
# sends run.sh signal STUB_RK_SIGNAL (default TERM) from that call. compose
# logs prints the exact qualification refusal line with STUB_RK_NOT_READY
# set, and with STUB_RK_NOT_READY=warning an identity warning naming
# sys/qualification beside another start-up failure instead. A listing with
# --prefix lists only the keys under it. With STUB_RK_CLOCK_AFTER_UP set,
# compose up makes the date stub's `date -u +%s` print it from then on.
# compose logs logs each call as docker-compose-logs ARGS and prints, for each
# "ID OUTCOME" line of $STUB_STATE.flight-ids, the Flight SQL figures line as
# the server's text formatter renders it with ANSI codes around the level and
# each field name (two slices, three operators); STUB_RK_FIGURES=none prints
# none, twice each line twice, garbled each line with its slices cut short.
# STUB_RK_LOGS_FAIL=all makes every compose logs call exit 1 after printing;
# STUB_RK_LOGS_FAIL=first only the first one after the Flight SQL stub ran
# (it removes that stub's $STUB_STATE.flight-ran marker). docker inspect
# answers one row per id, its Id the id it was given (id-SERVICE), running,
# exit 0, not OOM-killed; compose ps -a -q SERVICE prints that id once
# compose up named the service ($STUB_STATE.ever), running or not since.
# STUB_RK_OOM_SERVICE=SERVICE makes inspect report that service's container
# exited, ExitCode 137, OOMKilled true for its lifetime only: the first
# compose up naming it sets $STUB_STATE.oom, a compose rm naming it clears
# that marker and sets $STUB_STATE.oom-done, so the recreated container
# reads running, exit 0, not killed. STUB_RK_INSPECT_LIST_FAIL=1 makes an
# inspect of a list's containers (one before compose stop) exit 1.
cat >"${RK_BIN}/docker" <<'STUB'
#!/usr/bin/env bash
printf 'docker %s\n' "$*" >>"${STUB_LOG}"
services() { [ ! -f "${STUB_STATE}.services" ] || cat "${STUB_STATE}.services"; }
phase=before
[ ! -f "${STUB_STATE}.stopped" ] || phase=after
case "$1" in
  version) echo amd64 ;;
  image)
    ref="$3"
    printf '[{"Id":"sha256:imageid","RepoDigests":["%s@%s"]}]\n' "${ref%%[:@]*}" "${ref#*@}"
    ;;
  volume) ;;
  ps) services | sed 's/^/id-/' ;;
  stats)
    shift 4
    for id in "$@"; do
      printf '{"Name":"metricsbench-%s-1","MemUsage":"100MiB / 7.6GiB"}\n' "${id#id-}"
    done
    ;;
  inspect)
    shift
    if [ "$1" = --format ]; then echo "${STUB_RK_WORKER_STATE:-running}"; exit 0; fi
    if [ "${STUB_RK_INSPECT_LIST_FAIL:-}" = 1 ] && [ "$phase" = before ]; then
      echo "Error response from daemon: stub inspect refused" >&2
      exit 1
    fi
    printf '['
    sep=""
    for id in "$@"; do
      s="${id#id-}"
      state='"Status":"running","ExitCode":0,"OOMKilled":false'
      if [ -n "${STUB_RK_OOM_SERVICE:-}" ] && [ "$s" = "${STUB_RK_OOM_SERVICE}" ] && [ -f "${STUB_STATE}.oom" ]; then
        state='"Status":"exited","ExitCode":137,"OOMKilled":true'
      fi
      printf '%s{"Id":"%s","Name":"/metricsbench-%s-1","Image":"sha256:%s","State":{%s},"Config":{"Image":"stub/%s","Labels":{"com.docker.compose.service":"%s"}}}' \
        "$sep" "$id" "$s" "$s" "$state" "$s" "$s"
      sep=","
    done
    printf ']\n'
    ;;
  compose)
    shift
    while [ "$1" = "-f" ]; do shift 2; done
    sub="$1"
    shift
    case "$sub" in
      ps)
        if [ "$1" = -a ]; then
          [ "${2:-}" != -q ] || [ -z "${3:-}" ] || [ ! -f "${STUB_STATE}.ever" ] ||
            ! grep -qxF -- "$3" "${STUB_STATE}.ever" || echo "id-$3"
          exit 0
        fi
        [ "$1" != -q ] || ! services | grep -qxF -- "$2" || echo "id-$2"
        ;;
      up)
        printf 'docker-compose-up %s\n' "$*" >>"${STUB_LOG}"
        printf 'docker-compose-up-env extra=[%s] extra_b=[%s]\n' "${RAVEL_SERVER_EXTRA_FLAGS-unset}" "${RAVEL_SERVER_B_EXTRA_FLAGS-unset}" >>"${STUB_LOG}"
        [ "${STUB_RK_SIGNAL_AT:-}" != up ] || kill -"${STUB_RK_SIGNAL:-TERM}" "$PPID"
        [ -z "${STUB_RK_CLOCK_AFTER_UP:-}" ] || echo "${STUB_RK_CLOCK_AFTER_UP}" >"${STUB_STATE}.clock"
        for a in "$@"; do
          case "$a" in
            -*) ;;
            *)
              services | grep -qxF -- "$a" || echo "$a" >>"${STUB_STATE}.services"
              echo "$a" >>"${STUB_STATE}.ever"
              if [ "$a" = "${STUB_RK_OOM_SERVICE:-}" ] && [ ! -f "${STUB_STATE}.oom-done" ]; then
                : >"${STUB_STATE}.oom"
              fi
              ;;
          esac
        done
        ;;
      rm)
        printf 'docker-compose-rm %s\n' "$*" >>"${STUB_LOG}"
        for a in "$@"; do
          case "$a" in
            -*) ;;
            *)
              services | grep -vxF -- "$a" >"${STUB_STATE}.tmp"; mv "${STUB_STATE}.tmp" "${STUB_STATE}.services"
              if [ "$a" = "${STUB_RK_OOM_SERVICE:-}" ] && [ -f "${STUB_STATE}.oom" ]; then
                rm -f "${STUB_STATE}.oom"
                : >"${STUB_STATE}.oom-done"
              fi
              ;;
          esac
        done
        ;;
      stop)
        printf 'docker-compose-stop %s\n' "$*" >>"${STUB_LOG}"
        : >"${STUB_STATE}.stopped"
        ;;
      down) rm -f "${STUB_STATE}.services" ;;
      logs)
        printf 'docker-compose-logs %s\n' "$*" >>"${STUB_LOG}"
        echo "stub log $*"
        if [ -f "${STUB_STATE}.flight-ids" ] && [ "${STUB_RK_FIGURES:-}" != none ]; then
          e=$'\033'
          while read -r fid foutcome; do
            slices='[{"slice":0,"rows":10,"decoded_bytes":4096,"attempts":1,"outcome":"ok"},{"slice":1,"rows":6,"decoded_bytes":2048,"attempts":2,"outcome":"ok"}]'
            [ "${STUB_RK_FIGURES:-}" != garbled ] || slices='[{"slice":0,"rows":1'
            operators='[{"position":0,"name":"ProjectionExec","output_rows":16,"compute_ns":1200},{"position":1,"name":"AggregateExec","output_rows":16,"compute_ns":53000},{"position":2,"name":"RavelScanExec","output_rows":16,"compute_ns":910000}]'
            n=1
            [ "${STUB_RK_FIGURES:-}" != twice ] || n=2
            for ((k = 0; k < n; k++)); do
              printf 'ravel-server-1  | 2026-12-04T10:00:00.000000000Z %s[2m2026-12-04T10:00:00.123456Z%s[0m %s[32m INFO%s[0m %s[2mravel_sql::flight::figures%s[0m%s[2m:%s[0m flight sql statement figures' \
                "$e" "$e" "$e" "$e" "$e" "$e" "$e" "$e"
              for kv in "query_id=${fid}" "outcome=${foutcome}" "wall_ms=42" "slices=${slices}" "operators=${operators}"; do
                printf ' %s[3m%s%s[0m%s[2m=%s[0m%s' "$e" "${kv%%=*}" "$e" "$e" "$e" "${kv#*=}"
              done
              printf '\n'
            done
          done <"${STUB_STATE}.flight-ids"
        fi
        case "${STUB_RK_NOT_READY:-}" in
          "") ;;
          warning)
            echo "WARN store identity check: sys/qualification names another image digest; continuing"
            echo "Error: binding 0.0.0.0:4318: address in use"
            ;;
          *) echo "Error: store backend is not qualified (sys/qualification); refusing to start" ;;
        esac
        case "${STUB_RK_LOGS_FAIL:-}" in
          all) exit 1 ;;
          first) [ ! -f "${STUB_STATE}.flight-ran" ] || { rm -f "${STUB_STATE}.flight-ran"; exit 1; } ;;
        esac
        ;;
      run)
        printf 'docker-compose-run %s\n' "$*" >>"${STUB_LOG}"
        case " $* " in
          *" list-objects-v2 "*)
            [ "${STUB_RK_SIGNAL_AT:-}" != "list-${phase}" ] || kill -"${STUB_RK_SIGNAL:-TERM}" "$PPID"
            [ "${STUB_RK_LIST_FAIL:-}" != "$phase" ] || { echo "An error occurred (AccessDenied) when calling the ListObjectsV2 operation" >&2; exit 254; }
            [ "${STUB_RK_LIST_GARBLED:-}" != "$phase" ] || { echo '{"Contents": ['; exit 0; }
            prefix=""
            prev=""
            for a in "$@"; do
              [ "$prev" != --prefix ] || prefix="$a"
              prev="$a"
            done
            python3 -I - "$phase" "$prefix" <<'PY'
import json, os, sys
phase, prefix = sys.argv[1], sys.argv[2]
n = int(os.environ.get("STUB_RK_WORKER_KEYS", "0"))
if phase == "after":
    n = int(os.environ.get("STUB_RK_WORKER_KEYS_AFTER", n))
workers = [{"Key": f"sys/query/workers/w{i}", "Size": 5, "ETag": '"w"'} for i in range(n)]
with open(os.environ["STUB_RK_T_LISTING"]) as f:
    doc = json.load(f)
drop = os.environ.get("STUB_RK_DROP_KEY")
doc["Contents"] = [o for o in doc["Contents"] + workers if o["Key"] != drop]
if phase == "after":
    add, etag = os.environ.get("STUB_RK_AFTER_ADD"), os.environ.get("STUB_RK_AFTER_ETAG")
    if add:
        doc["Contents"].append({"Key": add, "Size": 7, "ETag": '"added"'})
    for o in doc["Contents"]:
        if o["Key"] == etag:
            o["ETag"] = '"changed"'
doc["Contents"] = [o for o in doc["Contents"] if o["Key"].startswith(prefix)]
if os.environ.get("STUB_RK_LIST_TOKEN") == phase:
    doc["NextToken"] = "eyJDb250aW51YXRpb25Ub2tlbiI6IG51bGx9"
if not doc["Contents"]:
    del doc["Contents"]
print(json.dumps(doc))
PY
            ;;
          *" catalog inspect "*)
            [ "${STUB_RK_INSPECT_FAIL:-}" != "$phase" ] || { echo "Error: GetObject t/2f7a/catalog/metrics/HEAD: timed out" >&2; exit 1; }
            # catalog.rs prints this and exits 0 on any failed HEAD GET.
            case " ${STUB_RK_INSPECT_ABSENT:-} " in
              *" $phase "*) printf 'HEAD at t/2f7a/catalog/metrics/HEAD is absent or unreadable: service unavailable (503)\n'; exit 0 ;;
            esac
            created=1760000000123456789
            [ "$phase" = before ] || created="${STUB_RK_AFTER_CREATED:-$created}"
            printf 'HEAD at t/2f7a/catalog/metrics/HEAD:\n'
            printf 'watermark_hour: 488890\nfolder_id: 6f1c2d3e-0000-4000-8000-000000000001\ncreated_unix_ns: %s\n' "$created"
            printf 'parts: 1\n  part[0] range=488880..=488890 key=t/2f7a/catalog/metrics/snap/488890.aaaa.csnap blake3=00ff size=10 entry_count=3\n'
            ;;
        esac
        ;;
    esac
    ;;
esac
exit 0
STUB

# curl: logs the URL and the request data. The IMDS fails; buildinfo and
# /metrics answer 200 (buildinfo 503 with STUB_RK_NOT_READY set); an instant query answers one series of value
# STUB_RK_COUNT (default 5), the others an empty success. A query appends a
# line to $MB_COLLECTOR_OUT_DIR/spans.jsonl when that directory exists. The
# -H @FILE header file's mode and content are logged as curl-auth. A query
# whose data holds STUB_RK_TIMEOUT_MATCH, sent with --max-time below 600,
# times out as curl does (exit 28, logged as curl-timeout MAX-TIME).
# Every request is logged as curl-req METHOD URL (POST for --data-binary
# without -G, GET otherwise), with " -X VALUE" appended when -X is given; an
# X-Ravel-Query-Id request header as curl-qid VALUE. -D FILE gets one header
# block. An instant or range answer names an id in x-ravel-query-id (the one
# sent, or a minted eeee...; STUB_RK_QID none: no header, other:
# ffff...ffff) and carries the timing block STUB_RK_TIMINGS names (default
# {"queryId", "wallMs": 1.5, "otherMs": 0.25}), its queryId the answered id
# (ffff...ffff with STUB_RK_BLOCK_QID=other). On STUB_RK_UNINSTRUMENTED_PORT
# no answer names an id or carries a block, and the diagnostics route is a
# plain 404. A query whose data holds STUB_RK_504_MATCH answers 504 errorType
# timeout, one holding STUB_RK_422_MATCH 422 errorType bad_data with the id
# header, and one holding STUB_RK_CONNECT_MATCH fails as curl does when it
# cannot connect (exit 7, 000, no header block, logged as curl-connect-fail).
# GET /api/v1/query_diagnostics/ID answers per try the next word
# of STUB_RK_RECORD_SEQ (default 200; the last word repeats): 200 with the
# record STUB_RK_RECORD names (default a timeout record), its queryId ID, or
# ffff...ffff with STUB_RK_RECORD_QID=other, and its timings.queryId ID, or
# as the file has it with STUB_RK_RECORD_TIMINGS_QID=keep; 200bad a 200 whose body names
# the id but is not the {"status":"success","data":...} envelope; 404, 401,
# 400 or 500; t a transport error (exit 7, 000). Each such call is logged as
# curl-diag TRY WORD.
cat >"${RK_BIN}/curl" <<'STUB'
#!/usr/bin/env bash
out=""
url=""
hdr=""
maxt=""
dump=""
qid=""
xmethod=""
get=0
binary=0
data=()
while [ $# -gt 0 ]; do
  case "$1" in
    -o) out="$2"; shift 2 ;;
    -D) dump="$2"; shift 2 ;;
    --max-time) maxt="$2"; shift 2 ;;
    -w) shift 2 ;;
    -X) xmethod="$2"; shift 2 ;;
    -G) get=1; shift ;;
    -H)
      case "$2" in
        @*) hdr="${2#@}" ;;
        [Xx]-[Rr]avel-[Qq]uery-[Ii]d:*) qid="${2#*:}"; qid="${qid# }"; printf 'curl-qid %s\n' "$qid" >>"${STUB_LOG}" ;;
      esac
      shift 2
      ;;
    --data-binary) data+=("$2"); binary=1; shift 2 ;;
    --data-urlencode) data+=("$2"); shift 2 ;;
    -*) shift ;;
    *) url="$1"; shift ;;
  esac
done
printf 'curl %s %s\n' "$url" "${data[*]}" >>"${STUB_LOG}"
method=GET
[ "$binary" -eq 0 ] || [ "$get" -eq 1 ] || method=POST
printf 'curl-req %s %s%s\n' "$method" "$url" "${xmethod:+ -X ${xmethod}}" >>"${STUB_LOG}"
case "$url" in
  *imds.invalid*) exit 6 ;;
  */buildinfo) if [ -n "${STUB_RK_NOT_READY:-}" ]; then printf '503'; exit 0; fi ;;
esac
port="${url#*://*:}"
port="${port%%/*}"
uninstrumented=0
[ "${STUB_RK_UNINSTRUMENTED_PORT:-}" != "$port" ] || uninstrumented=1
# write_dump CODE ID: the -D file's one header block.
write_dump() {
  [ -n "$dump" ] || return 0
  { printf 'HTTP/1.1 %s\r\n' "$1"; [ -z "$2" ] || printf 'x-ravel-query-id: %s\r\n' "$2"; printf '\r\n'; } >"$dump"
}
case "$url" in
  */api/v1/query_diagnostics/*)
    want="${url##*/}"
    n=1
    [ ! -f "${STUB_STATE}.diag.${want}" ] || n=$(($(cat "${STUB_STATE}.diag.${want}") + 1))
    echo "$n" >"${STUB_STATE}.diag.${want}"
    if [ "$uninstrumented" -eq 1 ]; then
      printf 'curl-diag %s 404\n' "$n" >>"${STUB_LOG}"
      [ -z "$out" ] || printf '404 page not found\n' >"$out"
      printf '404'
      exit 0
    fi
    read -r -a seq <<<"${STUB_RK_RECORD_SEQ:-200}"
    word="${seq[$((n <= ${#seq[@]} ? n - 1 : ${#seq[@]} - 1))]}"
    if [ "$word" = t ]; then
      printf 'curl-diag %s 000\n' "$n" >>"${STUB_LOG}"
      echo "curl: (7) Failed to connect to 127.0.0.1 port ${port}" >&2
      printf '000'
      exit 7
    fi
    printf 'curl-diag %s %s\n' "$n" "$word" >>"${STUB_LOG}"
    answer="$word"
    case "$word" in
      200bad)
        answer=200
        body="{\"queryId\":\"${want}\",\"timings\":{\"queryId\":\"${want}\",\"wallMs\":2000.0}}"
        ;;
      200) body="$(python3 -I -c '
import json, os, sys
want, path = sys.argv[1], os.environ.get("STUB_RK_RECORD")
if path:
    rec = json.load(open(path))
else:
    rec = {"tenant": "ab12", "endpoint": "query", "status": "timeout", "errorType": "timeout",
           "inFlightStage": "fetch", "inFlightMs": 1999.5,
           "timings": {"queryId": want, "route": "local", "wallMs": 2000.0, "otherMs": 0.5, "seriesFolded": 0,
                       "samplesFolded": 0, "stages": {"foldMs": 0.0, "evaluateMs": 0.0},
                       "phases": {"probe": {"busyMs": 3.0, "unionMs": 2.0, "waitMs": 1.0, "computeMs": None}}},
           "phases": {"probe": {"getRequests": 3}}}
rec["queryId"] = want
if isinstance(rec.get("timings"), dict) and os.environ.get("STUB_RK_RECORD_TIMINGS_QID") != "keep":
    rec["timings"]["queryId"] = want
if os.environ.get("STUB_RK_RECORD_QID") == "other":
    rec["queryId"] = "f" * 32
print(json.dumps({"status": "success", "data": rec}))' "$want")" ;;
      404) body='{"status":"error","errorType":"not_found","error":"no diagnostic record for that query id"}' ;;
      401) body='{"status":"error","errorType":"unauthorized","error":"unauthorized"}' ;;
      500) body='{"status":"error","errorType":"internal","error":"internal server error"}' ;;
      *) body='{"status":"error","errorType":"bad_data","error":"the query id does not parse"}' ;;
    esac
    [ -z "$out" ] || printf '%s\n' "$body" >"$out"
    printf '%s' "$answer"
    exit 0
    ;;
esac
# The id the answer names: the one sent, or one the server minted.
answered="${qid:-eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee}"
[ "${STUB_RK_QID:-echo}" != other ] || answered=ffffffffffffffffffffffffffffffff
echoed="$answered"
[ "${STUB_RK_QID:-echo}" != none ] || echoed=""
[ "$uninstrumented" -eq 0 ] || echoed=""
if [ -n "$hdr" ]; then
  # GNU stat takes -c %a and BSD stat -f %Lp; python3 reads the mode on both.
  mode="$(python3 -I -c 'import os, sys; print(format(os.stat(sys.argv[1]).st_mode & 0o777, "o"))' "$hdr")"
  if grep -qx 'Authorization: Bearer metricsbench-token' "$hdr"; then
    printf 'curl-auth %s bearer\n' "$mode" >>"${STUB_LOG}"
  else
    printf 'curl-auth %s other\n' "$mode" >>"${STUB_LOG}"
  fi
fi
if [ -n "${STUB_RK_CONNECT_MATCH:-}" ] && [[ "${data[*]}" == *"${STUB_RK_CONNECT_MATCH}"* ]]; then
  printf 'curl-connect-fail\n' >>"${STUB_LOG}"
  echo "curl: (7) Failed to connect to 127.0.0.1 port ${port}" >&2
  printf '000'
  exit 7
fi
if [ -n "${STUB_RK_TIMEOUT_MATCH:-}" ] && [[ "${data[*]}" == *"${STUB_RK_TIMEOUT_MATCH}"* ]] && [ "${maxt:-0}" -lt 600 ]; then
  printf 'curl-timeout %s\n' "$maxt" >>"${STUB_LOG}"
  printf '000'
  exit 28
fi
code=200
case "$url" in
  */api/v1/query | */api/v1/query_range)
    if [ -n "${STUB_RK_504_MATCH:-}" ] && [[ "${data[*]}" == *"${STUB_RK_504_MATCH}"* ]]; then
      code=504
      body='{"status":"error","errorType":"timeout","error":"query timed out"}'
    elif [ -n "${STUB_RK_422_MATCH:-}" ] && [[ "${data[*]}" == *"${STUB_RK_422_MATCH}"* ]]; then
      code=422
      body='{"status":"error","errorType":"bad_data","error":"parse error: unexpected character"}'
    else
      case "$url" in
        */api/v1/query) result="{\"resultType\":\"vector\",\"result\":[{\"metric\":{},\"value\":[1,\"${STUB_RK_COUNT:-5}\"]}]" ;;
        *) result='{"resultType":"matrix","result":[]' ;;
      esac
      block_qid="$answered"
      [ "${STUB_RK_BLOCK_QID:-}" != other ] || block_qid=ffffffffffffffffffffffffffffffff
      if [ "$uninstrumented" -eq 1 ]; then
        body="{\"status\":\"success\",\"data\":${result}}}"
      elif [ -n "${STUB_RK_TIMINGS:-}" ]; then
        body="$(python3 -I -c 'import json, sys; b = json.load(open(sys.argv[1])); b["queryId"] = sys.argv[2]; print(json.dumps(b))' "${STUB_RK_TIMINGS}" "$block_qid")"
        body="{\"status\":\"success\",\"data\":${result},\"stats\":{\"timings\":${body}}}}"
      else
        body="{\"status\":\"success\",\"data\":${result},\"stats\":{\"timings\":{\"queryId\":\"${block_qid}\",\"wallMs\":1.5,\"otherMs\":0.25}}}}"
      fi
    fi
    write_dump "$code" "$echoed"
    ;;
  */api/v1/series) body='{"status":"success","data":[]}'; write_dump 200 "" ;;
  */api/v1/sql) body='{"status":"success","data":{"result":[]}}'; write_dump 200 "" ;;
  *) body="stub ${url##*/}"; write_dump 200 "" ;;
esac
case "$url" in
  */api/v1/*/buildinfo | */metrics) ;;
  *) [ ! -d "${MB_COLLECTOR_OUT_DIR:-/nonexistent}" ] || echo '{"resourceSpans":[]}' >>"${MB_COLLECTOR_OUT_DIR}/spans.jsonl" ;;
esac
[ -z "$out" ] || printf '%s\n' "$body" >"$out"
printf '%s' "$code"
STUB

# openssl: logs every call; rand prints 64 hex digits, req writes its
# -keyout and -out files.
cat >"${RK_BIN}/openssl" <<'STUB'
#!/usr/bin/env bash
printf 'openssl %s\n' "$*" >>"${STUB_LOG}"
if [ "$1" = rand ]; then
  printf '%064d\n' 0
  exit 0
fi
while [ $# -gt 0 ]; do
  case "$1" in -keyout | -out) echo stub >"$2" ;; esac
  shift
done
STUB

# metricsbench_flight_sql: logs its argv as flight-bin ARGS, token-env set
# when the variable --bearer-token-env names is non-empty (never the value),
# and copies the query file to $STUB_STATE.flight-query.ID. STUB_FLIGHT picks
# the out file (schema metricsbench-flight-sql/1): ok (the default) rows 16;
# timeout, cut in decode; error:CODE, that grpc_code in do_get; gfi-error,
# Unavailable in get_flight_info with no DoGet sent; admission,
# ResourceExhausted in do_get; decode-error, no code in decode; exit2 exits 2
# and writes nothing; noout exits 0 and writes nothing. When a DoGet was sent
# and the mode is not admission, or always with STUB_FLIGHT_LINE=always, it
# appends "ID OUTCOME" to $STUB_STATE.flight-ids for the docker stub's
# figures lines. Every call creates $STUB_STATE.flight-ran.
# STUB_FLIGHT_FIRST=MODE gives the case's first call MODE (marked by
# $STUB_STATE.flight-first) and every later call STUB_FLIGHT's mode, ok by
# default.
cat >"${RK_BIN}/metricsbench_flight_sql" <<'STUB'
#!/usr/bin/env bash
printf 'flight-bin %s\n' "$*" >>"${STUB_LOG}"
out=""
qid=""
envname=""
qfile=""
while [ $# -gt 0 ]; do
  case "$1" in
    --out) out="$2"; shift 2 ;;
    --query-id) qid="$2"; shift 2 ;;
    --query-file) qfile="$2"; shift 2 ;;
    --bearer-token-env) envname="$2"; shift 2 ;;
    *) shift ;;
  esac
done
if [ -n "$envname" ] && [ -n "${!envname:-}" ]; then printf 'token-env set\n' >>"${STUB_LOG}"; fi
[ -z "$qfile" ] || cp "$qfile" "${STUB_STATE}.flight-query.${qid}"
: >"${STUB_STATE}.flight-ran"
mode="${STUB_FLIGHT:-ok}"
if [ -n "${STUB_FLIGHT_FIRST:-}" ] && [ ! -f "${STUB_STATE}.flight-first" ]; then
  : >"${STUB_STATE}.flight-first"
  mode="${STUB_FLIGHT_FIRST}"
fi
if [ "$mode" = exit2 ]; then
  echo "error: unexpected argument '--stub'" >&2
  exit 2
fi
[ "$mode" != noout ] || exit 0
python3 -I - "$out" "$qid" "$mode" "${STUB_STATE}.flight-ids" "${STUB_FLIGHT_LINE:-}" <<'PY' || exit 70
import json, sys
out, qid, mode, ids, line = sys.argv[1:6]
doc = {"schema": "metricsbench-flight-sql/1", "query_id": qid, "outcome": "error", "phase": "do_get",
       "do_get_sent": True, "grpc_code": None, "message": None, "rows": None, "batches": None,
       "endpoints": 1, "client_elapsed_ms": 12.5}
figures = "error"
if mode == "ok":
    doc.update(outcome="ok", phase="done", rows=16, batches=2)
    figures = "ok"
elif mode == "timeout":
    doc.update(outcome="timeout", phase="decode", message="the client's 90 s limit passed")
    figures = "dropped"
elif mode.startswith("error:"):
    doc.update(grpc_code=mode[len("error:"):], message="status: " + mode[len("error:"):])
elif mode == "gfi-error":
    doc.update(phase="get_flight_info", do_get_sent=False, grpc_code="Unavailable", message="connection refused",
               endpoints=None)
elif mode == "admission":
    doc.update(grpc_code="ResourceExhausted", message="query admission: too many queries in flight")
elif mode == "decode-error":
    doc.update(phase="decode", message="decoding a record batch failed")
else:
    sys.exit(2)
with open(out, "w") as f:
    json.dump(doc, f)
if line == "always" or (doc["do_get_sent"] and mode != "admission"):
    with open(ids, "a") as f:
        f.write(f"{qid} {figures}\n")
PY
STUB

# python3 in RK_DROP_DIR: rkpy record for statement STUB_RK_DROP_IDX records
# the statement before it instead, so the results hold one id twice, one id
# never, and as many records as statements.
cat >"${RK_DROP_DIR}/python3" <<STUB
#!/usr/bin/env bash
if [ "\${4:-}" = record ] && [ "\${7:-}" = "\${STUB_RK_DROP_IDX:-}" ]; then
  set -- "\${@:1:6}" "\$((\$7 - 1))" "\${@:8}"
fi
exec "$(command -v python3)" "\$@"
STUB

# python3 in RK_SHIM_DIR, on PATH when any of its variables is set. After
# the real rkpy record of statement STUB_RK_SIDECAR_IDX, STUB_RK_SIDECAR=dup
# writes that statement's sidecar line a second time, drop removes it, and
# ghost appends a line with id ghost. STUB_RK_STAMP_FAIL=KEY makes mbpylib's
# setstdin for KEY exit 1 without writing. STUB_RK_SAVE_SUMMARY=FILE copies
# what rkpy results-check prints to FILE.
RK_SHIM_DIR="${TMP}/rk-shim"
mkdir -p "${RK_SHIM_DIR}"
{
  printf '#!/usr/bin/env bash\nreal=%q\n' "$(command -v python3)"
  cat <<'STUB'
op="${4:-}"
if [ "$op" = setstdin ] && [ -n "${STUB_RK_STAMP_FAIL:-}" ] && [ "${6:-}" = "${STUB_RK_STAMP_FAIL}" ]; then
  echo "stub python3: setstdin ${6} refused" >&2
  exit 1
fi
if [ "$op" = results-check ] && [ -n "${STUB_RK_SAVE_SUMMARY:-}" ]; then
  rc=0
  "$real" "$@" >"${STUB_RK_SAVE_SUMMARY}" || rc=$?
  cat "${STUB_RK_SAVE_SUMMARY}"
  exit "$rc"
fi
if [ "$op" = record ] && [ -n "${STUB_RK_SIDECAR:-}" ] && [ "${7:-}" = "${STUB_RK_SIDECAR_IDX:-}" ]; then
  rc=0
  "$real" "$@" || rc=$?
  [ "$rc" -eq 0 ] || exit "$rc"
  # $17 is record's sidecar argument.
  "$real" -I -c '
import json, sys
path, mode = sys.argv[1], sys.argv[2]
with open(path) as f:
    lines = f.read().splitlines(keepends=True)
if mode == "dup":
    lines.append(lines[-1])
elif mode == "drop":
    lines.pop()
elif mode == "ghost":
    lines.append(json.dumps({"id": "ghost", "query_id": None, "source": "response", "timings": None,
                             "record": None, "query_id_header": None}, sort_keys=True) + "\n")
else:
    sys.exit(2)
with open(path, "w") as f:
    f.writelines(lines)' "${17}" "${STUB_RK_SIDECAR}" || exit 1
  exit 0
fi
exec "$real" "$@"
STUB
} >"${RK_SHIM_DIR}/python3"
chmod +x "${RK_BIN}/docker" "${RK_BIN}/curl" "${RK_BIN}/openssl" "${RK_BIN}/metricsbench_flight_sql" \
  "${RK_DROP_DIR}/python3" "${RK_SHIM_DIR}/python3"

# The kept run's output: stamps.json (profile ci, ANCHOR, bucket
# mbt-ravel) and readback-l1.json with two one-day windows per probe key,
# sample_count 20 and histogram_sample_count 10, so five per window match.
RK_SRC="${TMP}/rk-source"
mkdir -p "${RK_SRC}" "${TMP}/rk-statements"
python3 -I - "${RK_SRC}" "${ANCHOR}" <<'PY'
import json, os, sys
d, anchor = sys.argv[1], int(sys.argv[2])
with open(os.path.join(d, "stamps.json"), "w") as f:
    json.dump({"profile": "ci", "anchor_ms": anchor, "ravel_only": {"store": {"bucket": "mbt-ravel"}}}, f)
day = 86_400_000
calls = [{"window": {"end_ms": anchor + 3 * day, "range_ms": day}}, {"window": {"end_ms": anchor + 4 * day, "range_ms": day}}]
stats = {k: {"stats": "per_call", "calls": calls} for k in ("samples.0", "samples.1", "histogram_samples")}
with open(os.path.join(d, "readback-l1.json"), "w") as f:
    json.dump({"readback": {"sample_count": 20, "histogram_sample_count": 10, "query_stats": stats}}, f)
PY
cat >"${TMP}/rk-statements/history-probes.json" <<'JSON'
{"probes": {
  "samples.0": {"selector": "{__name__=\"g\",instance=\"i0\"}", "sums_into": "sample_count"},
  "samples.1": {"selector": "{__name__=\"g\",instance=\"i40\"}", "sums_into": "sample_count"},
  "histogram_samples": {"selector": "{__name__=\"h\",instance=\"i0\"}", "sums_into": "histogram_sample_count"}},
 "series_listing_metrics": ["g", "h"]}
JSON
RK_T_LISTING="${TMP}/rk-t-listing.json"
cat >"${RK_T_LISTING}" <<JSON
{"Contents": [
  {"Key": "sys/tenancy", "Size": 40, "ETag": "\"st\""},
  {"Key": "sys/gc", "Size": 30, "ETag": "\"sg\""},
  {"Key": "sys/qualification", "Size": 60, "ETag": "\"sq\""},
  {"Key": "${RK_TH}/catalog/metrics/HEAD", "Size": 300, "ETag": "\"h1\""},
  {"Key": "${RK_TH}/catalog/metrics/snap/488890.aaaa.csnap", "Size": 900, "ETag": "\"s1\""},
  {"Key": "${RK_TH}/m/c/0/488890/w.1.1.cmt", "Size": 80, "ETag": "\"c1\""},
  {"Key": "${RK_TH}/m/l0/0/w.1.1.bbbb.rseg", "Size": 4000, "ETag": "\"l0\""},
  {"Key": "${RK_TH}/m/l1/0/488890/cccc.0000.dddd.rseg", "Size": 9000, "ETag": "\"l1\""}]}
JSON

# rk_list_file NAME JSON-LISTS: a statement file for bucket mbt-ravel.
rk_list_file() {
  printf '{"bucket": "mbt-ravel", "description": "test %s", "lists": %s}\n' "$1" "$2" \
    >"${TMP}/rk-statements/$1.json"
}
rk_list_file single '[{"label": "one", "shape": "single", "statements": [
  {"id": "rate", "kind": "promql-range", "query": "sum(rate(m[5m]))", "range_ms": 1800000, "step_ms": 15000},
  {"id": "count-instant", "kind": "promql-instant", "query": "count_over_time(m[5m])"},
  {"id": "series", "kind": "promql-series", "query": "{__name__=\"m\"}", "range_ms": 3600000, "scrape_metrics": true},
  {"id": "pairs-sql", "kind": "sql-http", "query": "SELECT 1 FROM samples WHERE ts >= TIMESTAMP '\''{{START}}'\'' AND ts < TIMESTAMP '\''{{END}}'\''", "range_ms": 1800000},
  {"id": "pairs-flight", "kind": "flight-sql", "query": "SELECT 1"}]}]'

# rk_case NAME [ARGS...]: run.sh --readback-kept against the stubs, with
# TMPDIR a per-case directory so the fanout TLS directory can be looked for.
# --bin-dir is RK_BIN, for the Flight SQL stub; a --bin-dir in ARGS wins.
rk_case() {
  local name="$1"
  shift
  OUT="${TMP}/${name}/out"
  LOG="${TMP}/${name}/calls.log"
  ERR="${TMP}/${name}/stderr.log"
  RK_TMPDIR="${TMP}/${name}/tmpdir"
  mkdir -p "${TMP}/${name}" "${RK_TMPDIR}"
  : >"${LOG}"
  rc=0
  local run_path="${RK_BIN}:${BIN}:${PATH}"
  [ -z "${STUB_RK_DROP_IDX:-}" ] || run_path="${RK_DROP_DIR}:${run_path}"
  [ -z "${STUB_RK_SIDECAR:-}${STUB_RK_STAMP_FAIL:-}${STUB_RK_SAVE_SUMMARY:-}" ] || run_path="${RK_SHIM_DIR}:${run_path}"
  PATH="${run_path}" TMPDIR="${RK_TMPDIR}" \
    STUB_LOG="${LOG}" STUB_STATE="${TMP}/${name}/state" STUB_REAL_UNAME="${REAL_UNAME}" STUB_REAL_DATE="${REAL_DATE}" \
    STUB_RK_T_LISTING="${RK_T_LISTING}" \
    METRICSBENCH_SAMPLE_INTERVAL=0.1 \
    METRICSBENCH_READY_TRIES=3 METRICSBENCH_READY_INTERVAL=0 \
    METRICSBENCH_IMDS="http://imds.invalid" METRICSBENCH_SLEEP="${BIN}/stubsleep" \
    bash "${SCRIPT}" --readback-kept --ravel-image "${IMAGE}" --ravel-source-commit "${COMMIT}" \
    --out-dir "${OUT}" --real-s3-bucket-prefix mbt --real-s3-region eu-west-1 \
    --readback-source "${RK_SRC}" --bin-dir "${RK_BIN}" "$@" 2>"${ERR}" >/dev/null || rc=$?
}

# rk_expect_refused NAME RC: refused with RC before any compose command,
# HTTP request or Flight SQL call.
rk_expect_refused() {
  expect_rc "$1" "$2"
  if grep -E '^(docker-compose-|curl |flight-bin )' "${LOG}" >/dev/null; then
    fail "$1: something started: $(grep -E '^(docker-compose-|curl |flight-bin )' "${LOG}")"
  else
    pass "$1: nothing started"
  fi
}

# rk_assert LABEL [ARGS...] <<'PY': the script on stdin, after RK_PRELUDE,
# run against the last case's OUT and LOG; ARGS reach it as ARGS. Its
# stderr is quoted on failure.
RK_PRELUDE="${TMP}/rk-prelude.py"
cat >"${RK_PRELUDE}" <<'PY'
import hashlib, json, os, re, sys
out, log = sys.argv[1], sys.argv[2]
ARGS = sys.argv[3:]
SEED = "0123456789abcdef0123456789abcdef"
def j(name):
    with open(os.path.join(out, name)) as f:
        return json.load(f)
def jl(name):
    with open(os.path.join(out, name)) as f:
        return [json.loads(l) for l in f if l.strip()]
def recs(label):
    return {r["id"]: r for r in jl(label + ".results.jsonl")}
def side(label):
    return jl(label + ".diagnostics.jsonl")
def stamped(label):
    return j("stamps.json")["readback_kept"]["lists"][label]["results"]["records"]
def lines():
    with open(log) as f:
        return f.read().splitlines()
def derive(seed, label, sid):
    return hashlib.sha256("\n".join(["ravel-metricsbench-query-id/1", seed, label, sid]).encode()).hexdigest()[:32]
def between(prefix, word):
    # The lines equal to word between the first and the last line starting with prefix.
    ls = lines()
    at = [i for i, l in enumerate(ls) if l.startswith(prefix)]
    return sum(1 for l in ls[at[0]:at[-1] + 1] if l == word) if at else None
def after_flight():
    # The figures reads and waits after the one flight-bin call, up to the
    # next statement's curl: (compose logs calls, stubsleep 1 lines).
    ls = lines()
    at = [i for i, l in enumerate(ls) if l.startswith("flight-bin ")]
    assert len(at) == 1, at
    rest = []
    for l in ls[at[0] + 1:]:
        if l.startswith("curl"):
            break
        rest.append(l)
    return sum(1 for l in rest if l.startswith("docker-compose-logs ")), sum(1 for l in rest if l == "stubsleep 1")
PY
rk_assert() {
  local label="$1"
  shift
  { cat "${RK_PRELUDE}"; cat; } >"${TMP}/rk-assert.py"
  if python3 -I "${TMP}/rk-assert.py" "${OUT}" "${LOG}" "$@" 2>"${TMP}/rk-assert.err"; then
    pass "${label}"
  else
    fail "${label}: $(tail -n 3 "${TMP}/rk-assert.err")"
  fi
}
RK_SEED="0123456789abcdef0123456789abcdef"

# --- readback_kept: the Flight SQL step (#4820) ------------------------------
#
# The figures line the docker stub prints, as RKPY should parse it.
RK_FLIGHT_SLICES='[{"slice":0,"rows":10,"decoded_bytes":4096,"attempts":1,"outcome":"ok"},{"slice":1,"rows":6,"decoded_bytes":2048,"attempts":2,"outcome":"ok"}]'
RK_FLIGHT_OPERATORS='[{"position":0,"name":"ProjectionExec","output_rows":16,"compute_ns":1200},{"position":1,"name":"AggregateExec","output_rows":16,"compute_ns":53000},{"position":2,"name":"RavelScanExec","output_rows":16,"compute_ns":910000}]'
rk_list_file flight '[{"label": "fl", "shape": "single", "statements": [
  {"id": "f-range", "kind": "flight-sql", "query": "SELECT count(*) FROM samples WHERE ts >= TIMESTAMP '\''{{START}}'\'' AND ts < TIMESTAMP '\''{{END}}'\''", "range_ms": 1800000, "client_timeout_s": 90},
  {"id": "f-plain", "kind": "flight-sql", "query": "SELECT 2"}]}]'
# One flight-sql statement, then an instant one whose curl ends its figures reads.
rk_list_file flight-tail '[{"label": "ft", "shape": "single", "statements": [
  {"id": "f-one", "kind": "flight-sql", "query": "SELECT 3"},
  {"id": "tail", "kind": "promql-instant", "query": "up"}]}]'
RK_FLIGHT="${TMP}/rk-statements/flight.json"
RK_FLIGHT_TAIL="${TMP}/rk-statements/flight-tail.json"

# readback_kept_flight_sql_step: each flight-sql statement through the bin
# with its id and window, its figures line read from the server's log by id.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" rk_case readback_kept_flight_sql_step --statements "${RK_FLIGHT}"
expect_rc readback_kept_flight_sql_step 0
rk_assert "readback_kept_flight_sql_step: the bin's exact argv, the window on f-range alone" "${RK_BIN}" <<'PY'
import datetime
lst = j("readback-kept.plan.json")["lists"][0]
base = lst["base_ms"]
def secs(ms):
    return f"{ms // 1000}.{ms % 1000:03d}"
calls = [l.split(" ")[1:] for l in lines() if l.startswith("flight-bin ")]
assert len(calls) == 2, calls
for argv, sid, idx, timeout, window in ((calls[0], "f-range", 0, "90", ["--start", secs(base - 1800000), "--end", secs(base)]),
                                        (calls[1], "f-plain", 1, "120", [])):
    want = ["--endpoint", "http://127.0.0.1:4317", "--bearer-token-env", "METRICSBENCH_RAVEL_TOKEN",
            "--query-file", argv[5], "--query-id", derive(SEED, "fl", sid), "--timeout-secs", timeout] + window + \
        ["--out", argv[-1]]
    assert argv == want, (argv, want)
    assert argv[5].endswith(f"/requests-fl/{idx}.sql"), argv[5]
    assert os.path.realpath(argv[-1]) == os.path.realpath(os.path.join(out, "bodies", "fl", sid + ".json")), argv[-1]
PY
rk_assert "readback_kept_flight_sql_step: the query file holds the plan's SQL, START and END templated as for sql-http" "${TMP}/readback_kept_flight_sql_step/state" <<'PY'
import datetime
lst = j("readback-kept.plan.json")["lists"][0]
base = lst["base_ms"]
def ts(ms):
    return datetime.datetime.fromtimestamp(ms // 1000, tz=datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S") + f".{ms % 1000:03d}"
def secs(ms):
    return f"{ms // 1000}.{ms % 1000:03d}"
text = f"SELECT count(*) FROM samples WHERE ts >= TIMESTAMP '{ts(base - 1800000)}' AND ts < TIMESTAMP '{ts(base)}'"
reqs = [st["request"] for st in lst["statements"]]
assert reqs == [{"method": "FLIGHT", "sql": text, "start": secs(base - 1800000), "end": secs(base)},
                {"method": "FLIGHT", "sql": "SELECT 2", "start": None, "end": None}], reqs
for sid, want in (("f-range", text), ("f-plain", "SELECT 2")):
    with open(f"{ARGS[0]}.flight-query.{derive(SEED, 'fl', sid)}") as f:
        got = f.read()
    assert got == want, (sid, got)
PY
if [ "$(grep -cx 'token-env set' "${LOG}")" -eq 2 ]; then
  pass "readback_kept_flight_sql_step: the token variable set for both calls"
else
  fail "readback_kept_flight_sql_step: $(grep -cx 'token-env set' "${LOG}") token-env set lines, want 2"
fi
expect_no_log "readback_kept_flight_sql_step: the token on no command line" "metricsbench-token"
expect_no_log "readback_kept_flight_sql_step: no flight-sql statement sent over HTTP" "/api/v1/sql"
rk_assert "readback_kept_flight_sql_step: both records ok, rows 16, figures-line, equal, the figures parsed by id" "${RK_FLIGHT_SLICES}" "${RK_FLIGHT_OPERATORS}" <<'PY'
r, st = recs("fl"), stamped("fl")
assert list(r) == ["f-range", "f-plain"], list(r)
for sid in r:
    qid = derive(SEED, "fl", sid)
    x = r[sid]
    with open(os.path.join(out, "bodies", "fl", sid + ".json")) as f:
        flight = json.load(f)
    assert x["class"] == "ok" and x["result_count"] == 16 and x["rows"] == 16, x
    assert x["query_id"] == qid and x["query_id_check"] == "equal" and x["query_id_header"] is None, x
    assert x["diagnostic"]["source"] == "figures-line", x["diagnostic"]
    want = {"query_id": qid, "outcome": "ok", "wall_ms": 42, "slices": json.loads(ARGS[0]), "operators": json.loads(ARGS[1])}
    assert x["flight_figures"] == want, x["flight_figures"]
    assert len(want["slices"]) == 2 and len(want["operators"]) == 3
    assert x["flight"] == flight and flight["query_id"] == qid, x["flight"]
    assert st[sid]["flight_figures"] == want and st[sid]["rows"] == 16 and st[sid]["class"] == "ok", st[sid]
    assert st[sid]["diagnostic"]["source"] == "figures-line", st[sid]
res = j("stamps.json")["readback_kept"]["lists"]["fl"]["results"]
assert res["classes"] == {"ok": 2}, res["classes"]
assert res["diagnostics"] == {"by_source": {"figures-line": 2}, "by_query_id_check": {"equal": 2}}, res["diagnostics"]
PY
rk_assert "readback_kept_flight_sql_step: one sidecar line per statement, the stripped line, the out file and the figures" "${RK_FLIGHT_SLICES}" "${RK_FLIGHT_OPERATORS}" <<'PY'
s = side("fl")
assert [x["id"] for x in s] == ["f-range", "f-plain"], s
r = recs("fl")
for x in s:
    qid = derive(SEED, "fl", x["id"])
    assert sorted(x) == ["figures", "figures_line", "flight", "id", "query_id", "source"], sorted(x)
    assert x["query_id"] == qid and x["source"] == "figures-line" and x["flight"] == r[x["id"]]["flight"], x
    assert x["figures"] == r[x["id"]]["flight_figures"], x
    assert "\x1b" not in x["figures_line"], x["figures_line"]
    assert x["figures_line"].endswith(f"flight sql statement figures query_id={qid} outcome=ok wall_ms=42 slices={ARGS[0]} "
                                      f"operators={ARGS[1]}"), x["figures_line"]
d = j("stamps.json")["readback_kept"]["diagnostics"]
assert d["verdict"] == "passed" and d["instrumented_records"] == 2 and d["sidecar_lines"] == 2, d
assert d["by_source"] == {"figures-line": 2}, d
assert d["flight_lists"] == {"fl": {"statements": 2, "do_get_sent": 2}}, d["flight_lists"]
assert j("stamps.json")["readback_kept"]["query_id"]["kinds"] == ["promql-instant", "promql-range", "flight-sql"]
PY
rk_assert "readback_kept_flight_sql_step: one figures read per statement and no wait beyond the one between them" <<'PY'
ls = lines()
at = [i for i, l in enumerate(ls) if l.startswith("flight-bin ")]
seg = ls[at[0]:at[1]]
assert sum(1 for l in seg if l.startswith("docker-compose-logs ")) == 1, seg
assert sum(1 for l in seg if l == "stubsleep 1") == 1, seg
reads = [l for l in ls[at[1]:] if l.startswith("docker-compose-logs ")]
assert reads and reads[0].startswith("docker-compose-logs --timestamps --no-color --since ") and reads[0].endswith(" ravel-server"), reads
PY
rk_assert "readback_kept_flight_sql_step: the overlay is ravel.yml's command item for item, --mode query, the listener appended, 4317 published" "${HERE}/../ravel.yml" <<'PY'
text = open(ARGS[0]).read().splitlines()
at = text.index("  ravel-server:")
at = next(i for i in range(at + 1, len(text)) if text[i].rstrip() == "    command:")
items = []
for line in text[at + 1:]:
    if not line.strip() or line.strip().startswith("#"):
        continue
    if not line.startswith("      - "):
        break
    items.append(line[len("      - "):].strip('"'))
want = ["query" if i > 0 and items[i - 1] == "--mode" else v for i, v in enumerate(items)] + ["--listen-grpc", "0.0.0.0:4317"]
svc = j("fl.overlay.yml")["services"]["ravel-server"]
cmd = svc["command"]
assert cmd == want and "--listen-grpc" not in items, cmd
assert svc["ports"] == ["127.0.0.1:4317:4317"], svc
assert cmd.count("--audit-mode") == 1 and cmd[cmd.index("--audit-mode") + 1] == "off", cmd
PY
rk_assert "readback_kept_flight_sql_step: the bin stamped with its sha256, the endpoint and the audit mode" "${RK_BIN}/metricsbench_flight_sql" <<'PY'
f = j("stamps.json")["readback_kept"]["flight_sql"]
assert sorted(f) == ["audit_mode", "bin", "endpoint", "sha256"], f
assert os.path.realpath(f["bin"]) == os.path.realpath(ARGS[0]), f
assert f["sha256"] == hashlib.sha256(open(ARGS[0], "rb").read()).hexdigest(), f
assert f["endpoint"] == "http://127.0.0.1:4317" and f["audit_mode"] == "off", f
assert j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("unchanged")
PY

# readback_kept_flight_sql_figures_missing: no figures line for a statement
# that drained a stream, two, or one that does not parse, each fails step
# diagnostics at the end.
for rk_how in none twice garbled decode-error; do
  rk_name="readback_kept_flight_sql_figures_missing_${rk_how//-/_}"
  case "$rk_how" in
    decode-error) rk_want=missing; rk_reads=10; rk_flight=decode-error; rk_figures=none ;;
    none) rk_want=missing; rk_reads=10; rk_flight=ok; rk_figures=none ;;
    twice) rk_want=duplicated; rk_reads=1; rk_flight=ok; rk_figures=twice ;;
    garbled) rk_want=malformed; rk_reads=1; rk_flight=ok; rk_figures=garbled ;;
  esac
  METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_FLIGHT="${rk_flight}" STUB_RK_FIGURES="${rk_figures}" \
    rk_case "${rk_name}" --statements "${RK_FLIGHT_TAIL}"
  expect_rc "${rk_name}" 70
  expect_err "${rk_name}: stderr names step diagnostics and ft/f-one" "step diagnostics failed: failed: 1 flight-sql statements with no single parsable figures line"
  expect_err "${rk_name}: stderr names the statement" "ft/f-one"
  rk_assert "${rk_name}: source ${rk_want}, ${rk_reads} figures reads, $((rk_reads - 1)) waits between them, failed_step diagnostics, the bucket unchanged" \
    "${rk_want}" "${rk_reads}" <<'PY'
x = recs("ft")["f-one"]
assert x["diagnostic"]["source"] == ARGS[0], x["diagnostic"]
assert x["flight_figures"] is None and x["query_id_check"] is None and x["query_id"] == derive(SEED, "ft", "f-one"), x
reads, sleeps = after_flight()
# One more wait: the one before the tail statement.
assert (reads, sleeps) == (int(ARGS[1]), int(ARGS[1])), (reads, sleeps)
st = j("stamps.json")
assert st["failed_step"] == "diagnostics" and st["exit_code"] == 70, (st["failed_step"], st["exit_code"])
d = st["readback_kept"]["diagnostics"]
assert d["flight"] == {"ft/f-one": ARGS[0]} and d["verdict"].startswith("failed: 1 flight-sql"), d
assert st["readback_kept"]["readonly"]["verdict"].startswith("unchanged"), st["readback_kept"]["readonly"]
s = [l for l in side("ft") if l["id"] == "f-one"]
assert len(s) == 1 and s[0]["source"] == ARGS[0] and s[0]["figures"] is None, s
assert (s[0]["figures_line"] is not None) == (ARGS[0] == "malformed"), s
PY
done

# readback_kept_flight_sql_outcomes: each out file's class, and whether a
# figures line is expected after it.
for rk_how in timeout error:DeadlineExceeded error:FailedPrecondition admission admission-always; do
  rk_name="readback_kept_flight_sql_outcome_${rk_how//[:-]/_}"
  rk_line=""
  case "$rk_how" in
    timeout) rk_flight=timeout; rk_want="timeout client figures-line 1" ;;
    error:DeadlineExceeded) rk_flight="$rk_how"; rk_want="timeout server figures-line 1" ;;
    error:FailedPrecondition) rk_flight="$rk_how"; rk_want="refused - figures-line 1" ;;
    admission) rk_flight=admission; rk_want="refused - not-applicable 10" ;;
    admission-always) rk_flight=admission; rk_line=always; rk_want="refused - figures-line 1" ;;
  esac
  METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_FLIGHT="${rk_flight}" STUB_FLIGHT_LINE="${rk_line}" \
    rk_case "${rk_name}" --statements "${RK_FLIGHT_TAIL}"
  expect_rc "${rk_name}" 0
  # shellcheck disable=SC2086 # four words
  rk_assert "${rk_name}: class, timeout_by, source and figures reads ${rk_want}" ${rk_want} <<'PY'
cls, by, source, n = ARGS[0], None if ARGS[1] == "-" else ARGS[1], ARGS[2], int(ARGS[3])
x = recs("ft")["f-one"]
assert x["class"] == cls and x["timeout_by"] == by, x
assert x["diagnostic"]["source"] == source, x["diagnostic"]
assert x["query_id_check"] == ("equal" if source == "figures-line" else None), x
assert (x["flight_figures"] is not None) == (source == "figures-line"), x
assert x["error"] == x["flight"]["message"], x
reads, sleeps = after_flight()
assert (reads, sleeps) == (n, n), (reads, sleeps)
d = j("stamps.json")["readback_kept"]["diagnostics"]
assert d["verdict"] == "passed" and d["flight"] == {}, d
assert d["flight_lists"] == {"ft": {"statements": 1, "do_get_sent": 1}}, d["flight_lists"]
PY
done
# readback_kept_flight_sql_outcome_gfi_error: a GetFlightInfo error on the
# list's one flight-sql statement leaves no statement of it that sent a DoGet,
# which fails step diagnostics at the end.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_FLIGHT=gfi-error \
  rk_case readback_kept_flight_sql_outcome_gfi_error --statements "${RK_FLIGHT_TAIL}"
expect_rc readback_kept_flight_sql_outcome_gfi_error 70
expect_err "readback_kept_flight_sql_outcome_gfi_error: stderr names step diagnostics and the list" \
  "step diagnostics failed: failed: 1 lists whose flight-sql statements all ended before a DoGet (ft: 1 statements, 0 sent a DoGet)"
rk_assert "readback_kept_flight_sql_outcome_gfi_error: class error, source not-applicable, one read and no wait, failed_step diagnostics, flight_lists ft 1 of 0" <<'PY'
x = recs("ft")["f-one"]
assert x["class"] == "error" and x["timeout_by"] is None, x
assert x["diagnostic"]["source"] == "not-applicable", x["diagnostic"]
assert x["query_id_check"] is None and x["flight_figures"] is None, x
assert x["error"] == x["flight"]["message"] and x["flight"]["do_get_sent"] is False, x
reads, sleeps = after_flight()
assert (reads, sleeps) == (1, 1), (reads, sleeps)
st = j("stamps.json")
assert st["failed_step"] == "diagnostics" and st["exit_code"] == 70, (st["failed_step"], st["exit_code"])
d = st["readback_kept"]["diagnostics"]
assert d["flight"] == {} and d["flight_lists"] == {"ft": {"statements": 1, "do_get_sent": 0}}, d
assert d["verdict"] == "failed: 1 lists whose flight-sql statements all ended before a DoGet " \
    "(ft: 1 statements, 0 sent a DoGet); first: ft", d["verdict"]
assert st["readback_kept"]["readonly"]["verdict"].startswith("unchanged"), st["readback_kept"]["readonly"]
PY

# readback_kept_flight_sql_list_no_doget, _list_one_early: the list rule
# counts the statements that sent a DoGet; a list where none did fails step
# diagnostics, one where any did passes.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_FLIGHT=gfi-error \
  rk_case readback_kept_flight_sql_list_no_doget --statements "${RK_FLIGHT}"
expect_rc readback_kept_flight_sql_list_no_doget 70
expect_err "readback_kept_flight_sql_list_no_doget: stderr names the list and its counts" "fl: 2 statements, 0 sent a DoGet"
rk_assert "readback_kept_flight_sql_list_no_doget: failed_step diagnostics, flight_lists fl 2 of 0, both not-applicable, the bucket unchanged" <<'PY'
r = recs("fl")
assert [(sid, x["class"], x["diagnostic"]["source"]) for sid, x in r.items()] == \
    [("f-range", "error", "not-applicable"), ("f-plain", "error", "not-applicable")], r
st = j("stamps.json")
assert st["failed_step"] == "diagnostics" and st["exit_code"] == 70, (st["failed_step"], st["exit_code"])
d = st["readback_kept"]["diagnostics"]
assert d["flight_lists"] == {"fl": {"statements": 2, "do_get_sent": 0}}, d
assert d["flight"] == {} and d["verdict"] == "failed: 1 lists whose flight-sql statements all ended before a " \
    "DoGet (fl: 2 statements, 0 sent a DoGet); first: fl", d["verdict"]
assert "readonly-after" in st["steps_completed"], st["steps_completed"]
assert st["readback_kept"]["readonly"]["verdict"].startswith("unchanged"), st["readback_kept"]["readonly"]
PY
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_FLIGHT_FIRST=gfi-error \
  rk_case readback_kept_flight_sql_list_one_early --statements "${RK_FLIGHT}"
expect_rc readback_kept_flight_sql_list_one_early 0
rk_assert "readback_kept_flight_sql_list_one_early: f-range ended before a DoGet, f-plain sent one, flight_lists fl 2 of 1, passed" <<'PY'
r = recs("fl")
assert [(sid, x["class"], x["flight"]["do_get_sent"], x["diagnostic"]["source"]) for sid, x in r.items()] == \
    [("f-range", "error", False, "not-applicable"), ("f-plain", "ok", True, "figures-line")], r
st = j("stamps.json")
assert st.get("failed_step") is None, st.get("failed_step")
d = st["readback_kept"]["diagnostics"]
assert d["verdict"] == "passed" and d["flight_lists"] == {"fl": {"statements": 2, "do_get_sent": 1}}, d
PY

# readback_kept_flight_sql_list_not_run: a droppable list holding a
# flight-sql statement recorded not run has no flight_lists entry.
printf '%s\n' '{"bucket": "mbt-ravel", "time_limit_s": 60, "lists": [
  {"label": "first", "shape": "single", "statements": [{"id": "f-first", "kind": "flight-sql", "query": "SELECT 6"}]},
  {"label": "later", "shape": "single", "droppable": true, "statements": [
    {"id": "f-late", "kind": "flight-sql", "query": "SELECT 7"},
    {"id": "q1", "kind": "promql-instant", "query": "count_over_time(m[5m])"}]}]}' \
  >"${TMP}/rk-statements/flight-droppable.json"
STUB_CLOCK=1000000 STUB_RK_CLOCK_AFTER_UP=1000061 \
  rk_case readback_kept_flight_sql_list_not_run --statements "${TMP}/rk-statements/flight-droppable.json"
expect_rc readback_kept_flight_sql_list_not_run 0
rk_assert "readback_kept_flight_sql_list_not_run: later recorded not run, flight_lists names first alone, passed" <<'PY'
assert [(sid, x["class"]) for sid, x in recs("later").items()] == [("f-late", "not-run"), ("q1", "not-run")], recs("later")
assert sum(1 for l in lines() if l.startswith("flight-bin ")) == 1, lines()
d = j("stamps.json")["readback_kept"]["diagnostics"]
assert d["verdict"] == "passed" and d["flight_lists"] == {"first": {"statements": 1, "do_get_sent": 1}}, d
PY
STUB_FLIGHT=gfi-error STUB_FLIGHT_LINE=always rk_case readback_kept_flight_sql_outcome_gfi_error_line --statements "${RK_FLIGHT_TAIL}"
expect_rc readback_kept_flight_sql_outcome_gfi_error_line 70
rk_assert "readback_kept_flight_sql_outcome_gfi_error_line: a line after a GetFlightInfo refusal is unexpected, failed_step diagnostics" <<'PY'
x = recs("ft")["f-one"]
assert x["class"] == "error" and x["diagnostic"]["source"] == "unexpected", x
st = j("stamps.json")
assert st["failed_step"] == "diagnostics" and st["readback_kept"]["diagnostics"]["flight"] == {"ft/f-one": "unexpected"}, st
PY

# readback_kept_flight_sql_refusals: what stops a flight-sql list before it
# starts, and a bin that exits outside its contract.
mkdir -p "${TMP}/rk-empty-bin"
rk_case readback_kept_flight_sql_no_bin --statements "${RK_FLIGHT}" --bin-dir "${TMP}/rk-empty-bin"
rk_expect_refused readback_kept_flight_sql_no_bin 65
expect_err "readback_kept_flight_sql_no_bin: stderr names the bin" "${TMP}/rk-empty-bin/metricsbench_flight_sql"
expect_err "readback_kept_flight_sql_no_bin: stderr names the build line" "cargo build --release --locked -p ravel-bench --features flight-lane --bin metricsbench_flight_sql"
rk_list_file flight-b '[{"label": "fb", "shape": "pair", "image_b": "same", "statements": [
  {"id": "f-b", "kind": "flight-sql", "target": "b", "query": "SELECT 1"}]}]'
rk_case readback_kept_flight_sql_target_b --statements "${TMP}/rk-statements/flight-b.json"
rk_expect_refused readback_kept_flight_sql_target_b 64
expect_err "readback_kept_flight_sql_target_b: stderr names the statement and target a" "(f-b): a flight-sql statement runs against target a"
RAVEL_SERVER_EXTRA_FLAGS="--listen-grpc 0.0.0.0:4317" rk_case readback_kept_flight_sql_listen_grpc --statements "${RK_FLIGHT}"
rk_expect_refused readback_kept_flight_sql_listen_grpc 65
rk_list_file flight-long '[{"label": "fx", "shape": "single", "statements": [
  {"id": "f-long", "kind": "flight-sql", "query": "SELECT 1", "client_timeout_s": 86401}]}]'
rk_case readback_kept_flight_sql_timeout_range --statements "${TMP}/rk-statements/flight-long.json"
rk_expect_refused readback_kept_flight_sql_timeout_range 64
expect_err "readback_kept_flight_sql_timeout_range: stderr names the bound" "(f-long): a flight-sql statement's client_timeout_s is 1 to 86400"
STUB_FLIGHT=exit2 rk_case readback_kept_flight_sql_exit2 --statements "${RK_FLIGHT_TAIL}"
expect_rc readback_kept_flight_sql_exit2 70
expect_err "readback_kept_flight_sql_exit2: stderr names the step, the exit and the log" "step statements-ft failed: the Flight SQL client exited 2 for f-one; see"
expect_err "readback_kept_flight_sql_exit2: stderr names the log" "bodies/ft/f-one.flight.log"
rk_assert "readback_kept_flight_sql_exit2: failed_step statements-ft, the tail not sent, the after-check ran" <<'PY'
st = j("stamps.json")
assert st["failed_step"] == "statements-ft" and st["exit_code"] == 70, (st["failed_step"], st["exit_code"])
assert "readonly-after" in st["steps_completed"], st["steps_completed"]
assert st["readback_kept"]["readonly"]["verdict"].startswith("unchanged"), st["readback_kept"]["readonly"]
assert not any(l.startswith("curl-qid ") for l in lines()), lines()
with open(os.path.join(out, "bodies", "ft", "f-one.flight.log")) as f:
    assert "unexpected argument" in f.read()
PY
rk_list_file no-flight '[{"label": "one", "shape": "single", "statements": [
  {"id": "count-instant", "kind": "promql-instant", "query": "count_over_time(m[5m])"},
  {"id": "pairs-sql", "kind": "sql-http", "query": "SELECT 1"}]}]'
rk_case readback_kept_flight_sql_none_no_bin --statements "${TMP}/rk-statements/no-flight.json" --bin-dir "${TMP}/rk-empty-bin"
expect_rc readback_kept_flight_sql_none_no_bin 0
rk_assert "readback_kept_flight_sql_none_no_bin: a list with no flight-sql statement needs no bin, its overlay unchanged" "${HERE}/../ravel.yml" <<'PY'
text = open(ARGS[0]).read().splitlines()
at = text.index("  ravel-server:")
at = next(i for i in range(at + 1, len(text)) if text[i].rstrip() == "    command:")
items = []
for line in text[at + 1:]:
    if not line.strip() or line.strip().startswith("#"):
        continue
    if not line.startswith("      - "):
        break
    items.append(line[len("      - "):].strip('"'))
want = ["query" if i > 0 and items[i - 1] == "--mode" else v for i, v in enumerate(items)]
svc = j("one.overlay.yml")["services"]["ravel-server"]
assert svc["command"] == want and "ports" not in svc, svc
assert "flight_sql" not in j("stamps.json")["readback_kept"], j("stamps.json")["readback_kept"]
PY

# readback_kept_flight_sql_audit_mode_on, _absent, _twice: run.sh copied with
# the workload it reads from two levels up, its ravel.yml's ravel-server
# command carrying --audit-mode on, no --audit-mode, or the pair twice. SCRIPT
# points at the copy for these three cases only.
RK_SCRIPT_SAVED="${SCRIPT}"
for rk_how in on absent twice; do
  rk_name="readback_kept_flight_sql_audit_mode_${rk_how}"
  rk_copy="${TMP}/${rk_name}"
  mkdir -p "${rk_copy}/deploy" "${rk_copy}/benchmarks"
  cp -R "$(cd "${HERE}/.." && pwd)" "${rk_copy}/deploy/metricsbench"
  cp -R "$(cd "${HERE}/../../../benchmarks/metrics" && pwd)" "${rk_copy}/benchmarks/metrics"
  rk_code=0
  python3 -I - "${rk_copy}/deploy/metricsbench/ravel.yml" "${rk_how}" <<'PY' || rk_code=$?
import sys
p, how = sys.argv[1:3]
with open(p) as f:
    lines = f.read().split("\n")
at = [i for i, l in enumerate(lines) if l == '      - "--audit-mode"']
assert len(at) == 1 and lines[at[0] + 1] == '      - "off"', at
i = at[0]
if how == "on":
    lines[i + 1] = '      - "on"'
elif how == "absent":
    del lines[i:i + 2]
else:
    lines[i + 2:i + 2] = lines[i:i + 2]
with open(p, "w") as f:
    f.write("\n".join(lines))
PY
  [ "${rk_code}" -eq 0 ] || fail "${rk_name}: the copy's ravel.yml could not be edited (exit ${rk_code})"
  SCRIPT="${rk_copy}/deploy/metricsbench/run.sh"
  rk_case "${rk_name}" --statements "${RK_FLIGHT}"
  SCRIPT="${RK_SCRIPT_SAVED}"
  rk_expect_refused "${rk_name}" 65
  expect_err "${rk_name}: stderr names the copy's ravel.yml" \
    "${rk_copy}/deploy/metricsbench/ravel.yml's ravel-server command carries no single --audit-mode off"
  expect_err "${rk_name}: stderr names the audit write" \
    "the query audit record is the one store write the Flight SQL path can make"
done

# readback_kept_flight_sql_recreate_false: a recreate-false list holding a
# flight-sql statement whose chain head holds none would reach a ravel-server
# with no Flight SQL listener; passes 2 onwards of a flight list keep one.
rk_list_file flight-kept '[{"label": "plain", "shape": "single", "statements": [
  {"id": "count-instant", "kind": "promql-instant", "query": "count_over_time(m[5m])"}]},
 {"label": "fl2", "shape": "single", "recreate": false, "statements": [
  {"id": "f-kept", "kind": "flight-sql", "query": "SELECT 1"}]}]'
rk_case readback_kept_flight_sql_recreate_false --statements "${TMP}/rk-statements/flight-kept.json"
rk_expect_refused readback_kept_flight_sql_recreate_false 64
expect_err "readback_kept_flight_sql_recreate_false: stderr names fl2 and plain" \
  "list fl2: recreate false keeps the processes list plain created, and fl2 holds a flight-sql statement while plain holds none"
expect_err "readback_kept_flight_sql_recreate_false: stderr names the listener" \
  "the kept ravel-server has no Flight SQL listener, because the overlay adds it only when a list's processes are created"
rk_list_file flight-passes '[{"label": "fp", "shape": "single", "passes": 2, "statements": [
  {"id": "f-pass", "kind": "flight-sql", "query": "SELECT 4"}]}]'
rk_case readback_kept_flight_sql_recreate_passes --statements "${TMP}/rk-statements/flight-passes.json"
expect_rc readback_kept_flight_sql_recreate_passes 0
rk_assert "readback_kept_flight_sql_recreate_passes: both passes ok and figures-line, the second's overlay not applied" <<'PY'
for label in ("fp-p1", "fp-p2"):
    x = recs(label)["f-pass"]
    assert x["class"] == "ok" and x["diagnostic"]["source"] == "figures-line", (label, x)
assert sum(1 for l in lines() if l.startswith("flight-bin ")) == 2, lines()
ups = [l for l in lines() if l.startswith("docker-compose-up ")]
assert len(ups) == 1 and "--force-recreate" in ups[0], ups
assert os.path.exists(os.path.join(out, "fp-p1.overlay.yml")) and not os.path.exists(os.path.join(out, "fp-p2.overlay.yml"))
lists = j("stamps.json")["readback_kept"]["lists"]
assert lists["fp-p2"]["recreated"] == "no: recreate false keeps the previous list's processes", lists["fp-p2"]
assert j("stamps.json")["readback_kept"]["diagnostics"]["verdict"] == "passed"
PY
rk_list_file flight-then-plain '[{"label": "fa", "shape": "single", "statements": [
  {"id": "f-first", "kind": "flight-sql", "query": "SELECT 5"}]},
 {"label": "pl", "shape": "single", "recreate": false, "statements": [
  {"id": "count-instant", "kind": "promql-instant", "query": "count_over_time(m[5m])"}]}]'
rk_case readback_kept_flight_sql_recreate_after_flight --statements "${TMP}/rk-statements/flight-then-plain.json"
expect_rc readback_kept_flight_sql_recreate_after_flight 0
rk_assert "readback_kept_flight_sql_recreate_after_flight: a recreate-false list with none after a flight list runs on the kept processes" <<'PY'
assert recs("fa")["f-first"]["diagnostic"]["source"] == "figures-line", recs("fa")
assert "count-instant" in recs("pl"), recs("pl")
ups = [l for l in lines() if l.startswith("docker-compose-up ")]
assert len(ups) == 1, ups
assert not os.path.exists(os.path.join(out, "pl.overlay.yml"))
lists = j("stamps.json")["readback_kept"]["lists"]
assert lists["pl"]["recreated"] == "no: recreate false keeps the previous list's processes", lists["pl"]
assert j("stamps.json")["readback_kept"]["diagnostics"]["verdict"] == "passed"
PY
# readback_kept_flight_sql_recreate_two_back, _recreate_head_plain: the
# listener belongs to the list that created the kept processes, the head of
# the recreate-false chain, not to the list just before.
rk_list_file flight-plain-flight '[{"label": "fa", "shape": "single", "statements": [
  {"id": "f-first", "kind": "flight-sql", "query": "SELECT 5"}]},
 {"label": "pl", "shape": "single", "recreate": false, "statements": [
  {"id": "count-instant", "kind": "promql-instant", "query": "count_over_time(m[5m])"}]},
 {"label": "fb", "shape": "single", "recreate": false, "statements": [
  {"id": "f-again", "kind": "flight-sql", "query": "SELECT 8"}]}]'
rk_case readback_kept_flight_sql_recreate_two_back --statements "${TMP}/rk-statements/flight-plain-flight.json"
expect_rc readback_kept_flight_sql_recreate_two_back 0
rk_assert "readback_kept_flight_sql_recreate_two_back: fb runs on fa's processes, one compose up, figures-line, no fb overlay" <<'PY'
assert recs("fb")["f-again"]["class"] == "ok" and recs("fb")["f-again"]["diagnostic"]["source"] == "figures-line", recs("fb")
ups = [l for l in lines() if l.startswith("docker-compose-up ")]
assert len(ups) == 1, ups
assert not os.path.exists(os.path.join(out, "fb.overlay.yml")) and not os.path.exists(os.path.join(out, "pl.overlay.yml"))
lists = j("stamps.json")["readback_kept"]["lists"]
assert lists["fb"]["recreated"] == "no: recreate false keeps the previous list's processes", lists["fb"]
d = j("stamps.json")["readback_kept"]["diagnostics"]
assert d["verdict"] == "passed", d
assert d["flight_lists"] == {"fa": {"statements": 1, "do_get_sent": 1}, "fb": {"statements": 1, "do_get_sent": 1}}, d
PY
rk_list_file flight-head-plain '[{"label": "fa", "shape": "single", "statements": [
  {"id": "f-first", "kind": "flight-sql", "query": "SELECT 5"}]},
 {"label": "pb", "shape": "single", "statements": [
  {"id": "count-instant", "kind": "promql-instant", "query": "count_over_time(m[5m])"}]},
 {"label": "fc", "shape": "single", "recreate": false, "statements": [
  {"id": "f-again", "kind": "flight-sql", "query": "SELECT 8"}]}]'
rk_case readback_kept_flight_sql_recreate_head_plain --statements "${TMP}/rk-statements/flight-head-plain.json"
rk_expect_refused readback_kept_flight_sql_recreate_head_plain 64
expect_err "readback_kept_flight_sql_recreate_head_plain: stderr names fc and pb" \
  "list fc: recreate false keeps the processes list pb created, and fc holds a flight-sql statement while pb holds none: the kept ravel-server has no Flight SQL listener"

# readback_kept_flight_sql_figures_unread: a compose logs read that exits
# non-zero counts as no line; when the last read failed the source is unread
# and step diagnostics fails at the end. A failed read retried after a DoGet
# that then succeeds is read.
for rk_how in gfi ok retried; do
  case "$rk_how" in
    gfi) rk_name=readback_kept_flight_sql_figures_unread_gfi; rk_flight=gfi-error; rk_fail=all; rk_want="70 unread 1 1" ;;
    ok) rk_name=readback_kept_flight_sql_figures_unread_ok; rk_flight=ok; rk_fail=all; rk_want="70 unread 10 1" ;;
    retried) rk_name=readback_kept_flight_sql_figures_read_retried; rk_flight=ok; rk_fail=first; rk_want="0 figures-line 2 0" ;;
  esac
  METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_FLIGHT="${rk_flight}" STUB_RK_LOGS_FAIL="${rk_fail}" \
    rk_case "${rk_name}" --statements "${RK_FLIGHT_TAIL}"
  expect_rc "${rk_name}" "${rk_want%% *}"
  # shellcheck disable=SC2086 # four words
  rk_assert "${rk_name}: exit, source, figures reads and the exit file ${rk_want}" ${rk_want} <<'PY'
code, source, n, last = int(ARGS[0]), ARGS[1], int(ARGS[2]), ARGS[3]
x = recs("ft")["f-one"]
assert x["diagnostic"]["source"] == source, x["diagnostic"]
assert (x["flight_figures"] is not None) == (source == "figures-line"), x
assert x["query_id_check"] == ("equal" if source == "figures-line" else None), x
reads, sleeps = after_flight()
# One more wait: the one before the tail statement.
assert (reads, sleeps) == (n, n), (reads, sleeps)
with open(os.path.join(out, "bodies", "ft", "f-one.figures.exit")) as f:
    assert f.read() == last + "\n"
s = [l for l in side("ft") if l["id"] == "f-one"]
assert len(s) == 1 and s[0]["source"] == source, s
assert (s[0]["figures_line"] is not None) == (source == "figures-line"), s
st = j("stamps.json")
d = st["readback_kept"]["diagnostics"]
if code == 70:
    assert st["failed_step"] == "diagnostics" and st["exit_code"] == 70, (st["failed_step"], st["exit_code"])
    assert d["flight"] == {"ft/f-one": "unread"}, d
    assert d["verdict"].startswith("failed: 1 flight-sql") and \
        "(source missing, duplicated, malformed, unexpected or unread)" in d["verdict"], d["verdict"]
else:
    assert st.get("failed_step") is None and d["verdict"] == "passed" and d["flight"] == {}, d
assert st["readback_kept"]["readonly"]["verdict"].startswith("unchanged"), st["readback_kept"]["readonly"]
PY
done

# readback_kept_flight_sql_noout: the bin exits 0 and writes no out file.
STUB_FLIGHT=noout rk_case readback_kept_flight_sql_noout --statements "${RK_FLIGHT_TAIL}"
expect_rc readback_kept_flight_sql_noout 70
expect_err "readback_kept_flight_sql_noout: stderr names the step and the exit" "step statements-ft failed: the Flight SQL client exited 0 for f-one but wrote no out file"
expect_err "readback_kept_flight_sql_noout: stderr names the out file" "bodies/ft/f-one.json"
expect_err "readback_kept_flight_sql_noout: stderr names the log" "bodies/ft/f-one.flight.log"
rk_assert "readback_kept_flight_sql_noout: failed_step statements-ft, the tail not sent, the after-check ran" <<'PY'
st = j("stamps.json")
assert st["failed_step"] == "statements-ft" and st["exit_code"] == 70, (st["failed_step"], st["exit_code"])
assert "readonly-after" in st["steps_completed"], st["steps_completed"]
assert st["readback_kept"]["readonly"]["verdict"].startswith("unchanged"), st["readback_kept"]["readonly"]
assert not any(l.startswith("curl-qid ") for l in lines()), lines()
assert not os.path.exists(os.path.join(out, "bodies", "ft", "f-one.json"))
PY

# readback_kept_changes_no_object: the single shape, equal listings.
rk_case readback_kept_changes_no_object --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_changes_no_object 0
check "readback_kept_changes_no_object: one record per statement, each id once, in order" \
  '[json.loads(l)["id"] for l in open(os.path.join(out, "one.results.jsonl"))] == ["rate", "count-instant", "series", "pairs-sql", "pairs-flight"]'
check "readback_kept_changes_no_object: the stamped results name every statement" \
  'j("stamps.json")["readback_kept"]["lists"]["one"]["results"]["record_count"] == 5 and sorted(j("stamps.json")["readback_kept"]["lists"]["one"]["results"]["records"]) == sorted(["rate", "count-instant", "series", "pairs-sql", "pairs-flight"])'
check "readback_kept_changes_no_object: classes ok 5" \
  'j("stamps.json")["readback_kept"]["lists"]["one"]["results"]["classes"] == {"ok": 5}'
check "readback_kept_changes_no_object: readonly verdict unchanged, before equals after" \
  'j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("unchanged") and j("readonly-before.json") == j("readonly-after.json") and j("readonly-before.json")["keys"] == 8'
check "readback_kept_changes_no_object: the listing is the whole bucket, no prefix, sys/ keys included" \
  'j("readonly-before.json")["scope"] == "whole bucket" and [o["key"] for o in j("readonly-before.json")["objects"]][:3] == ["sys/gc", "sys/qualification", "sys/tenancy"]'
check "readback_kept_changes_no_object: the listing stamped with pages, keys and bytes, before and after" \
  'all({k: j("stamps.json")["readback_kept"]["readonly"]["listing"][w][k] for k in ("pages", "keys", "bytes")} == {"pages": 1, "keys": 8, "bytes": 14410} for w in ("before", "after"))'
check "readback_kept_changes_no_object: no worker key added, the exception stamped empty" \
  'j("stamps.json")["readback_kept"]["readonly"]["exceptions"]["sys_query_workers"] == {"added_keys": [], "count": 0}'
if grep 'list-objects-v2' "${LOG}" | grep -qE -- '--prefix|--max-items|--no-paginate|--starting-token'; then
  fail "readback_kept_changes_no_object: a listing narrowed: $(grep 'list-objects-v2' "${LOG}")"
else
  pass "readback_kept_changes_no_object: both listings name no --prefix, --max-items, --no-paginate or --starting-token"
fi
if [ "$(grep -c '^docker-compose-run .*list-objects-v2' "${LOG}")" -eq 2 ]; then
  pass "readback_kept_changes_no_object: two listings"
else
  fail "readback_kept_changes_no_object: $(grep -c '^docker-compose-run .*list-objects-v2' "${LOG}") listings, want 2"
fi
check "readback_kept_changes_no_object: steps in order" \
  'j("stamps.json")["steps_completed"] == ["image", "readonly-before", "sampler", "list-one", "stop", "memory", "readonly-after"]'
if grep -E '^docker .*( s3 (cp|mv|rm|sync)| s3api (put|copy|delete)|put-object|delete-object|copy-object)' "${LOG}" >/dev/null; then
  fail "readback_kept_changes_no_object: a write toward the bucket: $(grep -E 'put|delete|copy| rm | sync' "${LOG}")"
else
  pass "readback_kept_changes_no_object: no put, cp, sync, rm or delete toward the bucket"
fi
rk_ups="$(grep '^docker-compose-up ' "${LOG}")"
if [ "${rk_ups}" = "docker-compose-up -d --no-deps --force-recreate ravel-server" ]; then
  pass "readback_kept_changes_no_object: up names only ravel-server, with --no-deps"
else
  fail "readback_kept_changes_no_object: compose up lines: ${rk_ups}"
fi
rk_runs="$(grep '^docker-compose-run ' "${LOG}")"
if [ -n "${rk_runs}" ] && ! grep '^docker-compose-run ' "${LOG}" | grep -v -- '--rm --no-deps -T --entrypoint ' >/dev/null &&
  ! grep -E '^docker-compose-(up|start) .*(createbuckets|ravel-qualify)' "${LOG}" >/dev/null; then
  pass "readback_kept_changes_no_object: createbuckets and ravel-qualify only run with their entrypoint replaced"
else
  fail "readback_kept_changes_no_object: compose run lines: ${rk_runs}"
fi
if python3 -I - "${HERE}/../ravel.yml" "${OUT}/one.overlay.yml" <<'PY'; then
import json, sys
# services/ravel-server/tests/metricsbench_request_budget.rs server_command:
# the quoted items under ravel-server's `    command:`.
lines = open(sys.argv[1]).read().splitlines()
at = lines.index("  ravel-server:")
at = next(i for i in range(at + 1, len(lines)) if lines[i].rstrip() == "    command:")
items = []
for line in lines[at + 1:]:
    if not line.strip() or line.strip().startswith("#"):
        continue
    if not line.startswith("      - "):
        break
    items.append(line[len("      - "):].strip('"'))
# pairs-flight is a flight-sql statement, so the list's overlay appends the
# Flight SQL listener.
want = ["query" if i > 0 and items[i - 1] == "--mode" else v for i, v in enumerate(items)] + ["--listen-grpc", "0.0.0.0:4317"]
got = json.load(open(sys.argv[2]))["services"]["ravel-server"]["command"]
sys.exit(0 if got == want and "all" in items and len(items) > 40 else 1)
PY
  pass "readback_kept_changes_no_object: the overlay command is ravel.yml's item for item, --mode query, the Flight SQL listener appended"
else
  fail "readback_kept_changes_no_object: overlay command differs: $(cat "${OUT}/one.overlay.yml")"
fi
check "readback_kept_changes_no_object: the overlay environment is the real-S3 one, no endpoint or keys" \
  'j("one.overlay.yml")["services"]["ravel-server"]["environment"] == {"RAVEL_S3_AUTH": "instance-role", "RAVEL_S3_BUCKET": "mbt-ravel", "RAVEL_S3_REGION": "eu-west-1"}'
expect_log "readback_kept_changes_no_object: the Authorization header read from a 0600 file" "curl-auth 600 bearer"
expect_no_log "readback_kept_changes_no_object: the token on no command line" "metricsbench-token"
expect_no_log "readback_kept_changes_no_object: the flight-sql statement not sent over HTTP" "SELECT 1\""
expect_file readback_kept_changes_no_object bodies/one/series.metrics-before.txt
expect_file readback_kept_changes_no_object bodies/one/series.metrics-after.txt
expect_file readback_kept_changes_no_object logs/ravel-server.log
check "readback_kept_changes_no_object: the flight-sql record ok through the bin, its figures line read" \
  'j("stamps.json")["readback_kept"]["lists"]["one"]["results"]["records"]["pairs-flight"]["class"] == "ok" and j("stamps.json")["readback_kept"]["lists"]["one"]["results"]["records"]["pairs-flight"]["diagnostic"]["source"] == "figures-line"'
if [ "$(grep -c '^flight-bin ' "${LOG}")" -eq 1 ]; then
  pass "readback_kept_changes_no_object: the flight-sql statement sent through the bin once"
else
  fail "readback_kept_changes_no_object: $(grep -c '^flight-bin ' "${LOG}") flight-bin calls, want 1"
fi

# The three readonly legs: the stubs change the bucket once compose stop ran.
RK_ADDED="${RK_TH}/catalog/metrics/snap/488891.eeee.csnap"
STUB_RK_AFTER_ADD="${RK_ADDED}" rk_case readback_kept_key_added --statements "${TMP}/rk-statements/single.json"
RK_DIFF="in the bucket (keys added under sys/query/workers/ left out); first keys:"
expect_rc readback_kept_key_added 70
expect_err "readback_kept_key_added: stderr names readonly-after and the added key" "step readonly-after failed: readonly: 1 added, 0 removed, 0 changed ${RK_DIFF} added ${RK_ADDED}"
check "readback_kept_key_added: the verdict stamped failed, readonly-after failed" \
  'j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("failed: readonly: 1 added") and j("stamps.json")["failed_step"] == "readonly-after"'

RK_ETAG_KEY="${RK_TH}/m/l1/0/488890/cccc.0000.dddd.rseg"
STUB_RK_AFTER_ETAG="${RK_ETAG_KEY}" rk_case readback_kept_etag_changed --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_etag_changed 70
expect_err "readback_kept_etag_changed: stderr names the changed key" "readonly: 0 added, 0 removed, 1 changed ${RK_DIFF} changed ${RK_ETAG_KEY}"

STUB_RK_AFTER_CREATED=1760000000999999999 rk_case readback_kept_head_changed --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_head_changed 70
expect_err "readback_kept_head_changed: stderr names created_unix_ns" "readonly: the metrics catalog HEAD changed: created_unix_ns 1760000000123456789 -> 1760000000999999999"

# Outside t/: a key that appears under sys/ (not a heartbeat) or admission/,
# and a start-up record whose ETag changed.
STUB_RK_AFTER_ADD=sys/compat rk_case readback_kept_sys_key_added --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_sys_key_added 70
expect_err "readback_kept_sys_key_added: stderr names the key" "readonly: 1 added, 0 removed, 0 changed ${RK_DIFF} added sys/compat"
STUB_RK_AFTER_ADD=admission/query/p1.snapshot rk_case readback_kept_admission_key_added --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_admission_key_added 70
expect_err "readback_kept_admission_key_added: stderr names the key" "readonly: 1 added, 0 removed, 0 changed ${RK_DIFF} added admission/query/p1.snapshot"
check "readback_kept_admission_key_added: readonly-after failed" \
  'j("stamps.json")["failed_step"] == "readonly-after"'
STUB_RK_AFTER_ETAG=sys/tenancy rk_case readback_kept_tenancy_changed --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_tenancy_changed 70
expect_err "readback_kept_tenancy_changed: stderr names sys/tenancy" "readonly: 0 added, 0 removed, 1 changed ${RK_DIFF} changed sys/tenancy"

# sys/query/workers/: keys added there are the one tolerated difference; a
# key that was there before and changed or went is not.
STUB_RK_WORKER_KEYS=1 STUB_RK_WORKER_KEYS_AFTER=3 rk_case readback_kept_worker_added --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_worker_added 0
check "readback_kept_worker_added: the two added keys stamped with their count, the verdict unchanged" \
  'j("stamps.json")["readback_kept"]["readonly"]["exceptions"]["sys_query_workers"] == {"added_keys": ["sys/query/workers/w1", "sys/query/workers/w2"], "count": 2} and j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("unchanged")'
STUB_RK_WORKER_KEYS_AFTER=1 STUB_RK_AFTER_ETAG=sys/query/workers/w0 rk_case readback_kept_worker_added_changed --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_worker_added_changed 0
STUB_RK_WORKER_KEYS=2 STUB_RK_AFTER_ETAG=sys/query/workers/w0 rk_case readback_kept_worker_changed --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_worker_changed 70
expect_err "readback_kept_worker_changed: stderr names the pre-existing heartbeat" "readonly: 0 added, 0 removed, 1 changed ${RK_DIFF} changed sys/query/workers/w0"
STUB_RK_WORKER_KEYS=2 STUB_RK_WORKER_KEYS_AFTER=1 rk_case readback_kept_worker_removed --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_worker_removed 70
expect_err "readback_kept_worker_removed: stderr names the removed heartbeat" "readonly: 0 added, 1 removed, 0 changed ${RK_DIFF} removed sys/query/workers/w1"

# Could not check: a listing that fails, does not parse or was cut short
# fails readonly-before before anything starts, and exits 71 afterwards.
for rk_how in FAIL GARBLED TOKEN; do
  rk_name="readback_kept_list_$(printf '%s' "${rk_how}" | tr '[:upper:]' '[:lower:]')_before"
  case "${rk_how}" in
    FAIL) STUB_RK_LIST_FAIL=before rk_case "${rk_name}" --statements "${TMP}/rk-statements/single.json"; rk_why="readonly: listing s3://mbt-ravel exited 254" ;;
    GARBLED) STUB_RK_LIST_GARBLED=before rk_case "${rk_name}" --statements "${TMP}/rk-statements/single.json"; rk_why="readonly: listing s3://mbt-ravel: the listing does not parse" ;;
    TOKEN) STUB_RK_LIST_TOKEN=before rk_case "${rk_name}" --statements "${TMP}/rk-statements/single.json"; rk_why="readonly: listing s3://mbt-ravel: the listing carries a continuation token" ;;
  esac
  expect_rc "${rk_name}" 70
  expect_err "${rk_name}: stderr names readonly-before and the reason" "step readonly-before failed: ${rk_why}"
  expect_no_log "${rk_name}: no query service started" "docker-compose-up"
  case "${rk_how}" in
    FAIL) STUB_RK_LIST_FAIL=after rk_case "${rk_name%_before}_after" --statements "${TMP}/rk-statements/single.json" ;;
    GARBLED) STUB_RK_LIST_GARBLED=after rk_case "${rk_name%_before}_after" --statements "${TMP}/rk-statements/single.json" ;;
    TOKEN) STUB_RK_LIST_TOKEN=after rk_case "${rk_name%_before}_after" --statements "${TMP}/rk-statements/single.json" ;;
  esac
  expect_rc "${rk_name%_before}_after" 71
  check "${rk_name%_before}_after: the verdict not checked, readonly-after failed" \
    'j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("not checked: readonly: listing s3://mbt-ravel") and j("stamps.json")["failed_step"] == "readonly-after"'
done
STUB_RK_INSPECT_FAIL=after rk_case readback_kept_inspect_fail_after --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_inspect_fail_after 71
expect_err "readback_kept_inspect_fail_after: stderr names the HEAD read" "step readonly-after failed: readonly: ravel-cli catalog inspect --tenant"
check "readback_kept_inspect_fail_after: the verdict not checked" \
  'j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("not checked: readonly: ravel-cli catalog inspect")'

# The CLI exits 0 with "absent or unreadable" on any failed HEAD GET. A HEAD
# the listing holds is then unreadable: 70 at readonly-before, 71 after.
STUB_RK_INSPECT_ABSENT=before rk_case readback_kept_head_unreadable_before --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_head_unreadable_before 70
expect_err "readback_kept_head_unreadable_before: stderr names the unreadable HEAD" "step readonly-before failed: readonly: catalog inspect could not read HEAD at t/2f7a/catalog/metrics/HEAD, which the listing holds: service unavailable (503)"
expect_no_log "readback_kept_head_unreadable_before: no query service started" "docker-compose-up"
STUB_RK_INSPECT_ABSENT=after rk_case readback_kept_head_unreadable_after --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_head_unreadable_after 71
check "readback_kept_head_unreadable_after: the verdict not checked, naming the HEAD" \
  'j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("not checked: readonly: catalog inspect could not read HEAD at t/2f7a/catalog/metrics/HEAD") and j("stamps.json")["failed_step"] == "readonly-after"'
# A bucket with no metrics HEAD (an unfolded catalog): the listing confirms
# the absence, so both sides record it and the run passes.
RK_T_LISTING_SAVED="${RK_T_LISTING}"
RK_T_LISTING="${TMP}/rk-t-listing-nohead.json"
python3 -I -c 'import json, sys; d = json.load(open(sys.argv[1])); d["Contents"] = [o for o in d["Contents"] if not o["Key"].endswith("/catalog/metrics/HEAD")]; json.dump(d, open(sys.argv[2], "w"))' \
  "${RK_T_LISTING_SAVED}" "${RK_T_LISTING}"
STUB_RK_INSPECT_ABSENT="before after" rk_case readback_kept_head_absent --statements "${TMP}/rk-statements/single.json"
RK_T_LISTING="${RK_T_LISTING_SAVED}"
expect_rc readback_kept_head_absent 0
check "readback_kept_head_absent: HEAD null on both sides, the verdict unchanged" \
  'j("readonly-before.head.json")["head"] is None and j("readonly-after.head.json")["head"] is None and j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("unchanged")'

# The after-check runs on a failed list too: a stub python3 records a
# statement twice, so results-one fails 70.
STUB_RK_DROP_IDX=2 STUB_RK_AFTER_ADD=admission/query/p1.snapshot rk_case readback_kept_failed_list_key_added --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_failed_list_key_added 70
expect_err "readback_kept_failed_list_key_added: stderr names readonly-after and the key" "step readonly-after failed: readonly: 1 added, 0 removed, 0 changed ${RK_DIFF} added admission/query/p1.snapshot"
check "readback_kept_failed_list_key_added: failed_step readonly-after, both failures stamped" \
  '(lambda f: j("stamps.json")["failed_step"] == "readonly-after" and [x["step"] for x in f] == ["results-one", "readonly-after"] and [x["exit_code"] for x in f] == [70, 70] and "missing" in f[0]["message"] and "admission/query/p1.snapshot" in f[1]["message"])(j("stamps.json")["readback_kept"]["readonly"]["failures"])'
STUB_RK_DROP_IDX=2 STUB_RK_LIST_FAIL=after rk_case readback_kept_failed_list_not_checked --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_failed_list_not_checked 71
check "readback_kept_failed_list_not_checked: not checked stamped beside the list's failure" \
  'j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("not checked: ") and [x["exit_code"] for x in j("stamps.json")["readback_kept"]["readonly"]["failures"]] == [70, 71]'

# INT and TERM: the after-check runs from on_exit, before teardown; a run
# whose bucket is as found keeps the signal's exit code.
STUB_RK_SIGNAL_AT=up rk_case readback_kept_term --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_term 143
check "readback_kept_term: the after-check ran, the verdict unchanged" \
  'j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("unchanged") and "readonly-after" in j("stamps.json")["steps_completed"]'
rk_last_list="$(grep -n '^docker-compose-run .*list-objects-v2' "${LOG}" | tail -n 1 | cut -d: -f1)"
rk_down="$(grep -n '^docker compose .* down -v' "${LOG}" | head -n 1 | cut -d: -f1)"
if [ "$(grep -c '^docker-compose-run .*list-objects-v2' "${LOG}")" -eq 2 ] && [ -n "${rk_down}" ] &&
  [ "${rk_last_list:-0}" -gt 0 ] && [ "${rk_last_list}" -lt "${rk_down}" ]; then
  pass "readback_kept_term: the second listing before compose down"
else
  fail "readback_kept_term: listings and down: $(grep -E 'list-objects-v2|compose .* down' "${LOG}")"
fi
STUB_RK_SIGNAL_AT=up STUB_RK_SIGNAL=INT STUB_RK_AFTER_ADD=admission/query/p1.snapshot rk_case readback_kept_int_key_added --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_int_key_added 70
check "readback_kept_int_key_added: readonly-after replaces the interrupt, both stamped" \
  'j("stamps.json")["failed_step"] == "readonly-after" and [x["exit_code"] for x in j("stamps.json")["readback_kept"]["readonly"]["failures"]] == [130, 70]'
STUB_RK_SIGNAL_AT=list-after rk_case readback_kept_term_during_check --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_term_during_check 0
check "readback_kept_term_during_check: the check finished, unchanged" \
  'j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("unchanged")'

# The start-up records: absent, a query server would create them.
for rk_key in sys/tenancy sys/gc; do
  rk_name="readback_kept_absent_${rk_key#sys/}"
  STUB_RK_DROP_KEY="${rk_key}" rk_case "${rk_name}" --statements "${TMP}/rk-statements/single.json"
  expect_rc "${rk_name}" 67
  expect_err "${rk_name}: stderr names the key and the start-up write" "s3://mbt-ravel/${rk_key} is absent: a query server creates it at start-up"
  expect_no_log "${rk_name}: no query service started" "docker-compose-up"
  check "${rk_name}: readonly-before failed" 'j("stamps.json")["failed_step"] == "readonly-before"'
done

RK_ONE="${TMP}/rk-statements/single.json"
MB_STAGE1=1 rk_case readback_kept_writer_stage1 --statements "${RK_ONE}"
rk_expect_refused readback_kept_writer_stage1 65
MB_STAGE1_ARMS=routed rk_case readback_kept_writer_stage1_arms --statements "${RK_ONE}"
rk_expect_refused readback_kept_writer_stage1_arms 65
MB_SERIES_INDEX=1 rk_case readback_kept_writer_series_index --statements "${RK_ONE}"
rk_expect_refused readback_kept_writer_series_index 65
MB_CONTROL_IMAGE="${IMAGE}" rk_case readback_kept_writer_control_image --statements "${RK_ONE}"
rk_expect_refused readback_kept_writer_control_image 65
rk_case readback_kept_writer_ravel_only --statements "${RK_ONE}" --ravel-only
rk_expect_refused readback_kept_writer_ravel_only 65
rk_case readback_kept_writer_resume --statements "${RK_ONE}" --resume-l1-from "${RK_SRC}"
rk_expect_refused readback_kept_writer_resume 65
rk_case readback_kept_writer_diagnostic --statements "${RK_ONE}" --diagnostic-prometheus-max-samples 5
rk_expect_refused readback_kept_writer_diagnostic 65
rk_case readback_kept_writer_passes --statements "${RK_ONE}" --passes 2
rk_expect_refused readback_kept_writer_passes 65
rk_case readback_kept_writer_reps --statements "${RK_ONE}" --reps 2
rk_expect_refused readback_kept_writer_reps 65
rk_case readback_kept_writer_rss_band --statements "${RK_ONE}" --rss-band ravel-server:1:1000000000
rk_expect_refused readback_kept_writer_rss_band 65
RAVEL_SERVER_EXTRA_FLAGS="--fold-interval 1s" rk_case readback_kept_writer_extra_fold --statements "${RK_ONE}"
rk_expect_refused readback_kept_writer_extra_fold 65
expect_err "readback_kept_writer_extra_fold: stderr names the flag" "--readback-kept with --fold-interval in RAVEL_SERVER_EXTRA_FLAGS"
RAVEL_SERVER_B_EXTRA_FLAGS="--mode all" rk_case readback_kept_writer_extra_b_mode --statements "${RK_ONE}"
rk_expect_refused readback_kept_writer_extra_b_mode 65
# A query process with a concurrency ceiling writes admission/query/ snapshots.
RAVEL_SERVER_EXTRA_FLAGS="--max-concurrent-queries 4" rk_case readback_kept_writer_extra_max_concurrent_queries --statements "${RK_ONE}"
rk_expect_refused readback_kept_writer_extra_max_concurrent_queries 65
expect_err "readback_kept_writer_extra_max_concurrent_queries: stderr names the flag" "--readback-kept with --max-concurrent-queries in RAVEL_SERVER_EXTRA_FLAGS"
# An allow-list, not a deny-list: a flag nobody listed is refused too.
RAVEL_SERVER_EXTRA_FLAGS="--frobnicate" rk_case readback_kept_extra_unknown --statements "${RK_ONE}"
rk_expect_refused readback_kept_extra_unknown 65
expect_err "readback_kept_extra_unknown: stderr names the word" "--readback-kept with --frobnicate in RAVEL_SERVER_EXTRA_FLAGS"
RAVEL_SERVER_B_EXTRA_FLAGS="--gc-max-query-duration" rk_case readback_kept_extra_no_value --statements "${RK_ONE}"
rk_expect_refused readback_kept_extra_no_value 65
expect_err "readback_kept_extra_no_value: stderr names the flag" "--readback-kept with --gc-max-query-duration in RAVEL_SERVER_B_EXTRA_FLAGS and no value"

printf '{"bucket": "mbt-ravel", "lists": [\n' >"${TMP}/rk-statements/broken.json"
rk_case readback_kept_list_unparsable --statements "${TMP}/rk-statements/broken.json"
rk_expect_refused readback_kept_list_unparsable 64

# Collector: the digest is refused empty and malformed before anything starts.
rk_list_file spans '[{"label": "spans", "shape": "pair", "collector": true, "statements": [
  {"id": "on-a", "kind": "promql-instant", "query": "count_over_time(m[5m])"},
  {"id": "on-b", "kind": "promql-instant", "target": "b", "query": "count_over_time(m[5m])"}]}]'
RK_SPANS="${TMP}/rk-statements/spans.json"
rk_case readback_kept_collector_empty --statements "${RK_SPANS}" --collector
rk_expect_refused readback_kept_collector_empty 65
expect_err "readback_kept_collector_empty: stderr names the empty digest" "--collector with COLLECTOR_IMAGE_DIGEST empty (run.sh COLLECTOR_IMAGE_DIGEST)"
METRICSBENCH_COLLECTOR_DIGEST="sha256:abc" rk_case readback_kept_collector_malformed --statements "${RK_SPANS}" --collector
rk_expect_refused readback_kept_collector_malformed 65
expect_err "readback_kept_collector_malformed: stderr names the digest" "--collector with COLLECTOR_IMAGE_DIGEST 'sha256:abc' (METRICSBENCH_COLLECTOR_DIGEST), not sha256: and 64 hex digits"
rk_case readback_kept_collector_list_without_flag --statements "${RK_SPANS}"
rk_expect_refused readback_kept_collector_list_without_flag 65
RK_GOOD_DIGEST="sha256:$(printf '%064d' 0)"
METRICSBENCH_COLLECTOR_DIGEST="${RK_GOOD_DIGEST}" rk_case readback_kept_collector_ok --statements "${RK_SPANS}" --collector
expect_rc readback_kept_collector_ok 0
expect_log "readback_kept_collector_ok: the collector up with --no-deps" "docker-compose-up -d --no-deps otel-collector"
expect_log "readback_kept_collector_ok: then both servers" "docker-compose-up -d --no-deps --force-recreate ravel-server ravel-server-b"
check "readback_kept_collector_ok: the environments differ by exactly RUST_LOG, set on server a" \
  '(lambda a, b: set(a) ^ set(b) == {"RUST_LOG"} and a["RUST_LOG"] == "info,ravel_query=debug,ravel_catalog=debug" and all(a[k] == b[k] for k in b))(j("spans.overlay.yml")["services"]["ravel-server"]["environment"], j("spans.overlay.yml")["services"]["ravel-server-b"]["environment"])'
check "readback_kept_collector_ok: the commands differ by exactly the --otlp-trace-endpoint pair, on server a" \
  '(lambda a, b: a[:-2] == b and a[-2:] == ["--otlp-trace-endpoint", "http://otel-collector:4317"])(j("spans.overlay.yml")["services"]["ravel-server"]["command"], j("spans.overlay.yml")["services"]["ravel-server-b"]["command"])'
check "readback_kept_collector_ok: spans.jsonl lines and bytes stamped, grown by the list" \
  'j("stamps.json")["readback_kept"]["lists"]["spans"]["spans"]["lines_before"] == 0 and j("stamps.json")["readback_kept"]["lists"]["spans"]["spans"]["lines_after"] == 2 and j("stamps.json")["readback_kept"]["lists"]["spans"]["spans"]["bytes_after"] > 0'
check "readback_kept_collector_ok: steps include collector before the list" \
  'j("stamps.json")["steps_completed"] == ["image", "readonly-before", "collector", "sampler", "list-spans", "stop", "memory", "readonly-after"]'

# Fanout: the coordinator and two workers, the TLS material in TMPDIR.
rk_list_file fan '[{"label": "fan", "shape": "fanout", "statements": [
  {"id": "rate", "kind": "promql-range", "query": "sum(rate(m[5m]))", "range_ms": 1800000, "step_ms": 15000},
  {"id": "pairs-flight", "kind": "flight-sql", "query": "SELECT 1"}]}]'
STUB_RK_WORKER_KEYS=2 STUB_RK_WORKER_KEYS_AFTER=5 rk_case readback_kept_fanout --statements "${TMP}/rk-statements/fan.json"
expect_rc readback_kept_fanout 0
expect_log "readback_kept_fanout: up names the three query services, with --no-deps" "docker-compose-up -d --no-deps --force-recreate ravel-server ravel-worker-1 ravel-worker-2"
if python3 -I - "${OUT}/fan.overlay.yml" "${RK_TMPDIR}" <<'PY'; then
import json, sys
services = json.load(open(sys.argv[1]))["services"]
tmpdir = sys.argv[2]
assert sorted(services) == ["ravel-server", "ravel-worker-1", "ravel-worker-2"], sorted(services)
env = {"RAVEL_S3_AUTH": "instance-role", "RAVEL_S3_BUCKET": "mbt-ravel", "RAVEL_S3_REGION": "eu-west-1"}
for name, s in services.items():
    cmd = s["command"]
    assert "--distributed-query" in cmd, name
    for flag, want in (("--fragment-key-file", "/etc/ravel/fragment/fragment.keys"),
                       ("--sql-ticket-key-file", "/etc/ravel/fragment/sql-ticket.keys"),
                       ("--fragment-tls-cert", "/etc/ravel/fragment/fragment.crt"),
                       ("--fragment-tls-key", "/etc/ravel/fragment/fragment.key"),
                       ("--fragment-tls-ca", "/etc/ravel/fragment/ca.crt"),
                       ("--advertise-fragment-endpoint", f"{name}:4319")):
        assert cmd[cmd.index(flag) + 1] == want, (name, flag)
    assert s["environment"] == env, (name, s["environment"])
    mounts = [v for v in s["volumes"] if v.endswith(":/etc/ravel/fragment:ro")]
    assert len(mounts) == 1 and mounts[0].startswith(tmpdir + "/metricsbench-fragment."), (name, s["volumes"])
for name in ("ravel-worker-1", "ravel-worker-2"):
    assert "ports" not in services[name], name
    assert services[name]["deploy"]["resources"]["limits"] == {"cpus": "2.0", "memory": "8g"}, name
PY
  pass "readback_kept_fanout: three services with --distributed-query, the key and TLS mount, the real-S3 environment"
else
  fail "readback_kept_fanout: overlay $(cat "${OUT}/fan.overlay.yml")"
fi
expect_log "readback_kept_fanout: the fragment certificate with the SAN" "-addext subjectAltName=DNS:ravel-fragment"
expect_log "readback_kept_fanout: and both EKUs" "-addext extendedKeyUsage=serverAuth,clientAuth"
if compgen -G "${RK_TMPDIR}/metricsbench-fragment.*" >/dev/null; then
  fail "readback_kept_fanout: the TLS directory is left: $(ls -d "${RK_TMPDIR}"/metricsbench-fragment.*)"
else
  pass "readback_kept_fanout: the TLS directory removed at teardown"
fi
if grep -rqF "$(printf '%064d' 0)" "${OUT}"; then
  fail "readback_kept_fanout: key material under the out-dir: $(grep -rlF "$(printf '%064d' 0)" "${OUT}")"
else
  pass "readback_kept_fanout: no key material under the out-dir"
fi
check "readback_kept_fanout: the TLS stamp says made and removed, holds no content" \
  'j("stamps.json")["readback_kept"]["tls"]["made"] is True and j("stamps.json")["readback_kept"]["tls"]["removed"] is not None'
check "readback_kept_fanout: memory.jsonl names both workers" \
  'all(any(w in l for l in open(os.path.join(out, "memory.jsonl"))) for w in ("ravel-worker-1", "ravel-worker-2"))'
check "readback_kept_fanout: the three worker keys added stamped as the exception, the verdict unchanged" \
  'j("stamps.json")["readback_kept"]["readonly"]["exceptions"]["sys_query_workers"] == {"added_keys": ["sys/query/workers/w2", "sys/query/workers/w3", "sys/query/workers/w4"], "count": 3} and j("stamps.json")["readback_kept"]["readonly"]["listing"]["after"]["keys"] == 13 and j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("unchanged")'

# Pair: server b on its own image and host port 4319.
rk_list_file ab '[{"label": "ab", "shape": "pair", "statements": [
  {"id": "on-a", "kind": "promql-instant", "query": "count_over_time(m[5m])"},
  {"id": "on-b", "kind": "promql-instant", "target": "b", "query": "count_over_time(m[5m])"}]}]'
RK_IMAGE_B="ghcr.io/nofireai/ravel-server:other@sha256:$(printf '%064d' 1)"
RAVEL_IMAGE_B="${RK_IMAGE_B}" rk_case readback_kept_pair --statements "${TMP}/rk-statements/ab.json"
expect_rc readback_kept_pair 0
check "readback_kept_pair: server b on RAVEL_IMAGE_B, 127.0.0.1:4319, the same environment and command" \
  'j("ab.overlay.yml")["services"]["ravel-server-b"]["image"] == "ghcr.io/nofireai/ravel-server:other@sha256:" + "0" * 63 + "1" and j("ab.overlay.yml")["services"]["ravel-server-b"]["ports"] == ["127.0.0.1:4319:4318"] and j("ab.overlay.yml")["services"]["ravel-server-b"]["environment"] == j("ab.overlay.yml")["services"]["ravel-server"]["environment"] and j("ab.overlay.yml")["services"]["ravel-server-b"]["command"] == j("ab.overlay.yml")["services"]["ravel-server"]["command"]'
expect_log "readback_kept_pair: statement on-b sent to server b" "curl http://127.0.0.1:4319/api/v1/query "
expect_log "readback_kept_pair: image b inspected" "docker image inspect ${RK_IMAGE_B}"
check "readback_kept_pair: server b's entrypoint the binary alone" \
  'j("ab.overlay.yml")["services"]["ravel-server-b"]["entrypoint"] == "/usr/local/bin/ravel-server"'
rk_assert "readback_kept_pair: each container inspected at the list's end, kept whole and stamped" <<'PY'
want = {"ravel-server": {"id": "id-ravel-server", "status": "running", "exit_code": 0, "oom_killed": False, "restart_count": 0},
        "ravel-server-b": {"id": "id-ravel-server-b", "status": "running", "exit_code": 0, "oom_killed": False, "restart_count": 0}}
assert j("stamps.json")["readback_kept"]["lists"]["ab"]["containers"] == want, j("stamps.json")["readback_kept"]["lists"]["ab"]
assert [r["Id"] for r in j("containers/ab.inspect.json")] == ["id-ravel-server", "id-ravel-server-b"]
m = j("memory-summary.json")
assert m["oom_killed"] == [] and m["server_b_apart"] == [] and m["verdict"] == "ok", m
PY

# readback_kept_pair_b_oom, _pair_a_oom: an OOM kill of a pair list's server
# b is recorded apart and fails nothing; one of server a exits 75.
RAVEL_IMAGE_B="${RK_IMAGE_B}" STUB_RK_OOM_SERVICE=ravel-server-b \
  rk_case readback_kept_pair_b_oom --statements "${TMP}/rk-statements/ab.json"
expect_rc readback_kept_pair_b_oom 0
expect_err "readback_kept_pair_b_oom: run.sh says the kill was recorded apart" \
  "list ab: server b metricsbench-ravel-server-b-1 was OOM-killed, recorded apart in memory-summary.json"
rk_assert "readback_kept_pair_b_oom: b's record killed, server_b_apart names it, oom_killed empty, memory passed" <<'PY'
st = j("stamps.json")
want = {"ravel-server": {"id": "id-ravel-server", "status": "running", "exit_code": 0, "oom_killed": False, "restart_count": 0},
        "ravel-server-b": {"id": "id-ravel-server-b", "status": "exited", "exit_code": 137, "oom_killed": True, "restart_count": 0}}
assert st["readback_kept"]["lists"]["ab"]["containers"] == want, st["readback_kept"]["lists"]["ab"]
assert st.get("failed_step") is None and "memory" in st["steps_completed"], (st.get("failed_step"), st["steps_completed"])
m = j("memory-summary.json")
assert m["oom_killed"] == [] and m["verdict"] == "ok", m
assert m["server_b_apart"] == [{"id": "id-ravel-server-b", "container": "metricsbench-ravel-server-b-1", "lists": ["ab"],
                                "oom_killed": True, "restart_count": 0}], m["server_b_apart"]
PY
RAVEL_IMAGE_B="${RK_IMAGE_B}" STUB_RK_OOM_SERVICE=ravel-server \
  rk_case readback_kept_pair_a_oom --statements "${TMP}/rk-statements/ab.json"
expect_rc readback_kept_pair_a_oom 75
rk_assert "readback_kept_pair_a_oom: failed_step memory, oom_killed names server a, nothing apart" <<'PY'
st = j("stamps.json")
assert st["failed_step"] == "memory", st.get("failed_step")
assert st["readback_kept"]["lists"]["ab"]["containers"]["ravel-server"]["oom_killed"] is True, st["readback_kept"]["lists"]["ab"]
m = j("memory-summary.json")
assert m["oom_killed"] == ["metricsbench-ravel-server-1"] and m["server_b_apart"] == [] and m["verdict"] == "oom_killed", m
PY

# readback_kept_oom_before_recreate: a kill in a list whose containers the
# next list's recreate removes is seen through that list's own inspect.
rk_list_file one-two '[{"label": "one", "shape": "single", "statements": [
  {"id": "q", "kind": "promql-instant", "query": "count_over_time(m[5m])"}]},
 {"label": "two", "shape": "single", "statements": [
  {"id": "q", "kind": "promql-instant", "query": "count_over_time(m[5m])"}]}]'
STUB_RK_OOM_SERVICE=ravel-server rk_case readback_kept_oom_before_recreate --statements "${TMP}/rk-statements/one-two.json"
expect_rc readback_kept_oom_before_recreate 75
rk_assert "readback_kept_oom_before_recreate: one's record killed, two's not, the final inspect not, oom_killed names server a" <<'PY'
st = j("stamps.json")
assert st["failed_step"] == "memory", st.get("failed_step")
lists = st["readback_kept"]["lists"]
assert lists["one"]["containers"] == {"ravel-server": {"id": "id-ravel-server", "status": "exited", "exit_code": 137,
                                                       "oom_killed": True, "restart_count": 0}}, lists["one"]
assert lists["two"]["containers"] == {"ravel-server": {"id": "id-ravel-server", "status": "running", "exit_code": 0,
                                                       "oom_killed": False, "restart_count": 0}}, lists["two"]
assert [r["State"]["OOMKilled"] for r in j("containers-inspect.json")] == [False], j("containers-inspect.json")
assert sum(1 for l in lines() if l.startswith("docker-compose-rm ")) == 1, lines()
m = j("memory-summary.json")
assert m["oom_killed"] == ["metricsbench-ravel-server-1"] and m["server_b_apart"] == [] and m["verdict"] == "oom_killed", m
assert m["containers"]["metricsbench-ravel-server-1"]["oom_killed"] is True, m["containers"]
PY

# readback_kept_containers_unread: a list's inspect that exits non-zero
# fails step containers-LABEL; the after-check still runs.
STUB_RK_INSPECT_LIST_FAIL=1 rk_case readback_kept_containers_unread --statements "${TMP}/rk-statements/single.json"
expect_rc readback_kept_containers_unread 70
expect_err "readback_kept_containers_unread: stderr names the step and the service" "step containers-one failed: docker inspect of ravel-server's container exited 1"
rk_assert "readback_kept_containers_unread: failed_step containers-one, nothing stamped, the after-check ran, the bucket unchanged" <<'PY'
st = j("stamps.json")
assert st["failed_step"] == "containers-one" and st["exit_code"] == 70, (st.get("failed_step"), st.get("exit_code"))
assert "containers" not in st["readback_kept"]["lists"]["one"], st["readback_kept"]["lists"]["one"]
assert "list-one" not in st["steps_completed"] and "readonly-after" in st["steps_completed"], st["steps_completed"]
assert st["readback_kept"]["readonly"]["verdict"].startswith("unchanged"), st["readback_kept"]["readonly"]
PY

# The two allowed flags, in both forms, reach the overlay command once each.
RAVEL_SERVER_EXTRA_FLAGS="--gc-max-query-duration 45s --otlp-trace-endpoint=http://collector.example:4317" \
  RAVEL_SERVER_B_EXTRA_FLAGS="--gc-max-query-duration=50s --otlp-trace-endpoint http://collector-b.example:4317" \
  rk_case readback_kept_extra_allowed --statements "${TMP}/rk-statements/ab.json"
expect_rc readback_kept_extra_allowed 0
check "readback_kept_extra_allowed: each server's command carries its own values, each flag once" \
  '(lambda a, b: a.count("--gc-max-query-duration") == 1 and a[a.index("--gc-max-query-duration") + 1] == "45s" and a.count("--otlp-trace-endpoint") == 1 and a[a.index("--otlp-trace-endpoint") + 1] == "http://collector.example:4317" and b.count("--gc-max-query-duration") == 1 and b[b.index("--gc-max-query-duration") + 1] == "50s" and b.count("--otlp-trace-endpoint") == 1 and b[b.index("--otlp-trace-endpoint") + 1] == "http://collector-b.example:4317")(j("ab.overlay.yml")["services"]["ravel-server"]["command"], j("ab.overlay.yml")["services"]["ravel-server-b"]["command"])'
expect_log "readback_kept_extra_allowed: the entrypoints append nothing more" "docker-compose-up-env extra=[] extra_b=[]"

# A stub python3 records statement 2 as statement 1: as many records as
# statements, one id twice and one never.
STUB_RK_DROP_IDX=2 rk_case readback_kept_dropped_record --statements "${RK_ONE}"
expect_rc readback_kept_dropped_record 70
expect_err "readback_kept_dropped_record: stderr names the missing and the doubled id" "5 records for 5 statements; missing ['series'], more than once ['count-instant']"
check "readback_kept_dropped_record: results-one failed, the after-check ran and found the bucket unchanged" \
  'j("stamps.json")["failed_step"] == "results-one" and j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("unchanged") and "readonly-after" in j("stamps.json")["steps_completed"]'

# The probe check: two windows per key, five per window match the source.
rk_list_file windows '[{"label": "windows", "shape": "single", "probe_check": true, "statements": [
  {"expand": "readback-windows"}]},
  {"label": "again", "shape": "single", "recreate": false, "statements": [{"expand": "readback-windows"}]}]'
rk_case readback_kept_probe_check --statements "${TMP}/rk-statements/windows.json"
expect_rc readback_kept_probe_check 0
check "readback_kept_probe_check: six window statements, ids per key and window" \
  '[json.loads(l)["id"] for l in open(os.path.join(out, "windows.results.jsonl"))] == ["w-samples-0-00", "w-samples-0-01", "w-samples-1-00", "w-samples-1-01", "w-histogram-samples-00", "w-histogram-samples-01"]'
check "readback_kept_probe_check: the sums stamped equal" \
  'j("stamps.json")["readback_kept"]["probe_check"]["verdict"] == "matched" and j("stamps.json")["readback_kept"]["probe_check"]["observed"] == {"sample_count": 20, "histogram_sample_count": 10} and j("stamps.json")["readback_kept"]["probe_check"]["per_key"] == {"samples.0": 10, "samples.1": 10, "histogram_samples": 10}'
check "readback_kept_probe_check: the second list kept the processes" \
  'j("stamps.json")["readback_kept"]["lists"]["again"]["recreated"].startswith("no:")'
STUB_RK_COUNT=4 rk_case readback_kept_probe_mismatch --statements "${TMP}/rk-statements/windows.json"
expect_rc readback_kept_probe_mismatch 70
expect_err "readback_kept_probe_mismatch: stderr names probe-mismatch" "probe-mismatch: the first pass of windows's windows"
check "readback_kept_probe_mismatch: both lists of the file void, the sums stamped" \
  'j("stamps.json")["readback_kept"]["void_lists"] == ["windows", "again"] and j("stamps.json")["readback_kept"]["probe_check"]["verdict"] == "mismatch" and j("stamps.json")["readback_kept"]["probe_check"]["observed"] == {"sample_count": 16, "histogram_sample_count": 8}'

# server_deadline_s: the first list's value, the second ravel.yml's.
rk_list_file deadline '[{"label": "short", "shape": "single", "server_deadline_s": 7, "statements": [
  {"id": "q", "kind": "promql-instant", "query": "count_over_time(m[5m])"}]},
  {"label": "plain", "shape": "single", "statements": [
  {"id": "q", "kind": "promql-instant", "query": "count_over_time(m[5m])"}]}]'
rk_case readback_kept_deadline --statements "${TMP}/rk-statements/deadline.json"
expect_rc readback_kept_deadline 0
check "readback_kept_deadline: only --gc-max-query-duration differs, 7s then ravel.yml's" \
  '(lambda a, b: len(a) == len(b) and [i for i in range(len(a)) if a[i] != b[i]] == [a.index("--gc-max-query-duration") + 1] and a[a.index("--gc-max-query-duration") + 1] == "7s")(j("short.overlay.yml")["services"]["ravel-server"]["command"], j("plain.overlay.yml")["services"]["ravel-server"]["command"])'
check "readback_kept_deadline: each list recreated, stamped" \
  'all(isinstance(j("stamps.json")["readback_kept"]["lists"][l]["recreated"], dict) for l in ("short", "plain"))'
expect_log "readback_kept_deadline: the first list's server removed before the second" "docker-compose-rm -s -f ravel-server"

STUB_RK_NOT_READY=1 rk_case readback_kept_not_ready --statements "${RK_ONE}"
expect_rc readback_kept_not_ready 70
expect_err "readback_kept_not_ready: stderr names store qualify as a write outside the exception" "ravel-server refused to start on the bucket's sys/qualification record"
# A warning that mentions qualification beside another failure is not the
# refusal.
STUB_RK_NOT_READY=warning rk_case readback_kept_not_ready_other --statements "${RK_ONE}"
expect_rc readback_kept_not_ready_other 70
expect_err "readback_kept_not_ready_other: stderr says not ready" "ravel-server did not become ready after 3 tries"
if grep -qF "refused to start on the bucket's sys/qualification record" "${ERR}"; then
  fail "readback_kept_not_ready_other: the warning read as the refusal: $(cat "${ERR}")"
else
  pass "readback_kept_not_ready_other: the qualification warning not named as the refusal"
fi

# The bucket: the source has to name it and every statements file has to be
# written for it. rk_case passes --real-s3-bucket-prefix mbt first; a later
# one wins.
RK_Q='{"id": "q", "kind": "promql-instant", "query": "count_over_time(m[5m])"}'
printf '{"bucket": "mbx-ravel", "lists": [{"label": "one", "shape": "single", "statements": [%s]}]}\n' "${RK_Q}" \
  >"${TMP}/rk-statements/other-bucket.json"
rk_case readback_kept_bucket_file_mismatch --statements "${TMP}/rk-statements/other-bucket.json"
rk_expect_refused readback_kept_bucket_file_mismatch 65
expect_err "readback_kept_bucket_file_mismatch: stderr names both buckets" "is written for bucket 'mbx-ravel', not mbt-ravel"
rk_case readback_kept_bucket_source_mismatch --statements "${TMP}/rk-statements/other-bucket.json" --real-s3-bucket-prefix mbx
rk_expect_refused readback_kept_bucket_source_mismatch 65
expect_err "readback_kept_bucket_source_mismatch: stderr names the source's buckets" "--readback-source names buckets ['mbt-ravel'], not mbx-ravel"

# recreate false keeps the processes, so the list before it must match.
rk_list_file recreate_first "[{\"label\": \"one\", \"shape\": \"single\", \"recreate\": false, \"statements\": [${RK_Q}]}]"
rk_list_file recreate_shape "[{\"label\": \"one\", \"shape\": \"single\", \"statements\": [${RK_Q}]},
  {\"label\": \"two\", \"shape\": \"pair\", \"recreate\": false, \"statements\": [${RK_Q}]}]"
rk_list_file recreate_deadline "[{\"label\": \"one\", \"shape\": \"single\", \"statements\": [${RK_Q}]},
  {\"label\": \"two\", \"shape\": \"single\", \"server_deadline_s\": 7, \"recreate\": false, \"statements\": [${RK_Q}]}]"
rk_list_file recreate_collector "[{\"label\": \"one\", \"shape\": \"single\", \"collector\": true, \"statements\": [${RK_Q}]},
  {\"label\": \"two\", \"shape\": \"single\", \"recreate\": false, \"statements\": [${RK_Q}]}]"
rk_list_file recreate_image_b "[{\"label\": \"one\", \"shape\": \"pair\", \"statements\": [${RK_Q}]},
  {\"label\": \"two\", \"shape\": \"pair\", \"image_b\": \"same\", \"recreate\": false, \"statements\": [${RK_Q}]}]"
printf '{"bucket": "mbt-ravel", "time_limit_s": 60, "lists": [{"label": "one", "shape": "single", "droppable": true, "statements": [%s]},
  {"label": "two", "shape": "single", "recreate": false, "statements": [%s]}]}\n' "${RK_Q}" "${RK_Q}" \
  >"${TMP}/rk-statements/recreate_droppable.json"
for rk_what in first shape deadline collector image_b droppable; do
  METRICSBENCH_COLLECTOR_DIGEST="${RK_GOOD_DIGEST}" rk_case "readback_kept_recreate_${rk_what}" \
    --statements "${TMP}/rk-statements/recreate_${rk_what}.json" --collector
  rk_expect_refused "readback_kept_recreate_${rk_what}" 64
  expect_err "readback_kept_recreate_${rk_what}: stderr names the rule" "recreate false keeps the previous list's processes, so it needs the same shape, server_deadline_s, collector and image_b as the list before it"
done
# A retry list may send nothing, so a later recreate false has no processes
# it can rely on: here the first list of a second file follows one.
printf '{"bucket": "mbt-ravel", "retry_timeout_s": 600, "lists": [{"label": "one", "shape": "single", "statements": [%s]}]}\n' "${RK_Q}" \
  >"${TMP}/rk-statements/recreate_retry_a.json"
rk_list_file recreate_retry_b "[{\"label\": \"two\", \"shape\": \"single\", \"server_deadline_s\": 600, \"recreate\": false, \"statements\": [${RK_Q}]}]"
rk_case readback_kept_recreate_retry --statements "${TMP}/rk-statements/recreate_retry_a.json" \
  --statements "${TMP}/rk-statements/recreate_retry_b.json"
rk_expect_refused readback_kept_recreate_retry 64
expect_err "readback_kept_recreate_retry: stderr names the rule" "list two: recreate false keeps the previous list's processes"

# FILL: a probe selector, and a query written by hand.
mkdir -p "${TMP}/rk-fill"
sed 's/instance=\\"i40\\"/instance=\\"FILL\\"/' "${TMP}/rk-statements/history-probes.json" >"${TMP}/rk-fill/history-probes.json"
printf '{"bucket": "mbt-ravel", "lists": [{"label": "w", "shape": "single", "statements": [{"expand": "readback-windows"}]}]}\n' \
  >"${TMP}/rk-fill/windows.json"
if grep -qF 'instance=\"FILL\"' "${TMP}/rk-fill/history-probes.json"; then
  pass "readback_kept_fill_selector: the fixture's samples.1 selector holds FILL"
else
  fail "readback_kept_fill_selector: the fixture holds no FILL: $(cat "${TMP}/rk-fill/history-probes.json")"
fi
rk_case readback_kept_fill_selector --statements "${TMP}/rk-fill/windows.json"
rk_expect_refused readback_kept_fill_selector 65
expect_err "readback_kept_fill_selector: stderr names the finding and the probe" "still holds FILL for 'samples.1'"
rk_list_file fill_query '[{"label": "one", "shape": "single", "statements": [
  {"id": "q", "kind": "promql-instant", "query": "count_over_time({__name__=\"FILL\"}[1d])"}]}]'
rk_case readback_kept_fill_query --statements "${TMP}/rk-statements/fill_query.json"
rk_expect_refused readback_kept_fill_query 65
expect_err "readback_kept_fill_query: stderr names the statement" "list one (q) still holds FILL"

# A kept bucket with nothing under t/ would compare an empty listing with an
# empty one; readonly-before refuses it before any list runs.
RK_T_LISTING_SAVED="${RK_T_LISTING}"
RK_T_LISTING="${TMP}/rk-t-listing-empty.json"
printf '{"Contents": []}\n' >"${RK_T_LISTING}"
rk_case readback_kept_empty_bucket --statements "${RK_ONE}"
RK_T_LISTING="${RK_T_LISTING_SAVED}"
expect_rc readback_kept_empty_bucket 70
expect_err "readback_kept_empty_bucket: stderr names t/" "readonly: s3://mbt-ravel lists no key under t/"
check "readback_kept_empty_bucket: readonly-before failed, no list ran" \
  'j("stamps.json")["failed_step"] == "readonly-before" and not os.path.exists(os.path.join(out, "one.results.jsonl"))'
expect_no_log "readback_kept_empty_bucket: no query service started" "docker-compose-up"

# passes: a list with passes 3 is three plan lists, x-p1 to x-p3; the later
# two keep the first's processes and only the first is probe-checked.
rk_list_file passes '[{"label": "x", "shape": "single", "passes": 3, "probe_check": true, "statements": [
  {"expand": "readback-windows"}]}]'
rk_case readback_kept_passes --statements "${TMP}/rk-statements/passes.json"
expect_rc readback_kept_passes 0
check "readback_kept_passes: three lists x-p1 to x-p3, six records each, probe-checked on x-p1 alone" \
  '[(l["label"], l["group"], l["pass"], l["recreate"], l["probe_check"], len(l["statements"])) for l in j("readback-kept.plan.json")["lists"]] == [("x-p1", "x", 1, True, True, 6), ("x-p2", "x", 2, False, False, 6), ("x-p3", "x", 3, False, False, 6)] and [j("stamps.json")["readback_kept"]["lists"][l]["results"]["record_count"] for l in ("x-p1", "x-p2", "x-p3")] == [6, 6, 6]'
check "readback_kept_passes: x-p2 and x-p3 kept x-p1's processes" \
  'isinstance(j("stamps.json")["readback_kept"]["lists"]["x-p1"]["recreated"], dict) and all(j("stamps.json")["readback_kept"]["lists"][l]["recreated"].startswith("no:") for l in ("x-p2", "x-p3"))'
if [ "$(grep -c '^docker-compose-up -d --no-deps --force-recreate ravel-server$' "${LOG}")" -eq 1 ]; then
  pass "readback_kept_passes: one compose up for the three passes"
else
  fail "readback_kept_passes: compose up lines: $(grep '^docker-compose-up' "${LOG}")"
fi
rk_list_file passes_six '[{"label": "x", "shape": "single", "passes": 6, "statements": [{"expand": "readback-windows"}]}]'
rk_case readback_kept_passes_six --statements "${TMP}/rk-statements/passes_six.json"
rk_expect_refused readback_kept_passes_six 64
expect_err "readback_kept_passes_six: stderr names the bound" "passes is an integer from 1 to 5"

# image_b: server b on RAVEL_IMAGE_B (b, the default) or on --ravel-image
# (same); a list recreated when it changes.
rk_list_file image_b "[{\"label\": \"on-b\", \"shape\": \"pair\", \"image_b\": \"b\", \"statements\": [${RK_Q}]},
  {\"label\": \"on-same\", \"shape\": \"pair\", \"image_b\": \"same\", \"statements\": [${RK_Q}]},
  {\"label\": \"default\", \"shape\": \"pair\", \"statements\": [${RK_Q}]}]"
RAVEL_IMAGE_B="${RK_IMAGE_B}" rk_case readback_kept_image_b --statements "${TMP}/rk-statements/image_b.json"
expect_rc readback_kept_image_b 0
check "readback_kept_image_b: b on RAVEL_IMAGE_B, same on --ravel-image, the default b" \
  '[j(f"{l}.overlay.yml")["services"]["ravel-server-b"]["image"] for l in ("on-b", "on-same", "default")] == ["ghcr.io/nofireai/ravel-server:other@sha256:" + "0" * 63 + "1", j("stamps.json")["ravel_image"]["reference"], "ghcr.io/nofireai/ravel-server:other@sha256:" + "0" * 63 + "1"] and "other" not in j("stamps.json")["ravel_image"]["reference"]'
rk_list_file image_b_single "[{\"label\": \"one\", \"shape\": \"single\", \"image_b\": \"same\", \"statements\": [${RK_Q}]}]"
rk_case readback_kept_image_b_single --statements "${TMP}/rk-statements/image_b_single.json"
rk_expect_refused readback_kept_image_b_single 64
expect_err "readback_kept_image_b_single: stderr names the rule" "image_b belongs to the pair shape"

# A droppable list that starts once time_limit_s since readonly-before has
# passed is recorded not run, every id once; at the limit itself it runs.
printf '%s\n' '{"bucket": "mbt-ravel", "time_limit_s": 60, "lists": [
  {"label": "first", "shape": "single", "statements": [{"id": "q", "kind": "promql-instant", "query": "count_over_time(m[5m])"}]},
  {"label": "later", "shape": "single", "droppable": true, "statements": [
    {"id": "q1", "kind": "promql-instant", "query": "count_over_time(m[5m])"},
    {"id": "q2", "kind": "promql-instant", "query": "count_over_time(n[5m])"}]},
  {"label": "last", "shape": "single", "droppable": true, "recreate": false, "statements": [
    {"id": "q3", "kind": "promql-instant", "query": "count_over_time(o[5m])"}]}]}' >"${TMP}/rk-statements/droppable.json"
STUB_CLOCK=1000000 STUB_RK_CLOCK_AFTER_UP=1000061 rk_case readback_kept_droppable_late --statements "${TMP}/rk-statements/droppable.json"
expect_rc readback_kept_droppable_late 0
check "readback_kept_droppable_late: later and last recorded not run, time limit, each id once" \
  '[(json.loads(l)["id"], json.loads(l)["class"], json.loads(l)["reason"]) for f in ("later", "last") for l in open(os.path.join(out, f + ".results.jsonl"))] == [("q1", "not-run", "not run, time limit"), ("q2", "not-run", "not run, time limit"), ("q3", "not-run", "not run, time limit")] and {l: j("stamps.json")["readback_kept"]["lists"][l]["results"]["classes"] for l in ("first", "later", "last")} == {"first": {"ok": 1}, "later": {"not-run": 2}, "last": {"not-run": 1}}'
if [ "$(grep -c '^docker-compose-up ' "${LOG}")" -eq 1 ] && [ "$(grep -c '/api/v1/query ' "${LOG}")" -eq 1 ]; then
  pass "readback_kept_droppable_late: one compose up and one query, both for first"
else
  fail "readback_kept_droppable_late: up and query lines: $(grep -E '^docker-compose-up |/api/v1/query ' "${LOG}")"
fi
STUB_CLOCK=1000000 STUB_RK_CLOCK_AFTER_UP=1000060 rk_case readback_kept_droppable_in_time --statements "${TMP}/rk-statements/droppable.json"
expect_rc readback_kept_droppable_in_time 0
check "readback_kept_droppable_in_time: at the limit itself every list runs" \
  '{l: j("stamps.json")["readback_kept"]["lists"][l]["results"]["classes"] for l in ("first", "later", "last")} == {"first": {"ok": 1}, "later": {"ok": 2}, "last": {"ok": 1}}'
printf '{"bucket": "mbt-ravel", "lists": [{"label": "one", "shape": "single", "droppable": true, "statements": [%s]}]}\n' "${RK_Q}" \
  >"${TMP}/rk-statements/droppable_no_limit.json"
rk_case readback_kept_droppable_no_limit --statements "${TMP}/rk-statements/droppable_no_limit.json"
rk_expect_refused readback_kept_droppable_no_limit 64

# retry_timeout_s: a statement that timed out in any pass of a list gets one
# record in LABEL-600s, at a 600 s server deadline and client timeout; one
# that answered gets none.
printf '%s\n' '{"bucket": "mbt-ravel", "retry_timeout_s": 600, "lists": [
  {"label": "l", "shape": "single", "passes": 2, "statements": [
    {"id": "slow", "kind": "promql-instant", "query": "count_over_time(slow[5m])"},
    {"id": "fast", "kind": "promql-instant", "query": "count_over_time(fast[5m])"}]}]}' >"${TMP}/rk-statements/retry.json"
STUB_RK_TIMEOUT_MATCH=slow rk_case readback_kept_retry --statements "${TMP}/rk-statements/retry.json"
expect_rc readback_kept_retry 0
check "readback_kept_retry: slow timed out in both passes, fast answered" \
  '[(json.loads(l)["id"], json.loads(l)["class"]) for p in ("l-p1", "l-p2") for l in open(os.path.join(out, p + ".results.jsonl"))] == [("slow", "timeout"), ("fast", "ok"), ("slow", "timeout"), ("fast", "ok")]'
check "readback_kept_retry: l-600s holds exactly one record, slow's, answered" \
  '[(json.loads(l)["id"], json.loads(l)["class"]) for l in open(os.path.join(out, "l-600s.results.jsonl"))] == [("slow", "ok")] and j("stamps.json")["readback_kept"]["lists"]["l-600s"]["retry"] == {"of": ["l-p1", "l-p2"], "timed_out": ["slow"], "selected": ["slow"], "covered": {}}'
check "readback_kept_retry: l-600s at a 600 s server deadline and client timeout" \
  '(lambda c: c[c.index("--gc-max-query-duration") + 1] == "600s")(j("l-600s.overlay.yml")["services"]["ravel-server"]["command"]) and [s["client_timeout_s"] for s in j("readback-kept.plan.json")["lists"][2]["statements"]] == [600]'
if [ "$(grep -c '^curl-timeout 120$' "${LOG}")" -eq 2 ]; then
  pass "readback_kept_retry: two client timeouts at 120 s, none at 600 s"
else
  fail "readback_kept_retry: timeouts: $(grep '^curl-timeout' "${LOG}")"
fi
rk_case readback_kept_retry_none --statements "${TMP}/rk-statements/retry.json"
expect_rc readback_kept_retry_none 0
check "readback_kept_retry_none: nothing timed out, l-600s not needed and sends nothing" \
  'j("stamps.json")["readback_kept"]["lists"]["l-600s"]["results"]["record_count"] == 0 and not os.path.exists(os.path.join(out, "l-600s.results.jsonl")) and not os.path.exists(os.path.join(out, "l-600s.overlay.yml"))'
# A statement the file already sends at 600 s on the same shape has its pass.
printf '%s\n' '{"bucket": "mbt-ravel", "retry_timeout_s": 600, "lists": [
  {"label": "l", "shape": "single", "statements": [{"id": "slow", "kind": "promql-instant", "query": "count_over_time(slow[5m])"}]},
  {"label": "long", "shape": "single", "server_deadline_s": 600, "statements": [
    {"id": "slow", "kind": "promql-instant", "query": "count_over_time(slow[5m])", "client_timeout_s": 600}]}]}' \
  >"${TMP}/rk-statements/retry_covered.json"
STUB_RK_TIMEOUT_MATCH=slow rk_case readback_kept_retry_covered --statements "${TMP}/rk-statements/retry_covered.json"
expect_rc readback_kept_retry_covered 0
check "readback_kept_retry_covered: slow covered by long, no retry of long, l-600s sends nothing" \
  '[l["label"] for l in j("readback-kept.plan.json")["lists"]] == ["l", "long", "l-600s"] and j("stamps.json")["readback_kept"]["lists"]["l-600s"]["retry"]["covered"] == {"slow": "long"} and j("stamps.json")["readback_kept"]["lists"]["l-600s"]["retry"]["selected"] == [] and j("stamps.json")["readback_kept"]["lists"]["long"]["results"]["classes"] == {"ok": 1}'

# --- readback_kept: query ids, timing blocks and diagnostic records (#4820)
#
# rk_assert and RK_SEED are defined beside rk_case.
mkdir -p "${TMP}/rk-blocks"
# A full block: two slices, the second unreported with null worker fields,
# the wire union not yet measured, otherMs a real 0, keys the projection
# leaves out (a slice's extra, futureField).
cat >"${TMP}/rk-blocks/full.json" <<'JSON'
{"queryId": "set-by-the-stub", "route": "fanout", "wallMs": 812.5, "otherMs": 0,
 "stages": {"admissionMs": 0.125, "resolveMs": 10.0, "fetchMs": 700.0, "foldMs": 50.25, "evaluateMs": 40.0,
            "auditMs": 0.0, "encodeMs": 12.0},
 "snapshot": {"l0Segments": 2, "l1Parts": 3},
 "segmentsPredicted": 5, "segmentsOpened": 5, "seriesFolded": 12, "samplesFolded": 1452,
 "peakReservedBytes": 1048576, "timerReads": 72,
 "phases": {"resolve": {"busyMs": 10.0, "unionMs": 10.0, "waitMs": null, "computeMs": null},
            "probe": {"busyMs": 300.5, "unionMs": 120.0, "waitMs": 20.0, "computeMs": 80.0}},
 "fanout": {"wireUnionMs": null, "slicesOmitted": 0, "slices": [
   {"index": 0, "worker": "ravel-worker-1", "status": "ok", "reported": true, "wallMs": 600.0,
    "firstFrameMs": null, "reduceMs": 30.5, "workerPeakReservedBytes": 2097152, "extra": 1},
   {"index": 1, "worker": null, "status": "ok", "reported": false, "wallMs": 590.0,
    "firstFrameMs": null, "reduceMs": null, "workerPeakReservedBytes": null}]},
 "futureField": {"x": 1}}
JSON
# Nulls and absences: probe computeMs null and waitMs absent, no stages, the
# wire union null, slice 0's reduceMs null, slice 1 unreported.
cat >"${TMP}/rk-blocks/nulls.json" <<'JSON'
{"queryId": "set-by-the-stub", "route": "fanout", "wallMs": 99.5, "otherMs": 0,
 "seriesFolded": 7, "samplesFolded": 840,
 "phases": {"probe": {"busyMs": 40.0, "unionMs": 30.0, "computeMs": null}},
 "fanout": {"wireUnionMs": null, "slicesOmitted": 2, "slices": [
   {"index": 0, "worker": "ravel-worker-2", "status": "ok", "reported": true, "wallMs": 80.0,
    "firstFrameMs": 12.0, "reduceMs": null, "workerPeakReservedBytes": 4096},
   {"index": 1, "worker": null, "status": "timeout", "reported": false, "wallMs": 90.0,
    "firstFrameMs": null, "reduceMs": null, "workerPeakReservedBytes": null}]}}
JSON
# The record a timed-out statement leaves: the counts #4843 zeroes, the
# phases entry beside the block.
cat >"${TMP}/rk-blocks/record.json" <<'JSON'
{"queryId": "set-by-the-stub", "tenant": "9f3c", "endpoint": "query", "status": "timeout", "errorType": "timeout",
 "inFlightStage": "fetch", "inFlightMs": 1987.25,
 "timings": {"queryId": "set-by-the-stub", "route": "local", "wallMs": 2001.5, "otherMs": 0.75,
             "stages": {"foldMs": 0.0, "evaluateMs": 0.0, "fetchMs": 1990.0},
             "segmentsOpened": 0, "seriesFolded": 0, "samplesFolded": 0,
             "phases": {"probe": {"busyMs": 1500.0, "unionMs": 1200.0, "waitMs": 300.0, "computeMs": 700.0}}},
 "phases": {"probe": {"getRequests": 41, "getBytes": 1048576}}}
JSON

# readback_kept_query_id_timings: ids derived from a fixed seed, sent for the
# instant and range statements alone, each answer's block kept whole in the
# sidecar and projected into the record.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMINGS="${TMP}/rk-blocks/full.json" \
  rk_case readback_kept_query_id_timings --statements "${RK_ONE}"
expect_rc readback_kept_query_id_timings 0
rk_assert "readback_kept_query_id_timings: ids sent for rate and count-instant alone, each the derivation of the seed, label one and the id" <<'PY'
sent = [l.split(" ", 1)[1] for l in lines() if l.startswith("curl-qid ")]
assert sent == [derive(SEED, "one", "rate"), derive(SEED, "one", "count-instant")], sent
r = recs("one")
for sid in ("rate", "count-instant"):
    assert r[sid]["query_id"] == derive(SEED, "one", sid), r[sid]
    assert r[sid]["query_id_header"] == r[sid]["query_id"] and r[sid]["query_id_check"] == "equal", r[sid]
    assert r[sid]["diagnostic"] == {"source": "response", "fetch": None, "record_status": None, "ungraded": [],
                                    "ungraded_reason": None}, r[sid]["diagnostic"]
for sid in ("series", "pairs-sql"):
    assert r[sid]["query_id"] is None and r[sid]["query_id_check"] is None and r[sid]["timings"] is None, r[sid]
    assert r[sid]["diagnostic"]["source"] == "not-instrumented", r[sid]
# pairs-flight sends its id as metadata through the bin, not in a header.
x = r["pairs-flight"]
assert x["query_id"] == derive(SEED, "one", "pairs-flight") and x["query_id_header"] is None and x["timings"] is None, x
assert x["query_id_check"] == "equal" and x["diagnostic"]["source"] == "figures-line", x
assert [l for l in lines() if l.startswith("flight-bin ")][0].split(" --query-id ")[1].split(" ")[0] == x["query_id"]
PY
rk_assert "readback_kept_query_id_timings: each projection the exact expected dict, nothing absent" "${TMP}/rk-blocks/full.json" <<'PY'
block = json.load(open(ARGS[0]))
r = recs("one")
for sid in ("rate", "count-instant"):
    want = {"queryId": derive(SEED, "one", sid), "route": "fanout", "wallMs": 812.5, "otherMs": 0,
            "seriesFolded": 12, "samplesFolded": 1452, "stages": {"foldMs": 50.25, "evaluateMs": 40.0},
            "phases": {"probe": {"busyMs": 300.5, "unionMs": 120.0, "waitMs": 20.0, "computeMs": 80.0}},
            "fanout": {"wireUnionMs": None, "slicesOmitted": 0, "slices": [
                {"index": 0, "worker": "ravel-worker-1", "status": "ok", "reported": True, "wallMs": 600.0,
                 "firstFrameMs": None, "reduceMs": 30.5, "workerPeakReservedBytes": 2097152},
                {"index": 1, "worker": None, "status": "ok", "reported": False, "wallMs": 590.0,
                 "firstFrameMs": None, "reduceMs": None, "workerPeakReservedBytes": None}]}}
    assert r[sid]["timings"] == want, (sid, r[sid]["timings"])
    assert r[sid]["timings_absent"] == [], r[sid]["timings_absent"]
    assert isinstance(r[sid]["timings"]["otherMs"], int) and r[sid]["timings"]["otherMs"] == 0
PY
rk_assert "readback_kept_query_id_timings: the sidecar holds each block whole, one line per instant and range record" "${TMP}/rk-blocks/full.json" <<'PY'
block = json.load(open(ARGS[0]))
s = side("one")
assert [x["id"] for x in s] == ["rate", "count-instant", "pairs-flight"], s
assert s[2]["source"] == "figures-line" and "timings" not in s[2], s[2]
for x in s[:2]:
    assert x["timings"] == dict(block, queryId=derive(SEED, "one", x["id"])), x
    assert x["source"] == "response" and x["record"] is None and x["query_id"] == x["query_id_header"] == derive(SEED, "one", x["id"]), x
PY
rk_assert "readback_kept_query_id_timings: the stamped records carry the same timings, the seed and the diagnostics verdict stamped" <<'PY'
r, st, rk = recs("one"), stamped("one"), j("stamps.json")["readback_kept"]
for sid in r:
    assert st[sid]["timings"] == r[sid]["timings"] and st[sid]["query_id"] == r[sid]["query_id"], sid
    assert st[sid]["query_id_check"] == r[sid]["query_id_check"], sid
assert st["rate"]["diagnostic"] == {"source": "response", "fetch_outcome": None, "fetch_tries": None,
                                    "record_status": None, "ungraded": []}, st["rate"]["diagnostic"]
q = rk["query_id"]
assert q["seed"] == SEED and q["seed_source"] == "METRICSBENCH_QUERY_ID_SEED", q
assert q["kinds"] == ["promql-instant", "promql-range", "flight-sql"] and "sha256" in q["derivation"], q
assert j("stamps.json")["readback_kept"]["lists"]["one"]["results"]["diagnostics"] == {
    "by_source": {"response": 2, "not-instrumented": 2, "figures-line": 1}, "by_query_id_check": {"equal": 3}}, rk["lists"]["one"]["results"]
d = rk["diagnostics"]
assert d["verdict"] == "passed" and d["instrumented_records"] == 3 and d["sidecar_lines"] == 3, d
assert "diagnostics" not in j("stamps.json")["steps_completed"], j("stamps.json")["steps_completed"]
assert d["missing"] == d["absent"] == d["mismatch"] == [] and d["flight"] == {}, d
PY
rk_qid_first="$(grep '^curl-qid ' "${LOG}")"
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" rk_case readback_kept_query_id_same_seed --statements "${RK_ONE}"
expect_rc readback_kept_query_id_same_seed 0
if [ -n "${rk_qid_first}" ] && [ "$(grep '^curl-qid ' "${LOG}")" = "${rk_qid_first}" ]; then
  pass "readback_kept_query_id_same_seed: the same seed and file send the same ids"
else
  fail "readback_kept_query_id_same_seed: ids $(grep '^curl-qid ' "${LOG}"), first run ${rk_qid_first}"
fi
METRICSBENCH_QUERY_ID_SEED=XYZ rk_case readback_kept_query_id_bad_seed --statements "${RK_ONE}"
rk_expect_refused readback_kept_query_id_bad_seed 65
expect_err "readback_kept_query_id_bad_seed: stderr names the seed" "METRICSBENCH_QUERY_ID_SEED 'XYZ' is not 32 lowercase hex digits"
rk_case readback_kept_query_id_random --statements "${RK_ONE}"
expect_rc readback_kept_query_id_random 0
rk_assert "readback_kept_query_id_random: seed_source random, 32 lowercase hex, other ids, derived from it" <<'PY'
q = j("stamps.json")["readback_kept"]["query_id"]
assert q["seed_source"] == "random" and re.fullmatch(r"[0-9a-f]{32}", q["seed"]) and q["seed"] != SEED, q
sent = [l.split(" ", 1)[1] for l in lines() if l.startswith("curl-qid ")]
assert sent == [derive(q["seed"], "one", "rate"), derive(q["seed"], "one", "count-instant")], sent
assert derive(SEED, "one", "rate") not in sent, sent
PY

# a_timeout_records_the_server_diagnostic (ADR-4802's acceptance test): a
# timed-out statement's server record fetched by its id, each fetch outcome.
# (a) the client gives up; the first try finds the record.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMEOUT_MATCH=count_over_time STUB_RK_RECORD_SEQ=200 \
  STUB_RK_RECORD="${TMP}/rk-blocks/record.json" rk_case a_timeout_records_the_server_diagnostic --statements "${RK_ONE}"
expect_rc a_timeout_records_the_server_diagnostic 0
rk_assert "a_timeout_records_the_server_diagnostic: one try found the record, source server-record, status timeout" <<'PY'
r = recs("one")["count-instant"]
d = r["diagnostic"]
assert r["class"] == "timeout" and r["timeout_by"] == "client", r
assert d["source"] == "server-record" and d["record_status"] == "timeout", d
assert d["fetch"] == {"outcome": "found", "tries": [{"try": 1, "http_status": 200, "curl_exit": 0, "error_type": None}]}, d
assert r["query_id_check"] == "no-response" and r["query_id_header"] is None, r
assert [l for l in lines() if l.startswith("curl-diag ")] == ["curl-diag 1 200"], lines()
qid = derive(SEED, "one", "count-instant")
assert f"curl-req GET http://127.0.0.1:4318/api/v1/query_diagnostics/{qid}" in lines()
PY
rk_assert "a_timeout_records_the_server_diagnostic: the sidecar holds the record whole, phases included" "${TMP}/rk-blocks/record.json" <<'PY'
want = json.load(open(ARGS[0]))
qid = derive(SEED, "one", "count-instant")
want["queryId"] = want["timings"]["queryId"] = qid
x = [s for s in side("one") if s["id"] == "count-instant"]
assert len(x) == 1 and x[0]["record"] == want and x[0]["record"]["phases"] == {"probe": {"getRequests": 41, "getBytes": 1048576}}, x
assert x[0]["timings"] == want["timings"] and x[0]["source"] == "server-record" and x[0]["query_id"] == qid, x
PY
rk_assert "a_timeout_records_the_server_diagnostic: the projection holds the record's timings less the counts #4843 zeroes" <<'PY'
r = recs("one")["count-instant"]
assert r["timings"] == {"queryId": derive(SEED, "one", "count-instant"), "route": "local", "wallMs": 2001.5, "otherMs": 0.75,
                        "stages": {"foldMs": 0.0, "evaluateMs": 0.0},
                        "phases": {"probe": {"busyMs": 1500.0, "unionMs": 1200.0, "waitMs": 300.0, "computeMs": 700.0}}}, r["timings"]
assert "seriesFolded" not in r["timings"] and "samplesFolded" not in r["timings"], r["timings"]
assert r["diagnostic"]["ungraded"] == ["samplesFolded", "seriesFolded"], r["diagnostic"]
assert "#4843" in r["diagnostic"]["ungraded_reason"] and "read 0" in r["diagnostic"]["ungraded_reason"] and \
    "read null unless the fold completed" in r["diagnostic"]["ungraded_reason"], r["diagnostic"]
assert r["timings_absent"] == ["fanout.wireUnionMs", "fanout.slicesOmitted", "fanout.slices"], r["timings_absent"]
s = stamped("one")["count-instant"]
assert s["timings"] == r["timings"] and s["diagnostic"] == {"source": "server-record", "fetch_outcome": "found",
    "fetch_tries": 1, "record_status": "timeout", "ungraded": ["samplesFolded", "seriesFolded"]}, s
assert j("stamps.json")["readback_kept"]["readonly"]["verdict"].startswith("unchanged")
assert j("stamps.json")["readback_kept"]["diagnostics"]["verdict"] == "passed"
PY
rk_assert "a_timeout_records_the_server_diagnostic: every request toward a server is on the allow-list, none with -X" <<'PY'
allowed = re.compile(r"curl-req (GET /api/v1/status/buildinfo|GET /metrics|GET /api/v1/query|GET /api/v1/query_range"
                     r"|GET /api/v1/series|POST /api/v1/sql|GET /api/v1/query_diagnostics/[0-9a-f]{32})")
reqs = [l for l in lines() if l.startswith("curl-req ")]
toward = [l for l in reqs if re.match(r"curl-req \S+ http://127\.0\.0\.1:43(18|19)/", l)]
assert toward and len(toward) == len([l for l in reqs if "imds.invalid" not in l]), reqs
bad = [l for l in toward if not allowed.fullmatch(re.sub(r"http://127\.0\.0\.1:43(18|19)", "", l))]
assert not bad, bad
assert any("query_diagnostics" in l for l in toward) and any(l.startswith("curl-req POST ") for l in toward), toward
PY
rk_sleeps_a="$(grep -cx 'stubsleep 1' "${LOG}")"
# (b) found on the third try, a second apart.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMEOUT_MATCH=count_over_time STUB_RK_RECORD_SEQ="404 404 200" \
  rk_case a_timeout_records_the_server_diagnostic_third_try --statements "${RK_ONE}"
expect_rc a_timeout_records_the_server_diagnostic_third_try 0
rk_assert "a_timeout_records_the_server_diagnostic_third_try: found on try 3, two waits between the tries, two more in all" "${rk_sleeps_a}" <<'PY'
d = recs("one")["count-instant"]["diagnostic"]
assert d["source"] == "server-record" and d["fetch"]["outcome"] == "found", d
assert [(t["try"], t["http_status"]) for t in d["fetch"]["tries"]] == [(1, 404), (2, 404), (3, 200)], d
assert between("curl-diag ", "stubsleep 1") == 2, lines()
assert sum(1 for l in lines() if l == "stubsleep 1") == int(ARGS[0]) + 2, (ARGS, lines())
PY
# (c) never found: ten tries, nine waits, source missing, step diagnostics
# fails once every list ran, and the after-check still runs.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMEOUT_MATCH=count_over_time STUB_RK_RECORD_SEQ=404 \
  rk_case a_timeout_records_the_server_diagnostic_not_found --statements "${RK_ONE}"
expect_rc a_timeout_records_the_server_diagnostic_not_found 70
expect_err "a_timeout_records_the_server_diagnostic_not_found: stderr names step diagnostics and one/count-instant" "step diagnostics failed: failed: 1 timed-out statements with no server record (source missing); first: one/count-instant"
rk_assert "a_timeout_records_the_server_diagnostic_not_found: ten tries, nine waits, not_found, missing, the record once" "${rk_sleeps_a}" <<'PY'
rows = [x for x in jl("one.results.jsonl") if x["id"] == "count-instant"]
assert len(rows) == 1, rows
d = rows[0]["diagnostic"]
assert d["source"] == "missing" and d["fetch"]["outcome"] == "not_found" and d["record_status"] is None, d
assert [t["try"] for t in d["fetch"]["tries"]] == list(range(1, 11)) and {t["http_status"] for t in d["fetch"]["tries"]} == {404}, d
assert d["fetch"]["tries"][-1]["error_type"] == "not_found", d
assert rows[0]["timings"] is None and rows[0]["timings_absent"] is None, rows[0]
assert len([l for l in lines() if l.startswith("curl-diag ")]) == 10 and between("curl-diag ", "stubsleep 1") == 9, lines()
assert sum(1 for l in lines() if l == "stubsleep 1") == int(ARGS[0]) + 9
st = j("stamps.json")
assert st["failed_step"] == "diagnostics" and st["exit_code"] == 70, st["failed_step"]
assert st["readback_kept"]["diagnostics"]["missing"] == ["one/count-instant"], st["readback_kept"]["diagnostics"]
assert st["readback_kept"]["readonly"]["verdict"].startswith("unchanged") and "readonly-after" in st["steps_completed"]
assert stamped("one")["count-instant"]["diagnostic"]["fetch_tries"] == 10
PY
# (d) a refused credential ends the tries at once.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMEOUT_MATCH=count_over_time STUB_RK_RECORD_SEQ=401 \
  rk_case a_timeout_records_the_server_diagnostic_unauthorized --statements "${RK_ONE}"
expect_rc a_timeout_records_the_server_diagnostic_unauthorized 70
rk_assert "a_timeout_records_the_server_diagnostic_unauthorized: one try, unauthorized, missing" <<'PY'
d = recs("one")["count-instant"]["diagnostic"]
assert d["source"] == "missing" and d["fetch"]["outcome"] == "unauthorized" and len(d["fetch"]["tries"]) == 1, d
assert j("stamps.json")["failed_step"] == "diagnostics"
PY
# (e) the route never answers.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMEOUT_MATCH=count_over_time STUB_RK_RECORD_SEQ=t \
  rk_case a_timeout_records_the_server_diagnostic_transport --statements "${RK_ONE}"
expect_rc a_timeout_records_the_server_diagnostic_transport 70
rk_assert "a_timeout_records_the_server_diagnostic_transport: ten tries, transport_error, missing" <<'PY'
d = recs("one")["count-instant"]["diagnostic"]
assert d["source"] == "missing" and d["fetch"]["outcome"] == "transport_error", d
assert [(t["http_status"], t["curl_exit"]) for t in d["fetch"]["tries"]] == [(None, 7)] * 10, d
PY
# (f) the server's own deadline: a 504 that names the id.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_504_MATCH=count_over_time STUB_RK_RECORD_SEQ=200 \
  rk_case a_timeout_records_the_server_diagnostic_server_504 --statements "${RK_ONE}"
expect_rc a_timeout_records_the_server_diagnostic_server_504 0
rk_assert "a_timeout_records_the_server_diagnostic_server_504: timeout by server, the header checked equal, one try, server-record" <<'PY'
r = recs("one")["count-instant"]
d = r["diagnostic"]
assert r["class"] == "timeout" and r["timeout_by"] == "server" and r["http_status"] == 504, r
assert r["query_id_check"] == "equal" and r["query_id_header"] == derive(SEED, "one", "count-instant"), r
assert d["source"] == "server-record" and d["fetch"]["outcome"] == "found" and len(d["fetch"]["tries"]) == 1, d
PY

# readback_kept_query_id_mismatch: a header, or a block, naming another id.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_QID=other rk_case readback_kept_query_id_mismatch --statements "${RK_ONE}"
expect_rc readback_kept_query_id_mismatch 70
expect_err "readback_kept_query_id_mismatch: stderr names both statements" "2 query ids that differ (query_id_check mismatch); first: one/rate, one/count-instant"
rk_assert "readback_kept_query_id_mismatch: both records mismatch, the header kept as answered" <<'PY'
r = recs("one")
for sid in ("rate", "count-instant"):
    assert r[sid]["query_id_check"] == "mismatch" and r[sid]["query_id_header"] == "f" * 32, r[sid]
assert j("stamps.json")["readback_kept"]["diagnostics"]["mismatch"] == ["one/rate", "one/count-instant"]
assert j("stamps.json")["failed_step"] == "diagnostics"
PY
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_BLOCK_QID=other rk_case readback_kept_query_id_block_mismatch --statements "${RK_ONE}"
expect_rc readback_kept_query_id_block_mismatch 70
rk_assert "readback_kept_query_id_block_mismatch: the header echoes, the block names another id: mismatch" <<'PY'
r = recs("one")
for sid in ("rate", "count-instant"):
    assert r[sid]["query_id_header"] == r[sid]["query_id"] and r[sid]["timings"]["queryId"] == "f" * 32, r[sid]
    assert r[sid]["query_id_check"] == "mismatch", r[sid]
assert j("stamps.json")["failed_step"] == "diagnostics"
PY

# readback_kept_timings_nulls: null is kept as null, an absent path is left
# out and named, and neither becomes 0.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMINGS="${TMP}/rk-blocks/nulls.json" \
  rk_case readback_kept_timings_nulls --statements "${RK_ONE}"
expect_rc readback_kept_timings_nulls 0
rk_assert "readback_kept_timings_nulls: the exact projection, nulls present as None, the absent paths named" <<'PY'
r, st = recs("one"), stamped("one")
for sid in ("rate", "count-instant"):
    t = r[sid]["timings"]
    want = {"queryId": derive(SEED, "one", sid), "route": "fanout", "wallMs": 99.5, "otherMs": 0,
            "seriesFolded": 7, "samplesFolded": 840,
            "phases": {"probe": {"busyMs": 40.0, "unionMs": 30.0, "computeMs": None}},
            "fanout": {"wireUnionMs": None, "slicesOmitted": 2, "slices": [
                {"index": 0, "worker": "ravel-worker-2", "status": "ok", "reported": True, "wallMs": 80.0,
                 "firstFrameMs": 12.0, "reduceMs": None, "workerPeakReservedBytes": 4096},
                {"index": 1, "worker": None, "status": "timeout", "reported": False, "wallMs": 90.0,
                 "firstFrameMs": None, "reduceMs": None, "workerPeakReservedBytes": None}]}}
    assert t == want, (sid, t)
    assert "computeMs" in t["phases"]["probe"] and t["phases"]["probe"]["computeMs"] is None
    assert "waitMs" not in t["phases"]["probe"] and "stages" not in t, t
    assert t["fanout"]["slices"][0]["reduceMs"] is None and t["fanout"]["wireUnionMs"] is None
    assert r[sid]["timings_absent"] == ["stages.foldMs", "stages.evaluateMs", "phases.probe.waitMs"], r[sid]["timings_absent"]
    assert st[sid]["timings"] == t, st[sid]
PY

# readback_kept_uninstrumented: a target running an image without the
# instrument is still sent its id, but nothing is expected back from it.
rk_list_file uninstrumented '[{"label": "ab", "shape": "pair", "uninstrumented": ["b"], "statements": [
  {"id": "on-a", "kind": "promql-instant", "query": "count_over_time(m[5m])"},
  {"id": "on-b", "kind": "promql-instant", "target": "b", "query": "count_over_time(m[5m])"},
  {"id": "slow-b", "kind": "promql-range", "target": "b", "query": "count_over_time(slow[5m])", "range_ms": 600000, "step_ms": 60000}]}]'
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_UNINSTRUMENTED_PORT=4319 STUB_RK_TIMEOUT_MATCH=slow \
  rk_case readback_kept_uninstrumented --statements "${TMP}/rk-statements/uninstrumented.json"
expect_rc readback_kept_uninstrumented 0
rk_assert "readback_kept_uninstrumented: b's records sent their ids, not-instrumented and not-echoed, no record fetched" <<'PY'
r = recs("ab")
sent = [l.split(" ", 1)[1] for l in lines() if l.startswith("curl-qid ")]
assert sent == [derive(SEED, "ab", s) for s in ("on-a", "on-b", "slow-b")], sent
assert r["on-a"]["diagnostic"]["source"] == "response" and r["on-a"]["query_id_check"] == "equal", r["on-a"]
assert r["on-b"]["diagnostic"]["source"] == "not-instrumented" and r["on-b"]["query_id_check"] == "not-echoed", r["on-b"]
assert r["on-b"]["timings"] is None and r["on-b"]["query_id"] == derive(SEED, "ab", "on-b"), r["on-b"]
assert r["slow-b"]["class"] == "timeout" and r["slow-b"]["diagnostic"]["source"] == "not-instrumented", r["slow-b"]
assert r["slow-b"]["diagnostic"]["fetch"] is None and not any(l.startswith("curl-diag ") for l in lines())
assert [x["id"] for x in side("ab")] == ["on-a", "on-b", "slow-b"]
assert j("readback-kept.plan.json")["lists"][0]["uninstrumented"] == ["b"]
d = j("stamps.json")["readback_kept"]["diagnostics"]
assert d["verdict"] == "passed" and d["instrumented_records"] == 1 and d["by_source"] == {"response": 1, "not-instrumented": 2}, d
PY
rk_list_file instrumented_b '[{"label": "ab", "shape": "pair", "statements": [
  {"id": "on-a", "kind": "promql-instant", "query": "count_over_time(m[5m])"},
  {"id": "on-b", "kind": "promql-instant", "target": "b", "query": "count_over_time(m[5m])"},
  {"id": "slow-b", "kind": "promql-range", "target": "b", "query": "count_over_time(slow[5m])", "range_ms": 600000, "step_ms": 60000}]}]'
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_UNINSTRUMENTED_PORT=4319 STUB_RK_TIMEOUT_MATCH=slow \
  rk_case readback_kept_uninstrumented_undeclared --statements "${TMP}/rk-statements/instrumented_b.json"
expect_rc readback_kept_uninstrumented_undeclared 70
expect_err "readback_kept_uninstrumented_undeclared: stderr names both of b's statements" "first: ab/slow-b, ab/on-b"
rk_assert "readback_kept_uninstrumented_undeclared: on-b absent, slow-b missing after ten tries of a plain 404" <<'PY'
r = recs("ab")
assert r["on-b"]["diagnostic"]["source"] == "absent" and r["on-b"]["query_id_check"] == "not-echoed", r["on-b"]
d = r["slow-b"]["diagnostic"]
assert d["source"] == "missing" and d["fetch"]["outcome"] == "not_found" and len(d["fetch"]["tries"]) == 10, d
assert d["fetch"]["tries"][-1]["error_type"] is None, d
s = j("stamps.json")["readback_kept"]["diagnostics"]
assert s["absent"] == ["ab/on-b"] and s["missing"] == ["ab/slow-b"], s
PY
rk_list_file uninstrumented_single "[{\"label\": \"one\", \"shape\": \"single\", \"uninstrumented\": [\"b\"], \"statements\": [${RK_Q}]}]"
rk_case readback_kept_uninstrumented_single --statements "${TMP}/rk-statements/uninstrumented_single.json"
rk_expect_refused readback_kept_uninstrumented_single 64
expect_err "readback_kept_uninstrumented_single: stderr names the rule" "uninstrumented b needs shape pair"
rk_list_file uninstrumented_c "[{\"label\": \"one\", \"shape\": \"pair\", \"uninstrumented\": [\"c\"], \"statements\": [${RK_Q}]}]"
rk_case readback_kept_uninstrumented_c --statements "${TMP}/rk-statements/uninstrumented_c.json"
rk_expect_refused readback_kept_uninstrumented_c 64
expect_err "readback_kept_uninstrumented_c: stderr names the rule" "uninstrumented is a list of distinct targets a and b"

# readback_kept_diagnostics_flag_refused: the ring stays on its default; the
# flag that turns it off is refused like any flag outside the allow-list.
RAVEL_SERVER_EXTRA_FLAGS="--query-diagnostics-max-bytes 0" rk_case readback_kept_diagnostics_flag_refused --statements "${RK_ONE}"
rk_expect_refused readback_kept_diagnostics_flag_refused 65
expect_err "readback_kept_diagnostics_flag_refused: stderr names the flag" "--readback-kept with --query-diagnostics-max-bytes in RAVEL_SERVER_EXTRA_FLAGS"
RAVEL_SERVER_B_EXTRA_FLAGS="--query-diagnostics-max-bytes 0" rk_case readback_kept_diagnostics_flag_refused_b --statements "${RK_ONE}"
rk_expect_refused readback_kept_diagnostics_flag_refused_b 65
expect_err "readback_kept_diagnostics_flag_refused_b: stderr names the flag in server b's variable" "--readback-kept with --query-diagnostics-max-bytes in RAVEL_SERVER_B_EXTRA_FLAGS"
expect_err "readback_kept_diagnostics_flag_refused_b: and the two flags server b takes" \
  "a query process there takes only --otlp-trace-endpoint URL and --gc-max-query-duration DURATION, so"
# readback_kept_listen_grpc_refused: a listener flag is outside the allow-list.
RAVEL_SERVER_EXTRA_FLAGS="--listen-grpc 0.0.0.0:4317" rk_case readback_kept_listen_grpc_refused --statements "${RK_ONE}"
rk_expect_refused readback_kept_listen_grpc_refused 65
expect_err "readback_kept_listen_grpc_refused: stderr names the flag" "--readback-kept with --listen-grpc in RAVEL_SERVER_EXTRA_FLAGS"

# readback_kept_b_read_permits: a pair list's server_b_read_permits sets the
# read gate's permits on that list's server b alone; server a never sees them.
RK_AB_STATEMENTS='{"id": "on-a", "kind": "promql-instant", "query": "count_over_time(m[5m])"},
  {"id": "on-b", "kind": "promql-instant", "target": "b", "query": "count_over_time(m[5m])"}'
rk_list_file read_permits "[{\"label\": \"gate\", \"shape\": \"pair\", \"server_b_read_permits\": 2, \"statements\": [
  ${RK_AB_STATEMENTS}]}]"
rk_case readback_kept_b_read_permits --statements "${TMP}/rk-statements/read_permits.json"
expect_rc readback_kept_b_read_permits 0
rk_assert "readback_kept_b_read_permits: server b's command is ravel.yml's, --mode query, then the pair once; server a's has none; stamped; unchanged" \
  "${HERE}/../ravel.yml" <<'PY'
text = open(ARGS[0]).read().splitlines()
at = text.index("  ravel-server:")
at = next(i for i in range(at + 1, len(text)) if text[i].rstrip() == "    command:")
items = []
for line in text[at + 1:]:
    if not line.strip() or line.strip().startswith("#"):
        continue
    if not line.startswith("      - "):
        break
    items.append(line[len("      - "):].strip('"'))
assert "--cpu-gate-read-permits" not in items and "all" in items, items
want = ["query" if i > 0 and items[i - 1] == "--mode" else v for i, v in enumerate(items)] + ["--cpu-gate-read-permits", "2"]
svc = j("gate.overlay.yml")["services"]
b, a = svc["ravel-server-b"]["command"], svc["ravel-server"]["command"]
assert b == want, b
assert not any(v.startswith("--cpu-gate-read-permits") for v in a), a
assert [l["server_b_read_permits"] for l in j("readback-kept.plan.json")["lists"]] == [2], j("readback-kept.plan.json")["lists"]
rk = j("stamps.json")["readback_kept"]
assert rk["lists"]["gate"]["server_b_read_permits"] == 2, rk["lists"]["gate"]
assert rk["server_b_extra_flags"] == "" and rk["server_extra_flags"] == "", rk
assert rk["readonly"]["verdict"].startswith("unchanged"), rk["readonly"]
PY
# readback_kept_read_permits_other_pair: a second pair list, recreated, that
# does not name the field gets ravel.yml's command on server b.
rk_list_file read_permits_other_pair "[{\"label\": \"gate\", \"shape\": \"pair\", \"server_b_read_permits\": 2, \"statements\": [
  ${RK_AB_STATEMENTS}]},
  {\"label\": \"plain\", \"shape\": \"pair\", \"recreate\": true, \"statements\": [${RK_AB_STATEMENTS}]}]"
rk_case readback_kept_read_permits_other_pair --statements "${TMP}/rk-statements/read_permits_other_pair.json"
expect_rc readback_kept_read_permits_other_pair 0
rk_assert "readback_kept_read_permits_other_pair: the second list's server b carries no permits, the first's carries them once" <<'PY'
g = j("gate.overlay.yml")["services"]
p = j("plain.overlay.yml")["services"]
assert g["ravel-server-b"]["command"].count("--cpu-gate-read-permits") == 1, g["ravel-server-b"]["command"]
pb, pa = p["ravel-server-b"]["command"], p["ravel-server"]["command"]
assert not any(v.startswith("--cpu-gate-read-permits") for v in pb + pa), (pb, pa)
assert pb == pa == g["ravel-server"]["command"], (pb, pa)
assert [(l["label"], l["server_b_read_permits"]) for l in j("readback-kept.plan.json")["lists"]] == [("gate", 2), ("plain", None)]
rk = j("stamps.json")["readback_kept"]["lists"]
assert rk["gate"]["server_b_read_permits"] == 2 and rk["plain"]["server_b_read_permits"] is None, rk
assert isinstance(rk["plain"]["recreated"], dict), rk["plain"]["recreated"]
PY
# readback_kept_read_permits_bad_*: the field belongs to a pair and is an
# integer of at least 1.
for rk_bad in single zero true string; do
  case "${rk_bad}" in
    single) rk_shape=single rk_value=2 rk_want="list one: server_b_read_permits belongs to the pair shape" ;;
    zero) rk_shape=pair rk_value=0 rk_want="list one: server_b_read_permits is a positive integer" ;;
    true) rk_shape=pair rk_value=true rk_want="list one: server_b_read_permits is a positive integer" ;;
    string) rk_shape=pair rk_value='"2"' rk_want="list one: server_b_read_permits is a positive integer" ;;
  esac
  rk_list_file "read_permits_bad_${rk_bad}" "[{\"label\": \"one\", \"shape\": \"${rk_shape}\", \"server_b_read_permits\": ${rk_value}, \"statements\": [${RK_Q}]}]"
  rk_case "readback_kept_read_permits_bad_${rk_bad}" --statements "${TMP}/rk-statements/read_permits_bad_${rk_bad}.json"
  rk_expect_refused "readback_kept_read_permits_bad_${rk_bad}" 64
  expect_err "readback_kept_read_permits_bad_${rk_bad}: stderr names the list and the field" "${rk_want}"
done
# readback_kept_read_permits_recreate: a recreate-false list keeps the
# previous list's server b, so its permits must equal that list's.
for rk_b in 3 2; do
  rk_list_file "read_permits_recreate_${rk_b}" "[{\"label\": \"one\", \"shape\": \"pair\", \"server_b_read_permits\": 2, \"statements\": [${RK_Q}]},
  {\"label\": \"two\", \"shape\": \"pair\", \"server_b_read_permits\": ${rk_b}, \"recreate\": false, \"statements\": [${RK_Q}]}]"
done
rk_case readback_kept_read_permits_recreate --statements "${TMP}/rk-statements/read_permits_recreate_3.json"
rk_expect_refused readback_kept_read_permits_recreate 64
expect_err "readback_kept_read_permits_recreate: stderr names the field" \
  "list two: recreate false keeps the previous list's processes, so it needs the same shape, server_deadline_s, collector and image_b as the list before it and the same server_b_read_permits"
rk_case readback_kept_read_permits_recreate_same --statements "${TMP}/rk-statements/read_permits_recreate_2.json"
expect_rc readback_kept_read_permits_recreate_same 0
check "readback_kept_read_permits_recreate_same: the second list kept the first's processes, both stamped 2" \
  'j("stamps.json")["readback_kept"]["lists"]["two"]["recreated"].startswith("no:") and [j("stamps.json")["readback_kept"]["lists"][l]["server_b_read_permits"] for l in ("one", "two")] == [2, 2]'
# readback_kept_read_permits_variable_*: either variable reaches every list of
# the invocation, so the permits flag is refused in both.
for rk_side in a b; do
  case "${rk_side}" in
    a)
      rk_var=RAVEL_SERVER_EXTRA_FLAGS
      RAVEL_SERVER_EXTRA_FLAGS="--cpu-gate-read-permits 2" rk_case readback_kept_read_permits_variable_a --statements "${TMP}/rk-statements/ab.json"
      ;;
    b)
      rk_var=RAVEL_SERVER_B_EXTRA_FLAGS
      RAVEL_SERVER_B_EXTRA_FLAGS="--cpu-gate-read-permits 2" rk_case readback_kept_read_permits_variable_b --statements "${TMP}/rk-statements/ab.json"
      ;;
  esac
  rk_expect_refused "readback_kept_read_permits_variable_${rk_side}" 65
  expect_err "readback_kept_read_permits_variable_${rk_side}: stderr names the flag and the variable" "--readback-kept with --cpu-gate-read-permits in ${rk_var}:"
  expect_err "readback_kept_read_permits_variable_${rk_side}: the two flags, and the permits set in the statement file" \
    "a query process there takes only --otlp-trace-endpoint URL and --gc-max-query-duration DURATION, and the read-gate pair sets its permits in its statement file"
done

# The sidecar's exactly-once rule: one line per record of the instrumented
# kinds and no line without a record, or step diagnostics fails once the
# lists ran, with the after-check still run.
for rk_mode in dup drop ghost; do
  METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_SIDECAR="${rk_mode}" STUB_RK_SIDECAR_IDX=1 \
    rk_case "readback_kept_sidecar_${rk_mode}" --statements "${RK_ONE}"
  expect_rc "readback_kept_sidecar_${rk_mode}" 70
  case "${rk_mode}" in
    dup) rk_want="one/count-instant has 2 sidecar lines" ;;
    drop) rk_want="one/count-instant has 0 sidecar lines" ;;
    ghost) rk_want="one's sidecar line ghost names no record" ;;
  esac
  expect_err "readback_kept_sidecar_${rk_mode}: stderr names step diagnostics and the problem" "step diagnostics failed: failed: 1 sidecar problems; first: "
  expect_err "readback_kept_sidecar_${rk_mode}: stderr says ${rk_want}" "${rk_want}"
  rk_assert "readback_kept_sidecar_${rk_mode}: failed_step diagnostics, the after-check ran, the bucket unchanged" "${rk_mode}" <<'PY'
st = j("stamps.json")
assert st["failed_step"] == "diagnostics" and st["exit_code"] == 70, (st["failed_step"], st["exit_code"])
assert "readonly-after" in st["steps_completed"] and st["readback_kept"]["readonly"]["verdict"].startswith("unchanged"), st["steps_completed"]
d = st["readback_kept"]["diagnostics"]
assert d["verdict"].startswith("failed: 1 sidecar problems; first: "), d
assert d["missing"] == d["absent"] == d["mismatch"] == [], d
assert d["instrumented_records"] == 3 and d["sidecar_lines"] == {"dup": 4, "drop": 2, "ghost": 4}[ARGS[0]], d
assert [x["id"] for x in side("one")] == {"dup": ["rate", "count-instant", "count-instant", "pairs-flight"],
                                          "drop": ["rate", "pairs-flight"],
                                          "ghost": ["rate", "count-instant", "ghost", "pairs-flight"]}[ARGS[0]], side("one")
PY
done

# The record fetch's other outcomes, each a timed-out count-instant whose
# record is not found: source missing, step diagnostics fails.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMEOUT_MATCH=count_over_time STUB_RK_RECORD_SEQ=400 \
  rk_case a_timeout_records_the_server_diagnostic_bad_request --statements "${RK_ONE}"
expect_rc a_timeout_records_the_server_diagnostic_bad_request 70
rk_assert "a_timeout_records_the_server_diagnostic_bad_request: one try, 400 bad_data, bad_request, missing" <<'PY'
r = recs("one")["count-instant"]
d = r["diagnostic"]
assert d["fetch"] == {"outcome": "bad_request", "tries": [{"try": 1, "http_status": 400, "curl_exit": 0, "error_type": "bad_data"}]}, d
assert d["source"] == "missing" and d["record_status"] is None and r["timings"] is None, r
assert [l for l in lines() if l.startswith("curl-diag ")] == ["curl-diag 1 400"], lines()
st = j("stamps.json")
assert st["failed_step"] == "diagnostics" and st["readback_kept"]["diagnostics"]["missing"] == ["one/count-instant"], st["failed_step"]
PY
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMEOUT_MATCH=count_over_time STUB_RK_RECORD_SEQ=200 STUB_RK_RECORD_QID=other \
  rk_case a_timeout_records_the_server_diagnostic_record_other_id --statements "${RK_ONE}"
expect_rc a_timeout_records_the_server_diagnostic_record_other_id 70
rk_assert "a_timeout_records_the_server_diagnostic_record_other_id: one try, a 200 naming another id is malformed, missing and a mismatch" <<'PY'
r = recs("one")["count-instant"]
d = r["diagnostic"]
assert d["fetch"] == {"outcome": "malformed", "tries": [{"try": 1, "http_status": 200, "curl_exit": 0, "error_type": None}]}, d
assert d["source"] == "missing" and d["record_status"] is None and r["timings"] is None, r
assert r["query_id_check"] == "mismatch" and r["query_id_header"] is None, r
x = [s for s in side("one") if s["id"] == "count-instant"]
assert len(x) == 1 and x[0]["record"] is None and x[0]["timings"] is None and x[0]["source"] == "missing", x
st = j("stamps.json")
d = st["readback_kept"]["diagnostics"]
assert st["failed_step"] == "diagnostics" and d["missing"] == ["one/count-instant"] and d["mismatch"] == ["one/count-instant"], d
PY
# A record found by its id whose timings block names another id.
python3 -I -c 'import json, sys; r = json.load(open(sys.argv[1])); r["timings"]["queryId"] = "f" * 32; print(json.dumps(r))' \
  "${TMP}/rk-blocks/record.json" >"${TMP}/rk-blocks/record-timings-other.json"
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMEOUT_MATCH=count_over_time STUB_RK_RECORD_SEQ=200 \
  STUB_RK_RECORD="${TMP}/rk-blocks/record-timings-other.json" STUB_RK_RECORD_TIMINGS_QID=keep \
  rk_case a_timeout_records_the_server_diagnostic_record_timings_other_id --statements "${RK_ONE}"
expect_rc a_timeout_records_the_server_diagnostic_record_timings_other_id 70
expect_err "a_timeout_records_the_server_diagnostic_record_timings_other_id: stderr names the mismatch" \
  "step diagnostics failed: failed: 1 query ids that differ (query_id_check mismatch); first: one/count-instant"
rk_assert "a_timeout_records_the_server_diagnostic_record_timings_other_id: the record is found, its timings.queryId another id, a mismatch" <<'PY'
r = recs("one")["count-instant"]
d = r["diagnostic"]
assert d["fetch"]["outcome"] == "found" and d["source"] == "server-record" and d["record_status"] == "timeout", d
assert r["query_id_check"] == "mismatch" and r["query_id_header"] is None, r
x = [s for s in side("one") if s["id"] == "count-instant"]
assert len(x) == 1 and x[0]["record"]["queryId"] == r["query_id"] and x[0]["record"]["timings"]["queryId"] == "f" * 32, x
st = j("stamps.json")
d = st["readback_kept"]["diagnostics"]
assert st["failed_step"] == "diagnostics" and st["exit_code"] == 70, (st["failed_step"], st["exit_code"])
assert d["missing"] == d["absent"] == [] and d["mismatch"] == ["one/count-instant"], d
PY
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMEOUT_MATCH=count_over_time STUB_RK_RECORD_SEQ=200bad \
  rk_case a_timeout_records_the_server_diagnostic_record_not_envelope --statements "${RK_ONE}"
expect_rc a_timeout_records_the_server_diagnostic_record_not_envelope 70
rk_assert "a_timeout_records_the_server_diagnostic_record_not_envelope: one try, malformed, missing, no-response not mismatch" <<'PY'
r = recs("one")["count-instant"]
d = r["diagnostic"]
assert d["fetch"] == {"outcome": "malformed", "tries": [{"try": 1, "http_status": 200, "curl_exit": 0, "error_type": None}]}, d
assert d["source"] == "missing" and r["query_id_check"] == "no-response" and r["timings"] is None, r
d = j("stamps.json")["readback_kept"]["diagnostics"]
assert d["missing"] == ["one/count-instant"] and d["mismatch"] == [], d
PY
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMEOUT_MATCH=count_over_time STUB_RK_RECORD_SEQ=500 \
  rk_case a_timeout_records_the_server_diagnostic_server_error --statements "${RK_ONE}"
expect_rc a_timeout_records_the_server_diagnostic_server_error 70
rk_assert "a_timeout_records_the_server_diagnostic_server_error: ten tries of 500, nine waits between them, other, missing" "${rk_sleeps_a}" <<'PY'
d = recs("one")["count-instant"]["diagnostic"]
assert d["source"] == "missing" and d["fetch"]["outcome"] == "other", d
assert [(t["try"], t["http_status"], t["curl_exit"]) for t in d["fetch"]["tries"]] == [(n, 500, 0) for n in range(1, 11)], d
assert d["fetch"]["tries"][-1]["error_type"] == "internal" and all(t["error_type"] is None for t in d["fetch"]["tries"][:-1]), d
assert len([l for l in lines() if l.startswith("curl-diag ")]) == 10 and between("curl-diag ", "stubsleep 1") == 9, lines()
assert sum(1 for l in lines() if l == "stubsleep 1") == int(ARGS[0]) + 9, (ARGS, lines())
assert j("stamps.json")["failed_step"] == "diagnostics"
PY

# readback_kept_error_response, readback_kept_no_response: an answer with an
# HTTP status that is not a timeout carries no block and fetches no record
# (error-response); a query with no HTTP response at all is no-response.
# Neither fails step diagnostics.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_422_MATCH=count_over_time \
  rk_case readback_kept_error_response --statements "${RK_ONE}"
expect_rc readback_kept_error_response 0
rk_assert "readback_kept_error_response: a 422 is refused, error-response, no fetch, the echoed id equal" <<'PY'
r = recs("one")["count-instant"]
assert r["class"] == "refused" and r["http_status"] == 422 and r["error_type"] == "bad_data", r
assert r["diagnostic"] == {"source": "error-response", "fetch": None, "record_status": None, "ungraded": [],
                           "ungraded_reason": None}, r["diagnostic"]
assert r["query_id_check"] == "equal" and r["query_id_header"] == derive(SEED, "one", "count-instant"), r
assert r["timings"] is None and r["timings_absent"] is None, r
assert not any(l.startswith("curl-diag ") for l in lines()), lines()
rk = j("stamps.json")["readback_kept"]
assert rk["lists"]["one"]["results"]["diagnostics"]["by_source"] == {"response": 1, "error-response": 1, "not-instrumented": 2, "figures-line": 1}, rk["lists"]["one"]["results"]
assert rk["diagnostics"]["verdict"] == "passed" and rk["diagnostics"]["by_source"] == {"response": 1, "error-response": 1, "not-instrumented": 2, "figures-line": 1}, rk["diagnostics"]
PY
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_CONNECT_MATCH=count_over_time \
  rk_case readback_kept_no_response --statements "${RK_ONE}"
expect_rc readback_kept_no_response 0
rk_assert "readback_kept_no_response: curl exit 7 with no status is class error, source no-response, no fetch, counted by source" <<'PY'
r = recs("one")["count-instant"]
assert r["class"] == "error" and r["http_status"] is None and r["curl_exit"] == 7, r
assert r["diagnostic"] == {"source": "no-response", "fetch": None, "record_status": None, "ungraded": [],
                           "ungraded_reason": None}, r["diagnostic"]
assert r["query_id_check"] == "no-response" and r["query_id_header"] is None and r["timings"] is None, r
assert "curl-connect-fail" in lines() and not any(l.startswith("curl-diag ") for l in lines()), lines()
x = [s for s in side("one") if s["id"] == "count-instant"]
assert len(x) == 1 and x[0]["source"] == "no-response" and x[0]["record"] is None, x
rk = j("stamps.json")["readback_kept"]
res = rk["lists"]["one"]["results"]
assert res["diagnostics"] == {"by_source": {"response": 1, "no-response": 1, "not-instrumented": 2, "figures-line": 1},
                              "by_query_id_check": {"equal": 2, "no-response": 1}}, res["diagnostics"]
assert res["records"]["count-instant"]["diagnostic"]["source"] == "no-response", res["records"]["count-instant"]
d = rk["diagnostics"]
assert d["verdict"] == "passed" and d["by_source"] == {"response": 1, "no-response": 1, "not-instrumented": 2, "figures-line": 1}, d
PY

# readback_kept_retry_ids: each sent list's label goes into its ids, so the
# 600 s retry of slow is sent an id of its own, not either pass's.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMEOUT_MATCH=slow \
  rk_case readback_kept_retry_ids --statements "${TMP}/rk-statements/retry.json"
expect_rc readback_kept_retry_ids 0
rk_assert "readback_kept_retry_ids: the ids sent, in order, derived from the seed, each sent list's label and the id" <<'PY'
labels = [l["label"] for l in j("readback-kept.plan.json")["lists"]]
assert labels == ["l-p1", "l-p2", "l-600s"], labels
want = [derive(SEED, label, r["id"]) for label in labels for r in jl(label + ".results.jsonl")]
sent = [l.split(" ", 1)[1] for l in lines() if l.startswith("curl-qid ")]
assert len(want) == 5 and sent == want, (sent, want)
slow = {label: recs(label)["slow"]["query_id"] for label in labels}
assert slow["l-600s"] == derive(SEED, "l-600s", "slow") and slow["l-600s"] not in (slow["l-p1"], slow["l-p2"]), slow
assert slow["l-p1"] != slow["l-p2"], slow
assert recs("l-600s")["slow"]["class"] == "ok" and recs("l-600s")["slow"]["query_id_check"] == "equal", recs("l-600s")
PY

# A fan-out block as the instrument writes it: 64 entries, completed first,
# then two abandoned ones; every key the block carries, one key no build
# writes yet, a status no build emits, slicesOmitted 3 and one index twice.
# The record a timed-out statement leaves lists the first five entries of
# the same shape, with 128-byte workers, and slicesOmitted 62.
python3 -I - "${TMP}/rk-blocks" <<'PY'
import json, os, sys
d = sys.argv[1]
def entry(i, index, worker_len, status="ok", abandoned=False):
    e = {"index": index, "segments": 3 + i % 4, "status": status, "wallMs": 400.0 + i * 1.25,
         "firstFrameMs": None if abandoned else 12.5 + i, "reported": not abandoned,
         "worker": None if abandoned else (f"ravel-worker-{1 + i % 2}-" + "w" * worker_len)[:worker_len],
         "workerWallMs": None if abandoned else 380.5 + i, "reduceMs": None if abandoned else 2.25 + i / 4,
         "workerPeakReservedBytes": None if abandoned else 1048576 + 4096 * i,
         "recordGets": None if abandoned else {"requests": 7 + i, "wireBytes": 524288 + 1024 * i},
         "phases": None if abandoned else {
             name: {"busyMs": 50.0 + i, "unionMs": 40.0 + i, "waitMs": 10.0 + i / 2, "computeMs": 30.0 + i / 2,
                    "getRequests": 3 + i % 5, "getWireBytes": 65536 + 512 * i}
             for name in ("resolve", "probe", "fetch")},
         "workerTimerReads": None if abandoned else 40 + i, "futureKey": {"i": i}}
    return e
def block(entries, omitted):
    return {"queryId": "set-by-the-stub", "route": "fanout", "wallMs": 1250.5, "otherMs": 3.5,
            "seriesFolded": 4096, "samplesFolded": 491520, "stages": {"foldMs": 120.25, "evaluateMs": 80.5},
            "phases": {"probe": {"busyMs": 900.0, "unionMs": 450.0, "waitMs": 120.0, "computeMs": 330.0}},
            "fanout": {"wireUnionMs": 412.5, "slicesOmitted": omitted, "slices": entries}}
slices = []
for i in range(62):
    status = "not_a_status_yet" if i == 5 else ("budget_exceeded" if i == 7 else "ok")
    slices.append(entry(i, 9 if i == 10 else i, 40, status))
slices += [entry(i, i, 40, "abandoned", abandoned=True) for i in (62, 63)]
json.dump(block(slices, 3), open(os.path.join(d, "fanout64.json"), "w"))
rec = {"queryId": "set-by-the-stub", "tenant": "9f3c", "endpoint": "query", "status": "timeout",
       "errorType": "timeout", "inFlightStage": "fanout", "inFlightMs": 1999.0,
       "timings": block([entry(i, i, 128, "not_a_status_yet" if i == 3 else "ok") for i in range(5)], 62),
       "phases": {"probe": {"getRequests": 41}}}
json.dump(rec, open(os.path.join(d, "fanout-record.json"), "w"))
# Six instrumented statements whose blocks each carry 64 entries with
# 256-byte workers: a summary of more than 131,072 bytes.
json.dump(block([entry(i, i, 256) for i in range(64)], 0), open(os.path.join(d, "cap64.json"), "w"))
PY

# readback_kept_fanout_copied: every slice entry projected to its eight keys,
# status copied as returned, in the block's order; the record's five.
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMINGS="${TMP}/rk-blocks/fanout64.json" \
  STUB_RK_TIMEOUT_MATCH=count_over_time STUB_RK_RECORD_SEQ=200 STUB_RK_RECORD="${TMP}/rk-blocks/fanout-record.json" \
  rk_case readback_kept_fanout_copied --statements "${RK_ONE}"
expect_rc readback_kept_fanout_copied 0
rk_assert "readback_kept_fanout_copied: 64 entries projected in order, abandoned and unknown statuses unchanged, the record's five" \
  "${TMP}/rk-blocks/fanout64.json" "${TMP}/rk-blocks/fanout-record.json" <<'PY'
KEYS = ("index", "worker", "status", "reported", "wallMs", "firstFrameMs", "reduceMs", "workerPeakReservedBytes")
block, record = json.load(open(ARGS[0])), json.load(open(ARGS[1]))
r = recs("one")
f = r["rate"]["timings"]["fanout"]
want = [{k: e[k] for k in KEYS} for e in block["fanout"]["slices"]]
assert len(f["slices"]) == 64 and f["slices"] == want, f["slices"][:3]
assert [s["status"] for s in f["slices"]].count("abandoned") == 2 and f["slices"][5]["status"] == "not_a_status_yet", f["slices"][5]
assert f["slices"][-1] == {"index": 63, "worker": None, "status": "abandoned", "reported": False, "wallMs": 400.0 + 63 * 1.25,
                           "firstFrameMs": None, "reduceMs": None, "workerPeakReservedBytes": None}, f["slices"][-1]
assert [s["index"] for s in f["slices"]][9:11] == [9, 9], f["slices"][9:11]
assert f["slicesOmitted"] == 3 and f["wireUnionMs"] == 412.5 and r["rate"]["timings_absent"] == [], r["rate"]
c = r["count-instant"]
assert c["diagnostic"]["source"] == "server-record" and c["diagnostic"]["record_status"] == "timeout", c["diagnostic"]
cf = c["timings"]["fanout"]
assert cf["slicesOmitted"] == 62 and cf["slices"] == [{k: e[k] for k in KEYS} for e in record["timings"]["fanout"]["slices"]], cf
assert len(cf["slices"]) == 5 and all(len(s["worker"]) == 128 for s in cf["slices"]) and cf["slices"][3]["status"] == "not_a_status_yet", cf
s = {x["id"]: x for x in side("one")}
assert s["rate"]["timings"] == dict(block, queryId=derive(SEED, "one", "rate")), "the rate block is not whole in the sidecar"
qid = derive(SEED, "one", "count-instant")
whole = dict(record, queryId=qid, timings=dict(record["timings"], queryId=qid))
assert s["count-instant"]["record"] == whole and s["count-instant"]["timings"] == whole["timings"], "the record is not whole in the sidecar"
st = stamped("one")
assert st["rate"]["timings"] == r["rate"]["timings"] and st["count-instant"]["timings"] == c["timings"]
assert j("stamps.json")["readback_kept"]["diagnostics"]["verdict"] == "passed"
PY

# readback_kept_stamp_over_the_cap: six instrumented statements whose
# projected fan-out entries make the list's summary longer than one
# command-line argument may be (131,072 bytes on Linux); it reaches the stamp
# whole through standard input.
rk_list_file cap '[{"label": "cap", "shape": "single", "statements": [
  {"id": "r1", "kind": "promql-range", "query": "sum(rate(a[5m]))", "range_ms": 1800000, "step_ms": 15000},
  {"id": "r2", "kind": "promql-range", "query": "sum(rate(b[5m]))", "range_ms": 1800000, "step_ms": 15000},
  {"id": "r3", "kind": "promql-range", "query": "sum(rate(c[5m]))", "range_ms": 1800000, "step_ms": 15000},
  {"id": "i1", "kind": "promql-instant", "query": "count_over_time(a[5m])"},
  {"id": "i2", "kind": "promql-instant", "query": "count_over_time(b[5m])"},
  {"id": "i3", "kind": "promql-instant", "query": "count_over_time(c[5m])"}]}]'
METRICSBENCH_QUERY_ID_SEED="${RK_SEED}" STUB_RK_TIMINGS="${TMP}/rk-blocks/cap64.json" \
  STUB_RK_SAVE_SUMMARY="${TMP}/readback_kept_stamp_over_the_cap/summary.json" \
  rk_case readback_kept_stamp_over_the_cap --statements "${TMP}/rk-statements/cap.json"
expect_rc readback_kept_stamp_over_the_cap 0
rk_cap_bytes="$(wc -c <"${TMP}/readback_kept_stamp_over_the_cap/summary.json" | tr -d ' ')"
rk_assert "readback_kept_stamp_over_the_cap: the ${rk_cap_bytes}-byte summary stamped whole, equal byte for byte once both are serialized alike" \
  "${TMP}/readback_kept_stamp_over_the_cap/summary.json" <<'PY'
size = os.path.getsize(ARGS[0])
assert 131072 < size < 262144, size
saved = json.loads(open(ARGS[0]).read())
res = j("stamps.json")["readback_kept"]["lists"]["cap"]["results"]
assert res is not None, "readback_kept.lists.cap.results is null"
assert res == saved, "the stamp differs from what results-check printed"
canon = lambda v: json.dumps(v, sort_keys=True, separators=(",", ":"))
assert canon(res) == canon(saved)
r = recs("cap")
assert sorted(res["records"]) == sorted(r) == sorted(["r1", "r2", "r3", "i1", "i2", "i3"]), sorted(res["records"])
for sid in r:
    assert res["records"][sid]["timings"] == r[sid]["timings"] and len(r[sid]["timings"]["fanout"]["slices"]) == 64, sid
    assert all(len(s["worker"]) == 256 for s in r[sid]["timings"]["fanout"]["slices"]), sid
assert res["diagnostics"] == {"by_source": {"response": 6}, "by_query_id_check": {"equal": 6}}, res["diagnostics"]
assert j("stamps.json")["readback_kept"]["diagnostics"]["verdict"] == "passed"
PY
# readback_kept_stamp_fails: a results stamp that could not be written fails
# the list's results step, and the after-check still runs.
STUB_RK_STAMP_FAIL=readback_kept.lists.one.results rk_case readback_kept_stamp_fails --statements "${RK_ONE}"
expect_rc readback_kept_stamp_fails 70
expect_err "readback_kept_stamp_fails: stderr names step results-one and the stamp" "step results-one failed: the results summary could not be stamped at readback_kept.lists.one.results"
rk_assert "readback_kept_stamp_fails: failed_step results-one, no results stamp, the after-check ran, the bucket unchanged" <<'PY'
st = j("stamps.json")
assert st["failed_step"] == "results-one" and st["exit_code"] == 70, (st["failed_step"], st["exit_code"])
assert st["readback_kept"]["lists"]["one"]["results"] is None, st["readback_kept"]["lists"]["one"]["results"]
assert "readonly-after" in st["steps_completed"] and "list-one" not in st["steps_completed"], st["steps_completed"]
assert st["readback_kept"]["readonly"]["verdict"].startswith("unchanged"), st["readback_kept"]["readonly"]
PY
STUB_RK_STAMP_FAIL=readback_kept.diagnostics rk_case readback_kept_stamp_fails_diagnostics --statements "${RK_ONE}"
expect_rc readback_kept_stamp_fails_diagnostics 70
expect_err "readback_kept_stamp_fails_diagnostics: stderr names step diagnostics and the stamp" "step diagnostics failed: the diagnostics check could not be stamped at readback_kept.diagnostics"
rk_assert "readback_kept_stamp_fails_diagnostics: failed_step diagnostics, no diagnostics stamp, the after-check ran" <<'PY'
st = j("stamps.json")
assert st["failed_step"] == "diagnostics" and st["exit_code"] == 70, (st["failed_step"], st["exit_code"])
assert st["readback_kept"]["diagnostics"] is None and "list-one" in st["steps_completed"], st["readback_kept"]["diagnostics"]
assert "readonly-after" in st["steps_completed"] and st["readback_kept"]["readonly"]["verdict"].startswith("unchanged"), st["steps_completed"]
PY

# The shipped lists, each against a source naming its bucket: the history
# source has 30 contiguous one-day windows per probe and the counts five a
# window gives (the real read-back's 90 windows over 3 probes), the leg C
# source no read-back.
RK_SHIPPED="${HERE}/../statements"
RK_SRC_H="${TMP}/rk-source-history"
RK_SRC_H_GAP="${TMP}/rk-source-history-gap"
RK_SRC_C="${TMP}/rk-source-legc"
mkdir -p "${RK_SRC_H}" "${RK_SRC_H_GAP}" "${RK_SRC_C}"
python3 -I - "${RK_SRC}" "${RK_SRC_H}" "${RK_SRC_H_GAP}" "${RK_SRC_C}" <<'PY'
import json, os, sys
src, h, gap, c = sys.argv[1:5]
st = json.load(open(os.path.join(src, "stamps.json")))
anchor, day = st["anchor_ms"], 86_400_000
# The gap source skips day 30 for day 31: 30 windows per probe over 31 days.
for d, days in ((h, range(1, 31)), (gap, [*range(1, 30), 31])):
    calls = [{"window": {"end_ms": anchor + k * day, "range_ms": day}} for k in days]
    stats = {k: {"stats": "per_call", "calls": calls} for k in ("samples.0", "samples.1", "histogram_samples")}
    json.dump({"readback": {"sample_count": 2 * 30 * 5, "histogram_sample_count": 30 * 5, "query_stats": stats}},
              open(os.path.join(d, "readback-l1.json"), "w"))
    json.dump(dict(st, profile="history", ravel_only={"store": {"bucket": "mbr-3941d-7a92b7-ravel"}}), open(os.path.join(d, "stamps.json"), "w"))
json.dump(dict(st, profile="cardinality", ravel_only={"store": {"bucket": "mbr-4146-876e36-ravel"}}), open(os.path.join(c, "stamps.json"), "w"))
PY
# rk_shipped_ids NAME EXPECTED-PY: the plan's labels in order, and per label
# the ids of its records in order (none for a list that sent nothing), equal
# to the Python dict EXPECTED-PY. W is the 90 window ids in probe order, P
# the probes' id slugs, U the 30 UTC midnights the history source's span
# holds, as YYYYMMDD (ANCHOR is 2025-10-09T08:53:30Z, the span the 30 days
# after it).
rk_shipped_ids() {
  if python3 -I - "${OUT}" "$2" <<'PY'; then
import json, os, sys
out, expr = sys.argv[1], sys.argv[2]
P = ("samples-0", "samples-1", "histogram-samples")
W = [f"w-{k}-{i:02d}" for k in P for i in range(30)]
U = [f"202510{d}" for d in range(10, 32)] + [f"202511{d:02d}" for d in range(1, 9)]
want = eval(expr)
plan = json.load(open(os.path.join(out, "readback-kept.plan.json")))
got = {}
for l in plan["lists"]:
    f = os.path.join(out, l["label"] + ".results.jsonl")
    got[l["label"]] = [json.loads(x)["id"] for x in open(f)] if os.path.exists(f) else []
if list(got) != list(want) or got != want:
    print(f"labels {list(got)}", file=sys.stderr)
    print("differ at " + ", ".join(k for k in set(got) | set(want) if got.get(k) != want.get(k)), file=sys.stderr)
    sys.exit(1)
PY
    pass "$1"
  else
    fail "$1"
  fi
}
# rk_case passes --real-s3-bucket-prefix mbt first; the later one wins.
RK_SRC_SAVED="${RK_SRC}"
RK_SRC="${RK_SRC_H}"
METRICSBENCH_COLLECTOR_DIGEST="${RK_GOOD_DIGEST}" RAVEL_IMAGE_B="${RK_IMAGE_B}" rk_case readback_kept_shipped_run_a \
  --statements "${RK_SHIPPED}/run-a-history.json" --collector --real-s3-bucket-prefix mbr-3941d-7a92b7
expect_rc readback_kept_shipped_run_a 0
rk_shipped_ids "readback_kept_shipped_run_a: the six labels in order, every record id in order" \
  '{"probe-deadline": ["deadline-samples-0-00"], "probe-disconnect": ["disconnect-samples-0-00"],
    "aa-pair": [f"aa-samples-0-{i:02d}-{t}" for i in range(10) for t in (("a", "b") if i % 2 == 0 else ("b", "a"))],
    "windows-fresh": W, "prime": ["series"], "windows-primed": W}'
check "readback_kept_shipped_run_a: record counts 1, 1, 20, 90, 1 and 90, 203 in all" \
  '(lambda c: c == {"probe-deadline": 1, "probe-disconnect": 1, "aa-pair": 20, "windows-fresh": 90, "prime": 1, "windows-primed": 90} and sum(c.values()) == 203)({l: v["results"]["record_count"] for l, v in j("stamps.json")["readback_kept"]["lists"].items()})'
check "readback_kept_shipped_run_a: deadlines 2 s and 120 s, client timeout 2 s, the probe check matched 300 and 150" \
  'j("probe-deadline.overlay.yml")["services"]["ravel-server"]["command"][j("probe-deadline.overlay.yml")["services"]["ravel-server"]["command"].index("--gc-max-query-duration") + 1] == "2s" and j("probe-disconnect.overlay.yml")["services"]["ravel-server"]["command"][j("probe-disconnect.overlay.yml")["services"]["ravel-server"]["command"].index("--gc-max-query-duration") + 1] == "120s" and j("readback-kept.plan.json")["lists"][1]["statements"][0]["client_timeout_s"] == 2 and j("stamps.json")["readback_kept"]["probe_check"]["verdict"] == "matched" and j("stamps.json")["readback_kept"]["probe_check"]["observed"] == {"sample_count": 300, "histogram_sample_count": 150}'
check "readback_kept_shipped_run_a: the series listing over the seven metric names" \
  'j("readback-kept.plan.json")["lists"][4]["statements"][0]["request"]["params"][0][1].count("metricsbench_") == 7'
check "readback_kept_shipped_run_a: /metrics scraped around the first primed window alone" \
  '[s["id"] for s in j("readback-kept.plan.json")["lists"][5]["statements"] if s["scrape_metrics"]] == ["w-samples-0-00"] and sum(f.endswith(".txt") for f in os.listdir(os.path.join(out, "bodies", "windows-primed"))) == 2 and os.path.exists(os.path.join(out, "bodies", "windows-primed", "w-samples-0-00.metrics-before.txt")) and os.path.exists(os.path.join(out, "bodies", "windows-primed", "w-samples-0-00.metrics-after.txt"))'
check "readback_kept_shipped_run_a: the A/A pair on one image though RAVEL_IMAGE_B is set" \
  'j("aa-pair.overlay.yml")["services"]["ravel-server-b"]["image"] == j("stamps.json")["ravel_image"]["reference"] and "other" not in j("stamps.json")["ravel_image"]["reference"]'
check "readback_kept_shipped_run_a: every list uninstrumented on its Run A image, the pair on both servers, no record expected" \
  '{l["label"]: l["uninstrumented"] for l in j("readback-kept.plan.json")["lists"]} == {"probe-deadline": ["a"], "probe-disconnect": ["a"], "aa-pair": ["a", "b"], "windows-fresh": ["a"], "prime": ["a"], "windows-primed": ["a"]} and j("stamps.json")["readback_kept"]["diagnostics"]["instrumented_records"] == 0 and j("stamps.json")["readback_kept"]["diagnostics"]["verdict"] == "passed"'
rk_case readback_kept_shipped_leg_h --statements "${RK_SHIPPED}/run-b-leg-h.json" --real-s3-bucket-prefix mbr-3941d-7a92b7
expect_rc readback_kept_shipped_leg_h 0
rk_shipped_ids "readback_kept_shipped_leg_h: the labels in order, every record id in order, the retry lists empty" \
  '{"prime": ["series"], **{f"windows-primed-p{p}": W for p in range(1, 6)},
    "30d-unaligned": [f"30d-unaligned-{k}" for k in P], "windows-fresh": W,
    "utc-days": [f"utc-days-{k}-{u}" for k in P for u in U],
    "30d-aligned": [f"30d-aligned-{k}" for k in P], "multistep": [f"multistep-{k}" for k in P],
    **{f"{g}-600s": [] for g in ("prime", "windows-primed", "30d-unaligned", "windows-fresh", "utc-days", "30d-aligned", "multistep")}}'
check "readback_kept_shipped_leg_h: record counts 1, 5 times 90, 3, 90, 90, 3 and 3, 640 in all" \
  '(lambda c: c == {"prime": 1, **{f"windows-primed-p{p}": 90 for p in range(1, 6)}, "30d-unaligned": 3, "windows-fresh": 90, "utc-days": 90, "30d-aligned": 3, "multistep": 3, **{l: 0 for l in c if l.endswith("-600s")}} and sum(c.values()) == 640)({l: v["results"]["record_count"] for l, v in j("stamps.json")["readback_kept"]["lists"].items()})'
check "readback_kept_shipped_leg_h: time_limit_s 8580 and retry_timeout_s 600, the droppable lists carrying the limit" \
  '[(f["time_limit_s"], f["retry_timeout_s"]) for f in j("readback-kept.plan.json")["files"]] == [(8580, 600)] and [l["label"] for l in j("readback-kept.plan.json")["lists"] if l["time_limit_s"] == 8580] == ["windows-fresh", "utc-days", "30d-aligned", "multistep", "windows-fresh-600s", "utc-days-600s", "30d-aligned-600s", "multistep-600s"]'
check "readback_kept_shipped_leg_h: /metrics scraped around prime's series listing and the first window of each primed pass alone" \
  '[(l["label"], s["id"]) for l in j("readback-kept.plan.json")["lists"] for s in l["statements"] if s["scrape_metrics"]] == [("prime", "series")] + [(f"windows-primed-p{p}", "w-samples-0-00") for p in range(1, 6)] and sorted(os.path.relpath(os.path.join(d, f), os.path.join(out, "bodies")) for d, _, fs in os.walk(os.path.join(out, "bodies")) for f in fs if "metrics" in f) == sorted([f"prime/series.metrics-{w}.txt" for w in ("before", "after")] + [f"windows-primed-p{p}/w-samples-0-00.metrics-{w}.txt" for p in range(1, 6) for w in ("before", "after")])'
check "readback_kept_shipped_leg_h: primed passes keep prime's processes, probe-checked on p1, droppable after 30d-unaligned" \
  '[(l["label"], l["recreate"], l["probe_check"], l["droppable"]) for l in j("readback-kept.plan.json")["lists"][:11]] == [("prime", True, False, False), ("windows-primed-p1", False, True, False), ("windows-primed-p2", False, False, False), ("windows-primed-p3", False, False, False), ("windows-primed-p4", False, False, False), ("windows-primed-p5", False, False, False), ("30d-unaligned", False, False, False), ("windows-fresh", True, False, True), ("utc-days", True, False, True), ("30d-aligned", True, False, True), ("multistep", True, False, True)] and j("stamps.json")["readback_kept"]["probe_check"]["verdict"] == "matched"'
check "readback_kept_shipped_leg_h: multistep is one 1d-step range of 30 steps per probe ending at the newest window end" \
  'all(s["kind"] == "promql-range" and s["step_ms"] == 86400000 and s["range_ms"] == 29 * 86400000 and s["end_offset_ms"] == 30 * 86400000 for s in j("readback-kept.plan.json")["lists"][10]["statements"])'
check "readback_kept_shipped_leg_h: 30d unaligned ends at the newest window end, aligned on the UTC midnight before it" \
  'all(s["end_offset_ms"] == 30 * 86400000 for s in j("readback-kept.plan.json")["lists"][6]["statements"]) and all((j("readback-kept.plan.json")["source"]["anchor_ms"] + s["end_offset_ms"]) % 86400000 == 0 and 0 < 30 * 86400000 - s["end_offset_ms"] < 86400000 for s in j("readback-kept.plan.json")["lists"][9]["statements"])'
# readback_kept_30d_targets: readback-30d on both servers of a pair, a then b
# per probe in the probe file's order, one request each; target b needs the
# pair shape.
printf '{"bucket": "mbr-3941d-7a92b7-ravel", "description": "test 30d targets", "lists": %s}\n' \
  '[{"label": "t30", "shape": "pair", "image_b": "same", "statements": [
    {"expand": "readback-30d", "aligned": false, "targets": ["a", "b"], "id_prefix": "t30"}]}]' \
  >"${TMP}/rk-statements/h-30d-targets.json"
printf '{"bucket": "mbr-3941d-7a92b7-ravel", "description": "test 30d target b on one server", "lists": %s}\n' \
  '[{"label": "t30", "shape": "single", "statements": [
    {"expand": "readback-30d", "aligned": false, "targets": ["b"], "id_prefix": "t30"}]}]' \
  >"${TMP}/rk-statements/h-30d-target-b-single.json"
rk_case readback_kept_30d_targets --statements "${TMP}/rk-statements/h-30d-targets.json" --real-s3-bucket-prefix mbr-3941d-7a92b7
expect_rc readback_kept_30d_targets 0
rk_assert "readback_kept_30d_targets: ids a then b per probe, each pair one request on its own target, b sent to 4319" <<'PY'
P = ("samples-0", "samples-1", "histogram-samples")
r = jl("t30.results.jsonl")
assert [x["id"] for x in r] == [f"t30-{k}-{t}" for k in P for t in ("a", "b")], [x["id"] for x in r]
assert [x["target"] for x in r] == ["a", "b"] * 3, [x["target"] for x in r]
sts = j("readback-kept.plan.json")["lists"][0]["statements"]
assert [(s["id"], s["target"]) for s in sts] == [(x["id"], x["target"]) for x in r], sts
for a, b in zip(sts[0::2], sts[1::2]):
    assert a["request"] == b["request"] and a["query"] == b["query"], (a, b)
    assert a["end_offset_ms"] == b["end_offset_ms"] == 30 * 86400000 and a["query"].endswith("[2592000000ms])"), a
assert len({s["query"] for s in sts}) == 3, sts
assert sum(1 for l in lines() if l.startswith("curl http://127.0.0.1:4319/api/v1/query ")) == 3, lines()
assert sum(1 for l in lines() if l.startswith("curl http://127.0.0.1:4318/api/v1/query ")) == 3, lines()
PY
rk_case readback_kept_30d_targets_single --statements "${TMP}/rk-statements/h-30d-target-b-single.json" --real-s3-bucket-prefix mbr-3941d-7a92b7
rk_expect_refused readback_kept_30d_targets_single 64
expect_err "readback_kept_30d_targets_single: stderr names the rule" "target b needs shape pair"

# readback_kept_shipped_gate: the read-gate pair, server b with two read
# permits from the file's lists, no variable.
rk_case readback_kept_shipped_gate \
  --statements "${RK_SHIPPED}/diagnostic-gate.json" --real-s3-bucket-prefix mbr-3941d-7a92b7
expect_rc readback_kept_shipped_gate 0
rk_shipped_ids "readback_kept_shipped_gate: the labels in order, every record id in order, the retry lists empty" \
  '{**{f"diagnostic-gate-p{p}": [f"gate-samples-0-{i:02d}-{t}" for i in range(10) for t in (("a", "b") if i % 2 == 0 else ("b", "a"))] for p in range(1, 6)},
    "diagnostic-gate-30d": [f"gate-30d-{k}-{t}" for k in P for t in ("a", "b")],
    "diagnostic-gate-600s": [], "diagnostic-gate-30d-600s": []}'
rk_assert "readback_kept_shipped_gate: limits, list flags, scrapes, the permits on server b alone, 106 records" <<'PY'
plan = j("readback-kept.plan.json")
assert [(f["time_limit_s"], f["retry_timeout_s"]) for f in plan["files"]] == [(1500, 600)], plan["files"]
lists = [l for l in plan["lists"] if l["retry_of"] is None]
labels = [f"diagnostic-gate-p{p}" for p in range(1, 6)] + ["diagnostic-gate-30d"]
assert [l["label"] for l in lists] == labels, [l["label"] for l in lists]
for l in lists:
    got = (l["shape"], l["image_b"], l["droppable"], l["collector"], l["uninstrumented"], l["time_limit_s"])
    assert got == ("pair", "same", True, False, [], 1500), (l["label"], got)
assert [l["recreate"] for l in lists] == [True, False, False, False, False, False], [l["recreate"] for l in lists]
for l in lists[:5]:
    assert [s["scrape_metrics"] for s in l["statements"]] == [True] + [False] * 19, l["label"]
assert not any(s["scrape_metrics"] for s in lists[5]["statements"]), lists[5]["statements"]
scrapes = [l for l in lines() if l.startswith("curl ") and "/metrics" in l]
assert scrapes == ["curl http://127.0.0.1:4318/metrics "] * 10, scrapes
for l in labels[:5]:
    got = sorted(f for f in os.listdir(os.path.join(out, "bodies", l)) if f.endswith(".txt"))
    assert got == ["gate-samples-0-00-a.metrics-after.txt", "gate-samples-0-00-a.metrics-before.txt"], (l, got)
assert [(l["label"], l["server_b_read_permits"]) for l in plan["lists"]] == \
    [(l, 2) for l in labels + ["diagnostic-gate-600s", "diagnostic-gate-30d-600s"]], plan["lists"]
overlays = sorted(f for f in os.listdir(out) if f.endswith(".overlay.yml"))
assert overlays == ["diagnostic-gate-p1.overlay.yml"], os.listdir(out)
for f in overlays:
    svc = j(f)["services"]
    b, a = svc["ravel-server-b"]["command"], svc["ravel-server"]["command"]
    assert b.count("--cpu-gate-read-permits") == 1 and b[b.index("--cpu-gate-read-permits") + 1] == "2", b
    assert not any(v.startswith("--cpu-gate-read-permits") for v in a) and a == b[:-2], (a, b)
    assert svc["ravel-server-b"]["image"] == j("stamps.json")["ravel_image"]["reference"], svc
rk = j("stamps.json")["readback_kept"]
assert rk["server_b_extra_flags"] == "" and rk["server_extra_flags"] == "", rk
assert {l: v["server_b_read_permits"] for l, v in rk["lists"].items()} == {l["label"]: 2 for l in plan["lists"]}, rk["lists"]
assert all(rk["lists"][l]["recreated"].startswith("no:") for l in labels[1:]), {l: rk["lists"][l]["recreated"] for l in labels}
c = {l: v["results"]["record_count"] for l, v in rk["lists"].items()}
assert c == {**{l: 20 for l in labels[:5]}, "diagnostic-gate-30d": 6, "diagnostic-gate-600s": 0, "diagnostic-gate-30d-600s": 0}, c
assert sum(c.values()) == 106, c
PY

# utc-days names expected_count 90: a source whose windows span 31 days
# gives 93 and is refused before anything starts.
RK_SRC="${RK_SRC_H_GAP}"
rk_case readback_kept_utc_days_not_90 --statements "${RK_SHIPPED}/run-b-leg-h.json" --real-s3-bucket-prefix mbr-3941d-7a92b7
rk_expect_refused readback_kept_utc_days_not_90 65
expect_err "readback_kept_utc_days_not_90: stderr names the list and both counts" "list utc-days: expand readback-utc-days gives 93 statements against this source, not its expected_count 90"
RK_SRC="${RK_SRC_C}"
RAVEL_IMAGE_B="${RK_IMAGE_B}" rk_case readback_kept_shipped_leg_c --statements "${RK_SHIPPED}/run-b-leg-c.json" --real-s3-bucket-prefix mbr-4146-876e36
expect_rc readback_kept_shipped_leg_c 0
rk_shipped_ids "readback_kept_shipped_leg_c: the labels in order, every record id in order, the retry lists empty" \
  '{**{f"local-p{p}": ["rate", "pairs-sql", "pairs-flight"] for p in range(1, 6)},
    **{f"fanout-p{p}": ["rate", "count-15s", "count-60s", "count-instant", "presence", "pairs-flight"] for p in range(1, 6)},
    "diagnostic-deadline": ["rate"],
    **{f"overhead-p{p}": ["mb_single_gauge_instant-a", "mb_single_gauge_instant-b"] for p in range(1, 6)},
    **{f"overhead-aa-p{p}": ["mb_single_gauge_instant-a", "mb_single_gauge_instant-b"] for p in range(1, 6)},
    "local-600s": [], "fanout-600s": [], "overhead-600s": [], "overhead-aa-600s": []}'
check "readback_kept_shipped_leg_c: retry_timeout_s 600, no time limit, no droppable list" \
  '[(f["time_limit_s"], f["retry_timeout_s"]) for f in j("readback-kept.plan.json")["files"]] == [(None, 600)] and not any(l["droppable"] for l in j("readback-kept.plan.json")["lists"])'
check "readback_kept_shipped_leg_c: 66 records, 10 of them flight-sql through the bin, each with its figures line" \
  '(lambda v: sum(x["results"]["record_count"] for x in v) == 66 and sum(x["results"].get("diagnostics", {"by_source": {}})["by_source"].get("figures-line", 0) for x in v) == 10 and not any("skipped" in x["results"]["classes"] for x in v))(j("stamps.json")["readback_kept"]["lists"].values())'
if [ "$(grep -c '^flight-bin ' "${LOG}")" = 10 ]; then
  pass "readback_kept_shipped_leg_c: the bin ran once per flight-sql statement"
else
  fail "readback_kept_shipped_leg_c: $(grep -c '^flight-bin ' "${LOG}") flight-bin calls, want 10"
fi
check "readback_kept_shipped_leg_c: the rate grid is 121 points 15 s apart ending at the newest sample" \
  '(lambda s: s["range_ms"] // s["step_ms"] + 1 == 121 and s["step_ms"] == 15000 and s["end_offset_ms"] == 0)(j("readback-kept.plan.json")["lists"][0]["statements"][0]) and j("readback-kept.plan.json")["lists"][0]["base_ms"] == j("readback-kept.plan.json")["source"]["newest_ms"]'
check "readback_kept_shipped_leg_c: the SQL window is the grid's first and last instants" \
  '"ts >= TIMESTAMP '"'"'" in j("readback-kept.plan.json")["lists"][0]["statements"][1]["request"]["body"]["query"] and "{{" not in j("readback-kept.plan.json")["lists"][0]["statements"][1]["request"]["body"]["query"] and j("readback-kept.plan.json")["lists"][0]["statements"][1]["request"]["body"]["end"] - j("readback-kept.plan.json")["lists"][0]["statements"][1]["request"]["body"]["start"] == 1800'
check "readback_kept_shipped_leg_c: fanout on three services, diagnostic-deadline at 600 s" \
  'j("readback-kept.plan.json")["lists"][5]["services"] == ["ravel-server", "ravel-worker-1", "ravel-worker-2"] and (lambda c: c[c.index("--gc-max-query-duration") + 1] == "600s")(j("diagnostic-deadline.overlay.yml")["services"]["ravel-server"]["command"])'
check "readback_kept_shipped_leg_c: the local rate retry is diagnostic-deadline's pass, the fanout rate keeps its own" \
  '(lambda ls: [s["id"] for s in ls["local-600s"]["candidates"]] == ["pairs-sql", "pairs-flight"] and ls["local-600s"]["retry_covered"] == {"rate": "diagnostic-deadline"} and [s["id"] for s in ls["fanout-600s"]["candidates"]][0] == "rate" and "diagnostic-deadline-600s" not in ls)({l["label"]: l for l in j("readback-kept.plan.json")["lists"]})'
check "readback_kept_shipped_leg_c: overhead server b on RAVEL_IMAGE_B, overhead-aa on --ravel-image, later passes keep the processes" \
  'j("overhead-p1.overlay.yml")["services"]["ravel-server-b"]["image"] == "ghcr.io/nofireai/ravel-server:other@sha256:" + "0" * 63 + "1" and j("overhead-aa-p1.overlay.yml")["services"]["ravel-server-b"]["image"] == j("stamps.json")["ravel_image"]["reference"] and all(j("stamps.json")["readback_kept"]["lists"][f"{g}-p{p}"]["recreated"].startswith("no:") for g in ("overhead", "overhead-aa") for p in range(2, 6))'
check "readback_kept_shipped_leg_c: overhead's and overhead-aa's server b, and every list, carry no read permits" \
  'not any(v.startswith("--cpu-gate-read-permits") for g in ("overhead", "overhead-aa") for v in j(g + "-p1.overlay.yml")["services"]["ravel-server-b"]["command"]) and not any(l["server_b_read_permits"] is not None for l in j("readback-kept.plan.json")["lists"])'
check "readback_kept_shipped_leg_c: mb_single_gauge_instant at the newest sample, a then b" \
  '[(s["target"], s["query"], s["end_offset_ms"]) for s in j("readback-kept.plan.json")["lists"][11]["statements"]] == [(t, "metricsbench_gauge_cpu_percent{job=\"metricsbench-api\",region=\"eu-west-1\",instance=\"metricsbench-instance-0\"}", 0) for t in ("a", "b")] and j("readback-kept.plan.json")["lists"][11]["base_ms"] == j("readback-kept.plan.json")["source"]["newest_ms"]'
check "readback_kept_shipped_leg_c: overhead uninstrumented on b (its retry list too), every other list on none" \
  '{l["label"]: l["uninstrumented"] for l in j("readback-kept.plan.json")["lists"]} == {l["label"]: (["b"] if l["group"] == "overhead" else []) for l in j("readback-kept.plan.json")["lists"]} and j("readback-kept.plan.json")["lists"][-2]["label"] == "overhead-600s" and j("readback-kept.plan.json")["lists"][-2]["uninstrumented"] == ["b"] and j("stamps.json")["readback_kept"]["lists"]["overhead-p1"]["results"]["diagnostics"]["by_source"] == {"response": 1, "not-instrumented": 1} and j("stamps.json")["readback_kept"]["diagnostics"]["verdict"] == "passed"'
RK_SRC="${RK_SRC_SAVED}"

finish
