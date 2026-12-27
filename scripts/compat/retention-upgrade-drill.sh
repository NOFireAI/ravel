#!/usr/bin/env bash
# Retention upgrade drill (issues #5570 and #5571, ADR-5558).
#
# v0.39.0's retention pass lists cidx/ before its first delete, and the
# maintain role it shipped does not allow that, so under it expired logs stay
# in the bucket. This drill shows that with the published v0.39.0 binaries on
# a store that enforces the role files, and then that the build under test
# deletes them. One leg per run:
#   walk       the operator who copied the old role: v0.39.0 through all three
#              retention steps, the build under test under the same role, then
#              under the corrected one
#   corrected  the operator who updated the role first: the build under test
#              under the corrected role from its first pass
#   walk-fold  walk with the scheduled catalog fold on in both builds, as a
#              shipped maintain process runs it (issue #5598)
#   walk-index the maintain role loses the count-index grants after an index was
#              built (issue #5590). This leg is constructed: it stands for a role
#              that lost the grants after an index existed, not for the upgrade
#              path. Neither v0.39.0's server nor its maintain role can write one
#   corrected-index
#              the same index, and the role stays corrected (issue #5590)
#   late-write corrected, with writes that land in an expired bucket after its
#              tombstone, after its marker and after its deletion (issue #5571)
#   erasure    the corrected role and the fold on: an erasure request to a
#              verified completion, and a rewrite that lost a part (issue #5571)
#
# usage: retention-upgrade-drill.sh PHASE --leg LEG
#   preflight        binary pins, versions, a store of this run's own, the role
#                    policy preflight on its own bucket, one store user per role
#   old              v0.39.0 writes logs that will expire, logs that will not,
#                    and logs that will expire under a legal hold
#   old-retention    (walk, walk-fold) v0.39.0, old role: tombstone, marker,
#                    refused LIST
#   upgrade-refused  (walk, walk-fold) the build under test, old role, one pass
#   inert            (walk) sys/compat is created and the families of the count
#                    index are activated; the build under test, still under the
#                    old role, compacts new logs, and its index PUT is refused
#   head-blocked     (walk-fold) the same build and role: a bucket the catalog
#                    HEAD still names, before and after the fold drops it
#   index-built      (walk-index, corrected-index) the activations, then the
#                    build under test under the corrected role compacts new logs
#                    and publishes their index
#   index-refused    (walk-index) the old role again: the three retention steps
#                    over everything written so far, the index included
#   access-returns   (walk, walk-fold, walk-index) the same build with the
#                    corrected role's user
#   corrected        (corrected, corrected-index) the build under test, corrected
#                    role, the three retention steps
#   late-write       (late-write) the three retention steps with a landing after
#                    each, and the steps again for the last landing
#   erasure          (erasure) a request, its rewrites, a fold by ravel-cli, the
#                    completion, ravel-cli erase verify, and the deletes
#   missing-part     (erasure) a second request; its rewrite loses a part before
#                    completion, and one process runs two passes
#   verdict          one row per rule; exit 1 when any failed or is missing
#   all              every phase of the leg in order
#   stop             stop whatever a phase left running
#   figures          print the figures the verdict will want; runs nothing
#   plan             print the steps the phases take; runs nothing
# The objects under the hold are counted after every phase, not in one of
# their own.
#
# Exit: 0 passed, 1 refused or failed, 64 bad usage. A process that would not
# follow the moved clock is not started; a "faketime:" line says why.
#
# Environment (defaults in brackets):
#   DRILL_STORE_BIN  the RustFS 1.0.0 glibc server binary, copied out of the
#                    image .github/workflows/retention-upgrade-drill.yml pins
#                    (required). The drill starts it itself, on an empty
#                    directory, so it never touches another store.
#   DRILL_OLD        v0.39.0 asset directory [.dd-tools/v0390], holding
#                    ravel-server-linux-<arch> and ravel-cli-linux-<arch>
#   DRILL_NEW        ravel-server under test [debug/ravel-server in the cargo
#                    target directory]
#   DRILL_NEW_CLI    (erasure) ravel-cli under test [debug/ravel-cli in the same
#                    directory]
#   DRILL_NEW_SHA    the commit DRILL_NEW was built from [HEAD]; printed, not
#                    checked, since the binary does not report it
#   DRILL_RUN        state directory [.dd-tools/retention-upgrade]; one
#                    subdirectory per leg, and a leg that ran needs a fresh one
#   DRILL_PORT       first of the five local ports used [19640]. Keep it
#                    below the kernel's ephemeral range (32768 and up on
#                    Linux): a port in that range can be the local port of a
#                    server's own outbound connection, and the bind then
#                    fails although nothing listens on it
#   DRILL_FAKETIME_LIB
#                    libfaketimeMT.so.1 [where Debian and Ubuntu install it]
#   DRILL_RULES      the alert rule file [deploy/prometheus/ravel.rules.yaml]
#   DRILL_MC         see drill-lib.sh; without it the admin client needs docker
#   DRILL_ALLOW_UNPINNED_OLD=1
#                    accept v0.39.0 binaries with another sha256, such as an
#                    arm64 host's, for which no pin is recorded here. The
#                    verdict prints that it was set.
#
# The clock. Retention works in hours, so the clock is moved with libfaketime.
# The store, both servers, ravel-cli, the writer and the S3 helper read one
# offset file and start through drill-faketime-run.sh. The admin client (mc)
# is a Go program, which reads the clock without libc, so a preloaded library
# does not move it. The store refuses a signature 900 s off its own time, so
# every user and policy exists before the first jump. curl on /readyz and the
# clock proof sign nothing and stay on the real clock. Seven jumps in
# corrected, eight in walk and erasure, nine in the other legs, H being the
# hour the first logs land in:
#   align              to H:05, so that no write straddles an hour
#   seal               past H's seal: v0.39.0 compacts the first logs
#   superseded         past the protection horizon of that compaction's inputs
#   superseded-window  past their pinned-query window: v0.39.0 deletes them
#   expiry, horizon, window
#                      the three retention steps of ADR-5558 decision 3
#   blocked, blocked-window
#                      (walk-fold) steps 2 and 3 again, for hour H+2
#   inert-seal         (walk) past the seal of the logs the inert phase writes
#   index-hour, index-seal
#                      (walk-index, corrected-index) to an hour of its own for
#                      the logs that get an index, and past that hour's seal
#   late-horizon, late-window
#                      (late-write) steps 2 and 3 again, for the last landing
#   erase-seal, erase-horizon, erase-window
#                      (erasure) past the seal of the hour the request was made
#                      in, then the two waits of the objects its rewrites
#                      superseded
#   missing-seal       (erasure) past the seal of the logs of missing-part
# The seal and superseded jumps are here because the superseded-input sweep
# runs before the LIST the role refuses (sweep_shard_with_holds in
# crates/ravel-maintain/src/sweep.rs), so v0.39.0 would delete inputs still
# there at expiry, and "expired objects deleted" would not be 0. The
# fixture-* rows fail if v0.39.0 did not delete them before that.
#
# The fold (walk-fold and erasure). A maintain process folds its tenants every
# --fold-interval-secs and names the result in t/<tenant>/catalog/l/HEAD. An
# hour is sealed for the fold once max_flush_lifetime 1 h + clock_skew_allowance
# 5 min + fold_safety_margin 15 min = 1 h 20 min have passed since it ended:
# DEFAULT_MAX_FLUSH_LIFETIME_NS, DEFAULT_CLOCK_SKEW_ALLOWANCE_NS and
# DEFAULT_FOLD_SAFETY_MARGIN_NS in crates/ravel-catalog/src/config.rs. So:
#   seal (H+2:15)      is five minutes short of sealing hour H at H+2:20
#   superseded (H+27:25)
#                      seals through hour H+25, so H and H+2: this is the jump
#                      that puts the fixture's expiring hours into HEAD, H as
#                      its compacted part because the compaction came first
#   expiry (H+73:20)   seals the hour of the kept logs, H+55
#   blocked            is there for the HEAD blocker, not for a seal
# The expiry jump lands between the expiry of hour H (H+72:05) and of hour H+2
# (H+74:15), so v0.39.0 retires them one step apart:
#   hour H    v0.39.0 writes the tombstone at expiry; its fold drops the hour
#             from HEAD at horizon; its pass then writes the marker, and is
#             refused the LIST at window. The build under test deletes the hour
#             in its first pass and waits for no fold: it is blocked by HEAD on
#             0 buckets there, because v0.39.0 cannot have reached that LIST
#             before its own fold had dropped the hour.
#   hour H+2  v0.39.0 writes the tombstone at horizon, after that step's fold,
#             and no fold runs again before the upgrade. The build under test
#             finds HEAD naming it past its protection horizon (jump blocked)
#             and may delete nothing of it until its own fold has dropped it
#             and the marker has aged (jump blocked-window).
# With no re-fold request queued, a fold drops a tombstoned hour only when it
# advances the watermark (the retention-frontier reconcile of
# crates/ravel-catalog/src/fold.rs), so a second fold within one step leaves
# HEAD as it was. Which of fold and pass comes first is set by the fold
# interval: 10 s puts it before the first pass at 20 s, 45 s after it, and the
# default of 300 s after the process has gone.
# HEAD is read with v0.39.0's `ravel-cli catalog inspect --signal logs
# --entries`, whose lines name the data object of each entry.
#
# The build under test has no log field and no metric for a bucket the HEAD
# blocks: MaintainReport.blocked_by_snapshot (crates/ravel-maintain/src/scan.rs)
# is not in the pass line of services/ravel-server/src/maintain.rs. The
# blocked-by-head row is therefore the pass line's `retired`, less its
# `blocked_by_pinned_window`, less the buckets the listing after the pass shows
# emptied; blocked-head-buckets reads HEAD itself after the same pass.
#
# The catalog's own objects. Each fold that advances the watermark writes a new
# last part under catalog/l/snap/ and leaves the old one, which the
# unreferenced-catalog sweep deletes a protection horizon after it was written.
# At the end every part that named an expired object is older than that, so
# catalog-parts-left is 0. No row counts catalog/l/idx/. A logs fold whose
# snapshot holds no entry writes a name-postings object there, 93 bytes; one
# with entries abandons its postings build (issue #5603). Such an object belongs
# to no expired hour, and removing a superseded one is the unreferenced-catalog
# sweep's work, not retention's.
#
# The count index (walk's inert phase, walk-index, corrected-index).
#   Activation. v0.39.0's ravel-cli runs it, as store user admin: that release
#   already writes compaction-record 3, rewrite-record 2 and didx 1 into
#   sys/compat, and a second binary would add its build to every run. It runs
#   while no server is up, so every server started later reads the result.
#   Build. A server decides at startup whether it builds
#   (services/ravel-server/src/count_index_build.rs). In inert it is left at its
#   default, which is on; in index-built the flag is given. A build that is off
#   attempts no PUT, and then inert-index-puts-refused is 0 and fails.
#   Refused PUT. No metric names the index: ravel_store_errors_total counts one
#   as it counts any refused PUT. The signal is two WARN lines of
#   crates/ravel-maintain/src/publish.rs, one with the key and the store's error,
#   one saying that the output is published without its index.
#   Fold. Off in the index legs too. Compaction builds the index and names it in
#   its own record, and retention finds it by a LIST, so neither needs a catalog
#   HEAD. A query finds an index through HEAD, and the drill runs none. With
#   the fold on, the index legs would need walk-fold's extra steps and would
#   differ from walk in two things at once.
#   Expiry. The index bucket is written after everything v0.39.0 wrote, so what
#   is kept in the other legs expires here with it: four buckets of the plain
#   tenant, hours H, H+2, H+39 and H+40. The log that has to outlive these legs
#   is written after the first retention step.
#
# Late writes (late-write). The sweep-rules table of docs/deletion-and-gc.md, row
# "retention", says what goes and when:
#   targets        "everything in a tombstoned bucket, every key a LIST of its
#                  `cidx/<shard>/<ingest_hour>/` prefix finds included, named by a
#                  record or not, tombstone deleted last"
#   preconditions  "now >= tombstone.retired_at_ns + protection_horizon", and
#                  "the bucket's unnamed-since marker matches the tombstone and
#                  `observed_unix_ns + max_query_duration + head_cache_ttl +
#                  4 * clock_skew_allowance <= now`"
#   anchor         "tombstone retired_at_ns; for the window, the marker's
#                  observed_unix_ns"
# So a late write has no horizon of its own. It is kept until the bucket's
# tombstone and marker have aged and goes with the bucket, whenever it landed.
# Once the tombstone is gone the bucket is an expired one like any other. The leg
# lands one write of hour H+2 at each of three times:
#   early  after the expiry pass, inside the protection horizon: kept by the
#          horizon pass, gone after the window pass
#   mid    after the horizon pass, past the protection horizon and inside the
#          pinned-query window: gone after the window pass, 1 h 25 min 30 s later
#   after  after the window pass, when the bucket and its tombstone are gone: a
#          new tombstone, a new marker 25 h 10 min later, gone 5130 s after that
# How a write gets there. The gateway under test puts none there: a flush granted
# its permit past its ingest hour's end plus max_flush_lifetime is abandoned
# before any store call (abandon_hour_bound, crates/ravel-ingest/src/log_shard.rs), and the
# hour expires RETENTION_H after it. v0.39.0's gateway therefore writes the three
# logs in their own hour, the S3 helper takes each commit record and data object
# out of the bucket under the root credential, and puts the same bytes back at the
# landing, the data object first, the order a flush writes them in.
#
# The erasure (erasure). ADR-5558 decision 4 names a request, `ravel-cli catalog
# fold` and `ravel-cli erase verify`. Those three alone end pending:
#   A maintain pass has to rewrite the buckets before the fold, and one after it
#   writes the .done. It is the same process: a request waits for a HEAD version
#   other than the one that process read when it first listed the rewrite (the
#   first-sight condition, run_erasure_pass in
#   services/ravel-server/src/maintain.rs).
#   The hour open at the request is in its scope in every shard, so it has to
#   seal first (jump erase-seal).
#   The fold re-lists DEFAULT_FOLD_RECONCILE_WINDOW_HOURS = 26 hours below its
#   last watermark, H+37 here. Hours H and H+2 are below that, so it names them
#   with --refold-from-hour and --refold-to-hour.
#   It runs as store user new-maintain: the admin role may not write
#   t/*/catalog/.
# The maintain process keeps the shipped fold interval of 300 s and is stopped
# after two or three passes, so the fold by ravel-cli comes before its own; were
# it later, that fold would be a no-op and erase-folds would fail. The erase and
# fold commands are the build under test's, as the servers of this phase are.
# The request has no event window and matches subject=plain-1, an attribute the
# writer adds in this leg only. The first log of each batch has it: of hour H
# one row of two, of hours H+2 and H+39 the only row. Three buckets are
# rewritten, and only hour H's rewrite has a part.
#
# The missing part (erasure). The request of missing-part takes the time of the
# last jump as its window start, so only the two logs of hour H+68 are in its
# scope. The first pass compacts them and rewrites the result; the request waits
# for a newer HEAD, and no fold runs. Then the S3 helper removes the part the
# rewrite record names, under the root credential, and one new process runs two
# passes. A part of a rewrite whose request has completed would show nothing:
# the parts are checked only while the live rewrite names a pending request
# (erasure_rewrite_bucket, crates/ravel-maintain/src/erasure_rewrite.rs).
# The signal is the WARN line "maintenance: erasure rewrite of a bucket failed",
# whose error field holds the message of RewriteLiveRecordPartMissing
# (crates/ravel-maintain/src/error.rs) with the part's key. The line does not
# print the variant's name.
#
# Why these are two legs, and not phases of the five others. A late write in the
# bucket of corrected or walk would change what their fixture-*, deleted-* and
# refused-* rows count, and an erasure would rewrite the objects those rows
# follow. In legs of their own the other five keep their steps and rows.
# missing-part is a phase of the erasure leg: it needs the same writer attribute
# and the same ravel-cli, its request leaves the older hours out, and no hour
# expires on the way: hour H does at H+72:05 and the leg ends at H+70:20.
#
# Rules on the path of these legs that read a store last_modified (they
# hold only because the store is moved too; clock-* rows prove it was):
#   crates/ravel-maintain/src/read.rs is_late_stamp: a commit stamped after
#     its hour's cutoff is left out of a compaction
#   crates/ravel-maintain/src/sweep.rs object_age_ns: the age of an
#     unreferenced part or index, and of an orphaned data object; and, in
#     walk-fold only, of a snapshot part HEAD no longer names
#   crates/ravel-maintain/src/claim_guard.rs: when a compaction claim expires
#   crates/ravel-maintain/src/memo_snapshot.rs check_listed and admit: which
#     memo snapshots a starting maintain process reads
#   crates/ravel-fleet/src/worker_set.rs mtime_stale: which maintain workers
#     are alive
# Not crossed: crates/ravel-ingest/src/reconcile.rs, the gateway's reconcile
#   loop: reconcile_once lists only prefixes of tenants the process already
#   tracks, and old-gateway-3, the one that waits for a maintain pass, gets its
#   first write after the wait and is stopped at once, as are the gateways of the
#   build under test; late_writes.rs (needs a certificate in sys/compat, and the
#   drill certifies nothing), migrate.rs (an operator command), sweep.rs
#   late_commit_buckets (needs an erasure request; the erasure leg crosses it
#   when the .dreq is due: a commit stamped after its hour's cutoff keeps it).
#
# Changed from a shipped deployment, and what the drill does not show for it:
#   --disable-fold (every leg but walk-fold and erasure)  there is no catalog
#     HEAD, so nothing about its delete blocker, nor about an index that HEAD names
#   --fold-interval-secs 10 or 45 (walk-fold and erasure, some processes)  not
#     how long a bucket stays blocked at the shipped 300 s; the order of fold and pass is
#     arranged, not met by chance
#   --maintain-interval-secs 20  nothing about the pace of the shipped 300 s
#   --retention-default 72h  nothing about another window, or a tenant's own
#   --shards 3  nothing about more shards; the logs are in one shard per tenant
#   --maintain-key-file, a new key for each process  the registry record of the
#     process before it, which outlives it by minutes, takes no share of the
#     shards; so nothing about several replicas, a hand-over or a memo kept
#     across a restart
#   --tenant-token on the command line  nothing about token files or OIDC
#   --listen-http, --listen-grpc on loopback  nothing about TLS or a proxy
#   compat init and activate by v0.39.0's ravel-cli  nothing about those commands
#     in the build under test
#   a fold by hand while the maintain process runs (erasure)  nothing about the
#     re-fold that process queues for itself, which its next scheduled fold runs
#   objects taken out and put back under the root credential (late-write)  not a
#     flush that lands late: the object keeps its key and the creation time in its
#     name, v0.39.0 wrote it, and only the store's modification time is late; with
#     the fold off, nothing about a HEAD that names a late object
#   a part removed under the root credential (erasure, missing-part)  nothing
#     about how a part comes to be missing, nor about the sweep after the
#     protection horizon, which deletes the inputs the rewrite replaced
# --count-index-build in index-built is the shipped default, given by name.
# The store is RustFS over plain HTTP with static keys (RAVEL_S3_*), so nothing
# about AWS or instance roles. The version probe of the preflight phase runs
# --store memory and --tenant-hash-unkeyed; no row but the versions rests on it.
set -euo pipefail

SHARDS=3
RETENTION_H=72
INTERVAL_S=20
# walk-fold: the fold interval that puts a process's first fold before its first
# pass, and the one that puts it after. Both loops first wait one interval, plus
# up to a tenth of it.
FOLD_FIRST_S=10
FOLD_AFTER_S=45
# How far a process's clock may be from the offset: the Date header has whole
# seconds and libfaketime rereads the offset every 2 s.
CLOCK_TOLERANCE_S=5

# The jumps, in seconds after the one before. DEFAULT_PROTECTION_HORIZON_NS is
# 25 h 05 min and the pinned-query window 3600 + 30 + 4 * 300 = 4830 s
# (crates/ravel-maintain/src/config.rs); each jump past one adds 5 min.
JUMP_SEAL_S=$((2 * 3600 + 600))             # H+2:15; H seals at H+2:05
JUMP_SUPERSEDED_S=$((25 * 3600 + 600))      # H+27:25
JUMP_SUPERSEDED_WINDOW_S=$((12 * 3600))     # H+39:25, late enough that the logs written then outlive the drill
JUMP_EXPIRY_S=$((36 * 3600))                # H+75:25; the second logs expire at H+74:15
JUMP_HORIZON_S=$((25 * 3600 + 600))         # H+100:35
JUMP_WINDOW_S=$((4830 + 300))               # H+102:00; the kept logs expire at H+111:25
# walk-fold, where the last jump is 23 h later than in the other legs, so that
# the kept logs are written later too, and hour H+2 expires a step after H.
FOLD_JUMP_SUPERSEDED_WINDOW_S=$((28 * 3600))            # H+55:25
FOLD_JUMP_EXPIRY_S=$((17 * 3600 + 3300))                # H+73:20; H expires at H+72:05, H+2 at H+74:15
FOLD_JUMP_HORIZON_S=$((25 * 3600 + 600))                # H+98:30
FOLD_JUMP_WINDOW_S=$((4830 + 300))                      # H+99:55
FOLD_JUMP_BLOCKED_S=$((24 * 3600))                      # H+123:55; past the horizon of H+2's tombstone at H+123:35
FOLD_JUMP_BLOCKED_WINDOW_S=$((4830 + 300))              # H+125:21; the kept logs expire at H+127:25
# walk, after the window jump: the inert logs land in hour H+102, which seals at
# H+104:05.
INERT_JUMP_SEAL_S=$((2 * 3600 + 600))                   # H+104:10; the kept logs expire at H+111:25
# walk-index and corrected-index, after superseded-window at H+39:25.
INDEX_JUMP_HOUR_S=3600                                  # H+40:25; an hour with no other log in it
INDEX_JUMP_SEAL_S=$((2 * 3600 + 600))                   # H+42:35; hour H+40 seals at H+42:05
INDEX_JUMP_EXPIRY_S=$((70 * 3600))                      # H+112:35; the indexed logs expire at H+112:25
# The horizon and window jumps are walk's: H+137:45 and H+139:10. The kept logs
# are written at H+112:35 and expire at H+184:35.
# late-write: the kept logs are written later than in corrected, so that they
# outlive two more steps. The horizon and window jumps are corrected's.
LATE_JUMP_SUPERSEDED_WINDOW_S=$((33 * 3600))            # H+60:25
LATE_JUMP_EXPIRY_S=$((15 * 3600))                       # H+75:25; the horizon jump ends at H+100:35, the window one at H+102:00
LATE_JUMP_HORIZON_S=$((25 * 3600 + 600))                # H+127:10
LATE_JUMP_WINDOW_S=$((4830 + 300))                      # H+128:36; the kept logs expire at H+132:25
# erasure, after superseded-window at H+39:25.
ERASE_JUMP_SEAL_S=$((2 * 3600 + 600))                   # H+41:35; a pass may plan hour H+39 from H+41:06, a fold seals it at H+41:20
ERASE_JUMP_HORIZON_S=$((25 * 3600 + 600))               # H+66:45; past the protection horizon of the rewrites
ERASE_JUMP_WINDOW_S=$((4830 + 300))                     # H+68:10
MISSING_JUMP_SEAL_S=$((2 * 3600 + 600))                 # H+70:20; a pass may plan hour H+68 from H+70:06; hour H expires at H+72:05

# The fixture. One stream, so one shard, per tenant.
COMPACTED_WRITES=2    # the plain tenant, hour H: two commits, compacted into one part
LONE_WRITES=1         # the plain tenant, hour H+2: a lone commit is not compacted
KEPT_WRITES=1         # the plain tenant, hour H+39: does not expire
HELD_WRITES=1         # the held tenant, hour H
TENANTS=2
EXPIRED_BUCKETS=2     # of the plain tenant: hours H and H+2
HELD_BUCKETS=1
FIRST_BUCKETS=1       # of EXPIRED_BUCKETS, walk-fold: hour H, retired first
LATER_BUCKETS=1       # of EXPIRED_BUCKETS, walk-fold: hour H+2, a step later
INERT_WRITES=2        # walk, the plain tenant, hour H+102: compacted into one part, no index
INDEXED_WRITES=2      # the index legs, the plain tenant, hour H+40: compacted into one part with its index
INDEXED_BUCKETS=1     # the index legs: hour H+40; one compaction output, so one .cidx object
LATE_WRITES=3         # late-write, the plain tenant, hour H+2: withheld in old, one put back at each landing
ERASED_BUCKETS=3      # erasure, the plain tenant: hours H, H+2 and H+39, one matching row each
HEAD_BUCKETS=2        # of ERASED_BUCKETS: hours H and H+2, which HEAD names before the erasure
SPLIT_WRITES=2        # erasure, the plain tenant, hour H+68: one matching row, one other
ADMIN_CALLS=5         # the policy preflight and four users

OLD_VERSION=0.39.0
ALERT=RavelMaintainCountIndexListRefused
PIN_SERVER_AMD64=54ecf5f47b69f77c3ed3268aedb46a071f7c4a87b709f172420c862a215fa621
PIN_CLI_AMD64=d0674e70635918f9a4af23122a57e1d5588dbc67cbb0a0d405e8b4dc4d6f02d9

PHASES_WALK="old old-retention upgrade-refused inert access-returns"
PHASES_CORRECTED="old corrected"
PHASES_FOLD="old old-retention upgrade-refused head-blocked access-returns"
PHASES_WALKINDEX="old index-built index-refused access-returns"
PHASES_CORRECTEDINDEX="old index-built corrected"
PHASES_LATEWRITE="old late-write"
PHASES_ERASURE="old erasure missing-part"

# The ids of the two erasure requests.
ERASE_ID=00005571-0000-4000-8000-000000000001
MISSING_ID=00005571-0000-4000-8000-000000000002

# Which processes each clock-<step> row reads.
CLOCK_OLD="align:store,maintain,gateway seal:store,maintain,gateway superseded:store,maintain superseded-window:store,maintain,gateway"
CLOCK_STEPS="expiry:store,maintain horizon:store,maintain window:store,maintain"
CLOCK_COMMON="$CLOCK_OLD $CLOCK_STEPS"
CLOCK_WALK="$CLOCK_COMMON refused:store,maintain inert:store,gateway inert-seal:store,maintain returns:store,maintain"
CLOCK_CORRECTED="$CLOCK_COMMON"
CLOCK_FOLD="$CLOCK_COMMON refused:store,maintain blocked:store,maintain blocked-window:store,maintain returns:store,maintain"
CLOCK_CORRECTEDINDEX="$CLOCK_OLD index-hour:store,gateway index-seal:store,maintain $CLOCK_STEPS kept:store,gateway"
CLOCK_WALKINDEX="$CLOCK_CORRECTEDINDEX returns:store,maintain"
CLOCK_LATEWRITE="$CLOCK_COMMON late-horizon:store,maintain late-window:store,maintain"
CLOCK_ERASURE="$CLOCK_OLD erase-seal:store,maintain erase-horizon:store,maintain erase-window:store,maintain missing:store,gateway missing-seal:store,maintain"

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE="$ROOT/scripts/compat"
# shellcheck source=scripts/compat/drill-lib.sh
. "$HERE/drill-lib.sh"

usage() {
  sed -n '2,/^set -euo/p' "$0" | sed '$d'
  exit 64
}

PHASE=${1:-}
[ "${2:-}" = --leg ] && [ $# -eq 3 ] || usage
LEG=$3
case "$LEG" in
  walk) PHASES=$PHASES_WALK CLOCK=$CLOCK_WALK ;;
  corrected) PHASES=$PHASES_CORRECTED CLOCK=$CLOCK_CORRECTED ;;
  walk-fold)
    PHASES=$PHASES_FOLD CLOCK=$CLOCK_FOLD
    JUMP_SUPERSEDED_WINDOW_S=$FOLD_JUMP_SUPERSEDED_WINDOW_S
    JUMP_EXPIRY_S=$FOLD_JUMP_EXPIRY_S
    JUMP_HORIZON_S=$FOLD_JUMP_HORIZON_S
    JUMP_WINDOW_S=$FOLD_JUMP_WINDOW_S
    ;;
  walk-index) PHASES=$PHASES_WALKINDEX CLOCK=$CLOCK_WALKINDEX JUMP_EXPIRY_S=$INDEX_JUMP_EXPIRY_S ;;
  corrected-index) PHASES=$PHASES_CORRECTEDINDEX CLOCK=$CLOCK_CORRECTEDINDEX JUMP_EXPIRY_S=$INDEX_JUMP_EXPIRY_S ;;
  late-write)
    PHASES=$PHASES_LATEWRITE CLOCK=$CLOCK_LATEWRITE
    JUMP_SUPERSEDED_WINDOW_S=$LATE_JUMP_SUPERSEDED_WINDOW_S
    JUMP_EXPIRY_S=$LATE_JUMP_EXPIRY_S
    ;;
  erasure) PHASES=$PHASES_ERASURE CLOCK=$CLOCK_ERASURE ;;
  *) usage ;;
esac

# Whether the leg has a pass of the build under test under the old role.
refused_leg() {
  case "$LEG" in
    corrected | corrected-index | late-write | erasure) return 1 ;;
  esac
}

# The figures of the erasure leg after its fixture: no object expires in it.
erasure_figures() {
  local p
  echo "erase-requests 1"
  echo "erase-rewrites $ERASED_BUCKETS"
  echo "erase-rewritten-parts 1"                   # hour H keeps one row; the others keep none
  echo "erase-done-before-fold 0"
  echo "erase-folds 1"                             # the fold by ravel-cli was not a no-op
  echo "erase-relisted $HEAD_BUCKETS"
  echo "erase-done 1"
  echo "erase-dropped-rows $ERASED_BUCKETS"        # one matching row a bucket
  echo "erase-verify-exit 0"
  echo "erase-head-superseded 0"
  echo "erase-head-rewritten 1"                    # hour H's new part
  # What the rewrites replaced: hour H's compaction record and part, and a commit
  # record and a data object for each other log.
  echo "erase-superseded-kept $((2 + (LONE_WRITES + KEPT_WRITES) * 2))"  # by the pass past the horizon
  echo "erase-superseded-left 0"                   # after the pass past the window
  echo "erase-rewrites-left $((ERASED_BUCKETS + 1))"  # one part and three records
  echo "erase-requests-left 0"
  echo "missing-rewrites 1"
  echo "missing-parts 1"                           # one bucket, one row left
  echo "missing-pending 1"                         # the request, when the part goes
  echo "missing-removed 1"
  echo "missing-passes 2"
  echo "missing-refused-first 1"
  echo "missing-refused-second 1"
  echo "missing-refusals 2"
  echo "missing-passes-deferred 2"                 # neither reports a completion
  echo "missing-completions 0"
  echo "missing-request-left 1"
  echo "missing-other-deleted 0"
  echo "missing-other-failures 0"
  for p in $PHASES; do echo "held-deleted-$p 0"; done
  echo "new-failed-passes 0"                       # every process but the one named missing
  echo "new-sweeps-complete $((TENANTS * SHARDS))" # of the process named missing
  echo "end-tombstones 0"
  echo "end-markers 0"
  echo "refusals-retention 0"
  echo "refusals-sweep 0"
}

# The figures the verdict wants, "<name> <value>", from the fixture above.
stated_figures() {
  local p expired=$EXPIRED_BUCKETS commits=$LONE_WRITES compacted=1
  case "$LEG" in
    *-index)
      # What the other legs keep expires too, and so does the index bucket, whose
      # two compacted inputs are still there when the fixture is counted.
      expired=$((EXPIRED_BUCKETS + KEPT_WRITES + INDEXED_BUCKETS))
      commits=$((LONE_WRITES + KEPT_WRITES + INDEXED_WRITES))
      compacted=$((1 + INDEXED_BUCKETS))
      ;;
  esac
  # What is left to expire, of the plain tenant.
  echo "fixture-commit-records $commits"         # hour H's were compacted, and swept
  echo "fixture-compaction-records $compacted"   # hour H, and hour H+40 in the index legs
  echo "fixture-data-objects $commits"
  echo "fixture-parts $compacted"
  echo "fixture-kept $((KEPT_WRITES * 2))"       # a commit record and a data object each
  echo "fixture-held $((HELD_WRITES * 2))"
  echo "admin-calls $ADMIN_CALLS"
  echo "admin-calls-after-jump 0"
  if [ "$LEG" = walk-fold ] || [ "$LEG" = erasure ]; then
    # The precondition: HEAD at the end of the old phase, before any tombstone.
    echo "head-exists $TENANTS"
    echo "head-names-expiring $((LONE_WRITES + 1))"  # a data object and a part
    echo "head-names-held $HELD_WRITES"
  fi
  case "$LEG" in
    walk | *-index)
      echo "active-compaction-record 3"
      echo "active-rewrite-record 2"
      echo "active-didx 1"
      ;;
  esac
  case "$LEG" in
    walk)
      # What the inert phase added: its logs, their compaction, and no index.
      echo "inert-commit-records $INERT_WRITES"
      echo "inert-compacted 1"
      echo "inert-compaction-records 1"
      echo "inert-parts 1"
      echo "inert-index-puts-refused 1"            # one per compaction output
      echo "inert-unindexed-outputs 1"
      echo "inert-index-objects 0"
      ;;
    *-index)
      echo "index-objects $INDEXED_BUCKETS"
      echo "end-index-objects 0"
      ;;
  esac
  if [ "$LEG" = erasure ]; then
    erasure_figures
    return
  fi
  if [ "$LEG" = late-write ]; then
    # A write is two objects, its commit record and its data object.
    echo "late-withheld $((LATE_WRITES * 2))"
    echo "late-early-landed 2"
    echo "late-early-tombstone 1"                  # there when the write lands
    echo "late-early-kept 2"                       # by the horizon pass, 25 h 10 min after the tombstone
    echo "late-early-left 0"                       # after the window pass
    echo "late-mid-landed 2"
    echo "late-mid-tombstone 1"
    echo "late-mid-left 0"                         # after the window pass, 5130 s after it landed
    echo "late-window-tombstones 0"                # the bucket is retired, both late writes with it
    echo "late-after-landed 2"
    echo "late-after-tombstones 1"                 # its own, from the next pass
    echo "late-after-kept 2"                       # by that pass
    echo "late-after-kept-horizon 2"
    echo "late-after-markers 1"
    echo "late-after-left 0"
  fi
  # A hold stops the deletes, not the tombstone or the marker.
  echo "tombstones-written $((expired + HELD_BUCKETS))"
  if [ "$LEG" = walk-fold ]; then
    echo "markers-written $((FIRST_BUCKETS + HELD_BUCKETS))"
  else
    echo "markers-written $((expired + HELD_BUCKETS))"
  fi
  for p in $PHASES; do echo "held-deleted-$p 0"; done
  echo "kept-deleted 0"
  # Everything of the fixture that expired and is not held.
  echo "deleted-commit-records $commits"
  echo "deleted-compaction-records $compacted"
  echo "deleted-data-objects $commits"
  echo "deleted-parts $compacted"
  echo "new-failed-passes 0"
  # The last process of the build under test finished its sweep of every
  # tenant and shard, so a refusal count of 0 there is a count, not a gap.
  echo "new-sweeps-complete $((TENANTS * SHARDS))"
  echo "end-tombstones 0"
  echo "end-markers 0"
  if refused_leg; then
    if [ "$LEG" = walk-index ]; then
      echo "refused-index-objects $INDEXED_BUCKETS"
    else
      echo "old-denied-units $TENANTS"             # one shard per tenant has an expired bucket
      echo "old-deleted 0"
    fi
    echo "refused-tombstones $expired"
    echo "refused-markers $expired"
    if [ "$LEG" != walk-fold ]; then
      echo "refused-swept-partial $expired"
    else
      echo "upgrade-head-buckets $LATER_BUCKETS"   # v0.39.0's fold dropped hour H
      echo "refused-emptied $FIRST_BUCKETS"
      echo "blocked-head-buckets $LATER_BUCKETS"
      echo "blocked-by-head $LATER_BUCKETS"
      echo "blocked-deleted 0"
      echo "blocked-markers 0"
      echo "cleared-folds 1"
      echo "cleared-head-buckets 0"
      echo "cleared-markers $EXPIRED_BUCKETS"
      echo "last-emptied $EXPIRED_BUCKETS"
      echo "last-blocked 0"
      echo "end-head-expired 0"
      echo "end-head-kept $KEPT_WRITES"
      echo "catalog-parts-left 0"
    fi
    # Once per tenant and shard: retention lists only a shard with an expired
    # bucket, and does so before it looks at the hold; the first pass of a
    # process sweeps every shard.
    echo "refusals-retention $TENANTS"
    echo "refusals-sweep $((TENANTS * SHARDS))"
    echo "alert-scrapes 2"                       # before and after the refused pass
    echo "returns-refusals-retention 0"
    echo "returns-refusals-sweep 0"
  else
    echo "refusals-retention 0"
    echo "refusals-sweep 0"
  fi
}

# Every row the verdict must hold, exactly once.
row_names() {
  local item
  echo old-release
  echo policy-preflight
  for item in $CLOCK; do echo "clock-${item%%:*}"; done
  stated_figures | cut -d' ' -f1
  if refused_leg; then
    if [ "$LEG" != walk-index ]; then echo old-list-denied; fi
    echo alert
  fi
}

case "$(uname -m)" in
  x86_64) ARCH=amd64 PIN_SERVER=$PIN_SERVER_AMD64 PIN_CLI=$PIN_CLI_AMD64 LIBDIR=x86_64-linux-gnu ;;
  aarch64 | arm64) ARCH=arm64 PIN_SERVER=none-recorded PIN_CLI=none-recorded LIBDIR=aarch64-linux-gnu ;;
  *) die "no v0.39.0 release asset for $(uname -m)" ;;
esac

OLD=$(realpath -m "${DRILL_OLD:-$ROOT/.dd-tools/v0390}")
OLD_SERVER="$OLD/ravel-server-linux-$ARCH"
OLD_CLI="$OLD/ravel-cli-linux-$ARCH"
NEW=$(realpath -m "${DRILL_NEW:-${CARGO_TARGET_DIR:-$ROOT/target}/debug/ravel-server}")
NEW_CLI=$(realpath -m "${DRILL_NEW_CLI:-${CARGO_TARGET_DIR:-$ROOT/target}/debug/ravel-cli}")
D=$(realpath -m "${DRILL_RUN:-$ROOT/.dd-tools/retention-upgrade}")/$LEG
RULES=${DRILL_RULES:-$ROOT/deploy/prometheus/ravel.rules.yaml}
LIB=${DRILL_FAKETIME_LIB:-/usr/lib/$LIBDIR/faketime/libfaketimeMT.so.1}
NEW_ROLE="$ROOT/deploy/iam/maintain.json"
JUDGE="$HERE/retention_drill.py"
BUCKET=retention-upgrade-$LEG
PORT=${DRILL_PORT:-19640}
GATEWAY_URL="http://127.0.0.1:$PORT"
MAINTAIN_URL="http://127.0.0.1:$((PORT + 2))"
STORE_URL="http://127.0.0.1:$((PORT + 4))"
# Upper bound on the life of every process the drill starts.
# shellcheck disable=SC2034  # read by spawn in drill-lib.sh
LIFE=45m

# In front of every process that has to follow the clock.
CLOCKED=(env LD_PRELOAD="$LIB" FAKETIME_TIMESTAMP_FILE="$D/offset" FAKETIME_CACHE_DURATION=2
  FAKETIME_DONT_FAKE_MONOTONIC=1 "$HERE/drill-faketime-run.sh")

need() {
  [ "$PHASE" = plan ] || [ -s "$1" ] || die "no $1: run the $2 phase first"
}

# --- steps -------------------------------------------------------------------
#
# A phase is a list of the functions below. Each names itself to `step` first,
# which records it in $D/steps, or, for `plan`, prints it and skips the rest.

step() {
  if [ "$PHASE" = plan ]; then
    echo "$*"
    return 1
  fi
  echo "$*" >> "$D/steps"
  say "$*"
}

store_env() {
  export DRILL_S3_ENDPOINT=$STORE_URL DRILL_S3_ACCESS_KEY=drillroot
  DRILL_S3_SECRET_KEY=$(cat "$D/root.secret") || die "no $D/root.secret: run the preflight phase first"
  export DRILL_S3_SECRET_KEY
}

store_up() {
  step store-up || return 0
  local i
  if (exec 3<> "/dev/tcp/127.0.0.1/${STORE_URL##*:}") 2> /dev/null; then
    die "something already listens on ${STORE_URL#http://}"
  fi
  mkdir "$D/store" "$D/store/data" "$D/store/home"
  store_env
  RUSTFS_ACCESS_KEY=$DRILL_S3_ACCESS_KEY RUSTFS_SECRET_KEY=$DRILL_S3_SECRET_KEY \
    spawn "$D/store.server" env -C "$D/store" HOME="$D/store/home" RUSTFS_ADDRESS="${STORE_URL#http://}" \
    RUSTFS_CONSOLE_ENABLE=false RUSTFS_OBS_LOG_DIRECTORY= "${CLOCKED[@]}" "$STORE_BIN" "$D/store/data"
  for i in $(seq 1 60); do
    if curl -fsS -o /dev/null -m 2 "$STORE_URL/health" 2> /dev/null; then return 0; fi
    sleep 1
  done
  die "the store did not become healthy (see $D/store.server.log)"
}

policy_preflight() {
  step admin policy-preflight || return 0
  store_env
  drill_iam_preflight "$D/policy" "retention-policy-$LEG" || die "the store does not enforce the role files"
}

# Store user $1 with role file $2 on the drill's own bucket.
admin_user() {
  step admin user "$1" || return 0
  store_env
  mkdir -p "$D/users"
  drill_iam_user "$D/users" "$1" "$2" "$BUCKET" < /dev/null || die "no store user $1 (see $D/users/$1.admin.log)"
}

make_bucket() {
  step bucket || return 0
  s3 root mb "$BUCKET" || die "could not create bucket $BUCKET"
}

# drill_s3.py under the drill's clock, as store user $1 or root.
s3() {
  local user=$1 key secret
  shift
  store_env
  if [ "$user" = root ]; then
    key=$DRILL_S3_ACCESS_KEY secret=$DRILL_S3_SECRET_KEY
  else
    key=$user secret=$(cat "$D/users/$user.secret")
  fi
  S3_ENDPOINT=$STORE_URL AWS_REGION=us-east-1 AWS_ACCESS_KEY_ID=$key AWS_SECRET_ACCESS_KEY=$secret \
    "${CLOCKED[@]}" python3 "$HERE/drill_s3.py" "$@"
}

# The environment of a Ravel process that runs as store user $1.
role_env() {
  store_env
  export RAVEL_S3_ENDPOINT=$STORE_URL RAVEL_S3_ALLOW_HTTP=true RAVEL_S3_BUCKET=$BUCKET RAVEL_S3_REGION=us-east-1
  export RAVEL_S3_ACCESS_KEY=$1
  RAVEL_S3_SECRET_KEY=$(cat "$D/users/$1.secret") || die "no store user $1"
  export RAVEL_S3_SECRET_KEY
}

# Moves the clock of every process under it by $2 seconds.
jump() {
  step jump "$1" "$2" || return 0
  local now
  now=$(($(sed 's/^+//' "$D/offset") + $2))
  echo "+$now" > "$D/offset.new"
  mv "$D/offset.new" "$D/offset"
  # The time of the jump on the moved clock: samples from before it are not
  # evidence about after it.
  echo $(($(date +%s) + now)) >> "$D/last-jump"
  # Past FAKETIME_CACHE_DURATION.
  sleep 3
}

# To five past an hour, at least ten minutes ahead so that the jump shows.
align_seconds() {
  local now=$1 left
  left=$(((300 - now % 3600 + 3600) % 3600))
  [ "$left" -ge 600 ] || left=$((left + 3600))
  echo "$left"
}

# Reads the clocks of the store and of $2.. for the row clock-$1.
clock_proof() {
  local name=$1 process url now
  shift
  step proof "$name" "$@" || return 0
  now=$(sed 's/^+//' "$D/offset")
  for process in store "$@"; do
    case "$process" in
      store) url=$STORE_URL/health ;;
      gateway) url=$GATEWAY_URL/readyz ;;
      maintain) url=$MAINTAIN_URL/readyz ;;
    esac
    python3 "$JUDGE" clock --step "$name" --process "$process" --url "$url" --offset "$now" >> "$D/clock"
  done
}

# Server binary $3 under state name $1, answering on port $2, arguments after
# that, in a new working directory, HOME, cache and temporary directory.
start_server() {
  local name=$1 port=$2 bin=$3 w=$D/$1.dir
  shift 3
  if (exec 3<> "/dev/tcp/127.0.0.1/$port") 2> /dev/null; then
    die "something already listens on port $port"
  fi
  mkdir "$w" "$w/work" "$w/home" "$w/cache" "$w/tmp" || die "$w exists: a server starts only in a new directory"
  spawn "$D/$name" env -C "$w/work" HOME="$w/home" XDG_CACHE_HOME="$w/cache" TMPDIR="$w/tmp" NO_COLOR=1 \
    "${CLOCKED[@]}" "$bin" --listen-http "127.0.0.1:$port" --listen-grpc "127.0.0.1:$((port + 1))" --shards "$SHARDS" "$@"
  wait_ready "http://127.0.0.1:$port" || die "$name never became ready (see $D/$name.log)"
}

# Stops server $1. One that has to be killed ends the run: its writes and its
# last scrape are then no longer those of a server that worked.
stop_server() {
  local pid
  pid=$(cat "$D/$1.pid")
  stop_pid "$D/$1.pid"
  # stop_pid's SIGKILL reaches timeout only; take the server with it.
  kill -KILL -- "-$pid" 2> /dev/null || true
  grep -q '^graceful ' "$D/$1.stop" || die "$1 did not stop gracefully: $(cat "$D/$1.stop")"
}

# The fold flags of a maintain process whose fold interval is $1, or the shipped
# default when that is empty. Only walk-fold and erasure fold.
fold_flags() {
  if [ "$LEG" != walk-fold ] && [ "$LEG" != erasure ]; then
    echo --disable-fold
  elif [ -n "$1" ]; then
    echo "--fold-interval-secs $1"
  fi
}

# The maintain loop of binary $2 as store user $3, with the fold flags of
# interval $4 and the further flags $5... Its counters are scraped before its first
# pass, which starts INTERVAL_S after it does.
maintain_up() {
  local fold
  read -ra fold < <(fold_flags "${4:-}") || true
  step maintain-up "$1" "$3" "${fold[@]}" "${@:5}" || return 0
  (
    umask 077
    openssl rand -hex 32 > "$D/$1.maintain-key"
  )
  (
    role_env "$3"
    start_server "$1" $((PORT + 2)) "$2" --mode maintain --store s3 --tenant-hash-key-file "$D/tenant-hash.key" \
      --maintain-key-file "$D/$1.maintain-key" "${fold[@]}" --retention-default "${RETENTION_H}h" \
      --maintain-interval-secs "$INTERVAL_S" "${@:5}"
  ) || exit 1
  python3 "$JUDGE" scrape --url "$MAINTAIN_URL" --out "$D/scrape.$1.before" || die "could not scrape $1"
}

# Waits for the first pass of maintain process $1, scrapes and stops it, so
# that its counters are those of one pass.
one_pass() {
  step one-pass "$1" || return 0
  python3 "$JUDGE" scrape --url "$MAINTAIN_URL" --out "$D/scrape.$1.after" --after-pass 300 \
    || die "$1: no scrape after a pass (see $D/$1.log)"
  stop_server "$1"
}

# Waits for the first pass of maintain process $1 and leaves it running.
first_pass() {
  step first-pass "$1" || return 0
  python3 "$JUDGE" scrape --url "$MAINTAIN_URL" --out "$D/scrape.$1.first" --after-pass 300 \
    || die "$1: no scrape after a pass (see $D/$1.log)"
}

# Waits until maintain process $1 has completed $2 passes, the last one that was
# complete when the wait began included, scrapes and stops it.
passes() {
  step passes "$1" "$2" || return 0
  python3 "$JUDGE" scrape --url "$MAINTAIN_URL" --out "$D/scrape.$1.after" --after-pass 300 --passes "$2" \
    || die "$1: no scrape after $2 passes (see $D/$1.log)"
  stop_server "$1"
}

# Waits until maintain process $1 has folded and then run a whole pass, scrapes
# and stops it.
pass_after_fold() {
  step pass-after-fold "$1" || return 0
  python3 "$JUDGE" scrape --url "$MAINTAIN_URL" --out "$D/scrape.$1.after" --after-fold 300 \
    || die "$1: no scrape after a fold and a pass (see $D/$1.log)"
  stop_server "$1"
}

server_down() {
  step server-down "$1" || return 0
  stop_server "$1"
}

# The gateway of v0.39.0, or of binary $2.
gateway_up() {
  step gateway-up "$1" || return 0
  (
    role_env gateway
    start_server "$1" "$PORT" "${2:-$OLD_SERVER}" --mode gateway --store s3 --tenant-hash-key-file "$D/tenant-hash.key" \
      --tenant-token plain-token=plain --tenant-token held-token=held
  ) || exit 1
}

# $2 strict writes of tenant $1, one after the other, so one commit each. In the
# erasure leg write N carries the attribute subject=$1-N.
write_logs() {
  step write "$1" "$2" || return 0
  local i subject=()
  for i in $(seq 1 "$2"); do
    [ "$LEG" != erasure ] || subject=(--subject "$1-$i")
    "${CLOCKED[@]}" python3 "$JUDGE" write --url "$GATEWAY_URL" --token "$1-token" --seq "$i" "${subject[@]}" >> "$D/tokens.$1" \
      || die "a write of tenant $1 failed"
  done
}

old_cli() {
  step cli "$@" || return 0
  (
    role_env admin
    "${CLOCKED[@]}" "$OLD_CLI" --store s3 "$@" >> "$D/cli.log" 2>&1
  ) || die "ravel-cli $* failed (see $D/cli.log)"
}

qualify() { old_cli store qualify; }

# The tenants' hashes are keyed, so they are read off the bucket: the plain
# tenant writes first.
name_tenant() {
  step name-tenant "$1" || return 0
  local other=
  if [ "$1" = held ]; then other=$(cat "$D/plain.hash"); fi
  s3 root ls "$BUCKET" t/ > "$D/keys.named-$1" || die "could not list $BUCKET"
  python3 "$JUDGE" tenant --keys "$D/keys.named-$1" --not "$other" > "$D/$1.hash" || die "no hash for tenant $1"
}

# ravel-cli with the deployment key, its standard output in $1.
keyed_cli() {
  local out=$1
  shift
  (
    role_env admin
    "${CLOCKED[@]}" "$OLD_CLI" --store s3 --tenant-hash-key-file "$D/tenant-hash.key" "$@" >> "$out" 2>> "$D/cli.log"
  ) || die "ravel-cli $1 $2 failed (see $D/cli.log)"
}

hold_logs() {
  step hold || return 0
  keyed_cli "$D/cli.log" hold set --tenant held --scope "t/$(cat "$D/held.hash")/l/" --reason retention-upgrade-drill
}

compat_init() {
  step compat-init || return 0
  keyed_cli "$D/cli.log" compat init --json
}

# Family $1 at version $2, which has to be the active one plus 1. Both
# attestations hold: v0.39.0 is the oldest build here, and every role file grants
# the read of sys/compat.
activate() {
  step activate "$1" "$2" || return 0
  keyed_cli "$D/cli.log" compat activate --family "$1" --version "$2" --pre-baseline-processes-terminated \
    --writer-roles-can-read-compat --activated-by retention-upgrade-drill --json
}

compat_status() {
  step compat-status || return 0
  keyed_cli "$D/compat" compat status --json
}

# walk-fold and erasure: what the logs HEAD of tenant $2 names now, as
# $D/head.$1.$2, read by ravel-cli $3 or v0.39.0's. One that could not be read
# leaves no file, and its rows fail.
read_head() {
  [ "$LEG" = walk-fold ] || [ "$LEG" = erasure ] || return 0
  step read-head "$1" "$2" || return 0
  local cli=${3:-$OLD_CLI}
  (
    role_env admin
    "${CLOCKED[@]}" "$cli" --store s3 --tenant-hash-key-file "$D/tenant-hash.key" \
      catalog inspect --tenant "$2" --signal logs --entries > "$D/head.$1.$2" 2>> "$D/cli.log"
  ) || {
    say "HEAD of tenant $2 was not read (see $D/cli.log)"
    mv "$D/head.$1.$2" "$D/unread-head.$1.$2"
  }
}

# Every tenant key in the bucket now, as $D/keys.$1.
snapshot() {
  step snapshot "$1" || return 0
  s3 root ls "$BUCKET" t/ > "$D/keys.$1" || die "could not list $BUCKET"
}

# ravel-cli of the build under test as store user $1, its standard output in $2.
# Returns its exit code.
new_cli() (
  local out=$2
  role_env "$1"
  shift 2
  "${CLOCKED[@]}" "$NEW_CLI" --store s3 --tenant-hash-key-file "$D/tenant-hash.key" "$@" > "$out" 2>> "$D/cli.log"
)

# Request $1 to erase the plain tenant's logs with subject=plain-1; with $2, only
# those since the last jump.
erase_submit() {
  step erase-submit "$@" || return 0
  local window=() from
  if [ -n "${2:-}" ]; then
    from=$(tail -n 1 "$D/last-jump")
    window=(--window-start-ns "${from}000000000" --window-end-ns "$((from + 7200))000000000")
  fi
  new_cli admin "$D/erase-submit.$1" erase submit --tenant plain --signal logs --matcher subject=plain-1 \
    --request-id "$1" "${window[@]}" || die "erase submit failed (see $D/cli.log)"
}

# The fold of decision 4, with the hours of the logs that HEAD names re-listed.
# Exit 3 is hours it left as they were.
fold_by_hand() {
  step fold-by-hand || return 0
  local from to
  read -r from to < <(python3 "$JUDGE" hours --keys "$D/keys.expiring" --tenant "$(cat "$D/plain.hash")") \
    || die "no hours in $D/keys.expiring"
  new_cli new-maintain "$D/fold.json" catalog fold --tenant plain --shards "$SHARDS" --signal logs \
    --retention-default "${RETENTION_H}h" --refold-from-hour "$from" --refold-to-hour "$to" --json \
    || die "catalog fold failed (see $D/cli.log)"
}

# The exit code is a row, so it does not end the leg here.
erase_verify() {
  step erase-verify "$1" || return 0
  local code=0
  new_cli admin "$D/erase-verify.json" erase verify --tenant plain --signal logs --request-id "$1" \
    --shards "$SHARDS" --json || code=$?
  echo "$code" > "$D/erase-verify"
  new_cli admin "$D/erase-status" erase status --tenant plain --signal logs --request-id "$1" \
    || die "erase status failed (see $D/cli.log)"
}

# One log of the plain tenant, written by the gateway that is up and then taken
# out of the bucket: its two keys in $D/late.$1, the data object first, and their
# bytes in $D/late.$1.<n>.
withhold() {
  snapshot "before-$1"
  write_logs plain 1
  snapshot "with-$1"
  step take-out "$1" || return 0
  local key n=0
  python3 "$JUDGE" written --keys "$D/keys.with-$1" --before "$D/keys.before-$1" --tenant "$(cat "$D/plain.hash")" \
    > "$D/late.$1" || die "the write to withhold is not one commit record and one data object"
  while read -r key; do
    n=$((n + 1))
    s3 root get "$BUCKET" "$key" "$D/late.$1.$n" < /dev/null || die "could not save $key"
    s3 root rm "$BUCKET" "$key" < /dev/null || die "could not take out $key"
  done < "$D/late.$1"
}

# Puts back what `withhold $1` took out.
land() {
  step land "$1" || return 0
  local key n=0
  while read -r key; do
    n=$((n + 1))
    s3 root put "$BUCKET" "$key" "$D/late.$1.$n" < /dev/null || die "could not put back $key"
  done < "$D/late.$1"
  [ "$n" -eq 2 ] || die "$n objects put back for $1, not 2"
}

# Removes the part of the rewrite published since listing $2, as listing $1 has it.
remove_part() {
  step remove-part "$1" "$2" || return 0
  local key
  key=$(python3 "$JUDGE" rewritten --keys "$D/keys.$1" --before "$D/keys.$2" --tenant "$(cat "$D/plain.hash")") \
    || die "no single part of one new rewrite in $D/keys.$1"
  s3 root rm "$BUCKET" "$key" || die "could not remove $key"
}

# Whether the store refuses the old role's LIST now, asked directly.
probe_denied_list() {
  step probe-list || return 0
  s3 old-maintain probe list "$BUCKET" "t/$(cat "$D/plain.hash")/l/cidx/" > "$D/list-probe"
}

# --- phases ------------------------------------------------------------------

# In the order of docs/guides/operations/maintenance.md, "Activating the count
# index". Whoever calls it starts its servers afterwards.
activate_count_index() {
  compat_init
  activate compaction-record 2
  activate compaction-record 3
  activate rewrite-record 2
  activate didx 1
  compat_status
}

check_old_pins() {
  local allow=${DRILL_ALLOW_UNPINNED_OLD:-0} line
  line=$(drill_check_pin "$OLD_SERVER" "$PIN_SERVER" "$allow") || die "ravel-server $OLD_VERSION: $line"
  echo "stamp old_server $line"
  line=$(drill_check_pin "$OLD_CLI" "$PIN_CLI" "$allow") || die "ravel-cli $OLD_VERSION: $line"
  echo "stamp old_cli $line"
}

# Neither binary has --version; a running server answers it on buildinfo.
server_version() {
  start_server "probe-$1" "$PORT" "$2" --mode all --store memory --tenant-token t=t --tenant-hash-unkeyed
  curl -fsS -m 10 "$GATEWAY_URL/api/v1/status/buildinfo" > "$D/$1.buildinfo" || die "$1: no buildinfo"
  stop_server "probe-$1"
  python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["data"]["version"])' "$D/$1.buildinfo"
}

# Everything that is checked before the run writes anywhere else.
prepare() {
  step prepare || return 0
  { echo "$PINS"; echo "stamp leg $LEG arch $ARCH retention_h $RETENTION_H shards $SHARDS"; } > "$D/stamps"
  echo +0 > "$D/offset"
  (
    umask 077
    openssl rand -hex 16 > "$D/root.secret"
    openssl rand -hex 32 > "$D/tenant-hash.key"
  )
  local old_v new_v
  old_v=$(server_version old "$OLD_SERVER")
  new_v=$(server_version new "$NEW")
  [ "$old_v" = "$OLD_VERSION" ] || die "the old server says it is $old_v, not $OLD_VERSION"
  {
    echo "stamp old_version $old_v"
    echo "stamp new_version $new_v commit ${DRILL_NEW_SHA:-$(git -C "$ROOT" rev-parse HEAD)} $(sha256sum "$NEW" | cut -d' ' -f1)"
    [ "$LEG" != erasure ] || echo "stamp new_cli $(sha256sum "$NEW_CLI" | cut -d' ' -f1)"
    echo "stamp store $(sha256sum "$STORE_BIN" | cut -d' ' -f1)"
    echo "stamp rules $(sha256sum "$RULES" | cut -d' ' -f1)"
  } >> "$D/stamps"
  cat "$D/stamps"
}

phase_preflight() {
  if [ "$PHASE" != plan ]; then
    STORE_BIN=$(realpath -m "${DRILL_STORE_BIN:?set it to the RustFS glibc binary}")
    # An assignment, so that a refusal inside stops the drill here.
    PINS=$(check_old_pins)
    [ -x "$NEW" ] || die "no ravel-server under test at $NEW"
    [ "$LEG" != erasure ] || [ -x "$NEW_CLI" ] || die "no ravel-cli under test at $NEW_CLI"
    [ -x "$STORE_BIN" ] || die "no store binary at $STORE_BIN"
    [ -r "$LIB" ] || die "no libfaketime at $LIB: install it, or set DRILL_FAKETIME_LIB"
    mkdir -p "$(dirname "$D")"
    mkdir "$D" || die "$D exists: name a fresh DRILL_RUN"
    # Only now: before this, the pid files in $D would be another run's.
    [ "$PHASE" != all ] || trap stop_all EXIT
  fi
  prepare
  store_up
  policy_preflight
  make_bucket
  admin_user admin "$ROOT/deploy/iam/admin.json"
  admin_user gateway "$ROOT/deploy/iam/gateway.json"
  admin_user old-maintain "$DRILL_IAM_OLD_MAINTAIN"
  admin_user new-maintain "$NEW_ROLE"
}

phase_old() {
  need "$D/users/new-maintain.secret" preflight
  jump align "$(align_seconds "$(date +%s)")"
  qualify
  # Maintain first: it creates sys/gc, which the gateway may only read.
  maintain_up old-boot "$OLD_SERVER" old-maintain
  gateway_up old-gateway-1
  clock_proof align maintain gateway
  write_logs plain "$COMPACTED_WRITES"
  name_tenant plain
  write_logs held "$HELD_WRITES"
  name_tenant held
  hold_logs
  snapshot written
  server_down old-gateway-1
  server_down old-boot

  jump seal "$JUMP_SEAL_S"
  maintain_up old-seal "$OLD_SERVER" old-maintain
  gateway_up old-gateway-2
  clock_proof seal maintain gateway
  write_logs plain "$LONE_WRITES"
  if [ "$LEG" = late-write ]; then
    withhold early
    withhold mid
    withhold after
  fi
  server_down old-gateway-2
  one_pass old-seal

  jump superseded "$JUMP_SUPERSEDED_S"
  maintain_up old-superseded "$OLD_SERVER" old-maintain "$FOLD_FIRST_S"
  clock_proof superseded maintain
  one_pass old-superseded
  read_head superseded plain

  jump superseded-window "$JUMP_SUPERSEDED_WINDOW_S"
  maintain_up old-superseded-window "$OLD_SERVER" old-maintain "$FOLD_FIRST_S"
  gateway_up old-gateway-3
  clock_proof superseded-window maintain gateway
  one_pass old-superseded-window
  snapshot expiring
  write_logs plain "$KEPT_WRITES"
  server_down old-gateway-3
  read_head old plain
  read_head old held
}

# The index legs: the logs that have to outlive the leg.
keep_logs() {
  gateway_up kept-gateway "$NEW"
  clock_proof kept gateway
  write_logs plain "$KEPT_WRITES"
  server_down kept-gateway
  snapshot kept
}

# The three retention steps with binary $1 as store user $2, the maintain
# processes named $3<step>.
retention_steps() {
  local bin=$1 user=$2 prefix=$3
  jump expiry "$JUMP_EXPIRY_S"
  maintain_up "${prefix}expiry" "$bin" "$user" "$FOLD_FIRST_S"
  clock_proof expiry maintain
  one_pass "${prefix}expiry"
  snapshot expiry
  read_head expiry plain
  case "$LEG" in
    *-index) keep_logs ;;
    late-write)
      land early
      snapshot landed-early
      ;;
  esac

  jump horizon "$JUMP_HORIZON_S"
  maintain_up "${prefix}horizon" "$bin" "$user" "$FOLD_FIRST_S"
  clock_proof horizon maintain
  one_pass "${prefix}horizon"
  snapshot horizon
  if [ "$LEG" = late-write ]; then
    land mid
    snapshot landed-mid
  fi

  jump window "$JUMP_WINDOW_S"
  maintain_up "${prefix}window" "$bin" "$user"
  clock_proof window maintain
  one_pass "${prefix}window"
}

phase_old_retention() {
  need "$D/keys.phase-old" old
  retention_steps "$OLD_SERVER" old-maintain old-
  probe_denied_list
  read_head upgrade plain
}

phase_upgrade_refused() {
  need "$D/keys.phase-old-retention" old-retention
  maintain_up refused "$NEW" old-maintain
  clock_proof refused maintain
  one_pass refused
}

# The old role leaves the count index build inert: the output is published and its
# index PUT refused. The write uses the build's own gateway, as after an upgrade.
phase_inert() {
  need "$D/keys.phase-upgrade-refused" upgrade-refused
  activate_count_index
  gateway_up inert-gateway "$NEW"
  clock_proof inert gateway
  write_logs plain "$INERT_WRITES"
  server_down inert-gateway

  jump inert-seal "$INERT_JUMP_SEAL_S"
  maintain_up inert "$NEW" old-maintain
  clock_proof inert-seal maintain
  one_pass inert
}

# An index in a bucket written after the upgrade, under the corrected role.
phase_index_built() {
  need "$D/keys.phase-old" old
  jump index-hour "$INDEX_JUMP_HOUR_S"
  activate_count_index
  gateway_up index-gateway "$NEW"
  clock_proof index-hour gateway
  write_logs plain "$INDEXED_WRITES"
  server_down index-gateway

  jump index-seal "$INDEX_JUMP_SEAL_S"
  maintain_up index-build "$NEW" new-maintain "" --count-index-build
  clock_proof index-seal maintain
  one_pass index-build
}

# The role without the grants, from the first retention step of the index bucket
# to the pass that is refused the LIST, which is the process named window.
phase_index_refused() {
  need "$D/keys.phase-index-built" index-built
  retention_steps "$NEW" old-maintain ""
}

# Hour H+2, past its protection horizon and still named by HEAD: a pass before
# the fold, the fold, a pass after it, and one past the pinned-query window.
phase_head_blocked() {
  need "$D/keys.phase-upgrade-refused" upgrade-refused
  jump blocked "$FOLD_JUMP_BLOCKED_S"
  maintain_up blocked "$NEW" old-maintain "$FOLD_AFTER_S"
  clock_proof blocked maintain
  first_pass blocked
  snapshot blocked
  read_head blocked plain
  pass_after_fold blocked
  snapshot cleared
  read_head cleared plain

  jump blocked-window "$FOLD_JUMP_BLOCKED_WINDOW_S"
  maintain_up blocked-window "$NEW" old-maintain "$FOLD_FIRST_S"
  clock_proof blocked-window maintain
  one_pass blocked-window
}

phase_access_returns() {
  case "$LEG" in
    walk) need "$D/keys.phase-inert" inert ;;
    walk-fold) need "$D/keys.phase-head-blocked" head-blocked ;;
    walk-index) need "$D/keys.phase-index-refused" index-refused ;;
  esac
  maintain_up returns "$NEW" new-maintain "$FOLD_FIRST_S"
  clock_proof returns maintain
  one_pass returns
  read_head end plain
}

phase_corrected() {
  if [ "$LEG" = corrected-index ]; then
    need "$D/keys.phase-index-built" index-built
  else
    need "$D/keys.phase-old" old
  fi
  retention_steps "$NEW" new-maintain ""
}

phase_late_write() {
  need "$D/keys.phase-old" old
  retention_steps "$NEW" new-maintain ""
  snapshot window
  land after
  snapshot landed-after
  maintain_up late-retire "$NEW" new-maintain
  one_pass late-retire
  snapshot late-retire

  jump late-horizon "$LATE_JUMP_HORIZON_S"
  maintain_up late-horizon "$NEW" new-maintain
  clock_proof late-horizon maintain
  one_pass late-horizon
  snapshot late-horizon

  jump late-window "$LATE_JUMP_WINDOW_S"
  maintain_up late-window "$NEW" new-maintain
  clock_proof late-window maintain
  one_pass late-window
}

phase_erasure() {
  need "$D/keys.phase-old" old
  erase_submit "$ERASE_ID"
  snapshot submitted

  jump erase-seal "$ERASE_JUMP_SEAL_S"
  maintain_up erasing "$NEW" new-maintain
  clock_proof erase-seal maintain
  first_pass erasing
  snapshot rewritten
  fold_by_hand
  # The pass that ran while the fold did, and one that started after it.
  passes erasing 3
  snapshot completed
  erase_verify "$ERASE_ID"
  read_head erased plain "$NEW_CLI"

  jump erase-horizon "$ERASE_JUMP_HORIZON_S"
  maintain_up erase-horizon "$NEW" new-maintain
  clock_proof erase-horizon maintain
  one_pass erase-horizon
  snapshot erase-horizon

  jump erase-window "$ERASE_JUMP_WINDOW_S"
  maintain_up erase-window "$NEW" new-maintain
  clock_proof erase-window maintain
  one_pass erase-window
}

phase_missing_part() {
  need "$D/keys.phase-erasure" erasure
  gateway_up missing-gateway "$NEW"
  clock_proof missing gateway
  write_logs plain "$SPLIT_WRITES"
  server_down missing-gateway
  erase_submit "$MISSING_ID" since-last-jump

  jump missing-seal "$MISSING_JUMP_SEAL_S"
  maintain_up missing-rewrite "$NEW" new-maintain
  clock_proof missing-seal maintain
  one_pass missing-rewrite
  snapshot split
  remove_part split phase-erasure
  snapshot removed
  maintain_up missing "$NEW" new-maintain
  passes missing 2
}

# Phase $1, then the listing its held-deleted row reads.
run_phase() {
  case "$1" in
    old) phase_old ;;
    old-retention) phase_old_retention ;;
    upgrade-refused) phase_upgrade_refused ;;
    inert) phase_inert ;;
    head-blocked) phase_head_blocked ;;
    index-built) phase_index_built ;;
    index-refused) phase_index_refused ;;
    access-returns) phase_access_returns ;;
    corrected) phase_corrected ;;
    late-write) phase_late_write ;;
    erasure) phase_erasure ;;
    missing-part) phase_missing_part ;;
  esac
  snapshot "phase-$1"
}

# One verdict row per stated figure: report $1 must hold it once, and exactly.
figure_rows() {
  local name want line c
  while read -r name want; do
    c=0
    line=$(drill_check_figure "$1" "$name" "$want" "$want") || c=1
    row "$c" "$name" "$line"
  done < <(stated_figures)
}

phase_verdict() {
  local name code detail got c=0 bad rows refused=refused
  need "$D/stamps" preflight
  need "$D/steps" preflight
  rm -f "$D/verdict" "$D/judged" "$D/report"
  python3 "$JUDGE" clocks --run "$D" --want "$CLOCK" --tolerance "$CLOCK_TOLERANCE_S" > "$D/judged" \
    || say "the clock was not judged"
  python3 "$JUDGE" measure --leg "$LEG" --run "$D" --phases "$PHASES" > "$D/report" || say "the run was not measured"
  if refused_leg; then
    if [ "$LEG" = walk-index ]; then refused=window; fi
    python3 "$JUDGE" alert --run "$D" --rules "$RULES" --name "$ALERT" --scrapes "$refused.before $refused.after" \
      >> "$D/judged" || say "the alert was not evaluated"
  fi
  {
    grep -q '^stamp old_server ' "$D/stamps" || c=1
    row "$c" old-release "$(sed -n 's/^stamp old_\(server\|cli\) /\1 /p' "$D/stamps" | paste -sd' ')"
    c=0
    cut -d' ' -f3 "$D/policy/verdict" | grep -qvx pass && c=1
    [ -s "$D/policy/verdict" ] || c=1
    row "$c" policy-preflight "$(grep -c ' pass ' "$D/policy/verdict") rows passed"
    while IFS=$'\t' read -r code name detail; do
      row "$code" "$name" "$detail"
    done < "$D/judged"
    if refused_leg && [ "$LEG" != walk-index ]; then
      got=$(cat "$D/list-probe" 2> /dev/null) || got=missing
      c=0
      [ "$got" = denied ] || c=1
      row "$c" old-list-denied "LIST of cidx/ as the old maintain role: $got"
    fi
    figure_rows "$D/report"
  } > "$D/verdict"
  cat "$D/stamps" "$D/verdict"
  mapfile -t rows < <(row_names)
  if bad=$(drill_iam_rows_exact "$D/verdict" "${rows[@]}"); then
    echo "DRILL PASS leg=$LEG rows=${#rows[@]}"
  else
    echo "$bad"
    echo "DRILL FAIL leg=$LEG"
    return 1
  fi
}

stop_all() {
  local f pid
  for f in "$D"/*.pid; do
    [ -f "$f" ] || continue
    pid=$(cat "$f")
    stop_pid "$f"
    # stop_pid's SIGKILL reaches timeout only; take the server with it.
    kill -KILL -- "-$pid" 2> /dev/null || true
  done
}

case "$PHASE" in
  preflight) phase_preflight ;;
  verdict) phase_verdict ;;
  stop) stop_all ;;
  figures) stated_figures ;;
  plan | all)
    phase_preflight
    for p in $PHASES; do run_phase "$p"; done
    [ "$PHASE" = plan ] || phase_verdict
    ;;
  *)
    case " $PHASES " in
      *" $PHASE "*) run_phase "$PHASE" ;;
      *) usage ;;
    esac
    ;;
esac
