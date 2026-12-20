#!/usr/bin/env bash
# Usage: scripts/dr/seed.sh [--exports N] [--reset] [--i-know-this-bucket]
#                           [--dry-run] [--help]
#
# Step 1 of the disaster-recovery rehearsal (issue #814): write a known corpus
# through a real ravel-server into bucket A, stop the writer, and pre-register
# the figures every later phase asserts against.
#
# The corpus is N OTLP metric exports, each one resource, one gauge series and
# one sample, POSTed under strict ack so an accepted export is a durable L0
# data object plus its commit record before the next one is sent. N defaults
# to 12, small enough for CI and large enough that the fault matrix has more
# than one L0 object to work with.
#
#   --exports N   corpus size (default 12, or DR_SEED_EXPORTS)
#   --reset       empty bucket A first (a rehearsal starts from a known
#                 corpus, so a non-empty bucket A is refused without this).
#                 The bucket must be named explicitly in DR_BUCKET_PRIMARY and
#                 must carry the rehearsal marker this harness writes when it
#                 creates a bucket.
#   --i-know-this-bucket  allow --reset to empty a bucket that carries no
#                 rehearsal marker. This is a recursive delete of a bucket
#                 this harness did not create; nothing else in the harness
#                 sets it.
#   --dry-run     validate configuration and dependencies, touch nothing
#
# Exit 0 on success, 64 on bad usage, 65 on an unmet precondition, 1 when a
# seeded figure lands outside its band.
set -euo pipefail

# shellcheck source=scripts/dr/lib.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

usage() {
  cat <<'USAGE'
Usage: scripts/dr/seed.sh [--exports N] [--reset] [--i-know-this-bucket]
                          [--dry-run] [--help]

Writes a known corpus through a real ravel-server into bucket A, stops the
writer, inventories the bucket, and pre-registers the expected figures other
phases assert against (DR_EXPECT_* in <DR_LOG_DIR>/dr-expect.env).

Options:
  --exports N   corpus size in OTLP exports (default 12, or DR_SEED_EXPORTS)
  --reset       empty bucket A before seeding. Refuses unless DR_BUCKET_PRIMARY
                names the bucket explicitly and the bucket carries this
                harness's rehearsal marker.
  --i-know-this-bucket
                let --reset empty a bucket with no rehearsal marker
  --dry-run     validate configuration and dependencies without touching a
                bucket, a binary or the network
  --help, -h    this message

USAGE
  dr_usage_environment
}

# The non-corpus objects a seeded bucket carries beside its L0 data/commit
# pairs, counted after dr_list_keys has dropped the `dr/` and `sys/qualify/`
# prefixes. Every one of them is written at most once per run, and none scales
# with the corpus size or with DR_SHARDS, which is what makes the total-object
# band derivable at all.
#
# Named, for the configuration this harness runs (mode `all`, one tenant, the
# metrics signal only): `sys/qualification` (the qualify step), `sys/tenancy`
# (bucket birth, ADR-0050 section 3), `sys/gc` (bootstrapped at server startup),
# `t/<hash>/metrics/prov` (first write for the signal), `t/<hash>/m/meta`, and
# the seeding process's own `sys/maintain/workers/<pid>` and
# `sys/maintain/memo/<pid>`. Present only under a configuration this harness can
# be pointed at but CI does not use: `sys/t/<hash>` (keyed buckets), `sys/auth`
# (durably provisioned tokens rather than a token file), `t/<hash>/config`,
# `t/<hash>/enc` (per-tenant KMS), and `admission/query/<pid>.snapshot` (only
# under a bounded query-concurrency cap). Twelve named, plus four of headroom.
#
# The per-shard `t/<hash>/m/maint/<shard>/cursor` is deliberately NOT in the
# allowance: maintenance advances that cursor only after processing a SEALED
# ingest hour, and the seed never waits the seal margin out
# (DR_FOLD_SEAL_MARGIN_WAITED=0), so a cursor appearing here means the run's
# state is not the state the figures were registered against and the band
# should fail.
#
# The floor is 2, not the seven the list above expects in this configuration:
# `sys/qualification` and `sys/tenancy` are the two the seed's own steps
# guarantee, the rest belong to processes whose exact set moves with the
# server's configuration, and every stronger claim about the corpus is already
# asserted by the accepted-exports and L0 bands below.
DR_SEED_CONTROL_OBJECTS_MIN=2
DR_SEED_CONTROL_OBJECTS_MAX=16

EXPORTS="${DR_SEED_EXPORTS:-12}"
RESET=0
KNOW_BUCKET=0
DRY_RUN=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --exports)
      [[ $# -ge 2 ]] || dr_die "${DR_EX_USAGE}" "--exports needs a value"
      EXPORTS="$2"
      shift 2
      ;;
    --reset)
      RESET=1
      shift
      ;;
    --i-know-this-bucket)
      KNOW_BUCKET=1
      shift
      ;;
    --dry-run | --check)
      DRY_RUN=1
      shift
      ;;
    --help | -h)
      usage
      exit 0
      ;;
    *)
      usage >&2
      dr_die "${DR_EX_USAGE}" "unknown argument: $1"
      ;;
  esac
done

[[ "${EXPORTS}" =~ ^[0-9]+$ ]] || dr_die "${DR_EX_USAGE}" "--exports must be an integer"
[[ "${EXPORTS}" -ge 2 ]] || dr_die "${DR_EX_USAGE}" \
  "--exports must be at least 2: the fault matrix needs more than one L0 object"

dr_init

if [[ "${DRY_RUN}" -eq 1 ]]; then
  dr_dry_run_common "seed.sh"
  printf '  corpus: %s OTLP metric exports, 1 sample and 1 series each\n' "${EXPORTS}"
  if [[ "${RESET}" -eq 1 ]]; then
    printf '  reset: yes, and it refuses unless %s carries %s\n' \
      "${DR_BUCKET_PRIMARY}" "${DR_BUCKET_MARKER_KEY}"
    if [[ "${KNOW_BUCKET}" -eq 1 ]]; then
      printf '         --i-know-this-bucket: the marker requirement is waived\n'
    fi
  else
    printf '  reset: no, a non-empty bucket A is refused\n'
  fi
  printf '  would: create %s in region %s, qualify the store, start\n' \
    "${DR_BUCKET_PRIMARY}" "${DR_REGION}"
  printf '         ravel-server on %s,\n' "${DR_HTTP_ADDR}"
  printf '         POST %s exports under strict ack, stop the writer, and\n' "${EXPORTS}"
  printf '         pre-register DR_EXPECT_* into %s\n' "$(dr_expect_file)"
  printf '  bands: accepted exports [%s,%s]; L0 data objects [2,%s];\n' \
    "${EXPORTS}" "${EXPORTS}" "${EXPORTS}"
  printf '         L0 commit records == L0 data objects; samples [%s,%s];\n' \
    "${EXPORTS}" "${EXPORTS}"
  printf '         control objects [%s,%s], counted with the %s and %s\n' \
    "${DR_SEED_CONTROL_OBJECTS_MIN}" "${DR_SEED_CONTROL_OBJECTS_MAX}" \
    "${DR_HARNESS_PREFIX}" "${DR_QUALIFY_SCRATCH_PREFIX}"
  printf '         prefixes excluded from every count;\n'
  printf '         total objects [L0 data + L0 commits + %s,\n' \
    "${DR_SEED_CONTROL_OBJECTS_MIN}"
  printf '         L0 data + L0 commits + %s], which is [%s,%s] when each of\n' \
    "${DR_SEED_CONTROL_OBJECTS_MAX}" \
    "$((2 * EXPORTS + DR_SEED_CONTROL_OBJECTS_MIN))" \
    "$((2 * EXPORTS + DR_SEED_CONTROL_OBJECTS_MAX))"
  printf '         the %s exports flushes on its own and [%s,%s] when they\n' \
    "${EXPORTS}" "$((4 + DR_SEED_CONTROL_OBJECTS_MIN))" \
    "$((4 + DR_SEED_CONTROL_OBJECTS_MAX))"
  printf '         share flushes down to the L0 floor of 2 pairs\n'
  printf '  qualify: store qualify --list-page-size %s\n' \
    "${DR_QUALIFY_LIST_PAGE_SIZE}"
  exit 0
fi

dr_aws_available || dr_die "${DR_EX_PRECONDITION}" \
  "no aws binary and no docker: cannot reach the object store"
dr_ravel_binaries_available || dr_die "${DR_EX_PRECONDITION}" \
  "no ravel-server/ravel-cli and no cargo: cannot seed"

SEED_LOG="${DR_LOG_DIR}/seed-server.log"
FIXTURE="${DR_LOG_DIR}/otlp-fixture.bin"
SERVER_PID=""

cleanup() {
  if [[ -n "${SERVER_PID}" ]] && kill -0 "${SERVER_PID}" 2>/dev/null; then
    kill "${SERVER_PID}" 2>/dev/null || true
    wait "${SERVER_PID}" 2>/dev/null || true
  fi
}
trap cleanup EXIT

dr_export_s3_env "${DR_BUCKET_PRIMARY}"

dr_log "ensuring bucket ${DR_BUCKET_PRIMARY} exists in region ${DR_REGION}"
dr_ensure_bucket "${DR_BUCKET_PRIMARY}" || dr_die "${DR_EX_PRECONDITION}" \
  "${DR_BUCKET_ERROR:-could not prepare bucket ${DR_BUCKET_PRIMARY} in region ${DR_REGION}}"

existing="$(dr_list_all_versions "${DR_BUCKET_PRIMARY}")" || dr_die "${DR_EX_PRECONDITION}" \
  "could not list ${DR_BUCKET_PRIMARY}"
existing_count="$(dr_count_lines "${existing}")"
if [[ "${existing_count}" -gt 0 ]]; then
  if [[ "${RESET}" -eq 1 ]]; then
    dr_reset_bucket "${DR_BUCKET_PRIMARY}" "${KNOW_BUCKET}"
  else
    dr_die "${DR_EX_PRECONDITION}" \
      "bucket ${DR_BUCKET_PRIMARY} already holds ${existing_count} object version(s); pass --reset to empty it"
  fi
fi

# A fresh expectations file: a stale band from an earlier run is worse than no
# band, because it would still pass an assertion.
: >"$(dr_expect_file)"

# ADR-0050 EC7: a non-Memory store refuses to serve until `sys/qualification`
# exists, and there is no bootstrap-and-continue path.
#
# The page size is declared rather than defaulted. The suite's two listing
# probes each write `max(page_size + 2, 5)` scratch keys under
# `sys/qualify/<run-id>/` and delete none of them, so the default of 1000
# leaves about 2004 objects in bucket A before the first export is posted. See
# DR_QUALIFY_LIST_PAGE_SIZE in lib.sh for why 2, and what a small declared page
# size does and does not prove. The scratch prefix is excluded from every count
# as well: the two halves are independent, and a bucket holding ten uncounted
# probe objects is still a bucket whose inventory nobody can derive.
dr_log "qualifying the store backend"
dr_ravel_cli --store s3 store qualify --list-page-size "${DR_QUALIFY_LIST_PAGE_SIZE}"

dr_log "generating the OTLP fixture generator (first build may be slow)"
gen_fixture() {
  if dr_have_command ravel-server-gen-otlp-fixture; then
    ravel-server-gen-otlp-fixture >"${FIXTURE}"
  else
    cargo run --quiet -p ravel-server --example gen_otlp_fixture >"${FIXTURE}"
  fi
}
gen_fixture

dr_log "starting ravel-server against ${DR_BUCKET_PRIMARY}"
# The tenant token reaches the server through a file and curl through a config
# file. Both would otherwise sit in argv, where any process listing on the host
# reads them, and this harness's own rule is that a credential never appears on
# a command line.
TOKEN_FILE="$(dr_tenant_token_file)"
CURL_AUTH="$(dr_curl_auth_config)"
declare -a SERVER_ARGV=()
mapfile -d '' -t SERVER_ARGV < <(dr_ravel_server_argv \
  --store s3 \
  --listen-http "${DR_HTTP_ADDR}" \
  --listen-grpc "${DR_GRPC_ADDR}" \
  --tenant-token-file "${TOKEN_FILE}")
# The query audit is opt-in since #2791; the drill turns it on so the audit
# key it carries as a custody item is the one the restored records need.
RAVEL_AUDIT_MODE=required RAVEL_AUDIT_TOKEN_KEY="${DR_SERVER_AUDIT_KEY}" "${SERVER_ARGV[@]}" >"${SEED_LOG}" 2>&1 &
SERVER_PID=$!

server_ready() {
  curl --silent --fail --max-time 2 \
    --config "${CURL_AUTH}" \
    "http://${DR_HTTP_ADDR}/api/v1/query?query=up" >/dev/null 2>&1
}

ready=0
for _ in $(seq 1 60); do
  if server_ready; then
    ready=1
    break
  fi
  if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
    break
  fi
  sleep 1
done
if [[ "${ready}" -ne 1 ]]; then
  dr_log "ravel-server did not become ready; last 40 log lines follow"
  tail -n 40 "${SEED_LOG}" >&2 || true
  dr_die "${DR_EX_PRECONDITION}" "ravel-server did not become ready on ${DR_HTTP_ADDR}"
fi

# One export per iteration, each with a freshly generated fixture so the
# samples carry distinct event timestamps. An export is counted only when the
# server returned a strict-ack commit token: an accepted-but-untokened export
# is not durable and must not be counted as corpus.
dr_log "POSTing ${EXPORTS} export(s) under strict ack"
accepted=0
header_file="${DR_LOG_DIR}/seed-export-headers.txt"
for _ in $(seq 1 "${EXPORTS}"); do
  gen_fixture
  code=0
  curl --silent --show-error --fail \
    --dump-header "${header_file}" \
    --output /dev/null \
    --config "${CURL_AUTH}" \
    -X POST "http://${DR_HTTP_ADDR}/v1/metrics" \
    -H "Content-Type: application/x-protobuf" \
    -H "x-ravel-ingest-mode: strict" \
    --data-binary "@${FIXTURE}" || code=$?
  if [[ "${code}" -ne 0 ]]; then
    dr_log "export rejected (curl exit ${code})"
    continue
  fi
  headers="$(cat "${header_file}")"
  # HTTP header names are case insensitive, and the case-folding here is done
  # by hand: gawk's IGNORECASE is a gawk extension that mawk (the default awk
  # on Debian and Ubuntu runners) silently ignores, so every export would read
  # as untokened and the seed would report zero accepted.
  token="$(awk '
    { line = $0 }
    { name = line; sub(/:.*/, "", name) }
    { lname = tolower(name) }
    lname == "x-ravel-commit-token" {
      value = line
      sub(/^[^:]*:[ \t]*/, "", value)
      print value
    }
  ' <<<"${headers}" | tr -d '\r')"
  if [[ -z "${token}" ]]; then
    dr_log "export carried no strict-ack commit token; not counted"
    continue
  fi
  accepted=$((accepted + 1))
done
rm -f "${header_file}"

dr_log "stopping the writer"
cleanup
SERVER_PID=""
for _ in $(seq 1 30); do
  if dr_writers_stopped; then
    break
  fi
  sleep 1
done
dr_writers_stopped || dr_die "${DR_EX_PRECONDITION}" \
  "a writer is still answering on ${DR_HTTP_ADDR} after the stop"

dr_log "inventorying ${DR_BUCKET_PRIMARY}"
keys="$(dr_list_keys "${DR_BUCKET_PRIMARY}")" || dr_die "${DR_EX_PRECONDITION}" \
  "could not list ${DR_BUCKET_PRIMARY}"
tenant_hash="$(dr_tenant_hash_from_keys "${keys}")"
data_keys="$(dr_l0_data_keys "${keys}")"
commit_keys="$(dr_l0_commit_keys "${keys}")"
total_objects="$(dr_count_lines "${keys}")"
data_objects="$(dr_count_lines "${data_keys}")"
commit_records="$(dr_count_lines "${commit_keys}")"
control_objects=$((total_objects - data_objects - commit_records))

# Bands, all derived from the corpus:
#   accepted exports        exactly the number requested. An export that was
#                           not acked is not corpus, and a corpus short of
#                           what was asked for is a failed seed, not a
#                           smaller rehearsal.
#   L0 data objects         [2, exports]. Each accepted export is durable at
#                           ack time, so it contributes at most one L0 object,
#                           and several exports may share a flush. The lower
#                           bound of 2 is the rehearsal's own precondition:
#                           the fault matrix removes one whole L0 pair and
#                           still needs the tenant to hold data afterwards.
#   L0 commit records       exactly the number of L0 data objects. A record
#                           without an object, or an object without a record,
#                           is the custody anomaly this whole harness exists
#                           to catch, and bucket A must not start with one.
#   samples                 exactly the number of accepted exports: the
#                           fixture is one resource, one gauge, one data
#                           point, so one export is exactly one sample. Every
#                           export carries the SAME labels, so the series
#                           count is per segment rather than per export and
#                           gets a [1, exports] band at the canary instead.
#   control objects         [DR_SEED_CONTROL_OBJECTS_MIN,
#                           DR_SEED_CONTROL_OBJECTS_MAX] = [2, 16]. Everything
#                           the listing holds that is neither an L0 data object
#                           nor an L0 commit record, after dr_list_keys has
#                           dropped the harness and qualification-scratch
#                           prefixes. The set is enumerated where those two
#                           constants are defined; none of it scales with the
#                           corpus.
#   total objects           the two measured L0 counts plus that same
#                           allowance, so the band is derived from what this
#                           run actually wrote rather than from the worst case
#                           the export count permits. For the CI corpus
#                           (DR_SEED_EXPORTS=6, one flush per export) that is
#                           [6 + 6 + 2, 6 + 6 + 16] = [14, 28]; a run whose
#                           exports share flushes lands lower, down to
#                           [2 + 2 + 2, 2 + 2 + 16] = [6, 20] at the floor of
#                           the L0 band.
failures=0
dr_assert_figure "seed.accepted_exports" "${accepted}" "${EXPORTS}" "${EXPORTS}" || failures=1
dr_assert_figure "seed.l0_data_objects" "${data_objects}" 2 "${EXPORTS}" || failures=1
dr_assert_figure "seed.l0_commit_records" "${commit_records}" \
  "${data_objects}" "${data_objects}" || failures=1
dr_assert_figure "seed.control_objects" "${control_objects}" \
  "${DR_SEED_CONTROL_OBJECTS_MIN}" "${DR_SEED_CONTROL_OBJECTS_MAX}" || failures=1
dr_assert_figure "seed.total_objects" "${total_objects}" \
  "$((data_objects + commit_records + DR_SEED_CONTROL_OBJECTS_MIN))" \
  "$((data_objects + commit_records + DR_SEED_CONTROL_OBJECTS_MAX))" || failures=1
if [[ "${failures}" -ne 0 ]]; then
  dr_die 1 "seeded figures outside their bands; bucket A is not a known corpus"
fi

{
  printf 'DR_EXPECT_EXPORTS=%s\n' "${accepted}"
  printf 'DR_EXPECT_SAMPLES=%s\n' "${accepted}"
  printf 'DR_EXPECT_DATA_OBJECTS=%s\n' "${data_objects}"
  printf 'DR_EXPECT_COMMIT_RECORDS=%s\n' "${commit_records}"
  printf 'DR_EXPECT_TOTAL_OBJECTS=%s\n' "${total_objects}"
  printf 'DR_EXPECT_TENANT_HASH=%s\n' "${tenant_hash}"
} >>"$(dr_expect_file)"

dr_log "seeded ${accepted} export(s) into ${DR_BUCKET_PRIMARY}; figures pre-registered"
printf 'seed: bucket=%s tenant_hash=%s exports=%s data_objects=%s commit_records=%s control_objects=%s total_objects=%s\n' \
  "${DR_BUCKET_PRIMARY}" "${tenant_hash}" "${accepted}" "${data_objects}" \
  "${commit_records}" "${control_objects}" "${total_objects}"
