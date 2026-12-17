#!/usr/bin/env bash
# The box side of a searchbench kit run (ADR-4991).
#
# launch.sh's user-data arms the watchdog (`shutdown -h +<max_hours * 60>`,
# which terminates the instance), checks the sha256 of every kit file, and
# starts this as root under nohup. It reads the run id from /root/kit/RUN_ID
# and everything else from /root/kit/run.toml, and runs these steps in order,
# each stamped `<UTC> step=<name> state=start|done|failed` with its wall
# seconds in /root/kit/out/progress.log:
#
#   config      run.toml read and checked (lib/sbkit.py check-run)
#   nvme        the instance-store NVMe device formatted (xfs) and mounted at
#               /mnt/sb; corpus, cargo home, build target, searchbench clone,
#               data dir and adapter state all live there
#   packages    dnf packages: build tools, jq, wget, python3.11
#   toolchain   rustup; the toolchain itself is the one rust-toolchain.toml
#               pins, installed by the first cargo call in the checkout
#   source      a clone of repo_url at ravel_sha; `git rev-parse HEAD` must
#               equal it and the checkout must be clean
#   build       cargo build --release --locked -p ravel-cli, then -p
#               ravel-server --features sql, copied to /mnt/sb/bin
#   corpus      otel_logs_1b only: part_000.parquet from the public bucket into
#               <data dir>/otel_logs_1b/, where lib/download-otel-logs puts
#               it; its size must be exactly 40,991,166,725 bytes, and its
#               sha256 is stamped
#   searchbench a clone of searchbench at the pinned commit; `git rev-parse
#               HEAD` must equal it
#   pydeps      a venv with the driver's lib/requirements.txt, which its
#               slicer and the body pre-check need
#   body-precheck  otel_logs_1b only: the UTF-8 byte length of every Body
#               value, before the driver and so outside its load_time; any
#               body over ravel-cli load's 65,536-byte cap fails the step,
#               since the loader would stop the whole load there. The
#               result and duration go to out/body-precheck.json
#   adapter     the kit's adapter copied into the clone as ravel/ (refused if
#               the clone already has one), and an empty searchbench.slice
#               cgroup created, without which the driver records no load_cpu
#   environment out/environment.txt and out/environment.json: uname -a,
#               lscpu, /proc/meminfo, instance type, id, AZ and AMI from
#               IMDSv2, rustc -V, the Ravel and searchbench SHAs, the corpus
#               sha256
#   round-N     ravel/benchmark.sh from the clone, with --index for round 1
#               only, writing results/round-N.json and its .results.log;
#               both, the driver's log and the adapter's stats.jsonl and
#               rows.jsonl lines written during the round go to out/round-N.*
#   rows        after round 1: SELECT count(*) FROM logs through the adapter
#               (start, check, query, stop) into out/rows.txt
#   slice       after round 1, smoke datasets only: the sha256 of the slice
#               the driver wrote
#   upload      out/ to s3://<bucket>/<prefix>/runs/<run-id>/out/
#
# Then it uploads DONE and terminates its own instance through the instance
# role, falling back to `shutdown -h now`. A failing step writes FAILED
# (`FAILED step=<name> at=<UTC>`, then the last 20 lines of run.log), uploads
# out/ and FAILED, and terminates the same way. The tenant's data in
# data_bucket stays: rounds 2 to N query it, and teardown.sh deletes it.
#
# KIT_ROOT (default /root) and KIT_SB_ROOT (default /mnt/sb) relocate every
# path; KIT_IMDS relocates the instance metadata service; KIT_NVME_DEV names
# the device instead of discovering it, and KIT_NVME_SKIP_MOUNT=1 skips mkfs
# and mount; KIT_RUN_SH_LIB=1 defines the functions without running main.

set -uo pipefail

KIT_ROOT="${KIT_ROOT:-/root}"
SB_ROOT="${KIT_SB_ROOT:-/mnt/sb}"
KIT="$KIT_ROOT/kit"
SRC="$KIT/kit"
RUN_TOML="$KIT/run.toml"
OUT="$KIT/out"
PROGRESS="$OUT/progress.log"
IMDS="${KIT_IMDS:-http://169.254.169.254}"
RAVEL_DIR="$SB_ROOT/ravel"
SB_DIR="$SB_ROOT/searchbench"
BIN_DIR="$SB_ROOT/bin"
DATA_DIR="$SB_ROOT/data"
STATE_DIR="$SB_ROOT/state"
VENV="$SB_ROOT/venv"
HTTP_PORT=4318

CURRENT_STEP=""
FINISHED=0
REGION=""
OUT_URI=""
CORPUS_SHA256=""

export HOME="$KIT_ROOT"
export CARGO_HOME="$SB_ROOT/cargo"
export RUSTUP_HOME="$SB_ROOT/rustup"
export CARGO_TARGET_DIR="$SB_ROOT/target"
export PATH="$CARGO_HOME/bin:$PATH"

utc_now() { date -u +%Y-%m-%dT%H:%M:%SZ; }

stamp() {
  printf '%s %s\n' "$(utc_now)" "$*" >>"$PROGRESS"
}

say() {
  echo "kit-box: $*" >&2
}

sbkit() {
  python3 -B "$SRC/lib/sbkit.py" "$@"
}

toml() {
  sbkit get "$RUN_TOML" "$1"
}

# toml_opt KEY: the value, or nothing when run.toml leaves the key out
# (sbkit get exits 3); any other failure fails the step.
toml_opt() {
  local v code=0
  v="$(sbkit get "$RUN_TOML" "$1")" || code=$?
  case "$code" in
    0) printf '%s' "$v" ;;
    3) ;;
    *) return "$code" ;;
  esac
}

# step NAME CMD...: run CMD as step NAME, stamping start, end and wall seconds;
# a failure ends the run through fail_run.
step() {
  local name="$1" code=0 t0 t1
  shift
  CURRENT_STEP="$name"
  t0="$(date +%s)"
  stamp "step=$name state=start"
  "$@" || code=$?
  t1="$(date +%s)"
  if [ "$code" -ne 0 ]; then
    stamp "step=$name state=failed exit=$code wall_s=$((t1 - t0))"
    fail_run "$name"
  fi
  stamp "step=$name state=done wall_s=$((t1 - t0))"
  CURRENT_STEP=""
}

load_config() {
  sbkit check-run "$RUN_TOML" || return 1
  RUN_ID="$(cat "$KIT/RUN_ID" 2>/dev/null)" || RUN_ID=""
  [ -n "$RUN_ID" ] || { say "no run id in $KIT/RUN_ID"; return 1; }
  REGION="$(toml region)" || return 1
  BUCKET="$(toml bucket)" || return 1
  PREFIX="$(toml prefix)" || return 1
  OUT_URI="s3://$BUCKET/$PREFIX/runs/$RUN_ID/out"
  RAVEL_SHA="$(toml ravel_sha)" || return 1
  DATASET="$(toml dataset)" || return 1
  ROUNDS="$(toml rounds)" || return 1
  DATA_BUCKET="$(toml data_bucket)" || return 1
  TENANT="$(toml tenant)" || return 1
  SHARDS="$(toml shards)" || return 1
  REPO_URL="$(toml repo_url)" || return 1
  EXTRA_FLAGS="$(toml server_extra_flags | tr '\n' ' ')" || return 1
  EXTRA_FLAGS="${EXTRA_FLAGS% }"
  COMPACT_BUCKET_CONCURRENCY="$(toml_opt compact_bucket_concurrency)" || return 1
  COMPACT_CURSOR_BUDGET_BYTES="$(toml_opt compact_cursor_budget_bytes)" || return 1
  SB_URL="$(sbkit const SEARCHBENCH_URL)" || return 1
  SB_SHA="$(sbkit const SEARCHBENCH_SHA)" || return 1
  CORPUS_URI="$(sbkit const CORPUS_URI)" || return 1
  CORPUS_REGION="$(sbkit const CORPUS_REGION)" || return 1
  CORPUS_BYTES="$(sbkit const CORPUS_BYTES)" || return 1
}

imds_get() {
  local token
  token="$(curl -sSf --max-time 5 -X PUT "$IMDS/latest/api/token" \
    -H 'X-aws-ec2-metadata-token-ttl-seconds: 60')" || return 1
  curl -sSf --max-time 5 -H "X-aws-ec2-metadata-token: $token" "$IMDS/latest/meta-data/$1"
}

mount_nvme() {
  mkdir -p "$SB_ROOT" || return 1
  if [ "${KIT_NVME_SKIP_MOUNT:-}" = 1 ]; then
    stamp "nvme skipped (KIT_NVME_SKIP_MOUNT=1)"
    return 0
  fi
  local dev="${KIT_NVME_DEV:-}"
  if [ -z "$dev" ]; then
    dev="$(lsblk -dn -o NAME,MODEL | awk '/Instance Storage/ { print "/dev/" $1; exit }')"
  fi
  [ -n "$dev" ] && [ -b "$dev" ] || { say "no instance-store NVMe device found"; lsblk >&2; return 1; }
  mkfs.xfs -f "$dev" >/dev/null || return 1
  mount -o noatime "$dev" "$SB_ROOT" || return 1
  stamp "nvme device=$dev"
}

install_packages() {
  dnf install -y git gcc gcc-c++ make cmake pkgconfig openssl-devel perl wget jq time \
    python3.11 python3.11-pip xfsprogs
}

install_toolchain() {
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs -o "$SB_ROOT/rustup-init.sh" || return 1
  sh "$SB_ROOT/rustup-init.sh" -y --no-modify-path --default-toolchain none || return 1
}

clone_ravel() {
  rm -rf "$RAVEL_DIR"
  git clone -q "$REPO_URL" "$RAVEL_DIR" || return 1
  git -C "$RAVEL_DIR" checkout -q --detach "$RAVEL_SHA" || return 1
  [ "$(git -C "$RAVEL_DIR" rev-parse HEAD)" = "$RAVEL_SHA" ] \
    || { say "ravel HEAD is $(git -C "$RAVEL_DIR" rev-parse HEAD), not $RAVEL_SHA"; return 1; }
  [ -z "$(git -C "$RAVEL_DIR" status --porcelain)" ] || { say "ravel checkout is dirty"; return 1; }
}

build_ravel() {
  (cd "$RAVEL_DIR" && cargo build --release --locked -p ravel-cli) || return 1
  (cd "$RAVEL_DIR" && cargo build --release --locked -p ravel-server --features sql) || return 1
  mkdir -p "$BIN_DIR" || return 1
  install -m 0755 "$CARGO_TARGET_DIR/release/ravel-cli" "$BIN_DIR/ravel-cli" || return 1
  install -m 0755 "$CARGO_TARGET_DIR/release/ravel-server" "$BIN_DIR/ravel-server" || return 1
}

fetch_corpus() {
  local dir="$DATA_DIR/otel_logs_1b" f size
  f="$dir/part_000.parquet"
  mkdir -p "$dir" || return 1
  aws s3 cp --no-sign-request --region "$CORPUS_REGION" --only-show-errors "$CORPUS_URI" "$f" || return 1
  size="$(stat -c %s "$f")" || return 1
  [ "$size" = "$CORPUS_BYTES" ] || { say "corpus is $size bytes, expected $CORPUS_BYTES"; return 1; }
  CORPUS_SHA256="$(sha256sum "$f" | awk '{ print $1 }')" || return 1
  [[ "$CORPUS_SHA256" =~ ^[0-9a-f]{64}$ ]] || return 1
  printf '%s  %s  %s bytes\n' "$CORPUS_SHA256" "$CORPUS_URI" "$size" >"$OUT/corpus.sha256"
}

clone_searchbench() {
  rm -rf "$SB_DIR"
  git clone -q "$SB_URL" "$SB_DIR" || return 1
  git -C "$SB_DIR" checkout -q --detach "$SB_SHA" || return 1
  [ "$(git -C "$SB_DIR" rev-parse HEAD)" = "$SB_SHA" ] \
    || { say "searchbench HEAD is $(git -C "$SB_DIR" rev-parse HEAD), not $SB_SHA"; return 1; }
}

python_deps() {
  python3.11 -m venv "$VENV" || return 1
  "$VENV/bin/pip" install -q -r "$SB_DIR/lib/requirements.txt" || return 1
}

body_precheck() {
  local rc=0
  "$VENV/bin/python" -I "$SRC/box/body_precheck.py" "$OUT/body-precheck.json" \
    "$DATA_DIR/otel_logs_1b/part_000.parquet" >>"$PROGRESS" 2>&1 || rc=$?
  [ "$rc" = 0 ] && return 0
  [ "$rc" = 1 ] && say "a Body value is over 65,536 bytes: see body-precheck.json; the run needs an owner decision"
  return 1
}

copy_adapter() {
  [ ! -e "$SB_DIR/ravel" ] || { say "the searchbench clone already has ravel/"; return 1; }
  cp -R "$SRC/adapter" "$SB_DIR/ravel" || return 1
  chmod +x "$SB_DIR/ravel"/* 2>/dev/null || true
  mkdir -p "$STATE_DIR" || return 1
  # The driver records load_cpu only when this cgroup exists, and judge
  # requires load_cpu, so a box that cannot make it stops here. No process
  # joins it, so its share is 0 and load_cpu is the load's own processes' CPU.
  mkdir -p "${KIT_CGROUP_ROOT:-/sys/fs/cgroup}/searchbench.slice" 2>/dev/null \
    || { say "cannot create the searchbench.slice cgroup the driver's load_cpu needs"; return 1; }
  stamp "cpu-slice ready"
}

stamp_environment() {
  local itype iid az ami rustc_v
  itype="$(imds_get instance-type)" || itype=unknown
  iid="$(imds_get instance-id)" || iid=unknown
  az="$(imds_get placement/availability-zone)" || az=unknown
  ami="$(imds_get ami-id)" || ami=unknown
  rustc_v="$(cd "$RAVEL_DIR" && rustc -V)" || return 1
  {
    echo "== uname -a"; uname -a
    echo "== lscpu"; lscpu
    echo "== /proc/meminfo"; cat /proc/meminfo
  } >"$OUT/environment.txt" || return 1
  python3 -B -c '
import json, sys
a = sys.argv[2:]
d = dict(zip(a[0::2], a[1::2]))
d["rounds"] = int(d["rounds"])
d["corpus_sha256"] = d["corpus_sha256"] or None
for k in ("compact_bucket_concurrency", "compact_cursor_budget_bytes"):
    d[k] = int(d[k]) if d[k] else None
json.dump(d, open(sys.argv[1], "w"), indent=2, sort_keys=True)
' "$OUT/environment.json" run_id "$RUN_ID" dataset "$DATASET" rounds "$ROUNDS" \
    instance_type "$itype" instance_id "$iid" availability_zone "$az" ami "$ami" \
    rustc "$rustc_v" uname "$(uname -a)" ravel_sha "$RAVEL_SHA" searchbench_sha "$SB_SHA" \
    corpus_sha256 "$CORPUS_SHA256" server_extra_flags "$EXTRA_FLAGS" \
    compact_bucket_concurrency "$COMPACT_BUCKET_CONCURRENCY" \
    compact_cursor_budget_bytes "$COMPACT_CURSOR_BUDGET_BYTES" || return 1
}

# run_round N: the driver, unchanged, from the adapter's directory.
run_round() {
  local n="$1" before=0 rows_before=0 after index=()
  [ "$n" = 1 ] && index=(--index)
  [ -f "$STATE_DIR/stats.jsonl" ] && before="$(wc -l <"$STATE_DIR/stats.jsonl")"
  [ -f "$STATE_DIR/rows.jsonl" ] && rows_before="$(wc -l <"$STATE_DIR/rows.jsonl")"
  (
    cd "$SB_DIR/ravel" || exit 1
    export RAVEL_SB_SERVER_BIN="$BIN_DIR/ravel-server" RAVEL_SB_CLI_BIN="$BIN_DIR/ravel-cli"
    export RAVEL_SB_BUCKET="$DATA_BUCKET" RAVEL_SB_REGION="$REGION" RAVEL_SB_TENANT="$TENANT"
    export RAVEL_SB_SHARDS="$SHARDS" RAVEL_SB_HTTP_PORT="$HTTP_PORT" RAVEL_SB_STATE_DIR="$STATE_DIR"
    export RAVEL_SB_SCRATCH_DIR="$SB_ROOT/scratch"
    [ -z "$EXTRA_FLAGS" ] || export RAVEL_SB_SERVER_EXTRA_FLAGS="$EXTRA_FLAGS"
    [ -z "$COMPACT_BUCKET_CONCURRENCY" ] || export RAVEL_SB_COMPACT_BUCKET_CONCURRENCY="$COMPACT_BUCKET_CONCURRENCY"
    [ -z "$COMPACT_CURSOR_BUDGET_BYTES" ] || export RAVEL_SB_COMPACT_CURSOR_BUDGET_BYTES="$COMPACT_CURSOR_BUDGET_BYTES"
    export SEARCHBENCH_DATA_DIR="$DATA_DIR" SEARCHBENCH_DATASET="$DATASET" SEARCHBENCH_CPU=on
    export SEARCHBENCH_RESULTS="results/round-$n.json" SEARCHBENCH_PYTHON="$VENV/bin/python"
    [ "$DATASET" != otel_logs_1b ] || export SEARCHBENCH_SKIP_DOWNLOAD=yes
    ./benchmark.sh ${index[@]+"${index[@]}"}
  ) >"$OUT/round-$n.driver.log" 2>&1 || return 1
  cp "$SB_DIR/ravel/results/round-$n.json" "$OUT/round-$n.json" || return 1
  cp "$SB_DIR/ravel/results/round-$n.results.log" "$OUT/round-$n.results.log" || return 1
  if [ "$n" = 1 ]; then
    cp "$SB_DIR/ravel/results/load/$DATASET.json" "$OUT/load.json" || return 1
  fi
  after=0
  [ -f "$STATE_DIR/stats.jsonl" ] && after="$(wc -l <"$STATE_DIR/stats.jsonl")"
  if [ "$after" -gt "$before" ]; then
    sed -n "$((before + 1)),${after}p" "$STATE_DIR/stats.jsonl" >"$OUT/round-$n.stats.jsonl" || return 1
  else
    : >"$OUT/round-$n.stats.jsonl"
  fi
  # The rows the adapter recorded during this round, for compare-rows.
  after=0
  [ -f "$STATE_DIR/rows.jsonl" ] && after="$(wc -l <"$STATE_DIR/rows.jsonl")"
  if [ "$after" -gt "$rows_before" ]; then
    sed -n "$((rows_before + 1)),${after}p" "$STATE_DIR/rows.jsonl" >"$OUT/round-$n.rows.jsonl" || return 1
  else
    : >"$OUT/round-$n.rows.jsonl"
  fi
}

count_rows() {
  (
    cd "$SB_DIR/ravel" || exit 1
    export RAVEL_SB_SERVER_BIN="$BIN_DIR/ravel-server" RAVEL_SB_CLI_BIN="$BIN_DIR/ravel-cli"
    export RAVEL_SB_BUCKET="$DATA_BUCKET" RAVEL_SB_REGION="$REGION" RAVEL_SB_TENANT="$TENANT"
    export RAVEL_SB_SHARDS="$SHARDS" RAVEL_SB_HTTP_PORT="$HTTP_PORT" RAVEL_SB_STATE_DIR="$STATE_DIR"
    export RAVEL_SB_SCRATCH_DIR="$SB_ROOT/scratch"
    [ -z "$EXTRA_FLAGS" ] || export RAVEL_SB_SERVER_EXTRA_FLAGS="$EXTRA_FLAGS"
    local start_rc=0
    ./start >/dev/null || start_rc=$?
    if [ "$start_rc" -ne 0 ]; then
      say "./start exited $start_rc; not waiting for the server"
      exit "$start_rc"
    fi
    local i ok=0
    for i in $(seq 1 120); do
      if ./check >/dev/null 2>&1; then ok=1; break; fi
      sleep 1
    done
    [ "$ok" = 1 ] || { ./stop >/dev/null 2>&1; exit 1; }
    code=0
    echo 'SELECT count(*) FROM logs' | ./query >"$OUT/rows.txt" 2>"$OUT/rows.err" || code=$?
    ./stop >/dev/null 2>&1 || true
    exit "$code"
  )
}

stamp_slice() {
  local f="$DATA_DIR/$DATASET/part_000.parquet"
  [ -f "$f" ] || { say "no slice at $f"; return 1; }
  printf '%s  %s  %s bytes\n' "$(sha256sum "$f" | awk '{ print $1 }')" "$DATASET slice" \
    "$(stat -c %s "$f")" >"$OUT/corpus.sha256"
}

collect_state() {
  mkdir -p "$OUT/state" || return 1
  # Everything but the server's bearer token files, which never leave the box.
  [ ! -d "$STATE_DIR" ] || tar -C "$STATE_DIR" --exclude=./token --exclude=./tenant-tokens -cf - . \
    | tar -C "$OUT/state" -xf - 2>/dev/null || true
  cp "$KIT/run.log" "$OUT/run.log" 2>/dev/null || true
}

upload_out() {
  collect_state
  aws s3 cp --region "$REGION" --only-show-errors --recursive "$OUT" "$OUT_URI/"
}

shutdown_now() {
  trap - EXIT HUP INT TERM
  shutdown -h now
}

terminate_self() {
  local id
  if [ -n "$REGION" ]; then
    id="$(imds_get instance-id)" || id=""
    if [[ "$id" =~ ^i-[0-9a-z]+$ ]] \
      && aws ec2 terminate-instances --region "$REGION" --instance-ids "$id" --output text >/dev/null; then
      stamp "terminate instance=$id"
    else
      stamp "terminate fallback=shutdown"
    fi
  else
    stamp "terminate fallback=shutdown reason=no-region"
  fi
  shutdown_now
}

fail_run() {
  local name="$1"
  trap shutdown_now EXIT
  FINISHED=1
  printf 'FAILED step=%s at=%s\n' "$name" "$(utc_now)" >"$KIT/FAILED"
  tail -n 20 "$KIT/run.log" >>"$KIT/FAILED" 2>/dev/null || true
  if [ -n "$OUT_URI" ]; then
    upload_out || true
    aws s3 cp --region "$REGION" --only-show-errors "$KIT/FAILED" "$OUT_URI/FAILED" || true
  fi
  terminate_self
  exit 1
}

on_exit() {
  [ "$FINISHED" = 1 ] || fail_run "${CURRENT_STEP:-unexpected-exit}"
}

finish() {
  trap shutdown_now EXIT
  FINISHED=1
  printf 'DONE at=%s\n' "$(utc_now)" >"$KIT/DONE"
  aws s3 cp --region "$REGION" --only-show-errors "$KIT/DONE" "$OUT_URI/DONE" || fail_run upload-done
  stamp "done"
  terminate_self
}

main() {
  mkdir -p "$OUT"
  : >>"$PROGRESS"
  trap on_exit EXIT
  trap 'exit 1' HUP INT TERM
  step config load_config
  step nvme mount_nvme
  step packages install_packages
  step toolchain install_toolchain
  step source clone_ravel
  step build build_ravel
  [ "$DATASET" != otel_logs_1b ] || step corpus fetch_corpus
  step searchbench clone_searchbench
  step pydeps python_deps
  [ "$DATASET" != otel_logs_1b ] || step body-precheck body_precheck
  step adapter copy_adapter
  step environment stamp_environment
  local n
  for n in $(seq 1 "$ROUNDS"); do
    step "round-$n" run_round "$n"
    if [ "$n" = 1 ]; then
      step rows count_rows
      [ "$DATASET" = otel_logs_1b ] || step slice stamp_slice
    fi
  done
  step upload upload_out
  finish
}

if [ "${KIT_RUN_SH_LIB:-}" != 1 ]; then
  main "$@"
fi
