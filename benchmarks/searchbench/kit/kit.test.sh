#!/usr/bin/env bash
# Cases for the searchbench launch kit: launch.sh, the user-data it writes,
# box/run.sh, judge, fetch.sh and teardown.sh. Nothing here reaches AWS,
# clones or builds anything. A stub `aws` first on PATH records its argv in
# $STUB_LOG and keeps S3 in a local directory ($FAKE_S3); stubs for `dnf`,
# `curl` (IMDS) and `shutdown` stand in on the box. Each case names the
# mutation it catches.
#
# KIT_TEST_DIR points the cases at another copy of the kit, to show a case
# failing against a broken one.
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
KIT_SRC="${KIT_TEST_DIR:-$HERE}"
# The kit.py lib/sbkit.py imports, staged beside it on the box.
BASE_KIT_PY="$(python3 -B -c 'import sys; sys.path.insert(0, sys.argv[1]); import sbkit; print(sbkit.base.__file__)' "$KIT_SRC/lib")"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
export PYTHONDONTWRITEBYTECODE=1

fails=0
pass() { echo "ok   $1"; }
fail() { echo "FAIL $1: $2"; fails=$((fails + 1)); }

STUBS="$TMP/stubs"
mkdir -p "$STUBS"
export FAKE_S3="$TMP/s3"
export STUB_DIR="$TMP/stubstate"
export STUB_LOG="$STUB_DIR/calls.log"
mkdir -p "$FAKE_S3" "$STUB_DIR"

cat >"$STUBS/aws" <<'STUB'
#!/usr/bin/env bash
# STUB_ARCH: describe-instance-types' answer (default arm64).
# STUB_DENY_ACTION: the IAM action simulate-principal-policy denies.
# STUB_FAIL_RUN=1: run-instances fails. STUB_TAGGED_ID: the instance a lookup
# by run tag finds. STUB_FAIL_PUT_KEY: an upload whose key holds it fails.
# STUB_STATE: describe-instances' state (default running). STUB_NO_PROFILE=1:
# the instance profile cannot be read.
echo "aws $*" >>"$STUB_LOG"
pos=()
userdata=""
action=""
filters=""
ids=""
while [ $# -gt 0 ]; do
  case "$1" in
    --region|--query|--output|--instance-profile-name|--policy-source-arn|--name|--image-ids|--instance-types|--client-token|--image-id|--instance-type|--count|--iam-instance-profile|--instance-initiated-shutdown-behavior|--metadata-options|--block-device-mappings|--tag-specifications|--subnet-id|--security-group-ids|--key-name|--resource-arns|--bucket|--max-keys)
      shift 2; continue ;;
    --filters) filters="$2"; shift 2; continue ;;
    --instance-ids) ids="$2"; shift 2; continue ;;
    --user-data) userdata="$2"; shift 2; continue ;;
    --action-names) action="$2"; shift 2; continue ;;
    --only-show-errors|--recursive|--summarize|--no-sign-request) shift; continue ;;
  esac
  pos+=("$1")
  shift
done
s3path() { printf '%s\n' "$FAKE_S3/${1#s3://}"; }
case "${pos[0]:-} ${pos[1]:-}" in
  "s3 cp")
    src="${pos[2]}"
    dst="${pos[3]}"
    case "$src" in
      s3://*) f="$(s3path "$src")"
        if [ -d "$f" ]; then mkdir -p "$dst" && cp -R "$f"/. "$dst"/
        elif [ -f "$f" ]; then mkdir -p "$(dirname "$dst")" && cp "$f" "$dst"
        else echo "fatal error: NoSuchKey $src" >&2; exit 1; fi ;;
      *) f="$(s3path "$dst")"
        case "$dst" in *"${STUB_FAIL_PUT_KEY:-/none/}"*) echo "upload failed: 503" >&2; exit 1 ;; esac
        if [ -d "$src" ]; then mkdir -p "$f" && cp -R "$src"/. "$f"/
        else mkdir -p "$(dirname "$f")" && cp "$src" "$f"; fi ;;
    esac
    ;;
  "s3api list-objects-v2") echo "${STUB_DATA_KEYS:-0}" ;;
  "s3 ls") printf '2026-12-08 10:00:00        100 t/abc/x\nTotal Objects: 3\n   Total Size: 300\n' ;;
  "s3 rm") echo "delete: ${pos[2]}" ;;
  "ec2 describe-instance-types") echo "${STUB_ARCH:-arm64}" ;;
  "iam get-instance-profile")
    [ -z "${STUB_NO_PROFILE:-}" ] || { echo "NoSuchEntity" >&2; exit 254; }
    echo "arn:aws:iam::123456789012:role/kit-test-role" ;;
  "iam simulate-principal-policy")
    if [ "$action" = "${STUB_DENY_ACTION:-none}" ]; then echo implicitDeny; else echo allowed; fi ;;
  "ssm get-parameter") echo ami-0123456789abcdef0 ;;
  "ec2 describe-images") echo /dev/xvda ;;
  "ec2 run-instances")
    printf '%s' "$userdata" >"$STUB_DIR/userdata"
    [ -z "${STUB_FAIL_RUN:-}" ] || { echo "InsufficientInstanceCapacity" >&2; exit 255; }
    echo i-0aaaaaaaaaaaaaaaa ;;
  "ec2 describe-instances")
    if [ -n "$ids" ]; then echo "${STUB_STATE:-running}"; else echo "${STUB_TAGGED_ID:-None}"; fi ;;
  "ec2 terminate-instances") echo "terminating $ids" ;;
  *) echo "unexpected aws call: ${pos[*]}" >&2; exit 99 ;;
esac
STUB
chmod +x "$STUBS/aws"
export PATH="$STUBS:$PATH"

reset_stub() { : >"$STUB_LOG"; rm -rf "$FAKE_S3" "$STUB_DIR/userdata"; mkdir -p "$FAKE_S3"; }

# A stand-in for the adapter from issue #4993: launch.sh only checks its verbs.
ADAPTER="$TMP/adapter"
mkdir -p "$ADAPTER"
for v in benchmark.sh install start stop check load query data-size; do
  printf '#!/bin/sh\nexit 0\n' >"$ADAPTER/$v"
done
export SB_KIT_ADAPTER_DIR="$ADAPTER"
export SB_KIT_RUNS_DIR="$TMP/runs"

SHA=0123456789abcdef0123456789abcdef01234567
write_toml() {
  cat >"$1" <<EOF
ravel_sha = "$SHA"
dataset = "otel_logs_1b"
region = "us-east-1"
bucket = "kit-test-bucket"
prefix = "searchbench-kit"
data_bucket = "kit-test-data"
instance_profile = "kit-test-profile"
tenant = "sb"
shards = 8
hits_reference = "/local/only/reference.json"
EOF
}
RUN_TOML="$TMP/run.toml"
write_toml "$RUN_TOML"

# --- launch.sh --dry-run ---------------------------------------------------

# Catches: a dry run that launches, uploads, or names another type or region.
reset_stub
code=0
bash "$KIT_SRC/launch.sh" "$RUN_TOML" --dry-run >"$TMP/dry.out" 2>"$TMP/dry.err" || code=$?
if [ "$code" = 0 ] && grep -q '^DRY-RUN: aws ec2 run-instances --region us-east-1 .*--instance-type m8gd.4xlarge' "$TMP/dry.err" \
  && grep -q -- '--instance-initiated-shutdown-behavior terminate' "$TMP/dry.err" \
  && grep -q -- '--metadata-options HttpTokens=required' "$TMP/dry.err" \
  && ! grep -q 'run-instances\|s3 cp' "$STUB_LOG" && [ ! -e "$SB_KIT_RUNS_DIR" ]; then
  pass "dry-run prints run-instances with m8gd.4xlarge in us-east-1, runs no changing call, writes no runs/"
else
  fail "dry-run" "exit $code; $(tail -n 3 "$TMP/dry.err")"
fi

# Catches: a dry run that skips the read-only checks it claims to run.
if grep -q 'ec2 describe-instance-types' "$STUB_LOG" && [ "$(grep -c 'iam simulate-principal-policy' "$STUB_LOG")" = 6 ]; then
  pass "dry-run runs describe-instance-types and six simulate-principal-policy checks"
else
  fail "dry-run checks" "$(cat "$STUB_LOG")"
fi

# Catches: the watchdog moved after anything that can fail, or a wrong length.
ud_first="$(sed -n '/^DRY-RUN user-data:$/,/^DRY-RUN end user-data$/p' "$TMP/dry.err" | grep -v '^#\|^DRY-RUN' | head -n 1)"
if [ "$ud_first" = "shutdown -h +1440" ]; then
  pass "user-data arms the 24 h watchdog before anything else"
else
  fail "watchdog" "first user-data command: '$ud_first'"
fi

# Catches: hits_reference uploaded, or defaults not resolved for the box.
stage="$(sed -n 's/^launch: staged files and records kept in //p' "$TMP/dry.err")"
if [ -f "$stage/in/run.toml" ] && ! grep -q hits_reference "$stage/in/run.toml" \
  && grep -q '^rounds = 3$' "$stage/in/run.toml" && grep -q '^max_hours = 24$' "$stage/in/run.toml"; then
  pass "uploaded run.toml leaves hits_reference out and fills rounds = 3, max_hours = 24"
else
  fail "resolved run.toml" "$(cat "$stage/in/run.toml" 2>&1)"
fi
# Catches: a compaction key invented for a file that does not set it, or dropped from one that does.
if ! grep -q 'compact_' "$stage/in/run.toml"; then
  pass "uploaded run.toml carries neither compaction key when the operator's file sets neither"
else
  fail "resolved run.toml without compaction keys" "$(cat "$stage/in/run.toml" 2>&1)"
fi
{ cat "$RUN_TOML"; printf 'compact_bucket_concurrency = 3\ncompact_cursor_budget_bytes = 8700000000\n'; } >"$TMP/compact-set.toml"
code=0
bash "$KIT_SRC/launch.sh" "$TMP/compact-set.toml" --dry-run >"$TMP/dry2.out" 2>"$TMP/dry2.err" || code=$?
stage2="$(sed -n 's/^launch: staged files and records kept in //p' "$TMP/dry2.err")"
if [ "$code" = 0 ] && grep -qx 'compact_bucket_concurrency = 3' "$stage2/in/run.toml" \
  && grep -qx 'compact_cursor_budget_bytes = 8700000000' "$stage2/in/run.toml"; then
  pass "uploaded run.toml carries both compaction keys when the operator's file sets them"
else
  fail "resolved run.toml with compaction keys" "exit $code; $(cat "$stage2/in/run.toml" 2>&1)"
fi
rm -rf "$stage2"
tar -tzf "$stage/in/kit.tgz" >"$TMP/tgz.list" 2>&1
if grep -q '^kit/adapter/query$' "$TMP/tgz.list" && grep -q '^kit/lib/kit.py$' "$TMP/tgz.list" \
  && grep -q '^kit/SHA256SUMS$' "$TMP/tgz.list"; then
  pass "kit.tgz carries the adapter, the imported kit.py and SHA256SUMS"
else
  fail "kit.tgz" "$(cat "$TMP/tgz.list")"
fi
rm -rf "$stage"

# --- launch.sh refusals ------------------------------------------------------

# refuse NAME WANT_CODE WANT_TEXT [ENV=VALUE...] -- TOML: launch.sh --dry-run
# must exit WANT_CODE naming WANT_TEXT, and launch nothing.
refuse() {
  local name="$1" want="$2" text="$3" toml code=0
  shift 3
  local envs=()
  while [ "$1" != -- ]; do envs+=("$1"); shift; done
  toml="$2"
  reset_stub
  env ${envs[@]+"${envs[@]}"} bash "$KIT_SRC/launch.sh" "$toml" --dry-run >"$TMP/ref.out" 2>"$TMP/ref.err" || code=$?
  if [ "$code" = "$want" ] && grep -qF -- "$text" "$TMP/ref.err" && [ ! -s "$TMP/ref.out" ] \
    && ! grep -q 'run-instances' "$TMP/ref.err" "$STUB_LOG"; then
    pass "$name"
  else
    fail "$name" "exit $code (want $want); $(tail -n 2 "$TMP/ref.err")"
  fi
}

# Catches: the architecture check removed or matching any answer.
refuse "refuses an x86_64 instance type" 64 "is not arm64" STUB_ARCH=x86_64 -- "$RUN_TOML"

# Catches: the region check removed.
sed 's/^region = .*/region = "us-west-2"/' "$RUN_TOML" >"$TMP/west.toml"
refuse "refuses region us-west-2" 64 "region must be us-east-1" -- "$TMP/west.toml"

# Catches: unknown keys accepted silently.
{ cat "$RUN_TOML"; echo 'bogus_key = 1'; } >"$TMP/unknown.toml"
refuse "refuses an unknown key, naming it" 64 "unknown key 'bogus_key'" -- "$TMP/unknown.toml"

# Catches: the tenant's data placed where teardown would empty the runs prefix.
sed 's/^data_bucket = .*/data_bucket = "kit-test-bucket"/' "$RUN_TOML" >"$TMP/same.toml"
refuse "refuses data_bucket equal to the runs bucket" 64 "data_bucket must differ from bucket" -- "$TMP/same.toml"
{ cat "$RUN_TOML"; echo 'data_prefix = "searchbench-kit/runs"'; } >"$TMP/dprefix.toml"
refuse "refuses data_prefix, naming why" 64 "unknown key 'data_prefix'" -- "$TMP/dprefix.toml"

# Catches: a data bucket shared with another run, which this run's teardown
# would empty.
refuse "refuses a data_bucket that is not empty" 64 "data_bucket kit-test-data is not empty" \
  STUB_DATA_KEYS=1 -- "$RUN_TOML"

# Catches: a denied simulate answer ignored, or the delete right not checked.
refuse "refuses a role denied s3:DeleteObject on the data bucket" 65 "lacks s3:DeleteObject on arn:aws:s3:::kit-test-data/*" \
  STUB_DENY_ACTION=s3:DeleteObject -- "$RUN_TOML"
if ! grep -q 's3 cp' "$STUB_LOG"; then
  pass "a denied role uploads nothing"
else
  fail "denied role uploads" "$(grep 's3 cp' "$STUB_LOG")"
fi

# Catches: an unreadable instance profile treated as readable.
refuse "refuses an unreadable instance profile" 65 "cannot read instance profile kit-test-profile" \
  STUB_NO_PROFILE=1 -- "$RUN_TOML"

# Catches: a server flag that would split or expand on the box.
{ cat "$RUN_TOML"; echo 'server_extra_flags = ["--fetch-concurrency 64"]'; } >"$TMP/flag.toml"
refuse "refuses a server_extra_flags entry holding whitespace" 64 "server_extra_flags entry '--fetch-concurrency 64'" -- "$TMP/flag.toml"

# Catches: a compaction key outside its range or of another type reaching the box.
for bad in 'compact_bucket_concurrency = 0' 'compact_bucket_concurrency = "3"' \
  'compact_bucket_concurrency = 65' 'compact_cursor_budget_bytes = 0' \
  'compact_cursor_budget_bytes = 1099511627777'; do
  { cat "$RUN_TOML"; echo "$bad"; } >"$TMP/compact-bad.toml"
  refuse "refuses $bad" 64 "${bad%% =*} must be an integer" -- "$TMP/compact-bad.toml"
done

# Catches: a launch with no adapter to run.
code=0
SB_KIT_ADAPTER_DIR="$TMP/no-adapter" bash "$KIT_SRC/launch.sh" "$RUN_TOML" --dry-run >/dev/null 2>"$TMP/noad.err" || code=$?
if [ "$code" = 64 ] && grep -q 'no adapter directory' "$TMP/noad.err"; then
  pass "refuses a missing adapter directory"
else
  fail "missing adapter" "exit $code"
fi

# --- launch.sh for real (stubbed): teardown record before success --------------

# Catches: success claimed when run-instances failed, or a tagged instance left.
reset_stub
rm -rf "$SB_KIT_RUNS_DIR"
code=0
STUB_FAIL_RUN=1 STUB_TAGGED_ID=i-0ccccccccccccccc0 bash "$KIT_SRC/launch.sh" "$RUN_TOML" >"$TMP/fr.out" 2>"$TMP/fr.err" || code=$?
if [ "$code" = 1 ] && [ ! -s "$TMP/fr.out" ] && grep -q 'terminate-instances .*i-0ccccccccccccccc0' "$STUB_LOG" \
  && grep -q 'describe-instances .*Name=tag:ravel-searchbench-run,Values=searchbench-' "$STUB_LOG"; then
  pass "a failed run-instances exits 1, prints nothing on stdout, terminates any tagged instance"
else
  fail "failed run-instances" "exit $code; stdout: $(cat "$TMP/fr.out")"
fi
# Catches: no record on disk when the launch dies between run-instances and the
# record update.
if grep -q '"instance_id": ""' "$SB_KIT_RUNS_DIR"/searchbench-*/teardown.json 2>/dev/null; then
  pass "the local record exists before run-instances, with an empty instance id"
else
  fail "record before run-instances" "$(cat "$SB_KIT_RUNS_DIR"/searchbench-*/teardown.json 2>&1)"
fi

# Catches: success reported before the teardown record reaches in/.
reset_stub
code=0
STUB_FAIL_PUT_KEY=in/teardown.json bash "$KIT_SRC/launch.sh" "$RUN_TOML" >"$TMP/ft.out" 2>"$TMP/ft.err" || code=$?
if [ "$code" = 1 ] && [ ! -s "$TMP/ft.out" ] && grep -q 'terminate-instances .*i-0aaaaaaaaaaaaaaaa' "$STUB_LOG"; then
  pass "a failed teardown-record upload terminates the instance and claims nothing"
else
  fail "teardown upload failure" "exit $code; stdout: $(cat "$TMP/ft.out"); $(tail -n 2 "$TMP/ft.err")"
fi

# Catches: a record without the instance id, or only one of the two copies.
reset_stub
rm -rf "$SB_KIT_RUNS_DIR"
code=0
bash "$KIT_SRC/launch.sh" "$RUN_TOML" >"$TMP/ok.out" 2>"$TMP/ok.err" || code=$?
RUN_ID="$(sed -n 's/^run id: *//p' "$TMP/ok.out")"
rec="$SB_KIT_RUNS_DIR/$RUN_ID/teardown.json"
s3rec="$FAKE_S3/kit-test-bucket/searchbench-kit/runs/$RUN_ID/in/teardown.json"
if [ "$code" = 0 ] && [ -n "$RUN_ID" ] && grep -q '"instance_id": "i-0aaaaaaaaaaaaaaaa"' "$rec" 2>/dev/null \
  && cmp -s "$rec" "$s3rec" && grep -q '"data_bucket": "kit-test-data"' "$rec"; then
  pass "a launch writes the record with the instance id locally and to in/"
else
  fail "teardown record" "exit $code; $(cat "$rec" 2>&1)"
fi
inp="$FAKE_S3/kit-test-bucket/searchbench-kit/runs/$RUN_ID/in"
if [ -f "$inp/kit.tgz" ] && [ -f "$inp/kit.sha256" ] && [ -f "$inp/run.toml" ] && ! grep -q hits_reference "$inp/run.toml" \
  && ! grep -q 'terminate-instances' "$STUB_LOG"; then
  pass "a launch uploads kit.tgz, kit.sha256 and run.toml (no hits_reference) and terminates nothing"
else
  fail "launch upload" "$(cat "$STUB_LOG")"
fi

# --- teardown.sh -----------------------------------------------------------

# Catches: a delete without --yes, or a bucket deletion.
: >"$STUB_LOG"
code=0
bash "$KIT_SRC/teardown.sh" "$RUN_ID" >"$TMP/td.out" 2>&1 || code=$?
if [ "$code" = 0 ] && grep -q 's3://kit-test-data/  3 objects, 300 bytes' "$TMP/td.out" \
  && ! grep -qE 's3 rm|s3 rb|s3api delete|terminate-instances' "$STUB_LOG"; then
  pass "teardown without --yes prints count and bytes and deletes nothing"
else
  fail "teardown dry" "exit $code; $(cat "$STUB_LOG")"
fi
: >"$STUB_LOG"
code=0
bash "$KIT_SRC/teardown.sh" "$RUN_ID" --yes >"$TMP/tdy.out" 2>&1 || code=$?
if [ "$code" = 0 ] && grep -q '^aws s3 rm .*s3://kit-test-data/' "$STUB_LOG" \
  && grep -q 'terminate-instances .*i-0aaaaaaaaaaaaaaaa' "$STUB_LOG" \
  && [ "$(grep -nE 'terminate-instances|s3 rm' "$STUB_LOG" | head -n 1 | grep -c terminate-instances)" = 1 ] \
  && ! grep -qE 's3 rb|kit-test-bucket' "$STUB_LOG"; then
  pass "teardown --yes terminates the running instance, then empties data_bucket, and leaves the runs bucket"
else
  fail "teardown --yes" "exit $code; $(cat "$STUB_LOG")"
fi
: >"$STUB_LOG"
STUB_STATE=terminated bash "$KIT_SRC/teardown.sh" "$RUN_ID" --yes >/dev/null 2>&1
if ! grep -q 'terminate-instances' "$STUB_LOG"; then
  pass "teardown --yes leaves a terminated instance alone"
else
  fail "teardown terminated" "$(cat "$STUB_LOG")"
fi

# --- box/body_precheck.py ------------------------------------------------------
# It needs pyarrow. CI's kit leg makes a venv with it and names that python in
# SB_KIT_PYARROW_PYTHON; a host without it says so and skips these cases.
PA_PY="${SB_KIT_PYARROW_PYTHON:-}"
if [ -n "$PA_PY" ] && "$PA_PY" -c 'import pyarrow' 2>/dev/null; then
  "$PA_PY" -I -c '
import sys, pyarrow as pa, pyarrow.parquet as pq
d = sys.argv[1]
pq.write_table(pa.table({"Body": ["a" * 65536, "\u00e9" * 10, "x"]}), d + "/ok.parquet", row_group_size=2)
pq.write_table(pa.table({"Body": ["a" * 65537, "b", "\u00e9" * 32769]}), d + "/bad.parquet", row_group_size=1)
pq.write_table(pa.table({"Message": ["x"]}), d + "/nobody.parquet")
' "$TMP"
  code=0
  "$PA_PY" -I "$KIT_SRC/box/body_precheck.py" "$TMP/ok.json" "$TMP/ok.parquet" >/dev/null 2>&1 || code=$?
  if [ "$code" = 0 ] && [ "$(jq -c '[.rows, .over_cap, .max_bytes, .cap]' "$TMP/ok.json")" = '[3,0,65536,65536]' ] \
    && jq -e '.seconds >= 0' "$TMP/ok.json" >/dev/null; then
    pass "body pre-check passes a body of exactly 65,536 bytes and stamps rows, count, longest and seconds"
  else
    fail "body pre-check ok" "exit $code; $(cat "$TMP/ok.json" 2>&1)"
  fi
  code=0
  "$PA_PY" -I "$KIT_SRC/box/body_precheck.py" "$TMP/bad.json" "$TMP/bad.parquet" >/dev/null 2>&1 || code=$?
  if [ "$code" = 1 ] && [ "$(jq -c '[.rows, .over_cap, .max_bytes]' "$TMP/bad.json")" = '[3,2,65538]' ]; then
    pass "body pre-check fails on bodies over the cap in bytes, across row groups, and stamps the count and longest"
  else
    fail "body pre-check over cap" "exit $code; $(cat "$TMP/bad.json" 2>&1)"
  fi
  code=0
  "$PA_PY" -I "$KIT_SRC/box/body_precheck.py" "$TMP/nobody.json" "$TMP/nobody.parquet" >/dev/null 2>&1 || code=$?
  if [ "$code" = 2 ]; then
    pass "body pre-check refuses a file with no Body column"
  else
    fail "body pre-check no Body" "exit $code"
  fi
else
  printf 'skip body pre-check: no python with pyarrow (set SB_KIT_PYARROW_PYTHON)\n'
fi

# --- judge -----------------------------------------------------------------

cat >"$TMP/mkfix.py" <<'PY'
"""Synthetic fetched out/ for judge: 92 statements, 26 unsupported, 10
common-set timeouts (Q54-Q58 and Q60-Q64), 47 other common statements with
cold tries whose geomean is 1.5 s (median across rounds: one round of most
reads 9.0) and hot tries whose geomean is 1.4 s, nine joins at 0.001 s, three
rounds.

Eight of the 47 are the threshold-route statements of ADR-5173, Q68-Q75:
ORDER BY ts DESC LIMIT 100, each try inside the statement's rows of
prereg.toml. Their cold seconds multiply to 1.5 ** 8 and their hot seconds
to 1.4 ** 8, so the common-set geomeans are those of 47 statements at 1.5 and
1.4. Each of their lines reads 400000000 scan bytes (300000000 by 100 planned
units, 90 of them decoded, in 120 GETs; 100000000 by 30 unplanned objects),
reports units skipped before their fetch, and carries s3GetHttpRequests."""
import json, os, sys
out = sys.argv[1]
opts = dict(a.split("=", 1) for a in sys.argv[2:])
os.makedirs(out, exist_ok=True)
unsupported = {13, 22, 23, 24, 59} | set(range(33, 54))
timeouts = set() if opts.get("notimeouts") else set(range(54, 59)) | set(range(60, 65))
joins = set(range(84, 93))
# tag number: (cold seconds, hot seconds, store GET calls).
topk = {68: (0.75, 0.7, 150), 69: (3.0, 2.24, 300), 70: (2.4, 2.24, 300), 71: (1.5, 1.75, 300),
        72: (0.75, 0.7, 150), 73: (0.75, 0.7, 150), 74: (3.0, 2.8, 350), 75: (1.875, 1.75, 300)}
leak = opts.get("leak")
for r in (1, 2, 3):
    tags, result, log, stats = [], [], [], []
    for q in range(1, 93):
        tag = "Q%02d" % q
        if opts.get("drop") == tag and r == 2:
            continue
        if opts.get("dup") == tag and r == 1:
            tag = "Q%02d" % (q - 1)
        text = "UNSUPPORTED: no operator" if q in unsupported else "SELECT %d FROM logs" % q
        if opts.get("limit") in (tag, "all"):
            text += " limit 100"
        elif q in topk:
            # asc=TAG: the statement orders ascending.
            text += " ORDER BY ts %s LIMIT 100" % ("ASC" if opts.get("asc") == tag else "DESC")
        if opts.get("quoted") == tag:
            text += " WHERE body = 'LIMIT 5'"
        if opts.get("ordered") == tag:
            text += " ORDER BY ts DESC LIMIT 100"
        if q in unsupported:
            tries, rows = [None, None, None], "err"
        elif q in timeouts:
            tries, rows = [60, 60, 60], "timeout"
        elif q in joins:
            tries, rows = [0.001, 0.001, 0.001], "5"
        elif q in topk:
            cold, hot, _ = topk[q]
            tries, rows = [cold * {1: 1.0, 2: 1.02, 3: 0.98}[r], hot, hot + 0.05], "100"
            # coldwall=TAG coldwallval=S: TAG's cold try in round 2 takes S s.
            if opts.get("coldwall") == tag and r == 2:
                tries[0] = float(opts["coldwallval"])
        else:
            tries, rows = [{1: 1.5, 2: 9.0, 3: 1.4}[r], 1.4, 1.45], "7"
        tags.append({"id": tag, "task": "count", "filter": "term", "freq": "hi"})
        result.append(tries)
        log += ["===== Q%d (rows: %s) =====" % (q, rows), text, "----- result -----", rows, ""]
        if q not in unsupported and q not in timeouts and opts.get("nostats") != tag:
            for k in range(3):
                # The cold try also pays 200000 resolve bytes the catalog
                # cache serves on hot tries, and 300000 plan tail-section
                # bytes the read cache serves on hot tries: neither drop is
                # a leak. 300000 is more than 10% of the cold try, so a
                # check that counts tail-section bytes as data flags it.
                resolve = 200000 if k == 0 else 0
                tail = 300000 if k == 0 else int(300000 * float(opts.get("hottail", 0)))
                # hottailbytes=N: N tail-section bytes on each hot try.
                if k > 0 and "hottailbytes" in opts:
                    tail = int(opts["hottailbytes"])
                # tail2=N, tail3=N: N tail-section bytes on try 2 or try 3.
                if k > 0 and "tail%d" % (k + 1) in opts:
                    tail = int(opts["tail%d" % (k + 1)])
                # bigtail=TAG: 30000000 tail-section bytes on each hot try of
                # TAG, 100 times its cold try's.
                if k > 0 and opts.get("bigtail") == tag:
                    tail = 30000000
                if opts.get("coldtail0"):
                    tail = 0
                data = 400000000 if q in topk else 1000000
                # scanhalf=TAG: TAG's hot tries read half its cold try's scan
                # bytes, as a scan that skipped more units would.
                if opts.get("scanhalf") == tag and k > 0:
                    data //= 2
                # planS3GetWireBytes is the plan phase's whole wire bytes,
                # for a prereg that exempts the plan phase wholesale.
                plan = tail
                if leak == tag and k == 2:
                    # leaktail=N: the leaking try still reads N tail-section
                    # bytes, more than its data bytes fall short by.
                    tail = int(opts.get("leaktail", 0))
                    data, plan = 500000, tail
                if opts.get("wholeleak") == tag:
                    # Q81's shape: 800000 of the cold try's data bytes are a
                    # whole-object plan read, which a hot try served from a
                    # cache reads none of.
                    plan = tail + (800000 if k == 0 else 0)
                    if k > 0:
                        data, tail, plan = 200000, 0, 0
                gets = 10 if q in joins else topk[q][2] if q in topk else 2000
                line = {"tag": "Q%d" % q, "s3GetRequests": gets,
                        "s3GetWireBytes": data + resolve + tail, "resolveS3GetWireBytes": resolve,
                        "planTailSectionWireBytes": tail, "planS3GetWireBytes": plan,
                        "segmentsPruned": 0}
                if q in topk:
                    line.update({"rows": 100, "s3GetHttpRequests": gets, "scanS3GetWireBytes": data,
                                 "thresholdUnitWireBytes": data * 3 // 4, "thresholdUnitGetRequests": 120,
                                 "unplannedWireBytes": data // 4, "unplannedSegmentsOpened": 30,
                                 "thresholdUnitsFetched": 100, "thresholdUnitsDecoded": 90,
                                 "segmentsSkippedByThreshold": 50, "blocksSkippedBeforeFetch": 400,
                                 "planWholeObjectWireBytes": 0})
                # planwhole=TAG planwholecold=N planwholehot=N: N plan
                # whole-object bytes on TAG's cold try and on each hot try, on
                # top of the line's bytes.
                if opts.get("planwhole") == tag:
                    whole = int(opts["planwholecold"] if k == 0 else opts["planwholehot"])
                    line["s3GetWireBytes"] += whole
                    line["planWholeObjectWireBytes"] = whole
                if opts.get("notail") == tag:
                    line["s3GetWireBytes"] -= tail
                    del line["planTailSectionWireBytes"]
                # probetail=TAG|all: the probe phase's tail-section bytes,
                # probecold (default 400000) on the cold try and probehot
                # (default 0) on each hot try, on top of the line's bytes.
                # Every other line carries no probe tail key.
                if opts.get("probetail") in (tag, "all"):
                    probe = int(opts.get("probecold", 400000) if k == 0 else opts.get("probehot", 0))
                    line["s3GetWireBytes"] += probe
                    line["probeTailSectionWireBytes"] = probe
                # keyidx=TAG|all: the keyIndex phase's bytes, keycold
                # (default 400000) on the cold try and keyhot (default 0) on
                # each hot try, on top of the line's bytes. Every other line
                # carries no keyIndex key.
                if opts.get("keyidx") in (tag, "all"):
                    key = int(opts.get("keycold", 400000) if k == 0 else opts.get("keyhot", 0))
                    line["s3GetWireBytes"] += key
                    line["keyIndexS3GetWireBytes"] = key
                # probewhole=TAG: 400000 more cold-try bytes from a probe
                # whole-object read, which hot tries read none of.
                if opts.get("probewhole") == tag and k == 0:
                    line["s3GetWireBytes"] += 400000
                # httpgets=A,B,C: every line carries s3GetHttpRequests, the
                # cold try's A, B and C above its s3GetRequests in rounds 1, 2
                # and 3 and a hot try's equal to its s3GetRequests. nohttp=TAG leaves
                # the key off TAG's lines, in round nohttpround only when
                # that is given. Without httpgets no line carries the key.
                if "httpgets" in opts and not (opts.get("nohttp") == tag
                                               and int(opts.get("nohttpround", r)) == r):
                    extra = int(opts["httpgets"].split(",")[r - 1]) if k == 0 else 0
                    line["s3GetHttpRequests"] = line["s3GetRequests"] + extra
                # topkset=TAG topkvals=JSON: those keys on TAG's lines, on the
                # tries topktries lists (1-based, default every try).
                # topkdel=K1,K2 with topkset=TAG: those keys left off them.
                if opts.get("topkset") == tag and str(k + 1) in opts.get("topktries", "1,2,3").split(","):
                    line.update(json.loads(opts.get("topkvals", "{}")))
                    for key in filter(None, opts.get("topkdel", "").split(",")):
                        line.pop(key, None)
                # badtail=TAG badval=JSON, badresolve=TAG badval=JSON: that
                # key on TAG's cold try in round 1 holds the JSON value.
                if r == 1 and k == 0:
                    for opt, key in (("badtail", "planTailSectionWireBytes"),
                                     ("badprobetail", "probeTailSectionWireBytes"),
                                     ("badkeyidx", "keyIndexS3GetWireBytes"),
                                     ("badhttp", "s3GetHttpRequests"),
                                     ("badresolve", "resolveS3GetWireBytes")):
                        if opts.get(opt) == tag:
                            line[key] = json.loads(opts["badval"])
                stats.append(line)
    json.dump({"system": "Ravel", "dataset": "otel_logs_1b", "load_time": 6000,
               "data_size": 50000000000, "result": result, "query_tags": tags},
              open(os.path.join(out, "round-%d.json" % r), "w"))
    open(os.path.join(out, "round-%d.results.log" % r), "w").write("\n".join(log) + "\n")
    if opts.get("stray") and r == 1:
        stats.insert(0, {"tag": None, "s3GetRequests": 1, "s3GetWireBytes": 1,
                         "resolveS3GetWireBytes": 0})
    open(os.path.join(out, "round-%d.stats.jsonl" % r), "w").write(
        "".join(json.dumps(s) + "\n" for s in stats))
load = {"load_time": float(opts.get("load_time", 6000)), "data_size": 50000000000}
if opts.get("load_cpu", "9000") != "none":
    load["load_cpu"] = float(opts.get("load_cpu", 9000))
json.dump(load, open(os.path.join(out, "load.json"), "w"))
open(os.path.join(out, "rows.txt"), "w").write(opts.get("rows", "1000000000") + "\n")
PY

JUDGE_TOML="$TMP/judge.toml"
sed '/^hits_reference/d' "$RUN_TOML" >"$JUDGE_TOML"

# prereg.toml as an operator stamps it before a 1B run: the shipped file plus
# the tenant's largest row group, which the shape rule's unit-wire budget needs
# and the shipped file leaves unset. Every judge case reads this copy.
PREREG="$TMP/prereg.toml"
awk '{ print } /^\[shape\.otel_logs_1b\]$/ { print "largest_row_group_bytes = 4000000" }' \
  "$KIT_SRC/prereg.toml" >"$PREREG"
if [ "$(grep -c '^largest_row_group_bytes = 4000000$' "$PREREG")" = 1 ]; then
  pass "the stamped prereg.toml sets largest_row_group_bytes once, under [shape.otel_logs_1b]"
else
  fail "stamped prereg" "$(grep -n 'largest_row_group_bytes\|^\[shape' "$PREREG")"
fi

# judge_case NAME WANT_CODE WANT_LINE FIXTURE_ARGS...
judge_case() {
  local name="$1" want="$2" line="$3" dir="$TMP/fix-$RANDOM$RANDOM" code=0
  shift 3
  python3 "$TMP/mkfix.py" "$dir" "$@"
  python3 "$KIT_SRC/judge" --prereg "$PREREG" --run-toml "$JUDGE_TOML" --out "$dir" >"$TMP/judge.out" 2>&1 || code=$?
  if [ "$code" = "$want" ] && grep -qE -- "$line" "$TMP/judge.out"; then
    pass "$name"
  else
    fail "$name" "exit $code (want $want), no line /$line/; $(grep -E 'MISS|ERROR|DUPLICATE|judge:' "$TMP/judge.out" | tail -n 6)"
  fi
}

# Catches: a band, a count or a geomean computed wrongly on a clean run.
judge_case "judge passes an in-band 1b result set" 0 '^judge: every figure present once and inside its band$'
# Catches: a geomean over every answered statement (joins in, timeouts out:
# 0.4631 s) or one that drops timed-out statements (47 whose geomean is 1.5 s). Both
# fall below the band's 2 s; the correct figure, timeouts at 60 s over the 57
# common tags, is 2.8652.
judge_case "judge computes the common-set cold geomean as 2.8652" 0 '^PASS +cold_geomean_s +2\.8652 '
judge_case "judge computes hot over cold as 0.9447" 0 '^PASS +hot_over_cold +0\.9447 '
judge_case "judge fails a figure out of band, naming it" 1 '^MISS +load_time_s +20000\.0000 ' load_time=20000
judge_case "judge fails a missing common-set geomean, naming it" 1 '^MISSING cold_geomean_s' drop=Q05
judge_case "judge fails a statement that appears twice" 1 '^ERROR +round 1: Q05 appears 2 times' dup=Q06
judge_case "judge fails a round with 91 statements" 1 '^ERROR +round 2: 91 statements, prereg.toml expects 92' drop=Q05
judge_case "judge fails a stats line that matches no statement" 1 '^ERROR +round 1 stats line 1: its tag matches no statement' stray=1
judge_case "judge flags a hot-cache leak and fails its band" 1 '^LEAK +round [123] Q07 try 3: 500000 ' leak=Q07
judge_case "judge reports the leak count as a miss" 1 '^MISS +hot_cache_leaks +3 ' leak=Q07
# Catches: a leak check over the whole response's bytes. Every cold try here
# reads 200000 resolve bytes its hot tries do not, which that check flags.
judge_case "judge leaves resolve bytes out of the leak check" 0 '^PASS +hot_cache_leaks +0 '
# Catches: a leak check over a LIMIT with no ORDER BY, whose read set varies
# from try to try with no cache involved (1M run: 0.63x to 4.6x of cold).
judge_case "judge leaves a LIMIT without ORDER BY out of the leak check" 0 '^PASS +hot_cache_leaks +0 ' leak=Q07 limit=Q07
judge_case "judge reports the statements the leak check left out" 0 '^PASS +leak_unchecked +3 ' leak=Q07 limit=Q07
# Catches: an exclusion that widens past the 8 statements, leaving the leak
# check vacuous while hot_cache_leaks still reads 0.
judge_case "judge fails more statements left out of the leak check than its band" 1 '^MISS +leak_unchecked +168 ' limit=all
# Catches: a LIMIT inside a string literal read as the statement's own.
judge_case "judge ignores LIMIT inside a string literal" 1 '^MISS +hot_cache_leaks +3 ' leak=Q07 quoted=Q07
# Catches: every LIMIT left out, ordered or not. An ORDER BY fixes the rows,
# so a drop in bytes there is still a leak.
judge_case "judge still flags a leak on a LIMIT with ORDER BY" 1 '^MISS +hot_cache_leaks +3 ' leak=Q07 ordered=Q07
# ADR-5087 decision 4. Catches: a leak check that counts plan tail-section
# bytes as data. Every hot try here reads equal data bytes and no tail-section
# bytes, 300000 below its cold try's, which that check flags on every
# statement.
judge_case "judge passes a hot try with zero tail-section bytes and equal data bytes" 0 '^PASS +hot_cache_leaks +0 '
# Catches: the whole plan phase exempted (Q81's whole-object plan read is
# data), and a check that flags every statement's tail drop.
judge_case "judge flags a hot try whose whole-object and tail plan bytes both dropped" 1 '^MISS +hot_cache_leaks +6 ' wholeleak=Q07
judge_case "judge names the whole-object leak by its data bytes" 1 '^LEAK +round 1 Q07 try 2: 200000 data bytes .*cold try read 1000000 ' wholeleak=Q07
judge_case "judge reports hot over cold plan tail-section bytes as 0" 0 '^PASS +hot_tail_section_ratio_plan +0\.0000 +\[0, 0\.0500\]  ADR-5087 decision 4 as amended 2026-12-14 \(per-phase ratio, issue #5132\), predicted$'
# Catches: a run whose hot tries were not served their tails from a cache
# passing, which is what a figure judged against no band would do.
judge_case "judge fails hot tail-section bytes at 10% of cold" 1 '^MISS +hot_tail_section_ratio_plan +0\.1000 ' hottail=0.1
# Catches: a cold sum of 0 reported as a ratio of 0, which the band passes.
# Catches: tail-section bytes subtracted from the cold try only. The leaking
# try 3 reads 500000 data bytes plus 500000 tail-section bytes, so a check
# that leaves its tail bytes in sees 1000000 against the cold try's 1000000.
judge_case "judge subtracts a hot try's own tail-section bytes before the leak check" 1 '^LEAK +round 1 Q07 try 3: 500000 data bytes ' leak=Q07 leaktail=500000
judge_case "judge counts the leak whose hot try reads tail-section bytes" 1 '^MISS +hot_cache_leaks +3 ' leak=Q07 leaktail=500000
# Catches: the ratio taking the smaller hot try's tail-section bytes, or one
# fixed try's. Tries 2 and 3 read 30000 and 0 (then 0 and 30000); the larger,
# 10% of the cold try's 300000, fails the band either way round.
judge_case "judge takes the larger hot try's tail-section bytes when try 2 is larger" 1 '^MISS +hot_tail_section_ratio_plan +0\.1000 ' tail2=30000 tail3=0
judge_case "judge takes the larger hot try's tail-section bytes when try 3 is larger" 1 '^MISS +hot_tail_section_ratio_plan +0\.1000 ' tail2=0 tail3=30000
# Catches: the ratio summed over every statement. Q85 is outside the common
# set and reads 100 times its cold tail-section bytes on each hot try.
judge_case "judge sums the tail-section ratio over the common set only" 0 '^PASS +hot_tail_section_ratio_plan +0\.0000 ' bigtail=Q85
# Catches: a ratio rounded before the band check. 15000 of 300000 is exactly
# the band's 0.05; 15013 is 0.050043, which rounds to 0.0500 and must still
# fail.
judge_case "judge passes hot tail-section bytes at exactly 5% of cold" 0 '^PASS +hot_tail_section_ratio_plan +0\.0500 ' hottailbytes=15000
judge_case "judge fails hot tail-section bytes just above 5% of cold, though it prints 0.0500" 1 '^MISS +hot_tail_section_ratio_plan +0\.0500 ' hottailbytes=15013
judge_case "judge fails a 0 cold tail-section sum as not computable" 1 '^ERROR +hot_tail_section_ratio not computable' coldtail0=1
judge_case "judge reports the not-computable ratio as missing, not 0" 1 '^MISSING hot_tail_section_ratio' coldtail0=1
# Catches: a stats line with no tail-section key refused as unreadable, or
# left out of the leak check; it counts 0 tail-section bytes.
judge_case "judge leak-checks a stats line with no tail-section key as 0 tail bytes" 1 '^MISS +hot_cache_leaks +3 ' leak=Q07 notail=Q07
judge_case "judge reads a stats line with no tail-section key without an error" 0 '^PASS +hot_cache_leaks +0 ' notail=Q07
# Catches: a stats-line validation that checks resolveS3GetWireBytes but not
# planTailSectionWireBytes. A negative tail figure then inflates the line's
# data bytes, and a non-integer one is summed as a float or crashes the judge.
BADKEYS_LINE='^ERROR +round 1 stats line [0-9]+: s3GetRequests, s3GetWireBytes, resolveS3GetWireBytes, planTailSectionWireBytes, probeTailSectionWireBytes and keyIndexS3GetWireBytes must be non-negative integers$'
judge_case "judge refuses a stats line whose resolveS3GetWireBytes is negative" 1 "$BADKEYS_LINE" badresolve=Q07 badval=-1
judge_case "judge refuses a stats line whose planTailSectionWireBytes is negative" 1 "$BADKEYS_LINE" badtail=Q07 badval=-1
judge_case "judge refuses a stats line whose planTailSectionWireBytes is not an integer" 1 "$BADKEYS_LINE" badtail=Q07 'badval=1.5'
judge_case "judge refuses a stats line whose planTailSectionWireBytes is a string" 1 "$BADKEYS_LINE" badtail=Q07 'badval="300000"'
# Issue #5121. Catches: the same validation missing on probeTailSectionWireBytes.
judge_case "judge refuses a stats line whose probeTailSectionWireBytes is negative" 1 "$BADKEYS_LINE" badprobetail=Q07 badval=-1
judge_case "judge refuses a stats line whose probeTailSectionWireBytes is not an integer" 1 "$BADKEYS_LINE" badprobetail=Q07 'badval=1.5'
judge_case "judge refuses a stats line whose probeTailSectionWireBytes is a string" 1 "$BADKEYS_LINE" badprobetail=Q07 'badval="400000"'
# Catches: a probe tail figure larger than the line's bytes leaving negative
# data bytes. 3000000 exceeds Q07's cold try's 1500000 wire bytes.
judge_case "judge refuses probe tail-section bytes above the line's wire bytes" 1 '^ERROR +round 1 stats line [0-9]+: resolveS3GetWireBytes plus planTailSectionWireBytes plus probeTailSectionWireBytes plus keyIndexS3GetWireBytes exceeds s3GetWireBytes$' badprobetail=Q07 badval=3000000
# Catches: a leak check that counts probe tail-section bytes as data. Q07's
# cold try reads 400000 probe tail-section bytes its hot tries are served
# from the cache, 29% of its 1400000 data bytes under that check, so it flags
# all six hot tries. Every other line carries no probe tail key, so this run
# also passes only if a missing key reads 0.
judge_case "judge passes a hot try whose only drop is probe tail-section bytes" 0 '^PASS +hot_cache_leaks +0 ' probetail=Q07
# Catches: the whole probe phase exempted. Q07's cold try also reads 400000
# probe whole-object bytes, which are data, and its hot tries none.
judge_case "judge flags a hot try whose probe whole-object bytes dropped" 1 '^MISS +hot_cache_leaks +6 ' probetail=Q07 probewhole=Q07
# Issue #5132. Catches: a probe ratio left unjudged, or one diluted by the plan
# phase. Every common statement reads 300000 plan and 300000 probe
# tail-section bytes cold and 60000 probe bytes on each hot try: the probe
# phase's 60000 of 300000 fails, though the pooled 60000 of 600000 is reported.
judge_case "judge fails the probe tail-section ratio above 5%" 1 '^MISS +hot_tail_section_ratio_probe +0\.2000 +\[0, 0\.0500\] ' probetail=all probecold=300000 probehot=60000
judge_case "judge reports the pooled tail-section ratio and does not judge it" 1 '^REPORT +hot_tail_section_ratio +0\.1000 +\(no band' probetail=all probecold=300000 probehot=60000
# Catches: the tail-cache ratio judged pooled (the #5121 review). The plan
# phase's 300000 cold bytes are read again in full on every hot try, which the
# pooled 300000 of 6300000 (0.0476) passes beside a 6000000-byte probe phase
# the cache served.
judge_case "judge fails a plan phase the cache did not serve beside a larger probe phase it did" 1 '^MISS +hot_tail_section_ratio_plan +1\.0000 ' hottail=1 probetail=all probecold=6000000 probehot=0
judge_case "judge reports the diluted pooled ratio as 0.0476" 1 '^REPORT +hot_tail_section_ratio +0\.0476 ' hottail=1 probetail=all probecold=6000000 probehot=0
# Issue #5132. Catches: a leak check that counts keyIndex bytes as data. Q07's
# cold try reads 400000 keyIndex bytes its hot tries are served from the
# cache, 29% of its 1400000 data bytes under that check, so it flags all six
# hot tries. Every other line carries no keyIndex key, so this run also
# passes only if a missing key reads 0.
judge_case "judge passes a hot try whose only drop is keyIndex bytes" 0 '^PASS +hot_cache_leaks +0 ' keyidx=Q07
# Catches: the keyIndex exemption swallowing a real data drop beside it.
judge_case "judge still flags a data drop on a statement that reads keyIndex bytes" 1 '^MISS +hot_cache_leaks +3 ' keyidx=Q07 leak=Q07
judge_case "judge refuses a stats line whose keyIndexS3GetWireBytes is negative" 1 "$BADKEYS_LINE" badkeyidx=Q07 badval=-1
judge_case "judge refuses a stats line whose keyIndexS3GetWireBytes is not an integer" 1 "$BADKEYS_LINE" badkeyidx=Q07 'badval=1.5'
judge_case "judge refuses a stats line whose keyIndexS3GetWireBytes is a string" 1 "$BADKEYS_LINE" badkeyidx=Q07 'badval="400000"'
judge_case "judge refuses keyIndex bytes above the line's wire bytes" 1 '^ERROR +round 1 stats line [0-9]+: resolveS3GetWireBytes plus planTailSectionWireBytes plus probeTailSectionWireBytes plus keyIndexS3GetWireBytes exceeds s3GetWireBytes$' badkeyidx=Q07 badval=3000000
# Catches: a keyIndex phase whose hot tries were not served from the cache
# passing. 30000 of 300000 on every common statement.
judge_case "judge fails the keyIndex ratio above 5%" 1 '^MISS +hot_tail_section_ratio_keyindex +0\.1000 +\[0, 0\.0500\] ' keyidx=all keycold=300000 keyhot=30000
judge_case "judge passes the keyIndex ratio at 0 when the cache serves it" 0 '^PASS +hot_tail_section_ratio_keyindex +0\.0000 ' keyidx=all
# Catches: a phase with no cold bytes judged as 0 (a pass that proves nothing)
# or failed as missing. The default fixture writes no probe or keyIndex key.
judge_case "judge reports a probe phase with a 0 cold sum as not applicable" 0 '^N/A +hot_tail_section_ratio_probe +not applicable: the cold tries read 0 bytes in this phase'
judge_case "judge reports a keyIndex phase with a 0 cold sum as not applicable" 0 '^N/A +hot_tail_section_ratio_keyindex +not applicable: the cold tries read 0 bytes in this phase'
judge_case "judge reports a plan phase with a 0 cold sum as not applicable while keyIndex has bytes" 0 '^N/A +hot_tail_section_ratio_plan +not applicable' coldtail0=1 keyidx=all
judge_case "judge fails every phase at a 0 cold sum as not computable" 1 '^ERROR +hot_tail_section_ratio not computable: .* sum to 0 in every phase' coldtail0=1
# Catches: a phase whose cold tries read nothing but whose hot tries read tail
# bytes reported as not applicable, which would pass a cache that never served.
judge_case "judge fails a keyIndex phase with a 0 cold sum and hot bytes" 1 '^ERROR +hot_tail_section_ratio_keyindex not computable: the cold tries read 0 bytes in this phase over the common set but the hot tries read [0-9]+$' keyidx=all keycold=0 keyhot=30000
judge_case "judge reports the per-phase ratios missing when no phase is computable" 1 '^MISSING hot_tail_section_ratio_keyindex' coldtail0=1
# Catches: an answered common-set statement with no S3 figures left out of the
# GET sum silently, or timed-out statements (which write no stats line)
# counted as missing.
judge_case "judge counts timed-out statements apart from missing S3 figures" 0 '^REPORT +cold_s3_gets_timed_out +10 '
judge_case "judge fails an answered statement with no S3 figures" 1 '^MISS +cold_s3_gets_missing +1 ' nostats=Q07
# ADR-5171 decision 5: the HTTP GET total beside the GET total. The sum reads
# the cold line of each of the 47 common statements that did not time out, in
# each of 3 rounds: 141 lines. Their store GET calls sum to 80000: 39
# statements at 2000 and the eight threshold-route ones at 2000 together. With
# httpgets=33,3,9 a statement's cold lines carry 33, 3 and 9 more than its GET
# calls (2033, 2003 and 2009 for most) and its hot lines no more, so its median
# across the rounds is 9 above them and the total 80000 + 47 * 9 = 80423. The
# values are not evenly spaced, so the median is neither the mean nor the
# middle round's value.
# Catches: the GET total (80000), the per-statement mean (80000 + 47 * 15 =
# 80705), round 1 alone (81551), round 2 alone (80141) or the hot tries
# (80000) reported as the HTTP GET total.
judge_case "judge reports the cold HTTP GET total as 80423, with no band" 0 '^REPORT +cold_s3_http_gets_common +80423 +\(no band for otel_logs_1b\)$' httpgets=33,3,9
judge_case "judge leaves the cold GET total at 80000 beside the HTTP GET total" 0 '^PASS +cold_s3_gets_common +80000 ' httpgets=33,3,9
# Catches: a run from a server that does not report the figure printed as 0,
# or as the sum of the lines that do carry it. The default fixture writes
# s3GetHttpRequests on the lines of the eight threshold-route statements only:
# 24 of the 141 cold lines, whose sum is 6000.
judge_case "judge reports the HTTP GET total as missing when most lines carry no key" 0 '^REPORT +cold_s3_http_gets_common +missing +\(117 of the 141 cold stats lines the sum reads carry no s3GetHttpRequests; no band for otel_logs_1b\)$'
# Catches: a sum over the lines that carry the key, which reads 46 statements
# (78414) when Q07 carries none, and reads 80435 from Q07's other two rounds
# (median 2021) when only its round 2 line carries none.
judge_case "judge reports the HTTP GET total as missing when one statement carries no key" 0 '^REPORT +cold_s3_http_gets_common +missing +\(3 of the 141 cold stats lines the sum reads carry no s3GetHttpRequests; ' httpgets=33,3,9 nohttp=Q07
judge_case "judge reports the HTTP GET total as missing when one cold line carries no key" 0 '^REPORT +cold_s3_http_gets_common +missing +\(1 of the 141 cold stats lines the sum reads carry no s3GetHttpRequests; ' httpgets=33,3,9 nohttp=Q07 nohttpround=2
# Catches: a statement outside the sum deciding it. Q85 is outside the common
# set, so its lines are not read for either GET total.
judge_case "judge reads the HTTP GET total from the common set's cold lines only" 0 '^REPORT +cold_s3_http_gets_common +80423 ' httpgets=33,3,9 nohttp=Q85
# Catches: a present key that is not a count read as missing or summed.
BADHTTP_LINE='^ERROR +round 1 stats line [0-9]+: s3GetHttpRequests must be a non-negative integer when present$'
judge_case "judge refuses a stats line whose s3GetHttpRequests is negative" 1 "$BADHTTP_LINE" httpgets=33,3,9 badhttp=Q07 badval=-1
judge_case "judge refuses a stats line whose s3GetHttpRequests is not an integer" 1 "$BADHTTP_LINE" httpgets=33,3,9 badhttp=Q07 'badval=2000.5'
judge_case "judge refuses a stats line whose s3GetHttpRequests is a string" 1 "$BADHTTP_LINE" httpgets=33,3,9 badhttp=Q07 'badval="2007"'
judge_case "judge refuses a stats line whose s3GetHttpRequests is null" 1 "$BADHTTP_LINE" httpgets=33,3,9 badhttp=Q07 badval=null
# Catches: an adapter that writes 0 for a figure the server did not report.
# A statement's HTTP GET requests are its store calls plus the extra ones, so
# a figure below s3GetRequests (2000 here) is not a count of them.
judge_case "judge refuses a stats line whose s3GetHttpRequests is below its s3GetRequests" 1 '^ERROR +round 1 stats line [0-9]+: s3GetHttpRequests \(0\) is below s3GetRequests \(2000\)$' httpgets=33,3,9 badhttp=Q07 badval=0
# Catches: the two GET totals printed apart, where a reader compares the
# wrong pair.
python3 "$TMP/mkfix.py" "$TMP/httpfix" httpgets=33,3,9
code=0
python3 "$KIT_SRC/judge" --prereg "$PREREG" --run-toml "$JUDGE_TOML" --out "$TMP/httpfix" >"$TMP/http.out" 2>&1 || code=$?
if [ "$code" = 0 ] && [ "$(grep -A1 -E '^PASS +cold_s3_gets_common ' "$TMP/http.out" | tail -n 1 | awk '{print $2}')" = cold_s3_http_gets_common ]; then
  pass "judge prints the HTTP GET total on the line after the GET total"
else
  fail "http gets beside gets" "exit $code; $(grep -E 'cold_s3_' "$TMP/http.out")"
fi
# Catches: a banded HTTP GET total passing while missing. prereg.toml sets no
# band for it; a later pre-registration that adds one must not pass a run
# whose server did not report the figure.
{ cat "$PREREG"; printf '\n[band.otel_logs_1b.cold_s3_http_gets_common]\nmin = 80000\nmax = 90000\nsource = "test"\n'; } >"$TMP/httpband.toml"
python3 "$TMP/mkfix.py" "$TMP/nohttpfix"
code=0
python3 "$KIT_SRC/judge" --prereg "$TMP/httpband.toml" --run-toml "$JUDGE_TOML" --out "$TMP/nohttpfix" >"$TMP/httpband.out" 2>&1 || code=$?
if [ "$code" = 1 ] && grep -qE '^MISSING cold_s3_http_gets_common banded, and 117 of the 141 cold stats lines the sum reads carry no s3GetHttpRequests$' "$TMP/httpband.out"; then
  pass "judge fails a banded HTTP GET total that is missing"
else
  fail "banded http gets missing" "exit $code; $(grep -E 'cold_s3_http|judge:' "$TMP/httpband.out")"
fi
code=0
python3 "$KIT_SRC/judge" --prereg "$TMP/httpband.toml" --run-toml "$JUDGE_TOML" --out "$TMP/httpfix" >"$TMP/httpband.out" 2>&1 || code=$?
if [ "$code" = 0 ] && grep -qE '^PASS +cold_s3_http_gets_common +80423 +\[80000, 90000\]  test$' "$TMP/httpband.out"; then
  pass "judge passes a banded HTTP GET total inside its band"
else
  fail "banded http gets present" "exit $code; $(grep -E 'cold_s3_http|judge:' "$TMP/httpband.out")"
fi
# Catches: a prereg.toml that names no HTTP GET key judged as if it did.
sed '/^http_gets_key = /d' "$PREREG" >"$TMP/nohttpkey.toml"
code=0
python3 "$KIT_SRC/judge" --prereg "$TMP/nohttpkey.toml" --run-toml "$JUDGE_TOML" --out "$TMP/httpfix" >"$TMP/nohttpkey.out" 2>&1 || code=$?
if [ "$code" = 2 ] && grep -q '\[stats\] lacks http_gets_key' "$TMP/nohttpkey.out"; then
  pass "judge refuses a prereg.toml with no http_gets_key"
else
  fail "prereg without http_gets_key" "exit $code; $(cat "$TMP/nohttpkey.out")"
fi
judge_case "judge fails rows_loaded off the dataset's rows" 1 '^MISS +rows_loaded +999999999 ' rows=999999999
judge_case "judge fails a 1b run whose load record has no load CPU" 1 '^MISSING load_cpu_s' load_cpu=none
# Catches: a 1b load CPU at the 100M figure (527.6 s) passing, which is what a
# count that missed the load's processes would read.
judge_case "judge fails a 1b load CPU at the 100M figure" 1 '^MISS +load_cpu_s +527\.6000 ' load_cpu=527.6

# Catches: a smoke dataset judged on 1b's bands.
sed 's/^dataset = .*/dataset = "otel_logs_1m"/' "$JUDGE_TOML" >"$TMP/smoke.toml"
python3 "$TMP/mkfix.py" "$TMP/smokefix" rows=1000000 notimeouts=1
code=0
python3 "$KIT_SRC/judge" --prereg "$PREREG" --run-toml "$TMP/smoke.toml" --out "$TMP/smokefix" >"$TMP/smoke.out" 2>&1 || code=$?
# The smoke toml defaults to one round; the fixture's round 1 is what it reads.
if [ "$code" = 0 ] && grep -q '^REPORT  cold_geomean_s' "$TMP/smoke.out" && grep -q '^PASS    rows_loaded' "$TMP/smoke.out" \
  && grep -q 'Every other figure is reported, not judged' "$TMP/smoke.out"; then
  pass "judge on otel_logs_1m judges rows, unsupported, errored, answered and timeouts and reports the rest"
else
  fail "smoke judge" "exit $code; $(tail -n 5 "$TMP/smoke.out")"
fi
# Catches: a smoke run whose statements time out judged green, which would let
# a broken configuration through to the 100m and 1b runs.
python3 "$TMP/mkfix.py" "$TMP/smoketo" rows=1000000
code=0
python3 "$KIT_SRC/judge" --prereg "$PREREG" --run-toml "$TMP/smoke.toml" --out "$TMP/smoketo" >"$TMP/smoketo.out" 2>&1 || code=$?
if [ "$code" = 1 ] && grep -qE '^MISS +answered.round1 +56 ' "$TMP/smoketo.out" \
  && grep -qE '^MISS +timeouts.round1 +10 ' "$TMP/smoketo.out"; then
  pass "judge on otel_logs_1m fails a run whose statements time out"
else
  fail "smoke timeouts" "exit $code; $(grep -E 'answered|timeouts' "$TMP/smoketo.out")"
fi
# Catches: a not-computable tail-section ratio failing only where a band
# judges it.
python3 "$TMP/mkfix.py" "$TMP/smoketail" rows=1000000 notimeouts=1 coldtail0=1
code=0
python3 "$KIT_SRC/judge" --prereg "$PREREG" --run-toml "$TMP/smoke.toml" --out "$TMP/smoketail" >"$TMP/smoketail.out" 2>&1 || code=$?
if [ "$code" = 1 ] && grep -qE '^ERROR +hot_tail_section_ratio not computable' "$TMP/smoketail.out"; then
  pass "judge on otel_logs_1m fails a not-computable tail-section ratio"
else
  fail "smoke tail ratio" "exit $code; $(grep -E 'tail|judge:' "$TMP/smoketail.out")"
fi
# Catches: hot_over_cold rounded before the band check. The fixture's figure
# is 0.94469906, printed as 0.9447; a band whose min is 0.9447 must fail it.
sed '/^\[band.otel_logs_1b.hot_over_cold\]/,/^min/s/^min = .*/min = 0.9447/' "$PREREG" >"$TMP/hoc.toml"
python3 "$TMP/mkfix.py" "$TMP/hocfix"
code=0
python3 "$KIT_SRC/judge" --prereg "$TMP/hoc.toml" --run-toml "$JUDGE_TOML" --out "$TMP/hocfix" >"$TMP/hoc.out" 2>&1 || code=$?
if [ "$code" = 1 ] && grep -qE '^MISS +hot_over_cold +0\.9447 +\[0\.9447, ' "$TMP/hoc.out"; then
  pass "judge fails hot over cold at 0.94469906 against a band min of 0.9447, though it prints 0.9447"
else
  fail "hot over cold unrounded" "exit $code; $(grep -E 'hot_over_cold|judge:' "$TMP/hoc.out")"
fi
# Catches: a per-phase tail-section ratio band looser than ADR-5087's 5%
# accepted.
python3 "$TMP/mkfix.py" "$TMP/loosefix"
for phase in plan probe keyindex; do
  sed "/^\\[band.otel_logs_1b.hot_tail_section_ratio_$phase\\]/,/^max/s/^max = .*/max = 0.1/" "$PREREG" >"$TMP/loose.toml"
  code=0
  python3 "$KIT_SRC/judge" --prereg "$TMP/loose.toml" --run-toml "$JUDGE_TOML" --out "$TMP/loosefix" >"$TMP/loose.out" 2>&1 || code=$?
  if [ "$code" = 2 ] && grep -q "hot_tail_section_ratio_$phase\\] max 0.1 exceeds \\[meta\\] tail_cache_ratio 0.05" "$TMP/loose.out"; then
    pass "judge refuses a hot_tail_section_ratio_$phase band above tail_cache_ratio"
  else
    fail "loose $phase tail band" "exit $code; $(cat "$TMP/loose.out")"
  fi
done
# Catches: the pooled ratio judged again, which a large served phase dilutes.
{ cat "$PREREG"; printf '\n[band.otel_logs_1b.hot_tail_section_ratio]\nmin = 0\nmax = 0.05\nsource = "test"\n'; } >"$TMP/pooled.toml"
code=0
python3 "$KIT_SRC/judge" --prereg "$TMP/pooled.toml" --run-toml "$JUDGE_TOML" --out "$TMP/loosefix" >"$TMP/pooled.out" 2>&1 || code=$?
if [ "$code" = 2 ] && grep -q 'hot_tail_section_ratio\]: the pooled ratio is reported, not judged' "$TMP/pooled.out"; then
  pass "judge refuses a band for the pooled hot_tail_section_ratio"
else
  fail "pooled tail band" "exit $code; $(cat "$TMP/pooled.out")"
fi

# --- judge: the threshold route (ADR-5173 T5) ----------------------------------
# Q70 is one of the eight threshold-route statements. Its default lines read
# 400000000 scan bytes on every try and report 50 segments and 400 blocks
# skipped before their fetch.

NOSKIP='topkvals={"segmentsSkippedByThreshold":0,"blocksSkippedBeforeFetch":0}'
SEGONLY='topkvals={"segmentsSkippedByThreshold":3,"blocksSkippedBeforeFetch":0}'
EXEMPT_LEAK='\(S3 wire bytes less resolve, plan tail, probe tail and keyIndex bytes, and less the scan phase.s: a compared try skipped units before their fetch\)'
FULL_LEAK='\(S3 wire bytes less resolve, plan tail, probe tail and keyIndex bytes\)'

# Acceptance (a), ADR-5087 decision 4, threshold-scan text. A hot try at half
# its cold try's scan bytes is a LEAK when no compared try reports a skipped
# unit. Catches: an exemption keyed on the statement's text (Q70 is ORDER BY
# ts DESC LIMIT 100 on every line here), which flags nothing.
judge_case "judge flags half the scan bytes as a leak when no try reports a skipped unit" 1 "^LEAK +round 1 Q70 try 2: 200000000 data bytes $FULL_LEAK, cold try read 400000000 " scanhalf=Q70 topkset=Q70 "$NOSKIP"
judge_case "judge counts both hot tries of the three rounds as leaks then" 1 '^MISS +hot_cache_leaks +6 ' scanhalf=Q70 topkset=Q70 "$NOSKIP"
judge_case "judge does not count a statement that reports no skipped unit as scan-exempt" 1 '^PASS +leak_scan_exempt +21 ' scanhalf=Q70 topkset=Q70 "$NOSKIP"
# The same hot tries are exempt when a try reports blocksSkippedBeforeFetch
# above 0. Catches: no exemption at all (6 leaks).
judge_case "judge leaves the scan bytes out when a try reports blocks skipped before their fetch" 0 '^PASS +hot_cache_leaks +0 ' scanhalf=Q70
judge_case "judge counts that statement in leak_scan_exempt" 0 '^PASS +leak_scan_exempt +24 ' scanhalf=Q70
# And when a try skipped only unplanned whole objects: segmentsSkippedByThreshold
# above 0 with blocksSkippedBeforeFetch at 0. Catches: an exemption keyed on
# blocksSkippedBeforeFetch alone (6 leaks, 21 exempt).
judge_case "judge leaves the scan bytes out when a try skipped only unplanned whole objects" 0 '^PASS +hot_cache_leaks +0 ' scanhalf=Q70 topkset=Q70 "$SEGONLY"
judge_case "judge counts a statement that skipped only unplanned whole objects in leak_scan_exempt" 0 '^PASS +leak_scan_exempt +24 ' scanhalf=Q70 topkset=Q70 "$SEGONLY"
# A hot try at half its cold try's plan whole-object bytes is a LEAK in every
# case: Q70's cold try reads 400000000 of them and its hot tries 200000000.
# Catches: an exemption that drops the whole statement, or the whole plan
# phase, once a try reports a skipped unit.
PLANHALF=(planwhole=Q70 planwholecold=400000000 planwholehot=200000000)
judge_case "judge flags half the plan whole-object bytes with no skipped unit" 1 "^LEAK +round 1 Q70 try 2: 600000000 data bytes $FULL_LEAK, cold try read 800000000 " "${PLANHALF[@]}" topkset=Q70 "$NOSKIP"
judge_case "judge flags half the plan whole-object bytes with blocks skipped before their fetch" 1 "^LEAK +round 1 Q70 try 2: 200000000 data bytes $EXEMPT_LEAK, cold try read 400000000 " "${PLANHALF[@]}"
judge_case "judge counts those leaks with blocks skipped before their fetch" 1 '^MISS +hot_cache_leaks +6 ' "${PLANHALF[@]}"
judge_case "judge flags half the plan whole-object bytes with only unplanned objects skipped" 1 "^LEAK +round 1 Q70 try 3: 200000000 data bytes $EXEMPT_LEAK, cold try read 400000000 " "${PLANHALF[@]}" topkset=Q70 "$SEGONLY"
judge_case "judge counts those leaks with only unplanned objects skipped" 1 '^MISS +hot_cache_leaks +6 ' "${PLANHALF[@]}" topkset=Q70 "$SEGONLY"
# The exemption is per pair of compared tries. Tries 1 and 2 report no skipped
# unit and try 3 does: try 2 against the cold try gets the full check and
# leaks, try 3 against it is exempt. Catches: a statement exempted whole once
# any of its tries reports a skip (0 leaks), and one keyed on the cold try
# alone (6 leaks).
judge_case "judge exempts only the pair in which a try reports a skipped unit" 1 '^MISS +hot_cache_leaks +3 ' scanhalf=Q70 topkset=Q70 "$NOSKIP" topktries=1,2
judge_case "judge still counts that statement once in leak_scan_exempt" 1 '^PASS +leak_scan_exempt +24 ' scanhalf=Q70 topkset=Q70 "$NOSKIP" topktries=1,2
# Catches: an exemption keyed on the hot try alone. Only the cold try reports.
judge_case "judge exempts both pairs when only the cold try reports a skipped unit" 0 '^PASS +hot_cache_leaks +0 ' scanhalf=Q70 topkset=Q70 "$NOSKIP" topktries=2,3
# Catches: a missing scan figure read as 0, which leaves nothing out and flags
# a leak, or leaves it out of one try only.
judge_case "judge fails an exempt statement whose lines carry no scan bytes" 1 '^ERROR +round 1 Q70 try 2: a compared try skipped units before their fetch, but one of the two stats lines has no scanS3GetWireBytes at or above its probeTailSectionWireBytes: ' scanhalf=Q70 topkset=Q70 topkdel=scanS3GetWireBytes
# The probe phase's tail-section bytes sit inside the scan entry's bytes and
# are already exempt. Q70 reads 400000 of them on every try, inside 400400000
# scan bytes. Catches: the scan entry's bytes taken off whole on top of the
# probe tail bytes, which leaves -400000 data bytes on each try and flags a
# leak. (The run fails on the probe tail ratio, which is not what is pinned.)
judge_case "judge takes the probe tail bytes inside the scan entry off once" 1 '^PASS +hot_cache_leaks +0 ' probetail=Q70 probehot=400000 topkset=Q70 'topkvals={"scanS3GetWireBytes":400400000}'
judge_case "judge refuses scan bytes above the line's wire bytes" 1 '^ERROR +round 1 stats line [0-9]+: scanS3GetWireBytes \(500000000\) exceeds s3GetWireBytes \(400500000\)$' topkset=Q70 'topkvals={"scanS3GetWireBytes":500000000}'
judge_case "judge refuses a threshold figure that is negative" 1 '^ERROR +round 1 stats line [0-9]+: thresholdUnitsFetched must be a non-negative integer when present$' topkset=Q70 'topkvals={"thresholdUnitsFetched":-1}'
judge_case "judge refuses a threshold figure that is null" 1 '^ERROR +round 1 stats line [0-9]+: blocksSkippedBeforeFetch must be a non-negative integer when present$' topkset=Q70 'topkvals={"blocksSkippedBeforeFetch":null}'

# Acceptance (b), ADR-5173 decision 6. A threshold-route line with no
# thresholdUnitsFetched fails the shape rule. Every other figure of the line
# agrees with no unit fetched (none decoded, no unit GET, no unit byte), so a
# reader that takes the missing key as 0 finds every budget met.
NOUNITS='topkvals={"thresholdUnitsDecoded":0,"thresholdUnitGetRequests":0,"thresholdUnitWireBytes":0,"unplannedWireBytes":400000000}'
judge_case "judge fails the shape rule on a line with no thresholdUnitsFetched" 1 '^SHAPE +round 1 Q70 try 1: its stats line carries no thresholdUnitsFetched; ' topkset=Q70 "$NOUNITS" topkdel=thresholdUnitsFetched
judge_case "judge counts each try with no thresholdUnitsFetched as a shape failure" 1 '^MISS +shape_failures +9 ' topkset=Q70 "$NOUNITS" topkdel=thresholdUnitsFetched
judge_case "judge passes the shape rule on the default lines" 0 '^PASS +shape_failures +0 '

# Acceptance (c). A line whose plan entry read whole-object bytes took the
# whole-object fallback: its try fails the rule and its statement is listed by
# name. Catches: a rule that does not read the plan entry.
judge_case "judge fails a try with plan whole-object bytes above 0" 1 '^SHAPE +round 1 Q70 try 1: plan planWholeObjectWireBytes 800000 is above 0: the statement took the whole-object fallback ' planwhole=Q70 planwholecold=800000 planwholehot=800000
judge_case "judge lists the statement that took the whole-object fallback by name" 1 '^SHAPE +whole-object fallback taken by: Q70 \(' planwhole=Q70 planwholecold=800000 planwholehot=800000
judge_case "judge counts the tries that took the whole-object fallback" 1 '^MISS +shape_failures +9 ' planwhole=Q70 planwholecold=800000 planwholehot=800000

# The other budgets, each at its edge. Q70 fetches 100 units; P is 32.
# Catches: a budget of P and not 2 x P, and an off-by-one at the edge.
judge_case "judge passes 64 units fetched and not decoded" 0 '^PASS +shape_failures +0 ' topkset=Q70 'topkvals={"thresholdUnitsDecoded":36}'
judge_case "judge fails 65 units fetched and not decoded" 1 '^SHAPE +round 1 Q70 try 1: thresholdUnitsFetched less thresholdUnitsDecoded is 65, outside \[0, 2 x 32 partitions = 64\]' topkset=Q70 'topkvals={"thresholdUnitsDecoded":35}'
judge_case "judge fails more units decoded than fetched" 1 '^SHAPE +round 1 Q70 try 1: thresholdUnitsFetched less thresholdUnitsDecoded is -1, outside ' topkset=Q70 'topkvals={"thresholdUnitsDecoded":101}'
judge_case "judge passes 200 unit GETs for 100 units" 0 '^PASS +shape_failures +0 ' topkset=Q70 'topkvals={"thresholdUnitGetRequests":200}'
judge_case "judge fails 201 unit GETs for 100 units under ORDER BY ts DESC" 1 '^SHAPE +round 1 Q70 try 1: thresholdUnitGetRequests 201 is above 2 x thresholdUnitsFetched = 200 ' topkset=Q70 'topkvals={"thresholdUnitGetRequests":201}'
# The stamped copy's largest row group is 4000000 bytes.
judge_case "judge passes unit wire bytes at units fetched x the largest row group" 0 '^PASS +shape_failures +0 ' topkset=Q70 'topkvals={"thresholdUnitWireBytes":400000000}'
judge_case "judge fails unit wire bytes above units fetched x the largest row group" 1 '^SHAPE +round 1 Q70 try 1: thresholdUnitWireBytes 400000001 is above thresholdUnitsFetched x the largest row group = 100 x 4000000 = 400000000 ' topkset=Q70 'topkvals={"thresholdUnitWireBytes":400000001}'
# Catches: an ascending statement failed on the descending budgets. Its unit
# is a run of several row groups, so it is listed.
judge_case "judge lists an ORDER BY ts ASC try above the descending GET budget" 0 '^LISTED +round 1 Q70 try 1: ORDER BY ts ASC, .*thresholdUnitGetRequests 201 is above ' asc=Q70 topkset=Q70 'topkvals={"thresholdUnitGetRequests":201}'
judge_case "judge counts the listed tries and fails none of them" 0 '^REPORT +shape_listed +9 ' asc=Q70 topkset=Q70 'topkvals={"thresholdUnitGetRequests":201}'
judge_case "judge still fails an ORDER BY ts ASC try with too many units not decoded" 1 '^MISS +shape_failures +9 ' asc=Q70 topkset=Q70 'topkvals={"thresholdUnitsDecoded":35}'
# Catches: a statement prereg.toml names that the rule silently skips.
judge_case "judge fails a threshold-route statement whose text is not ORDER BY ts LIMIT" 1 '^SHAPE +round 1 Q70: prereg.toml puts it on the threshold route, but its text is not ORDER BY ts \.\.\. LIMIT k$' limit=Q70
judge_case "judge fails a threshold-route try with no stats line" 1 '^SHAPE +round 1 Q70 try 1: no stats line \(0 for 3 tries, statement answered\)$' nostats=Q70
if grep -qE '^N/A +shape_failures +not applicable: prereg.toml names no threshold-route statements for this dataset$' "$TMP/smoke.out" \
  && ! grep -qE '^(PASS|MISS|ASSUMED|MISSING) +Q[0-9]+\.' "$TMP/smoke.out"; then
  pass "judge on otel_logs_1m reports the shape rule as not applicable and prints no per-statement row"
else
  fail "smoke shape" "$(grep -E 'shape|Q[0-9]+\.' "$TMP/smoke.out" | head -n 5)"
fi
# Catches: a banded shape figure that the run cannot compute reported as N/A,
# which the band-check loop then skips: a 1B run judged with prereg.toml's
# shape table (and the band rows that need it) removed must fail on it, not pass.
python3 - "$PREREG" "$TMP/noshape.toml" <<'PY'
import re, sys
src = open(sys.argv[1]).read()
out = re.sub(r"(?ms)^\[(shape|topk)\.otel_logs_1b(\.[^]]*)?\]\n.*?(?=^\[|\Z)", "", src)
assert out != src, "no [shape.otel_logs_1b] table to remove"
open(sys.argv[2], "w").write(out)
PY
noshape_dir="$TMP/fix-noshape"; code=0
python3 "$TMP/mkfix.py" "$noshape_dir"
python3 "$KIT_SRC/judge" --prereg "$TMP/noshape.toml" --run-toml "$JUDGE_TOML" --out "$noshape_dir" >"$TMP/noshape.out" 2>&1 || code=$?
if [ "$code" = 1 ] && grep -qE '^MISSING +shape_failures +banded, and not computed' "$TMP/noshape.out"; then
  pass "judge fails a banded shape figure that the run cannot compute"
else
  fail "banded shape N/A" "exit $code (want 1); $(grep -E 'shape|judge:' "$TMP/noshape.out" | head -n 4)"
fi
# Catches: the shipped prereg.toml, which leaves the tenant's largest row group
# unset, passing a 1B run with the unit-wire budget never evaluated. 8
# statements, 3 tries, 3 rounds.
python3 "$TMP/mkfix.py" "$TMP/unstampedfix"
code=0
python3 "$KIT_SRC/judge" --prereg "$KIT_SRC/prereg.toml" --run-toml "$JUDGE_TOML" --out "$TMP/unstampedfix" >"$TMP/unstamped.out" 2>&1 || code=$?
if [ "$code" = 1 ] && grep -qE '^ERROR +shape rule: .* sets no largest_row_group_bytes, so the unit-wire budget of 72 descending threshold-route tries was not evaluated; ' "$TMP/unstamped.out" \
  && [ "$(grep -cE '^(ERROR|MISS|MISSING|DUPLICATE)' "$TMP/unstamped.out")" = 1 ]; then
  pass "judge fails a 1B run against the shipped prereg.toml until largest_row_group_bytes is stamped, and on nothing else"
else
  fail "unstamped prereg" "exit $code; $(grep -E '^(ERROR|MISS|MISSING|DUPLICATE)|judge:' "$TMP/unstamped.out" | head -n 5)"
fi

# The band tables of ADR-5173, one row per statement, try kind and figure.
judge_case "judge prints the cold units-fetched row of Q69 with its band" 0 '^PASS +Q69\.cold\.units_fetched +100 +\[0, 368\]  predicted, ADR-5173 cold table: 304 \+ 64 units; '
judge_case "judge passes Q69 at 368 units fetched cold" 0 '^PASS +Q69\.cold\.units_fetched +368 ' topkset=Q69 'topkvals={"thresholdUnitsFetched":368,"thresholdUnitsDecoded":360}'
judge_case "judge fails Q69 at 369 units fetched cold" 1 '^MISS +Q69\.cold\.units_fetched +369 +\[0, 368\] ' topkset=Q69 'topkvals={"thresholdUnitsFetched":369,"thresholdUnitsDecoded":360}'
# Catches: a cold try that did not start from an empty cache passing. Q69's
# cold wire band starts at the plan read, 370000000 bytes.
judge_case "judge fails a cold try whose wire bytes are under the plan read" 1 '^MISS +Q69\.cold\.wire_bytes +300500000 +\[370000000, 3650000000\] ' topkset=Q69 topktries=1 'topkvals={"s3GetWireBytes":300500000,"scanS3GetWireBytes":300000000,"thresholdUnitWireBytes":200000000}'
# Catches: a hot row that reads one later try only, and a cold row that reads
# a later try. Only try 3 carries 1115 HTTP GET requests.
judge_case "judge reads a hot row on every later try" 1 '^MISS +Q69\.hot\.http_gets +300\.\.1115 +\[0, 1114\] ' topkset=Q69 topktries=3 'topkvals={"s3GetHttpRequests":1115}'
judge_case "judge reads a cold row on the first try only" 1 '^PASS +Q69\.cold\.http_gets +300 +\[289, 1346\] ' topkset=Q69 topktries=3 'topkvals={"s3GetHttpRequests":1115}'
# Catches: the wall row judged on the median across rounds, which hides one
# slow round. Q72's round 2 cold try takes 0.95 s against a band of 0.94.
judge_case "judge fails a cold wall above its band in one round" 1 '^MISS +Q72\.cold\.wall_s +0\.7350\.\.0\.9500 +\[0, 0\.9400\] ' coldwall=Q72 coldwallval=0.95
judge_case "judge fails a try that returned 99 rows" 1 '^MISS +Q71\.every_try\.rows +99\.\.100 +\[100, 100\] ' topkset=Q71 topktries=2 'topkvals={"rows":99}'
# Q74's row is an assumption: reported with where it stands, never failed,
# and neither is the all row that sums it. Catches: Q74's row judged as a
# band, and its row left out of the printout.
Q74_OVER='topkvals={"thresholdUnitsFetched":3000,"thresholdUnitsDecoded":2990}'
judge_case "judge reports Q74 outside its assumed units and does not fail the run" 0 '^ASSUMED Q74\.cold\.units_fetched +3000 +\[0, 505\]  OUTSIDE; an assumption, not a band ' topkset=Q74 "$Q74_OVER"
judge_case "judge reports the all row that sums Q74 and does not fail on it" 0 '^ASSUMED all\.cold\.units_fetched +3700 +\[0, 2290\]  OUTSIDE; an assumption, not a band \(it sums the assumed row of Q74\)' topkset=Q74 "$Q74_OVER"
judge_case "judge ends such a run with every figure inside its band" 0 '^judge: every figure present once and inside its band$' topkset=Q74 "$Q74_OVER"
# Catches: the assumption excusing Q74 from the figures that can fail for it.
judge_case "judge fails Q74 on more unplanned objects opened than the tenant holds" 1 '^MISS +Q74\.every_try\.unplanned_segments_opened +108 +\[0, 107\] ' topkset=Q74 'topkvals={"unplannedSegmentsOpened":108}'
judge_case "judge fails an assumed row whose figure is missing" 1 '^MISSING Q74\.cold\.wire_less_unplanned_bytes +expected on 3 tries, not present on 3 ' topkset=Q74 topkdel=unplannedWireBytes
judge_case "judge fails the rows of a threshold statement with no stats line" 1 '^MISSING Q70\.hot\.units_fetched +expected on 6 tries, not present on 6 ' nostats=Q70
judge_case "judge still reads the wall time of a threshold statement with no stats line" 1 '^PASS +Q70\.hot\.wall_s +2\.2400 ' nostats=Q70
# Once Q74's row is replaced by a band, it and the all row are judged.
sed '/^assumption = /d' "$PREREG" >"$TMP/q74band.toml"
python3 "$TMP/mkfix.py" "$TMP/q74fix" topkset=Q74 "$Q74_OVER"
code=0
python3 "$KIT_SRC/judge" --prereg "$TMP/q74band.toml" --run-toml "$JUDGE_TOML" --out "$TMP/q74fix" >"$TMP/q74band.out" 2>&1 || code=$?
if [ "$code" = 1 ] && grep -qE '^MISS +Q74\.cold\.units_fetched +3000 +\[0, 505\] ' "$TMP/q74band.out" \
  && grep -qE '^MISS +all\.cold\.units_fetched +3700 +\[0, 2290\] ' "$TMP/q74band.out" \
  && ! grep -q '^ASSUMED' "$TMP/q74band.out"; then
  pass "judge fails Q74's row and the all row once prereg.toml carries no assumption"
else
  fail "q74 as a band" "exit $code; $(grep -E 'Q74\.cold\.units|all\.cold\.units|judge:' "$TMP/q74band.out")"
fi
# Catches: a table judge would never read accepted in silence.
prereg_refused() { # NAME WANT_TEXT SED_EXPR APPENDED_TOML
  local code=0
  { sed "$3" "$PREREG"; printf '%b' "$4"; } >"$TMP/refused.toml"
  if cmp -s "$PREREG" "$TMP/refused.toml"; then
    fail "judge refuses $1" "the edit left prereg.toml as it was"
    return
  fi
  python3 "$KIT_SRC/judge" --prereg "$TMP/refused.toml" --run-toml "$JUDGE_TOML" --out "$TMP/q74fix" >"$TMP/refused.out" 2>&1 || code=$?
  if [ "$code" = 2 ] && grep -qF -- "$2" "$TMP/refused.out"; then
    pass "judge refuses $1"
  else
    fail "judge refuses $1" "exit $code; $(cat "$TMP/refused.out")"
  fi
}
prereg_refused "a topk row for a statement outside the shape table" "Q01 is not one of [shape.otel_logs_1b] statements" \
  '' '\n[topk.otel_logs_1b.cold.Q01]\nunits_fetched = [0, 1]\nsource = "test"\n'
prereg_refused "a topk row for a dataset with no shape table" "[topk.otel_logs_1m.cold.Q69] needs a [shape.otel_logs_1m] table" \
  '' '\n[topk.otel_logs_1m.cold.Q69]\nunits_fetched = [0, 1]\nsource = "test"\n'
prereg_refused "a topk row naming an unknown figure" "[topk.otel_logs_1b.cold.Q69] names unknown figure bogus" \
  's/^unit_wire_bytes = \[0, 1250000000\]$/bogus = [0, 1]/' ''
prereg_refused "a topk range whose min is above its max" "[topk.otel_logs_1b.cold.Q69] units_fetched must be [min, max] with min <= max" \
  's/^units_fetched = \[0, 368\]$/units_fetched = [368, 0]/' ''
prereg_refused "a shape table with no partition count" "[shape.otel_logs_1b] needs statements, partitions and a source" \
  '/^partitions = 32$/d' ''

# --- compare-rows (ADR-5173 decision 3) ----------------------------------------

CR="$TMP/cr"
mkdir -p "$CR"
cat >"$CR/queries.sql" <<'SQL'
-- Q70 task=recent (descending)
/* Q70 */ SELECT ts, body FROM logs WHERE has_word(body, 'order by') ORDER BY ts DESC LIMIT 3;
-- Q71 task=recent (ascending)
/* Q71 */ SELECT ts, body FROM logs ORDER BY ts LIMIT 3;
-- Q72 task=count
/* Q72 */ SELECT count(*) FROM logs;
-- Q73 task=recent (a further sort key)
/* Q73 */ SELECT ts, body FROM logs ORDER BY ts DESC, body LIMIT 3;
-- Q74 task=recent (an offset)
/* Q74 */ SELECT ts, body FROM logs ORDER BY ts DESC LIMIT 3 OFFSET 2;
SQL
cr_answer() { # TAG ROWS_JSON: one rows.jsonl line, as the adapter writes it
  printf '{"tag":"%s","call":1,"columns":["ts","body"],"rows":%s}\n' "$1" "$2"
}
cr_run() { # WANT_CODE WANT_LINE ARGS...: 0 when compare-rows exits and prints so
  local want="$1" line="$2" code=0
  shift 2
  python3 "$KIT_SRC/compare-rows" --queries "$CR/queries.sql" "$@" >"$CR/out.txt" 2>&1 || code=$?
  [ "$code" = "$want" ] && grep -qE -- "$line" "$CR/out.txt"
}
cr_case() { # NAME WANT_CODE WANT_LINE TAG FIRST_ROWS SECOND_ROWS
  cr_answer "$4" "$5" >"$CR/first.jsonl"
  cr_answer "$4" "$6" >"$CR/second.jsonl"
  if cr_run "$2" "$3" --statements "$4" "$CR/first.jsonl" "$CR/second.jsonl"; then
    pass "$1"
  else
    fail "$1" "want exit $2 and /$3/; $(cat "$CR/out.txt")"
  fi
}
CR_A='[[5,"a"],[4,"b"],[3,"c"]]'

# Acceptance (d). Two answers that differ only in which of two rows tying on
# ts at the cut they kept are the same. Catches: a byte-for-byte comparison.
cr_case "compare-rows passes two answers that kept different rows tying on ts at the cut" 0 \
  '^SAME Q70: 1 answer\(s\) of the first run and 1 of the second, 3 rows each, .*; 1 answer\(s\) hold other rows tying on ts at the cut' \
  Q70 "$CR_A" '[[5,"a"],[4,"b"],[3,"d"]]'
# Two answers that differ in a row whose ts is unique are not. Catches: a
# comparison of the ts values only.
cr_case "compare-rows fails two answers that differ in a row whose ts is unique" 1 \
  '^DIFF Q70: .*the rows at ts 4 differ, and that ts is not at a cut: the first answer holds \[4, "b"\] there and the second \[4, "x"\]' \
  Q70 "$CR_A" '[[5,"a"],[4,"x"],[3,"c"]]'
# Nor are two whose ts multisets differ. Catches: only the rows away from the
# cut compared, with the cut's ts taken from one answer.
cr_case "compare-rows fails two answers whose ts multisets differ at the cut" 1 \
  '^DIFF Q70: .*the ts multisets differ at 2 value\(s\); ts 2 is held 0 time\(s\) by the first answer and 1 by the second' \
  Q70 "$CR_A" '[[5,"a"],[4,"b"],[2,"c"]]'
# Catches: the set of ts values compared and not the multiset.
cr_case "compare-rows fails two answers holding the same ts values another number of times" 1 \
  '^DIFF Q70: .*the ts multisets differ at 2 value\(s\); ts 3 is held 2 time\(s\) by the first answer and 1 by the second' \
  Q70 '[[5,"a"],[3,"b"],[3,"c"]]' '[[5,"a"],[5,"z"],[3,"b"]]'
cr_case "compare-rows passes two equal answers and reports no tie" 0 \
  '^SAME Q70: .* 3 rows each, the same ts multiset and the same rows away from the cut$' Q70 "$CR_A" "$CR_A"
# Rows tying on a ts that is not at the cut lie wholly inside the answer: any
# order among themselves, the same rows. Catches: every tied ts left open.
cr_case "compare-rows passes rows tying inside the answer in another order" 0 \
  '^SAME Q70: .* the same rows away from the cut$' Q70 '[[5,"a"],[5,"b"],[3,"c"]]' '[[5,"b"],[5,"a"],[3,"c"]]'
cr_case "compare-rows fails rows tying inside the answer that differ" 1 \
  '^DIFF Q70: .*the rows at ts 5 differ, and that ts is not at a cut: the first answer holds 2 rows there' \
  Q70 '[[5,"a"],[5,"b"],[3,"c"]]' '[[5,"a"],[5,"z"],[3,"c"]]'
# Catches: the last ts of an answer shorter than its LIMIT taken as a cut.
# Such an answer holds every matching row, so nothing in it is left open.
cr_case "compare-rows fails a differing last row of an answer shorter than its LIMIT" 1 \
  '^DIFF Q70: .*the rows at ts 3 differ, and that ts is not at a cut' Q70 '[[5,"a"],[3,"c"]]' '[[5,"a"],[3,"d"]]'
# Catches: the cut taken at the smallest ts whatever the direction.
cr_case "compare-rows takes the cut of an ascending statement at its largest ts" 0 \
  '^SAME Q71: .*; 1 answer\(s\) hold other rows tying on ts at the cut' Q71 '[[3,"a"],[4,"b"],[5,"c"]]' '[[3,"a"],[4,"b"],[5,"d"]]'
cr_case "compare-rows fails an ascending statement that differs at its smallest ts" 1 \
  '^DIFF Q71: .*the rows at ts 3 differ, and that ts is not at a cut' Q71 '[[3,"a"],[4,"b"],[5,"c"]]' '[[3,"z"],[4,"b"],[5,"c"]]'
cr_case "compare-rows fails a descending statement that differs at its largest ts" 1 \
  '^DIFF Q70: .*the rows at ts 5 differ, and that ts is not at a cut' Q70 "$CR_A" '[[5,"z"],[4,"b"],[3,"c"]]'
# Under an OFFSET the first ts is a cut too.
cr_case "compare-rows leaves the first ts open under an OFFSET" 0 \
  '^SAME Q74: .*; 1 answer\(s\) hold other rows tying on ts at the cut' Q74 "$CR_A" '[[5,"z"],[4,"b"],[3,"c"]]'
cr_case "compare-rows fails the middle ts under an OFFSET" 1 \
  '^DIFF Q74: .*the rows at ts 4 differ' Q74 "$CR_A" '[[5,"a"],[4,"x"],[3,"c"]]'
# A further sort key decides among the rows tying on ts.
cr_case "compare-rows compares a statement with a further sort key row for row" 1 \
  '^DIFF Q73: .*the statement has a further sort key, so the rows must be equal in order; they differ from row 3$' \
  Q73 "$CR_A" '[[5,"a"],[4,"b"],[3,"d"]]'
cr_case "compare-rows fails an answer that is not in the statement's order" 1 \
  '^DIFF Q70: .*the second answer is not in ORDER BY ts DESC order at row 2$' Q70 "$CR_A" '[[4,"b"],[5,"a"],[3,"c"]]'
cr_case "compare-rows fails an answer longer than its LIMIT" 1 \
  '^DIFF Q70: .*the second answer holds 4 rows, more than its LIMIT 3$' Q70 "$CR_A" '[[5,"a"],[4,"b"],[3,"c"],[3,"d"]]'
# Catches: ts cells compared as text, where "10" sorts under "9".
cr_case "compare-rows fails a ts cell that is not an integer" 1 \
  '^DIFF Q70: .*a ts cell of the second answer is "5", not an integer$' Q70 "$CR_A" '[["5","a"],[4,"b"],[3,"c"]]'
cr_case "compare-rows fails a statement that is not ORDER BY ts LIMIT k" 1 \
  '^DIFF Q72: its text is not ORDER BY ts \.\.\. LIMIT k, ' Q72 '[[7]]' '[[7]]'

# Catches: a run with no answer for a statement read as agreeing with it.
cr_answer Q70 "$CR_A" >"$CR/first.jsonl"
cr_answer Q71 '[[3,"a"],[4,"b"],[5,"c"]]' >"$CR/second.jsonl"
if cr_run 1 '^DIFF Q70: the second run holds no answer for it$' --statements Q70 "$CR/first.jsonl" "$CR/second.jsonl"; then
  pass "compare-rows fails a statement one run holds no answer for"
else
  fail "compare-rows missing answer" "$(cat "$CR/out.txt")"
fi
# Catches: the last answer of a file taken as the run's one answer. The first
# run's own second answer differs from its first.
{ cr_answer Q70 "$CR_A"; cr_answer Q70 '[[5,"a"],[4,"x"],[3,"c"]]'; } >"$CR/first.jsonl"
cr_answer Q70 "$CR_A" >"$CR/second.jsonl"
if cr_run 1 "^DIFF Q70: the first run's first.jsonl line 2 differs from the first run's first.jsonl line 1: " \
  --statements Q70 "$CR/first.jsonl" "$CR/second.jsonl"; then
  pass "compare-rows compares the tries of one run with each other"
else
  fail "compare-rows tries of one run" "$(cat "$CR/out.txt")"
fi
if cr_run 1 '^DIFF Q70: .*the second run holds 1 answer\(s\), --answers expects 2' \
  --statements Q70 --answers 2 "$CR/first.jsonl" "$CR/second.jsonl"; then
  pass "compare-rows fails a run holding another number of answers than --answers"
else
  fail "compare-rows --answers" "$(cat "$CR/out.txt")"
fi
# A fetched out/ directory: every round-N.rows.jsonl, in round order. Round 10
# of the second run differs in a row whose ts is unique. Catches: only round 1
# read, and rounds read in name order (round 10 before round 2), which would
# name another line.
mkdir -p "$CR/out-a" "$CR/out-b"
for n in 1 2 10; do
  { cr_answer Q70 "$CR_A"; cr_answer Q71 '[[3,"a"],[4,"b"],[5,"c"]]'; } >"$CR/out-a/round-$n.rows.jsonl"
  cp "$CR/out-a/round-$n.rows.jsonl" "$CR/out-b/round-$n.rows.jsonl"
done
cr_answer Q71 '[[3,"a"],[4,"x"],[5,"c"]]' >>"$CR/out-b/round-10.rows.jsonl"
echo 'not an answer' >"$CR/out-a/round-1.stats.jsonl"
if cr_run 1 "^DIFF Q71: the second run's round-10.rows.jsonl line 3 differs from the first run's round-1.rows.jsonl line 2: " \
  --statements "Q70-Q71" "$CR/out-a" "$CR/out-b" \
  && grep -qE '^SAME Q70: 3 answer\(s\) of the first run and 3 of the second, ' "$CR/out.txt" \
  && grep -q '^compare-rows: 1 statement(s) differ$' "$CR/out.txt"; then
  pass "compare-rows reads every round of two out/ directories, in round order"
else
  fail "compare-rows out dirs" "$(cat "$CR/out.txt")"
fi
# Catches: a default that silently compares nothing, or every statement.
cp "$CR/out-a/round-10.rows.jsonl" "$CR/out-b/round-10.rows.jsonl"
if cr_run 1 '^compare-rows: no --statements; comparing the 4 statement\(s\) of queries.sql whose text is ORDER BY ts \.\.\. LIMIT k: Q70 Q71 Q73 Q74$' \
  "$CR/out-a" "$CR/out-b" \
  && grep -q '^DIFF Q73: the first run holds no answer for it; the second run holds no answer for it$' "$CR/out.txt" \
  && grep -q '^SAME Q71: ' "$CR/out.txt"; then
  pass "compare-rows without --statements compares every ts-ordered TopK statement and says which"
else
  fail "compare-rows default statements" "$(cat "$CR/out.txt")"
fi
if cr_run 0 '^compare-rows: every statement the same$' --statements "Q70 Q71" "$CR/out-a" "$CR/out-b"; then
  pass "compare-rows exits 0 when every statement is the same"
else
  fail "compare-rows all same" "$(cat "$CR/out.txt")"
fi
# The shipped queries file: the eight statements of the threshold route.
code=0
python3 "$KIT_SRC/compare-rows" "$CR/out-a" "$CR/out-b" >"$CR/out.txt" 2>&1 || code=$?
if [ "$code" = 1 ] && grep -q 'comparing the 8 statement(s) of queries.sql whose text is ORDER BY ts ... LIMIT k: Q68 Q69 Q70 Q71 Q72 Q73 Q74 Q75$' "$CR/out.txt"; then
  pass "compare-rows on the adapter's queries.sql compares Q68 to Q75 by default"
else
  fail "compare-rows shipped queries" "exit $code; $(head -n 3 "$CR/out.txt")"
fi
mkdir -p "$CR/empty"
echo '{"tag":"Q70","rows":[]}' >"$CR/bad.jsonl"
if cr_run 2 "holds no round-N.rows.jsonl" --statements Q70 "$CR/empty" "$CR/out-b" \
  && cr_run 2 "bad.jsonl line 1 is not an answer" --statements Q70 "$CR/bad.jsonl" "$CR/out-b" \
  && cr_run 2 "Q99 is not a statement of " --statements Q99 "$CR/out-a" "$CR/out-b" \
  && cr_run 2 "cannot read .*/absent.jsonl" --statements Q70 "$CR/absent.jsonl" "$CR/out-b" \
  && cr_run 64 "usage: " --statements Q70 "$CR/out-a"; then
  pass "compare-rows exits 2 on an input it cannot read and 64 on bad usage"
else
  fail "compare-rows refusals" "$(cat "$CR/out.txt")"
fi

# --- compare-all (ADR-5255 decision 11) ----------------------------------------

CA="$TMP/ca"
mkdir -p "$CA"
# gen.py DIR [PATCH_JSON]: a fetched out/ with two rounds of five statements,
# three tries each. PATCH_JSON is {"round": N, "tag": T, "entry": E}, or a list
# of them: E replaces T's entry in round N (every round for 0), and null drops
# T. An entry is {"text": ..., "columns": [...], "rows": [...]} with an
# optional "tries" (3 by default), a text starting UNSUPPORTED: (no rows), or
# {"text": ..., "logged": "err"} (no answer).
cat >"$CA/gen.py" <<'PY'
import json, os, sys
out = sys.argv[1]
patches = json.loads(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2] else []
if isinstance(patches, dict):
    patches = [patches]
COLS = ["ts", "service.name", "body"]
base = {
    "Q13": "UNSUPPORTED: proximity -- no word-distance predicate",
    "Q56": {"text": "/* Q56 */ SELECT severity_text, count(*) AS cnt FROM logs GROUP BY severity_text;",
            "columns": ["severity_text", "cnt"], "rows": [["INFO", 7], ["ERROR", 3], ["INFO", 7]]},
    "Q57": {"text": "/* Q57 */ SELECT \"scope.name\", count(*) AS cnt FROM logs GROUP BY \"scope.name\" "
                    "ORDER BY cnt DESC LIMIT 20;",
            "columns": ["scope.name", "cnt"], "rows": [["cart", 9], ["ad", 4], ["email", 4], ["quote", 1]]},
    "Q70": {"text": "/* Q70 */ SELECT ts, \"service.name\", body FROM logs ORDER BY ts DESC LIMIT 3;",
            "columns": COLS, "rows": [[50, "cart", "a"], [40, "ad", "b"], [30, "ad", "c"]]},
    "Q76": {"text": "/* Q76 */ SELECT ts, \"service.name\", body FROM logs LIMIT 2;",
            "columns": COLS, "rows": [[1, "cart", "x"], [2, "ad", "y"]]},
}
os.makedirs(out, exist_ok=True)
for r in (1, 2):
    stmts = dict(base)
    for patch in patches:
        if patch["round"] not in (r, 0):
            continue
        if patch["entry"] is None:
            stmts.pop(patch["tag"], None)
        else:
            stmts[patch["tag"]] = patch["entry"]
    log, rows = [], []
    for tag in sorted(stmts, key=lambda t: int(t[1:])):
        e = stmts[tag]
        text = e if isinstance(e, str) else e["text"]
        logged = "err" if isinstance(e, str) else e.get("logged", str(len(e.get("rows", []))))
        log += ["===== Q%d (rows: %s) =====" % (int(tag[1:]), logged), text, "----- result -----", logged, ""]
        if isinstance(e, dict) and "rows" in e:
            for call in range(e.get("tries", 3)):
                rows.append(json.dumps({"tag": tag, "call": call + 1, "columns": e["columns"], "rows": e["rows"]}))
    open(os.path.join(out, "round-%d.results.log" % r), "w").write("\n".join(log) + "\n")
    open(os.path.join(out, "round-%d.rows.jsonl" % r), "w").write("".join(x + "\n" for x in rows))
PY
ca_case() { # NAME WANT_CODE WANT_LINE PATCH_JSON: RUN_A the base run, RUN_B patched
  local code=0
  rm -rf "$CA/a" "$CA/b"
  python3 "$CA/gen.py" "$CA/a" && python3 "$CA/gen.py" "$CA/b" "$4" || { fail "$1" "fixture"; return; }
  python3 "$KIT_SRC/compare-all" "$CA/a" "$CA/b" >"$CA/out.txt" 2>&1 || code=$?
  if [ "$code" = "$2" ] && grep -qE -- "$3" "$CA/out.txt"; then
    pass "$1"
  else
    fail "$1" "want exit $2 and /$3/, got exit $code; $(cat "$CA/out.txt")"
  fi
}
ca_sed() { # SED_SCRIPT FILE...: edit each FILE in place, without GNU sed -i
  local script=$1 f
  shift
  for f in "$@"; do
    sed "$script" "$f" >"$f.sed" && mv "$f.sed" "$f" || return 1
  done
}
ca_patch() { # TAG ROWS_JSON: RUN_B's round 2 holds ROWS for TAG, same text and columns
  python3 - "$CA/gen.py" "$1" "$2" <<'PY'
import json, re, sys
src = open(sys.argv[1]).read()
base = eval(re.search(r"^base = (\{.*?^\})$", src, re.S | re.M).group(1), {"COLS": ["ts", "service.name", "body"]})
e = dict(base[sys.argv[2]])
e["rows"] = json.loads(sys.argv[3])
print(json.dumps({"round": 2, "tag": sys.argv[2], "entry": e}))
PY
}

# Off against off: two identical runs give no difference.
ca_case "compare-all passes two identical runs and exits 0" 0 \
  '^compare-all: 5 statement\(s\) compared, 5 identical, 0 tied, 0 open, 0 different$' ''
# Multiplicity counts in a statement without ORDER BY. Catches: rows compared
# as sets, where INFO twice and INFO once with ERROR twice are one set.
ca_case "compare-all fails a multiplicity difference in an unordered statement" 1 \
  '^DIFF Q56: RUN_B round-2\.rows\.jsonl line [0-9]+ against RUN_A round-1\.rows\.jsonl line [0-9]+: row \["INFO", 7\] is held 2 time\(s\) by the reference and 1 by this answer$' \
  "$(ca_patch Q56 '[["INFO", 7], ["ERROR", 3], ["ERROR", 3]]')"
ca_case "compare-all passes an unordered statement's rows in another order" 0 \
  '^compare-all: 5 statement\(s\) compared, 5 identical, 0 tied, 0 open, 0 different$' \
  "$(ca_patch Q56 '[["INFO", 7], ["INFO", 7], ["ERROR", 3]]')"
# Order counts in an ORDER BY statement. Catches: rows sorted before they are
# compared, which reads two orders of one multiset as the same.
ca_case "compare-all fails an order difference in an ordered statement" 1 \
  '^DIFF Q57: RUN_B .*: row 1: the reference holds 1 row\(s\) with ORDER BY key \[9\] there and this answer 2 with key \[4\]$' \
  "$(ca_patch Q57 '[["ad", 4], ["email", 4], ["cart", 9], ["quote", 1]]')"
# Rows tying on every ORDER BY key are a group in any order. Catches: an
# ordered comparison row for row.
ca_case "compare-all passes rows tying on every ORDER BY key in another order" 0 \
  '^compare-all: 5 statement\(s\) compared, 5 identical, 0 tied, 0 open, 0 different$' \
  "$(ca_patch Q57 '[["cart", 9], ["email", 4], ["ad", 4], ["quote", 1]]')"
# ... but a tie group with other rows, away from a LIMIT cut, differs.
ca_case "compare-all fails a tie group holding other rows away from a cut" 1 \
  '^DIFF Q57: .*rows 2 to 3 tie on ORDER BY key \[4\] and hold other rows' \
  "$(ca_patch Q57 '[["cart", 9], ["ad", 4], ["frontend", 4], ["quote", 1]]')"
# At a full LIMIT the last tie group may hold other rows (ADR-5173 decision
# 3): the statement gets its own TIED line, so it can be checked by hand, and
# its own count in the summary.
ca_case "compare-all leaves the rows tying at a full LIMIT's cut open" 0 \
  '^compare-all: 5 statement\(s\) compared, 4 identical, 1 tied, 0 open, 0 different$' \
  "$(ca_patch Q70 '[[50, "cart", "a"], [40, "ad", "b"], [30, "cart", "z"]]')"
if [ "$(grep -c '^TIED' "$CA/out.txt")" = 1 ] && [ "$(grep -c '^DIFF' "$CA/out.txt")" = 0 ] \
  && grep -qE '^TIED Q70: RUN_B round-2\.rows\.jsonl line [0-9]+ against RUN_A round-1\.rows\.jsonl line [0-9]+: rows 3 to 3 tie on ORDER BY key \[30\] and hold other rows: the reference holds \[30, "ad", "c"\] and this answer \[30, "cart", "z"\] at the LIMIT 3 cut \(ADR-5173 decision 3\)$' "$CA/out.txt"; then
  pass "compare-all names a statement whose last tie group differs on a TIED line"
else
  fail "compare-all TIED line" "$(cat "$CA/out.txt")"
fi
ca_case "compare-all fails a row that differs before the cut" 1 \
  '^DIFF Q70: .*rows 2 to 2 tie on ORDER BY key \[40\] and hold other rows' \
  "$(ca_patch Q70 '[[50, "cart", "a"], [40, "ad", "q"], [30, "ad", "c"]]')"
# Floats compare as compare-rows compares cells: no tolerance, 7 and 7.0 differ.
ca_case "compare-all fails a count of 7.0 against 7" 1 \
  '^DIFF Q56: .*row \["INFO", 7\] is held 2 time\(s\) by the reference and 0 by this answer$' \
  "$(ca_patch Q56 '[["INFO", 7.0], ["ERROR", 3], ["INFO", 7.0]]')"
# The refusal text must match exactly. Catches: a refusal read as an empty
# answer, which two refusals with different texts would both be.
ca_case "compare-all fails a changed refusal text" 1 \
  "^DIFF Q13: RUN_B round-2\.results\.log line [0-9]+ against RUN_A round-1\.results\.log line [0-9]+: the refusal text differs: 'UNSUPPORTED: proximity' against the reference's 'UNSUPPORTED: proximity -- no word-distance predicate'$" \
  '{"round": 2, "tag": "Q13", "entry": "UNSUPPORTED: proximity"}'
# Catches the same: a refusal on one side and an empty answer on the other.
ca_case "compare-all fails a refusal answered with no rows on the other side" 1 \
  "^DIFF Q13: the statement text differs: RUN_A refused it in every round, RUN_B 'SELECT 1 FROM logs WHERE false;'$" \
  '{"round": 2, "tag": "Q13", "entry": {"text": "SELECT 1 FROM logs WHERE false;", "columns": [], "rows": []}}'
ca_case "compare-all fails a statement missing from one run" 1 \
  '^DIFF Q57: absent from RUN_B$' '{"round": 0, "tag": "Q57", "entry": null}'
if [ "$(grep -c '^DIFF' "$CA/out.txt")" = 1 ] \
  && grep -q '^compare-all: 5 statement(s) compared, 4 identical, 0 tied, 0 open, 1 different$' "$CA/out.txt"; then
  pass "compare-all counts a missing statement once, in the summary"
else
  fail "compare-all missing statement summary" "$(cat "$CA/out.txt")"
fi
# Catches: a statement's presence taken from any round, so a round that
# lost it reads as complete.
ca_case "compare-all fails a statement missing from one round of a run" 1 \
  '^DIFF Q57: absent from RUN_B round-2\.results\.log$' '{"round": 2, "tag": "Q57", "entry": null}'
ca_case "compare-all fails a statement logged with no answer" 1 \
  '^DIFF Q70: RUN_B round-2\.results\.log line [0-9]+ against .*: rows: err and no answer in round-2\.rows\.jsonl$' \
  '{"round": 2, "tag": "Q70", "entry": {"text": "/* Q70 */ SELECT ts, \"service.name\", body FROM logs ORDER BY ts DESC LIMIT 3;", "logged": "err"}}'
ca_case "compare-all fails a statement whose text differs between the runs" 1 \
  "^DIFF Q76: .*its text differs from the run's first" \
  '{"round": 2, "tag": "Q76", "entry": {"text": "SELECT 1;", "columns": ["ts", "service.name", "body"], "rows": [[1, "cart", "x"], [2, "ad", "y"]]}}'
# Q76 is LIMIT 2 with no ORDER BY: two answers of exactly 2 rows each may hold
# other rows, which is OPEN, counted apart and exit 0.
ca_case "compare-all reports other rows under a full LIMIT with no ORDER BY as OPEN and exits 0" 0 \
  '^compare-all: 5 statement\(s\) compared, 4 identical, 0 tied, 1 open, 0 different$' \
  "$(ca_patch Q76 '[[1, "cart", "x"], [3, "ad", "w"]]')"
if [ "$(grep -c '^OPEN' "$CA/out.txt")" = 1 ] && [ "$(grep -c '^DIFF' "$CA/out.txt")" = 0 ] \
  && grep -qE '^OPEN Q76: RUN_B round-2\.rows\.jsonl line [0-9]+ against RUN_A round-1\.rows\.jsonl line [0-9]+: both answers hold LIMIT 2 rows and row .* \(a LIMIT with no ORDER BY: SQL leaves open which rows are returned\)$' "$CA/out.txt"; then
  pass "compare-all names an OPEN statement on its own line"
else
  fail "compare-all OPEN line" "$(cat "$CA/out.txt")"
fi
# A short answer on the same statement is a DIFF. Catches: an OPEN class that
# ignores row counts.
ca_case "compare-all fails a short answer under a LIMIT with no ORDER BY" 1 \
  '^DIFF Q76: RUN_B round-2\.rows\.jsonl line [0-9]+ against RUN_A round-1\.rows\.jsonl line [0-9]+: row \[2, "ad", "y"\] is held 1 time\(s\) by the reference and 0 by this answer$' \
  "$(ca_patch Q76 '[[1, "cart", "x"]]')"
# Answered against refused with the same statement text is a DIFF, on a LIMIT
# statement too, and never OPEN.
ca_case "compare-all fails a statement answered in one round and refused in another" 1 \
  "^DIFF Q76: RUN_B round-2\.results\.log line [0-9]+ against RUN_A round-1\.rows\.jsonl line [0-9]+: the reference answered \(2 rows\), this refused \('UNSUPPORTED: no scan'\)$" \
  '{"round": 2, "tag": "Q76", "entry": "UNSUPPORTED: no scan"}'
# Every round holds the same number of answers in both runs. Catches: a
# missing try going unnoticed because every answer present is the same.
ca_case "compare-all fails a missing try" 1 \
  '^DIFF Q56: round 2 holds 3 answer\(s\) in RUN_A and 2 in RUN_B$' \
  '{"round": 2, "tag": "Q56", "entry": {"text": "/* Q56 */ SELECT severity_text, count(*) AS cnt FROM logs GROUP BY severity_text;", "columns": ["severity_text", "cnt"], "rows": [["INFO", 7], ["ERROR", 3], ["INFO", 7]], "tries": 2}}'
# Catches: answers counted per statement across rounds, where 4 and 2 tries
# add up to the reference's 3 and 3.
ca_case "compare-all fails a try moved from one round to another" 1 \
  '^DIFF Q56: round 1 holds 3 answer\(s\) in RUN_A and 4 in RUN_B$' \
  '[{"round": 1, "tag": "Q56", "entry": {"text": "/* Q56 */ SELECT severity_text, count(*) AS cnt FROM logs GROUP BY severity_text;", "columns": ["severity_text", "cnt"], "rows": [["INFO", 7], ["ERROR", 3], ["INFO", 7]], "tries": 4}}, {"round": 2, "tag": "Q56", "entry": {"text": "/* Q56 */ SELECT severity_text, count(*) AS cnt FROM logs GROUP BY severity_text;", "columns": ["severity_text", "cnt"], "rows": [["INFO", 7], ["ERROR", 3], ["INFO", 7]], "tries": 2}}]'
# The two runs hold the same rounds. Catches: rounds compared only within a
# run, where a third round of RUN_B, or a round 3 in place of its round 2,
# leaves every statement present in every round of its own run.
rm -rf "$CA/a" "$CA/b"
python3 "$CA/gen.py" "$CA/a" && python3 "$CA/gen.py" "$CA/b"
cp "$CA/b/round-2.results.log" "$CA/b/round-3.results.log"
cp "$CA/b/round-2.rows.jsonl" "$CA/b/round-3.rows.jsonl"
code=0
python3 "$KIT_SRC/compare-all" "$CA/a" "$CA/b" >"$CA/out.txt" 2>&1 || code=$?
rm "$CA/b/round-2.results.log" "$CA/b/round-2.rows.jsonl"
code2=0
python3 "$KIT_SRC/compare-all" "$CA/a" "$CA/b" >"$CA/out2.txt" 2>&1 || code2=$?
if [ "$code" = 1 ] && grep -q '^DIFF Q56: RUN_A holds round(s) 1, 2 and RUN_B round(s) 1, 2, 3$' "$CA/out.txt" \
  && grep -q '^compare-all: 5 statement(s) compared, 0 identical, 0 tied, 0 open, 5 different$' "$CA/out.txt" \
  && [ "$code2" = 1 ] && grep -q '^DIFF Q56: RUN_A holds round(s) 1, 2 and RUN_B round(s) 1, 3$' "$CA/out2.txt"; then
  pass "compare-all fails two runs that hold different rounds"
else
  fail "compare-all round sets" "exits $code $code2; $(cat "$CA/out.txt" "$CA/out2.txt")"
fi
# An ORDER BY key that is not an output column leaves no tie to see, so rows
# compare in order. Catches: an unknown key read as no key, which would make
# every row one tie group.
rm -rf "$CA/a" "$CA/b"
ca_q57='/* Q57 */ SELECT \"scope.name\" FROM logs GROUP BY \"scope.name\" ORDER BY count(*) DESC;'
python3 "$CA/gen.py" "$CA/a" "{\"round\": 0, \"tag\": \"Q57\", \"entry\": {\"text\": \"$ca_q57\", \"columns\": [\"scope.name\"], \"rows\": [[\"cart\"], [\"ad\"]]}}"
python3 "$CA/gen.py" "$CA/b" "{\"round\": 0, \"tag\": \"Q57\", \"entry\": {\"text\": \"$ca_q57\", \"columns\": [\"scope.name\"], \"rows\": [[\"ad\"], [\"cart\"]]}}"
code=0
python3 "$KIT_SRC/compare-all" "$CA/a" "$CA/b" >"$CA/out.txt" 2>&1 || code=$?
if [ "$code" = 1 ] && grep -qF 'row 1 differs: the reference holds ["cart"] and this answer ["ad"] (ORDER BY count(*) names no output column, so rows compare in order)' "$CA/out.txt"; then
  pass "compare-all compares rows in order when an ORDER BY key is not an output column"
else
  fail "compare-all unknown ORDER BY key" "exit $code; $(cat "$CA/out.txt")"
fi
# Every try is compared, not only the first of a round. Catches: one answer
# per round read.
rm -rf "$CA/a" "$CA/b"
python3 "$CA/gen.py" "$CA/a" && python3 "$CA/gen.py" "$CA/b"
ca_sed '2s/\["ERROR", 3\]/["ERROR", 4]/' "$CA/b/round-2.rows.jsonl"
code=0
python3 "$KIT_SRC/compare-all" "$CA/a" "$CA/b" >"$CA/out.txt" 2>&1 || code=$?
if [ "$code" = 1 ] && grep -q '^DIFF Q56: RUN_B round-2\.rows\.jsonl line 2 against RUN_A round-1\.rows\.jsonl line 1: ' "$CA/out.txt"; then
  pass "compare-all compares every try of a round"
else
  fail "compare-all every try" "exit $code; $(cat "$CA/out.txt")"
fi
# Cells compare as parsed JSON values written again: 0.5 and 0.50 are one
# value, 0.0 and -0.0 are not.
rm -rf "$CA/a" "$CA/b"
python3 "$CA/gen.py" "$CA/a" '{"round": 0, "tag": "Q56", "entry": {"text": "/* Q56 */ SELECT severity_text, avg(x) AS m FROM logs GROUP BY severity_text;", "columns": ["severity_text", "m"], "rows": [["INFO", 0.5], ["ERROR", 0.0]]}}'
cp -r "$CA/a" "$CA/b"
ca_sed 's/\["INFO", 0\.5\]/["INFO", 0.50]/' "$CA/b/round-1.rows.jsonl" "$CA/b/round-2.rows.jsonl"
code=0
python3 "$KIT_SRC/compare-all" "$CA/a" "$CA/b" >"$CA/out.txt" 2>&1 || code=$?
ca_sed 's/\["ERROR", 0\.0\]/["ERROR", -0.0]/' "$CA/b/round-2.rows.jsonl"
code2=0
python3 "$KIT_SRC/compare-all" "$CA/a" "$CA/b" >"$CA/out2.txt" 2>&1 || code2=$?
if [ "$code" = 0 ] && grep -q '0\.50' "$CA/b/round-1.rows.jsonl" \
  && [ "$code2" = 1 ] && grep -qF 'row ["ERROR", 0.0] is held 1 time(s) by the reference and 0 by this answer' "$CA/out2.txt"; then
  pass "compare-all reads 0.5 and 0.50 as one value and 0.0 and -0.0 as two"
else
  fail "compare-all float cells" "exits $code $code2; $(cat "$CA/out.txt" "$CA/out2.txt")"
fi
rm -rf "$CA/a" "$CA/b" && mkdir -p "$CA/a" && python3 "$CA/gen.py" "$CA/b"
code=0
python3 "$KIT_SRC/compare-all" "$CA/a" "$CA/b" >"$CA/out.txt" 2>&1 || code=$?
code2=0
python3 "$CA/gen.py" "$CA/a" && rm "$CA/a/round-2.rows.jsonl"
python3 "$KIT_SRC/compare-all" "$CA/a" "$CA/b" >"$CA/out2.txt" 2>&1 || code2=$?
code3=0
python3 "$KIT_SRC/compare-all" "$CA/a" >"$CA/out3.txt" 2>&1 || code3=$?
python3 "$CA/gen.py" "$CA/a"
echo '{"tag": "Q56", "rows": []}' >>"$CA/a/round-1.rows.jsonl"
code4=0
python3 "$KIT_SRC/compare-all" "$CA/a" "$CA/b" >"$CA/out4.txt" 2>&1 || code4=$?
python3 "$CA/gen.py" "$CA/a"
echo '{"tag": "Q99", "call": 1, "columns": [], "rows": []}' >>"$CA/a/round-1.rows.jsonl"
code5=0
python3 "$KIT_SRC/compare-all" "$CA/a" "$CA/b" >"$CA/out5.txt" 2>&1 || code5=$?
if [ "$code" = 2 ] && grep -q 'holds no round-N.results.log' "$CA/out.txt" \
  && [ "$code2" = 2 ] && grep -q 'round 2 of .*round-2.rows.jsonl' "$CA/out2.txt" \
  && [ "$code3" = 64 ] \
  && [ "$code4" = 2 ] && grep -q 'round-1.rows.jsonl line 13 is not an answer' "$CA/out4.txt" \
  && [ "$code5" = 2 ] && grep -q 'holds an answer for Q99, which round-1.results.log does not name' "$CA/out5.txt"; then
  pass "compare-all exits 2 on an input it cannot read and 64 on bad usage"
else
  fail "compare-all unreadable input" "exits $code $code2 $code3 $code4 $code5; $(cat "$CA/out.txt" "$CA/out2.txt" "$CA/out4.txt" "$CA/out5.txt")"
fi

# --- fetch.sh --------------------------------------------------------------

OUTDIR="$FAKE_S3/kit-test-bucket/searchbench-kit/runs/$RUN_ID/out"
cp "$JUDGE_TOML" "$SB_KIT_RUNS_DIR/$RUN_ID/run.toml"
# fetch.sh judges against the stamped copy, as an operator's checkout would.
export SB_KIT_PREREG="$PREREG"

# Catches: a failed box judged as if it had finished.
mkdir -p "$OUTDIR"
printf 'FAILED step=build at=2026-12-08T10:00:00Z\n' >"$OUTDIR/FAILED"
code=0
bash "$KIT_SRC/fetch.sh" "$RUN_ID" >"$TMP/f.out" 2>"$TMP/f.err" || code=$?
if [ "$code" = 3 ] && grep -q 'FAILED step=build' "$TMP/f.err"; then
  pass "fetch refuses a FAILED run, printing its step"
else
  fail "fetch FAILED" "exit $code; $(cat "$TMP/f.err")"
fi

# Catches: an unfinished run judged.
rm -f "$OUTDIR/FAILED"
code=0
bash "$KIT_SRC/fetch.sh" "$RUN_ID" >"$TMP/f.out" 2>"$TMP/f.err" || code=$?
if [ "$code" = 4 ] && grep -q 'has not finished' "$TMP/f.err"; then
  pass "fetch exits 4 on a run with no DONE"
else
  fail "fetch unfinished" "exit $code; $(cat "$TMP/f.err")"
fi

# Catches: fetch skipping judge, or judging something other than out/.
rm -rf "$OUTDIR"
python3 "$TMP/mkfix.py" "$OUTDIR"
echo "DONE at=x" >"$OUTDIR/DONE"
code=0
bash "$KIT_SRC/fetch.sh" "$RUN_ID" >"$TMP/f.out" 2>"$TMP/f.err" || code=$?
if [ "$code" = 7 ] && grep -q '^judge: every figure present' "$TMP/f.out" \
  && [ -f "$SB_KIT_RUNS_DIR/$RUN_ID/out/round-3.json" ]; then
  pass "fetch downloads out/ and judges it"
else
  fail "fetch judge" "exit $code; $(tail -n 3 "$TMP/f.out") $(cat "$TMP/f.err")"
fi
# Catches: a 1b run with no hits_reference passing with its hits unchecked.
if [ "$code" = 7 ] && grep -q 'otel_logs_1b needs hits_reference' "$TMP/f.err"; then
  pass "fetch fails a 1b run whose run.toml sets no hits_reference"
else
  fail "fetch 1b no reference" "exit $code; $(cat "$TMP/f.err")"
fi
# Catches: a smoke run failed for want of a reference that only covers 1b, or
# its skipped hits check left unsaid.
sed 's/^dataset = .*/dataset = "otel_logs_1m"/' "$JUDGE_TOML" >"$SB_KIT_RUNS_DIR/$RUN_ID/run.toml"
rm -rf "$OUTDIR"
python3 "$TMP/mkfix.py" "$OUTDIR" rows=1000000 notimeouts=1
echo "DONE at=x" >"$OUTDIR/DONE"
code=0
bash "$KIT_SRC/fetch.sh" "$RUN_ID" >"$TMP/f.out" 2>"$TMP/f.err" || code=$?
if [ "$code" = 0 ] && grep -q '^fetch: hits check skipped: run.toml sets no hits_reference$' "$TMP/f.out"; then
  pass "fetch skips the hits check on a smoke run with no hits_reference, and says so"
else
  fail "fetch smoke no reference" "exit $code; $(tail -n 3 "$TMP/f.out") $(cat "$TMP/f.err")"
fi
rm -rf "$OUTDIR"
python3 "$TMP/mkfix.py" "$OUTDIR"
echo "DONE at=x" >"$OUTDIR/DONE"

# Catches: a set hits_reference ignored when check-hits is missing.
cp "$RUN_TOML" "$SB_KIT_RUNS_DIR/$RUN_ID/run.toml"
code=0
SB_KIT_CHECK_HITS="$TMP/absent/check-hits" bash "$KIT_SRC/fetch.sh" "$RUN_ID" >"$TMP/f.out" 2>"$TMP/f.err" || code=$?
if [ "$code" = 5 ] && grep -q 'check-hits is absent\|absent or not executable' "$TMP/f.err"; then
  pass "fetch fails clearly when hits_reference is set and check-hits is absent"
else
  fail "fetch check-hits absent" "exit $code; $(cat "$TMP/f.err")"
fi
printf '#!/bin/sh\necho "$@" >"%s"\n' "$TMP/hits.argv" >"$TMP/check-hits"
chmod +x "$TMP/check-hits"
code=0
SB_KIT_CHECK_HITS="$TMP/check-hits" bash "$KIT_SRC/fetch.sh" "$RUN_ID" >/dev/null 2>&1 || code=$?
if [ "$code" = 0 ] && grep -q '^--reference /local/only/reference.json --max-timeouts 36 .*/out/round-1.results.log$' "$TMP/hits.argv"; then
  pass "fetch runs check-hits --reference with the local hits_reference"
else
  fail "fetch check-hits" "exit $code; $(cat "$TMP/hits.argv" 2>&1)"
fi

# --- box/run.sh ----------------------------------------------------------------

BOX="$TMP/box"
BOXSTUBS="$TMP/boxstubs"
mkdir -p "$BOX/kit/kit/box" "$BOX/kit/kit/lib" "$BOXSTUBS"
cp "$KIT_SRC/box/run.sh" "$BOX/kit/kit/box/run.sh"
cp "$KIT_SRC/lib/sbkit.py" "$BOX/kit/kit/lib/sbkit.py"
cp "$BASE_KIT_PY" "$BOX/kit/kit/lib/kit.py"
python3 "$KIT_SRC/lib/sbkit.py" resolved-run "$RUN_TOML" "$BOX/kit/run.toml"
echo searchbench-20261208T000000Z-1-1 >"$BOX/kit/RUN_ID"
printf '#!/bin/sh\necho "dnf $*" >>"%s"\nexit 1\n' "$STUB_LOG" >"$BOXSTUBS/dnf"
printf '#!/bin/sh\necho "shutdown $*" >>"%s"\n' "$STUB_LOG" >"$BOXSTUBS/shutdown"
cat >"$BOXSTUBS/curl" <<'STUB'
#!/bin/sh
for a in "$@"; do case "$a" in http*) url="$a" ;; esac; done
case "$url" in
  */api/token) echo token ;;
  */instance-id) echo i-0bbbbbbbbbbbbbbbb ;;
  *) echo stub ;;
esac
STUB
chmod +x "$BOXSTUBS"/*

# Catches: a failure that uploads no FAILED, or one that names the wrong step.
reset_stub
code=0
PATH="$BOXSTUBS:$PATH" KIT_ROOT="$BOX" KIT_SB_ROOT="$BOX/sb" KIT_NVME_SKIP_MOUNT=1 \
  bash "$BOX/kit/kit/box/run.sh" >"$BOX/kit/run.log" 2>&1 || code=$?
BOXOUT="$FAKE_S3/kit-test-bucket/searchbench-kit/runs/searchbench-20261208T000000Z-1-1/out"
if [ "$code" = 1 ] && grep -q '^FAILED step=packages ' "$BOXOUT/FAILED" 2>/dev/null \
  && grep -q 'terminate-instances --region us-east-1 --instance-ids i-0bbbbbbbbbbbbbbbb' "$STUB_LOG" \
  && grep -q '^shutdown -h now' "$STUB_LOG" \
  && grep -qE 'step=nvme state=done wall_s=[0-9]+$' "$BOXOUT/progress.log"; then
  pass "a failing box step uploads FAILED naming it, its progress with wall times, and terminates"
else
  fail "box FAILED" "exit $code; $(cat "$BOXOUT/FAILED" 2>&1); $(cat "$STUB_LOG")"
fi

# Catches: --index on a later round, a stats line counted in two rounds, or an
# adapter variable the kit promised and did not set.
SBD="$BOX/sb/searchbench"
mkdir -p "$SBD/ravel" "$BOX/sb/state"
cat >"$SBD/ravel/benchmark.sh" <<'FAKE'
#!/usr/bin/env bash
n="${SEARCHBENCH_RESULTS#results/round-}"; n="${n%.json}"
mkdir -p results/load
echo "args=$* RES=$SEARCHBENCH_RESULTS SKIP=${SEARCHBENCH_SKIP_DOWNLOAD:-} DATA=$SEARCHBENCH_DATA_DIR CPU=$SEARCHBENCH_CPU" >"results/round-$n.json"
env | grep '^RAVEL_SB_' | sort >>"results/round-$n.json"
echo log >"results/round-$n.results.log"
[ "$*" != --index ] || echo '{"load_time": 1}' >"results/load/$SEARCHBENCH_DATASET.json"
echo "{\"round\": $n}" >>"$RAVEL_SB_STATE_DIR/stats.jsonl"
echo "{\"round\": $n}" >>"$RAVEL_SB_STATE_DIR/stats.jsonl"
[ "$n" = 3 ] || echo "{\"tag\": \"Q70\", \"answer of round\": $n}" >>"$RAVEL_SB_STATE_DIR/rows.jsonl"
FAKE
chmod +x "$SBD/ravel/benchmark.sh"
echo '{"other": "line between rounds"}' >"$BOX/sb/state/stats.jsonl"
echo '{"answer": "from before round 1"}' >"$BOX/sb/state/rows.jsonl"
code=0
(
  export KIT_ROOT="$BOX" KIT_SB_ROOT="$BOX/sb" KIT_RUN_SH_LIB=1
  # shellcheck source=/dev/null
  . "$BOX/kit/kit/box/run.sh"
  load_config && run_round 1 && echo '{"rows step": 1}' >>"$STATE_DIR/stats.jsonl" \
    && echo '{"rows step": "its answer"}' >>"$STATE_DIR/rows.jsonl" && run_round 2 && run_round 3
) >"$TMP/round.log" 2>&1 || code=$?
r1="$BOX/kit/out/round-1.json"
r2="$BOX/kit/out/round-2.json"
if [ "$code" = 0 ] && grep -q '^args=--index RES=results/round-1.json SKIP=yes ' "$r1" \
  && grep -q '^args= RES=results/round-2.json' "$r2" \
  && [ "$(cat "$BOX/kit/out/round-1.stats.jsonl")" = "$(printf '{"round": 1}\n{"round": 1}')" ] \
  && [ "$(cat "$BOX/kit/out/round-2.stats.jsonl")" = "$(printf '{"round": 2}\n{"round": 2}')" ] \
  && [ -f "$BOX/kit/out/load.json" ] \
  && grep -q '^RAVEL_SB_BUCKET=kit-test-data$' "$r1" && grep -q '^RAVEL_SB_REGION=us-east-1$' "$r1" \
  && grep -q '^RAVEL_SB_TENANT=sb$' "$r1" && grep -q '^RAVEL_SB_SHARDS=8$' "$r1" \
  && grep -q '^RAVEL_SB_HTTP_PORT=4318$' "$r1" && grep -q "^RAVEL_SB_STATE_DIR=$BOX/sb/state$" "$r1" \
  && grep -q "^RAVEL_SB_SERVER_BIN=$BOX/sb/bin/ravel-server$" "$r1" \
  && grep -q "^RAVEL_SB_CLI_BIN=$BOX/sb/bin/ravel-cli$" "$r1" \
  && ! grep -q 'RAVEL_SB_S3_ENDPOINT\|RAVEL_SB_SERVER_EXTRA_FLAGS\|RAVEL_SB_COMPACT_\|ACCESS_KEY\|SECRET' "$r1"; then
  pass "rounds: --index on round 1 only, each round's own stats lines, the adapter's variables set"
else
  fail "rounds" "exit $code; $(cat "$TMP/round.log" | tail -n 3); $(cat "$r1" 2>&1)"
fi
# Catches: an answer counted in two rounds, the answer of the row count
# between rounds filed under a round, and a round whose statements recorded no
# answer leaving no file (compare-rows would then read one round fewer and
# not say so).
if [ "$code" = 0 ] && [ "$(cat "$BOX/kit/out/round-1.rows.jsonl")" = '{"tag": "Q70", "answer of round": 1}' ] \
  && [ "$(cat "$BOX/kit/out/round-2.rows.jsonl")" = '{"tag": "Q70", "answer of round": 2}' ] \
  && [ -f "$BOX/kit/out/round-3.rows.jsonl" ] && [ ! -s "$BOX/kit/out/round-3.rows.jsonl" ]; then
  pass "rounds: each round's own answers in round-N.rows.jsonl, an empty file for a round with none"
else
  fail "round rows" "exit $code; $(head -n 5 "$BOX"/kit/out/round-*.rows.jsonl 2>&1)"
fi

# Catches: compaction keys read and never exported (or exported to count_rows
# only), exported when unset, or missing from environment.json.
printf '#!/bin/sh\necho "rustc 1.0.0-stub"\n' >"$BOXSTUBS/rustc"
chmod +x "$BOXSTUBS/rustc"
compact_round() {
  local dir="$1" toml="$2" code=0
  rm -rf "$dir"
  cp -a "$BOX" "$dir" && mkdir -p "$dir/sb/ravel" || return 1
  python3 "$KIT_SRC/lib/sbkit.py" resolved-run "$toml" "$dir/kit/run.toml" || return 1
  (
    export PATH="$BOXSTUBS:$PATH" KIT_ROOT="$dir" KIT_SB_ROOT="$dir/sb" KIT_RUN_SH_LIB=1
    # shellcheck source=/dev/null
    . "$dir/kit/kit/box/run.sh"
    load_config && run_round 1 && stamp_environment
  ) >"$dir/compact-round.log" 2>&1 || code=$?
  return "$code"
}
code=0
compact_round "$TMP/box-compact-set" "$TMP/compact-set.toml" || code=$?
cs="$TMP/box-compact-set/kit/out"
code_unset=0
compact_round "$TMP/box-compact-unset" "$RUN_TOML" || code_unset=$?
cu="$TMP/box-compact-unset/kit/out"
if [ "$code" = 0 ] && [ "$code_unset" = 0 ] \
  && grep -qx 'RAVEL_SB_COMPACT_BUCKET_CONCURRENCY=3' "$cs/round-1.json" \
  && grep -qx 'RAVEL_SB_COMPACT_CURSOR_BUDGET_BYTES=8700000000' "$cs/round-1.json" \
  && ! grep -q 'RAVEL_SB_COMPACT_' "$cu/round-1.json"; then
  pass "rounds: compaction keys reach the adapter only when run.toml sets them"
else
  fail "rounds: compaction keys" "exit $code/$code_unset; $(tail -n 3 "$TMP/box-compact-set/compact-round.log") $(grep COMPACT "$cs/round-1.json" "$cu/round-1.json" 2>&1)"
fi
if [ "$(jq -c '[.compact_bucket_concurrency, .compact_cursor_budget_bytes]' "$cs/environment.json" 2>&1)" = '[3,8700000000]' ] \
  && [ "$(jq -c '[.compact_bucket_concurrency, .compact_cursor_budget_bytes]' "$cu/environment.json" 2>&1)" = '[null,null]' ]; then
  pass "environment.json holds both compaction values as numbers, null when unset"
else
  fail "environment.json compaction" "$(cat "$cs/environment.json" 2>&1 | tail -n 5)"
fi

# Catches: a corpus of the wrong size accepted, or an adapter copied over an
# upstream ravel/.
mkdir -p "$FAKE_S3/public-pme/text_bench"
printf '0123456789' >"$FAKE_S3/public-pme/text_bench/part_000.parquet"
code=0
(
  export KIT_ROOT="$BOX" KIT_SB_ROOT="$BOX/sb" KIT_RUN_SH_LIB=1
  # shellcheck source=/dev/null
  . "$BOX/kit/kit/box/run.sh"
  load_config && fetch_corpus
) >"$TMP/corpus.log" 2>&1 || code=$?
if [ "$code" = 1 ] && grep -q 'corpus is 10 bytes, expected 40991166725' "$TMP/corpus.log" \
  && grep -q 's3 cp --no-sign-request --region eu-west-3 .*s3://public-pme/text_bench/part_000.parquet .*/otel_logs_1b/part_000.parquet' "$STUB_LOG"; then
  pass "the box downloads the corpus to the driver's path and refuses a wrong size"
else
  fail "corpus size" "exit $code; $(cat "$TMP/corpus.log")"
fi
code=0
(
  export KIT_ROOT="$BOX" KIT_SB_ROOT="$BOX/sb" KIT_RUN_SH_LIB=1
  # shellcheck source=/dev/null
  . "$BOX/kit/kit/box/run.sh"
  load_config && copy_adapter
) >"$TMP/adapter.log" 2>&1 || code=$?
if [ "$code" = 1 ] && grep -q 'already has ravel/' "$TMP/adapter.log"; then
  pass "the box refuses to copy the adapter over an existing ravel/"
else
  fail "adapter copy" "exit $code; $(cat "$TMP/adapter.log")"
fi

# Catches: a box that goes on without the cgroup the driver's load_cpu needs,
# which judge would then fail only after the whole run.
code=0
(
  export KIT_ROOT="$BOX" KIT_SB_ROOT="$BOX/sb" KIT_RUN_SH_LIB=1 KIT_CGROUP_ROOT="$TMP/no-such-root/file"
  # shellcheck source=/dev/null
  . "$BOX/kit/kit/box/run.sh"
  load_config && rm -rf "$SB_DIR/ravel" && mkdir -p "$SRC/adapter" && : >"$TMP/no-such-root" && copy_adapter
) >"$TMP/cgroup.log" 2>&1 || code=$?
if [ "$code" = 1 ] && grep -q 'searchbench.slice cgroup' "$TMP/cgroup.log"; then
  pass "the box stops when it cannot create the searchbench.slice cgroup"
else
  fail "cgroup" "exit $code; $(cat "$TMP/cgroup.log")"
fi

# Catches: a refused ./start (a running server in another mode, refused extra
# flags) that the rows step ignores: it then waits 120 s for ./check with no
# message, or counts rows through a server it did not start.
CRSB="$TMP/sb-count-rows"
mkdir -p "$CRSB/searchbench/ravel" "$CRSB/state"
cat >"$CRSB/searchbench/ravel/start" <<'STUB'
#!/usr/bin/env bash
echo "ravel adapter: refused by the stub start" >&2
exit 3
STUB
for v in check query stop; do
  printf '#!/usr/bin/env bash\necho %s >>"%s"\nexit 0\n' "$v" "$CRSB/calls" >"$CRSB/searchbench/ravel/$v"
done
chmod +x "$CRSB"/searchbench/ravel/*
code=0
cr_t0="$(date +%s)"
(
  export KIT_ROOT="$BOX" KIT_SB_ROOT="$CRSB" KIT_RUN_SH_LIB=1
  # shellcheck source=/dev/null
  . "$BOX/kit/kit/box/run.sh"
  load_config && mkdir -p "$OUT" && count_rows
) >"$TMP/count-rows.log" 2>&1 || code=$?
cr_wall=$(($(date +%s) - cr_t0))
if [ "$code" = 3 ] && grep -q 'refused by the stub start' "$TMP/count-rows.log" \
  && [ "$cr_wall" -lt 20 ] && [ ! -e "$CRSB/calls" ] && [ ! -e "$BOX/kit/out/rows.txt" ]; then
  pass "the rows step stops with start's message and exit code when start refuses, and does not wait"
else
  fail "count_rows refused start" "exit $code after ${cr_wall}s; calls: $(cat "$CRSB/calls" 2>&1); $(tail -n 5 "$TMP/count-rows.log")"
fi

# Catches: the server's bearer token uploaded with the run's evidence.
code=0
(
  export KIT_ROOT="$BOX" KIT_SB_ROOT="$BOX/sb" KIT_RUN_SH_LIB=1
  # shellcheck source=/dev/null
  . "$BOX/kit/kit/box/run.sh"
  load_config && printf 'secret' >"$STATE_DIR/token" && printf 'secret=t' >"$STATE_DIR/tenant-tokens" \
    && mkdir -p "$STATE_DIR/sub" && printf 'kept' >"$STATE_DIR/sub/stamps.log" && collect_state
) >"$TMP/collect.log" 2>&1 || code=$?
if [ "$code" = 0 ] && [ -f "$BOX/kit/out/state/sub/stamps.log" ] && [ -f "$BOX/kit/out/state/stats.jsonl" ] \
  && [ ! -e "$BOX/kit/out/state/token" ] && [ ! -e "$BOX/kit/out/state/tenant-tokens" ]; then
  pass "the box's evidence carries the state directory without the bearer token files"
else
  fail "collect_state" "exit $code; $(ls -R "$BOX/kit/out/state" 2>&1 | head -n 20)"
fi

# Catches: the box deleting the tenant's data or a bucket.
if ! grep -nE 'aws s3 (rm|rb)|s3api delete' "$KIT_SRC/box/run.sh" >/dev/null; then
  pass "box/run.sh issues no S3 delete"
else
  fail "box delete" "$(grep -nE 'aws s3 (rm|rb)|s3api delete' "$KIT_SRC/box/run.sh")"
fi

# --- lanes.sh and lanes-judge --------------------------------------------------

# The stand-in adapter: each verb appends its name (and a start's extra flags)
# to $LANES_CALLS. start writes settings-N.txt with the two resolved lines (a
# start with LANES_BAD_G set reports that value for the GET permits), and query
# appends a canned stats.jsonl line chosen by cell and tag: line k of
# $LANES_CANNED/G-P-TAG (else $LANES_CANNED/default) for the k-th query of that
# key, as "elapsed wire hits [ok]". The stand-in also provides the files lanes.sh
# reads from LANES_PROC_ROOT (net/dev, stat, meminfo, PID/status), so no case
# reads the host's /proc. A start records its extra flags in stamps.log the way
# ravel/start does (extra=%q), except with LANES_NO_MODE_RECORD set; the query
# verb appends LANES_QUERY_LINES stats lines (default 1).
LA="$TMP/lanes-adapter"
mkdir -p "$LA"
printf -- '-- Q74 task=recent\n/* Q74 */ SELECT 74;\n-- Q01 task=count\n/* Q01 */ SELECT 1;\n-- Q05 task=count\n/* Q05 */ SELECT 5;\n' >"$LA/queries.sql"
cat >"$LA/stop" <<'STUB'
#!/usr/bin/env bash
echo stop >>"$LANES_CALLS"
rm -f "$RAVEL_SB_STATE_DIR/server.pid"
STUB
cat >"$LA/start" <<'STUB'
#!/usr/bin/env bash
echo "start ${RAVEL_SB_SERVER_EXTRA_FLAGS:-}" >>"$LANES_CALLS"
state="$RAVEL_SB_STATE_DIR"
n=$(($(cat "$state/server.count" 2>/dev/null || echo 0) + 1))
echo "$n" >"$state/server.count"
g="$(echo "$RAVEL_SB_SERVER_EXTRA_FLAGS" | sed -n 's/.*--store-get-concurrency \([0-9]*\).*/\1/p')"
p="$(echo "$RAVEL_SB_SERVER_EXTRA_FLAGS" | sed -n 's/.*--sql-partition-count \([0-9]*\).*/\1/p')"
echo "$g-$p" >"$state/cell"
{
  printf 'INFO performance default resolved setting="store_get_concurrency" value=%s source=flag\n' "${LANES_BAD_G:-$g}"
  printf 'INFO performance default resolved setting="sql_partition_count" value=%s source=flag\n' "$p"
} >"$state/settings-$n.txt"
echo "$PPID" >"$state/server.pid"
mkdir -p "$LANES_PROC_ROOT/$PPID"
printf 'Name:\tfake\nVmHWM:\t    1000 kB\n' >"$LANES_PROC_ROOT/$PPID/status"
if [ -n "${LANES_NO_MODE_RECORD:-}" ]; then rec=e; else rec="$(printf '%q' "$RAVEL_SB_SERVER_EXTRA_FLAGS")"; fi
echo "ts start n=$n pid=$PPID bin=/x sha256=abc123 flags=f extra=$rec" >>"$state/stamps.log"
STUB
cat >"$LA/query" <<'STUB'
#!/usr/bin/env bash
echo query >>"$LANES_CALLS"
state="$RAVEL_SB_STATE_DIR"
stmt="$(cat)"
tag="$(echo "$stmt" | sed -n 's|^/\* \(Q[0-9]*\) \*/.*|\1|p')"
key="$(cat "$state/cell")-$tag"
k=$(($(cat "$state/canned.$key" 2>/dev/null || echo 0) + 1))
echo "$k" >"$state/canned.$key"
f="$LANES_CANNED/$key"
[ -f "$f" ] || f="$LANES_CANNED/default"
line="$(sed -n "${k}p" "$f")"
[ -n "$line" ] || line="$(tail -n 1 "$f")"
set -- $line
ok="${4:-true}"
for _ in $(seq "${LANES_QUERY_LINES:-1}"); do
  printf '{"tag":"%s","ok":%s,"hits":%s,"elapsed":%s,"s3GetWireBytes":%s,"s3GetRequests":7}\n' \
    "$tag" "$ok" "$3" "$1" "$2" >>"$state/stats.jsonl"
done
q=$(($(cat "$LANES_PROC_ROOT/q" 2>/dev/null || echo 0) + 1))
echo "$q" >"$LANES_PROC_ROOT/q"
echo "cpu $((q * 100)) 0 0 $((q * 100)) 0 0 0 0" >"$LANES_PROC_ROOT/stat"
echo "  lo: $((q * 1000)) 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0" >"$LANES_PROC_ROOT/net/dev"
[ "$ok" = true ]
STUB
chmod +x "$LA/stop" "$LA/start" "$LA/query"

# A prereg over two cells, two statements and two tries for the lanes.sh cases.
LANES_PREREG_2="$TMP/lanes-prereg-2.toml"
cat >"$LANES_PREREG_2" <<'EOF'
cells = ["32/32", "64/64"]
statements = ["Q74", "Q01"]
tries = 2
baseline_cell = "32/32"
both_cell = "64/64"
permits_cell = "64/32"
partitions_cell = "32/64"
topk_tag = "Q74"
count_tag = "Q01"
rise_ratio = 1.15
flat_low = 0.93
flat_high = 1.07
bytes_tolerance = 0.05
wall_tolerance = 0.20
rate_tolerance = 0.20
max_rss_fraction = 0.50
[statements.Q74]
wire_bytes = 1.0e9
cold_s = 10
[statements.Q01]
wire_bytes = 1.0e9
cold_s = 10
EOF
# The two-cell session has no single-knob cells: name the both cell for them.
sed -i 's|^permits_cell = .*|permits_cell = "64/64"|; s|^partitions_cell = .*|partitions_cell = "64/64"|' "$LANES_PREREG_2"

# lanes_reset: a fresh state directory, call log and canned answers.
lanes_reset() {
  LS="$TMP/lanes-session"
  rm -rf "$LS"
  mkdir -p "$LS/state" "$LS/canned"
  printf '{"start":"a","end":"b"}\n' >"$LS/state/window.json"
  : >"$LS/calls.log"
  echo "10 1000000000 5" >"$LS/canned/default"
  mkdir -p "$LS/proc/net"
  printf 'Inter-|   Receive\n  lo: 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0\n' >"$LS/proc/net/dev"
  echo "cpu 0 0 0 0 0 0 0 0" >"$LS/proc/stat"
  echo "MemTotal:       100000000 kB" >"$LS/proc/meminfo"
}
# run_lanes ARGS...: lanes.sh from $KIT_SRC against the stand-in; code in lrc.
run_lanes() {
  lrc=0
  RAVEL_SB_STATE_DIR="$LS/state" LANES_PROC_ROOT="$LS/proc" LANES_CALLS="$LS/calls.log" LANES_CANNED="$LS/canned" \
    LANES_PREREG="${LANES_PREREG_USE:-$LANES_PREREG_2}" "$KIT_SRC/lanes.sh" --adapter "$LA" --iface lo "$@" \
    >"$LS/stdout" 2>"$LS/stderr" || lrc=$?
}

# Catches: a runner that restarts once per cell and not once per try (later
# tries run warm); a rotation that is not left by r-1; start flags that drop
# the base flags or a knob; a judge that classes by the ratio of mean walls
# and not the ratio of median rates (the second cell moves twice the bytes in
# the same wall, so walls are flat and rates double); a lost VERDICT line.
lanes_reset
echo "10 2000000000 5" >"$LS/canned/64-64-Q74"
echo "10 2000000000 5" >"$LS/canned/64-64-Q01"
run_lanes --out "$LS/out" --cells "32/32 64/64" --statements "Q74 Q01" --tries 2 --base-extra-flags "--base 1"
f32="--base 1 --mode query --store-get-concurrency 32 --sql-partition-count 32"
f64="--base 1 --mode query --store-get-concurrency 64 --sql-partition-count 64"
exp=""
for fl in "$f32" "$f32" "$f64" "$f64" "$f64" "$f64" "$f32" "$f32"; do
  exp="${exp}stop
start $fl
query
"
done
exp="${exp}stop
"
if [ "$lrc" = 0 ] && [ "$(cat "$LS/calls.log")" = "${exp%$'\n'}" ] \
  && [ "$(wc -l <"$LS/out/tries.jsonl")" = 8 ] && grep -qx 'VERDICT LANES BOTH' "$LS/stdout" \
  && [ "$(jq -sr 'map(.cell + "/" + .tag + "/" + (.try | tostring)) | join(" ")' "$LS/out/tries.jsonl")" = \
    "32/32/Q74/1 32/32/Q01/1 64/64/Q74/1 64/64/Q01/1 64/64/Q74/2 64/64/Q01/2 32/32/Q74/2 32/32/Q01/2" ] \
  && [ "$(jq -sr 'map(.order) | join(",")' "$LS/out/tries.jsonl")" = "1,2,3,4,5,6,7,8" ] \
  && [ -s "$LS/out/environment.json" ] && [ -s "$LS/out/stamps.log" ]; then
  pass "lanes: one restart before every try and a verdict from the medians"
else
  fail "lanes: one restart before every try and a verdict from the medians" \
    "exit $lrc; calls: $(tr '\n' '|' <"$LS/calls.log"); $(cat "$LS/stdout" "$LS/stderr")"
fi

# Catches: a start whose record does not show --mode query (the default mode
# runs the maintenance loop on the tenant). Dropping --mode query from the
# flags in lanes.sh fails the acceptance case above (its call log) and this one.
lanes_reset
LANES_NO_MODE_RECORD=1 run_lanes --out "$LS/out" --cells "32/32" --statements "Q74" --tries 1
if [ "$lrc" = 69 ] && grep -q -- '--mode query' "$LS/stderr" && ! grep -q '^query' "$LS/calls.log"; then
  pass "lanes: a start record without --mode query exits 69 and sends no query"
else
  fail "lanes mode record" "exit $lrc; $(cat "$LS/stderr"); calls: $(tr '\n' '|' <"$LS/calls.log")"
fi

# Catches: a runner that accepts a call that appended two stats lines.
lanes_reset
LANES_QUERY_LINES=2 run_lanes --out "$LS/out" --cells "32/32" --statements "Q74" --tries 1
if [ "$lrc" = 69 ] && grep -q 'grew by 2 lines' "$LS/stderr"; then
  pass "lanes: a call that appended two stats lines exits 69"
else
  fail "lanes two stats lines" "exit $lrc; $(cat "$LS/stderr")"
fi

# Catches: a settings file that is not compared with the cell, so a server
# that resolved another value runs the statement anyway.
lanes_reset
LANES_BAD_G=1 run_lanes --out "$LS/out" --cells "32/32" --statements "Q74" --tries 1
if [ "$lrc" = 69 ] && grep -q 'store_get_concurrency' "$LS/stderr" && ! grep -q '^query' "$LS/calls.log"; then
  pass "lanes: a settings file showing another value exits 69 and sends no query"
else
  fail "lanes settings mismatch" "exit $lrc; $(cat "$LS/stderr"); calls: $(tr '\n' '|' <"$LS/calls.log")"
fi

# Catches: reading the first stats.jsonl line, or the last one without
# checking that the call appended exactly one.
lanes_reset
printf '{"tag":"Q74","ok":true,"hits":999,"elapsed":1,"s3GetWireBytes":1,"s3GetRequests":1}\n' >"$LS/state/stats.jsonl"
run_lanes --out "$LS/out" --cells "32/32" --statements "Q74" --tries 1
if [ "$lrc" = 1 ] && [ "$(jq -r .hits "$LS/out/tries.jsonl")" = 5 ] && [ "$(jq -r .s3GetWireBytes "$LS/out/tries.jsonl")" = 1000000000 ]; then
  pass "lanes: the recorded stats line is the one the call appended"
else
  fail "lanes stats line" "exit $lrc; $(cat "$LS/out/tries.jsonl" 2>&1)"
fi

# Catches: a failed query that stops the run, or one recorded as ok.
lanes_reset
echo "10 1000000000 5 false" >"$LS/canned/32-32-Q74"
run_lanes --out "$LS/out" --cells "32/32" --statements "Q74 Q01" --tries 1
if [ "$lrc" = 1 ] && [ "$(wc -l <"$LS/out/tries.jsonl")" = 2 ] && [ "$(jq -sr '.[0].ok' "$LS/out/tries.jsonl")" = false ] \
  && grep -q '^FAIL ok ' "$LS/stdout"; then
  pass "lanes: a failed query is recorded ok false, the run continues and the judge fails it"
else
  fail "lanes failed query" "exit $lrc; $(cat "$LS/stdout" "$LS/stderr")"
fi

# Catches: a refusal that starts a server first, accepts a dirty --out, an
# unknown tag, a state directory with no window, or a malformed cell.
lanes_refused() { # NAME ARGS...
  local name="$1"
  shift
  run_lanes "$@"
  if [ "$lrc" = 64 ] && [ ! -s "$LS/calls.log" ]; then
    pass "lanes: refuses $name with exit 64 and starts nothing"
  else
    fail "lanes refuses $name" "exit $lrc; calls: $(tr '\n' '|' <"$LS/calls.log"); $(cat "$LS/stderr")"
  fi
}
lanes_reset
mkdir -p "$LS/out" && echo x >"$LS/out/old"
lanes_refused "a non-empty --out" --out "$LS/out"
lanes_reset
lanes_refused "an unknown tag" --out "$LS/out" --statements "Q74 Q99"
lanes_reset
rm "$LS/state/window.json"
lanes_refused "a state directory with no window.json" --out "$LS/out"
lanes_reset
lanes_refused "a malformed cell" --out "$LS/out" --cells "32/32 64"
lanes_reset
lanes_refused "a zero in a cell" --out "$LS/out" --cells "32/0"
lanes_reset
lanes_refused "a --mode in the base flags" --out "$LS/out" --base-extra-flags "--mode all"

# gen_tries OUT SPEC_JSON: a full tries.jsonl for the 4 cells and statements
# Q74 and Q01 with 3 tries each (every try 10 s, 1e9 wire bytes, 5 hits, VmHWM
# 1000 kB), and an environment.json with MemTotal 1e8 kB. SPEC_JSON: "set"
# maps "cell|tag|try" to field overrides, "drop" and "dup" list those keys.
gen_tries() {
  mkdir -p "$1"
  python3 -I -c '
import json, sys
out, spec = sys.argv[1], json.loads(sys.argv[2])
rows, order = [], 0
for c in ("32/32", "64/64", "64/32", "32/64"):
    for tag in ("Q74", "Q01"):
        for t in (1, 2, 3):
            order += 1
            key = "%s|%s|%d" % (c, tag, t)
            g, p = c.split("/")
            r = {"cell": c, "get_permits": int(g), "sql_partitions": int(p), "tag": tag, "try": t,
                 "order": order, "ok": True, "hits": 5, "elapsed": 10.0, "s3GetWireBytes": 1000000000,
                 "s3GetRequests": 7, "rx_bytes": 1000000000, "rx_peak_bytes_per_s": 200000000,
                 "cpu_busy_fraction": 0.5, "bw_in_allowance_exceeded_delta": 0, "vm_hwm_kb": 1000,
                 "settings_file": "settings-1.txt"}
            r.update(spec.get("set", {}).get(key, {}))
            if key in spec.get("drop", []):
                continue
            rows.append(r)
            if key in spec.get("dup", []):
                rows.append(r)
open(out + "/tries.jsonl", "w").write("".join(json.dumps(r) + "\n" for r in rows))
open(out + "/environment.json", "w").write(json.dumps({"mem_total_kb": 100000000}))
' "$1" "$2"
}
LANES_PREREG_4="$TMP/lanes-prereg-4.toml"
sed 's/^tries = 2/tries = 3/; s/^cells = .*/cells = ["32\/32", "64\/64", "64\/32", "32\/64"]/; s|^permits_cell = .*|permits_cell = "64/32"|; s|^partitions_cell = .*|partitions_cell = "32/64"|' "$LANES_PREREG_2" >"$LANES_PREREG_4"

# judge_case NAME SPEC WANT_EXIT WANT_REGEX: lanes-judge on gen_tries output.
judge_case() {
  local name="$1" d="$TMP/judge-case" jrc=0
  rm -rf "$d"
  gen_tries "$d" "$2"
  python3 -I "$KIT_SRC/lanes-judge" "$d" "$LANES_PREREG_4" >"$d/out.txt" 2>&1 || jrc=$?
  if [ "$jrc" = "$3" ] && grep -Eq "$4" "$d/out.txt"; then
    pass "lanes-judge: $name"
  else
    fail "lanes-judge $name" "exit $jrc (want $3); $(cat "$d/out.txt")"
  fi
}
slow='"elapsed": 10.0'
# rate x2 for every try of a cell and tag: wall 5 s with the same bytes.
dbl() { # CELL TAG: the "set" entries doubling its rate
  printf '"%s|%s|1": {"elapsed": 5.0}, "%s|%s|2": {"elapsed": 5.0}, "%s|%s|3": {"elapsed": 5.0}' "$1" "$2" "$1" "$2" "$1" "$2"
}

# Catches: a judge that does not fail a missing, repeated, failed or
# disagreeing try.
judge_case "a missing try is FAIL" '{"drop": ["64/64|Q01|2"]}' 1 '^FAIL try 64/64 Q01 try 2 present 0 times'
judge_case "a duplicated try is FAIL" '{"dup": ["64/64|Q01|2"]}' 1 '^FAIL try 64/64 Q01 try 2 present 2 times'
judge_case "hits differing between cells is FAIL" '{"set": {"64/32|Q74|1": {"hits": 6}}}' 1 '^FAIL hits Q74 differ'
judge_case "a failed query is FAIL" '{"set": {"64/32|Q74|1": {"ok": false}}}' 1 '^FAIL ok 64/32 Q74 try 1'
judge_case "an RSS above the fraction is FAIL" '{"set": {"64/32|Q74|1": {"vm_hwm_kb": 60000000}}}' 1 '^FAIL rss 64/32 Q74 try 1'
judge_case "a baseline outside its wire band is FAIL" \
  '{"set": {"32/32|Q74|1": {"s3GetWireBytes": 2000000000}, "32/32|Q74|2": {"s3GetWireBytes": 2000000000}, "32/32|Q74|3": {"s3GetWireBytes": 2000000000}}}' \
  1 '^FAIL baseline-wire-bytes Q74'

# Catches: a verdict rule that reads the wrong statement or the wrong class.
judge_case "flat rates on both statements give NEITHER" '{}' 0 '^VERDICT NEITHER$'
judge_case "flat top-k and doubled count give NETWORK_CAPS_TOPK" "{\"set\": {$(dbl 64/64 Q01)}}" 0 '^VERDICT NETWORK_CAPS_TOPK$'
judge_case "doubled top-k at both cells gives LANES BOTH" "{\"set\": {$(dbl 64/64 Q74)}}" 0 '^VERDICT LANES BOTH$'
judge_case "doubled top-k at both and permits cells gives LANES PERMITS" \
  "{\"set\": {$(dbl 64/64 Q74), $(dbl 64/32 Q74)}}" 0 '^VERDICT LANES PERMITS$'
judge_case "doubled top-k at both and partitions cells gives LANES PARTITIONS" \
  "{\"set\": {$(dbl 64/64 Q74), $(dbl 32/64 Q74)}}" 0 '^VERDICT LANES PARTITIONS$'
r110='"64/64|Q74|1": {"elapsed": 9.0909}, "64/64|Q74|2": {"elapsed": 9.0909}, "64/64|Q74|3": {"elapsed": 9.0909}'
judge_case "a ratio of 1.10 gives INCONCLUSIVE" "{\"set\": {$r110}}" 0 '^VERDICT INCONCLUSIVE$'
r120='"64/64|Q74|1": {"elapsed": 8.3333}, "64/64|Q74|2": {"elapsed": 8.3333}, "64/64|Q74|3": {"elapsed": 8.3333}, "32/32|Q74|3": {"elapsed": 5.0}'
judge_case "a ratio of 1.20 under the highest baseline try gives INCONCLUSIVE" "{\"set\": {$r120}}" 0 '^VERDICT INCONCLUSIVE$'
r120ok='"64/64|Q74|1": {"elapsed": 8.3333}, "64/64|Q74|2": {"elapsed": 8.3333}, "64/64|Q74|3": {"elapsed": 8.3333}'
judge_case "a ratio of 1.20 over every baseline try gives LANES" "{\"set\": {$r120ok}}" 0 '^VERDICT LANES BOTH$'
judge_case "bytes moved differently are reported and still classed by rate" \
  '{"set": {"64/64|Q74|1": {"s3GetWireBytes": 2000000000}, "64/64|Q74|2": {"s3GetWireBytes": 2000000000}, "64/64|Q74|3": {"s3GetWireBytes": 2000000000}}}' \
  0 '^REPORT bytes-moved 64/64 Q74'

# Catches: a missing allowance counter printed or summed as 0, or failed.
nul='"32/32|Q74|1": {"bw_in_allowance_exceeded_delta": null}, "32/32|Q74|2": {"bw_in_allowance_exceeded_delta": null}, "32/32|Q74|3": {"bw_in_allowance_exceeded_delta": null}'
judge_case "a null allowance counter prints N/A and is not a FAIL" "{\"set\": {$nul}}" 0 '^REPORT allowance-delta 32/32 Q74 median bw_in_allowance_exceeded delta N/A$'

# Catches: required figures missing from every try printed as N/A with a verdict.
d="$TMP/judge-case"
rm -rf "$d"
gen_tries "$d" '{}'
python3 -I -c '
import json, sys
p = sys.argv[1] + "/tries.jsonl"
rows = [json.loads(l) for l in open(p)]
for r in rows:
    r.pop("s3GetRequests", None)
    r.pop("cpu_busy_fraction", None)
open(p, "w").write("".join(json.dumps(r) + "\n" for r in rows))
' "$d"
jrc=0
python3 -I "$KIT_SRC/lanes-judge" "$d" "$LANES_PREREG_4" >"$d/out.txt" 2>&1 || jrc=$?
if [ "$jrc" = 1 ] && [ "$(grep -c '^FAIL figure s3GetRequests ' "$d/out.txt")" = 1 ] \
  && [ "$(grep -c '^FAIL figure cpu_busy_fraction ' "$d/out.txt")" = 1 ] \
  && [ "$(grep -c '^FAIL' "$d/out.txt")" = 2 ] && grep -qx 'VERDICT INCONCLUSIVE' "$d/out.txt"; then
  pass "lanes-judge: a figure missing from every try is one FAIL per figure"
else
  fail "lanes-judge missing figures" "exit $jrc; $(cat "$d/out.txt")"
fi

# Catches: a zero baseline cell raising a Python exception and printing no VERDICT.
z='"32/32|Q74|1": {"s3GetWireBytes": 0}, "32/32|Q74|2": {"s3GetWireBytes": 0}, "32/32|Q74|3": {"s3GetWireBytes": 0}'
judge_case "a zero-wire-byte baseline is FAIL" "{\"set\": {$z}}" 1 '^FAIL baseline Q74 median wire bytes 0 '
judge_case "a zero-wire-byte baseline ends in VERDICT INCONCLUSIVE" "{\"set\": {$z}}" 1 '^VERDICT INCONCLUSIVE$'
ze='"32/32|Q74|1": {"elapsed": 0}, "32/32|Q74|2": {"elapsed": 0}, "32/32|Q74|3": {"elapsed": 0}'
judge_case "a zero-elapsed baseline is FAIL" "{\"set\": {$ze}}" 1 '^FAIL baseline Q74 has no usable try'
judge_case "a zero-elapsed baseline ends in VERDICT INCONCLUSIVE" "{\"set\": {$ze}}" 1 '^VERDICT INCONCLUSIVE$'

# Catches: a prereg naming a cell that is not one of its cells.
for k in both_cell permits_cell partitions_cell; do
  sed "s|^$k = .*|$k = \"99/99\"|" "$LANES_PREREG_4" >"$TMP/lanes-prereg-bad.toml"
  d="$TMP/judge-case"
  rm -rf "$d"
  gen_tries "$d" '{}'
  jrc=0
  python3 -I "$KIT_SRC/lanes-judge" "$d" "$TMP/lanes-prereg-bad.toml" >"$d/out.txt" 2>&1 || jrc=$?
  if [ "$jrc" = 1 ] && grep -q "^FAIL prereg $k 99/99 is not one of its cells" "$d/out.txt" \
    && grep -qx 'VERDICT INCONCLUSIVE' "$d/out.txt"; then
    pass "lanes-judge: $k outside the cells is FAIL"
  else
    fail "lanes-judge $k outside cells" "exit $jrc; $(cat "$d/out.txt")"
  fi
done

# --- jq variable names -------------------------------------------------------

# Catches: a jq variable named after a jq keyword. jq 1.7 accepts one, jq 1.6
# and older do not compile the program, so the check reads the source text and
# does not depend on the host's jq version. The pattern is assembled so this
# file does not match itself.
jq_kw='and|or|not|if|then|elif|else|end|as|def|reduce|foreach|try|catch|label|import|include|__loc__'
jq_flags='--arg|--argjson|--slurpfile|--rawfile'
nm='[^[:alnum:]_]'
# One alternative per form: a keyword after a flag (bare or quoted), after "as"
# and a dollar sign, as a destructuring binding after "as" and a bracket or
# brace (the first bracket group on the line only), after "label", and as a
# parameter of "def". A name that sits on the line after its flag is not
# matched: the guard reads one line at a time, so it cannot see that form.
jq_pat="(${jq_flags})[[:space:]]+[\"']?(${jq_kw})[\"']?([[:space:]]|\$)"
jq_pat="${jq_pat}|(^|${nm})as[[:space:]]+[\$](${jq_kw})(${nm}|\$)"
jq_pat="${jq_pat}|(^|${nm})as[[:space:]]*[[{][^]}|]*[\$](${jq_kw})(${nm}|\$)"
jq_pat="${jq_pat}|(^|${nm})label[[:space:]]+[\$](${jq_kw})(${nm}|\$)"
jq_pat="${jq_pat}|(^|${nm})def[[:space:]]+[[:alnum:]_]+[[:space:]]*\\([^)]*[\$](${jq_kw})(${nm}|\$)"
# jq_kw_hits PATH...: the lines under PATH (recursively) that name a jq
# variable after a keyword in one of those forms. A keyword that only begins a
# longer name does not match. Exit status above 1 from grep is returned as is.
jq_kw_hits() {
  local rc=0 out
  out="$(grep -rnE -- "$jq_pat" "$@")" || rc=$?
  [ "$rc" -le 1 ] || return "$rc"
  [ -z "$out" ] || printf '%s\n' "$out"
}
kw_missing=""
for p in "$KIT_SRC" "$HERE/../ravel" "$HERE/../searchbench.test.sh" "$HERE/../check-hits"; do
  [ -e "$p" ] || kw_missing="$kw_missing $p"
done
kw_rc=0
kw_hits="$(jq_kw_hits "$KIT_SRC" "$HERE/../ravel" "$HERE/../searchbench.test.sh" "$HERE/../check-hits")" || kw_rc=$?
if [ -n "$kw_missing" ]; then
  fail "searchbench tree: no jq variable is named after a jq keyword" "missing path(s):$kw_missing"
elif [ "$kw_rc" -ne 0 ]; then
  fail "searchbench tree: no jq variable is named after a jq keyword" "grep exited $kw_rc"
elif [ -z "$kw_hits" ]; then
  pass "searchbench tree: no jq variable is named after a jq keyword"
else
  fail "searchbench tree: no jq variable is named after a jq keyword" "$kw_hits"
fi

# The guard fires: fixtures are built at run time so this file holds no hit.
kwd="$TMP/jq-kw-fixtures"
mkdir -p "$kwd"
for f in "--arg" "--argjson" "--slurpfile" "--rawfile"; do
  printf 'jq -n %s %s "$x" .\n' "$f" "end" >"$kwd/flag$f.txt"
done
printf '. as $%s | .\n' "try" >"$kwd/as.txt"
printf 'jq -n %s endpoint "$x" .\n' "--arg" >"$kwd/endpoint.txt"
printf '. as $%s | .\n' "tryit" >"$kwd/asname.txt"
printf '. as [$a, $%s] | .\n' "end" >"$kwd/destr-array.txt"
printf '. as {a: $%s} | .\n' "end" >"$kwd/destr-object.txt"
printf 'jq -n --arg "%s" "$x" .\n' "end" >"$kwd/quoted.txt"
printf "jq -n --argjson '%s' 1 .\n" "if" >"$kwd/quoted-single.txt"
printf 'label $%s | .\n' "end" >"$kwd/label.txt"
printf 'def f($%s): .;\n' "end" >"$kwd/def.txt"
printf 'def f(a; $%s): .;\n' "or" >"$kwd/def2.txt"
printf '. as [$a, $%s] | .\n' "endpoint" >"$kwd/destr-prefix.txt"
printf 'jq -n --arg "%s" "$x" .\n' "endpoint" >"$kwd/quoted-prefix.txt"
if [ "$(jq_kw_hits "$kwd/flag--arg.txt" | wc -l | tr -d ' ')" = 1 ] \
  && [ "$(jq_kw_hits "$kwd/flag--argjson.txt" | wc -l | tr -d ' ')" = 1 ] \
  && [ "$(jq_kw_hits "$kwd/flag--slurpfile.txt" | wc -l | tr -d ' ')" = 1 ] \
  && [ "$(jq_kw_hits "$kwd/flag--rawfile.txt" | wc -l | tr -d ' ')" = 1 ] \
  && [ "$(jq_kw_hits "$kwd/as.txt" | wc -l | tr -d ' ')" = 1 ]; then
  pass "jq keyword guard: a keyword after each flag form and after as is one hit"
else
  fail "jq keyword guard: fires" "a fixture gave no hit or more than one"
fi
kw_forms_ok=1
for f in destr-array destr-object quoted quoted-single label def def2; do
  [ "$(jq_kw_hits "$kwd/$f.txt" | wc -l | tr -d ' ')" = 1 ] || { kw_forms_ok=0; echo "no single hit for $f" >&2; }
done
if [ "$kw_forms_ok" = 1 ]; then
  pass "jq keyword guard: destructuring, quoted name, label and def parameter are one hit each"
else
  fail "jq keyword guard: forms" "a destructuring, quoted, label or def fixture gave no hit or more than one"
fi
if [ -z "$(jq_kw_hits "$kwd/endpoint.txt" "$kwd/asname.txt" "$kwd/destr-prefix.txt" "$kwd/quoted-prefix.txt")" ]; then
  pass "jq keyword guard: a name that only starts with a keyword gives no hit"
else
  fail "jq keyword guard: prefix" "endpoint, tryit or a prefixed name matched"
fi

# --- shell syntax ------------------------------------------------------------

for f in launch.sh fetch.sh teardown.sh box/run.sh lanes.sh kit.test.sh; do
  if bash -n "$KIT_SRC/$f"; then pass "bash -n $f"; else fail "bash -n $f" "syntax"; fi
done

echo
if [ "$fails" -ne 0 ]; then
  echo "kit.test.sh: $fails case(s) failed"
  exit 1
fi
echo "kit.test.sh: all cases passed"
