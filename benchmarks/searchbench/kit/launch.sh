#!/usr/bin/env bash
# Launch one searchbench kit run (ADR-4991): one instance that builds Ravel at
# run.toml's ravel_sha, runs the upstream searchbench driver with this
# repository's adapter against S3, uploads its results and terminates.
#
# This is the only credentialed step. In order, it:
#   1. refuses a run.toml that `lib/sbkit.py check-run` refuses (an unknown
#      key is named), a region other than us-east-1, and a missing adapter
#      directory (benchmarks/searchbench/ravel, or SB_KIT_ADAPTER_DIR);
#   2. refuses an instance type whose `aws ec2 describe-instance-types`
#      architectures do not include arm64;
#   3. checks with `aws iam simulate-principal-policy` that the instance
#      profile's role may s3:GetObject, s3:PutObject and s3:DeleteObject on
#      data_bucket's objects, s3:ListBucket on data_bucket, s3:GetObject under
#      the run's in/ and s3:PutObject under its out/, refusing with the role's
#      name and the action otherwise;
#   4. uploads kit.tgz (box/run.sh, box/body_precheck.py, lib/sbkit.py, the
#      existing launch kit's lib/kit.py and the adapter directory, with a
#      SHA256SUMS sidecar),
#      kit.sha256 and the resolved run.toml (defaults filled in,
#      hits_reference left out) to s3://<bucket>/<prefix>/runs/<run-id>/in/;
#   5. writes the teardown record runs/<run-id>/teardown.json (instance id
#      still empty) and runs/<run-id>/run.toml locally, launches the
#      instance (--instance-initiated-shutdown-behavior terminate, IMDSv2
#      required, tagged ravel-searchbench-run=<run-id>), writes the instance
#      id into the local record and uploads it to in/teardown.json;
#   6. prints the run id, the instance id and the fetch and teardown
#      commands.
# A failure after run-instances terminates what it launched (any instance
# tagged with the run id, when run-instances itself failed) and exits 1, and
# nothing is printed on stdout.
#
# --dry-run runs the read-only aws calls (steps 2 and 3, the AMI lookup) and
# prints every call that changes something (uploads, run-instances,
# terminate-instances) on stderr after `DRY-RUN:` instead of running it, and
# the user-data between `DRY-RUN user-data:` and `DRY-RUN end user-data`. It
# writes its records and staged files under a temporary directory it names,
# not under runs/.
#
# SB_KIT_RUNS_DIR (default runs/ beside this script) and SB_KIT_ADAPTER_DIR
# relocate the local records and the adapter; kit.test.sh uses both.
#
# Exit codes:
#   0   the instance launched and both teardown records were written (or,
#       under --dry-run, every check passed and every command was printed)
#   1   an aws call failed; anything launched was terminated
#   64  bad usage, run.toml refused, instance type not arm64, a data_bucket
#       that is not empty, or no adapter directory; nothing was uploaded or
#       launched
#   65  the instance profile cannot be read or its role lacks an action
#       listed in step 3; nothing was uploaded or launched
set -euo pipefail

usage() {
  cat <<'EOF'
usage: benchmarks/searchbench/kit/launch.sh RUN_TOML [--dry-run]

Launches one searchbench kit run and exits; fetch.sh RUN_ID collects it and
teardown.sh RUN_ID removes the tenant's data. run.example.toml lists every key.

  --dry-run   run the read-only checks, print every changing aws call
  --help      this text
EOF
}

die64() {
  echo "launch: $*" >&2
  exit 64
}

KIT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$KIT_DIR/../../.." && pwd)"
ADAPTER_DIR="${SB_KIT_ADAPTER_DIR:-$REPO_ROOT/benchmarks/searchbench/ravel}"
RUNS_DIR="${SB_KIT_RUNS_DIR:-$KIT_DIR/runs}"
ROOT_GB=30
AMI_PARAM=/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64
ADAPTER_VERBS="benchmark.sh install start stop check load query data-size"

DRY_RUN=0
RUN_TOML=""
while [ $# -gt 0 ]; do
  case "$1" in
    --help|-h) usage; exit 0 ;;
    --dry-run) DRY_RUN=1 ;;
    -*) usage >&2; die64 "unknown argument: $1" ;;
    *) [ -z "$RUN_TOML" ] || die64 "one run.toml only"; RUN_TOML="$1" ;;
  esac
  shift
done
[ -n "$RUN_TOML" ] || { usage >&2; die64 "missing RUN_TOML"; }
[ -f "$RUN_TOML" ] || die64 "no such file: $RUN_TOML"
command -v python3 >/dev/null || die64 "python3 is required"
# The kit.py lib/sbkit.py imports (beside it, else the existing launch kit's).
BASE_KIT_PY="$(python3 -B -c 'import sys; sys.path.insert(0, sys.argv[1]); import sbkit; print(sbkit.base.__file__)' "$KIT_DIR/lib")" \
  || die64 "lib/sbkit.py cannot import the kit.py it parses TOML with"

sbkit() {
  python3 -B "$KIT_DIR/lib/sbkit.py" "$@"
}

toml() {
  sbkit get "$RUN_TOML" "$1"
}

toml_opt() {
  sbkit get "$RUN_TOML" "$1" 2>/dev/null || true
}

sbkit check-run "$RUN_TOML" || die64 "run.toml refused"

RAVEL_SHA="$(toml ravel_sha)"
DATASET="$(toml dataset)"
REGION="$(toml region)"
BUCKET="$(toml bucket)"
PREFIX="$(toml prefix)"
DATA_BUCKET="$(toml data_bucket)"
PROFILE="$(toml instance_profile)"
INSTANCE_TYPE="$(toml instance_type)"
MAX_HOURS="$(toml max_hours)"
TENANT="$(toml tenant)"
AMI="$(toml_opt ami)"
SUBNET="$(toml_opt subnet)"
SECURITY_GROUP="$(toml_opt security_group)"
KEY_NAME="$(toml_opt key_name)"

[ -d "$ADAPTER_DIR" ] || die64 "no adapter directory at $ADAPTER_DIR (benchmarks/searchbench/ravel, issue #4993)"
for verb in $ADAPTER_VERBS; do
  [ -f "$ADAPTER_DIR/$verb" ] || die64 "adapter $ADAPTER_DIR has no $verb"
done

if command -v sha256sum >/dev/null; then
  sha256() { sha256sum "$@"; }
else
  sha256() { shasum -a 256 "$@"; }
fi

RUN_ID="searchbench-$(date -u +%Y%m%dT%H%M%SZ)-$$-$RANDOM"
RUN_URI="s3://$BUCKET/$PREFIX/runs/$RUN_ID"
echo "launch: run id $RUN_ID" >&2

# run CMD...: a call that changes something. Under --dry-run it is printed on
# stderr and succeeds.
run() {
  if [ "$DRY_RUN" = 1 ]; then
    { printf 'DRY-RUN:'; printf ' %q' "$@"; printf '\n'; } >&2
    return 0
  fi
  "$@"
}

# capture PLACEHOLDER CMD...: CMD's stdout for a changing call, or under
# --dry-run the command on stderr and PLACEHOLDER on stdout.
capture() {
  local placeholder="$1"
  shift
  if [ "$DRY_RUN" = 1 ]; then
    { printf 'DRY-RUN:'; printf ' %q' "$@"; printf '\n'; } >&2
    printf '%s\n' "$placeholder"
    return 0
  fi
  "$@"
}

STAGE="$(mktemp -d "${TMPDIR:-/tmp}/searchbench-kit.XXXXXX")"
if [ "$DRY_RUN" = 1 ]; then
  RECORD_DIR="$STAGE/runs/$RUN_ID"
else
  RECORD_DIR="$RUNS_DIR/$RUN_ID"
fi
LAUNCHED=""
LAUNCH_ATTEMPTED=0
LAUNCH_OK=0

cleanup() {
  local code=$?
  trap - EXIT
  if [ "$LAUNCH_OK" != 1 ] && [ "$LAUNCH_ATTEMPTED" = 1 ]; then
    if [ -z "$LAUNCHED" ] && [ "$DRY_RUN" != 1 ]; then
      LAUNCHED="$(aws ec2 describe-instances --region "$REGION" \
        --filters "Name=tag:ravel-searchbench-run,Values=$RUN_ID" \
        --query 'Reservations[].Instances[].InstanceId' --output text 2>/dev/null || true)"
      [ "$LAUNCHED" != None ] || LAUNCHED=""
    fi
    if [ -n "$LAUNCHED" ]; then
      echo "launch: terminating $LAUNCHED after the failed launch" >&2
      # shellcheck disable=SC2086 # LAUNCHED is a space-separated list of ids
      run aws ec2 terminate-instances --region "$REGION" --instance-ids $LAUNCHED --output text >/dev/null || true
    fi
    [ "$code" -ne 0 ] || code=1
  fi
  case "$code" in
    0|64|65) ;;
    *) code=1 ;;
  esac
  if [ "$DRY_RUN" = 1 ]; then
    echo "launch: staged files and records kept in $STAGE" >&2
  else
    rm -rf "$STAGE"
  fi
  exit "$code"
}
trap cleanup EXIT

# Read-only checks: these run under --dry-run too.
ARCHES="$(aws ec2 describe-instance-types --region "$REGION" --instance-types "$INSTANCE_TYPE" \
  --query 'InstanceTypes[0].ProcessorInfo.SupportedArchitectures' --output text)" \
  || { echo "launch: cannot describe instance type $INSTANCE_TYPE" >&2; exit 1; }
case " $(printf '%s' "$ARCHES" | tr '\t\n' '  ') " in
  *" arm64 "*) ;;
  *) die64 "instance_type $INSTANCE_TYPE is not arm64 (describe-instance-types says '$ARCHES')" ;;
esac

ROLE_ARN="$(aws iam get-instance-profile --instance-profile-name "$PROFILE" \
  --query 'InstanceProfile.Roles[0].Arn' --output text)" \
  || { echo "launch: cannot read instance profile $PROFILE (missing, or this principal may not read it)" >&2; exit 65; }
[[ "$ROLE_ARN" =~ ^arn:aws[a-z-]*:iam::[0-9]+:role/ ]] \
  || { echo "launch: instance profile $PROFILE has no role (got '$ROLE_ARN')" >&2; exit 65; }
for check in \
  "s3:GetObject arn:aws:s3:::$DATA_BUCKET/*" \
  "s3:PutObject arn:aws:s3:::$DATA_BUCKET/*" \
  "s3:DeleteObject arn:aws:s3:::$DATA_BUCKET/*" \
  "s3:ListBucket arn:aws:s3:::$DATA_BUCKET" \
  "s3:GetObject arn:aws:s3:::$BUCKET/$PREFIX/runs/$RUN_ID/in/*" \
  "s3:PutObject arn:aws:s3:::$BUCKET/$PREFIX/runs/$RUN_ID/out/*"; do
  action="${check%% *}"
  resource="${check#* }"
  decision="$(aws iam simulate-principal-policy --policy-source-arn "$ROLE_ARN" \
    --action-names "$action" --resource-arns "$resource" \
    --query 'EvaluationResults[0].EvalDecision' --output text)" || decision="(simulate-principal-policy failed)"
  if [ "$decision" != allowed ]; then
    echo "launch: role $ROLE_ARN (instance profile $PROFILE) lacks $action on $resource: simulate-principal-policy says '$decision'" >&2
    exit 65
  fi
done

# One data bucket per run: teardown.sh empties the whole bucket, so a bucket
# holding another run's tenant would lose it to this run's teardown.
DATA_KEYS="$(aws s3api list-objects-v2 --region "$REGION" --bucket "$DATA_BUCKET" --max-keys 1 \
  --query KeyCount --output text)" || { echo "launch: cannot list s3://$DATA_BUCKET/" >&2; exit 1; }
if [ "$DATA_KEYS" != 0 ]; then
  echo "launch: data_bucket $DATA_BUCKET is not empty; each run needs its own empty data bucket (teardown.sh empties it)" >&2
  exit 64
fi

if [ -z "$AMI" ]; then
  AMI="$(aws ssm get-parameter --region "$REGION" --name "$AMI_PARAM" \
    --query Parameter.Value --output text)" || { echo "launch: cannot read $AMI_PARAM" >&2; exit 1; }
fi
[[ "$AMI" =~ ^ami-[0-9a-f]+$ ]] || { echo "launch: no AMI id from $AMI_PARAM: '$AMI'" >&2; exit 1; }
ROOT_DEVICE="$(aws ec2 describe-images --region "$REGION" --image-ids "$AMI" \
  --query 'Images[0].RootDeviceName' --output text)" || { echo "launch: cannot describe $AMI" >&2; exit 1; }
[[ "$ROOT_DEVICE" =~ ^/dev/[a-z0-9]+$ ]] || { echo "launch: $AMI has no root device name: '$ROOT_DEVICE'" >&2; exit 1; }

# Stage the kit.
mkdir -p "$STAGE/kit/box" "$STAGE/kit/lib" "$STAGE/in" "$RECORD_DIR"
cp "$KIT_DIR/box/run.sh" "$STAGE/kit/box/run.sh"
cp "$KIT_DIR/box/body_precheck.py" "$STAGE/kit/box/body_precheck.py"
cp "$KIT_DIR/lib/sbkit.py" "$STAGE/kit/lib/sbkit.py"
cp "$BASE_KIT_PY" "$STAGE/kit/lib/kit.py"
cp -R "$ADAPTER_DIR" "$STAGE/kit/adapter"
rm -rf "$STAGE/kit/adapter/results" "$STAGE/kit/adapter/__pycache__"
(cd "$STAGE/kit" && find . -type f | LC_ALL=C sort >"$STAGE/kit-files") \
  || { echo "launch: cannot list the staged kit files" >&2; exit 1; }
while read -r f; do
  (cd "$STAGE/kit" && sha256 "$f") || { echo "launch: cannot hash kit file $f" >&2; exit 1; }
done <"$STAGE/kit-files" >"$STAGE/SHA256SUMS"
mv "$STAGE/SHA256SUMS" "$STAGE/kit/SHA256SUMS"
COPYFILE_DISABLE=1 tar -czf "$STAGE/in/kit.tgz" -C "$STAGE" kit
sbkit resolved-run "$RUN_TOML" "$STAGE/in/run.toml" \
  || { echo "launch: cannot write the resolved run.toml" >&2; exit 1; }
(cd "$STAGE/in" && sha256 kit.tgz run.toml >kit.sha256)
KIT_TGZ_SHA="$(sed -n 's/^\([0-9a-f]\{64\}\)  kit\.tgz$/\1/p' "$STAGE/in/kit.sha256")"
RUN_TOML_SHA="$(sed -n 's/^\([0-9a-f]\{64\}\)  run\.toml$/\1/p' "$STAGE/in/kit.sha256")"
[ -n "$KIT_TGZ_SHA" ] && [ -n "$RUN_TOML_SHA" ] \
  || { echo "launch: cannot read the kit.tgz and run.toml digests" >&2; exit 1; }

for f in kit.tgz kit.sha256 run.toml; do
  run aws s3 cp --region "$REGION" --only-show-errors "$STAGE/in/$f" "$RUN_URI/in/$f" \
    || { echo "launch: upload of $f failed" >&2; exit 1; }
done

# write_record INSTANCE_ID: the teardown record, locally.
write_record() {
  printf '{"run_id": "%s", "instance_id": "%s", "region": "%s", "bucket": "%s", "prefix": "%s", "data_bucket": "%s", "tenant": "%s", "dataset": "%s", "ravel_sha": "%s"}\n' \
    "$RUN_ID" "$1" "$REGION" "$BUCKET" "$PREFIX" "$DATA_BUCKET" "$TENANT" "$DATASET" "$RAVEL_SHA" \
    >"$RECORD_DIR/teardown.json.tmp" && mv "$RECORD_DIR/teardown.json.tmp" "$RECORD_DIR/teardown.json"
}
cp "$RUN_TOML" "$RECORD_DIR/run.toml" || { echo "launch: cannot copy run.toml to $RECORD_DIR" >&2; exit 1; }
write_record "" || { echo "launch: cannot write $RECORD_DIR/teardown.json" >&2; exit 1; }

USER_DATA="$(cat <<EOF
#!/bin/bash
# searchbench kit run $RUN_ID. The watchdog comes first: whatever happens
# next, the box powers off (and so terminates) after $MAX_HOURS hours.
shutdown -h +$((MAX_HOURS * 60))
KIT=/root/kit
IN=$RUN_URI/in
OUT=$RUN_URI/out
REGION=$REGION
mkdir -p "\$KIT/in"
exec >>"\$KIT/user-data.log" 2>&1
fail() {
  printf 'FAILED step=user-data %s\n' "\$1" >"\$KIT/FAILED"
  aws s3 cp --region "\$REGION" --only-show-errors "\$KIT/FAILED" "\$OUT/FAILED"
  shutdown -h now
  exit 1
}
for f in kit.tgz run.toml; do
  aws s3 cp --region "\$REGION" --only-show-errors "\$IN/\$f" "\$KIT/in/\$f" || fail "download \$f"
done
printf '%s  %s\n' $KIT_TGZ_SHA kit.tgz $RUN_TOML_SHA run.toml >"\$KIT/in/kit.sha256" || fail "write kit.sha256"
(cd "\$KIT/in" && sha256sum -c kit.sha256) || fail "sha256 check of kit.tgz and run.toml"
tar -xzf "\$KIT/in/kit.tgz" -C "\$KIT" || fail "untar kit.tgz"
(cd "\$KIT/kit" && sha256sum -c SHA256SUMS) || fail "sha256 check of the kit files"
cp "\$KIT/in/run.toml" "\$KIT/run.toml" || fail "copy run.toml"
printf '%s\n' $RUN_ID >"\$KIT/RUN_ID" || fail "write RUN_ID"
nohup bash "\$KIT/kit/box/run.sh" >"\$KIT/run.log" 2>&1 &
EOF
)"
if [ "$DRY_RUN" = 1 ]; then
  { echo "DRY-RUN user-data:"; printf '%s\n' "$USER_DATA"; echo "DRY-RUN end user-data"; } >&2
fi

NET_ARGS=()
[ -z "$SUBNET" ] || NET_ARGS+=(--subnet-id "$SUBNET")
[ -z "$SECURITY_GROUP" ] || NET_ARGS+=(--security-group-ids "$SECURITY_GROUP")
[ -z "$KEY_NAME" ] || NET_ARGS+=(--key-name "$KEY_NAME")

LAUNCH_ATTEMPTED=1
INSTANCE_ID="$(capture i-dryrun0000000000 aws ec2 run-instances --region "$REGION" \
  --client-token "$RUN_ID" \
  --image-id "$AMI" --instance-type "$INSTANCE_TYPE" --count 1 \
  ${NET_ARGS[@]+"${NET_ARGS[@]}"} \
  --iam-instance-profile "Name=$PROFILE" \
  --instance-initiated-shutdown-behavior terminate \
  --metadata-options HttpTokens=required,HttpEndpoint=enabled \
  --user-data "$USER_DATA" \
  --block-device-mappings "DeviceName=$ROOT_DEVICE,Ebs={VolumeSize=$ROOT_GB,VolumeType=gp3,DeleteOnTermination=true}" \
  --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=ravel-searchbench-kit},{Key=ravel-searchbench-run,Value=$RUN_ID},{Key=ravel-commit,Value=$RAVEL_SHA}]" \
  --query 'Instances[0].InstanceId' --output text)" \
  || { echo "launch: run-instances failed" >&2; exit 1; }
[[ "$INSTANCE_ID" =~ ^i-[0-9a-z]+$ ]] || { echo "launch: run-instances returned no instance id: '$INSTANCE_ID'" >&2; exit 1; }
LAUNCHED="$INSTANCE_ID"

write_record "$INSTANCE_ID" || { echo "launch: cannot write the instance id into $RECORD_DIR/teardown.json" >&2; exit 1; }
run aws s3 cp --region "$REGION" --only-show-errors "$RECORD_DIR/teardown.json" "$RUN_URI/in/teardown.json" \
  || { echo "launch: upload of teardown.json failed" >&2; exit 1; }
LAUNCH_OK=1

printf 'run id:      %s\n' "$RUN_ID"
printf 'instance:    %s (%s, %s, %s)\n' "$INSTANCE_ID" "$INSTANCE_TYPE" "$REGION" "$DATASET"
printf 'record:      %s/teardown.json\n' "$RECORD_DIR"
printf 'out prefix:  %s/out/\n' "$RUN_URI"
printf 'fetch:       %s %s\n' "$KIT_DIR/fetch.sh" "$RUN_ID"
printf 'teardown:    %s %s   (add --yes to delete)\n' "$KIT_DIR/teardown.sh" "$RUN_ID"
