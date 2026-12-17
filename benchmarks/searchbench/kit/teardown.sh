#!/usr/bin/env bash
# Remove what a searchbench kit run leaves behind (ADR-4991): the tenant's
# objects in data_bucket, and the instance if it is still running.
#
# It reads the run's local record, runs/<run-id>/teardown.json, written by
# launch.sh. Without --yes it lists data_bucket and prints the object count
# and bytes it would delete and the instance's state, deletes nothing and
# exits 0. With --yes it runs `aws s3 rm --recursive` on data_bucket's objects
# and terminates the instance unless it is already shutting down or
# terminated. It never deletes a bucket, and refuses a record whose
# data_bucket equals bucket, so the run prefix is never touched.
#
# SB_KIT_RUNS_DIR (default runs/ beside this script) relocates the records.
#
# Exit codes:
#   0   printed the plan (no --yes), or deleted and terminated (--yes)
#   1   an aws call failed
#   64  bad usage, no local record, or a record whose data_bucket is bucket
set -uo pipefail

usage() {
  cat <<'EOF'
usage: benchmarks/searchbench/kit/teardown.sh RUN_ID [--yes]

Without --yes: print what would be deleted. With --yes: empty the run's
data_bucket and terminate its instance if still running.
EOF
}

KIT_DIR="$(cd "$(dirname "$0")" && pwd)"
RUNS_DIR="${SB_KIT_RUNS_DIR:-$KIT_DIR/runs}"

YES=0
RUN_ID=""
while [ $# -gt 0 ]; do
  case "$1" in
    --help|-h) usage; exit 0 ;;
    --yes) YES=1 ;;
    -*) usage >&2; exit 64 ;;
    *) [ -z "$RUN_ID" ] || { usage >&2; exit 64; }; RUN_ID="$1" ;;
  esac
  shift
done
[ -n "$RUN_ID" ] || { usage >&2; exit 64; }
[[ "$RUN_ID" =~ ^searchbench-[0-9TZ-]+$ ]] || { echo "teardown: '$RUN_ID' is not a run id" >&2; exit 64; }
RECORD="$RUNS_DIR/$RUN_ID/teardown.json"
[ -f "$RECORD" ] || { echo "teardown: no record at $RECORD" >&2; exit 64; }

field() {
  python3 -B -c 'import json, sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$RECORD" "$1"
}

REGION="$(field region)" || exit 64
BUCKET="$(field bucket)" || exit 64
DATA_BUCKET="$(field data_bucket)" || exit 64
INSTANCE_ID="$(field instance_id)" || exit 64
[[ "$DATA_BUCKET" =~ ^[a-z0-9][a-z0-9.-]+$ ]] || { echo "teardown: record has no data_bucket: '$DATA_BUCKET'" >&2; exit 64; }
[ "$DATA_BUCKET" != "$BUCKET" ] || { echo "teardown: data_bucket is the runs bucket $BUCKET; refusing" >&2; exit 64; }

LISTING="$(mktemp)"
trap 'rm -f "$LISTING"' EXIT
aws s3 ls --region "$REGION" --recursive --summarize "s3://$DATA_BUCKET/" >"$LISTING" \
  || { echo "teardown: cannot list s3://$DATA_BUCKET/" >&2; exit 1; }
OBJECTS="$(awk '/Total Objects:/ { print $3 }' "$LISTING")"
BYTES="$(awk '/Total Size:/ { print $3 }' "$LISTING")"
[[ "$OBJECTS" =~ ^[0-9]+$ ]] && [[ "$BYTES" =~ ^[0-9]+$ ]] \
  || { echo "teardown: the listing of s3://$DATA_BUCKET/ has no object total" >&2; exit 1; }

STATE=none
if [ -z "$INSTANCE_ID" ]; then
  INSTANCE_ID="$(aws ec2 describe-instances --region "$REGION" \
    --filters "Name=tag:ravel-searchbench-run,Values=$RUN_ID" \
    --query 'Reservations[0].Instances[0].InstanceId' --output text)" \
    || { echo "teardown: cannot look up the run's instance" >&2; exit 1; }
  [[ "$INSTANCE_ID" =~ ^i-[0-9a-z]+$ ]] || INSTANCE_ID=""
fi
if [ -n "$INSTANCE_ID" ]; then
  STATE="$(aws ec2 describe-instances --region "$REGION" --instance-ids "$INSTANCE_ID" \
    --query 'Reservations[0].Instances[0].State.Name' --output text)" \
    || { echo "teardown: cannot describe $INSTANCE_ID" >&2; exit 1; }
fi

printf 'run:       %s\n' "$RUN_ID"
printf 'data:      s3://%s/  %s objects, %s bytes\n' "$DATA_BUCKET" "$OBJECTS" "$BYTES"
printf 'instance:  %s (%s)\n' "${INSTANCE_ID:-none}" "$STATE"

if [ "$YES" != 1 ]; then
  echo "teardown: nothing deleted; rerun with --yes to delete those objects and terminate a running instance"
  exit 0
fi

# The instance first: a delete that fails must not leave a box running.
case "$STATE" in
  pending|running|stopping|stopped)
    aws ec2 terminate-instances --region "$REGION" --instance-ids "$INSTANCE_ID" --output text >/dev/null \
      || { echo "teardown: terminating $INSTANCE_ID failed" >&2; exit 1; }
    echo "teardown: terminated $INSTANCE_ID"
    ;;
esac
if [ "$OBJECTS" -gt 0 ]; then
  aws s3 rm --region "$REGION" --only-show-errors --recursive "s3://$DATA_BUCKET/" \
    || { echo "teardown: deleting the objects in s3://$DATA_BUCKET/ failed" >&2; exit 1; }
  echo "teardown: deleted $OBJECTS objects ($BYTES bytes) from s3://$DATA_BUCKET/"
fi
exit 0
