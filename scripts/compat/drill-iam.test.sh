#!/usr/bin/env bash
# Case suite of the role-policy helpers of the retention upgrade drill
# (scripts/compat/drill_iam.py and the drill_iam_* part of drill-lib.sh,
# ADR-5558 decision 2): the adapter on the shipped role files, the preflight on
# canned results, and the preflight's requests against a fake store on
# loopback that answers from a list. No RustFS, no container: whether a real
# store enforces the files is what
# .github/workflows/retention-upgrade-drill.yml asks.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
# shellcheck source=scripts/compat/drill-lib.sh
. "$HERE/drill-lib.sh"
ADAPT="$HERE/drill_iam.py"
OLD="$HERE/fixtures/iam-v0.39.0/maintain.json"
unset DRILL_MC

TMP=$(mktemp -d)
FAKE_PID=""
cleanup() {
  if [ -n "$FAKE_PID" ]; then
    kill "$FAKE_PID" 2> /dev/null || true
    wait "$FAKE_PID" 2> /dev/null || true
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT

pass=0
fail=0
ok() {
  pass=$((pass + 1))
  echo "ok   $1"
}
bad() {
  fail=$((fail + 1))
  echo "FAIL $1"
}

# --- the adapter -------------------------------------------------------------

# check_adapt.py IN OUT REMOVED BUCKET KMS_SID SID=KEY...: OUT is IN with only
# the named changes, and REMOVED lists exactly those. Every statement named
# here holds one condition key, so its Condition block is gone from OUT.
cat > "$TMP/check_adapt.py" << 'EOP'
import json, sys
src, out, removed, bucket, kms = sys.argv[1:6]
lost = dict(a.split("=") for a in sys.argv[6:])
a, b = json.load(open(src)), json.load(open(out))
want_lines = ["%s\tcondition-key\t%s" % kv for kv in lost.items()] + [kms + "\tstatement\tkms"]
got_lines = open(removed).read().splitlines()
assert sorted(got_lines) == sorted(want_lines), "removed list is %s" % got_lines
want = json.loads(json.dumps(a).replace("arn:aws:s3:::my-ravel-bucket", "arn:aws:s3:::" + bucket))
assert len([s for s in want["Statement"] if s["Sid"] == kms]) == 1
want["Statement"] = [s for s in want["Statement"] if s["Sid"] != kms]
for s in want["Statement"]:
    if s["Sid"] in lost:
        held = [k for keys in s.pop("Condition").values() for k in keys]
        assert held == [lost[s["Sid"]]], "%s holds %s" % (s["Sid"], held)
sids = [s["Sid"] for s in b["Statement"]]
assert sids == [s["Sid"] for s in want["Statement"]], "statements are %s" % sids
for w, g in zip(want["Statement"], b["Statement"]):
    assert g.get("Action") and g.get("Resource"), "%s lost its action or resource" % g["Sid"]
    assert w == g, "%s differs: %s" % (g["Sid"], g)
assert want == b
assert "my-ravel-bucket" not in json.dumps(b)
EOP

adapt_case() {
  local file=$1 what=$2
  shift 2
  if python3 "$ADAPT" adapt "$file" some-bucket "$TMP/out.json" > "$TMP/removed" 2> "$TMP/err" \
    && python3 "$TMP/check_adapt.py" "$file" "$TMP/out.json" "$TMP/removed" some-bucket "$@" 2> "$TMP/err"; then
    ok "adapt_removes_only_the_two_condition_keys_and_the_kms_statement: $what"
  else
    bad "adapt_removes_only_the_two_condition_keys_and_the_kms_statement: $what: $(tail -n 1 "$TMP/err")"
  fi
}
NONE=s3:if-none-match
MATCH=s3:if-match
MAINTAIN="MaintainTenantKms MaintainProvCreate=$NONE MaintainProvCas=$MATCH MaintainEncCreate=$NONE MaintainEncCas=$MATCH"
# shellcheck disable=SC2086  # MAINTAIN is a list of words
adapt_case "$ROOT/deploy/iam/maintain.json" "maintain" $MAINTAIN
# shellcheck disable=SC2086
adapt_case "$OLD" "maintain at v0.39.0" $MAINTAIN
adapt_case "$ROOT/deploy/iam/query.json" "query" QueryTenantKms QueryManifestCreate=$NONE QueryEncCreate=$NONE QueryEncCas=$MATCH
adapt_case "$ROOT/deploy/iam/gateway.json" "gateway" GatewayTenantKms GatewayProvCreate=$NONE \
  GatewayIpcryptMarkerCreate=$NONE GatewayEncCreate=$NONE GatewayEncCas=$MATCH
adapt_case "$ROOT/deploy/iam/admin.json" "admin" AdminTenantKms AdminProvCreate=$NONE AdminProvCas=$MATCH

# refused NAME WANT EDIT: maintain.json changed by EDIT (python, over the
# statements by Sid in s) exits 1, says every word of WANT, writes nothing.
refused() {
  local name=$1 want=$2 code=0 w
  python3 - "$ROOT/deploy/iam/maintain.json" "$TMP/edited.json" "$3" << 'EOP'
import json, sys
policy = json.load(open(sys.argv[1]))
s = {x["Sid"]: x for x in policy["Statement"]}
exec(sys.argv[3])
json.dump(policy, open(sys.argv[2], "w"))
EOP
  rm -f "$TMP/refused.json"
  python3 "$ADAPT" adapt "$TMP/edited.json" some-bucket "$TMP/refused.json" > "$TMP/removed" 2> "$TMP/err" || code=$?
  for w in $want; do
    grep -qF -- "$w" "$TMP/err" || code="$code, without $w"
  done
  if [ "$code" = 1 ] && [ ! -e "$TMP/refused.json" ]; then ok "$name"; else bad "$name: exit $code: $(cat "$TMP/err")"; fi
}
SSE=s3:x-amz-server-side-encryption
refused "adapt_refuses_a_file_with_another_unsupported_key: alone in a statement" "MaintainWrite $SSE" \
  "s['MaintainWrite']['Condition'] = {'StringEquals': {'$SSE': 'aws:kms'}}"
refused "adapt_refuses_a_file_with_another_unsupported_key: beside a key it removes" "MaintainEncCreate $SSE" \
  "s['MaintainEncCreate']['Condition']['StringEquals']['$SSE'] = 'aws:kms'"
refused "adapt_refuses_a_file_with_another_unsupported_key: in the KMS statement" "MaintainTenantKms kms:ViaService" \
  "s['MaintainTenantKms']['Condition'] = {'StringEquals': {'kms:ViaService': 'x'}}"

if python3 - "$OLD" "$ROOT/deploy/iam/maintain.json" 2> "$TMP/err" << 'EOP'
import json, sys
old, new = (json.load(open(p)) for p in sys.argv[1:])
s = {x["Sid"]: x for x in new["Statement"]}
s["MaintainList"]["Condition"]["StringLike"]["s3:prefix"].remove("t/*/l/cidx/*")
for sid in ("MaintainRead", "MaintainWrite", "MaintainDelete"):
    s[sid]["Resource"].remove("arn:aws:s3:::my-ravel-bucket/t/*/l/cidx/*")
s["MaintainList"]["Condition"]["StringLike"]["s3:prefix"].remove("sys/gateway/workers/*")
s["MaintainDelete"]["Resource"].remove("arn:aws:s3:::my-ravel-bucket/sys/gateway/workers/*")
for a, b in zip(old["Statement"], new["Statement"]):
    assert a == b, "%s differs by more than its known grants" % a["Sid"]
assert old == new, "the files differ outside the four cidx and two gateway record grants"
EOP
then
  ok "the_old_fixture_differs_from_head_by_the_known_grants"
else
  bad "the_old_fixture_differs_from_head_by_the_known_grants: $(tail -n 1 "$TMP/err")"
fi
if drill_check_pin "$OLD" "$DRILL_IAM_OLD_SHA256" > "$TMP/o"; then ok "the fixture is the pinned file"; else bad "fixture pin: $(cat "$TMP/o")"; fi
if [[ $DRILL_MC_IMAGE =~ @sha256:[0-9a-f]{64}$ ]]; then ok "the admin client image is pinned by digest"; else bad "unpinned $DRILL_MC_IMAGE"; fi

# --- the preflight on canned results -----------------------------------------

# What RustFS 1.0.0 answered on 2026-12-27, all sixteen rows.
cat > "$TMP/measured" << 'EOP'
01-old-maintain-list-cidx denied
02-old-maintain-list-l0 allowed
03-new-maintain-list-cidx allowed
04-old-maintain-get-cidx denied
05-new-maintain-get-cidx allowed
06-query-put-cidx denied
07-query-list-cidx allowed
08-new-maintain-put-cidx allowed
09-old-maintain-put-cidx denied
10-old-maintain-list-bucket denied
11-gateway-put-l0 allowed
12-gateway-put-cidx denied
13-admin-list-cidx allowed
14-admin-put-l0 denied
15-old-maintain-delete-cidx denied
16-root-get-cidx-after-delete allowed
EOP

RUNS=0
# canned RESULTS [SETUP]: the preflight with the store calls replaced by the
# lines of RESULTS, output in $TMP/o, state in $RUN. SETUP runs before it.
canned() {
  RUNS=$((RUNS + 1))
  RUN="$TMP/run$RUNS"
  (
    drill_iam_mc() { echo "called $*" >> "$TMP/mc.$RUNS"; }
    drill_iam_seed() { :; }
    drill_iam_calls() { cat "$CANNED"; }
    CANNED=$1
    export DRILL_S3_ENDPOINT=http://127.0.0.1:1 DRILL_S3_ACCESS_KEY=root DRILL_S3_SECRET_KEY=rootsecret
    eval "${2:-}"
    drill_iam_preflight "$RUN" some-bucket
  ) > "$TMP/o" 2>&1
}

# canned_fails NAME WANT RESULTS [SETUP]: that run exits 1 and prints WANT.
canned_fails() {
  local code=0
  canned "$3" "${4:-}" || code=$?
  if [ "$code" -eq 1 ] && grep -qxF -- "$2" "$TMP/o"; then ok "$1"; else bad "$1: exit $code, want 1 and '$2' in: $(cat "$TMP/o")"; fi
}

code=0
canned "$TMP/measured" || code=$?
rows=$(grep -c '^verdict call-' "$RUN/verdict" || true)
uniq=$(awk '$2 ~ /^call-/ && $3 == "pass" { print $2 }' "$RUN/verdict" | sort -u | wc -l)
if [ "$code" -eq 0 ] && [ "$rows" -eq 16 ] && [ "$uniq" -eq 16 ]; then
  ok "preflight_passes_on_the_measured_rows"
else
  bad "preflight_passes_on_the_measured_rows: exit $code, $rows rows, $uniq distinct: $(cat "$TMP/o")"
fi
n=$(grep -c '^verdict removed-.* pass ' "$RUN/verdict" || true)
if [ "$n" -eq 22 ]; then ok "the 22 removals are rows"; else bad "$n removal rows: $(cat "$RUN/verdict")"; fi

if [ -s "$TMP/mc.$RUNS" ]; then ok "a passing preflight ran the admin client"; else bad "no admin client call"; fi

sed 's/^\(01-.*\) denied$/\1 allowed/' "$TMP/measured" > "$TMP/c1"
canned_fails "preflight_fails_when_a_denied_call_is_allowed: row 1" "row call-01-old-maintain-list-cidx failed" "$TMP/c1"
sed 's/^\(03-.*\) allowed$/\1 denied/' "$TMP/measured" > "$TMP/c2"
canned_fails "preflight_fails_when_a_denied_call_is_allowed: row 3 denied" "row call-03-new-maintain-list-cidx failed" "$TMP/c2"
sed 's/^\(06-.*\) denied$/\1 error 403 SignatureDoesNotMatch/' "$TMP/measured" > "$TMP/c3"
canned_fails "a refusal that is not AccessDenied is not a denial" "row call-06-query-put-cidx failed" "$TMP/c3"
grep -v '^05-' "$TMP/measured" > "$TMP/c4"
canned_fails "preflight_fails_when_a_row_is_missing_or_repeated: missing" \
  "row call-05-new-maintain-get-cidx present 0 times (want exactly 1)" "$TMP/c4"
sed '/^05-/p' "$TMP/measured" > "$TMP/c5"
canned_fails "preflight_fails_when_a_row_is_missing_or_repeated: repeated" \
  "row call-05-new-maintain-get-cidx present 2 times (want exactly 1)" "$TMP/c5"
{
  cat "$TMP/measured"
  echo "99-other denied"
} > "$TMP/c6"
canned_fails "a row that is not in the list fails" "row call-99-other is not an expected row" "$TMP/c6"

# What stops the preflight before it asks the store for anything.
# An edited copy of query.json takes the place of the shipped one.
use_query="DRILL_IAM_USERS=\${DRILL_IAM_USERS/\$DRILL_LIB_DIR\\/..\\/..\\/deploy\\/iam\\/query.json/$TMP/query.json}"
untouched() {
  if [ -e "$TMP/mc.$RUNS" ]; then bad "$1: the admin client ran"; else ok "$1: the admin client did not run"; fi
}
python3 - "$ROOT/deploy/iam/query.json" "$TMP/query.json" << 'EOP'
import json, sys
p = json.load(open(sys.argv[1]))
next(s for s in p["Statement"] if s["Sid"] == "QueryWrite")["Condition"] = {"Null": {"s3:if-match": "false"}}
json.dump(p, open(sys.argv[2], "w"))
EOP
canned_fails "a removal that is not expected fails" "row removed-query:QueryWrite:s3:if-match is not an expected row" "$TMP/measured" "$use_query"
untouched "a removal that is not expected"
python3 - "$ROOT/deploy/iam/query.json" "$TMP/query.json" << 'EOP'
import json, sys
p = json.load(open(sys.argv[1]))
del next(s for s in p["Statement"] if s["Sid"] == "QueryEncCas")["Condition"]
json.dump(p, open(sys.argv[2], "w"))
EOP
canned_fails "an expected removal that did not happen fails" \
  "row removed-query:QueryEncCas:s3:if-match present 0 times (want exactly 1)" "$TMP/measured" "$use_query"
sed 's/cidx/cidy/' "$OLD" > "$TMP/unpinned.json"
echo >> "$TMP/unpinned.json"
code=0
canned "$TMP/measured" "DRILL_IAM_OLD_MAINTAIN=$TMP/unpinned.json" || code=$?
if [ "$code" -eq 1 ] && grep -q 'sha256 mismatch' "$TMP/o"; then ok "an old role file that is not the pinned one is refused"; else bad "pin: exit $code: $(cat "$TMP/o")"; fi
untouched "an old role file that is not the pinned one"

# --- the preflight against a fake store --------------------------------------

# Answers S3 calls from the deny list in $1, one "<user> <METHOD> <key or
# prefix>" per line, read on every request; writes its port to $2.
cat > "$TMP/fake_store.py" << 'EOP'
import http.server, os, re, sys, urllib.parse
deny_file, port_file = sys.argv[1:]
objects = {}


class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, code, body=""):
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body.encode())

    def handle_call(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        user = re.search(r"Credential=([^/]+)/", self.headers["Authorization"]).group(1)
        url = urllib.parse.urlparse(self.path)
        bucket, _, key = urllib.parse.unquote(url.path)[1:].partition("/")
        listing = self.command == "GET" and not key
        if listing:
            key = urllib.parse.parse_qs(url.query).get("prefix", [""])[0]
        with open(deny_file) as f:
            if "%s %s %s" % (user, self.command, key or "-") in f.read().splitlines():
                return self.reply(403, "<Error><Code>AccessDenied</Code></Error>")
        if listing:
            found = [k for b, k in objects if b == bucket and k.startswith(key)][:1]
            items = "".join("<Contents><Key>%s</Key></Contents>" % k for k in found)
            ns = "http://s3.amazonaws.com/doc/2006-03-01/"
            return self.reply(200, '<ListBucketResult xmlns="%s">%s</ListBucketResult>' % (ns, items))
        if self.command == "PUT":
            objects.update({(bucket, key): 1} if key else {})
        elif self.command == "DELETE":
            objects.pop((bucket, key), None)
            return self.reply(204)
        elif (bucket, key) not in objects:
            return self.reply(404, "<Error><Code>NoSuchKey</Code></Error>")
        self.reply(200)

    do_GET = do_PUT = do_DELETE = handle_call


server = http.server.HTTPServer(("127.0.0.1", 0), H)
with open(port_file + ".new", "w") as f:
    f.write(str(server.server_port))
os.rename(port_file + ".new", port_file)
server.serve_forever()
EOP
# An admin client that refuses a policy holding what the adapter has to remove,
# and records every other call.
cat > "$TMP/mc" << 'EOP'
#!/usr/bin/env bash
[ -n "$MC_HOST_drill" ] || exit 9
if [ "$2 $3" = "policy create" ] && grep -qE 's3:if-(none-)?match|kms:' "$6"; then
  echo "invalid key name"
  exit 1
fi
echo "$MC_HOST_drill ${*/#\/*\//}" >> "$MC_CALLS"
EOP
chmod +x "$TMP/mc"
T=$DRILL_IAM_T/l
cat > "$TMP/deny" << EOP
old-maintain GET $T/cidx/
old-maintain GET $T/cidx/one.cidx
query PUT $T/cidx/by-query.cidx
old-maintain PUT $T/cidx/by-old.cidx
old-maintain GET -
gateway PUT $T/cidx/by-gateway.cidx
admin PUT $T/l0/by-admin
old-maintain DELETE $T/cidx/one.cidx
EOP
python3 "$TMP/fake_store.py" "$TMP/deny" "$TMP/port" > "$TMP/fake.log" 2>&1 &
FAKE_PID=$!
for _ in $(seq 1 100); do
  [ -s "$TMP/port" ] && break
  sleep 0.1
done
[ -s "$TMP/port" ] || bad "the fake store did not start: $(cat "$TMP/fake.log")"

# fake_run DIR [BUCKET], in a shell of its own under errexit, as the workflow
# calls it.
fake_run() {
  DRILL_MC="$TMP/mc" MC_CALLS="$TMP/$1.mc" DRILL_S3_ENDPOINT="http://127.0.0.1:$(cat "$TMP/port")" \
    DRILL_S3_ACCESS_KEY=root DRILL_S3_SECRET_KEY=rootsecret \
    bash -euo pipefail -c '. "$1"; drill_iam_preflight "$2" "$3"' _ "$HERE/drill-lib.sh" "$TMP/$1" "${2:-$1}" > "$TMP/o" 2>&1
}
code=0
fake_run fake-good || code=$?
if [ "$code" -eq 0 ] && diff "$TMP/measured" "$TMP/fake-good/calls" > "$TMP/d"; then
  ok "the preflight passes against a store that answers as measured"
else
  bad "fake store: exit $code: $(cat "$TMP/d" "$TMP/o" "$TMP/fake.log")"
fi
got=$(grep ' query' "$TMP/fake-good.mc" | sed "s/$(cat "$TMP/fake-good/query.secret")/SECRET/")
host="http://root:rootsecret@127.0.0.1:$(cat "$TMP/port")"
want="$host admin user add drill query SECRET
$host admin policy create drill query query.policy.json
$host admin policy attach drill query --user query"
if [ "$got" = "$want" ]; then ok "a user is created with its policy attached"; else bad "admin calls: $got"; fi
code=0
fake_run fake-good || code=$?
if [ "$code" -eq 1 ] && grep -q 'not a new directory' "$TMP/o"; then ok "a second run in the same directory is refused"; else bad "reuse: exit $code: $(cat "$TMP/o")"; fi
code=0
fake_run fake-used fake-good || code=$?
if [ "$code" -eq 1 ] && grep -q 'bucket fake-good is not empty' "$TMP/o"; then ok "a bucket that holds an object is refused"; else bad "used bucket: exit $code: $(cat "$TMP/o")"; fi

: > "$TMP/deny"
code=0
fake_run fake-open || code=$?
if [ "$code" -eq 1 ] && [ "$(grep -c '^row call-.* failed$' "$TMP/o")" -eq 9 ]; then
  ok "a store that ignores policy fails the eight denied rows and the read after the DELETE"
else
  bad "a store that ignores policy: exit $code: $(cat "$TMP/o")"
fi

# A policy the store does not load stops the preflight before it makes a bucket.
printf '#!/bin/sh\necho "invalid key name: x"\nexit 1\n' > "$TMP/mc"
code=0
fake_run fake-refused || code=$?
if [ "$code" -eq 1 ] && grep -q '^verdict loaded-admin FAIL admin.json: invalid key name: x$' "$TMP/o" && [ ! -e "$TMP/fake-refused/calls" ]; then
  ok "a policy the store refuses is a failed row with the store's words"
else
  bad "a refused policy: exit $code: $(cat "$TMP/o")"
fi

echo "passed=$pass failed=$fail"
[ "$fail" -eq 0 ]
