#!/usr/bin/env bash
# Case suite of the retention upgrade drill
# (scripts/compat/retention-upgrade-drill.sh, retention_drill.py,
# drill-faketime-run.sh): the verdict phase on canned runs, the step order, the
# client against a fake server on loopback. No store, no container, no ravel
# binary, no libfaketime.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
# shellcheck source=scripts/compat/drill-lib.sh
. "$HERE/drill-lib.sh"
DRILL="$HERE/retention-upgrade-drill.sh"
JUDGE="$HERE/retention_drill.py"
SHIPPED_RULES="$ROOT/deploy/prometheus/ravel.rules.yaml"

TMP=$(mktemp -d)
FAKE_PID=""
cleanup() {
  if [ -n "$FAKE_PID" ]; then kill -KILL -- "-$FAKE_PID" 2> /dev/null || true; fi
  rm -rf "${TMP:?}"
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
has() {
  if grep -qF -- "$2" "$1"; then ok "$3"; else bad "$3: no '$2' in: $(cat "$1")"; fi
}

bash "$DRILL" plan --leg walk > "$TMP/walk.steps"
bash "$DRILL" plan --leg corrected > "$TMP/corrected.steps"

# Canned records of a passing run, changed by EDIT, python run with:
#   keys    {listing name: set of keys}
#   scrapes {name: [server time, {site: count}]}
#   logs    {server name: [line]}
#   clock   [[step, process, offset, moved]]
#   probe   what the store answered to the old role's LIST
#   P, H    the hashes of the plain and the held tenant
cat > "$TMP/canned.py" << 'EOP'
import os, sys
leg, out, steps_file, edit = sys.argv[1:5]
P, H = "ab" * 16, "cd" * 16
steps = [s.split() for s in open(steps_file).read().splitlines()]
T0 = 1_800_000_000


def key(t, rest):
    return "t/%s/l/%s" % (t, rest)


U = "11111111-2222-4333-8444-55555555555%d.1.00000000000000000001"
X1, X2 = (key(P, "c/0001/20270115T08/%s.cmt" % (U % n)) for n in (1, 2))
XD1, XD2 = (key(P, "l0/0001/%s.0123456789abcdef.rseg" % (U % n)) for n in (1, 2))
XR, XP = key(P, "c/0001/20270115T08/l1.0123456789abcdef.cmt"), key(P, "l1/0001/20270115T08/a.0000.b.rseg")
Y, YD = key(P, "c/0001/20270115T10/%s.cmt" % (U % 3)), key(P, "l0/0001/%s.0123456789abcdef.rseg" % (U % 3))
K, KD = key(P, "c/0001/20270116T23/%s.cmt" % (U % 4)), key(P, "l0/0001/%s.0123456789abcdef.rseg" % (U % 4))
HC, HD = key(H, "c/0001/20270115T08/%s.cmt" % (U % 5)), key(H, "l0/0001/%s.0123456789abcdef.rseg" % (U % 5))
HOLD = "t/%s/u/c/0000/20270115T08/x.cmt" % H
TOMBS = {key(P, "c/0001/20270115T08/retire.tmb"), key(P, "c/0001/20270115T10/retire.tmb")}
MARKS = {key(P, "maint/unn/0001/20270115T08/retire.unn"), key(P, "maint/unn/0001/20270115T10/retire.unn")}
HT, HM = key(H, "c/0001/20270115T08/retire.tmb"), key(H, "maint/unn/0001/20270115T08/retire.unn")
HELD = {HC, HD, HOLD}
OLDS = {XR, XP, Y, YD}

keys = {"written": {X1, X2, XD1, XD2} | HELD, "expiring": OLDS | HELD, "phase-old": OLDS | {K, KD} | HELD}
keys["expiry"] = keys["phase-old"] | TOMBS | {HT}
keys["horizon"] = keys["expiry"] | MARKS | {HM}
AFTER = {K, KD, HT, HM} | HELD
if leg == "walk":
    keys["phase-old-retention"] = set(keys["horizon"])
    keys["phase-upgrade-refused"] = AFTER | TOMBS | MARKS
    keys["phase-access-returns"] = set(AFTER)
else:
    keys["phase-corrected"] = set(AFTER)

clock, offset, last = [], 0, 0
for s in steps:
    if s[0] == "jump":
        offset += int(s[2])
        last = T0 + offset
    elif s[0] == "proof":
        for process in ["store"] + s[2:]:
            clock.append([s[1], process, offset, offset])


def line(level, msg, tenant, shard, rest):
    return "2027-01-19T00:00:00Z %s ravel_server::maintain: maintenance: %s tenant=%s signal=Logs shard=%d %s" % (
        level, msg, tenant, shard, rest)


def done(tenant, shard, retired, blocked=0):
    return line("INFO", "retention + compaction pass complete", tenant, shard,
                "retired=%d compacted=0 blocked_by_pinned_window=%d unnamed_markers_written=0" % (retired, blocked))


def denied(tenant, shard):
    return line("WARN", "retention/compaction pass failed; retried next tick", tenant, shard, "error=access denied: List")


def swept(tenant, shard):
    return line("INFO", "sweep pass complete", tenant, shard, "deleted=0")


def sweep_failed(tenant, shard):
    return line("WARN", "sweep pass failed; retried next tick", tenant, shard, "error=access denied: List")


SWEPT = [swept(t, s) for t in (P, H) for s in (0, 1, 2)]


probe = "denied"
if leg == "walk":
    logs = {
        "old-window": [denied(P, 1), denied(H, 1), done(P, 0, 0)],
        "refused": [done(P, 0, 0), done(P, 1, 2), done(P, 2, 0), done(H, 1, 1)],
        "returns": [done(P, 1, 2), done(H, 1, 1)] + SWEPT,
    }
    scrapes = {
        "refused.before": [last + 40, {"retention": 0, "sweep": 0, "gc": 0}],
        "refused.after": [last + 62, {"retention": 2, "sweep": 6, "gc": 0}],
        "returns.after": [last + 90, {"retention": 0, "sweep": 0, "gc": 0}],
    }
else:
    logs = {n: [done(P, 1, 2), done(H, 1, 1)] + SWEPT for n in ("expiry", "horizon", "window")}
    scrapes = {n + ".after": [last, {"retention": 0, "sweep": 0, "gc": 0}] for n in logs}
stamps = ["stamp old_server pinned sha256=x", "stamp old_cli pinned sha256=y"]
policy = ["verdict call-1 pass", "verdict call-2 pass"]

exec(edit)


def save(name, lines):
    with open(os.path.join(out, name), "w") as f:
        f.writelines(s + "\n" for s in lines)


os.mkdir(out + "/policy")
save("policy/verdict", policy)
save("stamps", stamps)
save("steps", [" ".join(s) for s in steps])
save("plain.hash", [P])
save("held.hash", [H])
save("last-jump", [str(last)])
save("clock", [" ".join(map(str, c)) for c in clock])
save("list-probe", [probe])
for name, listing in keys.items():
    save("keys." + name, [k + "\t2027-01-15T08:00:00.000Z\t10" for k in sorted(listing)])
for name, lines in logs.items():
    save(name + ".log", lines)
for name, (at, counts) in scrapes.items():
    save("scrape." + name, ["# at %d" % at] + [
        'ravel_maintain_count_index_list_refused_total{mode="maintain",signal="%s",site="%s"} %d' % (sig, site, n)
        for sig, sites in (("metrics", dict.fromkeys(counts, 0)), ("logs", counts)) for site, n in sites.items()])
EOP

RULES=$SHIPPED_RULES
# verdict LEG EDIT [STEPS]: the shipped verdict phase on a canned run, its
# output in $TMP/o and its exit code in CODE.
verdict() {
  rm -rf "${TMP:?}/run"
  mkdir -p "$TMP/run/$1"
  python3 "$TMP/canned.py" "$1" "$TMP/run/$1" "${3:-$TMP/$1.steps}" "$2"
  CODE=0
  DRILL_RUN="$TMP/run" DRILL_RULES="$RULES" bash "$DRILL" verdict --leg "$1" > "$TMP/o" 2>&1 || CODE=$?
}

# case_rows LEG "FAILED ROWS" NAME EDIT [STEPS]: exactly the named rows fail,
# and with them the drill.
case_rows() {
  local leg=$1 want=$2 name=$3 got code=1
  verdict "$leg" "$4" "${5:-}"
  got=$(awk '$1 == "verdict" && $3 != "pass" { print $2 }' "$TMP/o" | sort | paste -sd' ')
  [ -n "$want" ] || code=0
  if [ "$got" = "$want" ] && [ "$CODE" -eq "$code" ]; then
    ok "$leg: $name"
  else
    bad "$leg: $name: exit $CODE, failed rows '$got', want '$want': $(tail -n 4 "$TMP/o")"
  fi
}

# --- the verdict -------------------------------------------------------------

case_rows walk "" "a good run passes every row" ""
has "$TMP/o" "DRILL PASS leg=walk rows=46" "walk has 46 rows"
case_rows corrected "" "a good run passes every row" ""
has "$TMP/o" "DRILL PASS leg=corrected rows=32" "corrected has 32 rows"

# The figures and the function that compares them, from the drill itself.
eval "$(grep -E '^(SHARDS|[A-Z]+_WRITES|TENANTS|[A-Z]+_BUCKETS|ADMIN_CALLS|PHASES_[A-Z]+)=' "$DRILL")"
eval "$(sed -n '/^stated_figures() {/,/^}/p; /^figure_rows() {/,/^}/p' "$DRILL")"
# every_figure NAME AWK: with every figure of the report changed by AWK, every
# figure row fails.
every_figure() {
  local n failed
  for LEG in walk corrected; do
    # shellcheck disable=SC2034  # read by stated_figures
    if [ "$LEG" = walk ]; then PHASES=$PHASES_WALK; else PHASES=$PHASES_CORRECTED; fi
    stated_figures | awk '{ print "figure " $0 }' | awk "$2" > "$TMP/report"
    n=$(stated_figures | wc -l)
    failed=$(figure_rows "$TMP/report" | grep -c ' FAIL ' || true)
    if [ "$failed" -eq "$n" ] && [ "$n" -gt 0 ]; then ok "$LEG: $1"; else bad "$LEG: $1: $failed of $n rows failed"; fi
  done
}
every_figure "every figure one too high fails" '{ $3 += 1; print }'
every_figure "every figure one too low fails" '{ $3 -= 1; print }'
every_figure "every figure present twice fails" '{ print; print }'
every_figure "every figure absent fails" '$2 == ""'

rows_case() {
  if drill_iam_rows_exact "$TMP/v" one two > /dev/null; then bad "$1"; else ok "$1"; fi
}
printf 'verdict one pass x\n' > "$TMP/v"
rows_case "a verdict with a missing row fails"
printf 'verdict one pass x\nverdict two pass x\nverdict two pass x\n' > "$TMP/v"
rows_case "a verdict with a repeated row fails"
case_rows walk "clock-seal" "a clock row with a reading missing" "clock = [c for c in clock if c[:2] != ['seal', 'gateway']]"
case_rows walk "tombstones-written" "a listing that was not taken" "del keys['expiry']"
case_rows walk "old-release" "binaries that were not checked" "stamps = stamps[1:]"
case_rows walk "policy-preflight" "a failed policy call" "policy.append('verdict call-3 FAIL')"

# --- the fixture -------------------------------------------------------------

case_rows walk "fixture-commit-records fixture-data-objects" \
  "superseded inputs still there at expiry" \
  "[keys[n].update({X1, XD1}) for n in ('expiring', 'phase-old', 'phase-old-retention', 'phase-upgrade-refused')]"
case_rows walk "deleted-compaction-records deleted-parts fixture-compaction-records fixture-parts" \
  "a first hour that was never compacted" "[v.difference_update({XR, XP}) for v in keys.values()]"
case_rows corrected "kept-deleted" "a log that had not expired is gone" "keys['phase-corrected'] -= {K}"

# --- old-retention -----------------------------------------------------------

case_rows walk "old-deleted" "old-retention: v0.39.0 deleted one object" "keys['phase-old-retention'] -= {Y}"
case_rows walk "old-denied-units" "old-retention: no denial reported" "logs['old-window'] = [done(P, 1, 2), done(H, 1, 1)]"
case_rows walk "old-denied-units" "old-retention: another error is not a denial" \
  "logs['old-window'][0] = logs['old-window'][0].replace('access denied', 'timeout')"
case_rows walk "old-list-denied" "old-retention: the store allowed the LIST" "probe = 'empty'"
case_rows walk "markers-written" "old-retention: a marker was not written" "keys['horizon'] -= {HM}"

# --- upgrade-refused ---------------------------------------------------------

case_rows walk "deleted-commit-records deleted-compaction-records deleted-data-objects deleted-parts" \
  "upgrade-refused: refusal counted, SweptPartial, tombstone kept, nothing deleted" "keys['phase-upgrade-refused'] |= OLDS"
case_rows walk "deleted-parts" "upgrade-refused: the L1 part stayed" "keys['phase-upgrade-refused'] |= {XP}"
case_rows walk "refusals-retention refusals-sweep" "upgrade-refused: right sum, wrong split between the sites" \
  "scrapes['refused.after'][1].update(retention=6, sweep=2)"
case_rows walk "refusals-sweep" "upgrade-refused: the sweep refused one shard more" "scrapes['refused.after'][1].update(sweep=7)"
case_rows walk "refused-swept-partial" "upgrade-refused: a bucket was blocked, not swept in part" "logs['refused'][1] = done(P, 1, 2, 1)"
case_rows walk "refused-swept-partial refused-tombstones" "upgrade-refused: a tombstone went in spite of the refusal" \
  "keys['phase-upgrade-refused'] -= {sorted(TOMBS)[0]}"
case_rows walk "refused-markers" "upgrade-refused: a marker went in spite of the refusal" \
  "keys['phase-upgrade-refused'] -= {sorted(MARKS)[0]}"
case_rows walk "new-failed-passes" "upgrade-refused: the pass failed as v0.39.0's does" "logs['refused'].append(denied(P, 2))"
case_rows walk "new-failed-passes" "access-returns: a sweep failed" "logs['returns'].append(sweep_failed(P, 2))"
case_rows walk "new-sweeps-complete" "access-returns: one shard's sweep never finished" "logs['returns'].remove(swept(P, 2))"
case_rows corrected "new-failed-passes" "corrected: a sweep failed in the first of three passes" "logs['expiry'].append(sweep_failed(H, 0))"
case_rows corrected "new-sweeps-complete" "corrected: one shard's sweep never finished" "logs['window'].remove(swept(H, 0))"

# --- access-returns and corrected --------------------------------------------

case_rows walk "returns-refusals-retention" "access-returns: the counter rose again" "scrapes['returns.after'][1].update(retention=1)"
case_rows walk "end-tombstones" "access-returns: a tombstone stayed" "keys['phase-access-returns'].add(sorted(TOMBS)[0])"
case_rows corrected "refusals-sweep" "corrected: one refusal in the first of three passes" "scrapes['expiry.after'][1].update(sweep=1)"
case_rows corrected "end-markers end-tombstones" "corrected: the bucket was not retired" \
  "keys['phase-corrected'] |= {sorted(TOMBS)[0], sorted(MARKS)[0]}"

# --- held --------------------------------------------------------------------

case_rows walk "held-deleted-access-returns" "held: one held object deleted at the end" "keys['phase-access-returns'] -= {HD}"
case_rows walk "held-deleted-upgrade-refused" "held: one held object absent after a middle phase and back at the end" \
  "keys['phase-upgrade-refused'] -= {HC}"
case_rows corrected "held-deleted-corrected" "held: one held object deleted" "keys['phase-corrected'] -= {HC}"

# --- the clock ---------------------------------------------------------------

case_rows walk "clock-window" "clock: the store's time did not move at one jump, the server's did" \
  "[c.__setitem__(3, c[3] - 5130) for c in clock if c[:2] == ['window', 'store']]"
case_rows corrected "clock-expiry" "clock: the server's time did not move, the store's did" \
  "[c.__setitem__(3, c[3] - 129600) for c in clock if c[:2] == ['expiry', 'maintain']]"
case_rows walk "clock-seal" "clock: six seconds off is outside the tolerance" \
  "[c.__setitem__(3, c[3] + 6) for c in clock if c[:2] == ['seal', 'store']]"
case_rows walk "clock-returns" "clock: the store was not read" "clock = [c for c in clock if c[:2] != ['returns', 'store']]"

# --- the alert ---------------------------------------------------------------

# rules SED: a copy of the shipped rule file, changed.
rules() {
  sed -E "$1" "$SHIPPED_RULES" > "$TMP/rules.yaml"
  if cmp -s "$SHIPPED_RULES" "$TMP/rules.yaml"; then bad "the edit '$1' changed nothing"; fi
  RULES="$TMP/rules.yaml"
}
rules '/- alert: RavelMaintainCountIndexListRefused/,/runbook:/d'
case_rows walk "alert alert-scrapes" "alert: the rule is gone from the file" ""
rules '/list_refused_total/s/> 0/> 100/'
case_rows walk "alert" "alert: the threshold is the file's" ""
rules '/list_refused_total/s/refused_total/refused_other_total/'
case_rows walk "alert" "alert: the metric is the file's" ""
rules '/list_refused_total/s/\[30m\]/[10s]/'
case_rows walk "alert alert-scrapes" "alert: the window is the file's, and one scrape alone does not fire" ""
rules '/list_refused_total/s/increase/rate/'
case_rows walk "alert alert-scrapes" "alert: another function is refused" ""
has "$TMP/o" "the expression is not one this drill evaluates" "the refusal prints the expression"
rules '/list_refused_total/s/> 0/> 0 or vector(1)/'
case_rows walk "alert alert-scrapes" "alert: a trailing clause is refused" ""
rules '/list_refused_total/s/sum by/max by/'
case_rows walk "alert alert-scrapes" "alert: another aggregation is refused" ""
RULES=$SHIPPED_RULES
case_rows walk "alert alert-scrapes" "alert: a scrape from before the last jump is not used" "scrapes['refused.before'][0] = last - 1"
case_rows walk "alert refusals-retention refusals-sweep" "alert: no refusal does not fire" \
  "scrapes['refused.after'][1].update(retention=0, sweep=0)"

# --- the step order ----------------------------------------------------------

# mutated PYTHON: the plan of a copy of the drill whose source s PYTHON
# changed, in $TMP/moved.steps.
mutated() {
  rm -rf "${TMP:?}/copy"
  mkdir -p "$TMP/copy/scripts"
  cp -r "$HERE" "$TMP/copy/scripts/compat"
  python3 - "$TMP/copy/scripts/compat/retention-upgrade-drill.sh" "$1" << 'EOP'
import sys
s = before = open(sys.argv[1]).read()
line = '  admin_user new-maintain "$NEW_ROLE"\n'
exec(sys.argv[2])
assert s != before and line in before, "the edit changed nothing"
open(sys.argv[1], "w").write(s)
EOP
  bash "$TMP/copy/scripts/compat/retention-upgrade-drill.sh" plan --leg walk > "$TMP/moved.steps"
}
mutated "s = s.replace(line, '').replace('  qualify\n', '  qualify\n' + line)"
case_rows walk "admin-calls-after-jump" "steps: a user created after the first jump" "" "$TMP/moved.steps"
mutated "s = s.replace(line, '')"
case_rows walk "admin-calls" "steps: a user never created" "" "$TMP/moved.steps"

# Every process that signs a request starts under the offset: the store, a
# server, ravel-cli twice, the S3 helper and the writer.
grep -nE '"\$(OLD_CLI|STORE_BIN|bin)" -|"\$STORE_BIN" "|drill_s3\.py" "|\$JUDGE" write' "$DRILL" > "$TMP/starts"
if [ "$(wc -l < "$TMP/starts")" -eq 6 ] && ! grep -qvF '"${CLOCKED[@]}"' "$TMP/starts"; then
  ok "steps: every process that signs a request starts under the offset"
else
  bad "steps: a start outside the offset, or not 6 of them: $(cat "$TMP/starts")"
fi

# --- the pins and the clock wrapper ------------------------------------------

mkdir "$TMP/old"
for f in ravel-server ravel-cli; do for a in amd64 arm64; do echo x > "$TMP/old/$f-linux-$a"; done; done
CODE=0
DRILL_STORE_BIN=/bin/true DRILL_NEW=/bin/true DRILL_OLD="$TMP/old" DRILL_RUN="$TMP/pinned" \
  bash "$DRILL" preflight --leg walk > "$TMP/o" 2>&1 || CODE=$?
if [ "$CODE" -eq 1 ] && [ ! -e "$TMP/pinned" ]; then ok "another v0.39.0 binary is refused before the run starts"; else bad "pins: exit $CODE"; fi
has "$TMP/o" "sha256 mismatch" "the refusal says why"

echo +0 > "$TMP/offset"
# wrapper NAME WANT ENV...: drill-faketime-run.sh refuses to start `true`.
wrapper() {
  local name=$1 want=$2
  shift 2
  CODE=0
  env "$@" "$HERE/drill-faketime-run.sh" true > "$TMP/o" 2>&1 || CODE=$?
  if [ "$CODE" -eq 70 ] && grep -qF -- "$want" "$TMP/o"; then ok "$name"; else bad "$name: exit $CODE: $(cat "$TMP/o")"; fi
}
LIBM=$(python3 -c 'import ctypes; ctypes.CDLL("libm.so.6"); print(next(s.split()[-1] for s in open("/proc/self/maps") if "libm.so" in s))')
wrapper "clock wrapper: no library preloaded" "is not a readable library" -u LD_PRELOAD FAKETIME_TIMESTAMP_FILE="$TMP/offset"
wrapper "clock wrapper: no offset file" "is not readable" LD_PRELOAD="$LIBM" FAKETIME_TIMESTAMP_FILE="$TMP/none"
wrapper "clock wrapper: a library that moves no clock" "libfaketime is not interposing" LD_PRELOAD="$LIBM" FAKETIME_TIMESTAMP_FILE="$TMP/offset"

# --- the client --------------------------------------------------------------

cat > "$TMP/fake.py" << 'EOP'
import http.server, os, sys

polls = [0]


class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def answer(self, body=b"", token=None):
        self.send_response(200)
        self.send_header("content-length", str(len(body)))
        if token:
            self.send_header("x-ravel-commit-token", token)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        polls[0] += self.path == "/metrics"
        n = 5 if polls[0] > 1 else 0
        self.answer(b'ravel_maintain_last_cycle_completed_timestamp_seconds{mode="maintain"} %d\n' % n)

    def do_POST(self):
        self.rfile.read(int(self.headers["content-length"]))
        strict = self.headers["x-ravel-ingest-mode"] == "strict"
        self.answer(token="tok" if strict and self.headers["authorization"] == "Bearer good" else None)


s = http.server.HTTPServer(("127.0.0.1", 0), H)
with open(sys.argv[1] + ".new", "w") as f:
    f.write("http://127.0.0.1:%d" % s.server_port)
os.rename(sys.argv[1] + ".new", sys.argv[1])
s.serve_forever()
EOP
# shellcheck disable=SC2034  # read by spawn in drill-lib.sh
LIFE=5m
spawn "$TMP/fake" python3 "$TMP/fake.py" "$TMP/url"
FAKE_PID=$(cat "$TMP/fake.pid")
for _ in $(seq 1 100); do
  [ ! -s "$TMP/url" ] || break
  sleep 0.1
done
URL=$(cat "$TMP/url")

read -r at process offset moved < <(python3 "$JUDGE" clock --step window --process store --url "$URL/health" --offset 5130)
if [ "$at $process $offset" = "window store 5130" ] && [ "${moved#-}" -le 2 ]; then
  ok "clock: the reading is the store's own time, not the offset it should have"
else
  bad "clock: read '$at $process $offset $moved' off a store that did not move"
fi
if [ "$(python3 "$JUDGE" write --url "$URL" --token good --seq 1)" = tok ]; then ok "write: a strict write prints its token"; else bad "write"; fi
if python3 "$JUDGE" write --url "$URL" --token other --seq 1 > "$TMP/o" 2>&1; then
  bad "write: an answer with no commit token was accepted"
else
  ok "write: an answer with no commit token fails"
fi
python3 "$JUDGE" scrape --url "$URL" --out "$TMP/scraped" --after-pass 20
has "$TMP/scraped" "} 5" "scrape: --after-pass waits for a completed pass"
if grep -qE '^# at [0-9]+$' "$TMP/scraped"; then ok "scrape: the file starts with the server's time"; else bad "scrape: no time"; fi

echo "$pass passed, $fail failed"
[ "$fail" -eq 0 ]
